"""Atomic standalone-Redis projection adapter (Redis Cluster is unsupported)."""

import json
import re
from datetime import UTC, datetime, timedelta
from uuid import UUID

from app.features.definitions import EVENT_RETENTION, FEATURE_SCHEMA_VERSION
from app.features.schemas import FeatureEvent, ProjectionRecord

APPLY_SCRIPT = r"""
if redis.call('GET', ARGV[11]) ~= 'v1' or redis.call('SCARD', ARGV[12]) ~= 0 then return -5 end
local expected = {'hash','zset','zset','hash','hash','hash','set','hash','hash'}
for i = 1, 9 do
  local actual = redis.call('TYPE', KEYS[i]).ok
  if actual ~= 'none' and actual ~= expected[i] then return -2 end
end
local counters = {
  'events_processed_total',
  'duplicate_events_total',
  'feature_update_errors_total'
}
for _, field in ipairs(counters) do
  local value = redis.call('HGET', KEYS[6], field)
  if value and not tonumber(value) then return -2 end
end
-- Validate cleanup work before any mutation; never silently truncate expiry.
local now = redis.call('TIME')
local cutoff = tonumber(now[1]) + tonumber(now[2]) / 1000000 - tonumber(ARGV[9])
if redis.call('ZCOUNT', KEYS[2], '-inf', '(' .. cutoff) > 10000 or
   redis.call('ZCOUNT', KEYS[3], '-inf', '(' .. cutoff) > 10000 then return -4 end
local existing = redis.call('HGET', KEYS[1], ARGV[1])
if existing then
  if existing ~= ARGV[2] then return -1 end
  redis.call('HINCRBY', KEYS[6], 'duplicate_events_total', 1)
  return 0
end
redis.call('ZADD', KEYS[2], ARGV[3], ARGV[1])
redis.call('HSET', KEYS[4], ARGV[1], ARGV[4])
redis.call('ZADD', KEYS[3], ARGV[3], ARGV[1])
redis.call('HSET', KEYS[5], ARGV[1], ARGV[5])
redis.call('SADD', KEYS[7], ARGV[6] .. ':' .. ARGV[7], ARGV[8] .. ':' .. ARGV[7])
local updated_at = tonumber(now[1]) + tonumber(now[2]) / 1000000
redis.call('HSET', KEYS[8], 'last_projection_update', updated_at)
redis.call('HSET', KEYS[9], 'last_projection_update', updated_at)
redis.call('EXPIRE', KEYS[2], ARGV[10])
redis.call('EXPIRE', KEYS[3], ARGV[10])
redis.call('EXPIRE', KEYS[4], ARGV[10])
redis.call('EXPIRE', KEYS[5], ARGV[10])
redis.call('EXPIRE', KEYS[8], ARGV[10])
redis.call('EXPIRE', KEYS[9], ARGV[10])
local old_source = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', '(' .. cutoff)
for _, id in ipairs(old_source) do
  redis.call('ZREM', KEYS[2], id)
  redis.call('HDEL', KEYS[4], id)
end
local old_dest = redis.call('ZRANGEBYSCORE', KEYS[3], '-inf', '(' .. cutoff)
for _, id in ipairs(old_dest) do
  redis.call('ZREM', KEYS[3], id)
  redis.call('HDEL', KEYS[5], id)
end
local previous = redis.call('HGET', KEYS[6], 'last_event_time')
if not previous or tonumber(ARGV[3]) > tonumber(previous) then
  redis.call('HSET', KEYS[6], 'last_event_time', ARGV[3])
end
redis.call('HSET', KEYS[6], 'last_projection_update', updated_at)
-- The dedup marker is the visibility/commit marker: readers ignore unmarked
-- rows and redelivery safely completes any partial write after a Redis error.
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
return 1
"""

# Fenced path reuses the actual projection mutation and rejects before writes if
# its namespace fence is absent/stale or expiration cleanup would exceed budget.
FENCED_APPLY_SCRIPT = (
    r"""
if redis.call('GET', KEYS[10]) ~= ARGV[11] then return -3 end
local now = redis.call('TIME')
local cutoff = tonumber(now[1]) + tonumber(now[2]) / 1000000 - tonumber(ARGV[9]) + 1
if redis.call('ZCOUNT', KEYS[2], '-inf', '(' .. cutoff) > 10000 or
   redis.call('ZCOUNT', KEYS[3], '-inf', '(' .. cutoff) > 10000 then return -4 end
"""
    + APPLY_SCRIPT
)

# Candidate lifecycle writes are atomically checked against an owner-scoped
# transition fence. This interface is inactive until coordinated integration.
FENCED_REBUILD_SCRIPT = r"""
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return -1 end
local action = ARGV[2]
if action == 'begin' then
  redis.call('SADD', KEYS[3], ARGV[3])
  redis.call('HSET', KEYS[2], 'status', 'running', 'processed', 0)
elseif action == 'progress' then
  redis.call('HSET', KEYS[2], 'status', 'running', 'processed', ARGV[4], 'last_event_time', ARGV[5])
elseif action == 'complete' then
  redis.call('HSET', KEYS[2], 'status', 'ready')
elseif action == 'failed' then
  redis.call('HSET', KEYS[2], 'status', 'failed', 'last_error_type', ARGV[5])
else return -2 end
return 1
"""

READ_EVENTS_SCRIPT = r"""
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], ARGV[1], ARGV[2])
local result = {}
for _, id in ipairs(ids) do
  local marker = redis.call('HGET', KEYS[3], id)
  local row = marker and redis.call('HGET', KEYS[2], id)
  if row then table.insert(result, row) end
end
return result
"""

# Atomic scripts reject before returning any member or row. Candidate counts are
# deliberately conservative: unmarked rows consume the same budget.
BOUNDED_ACCOUNTS_SCRIPT = r"""
local limit = tonumber(ARGV[1])
if not limit or limit < 1 or limit > 10000 then return redis.error_reply('invalid_limit') end
if redis.call('SCARD', KEYS[1]) > limit then return {-1} end
local members = redis.call('SMEMBERS', KEYS[1])
local result = {0}
for _, member in ipairs(members) do
  if redis.call('EXISTS', ARGV[2] .. member .. ':events') == 1 then
    table.insert(result, member)
  end
end
return result
"""

BOUNDED_EVENTS_SCRIPT = r"""
local limit = tonumber(ARGV[3])
if not limit or limit < 0 or limit > 20000 then return redis.error_reply('invalid_limit') end
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], ARGV[1], ARGV[2], 'LIMIT', 0, limit + 1)
if #ids > limit then return {-1} end
local result = {#ids}
for _, id in ipairs(ids) do
  local marker = redis.call('HGET', KEYS[3], id)
  local row = marker and redis.call('HGET', KEYS[2], id)
  if row then table.insert(result, row) end
end
return result
"""


ACTIVATE_SCRIPT = r"""
if redis.call('HGET', KEYS[1], 'status') ~= 'ready' then return 0 end
redis.call('SET', KEYS[2], ARGV[1])
redis.call('SREM', KEYS[3], ARGV[1])
redis.call('HSET', KEYS[1], 'status', 'active')
return 1
"""


class HistoricalReadLimitExceeded(RuntimeError):
    """A complete bounded historical read is not possible."""


class RedisFeatureStore:
    def __init__(self, url: str, key_prefix: str = "finguard:features") -> None:
        try:
            import redis
        except ImportError as exc:
            raise RuntimeError("Install FinGuard's features extra to use Redis") from exc
        self.client = redis.Redis.from_url(
            url,
            decode_responses=True,
            socket_connect_timeout=2,
            socket_timeout=2,
            health_check_interval=30,
        )
        self.key_prefix = key_prefix.rstrip(":")
        self._apply = self.client.register_script(APPLY_SCRIPT)
        self._fenced_apply = self.client.register_script(FENCED_APPLY_SCRIPT)
        self._fenced_rebuild = self.client.register_script(FENCED_REBUILD_SCRIPT)
        self._read_events = self.client.register_script(READ_EVENTS_SCRIPT)
        self._bounded_accounts = self.client.register_script(BOUNDED_ACCOUNTS_SCRIPT)
        self._bounded_events = lambda *, keys, args: self.client.eval_ro(
            BOUNDED_EVENTS_SCRIPT, len(keys), *keys, *args
        )
        self._activate = self.client.register_script(ACTIVATE_SCRIPT)

    def _version(self, version: str) -> str:
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,40}", version):
            raise ValueError("invalid_projection_version")
        return f"{self.key_prefix}:{version}"

    def _account_keys(self, account_id: UUID, currency: str, version: str) -> tuple[str, str, str]:
        base = f"{self._version(version)}:account:{account_id}:{currency}"
        return f"{base}:events", f"{base}:data", f"{base}:meta"

    def apply_event(self, event: FeatureEvent, fingerprint: str, version: str = "v1") -> str:
        if version != "v1" or self.active_version() != "v1":
            raise RuntimeError("fixed_projection_state_unavailable")
        return self._apply_event(event, fingerprint, version, None)

    def apply_event_fenced(
        self, event: FeatureEvent, fingerprint: str, version: str, generation: int
    ) -> str:
        """Inactive integration interface; admission must be committed by the caller."""
        if (
            not isinstance(generation, int)
            or isinstance(generation, bool)
            or not 0 <= generation <= 2**63 - 1
        ):
            raise ValueError("invalid_generation")
        raise RuntimeError("coordinated_projection_unavailable")

    def _apply_event(self, event, fingerprint, version, generation):
        root = self._version(version)
        source_events, source_data, source_meta = self._account_keys(
            event.source_account_id, event.currency, version
        )
        destination_events, destination_data, destination_meta = self._account_keys(
            event.destination_account_id, event.currency, version
        )
        event_time = event.occurred_at.timestamp()
        source_data_json = ProjectionRecord(
            event_id=event.event_id,
            occurred_at=event.occurred_at,
            account_id=event.source_account_id,
            counterparty_account_id=event.destination_account_id,
            amount_minor=event.amount_minor,
            currency=event.currency,
            direction="outgoing",
        ).model_dump_json()
        destination_data_json = ProjectionRecord(
            event_id=event.event_id,
            occurred_at=event.occurred_at,
            account_id=event.destination_account_id,
            counterparty_account_id=event.source_account_id,
            amount_minor=event.amount_minor,
            currency=event.currency,
            direction="incoming",
        ).model_dump_json()
        try:
            script = self._apply if generation is None else self._fenced_apply
            keys = [
                f"{root}:dedup",
                source_events,
                destination_events,
                source_data,
                destination_data,
                f"{root}:metrics",
                f"{root}:accounts",
                source_meta,
                destination_meta,
            ]
            args = [
                str(event.event_id),
                fingerprint,
                repr(event_time),
                source_data_json,
                destination_data_json,
                str(event.source_account_id),
                event.currency,
                str(event.destination_account_id),
                str(EVENT_RETENTION.total_seconds()),
                str(int(EVENT_RETENTION.total_seconds())),
            ]
            args.extend(
                [f"{self.key_prefix}:control:active", f"{self.key_prefix}:control:building"]
            )
            result = script(keys=keys, args=args)
        except Exception as exc:
            raise RuntimeError("feature_store_update_failed") from exc
        if result == -5:
            raise RuntimeError("fixed_projection_state_unavailable")
        if result == -3:
            raise RuntimeError("feature_store_fence_rejected")
        if result == -4:
            raise RuntimeError("feature_store_cleanup_limit")
        if result == -1:
            raise ValueError("event_id_payload_mismatch")
        if result == -2:
            raise RuntimeError("feature_store_key_type_mismatch")
        return "applied" if result == 1 else "duplicate"

    def get_events(
        self, account_id: UUID, currency: str, as_of: datetime, version: str = "v1"
    ) -> list[FeatureEvent]:
        events, _ = self.bounded_historical_events(account_id, currency, as_of, version, 10000)
        return events

    @staticmethod
    def _decode_events(rows) -> list[FeatureEvent]:
        records = [ProjectionRecord.model_validate_json(row) for row in rows]
        return [
            FeatureEvent(
                event_id=record.event_id,
                occurred_at=record.occurred_at,
                source_account_id=(
                    record.account_id
                    if record.direction == "outgoing"
                    else record.counterparty_account_id
                ),
                destination_account_id=(
                    record.counterparty_account_id
                    if record.direction == "outgoing"
                    else record.account_id
                ),
                amount_minor=record.amount_minor,
                currency=record.currency,
            )
            for record in records
        ]

    def bounded_historical_accounts(self, version: str, limit: int) -> list[tuple[UUID, str]]:
        if not isinstance(limit, int) or isinstance(limit, bool) or not 1 <= limit <= 10000:
            raise ValueError("invalid_historical_account_limit")
        root = self._version(version)
        result = self._bounded_accounts(keys=[f"{root}:accounts"], args=[limit, f"{root}:account:"])
        if not result or int(result[0]) not in (0, -1):
            raise RuntimeError("invalid_bounded_account_response")
        if int(result[0]) == -1:
            raise HistoricalReadLimitExceeded("historical account limit exceeded")
        if len(result) - 1 > limit:
            raise RuntimeError("invalid_bounded_account_response")
        accounts = []
        for member in result[1:]:
            account, currency = member.rsplit(":", 1)
            accounts.append((UUID(account), currency))
        return sorted(accounts, key=lambda item: (str(item[0]), item[1]))

    def bounded_historical_events(self, account_id, currency, as_of, version, limit):
        if not isinstance(limit, int) or isinstance(limit, bool) or not 0 <= limit <= 20000:
            raise ValueError("invalid_historical_event_limit")
        event_key, data_key, _ = self._account_keys(account_id, currency, version)
        lower = (as_of - timedelta(days=7)).timestamp()
        result = self._bounded_events(
            keys=[event_key, data_key, f"{self._version(version)}:dedup"],
            args=[repr(lower), f"({as_of.timestamp()}", limit],
        )
        if not result:
            raise RuntimeError("invalid_bounded_event_response")
        count = int(result[0])
        if count == -1:
            raise HistoricalReadLimitExceeded("historical raw event limit exceeded")
        if not 0 <= count <= limit or len(result) - 1 > count:
            raise RuntimeError("invalid_bounded_event_response")
        return self._decode_events(result[1:]), count

    def get_metrics(self, version: str = "v1") -> dict:
        values = self.client.hgetall(f"{self._version(version)}:metrics")
        rebuild = self.client.hgetall(f"{self.key_prefix}:rebuild:{version}")
        return {
            "events_processed_total": int(self.client.hlen(f"{self._version(version)}:dedup")),
            "duplicate_events_total": int(values.get("duplicate_events_total", 0)),
            "feature_update_errors_total": int(values.get("feature_update_errors_total", 0)),
            "last_event_time": (
                datetime.fromtimestamp(float(values["last_event_time"]), tz=UTC)
                if values.get("last_event_time")
                else None
            ),
            "last_projection_update": (
                datetime.fromtimestamp(float(values["last_projection_update"]), tz=UTC)
                if values.get("last_projection_update")
                else None
            ),
            "rebuild_status": self.client.hget(f"{self.key_prefix}:rebuild:{version}", "status"),
            "rebuild_progress": int(rebuild.get("processed", 0)),
            "rebuild_last_event_time": rebuild.get("last_event_time"),
        }

    def store_features(
        self, account_id: UUID, currency: str, as_of: datetime, values: dict, version: str
    ) -> None:
        key = f"{self._version(version)}:account:{account_id}:{currency}:features"
        with self.client.pipeline(transaction=True) as pipe:
            pipe.hset(
                key,
                mapping={
                    "schema_version": FEATURE_SCHEMA_VERSION,
                    "as_of_timestamp": as_of.astimezone(UTC).isoformat(),
                    "values": json.dumps(values, sort_keys=True, separators=(",", ":")),
                    "computed_at": datetime.now(UTC).isoformat(),
                },
            )
            pipe.expire(key, int(EVENT_RETENTION.total_seconds()))
            pipe.execute()

    def ping(self) -> bool:
        return bool(self.client.ping())

    def record_error(self, version: str = "v1") -> None:
        self.client.hincrby(f"{self._version(version)}:metrics", "feature_update_errors_total", 1)

    def account_last_update(self, account_id: UUID, currency: str, version: str) -> datetime | None:
        _, _, meta = self._account_keys(account_id, currency, version)
        value = self.client.hget(meta, "last_projection_update")
        return datetime.fromtimestamp(float(value), tz=UTC) if value else None

    def active_version(self) -> str:
        active = self.client.get(f"{self.key_prefix}:control:active")
        if active != "v1" or self.client.scard(f"{self.key_prefix}:control:building") != 0:
            raise RuntimeError("fixed_projection_state_unavailable")
        return "v1"

    def initialize_active(self, version: str) -> None:
        if version != "v1":
            raise ValueError("only_fixed_v1_supported")
        # No implicit adoption of missing or ambiguous historical Redis state.
        self.active_version()

    def write_versions(self) -> list[str]:
        return [self.active_version()]

    def list_accounts(self, version: str) -> list[tuple[UUID, str]]:
        result = []
        for value in self.client.smembers(f"{self._version(version)}:accounts"):
            account, currency = value.rsplit(":", 1)
            account_id = UUID(account)
            event_key, _, _ = self._account_keys(account_id, currency, version)
            if self.client.exists(event_key):
                result.append((account_id, currency))
        return sorted(result, key=lambda item: (str(item[0]), item[1]))

    def coordinated_rebuild_lifecycle(self, *args, **kwargs):
        raise RuntimeError("projection_rebuild_unavailable")

    def begin_rebuild(self, version: str) -> None:
        raise RuntimeError("projection_rebuild_unavailable")

    def update_rebuild(self, version: str, processed: int, last_event_time: str | None) -> None:
        raise RuntimeError("projection_rebuild_unavailable")

    def complete_rebuild(self, version: str) -> None:
        raise RuntimeError("projection_rebuild_unavailable")

    def fail_rebuild(self, version: str, error_type: str) -> None:
        raise RuntimeError("projection_rebuild_unavailable")

    def activate(self, version: str) -> bool:
        raise RuntimeError("projection_activation_unavailable")

    def close(self) -> None:
        self.client.close()
