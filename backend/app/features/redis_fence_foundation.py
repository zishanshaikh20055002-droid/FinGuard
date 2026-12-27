"""Inactive Redis fencing primitives; not connected to projection runtime."""

import re

# A namespace fence is an exact decimal string, avoiding Lua floating-point epochs.
ADVANCE_FENCE = r"""
local current = redis.call('GET', KEYS[1])
if not current then
  if ARGV[1] ~= '' then return -1 end
  redis.call('SET', KEYS[1], ARGV[2]); return 1
end
if current == ARGV[2] then return 0 end
if current ~= ARGV[1] then return -1 end
redis.call('SET', KEYS[1], ARGV[2]); return 1
"""

# The bounded primitive records a single immutable event fingerprint, not a
# complete feature projection. Unknown transport outcomes require reconciliation.
FENCED_RECORD = r"""
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return -2 end
local old = redis.call('HGET', KEYS[2], ARGV[2])
if old then if old == ARGV[3] then return 0 else return -1 end end
redis.call('HSET', KEYS[2], ARGV[2], ARGV[3]); return 1
"""


def _generation(value):
    if not isinstance(value, int) or isinstance(value, bool) or not 0 <= value <= 2**63 - 1:
        raise ValueError("invalid_generation")
    return str(value)


def _namespace(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,40}", value):
        raise ValueError("invalid_namespace")
    return value


class RedisFenceFoundation:
    def __init__(self, client, prefix="finguard:features"):
        self.client = client
        self.prefix = prefix.rstrip(":")
        self.advance_script = client.register_script(ADVANCE_FENCE)
        self.record_script = client.register_script(FENCED_RECORD)

    def advance(self, namespace, previous, generation):
        namespace = _namespace(namespace)
        new = _generation(generation)
        old = "" if previous is None else _generation(previous)
        if previous is not None and generation < previous:
            raise ValueError("fence_regression")
        return self.advance_script(keys=[f"{self.prefix}:{namespace}:fence"], args=[old, new])

    def record(self, namespace, generation, event_id, fingerprint):
        namespace = _namespace(namespace)
        gen = _generation(generation)
        if not isinstance(event_id, str) or not re.fullmatch(r"[0-9a-f-]{36}", event_id):
            raise ValueError("invalid_event_id")
        if not isinstance(fingerprint, str) or not re.fullmatch(r"[0-9a-f]{64}", fingerprint):
            raise ValueError("invalid_fingerprint")
        return self.record_script(
            keys=[f"{self.prefix}:{namespace}:fence", f"{self.prefix}:{namespace}:fenced_records"],
            args=[gen, event_id, fingerprint],
        )
