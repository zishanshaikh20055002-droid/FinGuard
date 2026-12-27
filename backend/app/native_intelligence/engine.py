"""Incremental, ingestion-ordered shadow observer for committed transfers."""

from __future__ import annotations

import hashlib
import json
import os
from collections import defaultdict, deque
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path
from statistics import pstdev
from uuid import UUID

from app.native_intelligence.contracts import InvestigationFeedback, NativeEvent, utc
from app.native_intelligence.registry import (
    FEATURE_VERSION,
    FEATURES,
    INDICATOR_VERSION,
    WINDOWS,
    Thresholds,
)

CHECKPOINT_VERSION = 1


@dataclass(frozen=True)
class HistoryRow:
    event_id: UUID
    occurred_at: datetime
    counterparty: UUID
    amount_minor: int


@dataclass(frozen=True)
class RiskObservation:
    transaction_id: UUID
    event_id: UUID
    event_status: str
    event_provenance: str
    feature_contract_version: str
    indicator_contract_version: str
    occurred_at: datetime
    available_at: datetime
    observed_at: datetime
    lag_seconds: float
    state_freshness: str
    features: dict[str, int | float | None]
    indicators: dict[str, bool]
    reasons: tuple[str, ...]
    heuristic_score: int | None
    feedback_status_at_observation: str
    degradation: str | None

    def public(self) -> dict:
        return json.loads(json.dumps(asdict(self), default=str))


class NativeShadowEngine:
    """No authorization calls, ledger writes, trained model, or cross-currency state.

    Events must arrive in nondecreasing occurrence time. An entire equal-time group
    is scored against the same strict-past state. The engine has no watermark:
    late out-of-order events are rejected for explicit upstream replay handling.
    """

    def __init__(self, *, stream_identity: str, thresholds: Thresholds | None = None) -> None:
        if not stream_identity:
            raise ValueError("stream identity is required")
        self.stream_identity = stream_identity
        self.thresholds = thresholds or Thresholds()
        self.outgoing: dict[tuple[UUID, str], deque[HistoryRow]] = defaultdict(deque)
        self.incoming: dict[tuple[UUID, str], deque[HistoryRow]] = defaultdict(deque)
        self.seen: dict[UUID, str] = {}
        self.transaction_events: dict[UUID, UUID] = {}
        self.observations: dict[UUID, RiskObservation] = {}
        self.feedback_ids: dict[UUID, InvestigationFeedback] = {}
        self.feedback: dict[UUID, InvestigationFeedback] = {}
        self.last_occurred_at: datetime | None = None
        self.last_available_at: datetime | None = None

    @staticmethod
    def _recent(rows: deque[HistoryRow] | tuple, now: datetime, window: str) -> list[HistoryRow]:
        lower = now - WINDOWS[window]
        return [r for r in rows if lower <= r.occurred_at < now]

    def _features(self, event: NativeEvent) -> dict[str, int | float | None]:
        transfer = event.transfer
        assert transfer is not None
        now = event.occurred_at
        outgoing = self.outgoing.get((transfer.source_account_id, transfer.currency), ())
        incoming = self.incoming.get((transfer.destination_account_id, transfer.currency), ())
        values: dict[str, int | float | None] = {}
        for window in WINDOWS:
            out_rows = self._recent(outgoing, now, window)
            in_rows = self._recent(incoming, now, window)
            values[f"source_out_count_{window}"] = len(out_rows)
            values[f"source_out_amount_minor_{window}"] = sum(r.amount_minor for r in out_rows)
            values[f"destination_in_count_{window}"] = len(in_rows)
            values[f"destination_in_amount_minor_{window}"] = sum(r.amount_minor for r in in_rows)
        out30 = self._recent(outgoing, now, "30d")
        in30 = self._recent(incoming, now, "30d")
        amounts = [r.amount_minor for r in out30]
        mean = sum(amounts) / len(amounts) if amounts else None
        values["source_mean_amount_minor_30d"] = mean
        values["source_amount_stddev_minor_30d"] = pstdev(amounts) if len(amounts) >= 2 else None
        values["source_amount_ratio_30d"] = (
            transfer.amount_minor / mean
            if mean and len(amounts) >= self.thresholds.min_amount_history
            else None
        )
        pair_count = sum(r.counterparty == transfer.destination_account_id for r in out30)
        values["source_pair_count_30d"] = pair_count
        values["source_distinct_counterparties_30d"] = len({r.counterparty for r in out30})
        values["source_new_counterparty_30d"] = int(pair_count == 0)
        values["source_seconds_since_outgoing"] = (
            (now - out30[-1].occurred_at).total_seconds() if out30 else None
        )
        values["destination_seconds_since_incoming"] = (
            (now - in30[-1].occurred_at).total_seconds() if in30 else None
        )
        # Compare a current one-hour count with the preceding 30-day average hourly count.
        historical_hourly_rate = len(out30) / (30 * 24)
        values["source_out_1h_vs_30d_hourly_rate"] = (
            values["source_out_count_1h"] / historical_hourly_rate
            if len(out30) >= self.thresholds.minimum_velocity_history
            else None
        )
        values["source_low_support"] = int(len(out30) < self.thresholds.min_amount_history)
        values["destination_low_support"] = int(len(in30) < self.thresholds.min_amount_history)
        if set(values) != set(FEATURES):
            raise RuntimeError("native feature registry mismatch")
        return {name: values[name] for name in FEATURES}

    def _indicators(
        self, values: dict[str, int | float | None]
    ) -> tuple[dict[str, bool], tuple[str, ...], int]:
        t = self.thresholds
        indicators = {
            "large_relative_amount": values["source_amount_ratio_30d"] is not None
            and values["source_amount_ratio_30d"] >= t.large_amount_ratio,
            "rapid_repetition": values["source_out_count_1h"] >= t.rapid_count_1h,
            "velocity_spike": values["source_out_1h_vs_30d_hourly_rate"] is not None
            and values["source_out_1h_vs_30d_hourly_rate"] >= t.velocity_rate_ratio,
            "new_counterparty": bool(values["source_new_counterparty_30d"])
            and values["source_out_count_30d"] >= t.min_amount_history,
            "high_incoming_24h": values["destination_in_amount_minor_24h"]
            >= t.incoming_amount_minor_24h,
        }
        reasons = tuple(name for name, active in indicators.items() if active)
        return indicators, reasons, sum(indicators.values())

    def process_group(
        self, events: list[NativeEvent], *, observed_at: datetime
    ) -> list[RiskObservation]:
        """Validate and calculate first, then commit an entire timestamp group."""
        if not events:
            return []
        observed = utc(observed_at)
        when = events[0].occurred_at
        if any(event.occurred_at != when for event in events):
            raise ValueError("mixed event-time group")
        if self.last_occurred_at is not None and when <= self.last_occurred_at:
            # Exact redeliveries remain idempotent, including old Kafka messages.
            if all(self.seen.get(e.event_id) == e.fingerprint for e in events):
                return [self.observations[e.event_id] for e in events]
            raise ValueError("out-of-order event; chronological replay required")
        if [e.event_id.int for e in events] != sorted(e.event_id.int for e in events):
            raise ValueError("equal-time events must have deterministic event-id order")
        local: dict[UUID, str] = {}
        local_transactions: set[UUID] = set()
        latest_available = self.last_available_at
        next_rows: list[tuple[NativeEvent, RiskObservation]] = []
        for event in events:
            if not isinstance(event, NativeEvent):
                raise TypeError("native event required")
            if event.event_id in local or event.event_id in self.seen:
                old = local.get(event.event_id, self.seen.get(event.event_id))
                if old != event.fingerprint:
                    raise ValueError("conflicting duplicate event")
                continue
            if (
                event.transaction_id in self.transaction_events
                or event.transaction_id in local_transactions
            ):
                # Reversal may follow a posted transfer; it has a distinct event ID.
                if event.kind != "reversed":
                    raise ValueError("conflicting transaction lifecycle event")
            if latest_available is not None and event.available_at < latest_available:
                raise ValueError("availability delivery order regressed")
            if event.available_at > observed:
                raise ValueError("event not yet available at observation")
            local[event.event_id] = event.fingerprint
            if event.kind == "posted":
                local_transactions.add(event.transaction_id)
            latest_available = event.available_at
            values = self._features(event) if event.transfer is not None else {}
            indicators, reasons, score = self._indicators(values) if values else ({}, (), None)
            observation = RiskObservation(
                event.transaction_id,
                event.event_id,
                event.kind,
                event.provenance,
                FEATURE_VERSION,
                INDICATOR_VERSION,
                event.occurred_at,
                event.available_at,
                observed,
                (event.available_at - event.occurred_at).total_seconds(),
                "ingestion_order_no_watermark",
                values,
                indicators,
                reasons,
                score,
                "unknown",
                None if event.transfer is not None else "not_a_committed_transfer",
            )
            next_rows.append((event, observation))
        # All observable validation and score calculations have succeeded. No external I/O.
        for event, observation in next_rows:
            self.seen[event.event_id] = event.fingerprint
            self.observations[event.event_id] = observation
            if event.transfer is not None:
                transfer = event.transfer
                self.transaction_events[event.transaction_id] = event.event_id
                self.outgoing[(transfer.source_account_id, transfer.currency)].append(
                    HistoryRow(
                        event.event_id, when, transfer.destination_account_id, transfer.amount_minor
                    )
                )
                self.incoming[(transfer.destination_account_id, transfer.currency)].append(
                    HistoryRow(
                        event.event_id, when, transfer.source_account_id, transfer.amount_minor
                    )
                )
            self.last_available_at = event.available_at
        cutoff = when - WINDOWS["30d"]
        for mapping in (self.outgoing, self.incoming):
            for key, rows in list(mapping.items()):
                while rows and rows[0].occurred_at < cutoff:
                    rows.popleft()
                if not rows:
                    del mapping[key]
        self.last_occurred_at = when
        return [self.observations[e.event_id] for e in events if e.event_id in self.observations]

    def ingest_feedback(self, item: InvestigationFeedback, *, observed_at: datetime) -> bool:
        if utc(item.available_at) > utc(observed_at):
            raise ValueError("investigation feedback is not yet available")
        if item.transaction_id not in self.transaction_events:
            raise ValueError("feedback transaction not observed as posted")
        prior_id = self.feedback_ids.get(item.feedback_id)
        if prior_id is not None:
            if prior_id == item:
                return False
            raise ValueError("conflicting feedback ID")
        prior = self.feedback.get(item.transaction_id)
        if prior is not None and (
            item.revision <= prior.revision or utc(item.available_at) < utc(prior.available_at)
        ):
            raise ValueError("stale feedback revision or availability")
        self.feedback_ids[item.feedback_id] = item
        self.feedback[item.transaction_id] = item
        return True

    def query(self, event_id: UUID) -> dict:
        result = self.observations[event_id].public()
        current = self.feedback.get(self.observations[event_id].transaction_id)
        result["latest_feedback_status"] = current.status if current else "unknown"
        result["latest_feedback_available_at"] = (
            utc(current.available_at).isoformat() if current else None
        )
        return result

    def snapshot(self, *, compact: bool = False) -> dict:
        """Compact worker state relies on PostgreSQL receipts and observations."""

        def row(r: HistoryRow) -> dict:
            return {
                "event_id": str(r.event_id),
                "occurred_at": utc(r.occurred_at).isoformat(),
                "counterparty": str(r.counterparty),
                "amount_minor": r.amount_minor,
            }

        def feedback(f: InvestigationFeedback) -> dict:
            return {
                **asdict(f),
                "feedback_id": str(f.feedback_id),
                "transaction_id": str(f.transaction_id),
                "available_at": utc(f.available_at).isoformat(),
            }

        return {
            "version": CHECKPOINT_VERSION,
            "stream_identity": self.stream_identity,
            "thresholds": asdict(self.thresholds),
            "last_occurred_at": self.last_occurred_at.isoformat()
            if self.last_occurred_at
            else None,
            "last_available_at": self.last_available_at.isoformat()
            if self.last_available_at
            else None,
            "outgoing": [
                [str(key[0]), key[1], [row(r) for r in rows]]
                for key, rows in sorted(
                    self.outgoing.items(), key=lambda x: (str(x[0][0]), x[0][1])
                )
            ],
            "incoming": [
                [str(key[0]), key[1], [row(r) for r in rows]]
                for key, rows in sorted(
                    self.incoming.items(), key=lambda x: (str(x[0][0]), x[0][1])
                )
            ],
            "seen": {} if compact else {str(k): v for k, v in self.seen.items()},
            "transaction_events": {str(k): str(v) for k, v in self.transaction_events.items()},
            "observations": {}
            if compact
            else {str(k): v.public() for k, v in self.observations.items()},
            "feedback_ids": {str(k): feedback(v) for k, v in self.feedback_ids.items()},
            "feedback": {str(k): feedback(v) for k, v in self.feedback.items()},
        }

    def checkpoint(self, path: Path) -> str:
        encoded = (
            json.dumps(self.snapshot(), sort_keys=True, separators=(",", ":")) + "\n"
        ).encode()
        path.parent.mkdir(parents=True, exist_ok=True)
        temp = path.with_name(path.name + ".tmp")
        with temp.open("wb") as stream:
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp, path)
        return hashlib.sha256(encoded).hexdigest()

    @classmethod
    def recover(
        cls, path: Path, *, trusted_root: Path, expected_sha256: str, stream_identity: str
    ) -> NativeShadowEngine:
        if not path.resolve().is_relative_to(trusted_root.resolve()):
            raise ValueError("checkpoint outside trusted directory")
        encoded = path.read_bytes()
        if hashlib.sha256(encoded).hexdigest() != expected_sha256:
            raise ValueError("checkpoint digest mismatch")
        return cls.from_snapshot(json.loads(encoded), stream_identity=stream_identity)

    @classmethod
    def from_snapshot(cls, data: dict, *, stream_identity: str) -> NativeShadowEngine:
        if (
            data.get("version") != CHECKPOINT_VERSION
            or data.get("stream_identity") != stream_identity
        ):
            raise ValueError("checkpoint version or input identity mismatch")
        engine = cls(stream_identity=stream_identity, thresholds=Thresholds(**data["thresholds"]))
        engine.last_occurred_at = (
            datetime.fromisoformat(data["last_occurred_at"]) if data["last_occurred_at"] else None
        )
        engine.last_available_at = (
            datetime.fromisoformat(data["last_available_at"]) if data["last_available_at"] else None
        )

        def row(r: dict) -> HistoryRow:
            return HistoryRow(
                UUID(r["event_id"]),
                datetime.fromisoformat(r["occurred_at"]),
                UUID(r["counterparty"]),
                r["amount_minor"],
            )

        for name in ("outgoing", "incoming"):
            mapping = getattr(engine, name)
            for account, currency, rows in data[name]:
                mapping[(UUID(account), currency)] = deque(row(r) for r in rows)
        engine.seen = {UUID(k): v for k, v in data["seen"].items()}
        engine.transaction_events = {
            UUID(k): UUID(v) for k, v in data["transaction_events"].items()
        }
        for key, r in data["observations"].items():
            engine.observations[UUID(key)] = RiskObservation(
                UUID(r["transaction_id"]),
                UUID(r["event_id"]),
                r["event_status"],
                r["event_provenance"],
                r["feature_contract_version"],
                r["indicator_contract_version"],
                datetime.fromisoformat(r["occurred_at"]),
                datetime.fromisoformat(r["available_at"]),
                datetime.fromisoformat(r["observed_at"]),
                r["lag_seconds"],
                r["state_freshness"],
                r["features"],
                r["indicators"],
                tuple(r["reasons"]),
                r["heuristic_score"],
                r["feedback_status_at_observation"],
                r["degradation"],
            )

        def feedback(r: dict) -> InvestigationFeedback:
            return InvestigationFeedback(
                UUID(r["feedback_id"]),
                UUID(r["transaction_id"]),
                r["status"],
                datetime.fromisoformat(r["available_at"]),
                r["revision"],
                r["provenance"],
            )

        engine.feedback_ids = {UUID(k): feedback(v) for k, v in data["feedback_ids"].items()}
        engine.feedback = {UUID(k): feedback(v) for k, v in data["feedback"].items()}
        return engine
