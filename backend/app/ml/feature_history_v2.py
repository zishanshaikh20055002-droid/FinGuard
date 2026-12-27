"""Exact rolling, whole-step point-in-time behavioural features (schema V2)."""

from __future__ import annotations

import math
from collections import Counter, defaultdict, deque
from collections.abc import Iterable
from dataclasses import dataclass
from statistics import median

from app.ml.features import FEATURE_NAMES as V1_FEATURE_NAMES

MAX_DEVELOPMENT_STEP = 631
WINDOW_STEPS = 168
LOG_AMOUNT_TRANSFORM = "log1p"
MAD_SCALE = 1.4826
SCHEMA_ID = "paysim-transfer-hourly-v2"

V2_FEATURE_NAMES = V1_FEATURE_NAMES + (
    "source_destination_pair_count_7d",
    "destination_unique_sources_7d",
    "destination_sender_novelty_7d",
    # V1's total account-activity count includes incoming and outgoing rows. The
    # outgoing-only count below is a separate internal directional statistic.
    "source_log_amount_deviation_7d",
    "source_amount_robust_z_7d",
    "source_incoming_count_7d",
    "source_incoming_amount_7d",
    "destination_outgoing_count_7d",
    "destination_outgoing_amount_7d",
    "source_directional_amount_imbalance_7d",
    "destination_directional_amount_imbalance_7d",
)


@dataclass(frozen=True)
class TransactionEvent:
    step: int
    row_id: int | str
    amount: float
    source_key: str
    destination_key: str


@dataclass(frozen=True)
class FeatureRecord:
    row_id: int | str
    step: int
    features: dict[str, float | int | None]


class FeatureInputError(ValueError):
    """Invalid or temporally unsafe V2 input."""


class FeatureHistoryEngine:
    """Rolling exact state; per-step scoring is read-only until the full batch ends.

    Memory is O(E) in active events in the 168-step window. Exact source median/MAD
    currently costs O(n log n) per scored row for that source; no sketches are used.
    """

    def __init__(self) -> None:
        self.last_step = 0
        self._events: deque[TransactionEvent] = deque()
        self._pairs: dict[tuple[str, str], deque[TransactionEvent]] = defaultdict(deque)
        self._dest_sources: dict[str, Counter[str]] = defaultdict(Counter)
        self._incoming_count: Counter[str] = Counter()
        self._incoming_amount: Counter[str] = Counter()
        self._outgoing_count: Counter[str] = Counter()
        self._outgoing_amount: Counter[str] = Counter()
        self._sender_logs: dict[str, deque[tuple[int, float]]] = defaultdict(deque)
        self._seen_row_ids: set[int | str] = set()

    @staticmethod
    def _validate_step(step: int) -> None:
        if (
            isinstance(step, bool)
            or not isinstance(step, int)
            or step < 1
            or step > MAX_DEVELOPMENT_STEP
        ):
            raise FeatureInputError("step must be an integer in development range 1..631")

    def _validate_events(
        self, step: int, events: Iterable[TransactionEvent]
    ) -> list[TransactionEvent]:
        batch = list(events)
        seen: set[int | str] = set()
        for event in batch:
            if not isinstance(event, TransactionEvent) or event.step != step:
                raise FeatureInputError("event type and step must match process_step")
            if (
                isinstance(event.row_id, bool)
                or not isinstance(event.row_id, (int, str))
                or event.row_id == ""
            ):
                raise FeatureInputError("row_id must be a non-empty stable integer or string")
            if event.row_id in seen:
                raise FeatureInputError("duplicate row_id within step")
            if event.row_id in self._seen_row_ids:
                raise FeatureInputError("row_id has already been processed")
            seen.add(event.row_id)
            if (
                not isinstance(event.amount, (int, float))
                or not math.isfinite(event.amount)
                or event.amount < 0
            ):
                raise FeatureInputError("amount must be finite and non-negative")
            if (
                not isinstance(event.source_key, str)
                or not event.source_key.strip()
                or not isinstance(event.destination_key, str)
                or not event.destination_key.strip()
            ):
                raise FeatureInputError("entity keys must be non-empty strings")
        return sorted(batch, key=lambda e: (str(type(e.row_id)), str(e.row_id)))

    def _expire(self, step: int) -> None:
        cutoff = step - WINDOW_STEPS
        while self._events and self._events[0].step < cutoff:
            event = self._events.popleft()
            pair = (event.source_key, event.destination_key)
            q = self._pairs[pair]
            q.popleft()
            if not q:
                del self._pairs[pair]
            sources = self._dest_sources[event.destination_key]
            sources[event.source_key] -= 1
            if sources[event.source_key] == 0:
                del sources[event.source_key]
            if not sources:
                del self._dest_sources[event.destination_key]
            self._outgoing_count[event.source_key] -= 1
            self._outgoing_amount[event.source_key] -= event.amount
            self._incoming_count[event.destination_key] -= 1
            self._incoming_amount[event.destination_key] -= event.amount
            if not self._outgoing_count[event.source_key]:
                del self._outgoing_count[event.source_key]
                del self._outgoing_amount[event.source_key]
            if not self._incoming_count[event.destination_key]:
                del self._incoming_count[event.destination_key]
                del self._incoming_amount[event.destination_key]
            logs = self._sender_logs[event.source_key]
            logs.popleft()
            if not logs:
                del self._sender_logs[event.source_key]

    @staticmethod
    def _imbalance(incoming: float, outgoing: float, *, source: bool) -> float | None:
        numerator = incoming - outgoing if source else outgoing - incoming
        denominator = incoming + outgoing
        return numerator / denominator if denominator > 0 else None

    def process_step(self, step: int, events: Iterable[TransactionEvent]) -> list[FeatureRecord]:
        self._validate_step(step)
        if step <= self.last_step:
            raise FeatureInputError(
                "steps must be strictly increasing; duplicate or out-of-order step"
            )
        batch = self._validate_events(step, events)
        cutoff = step - WINDOW_STEPS
        self._expire(step)
        records: list[FeatureRecord] = []
        for event in batch:
            pair_history = [
                e
                for e in self._pairs.get((event.source_key, event.destination_key), ())
                if e.step >= cutoff
            ]
            logs = [
                value
                for event_step, value in self._sender_logs.get(event.source_key, ())
                if event_step >= cutoff
            ]
            current_log = math.log1p(event.amount)
            if logs:
                historical_median = median(logs)
                deviation = current_log - historical_median
                mad = median([abs(value - historical_median) for value in logs])
                robust_z = deviation / (MAD_SCALE * mad) if len(logs) > 1 and mad > 0 else None
                if not math.isfinite(deviation):
                    deviation = None
                if robust_z is not None and not math.isfinite(robust_z):
                    robust_z = None
            else:
                deviation = robust_z = None
            source_in = float(self._incoming_amount[event.source_key])
            source_out = float(self._outgoing_amount[event.source_key])
            dest_in = float(self._incoming_amount[event.destination_key])
            dest_out = float(self._outgoing_amount[event.destination_key])
            features = {
                "source_destination_pair_count_7d": len(pair_history),
                "destination_unique_sources_7d": len(
                    self._dest_sources.get(event.destination_key, ())
                ),
                "destination_sender_novelty_7d": int(not pair_history),
                "source_log_amount_deviation_7d": deviation,
                "source_amount_robust_z_7d": robust_z,
                "source_incoming_count_7d": int(self._incoming_count[event.source_key]),
                "source_incoming_amount_7d": source_in,
                "destination_outgoing_count_7d": int(self._outgoing_count[event.destination_key]),
                "destination_outgoing_amount_7d": dest_out,
                "source_directional_amount_imbalance_7d": self._imbalance(
                    source_in, source_out, source=True
                ),
                "destination_directional_amount_imbalance_7d": self._imbalance(
                    dest_in, dest_out, source=False
                ),
            }
            if tuple(features) != V2_FEATURE_NAMES[len(V1_FEATURE_NAMES) :]:
                raise RuntimeError("V2 feature ordering mismatch")
            if any(
                v is not None and isinstance(v, float) and not math.isfinite(v)
                for v in features.values()
            ):
                raise RuntimeError("non-finite V2 feature")
            if any(
                isinstance(v, float) and abs(v) > 1 for k, v in features.items() if "imbalance" in k
            ):
                raise RuntimeError("directional imbalance outside [-1,1]")
            records.append(FeatureRecord(event.row_id, step, features))
        for event in batch:
            self._events.append(event)
            self._pairs[(event.source_key, event.destination_key)].append(event)
            self._dest_sources[event.destination_key][event.source_key] += 1
            self._outgoing_count[event.source_key] += 1
            self._outgoing_amount[event.source_key] += event.amount
            self._incoming_count[event.destination_key] += 1
            self._incoming_amount[event.destination_key] += event.amount
            self._sender_logs[event.source_key].append((step, math.log1p(event.amount)))
            self._seen_row_ids.add(event.row_id)
        # Keep the current step in state. On the next call, expiry uses that
        # call's cutoff, preserving [t-168,t) at scoring time.
        self.last_step = step
        return records
