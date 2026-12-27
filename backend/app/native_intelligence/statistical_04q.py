"""Experimental read-only account-role/currency statistics; never an authorization score."""

from __future__ import annotations

import math
import statistics
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID

VERSION = "native-statistical-research-04q-v1"
WINDOW = timedelta(days=30)


@dataclass(frozen=True)
class AmountRecord:
    event_id: UUID
    account_id: UUID
    role: str
    currency: str
    occurred_at: datetime
    amount_minor: int


def _validate(row: AmountRecord) -> None:
    if row.role not in {"source", "destination"} or not row.currency:
        raise ValueError("invalid account role or currency")
    if row.occurred_at.tzinfo is None or row.occurred_at.utcoffset() is None:
        raise ValueError("timezone-aware occurrence required")
    if type(row.amount_minor) is not int or row.amount_minor <= 0:
        raise ValueError("positive integer minor units required")


def _median_abs_deviation(values: list[float]) -> float | None:
    if len(values) < 2:
        return None
    center = statistics.median(values)
    return statistics.median(abs(x - center) for x in values)


def snapshot(
    target: AmountRecord,
    history: list[AmountRecord],
    *,
    reference: list[AmountRecord] | None = None,
) -> dict:
    """Compute only on available strict-past rows; caller supplies an authorized history view.

    A reference is pooled across accounts only within the same currency and role. It is
    an explicit historical cohort, never evaluator outcomes or future transactions.
    """
    _validate(target)
    now = target.occurred_at.astimezone(UTC)
    seen: dict[UUID, AmountRecord] = {}
    for row in history + (reference or []):
        _validate(row)
        previous = seen.setdefault(row.event_id, row)
        if previous != row:
            raise ValueError("conflicting duplicate event identity")

    def eligible(rows: list[AmountRecord], same_account: bool) -> list[AmountRecord]:
        return [
            row
            for row in rows
            if row.event_id != target.event_id
            and row.currency == target.currency
            and row.role == target.role
            and (not same_account or row.account_id == target.account_id)
            and now - WINDOW <= row.occurred_at.astimezone(UTC) < now
        ]

    own = {row.event_id: row for row in eligible(history, True)}
    peer = {
        row.event_id: row
        for row in eligible(reference or [], False)
        if row.account_id != target.account_id
    }
    ordered = sorted(own.values(), key=lambda row: (row.occurred_at, row.event_id.int))
    logs = [math.log1p(row.amount_minor) for row in ordered]
    peer_logs = [math.log1p(row.amount_minor) for row in peer.values()]
    n = len(logs)
    median = statistics.median(logs) if logs else None
    mad = _median_abs_deviation(logs)
    peer_median = statistics.median(peer_logs) if len(peer_logs) >= 5 else None
    # Fixed five-observation regularization. This is not an empirical-Bayes posterior.
    regularized = (
        ((n * median + 5 * peer_median) / (n + 5))
        if median is not None and peer_median is not None
        else (median if n else peer_median)
    )
    count_1h = sum(row.occurred_at.astimezone(UTC) >= now - timedelta(hours=1) for row in ordered)
    target_log = math.log1p(target.amount_minor)
    return {
        "version": VERSION,
        "support_30d": n,
        "reference_support_30d": len(peer_logs),
        "log_mean": statistics.mean(logs) if logs else None,
        "log_stddev": statistics.stdev(logs) if n >= 2 else None,
        "log_median": median,
        "log_mad": mad,
        "empirical_tail_rank": (sum(x >= target_log for x in logs) + 1) / (n + 1) if n else None,
        "regularized_log_location": regularized,
        "log_location_uncertainty": (1.4826 * mad / math.sqrt(n))
        if n >= 3 and mad is not None and mad > 0
        else None,
        "count_1h": count_1h,
        "smoothed_hourly_rate": (count_1h + 0.5) / (1 + 1),
        "drift_log_median": (
            statistics.median(logs[-5:]) - statistics.median(logs[-20:-5]) if n >= 20 else None
        ),
        "cold_start": n == 0,
        "low_support": n < 5,
    }
