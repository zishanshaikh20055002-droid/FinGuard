from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from app.native_intelligence.statistical_04q import AmountRecord, snapshot

T = datetime(2026, 1, 31, tzinfo=UTC)
A, B = uuid4(), uuid4()


def row(amount, minute, *, account=A, currency="INR", role="source", event=None):
    return AmountRecord(
        event or uuid4(), account, role, currency, T + timedelta(minutes=minute), amount
    )


def test_strict_past_equal_time_duplicate_currency_and_role():
    target = row(300, 0)
    old = row(100, -1)
    result = snapshot(
        target,
        [
            old,
            old,
            row(1000, 0),
            row(900, 1),
            row(500, -2, currency="USD"),
            row(500, -2, role="destination"),
        ],
    )
    assert result["support_30d"] == 1
    assert result["low_support"] and result["log_stddev"] is None
    assert result["count_1h"] == 1
    with pytest.raises(ValueError, match="conflicting duplicate"):
        snapshot(
            target, [old, AmountRecord(old.event_id, A, "source", "INR", old.occurred_at, 200)]
        )


def test_cold_reference_and_extremes():
    target = row(2**60, 0)
    peers = [row(100 + i, -i - 1, account=B) for i in range(5)]
    result = snapshot(target, [], reference=peers)
    assert result["cold_start"] and result["log_mad"] is None
    assert result["regularized_log_location"] is not None
    assert result["empirical_tail_rank"] is None
    with pytest.raises(ValueError, match="positive integer"):
        snapshot(row(0, 0), [])


def test_deterministic_order_and_window():
    target = row(100, 0)
    rows = [row(100 + i, -i - 1) for i in range(25)]
    rows.append(AmountRecord(uuid4(), A, "source", "INR", T - timedelta(days=31), 999))
    assert snapshot(target, rows) == snapshot(target, list(reversed(rows)))
    assert snapshot(target, rows)["support_30d"] == 25
