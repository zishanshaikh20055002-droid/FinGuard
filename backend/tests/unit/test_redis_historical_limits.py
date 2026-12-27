from datetime import UTC, datetime
from uuid import uuid4

import pytest

from app.features.historical import HistoryLimitExceeded, _ParityBudget
from app.features.redis_store import (
    BOUNDED_ACCOUNTS_SCRIPT,
    BOUNDED_EVENTS_SCRIPT,
    HistoricalReadLimitExceeded,
    RedisFeatureStore,
)


def store():
    return RedisFeatureStore.__new__(RedisFeatureStore)


def test_atomic_account_limit_and_order():
    subject = store()
    subject.key_prefix = "finguard:features"
    a, b = sorted([uuid4(), uuid4()], key=str)
    subject._bounded_accounts = lambda **kwargs: [0, f"{b}:USD", f"{a}:EUR"]
    assert subject.bounded_historical_accounts("v1", 2) == [(a, "EUR"), (b, "USD")]
    subject._bounded_accounts = lambda **kwargs: [-1]
    with pytest.raises(HistoricalReadLimitExceeded):
        subject.bounded_historical_accounts("v1", 2)
    assert BOUNDED_ACCOUNTS_SCRIPT.index("SCARD") < BOUNDED_ACCOUNTS_SCRIPT.index("SMEMBERS")


def test_event_limit_before_filter_and_no_partial():
    subject = store()
    subject.key_prefix = "finguard:features"
    subject._bounded_events = lambda **kwargs: [-1]
    with pytest.raises(HistoricalReadLimitExceeded):
        subject.bounded_historical_events(uuid4(), "USD", datetime.now(UTC), "v1", 3)
    assert "limit + 1" in BOUNDED_EVENTS_SCRIPT
    assert BOUNDED_EVENTS_SCRIPT.index("#ids > limit") < BOUNDED_EVENTS_SCRIPT.index("HGET")


def test_invalid_responses_fail_closed():
    subject = store()
    subject.key_prefix = "finguard:features"
    subject._bounded_events = lambda **kwargs: [2, "one", "two", "three"]
    with pytest.raises(RuntimeError, match="invalid_bounded"):
        subject.bounded_historical_events(uuid4(), "USD", datetime.now(UTC), "v1", 2)
    with pytest.raises(ValueError):
        subject.bounded_historical_accounts("v1", 10001)


def test_aggregate_limit_translates_to_history_error():
    class S:
        def bounded_historical_events(self, *args):
            raise HistoricalReadLimitExceeded("limit")

    with pytest.raises(HistoryLimitExceeded):
        _ParityBudget().events(S(), uuid4(), "USD", datetime.now(UTC), "v1")


def test_empty_and_exact_raw_limit():
    subject = store()
    subject.key_prefix = "finguard:features"
    subject._bounded_events = lambda **kwargs: [0]
    assert subject.bounded_historical_events(uuid4(), "USD", datetime.now(UTC), "v1", 0) == ([], 0)
    subject._bounded_events = lambda **kwargs: [3]
    assert subject.bounded_historical_events(uuid4(), "USD", datetime.now(UTC), "v1", 3) == ([], 3)


def test_budget_accounts_for_unmarked_candidates():
    class S:
        def bounded_historical_events(self, *args):
            return [], 3

    budget = _ParityBudget()
    budget.remaining = 3
    assert budget.events(S(), uuid4(), "USD", datetime.now(UTC), "v1") == []
    assert budget.remaining == 0
