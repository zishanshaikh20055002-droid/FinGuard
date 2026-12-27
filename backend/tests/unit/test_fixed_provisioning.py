"""Contract tests do not establish real PostgreSQL/Redis concurrency."""

from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from app.features.provisioning import (
    EMPTY_TABLES,
    FRESH_STORE_SCRIPT,
    ProvisioningRejected,
    initialize_fresh_projection,
)


class Session:
    def __init__(self, *, history=False, owned=True, state=None):
        self.history = history
        self.owned = owned
        self.state = state or ("uninitialized", 0, None, None)
        self.statements = []
        self.finished = False
        self.failed = False

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.finished = True

    def in_transaction(self):
        return not self.owned

    def get_bind(self):
        return SimpleNamespace(dialect=SimpleNamespace(name="postgresql"))

    @contextmanager
    def begin(self):
        try:
            yield self
        except Exception:
            self.failed = True
            raise

    def execute(self, statement):
        self.statements.append(str(statement))
        return SimpleNamespace(one=lambda: self.state)

    def scalar(self, statement):
        self.statements.append(str(statement))
        return self.history


def fixture(**kwargs):
    session = Session(**kwargs)
    store = SimpleNamespace(key_prefix="synthetic", client=Mock())
    store.client.eval.return_value = 1
    return session, store


def test_fresh_initialization_locks_source_and_receipts_before_redis():
    session, store = fixture()

    def initialize(*args):
        assert "LOCK TABLE" in session.statements[2]
        assert all(name in session.statements[2] for name in EMPTY_TABLES)
        assert len([q for q in session.statements if q.startswith("SELECT EXISTS")]) == len(
            EMPTY_TABLES
        )
        assert not session.finished
        return 1

    store.client.eval.side_effect = initialize
    assert (
        initialize_fresh_projection(lambda: session, store, schema="synthetic")
        == "fresh_v1_initialized"
    )
    assert session.finished and not session.failed
    assert FRESH_STORE_SCRIPT.index("DBSIZE") < FRESH_STORE_SCRIPT.index("redis.call('SET'")


@pytest.mark.parametrize(
    "history,owned,state,reason",
    [
        (True, True, None, "source_history"),
        (False, False, None, "operation_owned"),
        (False, True, ("transition", 1, "v1", "v2"), "unsupported_projection"),
    ],
)
def test_unsafe_source_never_touches_redis(history, owned, state, reason):
    session, store = fixture(history=history, owned=owned, state=state)
    with pytest.raises(ProvisioningRejected, match=reason):
        initialize_fresh_projection(lambda: session, store, schema="synthetic")
    store.client.eval.assert_not_called()
    if not owned:
        assert not session.finished and not session.failed


@pytest.mark.parametrize("outcome", [0, None, TimeoutError("synthetic")])
def test_existing_or_ambiguous_store_is_not_accepted(outcome):
    session, store = fixture()
    if isinstance(outcome, Exception):
        store.client.eval.side_effect = outcome
    else:
        store.client.eval.return_value = outcome
    with pytest.raises(ProvisioningRejected):
        initialize_fresh_projection(lambda: session, store, schema="synthetic")
    assert session.failed and session.finished
    assert store.client.eval.call_count == 1
    store.client.delete.assert_not_called()


def test_invalid_schema_rejected_without_session():
    factory = Mock()
    with pytest.raises(ValueError):
        initialize_fresh_projection(factory, Mock(), schema='x"; DROP TABLE users;')
    factory.assert_not_called()


def test_deadline_rejects_before_external_mutation(monkeypatch):
    session, store = fixture()
    times = iter([0, 11])
    monkeypatch.setattr("app.features.provisioning.time.monotonic", lambda: next(times))
    with pytest.raises(ProvisioningRejected, match="deadline"):
        initialize_fresh_projection(lambda: session, store, schema="synthetic")
    store.client.eval.assert_not_called()


def test_public_event_reader_cannot_bypass_runtime_limit():
    from datetime import UTC, datetime
    from uuid import uuid4

    from app.features.redis_store import RedisFeatureStore

    store = RedisFeatureStore.__new__(RedisFeatureStore)
    store.bounded_historical_events = Mock(return_value=([], 10000))
    account, timestamp = uuid4(), datetime.now(UTC)
    assert store.get_events(account, "INR", timestamp) == []
    store.bounded_historical_events.assert_called_once_with(account, "INR", timestamp, "v1", 10000)


def test_expiry_limit_checked_before_any_feature_write():
    from app.features.redis_store import APPLY_SCRIPT

    assert APPLY_SCRIPT.index("redis.call('ZCOUNT'") < APPLY_SCRIPT.index("redis.call('ZADD'")
    assert "then return -4" in APPLY_SCRIPT


@pytest.mark.parametrize(
    "url",
    [
        "postgresql+psycopg://finguard_prototype@127.0.0.1:5432/postgres",
        "postgresql+psycopg://postgres@127.0.0.1:55461/postgres",
        "postgresql+psycopg://finguard_prototype@localhost:55461/postgres",
        "postgresql+psycopg://finguard_prototype@127.0.0.1:55461/finguard_test",
    ],
)
def test_isolated_cluster_guard_rejects_wrong_target_before_connection(url):
    from backend.tests.integration.isolated_cluster import validate_url

    with pytest.raises(ValueError):
        validate_url(url)


def test_isolated_cluster_guard_accepts_only_explicit_fresh_schema():
    from backend.tests.integration.isolated_cluster import validate_url

    url = (
        "postgresql+psycopg://finguard_prototype@127.0.0.1:55461/postgres"
        "?options=-csearch_path%3Dfinguard_04t_head_0123456789"
    )
    assert validate_url(url) == "finguard_04t_head_0123456789"
    with pytest.raises(ValueError):
        validate_url(url.replace("finguard_04t_head_0123456789", "public"))
