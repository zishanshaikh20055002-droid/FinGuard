from unittest.mock import Mock

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy.exc import IntegrityError, OperationalError

from app.features.consumer import (
    MAX_PROCESSING_ATTEMPTS,
    FeatureProcessingExhausted,
    consume_one,
)


class _Message:
    def value(self):
        return b"test-event"

    def error(self):
        return None

    def partition(self):
        return 2

    def offset(self):
        return 17


class _Client:
    def __init__(self):
        self.commits = 0
        self.poll_calls = 0

    def poll(self, _timeout):
        self.poll_calls += 1
        return _Message()

    def commit(self, *, message, asynchronous):
        assert message is not None
        assert asynchronous is False
        self.commits += 1


def test_consumer_retries_transient_failure_then_commits(monkeypatch):
    from app.features import consumer as consumer_module

    monkeypatch.setattr(consumer_module.time, "sleep", lambda _seconds: None)
    projection = Mock()
    projection.process_message.side_effect = [ConnectionError("temporary"), True]
    client = _Client()

    assert consume_one(client, Mock(), projection)
    assert projection.process_message.call_count == 2
    assert client.commits == 1


def test_consumer_exhaustion_leaves_offset_uncommitted(monkeypatch):
    from app.features import consumer as consumer_module

    monkeypatch.setattr(consumer_module.time, "sleep", lambda _seconds: None)
    projection = Mock()
    projection.process_message.side_effect = ConnectionError("unavailable")
    client = _Client()

    with pytest.raises(FeatureProcessingExhausted, match="offset not committed"):
        consume_one(client, Mock(), projection)

    assert projection.process_message.call_count == MAX_PROCESSING_ATTEMPTS
    assert client.commits == 0
    assert client.poll_calls == 1


def test_consumer_does_not_retry_permanent_validation_failure(monkeypatch):
    from app.features import consumer as consumer_module

    monkeypatch.setattr(consumer_module.time, "sleep", lambda _seconds: None)
    projection = Mock()
    projection.process_message.side_effect = ValueError("invalid event")
    client = _Client()

    with pytest.raises(ValueError, match="invalid event"):
        consume_one(client, Mock(), projection)

    assert projection.process_message.call_count == 1
    assert client.commits == 0


def test_consumer_does_not_retry_unclassified_error(monkeypatch):
    from app.features import consumer as consumer_module

    monkeypatch.setattr(consumer_module.time, "sleep", lambda _seconds: None)
    projection = Mock()
    projection.process_message.side_effect = RuntimeError("unexpected bug")
    client = _Client()

    with pytest.raises(RuntimeError, match="unexpected bug"):
        consume_one(client, Mock(), projection)

    assert projection.process_message.call_count == 1
    assert client.commits == 0


def test_transient_database_and_wrapped_redis_errors_are_recognized():
    from app.features.consumer import _is_transient_processing_error

    database_error = OperationalError("database unavailable", {}, ConnectionError("offline"))
    redis_error = RuntimeError("feature_store_update_failed")
    redis_error.__cause__ = RedisConnectionError("redis unavailable")
    assert _is_transient_processing_error(database_error)
    assert _is_transient_processing_error(redis_error)


@pytest.mark.parametrize("kind", ["database", "redis"])
def test_consumer_retries_transient_database_and_redis_errors(monkeypatch, kind):
    from app.features import consumer as consumer_module

    monkeypatch.setattr(consumer_module.time, "sleep", lambda _seconds: None)
    if kind == "database":
        failure = OperationalError("database unavailable", {}, ConnectionError("offline"))
    else:
        failure = RuntimeError("feature_store_update_failed")
        failure.__cause__ = RedisConnectionError("redis unavailable")
    projection = Mock()
    projection.process_message.side_effect = [failure, True]
    client = _Client()

    assert consume_one(client, Mock(), projection)
    assert projection.process_message.call_count == 2
    assert client.commits == 1


def test_integrity_and_unclassified_failures_are_not_retried():
    from app.features.consumer import _is_transient_processing_error

    assert not _is_transient_processing_error(IntegrityError("bad row", {}, ValueError()))
    assert not _is_transient_processing_error(RuntimeError("unexpected"))


def test_retry_backoff_is_bounded(monkeypatch):
    from app.features import consumer as consumer_module

    delays = []
    monkeypatch.setattr(consumer_module.time, "sleep", delays.append)
    projection = Mock()
    projection.process_message.side_effect = ConnectionError("unavailable")

    with pytest.raises(FeatureProcessingExhausted):
        consume_one(_Client(), Mock(), projection)

    assert delays == [0.25, 0.5, 1.0, 2.0]
    assert max(delays) <= 2.0
