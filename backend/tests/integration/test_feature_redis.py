"""Optional tests against a configured real Redis server; never use FakeFeatureStore here."""

import os
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from urllib.parse import urlsplit
from uuid import uuid4

import pytest

pytestmark = pytest.mark.redis_integration


@pytest.fixture
def redis_store(request):
    from backend.tests.integration.service_safety import verify_batch56_redis
    from sqlalchemy.orm import Session

    from app.core.config import get_settings
    from app.features.provisioning import initialize_from_settings
    from app.features.service import _redis_store, feature_store

    container = os.getenv("FG_DISPOSABLE_REDIS_CONTAINER_ID")
    if not container:
        pytest.skip("verified per-test disposable Redis container required")
    port = verify_batch56_redis(container)
    settings = get_settings()
    if not all((settings.redis_url, settings.redis_writer_url, settings.redis_provisioning_url)):
        pytest.skip("Three authenticated Redis identities are required")
    for url in (settings.redis_url, settings.redis_writer_url, settings.redis_provisioning_url):
        parsed = urlsplit(url)
        if parsed.hostname != "127.0.0.1" or parsed.port != port or parsed.path not in ("", "/0"):
            raise RuntimeError("Redis credentials do not match verified container")
    pg_engine = request.getfixturevalue("pg_engine")
    with pg_engine.connect() as connection:
        schema = connection.exec_driver_sql("select current_schema()").scalar_one()
    assert initialize_from_settings(lambda: Session(pg_engine), settings, schema=schema) == (
        "fresh_v1_initialized"
    )
    writer = feature_store(settings, role="writer")
    reader = feature_store(settings, role="reader")

    class FixedFixture:
        writer_store = writer
        reader_store = reader
        client = writer.client
        key_prefix = writer.key_prefix
        apply_event = writer.apply_event
        _account_keys = writer._account_keys
        get_events = reader.get_events
        get_metrics = reader.get_metrics

    try:
        yield FixedFixture()
    finally:
        writer.close()
        reader.close()
        _redis_store.cache_clear()


def test_real_redis_atomic_dedup_two_account_update_and_version_isolation(redis_store):
    from app.features.schemas import FeatureEvent

    source, destination = uuid4(), uuid4()
    event = FeatureEvent(
        event_id=uuid4(),
        occurred_at=datetime.now(UTC) - timedelta(seconds=2),
        source_account_id=source,
        destination_account_id=destination,
        amount_minor=777,
        currency="INR",
    )
    assert redis_store.apply_event(event, "fingerprint-1", "v1") == "applied"
    assert redis_store.apply_event(event, "fingerprint-1", "v1") == "duplicate"
    with pytest.raises(ValueError, match="payload_mismatch"):
        redis_store.apply_event(event, "fingerprint-2", "v1")
    assert redis_store.get_events(source, "INR", datetime.now(UTC), "v1") == [event]
    assert redis_store.get_events(destination, "INR", datetime.now(UTC), "v1") == [event]
    assert redis_store.get_events(source, "USD", datetime.now(UTC), "v1") == []
    assert redis_store.get_events(source, "INR", datetime.now(UTC), "v2") == []
    assert redis_store.get_metrics("v1")["events_processed_total"] == 1
    assert redis_store.get_metrics("v1")["duplicate_events_total"] == 1
    from app.features.calculator import calculate_account_features

    as_of = datetime.now(UTC)
    values = calculate_account_features(source, "INR", as_of, [event])
    assert values["outgoing_amount_minor_7d"] == 777


def test_live_redis_concurrent_projection_and_preflight_failure_are_atomic(redis_store):
    from app.features.schemas import FeatureEvent

    source, destination = uuid4(), uuid4()
    events = [
        FeatureEvent(
            event_id=uuid4(),
            occurred_at=datetime.now(UTC) - timedelta(seconds=20 - index),
            source_account_id=source,
            destination_account_id=destination,
            amount_minor=100 + index,
            currency="INR",
        )
        for index in range(16)
    ]
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(
            pool.map(
                lambda event: redis_store.apply_event(event, f"fp-{event.event_id}", "v1"),
                events,
            )
        )
    assert results == ["applied"] * len(events)
    source_events = redis_store.get_events(source, "INR", datetime.now(UTC), "v1")
    destination_events = redis_store.get_events(destination, "INR", datetime.now(UTC), "v1")
    assert {event.event_id for event in source_events} == {event.event_id for event in events}
    assert {event.event_id for event in destination_events} == {event.event_id for event in events}

    invalid_source = uuid4()
    invalid = FeatureEvent(
        event_id=uuid4(),
        occurred_at=datetime.now(UTC),
        source_account_id=invalid_source,
        destination_account_id=destination,
        amount_minor=999,
        currency="INR",
    )
    source_key, _, _ = redis_store._account_keys(invalid_source, "INR", "v1")
    redis_store.client.hset(source_key, "synthetic", "wrong-type")
    with pytest.raises(RuntimeError, match="key_type_mismatch"):
        redis_store.apply_event(invalid, f"fp-{invalid.event_id}", "v1")
    assert (
        redis_store.client.hget(f"{redis_store.key_prefix}:v1:dedup", str(invalid.event_id)) is None
    )
    assert invalid.event_id not in {
        event.event_id
        for event in redis_store.get_events(destination, "INR", datetime.now(UTC), "v1")
    }


def test_live_redis_point_in_time_windows_and_online_offline_parity(redis_store):
    from app.features.calculator import calculate_account_features
    from app.features.schemas import FeatureEvent

    account = uuid4()
    as_of = datetime.now(UTC).replace(microsecond=0)
    boundaries = (
        timedelta(seconds=60),
        timedelta(minutes=15),
        timedelta(minutes=60),
        timedelta(hours=24),
        timedelta(days=7),
    )
    events = []
    for index, boundary in enumerate(boundaries):
        counterparty = uuid4()
        events.append(
            FeatureEvent(
                event_id=uuid4(),
                occurred_at=as_of - boundary,
                source_account_id=account,
                destination_account_id=counterparty,
                amount_minor=100 + index,
                currency="INR",
            )
        )
        events.append(
            FeatureEvent(
                event_id=uuid4(),
                occurred_at=as_of - boundary + timedelta(seconds=1),
                source_account_id=counterparty,
                destination_account_id=account,
                amount_minor=200 + index,
                currency="INR",
            )
        )
    events.extend(
        [
            FeatureEvent(
                event_id=uuid4(),
                occurred_at=as_of,
                source_account_id=account,
                destination_account_id=uuid4(),
                amount_minor=999,
                currency="INR",
            ),
            FeatureEvent(
                event_id=uuid4(),
                occurred_at=as_of - timedelta(days=8),
                source_account_id=account,
                destination_account_id=uuid4(),
                amount_minor=888,
                currency="INR",
            ),
            FeatureEvent(
                event_id=uuid4(),
                occurred_at=as_of - timedelta(seconds=5),
                source_account_id=account,
                destination_account_id=uuid4(),
                amount_minor=777,
                currency="USD",
            ),
        ]
    )
    for event in reversed(events):
        redis_store.apply_event(event, f"fp-{event.event_id}", "v1")

    expected_ids = {
        event.event_id
        for event in events
        if event.currency == "INR" and as_of - timedelta(days=7) <= event.occurred_at < as_of
    }
    projected = redis_store.get_events(account, "INR", as_of, "v1")
    assert {event.event_id for event in projected} == expected_ids
    assert redis_store.get_events(account, "USD", as_of, "v1") == [
        event for event in events if event.currency == "USD"
    ]
    online = calculate_account_features(account, "INR", as_of, projected)
    offline = calculate_account_features(
        account, "INR", as_of, [event for event in events if event.currency == "INR"]
    )
    assert online == offline
    assert online["outgoing_transaction_count_60s"] == 1
    assert online["total_transaction_count_7d"] == len(expected_ids)
    assert online["unique_counterparties_24h"] == 4
    assert online["transaction_amount_variance_7d"] > 0


def test_live_redis_duplicate_fingerprint_survives_client_reconnect(redis_store):
    from app.core.config import get_settings
    from app.features.redis_store import RedisFeatureStore
    from app.features.schemas import FeatureEvent

    event = FeatureEvent(
        event_id=uuid4(),
        occurred_at=datetime.now(UTC),
        source_account_id=uuid4(),
        destination_account_id=uuid4(),
        amount_minor=123,
        currency="INR",
    )
    fingerprint = f"fp-{event.event_id}"
    assert redis_store.apply_event(event, fingerprint, "v1") == "applied"
    reconnected = RedisFeatureStore(
        get_settings().redis_writer_url, key_prefix=redis_store.key_prefix
    )
    reader = RedisFeatureStore(get_settings().redis_url, key_prefix=redis_store.key_prefix)
    try:
        assert reconnected.apply_event(event, fingerprint, "v1") == "duplicate"
        with pytest.raises(ValueError, match="payload_mismatch"):
            reconnected.apply_event(event, "changed-content", "v1")
        assert reader.get_metrics("v1")["events_processed_total"] == 1
        assert reader.get_metrics("v1")["duplicate_events_total"] == 1
    finally:
        reconnected.close()
        reader.close()


def test_live_redis_application_acl_rejects_admin_and_unrelated_key_access(redis_store):
    import redis

    with pytest.raises(redis.exceptions.ResponseError):
        redis_store.client.config_get("appendonly")
    with pytest.raises(redis.exceptions.ResponseError):
        redis_store.client.get("unrelated:acceptance:probe")


def test_native_postgresql_consumer_and_reader(redis_store, pg_engine):
    from backend.tests.integration.test_feature_projection import seed_posted_event
    from sqlalchemy import select
    from sqlalchemy.orm import Session

    from app.core.config import get_settings
    from app.features.consumer import FeatureProjectionConsumer
    from app.features.service import get_account_features
    from app.models import EventInbox

    event_id, _, source, _, raw = seed_posted_event(pg_engine)
    consumer = FeatureProjectionConsumer(redis_store.writer_store)
    assert consumer.process_message(lambda: Session(pg_engine), raw)
    assert not consumer.process_message(lambda: Session(pg_engine), raw)
    with Session(pg_engine) as session:
        assert session.scalar(
            select(EventInbox.id).where(
                EventInbox.event_id == event_id, EventInbox.consumer_name == consumer.name
            )
        )
    features = get_account_features(
        redis_store.reader_store, source, "INR", datetime.now(UTC), get_settings()
    )
    assert features.values["outgoing_amount_minor_7d"] == 1234
    assert features.freshness in ("fresh", "stale")
    other = get_account_features(
        redis_store.reader_store, uuid4(), "INR", datetime.now(UTC), get_settings()
    )
    assert other.values["outgoing_amount_minor_7d"] == 0
    assert other.freshness == "unknown"


def test_native_consumer_clean_restart_and_disconnection(redis_store, pg_engine):
    import subprocess
    import time

    import redis
    from backend.tests.integration.service_safety import verify_batch56_redis
    from backend.tests.integration.test_feature_projection import seed_posted_event
    from sqlalchemy import select
    from sqlalchemy.orm import Session

    from app.features.consumer import FeatureProjectionConsumer
    from app.models import EventInbox

    cid = os.environ["FG_DISPOSABLE_REDIS_CONTAINER_ID"]
    verify_batch56_redis(cid)
    consumer = FeatureProjectionConsumer(redis_store.writer_store)
    first_id, _, first_source, _, first_raw = seed_posted_event(pg_engine)
    assert consumer.process_message(lambda: Session(pg_engine), first_raw)
    second_id, _, second_source, _, second_raw = seed_posted_event(pg_engine)
    subprocess.run(
        ["docker", "exec", cid, "sh", "-c", "kill -TERM $(pidof redis-server)"],
        check=True,
        timeout=10,
    )
    for _ in range(50):
        result = subprocess.run(
            ["docker", "exec", cid, "sh", "-c", "pidof redis-server"],
            capture_output=True,
            timeout=5,
        )
        if result.returncode != 0:
            break
        time.sleep(0.1)
    else:
        pytest.fail("Redis did not stop")
    with pytest.raises((redis.exceptions.ConnectionError, redis.exceptions.TimeoutError)):
        consumer.process_message(lambda: Session(pg_engine), second_raw)
    with Session(pg_engine) as session:
        assert (
            session.scalar(
                select(EventInbox.id).where(
                    EventInbox.event_id == second_id, EventInbox.consumer_name == consumer.name
                )
            )
            is None
        )
    verify_batch56_redis(cid)
    subprocess.run(
        [
            "docker",
            "exec",
            "-d",
            cid,
            "redis-server",
            "--bind",
            "0.0.0.0",
            "--port",
            "6379",
            "--appendonly",
            "yes",
            "--aclfile",
            "/tmp/acl",
        ],
        check=True,
        timeout=10,
    )
    for _ in range(50):
        try:
            if redis_store.reader_store.client.ping():
                break
        except redis.exceptions.ConnectionError:
            time.sleep(0.1)
    else:
        pytest.fail("Redis did not restart")
    assert not consumer.process_message(lambda: Session(pg_engine), first_raw)
    assert consumer.process_message(lambda: Session(pg_engine), second_raw)
    assert not consumer.process_message(lambda: Session(pg_engine), second_raw)
    assert len(redis_store.get_events(first_source, "INR", datetime.now(UTC), "v1")) == 1
    assert len(redis_store.get_events(second_source, "INR", datetime.now(UTC), "v1")) == 1
    with Session(pg_engine) as session:
        assert session.scalar(
            select(EventInbox.id).where(
                EventInbox.event_id == first_id, EventInbox.consumer_name == consumer.name
            )
        )
        assert session.scalar(
            select(EventInbox.id).where(
                EventInbox.event_id == second_id, EventInbox.consumer_name == consumer.name
            )
        )


def test_native_consumer_network_interruption(redis_store, pg_engine):
    import subprocess

    import redis
    from backend.tests.integration.service_safety import verify_batch56_redis
    from backend.tests.integration.test_feature_projection import seed_posted_event
    from sqlalchemy import select
    from sqlalchemy.orm import Session

    from app.features.consumer import FeatureProjectionConsumer
    from app.models import EventInbox

    cid = os.environ["FG_DISPOSABLE_REDIS_CONTAINER_ID"]
    verify_batch56_redis(cid)
    consumer = FeatureProjectionConsumer(redis_store.writer_store)
    event_id, _, source, _, raw = seed_posted_event(pg_engine)
    subprocess.run(["docker", "pause", cid], check=True, timeout=10, capture_output=True)
    try:
        with pytest.raises((redis.exceptions.ConnectionError, redis.exceptions.TimeoutError)):
            consumer.process_message(lambda: Session(pg_engine), raw)
        with Session(pg_engine) as session:
            assert (
                session.scalar(
                    select(EventInbox.id).where(
                        EventInbox.event_id == event_id, EventInbox.consumer_name == consumer.name
                    )
                )
                is None
            )
    finally:
        subprocess.run(["docker", "unpause", cid], check=True, timeout=10, capture_output=True)
    verify_batch56_redis(cid)
    assert consumer.process_message(lambda: Session(pg_engine), raw)
    assert not consumer.process_message(lambda: Session(pg_engine), raw)
    assert len(redis_store.get_events(source, "INR", datetime.now(UTC), "v1")) == 1
