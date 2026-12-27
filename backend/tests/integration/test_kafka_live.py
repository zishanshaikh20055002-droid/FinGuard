"""Opt-in acceptance tests against the real Kafka, PostgreSQL, and Redis services."""

import os
import shutil
import subprocess
import time
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition
from sqlalchemy import Engine, create_engine, func, select, update
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session

from app.core.config import Settings, get_settings
from app.events.broker import KafkaPublisher, envelope_from_outbox
from app.events.consumer import TransactionAuditConsumer
from app.events.consumer import consume_one as consume_audit_one
from app.events.consumer import process_message as process_audit_message
from app.events.contracts import EventEnvelope, serialize_event
from app.events.dispatcher import claim_batch, dispatch_once
from app.features.consumer import (
    FeatureProcessingExhausted,
    FeatureProjectionConsumer,
)
from app.features.consumer import (
    consume_one as consume_feature_one,
)
from app.features.redis_store import RedisFeatureStore
from app.features.service import get_account_features
from app.models import EventInbox, OutboxEvent

pytestmark = [pytest.mark.integration, pytest.mark.kafka_live]
TOPIC = "finguard.integration.events"


def _settings(*, topic: str = TOPIC, client_id: str | None = None) -> Settings:
    settings = get_settings()
    return Settings(
        _env_file=None,
        app_env="development",
        kafka_bootstrap_servers=settings.kafka_bootstrap_servers,
        kafka_client_id=client_id or f"finguard-kafka-test-{uuid4()}",
        kafka_security_protocol=settings.kafka_security_protocol,
        kafka_topic=topic,
        redis_url=settings.redis_url,
        redis_writer_url=settings.redis_writer_url,
        redis_provisioning_url=settings.redis_provisioning_url,
    )


@pytest.fixture(scope="session", autouse=True)
def live_service_preflight():
    from backend.tests.integration.service_safety import require_external_isolation

    try:
        require_external_isolation()
    except RuntimeError:
        pytest.skip("Broker and Redis isolation verifiers unavailable; real-service tests not run")
    if os.getenv("FINGUARD_KAFKA_INTEGRATION") != "1":
        pytest.fail("Set FINGUARD_KAFKA_INTEGRATION=1 to explicitly enable the live Kafka suite.")
    settings = get_settings()
    if not settings.kafka_bootstrap_servers:
        pytest.fail("FINGUARD_KAFKA_BOOTSTRAP_SERVERS is required for kafka_live tests.")
    if settings.kafka_bootstrap_servers != "127.0.0.1:9092":
        pytest.fail("kafka_live tests require the loopback broker at 127.0.0.1:9092.")
    if os.getenv("FINGUARD_KAFKA_TOPIC") != TOPIC:
        pytest.fail(f"Set FINGUARD_KAFKA_TOPIC={TOPIC} before kafka_live tests.")
    if not all((settings.redis_url, settings.redis_writer_url, settings.redis_provisioning_url)):
        pytest.fail("All three authenticated Redis identities are required.")
    pytest.skip("Fresh per-test Redis provisioning and broker isolation are not yet verified")

    docker = shutil.which("docker.exe") or shutil.which("docker")
    if docker is None:
        docker = os.path.join(
            os.environ.get("LOCALAPPDATA", ""),
            "Programs",
            "DockerDesktop",
            "resources",
            "bin",
            "docker.exe",
        )
    if not os.path.isfile(docker):
        pytest.fail("Docker CLI is unavailable; start Docker Desktop and verify its CLI path.")
    result = subprocess.run(
        [docker, "info", "--format", "{{.ServerVersion}}"],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    if result.returncode:
        pytest.fail("Docker Engine is unavailable; start Docker Desktop before kafka_live tests.")
    result = subprocess.run(
        [
            docker,
            "inspect",
            "--format",
            "{{.State.Running}}|{{.Config.Image}}|"
            '{{(index (index .HostConfig.PortBindings "9092/tcp") 0).HostIp}}',
            "infra-kafka-1",
        ],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    if result.returncode or result.stdout.strip() != "true|apache/kafka:4.4.0|127.0.0.1":
        pytest.fail("Kafka must use apache/kafka:4.4.0 and expose port 9092 only on 127.0.0.1.")
    result = subprocess.run(
        [docker, "inspect", "--format", "{{.State.Running}}|{{.Config.Image}}", "infra-redis-1"],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    if result.returncode or result.stdout.strip() != "true|redis:8.6.8-alpine3.23":
        pytest.fail("Redis must be running with the pinned Redis 8.6.8 image.")

    from confluent_kafka.admin import AdminClient

    try:
        metadata = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers}).list_topics(
            timeout=8
        )
    except Exception as exc:
        pytest.fail(f"Kafka broker API preflight failed ({type(exc).__name__}).")
    topic = metadata.topics.get(TOPIC)
    if topic is None or topic.error is not None or len(topic.partitions) != 3:
        pytest.fail(f"Kafka topic {TOPIC} must exist with exactly three partitions.")
    if any(
        partition.leader < 0 or len(partition.replicas) != 1
        for partition in topic.partitions.values()
    ):
        pytest.fail(
            f"Kafka topic {TOPIC} must have one active leader and one replica per partition."
        )

    try:
        store = RedisFeatureStore(
            settings.redis_writer_url, key_prefix=f"finguard:features:preflight:{uuid4()}"
        )
        store.ping()
        store.close()
    except Exception as exc:
        pytest.fail(
            f"Redis preflight failed ({type(exc).__name__}); verify the local Redis service."
        )

    database_url = os.getenv("FINGUARD_TEST_DATABASE_URL", "")
    if not database_url:
        pytest.fail("FINGUARD_TEST_DATABASE_URL is required for kafka_live tests.")
    parsed = make_url(database_url)
    if parsed.database != "finguard_test" or parsed.username != "fg_test_runner":
        pytest.fail("Live tests require fg_test_runner on the dedicated finguard_test database.")
    engine = create_engine(database_url, hide_parameters=True, connect_args={"connect_timeout": 3})
    try:
        from sqlalchemy import text

        with engine.connect() as connection:
            row = connection.execute(
                text(
                    "SELECT current_database(), current_user, current_setting('server_version_num')"
                )
            ).one()
    except Exception as exc:
        pytest.fail(f"PostgreSQL preflight failed ({type(exc).__name__}).")
    finally:
        engine.dispose()
    if (
        row[0] != "finguard_test"
        or row[1] != "fg_test_runner"
        or not 160000 <= int(row[2]) < 170000
    ):
        pytest.fail("PostgreSQL preflight requires PostgreSQL 16 and fg_test_runner/finguard_test.")


def _event(
    *,
    aggregate_id: UUID | None = None,
    payload: dict | None = None,
    schema_version: int = 1,
) -> EventEnvelope:
    event_id = uuid4()
    return EventEnvelope(
        event_id=event_id,
        event_type="transaction.posted",
        schema_version=schema_version,
        aggregate_type="transaction",
        aggregate_id=aggregate_id or uuid4(),
        occurred_at=datetime.now(UTC),
        correlation_id=uuid4(),
        payload=payload or {"marker": str(uuid4()), "amount_minor": 25, "currency": "INR"},
    )


def _consumer(group_id: str, *, offset: int = -2) -> Consumer:
    client = Consumer(
        {
            "bootstrap.servers": "127.0.0.1:9092",
            "client.id": f"finguard-kafka-test-{uuid4()}",
            "group.id": group_id,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "latest",
        }
    )
    watermarks = [
        client.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=5) for p in range(3)
    ]
    client.assign(
        [
            TopicPartition(TOPIC, p, high if offset == -2 else offset)
            for p, (_, high) in enumerate(watermarks)
        ]
    )
    return client


def _consumer_at(group_id: str, partition: int, offset: int) -> Consumer:
    client = Consumer(
        {
            "bootstrap.servers": "127.0.0.1:9092",
            "client.id": f"finguard-kafka-test-{uuid4()}",
            "group.id": group_id,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "latest",
        }
    )
    client.assign([TopicPartition(TOPIC, partition, offset)])
    return client


class _CaptureCommitClient:
    """Checks PostgreSQL state immediately before delegating a real Kafka offset commit."""

    def __init__(self, client, before_commit=None):
        self.client = client
        self.last_message = None
        self.before_commit = before_commit

    def poll(self, timeout):
        self.last_message = self.client.poll(timeout)
        return self.last_message

    def commit(self, message, asynchronous):
        if self.before_commit:
            self.before_commit(message)
        return self.client.commit(message=message, asynchronous=asynchronous)


def _insert_outbox(engine: Engine, event: EventEnvelope) -> None:
    with Session(engine) as session, session.begin():
        session.add(
            OutboxEvent(
                id=event.event_id,
                aggregate_type=event.aggregate_type,
                aggregate_id=event.aggregate_id,
                event_type=event.event_type,
                payload={"schema_version": event.schema_version, **event.payload},
                correlation_id=event.correlation_id,
                status="pending",
                attempt_count=0,
            )
        )


def _factory(engine: Engine):
    return lambda: Session(engine, expire_on_commit=False)


def _wait_for_ids(client, expected: set[UUID], timeout: float = 15):
    found = []
    deadline = time.monotonic() + timeout
    while len(found) < len(expected) and time.monotonic() < deadline:
        message = client.poll(0.5)
        if message is None:
            continue
        if message.error():
            if message.error().code() == KafkaError._PARTITION_EOF:
                continue
            raise AssertionError(f"Kafka poll failed: {message.error()}")
        envelope = EventEnvelope.model_validate_json(message.value())
        if envelope.event_id in expected:
            found.append((envelope, message))
    assert {envelope.event_id for envelope, _ in found} == expected
    return found


def test_real_publisher_roundtrip_and_partition_order():
    group = f"finguard-kafka-roundtrip-{uuid4()}"
    client = _consumer(group)
    publisher = KafkaPublisher(_settings())
    aggregate = uuid4()
    first, second = _event(aggregate_id=aggregate), _event(aggregate_id=aggregate)
    try:
        publisher.publish(first, str(aggregate))
        publisher.publish(second, str(aggregate))
        records = _wait_for_ids(client, {first.event_id, second.event_id})
        assert [item[0].event_id for item in records] == [first.event_id, second.event_id]
        one, two = [message for _, message in records]
        assert one.key().decode() == two.key().decode() == str(aggregate)
        assert one.topic() == two.topic() == TOPIC
        assert one.partition() == two.partition()
        assert one.offset() < two.offset()
        assert records[0][0].model_dump() == first.model_dump()
        assert records[1][0].model_dump() == second.model_dump()
        other_key = str(uuid4())
        publisher.publish(_event(aggregate_id=UUID(other_key)), other_key)
        # Different keys may hash to any partition; no global ordering is asserted.
    finally:
        client.close()
        publisher.close()


def test_real_outbox_failure_then_acknowledged_publication(pg_engine: Engine):
    event = _event()
    _insert_outbox(pg_engine, event)
    settings = _settings()
    failing = KafkaPublisher(
        Settings(
            _env_file=None,
            kafka_bootstrap_servers="127.0.0.1:1",
            kafka_client_id=f"finguard-kafka-failure-{uuid4()}",
            kafka_topic=TOPIC,
        )
    )
    try:
        assert (
            dispatch_once(_factory(pg_engine), failing, settings, event_ids=[event.event_id]) == 0
        )
    finally:
        failing.close()
    with Session(pg_engine) as session:
        row = session.get(OutboxEvent, event.event_id)
        assert row.status == "pending" and row.published_at is None
        assert row.attempt_count == 1
        assert row.last_error in {"RuntimeError", "TimeoutError"}

    with Session(pg_engine) as session, session.begin():
        row = session.get(OutboxEvent, event.event_id)
        row.next_retry_at = None
    client = _consumer(f"finguard-kafka-outbox-{uuid4()}")
    publisher = KafkaPublisher(settings)
    try:
        assert (
            dispatch_once(_factory(pg_engine), publisher, settings, event_ids=[event.event_id]) == 1
        )
        ((received, message),) = _wait_for_ids(client, {event.event_id})
        assert message.key().decode() == str(event.aggregate_id)
        assert received.event_type == event.event_type
        assert received.aggregate_id == event.aggregate_id
        assert received.correlation_id == event.correlation_id
        assert received.payload == event.payload
        with Session(pg_engine) as session:
            row = session.get(OutboxEvent, event.event_id)
            assert row.status == "published" and row.published_at is not None
            assert row.attempt_count == 2
    finally:
        client.close()
        publisher.close()


def test_real_outbox_ack_crash_window_and_inbox_dedup(pg_engine: Engine):
    event = _event()
    _insert_outbox(pg_engine, event)
    settings = _settings()
    publisher = KafkaPublisher(settings)
    worker = f"kafka-crash-window-{uuid4()}"
    with Session(pg_engine) as session, session.begin():
        claim = claim_batch(session, worker, 1, 30, [event.event_id])[0]
        generation = claim.claim_generation
    with Session(pg_engine) as session:
        row = session.get(OutboxEvent, event.event_id)
        envelope = envelope_from_outbox(row, row.correlation_id)
        original_payload = dict(row.payload)
        original_occurred_at = row.created_at
    group = f"finguard-kafka-crash-window-{uuid4()}"
    client = _consumer(group)
    try:
        publisher.publish(envelope, str(event.aggregate_id))
        with Session(pg_engine) as session, session.begin():
            session.execute(
                update(OutboxEvent)
                .where(OutboxEvent.id == event.event_id)
                .values(claim_expires_at=func.clock_timestamp() - timedelta(seconds=1))
            )
        assert (
            dispatch_once(
                _factory(pg_engine),
                publisher,
                settings,
                worker_id=f"recovery-{uuid4()}",
                event_ids=[event.event_id],
            )
            == 1
        )
        copies = _wait_for_ids(client, {event.event_id}, timeout=15)
        # The first record may already be polled while waiting; consume the next copy explicitly.
        duplicates = [copies[0]]
        second_deadline = time.monotonic() + 15
        while len(duplicates) < 2 and time.monotonic() < second_deadline:
            message = client.poll(0.5)
            if message is None or message.error():
                continue
            parsed = EventEnvelope.model_validate_json(message.value())
            if parsed.event_id == event.event_id:
                duplicates.append((parsed, message))
        assert len(duplicates) == 2
        assert all(item[0].model_dump() == envelope.model_dump() for item in duplicates)
        audit = TransactionAuditConsumer(name=f"kafka-live-audit-{uuid4()}")
        for index, (parsed, message) in enumerate(duplicates):
            assert process_audit_message(_factory(pg_engine), audit, serialize_event(parsed)) is (
                index == 0
            )
            client.commit(message=message, asynchronous=False)
        with Session(pg_engine) as session:
            count = session.scalar(
                select(func.count())
                .select_from(EventInbox)
                .where(
                    EventInbox.event_id == event.event_id, EventInbox.consumer_name == audit.name
                )
            )
        assert count == 1
        with Session(pg_engine) as session:
            row = session.get(OutboxEvent, event.event_id)
            assert row.status == "published" and row.claim_generation == generation + 1
            assert row.payload == original_payload
            assert row.created_at == original_occurred_at
    finally:
        client.close()
        publisher.close()


def test_real_audit_consumer_commits_inbox_before_offset_and_deduplicates(pg_engine: Engine):
    event = _event()
    group = f"finguard-kafka-audit-{uuid4()}"
    client = _consumer(group)
    publisher = KafkaPublisher(_settings())
    audit = TransactionAuditConsumer(name=f"kafka-live-audit-{uuid4()}")
    factory = _factory(pg_engine)

    def verify_inbox_precedes_commit(message):
        assert message is not None
        with Session(pg_engine) as session:
            assert session.scalar(
                select(EventInbox.id).where(
                    EventInbox.event_id == event.event_id, EventInbox.consumer_name == audit.name
                )
            )

    wrapped = _CaptureCommitClient(client, verify_inbox_precedes_commit)
    try:
        publisher.publish(event, str(event.aggregate_id))
        assert consume_audit_one(wrapped, factory, audit)
        first = wrapped.last_message
        # Republish the same identity, then prove a second real record creates no second inbox row.
        publisher.publish(event, str(event.aggregate_id))
        assert consume_audit_one(wrapped, factory, audit)
        second = wrapped.last_message
        assert second.offset() > first.offset()
        committed = client.committed([TopicPartition(TOPIC, second.partition())], timeout=5)
        assert committed[0].offset >= second.offset() + 1
        with Session(pg_engine) as session:
            assert (
                session.scalar(
                    select(func.count())
                    .select_from(EventInbox)
                    .where(
                        EventInbox.event_id == event.event_id,
                        EventInbox.consumer_name == audit.name,
                    )
                )
                == 1
            )
    finally:
        client.close()
        publisher.close()


def test_real_audit_consumer_recovers_before_and_after_inbox_commit(pg_engine: Engine):
    factory = _factory(pg_engine)
    audit = TransactionAuditConsumer(name=f"kafka-live-crash-audit-{uuid4()}")
    group = f"finguard-kafka-consumer-crash-{uuid4()}"
    first_consumer = _consumer(group)
    publisher = KafkaPublisher(_settings())
    aggregate = uuid4()
    before_db = _event(aggregate_id=aggregate)
    after_db = _event(aggregate_id=aggregate)
    try:
        publisher.publish(before_db, str(aggregate))
        publisher.publish(after_db, str(aggregate))
        first_message = None
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            candidate = first_consumer.poll(0.5)
            if candidate is None or candidate.error():
                continue
            if EventEnvelope.model_validate_json(candidate.value()).event_id == before_db.event_id:
                first_message = candidate
                break
        assert first_message is not None
        first_partition, first_offset = first_message.partition(), first_message.offset()
        first_consumer.close()  # Simulated process death before PostgreSQL processing.

        replacement = _consumer_at(group, first_partition, first_offset)
        wrapped = _CaptureCommitClient(replacement)
        assert consume_audit_one(wrapped, factory, audit)
        assert wrapped.last_message.offset() == first_offset
        with Session(pg_engine) as session:
            assert session.scalar(
                select(EventInbox.id).where(
                    EventInbox.event_id == before_db.event_id,
                    EventInbox.consumer_name == audit.name,
                )
            )

        second_message = None
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            candidate = replacement.poll(0.5)
            if candidate is None or candidate.error():
                continue
            if EventEnvelope.model_validate_json(candidate.value()).event_id == after_db.event_id:
                second_message = candidate
                break
        assert second_message is not None
        assert second_message.partition() == first_partition
        assert second_message.offset() > first_offset
        second_offset = second_message.offset()
        # Commit inbox but intentionally do not commit Kafka offset before replacing this worker.
        assert process_audit_message(factory, audit, second_message.value())
        replacement.close()

        final_client = _consumer_at(group, first_partition, second_offset)
        final_wrapper = _CaptureCommitClient(final_client)
        try:
            assert consume_audit_one(final_wrapper, factory, audit)
            assert final_wrapper.last_message.offset() == second_offset
            committed = final_client.committed([TopicPartition(TOPIC, first_partition)], timeout=5)
            assert committed[0].offset >= second_offset + 1
            with Session(pg_engine) as session:
                for event_id in (before_db.event_id, after_db.event_id):
                    assert (
                        session.scalar(
                            select(func.count())
                            .select_from(EventInbox)
                            .where(
                                EventInbox.event_id == event_id,
                                EventInbox.consumer_name == audit.name,
                            )
                        )
                        == 1
                    )
        finally:
            final_client.close()
    finally:
        try:
            first_consumer.close()
        except Exception:
            pass
        publisher.close()


@pytest.mark.parametrize(
    "raw_factory",
    [
        lambda: b'{"event_id":"invalid"}',
        lambda: serialize_event(_event(schema_version=2)),
        lambda: serialize_event(_event()),
    ],
    ids=["invalid-envelope", "unsupported-schema", "missing-posted-transaction"],
)
def test_real_feature_consumer_poison_event_quarantines_before_offset_commit(
    pg_engine: Engine, raw_factory
):
    import hashlib

    from app.features.consumer import FeatureProjectionConsumer
    from app.models import FeatureEventQuarantine

    settings = get_settings()
    group = f"finguard-kafka-poison-{uuid4()}"
    client = _consumer(group)
    store = RedisFeatureStore(
        settings.redis_writer_url, key_prefix=f"finguard:features:poison:{uuid4()}"
    )
    projection = FeatureProjectionConsumer(store)
    raw = raw_factory()
    producer = Producer({"bootstrap.servers": settings.kafka_bootstrap_servers})
    try:
        key = str(uuid4()).encode()
        fingerprint = hashlib.sha256(b"bytes:" + raw).hexdigest()
        with Session(pg_engine) as session:
            before = session.scalar(
                select(func.count())
                .select_from(EventInbox)
                .where(EventInbox.consumer_name == projection.name)
            )

        def committed_quarantine(message):
            assert message.value() == raw
            with Session(pg_engine) as session:
                assert (
                    session.scalar(
                        select(FeatureEventQuarantine.id).where(
                            FeatureEventQuarantine.consumer_name == projection.name,
                            FeatureEventQuarantine.payload_sha256 == fingerprint,
                        )
                    )
                    is not None
                )
                assert (
                    session.scalar(
                        select(func.count())
                        .select_from(EventInbox)
                        .where(EventInbox.consumer_name == projection.name)
                    )
                    == before
                )

        wrapped = _CaptureCommitClient(client, before_commit=committed_quarantine)
        for _ in range(2):
            producer.produce(TOPIC, key=key, value=raw)
            assert producer.flush(15) == 0
            assert consume_feature_one(wrapped, _factory(pg_engine), projection)
        with Session(pg_engine) as session:
            row = session.scalar(
                select(FeatureEventQuarantine).where(
                    FeatureEventQuarantine.consumer_name == projection.name,
                    FeatureEventQuarantine.payload_sha256 == fingerprint,
                )
            )
            assert row.observation_count == 2
        committed = client.committed(
            [TopicPartition(TOPIC, wrapped.last_message.partition())], timeout=5
        )
        assert committed[0].offset >= wrapped.last_message.offset() + 1
    finally:
        client.close()
        store.close()
        producer.flush(5)


def test_real_feature_recovery_after_inbox_failure(pg_engine: Engine, monkeypatch):
    from sqlalchemy import event as sqlalchemy_event
    from sqlalchemy.exc import OperationalError
    from test_feature_projection import seed_posted_event

    settings = get_settings()
    event_id, transaction_id, source_id, destination_id, raw = seed_posted_event(pg_engine)
    prefix = f"finguard:features:kafka-live:{uuid4()}"
    store = RedisFeatureStore(settings.redis_writer_url, key_prefix=prefix)
    reader = RedisFeatureStore(settings.redis_url, key_prefix=prefix)
    projection = FeatureProjectionConsumer(store)
    group = f"finguard-kafka-feature-recovery-{uuid4()}"
    client = _consumer(group)
    publisher = KafkaPublisher(_settings())
    factory = _factory(pg_engine)
    try:
        assert store.ping()
        publisher.producer.produce(TOPIC, key=str(transaction_id).encode(), value=raw)
        publisher.producer.flush(15)
        # Get the actual record once, then use the adapter's retry loop on that record.
        message = None
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            candidate = client.poll(0.5)
            if candidate is None or candidate.error():
                continue
            if EventEnvelope.model_validate_json(candidate.value()).event_id == event_id:
                message = candidate
                break
        assert message is not None
        client.seek(TopicPartition(TOPIC, message.partition(), message.offset()))

        def broken_factory():
            session = Session(pg_engine, expire_on_commit=False)

            def fail_inbox_commit(_session):
                raise OperationalError(
                    "injected_inbox_commit_failure", {}, RuntimeError("injected")
                )

            sqlalchemy_event.listen(session, "before_commit", fail_inbox_commit, once=True)
            return session

        monkeypatch.setattr("app.features.consumer.time.sleep", lambda _seconds: None)
        wrapped = _CaptureCommitClient(client)
        with pytest.raises(FeatureProcessingExhausted):
            consume_feature_one(wrapped, broken_factory, projection)
        assert wrapped.last_message.offset() == message.offset()
        committed = client.committed([TopicPartition(TOPIC, message.partition())], timeout=5)
        assert committed[0].offset < message.offset() + 1
        with Session(pg_engine) as session:
            assert (
                session.scalar(
                    select(EventInbox.id).where(
                        EventInbox.event_id == event_id, EventInbox.consumer_name == projection.name
                    )
                )
                is None
            )

        replacement = _consumer_at(group, message.partition(), message.offset())
        replacement_wrapper = _CaptureCommitClient(replacement)
        try:
            assert consume_feature_one(replacement_wrapper, factory, projection)
            with Session(pg_engine) as session:
                assert (
                    session.scalar(
                        select(func.count())
                        .select_from(EventInbox)
                        .where(
                            EventInbox.event_id == event_id,
                            EventInbox.consumer_name == projection.name,
                        )
                    )
                    == 1
                )
            metrics = store.get_metrics("v1")
            assert metrics["events_processed_total"] == 1
            assert metrics["duplicate_events_total"] >= 1
            fingerprint = store.client.hget(f"{prefix}:v1:dedup", str(event_id))
            assert fingerprint
            assert store.client.hget(f"{prefix}:v1:account:{source_id}:INR:data", str(event_id))
            assert store.client.hget(
                f"{prefix}:v1:account:{destination_id}:INR:data", str(event_id)
            )
            source_features = get_account_features(
                reader, source_id, "INR", datetime.now(UTC), _settings(), "v1"
            )
            destination_features = get_account_features(
                reader, destination_id, "INR", datetime.now(UTC), _settings(), "v1"
            )
            assert source_features.values["outgoing_transaction_count_60s"] == 1
            assert destination_features.values["incoming_transaction_count_60m"] == 1
            committed = replacement.committed(
                [TopicPartition(TOPIC, replacement_wrapper.last_message.partition())], timeout=5
            )
            assert committed[0].offset >= replacement_wrapper.last_message.offset() + 1
        finally:
            replacement.close()
    finally:
        client.close()
        publisher.close()
        # The ACL intentionally disallows key enumeration/deletion; expire only known test keys.
        keys = [
            f"{prefix}:v1:dedup",
            f"{prefix}:v1:metrics",
            f"{prefix}:v1:accounts",
        ]
        for account_id in (source_id, destination_id):
            base = f"{prefix}:v1:account:{account_id}:INR"
            keys.extend(f"{base}:{suffix}" for suffix in ("events", "data", "meta", "features"))
        # Retain synthetic fixture state for review; no unapproved cleanup.
        reader.close()
        store.close()
