"""Canonical outbox validation against an isolated PostgreSQL fixture."""

import hashlib
from datetime import UTC, datetime
from uuid import uuid4

import pytest
from sqlalchemy import insert, select
from sqlalchemy.orm import Session
from test_feature_projection import seed_posted_event

from app.events.contracts import EventEnvelope, serialize_event
from app.features.consumer import FeatureProjectionConsumer, consume_one
from app.features.fake_store import FakeFeatureStore
from app.models import EventInbox, FeatureEventQuarantine
from app.native_intelligence.models import NativeArchivedReceipt


def delivered(engine, raw, store):
    return FeatureProjectionConsumer(store).process_message(lambda: Session(engine), raw)


class Client:
    def __init__(self, raw):
        self.raw = raw
        self.acknowledged = False

    def poll(self, _timeout):
        return self

    def error(self):
        return None

    def value(self):
        return self.raw

    def partition(self):
        return 0

    def offset(self):
        return 0

    def commit(self, **_kwargs):
        self.acknowledged = True


@pytest.mark.parametrize(
    "kind",
    [
        "unknown",
        "extra",
        "amount",
        "currency",
        "source",
        "destination",
        "aggregate",
        "event_type",
        "status",
        "schema",
        "timestamp",
        "correlation",
    ],
)
def test_invalid_envelope_no_projection_receipt_or_ack(pg_engine, kind):
    eid, tx, source, dest, raw = seed_posted_event(pg_engine)
    event = EventEnvelope.model_validate_json(raw)
    payload = dict(event.payload)
    fields = {}
    if kind == "unknown":
        fields["event_id"] = uuid4()
    if kind == "extra":
        payload["additional"] = "synthetic"
    if kind == "amount":
        payload["amount_minor"] = 9999
    if kind == "currency":
        payload["currency"] = "USD"
    if kind == "source":
        payload["source_account_id"] = str(uuid4())
    if kind == "destination":
        payload["destination_account_id"] = str(uuid4())
    if kind == "aggregate":
        fields["aggregate_id"] = uuid4()
    if kind == "event_type":
        fields["event_type"] = "transaction.blocked"
    if kind == "status":
        payload["status"] = "failed"
    if kind == "schema":
        fields["schema_version"] = 2
    if kind == "timestamp":
        fields["occurred_at"] = datetime.now(UTC)
    if kind == "correlation":
        fields["correlation_id"] = uuid4()
    fields["payload"] = payload
    altered = event.model_copy(update=fields)
    store = FakeFeatureStore()
    client = Client(serialize_event(altered))
    assert consume_one(client, lambda: Session(pg_engine), FeatureProjectionConsumer(store))
    assert client.acknowledged
    with Session(pg_engine) as session:
        assert (
            session.scalar(
                select(FeatureEventQuarantine.id).where(
                    FeatureEventQuarantine.payload_sha256
                    == hashlib.sha256(b"bytes:" + serialize_event(altered)).hexdigest()
                )
            )
            is not None
        )
    assert store.get_metrics("v1")["events_processed_total"] == 0
    with Session(pg_engine) as session:
        assert (
            session.scalar(select(EventInbox.id).where(EventInbox.event_id == altered.event_id))
            is None
        )


def test_valid_duplicate_then_conflict(pg_engine):
    eid, _, _, _, raw = seed_posted_event(pg_engine)
    event = EventEnvelope.model_validate_json(raw)
    store = FakeFeatureStore()
    assert delivered(pg_engine, raw, store)
    assert not delivered(pg_engine, raw, store)
    with pytest.raises(ValueError, match="feature_event_outbox_mismatch"):
        delivered(
            pg_engine,
            serialize_event(event.model_copy(update={"payload": event.payload | {"extra": "x"}})),
            store,
        )
    assert store.get_metrics("v1")["events_processed_total"] == 1
    with Session(pg_engine) as session:
        assert (
            len(session.scalars(select(EventInbox.id).where(EventInbox.event_id == eid)).all()) == 1
        )


def test_insufficient_archived_receipt_does_not_replace_outbox(pg_engine):
    _, tx, _, _, raw = seed_posted_event(pg_engine)
    event = EventEnvelope.model_validate_json(raw).model_copy(update={"event_id": uuid4()})
    with pg_engine.begin() as connection:
        connection.execute(
            insert(NativeArchivedReceipt).values(
                event_id=event.event_id,
                transaction_id=tx,
                fingerprint="0" * 64,
                status="processed",
                occurred_at=event.occurred_at,
                payload={},
            )
        )
    store = FakeFeatureStore()
    client = Client(serialize_event(event))
    assert consume_one(client, lambda: Session(pg_engine), FeatureProjectionConsumer(store))
    assert client.acknowledged and store.get_metrics("v1")["events_processed_total"] == 0
    with Session(pg_engine) as session:
        assert (
            session.scalar(
                select(FeatureEventQuarantine.id).where(
                    FeatureEventQuarantine.reported_event_id == event.event_id,
                    FeatureEventQuarantine.reason == "archived_canonical_source_unavailable",
                )
            )
            is not None
        )
    with Session(pg_engine) as session:
        assert (
            session.scalar(select(EventInbox.id).where(EventInbox.event_id == event.event_id))
            is None
        )


def test_uncommitted_outbox_is_not_canonical(pg_engine):
    from sqlalchemy import insert

    from app.models import OutboxEvent

    _, _, _, _, raw = seed_posted_event(pg_engine)
    event = EventEnvelope.model_validate_json(raw).model_copy(update={"event_id": uuid4()})
    store = FakeFeatureStore()
    with pg_engine.connect() as connection:
        transaction = connection.begin()
        connection.execute(
            insert(OutboxEvent).values(
                id=event.event_id,
                aggregate_type=event.aggregate_type,
                aggregate_id=event.aggregate_id,
                event_type=event.event_type,
                payload={"schema_version": event.schema_version, **event.payload},
                created_at=event.occurred_at,
                status="pending",
                attempt_count=0,
                correlation_id=event.correlation_id,
            )
        )
        try:
            with pytest.raises(ValueError, match="feature_event_outbox_missing"):
                delivered(pg_engine, serialize_event(event), store)
        finally:
            transaction.rollback()
    assert store.get_metrics("v1")["events_processed_total"] == 0
    with Session(pg_engine) as session:
        assert (
            session.scalar(select(EventInbox.id).where(EventInbox.event_id == event.event_id))
            is None
        )


def test_source_lock_prevents_change_during_projection(pg_engine):
    import threading

    from sqlalchemy import text, update
    from sqlalchemy.exc import OperationalError

    from app.models import OutboxEvent

    eid, _, _, _, raw = seed_posted_event(pg_engine)
    entered, release = threading.Event(), threading.Event()
    errors = []

    class BlockingStore(FakeFeatureStore):
        def apply_event(self, event, fingerprint, version="v1"):
            entered.set()
            if not release.wait(5):
                raise RuntimeError("barrier timeout")
            return super().apply_event(event, fingerprint, version)

    store = BlockingStore()

    def consume():
        try:
            delivered(pg_engine, raw, store)
        except Exception as exc:
            errors.append(type(exc).__name__)

    worker = threading.Thread(target=consume)
    worker.start()
    try:
        assert entered.wait(5)
        with pytest.raises(OperationalError):
            with pg_engine.begin() as connection:
                connection.execute(text("SET LOCAL lock_timeout = '200ms'"))
                connection.execute(
                    update(OutboxEvent).where(OutboxEvent.id == eid).values(status="pending")
                )
    finally:
        release.set()
        worker.join(5)
    assert not worker.is_alive() and not errors
    with Session(pg_engine) as session:
        assert session.scalar(select(EventInbox.id).where(EventInbox.event_id == eid)) is not None
    assert store.get_metrics("v1")["events_processed_total"] == 1


def test_malformed_envelope_is_not_acknowledged(pg_engine):
    store = FakeFeatureStore()
    client = Client(b"not-json")
    assert consume_one(client, lambda: Session(pg_engine), FeatureProjectionConsumer(store))
    assert client.acknowledged
    with Session(pg_engine) as session:
        assert (
            session.scalar(
                select(FeatureEventQuarantine.id).where(
                    FeatureEventQuarantine.reason == "malformed_envelope"
                )
            )
            is not None
        )
    assert store.get_metrics("v1")["events_processed_total"] == 0
