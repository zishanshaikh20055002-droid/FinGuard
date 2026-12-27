"""Feature rejection evidence and acknowledgement ordering on disposable PostgreSQL."""

import hashlib
from uuid import uuid4

import pytest
from sqlalchemy import event, func, select, text, update
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session
from test_feature_projection import seed_posted_event
from test_feature_provenance_er10 import Client

from app.events.contracts import EventEnvelope, serialize_event
from app.features.consumer import (
    MAX_EVENT_BYTES,
    FeatureDisposition,
    FeatureProcessingExhausted,
    FeatureProjectionConsumer,
    consume_one,
)
from app.features.fake_store import FakeFeatureStore
from app.models import EventInbox, FeatureEventQuarantine, OutboxEvent


def bad_event(engine):
    _, _, _, _, raw = seed_posted_event(engine)
    envelope = EventEnvelope.model_validate_json(raw).model_copy(update={"event_id": uuid4()})
    return envelope, serialize_event(envelope)


def digest(raw):
    return hashlib.sha256(b"bytes:" + raw).hexdigest()


def quarantine(engine, raw):
    with Session(engine) as session:
        return session.scalar(
            select(FeatureEventQuarantine).where(
                FeatureEventQuarantine.payload_sha256 == digest(raw)
            )
        )


def test_commit_visible_before_ack_and_redelivery_after_ack_failure(pg_engine):
    envelope, raw = bad_event(pg_engine)
    store = FakeFeatureStore()
    consumer = FeatureProjectionConsumer(store)
    client = Client(raw)

    def fail_after_commit(**_kwargs):
        row = quarantine(pg_engine, raw)
        assert row is not None and row.observation_count == 1
        raise RuntimeError("simulated lost acknowledgement")

    client.commit = fail_after_commit
    with pytest.raises(RuntimeError, match="lost acknowledgement"):
        consume_one(client, lambda: Session(pg_engine), consumer)
    client = Client(raw)
    assert consume_one(client, lambda: Session(pg_engine), consumer)
    assert client.acknowledged and quarantine(pg_engine, raw).observation_count == 2
    assert store.get_metrics("v1")["events_processed_total"] == 0
    with Session(pg_engine) as session:
        assert (
            session.scalar(select(EventInbox.id).where(EventInbox.event_id == envelope.event_id))
            is None
        )


def test_same_reported_id_different_payload_keeps_distinct_evidence(pg_engine):
    envelope, raw1 = bad_event(pg_engine)
    raw2 = serialize_event(
        envelope.model_copy(update={"payload": envelope.payload | {"extra": "x"}})
    )
    consumer = FeatureProjectionConsumer(FakeFeatureStore())
    assert (
        consumer.handle_message(lambda: Session(pg_engine), raw1)
        is FeatureDisposition.TERMINAL_REJECTED
    )
    assert (
        consumer.handle_message(lambda: Session(pg_engine), raw2)
        is FeatureDisposition.TERMINAL_REJECTED
    )
    one, two = quarantine(pg_engine, raw1), quarantine(pg_engine, raw2)
    assert one.id != two.id and one.reported_event_id == two.reported_event_id == envelope.event_id


@pytest.mark.parametrize(
    "raw,reason",
    [(b"malformed", "malformed_envelope"), (b"x" * (MAX_EVENT_BYTES + 1), "oversized_envelope")],
)
def test_malformed_and_oversized_hash_only(pg_engine, raw, reason):
    store = FakeFeatureStore()
    client = Client(raw)
    assert consume_one(client, lambda: Session(pg_engine), FeatureProjectionConsumer(store))
    row = quarantine(pg_engine, raw)
    assert client.acknowledged and row.reason == reason and row.payload_size == len(raw)
    assert row.reported_event_id is None and store.get_metrics("v1")["events_processed_total"] == 0
    assert set(row.__table__.columns.keys()).isdisjoint({"payload", "raw", "body"})


def test_quarantine_commit_failure_never_acknowledges(pg_engine):
    _, raw = bad_event(pg_engine)
    client = Client(raw)

    def factory():
        session = Session(pg_engine)
        event.listen(
            session,
            "before_commit",
            lambda _: (_ for _ in ()).throw(RuntimeError("commit failure")),
        )
        return session

    with pytest.raises(RuntimeError, match="commit failure"):
        consume_one(client, factory, FeatureProjectionConsumer(FakeFeatureStore()))
    assert not client.acknowledged and quarantine(pg_engine, raw) is None


def test_transient_database_failure_not_quarantined(pg_engine, monkeypatch):
    from app.features import consumer as module

    _, raw = bad_event(pg_engine)
    client = Client(raw)
    monkeypatch.setattr(module.time, "sleep", lambda _: None)

    def unavailable():
        raise OperationalError("unavailable", {}, RuntimeError("offline"))

    with pytest.raises(FeatureProcessingExhausted):
        consume_one(client, unavailable, FeatureProjectionConsumer(FakeFeatureStore()))
    assert not client.acknowledged and quarantine(pg_engine, raw) is None


def test_cursor_lock_timeout_not_quarantined(pg_engine, monkeypatch):
    from app.features import consumer as module

    eid, _, _, _, raw = seed_posted_event(pg_engine)
    client = Client(raw)
    monkeypatch.setattr(module.time, "sleep", lambda _: None)

    def limited_session():
        session = Session(pg_engine)
        event.listen(
            session,
            "after_begin",
            lambda s, t, c: c.execute(text("SET LOCAL lock_timeout = '100ms'")),
        )
        return session

    with pg_engine.begin() as holder:
        holder.execute(update(OutboxEvent).where(OutboxEvent.id == eid).values(status="pending"))
        with pytest.raises(FeatureProcessingExhausted):
            consume_one(client, limited_session, FeatureProjectionConsumer(FakeFeatureStore()))
    assert not client.acknowledged and quarantine(pg_engine, raw) is None


def test_durable_invalid_state_is_not_success_receipt(pg_engine):
    envelope, raw = bad_event(pg_engine)
    store = FakeFeatureStore()
    consumer = FeatureProjectionConsumer(store)
    for _ in range(3):
        assert (
            consumer.handle_message(lambda: Session(pg_engine), raw)
            is FeatureDisposition.TERMINAL_REJECTED
        )
    row = quarantine(pg_engine, raw)
    assert (
        row.observation_count == 3
        and row.state == "open"
        and row.reason == "feature_event_outbox_missing"
    )
    with Session(pg_engine) as session:
        assert (
            session.scalar(
                select(func.count())
                .select_from(EventInbox)
                .where(EventInbox.event_id == envelope.event_id)
            )
            == 0
        )


def test_valid_new_and_duplicate_dispositions(pg_engine):
    _, _, _, _, raw = seed_posted_event(pg_engine)
    store = FakeFeatureStore()
    consumer = FeatureProjectionConsumer(store)
    assert consumer.handle_message(lambda: Session(pg_engine), raw) is FeatureDisposition.PROCESSED
    assert consumer.handle_message(lambda: Session(pg_engine), raw) is FeatureDisposition.DUPLICATE
    assert store.get_metrics("v1")["events_processed_total"] == 1
