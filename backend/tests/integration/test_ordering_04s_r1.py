"""Disposable committed-service ordering and replay fixture."""

import os
from datetime import UTC, datetime

import pytest
from backend.tests.integration.historical_target_guard import (
    validate_historical_url,
    verify_historical_connection,
)
from backend.tests.integration.test_native_intelligence_04n import factory, transfer, wallets
from sqlalchemy import create_engine, func, select, text
from sqlalchemy.orm import Session

from app.events.broker import envelope_from_outbox
from app.events.contracts import EventEnvelope, serialize_event
from app.models import OutboxEvent
from app.native_intelligence.models import (
    NativeProcessedEvent,
    NativeRiskObservation,
    NativeStreamCursor,
)
from app.native_intelligence.replay import rebuild
from app.native_intelligence.worker_v2 import process_message


@pytest.mark.integration
def test_service_events_out_of_order_equal_time_and_replay():
    url = os.getenv("FINGUARD_04S_R1_TEST_DATABASE_URL")
    if not url:
        pytest.skip("fresh disposable 04S-R1 schema URL required")
    schema = validate_historical_url(url, "finguard_04s_r1_test_")
    db = create_engine(url, hide_parameters=True)
    with db.connect() as c:
        verify_historical_connection(c, schema)
        assert c.scalar(text("select current_schema()")).startswith("finguard_04s_r1_test_")
        assert c.scalar(text("select version_num from alembic_version")) == "010b04pc03"
    a, b, principal = wallets(db)
    c, d, other = wallets(db)
    early = transfer(db, a, b, principal, 100)
    late = transfer(db, c, d, other, 200)
    early_id = EventEnvelope.model_validate_json(early).event_id
    late_id = EventEnvelope.model_validate_json(late).event_id
    assert process_message(factory(db), late) == "processed"
    assert process_message(factory(db), early) == "quarantined_late"
    assert process_message(factory(db), late) == "duplicate"
    with Session(db) as s:
        first = s.scalar(
            select(NativeRiskObservation).where(NativeRiskObservation.event_id == late_id)
        )
        frozen_features = first.features.copy()
        assert s.get(NativeProcessedEvent, early_id).reason == "late_or_equal_time"
        assert s.get(NativeStreamCursor, 1).replay_required
    recovered = rebuild(factory(db), max_events=10)
    assert recovered["events"] == 2
    with Session(db) as s:
        assert s.scalar(select(func.count()).select_from(NativeRiskObservation)) == 3
        assert (
            s.scalar(
                select(NativeRiskObservation).where(
                    NativeRiskObservation.event_id == early_id,
                    NativeRiskObservation.retrospective.is_(True),
                )
            ).revision
            == 1
        )
        assert (
            s.scalar(
                select(NativeRiskObservation).where(
                    NativeRiskObservation.event_id == late_id,
                    NativeRiskObservation.revision == 1,
                )
            ).features
            == frozen_features
        )
        assert not s.get(NativeStreamCursor, 1).replay_required
    # Controlled timestamp equality exists only in this isolated fixture.
    equal_a = EventEnvelope.model_validate_json(transfer(db, a, b, principal, 300)).event_id
    equal_b = EventEnvelope.model_validate_json(transfer(db, c, d, other, 400)).event_id
    stamp = datetime.now(UTC)
    with Session(db) as s, s.begin():
        s.get(OutboxEvent, equal_a).created_at = stamp
        s.get(OutboxEvent, equal_b).created_at = stamp
    with Session(db) as s:

        def raw(event_id):
            row = s.get(OutboxEvent, event_id)
            return serialize_event(envelope_from_outbox(row, row.correlation_id or row.id))

        raw_a, raw_b = raw(equal_a), raw(equal_b)
    assert process_message(factory(db), raw_a) == "processed"
    assert process_message(factory(db), raw_b) == "quarantined_late"
    with Session(db) as s:
        assert s.get(NativeStreamCursor, 1).replay_required
        assert (
            s.scalar(
                select(func.count())
                .select_from(NativeRiskObservation)
                .where(NativeRiskObservation.event_id == equal_b)
            )
            == 0
        )
    db.dispose()
