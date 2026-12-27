"""Disposable native reconciliation lifecycle and retrospective correctness."""

import os
from datetime import UTC, datetime, timedelta
from threading import Event, Thread

import pytest
from backend.tests.integration.test_native_intelligence_04n import factory, transfer, wallets
from sqlalchemy import create_engine, func, select, text
from sqlalchemy.orm import Session

from app.events.broker import envelope_from_outbox
from app.events.contracts import EventEnvelope
from app.models import JournalEntry, OutboxEvent, Transaction
from app.native_intelligence.contracts import NativeEvent
from app.native_intelligence.engine import NativeShadowEngine
from app.native_intelligence.models import (
    NativeProcessedEvent,
    NativeReconciliationRequest,
    NativeRiskObservation,
    NativeStreamCursor,
)
from app.native_intelligence.reconciliation_04s_r2 import claim, run_once
from app.native_intelligence.replay import rebuild
from app.native_intelligence.worker import STREAM_IDENTITY
from app.native_intelligence.worker_v2 import process_message


@pytest.mark.integration
def test_durable_claim_retry_fence_and_atomic_replay():
    url = os.getenv("FINGUARD_04S_R2_TEST_DATABASE_URL")
    if not url:
        pytest.skip("fresh disposable 04S-R2 schema URL required")
    db = create_engine(url, hide_parameters=True)
    with db.connect() as c:
        assert c.scalar(text("select current_schema()")).startswith("finguard_04s_r2_test_")
        assert c.scalar(text("select version_num from alembic_version")) in {
            "010b04s2",
            "010b04er01b",
            "010b04er11",
            "010b04pc01",
            "010b04pc02",
            "010b04pc03",
        }
    a, b, principal = wallets(db)
    early = transfer(db, a, b, principal, 100)
    later = transfer(db, a, b, principal, 200)
    early_id = EventEnvelope.model_validate_json(early).event_id
    later_id = EventEnvelope.model_validate_json(later).event_id
    assert process_message(factory(db), later) == "processed"
    assert process_message(factory(db), early) == "quarantined_late"
    with Session(db) as s:
        request = s.get(NativeReconciliationRequest, 1)
        assert request.status == "pending"
        assert request.trigger_event_ids == [str(early_id)]
        original = s.scalar(
            select(NativeRiskObservation).where(
                NativeRiskObservation.event_id == later_id,
                NativeRiskObservation.revision == 1,
            )
        )
        frozen = original.features.copy()
    failed = run_once(factory(db), owner="test-a", fault="before_corrected_commit")
    assert failed["status"] == "retryable"
    with Session(db) as s:
        assert s.scalar(select(func.count()).select_from(NativeRiskObservation)) == 1
    with Session(db) as s, s.begin():
        s.get(NativeReconciliationRequest, 1).next_retry_at = datetime.now(UTC) - timedelta(
            seconds=1
        )
    generation = claim(factory(db), "test-stale")
    with Session(db) as s, s.begin():
        s.get(NativeReconciliationRequest, 1).claim_expires_at = datetime.now(UTC) - timedelta(
            seconds=1
        )
    newer = claim(factory(db), "test-new")
    assert newer > generation
    with pytest.raises(RuntimeError, match="stale reconciliation claim"):
        rebuild(factory(db), max_events=1000, claim_generation=generation, claim_owner="test-stale")
    with Session(db) as s, s.begin():
        request = s.get(NativeReconciliationRequest, 1)
        request.claim_expires_at = datetime.now(UTC) - timedelta(seconds=1)
    completed = run_once(factory(db), owner="test-final", fault="after_corrected_commit")
    assert completed["status"] == "completed_prior"
    assert run_once(factory(db), owner="test-duplicate")["status"] == "idle"
    with Session(db) as s:
        request = s.get(NativeReconciliationRequest, 1)
        assert request.status == "completed"
        assert request.reconstructed_events == 2
        assert not s.get(NativeStreamCursor, 1).replay_required
        assert s.get(NativeProcessedEvent, early_id).status == "processed"
        first_recovered = s.scalar(
            select(NativeRiskObservation).where(NativeRiskObservation.event_id == early_id)
        )
        assert first_recovered.revision == 1 and first_recovered.retrospective
        assert (
            s.scalar(
                select(NativeRiskObservation).where(
                    NativeRiskObservation.event_id == later_id,
                    NativeRiskObservation.revision == 1,
                )
            ).features
            == frozen
        )
        assert s.scalar(select(func.count()).select_from(NativeRiskObservation)) == 3
        reference = NativeShadowEngine(stream_identity=STREAM_IDENTITY)
        for event_id in (early_id, later_id):
            row = s.get(OutboxEvent, event_id)
            tx = s.get(Transaction, row.aggregate_id)
            journal = s.scalar(select(JournalEntry).where(JournalEntry.transaction_id == tx.id))
            verified = NativeEvent.from_verified_records(
                envelope_from_outbox(row, row.correlation_id or row.id),
                tx,
                journal,
                available_at=datetime.now(UTC),
            )
            expected = reference.process_group([verified], observed_at=datetime.now(UTC))[0]
            latest = s.scalar(
                select(NativeRiskObservation)
                .where(NativeRiskObservation.event_id == event_id)
                .order_by(NativeRiskObservation.revision.desc())
            )
            assert latest.features == expected.features
            assert latest.indicators == expected.indicators
    # A financial transfer commits while cursor-first replay is held at a
    # deterministic barrier. Its intelligence worker waits and resumes later.
    second_early = transfer(db, a, b, principal, 300)
    second_later = transfer(db, a, b, principal, 400)
    assert process_message(factory(db), second_later) == "processed"
    assert process_message(factory(db), second_early) == "quarantined_late"
    with pytest.raises(RuntimeError, match="after durable request claim"):
        run_once(factory(db), owner="crashed-runner", fault="after_claim")
    with Session(db) as s, s.begin():
        request = s.get(NativeReconciliationRequest, 1)
        assert request.status == "running"
        request.claim_expires_at = datetime.now(UTC) - timedelta(seconds=1)
    entered, release, worker_started, competing_started = Event(), Event(), Event(), Event()
    outcomes = {}

    def barrier():
        entered.set()
        assert release.wait(5)

    def recovery():
        outcomes["recovery"] = run_once(factory(db), owner="race", boundary_hook=barrier)

    recovery_thread = Thread(target=recovery)
    recovery_thread.start()
    assert entered.wait(5)
    new_transfer = transfer(db, a, b, principal, 500)

    def worker():
        worker_started.set()
        outcomes["worker"] = process_message(factory(db), new_transfer)

    worker_thread = Thread(target=worker)
    worker_thread.start()
    assert worker_started.wait(5)
    assert worker_thread.is_alive()

    def competing_recovery():
        competing_started.set()
        outcomes["competing"] = run_once(factory(db), owner="race-competitor")

    competing_thread = Thread(target=competing_recovery)
    competing_thread.start()
    assert competing_started.wait(5)
    release.set()
    recovery_thread.join(10)
    worker_thread.join(10)
    competing_thread.join(10)
    assert not recovery_thread.is_alive() and not worker_thread.is_alive()
    assert not competing_thread.is_alive()
    assert outcomes["recovery"]["status"] == "completed"
    assert outcomes["worker"] == "processed"
    assert outcomes["competing"]["status"] == "idle"
    with Session(db) as s:
        assert s.get(NativeProcessedEvent, EventEnvelope.model_validate_json(new_transfer).event_id)
        assert s.get(NativeReconciliationRequest, 1).status == "completed"
        assert not s.get(NativeStreamCursor, 1).replay_required
    third_early = transfer(db, a, b, principal, 600)
    third_later = transfer(db, a, b, principal, 700)
    assert process_message(factory(db), third_later) == "processed"
    assert process_message(factory(db), third_early) == "quarantined_late"
    with Session(db) as s:
        before_bound = s.scalar(select(func.count()).select_from(NativeRiskObservation))
    assert run_once(factory(db), owner="bounded", max_events=1)["status"] == "operator_required"
    with Session(db) as s:
        assert s.get(NativeReconciliationRequest, 1).status == "operator_required"
        assert s.get(NativeStreamCursor, 1).replay_required
        assert s.scalar(select(func.count()).select_from(NativeRiskObservation)) == before_bound
    db.dispose()
