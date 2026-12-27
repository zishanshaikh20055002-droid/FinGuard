"""Opt-in isolated 04P archive copy and archived-only deduplication checks."""

import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID

import pytest
from backend.tests.integration.historical_target_guard import (
    validate_historical_url,
    verify_historical_connection,
)
from backend.tests.integration.test_native_intelligence_04n import transfer, wallets
from sqlalchemy import create_engine, func, select, text
from sqlalchemy.orm import Session

from app.events.contracts import EventEnvelope, event_fingerprint
from app.ledger.posting import wallet_balance_minor
from app.models import Account, JournalEntry, JournalLine
from app.native_intelligence.archive_04p import copy_cohort, restore_cohort, verify_archive
from app.native_intelligence.models import (
    NativeArchivedReceipt,
    NativeArchiveManifest,
    NativeArchiveRecord,
    NativeInvestigation,
    NativeInvestigationFeedback,
    NativeProcessedEvent,
    NativeQuarantine,
    NativeRiskObservation,
    NativeStreamCursor,
)
from app.native_intelligence.worker_v2 import process_message

pytestmark = pytest.mark.integration


def test_archive_faults_and_dedup():
    url = os.getenv("FINGUARD_04P_TEST_DATABASE_URL")
    if not url:
        pytest.skip("FINGUARD_04P_TEST_DATABASE_URL not configured")
    verified_schema = validate_historical_url(url, "finguard_04p_test_")
    db = create_engine(url, hide_parameters=True)
    with db.connect() as connection:
        verify_historical_connection(connection, verified_schema)
        assert connection.scalar(text("select current_schema() ")).startswith("finguard_04p_test_")
        assert connection.scalar(text("select version_num from alembic_version")) in {
            "010b04p",
            "010b04s2",
            "010b04er01b",
            "010b04pc03",
        }

    def factory():
        return Session(db, expire_on_commit=False)

    source, destination, principal = wallets(db)
    raw = transfer(db, source, destination, principal, 175)
    event = EventEnvelope.model_validate_json(raw)
    assert process_message(factory, raw) == "processed"
    with Session(db) as session:
        observation = session.scalar(
            select(NativeRiskObservation).where(NativeRiskObservation.event_id == event.event_id)
        )
        assert observation is not None
        observation_id = observation.id
    with Session(db) as session, session.begin():
        original = session.get(NativeRiskObservation, observation_id)
        revision_payload = {
            column.key: getattr(original, column.key)
            for column in NativeRiskObservation.__table__.columns
            if column.key not in ("id", "revision")
        }
        revision_payload["retrospective"] = True
        revision_payload["state_freshness"] = "engineering_fixture_replay"
        session.add(NativeRiskObservation(revision=2, **revision_payload))
        session.add(
            NativeQuarantine(
                event_id=event.event_id,
                fingerprint=event_fingerprint(event),
                reason="engineering_fixture_conflict",
            )
        )
        investigation = NativeInvestigation(
            transaction_id=event.aggregate_id,
            observation_id=observation_id,
            created_by=principal.id,
            status="active",
            revision=1,
        )
        session.add(investigation)
        session.flush()
        session.add(
            NativeInvestigationFeedback(
                investigation_id=investigation.id,
                transaction_id=event.aggregate_id,
                status="investigating",
                revision=1,
                available_at=datetime.now(UTC),
                recorded_by=principal.id,
            )
        )
        session.add(
            NativeInvestigationFeedback(
                investigation_id=investigation.id,
                transaction_id=event.aggregate_id,
                status="withdrawn",
                revision=2,
                available_at=datetime.now(UTC),
                recorded_by=principal.id,
            )
        )
    cutoff = datetime.now(UTC) + timedelta(days=1)
    with pytest.raises(RuntimeError, match="before archive commit"):
        copy_cohort(
            factory, [event.event_id], cutoff, engineering_fixture=True, fault="before_commit"
        )
    with Session(db) as session:
        assert session.scalar(select(func.count()).select_from(NativeArchiveManifest)) == 0
        assert session.get(NativeArchivedReceipt, event.event_id) is None
    with pytest.raises(RuntimeError, match="after archive commit"):
        copy_cohort(
            factory, [event.event_id], cutoff, engineering_fixture=True, fault="after_commit"
        )
    retry = copy_cohort(factory, [event.event_id], cutoff, engineering_fixture=True)
    assert retry["status"] == "already_committed"
    assert retry["counts"] == {
        "receipt": 1,
        "observation": 2,
        "quarantine": 1,
        "investigation": 1,
        "feedback": 2,
    }
    assert verify_archive(factory, UUID(retry["manifest_id"]))["sha256"] == retry["sha256"]
    from app.native_intelligence.archive_04p import stage_receipt_cleanup

    mid = UUID(retry["manifest_id"])
    with pytest.raises(ValueError, match="allowlist"):
        stage_receipt_cleanup(factory, mid, allowed_schemas=set())
    with pytest.raises(ValueError, match="restore target"):
        restore_cohort(factory, factory, mid)
    for kind in ("counts", "fingerprint"):
        with factory() as tmp, tmp.begin():
            row = (
                tmp.get(NativeArchiveManifest, mid)
                if kind == "counts"
                else tmp.get(NativeArchivedReceipt, event.event_id)
            )
            old = getattr(row, kind)
            setattr(row, kind, {} if kind == "counts" else "0" * 64)
        try:
            with pytest.raises(ValueError):
                verify_archive(factory, mid)
        finally:
            with factory() as tmp, tmp.begin():
                row = (
                    tmp.get(NativeArchiveManifest, mid)
                    if kind == "counts"
                    else tmp.get(NativeArchivedReceipt, event.event_id)
                )
                setattr(row, kind, old)
    restore_url = os.getenv("FINGUARD_04P_RESTORE_DATABASE_URL")
    if not restore_url:
        pytest.fail("FINGUARD_04P_RESTORE_DATABASE_URL required for restore qualification")
    verified_restore_schema = validate_historical_url(restore_url, "finguard_04p_restore_")
    restored_db = create_engine(restore_url, hide_parameters=True)
    with restored_db.connect() as connection:
        verify_historical_connection(connection, verified_restore_schema)
        assert connection.scalar(text("select current_schema() ")).startswith(
            "finguard_04p_restore_"
        )
        assert connection.scalar(text("select version_num from alembic_version")) in {
            "010b04p",
            "010b04s2",
            "010b04er01b",
            "010b04pc03",
        }

    def restored_factory():
        return Session(restored_db, expire_on_commit=False)

    restored = restore_cohort(factory, restored_factory, UUID(retry["manifest_id"]))
    assert restored["sha256"] == retry["sha256"]
    assert restore_cohort(factory, restored_factory, UUID(retry["manifest_id"])) == restored
    restored_db.dispose()
    with Session(db) as session:
        history_before = session.get(NativeStreamCursor, 1).revision
        observations_before = session.scalar(
            select(func.count()).select_from(NativeRiskObservation)
        )
        receipt_before = session.scalar(select(func.count()).select_from(NativeProcessedEvent))
        assert wallet_balance_minor(session, session.get(Account, source)) == 99825
        assert wallet_balance_minor(session, session.get(Account, destination)) == 175
        entry = session.scalar(
            select(JournalEntry).where(JournalEntry.transaction_id == event.aggregate_id)
        )
        lines = session.scalars(
            select(JournalLine).where(JournalLine.journal_entry_id == entry.id)
        ).all()
        assert sum(line.debit_minor for line in lines) == 175
        assert sum(line.credit_minor for line in lines) == 175
    assert process_message(factory, raw) == "duplicate"
    # Archive-only engineering identity proves lookup without deleting authority.
    second_raw = transfer(db, source, destination, principal, 100)
    second = EventEnvelope.model_validate_json(second_raw)
    with Session(db) as session, session.begin():
        session.add(
            NativeArchivedReceipt(
                event_id=second.event_id,
                transaction_id=second.aggregate_id,
                fingerprint=event_fingerprint(second),
                status="processed",
                occurred_at=second.occurred_at,
                payload={"engineering_fixture": True},
            )
        )
    assert process_message(factory, second_raw) == "duplicate"
    with Session(db) as session:
        assert session.get(NativeStreamCursor, 1).revision == history_before
        assert (
            session.scalar(select(func.count()).select_from(NativeRiskObservation))
            == observations_before
        )
        assert (
            session.scalar(select(func.count()).select_from(NativeProcessedEvent)) == receipt_before
        )
        assert wallet_balance_minor(session, session.get(Account, source)) == 99725
        assert wallet_balance_minor(session, session.get(Account, destination)) == 275
        assert session.scalar(select(func.count()).select_from(NativeArchiveRecord)) == 6
    receipt_dir = os.getenv("FINGUARD_04P_RECEIPT_DIR")
    if receipt_dir:
        path = Path(receipt_dir)
        path.mkdir(parents=True, exist_ok=True)
        (path / "archive-fault-and-dedup.json").write_text(
            json.dumps(
                {
                    "schema": db.url.query.get("options", "").removeprefix("-csearch_path="),
                    "cohort_event_id": str(event.event_id),
                    "manifest": retry,
                    "precommit_rollback": True,
                    "postcommit_retry_idempotent": True,
                    "archive_restore_manifest": restored,
                    "archive_only_engineering_identity": str(second.event_id),
                    "history_revision_unchanged_on_redelivery": True,
                    "observation_count_unchanged_on_redelivery": True,
                    "journal_debit_credit_minor": 175,
                    "final_source_balance_minor": 99725,
                    "final_destination_balance_minor": 275,
                },
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )
    db.dispose()
