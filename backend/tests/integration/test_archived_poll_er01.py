"""ER-01 disposable reproduction of archived-only outbox page starvation."""

import os
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from backend.tests.integration.er01b_isolation import fresh_er01b_schema  # noqa: F401
from backend.tests.integration.historical_target_guard import (
    validate_historical_url,
    verify_historical_connection,
)
from backend.tests.integration.test_native_intelligence_04n import transfer, wallets
from backend.tests.integration.test_native_recovery_04p_close import _set_time
from sqlalchemy import create_engine, func, select, text
from sqlalchemy.orm import Session

from app.events.contracts import EventEnvelope, event_fingerprint
from app.ledger.posting import wallet_balance_minor
from app.models import Account, JournalEntry, JournalLine, OutboxEvent
from app.native_intelligence.archive_04p import (
    copy_cohort,
    stage_receipt_cleanup,
    verify_archive,
)
from app.native_intelligence.models import (
    NativeArchivedReceipt,
    NativeProcessedEvent,
    NativeQuarantine,
    NativeRiskObservation,
    NativeStreamCursor,
)
from app.native_intelligence.worker import poll_outbox_once
from app.native_intelligence.worker_v2 import process_message

pytestmark = pytest.mark.integration


def test_actual_archived_only_receipts_repeat_at_page_head():
    url = os.getenv("FINGUARD_04S_FINAL_ARCHIVE_URL")
    if not url:
        pytest.skip("FINGUARD_04S_FINAL_ARCHIVE_URL not configured")
    verified_schema = validate_historical_url(url, "finguard_04p_close_restore_")
    db = create_engine(url, hide_parameters=True, pool_size=2, max_overflow=0)
    with db.connect() as connection:
        verify_historical_connection(connection, verified_schema)
        identity = connection.execute(
            text(
                "SELECT current_database(), current_user, host(inet_server_addr()), "
                "inet_server_port(), current_setting('server_version_num'), current_schema()"
            )
        ).one()
        assert identity[:5] == (
            "finguard_test",
            "fg_test_owner",
            "127.0.0.1",
            connection.engine.url.port or 5432,
            "160016",
        )
        schema = identity[5]
        assert schema.startswith("finguard_04p_close_restore_")
        assert connection.scalar(text("SELECT version_num FROM alembic_version")) == "010b04pc03"

    def factory():
        return Session(db, expire_on_commit=False)

    source, destination, principal = wallets(db)
    old = datetime.now(UTC) - timedelta(days=40)
    archived_ids = []
    for index, amount in enumerate((110, 120)):
        raw = transfer(db, source, destination, principal, amount)
        event = EventEnvelope.model_validate_json(raw)
        raw = _set_time(db, event.event_id, old + timedelta(seconds=index))
        assert process_message(factory, raw) == "processed"
        archived_ids.append(event.event_id)

    copied = copy_cohort(factory, archived_ids, old + timedelta(days=1))
    manifest_id = UUID(copied["manifest_id"])
    verified = verify_archive(factory, manifest_id)
    removed = stage_receipt_cleanup(factory, manifest_id, allowed_schemas={schema})
    assert set(removed["removed_active_receipt_ids"]) == {str(i) for i in archived_ids}

    active_raw = transfer(db, source, destination, principal, 130)
    active_id = EventEnvelope.model_validate_json(active_raw).event_id
    assert process_message(factory, active_raw) == "processed"
    pending_raw = transfer(db, source, destination, principal, 140)
    pending_id = EventEnvelope.model_validate_json(pending_raw).event_id

    with factory() as session:
        cursor_before = session.get(NativeStreamCursor, 1).revision
        obs_before = session.scalar(select(func.count()).select_from(NativeRiskObservation))
        archived_before = {
            item.event_id: (item.fingerprint, item.status, item.payload)
            for item in session.scalars(select(NativeArchivedReceipt)).all()
        }
        assert session.get(NativeProcessedEvent, active_id).status == "processed"
        assert session.get(NativeProcessedEvent, pending_id) is None
        assert wallet_balance_minor(session, session.get(Account, source)) == 99_500
        assert wallet_balance_minor(session, session.get(Account, destination)) == 500
        for event_id in (*archived_ids, active_id, pending_id):
            outbox = session.get(OutboxEvent, event_id)
            entry = session.scalar(
                select(JournalEntry).where(JournalEntry.transaction_id == outbox.aggregate_id)
            )
            lines = session.scalars(
                select(JournalLine).where(JournalLine.journal_entry_id == entry.id)
            ).all()
            assert sum(line.debit_minor for line in lines) == sum(
                line.credit_minor for line in lines
            )

    # A page of archived-only events advances scanning, not completion.
    assert poll_outbox_once(factory, limit=2, state_backend="account") == {"duplicate": 2}
    assert poll_outbox_once(factory, limit=2, state_backend="account") == {"processed": 1}

    with factory() as session:
        assert session.get(NativeProcessedEvent, pending_id).status == "processed"
        assert session.get(NativeStreamCursor, 1).revision == cursor_before + 1
        assert (
            session.scalar(select(func.count()).select_from(NativeRiskObservation))
            == obs_before + 1
        )
        assert archived_before == {
            item.event_id: (item.fingerprint, item.status, item.payload)
            for item in session.scalars(select(NativeArchivedReceipt)).all()
        }
        assert session.get(NativeProcessedEvent, active_id).status == "processed"
    assert verify_archive(factory, manifest_id) == verified
    db.dispose()


def test_unverified_or_conflicting_archive_cannot_be_terminally_filtered():
    url = os.getenv("FINGUARD_04S_FINAL_ARCHIVE_URL")
    if not url:
        pytest.skip("FINGUARD_04S_FINAL_ARCHIVE_URL not configured")
    verified_schema = validate_historical_url(url, "finguard_04p_close_restore_")
    db = create_engine(url, hide_parameters=True, pool_size=2, max_overflow=0)
    with db.connect() as connection:
        verify_historical_connection(connection, verified_schema)
        identity = connection.execute(
            text(
                "SELECT current_database(), current_user, host(inet_server_addr()), "
                "inet_server_port(), current_setting('server_version_num'), current_schema()"
            )
        ).one()
        assert identity[:5] == (
            "finguard_test",
            "fg_test_owner",
            "127.0.0.1",
            connection.engine.url.port or 5432,
            "160016",
        )
        assert identity[5].startswith("finguard_04p_close_restore_")

    def factory():
        return Session(db, expire_on_commit=False)

    source, destination, principal = wallets(db)
    conflict_raw = transfer(db, source, destination, principal, 100)
    conflict = EventEnvelope.model_validate_json(conflict_raw)
    quarantine_raw = transfer(db, source, destination, principal, 200)
    quarantined = EventEnvelope.model_validate_json(quarantine_raw)
    with factory() as session, session.begin():
        for event, fingerprint, status in (
            (conflict, "0" * 64, "processed"),
            (quarantined, event_fingerprint(quarantined), "quarantined"),
        ):
            session.add(
                NativeArchivedReceipt(
                    event_id=event.event_id,
                    transaction_id=event.aggregate_id,
                    fingerprint=fingerprint,
                    status=status,
                    occurred_at=event.occurred_at,
                    payload={"fixture": "unverified_archive"},
                )
            )
    with factory() as session:
        observations_before = session.scalar(
            select(func.count()).select_from(NativeRiskObservation)
        )
        cursor_before = session.get(NativeStreamCursor, 1).revision
    assert process_message(factory, conflict_raw) == "quarantined_conflict"
    assert process_message(factory, quarantine_raw) == "duplicate"
    observed_statuses = set()
    for _ in range(10):
        observed_statuses.update(poll_outbox_once(factory, limit=2, state_backend="account"))
        if {"quarantined_conflict", "duplicate"}.issubset(observed_statuses):
            break
    assert {"quarantined_conflict", "duplicate"}.issubset(observed_statuses)
    with factory() as session:
        reasons = [r.reason for r in session.scalars(select(NativeQuarantine)).all()]
        assert "conflicting_archived_duplicate" in reasons
        assert session.get(NativeProcessedEvent, conflict.event_id) is None
        assert session.get(NativeProcessedEvent, quarantined.event_id) is None
        assert (
            session.scalar(select(func.count()).select_from(NativeRiskObservation))
            == observations_before
        )
        assert session.get(NativeStreamCursor, 1).revision == cursor_before
    db.dispose()
