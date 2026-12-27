"""Full disposable-schema restore, staged archive transition and replay parity."""

import json
import os
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from backend.tests.integration.historical_target_guard import (
    validate_historical_url,
    verify_historical_connection,
)
from backend.tests.integration.test_native_intelligence_04n import transfer, wallets
from sqlalchemy import create_engine, func, select, text
from sqlalchemy.orm import Session

from app.api.v1.schemas import TransactionCreate
from app.auth.permissions import Principal
from app.core.config import Settings
from app.events.broker import envelope_from_outbox
from app.events.contracts import EventEnvelope, serialize_event
from app.ledger.posting import post_transfer, wallet_balance_minor
from app.models import Account, JournalEntry, JournalLine, OutboxEvent, Transaction, User
from app.native_intelligence.archive_04p import (
    copy_cohort,
    stage_receipt_cleanup,
    verify_archive,
)
from app.native_intelligence.models import (
    NativeAccountHistory,
    NativeArchiveRecord,
    NativeInvestigation,
    NativeInvestigationFeedback,
    NativeProcessedEvent,
    NativeQuarantine,
    NativeRiskObservation,
    NativeStreamCursor,
)
from app.native_intelligence.reconciliation_04s_r2 import run_once
from app.native_intelligence.replay import rebuild
from app.native_intelligence.restore_04p_close import clone_functioning_schema
from app.native_intelligence.worker_v2 import process_message
from app.transactions.service import create_transaction

pytestmark = pytest.mark.integration


def _factory(db):
    return lambda: Session(db, expire_on_commit=False)


def _raw(db, event_id):
    with Session(db) as session:
        row = session.get(OutboxEvent, event_id)
        return serialize_event(envelope_from_outbox(row, row.correlation_id or row.id))


def _set_time(db, event_id, when):
    with Session(db) as session, session.begin():
        session.get(OutboxEvent, event_id).created_at = when
    return _raw(db, event_id)


def _usd_wallets(db):
    user_id, system_id, source_id, destination_id = (uuid4() for _ in range(4))
    with Session(db) as session, session.begin():
        session.add(
            User(
                id=user_id,
                email=f"04p-{user_id}@example.test",
                password_hash="fixture",
                role="customer",
                status="active",
            )
        )
        session.flush()
        for account_id, kind, owner in (
            (system_id, "asset", None),
            (source_id, "liability", user_id),
            (destination_id, "liability", user_id),
        ):
            session.add(
                Account(
                    id=account_id,
                    reference=f"04P-{account_id}",
                    currency="USD",
                    account_type=kind,
                    status="open",
                    owner_user_id=owner,
                )
            )
        session.flush()
        funding = Transaction(
            id=uuid4(),
            source_account_id=system_id,
            destination_account_id=source_id,
            amount_minor=50_000,
            currency="USD",
            status="posted",
        )
        session.add(funding)
        session.flush()
        post_transfer(
            session,
            transaction_id=funding.id,
            source_id=system_id,
            destination_id=source_id,
            amount_minor=50_000,
            currency="USD",
        )
    return (
        source_id,
        destination_id,
        Principal(
            user_id, "fixture@example.test", "customer", "active", uuid4(), datetime.now(UTC)
        ),
    )


def _transfer_currency(db, source, destination, principal, currency, amount):
    request = TransactionCreate(
        source_account_id=source,
        destination_account_id=destination,
        amount_minor=amount,
        currency=currency,
    )
    with Session(db, expire_on_commit=False) as session:
        response = create_transaction(
            session, request, str(uuid4()), Settings(_env_file=None), principal
        )
    assert response.response.body["status"] == "posted"
    tx_id = UUID(response.response.body["transaction_id"])
    with Session(db) as session:
        outbox = session.scalar(
            select(OutboxEvent).where(
                OutboxEvent.aggregate_id == tx_id, OutboxEvent.event_type == "transaction.posted"
            )
        )
        return serialize_event(envelope_from_outbox(outbox, outbox.correlation_id or outbox.id))


def _semantic_observations(db):
    with Session(db) as session:
        rows = session.scalars(
            select(NativeRiskObservation).order_by(
                NativeRiskObservation.event_id, NativeRiskObservation.revision
            )
        ).all()
        return {
            (str(row.event_id), row.revision): (
                row.features,
                row.indicators,
                row.reasons,
                row.heuristic_score,
                row.feature_contract_version,
                row.indicator_contract_version,
                row.retrospective,
                row.completeness,
            )
            for row in rows
        }


def _history(db):
    with Session(db) as session:
        rows = session.scalars(select(NativeAccountHistory)).all()
        return {(str(row.account_id), row.currency, row.direction): row.rows for row in rows}


def test_full_restore_archive_cleanup_and_replay():
    reference_url = os.getenv("FINGUARD_04P_CLOSE_REFERENCE_URL")
    restore_url = os.getenv("FINGUARD_04P_CLOSE_RESTORE_URL")
    if not reference_url or not restore_url:
        pytest.skip("fresh 04P-CLOSE reference and restore URLs required")
    source_expected = validate_historical_url(reference_url, "finguard_04p_close_reference_")
    target_expected = validate_historical_url(restore_url, "finguard_04p_close_restore_")
    if source_expected == target_expected:
        raise ValueError("reference and restore schemas must be distinct")
    reference, restored = (
        create_engine(reference_url, hide_parameters=True),
        create_engine(restore_url, hide_parameters=True),
    )
    with reference.connect() as connection:
        verify_historical_connection(connection, source_expected)
        source_schema = connection.scalar(text("SELECT current_schema()"))
    with restored.connect() as connection:
        verify_historical_connection(connection, target_expected)
        target_schema = connection.scalar(text("SELECT current_schema()"))
    assert source_schema.startswith("finguard_04p_close_reference_")
    assert target_schema.startswith("finguard_04p_close_restore_")
    ref_factory, restore_factory = _factory(reference), _factory(restored)
    in_source, in_destination, in_principal = wallets(reference)
    usd_source, usd_destination, usd_principal = _usd_wallets(reference)
    old = transfer(reference, in_source, in_destination, in_principal, 100)
    old_id = EventEnvelope.model_validate_json(old).event_id
    old = _set_time(reference, old_id, datetime.now(UTC) - timedelta(days=31))
    assert process_message(ref_factory, old) == "processed"
    current = transfer(reference, in_source, in_destination, in_principal, 200)
    assert process_message(ref_factory, current) == "processed"
    usd = _transfer_currency(reference, usd_source, usd_destination, usd_principal, "USD", 300)
    assert process_message(ref_factory, usd) == "processed"
    equal_first = transfer(reference, in_source, in_destination, in_principal, 125)
    equal_second = transfer(reference, in_source, in_destination, in_principal, 175)
    equal_second = _set_time(
        reference,
        EventEnvelope.model_validate_json(equal_second).event_id,
        EventEnvelope.model_validate_json(equal_first).occurred_at,
    )
    assert process_message(ref_factory, equal_first) == "processed"
    assert process_message(ref_factory, equal_second) == "quarantined_late"
    late = transfer(reference, in_source, in_destination, in_principal, 150)
    late = _set_time(
        reference,
        EventEnvelope.model_validate_json(late).event_id,
        EventEnvelope.model_validate_json(current).occurred_at - timedelta(seconds=1),
    )
    assert process_message(ref_factory, late) == "quarantined_late"
    first_recovery = run_once(ref_factory, max_events=20)
    assert first_recovery["status"] == "completed"
    assert first_recovery["retrospective_revisions"] >= 1
    with Session(reference) as session, session.begin():
        old_observation = session.scalar(
            select(NativeRiskObservation).where(
                NativeRiskObservation.event_id == old_id, NativeRiskObservation.revision == 1
            )
        )
        investigation = NativeInvestigation(
            transaction_id=old_observation.transaction_id,
            observation_id=old_observation.id,
            created_by=in_principal.id,
            status="active",
            revision=1,
        )
        session.add(investigation)
        session.flush()
        for revision, status in ((1, "investigating"), (2, "withdrawn")):
            session.add(
                NativeInvestigationFeedback(
                    investigation_id=investigation.id,
                    transaction_id=old_observation.transaction_id,
                    status=status,
                    revision=revision,
                    available_at=datetime.now(UTC),
                    recorded_by=in_principal.id,
                )
            )
    cutoff = datetime.now(UTC) - timedelta(days=30)
    archived = copy_cohort(ref_factory, [old_id], cutoff)
    manifest_id = UUID(archived["manifest_id"])
    assert archived["counts"]["feedback"] == 2
    # Full clone preserves schema constraints and every current financial/intelligence row.
    started = time.perf_counter()
    table_hashes = clone_functioning_schema(reference, source_schema, target_schema)
    restore_seconds = time.perf_counter() - started
    assert table_hashes["outbox_events"]["rows"] >= 6
    assert _semantic_observations(reference) == _semantic_observations(restored)
    assert _history(reference) == _history(restored)
    assert verify_archive(restore_factory, manifest_id)["sha256"] == archived["sha256"]
    with pytest.raises(RuntimeError, match="before commit"):
        stage_receipt_cleanup(
            restore_factory, manifest_id, allowed_schemas={target_schema}, fault="before_commit"
        )
    with Session(restored) as session:
        assert session.get(NativeProcessedEvent, old_id) is not None
    with pytest.raises(RuntimeError, match="after staged cleanup commit"):
        stage_receipt_cleanup(
            restore_factory, manifest_id, allowed_schemas={target_schema}, fault="after_commit"
        )
    assert (
        stage_receipt_cleanup(restore_factory, manifest_id, allowed_schemas={target_schema})[
            "removed_active_receipt_ids"
        ]
        == []
    )
    with Session(restored) as session:
        assert session.get(NativeProcessedEvent, old_id) is None
        before_revision = session.get(NativeStreamCursor, 1).revision
        before_count = session.scalar(select(func.count()).select_from(NativeRiskObservation))
    assert process_message(restore_factory, old) == "duplicate"
    with Session(restored) as session:
        assert session.get(NativeStreamCursor, 1).revision == before_revision
        assert (
            session.scalar(select(func.count()).select_from(NativeRiskObservation)) == before_count
        )
    started = time.perf_counter()
    reference_replay = rebuild(ref_factory, max_events=20)
    restored_replay = rebuild(restore_factory, max_events=20)
    replay_seconds = time.perf_counter() - started
    assert reference_replay["events"] == restored_replay["events"]
    assert _semantic_observations(reference) == _semantic_observations(restored)
    assert _history(reference) == _history(restored)
    # Same copied account IDs, independent service-generated transaction IDs.
    new_ref = transfer(reference, in_source, in_destination, in_principal, 80)
    new_restore = transfer(restored, in_source, in_destination, in_principal, 80)
    # The ordinary services generate distinct IDs and wall-clock occurrence
    # instants. Align only the disposable restored outbox timestamp so gap
    # features compare the same event-time input, while preserving both posts.
    new_restore = _set_time(
        restored,
        EventEnvelope.model_validate_json(new_restore).event_id,
        EventEnvelope.model_validate_json(new_ref).occurred_at,
    )
    assert process_message(ref_factory, new_ref) == "processed"
    assert process_message(restore_factory, new_restore) == "processed"
    ref_id = EventEnvelope.model_validate_json(new_ref).event_id
    restored_id = EventEnvelope.model_validate_json(new_restore).event_id
    with Session(reference) as session:
        a = session.scalar(
            select(NativeRiskObservation).where(NativeRiskObservation.event_id == ref_id)
        )
    with Session(restored) as session:
        b = session.scalar(
            select(NativeRiskObservation).where(NativeRiskObservation.event_id == restored_id)
        )
    assert a.features == b.features and a.indicators == b.indicators
    assert a.heuristic_score == b.heuristic_score
    for db in (reference, restored):
        with Session(db) as session:
            assert wallet_balance_minor(session, session.get(Account, in_source)) == 99170
            assert wallet_balance_minor(session, session.get(Account, in_destination)) == 830
            assert wallet_balance_minor(session, session.get(Account, usd_source)) == 49700
            assert wallet_balance_minor(session, session.get(Account, usd_destination)) == 300
            for entry in session.scalars(
                select(JournalEntry).where(JournalEntry.status == "posted")
            ):
                lines = session.scalars(
                    select(JournalLine).where(JournalLine.journal_entry_id == entry.id)
                ).all()
                assert sum(line.debit_minor for line in lines) == sum(
                    line.credit_minor for line in lines
                )
    original_before = _semantic_observations(reference)[(str(old_id), 1)]
    late_ref = transfer(reference, in_source, in_destination, in_principal, 60)
    late_restored = transfer(restored, in_source, in_destination, in_principal, 60)
    late_time = EventEnvelope.model_validate_json(new_ref).occurred_at - timedelta(seconds=1)
    late_ref = _set_time(reference, EventEnvelope.model_validate_json(late_ref).event_id, late_time)
    late_restored = _set_time(
        restored, EventEnvelope.model_validate_json(late_restored).event_id, late_time
    )
    assert process_message(ref_factory, late_ref) == "quarantined_late"
    assert process_message(restore_factory, late_restored) == "quarantined_late"
    with Session(reference) as session:
        assert session.get(NativeStreamCursor, 1).replay_required
    with Session(restored) as session:
        assert session.get(NativeStreamCursor, 1).replay_required
    ref_recovery = run_once(ref_factory, max_events=20)
    restored_recovery = run_once(restore_factory, max_events=20)
    assert ref_recovery["status"] == restored_recovery["status"] == "completed"
    assert ref_recovery["events"] == restored_recovery["events"]
    assert _semantic_observations(reference)[(str(old_id), 1)] == original_before
    assert _semantic_observations(restored)[(str(old_id), 1)] == original_before
    late_ref_id = EventEnvelope.model_validate_json(late_ref).event_id
    late_restored_id = EventEnvelope.model_validate_json(late_restored).event_id
    with Session(reference) as session:
        late_ref_observation = session.scalar(
            select(NativeRiskObservation)
            .where(NativeRiskObservation.event_id == late_ref_id)
            .order_by(NativeRiskObservation.revision.desc())
        )
        ref_cursor = session.get(NativeStreamCursor, 1)
        assert not ref_cursor.replay_required
    with Session(restored) as session:
        late_restored_observation = session.scalar(
            select(NativeRiskObservation)
            .where(NativeRiskObservation.event_id == late_restored_id)
            .order_by(NativeRiskObservation.revision.desc())
        )
        restored_cursor = session.get(NativeStreamCursor, 1)
        assert not restored_cursor.replay_required
        assert restored_cursor.revision == ref_cursor.revision
        assert session.scalar(select(func.count()).select_from(NativeQuarantine)) >= 2
    assert late_ref_observation.features == late_restored_observation.features
    assert late_ref_observation.indicators == late_restored_observation.indicators
    assert late_ref_observation.retrospective and late_restored_observation.retrospective
    with Session(restored) as session:
        cursor_before_conflict = session.get(NativeStreamCursor, 1).revision
        observation_count_before_conflict = session.scalar(
            select(func.count()).select_from(NativeRiskObservation)
        )
    conflict = json.loads(old)
    conflict["payload"]["amount_minor"] += 1
    assert process_message(restore_factory, json.dumps(conflict).encode()) == "quarantined_conflict"
    with Session(restored) as session:
        assert session.get(NativeStreamCursor, 1).revision == cursor_before_conflict
        assert session.scalar(select(func.count()).select_from(NativeRiskObservation)) == (
            observation_count_before_conflict
        )
        audit = session.scalar(
            select(NativeArchiveRecord).where(NativeArchiveRecord.event_id == old_id).limit(1)
        )
        audit_id = audit.event_id, audit.kind, audit.record_id
        original_payload = audit.payload
    with Session(restored) as session, session.begin():
        session.get(NativeArchiveRecord, audit_id).payload = {"corrupted_fixture": True}
    with pytest.raises(ValueError, match="archive record identity mismatch"):
        verify_archive(restore_factory, manifest_id)
    with Session(restored) as session, session.begin():
        session.get(NativeArchiveRecord, audit_id).payload = original_payload
    verify_archive(restore_factory, manifest_id)
    for db in (reference, restored):
        with Session(db) as session:
            assert wallet_balance_minor(session, session.get(Account, in_source)) == 99110
            assert wallet_balance_minor(session, session.get(Account, in_destination)) == 890
    receipt_dir = os.getenv("FINGUARD_04P_CLOSE_RECEIPT_DIR")
    if receipt_dir:
        path = Path(receipt_dir)
        path.mkdir(parents=True, exist_ok=True)
        (path / "recovery-result.json").write_text(
            json.dumps(
                {
                    "source_schema": source_schema,
                    "restored_schema": target_schema,
                    "table_hashes": table_hashes,
                    "archive_manifest": archived,
                    "restore_seconds": restore_seconds,
                    "replay_seconds": replay_seconds,
                    "replay_events": reference_replay["events"],
                    "archive_only_redelivery": "duplicate_without_state_or_observation_change",
                    "new_transfer_features_equal": True,
                    "late_after_restore": "quarantined_then_replayed_with_matching_features",
                    "archived_conflict": "quarantined_without_cursor_or_observation_change",
                    "archive_corruption": "hash_mismatch_detected_then_repaired",
                    "financial_reconciliation": (
                        "all posted journals balanced; INR 99170/830; USD 49700/300"
                    ),
                },
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )
    reference.dispose()
    restored.dispose()
