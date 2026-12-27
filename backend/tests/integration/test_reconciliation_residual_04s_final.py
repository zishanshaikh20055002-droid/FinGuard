"""Residual recovery faults in fresh, explicitly disposable PostgreSQL schemas."""

import hashlib
import json
import os
import threading
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from backend.tests.integration.historical_target_guard import (
    validate_historical_url,
    verify_historical_connection,
)
from backend.tests.integration.test_native_intelligence_04n import factory, transfer, wallets
from backend.tests.integration.test_native_recovery_04p_close import _set_time
from sqlalchemy import create_engine, func, select, text
from sqlalchemy.orm import Session

from app.events.broker import envelope_from_outbox
from app.events.contracts import EventEnvelope
from app.ledger.posting import wallet_balance_minor
from app.models import Account, JournalEntry, JournalLine, OutboxEvent, Transaction
from app.native_intelligence.archive_04p import copy_cohort, stage_receipt_cleanup, verify_archive
from app.native_intelligence.contracts import NativeEvent
from app.native_intelligence.engine import NativeShadowEngine
from app.native_intelligence.models import (
    NativeAccountHistory,
    NativeArchivedReceipt,
    NativeProcessedEvent,
    NativeQuarantine,
    NativeReconciliationRequest,
    NativeRiskObservation,
    NativeStreamCursor,
)
from app.native_intelligence.reconciliation_04s_r2 import run_once
from app.native_intelligence.worker import STREAM_IDENTITY
from app.native_intelligence.worker_v2 import process_message

pytestmark = pytest.mark.integration


def _receipt(name: str, value: dict) -> None:
    root = os.getenv("FINGUARD_04S_FINAL_EVIDENCE_DIR")
    if root:
        path = Path(root)
        path.mkdir(parents=True, exist_ok=True)
        (path / name).write_text(json.dumps(value, indent=2, default=str) + "\n")


def _db(env_name: str, prefix: str):
    url = os.getenv(env_name)
    if not url:
        pytest.skip(f"{env_name} requires a fresh disposable schema URL")
    verified_schema = validate_historical_url(url, prefix)
    db = create_engine(url, hide_parameters=True, pool_size=3, max_overflow=0)
    with db.connect() as connection:
        verify_historical_connection(connection, verified_schema)
        assert connection.scalar(text("select current_database()")) == "finguard_test"
        schema = connection.scalar(text("select current_schema()"))
        assert schema.startswith(prefix)
        assert connection.scalar(text("select version_num from alembic_version")) in {
            "010b04s2",
            "010b04er01b",
            "010b04pc03",
        }
    return db, schema


def _financial(db, event_ids, source, destination, source_initial, destination_initial):
    expected = 0
    with Session(db) as session:
        for event_id in event_ids:
            outbox = session.get(OutboxEvent, event_id)
            tx = session.get(Transaction, outbox.aggregate_id)
            expected += tx.amount_minor
            entries = session.scalars(
                select(JournalEntry).where(JournalEntry.transaction_id == tx.id)
            ).all()
            assert len(entries) == 1 and entries[0].status == "posted"
            lines = session.scalars(
                select(JournalLine).where(JournalLine.journal_entry_id == entries[0].id)
            ).all()
            assert len(lines) == 2
            assert (
                sum(line.debit_minor for line in lines)
                == sum(line.credit_minor for line in lines)
                == tx.amount_minor
            )
        assert wallet_balance_minor(session, session.get(Account, source)) == (
            source_initial - expected
        )
        assert wallet_balance_minor(session, session.get(Account, destination)) == (
            destination_initial + expected
        )


def _balances(db, source, destination):
    with Session(db) as session:
        return (
            wallet_balance_minor(session, session.get(Account, source)),
            wallet_balance_minor(session, session.get(Account, destination)),
        )


def _financial_hash(db) -> str:
    with Session(db) as session:
        records = []
        for model in (Account, Transaction, JournalEntry, JournalLine, OutboxEvent):
            rows = [dict(row) for row in session.execute(select(model.__table__)).mappings()]
            records.append((model.__tablename__, sorted(rows, key=str)))
    payload = json.dumps(records, sort_keys=True, default=str).encode()
    return hashlib.sha256(payload).hexdigest()


def test_actual_test_owned_connection_termination_and_restart():
    db, _ = _db("FINGUARD_04S_FINAL_CONNECTION_URL", "finguard_04s_final_connection_")
    source, destination, principal = wallets(db)
    initial = _balances(db, source, destination)
    early = transfer(db, source, destination, principal, 100)
    later = transfer(db, source, destination, principal, 200)
    ids = [EventEnvelope.model_validate_json(raw).event_id for raw in (early, later)]
    financial_before = _financial_hash(db)
    assert process_message(factory(db), later) == "processed"
    assert process_message(factory(db), early) == "quarantined_late"
    with Session(db) as session:
        original = session.scalar(
            select(NativeRiskObservation).where(NativeRiskObservation.event_id == ids[1])
        )
        original_id, original_features = original.id, original.features.copy()
        before_observations = session.scalar(
            select(func.count()).select_from(NativeRiskObservation)
        )
    tag = "fg_final_" + uuid4().hex[:12]
    owned = create_engine(
        os.environ["FINGUARD_04S_FINAL_CONNECTION_URL"],
        hide_parameters=True,
        pool_size=1,
        max_overflow=0,
        connect_args={"application_name": tag},
    )
    entered, release = threading.Event(), threading.Event()
    result: list[dict] = []
    errors: list[BaseException] = []

    def barrier():
        entered.set()
        assert release.wait(5), "test barrier deadline"

    def attempt():
        try:
            result.append(run_once(factory(owned), owner="connection-fault", boundary_hook=barrier))
        except BaseException as error:
            errors.append(error)

    thread = threading.Thread(target=attempt, daemon=True)
    thread.start()
    try:
        ready = entered.wait(5)
        if not ready:
            with db.connect() as diagnostic:
                activity = (
                    diagnostic.execute(
                        text(
                            "select pid,application_name,state,wait_event_type,wait_event,"
                            "pg_blocking_pids(pid) blockers from pg_stat_activity "
                            "where datname=current_database() and application_name=:tag"
                        ),
                        {"tag": tag},
                    )
                    .mappings()
                    .all()
                )
            pytest.fail(
                f"recovery cursor barrier absent; thread={thread.is_alive()} "
                f"errors={errors!r} result={result!r} activity={activity!r}"
            )
        with db.connect() as connection:
            rows = (
                connection.execute(
                    text(
                        "select pid, application_name from pg_stat_activity "
                        "where datname=current_database() and application_name=:tag"
                    ),
                    {"tag": tag},
                )
                .mappings()
                .all()
            )
            assert len(rows) == 1 and rows[0]["application_name"] == tag
            owned_pid = rows[0]["pid"]
            assert connection.scalar(text("select pg_terminate_backend(:pid)"), {"pid": owned_pid})
    finally:
        release.set()
        thread.join(timeout=8)
    assert not thread.is_alive() and not errors, repr(errors)
    assert result[0]["status"] == "retryable", result
    with Session(db) as session:
        request = session.get(NativeReconciliationRequest, 1)
        assert request.status == "retryable" and request.attempt_count == 1
        assert session.get(NativeStreamCursor, 1).replay_required
        assert session.scalar(select(func.count()).select_from(NativeRiskObservation)) == (
            before_observations
        )
        assert session.get(NativeRiskObservation, original_id).features == original_features
    with Session(db) as session, session.begin():
        session.get(NativeReconciliationRequest, 1).next_retry_at = datetime.now(UTC) - timedelta(
            seconds=1
        )
    assert run_once(factory(db), owner="connection-restart")["status"] == "completed"
    assert run_once(factory(db), owner="duplicate-attempt")["status"] == "idle"
    with Session(db) as session:
        assert session.get(NativeReconciliationRequest, 1).status == "completed"
        assert session.scalar(select(func.count()).select_from(NativeProcessedEvent)) == 2
        assert session.scalar(select(func.count()).select_from(NativeRiskObservation)) == 3
        assert session.get(NativeRiskObservation, original_id).features == original_features
        assert not session.get(NativeStreamCursor, 1).replay_required
    _financial(db, ids, source, destination, *initial)
    assert _financial_hash(db) == financial_before
    _receipt(
        "connection-interruption.json",
        {
            "schema": db.url.query["options"].split("=")[-1],
            "terminated_owned_backend_pid": owned_pid,
            "tag": tag,
            "interrupted_attempt_status": result[0]["status"],
            "final_request_status": "completed",
            "receipts": 2,
            "observations": 3,
            "original_immutable": True,
            "financial_balances_and_journals": "verified",
            "financial_hash_unchanged": financial_before,
            "failure_kind": "actual_pg_terminate_backend_at_cursor_barrier",
        },
    )
    owned.dispose()
    db.dispose()


def test_archived_only_redelivery_during_cursor_held_recovery():
    db, schema = _db("FINGUARD_04S_FINAL_ARCHIVE_URL", "finguard_04p_close_restore_")
    source, destination, principal = wallets(db)
    initial = _balances(db, source, destination)
    base_time = datetime.now(UTC) - timedelta(seconds=10)
    old = transfer(db, source, destination, principal, 100)
    later = transfer(db, source, destination, principal, 200)
    late = transfer(db, source, destination, principal, 50)
    ids = [EventEnvelope.model_validate_json(raw).event_id for raw in (old, later, late)]
    old = _set_time(db, ids[0], base_time)
    later = _set_time(db, ids[1], base_time + timedelta(seconds=2))
    late = _set_time(db, ids[2], base_time + timedelta(seconds=1))
    financial_before = _financial_hash(db)
    assert process_message(factory(db), old) == "processed"
    assert process_message(factory(db), later) == "processed"
    archived = copy_cohort(
        factory(db), [ids[0]], datetime.now(UTC) + timedelta(days=1), engineering_fixture=True
    )
    manifest_id = UUID(archived["manifest_id"])
    assert verify_archive(factory(db), manifest_id)["sha256"] == archived["sha256"]
    assert stage_receipt_cleanup(factory(db), manifest_id, allowed_schemas={schema})[
        "removed_active_receipt_ids"
    ] == [str(ids[0])]
    assert process_message(factory(db), late) == "quarantined_late"
    with Session(db) as session:
        before = session.scalar(select(func.count()).select_from(NativeRiskObservation))
        original = session.scalar(
            select(NativeRiskObservation).where(NativeRiskObservation.event_id == ids[0])
        )
        original_id, original_features = original.id, original.features.copy()
        archive_fingerprint = session.get(NativeArchivedReceipt, ids[0]).fingerprint
    entered, release, started, finished = (
        threading.Event(),
        threading.Event(),
        threading.Event(),
        threading.Event(),
    )
    outcomes: dict[str, object] = {}

    def barrier():
        entered.set()
        assert release.wait(5), "archive test barrier deadline"

    def recover():
        outcomes["recovery"] = run_once(factory(db), owner="archive", boundary_hook=barrier)

    def redeliver():
        started.set()
        outcomes["delivery"] = process_message(factory(db), old)
        finished.set()

    recovery_thread = threading.Thread(target=recover, daemon=True)
    delivery_thread = threading.Thread(target=redeliver, daemon=True)
    recovery_thread.start()
    try:
        assert entered.wait(5), "recovery did not acquire cursor"
        delivery_thread.start()
        assert started.wait(2)
        assert not finished.wait(0.1), "redelivery bypassed cursor-held recovery"
    finally:
        release.set()
        recovery_thread.join(timeout=8)
        delivery_thread.join(timeout=8)
    assert not recovery_thread.is_alive() and not delivery_thread.is_alive()
    assert outcomes["recovery"]["status"] == "completed"
    assert outcomes["delivery"] == "duplicate"
    conflict = json.loads(old)
    conflict["payload"]["amount_minor"] += 1
    assert process_message(factory(db), json.dumps(conflict).encode()) == "quarantined_conflict"
    with Session(db) as session:
        assert session.get(NativeProcessedEvent, ids[0]) is None
        assert session.get(NativeArchivedReceipt, ids[0]).fingerprint == archive_fingerprint
        assert session.scalar(select(func.count()).select_from(NativeRiskObservation)) == before + 3
        assert session.get(NativeRiskObservation, original_id).features == original_features
        assert session.get(NativeReconciliationRequest, 1).status == "completed"
        assert session.scalar(select(func.count()).select_from(NativeQuarantine)) >= 1
        assert not session.get(NativeStreamCursor, 1).replay_required
        assert session.scalar(select(func.count()).select_from(NativeProcessedEvent)) == 2
        reference = NativeShadowEngine(stream_identity=STREAM_IDENTITY)
        available = datetime.now(UTC)
        events = []
        for event_id in ids:
            outbox = session.get(OutboxEvent, event_id)
            tx = session.get(Transaction, outbox.aggregate_id)
            journal = session.scalar(
                select(JournalEntry).where(JournalEntry.transaction_id == tx.id)
            )
            events.append(
                NativeEvent.from_verified_records(
                    envelope_from_outbox(outbox, outbox.correlation_id or outbox.id),
                    tx,
                    journal,
                    available_at=available,
                )
            )
        expected = {}
        for event in sorted(events, key=lambda item: (item.occurred_at, item.event_id)):
            for observation in reference.process_group([event], observed_at=available):
                expected[observation.event_id] = observation
        for event_id in ids:
            latest = session.scalar(
                select(NativeRiskObservation)
                .where(NativeRiskObservation.event_id == event_id)
                .order_by(NativeRiskObservation.revision.desc())
            )
            assert latest.features == expected[event_id].features
            assert latest.indicators == expected[event_id].indicators
        assert len(session.scalars(select(NativeAccountHistory)).all()) == 2
    assert verify_archive(factory(db), manifest_id)["sha256"] == archived["sha256"]
    _financial(db, ids, source, destination, *initial)
    assert _financial_hash(db) == financial_before
    _receipt(
        "archived-redelivery.json",
        {
            "schema": schema,
            "manifest_id": manifest_id,
            "manifest_sha256": archived["sha256"],
            "archived_only_event_id": ids[0],
            "redelivery_while_cursor_held": outcomes["delivery"],
            "conflicting_redelivery": "quarantined_conflict",
            "recovery_status": outcomes["recovery"]["status"],
            "unique_eligible_events": 3,
            "unique_latest_observations": 3,
            "original_immutable": True,
            "independent_feature_indicator_parity": True,
            "financial_balances_and_journals": "verified",
            "financial_hash_unchanged": financial_before,
        },
    )
    db.dispose()
