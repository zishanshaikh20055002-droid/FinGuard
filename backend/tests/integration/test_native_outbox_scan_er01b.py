"""Disposable actual-worker qualification for durable fair account outbox scanning."""

import os
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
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
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from app.events.contracts import EventEnvelope
from app.ledger.posting import wallet_balance_minor
from app.models import Account, JournalEntry, JournalLine, OutboxEvent
from app.native_intelligence.archive_04p import (
    copy_cohort,
    stage_receipt_cleanup,
    verify_archive,
)
from app.native_intelligence.models import (
    NativeArchivedReceipt,
    NativeOutboxScanCheckpoint,
    NativeProcessedEvent,
    NativeRiskObservation,
    NativeStreamCursor,
)
from app.native_intelligence.worker import poll_outbox_once
from app.native_intelligence.worker_v2 import process_message

pytestmark = pytest.mark.integration


def _db():
    url = os.getenv("FINGUARD_04S_FINAL_ARCHIVE_URL")
    if not url:
        pytest.skip("FINGUARD_04S_FINAL_ARCHIVE_URL not configured")
    verified_schema = validate_historical_url(url, "finguard_04p_close_restore_")
    db = create_engine(url, hide_parameters=True, pool_size=4, max_overflow=0)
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
        assert connection.scalar(text("SELECT version_num FROM alembic_version")) == "010b04pc03"
    return db, identity[5]


def _factory(db):
    return lambda: Session(db, expire_on_commit=False)


def _event(db, source, destination, principal, amount, when=None):
    raw = transfer(db, source, destination, principal, amount)
    envelope = EventEnvelope.model_validate_json(raw)
    if when is not None:
        raw = _set_time(db, envelope.event_id, when)
    return envelope.event_id, raw


def test_multiple_pages_wrap_eligibility_change_and_new_commit():
    db, schema = _db()
    factory = _factory(db)
    source, destination, principal = wallets(db)
    old = datetime.now(UTC) - timedelta(days=40)
    old_rows = []
    for index, amount in enumerate((50, 51, 52, 53, 54, 55)):
        event_id, raw = _event(
            db, source, destination, principal, amount, old + timedelta(seconds=index)
        )
        assert process_message(factory, raw) == "processed"
        old_rows.append(event_id)
    cutoff = old + timedelta(days=1)
    staged = copy_cohort(factory, old_rows[1:], cutoff)
    staged_manifest = UUID(staged["manifest_id"])
    first = copy_cohort(factory, [old_rows[0]], cutoff)
    first_manifest = UUID(first["manifest_id"])
    stage_receipt_cleanup(factory, staged_manifest, allowed_schemas={schema})
    pending_id, _ = _event(db, source, destination, principal, 70)
    with factory() as session:
        assert session.get(NativeProcessedEvent, old_rows[0]).status == "processed"
        assert session.get(NativeProcessedEvent, pending_id) is None
        cursor_before = session.get(NativeStreamCursor, 1).revision
        obs_before = session.scalar(select(func.count()).select_from(NativeRiskObservation))
        archive_before = {
            row.event_id: (row.status, row.fingerprint, row.payload)
            for row in session.scalars(select(NativeArchivedReceipt)).all()
        }

    assert poll_outbox_once(factory, limit=2, state_backend="account") == {"duplicate": 2}
    with factory() as session:
        first_scan = session.get(NativeOutboxScanCheckpoint, 1)
        high = (first_scan.high_created_at, first_scan.high_event_id)
        assert first_scan.generation == 0
        assert first_scan.last_event_id == old_rows[2]
    stage_receipt_cleanup(factory, first_manifest, allowed_schemas={schema})
    new_id, _ = _event(db, source, destination, principal, 80)
    with factory() as session:
        assert session.get(NativeProcessedEvent, new_id) is None

    assert poll_outbox_once(factory, limit=2, state_backend="account") == {"duplicate": 2}
    assert poll_outbox_once(factory, limit=2, state_backend="account") == {
        "duplicate": 1,
        "processed": 1,
    }
    with factory() as session:
        scan = session.get(NativeOutboxScanCheckpoint, 1)
        assert (scan.high_created_at, scan.high_event_id) == high
        assert session.get(NativeProcessedEvent, pending_id).status == "processed"
        assert session.get(NativeProcessedEvent, new_id) is None
    assert poll_outbox_once(factory, limit=2, state_backend="account") == {}
    with factory() as session:
        scan = session.get(NativeOutboxScanCheckpoint, 1)
        assert scan.generation == 1 and scan.last_event_id is None
        assert (scan.high_created_at, scan.high_event_id) > high
    assert poll_outbox_once(factory, limit=1, state_backend="account") == {"duplicate": 1}
    with factory() as session:
        assert session.get(NativeOutboxScanCheckpoint, 1).last_event_id == old_rows[0]
    for _ in range(9):
        poll_outbox_once(factory, limit=1, state_backend="account")
        with factory() as session:
            if session.get(NativeProcessedEvent, new_id) is not None:
                break
    with factory() as session:
        assert session.get(NativeProcessedEvent, new_id).status == "processed"
        assert session.get(NativeStreamCursor, 1).revision == cursor_before + 2
        assert (
            session.scalar(select(func.count()).select_from(NativeRiskObservation))
            == obs_before + 2
        )
        assert archive_before == {
            row.event_id: (row.status, row.fingerprint, row.payload)
            for row in session.scalars(select(NativeArchivedReceipt)).all()
        }
        assert wallet_balance_minor(session, session.get(Account, source)) == 99_535
        assert wallet_balance_minor(session, session.get(Account, destination)) == 465
        for event_id in (*old_rows, pending_id, new_id):
            event = session.get(OutboxEvent, event_id)
            journal = session.scalar(
                select(JournalEntry).where(JournalEntry.transaction_id == event.aggregate_id)
            )
            lines = session.scalars(
                select(JournalLine).where(JournalLine.journal_entry_id == journal.id)
            ).all()
            assert sum(line.debit_minor for line in lines) == sum(
                line.credit_minor for line in lines
            )
    assert verify_archive(factory, staged_manifest)["sha256"] == staged["sha256"]
    assert verify_archive(factory, first_manifest)["sha256"] == first["sha256"]
    db.dispose()


def test_handler_failure_rolls_back_scan_then_retry_is_safe(monkeypatch):
    db, _ = _db()
    factory = _factory(db)
    source, destination, principal = wallets(db)
    event_id, _ = _event(db, source, destination, principal, 100)
    from app.native_intelligence import worker_v2

    real_process = worker_v2.process_message

    def fail_before(*args, **kwargs):
        raise RuntimeError("synthetic interruption before handler")

    monkeypatch.setattr(worker_v2, "process_message", fail_before)
    with pytest.raises(RuntimeError, match="before handler"):
        poll_outbox_once(factory, limit=1, state_backend="account")
    with factory() as session:
        scan = session.get(NativeOutboxScanCheckpoint, 1)
        assert scan.high_event_id is None and scan.last_event_id is None
        assert session.get(NativeProcessedEvent, event_id) is None
    monkeypatch.setattr(worker_v2, "process_message", real_process)
    assert poll_outbox_once(factory, limit=1, state_backend="account") == {"processed": 1}
    with factory() as session:
        first_observation = session.scalar(
            select(NativeRiskObservation).where(NativeRiskObservation.event_id == event_id)
        )
        original = (first_observation.id, first_observation.features, first_observation.indicators)

    second_id, _ = _event(db, source, destination, principal, 200)
    assert poll_outbox_once(factory, limit=1, state_backend="account") == {}

    def fail_after_commit(*args, **kwargs):
        result = real_process(*args, **kwargs)
        raise RuntimeError("synthetic lost handler acknowledgement after " + result)

    monkeypatch.setattr(worker_v2, "process_message", fail_after_commit)
    with pytest.raises(RuntimeError, match="lost handler acknowledgement"):
        poll_outbox_once(factory, limit=1, state_backend="account")
    with factory() as session:
        assert session.get(NativeProcessedEvent, second_id).status == "processed"
        assert session.get(NativeOutboxScanCheckpoint, 1).last_event_id is None
    monkeypatch.setattr(worker_v2, "process_message", real_process)
    assert poll_outbox_once(factory, limit=1, state_backend="account") == {}
    with factory() as session:
        observed = session.scalar(
            select(NativeRiskObservation).where(NativeRiskObservation.event_id == event_id)
        )
        assert (observed.id, observed.features, observed.indicators) == original
        assert (
            session.scalar(
                select(func.count())
                .select_from(NativeRiskObservation)
                .where(NativeRiskObservation.event_id == second_id)
            )
            == 1
        )
    db.dispose()


def test_two_scanners_serialize_on_checkpoint_row(monkeypatch):
    db, _ = _db()
    factory = _factory(db)
    source, destination, principal = wallets(db)
    event_id, _ = _event(db, source, destination, principal, 100)
    from app.native_intelligence import worker_v2

    real_process = worker_v2.process_message
    entered = threading.Event()
    release = threading.Event()

    def held_process(*args, **kwargs):
        entered.set()
        assert release.wait(5), "test barrier timed out"
        return real_process(*args, **kwargs)

    monkeypatch.setattr(worker_v2, "process_message", held_process)
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(poll_outbox_once, factory, limit=1, state_backend="account")
        assert entered.wait(5)
        second = pool.submit(poll_outbox_once, factory, limit=1, state_backend="account")
        assert not second.done()
        release.set()
        assert first.result(timeout=5) == {"processed": 1}
        assert second.result(timeout=5) == {}
    with factory() as session:
        assert session.get(NativeProcessedEvent, event_id).status == "processed"
        assert (
            session.scalar(
                select(func.count())
                .select_from(NativeRiskObservation)
                .where(NativeRiskObservation.event_id == event_id)
            )
            == 1
        )
        assert session.get(NativeOutboxScanCheckpoint, 1).generation == 1
    db.dispose()


def test_checkpoint_lock_wait_has_a_server_enforced_deadline():
    db, _ = _db()
    factory = _factory(db)
    source, destination, principal = wallets(db)
    event_id, _ = _event(db, source, destination, principal, 100)
    with factory() as owner, owner.begin():
        owner.scalar(
            select(NativeOutboxScanCheckpoint)
            .where(NativeOutboxScanCheckpoint.id == 1)
            .with_for_update()
        )
        with ThreadPoolExecutor(max_workers=1) as pool:
            contender = pool.submit(poll_outbox_once, factory, limit=1, state_backend="account")
            with pytest.raises(OperationalError, match="lock timeout"):
                contender.result(timeout=8)
        with factory() as session:
            assert session.get(NativeProcessedEvent, event_id) is None
            assert session.get(NativeOutboxScanCheckpoint, 1).last_event_id is None
    assert poll_outbox_once(factory, limit=1, state_backend="account") == {"processed": 1}
    db.dispose()


def test_migration_index_and_populated_downgrade_guard():
    db, _ = _db()
    factory = _factory(db)

    def migrate(*args):
        return subprocess.run(
            [sys.executable, "-m", "alembic", *args],
            env=os.environ.copy(),
            capture_output=True,
            timeout=30,
            check=False,
        ).returncode

    assert migrate("downgrade", "010b04s2") == 0
    assert migrate("upgrade", "head") == 0
    with factory() as session:
        assert session.scalar(text("SELECT version_num FROM alembic_version")) == "010b04pc03"
        indexes = (
            session.execute(
                text("SELECT indexname FROM pg_indexes WHERE tablename = 'outbox_events'")
            )
            .scalars()
            .all()
        )
        assert "ix_outbox_native_scan_key" in indexes
        session.execute(text("SET LOCAL enable_seqscan = off"))
        plan = "\n".join(
            session.execute(
                text(
                    "EXPLAIN SELECT id FROM outbox_events "
                    "WHERE event_type = 'transaction.posted' "
                    "ORDER BY created_at, id LIMIT 1"
                )
            ).scalars()
        )
        assert "ix_outbox_native_scan_key" in plan
    source, destination, principal = wallets(db)
    _event(db, source, destination, principal, 100)
    assert poll_outbox_once(factory, limit=1, state_backend="account") == {"processed": 1}
    assert migrate("downgrade", "010b04s2") != 0
    with factory() as session:
        assert session.scalar(text("SELECT version_num FROM alembic_version")) == "010b04pc03"
        assert session.get(NativeOutboxScanCheckpoint, 1).last_event_id is not None
    db.dispose()


def _kill_owned_scanner(stage: str) -> int:
    code = r"""
import os
from sqlalchemy import create_engine, event
from sqlalchemy.orm import Session
from app.native_intelligence import worker_v2
from app.native_intelligence.models import NativeOutboxScanCheckpoint
from app.native_intelligence.worker import poll_outbox_once
from backend.tests.integration.historical_target_guard import (
    validate_historical_url, verify_historical_connection,
)

url = os.environ["FINGUARD_04S_FINAL_ARCHIVE_URL"]
schema = validate_historical_url(url, "finguard_04p_close_restore_")
db = create_engine(url, hide_parameters=True,
                   pool_size=2, max_overflow=0)
with db.connect() as connection:
    verify_historical_connection(connection, schema, pristine=False)
def factory():
    return Session(db, expire_on_commit=False)
stage = os.environ["FG_ER01B_KILL_STAGE"]
if stage in {"before", "after"}:
    original = worker_v2.process_message
    def interrupted(*args, **kwargs):
        if stage == "before":
            os._exit(72)
        original(*args, **kwargs)
        os._exit(71)
    worker_v2.process_message = interrupted
if stage == "wrap":
    @event.listens_for(Session, "before_commit")
    def interrupted_wrap(session):
        if any(isinstance(row, NativeOutboxScanCheckpoint) and row.generation > 0
               for row in session.dirty):
            os._exit(73)
poll_outbox_once(factory, limit=1, state_backend="account")
"""
    env = dict(os.environ)
    env["FG_ER01B_KILL_STAGE"] = stage
    child = subprocess.run(
        [sys.executable, "-c", code],
        env=env,
        capture_output=True,
        timeout=20,
        check=False,
    )
    return child.returncode


def test_actual_process_termination_and_restart_scan_recovery():
    db, _ = _db()
    factory = _factory(db)
    source, destination, principal = wallets(db)
    first_id, _ = _event(db, source, destination, principal, 100)
    assert _kill_owned_scanner("before") == 72
    with factory() as session:
        scan = session.get(NativeOutboxScanCheckpoint, 1)
        assert scan.high_event_id is None and scan.last_event_id is None
        assert session.get(NativeProcessedEvent, first_id) is None
    assert poll_outbox_once(factory, limit=1, state_backend="account") == {"processed": 1}
    assert _kill_owned_scanner("wrap") == 73
    with factory() as session:
        scan = session.get(NativeOutboxScanCheckpoint, 1)
        assert scan.generation == 0 and scan.last_event_id == first_id
    assert poll_outbox_once(factory, limit=1, state_backend="account") == {}
    with factory() as session:
        assert session.get(NativeOutboxScanCheckpoint, 1).generation == 1
    assert poll_outbox_once(factory, limit=1, state_backend="account") == {}
    with factory() as session:
        assert session.get(NativeOutboxScanCheckpoint, 1).generation == 1

    second_id, _ = _event(db, source, destination, principal, 200)
    assert poll_outbox_once(factory, limit=1, state_backend="account") == {}
    assert _kill_owned_scanner("after") == 71
    with factory() as session:
        assert session.get(NativeProcessedEvent, second_id).status == "processed"
        assert session.get(NativeOutboxScanCheckpoint, 1).last_event_id is None
    assert poll_outbox_once(factory, limit=1, state_backend="account") == {}
    with factory() as session:
        assert (
            session.scalar(
                select(func.count())
                .select_from(NativeRiskObservation)
                .where(NativeRiskObservation.event_id == second_id)
            )
            == 1
        )
        assert wallet_balance_minor(session, session.get(Account, source)) == 99_700
        assert wallet_balance_minor(session, session.get(Account, destination)) == 300
    db.dispose()
