"""Owned account-state worker heartbeat in a fresh disposable test schema."""

import json
import os
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from backend.tests.integration.historical_target_guard import (
    validate_historical_url,
    verify_historical_connection,
)
from backend.tests.integration.test_native_intelligence_04n import factory, transfer, wallets
from sqlalchemy import create_engine, select, text
from sqlalchemy.orm import Session

from app.events.contracts import EventEnvelope
from app.models import JournalEntry, JournalLine
from app.native_intelligence.migrate_04n import activate
from app.native_intelligence.models import NativeProcessedEvent, NativeRiskObservation
from app.observability.collector import Reason, probe_heartbeat, probe_worker
from app.observability.worker_heartbeat import local_path, read

pytestmark = pytest.mark.integration


def test_owned_worker_poll_progress_and_crash_staleness():
    url = os.getenv("FINGUARD_04N_TEST_DATABASE_URL")
    if not url:
        pytest.skip("fresh disposable 04N schema URL required")
    schema = validate_historical_url(url, "finguard_04n_test_")
    db = create_engine(url, hide_parameters=True, pool_size=2, max_overflow=0)
    with db.connect() as connection:
        verify_historical_connection(connection, schema)
        assert connection.scalar(text("select version_num from alembic_version")) == "010b04pc03"
    directory = local_path()
    if directory.exists() and any(directory.glob("*.json")):
        pytest.skip("existing local worker heartbeat must not be overwritten")
    path = None
    activate(factory(db))
    source, destination, principal = wallets(db)
    raw = transfer(db, source, destination, principal, 100)
    event_id = EventEnvelope.model_validate_json(raw).event_id
    root = Path(__file__).resolve().parents[3]
    env = {
        **os.environ,
        "DATABASE_URL": url,
        "FG_LOCAL_WORKER_HEARTBEAT": "1",
        "PYTHONPATH": "backend",
        "APP_ENV": "development",
        "FG_TEST_WORKER_ATTEST": "1",
        "OUTBOX_POLL_SECONDS": "0.1",
    }
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "app.native_intelligence.worker",
            "--transport",
            "outbox",
            "--state-backend",
            "account",
        ],
        cwd=root,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    record = None
    try:
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise AssertionError("owned worker exited before progress")
            for candidate in list(directory.glob("*.json"))[:128] if directory.exists() else []:
                try:
                    record = read(candidate)
                except (ValueError, OSError):
                    pass
                else:
                    # Windows' virtualenv launcher may have a different PID
                    # from the Python worker process that emits the file.
                    if probe_worker(record.pid, enabled=True).reason is None:
                        path = candidate
                        if record.poll_cycles and record.committed_processed:
                            break
            if record is not None and record.poll_cycles and record.committed_processed:
                break
            time.sleep(0.05)
        else:
            raise AssertionError("owned worker did not emit committed progress")
        assert record is not None
        observed = probe_heartbeat(
            enabled=True,
            path=path,
            expected_pid=record.pid,
            expected_instance=record.instance,
            process=probe_worker(record.pid, enabled=True),
            now=datetime.now(UTC),
        )
        assert [item.health for item in observed] == ["HEALTHY"] * 3
        diagnostic = subprocess.run(
            [sys.executable, "-m", "app.observability.local_once"],
            cwd=root,
            env={
                **env,
                "FG_LOCAL_OBSERVABILITY": "1",
                "FG_OBSERVED_WORKER_PID": str(record.pid),
                "FG_OBSERVED_WORKER_INSTANCE": str(record.instance),
            },
            capture_output=True,
            timeout=5,
            check=True,
        )
        signals = {row["signal"]: row for row in json.loads(diagnostic.stdout)}
        assert signals["worker_heartbeat"]["health"] == "HEALTHY"
        assert signals["worker_poll_cycle"]["health"] == "HEALTHY"
        assert signals["worker_committed_progress"]["health"] == "HEALTHY"
        assert signals["backlog_growth"]["health"] == "UNKNOWN"
        with Session(db) as session:
            assert session.get(NativeProcessedEvent, event_id).status == "processed"
            assert (
                session.scalar(
                    select(NativeRiskObservation).where(NativeRiskObservation.event_id == event_id)
                )
                is not None
            )
            entry = session.scalar(
                select(JournalEntry).where(
                    JournalEntry.transaction_id
                    == EventEnvelope.model_validate_json(raw).aggregate_id,
                    JournalEntry.status == "posted",
                )
            )
            lines = session.scalars(
                select(JournalLine).where(JournalLine.journal_entry_id == entry.id)
            ).all()
            assert sum(x.debit_minor for x in lines) == sum(x.credit_minor for x in lines) == 100
    finally:
        if proc.poll() is None:
            proc.terminate()
        proc.wait(timeout=5)
        if (
            record is not None
            and path is not None
            and path.exists()
            and read(path).instance == record.instance
        ):
            stale = probe_heartbeat(
                enabled=True,
                path=path,
                expected_pid=record.pid,
                expected_instance=record.instance,
                process=probe_worker(record.pid, enabled=True, exists=lambda _: False),
                now=record.emitted_at + timedelta(seconds=121),
            )
            assert all(x.reason == Reason.HEARTBEAT_STALE for x in stale)
            path.unlink()
        db.dispose()


def test_worker_default_does_not_emit():
    url = os.getenv("FINGUARD_04N_TEST_DATABASE_URL")
    if not url:
        pytest.skip("fresh disposable 04N schema URL required")
    schema = validate_historical_url(url, "finguard_04n_test_")
    db = create_engine(url, hide_parameters=True, pool_size=1, max_overflow=0)
    try:
        with db.connect() as connection:
            verify_historical_connection(connection, schema)
            assert (
                connection.scalar(text("select version_num from alembic_version")) == "010b04pc03"
            )
    finally:
        db.dispose()
    directory = local_path()
    before = set(directory.glob("*.json")) if directory.exists() else set()
    root = Path(__file__).resolve().parents[3]
    env = {
        **os.environ,
        "DATABASE_URL": url,
        "PYTHONPATH": "backend",
        "APP_ENV": "development",
        "FG_TEST_WORKER_ATTEST": "1",
        "OUTBOX_POLL_SECONDS": "0.1",
    }
    env.pop("FG_LOCAL_WORKER_HEARTBEAT", None)
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "app.native_intelligence.worker",
            "--transport",
            "outbox",
            "--state-backend",
            "account",
        ],
        cwd=root,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    try:
        time.sleep(1)
        assert proc.poll() is None
        assert (set(directory.glob("*.json")) if directory.exists() else set()) == before
    finally:
        proc.terminate()
        proc.wait(timeout=5)
