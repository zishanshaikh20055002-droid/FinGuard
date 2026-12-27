"""Actual owned recovery process termination and restart in disposable schema."""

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
from sqlalchemy import create_engine, func, select, text
from sqlalchemy.orm import Session

from app.events.contracts import EventEnvelope
from app.native_intelligence.models import (
    NativeProcessedEvent,
    NativeReconciliationRequest,
    NativeRiskObservation,
)
from app.native_intelligence.reconciliation_04s_r2 import MAX_ATTEMPTS, run_once
from app.native_intelligence.worker_v2 import process_message


@pytest.mark.integration
def test_owned_runner_termination_and_restart(tmp_path):
    url = os.getenv("FINGUARD_04S_CLOSE_TEST_DATABASE_URL")
    if not url:
        pytest.skip("fresh 04S-CLOSE disposable schema URL required")
    verified_schema = validate_historical_url(url, "finguard_04s_close_test_")
    db = create_engine(url, hide_parameters=True)
    with db.connect() as c:
        verify_historical_connection(c, verified_schema)
        assert c.scalar(text("select current_schema()")).startswith("finguard_04s_close_test_")
        assert c.scalar(text("select version_num from alembic_version")) in {
            "010b04s2",
            "010b04er01b",
            "010b04pc03",
        }
    a, b, principal = wallets(db)
    earlier = transfer(db, a, b, principal, 100)
    later = transfer(db, a, b, principal, 200)
    assert process_message(factory(db), later) == "processed"
    with pytest.raises(RuntimeError, match="before quarantine and request commit"):
        process_message(factory(db), earlier, fault="before_quarantine_commit")
    with Session(db) as s:
        assert s.get(NativeReconciliationRequest, 1) is None
        assert (
            s.get(NativeProcessedEvent, EventEnvelope.model_validate_json(earlier).event_id) is None
        )
    assert process_message(factory(db), earlier) == "quarantined_late"
    with Session(db) as s:
        frozen = s.scalar(
            select(NativeRiskObservation).where(
                NativeRiskObservation.revision == 1,
                NativeRiskObservation.retrospective.is_(False),
            )
        ).features.copy()
    env = dict(os.environ, DATABASE_URL=url, FG_ENABLE_NATIVE_RECONCILIATION="local_engineering")
    env["PYTHONPATH"] = os.pathsep.join(("backend", "."))
    env["FG_LOCAL_RECONCILIATION_PAUSE_AFTER_CLAIM_SECONDS"] = "10"
    root = Path(__file__).resolve().parents[3]
    cmd = [sys.executable, "-m", "app.native_intelligence.reconciliation_04s_r2", "--once"]
    proc = subprocess.Popen(
        cmd,
        cwd=root,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    try:
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            with Session(db) as s:
                if s.get(NativeReconciliationRequest, 1).status == "running":
                    break
            time.sleep(0.02)
        else:
            raise AssertionError("owned recovery process did not claim request")
    finally:
        proc.terminate()
        proc.wait(timeout=5)
    with Session(db) as s, s.begin():
        request = s.get(NativeReconciliationRequest, 1)
        assert request.status == "running"
        request.claim_expires_at = datetime.now(UTC) - timedelta(seconds=1)
    env["FG_LOCAL_RECONCILIATION_PAUSE_AFTER_CLAIM_SECONDS"] = "0"
    restarted = subprocess.run(cmd, cwd=root, env=env, capture_output=True, text=True, timeout=15)
    assert restarted.returncode == 0, restarted.stderr[-500:]
    assert '"status": "completed"' in restarted.stdout
    with Session(db) as s:
        assert s.get(NativeReconciliationRequest, 1).status == "completed"
        assert s.scalar(select(func.count()).select_from(NativeRiskObservation)) == 3
        assert (
            s.scalar(
                select(NativeRiskObservation).where(
                    NativeRiskObservation.revision == 1,
                    NativeRiskObservation.retrospective.is_(False),
                )
            ).features
            == frozen
        )
    cursor_early = transfer(db, a, b, principal, 210)
    cursor_later = transfer(db, a, b, principal, 220)
    assert process_message(factory(db), cursor_later) == "processed"
    assert process_message(factory(db), cursor_early) == "quarantined_late"
    with Session(db) as s:
        before_kill = s.scalar(select(func.count()).select_from(NativeRiskObservation))
    marker = tmp_path / "cursor-locked"
    env["FG_LOCAL_RECONCILIATION_PAUSE_AFTER_CURSOR_SECONDS"] = "10"
    env["FG_LOCAL_RECONCILIATION_CURSOR_MARKER"] = str(marker)
    inside = subprocess.Popen(
        cmd,
        cwd=root,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    try:
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and not marker.exists():
            time.sleep(0.02)
        assert marker.exists(), "recovery did not enter cursor-held transaction"
    finally:
        inside.terminate()
        inside.wait(timeout=5)
    with Session(db) as s, s.begin():
        assert s.scalar(select(func.count()).select_from(NativeRiskObservation)) == before_kill
        request = s.get(NativeReconciliationRequest, 1)
        assert request.status == "running"
        request.claim_expires_at = datetime.now(UTC) - timedelta(seconds=1)
    env["FG_LOCAL_RECONCILIATION_PAUSE_AFTER_CURSOR_SECONDS"] = "0"
    env.pop("FG_LOCAL_RECONCILIATION_CURSOR_MARKER")
    recovered = subprocess.run(cmd, cwd=root, env=env, capture_output=True, text=True, timeout=15)
    assert recovered.returncode == 0 and '"status": "completed"' in recovered.stdout
    next_early = transfer(db, a, b, principal, 300)
    next_later = transfer(db, a, b, principal, 400)
    assert process_message(factory(db), next_later) == "processed"
    assert process_message(factory(db), next_early) == "quarantined_late"
    for attempt in range(MAX_ATTEMPTS):
        outcome = run_once(factory(db), owner=f"retry-{attempt}", fault="before_corrected_commit")
        assert outcome["status"] == (
            "operator_required" if attempt + 1 == MAX_ATTEMPTS else "retryable"
        )
        if attempt + 1 < MAX_ATTEMPTS:
            with Session(db) as s, s.begin():
                s.get(NativeReconciliationRequest, 1).next_retry_at = datetime.now(UTC) - timedelta(
                    seconds=1
                )
    assert run_once(factory(db), owner="after-limit")["status"] == "idle"
    with Session(db) as s:
        assert s.get(NativeReconciliationRequest, 1).status == "operator_required"
        assert (
            s.get(
                NativeProcessedEvent, EventEnvelope.model_validate_json(next_early).event_id
            ).status
            == "quarantined"
        )
    db.dispose()
