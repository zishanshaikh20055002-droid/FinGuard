"""Opt-in, bounded account-state reconciliation with durable generation fencing."""

from __future__ import annotations

import argparse
import json
import os
import re
import tempfile
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

from sqlalchemy import select
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session

from app.native_intelligence.models import NativeReconciliationRequest, NativeStreamCursor
from app.native_intelligence.replay import rebuild

MAX_ATTEMPTS = 5
LEASE = timedelta(seconds=30)


def require_local_test_url(url: str) -> None:
    """Fail closed before a privileged local-engineering replay opens a database."""
    if any(
        os.environ.get(key) for key in ("PGHOSTADDR", "PGSERVICE", "PGSERVICEFILE", "PGOPTIONS")
    ):
        raise RuntimeError("isolated local test schema required")
    parsed = make_url(url)
    options = parsed.query.get("options")
    if (
        parsed.drivername != "postgresql+psycopg"
        or parsed.database != "finguard_test"
        or parsed.host not in {"127.0.0.1", "localhost"}
        or parsed.port not in {None, 5432, 55461}
        or (
            parsed.port == 55461
            and (parsed.host != "127.0.0.1" or parsed.username != "fg_test_owner")
        )
        or set(parsed.query) != {"options"}
        or not isinstance(options, str)
        or len(options.removeprefix("-csearch_path=")) > 63
        or not re.fullmatch(
            r"-csearch_path=finguard_04[a-z0-9]+_(?:[a-z0-9]+_)*test(?:_[a-z0-9]+)*", options
        )
    ):
        raise RuntimeError("isolated local test schema required")


def enqueue_late(session, event_id: UUID, occurred_at: datetime, now: datetime) -> None:
    """Caller holds cursor lock; quarantine, receipt and request commit together."""
    request = session.get(NativeReconciliationRequest, 1)
    if request is None:
        session.add(
            NativeReconciliationRequest(
                id=1,
                status="pending",
                generation=1,
                attempt_count=0,
                trigger_event_ids=[str(event_id)],
                earliest_occurred_at=occurred_at,
                requested_at=now,
            )
        )
        return
    was_terminal = request.status == "operator_required"
    ids = set() if request.status == "completed" else set(request.trigger_event_ids)
    if str(event_id) in ids:
        return
    ids.add(str(event_id))
    request.generation += 1
    request.trigger_event_ids = sorted(ids) if len(ids) <= 1_000 else sorted(ids)[:1_000]
    request.earliest_occurred_at = (
        occurred_at
        if request.status == "completed"
        else min(request.earliest_occurred_at, occurred_at)
    )
    request.requested_at = now
    request.claimed_at = request.claim_expires_at = request.completed_at = None
    request.claimed_by = None
    request.next_retry_at = None
    request.attempt_count = 0
    request.status = "pending" if len(ids) <= 1_000 and not was_terminal else "operator_required"
    request.last_error = None if request.status == "pending" else "operator intervention required"


def claim(session_factory, owner: str, now: datetime | None = None) -> int | None:
    now = now or datetime.now(UTC)
    with session_factory() as session, session.begin():
        cursor = session.scalar(
            select(NativeStreamCursor).where(NativeStreamCursor.id == 1).with_for_update()
        )
        if cursor is None or not cursor.active or not cursor.replay_required:
            return None
        request = session.get(NativeReconciliationRequest, 1)
        if request is None or request.status in {"completed", "operator_required"}:
            return None
        ids = request.trigger_event_ids
        if (
            request.status not in {"pending", "running", "retryable"}
            or request.generation < 1
            or request.attempt_count < 0
            or not isinstance(ids, list)
            or not 1 <= len(ids) <= 1000
            or any(
                not isinstance(i, str)
                or not re.fullmatch(r"[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}", i)
                for i in ids
            )
            or len(set(ids)) != len(ids)
            or request.earliest_occurred_at is None
            or (
                request.status == "running"
                and (not request.claimed_by or not request.claim_expires_at)
            )
            or (request.status == "retryable" and not request.next_retry_at)
        ):
            request.status = "operator_required"
            request.last_error = "invalid reconciliation metadata"
            return None
        if request.status == "running" and request.claim_expires_at > now:
            return None
        if request.status == "retryable" and request.next_retry_at > now:
            return None
        if request.attempt_count >= MAX_ATTEMPTS:
            request.status = "operator_required"
            request.last_error = "attempt limit exceeded"
            return None
        request.generation += 1
        request.attempt_count += 1
        request.status = "running"
        request.claimed_at = now
        request.claim_expires_at = now + LEASE
        request.claimed_by = owner
        request.boundary_cursor_revision = cursor.revision
        return request.generation


def run_once(
    session_factory,
    *,
    owner: str | None = None,
    fault: str | None = None,
    boundary_hook: Callable[[], None] | None = None,
    max_events: int = 1_000,
    local_pause_after_claim_seconds: float = 0,
) -> dict:
    """One attempt only. Schedule externally; never spin or bypass the 1,000-event cap."""
    owner = owner or str(uuid4())
    if not 1 <= max_events <= 1_000:
        raise ValueError("reconciliation replay limit must be 1..1000")
    if not 0 <= local_pause_after_claim_seconds <= 10:
        raise ValueError("local claim pause must be 0..10 seconds")
    generation = claim(session_factory, owner)
    if generation is None:
        return {"status": "idle"}
    if local_pause_after_claim_seconds:
        time.sleep(local_pause_after_claim_seconds)
    if fault == "after_claim":
        raise RuntimeError("injected after durable request claim")
    try:
        result = rebuild(
            session_factory,
            max_events=max_events,
            claim_generation=generation,
            claim_owner=owner,
            fault=fault,
            boundary_hook=boundary_hook,
        )
        if fault == "after_corrected_commit":
            raise RuntimeError("injected after corrected-state commit")
        return {
            "status": "operator_required"
            if result["unresolved_quarantine_without_outbox"]
            else "completed",
            "generation": generation,
            **result,
        }
    except Exception as error:
        now = datetime.now(UTC)
        with session_factory() as session, session.begin():
            session.scalar(
                select(NativeStreamCursor).where(NativeStreamCursor.id == 1).with_for_update()
            )
            request = session.get(NativeReconciliationRequest, 1)
            if request.status == "completed" and request.generation == generation:
                return {"status": "completed_prior", "generation": generation}
            if request.generation != generation or request.claimed_by != owner:
                return {"status": "stale_claim", "generation": generation}
            terminal = request.attempt_count >= MAX_ATTEMPTS or isinstance(error, ValueError)
            request.status = "operator_required" if terminal else "retryable"
            request.last_error = type(error).__name__[:200]
            request.next_retry_at = (
                None if terminal else now + timedelta(seconds=2**request.attempt_count)
            )
            request.claim_expires_at = None
        return {
            "status": "operator_required" if terminal else "retryable",
            "error": type(error).__name__,
        }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true", required=True)
    parser.parse_args()
    if os.getenv("FG_ENABLE_NATIVE_RECONCILIATION") != "local_engineering":
        raise RuntimeError("local engineering reconciliation opt-in required")
    url = os.environ["DATABASE_URL"]
    require_local_test_url(url)
    from sqlalchemy import create_engine, text

    db = create_engine(url, hide_parameters=True, pool_size=2, max_overflow=0, pool_timeout=3)
    try:
        with db.connect() as conn:
            expected = make_url(url).query["options"].removeprefix("-csearch_path=")
            if make_url(url).port == 55461:
                from app.native_intelligence.disposable_guard import verify_test_connection

                verify_test_connection(conn)
            if conn.execute(
                text("select current_database(), current_schema(), host(inet_server_addr())")
            ).one() not in [("finguard_test", expected, ip) for ip in ("127.0.0.1", "::1")]:
                raise RuntimeError("unexpected local recovery database")
        pause = float(os.getenv("FG_LOCAL_RECONCILIATION_PAUSE_AFTER_CLAIM_SECONDS", "0"))
        cursor_pause = float(os.getenv("FG_LOCAL_RECONCILIATION_PAUSE_AFTER_CURSOR_SECONDS", "0"))
        if not 0 <= cursor_pause <= 10:
            raise ValueError("local cursor pause must be 0..10 seconds")
        marker = os.getenv("FG_LOCAL_RECONCILIATION_CURSOR_MARKER")

        def pause_at_cursor() -> None:
            if marker:
                if Path(marker).name != "cursor-locked" or not Path(
                    marker
                ).resolve().is_relative_to(Path(tempfile.gettempdir()).resolve()):
                    raise ValueError("temporary test marker required")
                with Path(marker).open("x") as signal:
                    signal.write("cursor_locked\n")
            time.sleep(cursor_pause)

        print(
            json.dumps(
                run_once(
                    lambda: Session(db, expire_on_commit=False),
                    local_pause_after_claim_seconds=pause,
                    boundary_hook=pause_at_cursor if cursor_pause else None,
                )
            )
        )
    finally:
        db.dispose()


if __name__ == "__main__":
    main()
