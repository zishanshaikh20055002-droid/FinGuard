"""One-shot, opt-in local diagnostics. No listener, daemon or retained log."""

import json
import os
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID

from app.observability.collector import (
    Diagnostic,
    Reason,
    probe_database,
    probe_heartbeat,
    probe_worker,
    unknown_accounting,
)
from app.observability.contracts import Provenance, Signal
from app.observability.worker_heartbeat import local_path


def run_once() -> list[dict[str, object]]:
    enabled = os.environ.get("FG_LOCAL_OBSERVABILITY") == "1"
    raw_pid = os.environ.get("FG_OBSERVED_WORKER_PID", "")
    pid = int(raw_pid) if raw_pid.isdecimal() else None
    raw_port = os.environ.get("FG_OBSERVED_PG_PORT", "5432")
    port = int(raw_port) if raw_port.isdecimal() else 0
    raw_psql = os.environ.get("FG_OBSERVED_PSQL", "")
    worker = probe_worker(pid, enabled=enabled)
    raw_instance = os.environ.get("FG_OBSERVED_WORKER_INSTANCE", "")
    try:
        instance = UUID(raw_instance)
    except ValueError:
        instance = None
    try:
        path = local_path(instance) if enabled and instance is not None else None
    except ValueError:
        path = None
    heartbeat = probe_heartbeat(
        enabled=enabled,
        path=path,
        expected_pid=pid,
        expected_instance=instance,
        process=worker,
        now=datetime.now(UTC),
    )
    database = probe_database(enabled=enabled, psql=Path(raw_psql) if raw_psql else None, port=port)
    observer_reason = (
        Reason.DISABLED
        if not enabled
        else database.reason
        if database.reason in (Reason.PROBE_FAILED, Reason.PROBE_TIMEOUT)
        else worker.reason
        if worker.reason == Reason.PROBE_FAILED
        else None
    )
    observer = Diagnostic(
        Signal.OBSERVER,
        "UNKNOWN" if not enabled else "DEGRADED" if observer_reason else "HEALTHY",
        observer_reason,
        Provenance.OBSERVER,
        worker.duration_seconds + database.duration_seconds,
    )
    records = [worker, *heartbeat, database, observer, *unknown_accounting()]
    return [
        {
            "signal": item.signal.value,
            "health": item.health,
            "reason": item.reason.value if item.reason else None,
            "provenance": item.provenance.value,
            "duration_seconds": round(item.duration_seconds, 6),
        }
        for item in records
    ]


if __name__ == "__main__":
    print(json.dumps(run_once(), separators=(",", ":")))
