"""Opt-in collection contracts and one-shot local probes."""

import os
import subprocess
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from uuid import UUID

from app.observability.contracts import Budget, Evidence, Provenance, Signal, Snapshot
from app.observability.worker_heartbeat import pid_exists, read


class Reason(StrEnum):
    DISABLED = "disabled"
    UNPROVEN_ACCOUNTING = "unproven_accounting"
    MISSING_PID = "missing_pid"
    PROCESS_STOPPED = "process_stopped"
    PROBE_FAILED = "probe_failed"
    PROBE_TIMEOUT = "probe_timeout"
    DATABASE_UNAVAILABLE = "database_unavailable"
    HEARTBEAT_MISSING = "heartbeat_missing"
    HEARTBEAT_STALE = "heartbeat_stale"
    HEARTBEAT_INVALID = "heartbeat_invalid"
    INSTANCE_MISMATCH = "instance_mismatch"
    NO_POLL = "no_poll_checkpoint"
    NO_PROGRESS = "no_progress_checkpoint"


@dataclass(frozen=True)
class Diagnostic:
    """Fixed labels only; no identifiers, exceptions, SQL parameters or payloads."""

    signal: Signal
    health: str
    reason: Reason | None
    provenance: Provenance
    duration_seconds: float


def unknown_accounting() -> tuple[Diagnostic, ...]:
    """Historical event accounting cannot be inferred from current receipts."""
    return tuple(
        Diagnostic(signal, "UNKNOWN", Reason.UNPROVEN_ACCOUNTING, Provenance.OBSERVER, 0.0)
        for signal in (Signal.BACKLOG, Signal.RECOVERY)
    )


def probe_worker(
    pid: int | None,
    *,
    enabled: bool = False,
    exists: Callable[[int], bool] | None = None,
) -> Diagnostic:
    """Direct PID existence only. PID reuse and processing correctness remain unknown."""
    if not enabled:
        return Diagnostic(Signal.WORKER, "UNKNOWN", Reason.DISABLED, Provenance.OBSERVER, 0.0)
    if pid is None or isinstance(pid, bool) or pid <= 0:
        return Diagnostic(Signal.WORKER, "UNKNOWN", Reason.MISSING_PID, Provenance.OBSERVER, 0.0)

    started = time.monotonic()
    try:
        alive = (exists or pid_exists)(pid)
        if type(alive) is not bool:
            raise ValueError("invalid probe result")
    except Exception:
        return Diagnostic(
            Signal.WORKER,
            "UNKNOWN",
            Reason.PROBE_FAILED,
            Provenance.OBSERVER,
            time.monotonic() - started,
        )
    return Diagnostic(
        Signal.WORKER,
        "UNKNOWN" if alive else "DEGRADED",
        None if alive else Reason.PROCESS_STOPPED,
        Provenance.OBSERVER,
        time.monotonic() - started,
    )


def probe_heartbeat(
    *,
    enabled: bool = False,
    path: Path | None = None,
    expected_pid: int | None = None,
    expected_instance: UUID | None = None,
    process: Diagnostic | None = None,
    now: datetime,
    max_age_seconds: float = 120,
) -> tuple[Diagnostic, Diagnostic, Diagnostic]:
    """Read bounded worker evidence; never infer processing from PID or silence."""
    signals = (Signal.WORKER_HEARTBEAT, Signal.WORKER_POLL, Signal.WORKER_PROGRESS)

    def all_unknown(reason: Reason, health: str = "UNKNOWN") -> tuple[Diagnostic, ...]:
        return tuple(Diagnostic(s, health, reason, Provenance.OBSERVER, 0.0) for s in signals)

    if not enabled:
        return all_unknown(Reason.DISABLED)
    if (
        path is None
        or expected_pid is None
        or expected_pid <= 0
        or expected_instance is None
        or now.tzinfo is None
        or now.utcoffset().total_seconds() != 0
        or not 0 < max_age_seconds <= 300
    ):
        return all_unknown(Reason.PROBE_FAILED)
    try:
        record = read(path)
    except FileNotFoundError:
        return all_unknown(Reason.HEARTBEAT_MISSING, "DEGRADED")
    except PermissionError:
        return all_unknown(Reason.PROBE_FAILED, "UNAVAILABLE")
    except (OSError, ValueError):
        return all_unknown(Reason.HEARTBEAT_INVALID)
    if record.pid != expected_pid or record.instance != expected_instance:
        return all_unknown(Reason.INSTANCE_MISMATCH, "DEGRADED")
    age = (now - record.emitted_at).total_seconds()
    if age < 0 or age > max_age_seconds:
        return all_unknown(Reason.HEARTBEAT_STALE, "DEGRADED")
    if process is not None and process.reason == Reason.PROCESS_STOPPED:
        return all_unknown(Reason.PROCESS_STOPPED, "DEGRADED")
    if process is None or process.reason is not None:
        return all_unknown(Reason.PROBE_FAILED)
    heartbeat = Diagnostic(signals[0], "HEALTHY", None, Provenance.WORKER_OBSERVATION, 0.0)
    poll_age = (now - record.last_poll_at).total_seconds() if record.last_poll_at else None
    poll = Diagnostic(
        signals[1],
        "HEALTHY" if poll_age is not None and 0 <= poll_age <= max_age_seconds else "UNKNOWN",
        None if poll_age is not None and 0 <= poll_age <= max_age_seconds else Reason.NO_POLL,
        Provenance.WORKER_OBSERVATION,
        0.0,
    )
    progress_age = (
        (now - record.last_progress_at).total_seconds() if record.last_progress_at else None
    )
    progress = Diagnostic(
        signals[2],
        "HEALTHY"
        if progress_age is not None and 0 <= progress_age <= max_age_seconds
        else "UNKNOWN",
        None
        if progress_age is not None and 0 <= progress_age <= max_age_seconds
        else Reason.NO_PROGRESS,
        Provenance.WORKER_OBSERVATION,
        0.0,
    )
    return heartbeat, poll, progress


def probe_database(
    *,
    enabled: bool = False,
    psql: Path | None = None,
    port: int = 5432,
    timeout_seconds: float = 2.0,
    runner: Callable[..., object] = subprocess.run,
) -> Diagnostic:
    """One bounded loopback SELECT 1; inherited passfile, no credential or SQL logging."""
    if not enabled:
        return Diagnostic(Signal.DATABASE, "UNKNOWN", Reason.DISABLED, Provenance.OBSERVER, 0.0)
    if (
        psql is None
        or not psql.is_file()
        or psql.name.lower() not in ("psql", "psql.exe")
        or not 1 <= port <= 65535
        or not 0 < timeout_seconds <= 10
    ):
        return Diagnostic(Signal.DATABASE, "UNKNOWN", Reason.PROBE_FAILED, Provenance.OBSERVER, 0.0)
    started = time.monotonic()
    try:
        result = runner(
            [
                str(psql),
                "-w",
                "-X",
                "-q",
                "-A",
                "-t",
                "-h",
                "127.0.0.1",
                "-p",
                str(port),
                "-c",
                "BEGIN READ ONLY; SET LOCAL statement_timeout = '1000ms'; SELECT 1; ROLLBACK;",
            ],
            capture_output=True,
            timeout=timeout_seconds,
            check=False,
            env={**os.environ, "PGCONNECT_TIMEOUT": "1"},
        )
        healthy = result.returncode == 0 and result.stdout.splitlines().count(b"1") == 1
        return Diagnostic(
            Signal.DATABASE,
            "HEALTHY" if healthy else "UNAVAILABLE",
            None if healthy else Reason.DATABASE_UNAVAILABLE,
            Provenance.DATABASE_SNAPSHOT,
            time.monotonic() - started,
        )
    except subprocess.TimeoutExpired:
        return Diagnostic(
            Signal.DATABASE,
            "UNAVAILABLE",
            Reason.PROBE_TIMEOUT,
            Provenance.OBSERVER,
            time.monotonic() - started,
        )
    except Exception:
        return Diagnostic(
            Signal.DATABASE,
            "UNAVAILABLE",
            Reason.PROBE_FAILED,
            Provenance.OBSERVER,
            time.monotonic() - started,
        )


@dataclass(frozen=True)
class Reading:
    """Adapter result: no raw rows, identifiers, or arbitrary labels."""

    signal: Signal
    observed_at: datetime
    unhealthy: bool
    provenance: Provenance


def collect_synthetic(
    *,
    enabled: bool = False,
    budget: Budget,
    adapter: Callable[[Budget], Reading],
) -> Snapshot:
    """Collect one synthetic reading. This cannot enforce a blocking adapter deadline."""
    if not enabled:
        return Snapshot(
            signal=Signal.OBSERVER,
            evidence=Evidence.MISSING,
            observed_at=None,
            unhealthy=None,
            provenance=Provenance.SYNTHETIC,
        )
    try:
        reading = adapter(budget)
        if not isinstance(reading, Reading) or reading.provenance != Provenance.SYNTHETIC:
            raise ValueError("synthetic adapter required")
        return Snapshot(
            signal=reading.signal,
            evidence=Evidence.OBSERVED,
            observed_at=reading.observed_at,
            unhealthy=reading.unhealthy,
            provenance=Provenance.SYNTHETIC,
        )
    except Exception:
        return Snapshot(
            signal=Signal.OBSERVER,
            evidence=Evidence.QUERY_FAILED,
            observed_at=None,
            unhealthy=None,
            provenance=Provenance.SYNTHETIC,
        )
