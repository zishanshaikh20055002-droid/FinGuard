import os
import subprocess
from pathlib import Path
from types import SimpleNamespace

from app.observability.collector import (
    Reason,
    probe_database,
    probe_worker,
    unknown_accounting,
)


def test_disabled_and_unproven_are_explicit(tmp_path):
    assert probe_worker(os.getpid()).reason == Reason.DISABLED
    assert probe_database(psql=tmp_path / "psql").reason == Reason.DISABLED
    assert all(
        item.health == "UNKNOWN" and item.reason == Reason.UNPROVEN_ACCOUNTING
        for item in unknown_accounting()
    )


def test_worker_existence_does_not_imply_processing():
    assert probe_worker(42, enabled=True, exists=lambda _: True).health == "UNKNOWN"
    assert probe_worker(42, enabled=True, exists=lambda _: False).reason == Reason.PROCESS_STOPPED
    assert probe_worker(None, enabled=True).reason == Reason.MISSING_PID
    assert probe_worker(42, enabled=True, exists=lambda _: "yes").reason == Reason.PROBE_FAILED


def test_database_success_failure_timeout_and_recovery(tmp_path, capsys):
    psql = tmp_path / "psql.exe"
    psql.touch()
    calls = []

    def run(cmd, **kwargs):
        calls.append((cmd, kwargs))
        return SimpleNamespace(returncode=0, stdout=b"BEGIN\nSET\n1\nROLLBACK\n")

    assert probe_database(enabled=True, psql=psql, runner=run).health == "HEALTHY"
    cmd, kwargs = calls[0]
    assert "127.0.0.1" in cmd and kwargs["timeout"] == 2.0
    assert "READ ONLY" in cmd[-1] and "statement_timeout" in cmd[-1]
    assert (
        probe_database(
            enabled=True,
            psql=psql,
            runner=lambda *_args, **_kw: SimpleNamespace(returncode=1, stdout=b"secret"),
        ).health
        == "UNAVAILABLE"
    )

    def timeout(*_args, **_kwargs):
        raise subprocess.TimeoutExpired("secret", 1)

    assert probe_database(enabled=True, psql=psql, runner=timeout).reason == Reason.PROBE_TIMEOUT
    assert probe_database(enabled=True, psql=psql, runner=run).health == "HEALTHY"
    assert "secret" not in str(capsys.readouterr())


def test_invalid_probe_configuration_and_observer_failure(tmp_path):
    assert probe_database(enabled=True, psql=Path("missing")).reason == Reason.PROBE_FAILED
    psql = tmp_path / "psql.exe"
    psql.touch()
    assert probe_database(enabled=True, psql=psql, port=0).health == "UNKNOWN"

    def fail(*_args, **_kwargs):
        raise RuntimeError("sensitive")

    assert probe_database(enabled=True, psql=psql, runner=fail).health == "UNAVAILABLE"
