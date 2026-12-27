"""Deterministic local heartbeat tests; no database or financial fixture."""

import json
import os
import subprocess
import sys
from datetime import UTC, timedelta
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest

from app.observability.collector import Reason, probe_heartbeat, probe_worker
from app.observability.worker_heartbeat import MAX_BYTES, Publisher, local_path, pid_exists, read


def assess(path, publisher, *, at=None, pid=None, instance=None):
    current = read(path)
    return probe_heartbeat(
        enabled=True,
        path=path,
        expected_pid=pid or publisher.pid,
        expected_instance=instance or publisher.instance,
        process=probe_worker(publisher.pid, enabled=True, exists=lambda _: True),
        now=at or current.emitted_at,
        max_age_seconds=30,
    )


def test_disabled_missing_and_config_validation(tmp_path):
    path = tmp_path / "account-outbox.json"
    assert all(x.reason == Reason.DISABLED for x in probe_heartbeat(now=read_clock()))
    assert all(
        x.reason == Reason.PROBE_FAILED
        for x in probe_heartbeat(enabled=True, path=path, now=read_clock())
    )
    assert all(
        x.reason == Reason.HEARTBEAT_MISSING
        for x in probe_heartbeat(
            enabled=True,
            path=path,
            expected_pid=os.getpid(),
            expected_instance=uuid4(),
            process=probe_worker(os.getpid(), enabled=True, exists=lambda _: True),
            now=read_clock(),
        )
    )


def test_real_process_existence_and_stopped_process():
    assert pid_exists(os.getpid())
    child = subprocess.Popen([sys.executable, "-c", "pass"], stdout=subprocess.DEVNULL)
    child.wait(timeout=5)
    assert not pid_exists(child.pid)


def read_clock():
    from datetime import datetime

    return datetime.now(UTC)


def test_worker_owned_start_poll_progress_and_clean_shutdown(tmp_path):
    directory = tmp_path / "account-outbox"
    writer = Publisher(directory)
    path = writer.path
    assert path.stat().st_size <= MAX_BYTES
    assert [x.health for x in assess(path, writer)] == ["HEALTHY", "UNKNOWN", "UNKNOWN"]
    writer.emit(completed_poll=True)
    assert [x.health for x in assess(path, writer)] == ["HEALTHY", "HEALTHY", "UNKNOWN"]
    writer.emit(completed_poll=True, processed=2)
    assert read(path).committed_processed == 2
    assert [x.health for x in assess(path, writer)] == ["HEALTHY", "HEALTHY", "HEALTHY"]
    writer.close()
    assert not path.exists()


def test_stale_crash_and_instance_mismatch(tmp_path):
    directory = tmp_path / "account-outbox"
    writer = Publisher(directory)
    path = writer.path
    record = read(path)
    assert all(
        x.reason == Reason.HEARTBEAT_STALE
        for x in assess(path, writer, at=record.emitted_at + timedelta(seconds=31))
    )
    assert all(x.reason == Reason.INSTANCE_MISMATCH for x in assess(path, writer, instance=uuid4()))
    assert all(
        x.reason == Reason.INSTANCE_MISMATCH for x in assess(path, writer, pid=writer.pid + 1)
    )
    stopped = probe_worker(writer.pid, enabled=True, exists=lambda _: False)
    result = probe_heartbeat(
        enabled=True,
        path=path,
        expected_pid=writer.pid,
        expected_instance=writer.instance,
        process=stopped,
        now=record.emitted_at,
    )
    assert all(x.health == "DEGRADED" and x.reason == Reason.PROCESS_STOPPED for x in result)
    writer.close()


def test_corruption_oversize_symlink_and_permission(tmp_path, monkeypatch):
    directory = tmp_path / "account-outbox"
    writer = Publisher(directory)
    path = writer.path
    path.write_bytes(b"{")
    assert all(x.reason == Reason.HEARTBEAT_INVALID for x in assess_without_read(path, writer))
    path.write_bytes(b"x" * (MAX_BYTES + 1))
    assert all(x.reason == Reason.HEARTBEAT_INVALID for x in assess_without_read(path, writer))
    path.write_text("not overwritten")
    original_lstat = Path.lstat

    def reparse(self):
        value = original_lstat(self)
        if self == path:
            return SimpleNamespace(st_mode=value.st_mode, st_file_attributes=0x400)
        return value

    monkeypatch.setattr(Path, "lstat", reparse)
    assert all(x.reason == Reason.HEARTBEAT_INVALID for x in assess_without_read(path, writer))
    assert path.read_text() == "not overwritten"
    with pytest.raises(ValueError, match="reparse"):
        writer.emit()
    monkeypatch.setattr(Path, "lstat", original_lstat)
    path.unlink()

    def denied(_):
        raise PermissionError("secret")

    monkeypatch.setattr("app.observability.collector.read", denied)
    assert all(x.health == "UNAVAILABLE" for x in assess_without_read(path, writer))


def assess_without_read(path, publisher):
    return probe_heartbeat(
        enabled=True,
        path=path,
        expected_pid=publisher.pid,
        expected_instance=publisher.instance,
        process=probe_worker(publisher.pid, enabled=True, exists=lambda _: True),
        now=read_clock(),
    )


def test_strict_parsing_and_local_path(monkeypatch, tmp_path):
    directory = tmp_path / "account-outbox"
    writer = Publisher(directory)
    path = writer.path
    payload = json.loads(path.read_text())
    payload["account_id"] = "sensitive"
    path.write_text(json.dumps(payload))
    with pytest.raises(ValueError):
        read(path)
    path.unlink()
    monkeypatch.setenv("LOCALAPPDATA", str(tmp_path))
    with pytest.raises(ValueError):
        local_path()
    assert not (tmp_path / "FinGuard").exists()
    writer.close()


def test_reject_existing_worker_and_unsafe_parent(tmp_path, monkeypatch):
    directory = tmp_path / "account-outbox"
    writer = Publisher(directory)
    path = writer.path
    second = Publisher(directory)
    assert second.path != writer.path
    assert read(path).instance == writer.instance
    writer.close()
    assert second.path.exists()
    second.close()
    redirected = tmp_path / "link"
    redirected.mkdir()
    original_lstat = Path.lstat

    def reparse(self):
        value = original_lstat(self)
        if self == redirected:
            return SimpleNamespace(st_mode=value.st_mode, st_file_attributes=0x400)
        return value

    monkeypatch.setattr(Path, "lstat", reparse)
    with pytest.raises(ValueError, match="reparse"):
        Publisher(redirected / "account-outbox")


def test_writer_does_not_replace_another_instance(tmp_path):
    directory = tmp_path / "account-outbox"
    writer = Publisher(directory)
    path = writer.path
    other = read(path).model_copy(update={"instance": uuid4()})
    path.write_text(other.model_dump_json(), encoding="utf-8")
    with pytest.raises(ValueError, match="instance changed"):
        writer.emit(completed_poll=True)
    assert read(path).instance == other.instance
    writer.close()
    assert path.exists()
    path.unlink()
