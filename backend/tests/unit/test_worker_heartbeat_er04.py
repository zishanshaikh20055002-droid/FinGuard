"""Actual Windows process publication against isolated per-instance files."""

import os
import subprocess
import sys
import time
from datetime import timedelta
from types import SimpleNamespace
from uuid import UUID

import pytest

from app.observability import local_once
from app.observability.collector import Reason, probe_heartbeat, probe_worker
from app.observability.worker_heartbeat import Publisher, pid_exists, read


def _child(script, *args):
    return subprocess.Popen(
        [sys.executable, "-c", script, *map(str, args)],
        env={**os.environ, "PYTHONPATH": "backend"},
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


def test_two_real_publishers_publish_and_close_independently(tmp_path):
    directory = tmp_path / "account-outbox"
    release = tmp_path / "release"
    start = tmp_path / "start"
    script = """
import os,sys,time
from pathlib import Path
from app.observability.worker_heartbeat import Publisher
p=Publisher(Path(sys.argv[1]))
print(p.instance, flush=True)
while not Path(sys.argv[3]).exists():
    time.sleep(0.01)
for n in range(40):
    p.emit(completed_poll=True, processed=int(n == 0))
    time.sleep(0.002)
Path(sys.argv[4], str(p.instance)).touch()
while not Path(sys.argv[2]).exists():
    time.sleep(0.01)
p.close()
"""
    children = [_child(script, directory, release, start, tmp_path) for _ in range(2)]
    try:
        ids = [UUID(child.stdout.readline().decode().strip()) for child in children]
        assert ids[0] != ids[1]
        paths = [directory / f"{instance}.json" for instance in ids]
        start.touch()
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            # Completion barriers avoid repeatedly opening a file while Windows
            # publishers atomically replace it. Exact counters are still checked.
            if all((tmp_path / str(instance)).exists() for instance in ids):
                break
            assert all(child.poll() is None for child in children), "publisher exited early"
            time.sleep(0.01)
        else:
            raise AssertionError("concurrent heartbeat progress missing")
        for instance, path in zip(ids, paths, strict=True):
            record = read(path)
            assert record.instance == instance and record.committed_processed == 1
            assert record.poll_cycles == 40
            assert pid_exists(record.pid)
            assert [
                item.health
                for item in probe_heartbeat(
                    enabled=True,
                    path=path,
                    expected_pid=record.pid,
                    expected_instance=instance,
                    process=probe_worker(record.pid, enabled=True),
                    now=record.emitted_at,
                )
            ] == ["HEALTHY"] * 3
        release.touch()
        for child in children:
            assert child.wait(timeout=5) == 0
        assert all(not path.exists() for path in paths)
    finally:
        release.touch(exist_ok=True)
        for child in children:
            if child.poll() is None:
                child.kill()
            child.communicate(timeout=5)


def test_crashed_instance_stays_stale_and_new_instance_does_not_replace_it(tmp_path):
    directory = tmp_path / "account-outbox"
    child = _child(
        "import os,sys; from pathlib import Path; "
        "from app.observability.worker_heartbeat import Publisher; "
        "p=Publisher(Path(sys.argv[1])); print(p.instance,flush=True); os._exit(23)",
        directory,
    )
    output, _ = child.communicate(timeout=5)
    assert child.returncode == 23
    old_id = UUID(output.decode().strip())
    old_path = directory / f"{old_id}.json"
    old = read(old_path)
    replacement = Publisher(directory)
    try:
        assert replacement.instance != old_id
        assert old_path.exists() and read(old_path).instance == old_id
        assert read(replacement.path).instance == replacement.instance
        result = probe_heartbeat(
            enabled=True,
            path=old_path,
            expected_pid=old.pid,
            expected_instance=old_id,
            process=probe_worker(old.pid, enabled=True, exists=lambda _: False),
            now=old.emitted_at + timedelta(seconds=121),
        )
        assert all(item.reason == Reason.HEARTBEAT_STALE for item in result)
    finally:
        replacement.close()
    assert old_path.exists()


def test_one_shot_reader_uses_only_pinned_instance(tmp_path, monkeypatch):
    directory = tmp_path / "account-outbox"
    first, second = Publisher(directory), Publisher(directory)
    try:
        monkeypatch.setenv("FG_LOCAL_OBSERVABILITY", "1")
        monkeypatch.setenv("FG_OBSERVED_WORKER_PID", str(second.pid))
        monkeypatch.setenv("FG_OBSERVED_WORKER_INSTANCE", str(second.instance))
        monkeypatch.delenv("FG_OBSERVED_PSQL", raising=False)
        monkeypatch.setattr(
            local_once, "local_path", lambda instance: directory / f"{instance}.json"
        )
        results = {item["signal"]: item for item in local_once.run_once()}
        assert results["worker_heartbeat"]["health"] == "HEALTHY"
        assert results["database_availability"]["health"] == "UNKNOWN"
        monkeypatch.setenv("FG_OBSERVED_WORKER_INSTANCE", str(first.instance))
        second.close()
        results = {item["signal"]: item for item in local_once.run_once()}
        assert results["worker_heartbeat"]["health"] == "HEALTHY"
        monkeypatch.setenv("FG_OBSERVED_WORKER_INSTANCE", str(second.instance))
        results = {item["signal"]: item for item in local_once.run_once()}
        assert results["worker_heartbeat"]["health"] != "HEALTHY"
    finally:
        first.close()
        second.close()


@pytest.mark.parametrize("failure", ["startup", "update", "cleanup"])
def test_diagnostic_failure_does_not_mask_business_poll(failure, monkeypatch):
    from app.native_intelligence import worker

    class BusinessStop(Exception):
        pass

    class SessionStub:
        def __init__(self, *_args, **_kwargs):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            pass

        def get_bind(self):
            return None

    class HeartbeatStub:
        def __init__(self, *_args):
            if failure == "startup":
                raise OSError("synthetic diagnostic failure")

        def emit(self, **_kwargs):
            if failure == "update":
                raise PermissionError("synthetic diagnostic failure")

        def close(self):
            if failure == "cleanup":
                raise PermissionError("synthetic diagnostic failure")

    engine = SimpleNamespace(dispose=lambda: disposed.append(True))
    disposed, polls = [], []

    def poll(*_args, **_kwargs):
        polls.append(True)
        if len(polls) == 2:
            raise BusinessStop
        return {"processed": 1}

    monkeypatch.setenv("FG_LOCAL_WORKER_HEARTBEAT", "1")
    monkeypatch.setattr(
        worker, "get_settings", lambda: SimpleNamespace(database_url="test", outbox_batch_size=1)
    )
    monkeypatch.setattr(worker, "create_engine", lambda *_args, **_kwargs: engine)
    monkeypatch.setattr(worker, "Session", SessionStub)
    monkeypatch.setattr(
        worker, "inspect", lambda *_args: SimpleNamespace(has_table=lambda *_: True)
    )
    monkeypatch.setattr(worker, "poll_outbox_once", poll)
    monkeypatch.setattr("app.observability.worker_heartbeat.Publisher", HeartbeatStub)
    monkeypatch.setattr("app.observability.worker_heartbeat.local_path", lambda: "test")
    with pytest.raises(BusinessStop):
        worker.run_outbox(state_backend="account")
    assert len(polls) == 2 and disposed == [True]
