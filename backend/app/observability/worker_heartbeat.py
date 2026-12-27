"""Ephemeral, owner-local account worker evidence; no financial payloads."""

import json
import os
import stat
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

MAX_BYTES = 512
DIRECTORY_NAME = "account-outbox"


def pid_exists(value: int) -> bool:
    """Query process state without signaling a Windows process."""
    if sys.platform == "win32":
        import ctypes

        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.OpenProcess.argtypes = (ctypes.c_uint32, ctypes.c_int, ctypes.c_uint32)
        kernel.OpenProcess.restype = ctypes.c_void_p
        kernel.GetExitCodeProcess.argtypes = (ctypes.c_void_p, ctypes.POINTER(ctypes.c_uint32))
        kernel.GetExitCodeProcess.restype = ctypes.c_int
        kernel.CloseHandle.argtypes = (ctypes.c_void_p,)
        handle = kernel.OpenProcess(0x1000, 0, value)
        if not handle:
            if ctypes.get_last_error() == 87:
                return False
            raise OSError("process state unavailable")
        try:
            status = ctypes.c_uint32()
            if not kernel.GetExitCodeProcess(handle, ctypes.byref(status)):
                raise OSError("process state unavailable")
            return status.value == 259
        finally:
            kernel.CloseHandle(handle)
    try:
        os.kill(value, 0)
    except ProcessLookupError:
        return False
    return True


class Heartbeat(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    version: int = 1
    worker: str = "account_outbox"
    pid: int = Field(gt=0)
    instance: UUID
    started_at: datetime
    emitted_at: datetime
    poll_cycles: int = Field(ge=0)
    committed_processed: int = Field(ge=0)
    last_poll_at: datetime | None = None
    last_progress_at: datetime | None = None

    @model_validator(mode="after")
    def valid(self):
        if self.version != 1 or self.worker != "account_outbox":
            raise ValueError("unsupported heartbeat")
        times = (self.started_at, self.emitted_at, self.last_poll_at, self.last_progress_at)
        if any(
            t is not None and (t.tzinfo is None or t.utcoffset().total_seconds() != 0)
            for t in times
        ):
            raise ValueError("UTC timestamps required")
        if self.started_at > self.emitted_at:
            raise ValueError("invalid startup time")
        if any(
            t is not None and not self.started_at <= t <= self.emitted_at
            for t in (self.last_poll_at, self.last_progress_at)
        ):
            raise ValueError("invalid checkpoint time")
        if (self.poll_cycles == 0) != (self.last_poll_at is None):
            raise ValueError("poll checkpoint mismatch")
        if (self.committed_processed == 0) != (self.last_progress_at is None):
            raise ValueError("progress checkpoint mismatch")
        return self


def _not_redirected(path: Path) -> None:
    try:
        info = path.lstat()
    except FileNotFoundError:
        return
    if stat.S_ISLNK(info.st_mode) or getattr(info, "st_file_attributes", 0) & 0x400:
        raise ValueError("reparse point rejected")


def local_path(instance: UUID | None = None) -> Path:
    base = os.environ.get("LOCALAPPDATA")
    if not base or not Path(base).is_absolute():
        raise ValueError("local app data unavailable")
    root = Path(base)
    if str(root).casefold() != str(Path.home() / "AppData" / "Local").casefold():
        raise ValueError("unexpected local app data location")
    _not_redirected(root)
    for part in (root / "FinGuard", root / "FinGuard" / "observability"):
        _not_redirected(part)
    directory = root / "FinGuard" / "observability" / DIRECTORY_NAME
    _not_redirected(directory)
    if instance is None:
        return directory
    if not isinstance(instance, UUID):
        raise ValueError("invalid worker instance")
    return directory / f"{instance}.json"


def _prepare(path: Path) -> None:
    # The production worker supplies only the validated per-user directory.
    for directory in (path.parent.parent.parent, path.parent.parent, path.parent):
        created = not directory.exists()
        directory.mkdir(mode=0o700, exist_ok=True)
        _not_redirected(directory)
        if created:
            os.chmod(directory, 0o700)
    _not_redirected(path)


class Publisher:
    def __init__(self, directory: Path):
        self.pid = os.getpid()
        self.instance = uuid4()
        self.path = directory / f"{self.instance}.json"
        self.started_at = datetime.now(UTC)
        self.poll_cycles = 0
        self.committed_processed = 0
        self.last_poll_at: datetime | None = None
        self.last_progress_at: datetime | None = None
        _prepare(self.path)
        if self.path.exists():
            raise ValueError("worker instance collision")
        self.emit()

    def emit(self, *, completed_poll: bool = False, processed: int = 0) -> None:
        if processed < 0 or (processed and not completed_poll):
            raise ValueError("invalid progress")
        now = datetime.now(UTC)
        if completed_poll:
            self.poll_cycles += 1
            self.last_poll_at = now
            self.committed_processed += processed
            if processed:
                self.last_progress_at = now
        record = Heartbeat(
            pid=self.pid,
            instance=self.instance,
            started_at=self.started_at,
            emitted_at=now,
            poll_cycles=self.poll_cycles,
            committed_processed=self.committed_processed,
            last_poll_at=self.last_poll_at,
            last_progress_at=self.last_progress_at,
        )
        data = record.model_dump_json().encode("utf-8")
        if len(data) > MAX_BYTES:
            raise ValueError("heartbeat too large")
        _not_redirected(self.path)
        if self.path.exists() and read(self.path).instance != self.instance:
            raise ValueError("worker instance changed")
        temporary = self.path.with_name(f".{self.instance}.{uuid4()}.tmp")
        _not_redirected(temporary)
        fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
            for attempt in range(3):
                try:
                    os.replace(temporary, self.path)
                    break
                except PermissionError:
                    if attempt == 2:
                        raise
                    time.sleep(0.01)
            os.chmod(self.path, 0o600)
        finally:
            temporary.unlink(missing_ok=True)

    def close(self) -> None:
        try:
            current = read(self.path)
            if current.pid == self.pid and current.instance == self.instance:
                self.path.unlink()
        except (OSError, ValueError, ValidationError):
            pass


def read(path: Path) -> Heartbeat:
    _not_redirected(path.parent)
    _not_redirected(path)
    if not path.exists():
        raise FileNotFoundError("heartbeat missing")
    if not path.is_file() or path.stat().st_size > MAX_BYTES:
        raise ValueError("missing or oversized heartbeat")
    with path.open("rb") as handle:
        raw = handle.read(MAX_BYTES + 1)
    if len(raw) > MAX_BYTES:
        raise ValueError("oversized heartbeat")

    def no_duplicates(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate heartbeat field")
            result[key] = value
        return result

    json.loads(raw, object_pairs_hook=no_duplicates)
    return Heartbeat.model_validate_json(raw)
