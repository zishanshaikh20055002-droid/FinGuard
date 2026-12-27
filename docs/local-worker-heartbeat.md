# Local account-state worker heartbeat

This is a **one-shot, opt-in local diagnostic**, not a supervisor or alert.
No heartbeat table, network listener, customer data or long-term log is added.
Only the account-state committed-outbox worker emits this signal.

From `backend/`, set `FG_LOCAL_WORKER_HEARTBEAT=1` in the **owned worker's**
private environment, then launch the existing command:

```powershell
$env:FG_LOCAL_WORKER_HEARTBEAT = '1'
..\.venv\Scripts\python.exe -m app.native_intelligence.worker --transport outbox --state-backend account
```

Without that variable the worker does not create or update a heartbeat. The
file is `FinGuard/observability/account-outbox/<startup-UUID>.json` under the worker's
per-user local application data. Microsoft Store Python may map that logical
path to its own `LocalCache/Local`; use the **same repository interpreter** for
the one-shot reader. The file is at most 512 bytes, allowlisted JSON v1 with
PID, random startup instance, UTC startup/emission/checkpoint times, completed
poll-cycle count and worker-reported post-commit processed count. It contains
no account, transaction, credential, event ID or financial payload. It is
atomically replaced within its own instance file and rejects reparse points.
Separate workers can publish concurrently; this is **not** a worker ownership
lock. Orderly shutdown removes only the matching instance file. A crash can
leave its file behind; staleness is reported rather than treated as health.
The local path inherits the current
user profile ACL; verify ACL policy on other Windows installations before use.

To pin the reader, first choose the intended startup UUID from the bounded
per-instance directory listing. Do not pick an arbitrary file when several
workers exist. In a private shell, set `FG_OBSERVED_WORKER_INSTANCE` to that
UUID, then read its non-secret PID with the same interpreter. From `backend/`:

```powershell
Get-ChildItem "$env:LOCALAPPDATA\FinGuard\observability\account-outbox" -Filter '*.json' -File | Select-Object -First 32 -ExpandProperty Name
$env:FG_OBSERVED_WORKER_INSTANCE = '<chosen-startup-UUID>'
$env:FG_OBSERVED_WORKER_PID = ..\.venv\Scripts\python.exe -c "import os; from uuid import UUID; from app.observability.worker_heartbeat import local_path,read; print(read(local_path(UUID(os.environ['FG_OBSERVED_WORKER_INSTANCE']))).pid)"
$env:FG_LOCAL_OBSERVABILITY = '1'
..\.venv\Scripts\python.exe -m app.observability.local_once
Remove-Item Env:FG_LOCAL_OBSERVABILITY
```

The existing database readiness probe additionally needs `FG_OBSERVED_PSQL`
set to the installed local `psql.exe` path and optionally
`FG_OBSERVED_PG_PORT` (default 5432). It uses the existing passfile without
echoing credentials and enforces a two-second subprocess deadline. Leave
those values unset if only the worker signal is needed; database readiness
will remain UNKNOWN. The reader prints fixed fields only and retains nothing.

`worker_silence` is a process-existence check, not progress. `worker_heartbeat`
HEALTHY means the expected live instance emitted within 120 seconds.
`worker_poll_cycle` HEALTHY means it completed a poll within that interval.
`worker_committed_progress` HEALTHY means it reported at least one accepted
`processed` result after a committed worker operation within that interval.
An empty eligible queue legitimately yields no new progress, so that signal is
UNKNOWN. A stale/mismatched/stopped worker is DEGRADED; malformed evidence is
UNKNOWN and a permission failure is UNAVAILABLE. The heartbeat does **not**
prove all events were processed, correct feature computation, or independent
receipt reconciliation. Eligible backlog, oldest pending age, historical
recovery disposition and chronological completeness remain UNKNOWN.

For a clean stop, use the owned worker's normal console termination and verify
that only its file disappears. Do not kill unrelated processes. A crash leaves
its own stale file; a new worker publishes under a new UUID and does not
overwrite or delete it. A transient Windows read denial during atomic replacement
is reported as unavailable, never healthy. Do not use this diagnostic to
trigger automatic reconciliation.
