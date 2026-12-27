# One-shot account-state recovery — local engineering only

This procedure applies only to an **approved disposable schema** in the local
`finguard_test` database. The CLI refuses other targets. It is not a production
recovery command, scheduler, or permission to alter a retained fixture. The
account-state worker normally consumes committed outbox events; recovery is
separately invoked after an order-related late/equal-time quarantine.

## Preconditions and target verification

1. From the repository root, use the existing virtual environment. Keep the
   PostgreSQL URL in a private environment/passfile, never in a shared transcript.
   Set `DATABASE_URL` to an approved `postgresql+psycopg` URL for loopback
   `finguard_test`, port 5432, with the URL option
   `-csearch_path=finguard_04…_test…`. The exact allowlist is enforced by
   `require_local_test_url()` in
   `backend/app/native_intelligence/reconciliation_04s_r2.py`; do not bypass it.
2. Independently verify the connected database is `finguard_test`, the schema
   is the intended disposable schema, the server is loopback, and the schema's
   Alembic revision matches `.\.venv\Scripts\python.exe -m alembic heads`.
   `alembic heads` describes source code; `alembic current` with this URL reads
   the selected database. Do not run `upgrade` as part of this recovery step.
3. Check available storage and a restorable fixture backup. Identify the
   account-state worker process **you own**, quiesce it gracefully, and verify it
   exited before recovery. Do not terminate unknown processes or the shared
   PostgreSQL service. Financial posting need not stop, but any committed
   events during reconstruction must be drained by the normal worker after it
   restarts. Do not run two recovery CLI processes for the same schema.

## Discover state without changing it

With an authenticated analyst/admin session, `GET
/api/v1/native-intelligence/health` reports `state_backend`, `replay_required`,
`recovery_status` and a quarantine count. Check the route prefix against the
running API; do not interpret the count as exact current event disposition.
`GET /api/v1/native-intelligence/quarantine?limit=50` is a bounded incident
list. The API reports provisional completeness, not a chronological watermark.

For an approved schema, a **read-only** SQL session may inspect the durable
state directly. Record only aggregate status, not event IDs or payloads:

```sql
BEGIN READ ONLY;
SELECT revision, replay_required FROM native_intelligence_cursor_v2 WHERE id = 1;
SELECT status, generation, attempt_count, jsonb_array_length(trigger_event_ids) AS triggers,
       reconstructed_events, next_retry_at
FROM native_reconciliation_requests WHERE id = 1;
SELECT status, count(*) FROM native_intelligence_events GROUP BY status;
ROLLBACK;
```

If the cursor is inactive, migration is absent, provenance is inconsistent, or
the target identity cannot be verified, **stop**. `operator_required` is a
terminal safety state for this runner; do not edit it to force a retry.

## Invoke exactly one attempt

From the repository root in a private PowerShell session, after setting the
verified `DATABASE_URL` without echoing it:

```powershell
$env:PYTHONPATH = 'backend'
$env:FG_ENABLE_NATIVE_RECONCILIATION = 'local_engineering'
.\.venv\Scripts\python.exe -m app.native_intelligence.reconciliation_04s_r2 --once
Remove-Item Env:FG_ENABLE_NATIVE_RECONCILIATION
```

The command accepts only `--once`, validates the URL and database target, and
prints a JSON result. It performs one claim/rebuild attempt. Its accepted cap
is **1,000 events**; exceeding the supported reconstruction limit fails safely
into `operator_required` without partial replacement. Do not increase the cap
or retry in a loop. A retryable failure has bounded backoff and at most five
attempts. An idle result may mean no eligible request, a live claim, backoff,
or terminal intervention; inspect the durable state instead of assuming success.

## Verify and hand back

For `completed` or `completed_prior`, recheck the cursor (`replay_required`
must be false), request status (`completed`), quarantined/processed receipt
statuses and observation revisions. Originals must remain immutable; a first
result for a previously unobserved event is retrospective. Verify the fixture's
wallet balances and balanced journals against its pre-run receipt. Confirm
committed outbox events created during recovery remain discoverable and are
processed after the owned account-state worker restarts. One completed request
does not establish global chronological completeness.

For `retryable`, record attempt count and `next_retry_at`; a later **manual**
one-shot invocation is allowed only after eligibility and target checks. For
`operator_required`, retain quarantine, request and financial evidence and
escalate to an operator; do not clear flags manually. A crash after a corrected
commit can yield `completed_prior` on retry. Generation fencing prevents an
abandoned claimant from completing after another claim. Record command status,
bounded timings, aggregate counts and version only; redact URLs, credentials,
event IDs and financial payloads. Keep any failed-attempt receipt.

Unset the local opt-in, close the private shell, and restart only the known
owned account-state outbox worker. With the same verified application schema
in `DATABASE_URL`, from `backend/` the supported foreground command is:

```powershell
..\.venv\Scripts\python.exe -m app.native_intelligence.worker --transport outbox --state-backend account
```

Keep ownership of this process and stop it gracefully when the local session
ends; do not launch a second worker inadvertently.
Verify startup, durable processing and clean shutdown independently. There is
no unattended recovery scheduler or proof of worker progress from mere PID
existence.
