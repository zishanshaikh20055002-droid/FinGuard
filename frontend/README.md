# FinGuard 010B-04M

## Start the local application

Run PowerShell at the FinGuard root. Use the existing Python 3.11 environment, Node 24 with npm, PostgreSQL 16 on loopback and Edge or a Playwright compatible Chromium executable. This addition assumes the accepted 04L checkout, including its migration, account, journal, authentication and outbox code. Existing local dependencies are installed. On a fresh checkout install the frontend with `npm --prefix frontend ci`.

Start the interactive fixture only against the disposable `finguard_test` database on loopback. The launcher's obsolete `postgres` default is rejected by its safety guard; set `FG_LOCAL_URL` explicitly. Use an authorized test role with schema creation rights and a local PostgreSQL passfile. Never use the original financial database or put a password in this URL, documentation, or command history. Verify the host, database, role and server version with a local `psql -w` connection before launch.

If Redis feature settings are configured, load all three authenticated reader, writer and provisioning URLs from the protected `redis.env` using your local secret mechanism; a partial configuration fails startup. The demo does not initialize or populate the Redis feature projection.

From the repository root:

```powershell
& 'C:\Program Files\PostgreSQL\16\bin\psql.exe' -w -X -h 127.0.0.1 -p 5432 -U fg_test_owner -d finguard_test -c 'select current_database(), current_user, inet_server_addr(), inet_server_port(), current_setting(''server_version'')'
$env:FG_LOCAL_URL='postgresql+psycopg://fg_test_owner@127.0.0.1:5432/finguard_test'
$env:FG_NATIVE_STATE_BACKEND='account'
.\.venv\Scripts\python.exe frontend\demo.py
```

The launcher requires `postgresql+psycopg`, database `finguard_test`, loopback host, port 5432 or the separately verified disposable cluster port 55461, and no URL query options. Port 5432 must never be used when it identifies the original financial service. It creates a fresh schema per run and runs `alembic upgrade head` from the repository root; the current source head is `010b04pc03`; verify with `alembic heads` before use. It runs account-state activation and the native worker from `backend`. Without `FG_NATIVE_STATE_BACKEND=account`, the launcher selects its legacy native worker. It creates temporary identities, seeds opening balances, submits ten service transfers, builds a marked demo bundle, and serves the API and app at http://127.0.0.1:5417. Use the temporary password and recipient UUID printed in your terminal. Stop with Ctrl+C; the launcher terminates its child processes. Test schemas remain for audit and require eventual operator cleanup.

1. Sign in as customer@demo.test and enter the printed recipient UUID. Review and confirm INR 249.00. Inspect the status timeline and transfer history.
2. In a separate browser profile sign in as analyst@demo.test. Open Monitor and select the matching observation. Inspect all features, including 30-day support. Open the investigation and explicitly confirm a demo legitimate finding, then withdraw it. Use the case queue to review revisions, assign an active analyst or admin by UUID, close or reopen. Use Operations to inspect the two quarantined opening entries.
3. Use admin@demo.test for the same investigation tools and session inspection. The private research interface is excluded from the release build.

## Manual service startup

The single launcher above owns normal demo startup and shutdown. Manual migration and service commands do **not** inherit its `FG_LOCAL_URL` safety guard. For manual operation, first verify a disposable `finguard_test` target and fresh schema, set `DATABASE_URL` to that exact schema, and run `alembic upgrade head` from the repository root with `backend` on `PYTHONPATH`. Run the native worker from the `backend` working directory using the same URL; do not run a second worker against an active demo. See [PostgreSQL setup](../docs/postgresql-setup.md) for the guarded test workflow. Never point manual commands at the original financial database.

For the automated demonstration stop other listeners on port 5417. This creates fresh data and owns startup and shutdown. Edge is the default. On this laptop the successful run used the installed Chromium headless shell.

```powershell
$env:FG_CHROMIUM="$env:LOCALAPPDATA\ms-playwright\chromium_headless_shell-1208\chrome-headless-shell-win64\chrome-headless-shell.exe"
.\.venv\Scripts\python.exe frontend/demo.py --verify output/playwright/04M
```

## Architecture and contracts

React 19 and TypeScript drive role-specific components. esbuild-wasm avoids native Rollup loading on this host. Inter and Lucide are bundled locally. Playwright performs real browser tests and Node's test runner covers precise amounts. JavaScript BigInt converts major-unit input directly into integer hundredths. json-bigint serializes exact request integers and preserves long response literals as strings. The four supported currencies have separate balances. No conversion is performed.

All paths are relative to /api/v1. POST /auth/login supplies the authenticated role, access and CSRF tokens. They stay in memory. The browser manages the existing HttpOnly refresh cookie. The app requires reauthentication on reload, expiry or HTTP 401. Logout sends bearer and CSRF headers to POST /auth/logout. React renders text fields as text. The UI shows allowlisted errors. Server authorization remains authoritative.

GET /accounts is the only added API. It requires wallet:own:read, restricts results to the principal's liability accounts, and uses the existing balance calculation with limit 1–25. GET /transactions and /transactions/{id} provide history and details. After an ambiguous POST /transactions outcome, the pending operation, original idempotency key and payload remain in browser storage. In the same browser profile, reauthenticate after a reload and retry that operation with the same identity and payload; editing it to create a new key is blocked. This recovery is not qualified if browser data is cleared or lost, in another profile or on another device. The current backend has no authenticated lookup that reconstructs a missing pending operation. If the browser record is unavailable, do not recreate the transfer: obtain operator reconciliation before considering a new operation.

Analysts and admins use GET /native-intelligence/observations, /observations/{id}, /health, /quarantine and /investigations under the same native prefix. Detail joins the authorized transaction read. Case creation uses POST /investigations, assignment and state use PATCH /investigations/{id}, feedback uses POST /investigations/{id}/feedback. The server supplies reviewer, availability and provenance. Admin session inspection uses GET /admin/users/{id}/sessions. No automated enforcement is exposed. The monitor fetches at most 12 observations and 50 cases plus health every 30 seconds on the visible first page only. Other pages use explicit queries. Distribution counts describe the current observation page, which can contain several revisions per event. The existing case detail endpoint returns the full feedback history. Add server pagination before long-running use.

Private research data and rights-unverified materials are not included in this release. The production build disables the private research interface.
