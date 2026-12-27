# Native financial shadow intelligence (010B-04K)

This package is separate from Handbook research inference, PaySim offline inference, `RiskProvider`, transaction authorization, balances and ledger posting. It produces local statistical observations, not fraud probabilities or decisions.

## Contract

`NativeEvent.from_envelope` accepts the repository's version-1 `EventEnvelope` for deterministic engineering fixtures. For production outbox records, `NativeEvent.from_verified_records` additionally compares the posted envelope with a posted `Transaction` and posted standard `JournalEntry`. The caller must obtain these records through a read-only committed-data query; merely claiming provenance is rejected. Only `transaction.posted` provides the account/currency/amount fields needed for transfer statistics. Failed, blocked and reversed events are observed with an exclusion status and never enter completed-transfer history. A reversal does not retroactively erase an executed transfer or become a fraud label.

`occurred_at` is the outbox event creation time. `available_at` is supplied by the observing consumer or replay and must be no earlier than occurrence. No native ingestion timestamp, event-time watermark or fraud-confirmation feed currently exists in the application. The engine requires nondecreasing event time; late events require a chronological replay. Equal-time events must be passed in a single event-ID-sorted group, scored against shared strict-past state.

Amounts are integer minor units. Every history key includes account and currency. The feature registry is frozen in `registry.py`. Windows are one hour, 24 hours, seven days and 30 days, with inclusive lower and exclusive scoring-time bounds. Missing history uses `null` for amount baseline, dispersion, amount ratio, previous-activity gap and long-rate ratio; count and sum features use zero. Low-support flags are explicit. Heuristic indicators have configurable thresholds and no effect on authorization.

`InvestigationFeedback` is a separate future-compatible contract. Confirmed outcomes require a trusted-investigation provenance marker, an availability time and increasing revisions; a live adapter must authenticate that marker. Withdrawal is distinct from a transaction reversal. The current application has no such trusted feed. The demo uses only an engineering-fixture `investigating` status, never fabricated fraud/legitimacy labels.

The checkpoint is versioned JSON, SHA-256 verified, tied to a stream identity and constrained to an explicit trusted directory. Observation queries use a read-only CLI. Checkpoint state and the query output are local demonstration artifacts, not a multi-process service store.

## Run from `backend/`

```powershell
..\.venv\Scripts\python.exe -m app.native_intelligence.demo --output ..\artifacts\fraud-improvement\experiment-010B\native-financial-intelligence-010B-04K
..\.venv\Scripts\python.exe -m app.native_intelligence.query --observations ..\artifacts\fraud-improvement\experiment-010B\native-financial-intelligence-010B-04K\observations.json --event-id 00000000-0000-0000-0000-000000004e2a
..\.venv\Scripts\python.exe -m app.native_intelligence.benchmark --rows 3000 --output ..\artifacts\fraud-improvement\experiment-010B\native-financial-intelligence-010B-04K
..\.venv\Scripts\python.exe -m pytest tests/unit/test_native_intelligence_04k.py -q
```

The fixture is deterministic and schema-compatible. It checks engineering behaviour, not classification accuracy. The benchmark is local in-process execution with tracing enabled; it does not represent a network endpoint or production deployment.

## 010B-04L durable shadow worker

Apply the current Alembic migration head before starting the service. From the repository root, with `DATABASE_URL` set to the verified intended database and migration-owner role, use `.\.venv\Scripts\python.exe -m alembic upgrade head`. Follow the target identification, backup and writer-quiescence procedure in [PostgreSQL setup](../../../docs/postgresql-setup.md). The repository head alone does not establish that an existing database has been upgraded; check its installed revision separately. The worker has a separate Kafka consumer group `finguard-native-intelligence-v1` and a committed-outbox polling transport. The latter works without a Kafka Python binary and was executed against a dedicated PostgreSQL test schema. Configure `DATABASE_URL` with the same PostgreSQL schema used by the application. From `backend/`:

```powershell
..\.venv\Scripts\python.exe -m app.native_intelligence.worker --transport outbox
# On hosts where confluent_kafka loads and the broker is configured:
..\.venv\Scripts\python.exe -m app.native_intelligence.worker --transport kafka
```

The worker runs independently of transaction authorization. A `NativeState` row is the authoritative rolling state, with processed-event receipts and versioned observations committed in the same PostgreSQL transaction. The Kafka transport acknowledges only after that commit; redelivery is checked against the receipt. The outbox transport uses committed rows with no receipt as its work queue. Missing transaction/journal records are retried then quarantined under Kafka; the outbox transport quarantines and flags them for operator review. No unverified transfer updates history.

Kafka keys events by transaction, not account. Across accounts and partitions it provides no global event-time completeness watermark. Every initial observation is marked `provisional_no_watermark`. A later or equal-time event arriving after a newer event is quarantined and sets `replay_required`; it is never silently folded into the original-time feature state. An operator can run `python -m app.native_intelligence.replay` after source repair. Replay rebuilds bounded chronological history from verified committed outbox rows, preserves original observations, and adds explicitly retrospective revisions. Unresolved quarantine without an outbox source remains flagged.

Authorized analyst/admin users can read `/api/v1/native-intelligence/observations`, `/health`, `/quarantine`, and `/investigations`, and can create/update investigations and record confirmed or withdrawn outcomes. Customers cannot read or write these resources. Feedback availability is assigned server-side; callers cannot submit the trusted provenance marker. The server records reviewer and revisions. No enforcement endpoint is provided.

In this environment, the installed `confluent_kafka` DLL was blocked by Windows Application Control, even though the Kafka container was healthy. The committed-outbox worker was therefore the actually executed asynchronous transport for 04L. The exact integration and performance receipts are under `artifacts/fraud-improvement/experiment-010B/native-live-intelligence-010B-04L/`.
