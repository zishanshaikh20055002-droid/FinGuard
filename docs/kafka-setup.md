# Local Kafka setup

FinGuard's local event broker uses the official Apache Kafka JVM image `apache/kafka:4.4.0` in single-node KRaft combined broker/controller mode. Its host listener binds only to `127.0.0.1:9092`; the Python application uses that address. A named `kafka_data` volume preserves broker metadata and records across container restarts. This is a development setup, not a highly available cluster.

Start only the Kafka service from the repository root. The password shown below is a non-secret placeholder for this single-service Compose parse; do not reuse it as a database credential. The Compose file requires PostgreSQL interpolation values even when that service is not selected, so supply inert values for this command if they are absent from `.env`:

```powershell
$env:POSTGRES_DB = 'compose_interpolation_only'
$env:POSTGRES_USER = 'compose_interpolation_only'
$env:POSTGRES_PASSWORD = 'YOUR_POSTGRES_PASSWORD'
docker compose -f infra/compose.yaml up -d kafka
```

Create the two topics safely and verify their metadata:

```powershell
.\infra\scripts\provision-kafka-topics.ps1
```

The script creates `finguard.events` and `finguard.integration.events` only when absent, with three partitions, replication factor one, and `min.insync.replicas=1`. It does not delete/recreate existing topics; it reports incompatible existing metadata. Producers use aggregate UUID keys, so ordering is per partition/key and there is no global ordering guarantee.

The default local client configuration is `FINGUARD_KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092`, client ID `finguard-outbox`, `PLAINTEXT`, topic `finguard.events`. PLAINTEXT is acceptable only for this loopback-only prototype. Production requires TLS, authentication, broker authorization, secret management, multiple brokers, and replication settings designed for the availability target.

The outbox dispatcher updates PostgreSQL only after Kafka's delivery callback reports broker acknowledgement. The resulting transport is at least once: a crash after acknowledgement but before the outbox update can publish the same event again. Consumers commit their PostgreSQL inbox/projection transaction before committing the Kafka offset. The feature worker retries known transient Redis, database, and network errors at most five times with bounded backoff. It exits without committing the offset for permanent validation errors or after transient retry exhaustion. There is no durable consumer DLQ/quarantine path; operator remediation is required before the group can proceed past a poison message.

Kafka automatic topic creation is disabled. Clean container restart recovery uses the persistent volume; it does not demonstrate host/power-loss durability. Replication factor one has no replica failover.

## Live integration tests

The ordinary pytest suite excludes tests marked `kafka_live`. To run the live suite, start Kafka, Redis, and native PostgreSQL first. Confirm the integration topic with the provisioning script above. Tests fail during preflight if Docker, the exact local Kafka/Redis images, broker metadata, Redis credentials, or the required PostgreSQL role/database are unavailable.

Load the ignored `.env` values into this PowerShell process without displaying them, then select the dedicated test database and integration topic:

```powershell
Get-Content .env | ForEach-Object {
  if ($_ -match '^\s*([^#][^=]+)=(.*)$') {
    [Environment]::SetEnvironmentVariable($Matches[1], $Matches[2], 'Process')
  }
}
$env:FINGUARD_TEST_DATABASE_URL = 'postgresql+psycopg://fg_test_runner@127.0.0.1:5432/finguard_test'
$env:DATABASE_URL = $env:FINGUARD_TEST_DATABASE_URL
$env:FINGUARD_KAFKA_BOOTSTRAP_SERVERS = '127.0.0.1:9092'
$env:FINGUARD_KAFKA_TOPIC = 'finguard.integration.events'
$env:FINGUARD_KAFKA_INTEGRATION = '1'
$env:PYTHONPATH = 'backend'
```

Run the opt-in live suite explicitly:

```powershell
.\.venv\Scripts\python.exe -m pytest -q -m kafka_live backend/tests/integration/test_kafka_live.py
```

The tests use unique event IDs, aggregate IDs, client IDs, Redis prefixes, and consumer groups. They retain uniquely identified test outbox, inbox, and posted transaction rows in `finguard_test`; no historical data or topic records are deleted. Redis test keys use isolated prefixes and are expired. Integration topic records are retained, and tests start consuming at captured partition high-water marks or assign the exact target offset. The same aggregate key is checked for one partition with increasing offsets; tests make no cross-partition order assertion.

Run the ordinary regression suite separately. It excludes the opt-in Kafka suite by default; the migration-downgrade test remains excluded to preserve the existing migration test database:

```powershell
.\.venv\Scripts\python.exe -m pytest -q --ignore=backend/tests/integration/test_migration_downgrade.py
```

The Kafka suite covers real publisher acknowledgements and round trips, PostgreSQL outbox failure/retry and successful publication, producer crash-window duplicates with inbox deduplication, consumer offset ordering and both inbox crash windows, poison-message fail-stop behavior, and Redis-before-inbox recovery through real Kafka. Delivery is still at least once.
