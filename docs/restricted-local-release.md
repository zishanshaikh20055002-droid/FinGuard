# Restricted local release

FinGuard is a simulated financial application. The supported local scope uses PostgreSQL for financial records, authentication, authorization, and native account-state intelligence. Run the account-state worker with `--transport outbox --state-backend account`. It does not require a Kafka broker or integrated Redis projection consumer. This release is not approved for production or real financial transactions.

Use the source checkout and verified database-owner role to run `alembic upgrade head` from the repository root. Confirm the intended database, role, and schema before migration; a repository head does not prove that a database was upgraded. Use a restricted application role afterward. The backend wheel does not include the migration tree. See [PostgreSQL setup](postgresql-setup.md) and [frontend setup](../frontend/README.md).

The fixed-v1 Redis projection was qualified separately. Redis crash durability and native post-mutation response loss remain unqualified. Kafka deployment, projection switching, and historical reconstruction are unsupported in this local release. Historical rollback is unsupported without a separately verified backup/restore procedure and qualified migration path.

Local qualification includes 540 passing backend unit tests, 54 passing synthetic ML tests, 12 passing frontend tests, 26 distinct recovery integration tests across separate runs, five live Redis fixtures, and an actual PostgreSQL-backed Chromium workflow with a committed transfer response-loss retry. These are separate scopes and runs, not production certification or evidence of real-world fraud effectiveness.

Private research data, restricted datasets, and rights-unverified material are not distributed. Production frontend builds disable private research navigation. Guarded optional utilities included in the package are not qualified release capabilities. Local operators, Docker administrators, and processes holding the same authorized credentials are trusted boundaries. Protect credentials and use only independently verified disposable targets for fixtures.
