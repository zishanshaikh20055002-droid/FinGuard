# Local Redis feature store

PostgreSQL remains the financial authority. The supported Redis projection is fixed
at `v1`; rebuild and activation are unavailable. Use a dedicated Redis instance
with restricted loopback exposure and access limited to trusted local operators.

## Generate identities

From the repository root in PowerShell 7, run:

```powershell
.\infra\scripts\provision-redis-secrets.ps1
```

The script requires the project `.venv`, creates `%LOCALAPPDATA%\FinGuard-Redis-Credentials`
with restricted Windows ACLs, and generates `redis.env`, `redis-users.acl` and
`READY`. Use the output only when `READY` exists and its directory and files remain
restricted. The script refuses an existing directory. For deliberate rotation,
provide `-OutputDirectory` with a new absolute direct child of `%LOCALAPPDATA%`,
then coordinate replacement of the ACL and all three application credentials.
Never copy credential values to terminal commands, logs or source control.

The canonical application ACL generator disables the default user and creates
reader, writer and provisioner identities. `redis.env` supplies the three required
settings: `FINGUARD_REDIS_URL`, `FINGUARD_REDIS_WRITER_URL` and
`FINGUARD_REDIS_PROVISIONING_URL`. A legacy single URL is rejected.

## Start the service

Set `FINGUARD_REDIS_ACL_FILE` to the absolute path of the generated
`redis-users.acl` without echoing credentials. Ensure Docker can read that file
without broadening access to `redis.env`. Start only the Redis service with
`docker compose -f infra/compose.yaml up -d redis`. The Compose service binds
loopback and uses the specified ACL file read-only. Stop it without deleting its
volume; never use `down -v` for retained data. File sharing and named-volume
permissions depend on the local Docker installation and require qualification.

Load the three settings from the protected environment file using the approved
local secret mechanism. On a verified fresh PostgreSQL schema and empty dedicated
Redis database, use `initialize_from_settings` as described in
[fixed-projection.md](fixed-projection.md) before starting consumers and readers.
Existing history, missing metadata, ambiguous state or lost projection data require
reconciliation; do not reset or silently adopt them. No historical rebuild or
switching workflow is supported. Privileged Docker operators and processes sharing
the writer credential remain trusted; Redis ACLs cannot distinguish them.
