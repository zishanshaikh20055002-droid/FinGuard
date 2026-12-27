# Fixed projection operations

The supported namespace is `v1`. Online/offline activation, candidate rebuild and
coordinated/authoritative runtime flags remain unsupported. Activation returns
HTTP 409. PostgreSQL remains the financial authority.

## Fresh initialization

`app.features.provisioning.initialize_fresh_projection(session_factory, store,
schema=...)` is the one-time provisioning interface. It is never called by normal
startup and must be invoked only by the operator against an independently verified
local target, with a dedicated empty Redis database and the current migrated
PostgreSQL schema. `store` is the existing `RedisFeatureStore`; its socket/connect
timeouts remain two seconds. The factory must return a new operation-owned Session
with finite connection/pool acquisition timeouts. It must not return a caller's
transaction or connect to the original financial database for qualification.

The operation takes transaction-local one-second lock and two-second statement
budgets, checks a ten-second monotonic operation budget, and holds SHARE locks on
financial history, committed source, inbox, quarantine, archive, observation and
writer-record tables until Redis initialization returns. Any retained evidence or
non-initial projection-control state rejects fresh initialization. Missing tables
also reject. Locks block supported source writes briefly; lock/deadline failures
are explicit. Pool acquisition itself is governed by the supplied factory.

Redis performs an atomic `DBSIZE == 0` check and sets the fixed marker. This rejects
all existing keys, including foreign keys, missing-marker feature state, alternate
namespaces, building state, and partial previous initialization. No keys are
deleted or overwritten. A valid marker is not independently sufficient evidence
of complete projection coverage.

A lost response or database error is reported as requiring verification. There is
no automatic retry or cleanup. Inspect the retained source and Redis state before
resuming. Do not treat a timeout as non-application.

## Existing state

An existing v1 store is left unchanged. Existing compatible state needs prior
initialization evidence plus bounded diagnostic reconciliation; a matching
non-snapshot diagnostic is not an activation or completeness certificate.
Missing-marker nonempty state, alternate/building namespaces, retained source
history with an empty projection, uncertain receipts/deduplication, or partial
Redis effects require reconciliation. They are never automatically adopted.
Historical reconstruction is not implemented by this fresh-only interface; such
targets remain unavailable rather than returning incomplete features as complete.

The supported deployment must control Redis credentials and exclude arbitrary
external writes. These application checks do not attest to external writer
exclusion or prove historical completeness after unsupported deletion/restore.

Ordinary event reads reject more than 10,000 raw candidates. Mutation expiry
cleanup rejects over 10,000 expired rows per account before feature writes.
Rejection does not truncate results or authorize a low-risk decision.

## Local writer boundary and qualification status

A supported local deployment requires a dedicated Redis instance with no public
listener, authenticated scoped application identities and an operator-controlled
service account. The operator must ensure unsupported legacy writers do not share
the instance or writer credential. Read-only identities must be unable to write.
Redis administrators and processes sharing writer credentials remain trusted; ACLs
cannot distinguish them. Restrict access to Docker or equivalent service controls.

The Batch 44 disposable container used network mode `none`, but its default user
had `nopass` and full access. It is a test fixture, not a qualified deployment.
Do not expose or use that configuration as the supported authenticated boundary.
Authenticated least-privilege writer provisioning and exclusion of unauthorized
legacy processes remain unqualified; do not infer them from loopback or network
isolation alone.

## Authenticated local setup

Use a dedicated Redis instance with restricted loopback exposure and a trusted
operator. Generate three distinct high-entropy passwords in a secure local
secret manager. Pass them to `app.features.redis_acl.render_acl` and install the
returned ACL text in a service-owned file readable only by the Redis service
account. Do not print credentials or commit the ACL file. Start Redis with
`--aclfile <secure-acl-file>`; the generated file disables the default user.
The reader, writer and provisioner usernames are `finguard_reader`,
`finguard_writer` and `finguard_provisioner`. Set `FINGUARD_REDIS_URL`,
`FINGUARD_REDIS_WRITER_URL` and `FINGUARD_REDIS_PROVISIONING_URL` to their
respective authenticated Redis URLs on the same endpoint and database. Supply
credentials only through the approved local secret mechanism. Single-URL setups
are rejected.

On a verified fresh migrated PostgreSQL schema and empty dedicated Redis database,
call `initialize_from_settings(session_factory, settings, schema=<schema>)` as
the trusted operator before starting consumers or feature readers. It refuses
existing history or Redis state. Confirm initialization before starting the
consumer, then start the application reader. Preserve the ACL file and secret
material across Redis restarts. The test fixture uses ephemeral Redis storage:
restart tests verify ACLs, not persistence of projection data. Do not use this
procedure to reset an existing projection.

Restrict access to Docker/service administration and the writer credential.
Redis ACLs cannot distinguish a stale process holding the writer credential or a
privileged operator. The local Docker-exec qualification does not establish the
network transport, real client connection, or production readiness.
