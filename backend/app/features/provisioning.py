"""One-time provisioning of an empty fixed-v1 store; never adopts history.

The caller supplies a trusted PostgreSQL factory and exact schema. This operation
owns its transaction. Supported source writers are blocked by table locks while
emptiness is established and the Redis initialization script runs. Redis must be
a dedicated empty database. Existing stores require separate reconciliation.
"""

import re
import time

from sqlalchemy import text

# Include live and archived source, receipts, observations and financial history.
# A missing table fails closed (the complete current migration head is required).
EMPTY_TABLES = (
    "transactions",
    "outbox_events",
    "event_inbox",
    "journal_entries",
    "journal_lines",
    "feature_event_quarantine",
    "native_archive_receipts",
    "native_archive_records",
    "native_archive_manifests",
    "native_risk_observations",
    "native_intelligence_events",
    "feature_projection_writers",
    "feature_projection_transition_owner",
)

FRESH_STORE_SCRIPT = """
-- DBSIZE is O(1), and no writer can interleave the test with SET.
-- Refuse every existing key, including unrelated, partial and alternate state.
if redis.call('DBSIZE') ~= 0 then return 0 end
redis.call('SET', KEYS[1], 'v1')
return 1
"""


class ProvisioningRejected(RuntimeError):
    """No usable projection was established; existing state is preserved."""


def initialize_fresh_projection(session_factory, store, *, schema: str) -> str:
    """Initialize only a proven empty supported source and empty Redis database.

    No reconstruction, switching, cleanup or adoption is attempted. A lost Redis
    response is unknown, not success; retry refuses the nonempty Redis database.
    Table locks bound admission delay to the local operation budget. Connection
    acquisition uses the supplied factory's configured pool/connect timeouts.
    """
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", schema):
        raise ValueError("invalid_provisioning_schema")
    deadline = time.monotonic() + 10
    session = session_factory()
    # Do not enter/close a caller-owned session: even closing it could roll back
    # unrelated work. Rejection leaves its transaction and lifecycle untouched.
    if session.in_transaction():
        raise ProvisioningRejected("operation_owned_session_required")
    try:
        with session:
            if session.get_bind().dialect.name != "postgresql":
                raise ProvisioningRejected("postgresql_required")
            with session.begin():
                session.execute(text("SET LOCAL statement_timeout = '2000ms'"))
                session.execute(text("SET LOCAL lock_timeout = '1000ms'"))
                tables = [f'"{schema}"."{name}"' for name in EMPTY_TABLES]
                session.execute(text("LOCK TABLE " + ", ".join(tables) + " IN SHARE MODE"))
                for table in tables:
                    if time.monotonic() >= deadline:
                        raise ProvisioningRejected("provisioning_deadline")
                    if session.scalar(text(f"SELECT EXISTS (SELECT 1 FROM {table})")):
                        raise ProvisioningRejected("source_history_requires_reconciliation")
                control = session.execute(
                    text(
                        f"SELECT state, generation, active_version, candidate_version "
                        f'FROM "{schema}".feature_projection_control FOR SHARE'
                    )
                ).one()
                if tuple(control) != ("uninitialized", 0, None, None):
                    raise ProvisioningRejected("unsupported_projection_control")
                if time.monotonic() >= deadline:
                    raise ProvisioningRejected("provisioning_deadline")
                result = store.client.eval(
                    FRESH_STORE_SCRIPT, 1, f"{store.key_prefix}:control:active"
                )
                if result != 1:
                    raise ProvisioningRejected("existing_store_requires_reconciliation")
                if time.monotonic() >= deadline:
                    raise ProvisioningRejected("provisioning_outcome_requires_verification")
        return "fresh_v1_initialized"
    except ProvisioningRejected:
        raise
    except Exception as exc:
        # No credentials, SQL parameters or server exception strings in output.
        raise ProvisioningRejected("provisioning_outcome_requires_verification") from exc


def initialize_from_settings(session_factory, settings, *, schema: str) -> str:
    """Provision through the designated maintenance identity only."""
    from app.features.service import feature_store

    store = feature_store(settings, role="provisioner")
    if store is None:
        raise ProvisioningRejected("provisioning_identity_required")
    return initialize_fresh_projection(session_factory, store, schema=schema)
