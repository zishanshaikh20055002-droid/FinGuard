"""Fail-closed identity checks for legacy local test-only database writers."""

import os
import re
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.engine import make_url

_FORBIDDEN_PG_ENV = ("PGHOSTADDR", "PGSERVICE", "PGSERVICEFILE", "PGOPTIONS")
_SCHEMA = re.compile(r"finguard_04l_test_[0-9a-f]{10,32}\Z")


def validate_test_url(url: str, *, require_schema: bool) -> str | None:
    if not url or any(os.environ.get(name) for name in _FORBIDDEN_PG_ENV):
        raise RuntimeError("verified local disposable target required")
    try:
        parsed = make_url(url)
    except Exception as exc:
        raise RuntimeError("verified local disposable target required") from exc
    if (
        parsed.drivername != "postgresql+psycopg"
        or parsed.host != "127.0.0.1"
        or parsed.port not in (None, 5432, 55461)
        or parsed.database != "finguard_test"
        or parsed.username != "fg_test_owner"
    ):
        raise RuntimeError("verified local disposable target required")
    if not require_schema:
        if parsed.query:
            raise RuntimeError("base test URL must not contain query options")
        return None
    options = parsed.query.get("options")
    prefix = "-csearch_path="
    if (
        set(parsed.query) != {"options"}
        or not isinstance(options, str)
        or not options.startswith(prefix)
        or not _SCHEMA.fullmatch(options[len(prefix) :])
    ):
        raise RuntimeError("fresh disposable demo schema required")
    return options[len(prefix) :]


def verify_test_connection(connection, *, schema: str | None = None) -> None:
    row = connection.execute(
        text(
            "select current_database(), current_user, host(inet_server_addr()), "
            "inet_server_port(), current_setting('server_version_num'), current_schema()"
        )
    ).one()
    if (
        tuple(row[:3]) != ("finguard_test", "fg_test_owner", "127.0.0.1")
        or row[3] not in (5432, 55461)
        or row[4] != "160016"
    ):
        raise RuntimeError("unexpected disposable database identity")
    if row[3] == 55461:
        isolated = connection.execute(
            text(
                "select current_setting('data_directory'), current_setting('listen_addresses'), "
                "(select system_identifier::text from pg_control_system())"
            )
        ).one()
        expected = (
            Path(__file__).resolve().parents[3]
            / "artifacts/fraud-improvement/experiment-010B"
            / "replay-provenance-prototype-04u02b/disposable-pg-data"
        )
        if (
            Path(isolated[0]).resolve() != expected.resolve()
            or isolated[1] != "127.0.0.1"
            or isolated[2] != "7722593084181218144"
        ):
            raise RuntimeError("unexpected isolated cluster identity")
    if schema is None:
        return
    if row[5] != schema or not _SCHEMA.fullmatch(schema):
        raise RuntimeError("unexpected disposable schema")
    owner = connection.scalar(
        text("select pg_get_userbyid(nspowner) from pg_namespace where nspname = :schema"),
        {"schema": schema},
    )
    if owner != "fg_test_owner":
        raise RuntimeError("unexpected disposable schema owner")
    verify_pristine_schema(connection, schema)


def verify_pristine_schema(connection, schema: str) -> None:
    # Inspect every relation in the verified schema. Unknown views/foreign tables
    # cannot safely be used as evidence of an empty local fixture.
    relations = connection.execute(
        text(
            "SELECT c.relname, c.relkind FROM pg_class c "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = :schema AND c.relkind IN ('r','p','f','v','m')"
        ),
        {"schema": schema},
    ).all()
    names = {name for name, _kind in relations}
    required = {
        "alembic_version",
        "native_outbox_scan_checkpoint",
        "native_intelligence_state",
        "native_intelligence_cursor_v2",
    }
    if not required.issubset(names):
        raise RuntimeError("disposable demo schema is incomplete")
    for name, kind in relations:
        if kind not in ("r", "p"):
            raise RuntimeError("unsupported relation in disposable schema")
        if name == "alembic_version":
            if connection.scalar(text("select count(*) from alembic_version")) != 1:
                raise RuntimeError("invalid migration metadata")
        elif name == "feature_projection_control":
            control = connection.execute(
                text(
                    "select id, generation, state, active_version, candidate_version "
                    "from feature_projection_control"
                )
            ).all()
            if len(control) != 1 or tuple(control[0]) != (1, 0, "uninitialized", None, None):
                raise RuntimeError("projection control is not pristine")
        elif name == "native_outbox_scan_checkpoint":
            if (
                connection.scalar(
                    text(
                        "select count(*) = 1 and bool_and(id = 1 and generation = 0 "
                        "and high_created_at is null and high_event_id is null "
                        "and last_created_at is null and last_event_id is null) "
                        "from native_outbox_scan_checkpoint"
                    )
                )
                is not True
            ):
                raise RuntimeError("outbox scan checkpoint is not pristine")
        elif name == "native_intelligence_cursor_v2":
            if (
                connection.scalar(
                    text(
                        "select count(*) = 1 and bool_and(id = 1 and revision = 0 "
                        "and not replay_required and not active and last_occurred_at is null "
                        "and last_available_at is null) from native_intelligence_cursor_v2"
                    )
                )
                is not True
            ):
                raise RuntimeError("native cursor is not pristine")
        elif name == "native_intelligence_state":
            from app.native_intelligence.engine import NativeShadowEngine

            state = connection.execute(
                text(
                    "select id, snapshot, revision, replay_required from native_intelligence_state"
                )
            ).all()
            expected = NativeShadowEngine(stream_identity="finguard-committed-outbox-v1").snapshot(
                compact=True
            )
            if len(state) != 1 or tuple(state[0]) != (1, expected, 0, False):
                raise RuntimeError("native state is not pristine")
        else:
            quoted = connection.dialect.identifier_preparer.quote_identifier(name)
            if connection.scalar(text(f"SELECT EXISTS (SELECT 1 FROM {quoted})")):
                raise RuntimeError("disposable demo schema is not empty")
