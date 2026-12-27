"""Fail-closed target selection for historical synthetic integration fixtures.

An allowlisted URL is necessary but not sufficient: the connected role, address,
server version, schema ownership and pristine migrated contents are verified.
A schema that may contain retained evidence is never deliberately cleared here.
"""

import os
import re

from sqlalchemy import text
from sqlalchemy.engine import make_url

from app.native_intelligence.disposable_guard import verify_pristine_schema, verify_test_connection


def validate_historical_url(url: str, prefix: str) -> str:
    if any(
        os.environ.get(name) for name in ("PGHOSTADDR", "PGSERVICE", "PGSERVICEFILE", "PGOPTIONS")
    ):
        raise ValueError("disposable target override rejected")
    if not re.fullmatch(r"finguard_[a-z0-9_]+_", prefix):
        raise ValueError("invalid disposable schema prefix")
    try:
        parsed = make_url(url)
        options = parsed.query.get("options", "")
        suffix = (
            r"(?:er01b_)?[0-9a-f]{10,32}"
            if prefix == "finguard_04p_close_restore_"
            else r"[0-9a-f]{10,32}"
        )
        match = re.fullmatch(r"-csearch_path=(" + re.escape(prefix) + suffix + r")", options)
        if (
            parsed.drivername != "postgresql+psycopg"
            or parsed.host != "127.0.0.1"
            or parsed.port not in (None, 5432, 55461)
            or parsed.database != "finguard_test"
            or parsed.username != "fg_test_owner"
            or set(parsed.query) != {"options"}
            or not match
            or len(match.group(1)) > 63
        ):
            raise ValueError
        return match.group(1)
    except (ValueError, TypeError, AttributeError):
        raise ValueError("verified disposable test URL required") from None


def verify_historical_connection(connection, schema: str, *, pristine: bool = True) -> None:
    verify_test_connection(connection)
    row = connection.execute(
        text(
            "select current_database(), current_user, host(inet_server_addr()), "
            "inet_server_port(), current_setting('server_version_num'), current_schema()"
        )
    ).one()
    if (
        tuple(row[:3]) != ("finguard_test", "fg_test_owner", "127.0.0.1")
        or row[3] not in (5432, 55461)
        or tuple(row[4:]) != ("160016", schema)
    ):
        raise RuntimeError("disposable connection identity mismatch")
    owner = connection.scalar(
        text("select pg_get_userbyid(nspowner) from pg_namespace where nspname=:schema"),
        {"schema": schema},
    )
    if owner != "fg_test_owner":
        raise RuntimeError("disposable schema owner mismatch")
    superuser = connection.scalar(
        text("select rolsuper from pg_roles where rolname = current_user")
    )
    if superuser is not False:
        raise RuntimeError("disposable test role must not be superuser")
    if pristine:
        verify_pristine_schema(connection, schema)
