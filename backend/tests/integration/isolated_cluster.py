"""Exact opt-in identity for the owner-authorized standalone synthetic cluster."""

import os
import re
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.engine import make_url

DATA_DIRECTORY = (
    Path(__file__).resolve().parents[3]
    / "artifacts/fraud-improvement/experiment-010B"
    / "replay-provenance-prototype-04u02b/disposable-pg-data"
)


def validate_url(url):
    if any(os.getenv(key) for key in ("PGHOSTADDR", "PGSERVICE", "PGSERVICEFILE", "PGOPTIONS")):
        raise ValueError("unexpected libpq override")
    parsed = make_url(url)
    options = parsed.query.get("options", "")
    match = re.fullmatch(r"-csearch_path=(finguard_04t_head_[0-9a-f]{10})", options)
    if (
        (parsed.drivername, parsed.host, parsed.port, parsed.database, parsed.username)
        != ("postgresql+psycopg", "127.0.0.1", 55461, "postgres", "finguard_prototype")
        or set(parsed.query) != {"options"}
        or not match
    ):
        raise ValueError("unexpected isolated cluster target")
    return match[1]


def verify_connection(connection, schema):
    row = connection.execute(
        text(
            "SELECT current_database(), current_user, host(inet_server_addr()), "
            "inet_server_port(), current_setting('server_version_num'), current_schema(), "
            "current_setting('data_directory'), current_setting('listen_addresses'), "
            "(SELECT system_identifier::text FROM pg_control_system())"
        )
    ).one()
    if tuple(row[:6]) != ("postgres", "finguard_prototype", "127.0.0.1", 55461, "160016", schema):
        raise RuntimeError("isolated cluster identity mismatch")
    if (
        Path(row[6]).resolve() != DATA_DIRECTORY.resolve()
        or row[7] != "127.0.0.1"
        or row[8] != "7722593084181218144"
    ):
        raise RuntimeError("isolated cluster storage or ownership mismatch")
