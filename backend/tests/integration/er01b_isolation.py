"""Per-test, retained disposable schemas for the stateful ER-01B fixtures."""

import os
import subprocess
import sys
from uuid import uuid4

import pytest
from backend.tests.integration.historical_target_guard import (
    validate_historical_url,
    verify_historical_connection,
)
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url


@pytest.fixture(autouse=True)
def fresh_er01b_schema(monkeypatch):
    url = os.getenv("FINGUARD_04S_FINAL_ARCHIVE_URL")
    if not url:
        pytest.skip("FINGUARD_04S_FINAL_ARCHIVE_URL not configured")
    verified_schema = validate_historical_url(url, "finguard_04p_close_restore_")
    parsed = make_url(url)
    engine = create_engine(url, hide_parameters=True, pool_size=1, max_overflow=0)
    schema = "finguard_04p_close_restore_er01b_" + uuid4().hex[:10]
    try:
        with engine.begin() as connection:
            verify_historical_connection(connection, verified_schema)
            identity = connection.execute(
                text(
                    "SELECT current_database(), current_user, host(inet_server_addr()), "
                    "inet_server_port(), current_setting('server_version_num'), current_schema()"
                )
            ).one()
            assert identity[:5] == (
                "finguard_test",
                "fg_test_owner",
                "127.0.0.1",
                connection.engine.url.port or 5432,
                "160016",
            )
            assert identity[5].startswith("finguard_04p_close_restore_")
            assert (
                connection.scalar(
                    text("SELECT count(*) FROM pg_namespace WHERE nspname = :name"),
                    {"name": schema},
                )
                == 0
            )
            connection.execute(text('CREATE SCHEMA "' + schema + '"'))
    finally:
        engine.dispose()
    child_url = parsed.update_query_dict({"options": "-csearch_path=" + schema}).render_as_string(
        hide_password=False
    )
    env = dict(os.environ, DATABASE_URL=child_url)
    migrated = subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        env=env,
        capture_output=True,
        timeout=60,
        check=False,
    )
    assert migrated.returncode == 0, "disposable ER-01B migration failed"
    monkeypatch.setenv("DATABASE_URL", child_url)
    monkeypatch.setenv("FINGUARD_04S_FINAL_ARCHIVE_URL", child_url)
