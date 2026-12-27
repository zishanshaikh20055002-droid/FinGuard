"""Downgrade preserves populated rejection evidence in a fresh test schema."""

from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from backend.tests.integration.historical_target_guard import (
    validate_historical_url,
    verify_historical_connection,
)
from sqlalchemy import insert, select, text
from sqlalchemy.exc import DBAPIError

from app.core.config import get_settings
from app.models import FeatureEventQuarantine


def test_empty_and_populated_downgrade(pg_engine, monkeypatch):
    url = pg_engine.url.render_as_string(hide_password=False)
    schema = validate_historical_url(url, "finguard_04t_head_")
    with pg_engine.connect() as connection:
        verify_historical_connection(connection, schema)
        identity = connection.execute(
            text(
                "select current_database(), current_user, host(inet_server_addr()), "
                "inet_server_port(), current_setting('server_version_num'), current_schema()"
            )
        ).one()
        assert identity[:5] == (
            "finguard_test",
            "fg_test_owner",
            "127.0.0.1",
            pg_engine.url.port or 5432,
            "160016",
        )
        assert identity[5] == schema
    config = Config("alembic.ini")
    assert ScriptDirectory.from_config(config).get_heads() == ["010b04pc03"]
    # Alembic opens a separate connection. Pin it to the same validated URL;
    # migrations/env.py independently verifies its connected identity and owner.
    monkeypatch.setenv("DATABASE_URL", url)
    get_settings.cache_clear()
    try:
        _exercise_downgrade(pg_engine, config)
    finally:
        get_settings.cache_clear()


def _exercise_downgrade(pg_engine, config):
    command.downgrade(config, "010b04er01b")
    with pg_engine.connect() as connection:
        assert connection.scalar(text("select to_regclass('feature_event_quarantine')")) is None
    command.upgrade(config, "head")
    item = uuid4()
    with pg_engine.begin() as connection:
        connection.execute(
            insert(FeatureEventQuarantine).values(
                id=item,
                consumer_name="synthetic",
                reason="malformed_envelope",
                payload_sha256="0" * 64,
                payload_size=0,
                state="open",
                observation_count=1,
            )
        )
    with pytest.raises(DBAPIError, match="feature quarantine evidence exists"):
        command.downgrade(config, "010b04er01b")
    with pg_engine.connect() as connection:
        assert (
            connection.scalar(
                select(FeatureEventQuarantine.id).where(FeatureEventQuarantine.id == item)
            )
            == item
        )
        # The rejected downgrade runs as transactional DDL; its earlier steps
        # must roll back too, preserving the actual current head.
        assert connection.scalar(text("select version_num from alembic_version")) == "010b04pc03"
