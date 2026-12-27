"""The historical downgrade fixture cannot migrate an unverified target."""

from unittest.mock import MagicMock

import pytest
from backend.tests.integration import test_feature_quarantine_migration_er11 as fixture
from sqlalchemy.engine import make_url

URL = (
    "postgresql+psycopg://fg_test_owner@127.0.0.1:5432/finguard_test"
    "?options=-csearch_path%3Dfinguard_04t_head_0123456789"
)
SCHEMA = "finguard_04t_head_0123456789"


def engine_for(url):
    engine = MagicMock()
    engine.url = make_url(url)
    connection = engine.connect.return_value.__enter__.return_value
    connection.execute.return_value.one.return_value = (
        "finguard_test",
        "fg_test_owner",
        "127.0.0.1",
        5432,
        "160016",
        SCHEMA,
    )
    return engine


def test_rejects_non_test_database_before_connection(monkeypatch):
    engine = engine_for(URL.replace("finguard_test?", "postgres?"))
    with pytest.raises(ValueError, match="verified disposable"):
        fixture.test_empty_and_populated_downgrade(engine, monkeypatch)
    engine.connect.assert_not_called()


def test_connected_identity_failure_cannot_start_migrations(monkeypatch):
    engine = engine_for(URL)
    operation = MagicMock()
    monkeypatch.setattr(fixture, "_exercise_downgrade", operation)

    def reject(*_):
        raise RuntimeError("unverified target")

    monkeypatch.setattr(fixture, "verify_historical_connection", reject)
    with pytest.raises(RuntimeError, match="unverified target"):
        fixture.test_empty_and_populated_downgrade(engine, monkeypatch)
    operation.assert_not_called()


def test_verified_target_pins_alembic_and_restores_settings_cache(monkeypatch):
    engine = engine_for(URL)
    operation = MagicMock()
    cache = MagicMock()
    monkeypatch.setattr(fixture, "verify_historical_connection", lambda *_: None)
    monkeypatch.setattr(fixture, "_exercise_downgrade", operation)
    monkeypatch.setattr(fixture, "get_settings", cache)
    fixture.test_empty_and_populated_downgrade(engine, monkeypatch)
    operation.assert_called_once()
    assert cache.cache_clear.call_count == 2
    assert __import__("os").environ["DATABASE_URL"] == URL
