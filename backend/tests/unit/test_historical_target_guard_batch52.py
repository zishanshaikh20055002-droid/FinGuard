"""No live PostgreSQL connections: target rejection and identity guard contracts."""

from unittest.mock import Mock

import pytest
from backend.tests.integration.historical_target_guard import (
    validate_historical_url,
    verify_historical_connection,
)

PREFIX = "finguard_04s_close_test_"
SCHEMA = PREFIX + "a" * 10
GOOD = (
    "postgresql+psycopg://fg_test_owner@127.0.0.1:5432/finguard_test"
    "?options=-csearch_path%3D" + SCHEMA
)


def test_exact_allowed_url_and_no_environment_override(monkeypatch):
    for name in ("PGHOSTADDR", "PGSERVICE", "PGSERVICEFILE", "PGOPTIONS"):
        monkeypatch.delenv(name, raising=False)
    assert validate_historical_url(GOOD, PREFIX) == SCHEMA
    monkeypatch.setenv("PGHOSTADDR", "127.0.0.2")
    with pytest.raises(ValueError):
        validate_historical_url(GOOD, PREFIX)


@pytest.mark.parametrize(
    "url",
    [
        GOOD.replace("finguard_test?", "postgres?"),
        GOOD.replace("127.0.0.1", "localhost"),
        GOOD.replace(":5432", ":55462"),
        GOOD.replace("fg_test_owner", "postgres"),
        GOOD.replace(SCHEMA, "public"),
        GOOD + "&sslmode=disable",
    ],
)
def test_wrong_target_rejected_before_engine(url, monkeypatch):
    for name in ("PGHOSTADDR", "PGSERVICE", "PGSERVICEFILE", "PGOPTIONS"):
        monkeypatch.delenv(name, raising=False)
    with pytest.raises(ValueError, match="verified disposable"):
        validate_historical_url(url, PREFIX)


def test_connected_identity_owner_and_pristine_must_all_match(monkeypatch):
    pristine = Mock()
    monkeypatch.setattr(
        "backend.tests.integration.historical_target_guard.verify_pristine_schema", pristine
    )
    c = Mock()
    identity = ("finguard_test", "fg_test_owner", "127.0.0.1", 5432, "160016", SCHEMA)
    c.execute.return_value.one.return_value = identity
    c.scalar.side_effect = ["fg_test_owner", False]
    verify_historical_connection(c, SCHEMA)
    pristine.assert_called_once_with(c, SCHEMA)
    c.scalar.side_effect = ["someone_else"]
    with pytest.raises(RuntimeError, match="owner"):
        verify_historical_connection(c, SCHEMA)
    c.execute.return_value.one.return_value = (*identity[:3], 55461, *identity[4:])
    with pytest.raises(RuntimeError, match="identity"):
        verify_historical_connection(c, SCHEMA)


def test_unproven_retained_evidence_blocks_before_mutation(monkeypatch):
    def reject(*_):
        raise RuntimeError("non-pristine evidence")

    monkeypatch.setattr(
        "backend.tests.integration.historical_target_guard.verify_pristine_schema", reject
    )
    c = Mock()
    c.execute.return_value.one.return_value = (
        "finguard_test",
        "fg_test_owner",
        "127.0.0.1",
        5432,
        "160016",
        SCHEMA,
    )
    c.scalar.side_effect = ["fg_test_owner", False]
    with pytest.raises(RuntimeError, match="non-pristine"):
        verify_historical_connection(c, SCHEMA)


def test_er01b_fresh_child_schema_is_recognised(monkeypatch):
    for name in ("PGHOSTADDR", "PGSERVICE", "PGSERVICEFILE", "PGOPTIONS"):
        monkeypatch.delenv(name, raising=False)
    prefix = "finguard_04p_close_restore_"
    schema = prefix + "er01b_" + "a" * 10
    url = (
        "postgresql+psycopg://fg_test_owner@127.0.0.1:5432/finguard_test"
        "?options=-csearch_path%3D" + schema
    )
    assert validate_historical_url(url, prefix) == schema


def test_isolated_port_requires_exact_cluster_identity():
    from app.native_intelligence.disposable_guard import verify_test_connection

    connection = Mock()
    connection.execute.return_value.one.side_effect = [
        ("finguard_test", "fg_test_owner", "127.0.0.1", 55461, "160016", SCHEMA),
        ("C:/not-the-authorized-cluster", "127.0.0.1", "7722593084181218144"),
    ]
    with pytest.raises(RuntimeError, match="isolated cluster identity"):
        verify_test_connection(connection)
