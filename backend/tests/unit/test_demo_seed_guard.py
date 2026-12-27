"""The development seed cannot be invoked under production settings."""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from backend.scripts import seed_demo
from backend.scripts.seed_demo import seed
from sqlalchemy.engine import make_url

from app.core.config import Settings


def test_production_seed_refuses_before_database_access() -> None:
    settings = Settings(
        _env_file=None,
        app_env="production",
        database_url="postgresql+psycopg://placeholder@localhost/test",
        jwt_secret="6zYp4F8wQ2eL9vX7nC1mR5uT3aB0dHkJ",
        allowed_origins="https://example.test",
    )
    session = MagicMock()
    with pytest.raises(RuntimeError, match="disabled outside development"):
        seed(session, settings)
    session.begin.assert_not_called()


VALID_URL = (
    "postgresql+psycopg://fg_test_owner@127.0.0.1:5432/finguard_test"
    "?options=-csearch_path%3Dfinguard_04m_0123456789ab"
)
SCHEMA = "finguard_04m_0123456789ab"


def fake_session(
    url=VALID_URL,
    *,
    schema=SCHEMA,
    owner="fg_test_owner",
    database="finguard_test",
    superuser=False,
):
    session = MagicMock()
    session.get_bind.return_value.url = make_url(url)
    conn = session.connection.return_value
    conn.execute.return_value.one.return_value = (
        database,
        "fg_test_owner",
        "127.0.0.1",
        5432,
        "160016",
        schema,
    )
    conn.scalar.side_effect = [schema, owner, superuser]
    return session


def test_disposable_seed_checks_same_transaction_before_idempotent_work(monkeypatch):
    session = fake_session()

    def claim(session_arg, **kwargs):
        assert session_arg is session
        session.connection.assert_called_once()
        assert session.connection.return_value.scalar.call_count == 3
        return None, SimpleNamespace(body={"status": "existing"})

    monkeypatch.setattr(seed_demo, "claim", claim)
    assert seed(session, Settings(_env_file=None)) == {"status": "existing", "replayed": True}


@pytest.mark.parametrize(
    "url",
    [
        "postgresql+psycopg://postgres@127.0.0.1:5432/postgres?options=-csearch_path%3Dfinguard_04m_0123456789ab",
        "postgresql+psycopg://fg_test_owner@127.0.0.2:5432/finguard_test?options=-csearch_path%3Dfinguard_04m_0123456789ab",
        "postgresql+psycopg://fg_test_owner@127.0.0.1:5432/finguard_test?options=-csearch_path%3Dpublic",
    ],
)
def test_unsafe_seed_url_rejected_before_connection(url):
    session = fake_session(url)
    with pytest.raises(RuntimeError):
        seed(session, Settings(_env_file=None))
    session.begin.assert_not_called()
    session.connection.assert_not_called()


@pytest.mark.parametrize(
    "values",
    [
        dict(database="postgres"),
        dict(schema="public"),
        dict(owner="postgres"),
        dict(superuser=True),
    ],
)
def test_mismatched_connected_identity_rejected_before_seed_work(monkeypatch, values):
    session = fake_session(**values)
    work = MagicMock()
    monkeypatch.setattr(seed_demo, "claim", work)
    with pytest.raises(RuntimeError):
        seed(session, Settings(_env_file=None))
    work.assert_not_called()


def test_libpq_overrides_fail_before_connection(monkeypatch):
    monkeypatch.setenv("PGHOSTADDR", "127.0.0.2")
    session = fake_session()
    with pytest.raises(RuntimeError):
        seed(session, Settings(_env_file=None))
    session.connection.assert_not_called()
