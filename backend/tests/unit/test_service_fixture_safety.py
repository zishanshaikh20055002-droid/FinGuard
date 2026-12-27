"""Service-test guards are validated without connections or service clients."""

import pytest
from backend.tests.integration.service_safety import (
    require_external_isolation,
    validate_integration_url,
)

BASE = "postgresql+psycopg://fg_test_owner@127.0.0.1:5432/finguard_test"
SCHEMA = "finguard_04t_head_0123456789"
URL = BASE + "?options=-csearch_path%3D" + SCHEMA


def test_valid_disposable_url_is_parsed_without_connection():
    assert validate_integration_url(URL) == SCHEMA
    # On this port, pg_engine additionally verifies cluster ID and directory
    # on the same connected session before exposing the engine to tests.
    assert validate_integration_url(URL.replace(":5432", ":55461")) == SCHEMA


@pytest.mark.parametrize(
    "url",
    [
        "",
        BASE,
        URL.replace("127.0.0.1", "192.0.2.1"),
        URL.replace("finguard_test", "postgres"),
        URL.replace("fg_test_owner", "postgres"),
        URL.replace(":5432", ":9999"),
        URL + "&host=evil",
    ],
)
def test_unsafe_integration_urls_fail_before_engine(url):
    with pytest.raises((ValueError, TypeError)):
        validate_integration_url(url)


def test_conflicting_postgres_environment_fails_closed(monkeypatch):
    monkeypatch.setenv("PGOPTIONS", "-csearch_path=public")
    with pytest.raises(ValueError):
        validate_integration_url(URL)


def test_unverified_external_service_fails_before_client_creation():
    with pytest.raises(RuntimeError, match="not independently verified"):
        require_external_isolation()
