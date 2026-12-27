"""Opt-in tests against a dedicated PostgreSQL 16 FinGuard test database."""

import os
from collections.abc import Iterator

import pytest
from backend.tests.integration.service_safety import validate_integration_url
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.exc import SQLAlchemyError

from app.native_intelligence.disposable_guard import verify_pristine_schema, verify_test_connection


@pytest.fixture(scope="session")
def pg_engine() -> Iterator[Engine]:
    isolated_url = os.getenv("FINGUARD_ISOLATED_CLUSTER_URL")
    if isolated_url and os.getenv("FINGUARD_TEST_DATABASE_URL"):
        pytest.fail("Select exactly one disposable target", pytrace=False)
    url = isolated_url or os.getenv("FINGUARD_TEST_DATABASE_URL")
    if not url:
        pytest.skip("FINGUARD_TEST_DATABASE_URL is not configured")
    try:
        if isolated_url:
            from backend.tests.integration.isolated_cluster import validate_url

            schema = validate_url(url)
        else:
            schema = validate_integration_url(url)
    except (TypeError, ValueError):
        pytest.fail("Use a fresh isolated loopback integration schema", pytrace=False)
    engine = create_engine(url, hide_parameters=True, connect_args={"connect_timeout": 3})
    try:
        try:
            with engine.connect() as connection:
                if isolated_url:
                    from backend.tests.integration.isolated_cluster import verify_connection

                    verify_connection(connection, schema)
                else:
                    verify_test_connection(connection)
                if connection.scalar(text("select current_schema()")) != schema:
                    pytest.fail("Integration schema identity mismatch")
                owner = connection.scalar(
                    text(
                        "select pg_get_userbyid(nspowner) from pg_namespace where nspname=:schema"
                    ),
                    {"schema": schema},
                )
                if owner != ("finguard_prototype" if isolated_url else "fg_test_owner"):
                    pytest.fail("Integration schema owner mismatch")
                if (
                    not isolated_url
                    and connection.scalar(
                        text("select rolsuper from pg_roles where rolname=current_user")
                    )
                    is not False
                ):
                    pytest.fail("Integration role must not be superuser")
                verify_pristine_schema(connection, schema)
                revision = connection.scalar(text("SELECT version_num FROM alembic_version"))
                if revision not in {
                    "be2905957c4e",
                    "010b04s2",
                    "010b04er01b",
                    "010b04er11",
                    "010b04pc03",
                }:
                    pytest.fail("Apply the supported FinGuard integration migration first")
        except SQLAlchemyError:
            pytest.fail("Cannot connect to a migrated PostgreSQL 16 test database", pytrace=False)
        yield engine
    finally:
        engine.dispose()
