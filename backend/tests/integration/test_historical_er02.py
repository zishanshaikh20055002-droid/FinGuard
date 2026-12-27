"""Disposable account-scoped historical feature equivalence and bounds."""

import os
import subprocess
import sys
import time
import tracemalloc
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from backend.tests.integration.test_native_intelligence_04n import wallets
from backend.tests.integration.test_native_recovery_04p_close import (
    _transfer_currency,
    _usd_wallets,
)
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event, func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from app.auth.dependencies import get_current_user
from app.auth.permissions import Principal
from app.db.session import get_db_session
from app.events.contracts import EventEnvelope
from app.features.calculator import calculate_account_features
from app.features.historical import _query_page, _to_feature_event, historical_account_features
from app.main import app
from app.models import JournalEntry, OutboxEvent

pytestmark = pytest.mark.integration


@pytest.fixture
def db():
    url = os.getenv("FINGUARD_TEST_DATABASE_URL")
    if not url:
        pytest.skip("FINGUARD_TEST_DATABASE_URL requires a disposable schema")
    parent = create_engine(url, hide_parameters=True, pool_size=1, max_overflow=0)
    schema = "finguard_04t_head_er02_" + uuid4().hex[:10]
    try:
        with parent.begin() as connection:
            identity = connection.execute(
                text(
                    "SELECT current_database(), current_user, host(inet_server_addr()), "
                    "inet_server_port(), current_setting('server_version_num'), current_schema()"
                )
            ).one()
            assert identity[:5] == ("finguard_test", "fg_test_owner", "127.0.0.1", 5432, "160016")
            assert identity[5].startswith("finguard_04t_head_")
            assert (
                connection.scalar(
                    text("SELECT count(*) FROM pg_namespace WHERE nspname = :name"),
                    {"name": schema},
                )
                == 0
            )
            connection.execute(text('CREATE SCHEMA "' + schema + '"'))
    finally:
        parent.dispose()
    child_url = (
        make_url(url)
        .update_query_dict({"options": "-csearch_path=" + schema})
        .render_as_string(hide_password=False)
    )
    migrated = subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        env={**os.environ, "DATABASE_URL": child_url},
        capture_output=True,
        timeout=60,
        check=False,
    )
    assert migrated.returncode == 0, "disposable ER-02 migration failed"
    engine = create_engine(child_url, hide_parameters=True, pool_size=3, max_overflow=0)
    try:
        with engine.connect() as connection:
            assert connection.scalar(text("SELECT current_schema()")) == schema
            assert (
                connection.scalar(text("SELECT version_num FROM alembic_version")) == "010b04pc03"
            )
        yield engine
    finally:
        engine.dispose()


def _posted(db, source, destination, principal, currency, amount, occurred_at):
    raw = _transfer_currency(db, source, destination, principal, currency, amount)
    event_id = EventEnvelope.model_validate_json(raw).event_id
    with Session(db) as session, session.begin():
        # Controlled event-time fixture only; production financial execution is untouched.
        session.get(OutboxEvent, event_id).created_at = occurred_at
    return event_id


def _original_reference(session, account_id, currency, limit):
    rows = []
    cursor = None
    while page := _query_page(session, cursor, 1000):
        rows.extend(page)
        cursor = (page[-1][0].created_at, page[-1][0].id)
    events = [_to_feature_event(outbox, transaction) for outbox, transaction in rows]
    targets = [
        event
        for event in events
        if event.currency == currency
        and account_id in (event.source_account_id, event.destination_account_id)
    ][-limit:]
    return [
        {
            "event_id": str(target.event_id),
            "as_of_timestamp": target.occurred_at,
            "features": calculate_account_features(
                account_id, currency, target.occurred_at, events
            ),
        }
        for target in reversed(targets)
    ]


def _financial_hashes(session):
    return (
        session.scalar(
            text(
                "SELECT md5(string_agg(id::text || status || amount_minor::text, ',' "
                "ORDER BY id)) FROM transactions"
            )
        ),
        session.scalar(
            text(
                "SELECT md5(string_agg(id::text || account_id::text || "
                "debit_minor::text || credit_minor::text, ',' ORDER BY id)) FROM journal_lines"
            )
        ),
    )


def test_account_scope_exact_features_and_query_plan(db):
    source, destination, principal = wallets(db)
    other_source, other_destination, other_principal = wallets(db)
    usd_source, usd_destination, usd_principal = _usd_wallets(db)
    base = datetime(2026, 12, 1, 12, tzinfo=UTC)
    for index in range(200):
        _posted(
            db,
            other_source,
            other_destination,
            other_principal,
            "INR",
            10 + index,
            base - timedelta(minutes=index),
        )
    _posted(db, usd_source, usd_destination, usd_principal, "USD", 300, base)
    times = (
        base - timedelta(days=8),
        base - timedelta(days=7),
        base - timedelta(hours=24),
        base - timedelta(minutes=61),
        base - timedelta(minutes=15),
        base - timedelta(seconds=60),
        base,
        base,
        base + timedelta(seconds=1),
    )
    last_id = None
    for index, when in enumerate(times):
        last_id = _posted(db, source, destination, principal, "INR", 101 + index * 37, when)
    with Session(db) as session, session.begin():
        existing = session.get(OutboxEvent, last_id)
        session.add(
            OutboxEvent(
                id=uuid4(),
                aggregate_type=existing.aggregate_type,
                aggregate_id=existing.aggregate_id,
                event_type=existing.event_type,
                payload=existing.payload,
                created_at=base + timedelta(seconds=2),
                correlation_id=uuid4(),
            )
        )
    captured = []
    legacy_queries = []

    def observe(_conn, _cursor, statement, parameters, _context, _many):
        if statement.lstrip().startswith("WITH account_transactions"):
            captured.append((statement, parameters))
        if statement.lstrip().startswith("SELECT outbox_events."):
            legacy_queries.append((statement, parameters))

    event.listen(db, "before_cursor_execute", observe)
    try:
        with Session(db) as session:
            baseline = _original_reference(session, source, "INR", 5)
            assert len(legacy_queries) == 2
            legacy_sql, legacy_params = legacy_queries[0]
            legacy_plan = (
                session.connection()
                .exec_driver_sql(
                    "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + legacy_sql, legacy_params
                )
                .scalar()[0]
            )
            before = session.scalar(select(func.count()).select_from(JournalEntry))
            financial_before = _financial_hashes(session)
            actual = historical_account_features(session, source, "INR", 5)
            assert actual == baseline
            for result, reference in zip(actual, baseline, strict=True):
                for name, expected_value in reference["features"].items():
                    assert type(result["features"][name]) is type(expected_value)
            assert historical_account_features(session, usd_source, "USD", 5) == (
                _original_reference(session, usd_source, "USD", 5)
            )
            assert session.scalar(select(func.count()).select_from(JournalEntry)) == before
            assert _financial_hashes(session) == financial_before
            assert len(captured) == 2
            sql, parameters = captured[0]
            assert "tx.source_account_id = %(account_id)s" in sql
            assert "tx.destination_account_id = %(account_id)s" in sql
            assert "LIMIT %(limit)s" in sql
            plan = (
                session.connection()
                .exec_driver_sql("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, parameters)
                .scalar()[0]
            )
            assert plan["Plan"]["Actual Rows"] == 5

            def nodes(node):
                yield node
                for child in node.get("Plans", []):
                    yield from nodes(child)

            indexes = sorted(
                {node["Index Name"] for node in nodes(plan["Plan"]) if "Index Name" in node}
            )
            outbox_nodes = [
                f"{node['Node Type']}:{node.get('Actual Rows', 0)}x{node.get('Actual Loops', 0)}"
                for node in nodes(plan["Plan"])
                if node.get("Relation Name") == "outbox_events"
            ]
            transaction_nodes = [
                f"{node['Node Type']}:{node.get('Actual Rows', 0)}x{node.get('Actual Loops', 0)}"
                for node in nodes(plan["Plan"])
                if node.get("Relation Name") == "transactions"
            ]
            print(
                "\nCASE er02 account_rows=10 unrelated_rows=201 returned=5 "
                f"old_rows={legacy_plan['Plan']['Actual Rows']} "
                f"old_plan_ms={legacy_plan['Execution Time']:.3f} "
                f"new_plan_ms={plan['Execution Time']:.3f}"
            )
            print(f"\nCASE er02 indexes={','.join(indexes)} outbox_nodes={','.join(outbox_nodes)}")
            print(f"\nCASE er02 transaction_nodes={','.join(transaction_nodes)}")
            session.execute(text("SET LOCAL enable_seqscan = off"))
            forced = (
                session.connection()
                .exec_driver_sql("EXPLAIN (FORMAT JSON) " + sql, parameters)
                .scalar()[0]
            )
            forced_indexes = sorted(
                {node["Index Name"] for node in nodes(forced["Plan"]) if "Index Name" in node}
            )
            assert "ix_outbox_events_aggregate" in forced_indexes
            assert any(name.startswith("ix_transactions_") for name in forced_indexes)
            print(f"\nCASE er02 forced_index_path={','.join(forced_indexes)}")
    finally:
        event.remove(db, "before_cursor_execute", observe)


def test_empty_equal_time_pagination_and_new_commit(db):
    source, destination, principal = wallets(db)
    base = datetime(2026, 12, 2, 12, tzinfo=UTC)
    with Session(db) as session:
        assert historical_account_features(session, source, "INR", 2) == []
    first = _posted(db, source, destination, principal, "INR", 100, base)
    second = _posted(db, source, destination, principal, "INR", 200, base)
    with Session(db) as session:
        one = historical_account_features(session, source, "INR", 1)
        two = historical_account_features(session, source, "INR", 2)
        assert one == _original_reference(session, source, "INR", 1)
        assert two == _original_reference(session, source, "INR", 2)
        assert {row["event_id"] for row in two} == {str(first), str(second)}
        assert all(row["features"]["total_transaction_count_7d"] == 0 for row in two)
    later = _posted(db, source, destination, principal, "INR", 300, base + timedelta(seconds=1))
    with Session(db) as session:
        updated = historical_account_features(session, source, "INR", 2)
        assert updated == _original_reference(session, source, "INR", 2)
        assert updated[0]["event_id"] == str(later)
        assert updated[0]["features"]["total_transaction_count_7d"] == 2


def test_many_account_events_keep_full_window_with_bounded_response(db):
    source, destination, principal = wallets(db)
    base = datetime(2026, 12, 3, 12, tzinfo=UTC)
    for index in range(120):
        _posted(
            db,
            source,
            destination,
            principal,
            "INR",
            1 + index,
            base - timedelta(seconds=120 - index),
        )
    with Session(db) as session:
        expected = _original_reference(session, source, "INR", 5)
        tracemalloc.start()
        try:
            actual = historical_account_features(session, source, "INR", 5)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        assert actual == expected
        assert len(actual) == 5
        assert actual[0]["features"]["total_transaction_count_7d"] == 119
        assert peak < 32 * 1024 * 1024
        print(f"\nCASE er02 account_history=120 returned=5 peak_python_bytes={peak}")


def test_lock_deadline_cleanup_and_sanitized_api_failure(db, monkeypatch):
    source, destination, principal = wallets(db)
    _posted(db, source, destination, principal, "INR", 100, datetime.now(UTC))
    with db.connect() as blocker:
        transaction = blocker.begin()
        blocker.execute(text("LOCK TABLE outbox_events IN ACCESS EXCLUSIVE MODE"))
        try:
            with Session(db) as session:
                start = time.monotonic()
                with pytest.raises(OperationalError):
                    historical_account_features(session, source, "INR", 1)
                assert time.monotonic() - start < 4
                session.rollback()
                assert session.scalar(text("SELECT 1")) == 1
                assert session.scalar(text("SHOW statement_timeout")) == "0"
        finally:
            transaction.rollback()

    with Session(db) as session:
        historical_account_features(session, source, "INR", 1)
        assert session.scalar(text("SHOW statement_timeout")) == "3s"
        with pytest.raises(OperationalError):
            session.execute(text("SELECT pg_sleep(3.2)"))
        session.rollback()
        assert session.scalar(text("SELECT 1")) == 1
        assert session.scalar(text("SHOW statement_timeout")) == "0"

    def db_session():
        with Session(db) as session:
            yield session

    def failed_history(*_args, **_kwargs):
        raise OperationalError("private_sql", {}, RuntimeError("private_detail"))

    analyst = Principal(
        uuid4(), "analyst@example.test", "analyst", "active", uuid4(), datetime.now(UTC)
    )
    customer = Principal(
        uuid4(), "customer@example.test", "customer", "active", uuid4(), datetime.now(UTC)
    )
    app.dependency_overrides[get_db_session] = db_session
    try:
        app.dependency_overrides[get_current_user] = lambda: analyst
        with TestClient(app) as client:
            valid = client.get(f"/api/v1/features/accounts/{source}/history")
            assert valid.status_code == 200
            assert len(valid.json()["items"]) == 1
            assert "risk_score" not in valid.text
            monkeypatch.setattr("app.features.routes.historical_account_features", failed_history)
            response = client.get(f"/api/v1/features/accounts/{source}/history")
            assert response.status_code == 503
            assert response.json()["error"]["code"] == "feature_history_unavailable"
            assert "private" not in response.text
            assert response.headers["cache-control"] == "no-store"
            app.dependency_overrides[get_current_user] = lambda: customer
            assert client.get(f"/api/v1/features/accounts/{source}/history").status_code == 403
    finally:
        app.dependency_overrides.clear()
