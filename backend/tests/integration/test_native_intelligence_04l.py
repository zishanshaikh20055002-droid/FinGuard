"""Opt-in PostgreSQL integration in a dedicated 04L test schema."""

from __future__ import annotations

import json
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest
from backend.tests.integration.historical_target_guard import (
    validate_historical_url,
    verify_historical_connection,
)
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, func, select, text, update
from sqlalchemy.orm import Session

from app.api.v1.schemas import TransactionCreate
from app.auth.dependencies import get_current_user
from app.auth.permissions import Principal
from app.core.config import Settings
from app.db.session import get_db_session
from app.events.broker import envelope_from_outbox
from app.events.contracts import EventEnvelope, serialize_event
from app.ledger.posting import post_transfer, wallet_balance_minor
from app.main import app
from app.models import Account, OutboxEvent, Transaction, User
from app.native_intelligence.models import (
    NativeProcessedEvent,
    NativeQuarantine,
    NativeRiskObservation,
    NativeState,
)
from app.native_intelligence.replay import rebuild
from app.native_intelligence.worker import consume_one, poll_outbox_once, process_message
from app.transactions.service import create_transaction

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def engine():
    url = os.getenv("FINGUARD_04L_TEST_DATABASE_URL")
    if not url:
        pytest.skip("FINGUARD_04L_TEST_DATABASE_URL is not configured")
    verified_schema = validate_historical_url(url, "finguard_04l_test_")
    result = create_engine(url, hide_parameters=True)
    with result.connect() as connection:
        verify_historical_connection(connection, verified_schema)
        if not connection.scalar(text("select current_schema()")).startswith("finguard_04l_test_"):
            pytest.fail("04L integration requires a fresh disposable test schema")
        if connection.scalar(text("select version_num from alembic_version")) not in (
            "010b04l",
            "010b04s2",
            "010b04er01b",
            "010b04pc03",
        ):
            pytest.fail("Apply the native intelligence migrations first")
    yield result
    result.dispose()


def factory(engine):
    return lambda: Session(engine, expire_on_commit=False)


def seed_wallets(engine):
    customer_id, analyst_id = uuid4(), uuid4()
    system_id, source_id, destination_id = uuid4(), uuid4(), uuid4()
    with Session(engine) as session, session.begin():
        session.add_all(
            [
                User(
                    id=customer_id,
                    email=f"native-customer-{customer_id}@example.test",
                    password_hash="fixture",
                    role="customer",
                    status="active",
                ),
                User(
                    id=analyst_id,
                    email=f"native-analyst-{analyst_id}@example.test",
                    password_hash="fixture",
                    role="analyst",
                    status="active",
                ),
            ]
        )
        session.flush()
        for account_id, kind, owner in (
            (system_id, "asset", None),
            (source_id, "liability", customer_id),
            (destination_id, "liability", customer_id),
        ):
            session.add(
                Account(
                    id=account_id,
                    reference=f"NATIVE-04L-{account_id}",
                    currency="INR",
                    account_type=kind,
                    status="open",
                    owner_user_id=owner,
                )
            )
        session.flush()
        funding = Transaction(
            id=uuid4(),
            source_account_id=system_id,
            destination_account_id=source_id,
            amount_minor=100_000,
            currency="INR",
            status="posted",
        )
        session.add(funding)
        session.flush()
        post_transfer(
            session,
            transaction_id=funding.id,
            source_id=system_id,
            destination_id=source_id,
            amount_minor=100_000,
            currency="INR",
        )
    now = datetime.now(UTC)
    return (
        source_id,
        destination_id,
        Principal(customer_id, "fixture@example.test", "customer", "active", uuid4(), now),
        Principal(analyst_id, "fixture@example.test", "analyst", "active", uuid4(), now),
    )


def transfer(engine, source, destination, customer, amount=100):
    request = TransactionCreate(
        source_account_id=source,
        destination_account_id=destination,
        amount_minor=amount,
        currency="INR",
    )
    with Session(engine, expire_on_commit=False) as session:
        result = create_transaction(
            session, request, str(uuid4()), Settings(_env_file=None), customer
        )
    assert result.response.body["status"] == "posted"
    transaction_id = UUID(result.response.body["transaction_id"])
    with Session(engine) as session:
        outbox = session.scalar(
            select(OutboxEvent).where(
                OutboxEvent.aggregate_id == transaction_id,
                OutboxEvent.event_type == "transaction.posted",
            )
        )
        return transaction_id, serialize_event(
            envelope_from_outbox(outbox, outbox.correlation_id or outbox.id)
        )


def test_service_worker_observation_recovery_and_investigation(engine):
    source, destination, customer, analyst = seed_wallets(engine)
    with Session(engine) as session:
        before = wallet_balance_minor(session, session.get(Account, source))
    transaction_id, raw = transfer(engine, source, destination, customer)
    with Session(engine) as session:
        after = wallet_balance_minor(session, session.get(Account, source))
    assert before - after == 100
    assert process_message(factory(engine), raw) == "processed"
    assert process_message(factory(engine), raw) == "duplicate"
    event_id = UUID(__import__("json").loads(raw)["event_id"])
    with Session(engine) as session:
        observation = session.scalar(
            select(NativeRiskObservation).where(NativeRiskObservation.event_id == event_id)
        )
        assert observation is not None and observation.heuristic_score is not None
        assert observation.completeness == "provisional_no_watermark"
        assert session.get(NativeProcessedEvent, event_id).status == "processed"
        observation_id = observation.id

    def db_session():
        with Session(engine, expire_on_commit=False) as session:
            yield session

    app.dependency_overrides[get_db_session] = db_session
    app.dependency_overrides[get_current_user] = lambda: customer
    try:
        client = TestClient(app)
        assert client.get("/api/v1/native-intelligence/observations").status_code == 403
        assert (
            client.post(
                "/api/v1/native-intelligence/investigations",
                json={"transaction_id": str(transaction_id)},
            ).status_code
            == 403
        )
        app.dependency_overrides[get_current_user] = lambda: analyst
        evidence = client.get(f"/api/v1/native-intelligence/observations/{observation_id}")
        assert evidence.status_code == 200 and evidence.json()["transaction_id"] == str(
            transaction_id
        )
        created = client.post(
            "/api/v1/native-intelligence/investigations",
            json={"transaction_id": str(transaction_id), "observation_id": str(observation_id)},
        )
        assert created.status_code == 201, created.text
        investigation_id = created.json()["id"]
        app.dependency_overrides[get_current_user] = lambda: customer
        assert (
            client.post(
                f"/api/v1/native-intelligence/investigations/{investigation_id}/feedback",
                json={"status": "confirmed_fraud"},
            ).status_code
            == 403
        )
        app.dependency_overrides[get_current_user] = lambda: analyst
        outcome = client.post(
            f"/api/v1/native-intelligence/investigations/{investigation_id}/feedback",
            json={"status": "confirmed_legitimate"},
        )
        duplicate = client.post(
            f"/api/v1/native-intelligence/investigations/{investigation_id}/feedback",
            json={"status": "confirmed_legitimate"},
        )
        assert duplicate.status_code == 409
        assert outcome.status_code == 201, outcome.text
        withdrawn = client.post(
            f"/api/v1/native-intelligence/investigations/{investigation_id}/feedback",
            json={"status": "withdrawn"},
        )
        assert withdrawn.status_code == 201, withdrawn.text
        detail = client.get(f"/api/v1/native-intelligence/investigations/{investigation_id}")
        assert [f["status"] for f in detail.json()["feedback"]] == [
            "confirmed_legitimate",
            "withdrawn",
        ]
        with ThreadPoolExecutor(max_workers=2) as pool:
            simultaneous = list(
                pool.map(
                    lambda _: client.post(
                        f"/api/v1/native-intelligence/investigations/{investigation_id}/feedback",
                        json={"status": "confirmed_fraud"},
                    ),
                    range(2),
                )
            )
        assert sorted(response.status_code for response in simultaneous) == [201, 409]
        correction = client.post(
            f"/api/v1/native-intelligence/investigations/{investigation_id}/feedback",
            json={"status": "confirmed_legitimate"},
        )
        assert correction.status_code == 201
        detail = client.get(f"/api/v1/native-intelligence/investigations/{investigation_id}")
        assert [item["status"] for item in detail.json()["feedback"]] == [
            "confirmed_legitimate",
            "withdrawn",
            "confirmed_fraud",
            "confirmed_legitimate",
        ]
        assert client.get("/api/v1/native-intelligence/health").json()["state_revision"] >= 3
    finally:
        app.dependency_overrides.clear()
    with Session(engine) as session:
        assert wallet_balance_minor(session, session.get(Account, source)) == after


def test_failure_injection_and_late_replay(engine):
    source, destination, customer, _ = seed_wallets(engine)
    tx, raw = transfer(engine, source, destination, customer)
    for fault in (
        "before_validation",
        "after_record_validation",
        "after_feature_calculation",
        "before_commit",
    ):
        with pytest.raises(RuntimeError):
            process_message(factory(engine), raw, fault=fault)
        with Session(engine) as session:
            assert (
                session.get(NativeProcessedEvent, UUID(__import__("json").loads(raw)["event_id"]))
                is None
            )
    with pytest.raises(RuntimeError, match="after durable commit"):
        process_message(factory(engine), raw, fault="after_commit")
    assert process_message(factory(engine), raw) == "duplicate"
    first_tx, first_raw = transfer(engine, source, destination, customer)
    second_tx, second_raw = transfer(engine, source, destination, customer)
    assert process_message(factory(engine), second_raw) == "processed"
    assert process_message(factory(engine), first_raw) == "quarantined_late"
    with Session(engine) as session:
        assert session.get(NativeState, 1).replay_required
    result = rebuild(factory(engine), max_events=10_000)
    assert result["retrospective_revisions"] >= 3
    with Session(engine) as session:
        assert session.get(NativeState, 1).replay_required == bool(
            result["unresolved_quarantine_without_outbox"]
        )
        assert (
            session.get(
                NativeProcessedEvent, UUID(__import__("json").loads(first_raw)["event_id"])
            ).status
            == "processed"
        )
        revisions = session.scalars(
            select(NativeRiskObservation.revision)
            .where(NativeRiskObservation.transaction_id == second_tx)
            .order_by(NativeRiskObservation.revision)
        ).all()
        assert revisions[-1] >= 2


def test_equal_time_quarantine_and_retrospective_group(engine):
    source, destination, customer, _ = seed_wallets(engine)
    _, first_raw = transfer(engine, source, destination, customer)
    _, second_raw = transfer(engine, source, destination, customer)
    first_id = UUID(json.loads(first_raw)["event_id"])
    second_id = UUID(json.loads(second_raw)["event_id"])
    with Session(engine) as session, session.begin():
        when = session.get(OutboxEvent, first_id).created_at
        session.execute(
            update(OutboxEvent).where(OutboxEvent.id == second_id).values(created_at=when)
        )
    with Session(engine) as session:
        row = session.get(OutboxEvent, second_id)
        second_raw = serialize_event(envelope_from_outbox(row, row.correlation_id or row.id))
    assert process_message(factory(engine), first_raw) == "processed"
    assert process_message(factory(engine), second_raw) == "quarantined_late"
    rebuild(factory(engine), max_events=10_000)
    with Session(engine) as session:
        first = session.scalar(
            select(NativeRiskObservation)
            .where(NativeRiskObservation.event_id == first_id)
            .order_by(NativeRiskObservation.revision.desc())
            .limit(1)
        )
        second = session.scalar(
            select(NativeRiskObservation)
            .where(NativeRiskObservation.event_id == second_id)
            .order_by(NativeRiskObservation.revision.desc())
            .limit(1)
        )
        assert first.retrospective and second.retrospective
        assert (
            first.features["source_out_count_30d"] == second.features["source_out_count_30d"] == 0
        )


def test_broker_ack_order_missing_records_and_conflicts(engine):
    class Message:
        def __init__(self, data):
            self.data = data

        def value(self):
            return self.data

        def error(self):
            return None

    class Client:
        def __init__(self, data):
            self.message = Message(data)
            self.commits = 0

        def poll(self, timeout):
            return self.message

        def commit(self, **kwargs):
            self.commits += 1

    source, destination, customer, _ = seed_wallets(engine)
    tx, raw = transfer(engine, source, destination, customer)
    client = Client(raw)
    with pytest.raises(RuntimeError, match="before acknowledgement"):
        consume_one(client, factory(engine), fault="after_commit")
    assert client.commits == 0
    assert consume_one(client, factory(engine)) == "duplicate"
    assert client.commits == 1
    altered = json.loads(raw)
    altered["payload"]["amount_minor"] += 1
    assert process_message(factory(engine), json.dumps(altered).encode()) == "quarantined_conflict"
    with Session(engine) as session:
        assert session.get(NativeProcessedEvent, UUID(altered["event_id"])).status == "processed"
        assert (
            session.scalar(
                select(func.count())
                .select_from(NativeQuarantine)
                .where(NativeQuarantine.event_id == UUID(altered["event_id"]))
            )
            >= 1
        )
    absent_tx = uuid4()
    missing = EventEnvelope(
        event_id=uuid4(),
        event_type="transaction.posted",
        schema_version=1,
        aggregate_type="transaction",
        aggregate_id=absent_tx,
        occurred_at=datetime.now(UTC),
        correlation_id=uuid4(),
        payload={
            "transaction_id": str(absent_tx),
            "status": "posted",
            "amount_minor": 1,
            "currency": "INR",
            "source_account_id": str(source),
            "destination_account_id": str(destination),
        },
    )
    client = Client(serialize_event(missing))
    assert consume_one(client, factory(engine), max_record_attempts=2) == "quarantined_unavailable"
    assert client.commits == 1
    with Session(engine) as session:
        assert session.get(NativeProcessedEvent, missing.event_id).status == "quarantined"


def test_corrupt_state_and_snapshot_failure_do_not_ack_or_commit(engine, monkeypatch):
    from app.native_intelligence.engine import NativeShadowEngine

    source, destination, customer, _ = seed_wallets(engine)
    _, raw = transfer(engine, source, destination, customer)
    event_id = UUID(json.loads(raw)["event_id"])
    with Session(engine) as session, session.begin():
        row = session.get(NativeState, 1)
        original = row.snapshot
        row.snapshot = {**original, "version": 999}
    try:
        with pytest.raises(ValueError, match="version"):
            process_message(factory(engine), raw)
        with Session(engine) as session:
            assert session.get(NativeProcessedEvent, event_id) is None
    finally:
        with Session(engine) as session, session.begin():
            session.get(NativeState, 1).snapshot = original

    def broken_snapshot(self, **kwargs):
        raise RuntimeError("snapshot unavailable")

    monkeypatch.setattr(NativeShadowEngine, "snapshot", broken_snapshot)
    with pytest.raises(RuntimeError, match="snapshot unavailable"):
        process_message(factory(engine), raw)
    with Session(engine) as session:
        assert session.get(NativeProcessedEvent, event_id) is None


def test_committed_outbox_polling_transport(engine):
    source, destination, customer, _ = seed_wallets(engine)
    transaction_id, raw = transfer(engine, source, destination, customer)
    event_id = UUID(json.loads(raw)["event_id"])
    assert poll_outbox_once(factory(engine), limit=50).get("processed", 0) >= 1
    with Session(engine) as session:
        assert session.get(NativeProcessedEvent, event_id).status == "processed"
        assert (
            session.scalar(
                select(NativeRiskObservation).where(
                    NativeRiskObservation.transaction_id == transaction_id
                )
            )
            is not None
        )
    assert poll_outbox_once(factory(engine), limit=50) == {}
