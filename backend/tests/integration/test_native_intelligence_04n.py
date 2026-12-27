"""Opt-in PostgreSQL account-state parity and atomicity tests."""

import json
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from backend.tests.integration.historical_target_guard import (
    validate_historical_url,
    verify_historical_connection,
)
from sqlalchemy import create_engine, func, select, text
from sqlalchemy.orm import Session

from app.api.v1.schemas import TransactionCreate
from app.auth.permissions import Principal
from app.core.config import Settings
from app.events.broker import envelope_from_outbox
from app.events.contracts import EventEnvelope, serialize_event
from app.ledger.posting import post_transfer, wallet_balance_minor
from app.models import Account, OutboxEvent, Transaction, User
from app.native_intelligence.contracts import NativeEvent
from app.native_intelligence.engine import NativeShadowEngine
from app.native_intelligence.models import (
    NativeAccountHistory,
    NativeProcessedEvent,
    NativeRiskObservation,
    NativeStreamCursor,
)
from app.native_intelligence.replay import rebuild
from app.native_intelligence.worker_v2 import process_message, prune_history
from app.transactions.service import create_transaction

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def db():
    url = os.getenv("FINGUARD_04N_TEST_DATABASE_URL")
    if not url:
        pytest.skip("FINGUARD_04N_TEST_DATABASE_URL not configured")
    verified_schema = validate_historical_url(url, "finguard_04n_test_")
    engine = create_engine(url, hide_parameters=True)
    with engine.connect() as connection:
        verify_historical_connection(connection, verified_schema)
        assert connection.scalar(text("select current_schema()")).startswith("finguard_04n_test_")
        assert connection.scalar(text("select version_num from alembic_version")) in {
            "010b04n",
            "010b04s2",
            "010b04er01b",
            "010b04pc03",
        }
    yield engine
    engine.dispose()


def factory(db):
    return lambda: Session(db, expire_on_commit=False)


def wallets(db):
    user_id, system_id, source_id, destination_id = (uuid4() for _ in range(4))
    with Session(db) as session, session.begin():
        session.add(
            User(
                id=user_id,
                email=f"04n-{user_id}@example.test",
                password_hash="fixture",
                role="customer",
                status="active",
            )
        )
        session.flush()
        for account_id, kind, owner in (
            (system_id, "asset", None),
            (source_id, "liability", user_id),
            (destination_id, "liability", user_id),
        ):
            session.add(
                Account(
                    id=account_id,
                    reference=f"04N-{account_id}",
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
    return (
        source_id,
        destination_id,
        Principal(
            user_id, "fixture@example.test", "customer", "active", uuid4(), datetime.now(UTC)
        ),
    )


def transfer(db, source, destination, principal, amount=100):
    request = TransactionCreate(
        source_account_id=source,
        destination_account_id=destination,
        amount_minor=amount,
        currency="INR",
    )
    with Session(db, expire_on_commit=False) as session:
        response = create_transaction(
            session, request, str(uuid4()), Settings(_env_file=None), principal
        )
    assert response.response.body["status"] == "posted"
    transaction_id = UUID(response.response.body["transaction_id"])
    with Session(db) as session:
        outbox = session.scalar(
            select(OutboxEvent).where(
                OutboxEvent.aggregate_id == transaction_id,
                OutboxEvent.event_type == "transaction.posted",
            )
        )
        return serialize_event(envelope_from_outbox(outbox, outbox.correlation_id or outbox.id))


def test_exact_reference_features_and_recovery(db):
    source, destination, principal = wallets(db)
    reference = NativeShadowEngine(stream_identity="04n-test")
    before = None
    with Session(db) as session:
        before = wallet_balance_minor(session, session.get(Account, source))
    for amount in (100, 200, 300, 400, 500, 600, 700, 800):
        raw = transfer(db, source, destination, principal, amount)
        envelope = EventEnvelope.model_validate_json(raw)
        now = datetime.now(UTC)
        with Session(db) as session:
            transaction = session.get(Transaction, envelope.aggregate_id)
            from app.models import JournalEntry

            journal = session.scalar(
                select(JournalEntry).where(
                    JournalEntry.transaction_id == envelope.aggregate_id,
                    JournalEntry.entry_type == "standard",
                )
            )
            native = NativeEvent.from_verified_records(
                envelope, transaction, journal, available_at=now
            )
        expected = reference.process_group([native], observed_at=now)[0]
        assert process_message(factory(db), raw, arrived_at=now) == "processed"
        with Session(db) as session:
            observed = session.scalar(
                select(NativeRiskObservation).where(
                    NativeRiskObservation.event_id == envelope.event_id
                )
            )
            assert observed.features == expected.features
            assert observed.indicators == expected.indicators
            assert observed.reasons == list(expected.reasons)
            assert observed.heuristic_score == expected.heuristic_score
            assert observed.revision == 1 and not observed.retrospective
        assert process_message(factory(db), raw) == "duplicate"
    with Session(db) as session:
        assert wallet_balance_minor(session, session.get(Account, source)) == before - sum(
            (100, 200, 300, 400, 500, 600, 700, 800)
        )
        assert session.get(NativeStreamCursor, 1).revision >= 8
        assert session.scalar(select(func.count()).select_from(NativeAccountHistory)) == 2
    assert prune_history(factory(db)) == 0


def test_fault_rollback_late_and_conflict(db):
    source, destination, principal = wallets(db)
    raw = transfer(db, source, destination, principal)
    event_id = EventEnvelope.model_validate_json(raw).event_id
    with Session(db) as session:
        previous = session.get(NativeStreamCursor, 1).revision
    for fault in (
        "before_validation",
        "after_record_validation",
        "during_state_update",
        "after_feature_calculation",
        "before_observation",
        "before_commit",
    ):
        with pytest.raises(RuntimeError):
            process_message(factory(db), raw, fault=fault)
        with Session(db) as session:
            assert session.get(NativeProcessedEvent, event_id) is None
            assert session.get(NativeStreamCursor, 1).revision == previous
    with pytest.raises(RuntimeError, match="before acknowledgement"):
        process_message(factory(db), raw, fault="after_commit")
    assert process_message(factory(db), raw) == "duplicate"
    altered = json.loads(raw)
    altered["payload"]["amount_minor"] += 1
    assert process_message(factory(db), json.dumps(altered).encode()) == "quarantined_conflict"
    first = transfer(db, source, destination, principal)
    second = transfer(db, source, destination, principal)
    assert process_message(factory(db), second) == "processed"
    assert process_message(factory(db), first) == "quarantined_late"
    with Session(db) as session:
        assert session.get(NativeStreamCursor, 1).replay_required
        assert (
            session.get(
                NativeProcessedEvent, EventEnvelope.model_validate_json(first).event_id
            ).status
            == "quarantined"
        )


def test_overlapping_account_concurrent_delivery(db):
    source, destination, principal = wallets(db)
    first = transfer(db, source, destination, principal, 125)
    second = transfer(db, source, destination, principal, 175)
    with Session(db) as session:
        balance = wallet_balance_minor(session, session.get(Account, source))
    raws = (first, second)
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda raw: process_message(factory(db), raw), raws))
    assert set(results) <= {"processed", "quarantined_late"}
    assert "processed" in results
    with Session(db) as session:
        assert wallet_balance_minor(session, session.get(Account, source)) == balance
        for raw in raws:
            event_id = EventEnvelope.model_validate_json(raw).event_id
            receipt = session.get(NativeProcessedEvent, event_id)
            assert receipt is not None
            observations = session.scalars(
                select(NativeRiskObservation).where(NativeRiskObservation.event_id == event_id)
            ).all()
            assert len(observations) == (1 if receipt.status == "processed" else 0)


def test_retrospective_replay_and_expiration(db):
    with Session(db) as session:
        before = session.scalar(select(func.count()).select_from(NativeRiskObservation))
    from sqlalchemy import inspect

    from app.native_intelligence.reconciliation_04s_r2 import run_once

    if inspect(db).has_table("native_reconciliation_requests"):
        result = run_once(factory(db), max_events=1000)
        assert result["status"] == "completed"
    else:
        result = rebuild(factory(db), max_events=1000)
    assert result["retrospective_revisions"] > 0
    with Session(db) as session:
        cursor = session.get(NativeStreamCursor, 1)
        assert cursor.active and not cursor.replay_required
        assert (
            session.scalar(select(func.count()).select_from(NativeRiskObservation))
            == before + result["events"]
        )
        row = session.scalar(select(NativeAccountHistory).limit(1))
        key = row.account_id, row.currency, row.direction
        cutoff = cursor.last_occurred_at - timedelta(days=31)
    with Session(db) as session, session.begin():
        row = session.get(NativeAccountHistory, key)
        row.rows = [
            {
                "event_id": str(uuid4()),
                "occurred_at": cutoff.isoformat(),
                "counterparty": str(uuid4()),
                "amount_minor": 1,
            }
        ] + row.rows
    assert prune_history(factory(db), batch_size=1000) == 1
    with Session(db) as session:
        assert all(
            item["occurred_at"] != cutoff.isoformat()
            for item in session.get(NativeAccountHistory, key).rows
        )
