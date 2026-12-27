"""Opt-in real Kafka native-monitor crash-window qualification."""

import json
import os
from pathlib import Path
from uuid import uuid4

import pytest
from backend.tests.integration.service_safety import require_external_isolation
from backend.tests.integration.test_native_intelligence_04n import transfer, wallets
from confluent_kafka import Consumer, Producer, TopicPartition
from sqlalchemy import create_engine, func, select, text
from sqlalchemy.orm import Session

from app.events.contracts import EventEnvelope
from app.ledger.posting import wallet_balance_minor
from app.models import Account, JournalEntry, JournalLine, Transaction
from app.native_intelligence.models import NativeProcessedEvent, NativeRiskObservation
from app.native_intelligence.worker import consume_one

pytestmark = [pytest.mark.integration, pytest.mark.kafka_live]
TOPIC = "finguard.events"


def _consumer(group: str, partition: int, offset: int) -> Consumer:
    client = Consumer(
        {
            "bootstrap.servers": "127.0.0.1:9092",
            "group.id": group,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
        }
    )
    client.assign([TopicPartition(TOPIC, partition, offset)])
    return client


def test_native_kafka_database_commit_before_offset():
    url = os.getenv("FINGUARD_04O_DATABASE_URL")
    if not url:
        pytest.skip("FINGUARD_04O_DATABASE_URL not configured")
    # This historical fixture hard-codes a shared broker/topic. The verifier
    # deliberately refuses until an independently attested disposable broker exists.
    try:
        require_external_isolation()
    except RuntimeError:
        pytest.skip("historical broker isolation cannot be established")
    pytest.skip("hard-coded historical broker and topic are not authorized")
    db = create_engine(url, hide_parameters=True)
    with db.connect() as connection:
        assert connection.scalar(text("select current_schema() ")).startswith("finguard_04o_")
        assert connection.scalar(text("select version_num from alembic_version")) == "010b04l"
    source, destination, principal = wallets(db)
    raw = transfer(db, source, destination, principal, 175)
    envelope = EventEnvelope.model_validate_json(raw)
    delivery = []
    producer = Producer({"bootstrap.servers": "127.0.0.1:9092"})
    producer.produce(
        TOPIC,
        raw,
        key=str(envelope.aggregate_id),
        callback=lambda error, message: delivery.append(
            (error, message.partition(), message.offset())
        ),
    )
    producer.flush(10)
    assert len(delivery) == 1 and delivery[0][0] is None
    _, partition, offset = delivery[0]
    group = f"finguard-04o-{uuid4()}"

    def factory():
        return Session(db, expire_on_commit=False)

    client = _consumer(group, partition, offset)
    try:
        with pytest.raises(RuntimeError, match="before durable commit"):
            consume_one(client, factory, fault="before_commit")
    finally:
        client.close()
    with Session(db) as session:
        assert session.get(NativeProcessedEvent, envelope.event_id) is None
    client = _consumer(group, partition, offset)
    try:
        with pytest.raises(RuntimeError, match="before acknowledgement"):
            consume_one(client, factory, fault="after_commit")
    finally:
        client.close()
    with Session(db) as session:
        assert session.get(NativeProcessedEvent, envelope.event_id).status == "processed"
        assert (
            session.scalar(
                select(func.count())
                .select_from(NativeRiskObservation)
                .where(NativeRiskObservation.event_id == envelope.event_id)
            )
            == 1
        )
    client = _consumer(group, partition, offset)
    try:
        assert consume_one(client, factory) == "duplicate"
        committed = client.committed([TopicPartition(TOPIC, partition)], timeout=5)
        assert committed[0].offset == offset + 1
    finally:
        client.close()
    with Session(db) as session:
        assert (
            session.scalar(
                select(func.count())
                .select_from(NativeRiskObservation)
                .where(NativeRiskObservation.event_id == envelope.event_id)
            )
            == 1
        )
        assert (
            session.scalar(
                select(func.count())
                .select_from(Transaction)
                .where(Transaction.id == envelope.aggregate_id, Transaction.status == "posted")
            )
            == 1
        )
        journal = session.scalars(
            select(JournalEntry).where(JournalEntry.transaction_id == envelope.aggregate_id)
        ).all()
        assert len(journal) == 1 and journal[0].status == "posted"
        lines = session.scalars(
            select(JournalLine).where(JournalLine.journal_entry_id == journal[0].id)
        ).all()
        assert sum(row.debit_minor for row in lines) == 175
        assert sum(row.credit_minor for row in lines) == 175
        assert wallet_balance_minor(session, session.get(Account, source)) == 99825
        assert wallet_balance_minor(session, session.get(Account, destination)) == 175
        assert session.get(Account, source).currency == "INR"
    receipt_dir = os.getenv("FINGUARD_04O_RECEIPT_DIR")
    if receipt_dir:
        path = Path(receipt_dir)
        path.mkdir(parents=True, exist_ok=True)
        (path / "native-kafka-crash-window.json").write_text(
            json.dumps(
                {
                    "schema": db.url.query.get("options", "").removeprefix("-csearch_path="),
                    "event_id": str(envelope.event_id),
                    "transaction_id": str(envelope.aggregate_id),
                    "partition": partition,
                    "offset": offset,
                    "before_commit": "rollback; no receipt",
                    "after_commit_before_ack": "receipt and one observation durable",
                    "redelivery": "duplicate; offset committed after durable receipt",
                    "posted_transactions": 1,
                    "journal_debit_minor": 175,
                    "journal_credit_minor": 175,
                    "source_balance_minor": 99825,
                    "destination_balance_minor": 175,
                },
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )
    db.dispose()
