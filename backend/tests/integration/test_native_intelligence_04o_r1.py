"""Bounded real-topic counterexample for 04N global event-time ordering."""

import json
import os
import time
from pathlib import Path
from uuid import uuid4

import pytest
from backend.tests.integration.service_safety import require_external_isolation
from backend.tests.integration.test_native_intelligence_04n import transfer, wallets
from confluent_kafka import Consumer, Producer, TopicPartition
from sqlalchemy import create_engine, func, select, text
from sqlalchemy.orm import Session

from app.events.contracts import EventEnvelope
from app.models import JournalEntry, JournalLine, Transaction
from app.native_intelligence.models import (
    NativeProcessedEvent,
    NativeQuarantine,
    NativeRiskObservation,
    NativeStreamCursor,
)
from app.native_intelligence.worker_v2 import process_message

pytestmark = [pytest.mark.integration, pytest.mark.kafka_live]
TOPIC = "finguard.events"


def test_cross_partition_same_account_late_and_rebalance():
    url = os.getenv("FINGUARD_04O_R1_DATABASE_URL")
    if not url:
        pytest.skip("FINGUARD_04O_R1_DATABASE_URL not configured")
    # This historical fixture hard-codes a shared broker/topic. The verifier
    # deliberately refuses until an independently attested disposable broker exists.
    try:
        require_external_isolation()
    except RuntimeError:
        pytest.skip("historical broker isolation cannot be established")
    pytest.skip("hard-coded historical broker and topic are not authorized")
    db = create_engine(url, hide_parameters=True)
    with db.connect() as connection:
        assert connection.scalar(text("select current_schema() ")).startswith("finguard_04o_r1_")
        assert connection.scalar(text("select version_num from alembic_version")) == "010b04n"
    source, destination, principal = wallets(db)
    producer = Producer({"bootstrap.servers": "127.0.0.1:9092"})
    delivered = {}
    raw_by_id = {}
    for _ in range(12):
        raw = transfer(db, source, destination, principal, 100)
        event = EventEnvelope.model_validate_json(raw)
        raw_by_id[event.event_id] = raw
        producer.produce(
            TOPIC,
            raw,
            key=str(event.aggregate_id),
            callback=lambda error, message, event_id=event.event_id: delivered.update(
                {event_id: (error, message.partition(), message.offset())}
            ),
        )
        producer.flush(5)
        if len({item[1] for item in delivered.values()}) >= 2:
            break
    assert len({item[1] for item in delivered.values()}) >= 2
    assert all(item[0] is None for item in delivered.values())
    selected = sorted(
        delivered,
        key=lambda event_id: EventEnvelope.model_validate_json(raw_by_id[event_id]).occurred_at,
    )
    older_id = selected[0]
    newer_id = next(
        event_id for event_id in selected[1:] if delivered[event_id][1] != delivered[older_id][1]
    )
    group = f"finguard-04o-r1-{uuid4()}"

    def client():
        result = Consumer(
            {
                "bootstrap.servers": "127.0.0.1:9092",
                "group.id": group,
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
                "auto.offset.reset": "earliest",
            }
        )
        result.subscribe([TOPIC])
        return result

    consumers = [client(), client()]
    observed = {}
    deadline = time.monotonic() + 20
    try:
        while time.monotonic() < deadline and len(observed) < 2:
            for consumer in consumers:
                message = consumer.poll(0.1)
                if message is None or message.error():
                    continue
                event_id = EventEnvelope.model_validate_json(message.value()).event_id
                if event_id in (older_id, newer_id):
                    observed[event_id] = (consumer, message)
        assert len(observed) == 2, "bounded poll failed to receive both test events"
        assignments = [len(consumer.assignment()) for consumer in consumers]
        assert sum(assignments) == 3 and all(count > 0 for count in assignments)

        def factory():
            return Session(db, expire_on_commit=False)

        later_consumer, later_message = observed[newer_id]
        assert process_message(factory, later_message.value()) == "processed"
        later_consumer.commit(message=later_message, asynchronous=False)
        later_committed = later_consumer.committed(
            [TopicPartition(TOPIC, later_message.partition())], timeout=5
        )[0].offset
        assert later_committed == later_message.offset() + 1
        early_consumer, early_message = observed[older_id]
        assert process_message(factory, early_message.value()) == "quarantined_late"
        early_consumer.commit(message=early_message, asynchronous=False)
        early_committed = early_consumer.committed(
            [TopicPartition(TOPIC, early_message.partition())], timeout=5
        )[0].offset
        assert early_committed == early_message.offset() + 1
        with Session(db) as session:
            assert session.get(NativeStreamCursor, 1).replay_required
            assert session.get(NativeProcessedEvent, older_id).status == "quarantined"
            assert session.get(NativeProcessedEvent, newer_id).status == "processed"
            assert (
                session.scalar(
                    select(func.count())
                    .select_from(NativeRiskObservation)
                    .where(NativeRiskObservation.event_id == newer_id)
                )
                == 1
            )
            lag_seconds = session.scalar(
                select(NativeRiskObservation.lag_seconds).where(
                    NativeRiskObservation.event_id == newer_id
                )
            )
            assert (
                session.scalar(
                    select(func.count())
                    .select_from(NativeRiskObservation)
                    .where(NativeRiskObservation.event_id == older_id)
                )
                == 0
            )
            assert (
                session.scalar(
                    select(func.count())
                    .select_from(NativeQuarantine)
                    .where(NativeQuarantine.event_id == older_id)
                )
                == 1
            )
            for event_id in (older_id, newer_id):
                tx_id = EventEnvelope.model_validate_json(raw_by_id[event_id]).aggregate_id
                assert session.get(Transaction, tx_id).status == "posted"
                entry = session.scalar(
                    select(JournalEntry).where(JournalEntry.transaction_id == tx_id)
                )
                assert entry and entry.status == "posted"
                lines = session.scalars(
                    select(JournalLine).where(JournalLine.journal_entry_id == entry.id)
                ).all()
                assert sum(line.debit_minor for line in lines) == 100
                assert sum(line.credit_minor for line in lines) == 100
        # Closing a group member requires the survivor to obtain all partitions.
        consumers[1].close()
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline and len(consumers[0].assignment()) != 3:
            consumers[0].poll(0.2)
        assert len(consumers[0].assignment()) == 3
        receipt_dir = os.getenv("FINGUARD_04O_R1_RECEIPT_DIR")
        if receipt_dir:
            path = Path(receipt_dir)
            path.mkdir(parents=True, exist_ok=True)
            (path / "ordering-counterexample.json").write_text(
                json.dumps(
                    {
                        "schema": db.url.query.get("options", "").removeprefix("-csearch_path="),
                        "produced": len(delivered),
                        "produced_ids": [str(event_id) for event_id in delivered],
                        "consumed_ids": [str(older_id), str(newer_id)],
                        "new_unprocessed_events": len(delivered) - 2,
                        "consumer_group": group,
                        "committed_offsets_next": {
                            str(older_id): early_committed,
                            str(newer_id): later_committed,
                        },
                        "observation_lag_seconds": lag_seconds,
                        "older_id": str(older_id),
                        "newer_id": str(newer_id),
                        "older_partition": delivered[older_id][1],
                        "newer_partition": delivered[newer_id][1],
                        "initial_assignments": assignments,
                        "survivor_partitions_after_rebalance": len(consumers[0].assignment()),
                        "older_status": "quarantined_late",
                        "newer_status": "processed",
                        "original_observations": 1,
                        "replay_required": True,
                        "journal_debits_and_credits_per_transfer": 100,
                    },
                    indent=2,
                )
                + "\n",
                encoding="utf-8",
            )
    finally:
        for consumer in consumers:
            try:
                consumer.close()
            except RuntimeError:
                pass
        db.dispose()
