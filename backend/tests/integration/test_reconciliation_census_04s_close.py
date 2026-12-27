"""Multiaccount exact-event census against independent chronological reference."""

import os
from datetime import UTC, datetime

import pytest
from backend.tests.integration.historical_target_guard import (
    validate_historical_url,
    verify_historical_connection,
)
from backend.tests.integration.test_native_intelligence_04n import factory, transfer, wallets
from backend.tests.integration.test_native_recovery_04p_close import (
    _transfer_currency,
    _usd_wallets,
)
from sqlalchemy import create_engine, func, select, text
from sqlalchemy.orm import Session

from app.events.broker import envelope_from_outbox
from app.events.contracts import EventEnvelope, serialize_event
from app.ledger.posting import wallet_balance_minor
from app.models import Account, JournalEntry, JournalLine, OutboxEvent, Transaction
from app.native_intelligence.contracts import NativeEvent
from app.native_intelligence.engine import NativeShadowEngine
from app.native_intelligence.models import (
    NativeAccountHistory,
    NativeProcessedEvent,
    NativeReconciliationRequest,
    NativeRiskObservation,
)
from app.native_intelligence.reconciliation_04s_r2 import run_once
from app.native_intelligence.worker import STREAM_IDENTITY
from app.native_intelligence.worker_v2 import _encode, process_message


@pytest.mark.integration
def test_multiaccount_census_and_semantic_reference():
    url = os.getenv("FINGUARD_04S_CLOSE_CENSUS_URL")
    if not url:
        pytest.skip("fresh disposable 04S-CLOSE census schema required")
    verified_schema = validate_historical_url(url, "finguard_04s_close_census_")
    db = create_engine(url, hide_parameters=True)
    with db.connect() as c:
        verify_historical_connection(c, verified_schema)
        assert c.scalar(text("select current_schema()")).startswith("finguard_04s_close_census_")
        assert c.scalar(text("select version_num from alembic_version")) in {
            "010b04s2",
            "010b04er01b",
            "010b04pc03",
        }
    a, b, pa = wallets(db)
    c, d, pc = wallets(db)
    us, ud, pu = _usd_wallets(db)
    accounts = [a, b, c, d, us, ud]
    with Session(db) as s:
        before = {x: wallet_balance_minor(s, s.get(Account, x)) for x in accounts}
    raws = [
        transfer(db, a, b, pa, 100),
        transfer(db, a, d, pa, 110),
        transfer(db, c, b, pc, 120),
        transfer(db, b, c, pa, 50),
        transfer(db, c, d, pc, 70),
        _transfer_currency(db, us, ud, pu, "USD", 90),
        transfer(db, a, b, pa, 20),
        transfer(db, c, d, pc, 20),
    ]
    ids = [EventEnvelope.model_validate_json(raw).event_id for raw in raws]
    stamp = datetime.now(UTC)
    with Session(db) as s, s.begin():
        s.get(OutboxEvent, ids[6]).created_at = stamp
        s.get(OutboxEvent, ids[7]).created_at = stamp
    with Session(db) as s:
        raws[6:] = [
            serialize_event(
                envelope_from_outbox(
                    s.get(OutboxEvent, x), s.get(OutboxEvent, x).correlation_id or x
                )
            )
            for x in ids[6:]
        ]
    for raw in raws[1:6]:
        assert process_message(factory(db), raw) == "processed"
    assert process_message(factory(db), raws[0]) == "quarantined_late"
    assert process_message(factory(db), raws[6]) == "processed"
    assert process_message(factory(db), raws[7]) == "quarantined_late"
    with Session(db) as s:
        assert s.get(NativeReconciliationRequest, 1).status == "pending"
        assert len(s.get(NativeReconciliationRequest, 1).trigger_event_ids) == 2
        originals = {
            row.event_id: row.features.copy()
            for row in s.scalars(select(NativeRiskObservation)).all()
        }
        assert len(originals) == 6
    recovered = run_once(factory(db), owner="census")
    assert recovered["status"] == "completed" and recovered["events"] == 8
    assert process_message(factory(db), raws[1]) == "duplicate"
    reference = NativeShadowEngine(stream_identity=STREAM_IDENTITY)
    expected = {}
    reference_availability = datetime.now(UTC)
    with Session(db) as s:
        verified = []
        for event_id in ids:
            row = s.get(OutboxEvent, event_id)
            tx = s.get(Transaction, row.aggregate_id)
            journal = s.scalar(select(JournalEntry).where(JournalEntry.transaction_id == tx.id))
            verified.append(
                NativeEvent.from_verified_records(
                    envelope_from_outbox(row, row.correlation_id or row.id),
                    tx,
                    journal,
                    available_at=reference_availability,
                )
            )
        verified.sort(key=lambda x: (x.occurred_at, x.event_id))
        group = []
        for event in verified:
            if group and group[0].occurred_at != event.occurred_at:
                for result in reference.process_group(group, observed_at=reference_availability):
                    expected[result.event_id] = result
                group = []
            group.append(event)
        if group:
            for result in reference.process_group(group, observed_at=reference_availability):
                expected[result.event_id] = result
        observations = s.scalars(select(NativeRiskObservation)).all()
        assert len(observations) == 14
        assert sum(x.retrospective for x in observations) == 8
        assert {x.event_id for x in observations} == set(ids)
        assert s.scalar(select(func.count()).select_from(NativeProcessedEvent)) == 8
        assert all(s.get(NativeProcessedEvent, x).status == "processed" for x in ids)
        for event_id in ids:
            latest = max(
                (x for x in observations if x.event_id == event_id), key=lambda x: x.revision
            )
            assert latest.features == expected[event_id].features
            assert latest.indicators == expected[event_id].indicators
            if event_id in originals:
                assert (
                    next(
                        x for x in observations if x.event_id == event_id and x.revision == 1
                    ).features
                    == originals[event_id]
                )
            else:
                assert latest.revision == 1 and latest.retrospective
        actual = {
            (x.account_id, x.currency, x.direction): x.rows
            for x in s.scalars(select(NativeAccountHistory)).all()
        }
        expected_state = {}
        for direction, mapping in (("out", reference.outgoing), ("in", reference.incoming)):
            for (account_id, currency), rows in mapping.items():
                expected_state[(account_id, currency, direction)] = _encode(rows)
        assert actual == expected_state
        delta = {x: 0 for x in accounts}
        for event_id in ids:
            tx = s.get(Transaction, s.get(OutboxEvent, event_id).aggregate_id)
            delta[tx.source_account_id] -= tx.amount_minor
            delta[tx.destination_account_id] += tx.amount_minor
            journal = s.scalar(select(JournalEntry).where(JournalEntry.transaction_id == tx.id))
            lines = s.scalars(
                select(JournalLine).where(JournalLine.journal_entry_id == journal.id)
            ).all()
            assert (
                len(lines) == 2
                and sum(x.debit_minor for x in lines)
                == sum(x.credit_minor for x in lines)
                == tx.amount_minor
            )
        assert all(
            wallet_balance_minor(s, s.get(Account, x)) == before[x] + delta[x] for x in accounts
        )
    db.dispose()
