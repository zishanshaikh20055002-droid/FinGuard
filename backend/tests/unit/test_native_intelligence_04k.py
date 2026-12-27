from __future__ import annotations

import hashlib
import json
from datetime import timedelta
from types import SimpleNamespace
from uuid import UUID

import pytest
from pydantic import ValidationError

from app.events.contracts import EventEnvelope
from app.native_intelligence.contracts import InvestigationFeedback, NativeEvent
from app.native_intelligence.demo import (
    DESTINATION,
    NEW_DESTINATION,
    START,
    envelope,
    fixture,
    run,
)
from app.native_intelligence.engine import NativeShadowEngine
from app.native_intelligence.query import query


def event(
    index: int,
    minute: int,
    *,
    amount: int = 1000,
    destination=DESTINATION,
    status="posted",
    currency="USD",
) -> NativeEvent:
    raw = envelope(index, minute=minute, amount=amount, destination=destination, status=status)
    if status == "posted":
        raw.payload["currency"] = currency
    return NativeEvent.from_envelope(
        raw, available_at=raw.occurred_at + timedelta(seconds=5), provenance="engineering_fixture"
    )


def engine() -> NativeShadowEngine:
    return NativeShadowEngine(stream_identity="test-04k")


def score(target: NativeShadowEngine, item: NativeEvent):
    return target.process_group([item], observed_at=item.available_at)[0]


def test_strict_past_and_missing_support():
    target = engine()
    first = score(target, event(1, 0))
    assert first.features["source_out_count_30d"] == 0
    assert first.features["source_amount_ratio_30d"] is None
    assert first.features["source_low_support"] == 1
    second = score(target, event(2, 60))
    assert second.features["source_out_count_1h"] == 1  # inclusive lower boundary is one hour ago
    assert second.features["source_out_count_30d"] == 1
    assert second.features["source_pair_count_30d"] == 1


def test_same_time_group_isolation():
    target = engine()
    left, right = event(1, 0), event(2, 0)
    result = target.process_group([left, right], observed_at=left.available_at)
    assert [r.features["source_out_count_1h"] for r in result] == [0, 0]
    assert score(target, event(3, 1)).features["source_out_count_1h"] == 2


def test_duplicate_conflict_and_atomic_group():
    target = engine()
    first = event(1, 0)
    score(target, first)
    assert score(target, first).event_id == first.event_id
    bad = event(1, 0, amount=2000)
    with pytest.raises(ValueError):
        score(target, bad)
    assert len(target.seen) == 1
    good = event(2, 1)
    duplicate_transaction = NativeEvent.from_envelope(
        EventEnvelope(
            event_id=UUID(int=30_000),
            event_type="transaction.posted",
            schema_version=1,
            aggregate_type="transaction",
            aggregate_id=good.transaction_id,
            occurred_at=good.occurred_at,
            correlation_id=UUID(int=30_001),
            payload=envelope(2, minute=1).payload,
        ),
        available_at=good.available_at,
        provenance="engineering_fixture",
    )
    with pytest.raises(ValueError):
        target.process_group([good, duplicate_transaction], observed_at=good.available_at)
    assert len(target.seen) == 1


def test_calculation_failure_does_not_commit(monkeypatch):
    target = engine()
    original = target._features
    calls = 0

    def broken(item):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("injected scoring error")
        return original(item)

    monkeypatch.setattr(target, "_features", broken)
    left, right = event(1, 0), event(2, 0)
    with pytest.raises(RuntimeError, match="injected"):
        target.process_group([left, right], observed_at=left.available_at)
    assert not target.seen and not target.outgoing and not target.incoming
    assert target.last_occurred_at is None


def test_out_of_order_rejected_and_future_invariance():
    target = engine()
    score(target, event(2, 60))
    assert score(target, event(3, 120)).features["source_out_count_30d"] == 1
    with pytest.raises(ValueError, match="out-of-order"):
        score(target, event(1, 30))
    assert len(target.seen) == 2


def test_currency_isolation_and_exact_minor_units():
    target = engine()
    score(target, event(1, 0, amount=123, currency="USD"))
    eur = score(target, event(2, 1, amount=999, currency="EUR"))
    assert eur.features["source_out_count_30d"] == 0
    usd = score(target, event(3, 2, amount=1, currency="USD"))
    assert usd.features["source_out_amount_minor_30d"] == 123


def test_excluded_failures_and_blocked():
    target = engine()
    failed = score(target, event(1, 0, status="failed"))
    blocked = score(target, event(2, 1, status="blocked"))
    posted = score(target, event(3, 2))
    assert failed.features == blocked.features == {}
    assert failed.degradation == "not_a_committed_transfer"
    assert posted.features["source_out_count_30d"] == 0


@pytest.mark.parametrize("amount", [0, -1, 1.5, True])
def test_invalid_amount(amount):
    raw = envelope(1, minute=0)
    raw.payload["amount_minor"] = amount
    with pytest.raises((ValueError, ValidationError)):
        NativeEvent.from_envelope(
            raw, available_at=raw.occurred_at, provenance="engineering_fixture"
        )


def test_wrong_domain_and_schema_rejected():
    raw = envelope(1, minute=0)
    raw.event_type = "handbook.posted"
    with pytest.raises(ValueError):
        NativeEvent.from_envelope(
            raw, available_at=raw.occurred_at, provenance="engineering_fixture"
        )
    raw = envelope(1, minute=0)
    raw.schema_version = 2
    with pytest.raises(ValueError):
        NativeEvent.from_envelope(
            raw, available_at=raw.occurred_at, provenance="engineering_fixture"
        )


def test_availability_and_provenance_rejected():
    raw = envelope(1, minute=0)
    with pytest.raises(ValueError):
        NativeEvent.from_envelope(
            raw,
            available_at=raw.occurred_at - timedelta(seconds=1),
            provenance="engineering_fixture",
        )
    with pytest.raises(ValueError):
        NativeEvent.from_envelope(raw, available_at=raw.occurred_at, provenance="unknown")
    with pytest.raises(ValueError):
        NativeEvent.from_envelope(
            raw, available_at=raw.occurred_at, provenance="verified_committed_outbox"
        )


def test_verified_posted_adapter_requires_transaction_and_journal():
    raw = envelope(1, minute=0)
    transfer = NativeEvent.from_envelope(
        raw, available_at=raw.occurred_at, provenance="engineering_fixture"
    ).transfer
    transaction = SimpleNamespace(
        id=raw.aggregate_id,
        status="posted",
        source_account_id=transfer.source_account_id,
        destination_account_id=transfer.destination_account_id,
        amount_minor=transfer.amount_minor,
        currency=transfer.currency,
    )
    journal = SimpleNamespace(
        transaction_id=raw.aggregate_id,
        entry_type="standard",
        status="posted",
        posted_at=raw.occurred_at,
    )
    verified = NativeEvent.from_verified_records(
        raw, transaction, journal, available_at=raw.occurred_at
    )
    assert verified.provenance == "verified_committed_outbox"
    journal.status = "draft"
    with pytest.raises(ValueError):
        NativeEvent.from_verified_records(raw, transaction, journal, available_at=raw.occurred_at)


def test_repeated_and_large_amount_indicators():
    target = engine()
    for i in range(1, 7):
        score(target, event(i, i * 120))
    first_rapid = score(target, event(7, 721))
    assert first_rapid.features["source_out_count_30d"] == 6
    assert first_rapid.features["source_amount_ratio_30d"] == 1
    score(target, event(8, 722))
    score(target, event(9, 723))
    unusual = score(target, event(10, 724, amount=20_000, destination=NEW_DESTINATION))
    assert unusual.indicators["rapid_repetition"]
    assert unusual.indicators["large_relative_amount"]
    assert unusual.indicators["new_counterparty"]
    assert unusual.heuristic_score == len(unusual.reasons)


def test_feedback_late_revision_and_no_automatic_label():
    target = engine()
    posted = score(target, event(1, 0))
    assert target.query(posted.event_id)["latest_feedback_status"] == "unknown"
    item = InvestigationFeedback(
        UUID(int=700),
        posted.transaction_id,
        "investigating",
        START + timedelta(days=1),
        1,
        "trusted_investigation",
    )
    with pytest.raises(ValueError, match="not yet available"):
        target.ingest_feedback(item, observed_at=item.available_at - timedelta(seconds=1))
    assert target.ingest_feedback(item, observed_at=item.available_at)
    assert not target.ingest_feedback(item, observed_at=item.available_at)
    assert target.query(posted.event_id)["latest_feedback_status"] == "investigating"
    with pytest.raises(ValueError):
        target.ingest_feedback(
            InvestigationFeedback(
                item.feedback_id,
                posted.transaction_id,
                "confirmed_fraud",
                item.available_at,
                1,
                "trusted_investigation",
            ),
            observed_at=item.available_at,
        )
    with pytest.raises(ValueError):
        target.ingest_feedback(
            InvestigationFeedback(
                UUID(int=701),
                posted.transaction_id,
                "confirmed_fraud",
                item.available_at,
                1,
                "trusted_investigation",
            ),
            observed_at=item.available_at,
        )
    with pytest.raises(ValueError):
        InvestigationFeedback(
            UUID(int=702), posted.transaction_id, "confirmed_fraud", item.available_at, 2, "fixture"
        )
    correction = InvestigationFeedback(
        UUID(int=703),
        posted.transaction_id,
        "withdrawn",
        item.available_at + timedelta(hours=1),
        2,
        "trusted_investigation",
    )
    assert target.ingest_feedback(correction, observed_at=correction.available_at)
    assert target.query(posted.event_id)["latest_feedback_status"] == "withdrawn"


def test_checkpoint_recovery_and_rejections(tmp_path):
    groups = fixture()
    left = engine()
    for group in groups[:6]:
        left.process_group(group, observed_at=group[-1].available_at)
    path = tmp_path / "state.json"
    digest = left.checkpoint(path)
    right = NativeShadowEngine.recover(
        path, trusted_root=tmp_path, expected_sha256=digest, stream_identity="test-04k"
    )
    for group in groups[6:]:
        assert [
            r.public() for r in left.process_group(group, observed_at=group[-1].available_at)
        ] == [r.public() for r in right.process_group(group, observed_at=group[-1].available_at)]
    with pytest.raises(ValueError):
        NativeShadowEngine.recover(
            path, trusted_root=tmp_path, expected_sha256=digest, stream_identity="other"
        )
    with pytest.raises(ValueError):
        NativeShadowEngine.recover(
            path,
            trusted_root=tmp_path / "different",
            expected_sha256=digest,
            stream_identity="test-04k",
        )
    path.write_text(path.read_text() + " ")
    with pytest.raises(ValueError):
        NativeShadowEngine.recover(
            path, trusted_root=tmp_path, expected_sha256=digest, stream_identity="test-04k"
        )
    document = json.loads(path.read_text())
    document["version"] = 999
    encoded = json.dumps(document).encode()
    path.write_bytes(encoded)
    with pytest.raises(ValueError, match="version"):
        NativeShadowEngine.recover(
            path,
            trusted_root=tmp_path,
            expected_sha256=hashlib.sha256(encoded).hexdigest(),
            stream_identity="test-04k",
        )


def test_demo_receipt(tmp_path):
    receipt = run(tmp_path)
    assert receipt["recovery_identical"]
    assert receipt["duplicate_idempotent"]
    assert receipt["excluded_observations"] == 2
    observations = json.loads((tmp_path / "observations.json").read_text())
    assert any("large_relative_amount" in row["reasons"] for row in observations)
    assert all(row["feedback_status_at_observation"] == "unknown" for row in observations)
    assert query(tmp_path / "observations.json", UUID(int=20_010))["heuristic_score"] >= 3
