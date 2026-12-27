"""Deterministic native-domain engineering fixture and read-only observation CLI."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID

from app.events.contracts import EventEnvelope
from app.native_intelligence.contracts import InvestigationFeedback, NativeEvent
from app.native_intelligence.engine import NativeShadowEngine

START = datetime(2026, 1, 1, tzinfo=UTC)
SOURCE, DESTINATION, NEW_DESTINATION = UUID(int=101), UUID(int=102), UUID(int=103)


def envelope(
    index: int,
    *,
    minute: int,
    amount: int = 1_000,
    destination: UUID = DESTINATION,
    status: str = "posted",
) -> EventEnvelope:
    transaction = UUID(int=10_000 + index)
    payload = {"transaction_id": str(transaction), "status": status}
    if status == "posted":
        payload.update(
            amount_minor=amount,
            currency="USD",
            source_account_id=str(SOURCE),
            destination_account_id=str(destination),
        )
    else:
        payload["reason_code"] = "engineering_fixture"
    return EventEnvelope(
        event_id=UUID(int=20_000 + index),
        event_type=f"transaction.{status}",
        schema_version=1,
        aggregate_type="transaction",
        aggregate_id=transaction,
        occurred_at=START + timedelta(minutes=minute),
        correlation_id=UUID(int=30_000 + index),
        payload=payload,
    )


def fixture() -> list[list[NativeEvent]]:
    specifications = [
        (1, 0, 1_000, DESTINATION, "posted"),
        (2, 120, 1_100, DESTINATION, "posted"),
        (3, 240, 900, DESTINATION, "posted"),
        (4, 360, 1_000, DESTINATION, "posted"),
        (5, 480, 1_050, DESTINATION, "posted"),
        (6, 600, 950, DESTINATION, "posted"),
        (7, 610, 1_000, DESTINATION, "posted"),
        (8, 611, 1_000, DESTINATION, "posted"),
        (9, 612, 1_000, DESTINATION, "posted"),
        (10, 613, 20_000, NEW_DESTINATION, "posted"),
        (11, 614, 1_000, DESTINATION, "failed"),
        (12, 615, 1_000, DESTINATION, "blocked"),
        (13, 620, 1_000, DESTINATION, "posted"),
        (14, 620, 1_000, NEW_DESTINATION, "posted"),
    ]
    groups: list[list[NativeEvent]] = []
    for index, minute, amount, destination, status in specifications:
        raw = envelope(index, minute=minute, amount=amount, destination=destination, status=status)
        event = NativeEvent.from_envelope(
            raw,
            available_at=raw.occurred_at + timedelta(seconds=5),
            provenance="engineering_fixture",
        )
        if groups and groups[-1][0].occurred_at == event.occurred_at:
            groups[-1].append(event)
        else:
            groups.append([event])
    return groups


def run(output: Path) -> dict:
    output.mkdir(parents=True, exist_ok=True)
    groups = fixture()
    main = NativeShadowEngine(stream_identity="04k-engineering-fixture-v1")
    observed: list[dict] = []
    for group in groups[:8]:
        observed.extend(
            row.public() for row in main.process_group(group, observed_at=group[-1].available_at)
        )
    checkpoint = output / "state.json"
    digest = main.checkpoint(checkpoint)
    restarted = NativeShadowEngine.recover(
        checkpoint,
        trusted_root=output,
        expected_sha256=digest,
        stream_identity=main.stream_identity,
    )
    identical = True
    for group in groups[8:]:
        left = [r.public() for r in main.process_group(group, observed_at=group[-1].available_at)]
        right = [
            r.public() for r in restarted.process_group(group, observed_at=group[-1].available_at)
        ]
        identical &= left == right
        observed.extend(left)
    duplicate = main.process_group(groups[0], observed_at=groups[0][-1].available_at)
    feedback = InvestigationFeedback(
        UUID(int=40_001),
        UUID(int=10_010),
        "investigating",
        START + timedelta(days=2),
        1,
        "engineering_fixture",
    )
    main.ingest_feedback(feedback, observed_at=feedback.available_at)
    restarted.ingest_feedback(feedback, observed_at=feedback.available_at)
    identical &= main.query(UUID(int=20_010)) == restarted.query(UUID(int=20_010))
    receipt = {
        "contract": "native-transfer-observable-v1",
        "stream_identity": main.stream_identity,
        "fixture_events": sum(map(len, groups)),
        "posted_observations": sum(r["event_status"] == "posted" for r in observed),
        "excluded_observations": sum(r["event_status"] != "posted" for r in observed),
        "checkpoint_sha256": digest,
        "recovery_identical": identical,
        "duplicate_idempotent": len(duplicate) == 1 and len(main.seen) == sum(map(len, groups)),
        "late_feedback_status": main.query(UUID(int=20_010))["latest_feedback_status"],
        "fraud_labels_fabricated": False,
    }
    (output / "observations.json").write_text(
        json.dumps(observed, indent=2) + "\n", encoding="utf-8"
    )
    (output / "receipt.json").write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
    return receipt


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--event-id", type=UUID)
    args = parser.parse_args()
    receipt = run(args.output)
    if args.event_id:
        data = json.loads((args.output / "observations.json").read_text(encoding="utf-8"))
        print(
            json.dumps(next(row for row in data if row["event_id"] == str(args.event_id)), indent=2)
        )
    else:
        print(json.dumps(receipt, indent=2))


if __name__ == "__main__":
    main()
