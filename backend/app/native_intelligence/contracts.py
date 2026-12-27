"""Native outbox-derived observations, separate from PaySim and Handbook contracts."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Literal
from uuid import UUID

from app.events.contracts import EventEnvelope, event_fingerprint
from app.features.schemas import FeatureEvent

CONTRACT_VERSION = "native-transfer-observable-v1"
Provenance = Literal["verified_committed_outbox", "engineering_fixture"]
FeedbackStatus = Literal["investigating", "confirmed_fraud", "confirmed_legitimate", "withdrawn"]


def utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamp must be timezone aware")
    return value.astimezone(UTC)


@dataclass(frozen=True)
class NativeEvent:
    event_id: UUID
    transaction_id: UUID
    kind: Literal["posted", "failed", "blocked", "reversed"]
    occurred_at: datetime
    available_at: datetime
    provenance: Provenance
    fingerprint: str
    transfer: FeatureEvent | None

    @classmethod
    def from_envelope(
        cls, envelope: EventEnvelope, *, available_at: datetime, provenance: Provenance
    ) -> NativeEvent:
        if provenance != "engineering_fixture":
            raise ValueError("committed provenance requires transaction and journal verification")
        kind = envelope.event_type.removeprefix("transaction.")
        if (
            kind not in ("posted", "failed", "blocked", "reversed")
            or envelope.event_type != f"transaction.{kind}"
        ):
            raise ValueError("unsupported native transaction event")
        if envelope.schema_version != 1 or envelope.aggregate_type != "transaction":
            raise ValueError("unsupported outbox schema")
        if set(envelope.payload) - {
            "transaction_id",
            "status",
            "amount_minor",
            "currency",
            "source_account_id",
            "destination_account_id",
            "reason_code",
            "reversal_entry_id",
        }:
            raise ValueError("unexpected native event payload")
        if UUID(str(envelope.payload.get("transaction_id"))) != envelope.aggregate_id:
            raise ValueError("transaction identity mismatch")
        if envelope.payload.get("status") != kind:
            raise ValueError("transaction status mismatch")
        occurred = utc(envelope.occurred_at)
        available = utc(available_at)
        if available < occurred:
            raise ValueError("availability precedes occurrence")
        transfer = None
        if kind == "posted":
            expected = {
                "transaction_id",
                "status",
                "amount_minor",
                "currency",
                "source_account_id",
                "destination_account_id",
            }
            if set(envelope.payload) != expected:
                raise ValueError("posted event lacks exact committed transfer fields")
            transfer = FeatureEvent(
                event_id=envelope.event_id,
                occurred_at=occurred,
                source_account_id=UUID(str(envelope.payload["source_account_id"])),
                destination_account_id=UUID(str(envelope.payload["destination_account_id"])),
                amount_minor=envelope.payload["amount_minor"],
                currency=envelope.payload["currency"],
            )
            if isinstance(envelope.payload["amount_minor"], bool) or not isinstance(
                envelope.payload["amount_minor"], int
            ):
                raise ValueError("amount must be exact integer minor units")
        return cls(
            envelope.event_id,
            envelope.aggregate_id,
            kind,
            occurred,
            available,
            provenance,
            event_fingerprint(envelope),
            transfer,
        )

    @classmethod
    def from_verified_records(
        cls, envelope: EventEnvelope, transaction, journal_entry, *, available_at: datetime
    ) -> NativeEvent:
        """Read-only adapter for a posted outbox row joined to committed DB records."""
        event = cls.from_envelope(
            envelope, available_at=available_at, provenance="engineering_fixture"
        )
        if event.kind != "posted" or event.transfer is None:
            raise ValueError("verified committed adapter accepts posted transfers only")
        if transaction.id != event.transaction_id or transaction.status != "posted":
            raise ValueError("posted transaction record mismatch")
        if (
            journal_entry.transaction_id != event.transaction_id
            or journal_entry.entry_type != "standard"
            or journal_entry.status != "posted"
            or journal_entry.posted_at is None
        ):
            raise ValueError("posted standard journal record required")
        for key in ("source_account_id", "destination_account_id", "amount_minor", "currency"):
            if getattr(transaction, key) != getattr(event.transfer, key):
                raise ValueError(f"committed transaction {key} mismatch")
        return replace(event, provenance="verified_committed_outbox")


@dataclass(frozen=True)
class InvestigationFeedback:
    feedback_id: UUID
    transaction_id: UUID
    status: FeedbackStatus
    available_at: datetime
    revision: int
    provenance: str

    def __post_init__(self) -> None:
        utc(self.available_at)
        if self.status not in (
            "investigating",
            "confirmed_fraud",
            "confirmed_legitimate",
            "withdrawn",
        ):
            raise ValueError("invalid investigation status")
        if self.revision < 1:
            raise ValueError("invalid feedback revision")
        if self.provenance != "trusted_investigation" and not (
            self.provenance == "engineering_fixture" and self.status == "investigating"
        ):
            raise ValueError("confirmed feedback requires a trusted investigation source")
