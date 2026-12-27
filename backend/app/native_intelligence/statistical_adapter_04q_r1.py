"""Read-only verified committed-outbox history for experimental statistics."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import and_, or_, select

from app.events.broker import envelope_from_outbox
from app.models import JournalEntry, OutboxEvent, Transaction
from app.native_intelligence.contracts import NativeEvent
from app.native_intelligence.models import NativeRiskObservation
from app.native_intelligence.statistical_04q import WINDOW, AmountRecord, snapshot


def _verified_records(outbox: OutboxEvent, transaction, journal) -> NativeEvent:
    if outbox.event_type != "transaction.posted":
        raise ValueError("posted outbox event required")
    if transaction is None or journal is None:
        raise ValueError("committed transaction and journal required")
    envelope = envelope_from_outbox(outbox, outbox.correlation_id or outbox.id)
    return NativeEvent.from_verified_records(
        envelope, transaction, journal, available_at=outbox.created_at
    )


def _verified(session, outbox: OutboxEvent) -> NativeEvent:
    transaction = session.get(Transaction, outbox.aggregate_id)
    journal = session.scalar(
        select(JournalEntry).where(
            JournalEntry.transaction_id == outbox.aggregate_id,
            JournalEntry.entry_type == "standard",
            JournalEntry.status == "posted",
        )
    )
    return _verified_records(outbox, transaction, journal)


def qualified_snapshot(
    session,
    target_event_id: UUID,
    *,
    cutoff: datetime,
    candidate_limit: int = 500,
) -> dict:
    """Return qualified partial-history status; never infer missing arrival timestamps.

    Original revision-one observation availability is a durable upper bound for when the
    monitored event was observed. An absent observation remains unknown, not empty.
    """
    if cutoff.tzinfo is None or cutoff.utcoffset() is None:
        raise ValueError("UTC-aware availability cutoff required")
    if not 1 <= candidate_limit <= 500:
        raise ValueError("candidate limit out of range")
    cutoff = cutoff.astimezone(UTC)
    target_row = session.get(OutboxEvent, target_event_id)
    if target_row is None:
        raise ValueError("target outbox event missing")
    target = _verified(session, target_row)
    if target.transfer is None:
        raise ValueError("posted transfer required")
    source = target.transfer.source_account_id
    currency = target.transfer.currency
    occurred = target.occurred_at
    own: list[AmountRecord] = []
    peer: list[AmountRecord] = []
    unavailable = 0
    unverifiable = 0
    initialization_events = 0
    candidate_count = 0
    seen: dict[UUID, str] = {}
    selected_ids: set[UUID] = set()
    last: tuple[datetime, UUID] | None = None
    while True:
        query = select(OutboxEvent).where(
            OutboxEvent.event_type == "transaction.posted",
            OutboxEvent.id != target_event_id,
            OutboxEvent.created_at >= occurred - WINDOW,
            OutboxEvent.created_at < occurred,
        )
        if last is not None:
            query = query.where(
                or_(
                    OutboxEvent.created_at > last[0],
                    and_(OutboxEvent.created_at == last[0], OutboxEvent.id > last[1]),
                )
            )
        rows = session.scalars(
            query.order_by(OutboxEvent.created_at, OutboxEvent.id).limit(candidate_limit)
        ).all()
        if not rows:
            break
        candidate_count += len(rows)
        if candidate_count > 100_000:
            raise ValueError("history exceeds exact-view resource guard; completeness unknown")
        last = (rows[-1].created_at, rows[-1].id)
        transaction_ids = {row.aggregate_id for row in rows}
        event_ids = {row.id for row in rows}
        transactions = (
            {
                row.id: row
                for row in session.scalars(
                    select(Transaction).where(Transaction.id.in_(transaction_ids))
                )
            }
            if transaction_ids
            else {}
        )
        journals = (
            {
                row.transaction_id: row
                for row in session.scalars(
                    select(JournalEntry).where(
                        JournalEntry.transaction_id.in_(transaction_ids),
                        JournalEntry.entry_type == "standard",
                        JournalEntry.status == "posted",
                    )
                )
            }
            if transaction_ids
            else {}
        )
        observations = (
            {
                row.event_id: row
                for row in session.scalars(
                    select(NativeRiskObservation).where(
                        NativeRiskObservation.event_id.in_(event_ids),
                        NativeRiskObservation.revision == 1,
                        NativeRiskObservation.retrospective.is_(False),
                    )
                )
            }
            if event_ids
            else {}
        )
        for row in rows:
            try:
                event = _verified_records(
                    row, transactions.get(row.aggregate_id), journals.get(row.aggregate_id)
                )
            except ValueError:
                unverifiable += 1
                if row.payload.get("origin") == "demo_seed":
                    initialization_events += 1
                continue
            if event.transfer is None or event.transfer.currency != currency:
                continue
            old = seen.setdefault(event.event_id, event.fingerprint)
            if old != event.fingerprint:
                raise ValueError("conflicting historical event identity")
            if old == event.fingerprint and event.event_id in selected_ids:
                continue
            observation = observations.get(event.event_id)
            if observation is None or observation.available_at > cutoff:
                unavailable += 1
                continue
            selected_ids.add(event.event_id)
            transfer = event.transfer
            for account, role in (
                (transfer.source_account_id, "source"),
                (transfer.destination_account_id, "destination"),
            ):
                record = AmountRecord(
                    event.event_id,
                    account,
                    role,
                    transfer.currency,
                    event.occurred_at,
                    transfer.amount_minor,
                )
                if account == source and role == "source":
                    own.append(record)
                elif account != source and role == "source":
                    peer.append(record)
        if len(rows) < candidate_limit:
            break
    current = AmountRecord(
        target.event_id, source, "source", currency, occurred, target.transfer.amount_minor
    )
    return {
        "contract": "verified-original-observation-availability-v1",
        "status": (
            "partial_unverifiable_history"
            if unverifiable
            else "partial_unavailable_history"
            if unavailable
            else "unknown_history_completeness"
        ),
        "unavailable_committed_events": unavailable,
        "unverifiable_committed_events": unverifiable,
        "excluded_demo_opening_funding_events": initialization_events,
        "candidate_events": candidate_count,
        "statistics": snapshot(current, own, reference=peer),
        "processing_time_provenance": "incomplete; outbox arrival timestamp is not retained",
        "history_scope": "visible outbox only; archived and concurrent coverage unverified",
    }
