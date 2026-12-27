"""Account/currency materialized native state with a small event-time cursor.

The cursor still serializes ordered commits because the outbox has no global
watermark. Only the two touched directional histories are read and rewritten.
PostgreSQL receipts and observations remain the authoritative audit record.
"""

from __future__ import annotations

import time
from collections import deque
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import func, inspect, select, text

from app.events.contracts import EventEnvelope, event_fingerprint
from app.models import JournalEntry, Transaction
from app.native_intelligence.contracts import NativeEvent
from app.native_intelligence.engine import HistoryRow, NativeShadowEngine
from app.native_intelligence.models import (
    NativeAccountHistory,
    NativeArchivedReceipt,
    NativeProcessedEvent,
    NativeRiskObservation,
    NativeStreamCursor,
)
from app.native_intelligence.registry import WINDOWS
from app.native_intelligence.worker import (
    STREAM_IDENTITY,
    CommittedRecordUnavailable,
    _quarantine,
    _receipt,
)


def _archived_receipt(session, event_id: UUID) -> NativeArchivedReceipt | None:
    """Support pre-04P schemas used by accepted 04N tests without changing them."""
    if session.scalar(text("SELECT to_regclass('native_archive_receipts')")) is None:
        return None
    return session.get(NativeArchivedReceipt, event_id)


def _history(session, account_id: UUID, currency: str, direction: str) -> NativeAccountHistory:
    key = dict(account_id=account_id, currency=currency, direction=direction)
    row = session.scalar(select(NativeAccountHistory).filter_by(**key).with_for_update())
    if row is None:
        row = NativeAccountHistory(**key, rows=[], revision=0)
        session.add(row)
    return row


def _decode(rows: list[dict]) -> deque[HistoryRow]:
    return deque(
        HistoryRow(
            UUID(row["event_id"]),
            datetime.fromisoformat(row["occurred_at"]),
            UUID(row["counterparty"]),
            row["amount_minor"],
        )
        for row in rows
    )


def _encode(rows: deque[HistoryRow]) -> list[dict]:
    return [
        {
            "event_id": str(row.event_id),
            "occurred_at": row.occurred_at.isoformat(),
            "counterparty": str(row.counterparty),
            "amount_minor": row.amount_minor,
        }
        for row in rows
    ]


def process_message(
    session_factory,
    raw: bytes,
    *,
    arrived_at: datetime | None = None,
    fault: str | None = None,
    timings: dict | None = None,
) -> str:
    if fault == "before_validation":
        raise RuntimeError("injected before validation")
    event = EventEnvelope.model_validate_json(raw)
    fingerprint = event_fingerprint(event)
    now = arrived_at or datetime.now(UTC)
    if now.tzinfo is None:
        raise ValueError("arrival time needs timezone")
    start = time.perf_counter_ns()
    with session_factory() as session, session.begin():
        cursor_lock_start = time.perf_counter_ns()
        cursor = session.scalar(
            select(NativeStreamCursor).where(NativeStreamCursor.id == 1).with_for_update()
        )
        if timings is not None:
            timings["cursor_lock_ms"] = (time.perf_counter_ns() - cursor_lock_start) / 1e6
        if cursor is None:
            raise RuntimeError("native v2 migration missing")
        scoring_at = max(datetime.now(UTC), now)
        if not cursor.active:
            # Switching a populated 04L installation requires explicit rebuild.
            prior_count = session.scalar(select(func.count()).select_from(NativeProcessedEvent))
            if prior_count:
                raise RuntimeError(
                    "v2 state is not active; rebuild from verified outbox before switching"
                )
            cursor.active = True
        prior = session.get(NativeProcessedEvent, event.event_id)
        if prior is not None:
            if prior.fingerprint != fingerprint:
                _quarantine(session, event, fingerprint, "conflicting_duplicate")
                return "quarantined_conflict"
            return "duplicate"
        archived = _archived_receipt(session, event.event_id)
        if archived is not None:
            if archived.fingerprint != fingerprint:
                _quarantine(session, event, fingerprint, "conflicting_archived_duplicate")
                return "quarantined_conflict"
            return "duplicate"
        if event.event_type != "transaction.posted":
            _receipt(session, event, fingerprint, now, "ignored", "not_completed_transfer")
            return "ignored"
        transaction = session.get(Transaction, event.aggregate_id)
        journal = session.scalar(
            select(JournalEntry).where(
                JournalEntry.transaction_id == event.aggregate_id,
                JournalEntry.entry_type == "standard",
                JournalEntry.status == "posted",
            )
        )
        if transaction is None or journal is None:
            raise CommittedRecordUnavailable(
                "posted transaction or standard journal not yet visible"
            )
        if fault == "after_record_validation":
            raise RuntimeError("injected after committed-record validation")
        try:
            native = NativeEvent.from_verified_records(
                event, transaction, journal, available_at=scoring_at
            )
        except ValueError:
            _receipt(session, event, fingerprint, now, "quarantined", "committed_record_mismatch")
            _quarantine(session, event, fingerprint, "committed_record_mismatch")
            cursor.replay_required = True
            return "quarantined_mismatch"
        if cursor.last_occurred_at is not None and native.occurred_at <= cursor.last_occurred_at:
            _receipt(session, event, fingerprint, now, "quarantined", "late_or_equal_time")
            _quarantine(session, event, fingerprint, "late_or_equal_time")
            cursor.replay_required = True
            if inspect(session.get_bind()).has_table("native_reconciliation_requests"):
                from app.native_intelligence.reconciliation_04s_r2 import enqueue_late

                enqueue_late(session, event.event_id, native.occurred_at, now)
            if fault == "before_quarantine_commit":
                raise RuntimeError("injected before quarantine and request commit")
            return "quarantined_late"
        other_posted = session.scalar(
            select(NativeProcessedEvent.event_id)
            .where(
                NativeProcessedEvent.transaction_id == event.aggregate_id,
                NativeProcessedEvent.status == "processed",
            )
            .limit(1)
        )
        if other_posted is not None:
            _receipt(
                session, event, fingerprint, now, "quarantined", "conflicting_transaction_event"
            )
            _quarantine(session, event, fingerprint, "conflicting_transaction_event")
            cursor.replay_required = True
            return "quarantined_transaction"
        transfer = native.transfer
        assert transfer is not None
        keys = sorted(
            {
                (transfer.source_account_id, transfer.currency, "out"),
                (transfer.destination_account_id, transfer.currency, "in"),
            },
            key=lambda key: (key[0].int, key[1], key[2]),
        )
        account_lock_start = time.perf_counter_ns()
        histories = {key: _history(session, *key) for key in keys}
        account_lock_end = time.perf_counter_ns()
        if timings is not None:
            timings["account_rows_acquire_ms"] = (account_lock_end - account_lock_start) / 1e6
        if fault == "during_state_update":
            raise RuntimeError("injected during multi-account state update")
        engine = NativeShadowEngine(stream_identity=STREAM_IDENTITY)
        engine.last_occurred_at = cursor.last_occurred_at
        engine.last_available_at = cursor.last_available_at
        source_key = (transfer.source_account_id, transfer.currency)
        destination_key = (transfer.destination_account_id, transfer.currency)
        engine.outgoing[source_key] = _decode(histories[(*source_key, "out")].rows)
        engine.incoming[destination_key] = _decode(histories[(*destination_key, "in")].rows)
        calculated = time.perf_counter_ns()
        result = engine.process_group([native], observed_at=scoring_at)[0]
        if timings is not None:
            timings["state_decode_ms"] = (calculated - account_lock_end) / 1e6
            timings["pre_account_ms"] = (account_lock_start - start) / 1e6
            timings["state_load_ms"] = (calculated - start) / 1e6
            timings["feature_ms"] = (time.perf_counter_ns() - calculated) / 1e6
        if fault == "after_feature_calculation":
            raise RuntimeError("injected after feature calculation")
        write_start = time.perf_counter_ns()
        for key, mapping in (
            ((*source_key, "out"), engine.outgoing),
            ((*destination_key, "in"), engine.incoming),
        ):
            row = histories[key]
            row.rows = _encode(mapping.get(key[:2], deque()))
            row.revision += 1
        cursor.last_occurred_at = native.occurred_at
        cursor.last_available_at = native.available_at
        cursor.revision += 1
        if fault == "before_observation":
            raise RuntimeError("injected before observation")
        session.add(
            NativeRiskObservation(
                event_id=event.event_id,
                transaction_id=event.aggregate_id,
                revision=1,
                feature_contract_version=result.feature_contract_version,
                indicator_contract_version=result.indicator_contract_version,
                features=result.features,
                indicators=result.indicators,
                reasons=list(result.reasons),
                heuristic_score=result.heuristic_score,
                occurred_at=result.occurred_at,
                available_at=result.available_at,
                processed_at=datetime.now(UTC),
                lag_seconds=result.lag_seconds,
                state_freshness=result.state_freshness,
                completeness="provisional_no_watermark",
                retrospective=False,
            )
        )
        _receipt(session, event, fingerprint, now, "processed")
        if fault == "before_commit":
            raise RuntimeError("injected before durable commit")
        if timings is not None:
            timings["write_prepare_ms"] = (time.perf_counter_ns() - write_start) / 1e6
            flush_start = time.perf_counter_ns()
            session.flush()
            timings["flush_ms"] = (time.perf_counter_ns() - flush_start) / 1e6
            commit_start = time.perf_counter_ns()
    if timings is not None:
        timings["commit_ms"] = (time.perf_counter_ns() - commit_start) / 1e6
        timings["transaction_ms"] = (time.perf_counter_ns() - start) / 1e6
    if fault == "after_commit":
        raise RuntimeError("injected after durable commit before acknowledgement")
    return "processed"


def quarantine_unavailable(
    session_factory, raw: bytes, *, arrived_at: datetime | None = None
) -> str:
    event = EventEnvelope.model_validate_json(raw)
    now = arrived_at or datetime.now(UTC)
    with session_factory() as session, session.begin():
        cursor = session.scalar(
            select(NativeStreamCursor).where(NativeStreamCursor.id == 1).with_for_update()
        )
        prior = session.get(NativeProcessedEvent, event.event_id)
        if prior is not None:
            return "duplicate"
        if _archived_receipt(session, event.event_id) is not None:
            return "duplicate"
        _receipt(
            session,
            event,
            event_fingerprint(event),
            now,
            "quarantined",
            "committed_record_unavailable",
        )
        _quarantine(session, event, event_fingerprint(event), "committed_record_unavailable")
        cursor.replay_required = True
    return "quarantined_unavailable"


def prune_history(session_factory, *, batch_size: int = 100, offset: int = 0) -> int:
    """Bound active histories; never prune receipts, observations or investigations."""
    if not 1 <= batch_size <= 1000:
        raise ValueError("batch_size must be 1..1000")
    if offset < 0:
        raise ValueError("offset must be nonnegative")
    with session_factory() as session, session.begin():
        cursor = session.scalar(
            select(NativeStreamCursor).where(NativeStreamCursor.id == 1).with_for_update()
        )
        if cursor.last_occurred_at is None:
            return 0
        cutoff = cursor.last_occurred_at - WINDOWS["30d"]
        rows = session.scalars(
            select(NativeAccountHistory)
            .order_by(
                NativeAccountHistory.account_id,
                NativeAccountHistory.currency,
                NativeAccountHistory.direction,
            )
            .offset(offset)
            .limit(batch_size)
            .with_for_update()
        ).all()
        changed = 0
        for row in rows:
            kept = [
                item for item in row.rows if datetime.fromisoformat(item["occurred_at"]) >= cutoff
            ]
            if len(kept) != len(row.rows):
                row.rows = kept
                row.revision += 1
                changed += 1
        return changed
