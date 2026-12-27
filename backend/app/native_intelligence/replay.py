"""Bounded operator replay of quarantined/processed committed outbox history."""

from __future__ import annotations

import argparse
from collections.abc import Callable
from datetime import UTC, datetime

from sqlalchemy import delete, func, inspect, select
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.db.session import get_engine
from app.events.broker import envelope_from_outbox
from app.events.contracts import event_fingerprint
from app.models import JournalEntry, OutboxEvent, Transaction
from app.native_intelligence.contracts import InvestigationFeedback, NativeEvent
from app.native_intelligence.engine import NativeShadowEngine
from app.native_intelligence.models import (
    NativeAccountHistory,
    NativeArchivedReceipt,
    NativeInvestigationFeedback,
    NativeProcessedEvent,
    NativeReconciliationRequest,
    NativeRiskObservation,
    NativeStreamCursor,
)
from app.native_intelligence.worker import STREAM_IDENTITY, _state


def rebuild(
    session_factory,
    *,
    max_events: int = 1_000,
    boundary_hook: Callable[[], None] | None = None,
    fault: str | None = None,
    claim_generation: int | None = None,
    claim_owner: str | None = None,
) -> dict:
    """Original observations stay immutable; replay writes retrospective revisions.

    Full replay is a bounded maintenance operation under the state row lock. It
    fails without changes if history is incomplete or the configured bound is hit.
    """
    if max_events < 1:
        raise ValueError("max_events must be positive")
    with session_factory() as session, session.begin():
        if session.connection().get_isolation_level().upper() != "READ COMMITTED":
            raise RuntimeError("native replay requires PostgreSQL READ COMMITTED isolation")
        session.connection().exec_driver_sql("SET LOCAL statement_timeout = '15000ms'")
        has_cursor = inspect(session.connection()).has_table(NativeStreamCursor.__tablename__)
        cursor = (
            session.scalar(
                select(NativeStreamCursor).where(NativeStreamCursor.id == 1).with_for_update()
            )
            if has_cursor
            else None
        )
        if cursor is not None and cursor.active and max_events > 1000:
            raise ValueError("account-state replay limit is 1000")
        request = None
        if (
            claim_generation is None
            and cursor is not None
            and cursor.active
            and inspect(session.connection()).has_table(NativeReconciliationRequest.__tablename__)
        ):
            outstanding = session.get(NativeReconciliationRequest, 1)
            if outstanding is not None and outstanding.status != "completed":
                raise RuntimeError("unavailable for unfenced replay")
        if claim_generation is not None:
            if cursor is None or not cursor.active:
                raise RuntimeError("account-state cursor required for claimed replay")
            request = session.get(NativeReconciliationRequest, 1)
            if (
                request is None
                or request.status != "running"
                or request.generation != claim_generation
                or request.claimed_by != claim_owner
            ):
                raise RuntimeError("stale reconciliation claim")
            request.boundary_cursor_revision = cursor.revision
        if fault == "after_cursor_lock":
            raise RuntimeError("injected after cursor lock")
        if boundary_hook is not None:
            boundary_hook()
        state = _state(session)
        receipts = session.scalars(
            select(NativeProcessedEvent)
            .join(
                OutboxEvent,
                OutboxEvent.id == NativeProcessedEvent.event_id,
            )
            .where(
                NativeProcessedEvent.status.in_(("processed", "quarantined")),
                OutboxEvent.event_type == "transaction.posted",
            )
            .order_by(NativeProcessedEvent.occurred_at, NativeProcessedEvent.event_id)
            .limit(max_events + 1)
        ).all()
        if inspect(session.connection()).has_table(NativeArchivedReceipt.__tablename__):
            archived = session.scalars(
                select(NativeArchivedReceipt)
                .join(
                    OutboxEvent,
                    OutboxEvent.id == NativeArchivedReceipt.event_id,
                )
                .where(
                    NativeArchivedReceipt.status.in_(("processed", "quarantined")),
                    OutboxEvent.event_type == "transaction.posted",
                )
                .order_by(NativeArchivedReceipt.occurred_at, NativeArchivedReceipt.event_id)
                .limit(max_events + 1)
            ).all()
            active_ids = {item.event_id for item in receipts}
            receipts.extend(item for item in archived if item.event_id not in active_ids)
            receipts.sort(key=lambda item: (item.occurred_at, item.event_id))
        if len(receipts) > max_events:
            raise ValueError("replay bound exceeded; increase only after capacity review")
        if request is not None and not set(request.trigger_event_ids).issubset(
            {str(item.event_id) for item in receipts if item.status == "quarantined"}
        ):
            raise ValueError("recovery trigger not in quarantined replay source")
        engine = NativeShadowEngine(stream_identity=STREAM_IDENTITY)
        now = datetime.now(UTC)
        proposed = []
        group = []

        def flush() -> None:
            if not group:
                return
            results = engine.process_group([pair[1] for pair in group], observed_at=now)
            proposed.extend(zip((pair[0] for pair in group), results, strict=True))
            group.clear()

        for receipt in receipts:
            outbox = session.get(OutboxEvent, receipt.event_id)
            transaction = session.get(Transaction, receipt.transaction_id)
            journal = session.scalar(
                select(JournalEntry).where(
                    JournalEntry.transaction_id == receipt.transaction_id,
                    JournalEntry.entry_type == "standard",
                    JournalEntry.status == "posted",
                )
            )
            if outbox is None or transaction is None or journal is None:
                raise ValueError("replay source or committed record unavailable")
            envelope = envelope_from_outbox(outbox, outbox.correlation_id or outbox.id)
            if event_fingerprint(envelope) != receipt.fingerprint:
                raise ValueError("replay source fingerprint differs")
            native = NativeEvent.from_verified_records(
                envelope, transaction, journal, available_at=now
            )
            if group and group[0][1].occurred_at != native.occurred_at:
                flush()
            group.append((receipt, native))
        flush()
        # Reapply only feedback actually available by maintenance time; original
        # scoring observations remain unchanged and explicitly separate.
        feedback = session.scalars(
            select(NativeInvestigationFeedback)
            .where(
                NativeInvestigationFeedback.available_at <= now,
            )
            .order_by(
                NativeInvestigationFeedback.transaction_id, NativeInvestigationFeedback.revision
            )
        ).all()
        for item in feedback:
            if item.transaction_id in engine.transaction_events:
                engine.ingest_feedback(
                    InvestigationFeedback(
                        item.id,
                        item.transaction_id,
                        item.status,
                        item.available_at,
                        item.revision,
                        "trusted_investigation",
                    ),
                    observed_at=now,
                )
        for receipt, result in proposed:
            prior = (
                session.scalar(
                    select(func.max(NativeRiskObservation.revision)).where(
                        NativeRiskObservation.event_id == receipt.event_id
                    )
                )
                or 0
            )
            session.add(
                NativeRiskObservation(
                    event_id=receipt.event_id,
                    transaction_id=receipt.transaction_id,
                    revision=prior + 1,
                    feature_contract_version=result.feature_contract_version,
                    indicator_contract_version=result.indicator_contract_version,
                    features=result.features,
                    indicators=result.indicators,
                    reasons=list(result.reasons),
                    heuristic_score=result.heuristic_score,
                    occurred_at=result.occurred_at,
                    available_at=result.available_at,
                    processed_at=now,
                    lag_seconds=result.lag_seconds,
                    state_freshness="retrospective_replay",
                    completeness="retrospective_corrected",
                    retrospective=True,
                )
            )
            if isinstance(receipt, NativeProcessedEvent):
                receipt.status = "processed"
                receipt.reason = "retrospective_replay"
        state.snapshot = engine.snapshot(compact=True)
        state.revision += 1
        unresolved = (
            session.scalar(
                select(func.count())
                .select_from(NativeProcessedEvent)
                .outerjoin(
                    OutboxEvent,
                    OutboxEvent.id == NativeProcessedEvent.event_id,
                )
                .where(NativeProcessedEvent.status == "quarantined", OutboxEvent.id.is_(None))
            )
            or 0
        )
        state.replay_required = bool(unresolved)
        if fault == "before_corrected_commit":
            raise RuntimeError("injected before corrected-state commit")
        if has_cursor:
            if cursor is not None and cursor.active:
                from app.native_intelligence.worker_v2 import _encode

                session.execute(delete(NativeAccountHistory))
                for direction, mapping in (("out", engine.outgoing), ("in", engine.incoming)):
                    for (account_id, currency), rows in mapping.items():
                        session.add(
                            NativeAccountHistory(
                                account_id=account_id,
                                currency=currency,
                                direction=direction,
                                rows=_encode(rows),
                                revision=1,
                            )
                        )
                cursor.last_occurred_at = engine.last_occurred_at
                cursor.last_available_at = engine.last_available_at
                cursor.revision += 1
                cursor.replay_required = bool(unresolved)
        if request is not None:
            request.status = "completed" if not unresolved else "operator_required"
            request.completed_at = now if not unresolved else None
            request.reconstructed_events = len(proposed)
            request.claim_expires_at = None
            request.last_error = None if not unresolved else "unresolved quarantine source"
        return {
            "events": len(proposed),
            "retrospective_revisions": len(proposed),
            "unresolved_quarantine_without_outbox": unresolved,
            "at": now.isoformat(),
            "state_revision": state.revision,
        }


if __name__ == "__main__":
    import os

    from app.native_intelligence.reconciliation_04s_r2 import require_local_test_url

    if os.environ.get("FG_ENABLE_NATIVE_RECONCILIATION") != "local_engineering":
        raise RuntimeError("local engineering reconciliation opt-in required")
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-events", type=int, default=1_000)
    args = parser.parse_args()
    settings = get_settings()
    if not settings.database_url:
        raise RuntimeError("DATABASE_URL is required")

    require_local_test_url(settings.database_url)

    def factory():
        return Session(get_engine(settings.database_url), expire_on_commit=False)

    from app.native_intelligence.reconciliation_04s_r2 import run_once

    with factory() as db:
        current = (
            db.get(NativeStreamCursor, 1)
            if inspect(db.connection()).has_table(NativeStreamCursor.__tablename__)
            else None
        )
        managed = (
            current is not None
            and current.active
            and inspect(db.connection()).has_table(NativeReconciliationRequest.__tablename__)
        )
    print(
        run_once(factory, max_events=args.max_events)
        if managed
        else rebuild(factory, max_events=args.max_events)
    )
