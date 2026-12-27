"""At-least-once Kafka shadow consumer with PostgreSQL-atomic state and receipts."""

from __future__ import annotations

import argparse
import logging
import os
import re
import time
from datetime import UTC, datetime

from sqlalchemy import create_engine, event, inspect, select, text, tuple_
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.db.session import get_engine
from app.events.broker import envelope_from_outbox
from app.events.contracts import EventEnvelope, event_fingerprint, serialize_event
from app.models import JournalEntry, OutboxEvent, Transaction
from app.native_intelligence.contracts import InvestigationFeedback, NativeEvent
from app.native_intelligence.engine import NativeShadowEngine
from app.native_intelligence.models import (
    NativeInvestigationFeedback,
    NativeOutboxScanCheckpoint,
    NativeProcessedEvent,
    NativeQuarantine,
    NativeRiskObservation,
    NativeState,
    NativeStreamCursor,
)

logger = logging.getLogger("finguard.native_intelligence.worker")
CONSUMER_GROUP = "finguard-native-intelligence-v1"
STREAM_IDENTITY = "finguard-committed-outbox-v1"


class CommittedRecordUnavailable(RuntimeError):
    """Retry before quarantine; never score an unverified transfer."""


def _state(session: Session) -> NativeState:
    state = session.scalar(select(NativeState).where(NativeState.id == 1).with_for_update())
    if state is None:
        raise RuntimeError("native intelligence state is missing; apply migration or recover state")
    return state


def _receipt(
    session: Session,
    event: EventEnvelope,
    fingerprint: str,
    now: datetime,
    status: str,
    reason: str | None = None,
) -> None:
    session.add(
        NativeProcessedEvent(
            event_id=event.event_id,
            transaction_id=event.aggregate_id,
            fingerprint=fingerprint,
            status=status,
            reason=reason,
            occurred_at=event.occurred_at,
            arrived_at=now,
            processed_at=datetime.now(UTC),
        )
    )


def _quarantine(session: Session, event: EventEnvelope, fingerprint: str, reason: str) -> None:
    session.add(NativeQuarantine(event_id=event.event_id, fingerprint=fingerprint, reason=reason))


def process_message(
    session_factory, raw: bytes, *, arrived_at: datetime | None = None, fault: str | None = None
) -> str:
    """Commit state, receipt and observation in one DB transaction; caller acknowledges later."""
    if fault == "before_validation":
        raise RuntimeError("injected before validation")
    event = EventEnvelope.model_validate_json(raw)
    fingerprint = event_fingerprint(event)
    now = arrived_at or datetime.now(UTC)
    if now.tzinfo is None:
        raise ValueError("arrival time needs timezone")
    with session_factory() as session, session.begin():
        state = _state(session)
        prior = session.get(NativeProcessedEvent, event.event_id)
        if prior is not None:
            if prior.fingerprint != fingerprint:
                _quarantine(session, event, fingerprint, "conflicting_duplicate")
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
                event, transaction, journal, available_at=now
            )
        except ValueError:
            _receipt(session, event, fingerprint, now, "quarantined", "committed_record_mismatch")
            _quarantine(session, event, fingerprint, "committed_record_mismatch")
            state.replay_required = True
            return "quarantined_mismatch"
        engine = NativeShadowEngine.from_snapshot(state.snapshot, stream_identity=STREAM_IDENTITY)
        if engine.last_occurred_at is not None and native.occurred_at <= engine.last_occurred_at:
            _receipt(session, event, fingerprint, now, "quarantined", "late_or_equal_time")
            _quarantine(session, event, fingerprint, "late_or_equal_time")
            state.replay_required = True
            return "quarantined_late"
        observation = engine.process_group([native], observed_at=now)
        pending = session.scalar(
            select(NativeInvestigationFeedback)
            .where(
                NativeInvestigationFeedback.transaction_id == event.aggregate_id,
                NativeInvestigationFeedback.available_at <= now,
            )
            .order_by(NativeInvestigationFeedback.revision.desc())
            .limit(1)
        )
        if pending is not None:
            engine.ingest_feedback(
                InvestigationFeedback(
                    pending.id,
                    pending.transaction_id,
                    pending.status,
                    pending.available_at,
                    pending.revision,
                    "trusted_investigation",
                ),
                observed_at=now,
            )
        if fault == "after_feature_calculation":
            raise RuntimeError("injected after feature calculation")
        result = observation[0]
        processed_at = datetime.now(UTC)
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
                processed_at=processed_at,
                lag_seconds=result.lag_seconds,
                state_freshness=result.state_freshness,
                completeness="provisional_no_watermark",
                retrospective=False,
            )
        )
        state.snapshot = engine.snapshot(compact=True)
        state.revision += 1
        _receipt(session, event, fingerprint, now, "processed")
        if fault == "before_commit":
            raise RuntimeError("injected before durable commit")
    if fault == "after_commit":
        raise RuntimeError("injected after durable commit before acknowledgement")
    return "processed"


def quarantine_unavailable(
    session_factory, raw: bytes, *, arrived_at: datetime | None = None
) -> str:
    """Bound retry backlog; an operator must replay after missing records are repaired."""
    event = EventEnvelope.model_validate_json(raw)
    fingerprint = event_fingerprint(event)
    now = arrived_at or datetime.now(UTC)
    with session_factory() as session, session.begin():
        state = _state(session)
        prior = session.get(NativeProcessedEvent, event.event_id)
        if prior is not None:
            return "duplicate"
        _receipt(session, event, fingerprint, now, "quarantined", "committed_record_unavailable")
        _quarantine(session, event, fingerprint, "committed_record_unavailable")
        state.replay_required = True
    return "quarantined_unavailable"


def consume_one(
    client, session_factory, *, max_record_attempts: int = 3, fault: str | None = None
) -> str | None:
    message = client.poll(1.0)
    if message is None:
        return None
    if message.error():
        raise RuntimeError("Kafka native consumer poll failed")
    for attempt in range(max_record_attempts):
        try:
            status = process_message(session_factory, message.value(), fault=fault)
            break
        except CommittedRecordUnavailable:
            if attempt + 1 == max_record_attempts:
                status = quarantine_unavailable(session_factory, message.value())
                break
            time.sleep(min(0.5, 0.05 * 2**attempt))
    client.commit(message=message, asynchronous=False)
    return status


def poll_outbox_once(
    session_factory, *, limit: int = 50, state_backend: str = "legacy"
) -> dict[str, int]:
    """Asynchronous committed-outbox fallback; account scans have separate progress."""
    if not 1 <= limit <= 500:
        raise ValueError("outbox limit must be 1..500")
    if state_backend not in ("legacy", "account"):
        raise ValueError("unknown native state backend")
    if state_backend == "account":
        return _poll_account_outbox_once(session_factory, limit)
    with session_factory() as session:
        rows = session.scalars(
            select(OutboxEvent)
            .outerjoin(
                NativeProcessedEvent,
                NativeProcessedEvent.event_id == OutboxEvent.id,
            )
            .where(
                NativeProcessedEvent.event_id.is_(None),
                OutboxEvent.event_type.in_(
                    (
                        "transaction.posted",
                        "transaction.failed",
                        "transaction.blocked",
                        "transaction.reversed",
                    )
                ),
            )
            .order_by(OutboxEvent.created_at, OutboxEvent.id)
            .limit(limit)
        ).all()
        payloads = [
            serialize_event(envelope_from_outbox(row, row.correlation_id or row.id)) for row in rows
        ]
    counts: dict[str, int] = {}
    processor, quarantine = process_message, quarantine_unavailable
    for raw in payloads:
        try:
            status = processor(session_factory, raw)
        except CommittedRecordUnavailable:
            status = quarantine(session_factory, raw)
        counts[status] = counts.get(status, 0) + 1
    return counts


def _poll_account_outbox_once(session_factory, limit: int) -> dict[str, int]:
    """Advance a keyset scan only after existing per-event operations commit."""
    from app.native_intelligence.worker_v2 import process_message as processor
    from app.native_intelligence.worker_v2 import quarantine_unavailable as quarantine

    event_types = (
        "transaction.posted",
        "transaction.failed",
        "transaction.blocked",
        "transaction.reversed",
    )
    with session_factory() as session, session.begin():
        if session.connection().get_isolation_level().upper() != "READ COMMITTED":
            raise RuntimeError("outbox keyset scan requires PostgreSQL READ COMMITTED")
        session.execute(text("SET LOCAL lock_timeout = '5000ms'"))
        session.execute(text("SET LOCAL statement_timeout = '15000ms'"))
        session.execute(text("SET LOCAL idle_in_transaction_session_timeout = '30000ms'"))
        scan = session.scalar(
            select(NativeOutboxScanCheckpoint)
            .where(NativeOutboxScanCheckpoint.id == 1)
            .with_for_update()
        )
        if scan is None:
            raise RuntimeError("account-state outbox scan migration missing")

        def visible_high():
            return session.execute(
                select(OutboxEvent.created_at, OutboxEvent.id)
                .where(OutboxEvent.event_type.in_(event_types))
                .order_by(OutboxEvent.created_at.desc(), OutboxEvent.id.desc())
                .limit(1)
            ).first()

        if scan.high_created_at is None:
            high = visible_high()
            if high is None:
                return {}
            scan.high_created_at, scan.high_event_id = high
        key = tuple_(OutboxEvent.created_at, OutboxEvent.id)
        statement = (
            select(OutboxEvent)
            .outerjoin(NativeProcessedEvent, NativeProcessedEvent.event_id == OutboxEvent.id)
            .where(
                NativeProcessedEvent.event_id.is_(None),
                OutboxEvent.event_type.in_(event_types),
                key <= (scan.high_created_at, scan.high_event_id),
            )
        )
        if scan.last_created_at is not None:
            statement = statement.where(key > (scan.last_created_at, scan.last_event_id))
        rows = session.scalars(
            statement.order_by(OutboxEvent.created_at, OutboxEvent.id).limit(limit)
        ).all()
        if not rows:
            high = visible_high()
            # An already-idle scan needs no WAL-producing checkpoint rewrite.
            # Keep querying from the beginning: a newly eligible older key is
            # then still visible without treating the high key as completion.
            if scan.last_created_at is None and (
                (high is None and scan.high_created_at is None)
                or (high is not None and (scan.high_created_at, scan.high_event_id) == tuple(high))
            ):
                return {}
            scan.generation += 1
            scan.last_created_at = scan.last_event_id = None
            scan.high_created_at, scan.high_event_id = high if high is not None else (None, None)
            return {}

        counts: dict[str, int] = {}
        for row in rows:
            raw = serialize_event(envelope_from_outbox(row, row.correlation_id or row.id))
            try:
                status = processor(session_factory, raw)
            except CommittedRecordUnavailable:
                status = quarantine(session_factory, raw)
            counts[status] = counts.get(status, 0) + 1
        # A scan position is not a receipt: all event outcomes committed separately first.
        scan.last_created_at, scan.last_event_id = rows[-1].created_at, rows[-1].id
        return counts


def run_outbox(*, state_backend: str = "legacy") -> None:
    settings = get_settings()
    if not settings.database_url:
        raise RuntimeError("DATABASE_URL is required")
    test_schema = None
    if os.getenv("FG_TEST_WORKER_ATTEST") == "1":
        from app.native_intelligence.disposable_guard import validate_test_url

        parsed = make_url(settings.database_url)
        validate_test_url(
            parsed.set(query={}).render_as_string(hide_password=False), require_schema=False
        )
        options = parsed.query.get("options")
        if set(parsed.query) != {"options"} or not isinstance(options, str):
            raise RuntimeError("verified worker test schema required")
        match = re.fullmatch(r"-csearch_path=(finguard_04n_test_[0-9a-f]{10,32})", options)
        if not match:
            raise RuntimeError("verified worker test schema required")
        test_schema = match.group(1)
    worker_engine = create_engine(
        settings.database_url,
        pool_pre_ping=True,
        hide_parameters=True,
        connect_args={"connect_timeout": 3},
        pool_size=2,
        max_overflow=0,
        pool_timeout=3,
    )
    if test_schema is not None:
        from app.native_intelligence.disposable_guard import verify_test_connection

        @event.listens_for(worker_engine, "engine_connect")
        def attest_test_connection(connection):
            verify_test_connection(connection)
            if connection.scalar(text("select current_schema()")) != test_schema:
                raise RuntimeError("worker test schema mismatch")
            owner = connection.scalar(
                text("select pg_get_userbyid(nspowner) from pg_namespace where nspname=:name"),
                {"name": test_schema},
            )
            if (
                owner != "fg_test_owner"
                or connection.scalar(
                    text("select rolsuper from pg_roles where rolname=current_user")
                )
                is not False
            ):
                raise RuntimeError("worker test owner mismatch")
            connection.commit()

    def session_factory():
        return Session(worker_engine, expire_on_commit=False)

    with session_factory() as session:
        has_v2 = inspect(session.get_bind()).has_table(NativeStreamCursor.__tablename__)
        if state_backend == "account" and not has_v2:
            raise RuntimeError("account state migration missing")
        if state_backend == "legacy" and has_v2:
            cursor = session.get(NativeStreamCursor, 1)
            if cursor is not None and cursor.active:
                raise RuntimeError("account state is active; legacy worker must not run")
    heartbeat = None
    if state_backend == "account" and os.getenv("FG_LOCAL_WORKER_HEARTBEAT") == "1":
        try:
            from app.observability.worker_heartbeat import Publisher, local_path

            heartbeat = Publisher(local_path())
        except Exception:
            logger.warning("native_worker_heartbeat_unavailable")
    metric_start = time.monotonic()
    metric_counts: dict[str, int] = {}
    try:
        while True:
            counts = poll_outbox_once(
                session_factory, limit=settings.outbox_batch_size, state_backend=state_backend
            )
            if heartbeat is not None:
                try:
                    heartbeat.emit(completed_poll=True, processed=counts.get("processed", 0))
                except Exception:
                    logger.warning("native_worker_heartbeat_unavailable")
                    heartbeat = None
            for status, count in counts.items():
                metric_counts[status] = metric_counts.get(status, 0) + count
            elapsed = time.monotonic() - metric_start
            if elapsed >= 10:
                logger.info(
                    "native_worker backend=%s throughput_rows_s=%.3f counts=%s",
                    state_backend,
                    metric_counts.get("processed", 0) / elapsed,
                    metric_counts,
                )
                metric_start, metric_counts = time.monotonic(), {}
            if not counts or (
                state_backend == "account"
                and set(counts).issubset({"duplicate", "quarantined_conflict"})
            ):
                time.sleep(settings.outbox_poll_seconds)
    finally:
        try:
            if heartbeat is not None:
                try:
                    heartbeat.close()
                except Exception:
                    logger.warning("native_worker_heartbeat_unavailable")
        finally:
            worker_engine.dispose()


def run() -> None:
    from confluent_kafka import Consumer

    settings = get_settings()
    if not settings.database_url or not settings.kafka_bootstrap_servers:
        raise RuntimeError("DATABASE_URL and FINGUARD_KAFKA_BOOTSTRAP_SERVERS are required")
    client = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "client.id": f"{settings.kafka_client_id}-native",
            "group.id": CONSUMER_GROUP,
            "security.protocol": settings.kafka_security_protocol,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
        }
    )
    client.subscribe([settings.kafka_topic])

    def session_factory():
        return Session(get_engine(settings.database_url), expire_on_commit=False)

    try:
        while True:
            consume_one(client, session_factory)
    finally:
        client.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser()
    parser.add_argument("--transport", choices=("kafka", "outbox"), default="kafka")
    parser.add_argument("--state-backend", choices=("legacy", "account"), default="legacy")
    args = parser.parse_args()
    if args.transport == "kafka" and args.state_backend != "legacy":
        parser.error("account state is qualified with committed outbox only")
    run_outbox(state_backend=args.state_backend) if args.transport == "outbox" else run()
