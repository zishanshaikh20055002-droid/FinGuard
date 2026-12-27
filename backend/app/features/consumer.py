"""At-least-once transaction event projection with Redis-before-PostgreSQL recovery."""

import hashlib
import logging
import socket
import time
from enum import Enum
from uuid import UUID, uuid4

from pydantic import ValidationError
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import InterfaceError, OperationalError
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.db.session import get_engine
from app.events.broker import envelope_from_outbox
from app.events.contracts import EventEnvelope, event_fingerprint
from app.features.projection_control import admit_writer, finish_writer, read_projection
from app.features.schemas import FeatureEvent
from app.features.service import feature_store
from app.models import EventInbox, FeatureEventQuarantine, OutboxEvent, Transaction
from app.native_intelligence.models import NativeArchivedReceipt

logger = logging.getLogger("finguard.features.consumer")
MAX_PROCESSING_ATTEMPTS = 5
RETRY_BASE_SECONDS = 0.25
MAX_EVENT_BYTES = 65536


class InvalidFeatureEvent(ValueError):
    """A specifically classified permanent input failure; the ID is untrusted."""

    def __init__(self, reason: str, event_id: UUID | None = None):
        super().__init__(reason)
        self.reason = reason
        self.reported_event_id = event_id


class FeatureDisposition(Enum):
    PROCESSED = "processed"
    DUPLICATE = "duplicate"
    IGNORED = "ignored"
    TERMINAL_REJECTED = "terminal_rejected"


class FeatureProcessingExhausted(RuntimeError):
    """Transient feature processing failed; Kafka offset remains uncommitted."""


def _is_transient_processing_error(error: Exception) -> bool:
    if isinstance(
        error, (OperationalError, InterfaceError, TimeoutError, ConnectionError, OSError)
    ):
        return True
    try:
        from redis import exceptions as redis_exceptions
    except ImportError:
        return False
    transient_redis_errors = (
        redis_exceptions.ConnectionError,
        redis_exceptions.TimeoutError,
        redis_exceptions.BusyLoadingError,
        redis_exceptions.TryAgainError,
    )
    current: BaseException | None = error
    while current is not None:
        if isinstance(current, transient_redis_errors):
            return True
        current = current.__cause__ or current.__context__
    return False


class FeatureProjectionConsumer:
    name = "fraud-features-v1"

    def __init__(self, store, *, coordinated=False):
        if coordinated:
            raise RuntimeError("coordinated_projection_unavailable")
        self.store = store
        self.coordinated = False

    def _admit_projection_writer(self, session_factory):
        # Commit admission before any external mutation. A crash leaves a durable
        # admitted record; it must never be cleared merely because time passed.
        with session_factory() as admission, admission.begin():
            state = read_projection(admission)
            if state.state != "ready" or not state.active_version:
                raise RuntimeError("coordinated_projection_unavailable")
            writer_id = admit_writer(admission, state.generation, "redis")
            return writer_id, state.active_version, state.generation

    def _finish_projection_writer(self, session_factory, writer_id, outcome):
        with session_factory() as admission, admission.begin():
            finish_writer(admission, writer_id, outcome=outcome)

    def process_message(self, session_factory, raw: bytes) -> bool:
        if not isinstance(raw, bytes):
            raise InvalidFeatureEvent("malformed_envelope")
        if len(raw) > MAX_EVENT_BYTES:
            raise InvalidFeatureEvent("oversized_envelope")
        try:
            event = EventEnvelope.model_validate_json(raw)
        except ValidationError as exc:
            raise InvalidFeatureEvent("malformed_envelope") from exc
        # Hold a shared lock on the committed source through the receipt commit.
        # This serializes source modification/deletion with verification while
        # leaving the financial posting path independent of feature processing.
        versions = []
        writer_id = None
        try:
            with session_factory() as session, session.begin():
                outbox = session.scalar(
                    select(OutboxEvent)
                    .where(OutboxEvent.id == event.event_id)
                    .with_for_update(read=True)
                )
                if outbox is None:
                    archived = session.get(NativeArchivedReceipt, event.event_id)
                    reason = (
                        "archived_canonical_source_unavailable"
                        if archived is not None
                        else "feature_event_outbox_missing"
                    )
                    raise InvalidFeatureEvent(reason, event.event_id)
                canonical = envelope_from_outbox(outbox, outbox.correlation_id or outbox.id)
                if event_fingerprint(event) != event_fingerprint(canonical):
                    raise InvalidFeatureEvent("feature_event_outbox_mismatch", event.event_id)
                if event.event_type != "transaction.posted":
                    return False
                if event.schema_version != 1 or event.aggregate_type != "transaction":
                    raise InvalidFeatureEvent("unsupported_feature_event_schema", event.event_id)
                try:
                    transaction_id = UUID(
                        str(event.payload.get("transaction_id", event.aggregate_id))
                    )
                except (TypeError, ValueError) as exc:
                    raise InvalidFeatureEvent("invalid_transaction_id", event.event_id) from exc
                if transaction_id != event.aggregate_id:
                    raise InvalidFeatureEvent("event_transaction_identity_mismatch", event.event_id)
                transaction = session.scalar(
                    select(Transaction).where(
                        Transaction.id == transaction_id,
                        Transaction.status == "posted",
                    )
                )
                if transaction is None:
                    raise InvalidFeatureEvent("posted_transaction_not_found", event.event_id)
                amount = event.payload.get("amount_minor")
                currency = event.payload.get("currency")
                if amount is not None and amount != transaction.amount_minor:
                    raise InvalidFeatureEvent("event_amount_mismatch", event.event_id)
                if currency is not None and currency != transaction.currency:
                    raise InvalidFeatureEvent("event_currency_mismatch", event.event_id)
                if event.payload.get("status", "posted") != "posted":
                    raise InvalidFeatureEvent("event_status_mismatch", event.event_id)
                for key, value in (
                    ("source_account_id", transaction.source_account_id),
                    ("destination_account_id", transaction.destination_account_id),
                ):
                    supplied = event.payload.get(key)
                    if supplied is not None:
                        try:
                            account_id = UUID(str(supplied))
                        except (TypeError, ValueError) as exc:
                            raise InvalidFeatureEvent("invalid_account_id", event.event_id) from exc
                        if account_id != value:
                            raise InvalidFeatureEvent("event_account_mismatch", event.event_id)
                feature_event = FeatureEvent(
                    event_id=event.event_id,
                    occurred_at=event.occurred_at,
                    source_account_id=transaction.source_account_id,
                    destination_account_id=transaction.destination_account_id,
                    amount_minor=transaction.amount_minor,
                    currency=transaction.currency,
                )
                fingerprint = event_fingerprint(event)
                if self.coordinated:
                    writer_id, version, generation = self._admit_projection_writer(session_factory)
                    versions = [version]
                    # Building namespaces require their own admitted writer protocol;
                    # fail closed until that integration exists.
                    if set(self.store.write_versions()) != {version}:
                        raise RuntimeError("coordinated_rebuild_unavailable")
                    self.store.apply_event_fenced(feature_event, fingerprint, version, generation)
                else:
                    versions = self.store.write_versions()
                    for version in versions:
                        self.store.apply_event(feature_event, fingerprint, version)
                inserted = session.scalar(
                    insert(EventInbox)
                    .values(
                        event_id=event.event_id,
                        consumer_name=self.name,
                        event_type=event.event_type,
                        schema_version=event.schema_version,
                        aggregate_id=event.aggregate_id,
                        processing_status="processed",
                        processed_at=func.now(),
                    )
                    .on_conflict_do_nothing(constraint="uq_event_inbox_consumer_event")
                    .returning(EventInbox.id)
                )
            if writer_id is not None:
                self._finish_projection_writer(session_factory, writer_id, "completed")
        except Exception:
            if writer_id is not None:
                try:
                    self._finish_projection_writer(session_factory, writer_id, "unknown")
                except Exception:
                    # An admitted record remains unresolved if outcome recording fails.
                    pass
            for version in [] if self.coordinated else versions:
                try:
                    self.store.record_error(version)
                except Exception:
                    pass
            raise
        return inserted is not None

    def handle_message(self, session_factory, raw: bytes) -> FeatureDisposition:
        try:
            processed = self.process_message(session_factory, raw)
        except InvalidFeatureEvent as error:
            # No payload is retained: a bounded-size digest and byte count only.
            # Null broker values use a domain-separated encoding to avoid collision
            # with a genuine empty byte string.
            digest = hashlib.sha256()
            if isinstance(raw, bytes):
                digest.update(b"bytes:")
                digest.update(raw)
                payload_size = len(raw)
            else:
                digest.update(b"null:")
                payload_size = 0
            with session_factory() as session, session.begin():
                stmt = insert(FeatureEventQuarantine).values(
                    id=uuid4(),
                    consumer_name=self.name,
                    reason=error.reason,
                    reported_event_id=error.reported_event_id,
                    payload_sha256=digest.hexdigest(),
                    payload_size=payload_size,
                    state="open",
                    observation_count=1,
                )
                session.execute(
                    stmt.on_conflict_do_update(
                        constraint="uq_feature_quarantine_content",
                        set_={
                            "observation_count": FeatureEventQuarantine.observation_count + 1,
                            "last_seen_at": func.clock_timestamp(),
                        },
                    )
                )
            # The transaction context has committed before this disposition.
            return FeatureDisposition.TERMINAL_REJECTED
        if processed:
            return FeatureDisposition.PROCESSED
        event = EventEnvelope.model_validate_json(raw)
        return (
            FeatureDisposition.DUPLICATE
            if event.event_type == "transaction.posted"
            else FeatureDisposition.IGNORED
        )


def consume_one(consumer_client, session_factory, consumer: FeatureProjectionConsumer) -> bool:
    message = consumer_client.poll(1.0)
    if message is None:
        return False
    if message.error():
        raise RuntimeError("Kafka feature consumer polling failed")
    for attempt in range(1, MAX_PROCESSING_ATTEMPTS + 1):
        try:
            consumer.handle_message(session_factory, message.value())
            consumer_client.commit(message=message, asynchronous=False)
            return True
        except Exception as error:
            if not _is_transient_processing_error(error):
                logger.error(
                    "feature_event_permanent_failure "
                    "event_partition=%s event_offset=%s error_type=%s",
                    message.partition(),
                    message.offset(),
                    type(error).__name__,
                )
                raise
            logger.warning(
                "feature_event_transient_failure "
                "attempt=%s max_attempts=%s partition=%s offset=%s error_type=%s",
                attempt,
                MAX_PROCESSING_ATTEMPTS,
                message.partition(),
                message.offset(),
                type(error).__name__,
            )
            if attempt == MAX_PROCESSING_ATTEMPTS:
                raise FeatureProcessingExhausted(
                    "feature event processing exhausted at "
                    f"partition={message.partition()} offset={message.offset()}; "
                    "offset not committed"
                ) from error
            time.sleep(min(2.0, RETRY_BASE_SECONDS * (2 ** (attempt - 1))))
    return False


def run() -> None:
    settings = get_settings()
    if settings.projection_authoritative_mode:
        raise RuntimeError("authoritative_projection_writer_unqualified")
    from confluent_kafka import Consumer

    if not settings.database_url or not settings.kafka_bootstrap_servers:
        raise RuntimeError("DATABASE_URL and FINGUARD_KAFKA_BOOTSTRAP_SERVERS are required")
    store = feature_store(settings, role="writer")
    if store is None:
        raise RuntimeError("FINGUARD_REDIS_URL is required for the feature consumer")
    store.ping()
    client = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "client.id": f"{settings.kafka_client_id}-features",
            "group.id": "finguard-fraud-features-v1",
            "security.protocol": settings.kafka_security_protocol,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
        }
    )
    client.subscribe([settings.kafka_topic])

    def session_factory():
        return Session(get_engine(settings.database_url), expire_on_commit=False)

    consumer = FeatureProjectionConsumer(store)
    logger.info("feature_consumer_started worker=%s", socket.gethostname())
    try:
        while True:
            consume_one(client, session_factory, consumer)
    finally:
        client.close()
        store.close()


if __name__ == "__main__":
    run()
