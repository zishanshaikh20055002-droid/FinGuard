"""Durable shadow state, event receipts, observations and investigations."""

from __future__ import annotations

from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    UniqueConstraint,
    Uuid,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class NativeState(Base):
    __tablename__ = "native_intelligence_state"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    snapshot: Mapped[dict] = mapped_column(JSONB, nullable=False)
    revision: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    replay_required: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False
    )


class NativeStreamCursor(Base):
    """Small serialization barrier for unwatermarked global event-time ordering."""

    __tablename__ = "native_intelligence_cursor_v2"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    last_occurred_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_available_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    revision: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    replay_required: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False
    )


class NativeOutboxScanCheckpoint(Base):
    """Account-worker scan position; never an event or intelligence completion record."""

    __tablename__ = "native_outbox_scan_checkpoint"
    __table_args__ = (
        CheckConstraint("id = 1", name="native_scan_singleton"),
        CheckConstraint("generation >= 0", name="native_scan_generation_nonnegative"),
        CheckConstraint(
            "(high_created_at IS NULL) = (high_event_id IS NULL)",
            name="native_scan_high_pair",
        ),
        CheckConstraint(
            "(last_created_at IS NULL) = (last_event_id IS NULL)",
            name="native_scan_last_pair",
        ),
        CheckConstraint(
            "last_created_at IS NULL OR "
            "(high_created_at IS NOT NULL AND "
            "(last_created_at, last_event_id) <= (high_created_at, high_event_id))",
            name="native_scan_last_within_high",
        ),
    )
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    generation: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    high_created_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    high_event_id: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True))
    last_created_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_event_id: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True))
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False
    )


class NativeReconciliationRequest(Base):
    """One coalesced, fenced account-state reconstruction request."""

    __tablename__ = "native_reconciliation_requests"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    status: Mapped[str] = mapped_column(String(24), nullable=False)
    generation: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    trigger_event_ids: Mapped[list] = mapped_column(JSONB, nullable=False)
    earliest_occurred_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    requested_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    claimed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    claim_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    claimed_by: Mapped[str | None] = mapped_column(String(100))
    next_retry_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    boundary_cursor_revision: Mapped[int | None] = mapped_column(BigInteger)
    reconstructed_events: Mapped[int | None] = mapped_column(Integer)
    last_error: Mapped[str | None] = mapped_column(String(200))


class NativeAccountHistory(Base):
    """Direction-specific exact rolling history; receipt table owns deduplication."""

    __tablename__ = "native_account_history_v2"
    __table_args__ = (Index("ix_native_history_account_currency", "account_id", "currency"),)
    account_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    currency: Mapped[str] = mapped_column(String(3), primary_key=True)
    direction: Mapped[str] = mapped_column(String(3), primary_key=True)
    rows: Mapped[list] = mapped_column(JSONB, nullable=False)
    revision: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False
    )


class NativeProcessedEvent(Base):
    __tablename__ = "native_intelligence_events"
    __table_args__ = (
        CheckConstraint(
            "status IN ('processed','quarantined','ignored')", name="native_event_status"
        ),
        Index("ix_native_event_status_time", "status", "occurred_at"),
        Index("ix_native_event_transaction", "transaction_id"),
    )
    event_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    transaction_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    reason: Mapped[str | None] = mapped_column(String(100))
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    arrived_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    processed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )


class NativeArchivedReceipt(Base):
    """Archived event identity; source receipts remain authoritative until cleanup qualifies."""

    __tablename__ = "native_archive_receipts"
    __table_args__ = (Index("ix_native_archive_receipt_occurred", "occurred_at"),)
    event_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    transaction_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    payload: Mapped[dict] = mapped_column(JSONB, nullable=False)


class NativeArchiveRecord(Base):
    """Exact JSONB audit copy keyed by cohort event, record kind and source ID."""

    __tablename__ = "native_archive_records"
    __table_args__ = (Index("ix_native_archive_record_kind", "kind", "record_id"),)
    event_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    kind: Mapped[str] = mapped_column(String(32), primary_key=True)
    record_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    payload: Mapped[dict] = mapped_column(JSONB, nullable=False)


class NativeArchiveManifest(Base):
    __tablename__ = "native_archive_manifests"
    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    cutoff_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    event_ids: Mapped[list] = mapped_column(JSONB, nullable=False)
    counts: Mapped[dict] = mapped_column(JSONB, nullable=False)
    sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )


class NativeRiskObservation(Base):
    __tablename__ = "native_risk_observations"
    __table_args__ = (
        UniqueConstraint("event_id", "revision", name="uq_native_observation_event_revision"),
        Index("ix_native_observation_transaction", "transaction_id", "revision"),
        Index("ix_native_observation_recent", "processed_at", "id"),
    )
    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    event_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    transaction_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    revision: Mapped[int] = mapped_column(Integer, nullable=False)
    feature_contract_version: Mapped[str] = mapped_column(String(80), nullable=False)
    indicator_contract_version: Mapped[str] = mapped_column(String(80), nullable=False)
    features: Mapped[dict] = mapped_column(JSONB, nullable=False)
    indicators: Mapped[dict] = mapped_column(JSONB, nullable=False)
    reasons: Mapped[list] = mapped_column(JSONB, nullable=False)
    heuristic_score: Mapped[int | None] = mapped_column(Integer)
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    processed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    lag_seconds: Mapped[float] = mapped_column(nullable=False)
    state_freshness: Mapped[str] = mapped_column(String(80), nullable=False)
    completeness: Mapped[str] = mapped_column(String(40), nullable=False)
    retrospective: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)


class NativeQuarantine(Base):
    __tablename__ = "native_intelligence_quarantine"
    __table_args__ = (Index("ix_native_quarantine_seen", "seen_at", "id"),)
    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    event_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    reason: Mapped[str] = mapped_column(String(100), nullable=False)
    seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )


class NativeInvestigation(Base):
    __tablename__ = "native_investigations"
    __table_args__ = (
        CheckConstraint("status IN ('active','closed')", name="native_investigation_status"),
        UniqueConstraint("transaction_id", name="uq_native_investigation_transaction"),
        Index("ix_native_investigation_queue", "status", "created_at"),
        Index("ix_native_investigation_transaction", "transaction_id"),
    )
    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    transaction_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("transactions.id", ondelete="RESTRICT"), nullable=False
    )
    observation_id: Mapped[UUID | None] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("native_risk_observations.id", ondelete="SET NULL")
    )
    created_by: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("users.id", ondelete="RESTRICT"), nullable=False
    )
    assigned_to: Mapped[UUID | None] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("users.id", ondelete="RESTRICT")
    )
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="active")
    revision: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False
    )


class NativeInvestigationFeedback(Base):
    __tablename__ = "native_investigation_feedback"
    __table_args__ = (
        UniqueConstraint("investigation_id", "revision", name="uq_native_feedback_revision"),
        CheckConstraint(
            "status IN ('investigating','confirmed_fraud','confirmed_legitimate','withdrawn')",
            name="native_feedback_status",
        ),
        Index("ix_native_feedback_transaction_available", "transaction_id", "available_at"),
    )
    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    investigation_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("native_investigations.id", ondelete="RESTRICT"),
        nullable=False,
    )
    transaction_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("transactions.id", ondelete="RESTRICT"), nullable=False
    )
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    revision: Mapped[int] = mapped_column(Integer, nullable=False)
    outcome_occurred_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    recorded_by: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("users.id", ondelete="RESTRICT"), nullable=False
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
