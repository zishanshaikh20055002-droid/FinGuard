"""Privacy-bounded durable rejections for the feature consumer."""

from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    Index,
    String,
    UniqueConstraint,
    Uuid,
    func,
)
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class FeatureEventQuarantine(Base):
    __tablename__ = "feature_event_quarantine"
    __table_args__ = (
        UniqueConstraint(
            "consumer_name", "payload_sha256", "reason", name="uq_feature_quarantine_content"
        ),
        CheckConstraint("payload_size >= 0", name="feature_quarantine_payload_size"),
        CheckConstraint("observation_count > 0", name="feature_quarantine_count"),
        CheckConstraint("state = 'open'", name="feature_quarantine_state"),
        Index("ix_feature_quarantine_state_first", "state", "first_seen_at"),
    )

    id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    consumer_name: Mapped[str] = mapped_column(String(100), nullable=False)
    reason: Mapped[str] = mapped_column(String(64), nullable=False)
    reported_event_id: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True))
    payload_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    payload_size: Mapped[int] = mapped_column(BigInteger, nullable=False)
    state: Mapped[str] = mapped_column(String(16), nullable=False, default="open")
    observation_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=1)
    first_seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    last_seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
