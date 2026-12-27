"""Inactive durable writer admissions for future projection coordination."""

from uuid import uuid4

from sqlalchemy import CheckConstraint, ForeignKey, String, Uuid
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class ProjectionWriter(Base):
    __tablename__ = "feature_projection_writers"
    __table_args__ = (
        CheckConstraint("kind IN ('postgres', 'redis')", name="projection_writer_kind"),
        CheckConstraint(
            "status IN ('admitted', 'completed', 'unknown')", name="projection_writer_status"
        ),
    )
    id: Mapped[object] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    control_id: Mapped[int] = mapped_column(
        ForeignKey("feature_projection_control.id"), nullable=False
    )
    generation: Mapped[int] = mapped_column(nullable=False)
    kind: Mapped[str] = mapped_column(String(16), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
