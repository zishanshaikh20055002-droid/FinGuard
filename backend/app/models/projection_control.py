"""Inactive PostgreSQL projection lifecycle foundation."""

from sqlalchemy import BigInteger, CheckConstraint, Integer, String
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class ProjectionControl(Base):
    __tablename__ = "feature_projection_control"
    __table_args__ = (
        CheckConstraint("id = 1", name="projection_control_singleton"),
        CheckConstraint("generation >= 0", name="projection_control_generation"),
        CheckConstraint(
            "state IN ('uninitialized', 'ready', 'transition')", name="projection_control_state"
        ),
        CheckConstraint(
            "(state = 'uninitialized' AND active_version IS NULL AND candidate_version IS NULL) OR "
            "(state = 'ready' AND active_version IS NOT NULL AND candidate_version IS NULL) OR "
            "(state = 'transition' AND active_version IS NOT NULL "
            "AND candidate_version IS NOT NULL)",
            name="projection_control_shape",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    state: Mapped[str] = mapped_column(String(16), nullable=False)
    active_version: Mapped[str | None] = mapped_column(String(40))
    candidate_version: Mapped[str | None] = mapped_column(String(40))
