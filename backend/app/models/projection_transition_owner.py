"""Inactive candidate transition ownership."""

from sqlalchemy import BigInteger, ForeignKey, Integer, String
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class ProjectionTransitionOwner(Base):
    __tablename__ = "feature_projection_transition_owner"
    control_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("feature_projection_control.id"), primary_key=True
    )
    generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    owner_token: Mapped[str] = mapped_column(String(36), nullable=False)
