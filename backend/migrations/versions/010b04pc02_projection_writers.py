"""Durable inactive projection writer records.

Revision ID: 010b04pc02
Revises: 010b04pc01
"""

from alembic import op
from sqlalchemy import BigInteger, CheckConstraint, Column, ForeignKey, Integer, String, Uuid, text

revision = "010b04pc02"
down_revision = "010b04pc01"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "feature_projection_writers",
        Column("id", Uuid(as_uuid=True), primary_key=True),
        Column("control_id", Integer, ForeignKey("feature_projection_control.id"), nullable=False),
        Column("generation", BigInteger, nullable=False),
        Column("kind", String(16), nullable=False),
        Column("status", String(16), nullable=False),
        CheckConstraint("kind IN ('postgres', 'redis')", name="projection_writer_kind"),
        CheckConstraint(
            "status IN ('admitted', 'completed', 'unknown')", name="projection_writer_status"
        ),
    )


def downgrade():
    if (
        op.get_bind()
        .execute(text("SELECT EXISTS (SELECT 1 FROM feature_projection_writers)"))
        .scalar()
    ):
        raise RuntimeError("preserve projection writer records before downgrade")
    op.drop_table("feature_projection_writers")
