"""Inactive authoritative projection metadata; no legacy Redis adoption.

Revision ID: 010b04pc01
Revises: 010b04er11
"""

from alembic import op
from sqlalchemy import BigInteger, CheckConstraint, Column, Integer, String, text

revision = "010b04pc01"
down_revision = "010b04er11"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "feature_projection_control",
        Column("id", Integer, primary_key=True),
        Column("generation", BigInteger, nullable=False),
        Column("state", String(16), nullable=False),
        Column("active_version", String(40)),
        Column("candidate_version", String(40)),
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
    op.get_bind().execute(
        text(
            "INSERT INTO feature_projection_control (id, generation, state) "
            "VALUES (1, 0, 'uninitialized')"
        )
    )


def downgrade():
    used = (
        op.get_bind()
        .execute(
            text(
                "SELECT EXISTS (SELECT 1 FROM feature_projection_control "
                "WHERE generation <> 0 OR state <> 'uninitialized')"
            )
        )
        .scalar()
    )
    if used:
        raise RuntimeError("preserve populated projection control metadata before downgrade")
    op.drop_table("feature_projection_control")
