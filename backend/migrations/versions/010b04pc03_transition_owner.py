"""Inactive candidate transition owner.

Revision ID: 010b04pc03
Revises: 010b04pc02
"""

from alembic import op
from sqlalchemy import BigInteger, Column, ForeignKey, Integer, String, text

revision = "010b04pc03"
down_revision = "010b04pc02"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "feature_projection_transition_owner",
        Column(
            "control_id", Integer, ForeignKey("feature_projection_control.id"), primary_key=True
        ),
        Column("generation", BigInteger, nullable=False),
        Column("owner_token", String(36), nullable=False),
    )


def downgrade():
    if (
        op.get_bind()
        .execute(text("SELECT EXISTS (SELECT 1 FROM feature_projection_transition_owner)"))
        .scalar()
    ):
        raise RuntimeError("preserve projection transition ownership before downgrade")
    op.drop_table("feature_projection_transition_owner")
