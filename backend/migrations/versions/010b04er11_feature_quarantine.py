"""Durable feature consumer rejection evidence.

Revision ID: 010b04er11
Revises: 010b04er01b
"""

import sqlalchemy as sa
from alembic import op

revision = "010b04er11"
down_revision = "010b04er01b"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "feature_event_quarantine",
        sa.Column("id", sa.Uuid(), nullable=False, primary_key=True),
        sa.Column("consumer_name", sa.String(100), nullable=False),
        sa.Column("reason", sa.String(64), nullable=False),
        sa.Column("reported_event_id", sa.Uuid()),
        sa.Column("payload_sha256", sa.String(64), nullable=False),
        sa.Column("payload_size", sa.BigInteger(), nullable=False),
        sa.Column("state", sa.String(16), nullable=False),
        sa.Column("observation_count", sa.BigInteger(), nullable=False),
        sa.Column(
            "first_seen_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column(
            "last_seen_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.UniqueConstraint(
            "consumer_name", "payload_sha256", "reason", name="uq_feature_quarantine_content"
        ),
        sa.CheckConstraint("payload_size >= 0", name="feature_quarantine_payload_size"),
        sa.CheckConstraint("observation_count > 0", name="feature_quarantine_count"),
        sa.CheckConstraint("state = 'open'", name="feature_quarantine_state"),
    )
    op.create_index(
        "ix_feature_quarantine_state_first", "feature_event_quarantine", ["state", "first_seen_at"]
    )


def downgrade() -> None:
    op.execute("LOCK TABLE feature_event_quarantine IN ACCESS EXCLUSIVE MODE")
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT 1 FROM feature_event_quarantine) THEN
                RAISE EXCEPTION 'FinGuard downgrade blocked: feature quarantine evidence exists'
                    USING ERRCODE = 'P0001';
            END IF;
        END $$;
    """)
    op.drop_index("ix_feature_quarantine_state_first", table_name="feature_event_quarantine")
    op.drop_table("feature_event_quarantine")
