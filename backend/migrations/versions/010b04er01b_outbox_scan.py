"""Independent durable keyset scan position for account-state outbox polling.

Revision ID: 010b04er01b
Revises: 010b04s2
"""

from alembic import op
from sqlalchemy import BigInteger, CheckConstraint, Column, DateTime, Integer, Uuid, text

revision = "010b04er01b"
down_revision = "010b04s2"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    op.create_table(
        "native_outbox_scan_checkpoint",
        Column("id", Integer, primary_key=True),
        Column("generation", BigInteger, nullable=False),
        Column("high_created_at", DateTime(timezone=True)),
        Column("high_event_id", Uuid(as_uuid=True)),
        Column("last_created_at", DateTime(timezone=True)),
        Column("last_event_id", Uuid(as_uuid=True)),
        Column("updated_at", DateTime(timezone=True), server_default=text("now()"), nullable=False),
        CheckConstraint("id = 1", name="native_scan_singleton"),
        CheckConstraint("generation >= 0", name="native_scan_generation_nonnegative"),
        CheckConstraint(
            "(high_created_at IS NULL) = (high_event_id IS NULL)", name="native_scan_high_pair"
        ),
        CheckConstraint(
            "(last_created_at IS NULL) = (last_event_id IS NULL)", name="native_scan_last_pair"
        ),
        CheckConstraint(
            "last_created_at IS NULL OR "
            "(high_created_at IS NOT NULL AND "
            "(last_created_at, last_event_id) <= (high_created_at, high_event_id))",
            name="native_scan_last_within_high",
        ),
    )
    bind.execute(text("INSERT INTO native_outbox_scan_checkpoint (id, generation) VALUES (1, 0)"))
    op.create_index("ix_outbox_native_scan_key", "outbox_events", ["created_at", "id"])


def downgrade() -> None:
    bind = op.get_bind()
    used = bind.execute(
        text(
            "SELECT EXISTS (SELECT 1 FROM native_outbox_scan_checkpoint "
            "WHERE generation <> 0 OR high_created_at IS NOT NULL "
            "OR last_created_at IS NOT NULL)"
        )
    ).scalar()
    if used:
        raise RuntimeError("preserve account-state outbox scan position before downgrade")
    op.drop_index("ix_outbox_native_scan_key", table_name="outbox_events")
    op.drop_table("native_outbox_scan_checkpoint")
