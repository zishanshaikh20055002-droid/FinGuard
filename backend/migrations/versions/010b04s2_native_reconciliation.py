"""Fenced native intelligence reconciliation lifecycle.

Revision ID: 010b04s2
Revises: 010b04p
"""

from alembic import op
from sqlalchemy import text

from app.native_intelligence.models import NativeReconciliationRequest

revision = "010b04s2"
down_revision = "010b04p"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    NativeReconciliationRequest.__table__.create(bind)
    bind.execute(
        text(
            "WITH all_late AS ("
            "SELECT event_id, occurred_at FROM native_intelligence_events "
            "WHERE status='quarantined' AND reason='late_or_equal_time'), "
            "bounded AS (SELECT * FROM all_late ORDER BY occurred_at,event_id LIMIT 1000) "
            "INSERT INTO native_reconciliation_requests "
            "(id,status,generation,attempt_count,trigger_event_ids,earliest_occurred_at,"
            "requested_at,last_error) "
            "SELECT 1, CASE WHEN (SELECT count(*) FROM all_late)>1000 "
            "THEN 'operator_required' ELSE 'pending' END, 1, 0, "
            "(SELECT jsonb_agg(event_id::text ORDER BY occurred_at,event_id) FROM bounded), "
            "min(occurred_at), now(), CASE WHEN (SELECT count(*) FROM all_late)>1000 "
            "THEN 'trigger identity bound exceeded' ELSE NULL END "
            "FROM all_late HAVING count(*)>0"
        )
    )


def downgrade() -> None:
    bind = op.get_bind()
    if bind.execute(text("select exists(select 1 from native_reconciliation_requests)")).scalar():
        raise RuntimeError("reconciliation requests require preserved recovery before downgrade")
    NativeReconciliationRequest.__table__.drop(bind)
