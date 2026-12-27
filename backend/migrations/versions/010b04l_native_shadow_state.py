"""Native financial shadow observations and investigation state.

Revision ID: 010b04l
Revises: be2905957c4e
"""

from alembic import op

from app.native_intelligence.engine import NativeShadowEngine
from app.native_intelligence.models import (
    NativeInvestigation,
    NativeInvestigationFeedback,
    NativeProcessedEvent,
    NativeQuarantine,
    NativeRiskObservation,
    NativeState,
)

revision = "010b04l"
down_revision = "be2905957c4e"
branch_labels = None
depends_on = None

TABLES = (
    NativeState.__table__,
    NativeProcessedEvent.__table__,
    NativeRiskObservation.__table__,
    NativeQuarantine.__table__,
    NativeInvestigation.__table__,
    NativeInvestigationFeedback.__table__,
)


def upgrade() -> None:
    bind = op.get_bind()
    for table in TABLES:
        table.create(bind, checkfirst=False)
    bind.execute(
        NativeState.__table__.insert().values(
            id=1,
            snapshot=NativeShadowEngine(stream_identity="finguard-committed-outbox-v1").snapshot(
                compact=True
            ),
            revision=0,
            replay_required=False,
        )
    )


def downgrade() -> None:
    bind = op.get_bind()
    for table in reversed(TABLES):
        table.drop(bind, checkfirst=False)
