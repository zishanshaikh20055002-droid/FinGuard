"""Account/currency native intelligence state, opt-in after isolated qualification.

Revision ID: 010b04n
Revises: 010b04l
"""

from alembic import op

from app.native_intelligence.models import NativeAccountHistory, NativeStreamCursor

revision = "010b04n"
down_revision = "010b04l"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    NativeStreamCursor.__table__.create(bind)
    NativeAccountHistory.__table__.create(bind)
    bind.execute(
        NativeStreamCursor.__table__.insert().values(
            id=1, revision=0, replay_required=False, active=False
        )
    )


def downgrade() -> None:
    bind = op.get_bind()
    if bind.exec_driver_sql("select active from native_intelligence_cursor_v2 where id=1").scalar():
        raise RuntimeError(
            "active native account state requires stopped-worker rollback and verified rebuild"
        )
    NativeAccountHistory.__table__.drop(bind)
    NativeStreamCursor.__table__.drop(bind)
