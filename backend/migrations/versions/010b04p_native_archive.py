"""Non-destructive native intelligence archive tables.

Revision ID: 010b04p
Revises: 010b04n
"""

from alembic import op
from sqlalchemy import text

from app.native_intelligence.models import (
    NativeArchivedReceipt,
    NativeArchiveManifest,
    NativeArchiveRecord,
)

revision = "010b04p"
down_revision = "010b04n"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    NativeArchivedReceipt.__table__.create(bind)
    NativeArchiveRecord.__table__.create(bind)
    NativeArchiveManifest.__table__.create(bind)


def downgrade() -> None:
    bind = op.get_bind()
    for table in ("native_archive_receipts", "native_archive_records", "native_archive_manifests"):
        if bind.execute(text(f"SELECT EXISTS (SELECT 1 FROM {table} LIMIT 1)")).scalar():
            raise RuntimeError("archive contains authoritative copies; restore before downgrade")
    NativeArchiveManifest.__table__.drop(bind)
    NativeArchiveRecord.__table__.drop(bind)
    NativeArchivedReceipt.__table__.drop(bind)
