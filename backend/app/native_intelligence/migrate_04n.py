"""Explicit stopped-worker 04L snapshot conversion; PostgreSQL remains authority."""

from __future__ import annotations

import argparse
import json

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.db.session import get_engine
from app.native_intelligence.engine import NativeShadowEngine
from app.native_intelligence.models import (
    NativeAccountHistory,
    NativeProcessedEvent,
    NativeState,
    NativeStreamCursor,
)
from app.native_intelligence.worker import STREAM_IDENTITY
from app.native_intelligence.worker_v2 import _encode


def activate(session_factory) -> dict:
    """Convert an internally consistent 04L snapshot without deleting it.

    Operators must stop the legacy worker before calling. The conversion itself
    is one transaction and fails closed if receipt/state counts disagree.
    """
    with session_factory() as session, session.begin():
        state = session.scalar(select(NativeState).where(NativeState.id == 1).with_for_update())
        cursor = session.scalar(
            select(NativeStreamCursor).where(NativeStreamCursor.id == 1).with_for_update()
        )
        if state is None or cursor is None or cursor.active:
            raise ValueError("missing or already active state")
        if state.replay_required:
            raise ValueError("resolve legacy replay requirement before activation")
        engine = NativeShadowEngine.from_snapshot(state.snapshot, stream_identity=STREAM_IDENTITY)
        processed = session.scalar(
            select(func.count())
            .select_from(NativeProcessedEvent)
            .where(NativeProcessedEvent.status == "processed")
        )
        if processed != len(engine.transaction_events):
            raise ValueError("processed receipts and legacy transaction identities disagree")
        if session.scalar(select(func.count()).select_from(NativeAccountHistory)):
            raise ValueError("account state is not empty")
        for direction, mapping in (("out", engine.outgoing), ("in", engine.incoming)):
            for (account_id, currency), rows in mapping.items():
                session.add(
                    NativeAccountHistory(
                        account_id=account_id,
                        currency=currency,
                        direction=direction,
                        rows=_encode(rows),
                        revision=1,
                    )
                )
        cursor.last_occurred_at = engine.last_occurred_at
        cursor.last_available_at = engine.last_available_at
        cursor.revision = state.revision
        cursor.active = True
        return {
            "processed_receipts": processed,
            "account_histories": len(engine.outgoing) + len(engine.incoming),
            "last_occurred_at": cursor.last_occurred_at.isoformat()
            if cursor.last_occurred_at
            else None,
            "cursor_revision": cursor.revision,
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--activate", action="store_true", required=True)
    args = parser.parse_args()
    settings = get_settings()
    if not settings.database_url:
        raise RuntimeError("DATABASE_URL required")
    print(
        json.dumps(
            activate(lambda: Session(get_engine(settings.database_url), expire_on_commit=False)),
            indent=2,
        )
    )
