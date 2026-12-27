"""Descriptive visible-history scan must not claim unverified completeness."""

from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import uuid4

from app.native_intelligence import statistical_adapter_04q_r1 as adapter


def test_empty_visible_outbox_does_not_prove_complete_history(monkeypatch):
    target_id, source = uuid4(), uuid4()
    target = SimpleNamespace(
        event_id=target_id,
        occurred_at=datetime.now(UTC),
        transfer=SimpleNamespace(source_account_id=source, currency="INR", amount_minor=123),
    )
    session = SimpleNamespace(
        get=lambda *_: object(), scalars=lambda *_: SimpleNamespace(all=lambda: [])
    )
    monkeypatch.setattr(adapter, "_verified", lambda *_: target)
    monkeypatch.setattr(adapter, "snapshot", lambda *_args, **_kwargs: {"test": 1})
    result = adapter.qualified_snapshot(session, target_id, cutoff=datetime.now(UTC))
    assert result["status"] == "unknown_history_completeness"
    assert "archived and concurrent coverage unverified" in result["history_scope"]
    assert result["statistics"] == {"test": 1}
