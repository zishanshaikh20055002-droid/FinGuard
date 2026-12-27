from contextlib import contextmanager, nullcontext
from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import uuid4

import pytest

from app.features import historical


@pytest.fixture(autouse=True)
def synthetic_history_transaction(monkeypatch):
    @contextmanager
    def transaction(factory):
        class Stub:
            def execute(self, *args, **kwargs):
                return None

        yield Stub(), historical.time.monotonic() + 30

    monkeypatch.setattr(historical, "_history_transaction", transaction)


def test_page_limit_and_deterministic_ordering():
    class Session:
        def execute(self, statement):
            sql = str(statement)
            assert "ORDER BY outbox_events.created_at, outbox_events.id" in sql
            assert "LIMIT" in sql
            return SimpleNamespace(all=lambda: [])

    session = Session()
    assert historical._query_page(session, None, 1000) == []
    with pytest.raises(ValueError):
        historical._query_page(session, None, 1001)
    with pytest.raises(ValueError):
        historical._query_page(session, None, 0)


def test_export_limit_leaves_existing_output_unchanged(monkeypatch, tmp_path):
    monkeypatch.setattr(historical, "MAX_HISTORY_EVENTS", 1)
    event = SimpleNamespace(id=uuid4(), created_at=datetime.now(UTC))
    monkeypatch.setattr(
        historical, "_query_page", lambda session, cursor, limit: [(event, None)] * 2
    )
    target = tmp_path / "existing.csv"
    target.write_text("preserved", encoding="utf-8")
    with pytest.raises(historical.HistoryLimitExceeded):
        historical.export_training_csv(lambda: nullcontext(object()), target)
    assert target.read_text(encoding="utf-8") == "preserved"


def test_database_parity_limit_fails_before_projection_access(monkeypatch):
    monkeypatch.setattr(historical, "MAX_HISTORY_EVENTS", 1)
    monkeypatch.setattr(
        historical, "_query_page", lambda session, cursor, limit: [(None, None)] * 2
    )
    with pytest.raises(historical.HistoryLimitExceeded):
        historical.compare_projection_to_database(
            SimpleNamespace(get_bind=lambda: historical.Engine.__new__(historical.Engine)),
            object(),
            "v2",
        )


def test_rebuild_rejects_invalid_batch_before_store_access():
    with pytest.raises(ValueError):
        historical.rebuild_projection(None, None, "v2", 1001)


def test_export_write_failure_preserves_existing_file(monkeypatch, tmp_path):
    monkeypatch.setattr(historical, "_query_page", lambda *args: [])

    def failed_write(path, rows):
        path.write_text("partial", encoding="utf-8")
        raise OSError("synthetic write failure")

    monkeypatch.setattr(historical, "write_csv", failed_write)
    target = tmp_path / "existing.csv"
    target.write_text("preserved", encoding="utf-8")
    with pytest.raises(OSError):
        historical.export_training_csv(lambda: nullcontext(object()), target)
    assert target.read_text(encoding="utf-8") == "preserved"
    assert list(tmp_path.iterdir()) == [target]


def test_page_uses_exists_to_avoid_journal_multiplication():
    class Session:
        def execute(self, statement):
            sql = str(statement)
            assert "EXISTS" in sql
            assert "JOIN journal_entries" not in sql
            assert "outbox_events.created_at >" in sql
            assert "outbox_events.id >" in sql
            return SimpleNamespace(all=lambda: [])

    historical._query_page(Session(), (datetime.now(UTC), uuid4()), 1000)
