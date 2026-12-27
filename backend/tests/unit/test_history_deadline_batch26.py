from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from app.features import historical


class Session:
    def __init__(self):
        self.calls = []
        self.closed = False
        self.rolled_back = False

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.closed = True

    @contextmanager
    def begin(self):
        try:
            yield
        except BaseException:
            self.rolled_back = True
            raise

    def execute(self, statement, params=None):
        self.calls.append((str(statement), params))


def test_snapshot_and_local_timeout_cleanup(monkeypatch):
    session = Session()
    monkeypatch.setattr(historical, "_query_page", lambda *args: [])
    with historical._history_transaction(lambda: session) as (owned, deadline):
        assert historical._bounded_history_pages(owned, deadline) == []
    assert session.closed
    assert "REPEATABLE READ READ ONLY" in session.calls[0][0]
    assert session.calls[1][1] == {"statement": "3000ms", "lock": "1000ms"}
    assert "true" in session.calls[1][0]


@pytest.mark.parametrize("state", ["57014", "55P03"])
def test_timeout_rolls_back_and_closes(monkeypatch, state):
    session = Session()

    class Failed(Exception):
        sqlstate = state

    def fail(*args):
        raise Failed()

    monkeypatch.setattr(historical, "_query_page", fail)
    with pytest.raises(historical.HistoryDeadlineExceeded):
        with historical._history_transaction(lambda: session) as (owned, deadline):
            historical._bounded_history_pages(owned, deadline)
    assert session.rolled_back and session.closed


def test_aggregate_deadline_before_query(monkeypatch):
    session = Session()
    monkeypatch.setattr(historical.time, "monotonic", lambda: 100)
    with pytest.raises(historical.HistoryDeadlineExceeded):
        historical._bounded_history_pages(session, 100)
    assert session.calls == []


def test_multipage_remaining_budget(monkeypatch):
    session = Session()
    event = SimpleNamespace(created_at=1, id=2)
    pages = iter([[(event, None)], []])
    monkeypatch.setattr(historical, "_query_page", lambda *args: next(pages))
    times = iter([0, 1, 2, 3])
    monkeypatch.setattr(historical.time, "monotonic", lambda: next(times))
    assert len(historical._bounded_history_pages(session, 4)) == 1
    assert session.calls[1][1]["statement"] == "2000ms"


def test_pool_acquisition_exhaustion_closes_session(monkeypatch):
    session = Session()
    times = iter([0, 31])
    monkeypatch.setattr(historical.time, "monotonic", lambda: next(times))
    with pytest.raises(historical.HistoryDeadlineExceeded, match="acquisition"):
        with historical._history_transaction(lambda: session):
            pytest.fail("expired transaction must not begin")
    assert session.closed
    assert not session.calls
