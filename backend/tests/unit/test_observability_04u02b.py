from datetime import UTC, datetime

from app.observability.collector import Reading, collect_synthetic
from app.observability.contracts import Budget, Evidence, Provenance, Signal

BUDGET = Budget(max_queries=1, timeout_seconds=1.0, max_connections=1, max_results=1)


def test_disabled_never_calls_adapter():
    def fail(_):
        raise AssertionError("must not be called")

    assert collect_synthetic(budget=BUDGET, adapter=fail).evidence == Evidence.MISSING


def test_synthetic_result_and_exception_are_safe(capsys):
    def ok(budget):
        assert budget == BUDGET
        return Reading(
            Signal.DATABASE, datetime(2026, 1, 1, tzinfo=UTC), False, Provenance.SYNTHETIC
        )

    assert collect_synthetic(enabled=True, budget=BUDGET, adapter=ok).evidence == Evidence.OBSERVED

    def fail(_):
        raise RuntimeError("SECRET_TEST_VALUE")

    assert (
        collect_synthetic(enabled=True, budget=BUDGET, adapter=fail).evidence
        == Evidence.QUERY_FAILED
    )
    assert "SECRET_TEST_VALUE" not in str(capsys.readouterr())


def test_untrusted_provenance_fails_closed():
    def fake(_):
        return Reading(
            Signal.DATABASE, datetime(2026, 1, 1, tzinfo=UTC), False, Provenance.DATABASE_SNAPSHOT
        )

    assert (
        collect_synthetic(enabled=True, budget=BUDGET, adapter=fake).evidence
        == Evidence.QUERY_FAILED
    )
