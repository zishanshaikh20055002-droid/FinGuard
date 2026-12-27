from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from app.observability.contracts import (
    Budget,
    Evidence,
    Health,
    Incident,
    Provenance,
    Signal,
    Snapshot,
    StructuredEvent,
    evaluate,
    transition,
    write_event,
)

NOW = datetime(2026, 1, 1, tzinfo=UTC)
AGE = timedelta(seconds=30)


def sample(signal, unhealthy, evidence=Evidence.OBSERVED, observed_at=NOW):
    if evidence != Evidence.OBSERVED:
        unhealthy, observed_at = None, None
    return Snapshot(
        signal=signal,
        evidence=evidence,
        observed_at=observed_at,
        unhealthy=unhealthy,
        provenance=Provenance.SYNTHETIC,
    )


@pytest.mark.parametrize("signal", list(Signal))
def test_synthetic_incident_lifecycle(signal):
    incident = Incident(signal=signal)
    incident = transition(incident, sample(signal, True), lambda: NOW, AGE)
    assert incident.active and incident.occurrences == 1
    incident = transition(incident, sample(signal, True), lambda: NOW, AGE)
    assert incident.active and incident.occurrences == 1
    incident = transition(incident, sample(signal, None, Evidence.MISSING), lambda: NOW, AGE)
    assert incident.active and incident.health == Health.UNKNOWN
    incident = transition(incident, sample(signal, False), lambda: NOW, AGE)
    assert not incident.active and incident.health == Health.HEALTHY
    assert transition(incident, sample(signal, True), lambda: NOW, AGE).occurrences == 2


def test_missing_failed_stale_and_future_are_distinct():
    assert evaluate(sample(Signal.DATABASE, None, Evidence.MISSING), NOW, AGE) == Health.UNKNOWN
    assert (
        evaluate(sample(Signal.DATABASE, None, Evidence.QUERY_FAILED), NOW, AGE)
        == Health.UNAVAILABLE
    )
    assert (
        evaluate(
            sample(Signal.WORKER, False, observed_at=NOW - AGE - timedelta(seconds=1)), NOW, AGE
        )
        == Health.UNKNOWN
    )
    assert (
        evaluate(sample(Signal.WORKER, False, observed_at=NOW + timedelta(seconds=1)), NOW, AGE)
        == Health.UNKNOWN
    )


def test_only_dependent_incidents_are_suppressed():
    for signal in Signal:
        result = transition(
            Incident(signal=signal), sample(signal, True), lambda: NOW, AGE, database_outage=True
        )
        assert result.suppressed == (signal in (Signal.WORKER, Signal.BACKLOG))
    assert not transition(
        Incident(signal=Signal.WORKER, active=True), sample(Signal.WORKER, True), lambda: NOW, AGE
    ).suppressed


def test_strict_sensitive_field_rejection_and_utc():
    with pytest.raises(ValidationError):
        StructuredEvent(
            signal=Signal.WORKER,
            health=Health.HEALTHY,
            provenance=Provenance.SYNTHETIC,
            observed_at=NOW,
            password="sensitive",
        )
    with pytest.raises(ValidationError):
        StructuredEvent(
            signal=Signal.WORKER,
            health=Health.HEALTHY,
            provenance=Provenance.SYNTHETIC,
            observed_at=datetime(2026, 1, 1),
        )
    with pytest.raises(ValidationError):
        sample(Signal.WORKER, None)
    with pytest.raises(ValidationError):
        StructuredEvent(
            signal=Signal.WORKER,
            health=Health.HEALTHY,
            provenance=Provenance.SYNTHETIC,
            observed_at=NOW,
            monotonic_duration_seconds=float("nan"),
        )


def test_sink_failure_never_leaks_exception(capsys):
    event = StructuredEvent(
        signal=Signal.OBSERVER,
        health=Health.UNKNOWN,
        provenance=Provenance.OBSERVER,
        observed_at=NOW,
    )

    def fail(_):
        raise RuntimeError("SECRET_TEST_VALUE")

    assert write_event(event, fail) is False
    assert "SECRET_TEST_VALUE" not in str(capsys.readouterr())
    out = []
    assert write_event(event, out.append) is True
    assert "SECRET_TEST_VALUE" not in out[0]


def test_budget_bounds_and_signal_identity():
    Budget(max_queries=3, timeout_seconds=1.0, max_connections=2, max_results=100)
    with pytest.raises(ValidationError):
        Budget(max_queries=3, timeout_seconds=1.0, max_connections=13, max_results=100)
    with pytest.raises(ValueError):
        transition(Incident(signal=Signal.WORKER), sample(Signal.BACKLOG, True), lambda: NOW, AGE)
