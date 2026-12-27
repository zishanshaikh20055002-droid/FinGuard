"""Pure, versioned observability contracts; all thresholds are caller supplied."""

from collections.abc import Callable
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


class Health(StrEnum):
    HEALTHY = "HEALTHY"
    DEGRADED = "DEGRADED"
    UNKNOWN = "UNKNOWN"
    UNAVAILABLE = "UNAVAILABLE"


class Signal(StrEnum):
    WORKER = "worker_silence"
    WORKER_HEARTBEAT = "worker_heartbeat"
    WORKER_POLL = "worker_poll_cycle"
    WORKER_PROGRESS = "worker_committed_progress"
    BACKLOG = "backlog_growth"
    DATABASE = "database_availability"
    FINANCIAL = "financial_mismatch"
    RECOVERY = "recovery_required"
    OBSERVER = "observer_failure"


class Evidence(StrEnum):
    OBSERVED = "observed"
    MISSING = "missing"
    QUERY_FAILED = "query_failed"


class Provenance(StrEnum):
    WORKER_OBSERVATION = "worker_observation"
    DATABASE_SNAPSHOT = "database_snapshot"
    OBSERVER = "observer"
    SYNTHETIC = "synthetic"


class StructuredEvent(StrictModel):
    version: Literal[1] = 1
    signal: Signal
    health: Health
    provenance: Provenance
    observed_at: datetime
    occurred_at: datetime | None = None
    monotonic_duration_seconds: float | None = Field(default=None, ge=0, allow_inf_nan=False)

    @field_validator("observed_at", "occurred_at")
    @classmethod
    def utc_only(cls, value):
        if value is not None and (value.tzinfo is None or value.utcoffset() != timedelta(0)):
            raise ValueError("timestamp must be UTC aware")
        return value

    @model_validator(mode="after")
    def time_order(self):
        if self.occurred_at is not None and self.occurred_at > self.observed_at:
            raise ValueError("occurrence cannot follow observation")
        return self


class Snapshot(StrictModel):
    version: Literal[1] = 1
    signal: Signal
    evidence: Evidence
    observed_at: datetime | None
    unhealthy: bool | None
    provenance: Provenance

    @field_validator("observed_at")
    @classmethod
    def utc_only(cls, value):
        if value is not None and (value.tzinfo is None or value.utcoffset() != timedelta(0)):
            raise ValueError("timestamp must be UTC aware")
        return value

    @model_validator(mode="after")
    def evidence_contract(self):
        if self.evidence == Evidence.OBSERVED:
            if self.observed_at is None or self.unhealthy is None:
                raise ValueError("observed evidence requires timestamp and result")
        elif self.observed_at is not None or self.unhealthy is not None:
            raise ValueError("missing or failed evidence cannot claim a result")
        return self


class Budget(StrictModel):
    max_queries: int = Field(gt=0, le=100)
    timeout_seconds: float = Field(gt=0, le=60, allow_inf_nan=False)
    max_connections: int = Field(gt=0, le=12)
    max_results: int = Field(gt=0, le=10000)


class Incident(StrictModel):
    signal: Signal
    active: bool = False
    occurrences: int = Field(default=0, ge=0)
    suppressed: bool = False
    health: Health = Health.UNKNOWN


def evaluate(snapshot: Snapshot, now: datetime, max_age: timedelta) -> Health:
    if now.tzinfo is None or now.utcoffset() != timedelta(0) or max_age <= timedelta(0):
        raise ValueError("UTC clock and positive maximum age required")
    if snapshot.evidence == Evidence.QUERY_FAILED:
        return Health.UNAVAILABLE
    if snapshot.evidence == Evidence.MISSING:
        return Health.UNKNOWN
    assert snapshot.observed_at is not None and snapshot.unhealthy is not None
    if snapshot.observed_at > now or now - snapshot.observed_at > max_age:
        return Health.UNKNOWN
    return Health.DEGRADED if snapshot.unhealthy else Health.HEALTHY


def transition(
    previous: Incident,
    snapshot: Snapshot,
    clock: Callable[[], datetime],
    max_age: timedelta,
    *,
    database_outage: bool = False,
) -> Incident:
    if previous.signal != snapshot.signal:
        raise ValueError("incident identity mismatch")
    health = evaluate(snapshot, clock(), max_age)
    # Unknown and unavailable evidence cannot resolve an active incident.
    active = (
        previous.active
        if health in (Health.UNKNOWN, Health.UNAVAILABLE)
        else health == Health.DEGRADED
    )
    occurrences = previous.occurrences + int(active and not previous.active)
    suppressed = bool(
        active and database_outage and snapshot.signal in (Signal.WORKER, Signal.BACKLOG)
    )
    return Incident(
        signal=previous.signal,
        active=active,
        occurrences=occurrences,
        suppressed=suppressed,
        health=health,
    )


def write_event(event: StructuredEvent, sink: Callable[[str], object]) -> bool:
    """Return failure without logging sink exceptions or sensitive fallback output."""
    try:
        sink(event.model_dump_json())
    except Exception:
        return False
    return True
