"""Read-only monitoring and authorized investigation APIs, isolated from transfers."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, ConfigDict, field_validator
from sqlalchemy import func, inspect, select
from sqlalchemy.orm import Session

from app.auth.dependencies import CurrentUser
from app.auth.permissions import require_permission_for
from app.core.errors import DomainError
from app.db.session import get_db_session
from app.models import Transaction
from app.native_intelligence import investigations
from app.native_intelligence.descriptive_04r import (
    VIEW_VERSION,
    NativeDescriptiveView,
    explanations,
)
from app.native_intelligence.models import (
    NativeAccountHistory,
    NativeInvestigation,
    NativeInvestigationFeedback,
    NativeProcessedEvent,
    NativeQuarantine,
    NativeReconciliationRequest,
    NativeRiskObservation,
    NativeState,
    NativeStreamCursor,
)
from app.native_intelligence.registry import FEATURE_VERSION, INDICATOR_VERSION
from app.native_intelligence.statistical_adapter_04q_r1 import qualified_snapshot

router = APIRouter(prefix="/native-intelligence", tags=["native-intelligence"])
DbSession = Annotated[Session, Depends(get_db_session)]


class InvestigationCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    transaction_id: UUID
    observation_id: UUID | None = None


class InvestigationUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    assigned_to: UUID | None = None
    status: Literal["active", "closed"] | None = None


class OutcomeCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    status: Literal["confirmed_fraud", "confirmed_legitimate", "withdrawn"]
    outcome_occurred_at: datetime | None = None

    @field_validator("outcome_occurred_at")
    @classmethod
    def aware(cls, value: datetime | None) -> datetime | None:
        if value is not None and (value.tzinfo is None or value.utcoffset() is None):
            raise ValueError("outcome occurrence requires timezone")
        return value


def _read(user: CurrentUser) -> None:
    require_permission_for(user, "native:read")


def observation(row: NativeRiskObservation) -> dict:
    return {
        "id": str(row.id),
        "transaction_id": str(row.transaction_id),
        "event_id": str(row.event_id),
        "revision": row.revision,
        "feature_contract_version": row.feature_contract_version,
        "indicator_contract_version": row.indicator_contract_version,
        "features": row.features,
        "indicators": row.indicators,
        "reasons": row.reasons,
        "heuristic_score": row.heuristic_score,
        "occurred_at": row.occurred_at.isoformat(),
        "available_at": row.available_at.isoformat(),
        "processed_at": row.processed_at.isoformat(),
        "lag_seconds": row.lag_seconds,
        "state_freshness": row.state_freshness,
        "completeness": row.completeness,
        "retrospective": row.retrospective,
        "interpretation": "heuristic_anomaly_not_fraud_finding",
    }


def investigation(row: NativeInvestigation) -> dict:
    return {
        "id": str(row.id),
        "transaction_id": str(row.transaction_id),
        "observation_id": str(row.observation_id) if row.observation_id else None,
        "status": row.status,
        "created_by": str(row.created_by),
        "assigned_to": str(row.assigned_to) if row.assigned_to else None,
        "revision": row.revision,
        "created_at": row.created_at.isoformat(),
        "updated_at": row.updated_at.isoformat(),
    }


@router.get("/observations")
def list_observations(
    session: DbSession,
    user: CurrentUser,
    limit: int = Query(50, ge=1, le=100),
    offset: int = Query(0, ge=0, le=2_147_483_647),
    transaction_id: UUID | None = None,
) -> dict:
    _read(user)
    query = select(NativeRiskObservation)
    if transaction_id is not None:
        query = query.where(NativeRiskObservation.transaction_id == transaction_id)
    rows = session.scalars(
        query.order_by(NativeRiskObservation.processed_at.desc(), NativeRiskObservation.id.desc())
        .limit(limit)
        .offset(offset)
    ).all()
    return {"items": [observation(row) for row in rows], "limit": limit, "offset": offset}


@router.get("/observations/{observation_id}")
def read_observation(observation_id: UUID, session: DbSession, user: CurrentUser) -> dict:
    _read(user)
    row = session.get(NativeRiskObservation, observation_id)
    if row is None:
        raise DomainError("observation_not_found", "Observation not found", 404)
    return observation(row)


@router.get("/observations/{observation_id}/descriptive")
def read_descriptive_observation(
    observation_id: UUID, session: DbSession, user: CurrentUser
) -> NativeDescriptiveView:
    """Bounded analyst view; statistics are contextual and never fraud probabilities."""
    _read(user)
    row = session.get(NativeRiskObservation, observation_id)
    if row is None:
        raise DomainError("observation_not_found", "Observation not found", 404)
    transaction = session.get(Transaction, row.transaction_id)
    receipt = session.get(NativeProcessedEvent, row.event_id)
    provenance = {
        "event_occurred_at": row.occurred_at.isoformat(),
        "first_durable_worker_observed_at": receipt.arrived_at.isoformat() if receipt else None,
        "broker_first_arrival_at": None,
        "observation_available_at": row.available_at.isoformat(),
        "scored_at": row.processed_at.isoformat(),
        "historical_arrival_provenance": "unknown_for_unobserved_events",
    }
    details = {"status": "unavailable", "reason": "historical_context_unavailable"}
    evidence = []
    if (
        transaction is not None
        and row.feature_contract_version == FEATURE_VERSION
        and row.indicator_contract_version == INDICATOR_VERSION
    ):
        try:
            evidence = explanations(
                amount_minor=transaction.amount_minor,
                features=row.features,
                indicators=row.indicators,
                completeness=row.completeness,
            )
            details = qualified_snapshot(session, row.event_id, cutoff=row.available_at)
        except ValueError:
            details = {"status": "unavailable", "reason": "historical_context_unavailable"}
    return {
        "view_version": VIEW_VERSION,
        "observation": observation(row),
        "provenance": provenance,
        "descriptive": details,
        "explanations": evidence,
        "model": {
            "status": "disabled",
            "domain": "native_financial",
            "semantics": "no_qualified_native_fraud_model",
        },
    }


@router.get("/health")
def health(session: DbSession, user: CurrentUser) -> dict:
    _read(user)
    state = session.get(NativeState, 1)
    cursor = (
        session.get(NativeStreamCursor, 1)
        if inspect(session.get_bind()).has_table(NativeStreamCursor.__tablename__)
        else None
    )
    account_mode = cursor is not None and cursor.active
    recovery = (
        session.get(NativeReconciliationRequest, 1)
        if account_mode
        and inspect(session.connection()).has_table(NativeReconciliationRequest.__tablename__)
        else None
    )
    quarantined = (
        session.scalar(
            select(func.count())
            .select_from(NativeProcessedEvent)
            .where(NativeProcessedEvent.status == "quarantined")
        )
        or 0
    )
    latest = session.scalar(
        select(NativeProcessedEvent).order_by(NativeProcessedEvent.processed_at.desc()).limit(1)
    )
    return {
        "state_revision": cursor.revision if account_mode else state.revision if state else 0,
        "state_backend": "account_v2" if account_mode else "legacy_jsonb",
        "active_account_currency_histories": session.scalar(
            select(func.count()).select_from(NativeAccountHistory)
        )
        if account_mode
        else None,
        "last_state_update": cursor.updated_at.isoformat()
        if account_mode
        else state.updated_at.isoformat()
        if state
        else None,
        "replay_required": cursor.replay_required
        if account_mode
        else state.replay_required
        if state
        else False,
        "recovery_status": recovery.status if recovery else None,
        "quarantined_events": quarantined,
        "latest_processed_at": latest.processed_at.isoformat() if latest else None,
        "latest_event_lag_seconds": (latest.arrived_at - latest.occurred_at).total_seconds()
        if latest
        else None,
        "completeness": "provisional_no_cross_partition_watermark",
    }


@router.get("/quarantine")
def quarantine(
    session: DbSession,
    user: CurrentUser,
    limit: int = Query(50, ge=1, le=100),
    offset: int = Query(0, ge=0, le=2_147_483_647),
) -> dict:
    _read(user)
    rows = session.scalars(
        select(NativeQuarantine)
        .order_by(NativeQuarantine.seen_at.desc(), NativeQuarantine.id.desc())
        .limit(limit)
        .offset(offset)
    ).all()
    return {
        "items": [
            {
                "id": str(row.id),
                "event_id": str(row.event_id),
                "reason": row.reason,
                "seen_at": row.seen_at.isoformat(),
            }
            for row in rows
        ],
        "limit": limit,
        "offset": offset,
    }


@router.get("/investigations")
def list_investigations(
    session: DbSession,
    user: CurrentUser,
    limit: int = Query(50, ge=1, le=100),
    offset: int = Query(0, ge=0, le=2_147_483_647),
    status: Literal["active", "closed"] | None = None,
) -> dict:
    _read(user)
    query = select(NativeInvestigation)
    if status is not None:
        query = query.where(NativeInvestigation.status == status)
    rows = session.scalars(
        query.order_by(NativeInvestigation.created_at.desc(), NativeInvestigation.id.desc())
        .limit(limit)
        .offset(offset)
    ).all()
    return {"items": [investigation(row) for row in rows], "limit": limit, "offset": offset}


@router.get("/investigations/{investigation_id}")
def read_investigation(
    investigation_id: UUID,
    session: DbSession,
    user: CurrentUser,
    feedback_limit: int = Query(100, ge=1, le=100),
    before_revision: int | None = Query(None, gt=0, le=2_147_483_647),
) -> dict:
    _read(user)
    row = session.get(NativeInvestigation, investigation_id)
    if row is None:
        raise DomainError("investigation_not_found", "Investigation not found", 404)
    feedback = NativeInvestigationFeedback
    query = select(feedback).where(feedback.investigation_id == investigation_id)
    if before_revision is not None:
        query = query.where(feedback.revision < before_revision)
    page = session.scalars(query.order_by(feedback.revision.desc()).limit(feedback_limit + 1)).all()
    outcomes = list(reversed(page[:feedback_limit]))
    evidence = (
        session.get(NativeRiskObservation, row.observation_id) if row.observation_id else None
    )
    return {
        **investigation(row),
        "observation": observation(evidence) if evidence else None,
        "older_feedback_before": outcomes[0].revision if len(page) > feedback_limit else None,
        "feedback": [
            {
                "id": str(item.id),
                "status": item.status,
                "revision": item.revision,
                "available_at": item.available_at.isoformat(),
                "outcome_occurred_at": item.outcome_occurred_at.isoformat()
                if item.outcome_occurred_at
                else None,
                "recorded_by": str(item.recorded_by),
            }
            for item in outcomes
        ],
    }


@router.post("/investigations", status_code=201)
def create_investigation(body: InvestigationCreate, session: DbSession, user: CurrentUser) -> dict:
    return investigation(
        investigations.create(session, user, body.transaction_id, body.observation_id)
    )


@router.patch("/investigations/{investigation_id}")
def update_investigation(
    investigation_id: UUID, body: InvestigationUpdate, session: DbSession, user: CurrentUser
) -> dict:
    return investigation(
        investigations.update(
            session, user, investigation_id, assigned_to=body.assigned_to, status=body.status
        )
    )


@router.post("/investigations/{investigation_id}/feedback", status_code=201)
def record_outcome(
    investigation_id: UUID, body: OutcomeCreate, session: DbSession, user: CurrentUser
) -> dict:
    row = investigations.record_feedback(
        session,
        user,
        investigation_id,
        status=body.status,
        outcome_occurred_at=body.outcome_occurred_at,
    )
    return {
        "id": str(row.id),
        "investigation_id": str(row.investigation_id),
        "transaction_id": str(row.transaction_id),
        "status": row.status,
        "revision": row.revision,
        "available_at": row.available_at.isoformat(),
        "provenance": "authenticated_server_investigation_record",
    }
