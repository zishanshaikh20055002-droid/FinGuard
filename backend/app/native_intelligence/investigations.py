"""Authenticated, versioned investigation workflow; no transaction decisions."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.auth.permissions import Principal, require_permission_for
from app.core.errors import DomainError
from app.models import Transaction, User
from app.native_intelligence.contracts import InvestigationFeedback, utc
from app.native_intelligence.engine import NativeShadowEngine
from app.native_intelligence.models import (
    NativeInvestigation,
    NativeInvestigationFeedback,
    NativeRiskObservation,
    NativeState,
)
from app.native_intelligence.worker import STREAM_IDENTITY


def _write_permission(user: Principal) -> None:
    require_permission_for(user, "investigation:write")


def create(
    session: Session, user: Principal, transaction_id: UUID, observation_id: UUID | None = None
) -> NativeInvestigation:
    _write_permission(user)
    with session.begin():
        if session.get(Transaction, transaction_id) is None:
            raise DomainError("transaction_not_found", "Transaction not found", 404)
        if observation_id is not None:
            observation = session.get(NativeRiskObservation, observation_id)
            if observation is None or observation.transaction_id != transaction_id:
                raise DomainError(
                    "observation_not_found", "Observation not found for transaction", 404
                )
        if session.scalar(
            select(NativeInvestigation.id).where(
                NativeInvestigation.transaction_id == transaction_id
            )
        ):
            raise DomainError("investigation_exists", "Investigation already exists", 409)
        row = NativeInvestigation(
            transaction_id=transaction_id,
            observation_id=observation_id,
            created_by=user.id,
            assigned_to=user.id,
            status="active",
            revision=1,
        )
        session.add(row)
        session.flush()
        return row


def update(
    session: Session,
    user: Principal,
    investigation_id: UUID,
    *,
    assigned_to: UUID | None = None,
    status: str | None = None,
) -> NativeInvestigation:
    _write_permission(user)
    with session.begin():
        row = session.scalar(
            select(NativeInvestigation)
            .where(NativeInvestigation.id == investigation_id)
            .with_for_update()
        )
        if row is None:
            raise DomainError("investigation_not_found", "Investigation not found", 404)
        if assigned_to is not None:
            assignee = session.get(User, assigned_to)
            if (
                assignee is None
                or assignee.status != "active"
                or assignee.role not in ("analyst", "admin")
            ):
                raise DomainError("invalid_investigator", "Active investigator required", 400)
            row.assigned_to = assigned_to
        if status is not None:
            if status not in ("active", "closed"):
                raise DomainError("invalid_status", "Invalid investigation status", 400)
            row.status = status
        row.revision += 1
        session.flush()
        return row


def record_feedback(
    session: Session,
    user: Principal,
    investigation_id: UUID,
    *,
    status: str,
    outcome_occurred_at: datetime | None = None,
) -> NativeInvestigationFeedback:
    _write_permission(user)
    if status not in ("confirmed_fraud", "confirmed_legitimate", "withdrawn"):
        raise DomainError("invalid_outcome", "Confirmed outcome or withdrawal required", 400)
    now = datetime.now(UTC)
    if outcome_occurred_at is not None and utc(outcome_occurred_at) > now:
        raise DomainError("future_outcome", "Outcome occurrence cannot be in the future", 400)
    with session.begin():
        investigation = session.scalar(
            select(NativeInvestigation)
            .where(NativeInvestigation.id == investigation_id)
            .with_for_update()
        )
        if investigation is None:
            raise DomainError("investigation_not_found", "Investigation not found", 404)
        if investigation.status != "active":
            raise DomainError(
                "investigation_closed", "Reopen investigation before recording outcome", 409
            )
        prior = session.scalar(
            select(NativeInvestigationFeedback)
            .where(
                NativeInvestigationFeedback.investigation_id == investigation_id,
            )
            .order_by(NativeInvestigationFeedback.revision.desc())
            .limit(1)
        )
        # Availability starts after the case lock and predecessor read.
        now = datetime.now(UTC)
        revision = 1 if prior is None else prior.revision + 1
        if prior is not None and prior.status == status and status != "withdrawn":
            raise DomainError("duplicate_outcome", "Outcome already recorded", 409)
        if status == "withdrawn" and (prior is None or prior.status == "withdrawn"):
            raise DomainError("no_outcome_to_withdraw", "No confirmed outcome to withdraw", 409)
        row = NativeInvestigationFeedback(
            investigation_id=investigation_id,
            transaction_id=investigation.transaction_id,
            status=status,
            revision=revision,
            outcome_occurred_at=outcome_occurred_at,
            available_at=now,
            recorded_by=user.id,
        )
        session.add(row)
        session.flush()
        state = session.scalar(select(NativeState).where(NativeState.id == 1).with_for_update())
        if state is not None:
            engine = NativeShadowEngine.from_snapshot(
                state.snapshot, stream_identity=STREAM_IDENTITY
            )
            if investigation.transaction_id in engine.transaction_events:
                engine.ingest_feedback(
                    InvestigationFeedback(
                        row.id,
                        investigation.transaction_id,
                        row.status,
                        row.available_at,
                        row.revision,
                        "trusted_investigation",
                    ),
                    observed_at=now,
                )
                state.snapshot = engine.snapshot(compact=True)
                state.revision += 1
        investigation.revision += 1
        return row
