"""Inactive lifecycle metadata; deliberately not wired to production readers or writers."""

import re
from dataclasses import dataclass

from sqlalchemy import select, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.models.projection_control import ProjectionControl
from app.models.projection_transition_owner import ProjectionTransitionOwner
from app.models.projection_writer import ProjectionWriter


class ProjectionUnavailable(RuntimeError):
    """Authoritative state is missing, uninitialized or in transition."""


class ProjectionConflict(RuntimeError):
    """The requested lifecycle change is stale or incompatible."""


@dataclass(frozen=True)
class ProjectionSnapshot:
    generation: int
    state: str
    active_version: str | None
    candidate_version: str | None


def _version(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,40}", value):
        raise ValueError("invalid_projection_version")
    return value


def read_projection(session: Session) -> ProjectionSnapshot:
    try:
        row = session.execute(
            select(ProjectionControl).where(ProjectionControl.id == 1)
        ).scalar_one_or_none()
    except SQLAlchemyError as exc:
        raise ProjectionUnavailable("projection metadata unavailable") from exc
    if row is None:
        raise ProjectionUnavailable("projection metadata unavailable")
    return ProjectionSnapshot(row.generation, row.state, row.active_version, row.candidate_version)


def resolve_active_version(session: Session) -> str:
    state = read_projection(session)
    if state.state != "ready" or state.active_version is None:
        raise ProjectionUnavailable("authoritative projection not ready")
    return state.active_version


def _change(session: Session, expected: int, old_state: str, **values) -> int:
    if not isinstance(expected, int) or isinstance(expected, bool) or expected < 0:
        raise ValueError("invalid_projection_generation")
    result = session.execute(
        update(ProjectionControl)
        .where(
            ProjectionControl.id == 1,
            ProjectionControl.generation == expected,
            ProjectionControl.state == old_state,
        )
        .values(generation=ProjectionControl.generation + 1, **values)
        .returning(ProjectionControl.generation)
    ).scalar_one_or_none()
    if result is None:
        raise ProjectionConflict("projection lifecycle conflict")
    return result


def initialize_projection(session: Session, version: str, expected: int = 0) -> int:
    """Initialize metadata explicitly; caller owns transaction and validation."""
    return _change(
        session, expected, "uninitialized", state="ready", active_version=_version(version)
    )


def begin_transition(session: Session, expected: int, candidate: str) -> int:
    return begin_guarded_transition(session, expected, candidate)


def cancel_transition(session: Session, expected: int) -> int:
    """Never exit maintenance while ownership or writer outcomes remain unresolved."""
    row = session.execute(
        select(ProjectionControl).where(ProjectionControl.id == 1).with_for_update(nowait=True)
    ).scalar_one_or_none()
    if row is None or row.state != "transition" or row.generation != expected:
        raise ProjectionConflict("projection transition conflict")
    if session.get(ProjectionTransitionOwner, 1) is not None:
        raise ProjectionConflict("transition owner requires explicit recovery")
    pending = session.execute(
        select(ProjectionWriter.id)
        .where(ProjectionWriter.status.in_(("admitted", "unknown")))
        .limit(1)
    ).first()
    if pending is not None:
        raise ProjectionConflict("unresolved projection writer")
    return _change(session, expected, "transition", state="ready", candidate_version=None)


def admit_writer(session: Session, expected: int, kind: str):
    """Caller commits admission before any external mutation; no lease expiry."""
    if kind not in {"postgres", "redis"}:
        raise ValueError("invalid_writer_kind")
    row = session.execute(
        select(ProjectionControl).where(ProjectionControl.id == 1).with_for_update(nowait=True)
    ).scalar_one_or_none()
    if row is None or row.state != "ready" or row.generation != expected:
        raise ProjectionConflict("writer admission unavailable")
    writer = ProjectionWriter(control_id=1, generation=expected, kind=kind, status="admitted")
    session.add(writer)
    session.flush()
    return writer.id


def finish_writer(session: Session, writer_id, *, outcome: str):
    """Unknown external results remain durable until explicit reconciliation."""
    if outcome not in {"completed", "unknown"}:
        raise ValueError("invalid_writer_outcome")
    row = session.execute(
        select(ProjectionWriter)
        .where(ProjectionWriter.id == writer_id)
        .with_for_update(nowait=True)
    ).scalar_one_or_none()
    if row is None or row.status != "admitted":
        raise ProjectionConflict("writer completion conflict")
    row.status = outcome


def begin_guarded_transition(session: Session, expected: int, candidate: str):
    """Lock control row and refuse transition while any writer is unresolved."""
    row = session.execute(
        select(ProjectionControl).where(ProjectionControl.id == 1).with_for_update(nowait=True)
    ).scalar_one_or_none()
    if row is None or row.state != "ready" or row.generation != expected:
        raise ProjectionConflict("projection transition conflict")
    pending = session.execute(
        select(ProjectionWriter.id)
        .where(ProjectionWriter.status.in_(("admitted", "unknown")))
        .limit(1)
    ).first()
    if pending is not None:
        raise ProjectionConflict("unresolved projection writer")
    return _change(
        session, expected, "ready", state="transition", candidate_version=_version(candidate)
    )


def claim_transition_owner(session: Session, generation: int, candidate: str, owner_token: str):
    """Claim an unowned transition. Persist and commit before any external work."""
    from uuid import UUID

    token = str(UUID(owner_token))
    row = session.execute(
        select(ProjectionControl).where(ProjectionControl.id == 1).with_for_update(nowait=True)
    ).scalar_one_or_none()
    if (
        row is None
        or row.state != "transition"
        or row.generation != generation
        or row.candidate_version != _version(candidate)
        or row.active_version == candidate
    ):
        raise ProjectionConflict("candidate transition unavailable")
    if session.get(ProjectionTransitionOwner, 1) is not None:
        raise ProjectionConflict("transition already owned")
    pending = session.execute(
        select(ProjectionWriter.id)
        .where(ProjectionWriter.status.in_(("admitted", "unknown")))
        .limit(1)
    ).first()
    if pending is not None:
        raise ProjectionConflict("unresolved projection writer")
    session.add(ProjectionTransitionOwner(control_id=1, generation=generation, owner_token=token))
    session.flush()


def admit_candidate_writer(session: Session, generation: int, candidate: str, owner_token: str):
    """Admit one candidate writer only under the exact owned transition."""
    from uuid import UUID

    token = str(UUID(owner_token))
    row = session.execute(
        select(ProjectionControl).where(ProjectionControl.id == 1).with_for_update(nowait=True)
    ).scalar_one_or_none()
    owner = session.get(ProjectionTransitionOwner, 1)
    if (
        row is None
        or row.state != "transition"
        or row.generation != generation
        or row.candidate_version != _version(candidate)
        or row.active_version == candidate
        or owner is None
        or owner.generation != generation
        or owner.owner_token != token
    ):
        raise ProjectionConflict("candidate writer admission unavailable")
    pending = session.execute(
        select(ProjectionWriter.id)
        .where(ProjectionWriter.status.in_(("admitted", "unknown")))
        .limit(1)
    ).first()
    if pending is not None:
        raise ProjectionConflict("unresolved projection writer")
    writer = ProjectionWriter(control_id=1, generation=generation, kind="redis", status="admitted")
    session.add(writer)
    session.flush()
    return writer.id
