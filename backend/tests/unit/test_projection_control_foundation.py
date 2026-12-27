import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.features.projection_control import (
    ProjectionConflict,
    ProjectionUnavailable,
    begin_transition,
    cancel_transition,
    initialize_projection,
    read_projection,
    resolve_active_version,
)
from app.models.projection_control import ProjectionControl
from app.models.projection_transition_owner import ProjectionTransitionOwner
from app.models.projection_writer import ProjectionWriter


@pytest.fixture
def engine():
    e = create_engine("sqlite://")
    ProjectionControl.__table__.create(e)
    ProjectionWriter.__table__.create(e)
    ProjectionTransitionOwner.__table__.create(e)
    with Session(e) as session, session.begin():
        session.add(ProjectionControl(id=1, generation=0, state="uninitialized"))
    yield e
    e.dispose()


def test_initialization_and_authoritative_resolution(engine):
    with Session(engine) as session, session.begin():
        with pytest.raises(ProjectionUnavailable):
            resolve_active_version(session)
        assert initialize_projection(session, "v1") == 1
        assert resolve_active_version(session) == "v1"
    with Session(engine) as session:
        assert read_projection(session).generation == 1


def test_conflict_and_transition(engine):
    with Session(engine) as session, session.begin():
        initialize_projection(session, "v1")
        with pytest.raises(ProjectionConflict):
            initialize_projection(session, "v2")
        assert begin_transition(session, 1, "v2") == 2
        with pytest.raises(ProjectionUnavailable):
            resolve_active_version(session)
        with pytest.raises(ProjectionConflict):
            begin_transition(session, 1, "v3")
        assert cancel_transition(session, 2) == 3
        assert resolve_active_version(session) == "v1"


def test_rollback_preserves_generation(engine):
    with Session(engine) as session:
        initialize_projection(session, "v1")
        session.rollback()
    with Session(engine) as session:
        assert read_projection(session).generation == 0
        with pytest.raises(ProjectionUnavailable):
            resolve_active_version(session)


def test_missing_metadata_fails_closed(engine):
    ProjectionControl.__table__.drop(engine)
    with Session(engine) as session, pytest.raises(ProjectionUnavailable):
        resolve_active_version(session)


def test_cancel_refuses_owned_transition(engine):
    from uuid import uuid4

    with Session(engine) as session, session.begin():
        initialize_projection(session, "v1")
        generation = begin_transition(session, 1, "v2")
        session.add(
            ProjectionTransitionOwner(control_id=1, generation=generation, owner_token=str(uuid4()))
        )
        session.flush()
        with pytest.raises(ProjectionConflict, match="owner"):
            cancel_transition(session, generation)
        assert read_projection(session).state == "transition"
