from uuid import uuid4

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.features.projection_control import (
    ProjectionConflict,
    admit_writer,
    begin_guarded_transition,
    finish_writer,
    initialize_projection,
)
from app.features.redis_fence_foundation import RedisFenceFoundation
from app.models.projection_control import ProjectionControl
from app.models.projection_writer import ProjectionWriter


def test_admission_and_unresolved_writer():
    engine = create_engine("sqlite://")
    ProjectionControl.__table__.create(engine)
    ProjectionWriter.__table__.create(engine)
    with Session(engine) as s, s.begin():
        s.add(ProjectionControl(id=1, generation=0, state="uninitialized"))
    with Session(engine) as s, s.begin():
        initialize_projection(s, "v1")
        with pytest.raises(ProjectionConflict):
            admit_writer(s, 0, "redis")
        writer = admit_writer(s, 1, "redis")
        with pytest.raises(ProjectionConflict):
            begin_guarded_transition(s, 1, "v2")
        finish_writer(s, writer, outcome="unknown")
        with pytest.raises(ProjectionConflict):
            begin_guarded_transition(s, 1, "v2")
    engine.dispose()


def test_completed_writer_allows_guarded_transition():
    engine = create_engine("sqlite://")
    ProjectionControl.__table__.create(engine)
    ProjectionWriter.__table__.create(engine)
    with Session(engine) as s, s.begin():
        s.add(ProjectionControl(id=1, generation=0, state="uninitialized"))
    with Session(engine) as s, s.begin():
        initialize_projection(s, "v1")
        writer = admit_writer(s, 1, "postgres")
        finish_writer(s, writer, outcome="completed")
        s.flush()
        assert begin_guarded_transition(s, 1, "v2") == 2
        with pytest.raises(ProjectionConflict):
            admit_writer(s, 1, "redis")
    engine.dispose()


def test_fence_interface_validation_and_transport_failure():
    class Client:
        def register_script(self, script):
            def call(**kwargs):
                raise TimeoutError("ambiguous")

            return call

    f = RedisFenceFoundation(Client())
    with pytest.raises(ValueError, match="regression"):
        f.advance("v1", 2, 1)
    with pytest.raises(TimeoutError, match="ambiguous"):
        f.record("v1", 1, str(uuid4()), "a" * 64)
