from uuid import uuid4

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.features.projection_control import (
    ProjectionConflict,
    admit_candidate_writer,
    admit_writer,
    begin_transition,
    claim_transition_owner,
    initialize_projection,
)
from app.models.projection_control import ProjectionControl
from app.models.projection_transition_owner import ProjectionTransitionOwner
from app.models.projection_writer import ProjectionWriter


def test_candidate_scoped_owner_and_generation():
    engine = create_engine("sqlite://")
    for model in (ProjectionControl, ProjectionWriter, ProjectionTransitionOwner):
        model.__table__.create(engine)
    with Session(engine) as s, s.begin():
        s.add(ProjectionControl(id=1, generation=0, state="uninitialized"))
    owner = str(uuid4())
    with Session(engine) as s, s.begin():
        initialize_projection(s, "v1")
        generation = begin_transition(s, 1, "v2")
        claim_transition_owner(s, generation, "v2", owner)
        with pytest.raises(ProjectionConflict):
            admit_writer(s, generation, "redis")
        for candidate, token, gen in [
            ("v1", owner, generation),
            ("v2", str(uuid4()), generation),
            ("v2", owner, generation - 1),
        ]:
            with pytest.raises(ProjectionConflict):
                admit_candidate_writer(s, gen, candidate, token)
        assert admit_candidate_writer(s, generation, "v2", owner)
        with pytest.raises(ProjectionConflict):
            admit_candidate_writer(s, generation, "v2", owner)
    engine.dispose()
