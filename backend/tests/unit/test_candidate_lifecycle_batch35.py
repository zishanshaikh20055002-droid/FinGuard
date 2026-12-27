"""Candidate lifecycle remains unsupported in the fixed baseline."""

from unittest.mock import Mock
from uuid import uuid4

import pytest

from app.features.redis_store import FENCED_REBUILD_SCRIPT, RedisFeatureStore


def test_candidate_lifecycle_fence_precedes_writes():
    assert FENCED_REBUILD_SCRIPT.index("GET") < FENCED_REBUILD_SCRIPT.index("SADD")
    store = RedisFeatureStore.__new__(RedisFeatureStore)
    store._fenced_rebuild = Mock()
    with pytest.raises(RuntimeError, match="projection_rebuild_unavailable"):
        store.coordinated_rebuild_lifecycle("candidate", 4, str(uuid4()), "begin")
    store._fenced_rebuild.assert_not_called()
