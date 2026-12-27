from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from pydantic import ValidationError

from app.core.config import Settings
from app.features.consumer import FeatureProjectionConsumer
from app.features.historical import rebuild_projection
from app.features.redis_store import APPLY_SCRIPT, RedisFeatureStore


def test_only_fixed_configuration_allowed():
    with pytest.raises(ValidationError):
        Settings(feature_projection_version="v2")
    with pytest.raises(ValidationError):
        Settings(projection_authoritative_mode=True)


def test_missing_conflicting_and_building_state_rejected():
    store = RedisFeatureStore.__new__(RedisFeatureStore)
    store.key_prefix = "test"
    store.client = Mock()
    for active, building in [(None, 0), ("v2", 0), ("v1", 1)]:
        store.client.get.return_value = active
        store.client.scard.return_value = building
        with pytest.raises(RuntimeError, match="fixed_projection"):
            store.active_version()
    store.client.get.return_value = "v1"
    store.client.scard.return_value = 0
    assert store.write_versions() == ["v1"]
    store.client.set.assert_not_called()


def test_mutation_script_guards_control_before_first_write():
    assert APPLY_SCRIPT.index("ARGV[11]") < APPLY_SCRIPT.index("redis.call('ZADD'")
    assert APPLY_SCRIPT.index("ARGV[12]") < APPLY_SCRIPT.index("redis.call('ZADD'")


def test_rebuild_and_coordinated_worker_are_disabled():
    with pytest.raises(RuntimeError, match="projection_rebuild_unavailable"):
        rebuild_projection(None, None, "v2")
    with pytest.raises(RuntimeError, match="coordinated_projection_unavailable"):
        FeatureProjectionConsumer(SimpleNamespace(), coordinated=True)


def test_direct_redis_activation_is_disabled():
    store = RedisFeatureStore.__new__(RedisFeatureStore)
    with pytest.raises(RuntimeError, match="projection_activation_unavailable"):
        store.activate("v2")
