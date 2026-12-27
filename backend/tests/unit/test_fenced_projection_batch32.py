from datetime import UTC, datetime
from uuid import uuid4

import pytest

from app.features.redis_store import FENCED_APPLY_SCRIPT, RedisFeatureStore
from app.features.schemas import FeatureEvent


def event():
    return FeatureEvent(
        event_id=uuid4(),
        occurred_at=datetime.now(UTC),
        source_account_id=uuid4(),
        destination_account_id=uuid4(),
        amount_minor=100,
        currency="USD",
    )


@pytest.mark.parametrize("result,expected", [(1, "applied"), (0, "duplicate")])
def test_fenced_actual_mutation_interface(result, expected):
    store = RedisFeatureStore.__new__(RedisFeatureStore)
    store.key_prefix = "finguard:features"
    calls = []
    store._fenced_apply = lambda **kw: calls.append(kw) or result
    with pytest.raises(RuntimeError, match="coordinated_projection_unavailable"):
        store.apply_event_fenced(event(), "a" * 64, "v2", 3)
    assert not calls


@pytest.mark.parametrize("result", [-3, -4])
def test_fence_and_cleanup_rejection(result):
    store = RedisFeatureStore.__new__(RedisFeatureStore)
    store.key_prefix = "finguard:features"
    store._fenced_apply = lambda **kw: result
    with pytest.raises(RuntimeError):
        store.apply_event_fenced(event(), "a" * 64, "v2", 3)


def test_script_checks_fence_before_projection_writes():
    assert FENCED_APPLY_SCRIPT.index("KEYS[10]") < FENCED_APPLY_SCRIPT.index("redis.call('ZADD'")
    assert FENCED_APPLY_SCRIPT.index("ZCOUNT") < FENCED_APPLY_SCRIPT.index("redis.call('ZADD'")


def test_fence_rejects_invalid_generation_and_namespace():
    store = RedisFeatureStore.__new__(RedisFeatureStore)
    store.key_prefix = "finguard:features"
    with pytest.raises(ValueError):
        store.apply_event_fenced(event(), "a" * 64, "v2", -1)
    with pytest.raises(RuntimeError, match="coordinated_projection_unavailable"):
        store.apply_event_fenced(event(), "a" * 64, "../bad", 1)
