"""Synthetic account freshness regression; no database or Redis connection."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

from app.features import routes
from app.features.fake_store import FakeFeatureStore
from app.features.schemas import FeatureEvent
from app.features.service import feature_health, get_account_features


def fixture_store():
    store = FakeFeatureStore()
    source, destination, other = uuid4(), uuid4(), uuid4()
    now = datetime.now(UTC)
    event = FeatureEvent(
        event_id=uuid4(),
        occurred_at=now - timedelta(seconds=2),
        source_account_id=source,
        destination_account_id=destination,
        amount_minor=100,
        currency="INR",
    )
    store.apply_event(event, "synthetic", "v1")
    return store, source, destination, other, now


def result(store, account):
    return get_account_features(
        store,
        account,
        "INR",
        datetime.now(UTC),
        SimpleNamespace(feature_freshness_seconds=60),
        "v1",
    )


def test_recent_account_watermark_is_fresh():
    store, source, _, _, _ = fixture_store()
    assert result(store, source).freshness == "fresh"


def test_stale_account_watermark_remains_stale_with_recent_global():
    store, source, _, _, now = fixture_store()
    store._account_updates[("v1", source, "INR")] = now - timedelta(seconds=120)
    assert result(store, source).freshness == "stale"


def test_missing_account_with_recent_global_is_unknown_regression():
    store, _, _, other, _ = fixture_store()
    found = result(store, other)
    assert found.freshness == "unknown"
    assert found.freshness_seconds is None and found.last_projection_update is None
    assert found.values["total_transaction_count_7d"] == 0


def test_both_missing_are_unknown():
    found = result(FakeFeatureStore(), uuid4())
    assert found.freshness == "unknown" and found.last_projection_update is None


def test_missing_account_metadata_despite_existing_event_is_unknown():
    store, source, _, _, _ = fixture_store()
    del store._account_updates[("v1", source, "INR")]
    found = result(store, source)
    assert found.values["total_transaction_count_7d"] == 1
    assert found.freshness == "unknown"


def test_other_account_update_does_not_mark_unprocessed_account_fresh():
    store, source, _, other, _ = fixture_store()
    assert result(store, source).freshness == "fresh"
    assert result(store, other).freshness == "unknown"
    assert feature_health(store, SimpleNamespace(feature_freshness_seconds=60))["status"] == "ready"


def test_global_stale_still_degrades_existing_account():
    store, source, _, _, now = fixture_store()
    store._metrics["v1"]["last_projection_update"] = now - timedelta(seconds=120)
    assert result(store, source).freshness == "stale"


def test_route_serializes_unknown_without_fallback(monkeypatch):
    store, _, _, other, _ = fixture_store()
    monkeypatch.setattr(routes, "_authorized", lambda user: None)
    monkeypatch.setattr(routes, "_require_store", lambda settings: store)
    session = SimpleNamespace(get=lambda model, ident: SimpleNamespace(id=ident, currency="INR"))
    response = routes.read_account_features(
        other, object(), session, SimpleNamespace(feature_freshness_seconds=60), datetime.now(UTC)
    )
    assert response["freshness"] == "unknown"
    assert response["last_projection_update"] is None and response["freshness_seconds"] is None


def test_http_response_preserves_unknown_for_authorized_analyst(monkeypatch):
    from fastapi.testclient import TestClient

    from app.auth.dependencies import get_current_user
    from app.core.config import get_settings
    from app.db.session import get_db_session
    from app.main import app

    store, _, _, other, _ = fixture_store()
    monkeypatch.setattr(routes, "_require_store", lambda settings: store)
    session = SimpleNamespace(get=lambda model, ident: SimpleNamespace(id=ident, currency="INR"))
    app.dependency_overrides[get_current_user] = lambda: SimpleNamespace(role="analyst")
    app.dependency_overrides[get_db_session] = lambda: session
    app.dependency_overrides[get_settings] = lambda: SimpleNamespace(feature_freshness_seconds=60)
    try:
        response = TestClient(app).get(f"/api/v1/features/accounts/{other}")
    finally:
        app.dependency_overrides.clear()
    assert response.status_code == 200
    assert response.json()["freshness"] == "unknown"
    assert response.json()["last_projection_update"] is None
