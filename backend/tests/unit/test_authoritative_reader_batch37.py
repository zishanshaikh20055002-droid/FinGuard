from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from app.features import service
from app.features.projection_control import ProjectionUnavailable


def test_authoritative_reader_uses_control_metadata(monkeypatch):
    session = object()
    monkeypatch.setattr(
        service, "resolve_active_version", lambda value: "verified-v2" if value is session else None
    )
    assert (
        service.resolve_feature_version(
            SimpleNamespace(projection_authoritative_mode=True), session
        )
        == "verified-v2"
    )


def test_authoritative_reader_rejects_missing_metadata(monkeypatch):
    monkeypatch.setattr(
        service, "resolve_active_version", Mock(side_effect=ProjectionUnavailable("missing"))
    )
    with pytest.raises(service.FeatureUnavailable):
        service.resolve_feature_version(
            SimpleNamespace(projection_authoritative_mode=True), object()
        )


def test_authoritative_reader_never_uses_redis_fallback():
    with pytest.raises(service.FeatureUnavailable):
        service.resolve_feature_version(SimpleNamespace(projection_authoritative_mode=True), None)


def test_authoritative_reader_rejects_unsafe_state(monkeypatch):
    monkeypatch.setattr(
        service, "resolve_active_version", Mock(side_effect=ProjectionUnavailable("transition"))
    )
    with pytest.raises(service.FeatureUnavailable):
        service.resolve_feature_version(
            SimpleNamespace(projection_authoritative_mode=True), object()
        )


def test_supported_reader_requires_authoritative_version():
    from datetime import UTC, datetime
    from uuid import uuid4

    store = Mock()
    settings = SimpleNamespace(projection_authoritative_mode=True)
    with pytest.raises(service.FeatureUnavailable):
        service.get_account_features(store, uuid4(), "USD", datetime.now(UTC), settings)
    store.active_version.assert_not_called()
    store.bounded_historical_events.assert_not_called()


def test_authoritative_store_does_not_initialize_redis_active(monkeypatch):
    store = Mock()
    monkeypatch.setattr(service, "_redis_store", lambda url: store)
    settings = SimpleNamespace(
        redis_url="test",
        redis_writer_url=None,
        redis_provisioning_url=None,
        projection_authoritative_mode=True,
    )
    assert service.feature_store(settings) is store
    store.initialize_active.assert_not_called()


def test_authoritative_health_never_resolves_redis_active():
    store = Mock()
    result = service.feature_health(store, SimpleNamespace(projection_authoritative_mode=True))
    assert result["status"] == "degraded"
    store.active_version.assert_not_called()


def test_supported_writer_rejects_authoritative_mode_before_store(monkeypatch):
    from app.features import consumer

    monkeypatch.setattr(
        consumer, "get_settings", lambda: SimpleNamespace(projection_authoritative_mode=True)
    )
    monkeypatch.setattr(
        consumer, "feature_store", Mock(side_effect=AssertionError("store accessed"))
    )
    with pytest.raises(RuntimeError, match="authoritative_projection_writer_unqualified"):
        consumer.run()
