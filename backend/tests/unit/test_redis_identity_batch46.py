from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest
from pydantic import ValidationError

from app.core.config import Settings
from app.features import provisioning, service
from app.features.redis_acl import render_acl


def urls():
    return dict(
        redis_url="redis://finguard_reader:reader_secret_123456789012345@127.0.0.1/0",
        redis_writer_url="redis://finguard_writer:writer_secret_123456789012345@127.0.0.1/0",
        redis_provisioning_url="redis://finguard_provisioner:provision_secret_123456789012345@127.0.0.1/0",
    )


def test_required_identities_and_no_shared_fallback():
    with pytest.raises(ValidationError):
        Settings(_env_file=None, redis_url=urls()["redis_url"])
    bad = urls()
    bad["redis_writer_url"] = bad["redis_url"]
    with pytest.raises(ValidationError):
        Settings(_env_file=None, **bad)
    assert Settings(_env_file=None, **urls()).redis_writer_url == urls()["redis_writer_url"]


def test_actual_factory_selects_distinct_connections(monkeypatch):
    calls = []
    store = Mock()
    monkeypatch.setattr(service, "_redis_store", lambda url: calls.append(url) or store)
    settings = Settings(_env_file=None, **urls())
    assert service.feature_store(settings) is store
    assert service.feature_store(settings, role="writer") is store
    assert service.feature_store(settings, role="provisioner") is store
    assert calls == [settings.redis_url, settings.redis_writer_url, settings.redis_provisioning_url]
    assert store.initialize_active.call_count == 2


def test_provisioning_entrypoint_uses_provisioner(monkeypatch):
    store = Mock()
    calls = []
    monkeypatch.setattr(
        service, "feature_store", lambda settings, *, role: calls.append(role) or store
    )
    monkeypatch.setattr(
        provisioning, "initialize_fresh_projection", lambda factory, supplied, *, schema: supplied
    )
    assert provisioning.initialize_from_settings(Mock(), Mock(), schema="test") is store
    assert calls == ["provisioner"]


def test_reader_does_not_write_cache():
    store = Mock()
    store.active_version.return_value = "v1"
    store.bounded_historical_events.return_value = ([], 0)
    store.account_last_update.return_value = None
    store.get_metrics.return_value = {}
    settings = SimpleNamespace(projection_authoritative_mode=False, feature_freshness_seconds=120)
    service.get_account_features(store, uuid4(), "INR", datetime.now(UTC), settings)
    store.store_features.assert_not_called()


def test_acl_disables_default_and_separates_key_access():
    passwords = ["r" * 32, "w" * 32, "p" * 32]
    acl = render_acl(
        reader_password=passwords[0],
        writer_password=passwords[1],
        provisioner_password=passwords[2],
    )
    assert "user default off" in acl
    assert all(password not in acl for password in passwords)
    writer = next(line for line in acl.splitlines() if line.startswith("user finguard_writer"))
    assert "%R~finguard:features:control:*" in writer
    assert "%RW~finguard:features:v1:*" in writer
    assert "+set" not in writer and "+acl" not in writer
    with pytest.raises(ValueError):
        render_acl(
            reader_password=passwords[0],
            writer_password=passwords[0],
            provisioner_password=passwords[2],
        )


def test_switching_still_disabled():
    from app.features.historical import rebuild_projection

    with pytest.raises(RuntimeError, match="projection_rebuild_unavailable"):
        rebuild_projection(None, None, "v2")
