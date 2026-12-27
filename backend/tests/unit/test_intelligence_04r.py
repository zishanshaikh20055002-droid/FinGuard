import hashlib
import json

import pytest

from app.native_intelligence.descriptive_04r import explanations
from app.native_intelligence.model_runtime_04r import (
    DOMAIN,
    FORMAT,
    FeatureInput,
    ModelManifest,
    ModelRegistry,
    isolated_shadow,
)
from app.native_intelligence.registry import Thresholds


def test_explanation_uses_exact_feature_thresholds():
    features = {
        "source_out_count_30d": 5,
        "source_amount_ratio_30d": 3.5,
        "source_out_count_1h": 3,
        "source_out_1h_vs_30d_hourly_rate": 3.2,
        "source_pair_count_30d": 0,
        "destination_in_amount_minor_24h": 100000,
    }
    active = {
        name: True
        for name in (
            "large_relative_amount",
            "rapid_repetition",
            "velocity_spike",
            "new_counterparty",
            "high_incoming_24h",
        )
    }
    result = explanations(
        amount_minor=500,
        features=features,
        indicators=active,
        completeness="provisional_no_watermark",
    )
    assert len(result) == 5 and all(row["triggered"] for row in result)
    assert result[0]["threshold"] == Thresholds().large_amount_ratio
    assert result[0]["current_amount_minor"] == 500
    assert result[0]["historical_support_30d"] == 5
    active["rapid_repetition"] = False
    with pytest.raises(ValueError, match="indicator does not match"):
        explanations(
            amount_minor=500,
            features=features,
            indicators=active,
            completeness="provisional_no_watermark",
        )


def test_safe_shadow_lifecycle_restart_rollback_and_fail_closed(tmp_path):
    raw = json.dumps({"operation": "sum", "feature_names": ["x", "y"]}).encode()
    (tmp_path / "fixture.json").write_bytes(raw)
    digest = hashlib.sha256(raw).hexdigest()

    def manifest(version="1", sha=digest, approval="shadow_test", domain=DOMAIN):
        return ModelManifest(
            "test-arithmetic",
            version,
            domain,
            "fixture-v1",
            "fixture.json",
            sha,
            FORMAT,
            "engineering-fixture",
            "engineering-test",
            "engineering_fixture",
            approval,
            "engineering_test_sum_not_risk",
            "reject",
        )

    registry = ModelRegistry(tmp_path)
    registry.register(manifest())
    feature = FeatureInput(DOMAIN, "fixture-v1", {"x": 2, "y": 3}, True)
    assert registry.infer(feature).status == "disabled"
    registry.activate_test()
    assert registry.infer(feature).value == 5
    assert ModelRegistry(tmp_path).infer(feature).value == 5
    with pytest.raises(ValueError, match="domain"):
        registry.infer(FeatureInput("handbook", "fixture-v1", feature.values, True))
    with pytest.raises(ValueError, match="feature"):
        registry.infer(FeatureInput(DOMAIN, "wrong", feature.values, True))
    registry.register(manifest("2"))
    assert isolated_shadow(registry, feature).status == "unavailable"
    registry.register(manifest("1"))
    assert registry.infer(feature).value == 5
    registry.disable()
    assert registry.infer(feature).status == "disabled"
    with pytest.raises(ValueError, match="unqualified"):
        registry.register(manifest(approval="production"))
    with pytest.raises(ValueError, match="hash"):
        registry.register(manifest(sha="0" * 64))
    (tmp_path / "fixture.json").write_text("{}")
    assert isolated_shadow(registry, feature).status == "unavailable"
