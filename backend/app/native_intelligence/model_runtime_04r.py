"""Safe JSON test-double registry for optional shadow inference."""

from __future__ import annotations

import hashlib
import json
import math
import os
import time
from dataclasses import asdict, dataclass
from pathlib import Path

FORMAT = "finguard-test-arithmetic-json-v1"
DOMAIN = "native_financial"


@dataclass(frozen=True)
class ModelManifest:
    identity: str
    version: str
    domain: str
    feature_schema: str
    artifact_name: str
    artifact_sha256: str
    artifact_format: str
    training_provenance: str
    evaluation_provenance: str
    qualification: str
    approval: str
    output_semantics: str
    missing_policy: str
    runtime_dependency: str = "python-stdlib"


@dataclass(frozen=True)
class FeatureInput:
    domain: str
    schema: str
    values: dict[str, int | float | None]
    complete: bool


@dataclass(frozen=True)
class ShadowOutput:
    model_identity: str
    model_version: str
    value: float | None
    semantics: str
    status: str
    inference_ms: float


class ModelRegistry:
    def __init__(self, root: Path) -> None:
        self.root = root.resolve(strict=True)
        self.manifest_path = self.root / "manifest.json"
        self.active_path = self.root / "active.json"

    @staticmethod
    def _write_json(path: Path, value: dict) -> None:
        staged = path.with_suffix(path.suffix + ".tmp")
        staged.write_text(json.dumps(value, sort_keys=True), encoding="utf-8")
        os.replace(staged, path)

    def _artifact(self, manifest: ModelManifest) -> dict:
        if manifest.domain != DOMAIN or manifest.artifact_format != FORMAT:
            raise ValueError("unsupported domain or artifact format")
        if Path(manifest.artifact_name).name != manifest.artifact_name:
            raise ValueError("artifact must be a basename")
        path = (self.root / manifest.artifact_name).resolve(strict=True)
        if path.parent != self.root or path.suffix != ".json":
            raise ValueError("untrusted artifact path or format")
        with path.open("rb") as source:
            raw = source.read(16385)
        if len(raw) > 16384 or hashlib.sha256(raw).hexdigest() != manifest.artifact_sha256:
            raise ValueError("artifact size or hash differs")
        artifact = json.loads(raw)
        if set(artifact) != {"operation", "feature_names"} or artifact["operation"] != "sum":
            raise ValueError("unsupported test artifact")
        names = artifact["feature_names"]
        if (
            not isinstance(names, list)
            or not names
            or len(names) > 16
            or any(type(x) is not str or not x for x in names)
            or len(set(names)) != len(names)
        ):
            raise ValueError("invalid feature names")
        return artifact

    def register(self, manifest: ModelManifest) -> None:
        self._artifact(manifest)
        if not manifest.identity or not manifest.version or not manifest.feature_schema:
            raise ValueError("identity, version and schema required")
        if manifest.qualification != "engineering_fixture" or manifest.approval not in {
            "disabled",
            "shadow_test",
        }:
            raise ValueError("unqualified activation request")
        if (
            manifest.missing_policy not in {"reject", "zero"}
            or manifest.output_semantics != "engineering_test_sum_not_risk"
        ):
            raise ValueError("unsupported output contract")
        self._write_json(self.manifest_path, asdict(manifest))

    def manifest(self) -> ModelManifest:
        manifest = ModelManifest(**json.loads(self.manifest_path.read_text(encoding="utf-8")))
        self._artifact(manifest)
        return manifest

    def activate_test(self) -> None:
        manifest = self.manifest()
        if manifest.approval != "shadow_test" or manifest.qualification != "engineering_fixture":
            raise ValueError("unqualified activation request")
        self._write_json(
            self.active_path, {"identity": manifest.identity, "version": manifest.version}
        )

    def disable(self) -> None:
        self.active_path.unlink(missing_ok=True)

    def infer(self, feature: FeatureInput) -> ShadowOutput:
        began = time.perf_counter_ns()
        manifest = self.manifest()
        if feature.domain != manifest.domain or feature.schema != manifest.feature_schema:
            raise ValueError("model domain or feature schema mismatch")
        if not feature.complete:
            raise ValueError("incomplete feature input")
        if not self.active_path.exists():
            return ShadowOutput(
                manifest.identity,
                manifest.version,
                None,
                manifest.output_semantics,
                "disabled",
                0.0,
            )
        active = json.loads(self.active_path.read_text(encoding="utf-8"))
        if active != {"identity": manifest.identity, "version": manifest.version}:
            raise ValueError("active configuration mismatch")
        names = self._artifact(manifest)["feature_names"]
        if set(feature.values) != set(names):
            raise ValueError("feature names mismatch")
        values = []
        for name in names:
            value = feature.values[name]
            if value is None and manifest.missing_policy == "zero":
                value = 0
            if type(value) not in {int, float} or not math.isfinite(value):
                raise ValueError("missing or nonfinite model input")
            values.append(float(value))
        return ShadowOutput(
            manifest.identity,
            manifest.version,
            math.fsum(values),
            manifest.output_semantics,
            "shadow_test",
            (time.perf_counter_ns() - began) / 1e6,
        )


def isolated_shadow(registry: ModelRegistry, feature: FeatureInput) -> ShadowOutput:
    """A failing optional component never raises into the caller's financial path."""
    try:
        return registry.infer(feature)
    except (ValueError, OSError, KeyError, TypeError, json.JSONDecodeError):
        return ShadowOutput(
            "unavailable", "unknown", None, "engineering_test_sum_not_risk", "unavailable", 0.0
        )
