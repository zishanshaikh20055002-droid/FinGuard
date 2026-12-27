"""Validated offline inference; deliberately disconnected from transaction services."""

from __future__ import annotations

import hashlib
import math
import statistics
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from app.ml.features import FEATURE_NAMES, FEATURE_SCHEMA_VERSION, validate_feature_schema


@dataclass(frozen=True)
class OfflineFraudScore:
    probability: float
    model_name: str
    model_version: str
    feature_schema_version: str
    scored_at: datetime
    explanation: dict[str, Any]


def validate_vector(values: Mapping[str, object]) -> list[float]:
    if tuple(values.keys()) != FEATURE_NAMES:
        raise ValueError("feature names, missing values, unexpected values, or order mismatch")
    output: list[float] = []
    for name in FEATURE_NAMES:
        value = values[name]
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"invalid feature type: {name}")
        numeric = float(value)
        if not math.isfinite(numeric):
            raise ValueError(f"non-finite feature: {name}")
        output.append(numeric)
    return output


class OfflineFraudModel:
    def __init__(self, estimator: Any, *, name: str, version: str, feature_names=FEATURE_NAMES):
        self.feature_names = validate_feature_schema(feature_names)
        if not name or not version:
            raise ValueError("model name and version are required")
        if not hasattr(estimator, "predict_proba"):
            raise ValueError("model must provide predict_proba")
        self.estimator = estimator
        self.name, self.version = name, version

    def score(self, values: Mapping[str, object]) -> OfflineFraudScore:
        vector = validate_vector(values)
        probability = float(self.estimator.predict_proba([vector])[0][1])
        if not math.isfinite(probability) or not 0 <= probability <= 1:
            raise ValueError("model returned invalid probability")
        return OfflineFraudScore(
            probability,
            self.name,
            self.version,
            FEATURE_SCHEMA_VERSION,
            datetime.now(UTC),
            {"explanation_status": "offline_model_score; no causal attribution"},
        )

    def score_batch(self, vectors: Sequence[Mapping[str, object]]) -> list[OfflineFraudScore]:
        if not vectors:
            raise ValueError("batch must not be empty")
        matrix = [validate_vector(vector) for vector in vectors]
        probabilities = self.estimator.predict_proba(matrix)
        if len(probabilities) != len(matrix):
            raise ValueError("model returned an unexpected batch size")
        timestamp = datetime.now(UTC)
        results = []
        for probability_row in probabilities:
            probability = float(probability_row[1])
            if not math.isfinite(probability) or not 0 <= probability <= 1:
                raise ValueError("model returned invalid probability")
            results.append(
                OfflineFraudScore(
                    probability,
                    self.name,
                    self.version,
                    FEATURE_SCHEMA_VERSION,
                    timestamp,
                    {"explanation_status": "offline_model_score; no causal attribution"},
                )
            )
        return results


def benchmark_inference(
    model: OfflineFraudModel,
    vector: Mapping[str, object],
    *,
    batch_sizes: tuple[int, ...] = (1, 32, 256),
    repeats: int = 20,
) -> dict[str, dict[str, float]]:
    if repeats < 2 or not batch_sizes or any(size < 1 for size in batch_sizes):
        raise ValueError("benchmark requires positive batch sizes and at least two repeats")
    report = {}
    for size in batch_sizes:
        batch = [vector] * size
        model.score_batch(batch)  # warm-up
        samples = []
        for _ in range(repeats):
            start = time.perf_counter()
            model.score_batch(batch)
            samples.append((time.perf_counter() - start) * 1000)
        ordered = sorted(samples)
        report[str(size)] = {
            "latency_ms_p50": statistics.median(ordered),
            "latency_ms_p95": ordered[min(len(ordered) - 1, int(len(ordered) * 0.95))],
            "rows_per_second_mean": size * 1000 / statistics.mean(ordered),
            "repeats": float(repeats),
        }
    return report


def load_artifact(path: Path, *, expected_sha256: str) -> OfflineFraudModel:
    """Load only an explicitly hash-pinned local artifact with matching schema metadata."""
    from io import BytesIO

    import joblib  # optional dependency; artifacts are trusted local research outputs only

    # Only trusted operator-pinned local artifacts. Read once to bind validation to use.
    if str(path).startswith(("//", "\\")) or path.is_symlink() or not path.is_file():
        raise ValueError("trusted local artifact required")
    data = path.read_bytes()
    actual = hashlib.sha256(data).hexdigest()
    if actual != expected_sha256:
        raise ValueError("model artifact hash mismatch")
    payload = joblib.load(BytesIO(data))
    if (
        not isinstance(payload, dict)
        or payload.get("feature_schema_version") != FEATURE_SCHEMA_VERSION
    ):
        raise ValueError("unsupported model feature schema")
    if tuple(payload.get("feature_names", ())) != FEATURE_NAMES:
        raise ValueError("model feature ordering mismatch")
    if payload.get("model_version") != "1.0.0":
        raise ValueError("unsupported model version")
    return OfflineFraudModel(
        payload["estimator"],
        name=payload["model_name"],
        version=payload["model_version"],
        feature_names=payload["feature_names"],
    )
