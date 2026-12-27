"""Controlled, leakage-safe candidate comparison for FinGuard 010B-02.

This runner evaluates four fixed classifiers on the accepted 010B temporal folds.
It deliberately does not select thresholds, calibrate probabilities, or inspect
the prohibited post-step-631 partition.
"""

# Summary markdown contains naturally long, rendered prose and table rows.
# ruff: noqa: E501

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import os
import platform
import statistics
import subprocess
import tempfile
import time
import uuid
from datetime import UTC, datetime
from importlib.metadata import version
from pathlib import Path
from typing import Any

import numpy as np
from sklearn.dummy import DummyClassifier
from sklearn.ensemble import GradientBoostingClassifier
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    average_precision_score,
    brier_score_loss,
    log_loss,
    precision_recall_curve,
    roc_auc_score,
)
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from app.ml import experiment_010b as temporal
from app.ml.features import FEATURE_NAMES, FEATURE_SCHEMA_VERSION

EXPERIMENT_ROOT = temporal.EXPERIMENT_ROOT
OUTPUT_ROOT = EXPERIMENT_ROOT / "model-comparison"
BASELINE_ROOT = temporal.PROJECT_ROOT / "artifacts" / "fraud-baseline" / "run-20261101T000000Z"
FROZEN_MODEL_HASHES = {
    "dummy_prevalence.joblib": "c07bf8095bebdbb7598897444f99926a35b1d579af1d6044f129c74b1feacaed",
    "logistic_regression.joblib": "b84e4c288cd0575b939df276e49b14d29bab58a11e1df65e4de52c7caf2b0c02",
    "gradient_boosting.joblib": "cedd98e163888e2d0b5d25787a85029e1b077eb3639e733bf4ac1892989a6187",
}
EXPECTED_FEATURES = (
    "transaction_amount_sim_units",
    "source_outgoing_count_60m",
    "source_outgoing_amount_60m_sim_units",
    "source_outgoing_amount_24h_sim_units",
    "source_outgoing_amount_7d_sim_units",
    "source_average_outgoing_amount_24h_sim_units",
    "source_maximum_outgoing_amount_24h_sim_units",
    "source_unique_counterparties_24h",
    "source_transaction_amount_variance_7d_sim_units_squared",
    "source_total_transaction_count_7d",
    "destination_incoming_count_60m",
    "destination_incoming_amount_60m_sim_units",
    "destination_incoming_amount_24h_sim_units",
    "destination_total_transaction_count_7d",
)
RECALL_LEVELS = (0.50, 0.80, 0.90)
ALERT_FRACTIONS = (0.001, 0.005, 0.01, 0.02)
QUANTILES = (0.0, 0.01, 0.05, 0.25, 0.50, 0.75, 0.95, 0.99, 1.0)
CANDIDATES = (
    ("A", "prior_dummy", "fold-specific training prevalence reference"),
    ("B", "logistic_unweighted", "unweighted logistic regression"),
    ("C", "logistic_balanced", "original balanced logistic regression"),
    ("D", "gradient_boosting", "bounded gradient boosting"),
)
EXPECTED_FIT_PAIRS = tuple(
    (fold, candidate_id) for fold in (1, 2, 3) for _, candidate_id, _ in CANDIDATES
)


class ExperimentIntegrityError(RuntimeError):
    """Raised when frozen inputs or accepted protocol evidence do not match."""


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _write_artifact_hash_manifest() -> None:
    output_files = sorted(
        path
        for path in OUTPUT_ROOT.rglob("*")
        if path.is_file() and path.name != "experiment-artifact-hashes.json"
    )
    source_files = [
        temporal.PROJECT_ROOT / "backend" / "app" / "ml" / "experiment_010b02.py",
        temporal.PROJECT_ROOT / "backend" / "tests" / "unit" / "test_ml_010b02.py",
    ]
    files = [*output_files, *(path for path in source_files if path.is_file())]
    hashes = {path.relative_to(temporal.PROJECT_ROOT).as_posix(): _sha256(path) for path in files}
    _atomic_json(
        OUTPUT_ROOT / "experiment-artifact-hashes.json",
        {"algorithm": "SHA-256", "hashes": hashes},
    )


def _atomic_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=f".{path.name}.", delete=False) as f:
        temp = Path(f.name)
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(temp, path)


def _atomic_json(path: Path, value: Any) -> None:
    def json_safe(item: Any) -> Any:
        if isinstance(item, float) and not math.isfinite(item):
            return "NaN" if math.isnan(item) else ("Infinity" if item > 0 else "-Infinity")
        if isinstance(item, np.generic):
            return json_safe(item.item())
        if isinstance(item, dict):
            return {str(key): json_safe(val) for key, val in item.items()}
        if isinstance(item, (list, tuple)):
            return [json_safe(val) for val in item]
        return item

    _atomic_bytes(
        path,
        (json.dumps(json_safe(value), indent=2, sort_keys=True, allow_nan=False) + "\n").encode(),
    )


def _atomic_csv(path: Path, header: list[str], rows: list[dict[str, Any]]) -> None:
    from io import StringIO

    output = StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=header, extrasaction="ignore")
    writer.writeheader()
    writer.writerows(rows)
    _atomic_bytes(path, output.getvalue().encode("utf-8"))


def _atomic_npz(path: Path, **arrays: np.ndarray) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        dir=path.parent, prefix=f".{path.name}.", suffix=".npz", delete=False
    ) as f:
        temp = Path(f.name)
    try:
        np.savez_compressed(temp, **arrays)
        os.replace(temp, path)
    finally:
        temp.unlink(missing_ok=True)


def _verify_frozen_baselines() -> dict[str, str]:
    actual = {}
    for filename, expected in FROZEN_MODEL_HASHES.items():
        path = BASELINE_ROOT / filename
        digest = _sha256(path)
        if digest != expected:
            raise ExperimentIntegrityError(f"frozen 010A model hash mismatch: {filename}")
        actual[filename] = digest
    manifest = json.loads((BASELINE_ROOT / "training-config.json").read_text(encoding="utf-8"))
    schema = json.loads((BASELINE_ROOT / "feature-schema.json").read_text(encoding="utf-8"))
    if schema.get("schema_version") != FEATURE_SCHEMA_VERSION:
        raise ExperimentIntegrityError("frozen 010A feature schema version changed")
    if tuple(schema.get("ordered_features", ())) != EXPECTED_FEATURES:
        raise ExperimentIntegrityError("frozen 010A feature order changed")
    if tuple(manifest.get("feature_order", ())) != EXPECTED_FEATURES:
        raise ExperimentIntegrityError("frozen 010A training feature order changed")
    if manifest.get("random_seed") != temporal.RANDOM_SEED:
        raise ExperimentIntegrityError("frozen 010A random seed changed")
    audit_root = BASELINE_ROOT / "audit-010A-2R"
    audit_hashes_path = audit_root / "audit-artifact-hashes.json"
    audit_hashes = json.loads(audit_hashes_path.read_text(encoding="utf-8"))
    if not isinstance(audit_hashes, dict) or not audit_hashes:
        raise ExperimentIntegrityError("frozen 010A audit hash manifest is invalid")
    for relative, expected in audit_hashes.items():
        path = (audit_root / relative).resolve()
        if audit_root.resolve() not in path.parents:
            raise ExperimentIntegrityError("010A audit manifest path escapes its namespace")
        if not path.is_file() or _sha256(path) != expected:
            raise ExperimentIntegrityError(f"frozen 010A audit artifact changed: {relative}")
    return actual


def _baseline_estimator_parameters() -> dict[str, dict[str, Any]]:
    """Load frozen joblib artifacts solely to verify actual persisted estimator settings."""
    import joblib

    params: dict[str, dict[str, Any]] = {}
    for name, filename in (
        ("logistic_regression", "logistic_regression.joblib"),
        ("gradient_boosting", "gradient_boosting.joblib"),
        ("dummy_prevalence", "dummy_prevalence.joblib"),
    ):
        artifact = joblib.load(BASELINE_ROOT / filename)
        estimator = artifact.get("estimator") if isinstance(artifact, dict) else None
        if estimator is None or tuple(artifact.get("feature_names", ())) != EXPECTED_FEATURES:
            raise ExperimentIntegrityError(f"invalid frozen estimator artifact: {filename}")
        params[name] = estimator.get_params(deep=True)
    expected = {
        "logistic_regression": {
            "logisticregression__solver": "lbfgs",
            "logisticregression__C": 1.0,
            "logisticregression__max_iter": 500,
            "logisticregression__random_state": temporal.RANDOM_SEED,
            "logisticregression__class_weight": "balanced",
        },
        "gradient_boosting": {
            "gradientboostingclassifier__loss": "log_loss",
            "gradientboostingclassifier__n_estimators": 100,
            "gradientboostingclassifier__learning_rate": 0.05,
            "gradientboostingclassifier__max_depth": 3,
            "gradientboostingclassifier__max_leaf_nodes": 15,
            "gradientboostingclassifier__subsample": 0.8,
            "gradientboostingclassifier__random_state": temporal.RANDOM_SEED,
        },
        "dummy_prevalence": {"dummyclassifier__strategy": "prior"},
    }
    for model_name, checks in expected.items():
        for key, value in checks.items():
            if params[model_name].get(key) != value:
                raise ExperimentIntegrityError(
                    f"frozen 010A estimator setting mismatch: {model_name}.{key}"
                )
    return params


def _verify_accepted_010b01() -> dict[str, str]:
    hashes_path = OUTPUT_ROOT.parent / "dry-run" / "final" / "evidence-hashes.json"
    manifest = json.loads(hashes_path.read_text(encoding="utf-8"))
    hashes = manifest.get("hashes", {})
    expected_paths = (
        "backend/app/ml/experiment_010b.py",
        "backend/app/ml/features.py",
        "backend/tests/unit/test_ml_010b.py",
    )
    verified: dict[str, str] = {}
    for relative in expected_paths:
        expected = hashes.get(relative)
        path = temporal.PROJECT_ROOT / relative
        if not expected or not path.is_file() or _sha256(path) != expected:
            raise ExperimentIntegrityError(f"accepted 010B-01 source changed: {relative}")
        verified[relative] = expected
    return verified


def _serializable_baseline_parameters(
    baseline_parameters: dict[str, dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    return {
        model_name: {
            key: value
            for key, value in parameters.items()
            if "__" in key and isinstance(value, (str, int, float, bool, type(None), np.generic))
        }
        for model_name, parameters in baseline_parameters.items()
    }


def verify_inputs() -> dict[str, Any]:
    """Run every pre-fit integrity gate. No model fit occurs in this function."""
    if tuple(FEATURE_NAMES) != EXPECTED_FEATURES or len(FEATURE_NAMES) != 14:
        raise ExperimentIntegrityError("accepted 14-feature order does not match 010A")
    temporal.verify_accepted_protocol_artifacts()
    accepted_sources = _verify_accepted_010b01()
    baseline_hashes = _verify_frozen_baselines()
    baseline_parameters = _baseline_estimator_parameters()
    dataset = temporal.load_frozen_development_dataset()
    temporal.validate_descriptor(dataset.descriptor)
    folds = temporal.build_fold_definitions(dataset)
    protocol = temporal._load_protocol()
    if len(folds) != 3 or len(protocol.get("folds", [])) != 3:
        raise ExperimentIntegrityError("accepted protocol must have exactly three folds")
    for fold, expected in zip(folds, temporal.EXPECTED_FOLDS, strict=True):
        actual = (
            fold.train_start,
            fold.train_end_exclusive,
            fold.validation_start,
            fold.validation_end_exclusive,
        )
        if actual != expected or actual[3] > temporal.MAX_ELIGIBLE_STEP + 1:
            raise ExperimentIntegrityError("fold boundary violates accepted temporal protocol")
        if {r.row_number for r in fold.train_rows} & {r.row_number for r in fold.validation_rows}:
            raise ExperimentIntegrityError("training and validation source identities overlap")
    if dataset.descriptor.max_step != 631 or dataset.descriptor.partition != "development":
        raise ExperimentIntegrityError("development data boundary does not match accepted protocol")
    return {
        "dataset": dataset,
        "folds": folds,
        "baseline_model_sha256": baseline_hashes,
        "baseline_estimator_parameters": baseline_parameters,
        "accepted_010b01_source_sha256": accepted_sources,
        "protocol_artifact_count": 13,
        "feature_schema_version": FEATURE_SCHEMA_VERSION,
        "feature_names": list(FEATURE_NAMES),
        "test_partition_rows_materialized": 0,
        "max_step_materialized": dataset.descriptor.max_step,
    }


def _pipeline_for(candidate_id: str) -> Pipeline:
    if candidate_id == "A":
        return Pipeline(
            [
                ("imputer", SimpleImputer(strategy="median")),
                (
                    "classifier",
                    DummyClassifier(strategy="prior", random_state=temporal.RANDOM_SEED),
                ),
            ]
        )
    if candidate_id in ("B", "C"):
        return Pipeline(
            [
                ("imputer", SimpleImputer(strategy="median")),
                ("scaler", StandardScaler()),
                (
                    "classifier",
                    LogisticRegression(
                        class_weight=None if candidate_id == "B" else "balanced",
                        max_iter=500,
                        random_state=temporal.RANDOM_SEED,
                    ),
                ),
            ]
        )
    if candidate_id == "D":
        return Pipeline(
            [
                ("imputer", SimpleImputer(strategy="median")),
                (
                    "classifier",
                    GradientBoostingClassifier(
                        learning_rate=0.05,
                        max_leaf_nodes=15,
                        random_state=temporal.RANDOM_SEED,
                        subsample=0.8,
                    ),
                ),
            ]
        )
    raise ValueError(f"unknown candidate {candidate_id}")


def _public_configuration(
    candidate_id: str, baseline_params: dict[str, dict[str, Any]]
) -> dict[str, Any]:
    estimator = _pipeline_for(candidate_id)
    raw = estimator.get_params(deep=True)
    params = {}
    for key, value in raw.items():
        if "__" not in key:
            continue
        if isinstance(value, float) and math.isnan(value):
            params[key] = "NaN"
        elif value is None or isinstance(value, (str, int, float, bool)):
            params[key] = value
    result: dict[str, Any] = {
        "pipeline_parameters": params,
        "preprocessing": ["median_imputer"]
        + (["standard_scaler"] if candidate_id in ("B", "C") else []),
        "random_seed": temporal.RANDOM_SEED,
        "reference_frozen_010a_parameters": candidate_id in ("B", "C", "D"),
    }
    if candidate_id == "D":
        result["sample_weight"] = "n/(2*class_count), exactly as frozen 010A training source"
    if candidate_id == "B":
        result["contrast_to_frozen_baseline"] = "class_weight=None only"
    if candidate_id == "C":
        result["class_weight"] = "balanced"
    if candidate_id in ("B", "C"):
        frozen = baseline_params["logistic_regression"]
        for key in (
            "logisticregression__solver",
            "logisticregression__C",
            "logisticregression__max_iter",
            "logisticregression__random_state",
        ):
            if (
                result["pipeline_parameters"].get(f"classifier__{key.split('__', 1)[1]}")
                != frozen[key]
            ):
                raise ExperimentIntegrityError(
                    f"logistic configuration differs from frozen 010A: {key}"
                )
    if candidate_id == "D":
        frozen = baseline_params["gradient_boosting"]
        for key in (
            "gradientboostingclassifier__loss",
            "gradientboostingclassifier__n_estimators",
            "gradientboostingclassifier__max_depth",
            "gradientboostingclassifier__learning_rate",
            "gradientboostingclassifier__max_leaf_nodes",
            "gradientboostingclassifier__subsample",
            "gradientboostingclassifier__random_state",
        ):
            actual_key = f"classifier__{key.split('__', 1)[1]}"
            if result["pipeline_parameters"].get(actual_key) != frozen[key]:
                raise ExperimentIntegrityError(
                    f"gradient boosting configuration differs from frozen 010A: {key}"
                )
    return result


def _class_weights(y: np.ndarray) -> np.ndarray:
    positive = int(np.count_nonzero(y == 1))
    negative = int(np.count_nonzero(y == 0))
    if positive == 0 or negative == 0:
        raise ValueError("gradient boosting training labels must contain both classes")
    n = len(y)
    return np.where(y == 1, n / (2 * positive), n / (2 * negative)).astype(np.float64)


def validate_fit_execution(fit_log: list[dict[str, Any]]) -> None:
    """Reject missing, duplicate, reordered, or failed estimator executions."""
    actual_pairs = tuple((entry.get("fold_id"), entry.get("candidate")) for entry in fit_log)
    if actual_pairs != EXPECTED_FIT_PAIRS or len(fit_log) != 12:
        raise ExperimentIntegrityError(
            "execution log does not contain the exact serial 12-fit matrix"
        )
    if any(entry.get("status") != "completed" for entry in fit_log):
        raise ExperimentIntegrityError("one or more candidate fits did not complete")
    if any(
        not math.isfinite(float(entry.get("duration_seconds", float("nan"))))
        or entry["duration_seconds"] < 0
        for entry in fit_log
    ):
        raise ExperimentIntegrityError("execution log contains invalid fit durations")


def _positive_probabilities(estimator: Pipeline, x: np.ndarray) -> np.ndarray:
    classes = np.asarray(estimator.named_steps["classifier"].classes_)
    matches = np.flatnonzero(classes == 1)
    if len(matches) != 1:
        raise ValueError("candidate estimator has no unique positive class 1")
    probabilities = np.asarray(estimator.predict_proba(x)[:, int(matches[0])], dtype=np.float64)
    if probabilities.shape != (len(x),) or not np.isfinite(probabilities).all():
        raise ValueError("candidate emitted non-finite or misaligned probabilities")
    if np.any(probabilities < 0) or np.any(probabilities > 1):
        raise ValueError("candidate probabilities must be in [0,1]")
    return probabilities


def _precision_at_recall(
    y: np.ndarray, precision: np.ndarray, recall: np.ndarray
) -> dict[str, float | None]:
    result: dict[str, float | None] = {}
    for requested in RECALL_LEVELS:
        eligible = precision[recall >= requested]
        result[f"recall_{requested:.2f}"] = float(np.max(eligible)) if eligible.size else None
    return result


def _recall_at_alert_fraction(y: np.ndarray, probabilities: np.ndarray) -> dict[str, float | None]:
    positives = int(np.count_nonzero(y == 1))
    result: dict[str, float | None] = {}
    if positives == 0:
        return {f"alert_fraction_{f:.3f}": None for f in ALERT_FRACTIONS}
    for fraction in ALERT_FRACTIONS:
        k = max(1, math.ceil(len(y) * fraction))
        result[f"alert_fraction_{fraction:.3f}"] = float(
            np.count_nonzero(y[np.argsort(probabilities)[-k:]] == 1) / positives
        )
    return result


def evaluate_predictions(y: np.ndarray, probabilities: np.ndarray) -> dict[str, Any]:
    """Compute ranking and raw probability diagnostics without a decision threshold."""
    y = np.asarray(y, dtype=np.int8)
    probabilities = np.asarray(probabilities, dtype=np.float64)
    if y.ndim != 1 or probabilities.shape != y.shape or not len(y):
        raise ValueError("labels and probabilities must be aligned nonempty vectors")
    if not np.isin(y, (0, 1)).all() or not np.isfinite(probabilities).all():
        raise ValueError("labels must be binary and probabilities finite")
    if np.any((probabilities < 0) | (probabilities > 1)) or len(np.unique(y)) != 2:
        raise ValueError("probabilities must be bounded and labels must include both classes")
    precision, recall, thresholds = precision_recall_curve(y, probabilities)
    prevalence = float(np.mean(y))
    return {
        "samples": int(len(y)),
        "fraud_count": int(np.count_nonzero(y)),
        "legitimate_count": int(len(y) - np.count_nonzero(y)),
        "fraud_prevalence": prevalence,
        "average_precision": float(average_precision_score(y, probabilities)),
        "roc_auc": float(roc_auc_score(y, probabilities)),
        "brier_score": float(brier_score_loss(y, probabilities)),
        "log_loss": float(log_loss(y, probabilities, labels=[0, 1])),
        "probability_mean": float(np.mean(probabilities)),
        "probability_median": float(np.median(probabilities)),
        "probability_std": float(np.std(probabilities)),
        "probability_quantiles": {str(q): float(np.quantile(probabilities, q)) for q in QUANTILES},
        "precision_at_recall": _precision_at_recall(y, precision, recall),
        "recall_at_alert_fraction": _recall_at_alert_fraction(y, probabilities),
        "precision_recall_curve_points": int(len(thresholds) + 1),
        "precision_recall_curve_in_prediction_archive": True,
    }


def _environment() -> dict[str, Any]:
    result: dict[str, Any] = {
        "python": platform.python_version(),
        "scikit_learn": version("scikit-learn"),
        "numpy": np.__version__,
        "pandas": version("pandas"),
        "cpu_model": platform.processor() or "unavailable",
        "logical_cores": os.cpu_count(),
        "physical_cores": None,
        "ram_total_bytes": None,
        "peak_rss_bytes_reliably_available": False,
    }
    # Windows APIs provide these without installing packages.
    if os.name == "nt":
        try:
            import ctypes
            from ctypes import wintypes

            class MemoryStatus(ctypes.Structure):
                _fields_ = [
                    ("dwLength", wintypes.DWORD),
                    ("dwMemoryLoad", wintypes.DWORD),
                    ("ullTotalPhys", ctypes.c_ulonglong),
                    ("ullAvailPhys", ctypes.c_ulonglong),
                    ("ullTotalPageFile", ctypes.c_ulonglong),
                    ("ullAvailPageFile", ctypes.c_ulonglong),
                    ("ullTotalVirtual", ctypes.c_ulonglong),
                    ("ullAvailVirtual", ctypes.c_ulonglong),
                    ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
                ]

            status = MemoryStatus()
            status.dwLength = ctypes.sizeof(status)
            if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
                result["ram_total_bytes"] = int(status.ullTotalPhys)
        except (AttributeError, OSError):
            pass
        try:
            result["physical_cores"] = int(
                subprocess.check_output(
                    [
                        "powershell.exe",
                        "-NoLogo",
                        "-NoProfile",
                        "-NonInteractive",
                        "-Command",
                        "(Get-CimInstance Win32_Processor | Measure-Object -Property NumberOfCores -Sum).Sum",
                    ],
                    text=True,
                    timeout=10,
                    stderr=subprocess.DEVNULL,
                ).strip()
            )
        except (OSError, subprocess.SubprocessError, ValueError):
            pass
    return result


def _peak_process_rss_bytes() -> int | None:
    """Read Windows peak working set through the OS API when available."""
    if os.name != "nt":
        return None
    try:
        import ctypes
        from ctypes import wintypes

        class ProcessMemoryCounters(ctypes.Structure):
            _fields_ = [
                ("cb", wintypes.DWORD),
                ("PageFaultCount", wintypes.DWORD),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t),
                ("PeakPagefileUsage", ctypes.c_size_t),
            ]

        counters = ProcessMemoryCounters()
        counters.cb = ctypes.sizeof(counters)
        process = ctypes.windll.kernel32.GetCurrentProcess()
        ok = ctypes.windll.psapi.GetProcessMemoryInfo(process, ctypes.byref(counters), counters.cb)
        return int(counters.PeakWorkingSetSize) if ok else None
    except (AttributeError, OSError):
        return None


def _iso_now() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def run_experiment(*, overwrite: bool = False) -> dict[str, Any]:
    """Run exact 12-fit comparison serially and atomically persist evidence."""
    if OUTPUT_ROOT.exists() and any(OUTPUT_ROOT.iterdir()) and not overwrite:
        raise FileExistsError(f"refusing to overwrite existing comparison: {OUTPUT_ROOT}")
    integrity = verify_inputs()
    dataset = integrity.pop("dataset")
    folds = integrity.pop("folds")
    baselines = integrity["baseline_estimator_parameters"]
    x_by_row = temporal._feature_map(dataset)
    fit_log: list[dict[str, Any]] = []
    fold_results: list[dict[str, Any]] = []
    prediction_paths: list[Path] = []
    env = _environment()

    for fold in folds:
        train_feature_names, x_train = temporal._matrix(fold.train_rows, x_by_row, FEATURE_NAMES)
        validation_feature_names, x_val = temporal._matrix(
            fold.validation_rows, x_by_row, FEATURE_NAMES
        )
        if train_feature_names != tuple(FEATURE_NAMES) or validation_feature_names != tuple(
            FEATURE_NAMES
        ):
            raise ExperimentIntegrityError("feature order changed during fold matrix construction")
        y_train = np.asarray([row.label for row in fold.train_rows], dtype=np.int8)
        y_val = np.asarray([row.label for row in fold.validation_rows], dtype=np.int8)
        if x_train.shape[1] != 14 or x_val.shape[1] != 14:
            raise ExperimentIntegrityError("feature matrix ordering/dimension check failed")
        if len(y_train) != len(fold.train_rows) or len(y_val) != len(fold.validation_rows):
            raise ExperimentIntegrityError("feature-label alignment failed")
        fold_record: dict[str, Any] = {
            "fold_id": fold.fold_id,
            "boundaries": {
                "training": [fold.train_start, fold.train_end_exclusive],
                "validation": [fold.validation_start, fold.validation_end_exclusive],
            },
            "training": {
                "rows": int(len(y_train)),
                "fraud_count": int(np.count_nonzero(y_train)),
                "legitimate_count": int(len(y_train) - np.count_nonzero(y_train)),
                "prevalence": float(np.mean(y_train)),
            },
            "validation": {
                "rows": int(len(y_val)),
                "fraud_count": int(np.count_nonzero(y_val)),
                "legitimate_count": int(len(y_val) - np.count_nonzero(y_val)),
                "prevalence": float(np.mean(y_val)),
            },
            "training_validation_row_identity_disjoint": True,
            "candidates": {},
        }
        archive: dict[str, np.ndarray] = {
            "row_identifiers": np.asarray(
                [r.row_number for r in fold.validation_rows], dtype=np.int64
            ),
            "labels": y_val.astype(np.int8),
            "dataset_sha256": np.asarray(temporal.DATASET_SHA256),
            "feature_schema_version": np.asarray(FEATURE_SCHEMA_VERSION),
            "feature_names": np.asarray(FEATURE_NAMES, dtype="U80"),
            "fold_id": np.asarray(fold.fold_id, dtype=np.int8),
            "training_boundaries": np.asarray(
                [fold.train_start, fold.train_end_exclusive], dtype=np.int64
            ),
            "validation_boundaries": np.asarray(
                [fold.validation_start, fold.validation_end_exclusive], dtype=np.int64
            ),
            "positive_class": np.asarray(1, dtype=np.int8),
            "row_identity_sha256": np.asarray(fold.validation_identity_sha256),
        }
        for code, candidate_id, description in CANDIDATES:
            estimator = _pipeline_for(code)
            preprocessing_identity = uuid.uuid4().hex
            config = _public_configuration(code, baselines)
            config_fingerprint = hashlib.sha256(
                json.dumps(config, sort_keys=True, separators=(",", ":")).encode()
            ).hexdigest()
            start = _iso_now()
            started = time.perf_counter()
            fit_status = "running"
            failure: str | None = None
            try:
                if code == "D":
                    estimator.fit(
                        x_train, y_train, classifier__sample_weight=_class_weights(y_train)
                    )
                else:
                    estimator.fit(x_train, y_train)
                probabilities = _positive_probabilities(estimator, x_val)
                fit_status = "completed"
            except Exception as exc:
                fit_status = "failed"
                failure = f"{type(exc).__name__}: {exc}"
                end = _iso_now()
                fit_log.append(
                    {
                        "fit_number": len(fit_log) + 1,
                        "candidate": candidate_id,
                        "candidate_code": code,
                        "fold_id": fold.fold_id,
                        "status": fit_status,
                        "start_time_utc": start,
                        "end_time_utc": end,
                        "duration_seconds": time.perf_counter() - started,
                        "configuration_fingerprint": config_fingerprint,
                        "preprocessing_identity": preprocessing_identity,
                        "failure": failure,
                    }
                )
                _atomic_json(
                    OUTPUT_ROOT / "training-execution-log.json",
                    {
                        "status": "incomplete",
                        "completed_fit_count": len(fit_log) - 1,
                        "expected_fit_count": 12,
                        "fits": fit_log,
                    },
                )
                raise
            end = _iso_now()
            duration = time.perf_counter() - started
            fit_log.append(
                {
                    "fit_number": len(fit_log) + 1,
                    "candidate": candidate_id,
                    "candidate_code": code,
                    "fold_id": fold.fold_id,
                    "status": fit_status,
                    "start_time_utc": start,
                    "end_time_utc": end,
                    "duration_seconds": duration,
                    "configuration": config,
                    "configuration_fingerprint": config_fingerprint,
                    "preprocessing_identity": preprocessing_identity,
                    "preprocessing_fit_partition": "training",
                    "preprocessing_transform_validation_only": True,
                    "training_row_identity_sha256": fold.train_identity_sha256,
                    "validation_row_identity_sha256": fold.validation_identity_sha256,
                    "sample_weight": "balanced (frozen 010A behavior)" if code == "D" else None,
                }
            )
            metrics = evaluate_predictions(y_val, probabilities)
            fold_record["candidates"][candidate_id] = {
                "candidate_code": code,
                "description": description,
                "configuration": config,
                "configuration_fingerprint": config_fingerprint,
                "preprocessing_identity": preprocessing_identity,
                "metrics": metrics,
                "fit_duration_seconds": duration,
            }
            archive[f"probabilities_{candidate_id}"] = probabilities
            archive[f"candidate_identity_{candidate_id}"] = np.asarray(candidate_id)
            precision, recall, thresholds = precision_recall_curve(y_val, probabilities)
            archive[f"pr_precision_{candidate_id}"] = precision
            archive[f"pr_recall_{candidate_id}"] = recall
            archive[f"pr_thresholds_{candidate_id}"] = thresholds
            archive[f"config_fingerprint_{candidate_id}"] = np.asarray(config_fingerprint)

            _atomic_npz(
                OUTPUT_ROOT / "predictions" / f"incomplete-fold-{fold.fold_id:02d}.npz",
                **archive,
            )
            _atomic_json(
                OUTPUT_ROOT / "training-execution-log.json",
                {
                    "status": "in_progress",
                    "completed_fit_count": len(fit_log),
                    "expected_fit_count": 12,
                    "serial_execution": True,
                    "fits": fit_log,
                },
            )

        path = OUTPUT_ROOT / "predictions" / f"fold-{fold.fold_id:02d}-predictions.npz"
        _atomic_npz(path, **archive)
        (OUTPUT_ROOT / "predictions" / f"incomplete-fold-{fold.fold_id:02d}.npz").unlink(
            missing_ok=True
        )
        prediction_paths.append(path)
        fold_record["prediction_archive"] = path.relative_to(temporal.PROJECT_ROOT).as_posix()
        fold_record["prediction_archive_sha256"] = _sha256(path)
        fold_results.append(fold_record)
        _atomic_json(OUTPUT_ROOT / "fold-results" / f"fold-{fold.fold_id:02d}.json", fold_record)
        _atomic_json(
            OUTPUT_ROOT / "training-execution-log.json",
            {
                "status": "in_progress",
                "completed_fit_count": len(fit_log),
                "expected_fit_count": 12,
                "fits": fit_log,
            },
        )

    validate_fit_execution(fit_log)
    env["peak_rss_bytes"] = _peak_process_rss_bytes()
    env["peak_rss_bytes_reliably_available"] = env["peak_rss_bytes"] is not None

    aggregate: dict[str, Any] = {}
    comparison_rows: list[dict[str, Any]] = []
    for code, candidate_id, description in CANDIDATES:
        metrics_by_fold = [f["candidates"][candidate_id]["metrics"] for f in fold_results]
        candidate_summary: dict[str, Any] = {
            "candidate_code": code,
            "description": description,
            "folds": [],
            "cross_fold": {},
        }
        for f in fold_results:
            metric = f["candidates"][candidate_id]["metrics"]
            row = {
                "candidate": candidate_id,
                "candidate_code": code,
                "fold_id": f["fold_id"],
                "training_rows": f["training"]["rows"],
                "validation_rows": f["validation"]["rows"],
                "prevalence": metric["fraud_prevalence"],
                "average_precision": metric["average_precision"],
                "roc_auc": metric["roc_auc"],
                "brier_score": metric["brier_score"],
                "log_loss": metric["log_loss"],
            }
            comparison_rows.append(row)
            candidate_summary["folds"].append(row)
        for key in ("average_precision", "roc_auc", "brier_score", "log_loss", "fraud_prevalence"):
            values = [m[key] for m in metrics_by_fold]
            candidate_summary["cross_fold"][key] = {
                "mean": float(statistics.fmean(values)),
                "sample_standard_deviation": float(statistics.stdev(values)),
                "minimum": float(min(values)),
                "maximum": float(max(values)),
                "per_fold": values,
                "interpretation": "unweighted macro summary of three dependent temporal folds; not pooled",
            }
        aggregate[candidate_id] = candidate_summary

    comparison = {
        "experiment_id": "010B-02",
        "status": "completed",
        "candidate_fit_count": len(fit_log),
        "candidate_count": 4,
        "fold_count": 3,
        "estimator_fit_count": 12,
        "threshold_selection_performed": False,
        "calibration_fitted": False,
        "independent_generalization_claim": False,
        "candidates": aggregate,
        "fold_validation_prevalence": [f["validation"]["prevalence"] for f in fold_results],
    }
    _atomic_json(OUTPUT_ROOT / "candidate-comparison.json", comparison)
    csv_rows = comparison_rows + [
        {
            "candidate": name,
            "candidate_code": value["candidate_code"],
            "fold_id": "macro_mean",
            "training_rows": None,
            "validation_rows": None,
            "prevalence": value["cross_fold"]["fraud_prevalence"]["mean"],
            "average_precision": value["cross_fold"]["average_precision"]["mean"],
            "roc_auc": value["cross_fold"]["roc_auc"]["mean"],
            "brier_score": value["cross_fold"]["brier_score"]["mean"],
            "log_loss": value["cross_fold"]["log_loss"]["mean"],
        }
        for name, value in aggregate.items()
    ]
    _atomic_csv(
        OUTPUT_ROOT / "candidate-comparison.csv",
        [
            "candidate",
            "candidate_code",
            "fold_id",
            "training_rows",
            "validation_rows",
            "prevalence",
            "average_precision",
            "roc_auc",
            "brier_score",
            "log_loss",
        ],
        csv_rows,
    )

    config_doc = {
        "experiment_id": "010B-02",
        "execution_mode": "serial_cpu",
        "random_seed": temporal.RANDOM_SEED,
        "dataset_sha256": temporal.DATASET_SHA256,
        "max_step": 631,
        "feature_schema_version": FEATURE_SCHEMA_VERSION,
        "ordered_features": list(FEATURE_NAMES),
        "candidate_fit_count": 12,
        "candidate_count": 4,
        "fold_count": 3,
        "threshold_selection": False,
        "calibration": False,
        "candidates": [
            {
                "code": c,
                "id": n,
                "description": d,
                "configuration": fold_results[0]["candidates"][n]["configuration"],
            }
            for c, n, d in CANDIDATES
        ],
        "fold_boundaries": [f["boundaries"] for f in fold_results],
    }
    _atomic_json(OUTPUT_ROOT / "experiment-config.json", config_doc)
    provenance = {
        "pre_fit_integrity_checks": {
            k: v for k, v in integrity.items() if k not in ("baseline_estimator_parameters",)
        },
        "baseline_estimator_parameters_verified_from_frozen_joblib": {
            name: {k: v for k, v in params.items() if "__" in k}
            for name, params in baselines.items()
        },
        "dataset_row_identity_sha256": temporal._row_identity_fingerprint(dataset.rows),
        "folds": [
            {
                "fold_id": f.fold_id,
                "training_row_identity_sha256": f.train_identity_sha256,
                "validation_row_identity_sha256": f.validation_identity_sha256,
                "training_validation_disjoint": True,
            }
            for f in folds
        ],
        "feature_construction": "existing app.ml.features.generate_features; causal complete-step buffering",
        "candidate_fits": fit_log,
        "test_partition_rows_materialized": 0,
        "maximum_step_materialized": dataset.descriptor.max_step,
        "threshold_selection_performed": False,
        "probability_calibration_performed": False,
        "pooled_out_of_time_metrics_computed": False,
    }
    _atomic_json(OUTPUT_ROOT / "evaluation-provenance.json", provenance)
    _atomic_json(
        OUTPUT_ROOT / "training-execution-log.json",
        {
            "status": "completed",
            "completed_fit_count": len(fit_log),
            "expected_fit_count": 12,
            "serial_execution": True,
            "fits": fit_log,
        },
    )
    _atomic_json(OUTPUT_ROOT / "compute-environment.json", env)
    (OUTPUT_ROOT / "model-artifacts").mkdir(parents=True, exist_ok=True)
    _atomic_bytes(
        OUTPUT_ROOT / "tests" / "execution-acceptance.txt",
        b"Experiment completion checks passed: 12/12 fits; 4 candidates x 3 folds; step 632 excluded.\n",
    )
    summary = _render_summary(fold_results, aggregate, fit_log, env)
    _atomic_bytes(OUTPUT_ROOT / "experiment-summary.md", summary.encode("utf-8"))

    _write_artifact_hash_manifest()
    return {
        "status": "completed",
        "fit_count": 12,
        "output_root": OUTPUT_ROOT.relative_to(temporal.PROJECT_ROOT).as_posix(),
        "folds": len(folds),
        "candidates": len(CANDIDATES),
        "peak_rss_bytes": env.get("peak_rss_bytes"),
    }


def _render_summary(
    folds: list[dict[str, Any]],
    aggregate: dict[str, Any],
    fit_log: list[dict[str, Any]],
    env: dict[str, Any],
) -> str:
    lines = [
        "# FinGuard 010B-02 candidate comparison",
        "",
        "**Exploratory development comparison only. This does not establish independent generalization or authorize transaction integration.**",
        "",
        "## Protocol and integrity",
        "",
        f"- Four fixed candidates x three accepted expanding folds: **{len(fit_log)}/12 fits completed serially on CPU**.",
        f"- Dataset SHA-256: `{temporal.DATASET_SHA256}`; development steps 1–631 only; no test rows materialized.",
        f"- Feature schema: `{FEATURE_SCHEMA_VERSION}` with 14 ordered features from the accepted generator.",
        "- Threshold selection and calibration: **not performed**. No pooled metric or winner selection.",
        "",
        "## Fold results",
        "",
        "Each validation prevalence differs substantially, so AP values must be read with the prevalence column. Earlier validation windows enter later training windows under the accepted expanding protocol.",
        "",
        "| Candidate | Fold | Train rows | Validation rows | Fraud prevalence | AP | ROC-AUC | Brier | Log loss |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for fold in folds:
        for _code, candidate_id, _ in CANDIDATES:
            m = fold["candidates"][candidate_id]["metrics"]
            lines.append(
                f"| {candidate_id} | {fold['fold_id']} | {fold['training']['rows']:,} | {m['samples']:,} | {m['fraud_prevalence']:.4%} | {m['average_precision']:.6f} | {m['roc_auc']:.6f} | {m['brier_score']:.6f} | {m['log_loss']:.6f} |"
            )
    lines += [
        "",
        "## Cross-fold macro summaries",
        "",
        "These are unweighted means and sample standard deviations across three dependent folds; they are not pooled estimates and do not establish significance.",
        "",
        "| Candidate | AP mean ± SD (min–max) | ROC-AUC mean ± SD (min–max) | Brier mean ± SD (min–max) |",
        "|---|---:|---:|---:|",
    ]
    for _code, candidate_id, _ in CANDIDATES:
        summary = aggregate[candidate_id]["cross_fold"]
        lines.append(
            f"| {candidate_id} | {_format_stat(summary, 'average_precision')} | "
            f"{_format_stat(summary, 'roc_auc')} | {_format_stat(summary, 'brier_score')} |"
        )
    lines += [
        "",
        "## Probability interpretation",
        "",
        "Brier score and log loss describe raw probability quality; AP and ROC-AUC describe ranking. Dummy probabilities are the fold training prevalence. Balanced logistic probabilities are not directly calibrated to the natural validation prevalence. Unweighted logistic is included to examine the probability-scale effect of removing class weighting. No candidate is selected from one metric.",
        "",
        "## Compute and timing",
        "",
        f"- Python {env['python']}; scikit-learn {env['scikit_learn']}; NumPy {env['numpy']}; pandas {env['pandas']}.",
        f"- CPU: {env['cpu_model']}; logical cores: {env['logical_cores']}; physical cores/RAM: {env['physical_cores']}/{env['ram_total_bytes']} bytes.",
        "- Peak process memory was unavailable in this environment."
        if not env.get("peak_rss_bytes_reliably_available")
        else f"- Peak RSS: {env['peak_rss_bytes']} bytes.",
        f"- Total estimator fit time: {sum(x['duration_seconds'] for x in fit_log):.2f} seconds.",
        "- Recorded duration includes each estimator fit and that candidate's validation probability prediction; it excludes dataset preparation, metrics, and artifact serialization.",
        "",
        "## Interpretation and limitations",
        "",
        "The three validation windows reuse one synthetic simulator and earlier validation windows become later training data. There is no untouched independent holdout in this experiment, and prevalence/period lengths vary. Results support only exploratory candidate comparison; they do not demonstrate independent real-world generalization, statistical significance, operational alert performance, or transaction authorization suitability.",
        "",
    ]
    return "\n".join(lines)


def _format_stat(summary: dict[str, Any], key: str) -> str:
    values = summary[key]
    return (
        f"{values['mean']:.6f} ± {values['sample_standard_deviation']:.6f} "
        f"({values['minimum']:.6f}–{values['maximum']:.6f})"
    )


def finalize_existing() -> dict[str, Any]:
    """Validate and close out a saved completed run without performing more fits."""
    log_path = OUTPUT_ROOT / "training-execution-log.json"
    comparison_path = OUTPUT_ROOT / "candidate-comparison.json"
    if not log_path.is_file() or not comparison_path.is_file():
        raise FileNotFoundError("there is no completed 010B-02 run to finalize")
    execution = json.loads(log_path.read_text(encoding="utf-8"))
    fit_log = execution.get("fits", [])
    validate_fit_execution(fit_log)
    for fit in fit_log:
        fit["duration_scope"] = (
            "estimator fit plus validation predict_proba; excludes feature preparation, metric calculation, and serialization"
        )
    comparison = json.loads(comparison_path.read_text(encoding="utf-8"))
    if comparison.get("candidate_fit_count") != 12 or comparison.get(
        "threshold_selection_performed"
    ):
        raise ExperimentIntegrityError(
            "saved candidate comparison is incomplete or selected thresholds"
        )
    fold_results = [
        json.loads(
            (OUTPUT_ROOT / "fold-results" / f"fold-{fold:02d}.json").read_text(encoding="utf-8")
        )
        for fold in (1, 2, 3)
    ]
    if [fold.get("fold_id") for fold in fold_results] != [1, 2, 3]:
        raise ExperimentIntegrityError("saved fold result identities are incomplete")

    integrity = verify_inputs()
    dataset = integrity.pop("dataset")
    folds = integrity.pop("folds")
    if dataset.descriptor.max_step != 631 or len(folds) != 3:
        raise ExperimentIntegrityError(
            "saved run no longer matches the accepted development boundary"
        )

    for saved, definition in zip(fold_results, folds, strict=True):
        if saved.get("validation", {}).get("rows") != len(definition.validation_rows):
            raise ExperimentIntegrityError(
                "saved fold validation count differs from accepted protocol"
            )
        if saved.get("boundaries", {}).get("validation") != [
            definition.validation_start,
            definition.validation_end_exclusive,
        ]:
            raise ExperimentIntegrityError("saved fold boundaries differ from accepted protocol")
        archive_path = temporal.PROJECT_ROOT / saved["prediction_archive"]
        if not archive_path.is_file() or _sha256(archive_path) != saved.get(
            "prediction_archive_sha256"
        ):
            raise ExperimentIntegrityError("saved prediction archive hash mismatch")
        expected_ids = np.asarray(
            [row.row_number for row in definition.validation_rows], dtype=np.int64
        )
        with np.load(archive_path, allow_pickle=False) as archive:
            required = {
                "row_identifiers",
                "labels",
                "dataset_sha256",
                "feature_schema_version",
                "feature_names",
                "fold_id",
                "training_boundaries",
                "validation_boundaries",
                "positive_class",
                "row_identity_sha256",
            }
            for _, candidate_id, _ in CANDIDATES:
                required.update(
                    {
                        f"probabilities_{candidate_id}",
                        f"candidate_identity_{candidate_id}",
                        f"pr_precision_{candidate_id}",
                        f"pr_recall_{candidate_id}",
                        f"pr_thresholds_{candidate_id}",
                        f"config_fingerprint_{candidate_id}",
                    }
                )
            if not required.issubset(archive.files):
                raise ExperimentIntegrityError("prediction archive is missing required evidence")
            if not np.array_equal(archive["row_identifiers"], expected_ids):
                raise ExperimentIntegrityError(
                    "prediction row identifiers differ from accepted fold"
                )
            if not np.isin(archive["labels"], (0, 1)).all():
                raise ExperimentIntegrityError("prediction labels are not binary")
            if str(archive["dataset_sha256"].item()) != temporal.DATASET_SHA256:
                raise ExperimentIntegrityError("prediction archive dataset identity mismatch")
            if str(archive["feature_schema_version"].item()) != FEATURE_SCHEMA_VERSION:
                raise ExperimentIntegrityError("prediction archive feature schema mismatch")
            if tuple(archive["feature_names"].tolist()) != tuple(FEATURE_NAMES):
                raise ExperimentIntegrityError("prediction archive feature order mismatch")
            if (
                int(archive["fold_id"].item()) != definition.fold_id
                or int(archive["positive_class"].item()) != 1
            ):
                raise ExperimentIntegrityError(
                    "prediction archive fold/positive-class identity mismatch"
                )
            if str(archive["row_identity_sha256"].item()) != definition.validation_identity_sha256:
                raise ExperimentIntegrityError("prediction archive row fingerprint mismatch")
            if not np.array_equal(
                archive["labels"], np.asarray([r.label for r in definition.validation_rows])
            ):
                raise ExperimentIntegrityError("prediction labels are misaligned with source rows")
            for _, candidate_id, _ in CANDIDATES:
                probabilities = archive[f"probabilities_{candidate_id}"]
                if (
                    probabilities.shape != (len(expected_ids),)
                    or not np.isfinite(probabilities).all()
                ):
                    raise ExperimentIntegrityError(
                        "prediction probabilities are missing or non-finite"
                    )
                if np.any((probabilities < 0) | (probabilities > 1)):
                    raise ExperimentIntegrityError("prediction probability is outside [0,1]")
                if str(archive[f"candidate_identity_{candidate_id}"].item()) != candidate_id:
                    raise ExperimentIntegrityError("prediction candidate identity mismatch")
                saved_metrics = saved["candidates"][candidate_id]["metrics"]
                reproduced = evaluate_predictions(archive["labels"], probabilities)
                for metric_name in ("average_precision", "roc_auc", "brier_score", "log_loss"):
                    if not math.isclose(
                        reproduced[metric_name],
                        saved_metrics[metric_name],
                        rel_tol=1e-12,
                        abs_tol=1e-12,
                    ):
                        raise ExperimentIntegrityError(
                            f"saved metric does not reproduce: fold {definition.fold_id}, "
                            f"candidate {candidate_id}, metric {metric_name}"
                        )
                if (
                    str(archive[f"config_fingerprint_{candidate_id}"].item())
                    != saved["candidates"][candidate_id]["configuration_fingerprint"]
                ):
                    raise ExperimentIntegrityError("prediction configuration fingerprint mismatch")

    env = _environment()
    env["peak_rss_bytes"] = None
    env["peak_rss_bytes_reliably_available"] = False
    env["peak_rss_note"] = (
        "original fit process peak was not persisted before its finalization error"
    )
    provenance = {
        "pre_fit_integrity_checks": {
            key: value for key, value in integrity.items() if key != "baseline_estimator_parameters"
        },
        "baseline_estimator_parameters_verified_from_frozen_joblib": _serializable_baseline_parameters(
            integrity["baseline_estimator_parameters"]
        ),
        "dataset_row_identity_sha256": temporal._row_identity_fingerprint(dataset.rows),
        "folds": [
            {
                "fold_id": fold.fold_id,
                "training_row_identity_sha256": fold.train_identity_sha256,
                "validation_row_identity_sha256": fold.validation_identity_sha256,
                "training_validation_disjoint": True,
            }
            for fold in folds
        ],
        "feature_construction": "existing app.ml.features.generate_features; causal complete-step buffering",
        "candidate_fits": fit_log,
        "test_partition_rows_materialized": 0,
        "maximum_step_materialized": dataset.descriptor.max_step,
        "threshold_selection_performed": False,
        "probability_calibration_performed": False,
        "pooled_out_of_time_metrics_computed": False,
        "finalization": "saved completed fit evidence validated; no estimator fits repeated",
    }
    _atomic_json(OUTPUT_ROOT / "evaluation-provenance.json", provenance)
    _atomic_json(
        log_path,
        {
            "status": "completed",
            "completed_fit_count": 12,
            "expected_fit_count": 12,
            "serial_execution": True,
            "fits": fit_log,
        },
    )
    _atomic_json(OUTPUT_ROOT / "compute-environment.json", env)
    (OUTPUT_ROOT / "model-artifacts").mkdir(parents=True, exist_ok=True)
    _atomic_bytes(
        OUTPUT_ROOT / "tests" / "execution-acceptance.txt",
        b"Saved run validated: 12/12 fits; 4 candidates x 3 folds; NPZ loaded with allow_pickle=False; step 632 excluded.\n",
    )
    _atomic_bytes(
        OUTPUT_ROOT / "experiment-summary.md",
        _render_summary(fold_results, comparison["candidates"], fit_log, env).encode("utf-8"),
    )
    _write_artifact_hash_manifest()
    return {
        "status": "completed",
        "fit_count": 12,
        "additional_fits": 0,
        "validated_prediction_archives": 3,
        "output_root": OUTPUT_ROOT.relative_to(temporal.PROJECT_ROOT).as_posix(),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Execute the fixed 010B-02 comparison")
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument(
        "--run",
        action="store_true",
        help="explicitly authorize the 12-fit experiment",
    )
    action.add_argument(
        "--finalize-existing",
        action="store_true",
        help="validate and close out an existing 12-fit run without fitting again",
    )
    parser.add_argument(
        "--overwrite", action="store_true", help="replace only existing 010B-02 outputs"
    )
    args = parser.parse_args(argv)
    if args.finalize_existing:
        if args.overwrite:
            parser.error("--overwrite applies only to --run")
        result = finalize_existing()
    else:
        result = run_experiment(overwrite=args.overwrite)
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
