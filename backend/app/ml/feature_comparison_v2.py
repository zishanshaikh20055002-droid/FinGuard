"""Controlled 010B-03B-02 V1 versus composed V1+V2 development experiment.

This stage runner reuses the accepted 010B-02 pipeline and metric helpers. It
does not inspect or materialize rows beyond development step 631.
"""

# Summary/report prose contains intentionally long strings.
# ruff: noqa: E402, E501

from __future__ import annotations

import csv
import ctypes
import hashlib
import itertools
import json
import math
import os
import platform
import statistics
import sys
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import numpy as np

PROJECT_ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(PROJECT_ROOT / "backend"))

from app.ml import experiment_010b as temporal  # noqa: E402
from app.ml import experiment_010b02 as accepted  # noqa: E402
from app.ml.composition import compose_features  # noqa: E402
from app.ml.dataset import PaySimRow  # noqa: E402
from app.ml.feature_history_v2 import V2_FEATURE_NAMES, FeatureHistoryEngine, TransactionEvent  # noqa: E402
from app.ml.features import (  # noqa: E402
    FEATURE_NAMES as V1_FEATURE_NAMES,
)
from app.ml.features import (
    FORBIDDEN_MODEL_COLUMNS,
    generate_features,
)

EXPERIMENT_ROOT = PROJECT_ROOT / "artifacts" / "fraud-improvement" / "experiment-010B"
OUTPUT_ROOT = EXPERIMENT_ROOT / "feature-comparison-v2"
DATASET_PATH = PROJECT_ROOT / "data" / "raw" / "paysim" / "PS_20174392719_1491204439457_log.csv"
DATASET_SHA256 = "16910f90577b0d981bf8ff289714510bb89bc71bff7d3f220f024e287e4eea6b"
FEATURE_NAMES = tuple(V2_FEATURE_NAMES)
METRICS = (
    "average_precision",
    "roc_auc",
    "brier_score",
    "log_loss",
    "probability_mean",
    "probability_std",
    "fraud_prevalence",
)
EXPECTED_FOLDS = (
    (362835, 1765, 361070, 135299, 596, 134703),
    (498134, 2361, 495773, 11011, 552, 10459),
    (509145, 2913, 506232, 14937, 558, 14379),
)
PRES02 = EXPERIMENT_ROOT / "preservation-reconciliation-010B-PRES-02"
COMPOSITION_INTEGRITY = (
    EXPERIMENT_ROOT / "feature-composition-v2" / "feature-composition-integrity.json"
)
BASELINE_ROOT = EXPERIMENT_ROOT / "model-comparison"


class ExperimentGateError(RuntimeError):
    """A required accepted input or matrix invariant failed."""


def utc_now() -> str:
    return datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def file_hash(path: Path) -> str:
    return sha256(path)


def system_memory() -> dict[str, int | None]:
    """Read Windows physical memory counters without adding dependencies."""
    if os.name != "nt":
        return {"total_bytes": None, "available_bytes": None}

    class MemoryStatus(ctypes.Structure):
        _fields_ = [
            ("dwLength", ctypes.c_ulong),
            ("dwMemoryLoad", ctypes.c_ulong),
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
        return {
            "total_bytes": int(status.ullTotalPhys),
            "available_bytes": int(status.ullAvailPhys),
        }
    return {"total_bytes": None, "available_bytes": None}


def atomic_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)

    def json_safe(item: Any) -> Any:
        if isinstance(item, (float, np.floating)) and not math.isfinite(float(item)):
            return "NaN" if math.isnan(float(item)) else ("Infinity" if item > 0 else "-Infinity")
        if isinstance(item, np.generic):
            return json_safe(item.item())
        if isinstance(item, dict):
            return {str(key): json_safe(element) for key, element in item.items()}
        if isinstance(item, (list, tuple)):
            return [json_safe(element) for element in item]
        return item

    data = json.dumps(json_safe(value), indent=2, sort_keys=True, allow_nan=False) + "\n"
    atomic_bytes(path, data.encode("utf-8"))


def atomic_bytes(path: Path, value: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=f".{path.name}.", delete=False) as f:
        temp = Path(f.name)
        f.write(value)
        f.flush()
        os.fsync(f.fileno())
    os.replace(temp, path)


def atomic_npy(path: Path, value: np.ndarray) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        dir=path.parent, prefix=f".{path.name}.", suffix=".npy", delete=False
    ) as f:
        temp = Path(f.name)
    try:
        np.save(temp, value, allow_pickle=False)
        os.replace(temp, path)
    finally:
        temp.unlink(missing_ok=True)


def atomic_csv(path: Path, headers: list[str], rows: list[dict[str, Any]]) -> None:
    from io import StringIO

    output = StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=headers, extrasaction="ignore")
    writer.writeheader()
    writer.writerows(rows)
    atomic_bytes(path, output.getvalue().encode("utf-8"))


def _verify_manifest(
    manifest_path: Path, *, allowed_authorized_supersession: bool = False
) -> dict[str, Any]:
    data = json.loads(manifest_path.read_text(encoding="utf-8"))
    hashes = data.get("hashes")
    if not isinstance(hashes, dict):
        raise ExperimentGateError(
            f"invalid hash manifest: {manifest_path.relative_to(PROJECT_ROOT)}"
        )
    mismatches = []
    superseded = []
    register_path = PRES02 / "authorized-change-register.json"
    register = (
        json.loads(register_path.read_text(encoding="utf-8")) if register_path.is_file() else {}
    )
    authorized = {x["path"]: x for x in register.get("changes", [])}
    for relative, expected in hashes.items():
        path = PROJECT_ROOT / relative
        actual = sha256(path) if path.is_file() else "MISSING"
        if actual == expected:
            continue
        change = authorized.get(relative)
        if (
            allowed_authorized_supersession
            and change
            and change.get("classification") == "AUTHORIZED_POST_010B-01_CHANGE"
            and actual == change.get("current_sha256")
            and change.get("historical_expected_sha256") == expected
        ):
            superseded.append(relative)
            continue
        mismatches.append({"path": relative, "expected": expected, "actual": actual})
    if mismatches:
        raise ExperimentGateError(f"accepted manifest mismatch: {mismatches}")
    return {
        "path": manifest_path.relative_to(PROJECT_ROOT).as_posix(),
        "verified_entries": len(hashes),
        "authorized_supersessions": superseded,
    }


def preflight() -> tuple[Any, tuple[Any, ...], dict[str, Any]]:
    """Verify accepted inputs and V1 control predictions before any fitting."""
    if OUTPUT_ROOT.exists() and any(OUTPUT_ROOT.iterdir()):
        prior_acceptance = OUTPUT_ROOT / "execution-acceptance.txt"
        prior_text = (
            prior_acceptance.read_text(encoding="utf-8") if prior_acceptance.is_file() else ""
        )
        has_results = any(
            path.is_file()
            for folder in ("matrices", "v2-predictions", "v2-fold-results")
            for path in (OUTPUT_ROOT / folder).glob("*")
        )
        if "DEVELOPMENT EXPERIMENT NOT COMPLETED" not in prior_text or has_results:
            raise ExperimentGateError(
                f"refusing to overwrite existing stage output: {OUTPUT_ROOT.relative_to(PROJECT_ROOT)}"
            )
    preservation = json.loads(
        (PRES02 / "preservation-reconciliation.json").read_text(encoding="utf-8")
    )
    register = json.loads((PRES02 / "authorized-change-register.json").read_text(encoding="utf-8"))
    if preservation.get("decision") != "PRESERVATION AUDIT QUALIFIED":
        raise ExperimentGateError("010B-PRES-02 is not the accepted qualified preservation record")
    source_change = next(
        (
            x
            for x in register.get("changes", [])
            if x.get("path") == "backend/tests/unit/test_ml_010b.py"
        ),
        None,
    )
    if not source_change or source_change.get("classification") != "AUTHORIZED_POST_010B-01_CHANGE":
        raise ExperimentGateError("PRES-02 authorized test supersession record is unavailable")
    current_test_hash = sha256(PROJECT_ROOT / source_change["path"])
    if current_test_hash != source_change.get("current_sha256"):
        raise ExperimentGateError("PRES-02 test supersession current hash does not match")

    protocol_count = temporal.verify_accepted_protocol_artifacts()
    source_manifests = []
    for relative in (
        "artifacts/fraud-improvement/experiment-010B/implementation/source-hashes.json",
        "artifacts/fraud-improvement/experiment-010B/dry-run/final/evidence-hashes.json",
    ):
        item = _verify_manifest(PROJECT_ROOT / relative, allowed_authorized_supersession=True)
        source_manifests.append(item)
        # The temporal runner and feature definitions are still at their accepted hashes.
        if item["authorized_supersessions"] != ["backend/tests/unit/test_ml_010b.py"]:
            raise ExperimentGateError(f"unexpected 010B-01 supersession set: {item}")

    model_manifest = _verify_manifest(BASELINE_ROOT / "experiment-artifact-hashes.json")
    comp = json.loads(COMPOSITION_INTEGRITY.read_text(encoding="utf-8"))
    comp_verified = []
    for entry in comp.get("files", []):
        path = PROJECT_ROOT / entry["path"]
        actual = sha256(path) if path.is_file() else "MISSING"
        if actual != entry["sha256"]:
            raise ExperimentGateError(f"03B-01 integrity mismatch: {entry['path']}")
        comp_verified.append(entry["path"])

    coverage = json.loads(
        (EXPERIMENT_ROOT / "feature-engineering-v2" / "requirements-test-coverage.json").read_text(
            encoding="utf-8"
        )
    )
    composition_gate = next(
        (
            x
            for x in coverage.get("requirements", [])
            if x.get("requirement_id") == "V2-FULL-COMPOSITION-03B-GATE"
        ),
        None,
    )
    if not composition_gate or composition_gate.get("coverage_classification") != "COVERED_PASS":
        raise ExperimentGateError("010B-03B-01 composition acceptance gate is not covered")

    baseline_models = accepted._verify_frozen_baselines()
    baseline_parameters = accepted._baseline_estimator_parameters()
    dataset = temporal.load_frozen_development_dataset(DATASET_PATH)
    if dataset.descriptor.sha256 != DATASET_SHA256 or dataset.descriptor.transfer_rows != 524082:
        raise ExperimentGateError("frozen development dataset hash or transfer row count differs")
    if (
        dataset.descriptor.partition != "development"
        or dataset.descriptor.min_step != 1
        or dataset.descriptor.max_step != 631
    ):
        raise ExperimentGateError("loaded dataset escaped the accepted development boundary")
    folds = temporal.build_fold_definitions(dataset)
    temporal._load_protocol()
    if len(folds) != 3:
        raise ExperimentGateError("accepted temporal protocol must have exactly three folds")
    fold_counts = []
    for fold, expected in zip(folds, EXPECTED_FOLDS, strict=True):
        values = (
            len(fold.train_rows),
            sum(row.label == 1 for row in fold.train_rows),
            sum(row.label == 0 for row in fold.train_rows),
            len(fold.validation_rows),
            sum(row.label == 1 for row in fold.validation_rows),
            sum(row.label == 0 for row in fold.validation_rows),
        )
        if values != expected:
            raise ExperimentGateError(
                f"fold {fold.fold_id} row/class counts {values} != {expected}"
            )
        fold_counts.append(values)

    controls: dict[int, dict[str, Any]] = {}
    baseline_manifest = json.loads(
        (BASELINE_ROOT / "experiment-artifact-hashes.json").read_text(encoding="utf-8")
    )
    v1_results = []
    for fold in folds:
        fold_id = fold.fold_id
        archive_path = BASELINE_ROOT / "predictions" / f"fold-{fold_id:02d}-predictions.npz"
        expected_archive_hash = baseline_manifest["hashes"].get(
            archive_path.relative_to(PROJECT_ROOT).as_posix()
        )
        if not expected_archive_hash or sha256(archive_path) != expected_archive_hash:
            raise ExperimentGateError(
                f"accepted V1 prediction archive hash failed: {archive_path.name}"
            )
        saved = json.loads(
            (BASELINE_ROOT / "fold-results" / f"fold-{fold_id:02d}.json").read_text(
                encoding="utf-8"
            )
        )
        row_ids = np.asarray([r.row_number for r in fold.validation_rows], dtype=np.int64)
        labels = np.asarray([r.label for r in fold.validation_rows], dtype=np.int8)
        fold_control = {}
        with np.load(archive_path, allow_pickle=False) as archive:
            if not np.array_equal(archive["row_identifiers"], row_ids) or not np.array_equal(
                archive["labels"], labels
            ):
                raise ExperimentGateError(
                    f"accepted V1 row identity/label alignment failed: fold {fold_id}"
                )
            for candidate in accepted.CANDIDATES:
                candidate_id = candidate[1]
                probabilities = np.asarray(
                    archive[f"probabilities_{candidate_id}"], dtype=np.float64
                )
                metrics = accepted.evaluate_predictions(labels, probabilities)
                expected_metrics = saved["candidates"][candidate_id]["metrics"]
                for metric in ("average_precision", "roc_auc", "brier_score", "log_loss"):
                    if not math.isclose(
                        metrics[metric], expected_metrics[metric], rel_tol=0, abs_tol=1e-12
                    ):
                        raise ExperimentGateError(
                            f"V1 metric mismatch fold {fold_id} {candidate_id} {metric}"
                        )
                fold_control[candidate_id] = {
                    "probabilities": probabilities.copy(),
                    "metrics": metrics,
                }
        controls[fold_id] = fold_control
        v1_results.append(
            {
                "fold_id": fold_id,
                "reproduced_candidates": len(fold_control),
                "prediction_sha256": expected_archive_hash,
            }
        )

    if tuple(V1_FEATURE_NAMES) != tuple(accepted.EXPECTED_FEATURES) or len(V1_FEATURE_NAMES) != 14:
        raise ExperimentGateError("accepted V1 feature order is not exactly 14 columns")
    schema_path = EXPERIMENT_ROOT / "feature-engineering-v2" / "feature-schema-v2.json"
    schema = json.loads(schema_path.read_text(encoding="utf-8"))
    schema_names = tuple(schema.get("ordered_features", schema.get("ordered_feature_names", ())))
    if schema_names != FEATURE_NAMES or len(FEATURE_NAMES) != 25 or len(set(FEATURE_NAMES)) != 25:
        raise ExperimentGateError(
            "accepted 25-feature schema differs from composition output names"
        )

    report = {
        "verified_at_utc": utc_now(),
        "accepted_preservation_decision": preservation["decision"],
        "accepted_protocol_hash_count": protocol_count,
        "accepted_010B01_source_manifests": source_manifests,
        "accepted_010B02_manifest": model_manifest,
        "accepted_03B01_integrity_paths": comp_verified,
        "authorized_supersession": {
            "path": source_change["path"],
            "classification": source_change["classification"],
            "expected_pre_supersession_sha256": source_change["historical_expected_sha256"],
            "current_sha256": current_test_hash,
            "reason": "Qualified and explicitly registered by 010B-PRES-02; temporal runtime source and feature source still match accepted hashes.",
            "runner_note": "010B-02 verify_inputs rejects this registered test-only supersession because its verifier hard-codes the historical test hash. This stage verifies the accepted temporal runtime sources and the qualified PRES-02 register directly, without editing or bypassing any model/evaluation implementation.",
        },
        "dataset": {
            "sha256": dataset.descriptor.sha256,
            "transfer_rows": dataset.descriptor.transfer_rows,
            "raw_development_rows_seen": dataset.descriptor.raw_development_rows,
            "excluded_non_transfer_rows": dataset.descriptor.excluded_non_transfer_rows,
            "min_step": dataset.descriptor.min_step,
            "max_step": dataset.descriptor.max_step,
            "partition": dataset.descriptor.partition,
            "test_partition_rows_materialized": 0,
        },
        "fold_counts": fold_counts,
        "v1_control_reproduction": v1_results,
        "baseline_model_artifacts_verified": baseline_models,
        "baseline_estimator_parameters": accepted._serializable_baseline_parameters(
            baseline_parameters
        ),
        "v1_schema": list(V1_FEATURE_NAMES),
        "v2_schema": list(FEATURE_NAMES),
    }
    return (
        dataset,
        folds,
        {
            "report": report,
            "controls": controls,
            "baseline_parameters": baseline_parameters,
        },
    )


def _verify_composition_values(rows: tuple[PaySimRow, ...], result: Any) -> dict[str, Any]:
    if result.feature_names != FEATURE_NAMES or result.values.shape != (len(rows), 25):
        raise ExperimentGateError("composition output shape or schema mismatch")
    row_ids = np.asarray([r.row_number for r in rows], dtype=np.int64)
    steps = np.asarray([r.step for r in rows], dtype=np.int16)
    labels = np.asarray([r.label for r in rows], dtype=np.int8)
    if (
        result.row_ids != tuple(row_ids.tolist())
        or result.steps != tuple(steps.tolist())
        or result.labels != tuple(labels.tolist())
    ):
        raise ExperimentGateError("composition row order/label alignment mismatch")
    if result.values.dtype != np.float64 or result.null_mask.dtype != np.bool_:
        raise ExperimentGateError("composition output dtype mismatch")
    if not np.array_equal(result.null_mask, np.isnan(result.values)):
        raise ExperimentGateError("explicit null mask does not exactly identify NaN cells")
    if not np.isfinite(result.values[~result.null_mask]).all():
        raise ExperimentGateError("unmasked feature value is non-finite")
    if set(FEATURE_NAMES) & FORBIDDEN_MODEL_COLUMNS:
        raise ExperimentGateError(
            "prohibited source/label/balance column appears in feature schema"
        )
    if FEATURE_NAMES[:14] != tuple(V1_FEATURE_NAMES) or FEATURE_NAMES[14:] != tuple(
        V2_FEATURE_NAMES[14:]
    ):
        raise ExperimentGateError("25-feature prefix/suffix contract mismatch")

    # Independently compare the real-data V1 prefix with the frozen public V1 generator.
    v1_count = 0
    for source, generated in zip(rows, generate_features(rows), strict=True):
        if (
            generated.row_number != source.row_number
            or generated.step != source.step
            or generated.label != source.label
        ):
            raise ExperimentGateError("public V1 output identity or label alignment mismatch")
        if not np.array_equal(
            np.asarray(generated.values, dtype=np.float64), result.values[v1_count, :14]
        ):
            raise ExperimentGateError(f"V1 prefix value mismatch at source row {source.row_number}")
        v1_count += 1
    if v1_count != len(rows):
        raise ExperimentGateError("public V1 generator changed row count")

    # Re-run the accepted public V2 engine and compare every real-data suffix cell.
    v2_count = 0
    engine = FeatureHistoryEngine()
    for step, grouped in itertools.groupby(rows, key=lambda row: row.step):
        batch = list(grouped)
        events = [
            TransactionEvent(
                step=step,
                row_id=row.row_number,
                amount=float(row.amount),
                source_key=row.source,
                destination_key=row.destination,
            )
            for row in batch
        ]
        records = engine.process_step(step, events)
        by_id = {record.row_id: record for record in records}
        if len(by_id) != len(batch) or set(by_id) != {row.row_number for row in batch}:
            raise ExperimentGateError(f"public V2 row identity mismatch at step {step}")
        for row in batch:
            record = by_id[row.row_number]
            if tuple(record.features) != tuple(V2_FEATURE_NAMES[14:]):
                raise ExperimentGateError("public V2 suffix feature order mismatch")
            index = v2_count
            for column, name in enumerate(V2_FEATURE_NAMES[14:], start=14):
                value = record.features[name]
                if value is None:
                    if not result.null_mask[index, column]:
                        raise ExperimentGateError(
                            f"V2 null mask mismatch: row={row.row_number} feature={name}"
                        )
                elif (
                    result.null_mask[index, column] or float(value) != result.values[index, column]
                ):
                    raise ExperimentGateError(
                        f"V2 suffix value mismatch: row={row.row_number} feature={name}"
                    )
            v2_count += 1
    if v2_count != len(rows):
        raise ExperimentGateError("public V2 engine changed row count")
    return {
        "row_count": len(rows),
        "v1_prefix_compared_rows": v1_count,
        "v2_suffix_compared_rows": v2_count,
        "matrix_shape": list(result.values.shape),
        "v1_columns": 14,
        "v2_columns": 11,
    }


def _calibration_bins(y: np.ndarray, p: np.ndarray, bins: int = 10) -> list[dict[str, Any]]:
    edges = np.linspace(0.0, 1.0, bins + 1)
    index = np.minimum(np.searchsorted(edges, p, side="right") - 1, bins - 1)
    output = []
    for i in range(bins):
        mask = index == i
        if mask.any():
            output.append(
                {
                    "bin": i,
                    "lower": float(edges[i]),
                    "upper": float(edges[i + 1]),
                    "count": int(mask.sum()),
                    "mean_predicted": float(p[mask].mean()),
                    "observed_fraud_rate": float(y[mask].mean()),
                }
            )
    return output


def _write_matrix_stats(values: np.ndarray, null_mask: np.ndarray) -> list[dict[str, Any]]:
    rows = []
    for i, name in enumerate(FEATURE_NAMES):
        present = values[~null_mask[:, i], i]
        rows.append(
            {
                "feature_name": name,
                "null_count": int(null_mask[:, i].sum()),
                "row_count": int(len(values)),
                "null_rate": float(null_mask[:, i].mean()) if len(values) else 0.0,
                "finite_count": int(len(present)),
                "nonfinite_unmasked_count": int(np.count_nonzero(~np.isfinite(present))),
                "minimum": float(np.min(present)) if len(present) else None,
                "maximum": float(np.max(present)) if len(present) else None,
                "mean": float(np.mean(present)) if len(present) else None,
                "standard_deviation": float(np.std(present)) if len(present) else None,
                "maximum_absolute_value": float(np.max(np.abs(present))) if len(present) else None,
            }
        )
    atomic_csv(OUTPUT_ROOT / "feature-null-summary.csv", list(rows[0]), rows)
    return rows


def _fit_candidates(
    folds: tuple[Any, ...],
    steps: np.ndarray,
    labels: np.ndarray,
    matrix: np.ndarray,
    controls: dict[int, dict[str, Any]],
    baseline_parameters: dict[str, dict[str, Any]],
    fit_log: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[int, dict[str, Any]]]:
    fold_results = []
    v2_records: dict[int, dict[str, Any]] = {}
    for fold in folds:
        train_idx = np.flatnonzero((steps >= fold.train_start) & (steps < fold.train_end_exclusive))
        val_idx = np.flatnonzero(
            (steps >= fold.validation_start) & (steps < fold.validation_end_exclusive)
        )
        x_train = matrix[train_idx]
        x_val = matrix[val_idx]
        y_train = labels[train_idx]
        y_val = labels[val_idx]
        if len(train_idx) != len(fold.train_rows) or len(val_idx) != len(fold.validation_rows):
            raise ExperimentGateError(f"fold {fold.fold_id} matrix row selection mismatch")
        all_missing = [
            FEATURE_NAMES[i] for i in range(matrix.shape[1]) if np.isnan(x_train[:, i]).all()
        ]
        if all_missing:
            raise ExperimentGateError(
                f"fold {fold.fold_id} training-only median imputer would drop columns: {all_missing}"
            )
        fold_record = {
            "fold_id": fold.fold_id,
            "boundaries": {
                "training": [fold.train_start, fold.train_end_exclusive],
                "validation": [fold.validation_start, fold.validation_end_exclusive],
            },
            "training": {
                "rows": int(len(y_train)),
                "fraud_count": int(y_train.sum()),
                "legitimate_count": int(len(y_train) - y_train.sum()),
            },
            "validation": {
                "rows": int(len(y_val)),
                "fraud_count": int(y_val.sum()),
                "legitimate_count": int(len(y_val) - y_val.sum()),
            },
            "candidates": {},
        }
        v2_records[fold.fold_id] = {
            "row_identifiers": np.asarray(
                [r.row_number for r in fold.validation_rows], dtype=np.int64
            ),
            "labels": y_val.copy(),
            "probabilities": {},
        }
        for code, candidate_id, description in accepted.CANDIDATES:
            estimator = accepted._pipeline_for(code)
            config = accepted._public_configuration(code, baseline_parameters)
            fit_entry = {
                "fit_number": len(fit_log) + 1,
                "fold_id": fold.fold_id,
                "candidate": candidate_id,
                "candidate_code": code,
                "status": "running",
                "started_at_utc": utc_now(),
                "training_rows": len(y_train),
                "validation_rows": len(y_val),
                "preprocessing_fit_partition": "training_only",
                "configuration": config,
            }
            fit_log.append(fit_entry)
            atomic_json(
                OUTPUT_ROOT / "training-execution-log.json",
                {
                    "status": "running",
                    "fit_count_completed": sum(x["status"] == "completed" for x in fit_log),
                    "fit_count_expected": 12,
                    "fits": fit_log,
                },
            )
            start = time.perf_counter()
            try:
                if code == "D":
                    estimator.fit(
                        x_train, y_train, classifier__sample_weight=accepted._class_weights(y_train)
                    )
                else:
                    estimator.fit(x_train, y_train)
                probabilities = accepted._positive_probabilities(estimator, x_val)
                metric = accepted.evaluate_predictions(y_val, probabilities)
                transformed_width = estimator.named_steps["imputer"].transform(x_val).shape[1]
                if transformed_width != 25:
                    raise ExperimentGateError(
                        f"fold {fold.fold_id} {candidate_id}: imputer dropped feature columns"
                    )
                fit_entry.update(
                    {
                        "status": "completed",
                        "finished_at_utc": utc_now(),
                        "duration_seconds": time.perf_counter() - start,
                        "imputer_fit_rows": int(len(y_train)),
                        "imputer_output_columns": int(transformed_width),
                        "metrics": metric,
                    }
                )
                v2_records[fold.fold_id]["probabilities"][candidate_id] = probabilities
                fold_record["candidates"][candidate_id] = {
                    "candidate_code": code,
                    "description": description,
                    "configuration": config,
                    "fit_duration_seconds": fit_entry["duration_seconds"],
                    "preprocessing_fit_partition": "training_only",
                    "metrics": metric,
                    "calibration_bins_descriptive": _calibration_bins(y_val, probabilities),
                }
            except Exception as exc:
                fit_entry.update(
                    {
                        "status": "failed",
                        "finished_at_utc": utc_now(),
                        "duration_seconds": time.perf_counter() - start,
                        "error": f"{type(exc).__name__}: {exc}",
                    }
                )
                atomic_json(
                    OUTPUT_ROOT / "training-execution-log.json",
                    {
                        "status": "failed",
                        "fit_count_completed": sum(x["status"] == "completed" for x in fit_log),
                        "fit_count_expected": 12,
                        "fits": fit_log,
                    },
                )
                raise
            atomic_json(
                OUTPUT_ROOT / "training-execution-log.json",
                {
                    "status": "running",
                    "fit_count_completed": sum(x["status"] == "completed" for x in fit_log),
                    "fit_count_expected": 12,
                    "fits": fit_log,
                },
            )
        accepted._atomic_npz(
            OUTPUT_ROOT / "v2-predictions" / f"fold-{fold.fold_id:02d}-v2-predictions.npz",
            row_identifiers=v2_records[fold.fold_id]["row_identifiers"],
            labels=y_val.astype(np.int8),
            dataset_sha256=np.asarray(DATASET_SHA256),
            feature_schema_version=np.asarray("paysim-transfer-hourly-v2"),
            feature_names=np.asarray(FEATURE_NAMES, dtype="U80"),
            fold_id=np.asarray(fold.fold_id, dtype=np.int8),
            training_boundaries=np.asarray(
                [fold.train_start, fold.train_end_exclusive], dtype=np.int64
            ),
            validation_boundaries=np.asarray(
                [fold.validation_start, fold.validation_end_exclusive], dtype=np.int64
            ),
            positive_class=np.asarray(1, dtype=np.int8),
            row_identity_sha256=np.asarray(fold.validation_identity_sha256),
            **{
                f"probabilities_{key}": value
                for key, value in v2_records[fold.fold_id]["probabilities"].items()
            },
        )
        atomic_json(OUTPUT_ROOT / "v2-fold-results" / f"fold-{fold.fold_id:02d}.json", fold_record)
        fold_results.append(fold_record)
    accepted.validate_fit_execution(fit_log)
    return fold_results, v2_records


def _paired_outputs(
    folds: tuple[Any, ...],
    controls: dict[int, dict[str, Any]],
    v2_records: dict[int, dict[str, Any]],
) -> dict[str, Any]:
    candidates = {}
    csv_rows = []
    for _, candidate_id, description in accepted.CANDIDATES:
        fold_metrics = []
        for fold in folds:
            record = v2_records[fold.fold_id]
            y = record["labels"]
            p1 = controls[fold.fold_id][candidate_id]["probabilities"]
            p2 = record["probabilities"][candidate_id]
            a = accepted.evaluate_predictions(y, p1)
            b = accepted.evaluate_predictions(y, p2)
            delta = {metric: float(b[metric] - a[metric]) for metric in METRICS}
            fold_metrics.append(
                {
                    "fold_id": fold.fold_id,
                    "v1": {metric: a[metric] for metric in METRICS},
                    "v2": {metric: b[metric] for metric in METRICS},
                    "v2_minus_v1": delta,
                    "calibration_diagnostics_descriptive": {
                        "v1_bins": _calibration_bins(y, p1),
                        "v2_bins": _calibration_bins(y, p2),
                        "interpretation": "Descriptive equal-width probability bins; not calibration fitting or a decision rule.",
                    },
                }
            )
            for metric in METRICS:
                csv_rows.append(
                    {
                        "record_type": "fold",
                        "candidate": candidate_id,
                        "description": description,
                        "metric": metric,
                        "fold_id": fold.fold_id,
                        "v1": a[metric],
                        "v2": b[metric],
                        "v2_minus_v1": delta[metric],
                        "macro_mean_delta": "",
                        "sample_std_delta": "",
                        "same_direction_all_folds": "",
                    }
                )
        summaries = {}
        for metric in METRICS:
            values = [entry["v2_minus_v1"][metric] for entry in fold_metrics]
            mean = float(statistics.mean(values))
            std = float(statistics.stdev(values))
            direction = all(x > 0 for x in values) or all(x < 0 for x in values)
            summaries[metric] = {
                "macro_mean_delta": mean,
                "sample_standard_deviation_delta": std,
                "same_direction_all_folds": direction,
            }
            csv_rows.append(
                {
                    "record_type": "macro_summary",
                    "candidate": candidate_id,
                    "description": description,
                    "metric": metric,
                    "fold_id": "all",
                    "v1": "",
                    "v2": "",
                    "v2_minus_v1": "",
                    "macro_mean_delta": mean,
                    "sample_std_delta": std,
                    "same_direction_all_folds": direction,
                }
            )
        candidates[candidate_id] = {
            "description": description,
            "folds": fold_metrics,
            "macro_summary": summaries,
        }
    payload = {
        "experiment_id": "010B-03B-02",
        "primary_metric": "average_precision",
        "secondary_metric": "roc_auc",
        "fold_dependence_note": "Three expanding-window folds have overlapping training histories; macro summaries are descriptive, not independent replicates.",
        "inferential_p_values_calculated": False,
        "threshold_selection_performed": False,
        "calibration_fitted": False,
        "candidates": candidates,
    }
    atomic_json(OUTPUT_ROOT / "paired-comparison.json", payload)
    atomic_csv(
        OUTPUT_ROOT / "paired-comparison.csv",
        [
            "record_type",
            "candidate",
            "description",
            "metric",
            "fold_id",
            "v1",
            "v2",
            "v2_minus_v1",
            "macro_mean_delta",
            "sample_std_delta",
            "same_direction_all_folds",
        ],
        csv_rows,
    )
    return payload


def _summary_markdown(paired: dict[str, Any], null_rows: list[dict[str, Any]]) -> None:
    lines = [
        "# 010B-03B-02 Controlled V1 vs V2 Development Experiment",
        "",
        "## Scope",
        "",
        "Transfer transactions from development steps 1–631 only. The three accepted expanding temporal folds were reused. No step 632–743 row was materialized; no threshold selection or calibration fitting was performed. Results are descriptive and do not establish independent generalization or production suitability.",
        "",
        "## Paired ranking and probability diagnostics",
        "",
        "V2 minus V1; AP is primary and ROC-AUC secondary. Fold training histories overlap, so macro summaries are not independent replicates.",
        "",
        "| Candidate | Metric | Fold 1 Δ | Fold 2 Δ | Fold 3 Δ | Macro mean Δ | Sample SD | Same direction? |",
        "|---|---|---:|---:|---:|---:|---:|:---:|",
    ]
    for candidate, data in paired["candidates"].items():
        for metric, summary in data["macro_summary"].items():
            vals = [x["v2_minus_v1"][metric] for x in data["folds"]]
            lines.append(
                f"| {candidate} | {metric} | {vals[0]:.6g} | {vals[1]:.6g} | {vals[2]:.6g} | {summary['macro_mean_delta']:.6g} | {summary['sample_standard_deviation_delta']:.6g} | {summary['same_direction_all_folds']} |"
            )
    top_null = sorted(null_rows, key=lambda x: x["null_rate"], reverse=True)[:5]
    top_unstable = sorted(null_rows, key=lambda x: x["maximum_absolute_value"] or 0, reverse=True)[
        :5
    ]
    lines.extend(
        [
            "",
            "## Missingness and numerical ranges",
            "",
            "Highest null rates: "
            + ", ".join(f"{x['feature_name']} ({x['null_rate']:.3%})" for x in top_null)
            + ".",
            "",
            "Largest observed absolute finite values: "
            + ", ".join(
                f"{x['feature_name']} ({x['maximum_absolute_value']:.6g})" for x in top_unstable
            )
            + ". These are descriptive range diagnostics, not evidence of numerical failure; unmasked values were required to be finite.",
            "",
            "## Interpretation limits",
            "",
            "Probability means, Brier score, log loss, and decile reliability bins are descriptive diagnostics. Balanced-model probabilities are not assumed calibrated. No candidate is selected solely from the macro mean. Three overlapping development folds do not support inferential significance or independent generalization. PaySim is synthetic and cannot establish real-world fraud effectiveness or authorization suitability.",
            "",
        ]
    )
    atomic_bytes(OUTPUT_ROOT / "experiment-summary.md", "\n".join(lines).encode("utf-8"))


def _write_hash_manifest() -> dict[str, Any]:
    files = sorted(
        p
        for p in OUTPUT_ROOT.rglob("*")
        if p.is_file() and p.name != "experiment-artifact-hashes.json"
    )
    hashes = {p.relative_to(PROJECT_ROOT).as_posix(): sha256(p) for p in files}
    script_path = Path(__file__).resolve()
    hashes[script_path.relative_to(PROJECT_ROOT).as_posix()] = sha256(script_path)
    manifest = {
        "algorithm": "SHA-256",
        "manifest_self_hash": "excluded",
        "generated_at_utc": utc_now(),
        "hashes": hashes,
    }
    atomic_json(OUTPUT_ROOT / "experiment-artifact-hashes.json", manifest)
    return manifest


def run(dataset_path: Path = DATASET_PATH) -> dict[str, Any]:
    started_utc = utc_now()
    total_start = time.perf_counter()
    dataset, folds, validated = preflight()
    # The preflight used the prompt-mandated source path; support an explicit CLI path safely.
    if dataset_path.resolve() != DATASET_PATH.resolve():
        raise ExperimentGateError("only the frozen configured dataset path is accepted")
    OUTPUT_ROOT.mkdir(parents=True, exist_ok=True)
    (OUTPUT_ROOT / "v2-fold-results").mkdir(exist_ok=True)
    (OUTPUT_ROOT / "v2-predictions").mkdir(exist_ok=True)
    (OUTPUT_ROOT / "matrices").mkdir(exist_ok=True)
    atomic_json(
        OUTPUT_ROOT / "dataset-verification.json",
        validated["report"]["dataset"]
        | {
            "source_path": "data/raw/paysim/PS_20174392719_1491204439457_log.csv",
            "transfer_filter": "existing accepted loader; transfer-only",
            "target_mapping": {"legitimate": 0, "fraud": 1},
            "boundary_sentinel_step": 632,
            "boundary_sentinel_record_materialized": False,
            "source_row_identity_sha256": temporal._row_identity_fingerprint(dataset.rows),
            "provenance": validated["report"],
        },
    )
    fold_documents = []
    for fold, count in zip(folds, EXPECTED_FOLDS, strict=True):
        fold_documents.append(
            {
                "fold_id": fold.fold_id,
                "training_steps": [fold.train_start, fold.train_end_exclusive],
                "validation_steps": [fold.validation_start, fold.validation_end_exclusive],
                "training_rows": count[0],
                "training_fraud": count[1],
                "training_legitimate": count[2],
                "validation_rows": count[3],
                "validation_fraud": count[4],
                "validation_legitimate": count[5],
                "training_row_identity_sha256": fold.train_identity_sha256,
                "validation_row_identity_sha256": fold.validation_identity_sha256,
                "training_validation_ids_disjoint": True,
            }
        )
    atomic_json(
        OUTPUT_ROOT / "fold-verification.json",
        {
            "accepted_boundaries_reused": True,
            "folds": fold_documents,
            "all_counts_match_010B01_and_010B02": True,
            "overlapping_training_histories_are_dependent": True,
        },
    )

    start_generation = time.perf_counter()
    generated = compose_features(dataset.rows)
    composition_check = _verify_composition_values(dataset.rows, generated)
    steps = np.asarray(generated.steps, dtype=np.int16)
    labels = np.asarray(generated.labels, dtype=np.int8)
    row_ids = np.asarray(generated.row_ids, dtype=np.int64)
    v1 = generated.values[:, :14].copy()
    combined = generated.values.copy()
    null_mask = generated.null_mask.copy()
    if len(dataset.rows) != 524082 or v1.shape != (524082, 14) or combined.shape != (524082, 25):
        raise ExperimentGateError("development matrix dimensions differ from accepted rows/schema")
    schema_v1 = {
        "schema_id": "paysim-transfer-hourly-v1",
        "column_count": 14,
        "ordered_feature_names": list(V1_FEATURE_NAMES),
        "source": "accepted app.ml.features.generate_features",
    }
    schema_v2 = {
        "schema_id": "paysim-transfer-hourly-v2",
        "column_count": 25,
        "ordered_feature_names": list(FEATURE_NAMES),
        "v1_prefix_count": 14,
        "v2_addition_count": 11,
        "source": "app.ml.composition.compose_features",
    }
    atomic_json(OUTPUT_ROOT / "feature-schema-v1.json", schema_v1)
    atomic_json(OUTPUT_ROOT / "feature-schema-v2.json", schema_v2)
    atomic_json(
        OUTPUT_ROOT / "experiment-config.json",
        {
            "experiment_id": "010B-03B-02",
            "purpose": "controlled development comparison of the accepted 14-feature V1 view and 25-feature V1+V2 view",
            "dataset_sha256": DATASET_SHA256,
            "development_steps": [1, 631],
            "development_rows": 524082,
            "feature_views": {
                "v1": {"columns": 14, "schema": "feature-schema-v1.json"},
                "v1_v2": {"columns": 25, "schema": "feature-schema-v2.json"},
            },
            "fold_source": "accepted 010B-01/010B-02 expanding-window folds; exact existing boundaries and counts in fold-verification.json",
            "candidates": [
                {
                    "code": code,
                    "id": candidate_id,
                    "description": description,
                    "configuration": accepted._public_configuration(
                        code, validated["baseline_parameters"]
                    ),
                }
                for code, candidate_id, description in accepted.CANDIDATES
            ],
            "fit_count": 12,
            "random_seed": temporal.RANDOM_SEED,
            "threshold_selection_performed": False,
            "calibration_fit_performed": False,
            "test_period_used": False,
            "metric_implementation": "accepted app.ml.experiment_010b02.evaluate_predictions",
        },
    )
    atomic_npy(OUTPUT_ROOT / "matrices" / "development-v1-features.npy", v1)
    atomic_npy(OUTPUT_ROOT / "matrices" / "development-v1-v2-features.npy", combined)
    atomic_npy(OUTPUT_ROOT / "matrices" / "development-row-identifiers.npy", row_ids)
    atomic_npy(OUTPUT_ROOT / "matrices" / "development-targets.npy", labels)
    atomic_npy(OUTPUT_ROOT / "matrices" / "development-steps.npy", steps)
    atomic_npy(OUTPUT_ROOT / "matrices" / "development-v2-null-mask.npy", null_mask)
    null_rows = _write_matrix_stats(combined, null_mask)
    fold_imputer_checks = []
    for fold in folds:
        train_rows = (steps >= fold.train_start) & (steps < fold.train_end_exclusive)
        all_missing_indices = [
            i for i in range(combined.shape[1]) if np.isnan(combined[train_rows, i]).all()
        ]
        fold_imputer_checks.append(
            {
                "fold_id": fold.fold_id,
                "training_all_missing_features": [FEATURE_NAMES[i] for i in all_missing_indices],
                "expected_output_width": combined.shape[1] - len(all_missing_indices),
                "required_output_width": 25,
                "passed": not all_missing_indices,
            }
        )
    preprocessing_gate_passed = all(x["passed"] for x in fold_imputer_checks)
    matrix_integrity = {
        "status": "passed_before_model_fit"
        if preprocessing_gate_passed
        else "matrix_passed_training_preprocessing_blocked",
        "verified_at_utc": utc_now(),
        "dataset_rows": len(dataset.rows),
        "v1_shape": list(v1.shape),
        "v1_v2_shape": list(combined.shape),
        "v1_dtype": str(v1.dtype),
        "v1_v2_dtype": str(combined.dtype),
        "feature_names_unique": len(set(FEATURE_NAMES)) == 25,
        "schema_exact": True,
        "v1_prefix_exact_between_matrices": bool(np.array_equal(v1, combined[:, :14])),
        "v2_suffix_compared_to_public_engine": composition_check["v2_suffix_compared_rows"],
        "v1_prefix_compared_to_public_generator": composition_check["v1_prefix_compared_rows"],
        "row_identity_and_order_stable": True,
        "row_label_alignment_same_for_both_views": True,
        "model_features_exclude_ids_labels_balances": True,
        "nonfinite_unmasked_count": int(np.count_nonzero(~np.isfinite(combined[~null_mask]))),
        "explicit_null_cells": int(null_mask.sum()),
        "null_mask_equals_nan_locations": bool(np.array_equal(null_mask, np.isnan(combined))),
        "feature_null_summary": "feature-null-summary.csv",
        "persisted_files": [
            "matrices/development-v1-features.npy",
            "matrices/development-v1-v2-features.npy",
            "matrices/development-row-identifiers.npy",
            "matrices/development-targets.npy",
            "matrices/development-steps.npy",
            "matrices/development-v2-null-mask.npy",
        ],
        "pre_fit_integrity_passed": True,
        "fold_local_preprocessing_width_gate": {
            "passed": preprocessing_gate_passed,
            "checks": fold_imputer_checks,
            "imputer_configuration": "accepted SimpleImputer(strategy='median', keep_empty_features=False)",
        },
    }
    atomic_json(OUTPUT_ROOT / "feature-matrix-integrity.json", matrix_integrity)
    fold_doc = json.loads((OUTPUT_ROOT / "fold-verification.json").read_text(encoding="utf-8"))
    fold_doc["fold_local_preprocessing_width_gate"] = matrix_integrity[
        "fold_local_preprocessing_width_gate"
    ]
    atomic_json(OUTPUT_ROOT / "fold-verification.json", fold_doc)
    generation_seconds = time.perf_counter() - start_generation
    atomic_json(
        OUTPUT_ROOT / "matrix-generation-log.json",
        {
            "command": ".\\.venv\\Scripts\\python.exe backend/app/ml/feature_comparison_v2.py",
            "started_at_utc": started_utc,
            "matrix_generation_finished_at_utc": utc_now(),
            "matrix_generation_runtime_seconds": generation_seconds,
            "rows": len(dataset.rows),
            "min_step": dataset.descriptor.min_step,
            "max_step": dataset.descriptor.max_step,
            "test_partition_rows_materialized": 0,
            "composition_interface": "app.ml.composition.compose_features",
            "independent_public_generator_comparison": composition_check,
            "system": {
                "python": platform.python_version(),
                "numpy": np.__version__,
                "logical_cpu_count": os.cpu_count(),
                "platform": platform.platform(),
                "memory_at_generation_end": system_memory(),
            },
        },
    )

    if not preprocessing_gate_passed:
        failure = "One or more fold-local median imputers would drop all-empty feature columns; accepted 25-column model input width cannot be preserved."
        atomic_json(
            OUTPUT_ROOT / "training-execution-log.json",
            {
                "status": "blocked_before_any_model_fit",
                "fit_count_completed": 0,
                "fit_count_expected": 12,
                "failure": failure,
                "fold_local_preprocessing_width_gate": matrix_integrity[
                    "fold_local_preprocessing_width_gate"
                ],
                "fits": [],
            },
        )
        atomic_bytes(
            OUTPUT_ROOT / "execution-acceptance.txt",
            f"010B-03B-02 DEVELOPMENT EXPERIMENT NOT COMPLETED\n{failure}\n".encode(),
        )
        _write_hash_manifest()
        raise ExperimentGateError(failure)

    # No estimator is fitted until the full matrix and every fold preprocessing check pass.
    fit_log: list[dict[str, Any]] = []
    atomic_json(
        OUTPUT_ROOT / "training-execution-log.json",
        {
            "status": "running",
            "fit_count_completed": 0,
            "fit_count_expected": 12,
            "fit_log_started_at_utc": utc_now(),
            "model_fits_begin_after_matrix_integrity_pass": True,
            "fits": fit_log,
        },
    )
    fold_results, v2_records = _fit_candidates(
        folds,
        steps,
        labels,
        combined,
        validated["controls"],
        validated["baseline_parameters"],
        fit_log,
    )
    paired = _paired_outputs(folds, validated["controls"], v2_records)
    _summary_markdown(paired, null_rows)
    total_seconds = time.perf_counter() - total_start
    atomic_json(
        OUTPUT_ROOT / "training-execution-log.json",
        {
            "status": "completed",
            "fit_count_completed": len(fit_log),
            "fit_count_expected": 12,
            "started_at_utc": started_utc,
            "finished_at_utc": utc_now(),
            "total_runtime_seconds": total_seconds,
            "model_fit_count": 12,
            "test_partition_rows_materialized": 0,
            "threshold_selection_performed": False,
            "calibration_fitted": False,
            "fits": fit_log,
        },
    )
    acceptance = [
        "010B-03B-02 DEVELOPMENT EXPERIMENT COMPLETED",
        f"Completed UTC: {utc_now()}",
        "Preflight: accepted source/protocol/fold/composition artifacts verified; qualified PRES-02 authorized test-only supersession recorded.",
        "Dataset: 524082 transfer rows, steps 1-631; SHA256 verified; no test-period row materialized.",
        "Matrices: 524082x14 and 524082x25; pre-fit schema, finite/null, identity, label, and direct V1/V2 comparison checks passed.",
        "V1 controls: all 12 fold/candidate metric sets independently recomputed from unchanged accepted prediction archives.",
        f"V2 model fits: {len(fit_log)}/12 completed.",
        "Output artifact hashes are recorded in experiment-artifact-hashes.json; that manifest excludes only its own hash.",
        "No final test evaluation, tuning, threshold selection, or calibration fit was performed.",
        f"Total execution runtime seconds: {total_seconds:.3f}",
    ]
    atomic_bytes(
        OUTPUT_ROOT / "execution-acceptance.txt", ("\n".join(acceptance) + "\n").encode("utf-8")
    )
    _write_hash_manifest()
    return {
        "status": "completed",
        "output": OUTPUT_ROOT.as_posix(),
        "fit_count": len(fit_log),
        "runtime_seconds": total_seconds,
    }


if __name__ == "__main__":
    try:
        print(json.dumps(run(), indent=2))
    except KeyboardInterrupt:
        if OUTPUT_ROOT.exists():
            current_log = OUTPUT_ROOT / "training-execution-log.json"
            if current_log.exists():
                prior = json.loads(current_log.read_text(encoding="utf-8"))
                for entry in prior.get("fits", []):
                    if entry.get("status") == "running":
                        entry.update(
                            {
                                "status": "interrupted",
                                "interrupted_recorded_at_utc": utc_now(),
                                "error": "KeyboardInterrupt",
                            }
                        )
                prior.update(
                    {
                        "status": "interrupted",
                        "fit_count_completed": sum(
                            entry.get("status") == "completed" for entry in prior.get("fits", [])
                        ),
                        "interrupted_recorded_at_utc": utc_now(),
                    }
                )
                atomic_json(current_log, prior)
            atomic_bytes(
                OUTPUT_ROOT / "execution-acceptance.txt",
                f"010B-03B-02 DEVELOPMENT EXPERIMENT NOT COMPLETED\nInterrupted UTC: {utc_now()}\n".encode(),
            )
        raise
    except Exception as exc:
        if OUTPUT_ROOT.exists():
            current_log = OUTPUT_ROOT / "training-execution-log.json"
            if current_log.exists():
                prior = json.loads(current_log.read_text(encoding="utf-8"))
                prior.update(
                    {
                        "status": "failed",
                        "failure": f"{type(exc).__name__}: {exc}",
                        "failed_at_utc": utc_now(),
                    }
                )
                atomic_json(current_log, prior)
            atomic_bytes(
                OUTPUT_ROOT / "execution-acceptance.txt",
                f"010B-03B-02 DEVELOPMENT EXPERIMENT NOT COMPLETED\nFailure UTC: {utc_now()}\n{type(exc).__name__}: {exc}\n".encode(),
            )
        raise
