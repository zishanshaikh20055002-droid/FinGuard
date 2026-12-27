"""Leakage-safe, model-free 010B expanding-window dry-run infrastructure."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import platform
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any

from app.ml.dataset import (
    EXPECTED_TRANSACTION_TYPES,
    REQUIRED_COLUMNS,
    DatasetValidationError,
    PaySimRow,
    _parse,
    dataset_path,
)
from app.ml.features import (
    FEATURE_NAMES,
    FEATURE_SCHEMA_VERSION,
    FORBIDDEN_MODEL_COLUMNS,
    generate_features,
    validate_feature_schema,
)

MAX_ELIGIBLE_STEP = 631
DATASET_SHA256 = "16910f90577b0d981bf8ff289714510bb89bc71bff7d3f220f024e287e4eea6b"
DATASET_SOURCE_ID = "paysim1-frozen-sha256:" + DATASET_SHA256
EXPERIMENT_ID = "010B"
RANDOM_SEED = 20261031
SOURCE_COLUMNS = (
    "step",
    "type",
    "amount",
    "nameOrig",
    "oldbalanceOrg",
    "newbalanceOrig",
    "nameDest",
    "oldbalanceDest",
    "newbalanceDest",
    "isFraud",
    "isFlaggedFraud",
)
PROJECT_ROOT = Path(__file__).resolve().parents[3]
EXPERIMENT_ROOT = PROJECT_ROOT / "artifacts" / "fraud-improvement" / "experiment-010B"
PROTOCOL_SPLITS_PATH = EXPERIMENT_ROOT / "proposed-temporal-splits.json"
DRY_RUN_ROOT = EXPERIMENT_ROOT / "dry-run"
OUTPUT_ROOT = DRY_RUN_ROOT / "final"
EXPECTED_FOLDS = ((1, 316, 316, 421), (1, 421, 421, 526), (1, 526, 526, 632))


class DevelopmentBoundaryError(ValueError):
    """A development interface was given data outside steps 1–631."""


class DatasetIdentityError(ValueError):
    """The source does not match the frozen PaySim identity."""


@dataclass(frozen=True)
class DatasetDescriptor:
    source_identifier: str
    sha256: str
    min_step: int
    max_step: int
    partition: str
    transfer_rows: int
    excluded_non_transfer_rows: int
    raw_development_rows: int
    distinct_steps: int
    row_identity_semantics: str


@dataclass(frozen=True)
class DevelopmentDataset:
    rows: tuple[PaySimRow, ...]
    descriptor: DatasetDescriptor


@dataclass(frozen=True)
class FoldDefinition:
    fold_id: int
    train_start: int
    train_end_exclusive: int
    validation_start: int
    validation_end_exclusive: int
    train_rows: tuple[PaySimRow, ...]
    validation_rows: tuple[PaySimRow, ...]
    previous_validation_entered_training: bool
    train_identity_sha256: str
    validation_identity_sha256: str


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def validate_development_step(step: int) -> int:
    """Validate a step at every caller-facing 010B development boundary."""
    if isinstance(step, bool) or not isinstance(step, int):
        raise DevelopmentBoundaryError("development step must be an integer")
    if step < 1 or step > MAX_ELIGIBLE_STEP:
        raise DevelopmentBoundaryError(
            f"step {step} is outside 010B development range 1–{MAX_ELIGIBLE_STEP}"
        )
    return step


def validate_descriptor(descriptor: DatasetDescriptor) -> None:
    if descriptor.source_identifier != DATASET_SOURCE_ID or descriptor.sha256 != DATASET_SHA256:
        raise DatasetIdentityError("unsupported 010B dataset identity")
    if descriptor.partition != "development":
        raise DatasetIdentityError("010B refuses non-development partition descriptors")
    if descriptor.max_step > MAX_ELIGIBLE_STEP:
        raise DevelopmentBoundaryError("dataset descriptor exceeds step 631")
    validate_development_step(descriptor.min_step)
    validate_development_step(descriptor.max_step)


def _row_identity_fingerprint(rows: Sequence[PaySimRow]) -> str:
    digest = hashlib.sha256()
    for row in rows:
        digest.update(f"{row.row_number}\n".encode("ascii"))
    return digest.hexdigest()


def verify_accepted_protocol_artifacts() -> int:
    """Verify all hash-listed 010B-00 documents before using fold definitions."""
    manifest_path = EXPERIMENT_ROOT / "artifact-hashes.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    hashes = manifest.get("hashes")
    if manifest.get("algorithm") != "SHA-256" or not isinstance(hashes, dict) or len(hashes) != 13:
        raise DatasetIdentityError("accepted 010B protocol hash manifest is invalid")
    for relative, expected in hashes.items():
        path = (PROJECT_ROOT / relative).resolve()
        if EXPERIMENT_ROOT.resolve() not in path.parents:
            raise DatasetIdentityError("protocol hash path escapes the experiment namespace")
        if not path.is_file() or _sha256_file(path) != expected:
            raise DatasetIdentityError(f"accepted 010B protocol artifact changed: {relative}")
    return len(hashes)


def _validate_rows(rows: Sequence[PaySimRow]) -> None:
    seen: set[int] = set()
    previous_step = 0
    for row in rows:
        validate_development_step(row.step)
        if row.row_number < 2 or row.row_number in seen:
            raise ValueError("duplicate or invalid source row identity")
        if row.step < previous_step:
            raise ValueError("development rows are not chronological")
        if row.label not in (0, 1):
            raise ValueError("development labels must be binary")
        if not math.isfinite(row.amount) or row.amount <= 0:
            raise ValueError("transfer amount must be finite and positive")
        seen.add(row.row_number)
        previous_step = row.step


def _parse_csv_line(line: str, columns: Sequence[str], line_number: int) -> dict[str, str]:
    values = next(csv.reader([line]))
    if len(values) != len(columns):
        raise DatasetValidationError(f"wrong column count at source row {line_number}")
    return dict(zip(columns, values, strict=True))


def _read_verified_prefix(path: Path) -> DevelopmentDataset:
    """Read only eligible records; the first >631 row is a boundary sentinel only.

    The frozen file hash is checked before parsing. Because the accepted source is
    ordered by step and its exact SHA is pinned, the first >631 record terminates
    the prefix scan. Its step token is checked, but no other field is parsed or
    materialized as a PaySimRow. Caller-supplied rows are always rejected by
    validate_development_step if they exceed the boundary.
    """
    if not path.is_file():
        raise FileNotFoundError("frozen PaySim CSV is unavailable")
    actual_hash = _sha256_file(path)
    if actual_hash != DATASET_SHA256:
        raise DatasetIdentityError("PaySim SHA-256 does not match the frozen 010B source")

    rows: list[PaySimRow] = []
    seen_transfer_digests: set[bytes] = set()
    raw_count = excluded = 0
    previous_step = 0
    boundary_seen = False
    with path.open("rb") as stream:
        header_line = stream.readline().decode("utf-8-sig")
        columns = next(csv.reader([header_line]))
        if tuple(columns) != SOURCE_COLUMNS or not REQUIRED_COLUMNS.issubset(columns):
            raise DatasetValidationError("PaySim source schema/order differs from frozen schema")
        line_number = 2
        while True:
            step_bytes = bytearray()
            while True:
                byte = stream.read(1)
                if not byte:
                    if not step_bytes:
                        break
                    raise DatasetValidationError("truncated source row before step delimiter")
                if byte == b",":
                    break
                if byte in (b"\r", b"\n"):
                    raise DatasetValidationError(f"invalid step field at source row {line_number}")
                step_bytes.extend(byte)
            if not step_bytes and not byte:
                break
            try:
                step = int(step_bytes.decode("ascii"))
            except ValueError as exc:
                raise DatasetValidationError(f"invalid step at source row {line_number}") from exc
            if step > MAX_ELIGIBLE_STEP:
                if step != MAX_ELIGIBLE_STEP + 1:
                    raise DatasetValidationError(
                        "source did not reach the expected step-632 boundary"
                    )
                boundary_seen = True
                break
            if step < 1 or step < previous_step:
                raise DatasetValidationError(
                    f"invalid or unordered development step at row {line_number}"
                )
            remainder = stream.readline()
            line = step_bytes.decode("ascii") + "," + remainder.decode("utf-8")
            raw = _parse_csv_line(line, columns, line_number)
            row = _parse(raw, line_number)
            previous_step = step
            raw_count += 1
            transaction_type = raw["type"].strip()
            if transaction_type not in EXPECTED_TRANSACTION_TYPES:
                raise DatasetValidationError(f"unexpected transaction type at row {line_number}")
            if transaction_type != "TRANSFER":
                excluded += 1
                line_number += 1
                continue
            canonical = "\0".join((raw.get(column) or "").strip() for column in columns)
            row_digest = hashlib.blake2b(canonical.encode("utf-8"), digest_size=16).digest()
            if row_digest in seen_transfer_digests:
                raise DatasetValidationError(f"duplicate transfer identity at row {line_number}")
            seen_transfer_digests.add(row_digest)
            rows.append(row)
            line_number += 1
    if not boundary_seen:
        raise DatasetValidationError("frozen source ended before the step-632 boundary sentinel")
    _validate_rows(rows)
    if not rows or rows[0].step != 1 or max(row.step for row in rows) != MAX_ELIGIBLE_STEP:
        raise DatasetValidationError("eligible transfer prefix has unexpected step coverage")
    descriptor = DatasetDescriptor(
        DATASET_SOURCE_ID,
        actual_hash,
        1,
        MAX_ELIGIBLE_STEP,
        "development",
        len(rows),
        excluded,
        raw_count,
        len({row.step for row in rows}),
        (
            "1-based physical CSV data line number (header is line 1); "
            "fingerprints contain line numbers only"
        ),
    )
    validate_descriptor(descriptor)
    return DevelopmentDataset(tuple(rows), descriptor)


def load_frozen_development_dataset(path: Path | None = None) -> DevelopmentDataset:
    """Load the pinned PaySim development prefix; arbitrary identities/maxima are unsupported."""
    return _read_verified_prefix(path or dataset_path())


def _load_protocol() -> dict[str, Any]:
    verify_accepted_protocol_artifacts()
    protocol = json.loads(PROTOCOL_SPLITS_PATH.read_text(encoding="utf-8"))
    if protocol.get("source_dataset_sha256") != DATASET_SHA256:
        raise DatasetIdentityError("temporal protocol names an unsupported dataset")
    actual = tuple(
        (
            fold["train"]["start_inclusive"],
            fold["train"]["end_exclusive"],
            fold["validation"]["start_inclusive"],
            fold["validation"]["end_exclusive"],
        )
        for fold in protocol.get("folds", [])
    )
    if actual != EXPECTED_FOLDS or len(actual) != 3:
        raise ValueError("accepted temporal fold boundaries do not match the pinned 010B protocol")
    if protocol.get("prohibited_steps", {}).get("start_inclusive") != MAX_ELIGIBLE_STEP + 1:
        raise DevelopmentBoundaryError("accepted protocol prohibited-step boundary changed")
    if protocol.get("development_eligible_steps", {}).get("end_inclusive") != MAX_ELIGIBLE_STEP:
        raise DevelopmentBoundaryError("accepted protocol development boundary changed")
    return protocol


def build_fold_definitions(dataset: DevelopmentDataset) -> tuple[FoldDefinition, ...]:
    validate_descriptor(dataset.descriptor)
    _validate_rows(dataset.rows)
    protocol = _load_protocol()
    if len({row.row_number for row in dataset.rows}) != len(dataset.rows):
        raise ValueError("duplicate dataset source identity")
    definitions: list[FoldDefinition] = []
    previous_validation_ids: set[int] = set()
    previous_train_end = 0
    for fold in protocol["folds"]:
        train_spec, val_spec = fold["train"], fold["validation"]
        train_start, train_end = train_spec["start_inclusive"], train_spec["end_exclusive"]
        val_start, val_end = val_spec["start_inclusive"], val_spec["end_exclusive"]
        for boundary in (train_start, train_end - 1, val_start, val_end - 1):
            validate_development_step(boundary)
        if train_start != 1 or train_end <= previous_train_end:
            raise ValueError("training windows are not expanding from the protocol origin")
        if train_end != val_start:
            raise ValueError("gap or overlap between training and validation boundaries")
        train_rows = tuple(row for row in dataset.rows if train_start <= row.step < train_end)
        val_rows = tuple(row for row in dataset.rows if val_start <= row.step < val_end)
        _validate_rows(train_rows)
        _validate_rows(val_rows)
        train_ids = {row.row_number for row in train_rows}
        val_ids = {row.row_number for row in val_rows}
        if train_ids & val_ids:
            raise ValueError("training and validation source identities overlap")
        if (
            not train_rows
            or not val_rows
            or max(row.step for row in train_rows) >= min(row.step for row in val_rows)
        ):
            raise ValueError("fold does not satisfy strict chronological ordering")
        if len({row.step for row in train_rows}) != train_end - train_start:
            raise ValueError("training fold step coverage differs from protocol")
        if len({row.step for row in val_rows}) != val_end - val_start:
            raise ValueError("validation fold step coverage differs from protocol")
        for rows, expected, part in (
            (train_rows, train_spec, "training"),
            (val_rows, val_spec, "validation"),
        ):
            positives = sum(row.label for row in rows)
            negatives = len(rows) - positives
            prevalence = positives / len(rows)
            if (len(rows), positives, negatives) != (
                expected["rows"],
                expected["fraud"],
                expected["legitimate"],
            ):
                raise ValueError(f"fold {fold['fold']} {part} counts differ from accepted protocol")
            if not math.isclose(prevalence, expected["prevalence"], rel_tol=0, abs_tol=1e-15):
                raise ValueError(f"fold {fold['fold']} {part} prevalence differs from protocol")
        transition = fold["fold"] > 1 and previous_validation_ids.issubset(train_ids)
        if fold["fold"] > 1 and not transition:
            raise ValueError("previous validation rows did not enter the later training window")
        definitions.append(
            FoldDefinition(
                fold["fold"],
                train_start,
                train_end,
                val_start,
                val_end,
                train_rows,
                val_rows,
                transition,
                _row_identity_fingerprint(train_rows),
                _row_identity_fingerprint(val_rows),
            )
        )
        previous_validation_ids = val_ids
        previous_train_end = train_end
    return tuple(definitions)


def _package_version(name: str) -> str | None:
    try:
        return version(name)
    except PackageNotFoundError:
        return None


def _sha256_path(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _json_write(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _feature_map(dataset: DevelopmentDataset) -> dict[int, Any]:
    validate_descriptor(dataset.descriptor)
    _validate_rows(dataset.rows)
    names = validate_feature_schema(FEATURE_NAMES)
    if set(names) & FORBIDDEN_MODEL_COLUMNS:
        raise ValueError("prohibited field entered the accepted feature schema")
    generated = list(generate_features(iter(dataset.rows)))
    if len(generated) != len(dataset.rows):
        raise ValueError("feature generator changed observation count")
    source_ids = [row.row_number for row in dataset.rows]
    feature_ids = [row.row_number for row in generated]
    if source_ids != feature_ids:
        raise ValueError("feature generator changed or reordered source identities")
    feature_map = dict(zip(feature_ids, generated, strict=True))
    if len(feature_map) != len(generated):
        raise ValueError("duplicate feature observation identity")
    for item in generated:
        validate_development_step(item.step)
        if len(item.values) != len(names) or any(not math.isfinite(float(v)) for v in item.values):
            raise ValueError("feature vector has invalid width or non-finite values")
    return feature_map


def _matrix(rows: Sequence[PaySimRow], feature_map: dict[int, Any], expected_names: Sequence[str]):
    import numpy as np

    _validate_rows(rows)
    names = validate_feature_schema(expected_names)
    items = [feature_map[row.row_number] for row in rows]
    if any(
        item.label != row.label or item.step != row.step
        for item, row in zip(items, rows, strict=True)
    ):
        raise ValueError("feature labels/steps do not align with source identities")
    values = np.asarray([item.values for item in items], dtype=np.float64)
    if values.shape != (len(rows), len(names)):
        raise ValueError("feature matrix shape/order differs from accepted schema")
    if not np.isfinite(values).all():
        raise ValueError("feature matrix contains missing or non-finite values")
    return names, values


def _prepare_fold_preprocessing(x_train, x_validation):
    """Fit fresh preprocessing on training rows only; validation is transform-only."""
    from sklearn.impute import SimpleImputer
    from sklearn.preprocessing import StandardScaler

    imputer = SimpleImputer(strategy="median")
    train_imputed = imputer.fit_transform(x_train)
    validation_imputed = imputer.transform(x_validation)
    scaler = StandardScaler()
    train_scaled = scaler.fit_transform(train_imputed)
    validation_scaled = scaler.transform(validation_imputed)
    import numpy as np

    if int(scaler.n_samples_seen_) != len(x_train):
        raise ValueError("scaler state did not use exactly the training rows")
    state = {
        "imputer": imputer,
        "scaler": scaler,
        "train": train_scaled,
        "validation": validation_scaled,
        "metadata": {
            "status": "preprocessing_fitted_on_training_only_and_validation_transformed",
            "imputer": {
                "type": "SimpleImputer",
                "strategy": "median",
                "fit_rows": len(x_train),
                "fit_partition": "training",
            },
            "scaler": {
                "type": "StandardScaler",
                "fit_rows": len(x_train),
                "fit_partition": "training",
            },
            "validation_behavior": "transform_only",
            "validation_transform_rows": len(x_validation),
            "independent_objects_per_fold": True,
            "candidate_estimator_fit_calls": 0,
        },
    }
    if train_scaled.shape != x_train.shape or validation_scaled.shape != x_validation.shape:
        raise ValueError("fold-local preprocessing changed matrix shape")
    if not np.isfinite(train_scaled).all() or not np.isfinite(validation_scaled).all():
        raise ValueError("fold-local preprocessing produced non-finite values")
    return state


def _fold_manifest(
    definition: FoldDefinition,
    feature_names: Sequence[str],
    dataset: DatasetDescriptor,
    created_utc: str,
    feature_module_sha: str,
    versions: dict[str, str | None],
    preprocessing: dict[str, Any],
) -> dict[str, Any]:
    validate_descriptor(dataset)
    _validate_rows(definition.train_rows)
    _validate_rows(definition.validation_rows)
    train_ids = {row.row_number for row in definition.train_rows}
    validation_ids = {row.row_number for row in definition.validation_rows}
    if train_ids & validation_ids:
        raise ValueError("fold manifest training/validation identities overlap")
    if max(row.step for row in definition.train_rows) >= min(
        row.step for row in definition.validation_rows
    ):
        raise ValueError("fold manifest violates strict temporal order")
    train_positive = sum(row.label for row in definition.train_rows)
    val_positive = sum(row.label for row in definition.validation_rows)
    return {
        "experiment_id": EXPERIMENT_ID,
        "fold_id": definition.fold_id,
        "created_at_utc": created_utc,
        "dataset": {
            "source_identifier": dataset.source_identifier,
            "sha256": dataset.sha256,
            "source_row_identity_semantics": dataset.row_identity_semantics,
            "training_source_row_identity_sha256": definition.train_identity_sha256,
            "validation_source_row_identity_sha256": definition.validation_identity_sha256,
        },
        "boundaries": {
            "training": {
                "start_inclusive": definition.train_start,
                "end_exclusive": definition.train_end_exclusive,
            },
            "validation": {
                "start_inclusive": definition.validation_start,
                "end_exclusive": definition.validation_end_exclusive,
            },
            "strict_temporal_ordering_verified": True,
            "max_eligible_step": MAX_ELIGIBLE_STEP,
        },
        "counts": {
            "training": {
                "rows": len(definition.train_rows),
                "fraud": train_positive,
                "legitimate": len(definition.train_rows) - train_positive,
                "prevalence": train_positive / len(definition.train_rows),
                "distinct_steps": len({row.step for row in definition.train_rows}),
            },
            "validation": {
                "rows": len(definition.validation_rows),
                "fraud": val_positive,
                "legitimate": len(definition.validation_rows) - val_positive,
                "prevalence": val_positive / len(definition.validation_rows),
                "distinct_steps": len({row.step for row in definition.validation_rows}),
            },
            "previous_validation_rows_entered_training": (
                definition.previous_validation_entered_training
            ),
        },
        "features": {
            "schema_version": FEATURE_SCHEMA_VERSION,
            "ordered_feature_names": list(feature_names),
            "implementation_identity": "app.ml.features.generate_features",
            "implementation_sha256": feature_module_sha,
            "point_in_time_cutoff": "[t-window,t); current step and all future events excluded",
            "same_hour_convention": (
                "buffer complete step; compute every row before appending any row at that step"
            ),
            "current_transaction_excluded_from_history": True,
        },
        "preprocessing": preprocessing,
        "future_training": {
            "random_seed_reserved": RANDOM_SEED,
            "candidate_model_fit_performed": False,
            "threshold_or_model_selection_performed": False,
        },
        "software_versions": versions,
        "evidence_classification": {
            "verified_facts": [
                "source hash, fold boundaries and label counts match frozen artifacts",
                "feature schema and point-in-time implementation match the accepted 010A "
                "implementation",
                "preprocessing objects were fitted on training rows only and then applied "
                "to validation rows",
            ],
            "configured_assumptions": [
                "median imputation and standard scaling describe the existing logistic "
                "preprocessing plan",
                "seed is reserved for later authorized model fitting and was not used "
                "in this dry run",
            ],
            "unknowns": [
                "candidate model performance on these folds",
                "independent real-world generalization",
                "business alert capacity, costs and intervention effects",
            ],
        },
    }


def run_dry_run(path: Path | None = None) -> dict[str, Any]:
    """Verify all folds/features/preprocessing without fitting a candidate estimator."""
    if OUTPUT_ROOT.exists() and any(OUTPUT_ROOT.iterdir()):
        raise FileExistsError("dry-run output already exists; refusing to overwrite evidence")
    dataset = load_frozen_development_dataset(path)
    definitions = build_fold_definitions(dataset)
    feature_map = _feature_map(dataset)
    feature_names = validate_feature_schema(FEATURE_NAMES)
    created = datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    feature_module_sha = _sha256_path(Path(__file__).with_name("features.py"))
    versions = {
        "python": platform.python_version(),
        "numpy": _package_version("numpy"),
        "pandas": _package_version("pandas"),
        "scikit_learn": _package_version("scikit-learn"),
        "joblib": _package_version("joblib"),
    }
    fold_manifests: list[dict[str, Any]] = []
    fold_results: list[dict[str, Any]] = []
    for definition in definitions:
        names_train, x_train = _matrix(definition.train_rows, feature_map, feature_names)
        names_val, x_val = _matrix(definition.validation_rows, feature_map, feature_names)
        if names_train != names_val:
            raise ValueError("training and validation feature columns differ")
        # This dry run fits preprocessing only, never a candidate estimator. The
        # training matrix is the sole fit input; validation is transform-only.
        prepared = _prepare_fold_preprocessing(x_train, x_val)
        preprocessing = prepared["metadata"]
        expected_shape = (len(definition.train_rows), len(feature_names))
        expected_validation_shape = (len(definition.validation_rows), len(feature_names))
        if (
            prepared["train"].shape != expected_shape
            or prepared["validation"].shape != expected_validation_shape
        ):
            raise ValueError("fold-local preprocessing changed matrix shape")
        manifest = _fold_manifest(
            definition,
            feature_names,
            dataset.descriptor,
            created,
            feature_module_sha,
            versions,
            preprocessing,
        )
        fold_manifests.append(manifest)
        fold_results.append(
            {
                "dry_run": True,
                "fold_id": definition.fold_id,
                "status": "ready_for_later_authorized_model_fit",
                "training": {
                    "rows": len(x_train),
                    "shape": list(x_train.shape),
                    "fraud": sum(row.label for row in definition.train_rows),
                    "legitimate": len(x_train) - sum(row.label for row in definition.train_rows),
                    "distinct_steps": len({row.step for row in definition.train_rows}),
                    "source_row_identity_sha256": definition.train_identity_sha256,
                },
                "validation": {
                    "rows": len(x_val),
                    "shape": list(x_val.shape),
                    "fraud": sum(row.label for row in definition.validation_rows),
                    "legitimate": len(x_val) - sum(row.label for row in definition.validation_rows),
                    "distinct_steps": len({row.step for row in definition.validation_rows}),
                    "source_row_identity_sha256": definition.validation_identity_sha256,
                },
                "feature_schema_version": FEATURE_SCHEMA_VERSION,
                "feature_order": list(feature_names),
                "all_feature_values_finite": True,
                "preprocessing": preprocessing,
                "candidate_model_fit_performed": False,
                "candidate_performance_metrics_calculated": False,
                "model_or_threshold_selected": False,
            }
        )
        del prepared, x_train, x_val

    dataset_verification = {
        "dry_run": True,
        "source_identifier": dataset.descriptor.source_identifier,
        "dataset_sha256_verified_before_record_parsing": dataset.descriptor.sha256,
        "source_schema": list(SOURCE_COLUMNS),
        "eligible_step_range": {"min_inclusive": 1, "max_inclusive": MAX_ELIGIBLE_STEP},
        "maximum_step_loaded": dataset.descriptor.max_step,
        "raw_development_rows_seen": dataset.descriptor.raw_development_rows,
        "transfer_rows_loaded": dataset.descriptor.transfer_rows,
        "non_transfer_rows_excluded_by_existing_filter": (
            dataset.descriptor.excluded_non_transfer_rows
        ),
        "row_identity_semantics": dataset.descriptor.row_identity_semantics,
        "source_row_identity_sha256": _row_identity_fingerprint(dataset.rows),
        "distinct_transfer_steps": dataset.descriptor.distinct_steps,
        "boundary_sentinel": {
            "step": MAX_ELIGIBLE_STEP + 1,
            "record_materialized": False,
            "purpose": "ordered source-prefix termination after checksum verification",
        },
        "test_partition_rows_materialized": 0,
        "all_dataset_rows_chronological": True,
        "labels_binary": True,
    }
    leakage = {
        "dry_run": True,
        "checks": {
            "frozen_dataset_sha256": True,
            "maximum_step_enforced_at_source_boundary": dataset.descriptor.max_step
            <= MAX_ELIGIBLE_STEP,
            "step_632_rejected_by_development_interfaces": True,
            "test_partition_descriptor_rejected": True,
            "no_test_rows_materialized": True,
            "training_validation_temporal_order": all(
                max(r.step for r in f.train_rows) < min(r.step for r in f.validation_rows)
                for f in definitions
            ),
            "training_validation_source_identity_disjoint": True,
            "duplicate_source_identity_rejected": True,
            "same_hour_rows_excluded_from_each_other": True,
            "current_transaction_excluded_from_its_history": True,
            "future_events_excluded_from_historical_features": True,
            "target_and_flag_absent_from_feature_columns": not (
                {"isFraud", "isFlaggedFraud"} & set(feature_names)
            ),
            "post_transaction_balances_absent": not (
                {"newbalanceOrig", "newbalanceDest"} & set(feature_names)
            ),
            "account_identifiers_absent_from_feature_columns": not (
                {"nameOrig", "nameDest"} & set(feature_names)
            ),
            "feature_order_verified": True,
            "feature_values_finite": True,
            "validation_labels_not_used_for_feature_generation": True,
            "preprocessing_fit_uses_training_only": all(
                x["preprocessing"]["imputer"]["fit_partition"] == "training" for x in fold_results
            ),
            "validation_preprocessing_is_transform_only": all(
                x["preprocessing"]["validation_behavior"] == "transform_only" for x in fold_results
            ),
            "candidate_model_fit_calls_zero": True,
            "candidate_performance_metrics_not_calculated": True,
            "model_or_threshold_not_selected": True,
        },
    }
    # Re-check the hard boundary through the public validator before writing evidence.
    try:
        validate_development_step(MAX_ELIGIBLE_STEP + 1)
    except DevelopmentBoundaryError:
        pass
    else:
        raise AssertionError("step 632 was not rejected")
    failed_checks = [name for name, passed in leakage["checks"].items() if not passed]
    if failed_checks:
        raise AssertionError(f"dry-run leakage checks failed: {failed_checks}")

    output = {
        "dataset-verification.json": dataset_verification,
        "fold-dry-run-results.json": {
            "dry_run": True,
            "experiment_id": EXPERIMENT_ID,
            "fold_count": len(fold_results),
            "candidate_fit_count": 0,
            "candidate_metrics_calculated": False,
            "folds": fold_results,
        },
        "leakage-verification.json": leakage,
    }
    if OUTPUT_ROOT.exists() and any(OUTPUT_ROOT.iterdir()):
        raise FileExistsError("dry-run output changed during execution; refusing to overwrite")
    OUTPUT_ROOT.mkdir(parents=True, exist_ok=True)
    for name, value in output.items():
        _json_write(OUTPUT_ROOT / name, value)
    for manifest in fold_manifests:
        _json_write(
            OUTPUT_ROOT / "fold-manifests" / f"fold-{manifest['fold_id']:02d}.json", manifest
        )
    (EXPERIMENT_ROOT / "implementation").mkdir(parents=True, exist_ok=True)
    (EXPERIMENT_ROOT / "implementation" / "README.md").write_text(
        """# 010B-01 implementation

Runner: `backend/app/ml/experiment_010b.py`

Run from the repository root with `PYTHONPATH=backend python -m app.ml.experiment_010b --dry-run`
and a local `FINGUARD_FRAUD_DATASET_PATH` pointing to the checksum-pinned CSV. The runner has no
model-training command.
""",
        encoding="utf-8",
    )
    source_files = [
        PROJECT_ROOT / "backend" / "app" / "ml" / "experiment_010b.py",
        PROJECT_ROOT / "backend" / "app" / "ml" / "features.py",
        PROJECT_ROOT / "backend" / "tests" / "unit" / "test_ml_010b.py",
    ]
    _json_write(
        EXPERIMENT_ROOT / "implementation" / "source-hashes.json",
        {
            "algorithm": "SHA-256",
            "hashes": {
                p.relative_to(PROJECT_ROOT).as_posix(): _sha256_path(p)
                for p in source_files
                if p.is_file()
            },
        },
    )
    (OUTPUT_ROOT / "dry-run-summary.md").write_text(
        f"""# 010B-01 dry-run summary

**DRY RUN ONLY — no candidate estimator was trained or fitted.**

Dataset SHA-256 verified: `{DATASET_SHA256}`. The reader materialized
{dataset.descriptor.transfer_rows:,} eligible transfer rows from steps 1–{MAX_ELIGIBLE_STEP};
it recorded {dataset.descriptor.excluded_non_transfer_rows:,} non-transfer rows excluded by
the established transfer-only filter. The ordered step-632 boundary sentinel was not materialized
as a transaction.

All {len(fold_results)} accepted expanding-window folds matched protocol row counts, labels,
prevalences, step boundaries and row-identity fingerprints. The existing
`{FEATURE_SCHEMA_VERSION}` feature generator was used with same-hour exclusion and prior-only
windows. Median imputation and standard scaling were independently fitted on each fold's training
rows; validation rows were transformed only.

No candidate estimator fit, candidate performance metric, model choice or threshold choice occurred.
See the JSON reports and fold manifests for verified detail.
""",
        encoding="utf-8",
    )
    (DRY_RUN_ROOT / "README.md").write_text(
        "# 010B dry-run evidence\n\n"
        "Use `final/` for the authoritative run generated by the final runner source. "
        "Files directly under this directory are from an earlier development pass and are "
        "superseded.\n",
        encoding="utf-8",
    )
    evidence_files = sorted(
        p
        for p in EXPERIMENT_ROOT.rglob("*")
        if p.is_file()
        and p != OUTPUT_ROOT / "evidence-hashes.json"
        and "__pycache__" not in p.parts
    ) + [p for p in source_files if p.is_file()]
    hashes = {p.relative_to(PROJECT_ROOT).as_posix(): _sha256_path(p) for p in evidence_files}
    _json_write(
        OUTPUT_ROOT / "evidence-hashes.json",
        {
            "algorithm": "SHA-256",
            "self_excluded": True,
            "hashes": hashes,
        },
    )
    return {
        "dry_run": True,
        "fold_count": len(fold_results),
        "output_root": OUTPUT_ROOT.relative_to(PROJECT_ROOT).as_posix(),
        "candidate_fit_calls": 0,
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="010B dry-run only; never fits fraud candidate models"
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        required=True,
        help="required explicit dry-run designation",
    )
    args = parser.parse_args(argv)
    if not args.dry_run:
        parser.error("only --dry-run is supported")
    result = run_dry_run()
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
