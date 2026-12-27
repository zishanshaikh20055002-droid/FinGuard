"""Versioned PaySim development model view projected from the accepted V2 matrix."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import numpy as np

from app.ml.composition import NULLABLE_FEATURE_NAMES, ComposedFeatureMatrix
from app.ml.feature_history_v2 import SCHEMA_ID as V2_SCHEMA_ID
from app.ml.feature_history_v2 import V2_FEATURE_NAMES

PAYSIM_SCHEMA_ID = "paysim-transfer-hourly-v3-paysim-development"
V3_SCHEMA_ID = PAYSIM_SCHEMA_ID
V3_SCHEMA_VERSION = 3
EXCLUDED_FEATURE_NAME = "source_amount_robust_z_7d"
V3_FEATURE_NAMES = tuple(name for name in V2_FEATURE_NAMES if name != EXCLUDED_FEATURE_NAME)


class PaySimFeatureViewError(ValueError):
    """A composed source matrix or fold support contract is incompatible."""


@dataclass(frozen=True)
class PaySimFeatureView:
    """Projected numeric model matrix with row metadata held outside its columns."""

    schema_id: str
    feature_names: tuple[str, ...]
    row_ids: tuple[int, ...]
    steps: tuple[int, ...]
    labels: tuple[int, ...]
    values: np.ndarray
    null_mask: np.ndarray

    def __post_init__(self) -> None:
        if self.schema_id != V3_SCHEMA_ID or self.feature_names != V3_FEATURE_NAMES:
            raise PaySimFeatureViewError("projected matrix does not match the V3 schema")
        rows = len(self.row_ids)
        if len(set(self.row_ids)) != rows or not (len(self.steps) == len(self.labels) == rows):
            raise PaySimFeatureViewError("projected row metadata is duplicated or misaligned")
        values = np.asarray(self.values)
        mask = np.asarray(self.null_mask)
        expected_shape = (rows, len(V3_FEATURE_NAMES))
        if values.shape != expected_shape or values.dtype != np.dtype(np.float64):
            raise PaySimFeatureViewError("V3 values must be a float64 matrix with 24 columns")
        if mask.shape != expected_shape or mask.dtype != np.dtype(bool):
            raise PaySimFeatureViewError("V3 null mask must be boolean and match matrix shape")
        for column, name in enumerate(V3_FEATURE_NAMES):
            if name not in NULLABLE_FEATURE_NAMES and mask[:, column].any():
                raise PaySimFeatureViewError(f"feature {name} does not permit null values")
        if mask.any() and not np.isnan(values[mask]).all():
            raise PaySimFeatureViewError("masked V3 nulls must remain represented by NaN")
        if (~mask).any() and not np.isfinite(values[~mask]).all():
            raise PaySimFeatureViewError("unmasked V3 values must be finite")
        values = values.copy()
        mask = mask.copy()
        values.setflags(write=False)
        mask.setflags(write=False)
        object.__setattr__(self, "values", values)
        object.__setattr__(self, "null_mask", mask)


def project_paysim_v3_features(
    composed: ComposedFeatureMatrix,
    *,
    source_schema_id: str,
) -> PaySimFeatureView:
    """Select the named 24-feature PaySim view without changing values or nulls.

    `source_schema_id` is explicit because the accepted composer returns the V2 names
    and values but predates a schema-id field in its result type.
    """
    if source_schema_id != V2_SCHEMA_ID:
        raise PaySimFeatureViewError(
            f"source schema must be {V2_SCHEMA_ID!r}, got {source_schema_id!r}"
        )
    try:
        names = tuple(composed.feature_names)
        values = np.asarray(composed.values)
        null_mask = np.asarray(composed.null_mask)
        row_ids = tuple(composed.row_ids)
        steps = tuple(composed.steps)
        labels = tuple(composed.labels)
    except (AttributeError, TypeError) as exc:
        raise PaySimFeatureViewError("source must expose the composed V2 matrix contract") from exc

    if any(not isinstance(name, str) for name in names):
        raise PaySimFeatureViewError("source feature names must be strings")
    if len(names) != len(set(names)):
        raise PaySimFeatureViewError("source schema contains duplicate feature names")
    if names != V2_FEATURE_NAMES:
        missing = sorted(set(V2_FEATURE_NAMES) - set(names))
        unexpected = sorted(set(names) - set(V2_FEATURE_NAMES))
        if missing:
            raise PaySimFeatureViewError(f"source schema is missing features: {missing}")
        if unexpected:
            raise PaySimFeatureViewError(f"source schema has unexpected features: {unexpected}")
        raise PaySimFeatureViewError("source feature order differs from the accepted V2 order")
    if values.dtype != np.dtype(np.float64) or values.shape != (len(row_ids), 25):
        raise PaySimFeatureViewError(
            "source values must be float64 with 25 columns and aligned rows"
        )
    if null_mask.dtype != np.dtype(bool) or null_mask.shape != values.shape:
        raise PaySimFeatureViewError("source null mask shape or dtype does not match its values")
    if not (len(steps) == len(labels) == len(row_ids)):
        raise PaySimFeatureViewError("source row IDs, steps, and labels are misaligned")
    if len(set(row_ids)) != len(row_ids):
        raise PaySimFeatureViewError("source row IDs must be unique")
    if any(
        isinstance(row_id, (bool, np.bool_))
        or not isinstance(row_id, (int, np.integer))
        or row_id < 1
        for row_id in row_ids
    ):
        raise PaySimFeatureViewError("source row IDs must be positive integer identities")
    if any(
        isinstance(step, (bool, np.bool_))
        or not isinstance(step, (int, np.integer))
        or step < 1
        or step > 631
        for step in steps
    ) or any(current < prior for prior, current in zip(steps, steps[1:], strict=False)):
        raise PaySimFeatureViewError("source steps must be chronological values in 1..631")
    if any(
        isinstance(label, (bool, np.bool_))
        or not isinstance(label, (int, np.integer))
        or label not in (0, 1)
        for label in labels
    ):
        raise PaySimFeatureViewError("source labels must remain separate binary metadata")
    for column, name in enumerate(names):
        if name not in NULLABLE_FEATURE_NAMES and null_mask[:, column].any():
            raise PaySimFeatureViewError(f"source feature {name} does not permit null values")
    if null_mask.any() and not np.isnan(values[null_mask]).all():
        raise PaySimFeatureViewError("masked source nulls must use NaN representation")
    if (~null_mask).any() and not np.isfinite(values[~null_mask]).all():
        raise PaySimFeatureViewError("unmasked source feature values must be finite")

    positions = {name: index for index, name in enumerate(names)}
    selected_positions = tuple(positions[name] for name in V3_FEATURE_NAMES)
    if set(names[index] for index in selected_positions) != set(names) - {EXCLUDED_FEATURE_NAME}:
        raise PaySimFeatureViewError(
            "V3 projection must exclude only the declared robust-Z feature"
        )
    return PaySimFeatureView(
        schema_id=V3_SCHEMA_ID,
        feature_names=V3_FEATURE_NAMES,
        row_ids=row_ids,
        steps=steps,
        labels=labels,
        values=values[:, selected_positions],
        null_mask=null_mask[:, selected_positions],
    )


def validate_fold_feature_support(
    training_values: Any,
    validation_values: Any,
    *,
    training_feature_names: tuple[str, ...],
    validation_feature_names: tuple[str, ...],
) -> dict[str, Any]:
    """Reject unsupported training columns before fold-local median imputation."""
    if training_feature_names != V3_FEATURE_NAMES or validation_feature_names != V3_FEATURE_NAMES:
        raise PaySimFeatureViewError("training and validation feature order must match V3 exactly")
    train = np.asarray(training_values)
    validation = np.asarray(validation_values)
    if train.dtype != np.dtype(np.float64) or train.ndim != 2 or train.shape[1] != 24:
        raise PaySimFeatureViewError("training matrix must be float64 with exactly 24 columns")
    if (
        validation.dtype != np.dtype(np.float64)
        or validation.ndim != 2
        or validation.shape[1] != 24
    ):
        raise PaySimFeatureViewError("validation matrix must be float64 with exactly 24 columns")
    if train.shape[0] == 0:
        raise PaySimFeatureViewError("training partition must contain rows")
    if np.isinf(train).any() or np.isinf(validation).any():
        raise PaySimFeatureViewError("fold matrices may contain NaN nulls but not infinities")
    train_non_null = np.isfinite(train).sum(axis=0)
    validation_non_null = np.isfinite(validation).sum(axis=0)
    unsupported = [
        name for name, count in zip(V3_FEATURE_NAMES, train_non_null, strict=True) if count == 0
    ]
    if unsupported:
        raise PaySimFeatureViewError(
            f"all-null training features have no imputation support: {unsupported}"
        )
    return {
        "schema_id": V3_SCHEMA_ID,
        "expected_transformed_width": 24,
        "training_rows": int(train.shape[0]),
        "validation_rows": int(validation.shape[0]),
        "training_non_null_counts": {
            name: int(count) for name, count in zip(V3_FEATURE_NAMES, train_non_null, strict=True)
        },
        "validation_non_null_counts": {
            name: int(count)
            for name, count in zip(V3_FEATURE_NAMES, validation_non_null, strict=True)
        },
        "all_training_features_have_imputation_support": True,
        "validation_all_null_columns_permitted": True,
        "preprocessing_fit_partition": "training_only",
        "feature_dropping_permitted": False,
    }


def validate_transformed_fold_widths(
    training_values: Any, validation_values: Any
) -> dict[str, int]:
    """Fail if fold-local preprocessing changes either declared V3 matrix width."""
    train = np.asarray(training_values)
    validation = np.asarray(validation_values)
    if train.ndim != 2 or train.shape[1] != len(V3_FEATURE_NAMES):
        raise PaySimFeatureViewError("transformed training matrix must retain 24 columns")
    if validation.ndim != 2 or validation.shape[1] != len(V3_FEATURE_NAMES):
        raise PaySimFeatureViewError("transformed validation matrix must retain 24 columns")
    if not np.isfinite(train).all() or not np.isfinite(validation).all():
        raise PaySimFeatureViewError("transformed fold matrices must contain only finite values")
    return {
        "training_rows": int(train.shape[0]),
        "validation_rows": int(validation.shape[0]),
        "training_transformed_width": int(train.shape[1]),
        "validation_transformed_width": int(validation.shape[1]),
    }
