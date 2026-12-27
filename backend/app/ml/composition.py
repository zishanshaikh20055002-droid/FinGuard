"""Compose the established V1 features and additive V2 history features."""

from __future__ import annotations

import math
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass

import numpy as np

from app.ml.dataset import PaySimRow
from app.ml.feature_history_v2 import (
    MAX_DEVELOPMENT_STEP,
    V2_FEATURE_NAMES,
    FeatureHistoryEngine,
    TransactionEvent,
)
from app.ml.features import FEATURE_NAMES as V1_FEATURE_NAMES
from app.ml.features import FORBIDDEN_MODEL_COLUMNS, FeatureRow, generate_features

NULLABLE_FEATURE_NAMES = frozenset(
    {
        "source_log_amount_deviation_7d",
        "source_amount_robust_z_7d",
        "source_directional_amount_imbalance_7d",
        "destination_directional_amount_imbalance_7d",
    }
)
V2_ADDITIONAL_FEATURE_NAMES = V2_FEATURE_NAMES[len(V1_FEATURE_NAMES) :]


class FeatureCompositionError(ValueError):
    """The ordered feature inputs or generated outputs cannot be aligned safely."""


@dataclass(frozen=True)
class ComposedFeatureMatrix:
    """Numeric feature matrix plus row metadata kept outside model columns.

    Contract-defined nulls are represented as ``numpy.nan`` in ``values`` and marked
    explicitly in ``null_mask``. No non-finite feature value is otherwise accepted.
    ``row_ids``, ``steps`` and ``labels`` remain parallel metadata, not columns.
    """

    feature_names: tuple[str, ...]
    row_ids: tuple[int, ...]
    steps: tuple[int, ...]
    labels: tuple[int, ...]
    values: np.ndarray
    null_mask: np.ndarray

    def __post_init__(self) -> None:
        if self.feature_names != V2_FEATURE_NAMES or len(set(self.feature_names)) != 25:
            raise FeatureCompositionError(
                "composed feature schema must match the 25-name V2 schema"
            )
        if set(self.feature_names) & FORBIDDEN_MODEL_COLUMNS:
            raise FeatureCompositionError("prohibited source field entered model feature schema")
        row_count = len(self.row_ids)
        if not (len(self.steps) == len(self.labels) == row_count):
            raise FeatureCompositionError("row metadata lengths do not match feature rows")
        if len(set(self.row_ids)) != row_count:
            raise FeatureCompositionError("composed row identities must be unique")

        values = np.asarray(self.values)
        mask = np.asarray(self.null_mask)
        expected_shape = (row_count, len(self.feature_names))
        if values.shape != expected_shape or values.dtype != np.dtype(np.float64):
            raise FeatureCompositionError("feature values must be a float64 matrix with 25 columns")
        if mask.shape != expected_shape or mask.dtype != np.dtype(bool):
            raise FeatureCompositionError(
                "null mask must be a boolean matrix matching feature values"
            )
        for column, name in enumerate(self.feature_names):
            if name not in NULLABLE_FEATURE_NAMES and mask[:, column].any():
                raise FeatureCompositionError(f"feature {name} does not permit null values")
        if mask.any() and not np.isnan(values[mask]).all():
            raise FeatureCompositionError("explicit null cells must use NaN representation")
        if (~mask).any() and not np.isfinite(values[~mask]).all():
            raise FeatureCompositionError("unmasked feature values must be finite")

        values = values.copy()
        mask = mask.copy()
        values.setflags(write=False)
        mask.setflags(write=False)
        object.__setattr__(self, "values", values)
        object.__setattr__(self, "null_mask", mask)


def _validate_rows(rows: Iterable[PaySimRow]) -> list[PaySimRow]:
    try:
        materialized = list(rows)
    except TypeError as exc:
        raise FeatureCompositionError("rows must be an iterable of PaySimRow values") from exc

    identities: set[int] = set()
    previous_step = 0
    for index, row in enumerate(materialized):
        if not isinstance(row, PaySimRow):
            raise FeatureCompositionError(f"input row {index} is not a PaySimRow")
        if (
            isinstance(row.row_number, bool)
            or not isinstance(row.row_number, int)
            or row.row_number < 1
        ):
            raise FeatureCompositionError("row_number must be a positive integer identity")
        if row.row_number in identities:
            raise FeatureCompositionError("duplicate input row_number")
        identities.add(row.row_number)
        if (
            isinstance(row.step, bool)
            or not isinstance(row.step, int)
            or row.step < 1
            or row.step > MAX_DEVELOPMENT_STEP
        ):
            raise FeatureCompositionError("step must be an integer in the development range 1..631")
        if row.step < previous_step:
            raise FeatureCompositionError(
                "input rows must be chronological; same-step order is preserved"
            )
        previous_step = row.step
        if isinstance(row.amount, bool) or not isinstance(row.amount, (int, float)):
            raise FeatureCompositionError("amount must be a finite non-negative number")
        try:
            amount = float(row.amount)
        except (OverflowError, ValueError) as exc:
            raise FeatureCompositionError("amount must be a finite non-negative number") from exc
        if not math.isfinite(amount) or amount < 0:
            raise FeatureCompositionError("amount must be a finite non-negative number")
        if (
            not isinstance(row.source, str)
            or not row.source.strip()
            or not isinstance(row.destination, str)
            or not row.destination.strip()
        ):
            raise FeatureCompositionError("source and destination keys must be non-empty strings")
        if isinstance(row.label, bool) or not isinstance(row.label, int) or row.label not in (0, 1):
            raise FeatureCompositionError("label must be the separate binary target 0 or 1")
    return materialized


def _check_v1_rows(rows: list[PaySimRow]) -> dict[int, FeatureRow]:
    generated = list(generate_features(rows))
    if len(generated) != len(rows):
        raise FeatureCompositionError("V1 generator changed observation count")
    by_id: dict[int, FeatureRow] = {}
    for source, result in zip(rows, generated, strict=True):
        if result.row_number != source.row_number:
            raise FeatureCompositionError("V1 output row order or identity does not match input")
        if result.row_number in by_id:
            raise FeatureCompositionError("V1 generator returned a duplicated row identity")
        if result.step != source.step or result.label != source.label:
            raise FeatureCompositionError("V1 output label/step alignment differs from input")
        if len(result.values) != len(V1_FEATURE_NAMES):
            raise FeatureCompositionError("V1 output width differs from the original 14 features")
        if any(not math.isfinite(float(value)) for value in result.values):
            raise FeatureCompositionError("V1 generator returned a non-finite feature")
        by_id[result.row_number] = result
    return by_id


def _check_v2_rows(rows: list[PaySimRow]) -> dict[int, dict[str, float | int | None]]:
    by_step: dict[int, list[PaySimRow]] = defaultdict(list)
    for row in rows:
        by_step[row.step].append(row)

    engine = FeatureHistoryEngine()
    by_id: dict[int, dict[str, float | int | None]] = {}
    for step, batch in by_step.items():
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
        generated = engine.process_step(step, events)
        expected_ids = {row.row_number for row in batch}
        actual_ids = [record.row_id for record in generated]
        if len(generated) != len(batch) or len(set(actual_ids)) != len(actual_ids):
            raise FeatureCompositionError("V2 engine changed row count or duplicated row identity")
        if set(actual_ids) != expected_ids:
            raise FeatureCompositionError("V2 engine returned missing or unexpected row identities")
        for record in generated:
            if record.step != step:
                raise FeatureCompositionError("V2 output step does not match its input row")
            if tuple(record.features) != V2_ADDITIONAL_FEATURE_NAMES:
                raise FeatureCompositionError(
                    "V2 output is not the exact ordered 11-feature suffix"
                )
            by_id[int(record.row_id)] = record.features
    if len(by_id) != len(rows):
        raise FeatureCompositionError("V2 engine changed total observation count")
    return by_id


def compose_features(rows: Iterable[PaySimRow]) -> ComposedFeatureMatrix:
    """Build an ordered 25-column matrix from one chronological PaySim row history.

    The complete input is validated before either feature implementation runs. V1 and V2
    receive the same materialized transaction history. V1 order is checked directly;
    V2 outputs are keyed back to stable row identities and checked for exact membership
    before the original input order is emitted. All rows in a step use pre-step history.
    """
    source_rows = _validate_rows(rows)
    if V2_FEATURE_NAMES[: len(V1_FEATURE_NAMES)] != V1_FEATURE_NAMES:
        raise FeatureCompositionError("V1 feature names are no longer the exact V2 schema prefix")
    if len(V1_FEATURE_NAMES) != 14 or len(V2_ADDITIONAL_FEATURE_NAMES) != 11:
        raise FeatureCompositionError("composition requires 14 V1 features and 11 V2 additions")
    v1_by_id = _check_v1_rows(source_rows)
    v2_by_id = _check_v2_rows(source_rows)
    matrix_rows: list[list[float]] = []
    mask_rows: list[list[bool]] = []

    for row in source_rows:
        v1 = v1_by_id[row.row_number].values
        v2 = v2_by_id[row.row_number]
        if tuple(v2) != V2_ADDITIONAL_FEATURE_NAMES:
            raise FeatureCompositionError("row V2 feature order differs from schema suffix")
        combined: list[float] = []
        nulls: list[bool] = []
        for name, value in zip(V1_FEATURE_NAMES, v1, strict=True):
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise FeatureCompositionError(f"V1 feature {name} is not numeric")
            converted = float(value)
            if not math.isfinite(converted):
                raise FeatureCompositionError(f"V1 feature {name} is not finite")
            combined.append(converted)
            nulls.append(False)
        for name in V2_ADDITIONAL_FEATURE_NAMES:
            value = v2[name]
            if value is None:
                if name not in NULLABLE_FEATURE_NAMES:
                    raise FeatureCompositionError(f"V2 feature {name} unexpectedly returned null")
                combined.append(float("nan"))
                nulls.append(True)
                continue
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise FeatureCompositionError(f"V2 feature {name} is not numeric or null")
            converted = float(value)
            if not math.isfinite(converted):
                raise FeatureCompositionError(f"V2 feature {name} is non-finite")
            combined.append(converted)
            nulls.append(False)
        if len(combined) != 25:
            raise FeatureCompositionError("composed row does not have exactly 25 columns")
        matrix_rows.append(combined)
        mask_rows.append(nulls)

    values = np.asarray(matrix_rows, dtype=np.float64).reshape((len(source_rows), 25))
    null_mask = np.asarray(mask_rows, dtype=bool).reshape((len(source_rows), 25))
    return ComposedFeatureMatrix(
        feature_names=V2_FEATURE_NAMES,
        row_ids=tuple(row.row_number for row in source_rows),
        steps=tuple(row.step for row in source_rows),
        labels=tuple(row.label for row in source_rows),
        values=values,
        null_mask=null_mask,
    )
