from __future__ import annotations

import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest
from sklearn.impute import SimpleImputer

from app.ml.composition import ComposedFeatureMatrix, compose_features
from app.ml.dataset import PaySimRow
from app.ml.feature_history_v2 import V2_FEATURE_NAMES
from app.ml.features import FEATURE_NAMES as V1_FEATURE_NAMES
from app.ml.paysim_feature_view import (
    EXCLUDED_FEATURE_NAME,
    V2_SCHEMA_ID,
    V3_FEATURE_NAMES,
    V3_SCHEMA_ID,
    PaySimFeatureViewError,
    project_paysim_v3_features,
    validate_fold_feature_support,
    validate_transformed_fold_widths,
)

SCHEMA_PATH = Path(
    "artifacts/fraud-improvement/experiment-010B/feature-comparison-v3-paysim-development/feature-schema-v3.json"
)


def _rows() -> list[PaySimRow]:
    # This ledger intentionally has two transactions at step 1 and two at step 2.
    return [
        PaySimRow(101, 1, 100.0, "src-a", "dst-b", 0),
        PaySimRow(102, 1, 200.0, "src-a", "dst-c", 1),
        PaySimRow(103, 2, 300.0, "src-a", "dst-b", 0),
        PaySimRow(104, 2, 400.0, "src-a", "dst-b", 0),
        PaySimRow(105, 3, 500.0, "src-a", "dst-b", 1),
    ]


def _project(rows: list[PaySimRow] | None = None):
    composed = compose_features(_rows() if rows is None else rows)
    return composed, project_paysim_v3_features(composed, source_schema_id=V2_SCHEMA_ID)


def _malformed_source(composed: ComposedFeatureMatrix, **updates):
    fields = {
        "feature_names": composed.feature_names,
        "row_ids": composed.row_ids,
        "steps": composed.steps,
        "labels": composed.labels,
        "values": composed.values,
        "null_mask": composed.null_mask,
    }
    fields.update(updates)
    return SimpleNamespace(**fields)


def test_valid_projection_is_exactly_25_to_24_and_drops_only_robust_z():
    composed, projected = _project()
    assert len(composed.feature_names) == 25
    assert len(projected.feature_names) == 24
    assert projected.schema_id == V3_SCHEMA_ID
    assert projected.feature_names == tuple(
        name for name in V2_FEATURE_NAMES if name != EXCLUDED_FEATURE_NAME
    )
    assert EXCLUDED_FEATURE_NAME not in projected.feature_names
    assert set(projected.feature_names) == set(composed.feature_names) - {EXCLUDED_FEATURE_NAME}


def test_versioned_schema_artifact_has_exact_names_and_valid_canonical_hash():
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    recorded_hash = schema.pop("schema_sha256")
    canonical = json.dumps(schema, sort_keys=True, separators=(",", ":"), allow_nan=False)
    actual_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    assert recorded_hash == actual_hash
    assert schema["schema_id"] == V3_SCHEMA_ID
    assert schema["source_schema_id"] == V2_SCHEMA_ID
    assert schema["feature_count"] == 24
    assert tuple(schema["ordered_feature_names"]) == V3_FEATURE_NAMES
    assert schema["ordered_feature_names"][:14] == list(V1_FEATURE_NAMES)
    assert EXCLUDED_FEATURE_NAME not in schema["ordered_feature_names"]
    assert len(schema["features"]) == 24
    assert all(feature["type"] == "float64" for feature in schema["features"])


def test_projection_preserves_all_v1_values_in_the_original_order():
    composed, projected = _project()
    v1_width = len(V1_FEATURE_NAMES)
    assert projected.feature_names[:v1_width] == V1_FEATURE_NAMES
    np.testing.assert_array_equal(projected.values[:, :v1_width], composed.values[:, :v1_width])


def test_projection_preserves_remaining_ten_v2_values_in_their_original_order():
    composed, projected = _project()
    retained_v2 = tuple(name for name in V2_FEATURE_NAMES[14:] if name != EXCLUDED_FEATURE_NAME)
    assert projected.feature_names[14:] == retained_v2
    source_positions = [composed.feature_names.index(name) for name in retained_v2]
    np.testing.assert_array_equal(projected.values[:, 14:], composed.values[:, source_positions])


def test_every_retained_column_matches_composer_exactly_including_nulls():
    composed, projected = _project()
    source_positions = [composed.feature_names.index(name) for name in projected.feature_names]
    np.testing.assert_array_equal(
        projected.values, composed.values[:, source_positions], strict=True
    )
    np.testing.assert_array_equal(
        projected.null_mask, composed.null_mask[:, source_positions], strict=True
    )


def test_retained_null_values_and_explicit_mask_remain_aligned():
    _, projected = _project()
    assert projected.null_mask.any()
    assert np.isnan(projected.values[projected.null_mask]).all()
    assert np.isfinite(projected.values[~projected.null_mask]).all()
    for index, name in enumerate(projected.feature_names):
        if name in {
            "source_log_amount_deviation_7d",
            "source_directional_amount_imbalance_7d",
            "destination_directional_amount_imbalance_7d",
        }:
            assert np.array_equal(
                np.isnan(projected.values[:, index]), projected.null_mask[:, index]
            )


def test_row_identity_order_steps_and_labels_remain_separate_from_features():
    composed, projected = _project()
    assert projected.row_ids == composed.row_ids == (101, 102, 103, 104, 105)
    assert projected.steps == composed.steps == (1, 1, 2, 2, 3)
    assert projected.labels == composed.labels == (0, 1, 0, 0, 1)
    assert projected.values.shape == (5, 24)
    assert projected.values.dtype == np.dtype(np.float64)
    assert not {"row_id", "step", "label", "nameOrig", "nameDest"} & set(projected.feature_names)


def test_missing_source_feature_is_rejected():
    composed, _ = _project()
    broken = _malformed_source(composed, feature_names=composed.feature_names[:-1])
    with pytest.raises(PaySimFeatureViewError, match="missing features"):
        project_paysim_v3_features(broken, source_schema_id=V2_SCHEMA_ID)


def test_duplicate_source_feature_name_is_rejected():
    composed, _ = _project()
    duplicate = (*composed.feature_names[:-1], composed.feature_names[0])
    broken = _malformed_source(composed, feature_names=duplicate)
    with pytest.raises(PaySimFeatureViewError, match="duplicate"):
        project_paysim_v3_features(broken, source_schema_id=V2_SCHEMA_ID)


def test_unexpected_source_feature_is_rejected():
    composed, _ = _project()
    unexpected = (*composed.feature_names, "unexpected_feature")
    broken = _malformed_source(composed, feature_names=unexpected)
    with pytest.raises(PaySimFeatureViewError, match="unexpected features"):
        project_paysim_v3_features(broken, source_schema_id=V2_SCHEMA_ID)


def test_reordered_source_feature_names_are_rejected():
    composed, _ = _project()
    reordered = (composed.feature_names[1], composed.feature_names[0], *composed.feature_names[2:])
    broken = _malformed_source(composed, feature_names=reordered)
    with pytest.raises(PaySimFeatureViewError, match="order differs"):
        project_paysim_v3_features(broken, source_schema_id=V2_SCHEMA_ID)


def test_wrong_source_schema_version_is_rejected():
    composed, _ = _project()
    with pytest.raises(PaySimFeatureViewError, match="source schema must"):
        project_paysim_v3_features(composed, source_schema_id=V3_SCHEMA_ID)


def test_non_finite_unmasked_source_cell_is_rejected():
    composed, _ = _project()
    values = composed.values.copy()
    values[0, 0] = np.inf
    broken = _malformed_source(composed, values=values)
    with pytest.raises(PaySimFeatureViewError, match="unmasked"):
        project_paysim_v3_features(broken, source_schema_id=V2_SCHEMA_ID)


@pytest.mark.parametrize(
    "mask",
    [np.zeros((5, 24), dtype=bool), np.zeros((4, 25), dtype=bool)],
)
def test_wrong_null_mask_shape_or_row_alignment_is_rejected(mask):
    composed, _ = _project()
    broken = _malformed_source(composed, null_mask=mask)
    with pytest.raises(PaySimFeatureViewError, match="null mask"):
        project_paysim_v3_features(broken, source_schema_id=V2_SCHEMA_ID)


def test_empty_input_projects_to_typed_zero_row_matrix():
    composed, projected = _project([])
    assert composed.values.shape == (0, 25)
    assert projected.values.shape == (0, 24)
    assert projected.null_mask.shape == (0, 24)
    assert projected.row_ids == projected.steps == projected.labels == ()


def test_multiple_transactions_within_a_step_preserve_row_order():
    _, projected = _project()
    assert projected.row_ids == (101, 102, 103, 104, 105)
    assert projected.steps == (1, 1, 2, 2, 3)


def test_same_step_transactions_do_not_enter_each_others_pair_history():
    _, projected = _project()
    pair_column = projected.feature_names.index("source_destination_pair_count_7d")
    # Both step-2 transactions see only row 101 from step 1 for this pair.
    assert projected.values[2, pair_column] == 1.0
    assert projected.values[3, pair_column] == 1.0
    # Step-1 rows cannot see each other because the whole step is scored first.
    assert projected.values[0, pair_column] == 0.0
    assert projected.values[1, pair_column] == 0.0


def test_projection_is_deterministic_across_repeated_runs():
    _, first = _project()
    _, second = _project()
    assert first.feature_names == second.feature_names
    assert first.row_ids == second.row_ids
    np.testing.assert_array_equal(first.values, second.values, strict=True)
    np.testing.assert_array_equal(first.null_mask, second.null_mask, strict=True)


def test_fold_support_validator_rejects_all_null_training_feature_before_fit():
    train = np.zeros((4, 24), dtype=np.float64)
    validation = np.zeros((2, 24), dtype=np.float64)
    train[:, 7] = np.nan
    with pytest.raises(PaySimFeatureViewError, match=V3_FEATURE_NAMES[7]):
        validate_fold_feature_support(
            train,
            validation,
            training_feature_names=V3_FEATURE_NAMES,
            validation_feature_names=V3_FEATURE_NAMES,
        )


def test_all_null_validation_column_keeps_24_width_with_training_only_imputer():
    train = np.arange(4 * 24, dtype=np.float64).reshape(4, 24)
    validation = np.arange(2 * 24, dtype=np.float64).reshape(2, 24)
    validation[:, 7] = np.nan
    support = validate_fold_feature_support(
        train,
        validation,
        training_feature_names=V3_FEATURE_NAMES,
        validation_feature_names=V3_FEATURE_NAMES,
    )
    imputer = SimpleImputer(strategy="median", keep_empty_features=False)
    train_transformed = imputer.fit_transform(train)
    validation_transformed = imputer.transform(validation)
    assert support["all_training_features_have_imputation_support"] is True
    assert support["preprocessing_fit_partition"] == "training_only"
    assert train_transformed.shape == (4, 24)
    assert validation_transformed.shape == (2, 24)
    np.testing.assert_array_equal(
        validation_transformed[:, 7], np.repeat(np.median(train[:, 7]), 2)
    )
    widths = validate_transformed_fold_widths(train_transformed, validation_transformed)
    assert widths["training_transformed_width"] == 24
    assert widths["validation_transformed_width"] == 24


def test_fold_support_validator_rejects_training_validation_order_mismatch():
    train = np.zeros((2, 24), dtype=np.float64)
    validation = np.zeros((1, 24), dtype=np.float64)
    wrong_order = (*V3_FEATURE_NAMES[1:], V3_FEATURE_NAMES[0])
    with pytest.raises(PaySimFeatureViewError, match="order must match"):
        validate_fold_feature_support(
            train,
            validation,
            training_feature_names=V3_FEATURE_NAMES,
            validation_feature_names=wrong_order,
        )
