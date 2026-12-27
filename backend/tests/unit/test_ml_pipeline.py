import csv
import hashlib
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.ml.dataset import DatasetValidationError, audit_dataset, iter_validated
from app.ml.features import (
    FEATURE_NAMES,
    ONLINE_FEATURE_MAPPING,
    generate_features,
    validate_feature_schema,
)
from app.ml.inference import (
    OfflineFraudModel,
    benchmark_inference,
    load_artifact,
    validate_vector,
)
from app.ml.splits import chronological_boundaries, partition_for_step
from app.ml.training import classification_metrics, select_validation_threshold

FIELDS = [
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
]


def write_dataset(path: Path, rows: list[dict]) -> None:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)


def row(step, source="a", destination="b", amount="10", label="0", kind="TRANSFER"):
    return {
        "step": str(step),
        "type": kind,
        "amount": amount,
        "nameOrig": source,
        "oldbalanceOrg": "100",
        "newbalanceOrig": "90",
        "nameDest": destination,
        "oldbalanceDest": "20",
        "newbalanceDest": "30",
        "isFraud": label,
        "isFlaggedFraud": "0",
    }


def test_dataset_adapter_validates_and_filters_transfer_only(tmp_path):
    path = tmp_path / "fixture.csv"
    write_dataset(path, [row(0), row(1, kind="CASH_OUT", label="1"), row(2, label="1")])
    report = audit_dataset(path)
    assert report.source_rows == 3
    assert report.transfer_rows == 2
    assert report.excluded_non_transfer_rows == 1
    assert report.transfer_fraud == 1
    assert report.transfer_legitimate == 1
    assert report.sha256
    assert [kind for _, kind in iter_validated(path)] == ["TRANSFER", "CASH_OUT", "TRANSFER"]


def test_zero_amount_non_transfer_is_reported_but_transfer_is_rejected(tmp_path):
    path = tmp_path / "zero-non-transfer.csv"
    write_dataset(path, [row(0, amount="0", kind="CASH_OUT")])
    report = audit_dataset(path)
    assert report.invalid_rows == 0
    assert report.invalid_amount_rows == 1
    assert report.nonpositive_amount_counts_by_type == {"CASH_OUT": 1}

    write_dataset(path, [row(0, amount="0", kind="TRANSFER")])
    with pytest.raises(DatasetValidationError):
        audit_dataset(path)


@pytest.mark.parametrize(
    "bad", [row(-1), row(0, amount="nan"), row(0, amount="0"), row(0, label="2"), row(0, source="")]
)
def test_dataset_adapter_rejects_invalid_values(tmp_path, bad):
    path = tmp_path / "bad.csv"
    write_dataset(path, [bad])
    with pytest.raises(DatasetValidationError):
        audit_dataset(path)


def test_dataset_adapter_rejects_out_of_order_and_exact_duplicate(tmp_path):
    path = tmp_path / "bad.csv"
    write_dataset(path, [row(2), row(1)])
    with pytest.raises(DatasetValidationError, match="not chronological"):
        audit_dataset(path)
    write_dataset(path, [row(1), row(1)])
    with pytest.raises(DatasetValidationError, match="duplicate"):
        audit_dataset(path)


def test_hourly_features_score_whole_group_before_applying_any_rows():
    from app.ml.dataset import PaySimRow

    generated = list(
        generate_features(
            [
                PaySimRow(2, 1, 10.0, "a", "b", 0),
                PaySimRow(3, 1, 20.0, "a", "c", 1),
                PaySimRow(4, 2, 5.0, "a", "d", 0),
            ]
        )
    )
    assert len(generated[0].values) == len(FEATURE_NAMES)
    assert generated[0].values[1] == generated[1].values[1] == 0
    assert generated[2].values[1] == 2
    assert generated[2].values[2] == 30
    assert generated[2].values[0] == 5


def test_hourly_features_preserve_inclusive_lower_boundary_for_seven_days():
    from app.ml.dataset import PaySimRow

    generated = list(
        generate_features(
            [
                PaySimRow(2, 1, 11.0, "source", "first", 0),
                PaySimRow(3, 169, 7.0, "source", "second", 0),
                PaySimRow(4, 170, 5.0, "source", "third", 0),
            ]
        )
    )
    assert generated[1].values[9] == 1
    assert generated[1].values[4] == 11
    assert generated[2].values[9] == 1
    assert generated[2].values[4] == 7


def test_chronological_splits_and_exact_feature_order():
    split = chronological_boundaries(range(100))
    assert (split.train_start, split.train_end_exclusive) == (0, 70)
    assert (split.validation_start, split.validation_end_exclusive) == (70, 85)
    assert (split.test_start, split.test_end_exclusive) == (85, 100)
    assert partition_for_step(69, split) == "train"
    assert partition_for_step(70, split) == "validation"
    assert partition_for_step(85, split) == "test"
    assert validate_feature_schema(FEATURE_NAMES) == FEATURE_NAMES
    assert set(FEATURE_NAMES) - {"transaction_amount_sim_units"} == set(ONLINE_FEATURE_MAPPING)
    with pytest.raises(ValueError, match="schema"):
        validate_feature_schema(reversed(FEATURE_NAMES))


def test_inference_rejects_missing_unexpected_nonfinite_and_reordered_fields():
    values = dict(zip(FEATURE_NAMES, [0.0] * len(FEATURE_NAMES), strict=True))
    assert len(validate_vector(values)) == len(FEATURE_NAMES)
    with pytest.raises(ValueError, match="order"):
        validate_vector(dict(reversed(list(values.items()))))
    with pytest.raises(ValueError, match="missing"):
        validate_vector(dict(list(values.items())[:-1]))
    values[FEATURE_NAMES[0]] = float("inf")
    with pytest.raises(ValueError, match="non-finite"):
        validate_vector(values)


def test_offline_model_returns_metadata_without_transaction_integration():
    class FakeEstimator:
        def predict_proba(self, matrix):
            return [[0.8, 0.2] for _ in matrix]

    values = dict.fromkeys(FEATURE_NAMES, 0.0)
    model = OfflineFraudModel(FakeEstimator(), name="fixture", version="1")
    score = model.score(values)
    assert score.probability == 0.2
    assert score.feature_schema_version == "paysim-transfer-hourly-v1"
    assert score.scored_at.tzinfo is not None
    assert len(model.score_batch([values, values])) == 2
    report = benchmark_inference(model, values, batch_sizes=(1, 2), repeats=2)
    assert set(report) == {"1", "2"}


def test_fraud_metrics_and_validation_threshold_are_deterministic():
    metrics = classification_metrics([0, 0, 1, 1], [0.1, 0.4, 0.35, 0.8], 0.5)
    assert metrics["confusion_matrix"] == {"tn": 2, "fp": 0, "fn": 1, "tp": 1}
    assert metrics["precision"] == 1
    assert metrics["recall"] == 0.5
    assert metrics["f1"] == pytest.approx(2 / 3)
    assert metrics["f2"] == pytest.approx(5 / 9)
    assert metrics["roc_auc"] == pytest.approx(0.75)
    assert metrics["average_precision"] == pytest.approx(5 / 6)
    assert metrics["brier_score"] == pytest.approx(0.158125)
    threshold = select_validation_threshold([0, 0, 1, 1], [0.1, 0.4, 0.35, 0.8])
    assert threshold == select_validation_threshold([0, 0, 1, 1], [0.1, 0.4, 0.35, 0.8])


def test_artifact_loader_checks_hash_schema_and_version(tmp_path, monkeypatch):
    artifact = tmp_path / "fixture.joblib"
    artifact.write_bytes(b"fixture artifact bytes")
    expected_hash = hashlib.sha256(artifact.read_bytes()).hexdigest()

    class FakeEstimator:
        def predict_proba(self, matrix):
            return [[0.9, 0.1] for _ in matrix]

    payload = {
        "feature_schema_version": "paysim-transfer-hourly-v1",
        "feature_names": list(FEATURE_NAMES),
        "model_name": "fixture",
        "model_version": "1.0.0",
        "estimator": FakeEstimator(),
    }
    monkeypatch.setitem(
        __import__("sys").modules, "joblib", SimpleNamespace(load=lambda _: payload)
    )
    model = load_artifact(artifact, expected_sha256=expected_hash)
    assert model.name == "fixture"
    with pytest.raises(ValueError, match="hash"):
        load_artifact(artifact, expected_sha256="0" * 64)
    payload["model_version"] = "999"
    with pytest.raises(ValueError, match="version"):
        load_artifact(artifact, expected_sha256=expected_hash)
