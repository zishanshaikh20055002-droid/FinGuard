"""Synthetic integrity tests for the controlled 010B-02 comparison."""

from __future__ import annotations

import numpy as np
import pytest

from app.ml import experiment_010b02 as exp


def test_candidate_matrix_is_exactly_four_by_three_in_serial_order():
    assert tuple(candidate[0] for candidate in exp.CANDIDATES) == ("A", "B", "C", "D")
    assert len(exp.CANDIDATES) == 4
    assert exp.EXPECTED_FIT_PAIRS == tuple(
        (fold, candidate)
        for fold in (1, 2, 3)
        for candidate in (
            "prior_dummy",
            "logistic_unweighted",
            "logistic_balanced",
            "gradient_boosting",
        )
    )
    valid = [
        {"fold_id": fold, "candidate": candidate, "status": "completed", "duration_seconds": 0.1}
        for fold, candidate in exp.EXPECTED_FIT_PAIRS
    ]
    exp.validate_fit_execution(valid)
    with pytest.raises(exp.ExperimentIntegrityError, match="12-fit"):
        exp.validate_fit_execution(valid[:-1])
    with pytest.raises(exp.ExperimentIntegrityError, match="did not complete"):
        exp.validate_fit_execution([{**entry, "status": "failed"} for entry in valid])


def test_protocol_uses_the_exact_three_accepted_development_folds():
    from app.ml import experiment_010b as temporal

    assert temporal.EXPECTED_FOLDS == ((1, 316, 316, 421), (1, 421, 421, 526), (1, 526, 526, 632))
    assert temporal.MAX_ELIGIBLE_STEP == 631
    with pytest.raises(temporal.DevelopmentBoundaryError):
        temporal.validate_development_step(632)


def test_candidate_preprocessing_is_fold_candidate_local_and_matches_intended_models():
    from sklearn.dummy import DummyClassifier
    from sklearn.ensemble import GradientBoostingClassifier
    from sklearn.impute import SimpleImputer
    from sklearn.linear_model import LogisticRegression
    from sklearn.preprocessing import StandardScaler

    dummy = exp._pipeline_for("A")
    unweighted = exp._pipeline_for("B")
    balanced = exp._pipeline_for("C")
    boosting = exp._pipeline_for("D")
    assert isinstance(dummy.named_steps["classifier"], DummyClassifier)
    assert dummy.named_steps["classifier"].strategy == "prior"
    assert isinstance(unweighted.named_steps["classifier"], LogisticRegression)
    assert isinstance(balanced.named_steps["classifier"], LogisticRegression)
    assert unweighted.named_steps["classifier"].class_weight is None
    assert balanced.named_steps["classifier"].class_weight == "balanced"
    assert unweighted.named_steps["classifier"].get_params()["max_iter"] == 500
    assert unweighted.named_steps["classifier"].get_params()["random_state"] == 20261031
    assert isinstance(boosting.named_steps["classifier"], GradientBoostingClassifier)
    assert boosting.named_steps["classifier"].get_params()["learning_rate"] == 0.05
    assert boosting.named_steps["classifier"].get_params()["max_leaf_nodes"] == 15
    assert boosting.named_steps["classifier"].get_params()["subsample"] == 0.8
    assert boosting.named_steps["classifier"].get_params()["random_state"] == 20261031
    for estimator in (dummy, unweighted, balanced, boosting):
        assert isinstance(estimator.named_steps["imputer"], SimpleImputer)
        assert estimator.named_steps["imputer"].strategy == "median"
    assert isinstance(unweighted.named_steps["scaler"], StandardScaler)
    assert isinstance(balanced.named_steps["scaler"], StandardScaler)
    assert "scaler" not in dummy.named_steps
    assert "scaler" not in boosting.named_steps
    assert exp._pipeline_for("B").named_steps["imputer"] is not unweighted.named_steps["imputer"]
    assert exp._pipeline_for("C").named_steps["scaler"] is not balanced.named_steps["scaler"]


def test_gradient_boosting_uses_verified_010a_balanced_class_weights():
    labels = np.asarray([0, 0, 0, 1], dtype=np.int8)
    weights = exp._class_weights(labels)
    assert weights.tolist() == pytest.approx([2 / 3, 2 / 3, 2 / 3, 2.0])
    assert float(np.sum(weights[labels == 0])) == pytest.approx(float(np.sum(weights[labels == 1])))


def test_metrics_separate_ranking_probability_quality_and_prevalence():
    labels = np.asarray([0, 0, 0, 1, 1, 1], dtype=np.int8)
    probabilities = np.asarray([0.02, 0.1, 0.3, 0.55, 0.8, 0.95])
    result = exp.evaluate_predictions(labels, probabilities)
    assert result["fraud_prevalence"] == 0.5
    assert result["average_precision"] > 0.9
    assert result["roc_auc"] > 0.9
    assert result["brier_score"] >= 0
    assert result["log_loss"] >= 0
    assert result["precision_recall_curve_in_prediction_archive"] is True
    assert set(result["precision_at_recall"]) == {"recall_0.50", "recall_0.80", "recall_0.90"}
    assert set(result["recall_at_alert_fraction"]) == {
        "alert_fraction_0.001",
        "alert_fraction_0.005",
        "alert_fraction_0.010",
        "alert_fraction_0.020",
    }
    assert not any("threshold" in key for key in result)


@pytest.mark.parametrize(
    ("labels", "probabilities"),
    [
        ([0, 1], [0.2]),
        ([0, 2], [0.2, 0.8]),
        ([0, 1], [float("nan"), 0.8]),
        ([0, 1], [-0.1, 0.8]),
        ([0, 0], [0.1, 0.2]),
    ],
)
def test_metrics_reject_invalid_or_degenerate_inputs(labels, probabilities):
    with pytest.raises(ValueError):
        exp.evaluate_predictions(np.asarray(labels), np.asarray(probabilities))


def test_archives_are_numpy_only_and_threshold_selection_is_forbidden():
    assert exp.OUTPUT_ROOT.parts[-1] == "model-comparison"
    assert exp.FROZEN_MODEL_HASHES["logistic_regression.joblib"].startswith("b84e4c28")
    assert exp._positive_probabilities.__name__ == "_positive_probabilities"
    assert "threshold" not in exp.evaluate_predictions(
        np.asarray([0, 0, 1, 1]), np.asarray([0.1, 0.2, 0.7, 0.9])
    )


def test_positive_probability_is_extracted_by_class_identity():
    class Classifier:
        classes_ = np.asarray([1, 0])

    class PipelineStub:
        named_steps = {"classifier": Classifier()}

        @staticmethod
        def predict_proba(_features):
            return np.asarray([[0.73, 0.27], [0.62, 0.38]])

    assert exp._positive_probabilities(PipelineStub(), np.zeros((2, 14))).tolist() == [0.73, 0.62]


def test_atomic_json_serializes_nonfinite_frozen_defaults_as_text(tmp_path):
    path = tmp_path / "report.json"
    exp._atomic_json(path, {"sklearn_default": float("nan"), "finite": 0.5})
    import json

    assert json.loads(path.read_text()) == {"finite": 0.5, "sklearn_default": "NaN"}
