"""Optional CPU baseline training and fraud-oriented metric helpers."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

RANDOM_SEED = 20261031


@dataclass(frozen=True)
class FittedBaseline:
    name: str
    estimator: Any
    training_seconds: float


def train_baselines(x_train, y_train) -> list[FittedBaseline]:
    """Fit deterministic dummy, logistic and bounded CPU gradient-boosting baselines."""
    try:
        from sklearn.dummy import DummyClassifier
        from sklearn.ensemble import GradientBoostingClassifier
        from sklearn.impute import SimpleImputer
        from sklearn.linear_model import LogisticRegression
        from sklearn.pipeline import make_pipeline
        from sklearn.preprocessing import StandardScaler
    except ImportError as exc:
        raise RuntimeError(
            "Install FinGuard's optional [ml] dependencies to train baselines"
        ) from exc
    if len(set(y_train)) != 2:
        raise ValueError("training partition must contain both labels")
    models = [
        (
            "dummy_prevalence",
            make_pipeline(
                SimpleImputer(strategy="median"),
                DummyClassifier(strategy="prior", random_state=RANDOM_SEED),
            ),
        ),
        (
            "logistic_regression",
            make_pipeline(
                SimpleImputer(strategy="median"),
                StandardScaler(),
                LogisticRegression(class_weight="balanced", max_iter=500, random_state=RANDOM_SEED),
            ),
        ),
        (
            "gradient_boosting",
            make_pipeline(
                SimpleImputer(strategy="median"),
                GradientBoostingClassifier(
                    n_estimators=100,
                    learning_rate=0.05,
                    max_depth=3,
                    max_leaf_nodes=15,
                    random_state=RANDOM_SEED,
                    subsample=0.8,
                ),
            ),
        ),
    ]
    output = []
    for name, estimator in models:
        start = time.perf_counter()
        if name == "gradient_boosting":
            positives = sum(y_train)
            negatives = len(y_train) - positives
            weights = [
                len(y_train) / (2 * positives) if y else len(y_train) / (2 * negatives)
                for y in y_train
            ]
            estimator.fit(x_train, y_train, gradientboostingclassifier__sample_weight=weights)
        else:
            estimator.fit(x_train, y_train)
        output.append(FittedBaseline(name, estimator, time.perf_counter() - start))
    return output


def classification_metrics(y_true, probabilities, threshold: float) -> dict[str, Any]:
    import math

    if not y_true or len(y_true) != len(probabilities) or threshold < 0 or threshold > 1:
        raise ValueError("invalid metric inputs")
    if any(label not in (0, 1) for label in y_true) or any(
        not math.isfinite(float(probability)) or not 0 <= probability <= 1
        for probability in probabilities
    ):
        raise ValueError("labels and probabilities must be binary and finite")
    predictions = [int(probability >= threshold) for probability in probabilities]
    tp = sum(
        actual == 1 and predicted == 1
        for actual, predicted in zip(y_true, predictions, strict=True)
    )
    tn = sum(
        actual == 0 and predicted == 0
        for actual, predicted in zip(y_true, predictions, strict=True)
    )
    fp = sum(
        actual == 0 and predicted == 1
        for actual, predicted in zip(y_true, predictions, strict=True)
    )
    fn = sum(
        actual == 1 and predicted == 0
        for actual, predicted in zip(y_true, predictions, strict=True)
    )
    negatives = tn + fp
    positives = tp + fn
    precision_value = tp / (tp + fp) if tp + fp else 0.0
    recall_value = tp / positives if positives else 0.0
    f2_denominator = 5 * tp + 4 * fn + fp
    f1_value = 2 * tp / (2 * tp + fp + fn) if 2 * tp + fp + fn else 0.0
    f2_value = 5 * tp / f2_denominator if f2_denominator else 0.0

    ordered = sorted(
        zip(probabilities, y_true, strict=True), key=lambda pair: pair[0], reverse=True
    )
    true_positives = false_positives = 0
    average_precision = 0.0
    index = 0
    while index < len(ordered):
        end = index
        group_positive = group_negative = 0
        while end < len(ordered) and ordered[end][0] == ordered[index][0]:
            group_positive += ordered[end][1] == 1
            group_negative += ordered[end][1] == 0
            end += 1
        true_positives += group_positive
        false_positives += group_negative
        if positives:
            average_precision += (group_positive / positives) * (
                true_positives / (true_positives + false_positives)
            )
        index = end

    roc_auc = None
    if positives and negatives:
        ascending = sorted(zip(probabilities, y_true, strict=True), key=lambda pair: pair[0])
        positive_rank_sum = 0.0
        rank = 1
        index = 0
        while index < len(ascending):
            end = index + 1
            while end < len(ascending) and ascending[end][0] == ascending[index][0]:
                end += 1
            average_rank = (rank + rank + end - index - 1) / 2
            positive_rank_sum += average_rank * sum(label == 1 for _, label in ascending[index:end])
            rank += end - index
            index = end
        roc_auc = (positive_rank_sum - positives * (positives + 1) / 2) / (positives * negatives)
    brier = sum(
        (float(probability) - label) ** 2
        for label, probability in zip(y_true, probabilities, strict=True)
    ) / len(y_true)
    return {
        "threshold": threshold,
        "samples": len(y_true),
        "positive_count": positives,
        "negative_count": negatives,
        "precision": precision_value,
        "recall": recall_value,
        "f1": f1_value,
        "f2": f2_value,
        "roc_auc": roc_auc,
        "average_precision": average_precision,
        "confusion_matrix": {"tn": int(tn), "fp": int(fp), "fn": int(fn), "tp": int(tp)},
        "false_positive_rate": fp / negatives if negatives else None,
        "false_negative_rate": fn / positives if positives else None,
        "brier_score": brier,
    }


def select_validation_threshold(y_true, probabilities, *, beta: float = 2.0) -> float:
    """Select by validation F-beta; test labels are intentionally not accepted here."""
    if beta <= 0 or len(y_true) != len(probabilities) or not y_true:
        raise ValueError("invalid validation data or beta")
    ordered_probabilities = sorted(float(value) for value in probabilities)
    quantiles = {
        ordered_probabilities[
            min(len(ordered_probabilities) - 1, int(q * (len(ordered_probabilities) - 1)))
        ]
        for q in (index / 20 for index in range(21))
    }
    candidates = sorted({0.05, 0.1, 0.2, 0.3, 0.5, 0.7, 0.9, *quantiles})
    # Deterministic tie-break prefers the higher threshold to reduce false-positive burden.
    return max(candidates, key=lambda value: (_fbeta(y_true, probabilities, value, beta), value))


def _fbeta(y_true, probabilities, threshold: float, beta: float) -> float:
    true_positive = false_positive = false_negative = 0
    for actual, probability in zip(y_true, probabilities, strict=True):
        predicted = probability >= threshold
        true_positive += actual == 1 and predicted
        false_positive += actual == 0 and predicted
        false_negative += actual == 1 and not predicted
    beta_squared = beta**2
    denominator = (
        (1 + beta_squared) * true_positive + beta_squared * false_negative + false_positive
    )
    return (1 + beta_squared) * true_positive / denominator if denominator else 0.0
