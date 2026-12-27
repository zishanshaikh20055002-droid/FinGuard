"""Command line entry points for the reproducible PaySim offline baseline."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import platform
import random
import subprocess
from datetime import UTC, datetime
from pathlib import Path

from app.ml.dataset import (
    FORBIDDEN_FEATURES,
    audit_dataset,
    dataset_path,
    iter_validated,
)
from app.ml.features import (
    FEATURE_NAMES,
    FEATURE_SCHEMA_VERSION,
    FORBIDDEN_MODEL_COLUMNS,
    ONLINE_FEATURE_MAPPING,
    generate_features,
)
from app.ml.inference import OfflineFraudModel, benchmark_inference
from app.ml.splits import chronological_boundaries, partition_for_step
from app.ml.training import (
    RANDOM_SEED,
    classification_metrics,
    select_validation_threshold,
    train_baselines,
)


def _feature_rows(path: Path, *, detect_duplicates: bool = True):
    transfer_rows = (
        row
        for row, kind in iter_validated(path, detect_duplicates=detect_duplicates)
        if kind == "TRANSFER"
    )
    return generate_features(transfer_rows)


def _training_code_fingerprint() -> dict[str, str | bool]:
    git_commit = subprocess.run(
        ["git", "rev-parse", "HEAD"], check=True, capture_output=True, text=True
    ).stdout.strip()
    git_dirty = bool(
        subprocess.run(
            ["git", "status", "--porcelain", "--", "backend/app/ml", "pyproject.toml"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
    )
    digest = hashlib.sha256()
    code_files = sorted(Path(__file__).parent.glob("*.py"))
    code_files.append(Path("pyproject.toml"))
    for file_path in code_files:
        digest.update(file_path.as_posix().encode())
        digest.update(file_path.read_bytes())
    return {
        "commit": git_commit,
        "working_tree_dirty": git_dirty,
        "source_sha256": digest.hexdigest(),
    }


def audit(path: Path) -> dict:
    result = audit_dataset(path)
    ordered_steps = [int(step) for step in result.transfer_label_counts_by_step]
    boundaries = chronological_boundaries(ordered_steps)
    split_counts = {
        "train": {"rows": 0, "fraud": 0, "legitimate": 0, "unique_steps": 0},
        "validation": {"rows": 0, "fraud": 0, "legitimate": 0, "unique_steps": 0},
        "test": {"rows": 0, "fraud": 0, "legitimate": 0, "unique_steps": 0},
    }
    for step in ordered_steps:
        name = partition_for_step(step, boundaries)
        stats = split_counts[name]
        labels = result.transfer_label_counts_by_step[str(step)]
        stats["fraud"] += labels.get("fraud", 0)
        stats["legitimate"] += labels.get("legitimate", 0)
        stats["rows"] += sum(labels.values())
        stats["unique_steps"] += 1
    for stats in split_counts.values():
        stats["fraud_prevalence"] = stats["fraud"] / stats["rows"] if stats["rows"] else None
        stats["suitability_warning"] = (
            "fewer than 10 fraud positives" if stats["fraud"] < 10 else None
        )

    reservoir_limit = 10_000
    rng = random.Random(RANDOM_SEED)
    feature_count = [0] * len(FEATURE_NAMES)
    feature_nulls = [0] * len(FEATURE_NAMES)
    feature_sums = [0.0] * len(FEATURE_NAMES)
    feature_min = [math.inf] * len(FEATURE_NAMES)
    feature_max = [-math.inf] * len(FEATURE_NAMES)
    feature_samples: list[list[float]] = [[] for _ in FEATURE_NAMES]
    feature_rows = 0
    for item in _feature_rows(path, detect_duplicates=False):
        feature_rows += 1
        for index, value in enumerate(item.values):
            feature_count[index] += 1
            numeric = float(value)
            if not math.isfinite(numeric):
                feature_nulls[index] += 1
                continue
            feature_sums[index] += numeric
            feature_min[index] = min(feature_min[index], numeric)
            feature_max[index] = max(feature_max[index], numeric)
            sample = feature_samples[index]
            if len(sample) < reservoir_limit:
                sample.append(numeric)
            else:
                slot = rng.randrange(feature_count[index])
                if slot < reservoir_limit:
                    sample[slot] = numeric

    def sampled_quantile(values: list[float], probability: float) -> float | None:
        if not values:
            return None
        ordered = sorted(values)
        position = probability * (len(ordered) - 1)
        lower = int(position)
        upper = min(lower + 1, len(ordered) - 1)
        fraction = position - lower
        return ordered[lower] * (1 - fraction) + ordered[upper] * fraction

    feature_summaries = {}
    for index, name in enumerate(FEATURE_NAMES):
        feature_summaries[name] = {
            "dtype": "float64",
            "rows": feature_count[index],
            "null_or_nonfinite_count": feature_nulls[index],
            "mean": feature_sums[index] / feature_count[index] if feature_count[index] else None,
            "min": feature_min[index] if feature_count[index] else None,
            "max": feature_max[index] if feature_count[index] else None,
            "median_sampled": sampled_quantile(feature_samples[index], 0.5),
            "p95_sampled": sampled_quantile(feature_samples[index], 0.95),
            "sample_count": len(feature_samples[index]),
        }
    forbidden_present = set(FEATURE_NAMES) & (FORBIDDEN_FEATURES | FORBIDDEN_MODEL_COLUMNS)
    report = result.__dict__.copy()
    # Per-step labels are an internal input to the split summary; omitting the full
    # 743-step map keeps the public audit report concise and avoids raw-scale noise.
    report.pop("transfer_label_counts_by_step")
    report.update(
        {
            "fraud_prevalence": result.transfer_fraud / result.transfer_rows
            if result.transfer_rows
            else None,
            "time_resolution": "hourly simulation steps; never converted to fabricated timestamps",
            "excluded_transaction_type_counts": {
                name: count for name, count in result.type_counts.items() if name != "TRANSFER"
            },
            "split_audit": {
                "unique_transfer_steps": boundaries.unique_steps,
                "boundaries": boundaries.__dict__,
                "steps_by_partition": {
                    name: {
                        "first_step": min(
                            step
                            for step in ordered_steps
                            if partition_for_step(step, boundaries) == name
                        ),
                        "last_step": max(
                            step
                            for step in ordered_steps
                            if partition_for_step(step, boundaries) == name
                        ),
                    }
                    for name in split_counts
                },
                "counts": split_counts,
            },
            "feature_audit": {
                "schema_version": FEATURE_SCHEMA_VERSION,
                "ordered_features": list(FEATURE_NAMES),
                "online_registry_mapping": ONLINE_FEATURE_MAPPING,
                "rows_generated": feature_rows,
                "features": feature_summaries,
                "raw_account_ids_are_classifier_inputs": False,
                "isFraud_is_target_only": True,
                "isFlaggedFraud_excluded": True,
                "post_transaction_balances_excluded": True,
                "forbidden_fields_present": sorted(forbidden_present),
                "same_hour_isolation": (
                    "generator buffers and scores each complete step before applying any step "
                    "events; covered by deterministic unit test"
                ),
                "unsupported_60s_and_15m_windows_fabricated": False,
                "amount_unit": "PaySim simulated units, not FinGuard minor units",
            },
        }
    )
    return report


def train(path: Path, output_dir: Path) -> None:
    import joblib
    import numpy as np

    source = audit_dataset(path)
    # First pass records the exact unique step set. The second computes features grouped by
    # whole step so same-hour events cannot leak into one another.
    step_set = sorted({row.step for row, kind in iter_validated(path) if kind == "TRANSFER"})
    boundaries = chronological_boundaries(step_set)
    rows = list(_feature_rows(path))
    labels_by_partition: dict[str, list[int]] = {key: [] for key in ("train", "validation", "test")}
    features_by_partition: dict[str, list[tuple[float, ...]]] = {
        key: [] for key in labels_by_partition
    }
    partition_rows: dict[str, list] = {key: [] for key in labels_by_partition}
    for row in rows:
        part = partition_for_step(row.step, boundaries)
        partition_rows[part].append(row)
        if part != "test":
            labels_by_partition[part].append(row.label)
        features_by_partition[part].append(row.values)
    counts = {
        part: {"positive": sum(labels), "negative": len(labels) - sum(labels), "rows": len(labels)}
        for part, labels in labels_by_partition.items()
        if part != "test"
    }
    if any(value["positive"] < 10 or value["negative"] == 0 for value in counts.values()):
        raise ValueError(
            f"chronological partitions are too sparse for defensible evaluation: {counts}"
        )

    x = {
        part: np.asarray(values, dtype=np.float64) for part, values in features_by_partition.items()
    }
    y = {part: np.asarray(values, dtype=np.int8) for part, values in labels_by_partition.items()}
    baselines = train_baselines(x["train"], y["train"].tolist())
    output_dir.mkdir(parents=True, exist_ok=True)
    validation_probabilities = {}
    estimators = {}
    evaluations = {}
    for baseline in baselines:
        estimator = baseline.estimator
        estimators[baseline.name] = (estimator, baseline.training_seconds)
        val_prob = estimator.predict_proba(x["validation"])[:, 1].tolist()
        validation_probabilities[baseline.name] = val_prob
        threshold = select_validation_threshold(y["validation"].tolist(), val_prob)
        evaluations[baseline.name] = {
            "training_seconds": baseline.training_seconds,
            "threshold_selected_on_validation": threshold,
            "validation": {
                str(t): classification_metrics(y["validation"].tolist(), val_prob, t)
                for t in (0.1, 0.25, 0.5, threshold, 0.75, 0.9)
            },
        }
    artifact_hashes = {}
    for name, (estimator, _) in estimators.items():
        model_path = output_dir / f"{name}.joblib"
        joblib.dump(
            {
                "feature_schema_version": FEATURE_SCHEMA_VERSION,
                "feature_names": list(FEATURE_NAMES),
                "model_name": name,
                "model_version": "1.0.0",
                "estimator": estimator,
            },
            model_path,
            compress=3,
        )
        artifact_hashes[name] = hashlib.sha256(model_path.read_bytes()).hexdigest()
    try:
        import sklearn

        sklearn_version = sklearn.__version__
    except ImportError:
        sklearn_version = "unavailable"
    # Compare candidates using validation data only. The held-out test is opened only for
    # the selected candidate and its validation-selected operating threshold.
    chosen = max(
        baselines,
        key=lambda model: (
            evaluations[model.name]["validation"]["0.5"]["average_precision"],
            evaluations[model.name]["validation"][
                str(evaluations[model.name]["threshold_selected_on_validation"])
            ]["f2"],
            model.name,
        ),
    )
    chosen_threshold = evaluations[chosen.name]["threshold_selected_on_validation"]
    # Only now access test labels, after validation has selected the candidate and threshold.
    test_labels = [row.label for row in partition_rows["test"]]
    test_positive = sum(test_labels)
    counts["test"] = {
        "positive": test_positive,
        "negative": len(test_labels) - test_positive,
        "rows": len(test_labels),
    }
    if counts["test"]["positive"] < 10 or counts["test"]["negative"] == 0:
        raise ValueError(f"test partition is too sparse for evaluation: {counts['test']}")
    y["test"] = np.asarray(test_labels, dtype=np.int8)
    offline_model = OfflineFraudModel(chosen.estimator, name=chosen.name, version="1.0.0")
    representative = dict(zip(FEATURE_NAMES, x["test"][0], strict=True))
    inference_benchmark = benchmark_inference(offline_model, representative)
    chosen_probability = chosen.estimator.predict_proba(x["test"])[:, 1].tolist()
    try:
        from sklearn.calibration import calibration_curve
        from sklearn.inspection import permutation_importance
        from sklearn.metrics import precision_recall_curve

        val_prob = validation_probabilities[chosen.name]
        precision, recall, pr_thresholds = precision_recall_curve(y["validation"], val_prob)
        curve = {
            "precision": precision.tolist(),
            "recall": recall.tolist(),
            "thresholds": pr_thresholds.tolist(),
        }
        observed, predicted = calibration_curve(
            y["validation"], val_prob, n_bins=10, strategy="quantile"
        )
        calibration = {
            "observed_fraction_positive": observed.tolist(),
            "mean_predicted_probability": predicted.tolist(),
        }
        importance_rows = min(5000, len(y["validation"]))
        importance = permutation_importance(
            chosen.estimator,
            x["validation"][:importance_rows],
            y["validation"][:importance_rows],
            n_repeats=3,
            random_state=RANDOM_SEED,
            scoring="average_precision",
        )
        permutation = sorted(
            (
                {
                    "feature": FEATURE_NAMES[i],
                    "importance_mean": float(importance.importances_mean[i]),
                    "importance_std": float(importance.importances_std[i]),
                }
                for i in range(len(FEATURE_NAMES))
            ),
            key=lambda row: row["importance_mean"],
            reverse=True,
        )
        test_precision, test_recall, test_thresholds = precision_recall_curve(
            y["test"], chosen_probability
        )
        test_curve = {
            "precision": test_precision.tolist(),
            "recall": test_recall.tolist(),
            "thresholds": test_thresholds.tolist(),
        }
    except ImportError as exc:
        raise RuntimeError("Install FinGuard's optional [ml] dependencies for diagnostics") from exc
    selected_test = classification_metrics(y["test"].tolist(), chosen_probability, chosen_threshold)
    test_predictions = [int(p >= chosen_threshold) for p in chosen_probability]
    false_positive_rows = [
        item.row_number
        for item, actual, predicted in zip(
            partition_rows["test"], y["test"], test_predictions, strict=True
        )
        if actual == 0 and predicted == 1
    ]
    false_negative_rows = [
        item.row_number
        for item, actual, predicted in zip(
            partition_rows["test"], y["test"], test_predictions, strict=True
        )
        if actual == 1 and predicted == 0
    ]
    evaluations[chosen.name]["test_untouched_until_model_and_threshold_selected"] = selected_test
    evaluations[chosen.name]["test_threshold_sensitivity"] = {
        str(t): classification_metrics(y["test"].tolist(), chosen_probability, t)
        for t in (0.1, 0.25, 0.5, 0.75, 0.9)
    }
    manifest = {
        "model_name": "paysim_offline_baselines",
        "model_version": "1.0.0",
        "training_code": _training_code_fingerprint(),
        "dataset_source": "Kaggle ealaxi/paysim1, https://www.kaggle.com/datasets/ealaxi/paysim1",
        "dataset_sha256": source.sha256,
        "dataset_file_size_bytes": source.file_size_bytes,
        "dataset_rows": source.source_rows,
        "transfer_rows": source.transfer_rows,
        "transfer_label_counts": {
            "fraud": source.transfer_fraud,
            "legitimate": source.transfer_legitimate,
        },
        "partition_counts": counts,
        "boundaries": boundaries.__dict__,
        "feature_schema_version": FEATURE_SCHEMA_VERSION,
        "feature_order": list(FEATURE_NAMES),
        "preprocessing": (
            "Median imputation; StandardScaler for logistic; balanced logistic class weights; "
            "inverse-frequency gradient-boosting weights."
        ),
        "algorithms": {item.name: str(item.estimator) for item in baselines},
        "random_seed": RANDOM_SEED,
        "python_version": platform.python_version(),
        "numpy_version": np.__version__,
        "scikit_learn_version": sklearn_version,
        "training_timestamp_utc": datetime.now(UTC).isoformat(),
        "metrics": evaluations,
        "selected_model": chosen.name,
        "selected_threshold": chosen_threshold,
        "inference_benchmark_cpu_local_ms": inference_benchmark,
        "artifact_sha256": artifact_hashes,
        "selected_model_test": selected_test,
        "test_precision_recall_curve": test_curve,
        "validation_precision_recall_curve": curve,
        "validation_calibration_curve": calibration,
        "validation_permutation_importance": permutation,
        "test_error_row_numbers": {
            "false_positive": false_positive_rows,
            "false_negative": false_negative_rows,
        },
        "train_feature_distribution_by_label": {
            str(label): {
                name: {
                    "mean": float(np.mean(x["train"][y["train"] == label, i])),
                    "median": float(np.median(x["train"][y["train"] == label, i])),
                    "p95": float(np.quantile(x["train"][y["train"] == label, i], 0.95)),
                }
                for i, name in enumerate(FEATURE_NAMES)
            }
            for label in (0, 1)
        },
        "limitations": [
            "PaySim is synthetic",
            "hourly step resolution",
            "monetary units are simulated",
            "no claim of real-bank fraud performance",
        ],
    }
    (output_dir / "model-manifest.json").write_text(
        json.dumps(manifest, indent=2), encoding="utf-8"
    )
    dataset_report = source.__dict__ | {
        "fraud_prevalence": (
            source.transfer_fraud / source.transfer_rows if source.transfer_rows else None
        ),
        "time_resolution": "hourly simulation steps; never converted to fabricated timestamps",
    }
    dataset_report["source_url"] = "https://www.kaggle.com/datasets/ealaxi/paysim1"
    dataset_report["acquisition_date"] = "record the date on which the local copy was acquired"
    dataset_report["license_terms"] = (
        "Review and record the terms displayed by Kaggle for the dataset version acquired."
    )
    (output_dir / "dataset-manifest.json").write_text(
        json.dumps(dataset_report, indent=2), encoding="utf-8"
    )
    (output_dir / "evaluation-report.json").write_text(
        json.dumps(
            {"validation_model_comparison": evaluations, "selected_test_evaluation": selected_test},
            indent=2,
        ),
        encoding="utf-8",
    )
    (output_dir / "training-config.json").write_text(
        json.dumps(
            {
                "random_seed": RANDOM_SEED,
                "split_ratios": {"train": 0.70, "validation": 0.15, "test": 0.15},
                "minimum_positives_per_partition": 10,
                "threshold_objective": {"metric": "F-beta", "beta": 2},
                "models": manifest["algorithms"],
                "feature_schema_version": FEATURE_SCHEMA_VERSION,
                "feature_order": list(FEATURE_NAMES),
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    (output_dir / "feature-importance.json").write_text(
        json.dumps(
            {
                "method": "validation permutation importance; not causal attribution",
                "features": permutation,
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    (output_dir / "feature-schema.json").write_text(
        json.dumps(
            {
                "schema_version": FEATURE_SCHEMA_VERSION,
                "ordered_features": list(FEATURE_NAMES),
                "online_registry_mapping": ONLINE_FEATURE_MAPPING,
                "monetary_unit": "PaySim simulated units, not FinGuard minor currency units",
                "time_resolution": "one PaySim step is one simulated hour",
                "window_semantics": "[t-window, t), computed from complete prior steps only",
            },
            indent=2,
        ),
        encoding="utf-8",
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("audit", "train"))
    parser.add_argument("--dataset", type=Path, default=None)
    parser.add_argument("--output", type=Path, default=Path("artifacts/fraud-baseline"))
    args = parser.parse_args()
    path = args.dataset or dataset_path()
    if args.command == "audit":
        print(json.dumps(audit(path), indent=2))
    else:
        train(path, args.output)
        print(f"Offline baseline artifacts written to {args.output}")


if __name__ == "__main__":
    main()
