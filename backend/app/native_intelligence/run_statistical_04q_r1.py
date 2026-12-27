"""Frozen bounded estimator, interval and sequential-diagnostic fixtures."""

from __future__ import annotations

import json
import math
import statistics
import time
from pathlib import Path

import numpy as np
from research.synthetic_fraud.handbook.benchmark_04e.engine import LIMIT, peak_working_set
from scipy.stats import t

from app.native_intelligence.statistical_04q_r1 import locations, sequential_statistics

BASE = (
    Path(__file__).resolve().parents[3]
    / "artifacts/fraud-improvement/experiment-010B/native-statistical-intelligence-010B-04Q-R1"
)


def draw(rng, n: int, condition: str) -> np.ndarray:
    sigma = 1.0 if condition == "heavy_tail" else 0.4
    values = rng.normal(5, sigma, n)
    if condition == "contaminated":
        values += (rng.random(n) < 0.05) * math.log(20)
    return values


def estimator_results() -> dict:
    # Independent reference and evaluation RNGs; no parameter tuned on evaluation data.
    reference_rng = np.random.default_rng(44010)
    evaluation_rng = np.random.default_rng(44011)
    output = {}
    for condition in ("stationary", "heavy_tail", "contaminated"):
        for n in (3, 8, 30):
            for peer_n in (5, 30):
                for delta in (0.0, 0.8):
                    for peer_sigma in (0.4, 1.0):
                        errors = {name: [] for name in ("mean", "median", "fixed", "gated")}
                        negative = {"fixed": 0, "gated": 0}
                        coverage = []
                        widths = []
                        for _ in range(200):
                            own = draw(evaluation_rng, n, condition).tolist()
                            peer = reference_rng.normal(5 + delta, peer_sigma, peer_n).tolist()
                            values = locations(own, peer)
                            for name, estimate in values.items():
                                errors[name].append(estimate - 5)
                            for name in negative:
                                negative[name] += abs(errors[name][-1]) > abs(errors["median"][-1])
                            half_width = float(
                                t.ppf(0.975, n - 1) * statistics.stdev(own) / math.sqrt(n)
                            )
                            coverage.append(abs(statistics.mean(own) - 5) <= half_width)
                            widths.append(2 * half_width)
                        key = f"{condition}:n{n}:peer{peer_n}:delta{delta}:sigma{peer_sigma}"
                        output[key] = {
                            name: {
                                "bias": statistics.mean(error),
                                "variance": statistics.pvariance(error),
                                "mae": statistics.mean(abs(error) for error in errors[name]),
                                "rmse": math.sqrt(
                                    statistics.mean(error * error for error in errors[name])
                                ),
                                "negative_transfer_frequency": negative[name] / 200
                                if name in negative
                                else None,
                            }
                            for name, error in errors.items()
                        } | {
                            "normal_log_mean_interval_coverage": statistics.mean(coverage),
                            "interval_mean_width": statistics.mean(widths),
                        }
    return output


def episode(rng, condition: str) -> list[float]:
    x = rng.normal(5, 0.4, 40)
    if condition == "location_shift":
        x[20:] += 0.8
    elif condition == "dispersion_shift":
        x[20:] = 5 + (x[20:] - 5) * 2
    elif condition == "isolated_outlier":
        x[25] += 4
    return x.tolist()


def drift_results() -> dict:
    calibration = np.random.default_rng(44020)
    evaluation = np.random.default_rng(44021)
    names = ("median_difference", "rolling_mean_difference", "EWMA", "CUSUM")
    maxima = {name: [] for name in names}
    for _ in range(300):
        sequence = episode(calibration, "stationary")
        traces = {name: [] for name in names}
        for end in range(20, 41):
            values = sequential_statistics(sequence[:end])
            for name in names:
                traces[name].append(values[name])
        for name in names:
            maxima[name].append(max(traces[name]))
    thresholds = {name: float(np.quantile(maxima[name], 0.9)) for name in names}
    output = {"thresholds": thresholds, "cases": {}}
    for condition in ("stationary", "location_shift", "dispersion_shift", "isolated_outlier"):
        first = {name: [] for name in names}
        for _ in range(300):
            sequence = episode(evaluation, condition)
            observed = {name: None for name in names}
            for end in range(20, 41):
                values = sequential_statistics(sequence[:end])
                for name in names:
                    if observed[name] is None and values[name] > thresholds[name]:
                        observed[name] = end - 20
            for name in names:
                first[name].append(observed[name])
        output["cases"][condition] = {
            name: {
                "episode_alarm_probability": sum(value is not None for value in first[name]) / 300,
                "mean_delay_given_detection": statistics.mean(
                    value for value in first[name] if value is not None
                )
                if any(value is not None for value in first[name])
                else None,
                "censored_undetected": sum(value is None for value in first[name]),
                "restricted_mean_delay": statistics.mean(
                    value if value is not None else 21 for value in first[name]
                ),
            }
            for name in names
        }
    return output


def run() -> dict:
    begin = time.perf_counter()
    result = {"estimators": estimator_results()}
    if (rss := peak_working_set()) is not None and rss >= LIMIT:
        raise MemoryError("4 GiB research worker guard exceeded")
    result["drift"] = drift_results()
    result["resource"] = {
        "elapsed_seconds": time.perf_counter() - begin,
        "peak_working_set_bytes": peak_working_set(),
        "worker_guard_bytes": LIMIT,
    }
    return result


if __name__ == "__main__":
    BASE.mkdir(parents=True, exist_ok=True)
    (BASE / "results.json").write_text(json.dumps(run(), indent=2) + "\n", encoding="utf-8")
