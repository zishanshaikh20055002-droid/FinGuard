"""Research-only estimators and sequential diagnostics, independent of live decisions."""

from __future__ import annotations

import math
import statistics


def locations(own: list[float], peer: list[float]) -> dict[str, float | None]:
    """Log-location estimators with fixed, predeclared discrepancy gate."""
    if not own:
        return {"mean": None, "median": None, "fixed": None, "gated": None}
    mean = statistics.mean(own)
    median = statistics.median(own)
    reference = statistics.median(peer) if len(peer) >= 5 else None
    if reference is None:
        return {"mean": mean, "median": median, "fixed": median, "gated": median}
    fixed = (len(own) * median + 5 * reference) / (len(own) + 5)
    gated = median if abs(median - reference) > 0.5 else fixed
    return {"mean": mean, "median": median, "fixed": fixed, "gated": gated}


def sequential_statistics(history: list[float]) -> dict[str, float]:
    """One monitoring point after 20 warm-up observations; larger means more change."""
    if len(history) < 20 or any(not math.isfinite(value) for value in history):
        raise ValueError("twenty finite historical values required")
    prior, recent = history[-20:-5], history[-5:]
    baseline = statistics.median(prior)
    median_difference = abs(statistics.median(recent) - baseline)
    mean_difference = abs(statistics.mean(recent) - statistics.mean(prior))
    ewma = statistics.mean(history[:20])
    for value in history[20:]:
        ewma = 0.3 * value + 0.7 * ewma
    ewma_difference = abs(ewma - statistics.mean(history[:20]))
    center = statistics.median(history[:20])
    positive = negative = 0.0
    for value in history[20:]:
        positive = max(0.0, positive + value - center - 0.2)
        negative = max(0.0, negative + center - value - 0.2)
    return {
        "median_difference": median_difference,
        "rolling_mean_difference": mean_difference,
        "EWMA": ewma_difference,
        "CUSUM": max(positive, negative),
    }
