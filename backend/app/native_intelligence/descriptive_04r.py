"""Versioned read-only native intelligence view and numerical explanations."""

from __future__ import annotations

from typing import Any

from typing_extensions import TypedDict

from app.native_intelligence.registry import FEATURE_VERSION, INDICATOR_VERSION, Thresholds

VIEW_VERSION = "native-descriptive-view-04r-v1"


class NativeDescriptiveView(TypedDict):
    view_version: str
    observation: dict[str, Any]
    provenance: dict[str, str | None]
    descriptive: dict[str, Any]
    explanations: list[dict[str, Any]]
    model: dict[str, str]


def explanations(
    *,
    amount_minor: int,
    features: dict[str, Any],
    indicators: dict[str, bool],
    completeness: str,
    thresholds: Thresholds | None = None,
) -> list[dict[str, Any]]:
    if type(amount_minor) is not int or amount_minor <= 0:
        raise ValueError("positive integer transfer amount required")
    t = thresholds or Thresholds()
    support = features.get("source_out_count_30d")
    if type(support) is not int or support < 0:
        raise ValueError("historical support missing or invalid")
    specification = {
        "large_relative_amount": (
            "source_amount_ratio_30d",
            t.large_amount_ratio,
            "ratio",
            "current amount divided by 30-day source mean",
        ),
        "rapid_repetition": (
            "source_out_count_1h",
            t.rapid_count_1h,
            "count",
            "source outgoing count in the preceding hour",
        ),
        "velocity_spike": (
            "source_out_1h_vs_30d_hourly_rate",
            t.velocity_rate_ratio,
            "ratio",
            "one-hour count divided by 30-day hourly average",
        ),
        "new_counterparty": (
            "source_pair_count_30d",
            0,
            "count_equals",
            "prior source-to-destination transfer count in 30 days",
        ),
        "high_incoming_24h": (
            "destination_in_amount_minor_24h",
            t.incoming_amount_minor_24h,
            "minor_units",
            "destination incoming amount in the preceding 24 hours",
        ),
    }
    if set(indicators) != set(specification) or any(
        type(v) is not bool for v in indicators.values()
    ):
        raise ValueError("indicator contract mismatch")
    output = []
    for name, active in indicators.items():
        feature, threshold, unit, description = specification[name]
        value = features.get(feature)
        if name == "new_counterparty":
            expected = value == 0 and support >= t.min_amount_history
        else:
            expected = value is not None and value >= threshold
        if active != expected:
            raise ValueError(f"indicator does not match feature: {name}")
        output.append(
            {
                "indicator": name,
                "triggered": active,
                "current_amount_minor": amount_minor,
                "feature": feature,
                "historical_value": value,
                "threshold": threshold,
                "unit": unit,
                "historical_support_30d": support,
                "description": description,
                "missing": value is None,
                "completeness": completeness,
                "feature_version": FEATURE_VERSION,
                "indicator_version": INDICATOR_VERSION,
            }
        )
    return output
