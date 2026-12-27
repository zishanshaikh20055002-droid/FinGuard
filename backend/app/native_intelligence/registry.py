"""Frozen native account/currency feature and heuristic definitions."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

FEATURE_VERSION = "native-financial-behaviour-v1"
INDICATOR_VERSION = "native-shadow-indicators-v1"
WINDOWS = {
    "1h": timedelta(hours=1),
    "24h": timedelta(days=1),
    "7d": timedelta(days=7),
    "30d": timedelta(days=30),
}

FEATURES = (
    "source_out_count_1h",
    "source_out_count_24h",
    "source_out_count_7d",
    "source_out_count_30d",
    "source_out_amount_minor_1h",
    "source_out_amount_minor_24h",
    "source_out_amount_minor_7d",
    "source_out_amount_minor_30d",
    "destination_in_count_1h",
    "destination_in_count_24h",
    "destination_in_count_7d",
    "destination_in_count_30d",
    "destination_in_amount_minor_1h",
    "destination_in_amount_minor_24h",
    "destination_in_amount_minor_7d",
    "destination_in_amount_minor_30d",
    "source_mean_amount_minor_30d",
    "source_amount_stddev_minor_30d",
    "source_amount_ratio_30d",
    "source_pair_count_30d",
    "source_distinct_counterparties_30d",
    "source_new_counterparty_30d",
    "source_seconds_since_outgoing",
    "destination_seconds_since_incoming",
    "source_out_1h_vs_30d_hourly_rate",
    "source_low_support",
    "destination_low_support",
)


@dataclass(frozen=True)
class Thresholds:
    min_amount_history: int = 5
    large_amount_ratio: float = 3.0
    rapid_count_1h: int = 3
    velocity_rate_ratio: float = 3.0
    minimum_velocity_history: int = 5
    incoming_amount_minor_24h: int = 100_000

    def __post_init__(self) -> None:
        if (
            self.min_amount_history < 1
            or self.rapid_count_1h < 1
            or self.minimum_velocity_history < 1
        ):
            raise ValueError("support thresholds must be positive")
        if (
            self.large_amount_ratio <= 1
            or self.velocity_rate_ratio <= 1
            or self.incoming_amount_minor_24h < 1
        ):
            raise ValueError("invalid indicator threshold")
