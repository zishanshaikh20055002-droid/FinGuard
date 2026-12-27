"""Hourly PaySim features with strict, grouped point-in-time updates."""

from __future__ import annotations

import heapq
from collections import deque
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import timedelta
from math import fsum, isfinite

from app.features.definitions import FEATURE_DEFINITIONS, WINDOWS
from app.ml.dataset import PaySimRow

FEATURE_SCHEMA_VERSION = "paysim-transfer-hourly-v1"
ONLINE_FEATURE_MAPPING = {
    "source_outgoing_count_60m": "outgoing_transaction_count_60m",
    "source_outgoing_amount_60m_sim_units": "outgoing_amount_minor_60m",
    "source_outgoing_amount_24h_sim_units": "outgoing_amount_minor_24h",
    "source_outgoing_amount_7d_sim_units": "outgoing_amount_minor_7d",
    "source_average_outgoing_amount_24h_sim_units": "average_outgoing_amount_24h",
    "source_maximum_outgoing_amount_24h_sim_units": "maximum_outgoing_amount_24h",
    "source_unique_counterparties_24h": "unique_counterparties_24h",
    "source_transaction_amount_variance_7d_sim_units_squared": "transaction_amount_variance_7d",
    "source_total_transaction_count_7d": "total_transaction_count_7d",
    "destination_incoming_count_60m": "incoming_transaction_count_60m",
    "destination_incoming_amount_60m_sim_units": "incoming_amount_minor_60m",
    "destination_incoming_amount_24h_sim_units": "incoming_amount_minor_24h",
    "destination_total_transaction_count_7d": "total_transaction_count_7d",
}
if any(online_name not in FEATURE_DEFINITIONS for online_name in ONLINE_FEATURE_MAPPING.values()):
    raise RuntimeError("offline_feature_mapping_not_in_online_registry")
WINDOW_STEPS = {
    window.name: int(window.duration / timedelta(hours=1))
    for window in WINDOWS
    if window.duration >= timedelta(hours=1)
}
FEATURE_NAMES = (
    "transaction_amount_sim_units",
    "source_outgoing_count_60m",
    "source_outgoing_amount_60m_sim_units",
    "source_outgoing_amount_24h_sim_units",
    "source_outgoing_amount_7d_sim_units",
    "source_average_outgoing_amount_24h_sim_units",
    "source_maximum_outgoing_amount_24h_sim_units",
    "source_unique_counterparties_24h",
    "source_transaction_amount_variance_7d_sim_units_squared",
    "source_total_transaction_count_7d",
    "destination_incoming_count_60m",
    "destination_incoming_amount_60m_sim_units",
    "destination_incoming_amount_24h_sim_units",
    "destination_total_transaction_count_7d",
)
FORBIDDEN_MODEL_COLUMNS = frozenset(
    {
        "isFraud",
        "isFlaggedFraud",
        "newbalanceOrig",
        "newbalanceDest",
        "nameOrig",
        "nameDest",
        "step",
        "type",
        "oldbalanceOrg",
        "oldbalanceDest",
    }
)


@dataclass(frozen=True)
class FeatureRow:
    row_number: int
    step: int
    label: int
    values: tuple[float, ...]


@dataclass(frozen=True)
class _Activity:
    step: int
    amount: float
    counterparty: str
    direction: str


def validate_feature_schema(names: Iterable[str]) -> tuple[str, ...]:
    actual = tuple(names)
    if actual != FEATURE_NAMES:
        raise ValueError("feature schema name/order mismatch")
    if set(actual) & FORBIDDEN_MODEL_COLUMNS:
        raise ValueError("forbidden field in model feature schema")
    return actual


def _aggregate(history: deque[_Activity] | None, step: int, direction: str) -> tuple[float, ...]:
    week_steps = WINDOW_STEPS["7d"]
    day_steps = WINDOW_STEPS["24h"]
    hour_steps = WINDOW_STEPS["60m"]
    rows = [item for item in history or () if step - week_steps <= item.step < step]
    relevant = [item for item in rows if item.direction == direction]
    hour = [item for item in relevant if item.step >= step - hour_steps]
    day = [item for item in relevant if item.step >= step - day_steps]
    week = relevant
    amounts_day = [item.amount for item in day]
    amounts_all = [item.amount for item in rows]
    mean_all = fsum(amounts_all) / len(amounts_all) if amounts_all else 0.0
    variance = (
        fsum((amount - mean_all) ** 2 for amount in amounts_all) / len(amounts_all)
        if amounts_all
        else 0.0
    )
    if direction == "outgoing":
        return (
            float(len(hour)),
            fsum(item.amount for item in hour),
            fsum(item.amount for item in day),
            fsum(item.amount for item in week),
            fsum(amounts_day) / len(amounts_day) if amounts_day else 0.0,
            max(amounts_day, default=0.0),
            float(len({item.counterparty for item in rows if item.step >= step - day_steps})),
            variance,
            float(len(rows)),
        )
    return (
        float(len(hour)),
        fsum(item.amount for item in hour),
        fsum(item.amount for item in day),
        float(len(rows)),
    )


def generate_features(rows: Iterable[PaySimRow]) -> Iterator[FeatureRow]:
    """Score each whole hour from earlier hours, then apply that hour to history.

    Rows must be chronological. A full step group is buffered, so no row at a step can
    become history for another row at that same step.
    """
    histories: dict[str, deque[_Activity]] = {}
    expiry_steps: list[int] = []
    expiry_accounts: dict[int, set[str]] = {}
    group: list[PaySimRow] = []
    active_step: int | None = None

    def process(batch: list[PaySimRow]) -> Iterator[FeatureRow]:
        assert batch
        step = batch[0].step
        cutoff = step - WINDOW_STEPS["7d"]
        while expiry_steps and expiry_steps[0] <= step:
            expired_step = heapq.heappop(expiry_steps)
            for account in expiry_accounts.pop(expired_step, ()):
                history = histories.get(account)
                if history and history[-1].step < cutoff:
                    del histories[account]
        current_accounts = {account for row in batch for account in (row.source, row.destination)}
        for account in current_accounts:
            history = histories.get(account)
            if history is not None:
                while history and history[0].step < cutoff:
                    history.popleft()
                if not history:
                    del histories[account]

        output = []
        for row in batch:
            values = (
                row.amount,
                *_aggregate(histories.get(row.source), step, "outgoing"),
                *_aggregate(histories.get(row.destination), step, "incoming"),
            )
            if len(values) != len(FEATURE_NAMES) or any(not isfinite(value) for value in values):
                raise RuntimeError("feature_schema_implementation_mismatch")
            output.append(FeatureRow(row.row_number, step, row.label, values))

        for row in batch:
            histories.setdefault(row.source, deque()).append(
                _Activity(row.step, row.amount, row.destination, "outgoing")
            )
            histories.setdefault(row.destination, deque()).append(
                _Activity(row.step, row.amount, row.source, "incoming")
            )
        expires_at = step + WINDOW_STEPS["7d"] + 1
        if expires_at not in expiry_accounts:
            expiry_accounts[expires_at] = set()
            heapq.heappush(expiry_steps, expires_at)
        expiry_accounts[expires_at].update(current_accounts)
        yield from output

    for row in rows:
        if active_step is not None and row.step < active_step:
            raise ValueError("feature input must be chronological")
        if active_step is not None and row.step != active_step:
            yield from process(group)
            group = []
        active_step = row.step
        group.append(row)
    if group:
        yield from process(group)
