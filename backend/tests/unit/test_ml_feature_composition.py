import json
import math
from collections import defaultdict
from pathlib import Path
from statistics import median

import numpy as np
import pytest

import app.ml.composition as composition
from app.ml.composition import (
    NULLABLE_FEATURE_NAMES,
    ComposedFeatureMatrix,
    FeatureCompositionError,
    compose_features,
)
from app.ml.dataset import PaySimRow
from app.ml.feature_history_v2 import V2_FEATURE_NAMES, FeatureHistoryEngine, TransactionEvent
from app.ml.features import FEATURE_NAMES as V1_FEATURE_NAMES
from app.ml.features import FORBIDDEN_MODEL_COLUMNS, generate_features

SCHEMA_PATH = Path(
    "artifacts/fraud-improvement/experiment-010B/feature-engineering-v2/feature-schema-v2.json"
)


def row(row_id, step, amount, source, destination, label=0):
    return PaySimRow(row_id, step, amount, source, destination, label)


def _account_roles(events, account):
    """Test oracle: expand each historical event into the account roles it touched."""
    roles = []
    for event in events:
        if event.source == account:
            roles.append((event, "outgoing", event.destination))
        if event.destination == account:
            roles.append((event, "incoming", event.source))
    return roles


def _independent_ledger_reference(rows):
    """Slow event-ledger oracle, intentionally independent of production feature helpers."""
    expected = []
    for current in rows:
        history = [event for event in rows if current.step - 168 <= event.step < current.step]
        source_roles = _account_roles(history, current.source)
        destination_roles = _account_roles(history, current.destination)
        source_out = [event for event, direction, _ in source_roles if direction == "outgoing"]
        source_in = [event for event, direction, _ in source_roles if direction == "incoming"]
        destination_out = [
            event for event, direction, _ in destination_roles if direction == "outgoing"
        ]
        destination_in = [
            event for event, direction, _ in destination_roles if direction == "incoming"
        ]

        last_hour = [event for event in source_out if event.step >= current.step - 1]
        last_day = [event for event in source_out if event.step >= current.step - 24]
        source_role_day = [
            (event, counterparty)
            for event, _, counterparty in source_roles
            if event.step >= current.step - 24
        ]
        source_amounts = [event.amount for event, _, _ in source_roles]
        source_mean = sum(source_amounts) / len(source_amounts) if source_amounts else 0.0
        source_variance = (
            sum((amount - source_mean) ** 2 for amount in source_amounts) / len(source_amounts)
            if source_amounts
            else 0.0
        )
        source_out_week_amount = sum(event.amount for event in source_out)
        source_in_week_amount = sum(event.amount for event in source_in)
        destination_out_week_amount = sum(event.amount for event in destination_out)
        destination_in_week_amount = sum(event.amount for event in destination_in)

        pair_history = [
            event
            for event in history
            if event.source == current.source and event.destination == current.destination
        ]
        prior_sender_logs = [
            math.log1p(event.amount) for event in history if event.source == current.source
        ]
        if prior_sender_logs:
            historical_median = median(prior_sender_logs)
            amount_deviation = math.log1p(current.amount) - historical_median
            median_absolute_deviation = median(
                abs(value - historical_median) for value in prior_sender_logs
            )
            robust_z = (
                amount_deviation / (1.4826 * median_absolute_deviation)
                if len(prior_sender_logs) > 1 and median_absolute_deviation > 0
                else None
            )
        else:
            amount_deviation = None
            robust_z = None

        source_directional_total = source_in_week_amount + source_out_week_amount
        destination_directional_total = destination_in_week_amount + destination_out_week_amount
        source_imbalance = (
            (source_in_week_amount - source_out_week_amount) / source_directional_total
            if source_directional_total
            else None
        )
        destination_imbalance = (
            (destination_out_week_amount - destination_in_week_amount)
            / destination_directional_total
            if destination_directional_total
            else None
        )

        values = {
            "transaction_amount_sim_units": float(current.amount),
            "source_outgoing_count_60m": float(len(last_hour)),
            "source_outgoing_amount_60m_sim_units": sum(event.amount for event in last_hour),
            "source_outgoing_amount_24h_sim_units": sum(event.amount for event in last_day),
            "source_outgoing_amount_7d_sim_units": source_out_week_amount,
            "source_average_outgoing_amount_24h_sim_units": (
                sum(event.amount for event in last_day) / len(last_day) if last_day else 0.0
            ),
            "source_maximum_outgoing_amount_24h_sim_units": max(
                (event.amount for event in last_day), default=0.0
            ),
            "source_unique_counterparties_24h": float(
                len({counterparty for _, counterparty in source_role_day})
            ),
            "source_transaction_amount_variance_7d_sim_units_squared": source_variance,
            "source_total_transaction_count_7d": float(len(source_roles)),
            "destination_incoming_count_60m": float(
                sum(event.step >= current.step - 1 for event in destination_in)
            ),
            "destination_incoming_amount_60m_sim_units": sum(
                event.amount for event in destination_in if event.step >= current.step - 1
            ),
            "destination_incoming_amount_24h_sim_units": sum(
                event.amount for event in destination_in if event.step >= current.step - 24
            ),
            "destination_total_transaction_count_7d": float(len(destination_roles)),
            "source_destination_pair_count_7d": len(pair_history),
            "destination_unique_sources_7d": len(
                {event.source for event in history if event.destination == current.destination}
            ),
            "destination_sender_novelty_7d": int(not pair_history),
            "source_log_amount_deviation_7d": amount_deviation,
            "source_amount_robust_z_7d": robust_z,
            "source_incoming_count_7d": len(source_in),
            "source_incoming_amount_7d": source_in_week_amount,
            "destination_outgoing_count_7d": len(destination_out),
            "destination_outgoing_amount_7d": destination_out_week_amount,
            "source_directional_amount_imbalance_7d": source_imbalance,
            "destination_directional_amount_imbalance_7d": destination_imbalance,
        }
        expected.append(tuple(values[name] for name in V2_FEATURE_NAMES))
    return expected


def _assert_composition_contract(rows):
    result = compose_features(rows)
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    assert result.feature_names == V2_FEATURE_NAMES
    assert result.feature_names == tuple(schema["ordered_feature_names"])
    assert len(result.feature_names) == len(set(result.feature_names)) == 25
    assert result.values.shape == (len(rows), 25)
    assert result.values.dtype == np.dtype(np.float64)
    assert result.null_mask.shape == result.values.shape
    assert result.null_mask.dtype == np.dtype(bool)
    assert not (set(result.feature_names) & FORBIDDEN_MODEL_COLUMNS)
    assert not {"row_id", "row_number", "label", "isFraud", "isFlaggedFraud"} & set(
        result.feature_names
    )
    assert result.row_ids == tuple(item.row_number for item in rows)
    assert result.steps == tuple(item.step for item in rows)
    assert result.labels == tuple(item.label for item in rows)

    # Compare the copied V1 prefix against the original public generator by stable identity.
    v1_rows = list(generate_features(rows))
    assert [item.row_number for item in v1_rows] == list(result.row_ids)
    assert result.feature_names[:14] == V1_FEATURE_NAMES
    np.testing.assert_array_equal(
        result.values[:, :14],
        np.asarray([item.values for item in v1_rows], dtype=np.float64).reshape((len(rows), 14)),
    )

    # Independently call the public V2 engine and align its output only by validated row ID.
    engine = FeatureHistoryEngine()
    batches = defaultdict(list)
    for item in rows:
        batches[item.step].append(item)
    v2_by_id = {}
    for step, batch in batches.items():
        records = engine.process_step(
            step,
            [
                TransactionEvent(step, item.row_number, item.amount, item.source, item.destination)
                for item in batch
            ],
        )
        for record in records:
            assert record.row_id not in v2_by_id
            v2_by_id[record.row_id] = record
    assert set(v2_by_id) == set(result.row_ids)
    assert result.feature_names[14:] == V2_FEATURE_NAMES[14:]

    expected = _independent_ledger_reference(rows)
    assert len(expected) == len(rows)
    for index, item in enumerate(rows):
        suffix = v2_by_id[item.row_number].features
        assert tuple(suffix) == V2_FEATURE_NAMES[14:]
        for offset, name in enumerate(V2_FEATURE_NAMES):
            expected_value = expected[index][offset]
            actual_value = result.values[index, offset]
            is_null = bool(result.null_mask[index, offset])
            if expected_value is None:
                assert name in NULLABLE_FEATURE_NAMES
                assert is_null
                assert np.isnan(actual_value)
                if offset >= 14:
                    assert suffix[name] is None
            else:
                assert not is_null
                assert actual_value == pytest.approx(float(expected_value), abs=1e-12)
                if offset >= 14:
                    assert suffix[name] == pytest.approx(float(expected_value), abs=1e-12)
    assert np.isfinite(result.values[~result.null_mask]).all()
    assert np.isnan(result.values[result.null_mask]).all()
    return result


@pytest.mark.parametrize(
    "ledger",
    [
        [
            (11, 1, 20.0, "alice", "shop-a", 0),
            (12, 1, 8.0, "bob", "alice", 0),
            (13, 2, 12.0, "alice", "bob", 0),
            (14, 2, 3.0, "cara", "shop-a", 1),
            (15, 3, 15.0, "alice", "shop-b", 0),
            (16, 3, 5.0, "bob", "alice", 0),
        ],
        [(1, 1, 12.0, "peer", "account", 0), (2, 2, 5.0, "account", "sink", 1)],
        [(1, 1, 12.0, "account", "peer", 0), (2, 2, 5.0, "probe", "account", 1)],
        [
            (1, 1, 12.0, "peer", "account", 0),
            (2, 2, 7.0, "account", "peer", 0),
            (3, 3, 5.0, "probe", "account", 1),
        ],
    ],
    ids=["normal-mixed-history", "incoming-only", "outgoing-only", "mixed-directions"],
)
def test_composer_matches_independent_ledgers_and_public_v1_v2_interfaces(ledger):
    _assert_composition_contract([row(*item) for item in ledger])


def test_multiple_transactions_in_a_step_share_only_pre_step_history():
    rows = [
        row(1, 1, 10, "historic", "shared", 0),
        row(20, 2, 25, "sender-a", "shared", 0),
        row(10, 2, 35, "sender-a", "shared", 1),
    ]
    result = _assert_composition_contract(rows)
    # Both same-step rows see the same historical pair and sender state, not each other.
    assert result.row_ids == (1, 20, 10)
    assert result.values[1, 14] == result.values[2, 14] == 0
    assert result.values[1, 15] == result.values[2, 15] == 1
    assert result.values[1, 16] == result.values[2, 16] == 1
    assert result.values[1, 9] == result.values[2, 9] == 0
    assert result.null_mask[1, 18] and result.null_mask[2, 18]


def test_same_step_counterparties_do_not_leak_between_current_transactions():
    rows = [
        row(101, 7, 10, "first-sender", "shared-destination", 0),
        row(102, 7, 20, "second-sender", "shared-destination", 1),
    ]
    result = _assert_composition_contract(rows)
    assert result.values[:, 14].tolist() == [0.0, 0.0]
    assert result.values[:, 15].tolist() == [0.0, 0.0]
    assert result.values[:, 16].tolist() == [1.0, 1.0]
    assert result.values[:, 13].tolist() == [0.0, 0.0]


def test_self_transfer_contributes_both_v1_roles_and_v2_directional_roles():
    rows = [
        row(1, 1, 10, "account", "account", 0),
        row(2, 2, 4, "account", "sink", 0),
        row(3, 2, 5, "probe", "account", 1),
    ]
    result = _assert_composition_contract(rows)
    assert result.values[1, V1_FEATURE_NAMES.index("source_total_transaction_count_7d")] == 2
    assert result.values[1, 19] == 1
    assert result.values[2, V1_FEATURE_NAMES.index("destination_total_transaction_count_7d")] == 2
    assert result.values[2, 21] == 1


def test_empty_history_keeps_contract_nulls_and_does_not_zero_fill():
    result = _assert_composition_contract([row(1, 1, 7, "source", "destination", 1)])
    assert result.values.shape == (1, 25)
    assert result.values[0, 9] == 0
    for name in (
        "source_log_amount_deviation_7d",
        "source_amount_robust_z_7d",
        "source_directional_amount_imbalance_7d",
        "destination_directional_amount_imbalance_7d",
    ):
        column = result.feature_names.index(name)
        assert result.null_mask[0, column]
        assert np.isnan(result.values[0, column])


@pytest.mark.parametrize(
    ("probe_step", "expected_count"), [(169, 1), (170, 0)], ids=["t-minus-168", "t-minus-169"]
)
def test_seven_day_window_boundary_matches_both_generators(probe_step, expected_count):
    result = _assert_composition_contract(
        [row(1, 1, 30, "account", "peer"), row(2, probe_step, 5, "probe", "account")]
    )
    assert result.values[1, V1_FEATURE_NAMES.index("destination_total_transaction_count_7d")] == (
        expected_count
    )
    assert result.values[1, 21] == expected_count


def test_empty_input_returns_a_typed_zero_row_25_column_matrix():
    result = _assert_composition_contract([])
    assert result.values.shape == (0, 25)
    assert result.null_mask.shape == (0, 25)
    assert result.row_ids == result.steps == result.labels == ()


def test_input_order_is_preserved_and_composition_is_deterministic():
    rows = [
        row(20, 1, 20, "s20", "d", 1),
        row(10, 1, 10, "s10", "d", 0),
        row(30, 2, 30, "s30", "d", 1),
    ]
    first = _assert_composition_contract(rows)
    second = compose_features(rows)
    assert first.row_ids == (20, 10, 30)
    assert first.labels == (1, 0, 1)
    np.testing.assert_array_equal(first.values, second.values)
    np.testing.assert_array_equal(first.null_mask, second.null_mask)


@pytest.mark.parametrize(
    "rows",
    [
        [row(1, 1, 10, "s", "d"), row(1, 2, 20, "x", "y")],
        [PaySimRow(None, 1, 10, "s", "d", 0)],
        [row(1, 1, 10, "s", "d"), row(2, 632, 20, "x", "y")],
        [row(1, 2, 10, "s", "d"), row(2, 1, 20, "x", "y")],
        [row(1, 1, float("nan"), "s", "d")],
        [row(1, 1, 10, " ", "d")],
        [{"row_number": 1, "step": 1, "label": 1, "isFraud": 1}],
    ],
    ids=[
        "duplicate-id",
        "missing-id",
        "prohibited-step-632",
        "out-of-order",
        "nan-amount",
        "blank-key",
        "unsupported-mapping",
    ],
)
def test_invalid_input_is_rejected_before_feature_engines_run(rows, monkeypatch):
    calls = []
    monkeypatch.setattr(composition, "generate_features", lambda _: calls.append("v1"))
    monkeypatch.setattr(
        FeatureHistoryEngine, "process_step", lambda *_args, **_kwargs: calls.append("v2")
    )
    with pytest.raises(FeatureCompositionError):
        compose_features(rows)
    assert calls == []


def test_v1_output_reordering_is_rejected_instead_of_hidden_by_alignment(monkeypatch):
    rows = [row(1, 1, 10, "a", "d"), row(2, 1, 20, "b", "d")]
    original = composition.generate_features

    def reversed_v1(source_rows):
        return iter(reversed(list(original(source_rows))))

    monkeypatch.setattr(composition, "generate_features", reversed_v1)
    with pytest.raises(FeatureCompositionError, match="V1 output row order"):
        compose_features(rows)


def test_unexpected_v2_row_identity_is_rejected(monkeypatch):
    rows = [row(1, 1, 10, "a", "d")]
    original = FeatureHistoryEngine.process_step

    def unexpected_identity(self, step, events):
        records = original(self, step, events)
        record = records[0]
        return [type(record)(record.row_id + 100, record.step, record.features)]

    monkeypatch.setattr(FeatureHistoryEngine, "process_step", unexpected_identity)
    with pytest.raises(FeatureCompositionError, match="missing or unexpected row identities"):
        compose_features(rows)


def test_nonfinite_v2_value_is_rejected_instead_of_becoming_a_null(monkeypatch):
    rows = [row(1, 1, 10, "a", "d")]
    original = FeatureHistoryEngine.process_step

    def nonfinite_feature(self, step, events):
        records = original(self, step, events)
        record = records[0]
        features = dict(record.features)
        features["source_log_amount_deviation_7d"] = float("inf")
        return [type(record)(record.row_id, record.step, features)]

    monkeypatch.setattr(FeatureHistoryEngine, "process_step", nonfinite_feature)
    with pytest.raises(FeatureCompositionError, match="non-finite"):
        compose_features(rows)


def test_nonfinite_v1_value_is_rejected(monkeypatch):
    rows = [row(1, 1, 10, "a", "d")]
    original = composition.generate_features

    def nonfinite_feature(source_rows):
        records = list(original(source_rows))
        record = records[0]
        values = list(record.values)
        values[0] = float("nan")
        return iter([type(record)(record.row_number, record.step, record.label, tuple(values))])

    monkeypatch.setattr(composition, "generate_features", nonfinite_feature)
    with pytest.raises(FeatureCompositionError, match="non-finite"):
        compose_features(rows)


def test_matrix_model_columns_are_numeric_and_metadata_stays_separate():
    result = _assert_composition_contract(
        [row(9001, 1, 9, "sensitive-source", "sensitive-destination", 1)]
    )
    assert result.values.dtype.kind == "f"
    assert all(name not in result.feature_names for name in ("9001", "sensitive-source", "1"))
    assert result.row_ids == (9001,)
    assert result.labels == (1,)
    assert result.values.shape[1] == 25


def test_composed_matrix_rejects_nulls_for_non_nullable_features():
    values = np.zeros((1, 25), dtype=np.float64)
    mask = np.zeros((1, 25), dtype=bool)
    mask[0, 0] = True
    values[0, 0] = np.nan
    with pytest.raises(FeatureCompositionError, match="does not permit null"):
        ComposedFeatureMatrix(
            feature_names=V2_FEATURE_NAMES,
            row_ids=(1,),
            steps=(1,),
            labels=(0,),
            values=values,
            null_mask=mask,
        )


def test_nullable_feature_inventory_is_exact():
    assert NULLABLE_FEATURE_NAMES == {
        "source_log_amount_deviation_7d",
        "source_amount_robust_z_7d",
        "source_directional_amount_imbalance_7d",
        "destination_directional_amount_imbalance_7d",
    }
