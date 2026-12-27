import json
import math
from dataclasses import fields
from pathlib import Path

import pytest

from app.ml.feature_history_v2 import (
    V1_FEATURE_NAMES,
    V2_FEATURE_NAMES,
    FeatureHistoryEngine,
    FeatureInputError,
    TransactionEvent,
)


def reference_median(values):
    """Independent median for finite numeric values (sort and average middle pair)."""
    ordered = sorted(values)
    middle = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[middle]
    return (ordered[middle - 1] + ordered[middle]) / 2


def ev(step, row, amount=10, source="s", dest="d"):
    return TransactionEvent(step, row, amount, source, dest)


def test_schema_and_pair_same_step_contract():
    engine = FeatureHistoryEngine()
    first = engine.process_step(1, [ev(1, 1), ev(1, 2), ev(1, 3, source="x")])
    schema = json.loads(
        Path(
            "artifacts/fraud-improvement/experiment-010B/feature-engineering-v2/feature-schema-v2.json"
        ).read_text(encoding="utf-8")
    )
    assert len(V2_FEATURE_NAMES) == 25  # 14 V1 names plus 11 V2 additions
    assert len(set(V2_FEATURE_NAMES)) == 25
    assert schema["ordered_feature_names"] == list(V2_FEATURE_NAMES)
    assert V2_FEATURE_NAMES[:14] == V1_FEATURE_NAMES
    additions = V2_FEATURE_NAMES[14:]
    assert additions == (
        "source_destination_pair_count_7d",
        "destination_unique_sources_7d",
        "destination_sender_novelty_7d",
        "source_log_amount_deviation_7d",
        "source_amount_robust_z_7d",
        "source_incoming_count_7d",
        "source_incoming_amount_7d",
        "destination_outgoing_count_7d",
        "destination_outgoing_amount_7d",
        "source_directional_amount_imbalance_7d",
        "destination_directional_amount_imbalance_7d",
    )
    assert first[0].features["source_destination_pair_count_7d"] == 0
    assert first[0].features["destination_unique_sources_7d"] == 0
    assert first[0].features["destination_sender_novelty_7d"] == 1
    repeated = engine.process_step(2, [ev(2, 4)])[0]
    assert repeated.features["source_destination_pair_count_7d"] == 2
    assert repeated.features["destination_unique_sources_7d"] == 2
    assert repeated.features["destination_sender_novelty_7d"] == 0


def test_amount_median_mad_and_directional_history():
    engine = FeatureHistoryEngine()
    cold = engine.process_step(1, [ev(1, 1, 3)])[0].features
    assert cold["source_log_amount_deviation_7d"] is None
    engine.process_step(2, [ev(2, 2, 3)])
    one = engine.process_step(3, [ev(3, 3, 7)])[0].features
    assert one["source_log_amount_deviation_7d"] == pytest.approx(math.log1p(7) - math.log1p(3))
    assert one["source_amount_robust_z_7d"] is None
    engine.process_step(4, [ev(4, 4, 12)])
    multi = engine.process_step(5, [ev(5, 5, 20)])[0].features
    assert multi["source_amount_robust_z_7d"] is not None
    assert multi["source_incoming_count_7d"] == 0
    assert multi["destination_outgoing_count_7d"] == 0


def test_directionality_and_window_edge():
    engine = FeatureHistoryEngine()
    engine.process_step(1, [ev(1, 1, 20, "a", "s"), ev(1, 2, 5, "s", "b")])
    row = engine.process_step(2, [ev(2, 3, 10, "s", "d")])[0].features
    assert row["source_incoming_count_7d"] == 1
    assert row["source_incoming_amount_7d"] == 20
    assert row["source_directional_amount_imbalance_7d"] == pytest.approx(0.6)
    oldest = engine.process_step(169, [ev(169, 4, 10, "s", "d")])[0].features
    assert oldest["source_incoming_count_7d"] == 1
    expired = engine.process_step(338, [ev(338, 5, 10, "s", "d")])[0].features
    assert expired["source_incoming_count_7d"] == 0
    assert expired["source_directional_amount_imbalance_7d"] is None


def test_step_169_170_boundary_across_pair_amount_and_directional_indexes():
    engine = FeatureHistoryEngine()
    engine.process_step(1, [ev(1, "a1", 10, "source-a", "destination")])
    engine.process_step(2, [ev(2, "b1", 30, "source-b", "destination")])
    at_169 = engine.process_step(169, [ev(169, "probe169", 20, "source-a", "destination")])[0]
    assert at_169.features["source_destination_pair_count_7d"] == 1
    assert at_169.features["destination_unique_sources_7d"] == 2
    assert at_169.features["source_log_amount_deviation_7d"] == pytest.approx(
        math.log1p(20) - math.log1p(10)
    )
    assert at_169.features["source_incoming_count_7d"] == 0
    at_170 = engine.process_step(170, [ev(170, "probe170", 40, "source-b", "destination")])[0]
    assert at_170.features["source_destination_pair_count_7d"] == 1
    assert at_170.features["destination_unique_sources_7d"] == 2
    assert at_170.features["source_log_amount_deviation_7d"] == pytest.approx(
        math.log1p(40) - math.log1p(30)
    )
    # Both events in the step-170 batch observe the same pre-step state.
    batch = engine.process_step(
        171,
        [
            ev(171, "same1", 1, "source-b", "destination"),
            ev(171, "same2", 2, "source-b", "destination"),
        ],
    )
    # Step 2 is outside [3, 171); only probe170 is a prior matching pair.
    assert [record.features["source_destination_pair_count_7d"] for record in batch] == [1, 1]
    assert [record.features["destination_unique_sources_7d"] for record in batch] == [2, 2]
    assert [record.features["source_log_amount_deviation_7d"] for record in batch] == pytest.approx(
        [math.log1p(1) - math.log1p(40), math.log1p(2) - math.log1p(40)]
    )
    assert [record.features["source_incoming_count_7d"] for record in batch] == [0, 0]
    assert [record.features["destination_outgoing_count_7d"] for record in batch] == [0, 0]


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), -1])
def test_bad_amount_rejected(bad):
    with pytest.raises(FeatureInputError):
        FeatureHistoryEngine().process_step(1, [ev(1, 1, bad)])


def test_order_identity_and_step_boundary_rejected():
    engine = FeatureHistoryEngine()
    with pytest.raises(FeatureInputError):
        engine.process_step(632, [])
    with pytest.raises(FeatureInputError):
        engine.process_step(1, [ev(1, 1), ev(1, 1)])
    engine.process_step(1, [])
    with pytest.raises(FeatureInputError):
        engine.process_step(1, [])
    with pytest.raises(FeatureInputError):
        engine.process_step(3, [ev(2, 2)])


def test_output_does_not_contain_identifiers_or_labels():
    record = FeatureHistoryEngine().process_step(1, [ev(1, "row-secret", source="acct-secret")])[0]
    assert record.row_id == "row-secret"
    assert "acct-secret" not in record.features
    assert "row-secret" not in record.features
    assert "isFraud" not in record.features
    assert tuple(record.features) == V2_FEATURE_NAMES[14:]


def test_directional_history_exact_roles_signs_balance_and_seven_day_window():
    # At step 169, step 1 is exactly the included boundary while step 2 is recent.
    # Ledger: src->acct 10 (1), acct->x 30 (2), y->dest 40 (1),
    # dest->z 20 (2), old->dest 7 (1), dest->old 3 (1).
    engine = FeatureHistoryEngine()
    engine.process_step(
        1,
        [
            ev(1, "in-source", 10, "src-in", "acct"),
            ev(1, "dest-in", 40, "y", "dest"),
            ev(1, "dest-extra-in", 7, "old", "dest"),
            ev(1, "dest-extra-out", 3, "dest", "old"),
        ],
    )
    engine.process_step(
        2,
        [
            ev(2, "out-source", 30, "acct", "x"),
            ev(2, "dest-out", 20, "dest", "z"),
        ],
    )
    # Source account: incoming 10, outgoing 30 => -0.5.
    source = engine.process_step(169, [ev(169, "probe-source", 5, "acct", "q")])[0].features
    assert source["source_incoming_count_7d"] == 1
    assert source["source_incoming_amount_7d"] == 10
    assert source["source_directional_amount_imbalance_7d"] == pytest.approx(-0.5)
    # At step 170, [2,170) excludes all step-1 destination events. The one
    # eligible destination outgoing is step-2 dest->z amount 20; incoming is 0.
    dest = engine.process_step(170, [ev(170, "probe-dest", 8, "q", "dest")])[0].features
    assert dest["destination_outgoing_count_7d"] == 1
    assert dest["destination_outgoing_amount_7d"] == 20
    assert dest["destination_directional_amount_imbalance_7d"] == pytest.approx(1.0)
    # At step 171, [3,171) excludes the step-2 outgoing and retains the step-170
    # incoming amount 8, so destination imbalance is -1.
    dest_boundary = engine.process_step(171, [ev(171, "probe-dest-2", 8, "q", "dest")])[0].features
    assert dest_boundary["destination_outgoing_count_7d"] == 0
    assert dest_boundary["destination_outgoing_amount_7d"] == 0
    assert dest_boundary["destination_directional_amount_imbalance_7d"] == pytest.approx(-1.0)


def test_label_independence_and_target_fields_are_not_in_input_contract():
    event_fields = {field.name for field in fields(TransactionEvent)}
    assert event_fields == {"step", "row_id", "amount", "source_key", "destination_key"}
    assert not ({"isFraud", "isFlaggedFraud", "label", "target"} & event_fields)
    first = FeatureHistoryEngine().process_step(1, [ev(1, "r", 4, "s", "d")])[0].features
    # Labels are external metadata and changing them cannot alter the identical event input.
    external_labels_a = {"r": 0}
    external_labels_b = {"r": 1}
    second = FeatureHistoryEngine().process_step(1, [ev(1, "r", 4, "s", "d")])[0].features
    assert external_labels_a != external_labels_b
    assert first == second
    assert "isFraud" not in first and "isFlaggedFraud" not in first
    assert not any("secret" in str(value) for value in first.values())


def test_destination_distinct_source_reference_count_expires_by_observable_features():
    engine = FeatureHistoryEngine()
    engine.process_step(
        1,
        [ev(1, "a1", 5, "A", "D"), ev(1, "a2", 7, "A", "D"), ev(1, "b1", 11, "B", "D")],
    )
    at_169 = engine.process_step(169, [ev(169, "p169", 1, "A", "D")])[0].features
    assert at_169["destination_unique_sources_7d"] == 2
    assert at_169["source_destination_pair_count_7d"] == 2
    at_170 = engine.process_step(170, [ev(170, "p170", 1, "B", "D")])[0].features
    assert at_170["destination_unique_sources_7d"] == 1
    assert at_170["source_destination_pair_count_7d"] == 0
    at_171 = engine.process_step(171, [ev(171, "p171", 1, "B", "D")])[0].features
    # Step 169 A->D is still inside [3,171), alongside step-170 B->D.
    assert at_171["destination_unique_sources_7d"] == 2
    assert at_171["source_destination_pair_count_7d"] == 1


def test_amount_anomaly_matches_independent_median_mad_reference():
    amounts = [2.0, 8.0, 20.0, 35.0]
    logs = [math.log1p(amount) for amount in amounts]
    expected_median = reference_median(logs)
    expected_mad = reference_median([abs(value - expected_median) for value in logs])
    current = 40.0
    expected_deviation = math.log1p(current) - expected_median
    expected_z = expected_deviation / (1.4826 * expected_mad)
    engine = FeatureHistoryEngine()
    for index, amount in enumerate(amounts, 1):
        engine.process_step(index, [ev(index, f"r{index}", amount, "s", "d")])
    result = engine.process_step(5, [ev(5, "current", current, "s", "d")])[0].features
    assert result["source_log_amount_deviation_7d"] == pytest.approx(expected_deviation)
    assert result["source_amount_robust_z_7d"] == pytest.approx(expected_z)


def test_amount_median_mad_no_history_and_one_observation():
    engine = FeatureHistoryEngine()
    cold = engine.process_step(1, [ev(1, "cold", 3, "d", "x")])[0].features
    assert cold["source_log_amount_deviation_7d"] is None
    assert cold["source_amount_robust_z_7d"] is None
    one = engine.process_step(2, [ev(2, "one", 3, "other", "d")])[0].features
    assert one["source_log_amount_deviation_7d"] is None
    assert one["source_amount_robust_z_7d"] is None
    scored = engine.process_step(3, [ev(3, "score-one", 7, "d", "x")])[0].features
    assert scored["source_log_amount_deviation_7d"] == pytest.approx(math.log1p(7) - math.log1p(3))
    assert scored["source_amount_robust_z_7d"] is None


def test_amount_median_mad_even_sample_uses_independent_reference():
    amounts = [2.0, 14.0]
    logs = [math.log1p(value) for value in amounts]
    med = reference_median(logs)
    mad = reference_median([abs(value - med) for value in logs])
    current_log = math.log1p(50.0)
    engine = FeatureHistoryEngine()
    engine.process_step(1, [ev(1, "a", amounts[0], "s", "d")])
    engine.process_step(2, [ev(2, "b", amounts[1], "s", "d")])
    result = engine.process_step(3, [ev(3, "c", 50.0, "s", "d")])[0].features
    assert result["source_log_amount_deviation_7d"] == pytest.approx(current_log - med)
    assert result["source_amount_robust_z_7d"] == pytest.approx(
        (current_log - med) / (1.4826 * mad)
    )


def test_amount_constant_history_has_defined_deviation_and_null_robust_z():
    engine = FeatureHistoryEngine()
    engine.process_step(1, [ev(1, "a", 4, "s", "d")])
    engine.process_step(2, [ev(2, "b", 4, "s", "d")])
    result = engine.process_step(3, [ev(3, "c", 10, "s", "d")])[0].features
    assert result["source_log_amount_deviation_7d"] == pytest.approx(math.log1p(10) - math.log1p(4))
    assert result["source_amount_robust_z_7d"] is None


def test_amount_extreme_finite_current_is_not_clipped_or_replaced():
    engine = FeatureHistoryEngine()
    engine.process_step(1, [ev(1, "a", 1, "s", "d")])
    engine.process_step(2, [ev(2, "b", 3, "s", "d")])
    current = 1e308
    logs = [math.log1p(1), math.log1p(3)]
    med = reference_median(logs)
    mad = reference_median([abs(value - med) for value in logs])
    result = engine.process_step(3, [ev(3, "extreme", current, "s", "d")])[0].features
    deviation = math.log1p(current) - med
    assert math.isfinite(result["source_log_amount_deviation_7d"])
    assert result["source_log_amount_deviation_7d"] == pytest.approx(deviation)
    assert result["source_log_amount_deviation_7d"] != 0
    assert result["source_amount_robust_z_7d"] == pytest.approx(deviation / (1.4826 * mad))


def test_amount_same_step_events_do_not_enter_each_others_history():
    engine = FeatureHistoryEngine()
    records = engine.process_step(1, [ev(1, "first", 2, "s", "d"), ev(1, "second", 8, "s", "d")])
    assert [r.features["source_log_amount_deviation_7d"] for r in records] == [None, None]
    assert [r.features["source_amount_robust_z_7d"] for r in records] == [None, None]
    result = engine.process_step(2, [ev(2, "later", 20, "s", "d")])[0].features
    logs = [math.log1p(2), math.log1p(8)]
    med = reference_median(logs)
    mad = reference_median([abs(value - med) for value in logs])
    expected_deviation = math.log1p(20) - med
    assert result["source_log_amount_deviation_7d"] == pytest.approx(expected_deviation)
    assert result["source_amount_robust_z_7d"] == pytest.approx(expected_deviation / (1.4826 * mad))


def test_amount_history_expiration_uses_inclusive_168_step_boundary():
    engine = FeatureHistoryEngine()
    # At t=170, step 2 is t-168 and eligible; step 1 is t-169 and expired.
    engine.process_step(1, [ev(1, "expired", 1, "s", "d")])
    engine.process_step(2, [ev(2, "eligible", 30, "s", "d")])
    result = engine.process_step(170, [ev(170, "probe", 8, "s", "d")])[0].features
    assert result["source_log_amount_deviation_7d"] == pytest.approx(math.log1p(8) - math.log1p(30))
    assert result["source_amount_robust_z_7d"] is None


def test_non_finite_derived_robust_score_is_explicit_null():
    schema = json.loads(
        Path(
            "artifacts/fraud-improvement/experiment-010B/feature-engineering-v2/feature-schema-v2.json"
        ).read_text(encoding="utf-8")
    )
    assert "non-finite result" in schema["null_policy"]
    history_logs = [math.log1p(0.0), math.log1p(1e-323)]
    historical_median = reference_median(history_logs)
    historical_mad = reference_median([abs(value - historical_median) for value in history_logs])
    expected_deviation = math.log1p(1e308) - historical_median
    expected_unbounded_z = expected_deviation / (1.4826 * historical_mad)
    assert math.isinf(expected_unbounded_z)

    engine = FeatureHistoryEngine()
    engine.process_step(1, [ev(1, "tiny-zero", 0.0, "s", "d")])
    engine.process_step(2, [ev(2, "tiny", 1e-323, "s", "d")])
    result = engine.process_step(3, [ev(3, "huge", 1e308, "s", "d")])[0].features
    assert math.isfinite(result["source_log_amount_deviation_7d"])
    assert result["source_amount_robust_z_7d"] is None


def test_non_finite_directional_aggregate_rejects_step_without_partial_update():
    engine = FeatureHistoryEngine()
    engine.process_step(
        1,
        [ev(1, "a", 1e308, "sender-a", "subject"), ev(1, "b", 1e308, "sender-b", "subject")],
    )
    with pytest.raises(RuntimeError, match="non-finite V2 feature"):
        engine.process_step(2, [ev(2, "overflow", 1, "subject", "x")])
    # Failed scoring did not consume step 2 or record its row; another valid step-2
    # transaction against a different entity remains usable.
    record = engine.process_step(2, [ev(2, "retry", 1, "fresh", "fresh-d")])[0]
    assert record.features["source_incoming_amount_7d"] == 0


def test_directional_history_expiration_is_independent_for_all_event_roles():
    engine = FeatureHistoryEngine()
    # t=170 has [2,170): step 1 expires, step 2 remains. Each probe entity is
    # chosen to expose one direction/aggregate independently.
    engine.process_step(
        1,
        [
            ev(1, "source-in-old", 11, "old-in", "source"),
            ev(1, "source-out-old", 13, "source", "old-out"),
            ev(1, "dest-in-old", 17, "old-dest-in", "dest"),
            ev(1, "dest-out-old", 19, "dest", "old-dest-out"),
        ],
    )
    engine.process_step(
        2,
        [
            ev(2, "source-in-new", 23, "new-in", "source"),
            ev(2, "source-out-new", 29, "source", "new-out"),
            ev(2, "dest-in-new", 31, "new-dest-in", "dest"),
            ev(2, "dest-out-new", 37, "dest", "new-dest-out"),
        ],
    )
    records = engine.process_step(
        170,
        [
            ev(170, "source-probe", 1, "source", "probe"),
            ev(170, "destination-probe", 1, "probe", "dest"),
        ],
    )
    by_id = {record.row_id: record.features for record in records}
    source = by_id["source-probe"]
    assert source["source_incoming_count_7d"] == 1
    assert source["source_incoming_amount_7d"] == 23
    # The only eligible source outgoing amount is 29, so (23-29)/(23+29).
    assert source["source_directional_amount_imbalance_7d"] == pytest.approx(-6 / 52)
    destination = by_id["destination-probe"]
    assert destination["destination_outgoing_count_7d"] == 1
    assert destination["destination_outgoing_amount_7d"] == 37
    # Eligible destination activity is outgoing 37 and incoming 31.
    assert destination["destination_directional_amount_imbalance_7d"] == pytest.approx(6 / 68)
    at_171 = engine.process_step(171, [ev(171, "destination-probe-later", 1, "probe", "dest")])[
        0
    ].features
    # Step 2 has expired; only the step-170 incoming probe remains.
    assert at_171["destination_outgoing_count_7d"] == 0
    assert at_171["destination_outgoing_amount_7d"] == 0
    assert at_171["destination_directional_amount_imbalance_7d"] == -1


@pytest.mark.parametrize(
    ("case", "invalid_event", "seed_existing"),
    [
        ("duplicate_row_id_in_batch", lambda: [ev(1, "same"), ev(1, "same", 9, "x", "d")], False),
        ("reused_row_id_across_steps", lambda: [ev(2, "prior"), ev(2, "valid", 4, "v", "d")], True),
        ("missing_source_key", lambda: [TransactionEvent(1, "bad", 1, None, "d")], False),
        ("missing_destination_key", lambda: [TransactionEvent(1, "bad", 1, "s", None)], False),
        ("empty_source_key", lambda: [ev(1, "bad", 1, "", "d")], False),
        ("whitespace_source_key", lambda: [ev(1, "bad", 1, "  ", "d")], False),
        ("empty_destination_key", lambda: [ev(1, "bad", 1, "s", "")], False),
        ("whitespace_destination_key", lambda: [ev(1, "bad", 1, "s", " \t")], False),
        ("negative_amount", lambda: [ev(1, "bad", -1)], False),
        ("nan_amount", lambda: [ev(1, "bad", float("nan"))], False),
        ("positive_infinity_amount", lambda: [ev(1, "bad", float("inf"))], False),
        ("negative_infinity_amount", lambda: [ev(1, "bad", float("-inf"))], False),
        ("event_step_mismatch", lambda: [ev(2, "bad")], False),
        ("empty_row_id", lambda: [ev(1, "")], False),
    ],
    ids=[
        "duplicate-row-id-in-batch",
        "reused-row-id-across-steps",
        "missing-source-key",
        "missing-destination-key",
        "empty-source-key",
        "whitespace-source-key",
        "empty-destination-key",
        "whitespace-destination-key",
        "negative-amount",
        "nan-amount",
        "positive-infinity-amount",
        "negative-infinity-amount",
        "event-step-mismatch",
        "empty-row-id",
    ],
)
def test_each_batch_input_rejection_is_atomic_and_engine_remains_usable(
    case, invalid_event, seed_existing
):
    engine = FeatureHistoryEngine()
    if seed_existing:
        engine.process_step(1, [ev(1, "prior", 5, "seed", "sink")])
        bad = [ev(2, "valid-first", 9, "a", "d"), *invalid_event()]
        retry_step = 2
        expected_pair_count = 0
    else:
        bad = [ev(1, "valid-first", 9, "a", "d"), *invalid_event()]
        retry_step = 1
        expected_pair_count = 0
    with pytest.raises(FeatureInputError):
        engine.process_step(retry_step, bad)
    accepted = engine.process_step(retry_step, [ev(retry_step, "valid-first", 9, "a", "d")])[0]
    assert accepted.features["source_destination_pair_count_7d"] == expected_pair_count
    next_row = engine.process_step(retry_step + 1, [ev(retry_step + 1, "next", 2, "a", "d")])[0]
    assert next_row.features["source_destination_pair_count_7d"] == 1
    assert next_row.features["source_log_amount_deviation_7d"] == pytest.approx(
        math.log1p(2) - math.log1p(9)
    )
    assert case  # Preserve the parameter label in each pytest case id.


@pytest.mark.parametrize(
    ("bad_step", "valid_step"),
    [
        (True, 1),
        (1.5, 1),
        (0, 1),
        (-1, 1),
        (632, 1),
    ],
    ids=["boolean-step", "non-integer-step", "zero-step", "negative-step", "step-632"],
)
def test_invalid_step_rejection_preserves_engine_state(bad_step, valid_step):
    engine = FeatureHistoryEngine()
    with pytest.raises(FeatureInputError):
        engine.process_step(bad_step, [])
    first = engine.process_step(valid_step, [ev(valid_step, "valid", 4, "s", "d")])[0]
    assert first.features["source_destination_pair_count_7d"] == 0


@pytest.mark.parametrize("attempt", ["duplicate", "out_of_order"])
def test_duplicate_or_out_of_order_step_rejection_preserves_engine_state(attempt):
    engine = FeatureHistoryEngine()
    engine.process_step(2, [ev(2, "seed", 4, "s", "d")])
    rejected_step = 2 if attempt == "duplicate" else 1
    with pytest.raises(FeatureInputError):
        engine.process_step(rejected_step, [ev(rejected_step, "rejected", 99, "s", "d")])
    following = engine.process_step(3, [ev(3, "following", 2, "s", "d")])[0].features
    assert following["source_destination_pair_count_7d"] == 1
    assert following["source_log_amount_deviation_7d"] == pytest.approx(
        math.log1p(2) - math.log1p(4)
    )


@pytest.mark.parametrize("field", ["isFraud", "isFlaggedFraud", "newbalanceOrig", "newbalanceDest"])
def test_target_and_post_transaction_fields_are_rejected_by_typed_event_boundary(field):
    with pytest.raises(TypeError):
        TransactionEvent(
            step=1, row_id="x", amount=1, source_key="s", destination_key="d", **{field: 1}
        )


@pytest.mark.parametrize("missing_field", ["source_key", "destination_key"])
def test_required_entity_fields_cannot_be_omitted_from_typed_event(missing_field):
    values = {
        "step": 1,
        "row_id": "x",
        "amount": 1,
        "source_key": "s",
        "destination_key": "d",
    }
    values.pop(missing_field)
    with pytest.raises(TypeError):
        TransactionEvent(**values)


def test_v1_total_account_count_is_distinct_from_v2_outgoing_count():
    from app.ml.dataset import PaySimRow
    from app.ml.features import FEATURE_NAMES as V1_NAMES
    from app.ml.features import generate_features

    v1_incoming_ledger = [(1, "B", "A")]
    v1_incoming_rows = [PaySimRow(1, 1, 12.0, "B", "A", 0), PaySimRow(2, 2, 5.0, "A", "C", 0)]
    v1_incoming_probe = list(generate_features(v1_incoming_rows))[-1]
    v1_outgoing_ledger = [*v1_incoming_ledger, (2, "A", "B")]
    v1_with_outgoing_rows = [
        PaySimRow(1, 1, 12.0, "B", "A", 0),
        PaySimRow(2, 2, 7.0, "A", "B", 0),
        PaySimRow(3, 3, 5.0, "A", "C", 0),
    ]
    v1_with_outgoing_probe = list(generate_features(v1_with_outgoing_rows))[-1]
    total_index = V1_NAMES.index("source_total_transaction_count_7d")
    independent_v1_incoming = sum(
        int(source == "A") + int(destination == "A")
        for _, source, destination in v1_incoming_ledger
    )
    independent_v1_with_outgoing = sum(
        int(source == "A") + int(destination == "A")
        for _, source, destination in v1_outgoing_ledger
    )
    assert v1_incoming_probe.values[total_index] == independent_v1_incoming == 1
    assert v1_with_outgoing_probe.values[total_index] == independent_v1_with_outgoing == 2

    v2_incoming = FeatureHistoryEngine()
    v2_incoming.process_step(1, [ev(1, "incoming", 12, "B", "A")])
    v2_incoming_probe = v2_incoming.process_step(2, [ev(2, "probe", 5, "X", "A")])[0].features
    v2_with_outgoing = FeatureHistoryEngine()
    v2_with_outgoing.process_step(1, [ev(1, "incoming", 12, "B", "A")])
    v2_with_outgoing.process_step(2, [ev(2, "outgoing", 7, "A", "B")])
    v2_with_outgoing_probe = v2_with_outgoing.process_step(3, [ev(3, "probe", 5, "X", "A")])[
        0
    ].features
    assert v2_incoming_probe["destination_outgoing_count_7d"] == 0
    assert v2_with_outgoing_probe["destination_outgoing_count_7d"] == 1


@pytest.mark.parametrize(
    ("ledger", "expected_outgoing_count", "expected_outgoing_amount", "expected_incoming_amount"),
    [
        ([("peer", "account", 10)], 0, 0, 10),
        ([("account", "peer", 10)], 1, 10, 0),
        ([("peer", "account", 10), ("account", "peer", 15)], 1, 15, 10),
        (
            [("peer-a", "account", 10), ("account", "peer-a", 5), ("account", "peer-b", 15)],
            2,
            20,
            10,
        ),
        ([("account", "account", 10)], 1, 10, 10),
    ],
    ids=[
        "incoming-only",
        "outgoing-only",
        "one-each-direction",
        "multiple-directions",
        "self-transfer-has-both-roles",
    ],
)
def test_v2_outgoing_count_is_directional_and_uses_distinct_account_roles(
    ledger, expected_outgoing_count, expected_outgoing_amount, expected_incoming_amount
):
    engine = FeatureHistoryEngine()
    engine.process_step(
        1,
        [
            ev(1, f"history-{index}", amount, source, destination)
            for index, (source, destination, amount) in enumerate(ledger)
        ],
    )
    # Placing the account in the destination role makes its prior outgoing activity
    # observable through the public destination_outgoing_* fields.
    result = engine.process_step(2, [ev(2, "probe", 1, "probe-source", "account")])[0].features
    assert result["destination_outgoing_count_7d"] == expected_outgoing_count
    assert result["destination_outgoing_amount_7d"] == expected_outgoing_amount
    total = expected_outgoing_amount + expected_incoming_amount
    expected_imbalance = (
        (expected_outgoing_amount - expected_incoming_amount) / total if total else None
    )
    assert result["destination_directional_amount_imbalance_7d"] == pytest.approx(
        expected_imbalance
    )


def test_v2_outgoing_history_excludes_same_step_incoming_and_outgoing_events():
    engine = FeatureHistoryEngine()
    records = engine.process_step(
        1,
        [
            ev(1, "same-in", 10, "peer", "account"),
            ev(1, "same-out", 15, "account", "peer"),
            ev(1, "probe", 1, "probe-source", "account"),
        ],
    )
    result = next(record.features for record in records if record.row_id == "probe")
    assert result["destination_outgoing_count_7d"] == 0
    assert result["destination_outgoing_amount_7d"] == 0
    assert result["destination_directional_amount_imbalance_7d"] is None


@pytest.mark.parametrize(
    ("incoming", "outgoing", "expected"),
    [(30, 10, 0.5), (10, 30, -0.5), (20, 20, 0.0), (0, 0, None)],
)
def test_source_imbalance_exact_cases(incoming, outgoing, expected):
    engine = FeatureHistoryEngine()
    events = []
    if incoming:
        events.append(ev(1, "in", incoming, "other", "subject"))
    if outgoing:
        events.append(ev(1, "out", outgoing, "subject", "other"))
    engine.process_step(1, events)
    result = engine.process_step(2, [ev(2, "probe", 1, "subject", "probe-d")])[0].features
    assert result["source_incoming_count_7d"] == int(bool(incoming))
    assert result["source_incoming_amount_7d"] == incoming
    assert result["source_directional_amount_imbalance_7d"] == pytest.approx(expected)


@pytest.mark.parametrize(
    ("outgoing", "incoming", "expected"),
    [(30, 10, 0.5), (10, 30, -0.5), (20, 20, 0.0), (0, 0, None)],
)
def test_destination_imbalance_exact_cases(outgoing, incoming, expected):
    engine = FeatureHistoryEngine()
    events = []
    if incoming:
        events.append(ev(1, "in", incoming, "other", "subject"))
    if outgoing:
        events.append(ev(1, "out", outgoing, "subject", "other"))
    engine.process_step(1, events)
    result = engine.process_step(2, [ev(2, "probe", 1, "probe-s", "subject")])[0].features
    assert result["destination_outgoing_count_7d"] == int(bool(outgoing))
    assert result["destination_outgoing_amount_7d"] == outgoing
    assert result["destination_directional_amount_imbalance_7d"] == pytest.approx(expected)


@pytest.mark.parametrize(
    "event",
    [
        TransactionEvent(1, "x", 1, "", "d"),
        TransactionEvent(1, "x", 1, "s", ""),
        TransactionEvent(1, "x", 1, None, "d"),
    ],
)
def test_invalid_entity_keys_are_rejected_atomically(event):
    engine = FeatureHistoryEngine()
    with pytest.raises(FeatureInputError):
        engine.process_step(1, [event])
    assert engine.process_step(1, [ev(1, "valid")])[0].step == 1


def test_mixed_valid_invalid_batch_is_atomic_and_retryable():
    engine = FeatureHistoryEngine()
    with pytest.raises(FeatureInputError):
        engine.process_step(1, [ev(1, "valid-first", 9, "a", "d"), ev(1, "bad", -1, "b", "d")])
    result = engine.process_step(1, [ev(1, "valid-first", 9, "a", "d")])[0]
    assert result.features["source_destination_pair_count_7d"] == 0
    next_result = engine.process_step(2, [ev(2, "probe", 2, "a", "d")])[0]
    assert next_result.features["source_destination_pair_count_7d"] == 1
    assert next_result.features["source_log_amount_deviation_7d"] == pytest.approx(
        math.log1p(2) - math.log1p(9)
    )


def test_directional_incoming_history_uses_168_steps_not_24():
    engine = FeatureHistoryEngine()
    engine.process_step(1, [ev(1, "old-in", 30, "sender", "subject")])
    engine.process_step(100, [ev(100, "out", 10, "subject", "other")])
    # At step 101, step 1 is older than 24 steps but remains in [t-168,t).
    result = engine.process_step(101, [ev(101, "probe", 2, "subject", "probe-d")])[0].features
    assert result["source_incoming_count_7d"] == 1
    assert result["source_incoming_amount_7d"] == 30
    assert result["source_directional_amount_imbalance_7d"] == pytest.approx(0.5)
