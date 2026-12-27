"""Integrity tests for the model-free 010B expanding-window runner."""

from __future__ import annotations

import csv
import json
from dataclasses import replace
from pathlib import Path

import numpy as np
import pytest

from app.ml import experiment_010b as ev
from app.ml.dataset import PaySimRow
from app.ml.features import FEATURE_NAMES, FEATURE_SCHEMA_VERSION, generate_features

FIELDS = list(ev.SOURCE_COLUMNS)


def raw_row(
    step: int,
    *,
    kind: str = "TRANSFER",
    source: str | None = None,
    amount: str | None = None,
    label: int = 0,
) -> dict[str, str]:
    return {
        "step": str(step),
        "type": kind,
        "amount": amount or str(step + 1),
        "nameOrig": source or f"source-{step}",
        "oldbalanceOrg": "100",
        "newbalanceOrig": "90",
        "nameDest": f"dest-{step}",
        "oldbalanceDest": "20",
        "newbalanceDest": "30",
        "isFraud": str(label),
        "isFlaggedFraud": "0",
    }


def write_source(path: Path, rows: list[dict[str, str]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)


def source_fixture() -> list[dict[str, str]]:
    rows = [raw_row(step, label=int(step % 10 == 0)) for step in range(1, 632)]
    rows.insert(1, raw_row(1, kind="CASH_OUT", source="non-transfer"))
    rows.append(raw_row(632))
    return rows


def descriptor(
    *, maximum: int = 2, partition: str = "development", sha: str = ev.DATASET_SHA256
) -> ev.DatasetDescriptor:
    return ev.DatasetDescriptor(
        ev.DATASET_SOURCE_ID,
        sha,
        1,
        maximum,
        partition,
        2,
        0,
        2,
        2,
        "1-based physical CSV data line number",
    )


def test_dataset_checksum_is_checked_before_any_record_parsing(tmp_path, monkeypatch):
    path = tmp_path / "fixture.csv"
    write_source(path, [raw_row(1), raw_row(632)])
    monkeypatch.setattr(ev, "_sha256_file", lambda _: "0" * 64)
    monkeypatch.setattr(
        ev, "_parse", lambda *_: pytest.fail("record parser ran before checksum rejection")
    )
    with pytest.raises(ev.DatasetIdentityError, match="SHA-256"):
        ev._read_verified_prefix(path)


def test_source_reader_filters_transfers_preserves_rows_and_stops_before_boundary(
    tmp_path, monkeypatch
):
    path = tmp_path / "fixture.csv"
    write_source(path, source_fixture())
    monkeypatch.setattr(ev, "_sha256_file", lambda _: ev.DATASET_SHA256)
    loaded = ev._read_verified_prefix(path)
    assert len(loaded.rows) == 631
    assert loaded.rows[0].row_number == 2
    assert loaded.rows[-1].row_number == 633
    assert loaded.descriptor.excluded_non_transfer_rows == 1
    assert loaded.descriptor.raw_development_rows == 632
    assert loaded.descriptor.max_step == 631
    assert all(row.step <= 631 for row in loaded.rows)


def test_source_boundary_sentinel_does_not_parse_step_632_fields(tmp_path, monkeypatch):
    path = tmp_path / "sentinel.csv"
    write_source(path, source_fixture()[:-1])
    with path.open("ab") as handle:
        handle.write(b'632,"malformed fields must remain unread')
    monkeypatch.setattr(ev, "_sha256_file", lambda _: ev.DATASET_SHA256)
    parse_row = ev._parse_csv_line

    def guarded_parse(line, columns, line_number):
        assert line_number < 634
        return parse_row(line, columns, line_number)

    monkeypatch.setattr(ev, "_parse_csv_line", guarded_parse)
    loaded = ev._read_verified_prefix(path)
    assert loaded.descriptor.max_step == 631
    assert len(loaded.rows) == 631


def test_accepted_protocol_documents_match_their_frozen_hashes():
    assert ev.verify_accepted_protocol_artifacts() == 13


def test_checksum_mismatch_rejects_arbitrary_replacement_source(tmp_path, monkeypatch):
    path = tmp_path / "replacement.csv"
    write_source(path, [raw_row(1)])
    monkeypatch.setattr(ev, "_sha256_file", lambda _: "a" * 64)
    with pytest.raises(ev.DatasetIdentityError):
        ev.load_frozen_development_dataset(path)


def test_transfer_duplicate_source_identity_and_order_checks():
    row_a = PaySimRow(2, 1, 3.0, "a", "b", 0)
    row_b = PaySimRow(3, 2, 4.0, "a", "c", 1)
    ev._validate_rows((row_a, row_b))
    with pytest.raises(ValueError, match="duplicate"):
        ev._validate_rows((row_a, replace(row_a, step=2)))
    with pytest.raises(ValueError, match="chronological"):
        ev._validate_rows((row_b, row_a))
    with pytest.raises(ValueError, match="binary"):
        ev._validate_rows((row_a, replace(row_b, label=2)))


def test_every_development_boundary_rejects_step_632():
    row_632 = PaySimRow(8, 632, 5.0, "a", "b", 0)
    with pytest.raises(ev.DevelopmentBoundaryError):
        ev.validate_development_step(632)
    with pytest.raises(ev.DevelopmentBoundaryError):
        ev._validate_rows((row_632,))
    with pytest.raises(ev.DevelopmentBoundaryError):
        ev.validate_descriptor(replace(descriptor(), max_step=632))
    injected = ev.DevelopmentDataset((PaySimRow(2, 1, 2.0, "a", "b", 0), row_632), descriptor())
    with pytest.raises(ev.DevelopmentBoundaryError):
        ev.build_fold_definitions(injected)
    with pytest.raises(ev.DevelopmentBoundaryError):
        ev._feature_map(injected)
    with pytest.raises(ev.DevelopmentBoundaryError):
        ev._matrix((row_632,), {}, FEATURE_NAMES)


def test_non_development_partition_and_unpinned_dataset_identity_are_rejected():
    with pytest.raises(ev.DatasetIdentityError, match="partition"):
        ev.validate_descriptor(replace(descriptor(), partition="test"))
    with pytest.raises(ev.DatasetIdentityError, match="identity"):
        ev.validate_descriptor(replace(descriptor(), sha256="f" * 64))


def test_exact_protocol_folds_and_expanding_boundaries_are_pinned():
    protocol = ev._load_protocol()
    ranges = tuple(
        (
            f["train"]["start_inclusive"],
            f["train"]["end_exclusive"],
            f["validation"]["start_inclusive"],
            f["validation"]["end_exclusive"],
        )
        for f in protocol["folds"]
    )
    assert ranges == ev.EXPECTED_FOLDS
    assert len(protocol["folds"]) == 3
    assert protocol["prohibited_steps"]["start_inclusive"] == 632


def test_feature_generator_excludes_same_hour_current_row_and_label():
    rows = [
        PaySimRow(2, 1, 10.0, "s", "d1", 0),
        PaySimRow(3, 1, 20.0, "s", "d2", 1),
        PaySimRow(4, 2, 99.0, "s", "d3", 0),
    ]
    features = list(generate_features(rows))
    assert features[0].values[1] == features[1].values[1] == 0
    assert features[2].values[1] == 2
    assert features[2].values[2] == 30
    flipped = list(generate_features([replace(r, label=1 - r.label) for r in rows]))
    assert [x.values for x in features] == [x.values for x in flipped]


@pytest.mark.parametrize(
    ("ledger", "probe_step", "expected"),
    [
        ([(1, "peer", "account")], 2, 1),  # one prior incoming
        ([(1, "account", "peer")], 2, 1),  # one prior outgoing
        ([(1, "peer", "account"), (1, "account", "peer")], 2, 2),
        (
            [
                (1, "peer-a", "account"),
                (1, "account", "peer-a"),
                (2, "peer-b", "account"),
                (2, "account", "peer-b"),
                (2, "account", "peer-c"),
            ],
            3,
            5,
        ),  # multiple events in both directions
        ([(1, "peer", "account")], 169, 1),  # t-168 remains eligible
        ([(1, "peer", "account")], 170, 0),  # t-169 has expired
        ([(2, "peer", "account"), (2, "account", "peer")], 2, 0),
        ([(1, "account", "account")], 2, 2),  # source and destination roles each add a row
    ],
    ids=[
        "one-incoming",
        "one-outgoing",
        "one-in-and-one-out",
        "multiple-both-directions",
        "incoming-at-t-minus-168",
        "incoming-at-t-minus-169",
        "same-step-incoming-excluded",
        "self-transfer-has-two-role-rows",
    ],
)
def test_v1_source_total_transaction_count_uses_all_account_activity(ledger, probe_step, expected):
    """The V1 7d count includes activity rows for both account roles."""
    probe_row_number = 10_000
    rows = [
        PaySimRow(index, step, 10.0, source, destination, 0)
        for index, (step, source, destination) in enumerate(ledger, start=1)
    ]
    rows.append(PaySimRow(probe_row_number, probe_step, 1.0, "account", "probe", 0))

    expected_from_ledger = sum(
        int(source == "account") + int(destination == "account")
        for step, source, destination in ledger
        if probe_step - 168 <= step < probe_step
    )
    assert expected_from_ledger == expected

    generated = list(generate_features(rows))
    probe = next(record for record in generated if record.row_number == probe_row_number)
    feature_index = FEATURE_NAMES.index("source_total_transaction_count_7d")
    assert probe.values[feature_index] == float(expected_from_ledger)


def test_future_events_cannot_change_earlier_features():
    early = [PaySimRow(2, 1, 10.0, "s", "d1", 0)]
    with_future = early + [PaySimRow(3, 2, 500.0, "s", "d2", 1)]
    assert (
        list(generate_features(early))[0].values == list(generate_features(with_future))[0].values
    )


def test_feature_schema_order_and_prohibited_columns_are_enforced():
    assert ev.validate_feature_schema(FEATURE_NAMES) == FEATURE_NAMES
    with pytest.raises(ValueError, match="schema"):
        ev.validate_feature_schema(tuple(reversed(FEATURE_NAMES)))
    for prohibited in (
        "isFraud",
        "isFlaggedFraud",
        "newbalanceOrig",
        "newbalanceDest",
        "nameOrig",
        "nameDest",
    ):
        with pytest.raises(ValueError, match="schema"):
            ev.validate_feature_schema((*FEATURE_NAMES[:-1], prohibited))
    assert not ({"isFraud", "isFlaggedFraud", "nameOrig", "nameDest"} & set(FEATURE_NAMES))


def test_non_finite_feature_input_fails_closed():
    with pytest.raises(RuntimeError, match="feature_schema"):
        list(generate_features([PaySimRow(2, 1, float("inf"), "s", "d", 0)]))


def test_fold_local_preprocessing_fits_training_and_only_transforms_validation(monkeypatch):
    from sklearn.dummy import DummyClassifier
    from sklearn.ensemble import GradientBoostingClassifier
    from sklearn.linear_model import LogisticRegression

    def forbidden_fit(*_args, **_kwargs):
        raise AssertionError("candidate estimator fit called during dry-run preprocessing")

    monkeypatch.setattr(GradientBoostingClassifier, "fit", forbidden_fit)
    monkeypatch.setattr(LogisticRegression, "fit", forbidden_fit)
    monkeypatch.setattr(DummyClassifier, "fit", forbidden_fit)
    x_train = np.asarray([[0.0, 1.0], [2.0, 3.0], [4.0, 5.0]])
    x_validation = np.asarray([[100.0, 7.0], [200.0, 9.0]])
    first = ev._prepare_fold_preprocessing(x_train, x_validation)
    second = ev._prepare_fold_preprocessing(x_train[:2], x_validation)
    assert first["scaler"].n_samples_seen_ == len(x_train)
    assert np.allclose(first["scaler"].mean_, [2.0, 3.0])
    assert np.allclose(first["imputer"].statistics_, [2.0, 3.0])
    assert first["metadata"]["validation_behavior"] == "transform_only"
    assert first["metadata"]["validation_transform_rows"] == 2
    assert first["imputer"] is not second["imputer"]
    assert first["scaler"] is not second["scaler"]
    assert first["metadata"]["candidate_estimator_fit_calls"] == 0


def test_identity_fingerprints_are_deterministic_and_do_not_contain_accounts():
    rows = (PaySimRow(2, 1, 4.0, "secret-account-a", "secret-account-b", 0),)
    fingerprint = ev._row_identity_fingerprint(rows)
    assert fingerprint == ev._row_identity_fingerprint(rows)
    assert len(fingerprint) == 64
    assert "secret-account" not in fingerprint


def test_fold_manifest_has_required_fields_and_no_machine_path_or_secret():
    train = (PaySimRow(2, 1, 2.0, "a", "b", 0),)
    val = (PaySimRow(3, 2, 3.0, "a", "c", 1),)
    fold = ev.FoldDefinition(
        1,
        1,
        2,
        2,
        3,
        train,
        val,
        False,
        ev._row_identity_fingerprint(train),
        ev._row_identity_fingerprint(val),
    )
    manifest = ev._fold_manifest(
        fold,
        FEATURE_NAMES,
        descriptor(maximum=2),
        "2026-11-02T00:00:00Z",
        "a" * 64,
        {"python": "3.11"},
        {"fit_partition": "training"},
    )
    assert manifest["experiment_id"] == "010B"
    assert manifest["features"]["schema_version"] == FEATURE_SCHEMA_VERSION
    assert len(manifest["features"]["ordered_feature_names"]) == 14
    assert manifest["dataset"]["training_source_row_identity_sha256"] == fold.train_identity_sha256
    serialized = json.dumps(manifest)
    assert "C:\\Users\\" not in serialized
    assert "secret-account" not in serialized
    assert manifest["future_training"]["candidate_model_fit_performed"] is False


@pytest.mark.integration
def test_frozen_paysim_development_data_integration():
    path = Path("data/raw/paysim/PS_20174392719_1491204439457_log.csv")
    if not path.is_file():
        pytest.skip("frozen local PaySim source is unavailable")
    dataset = ev.load_frozen_development_dataset(path)
    assert dataset.descriptor.sha256 == ev.DATASET_SHA256
    assert dataset.descriptor.max_step == 631
    assert dataset.descriptor.transfer_rows == 524082
    folds = ev.build_fold_definitions(dataset)
    assert [
        (f.train_start, f.train_end_exclusive, f.validation_start, f.validation_end_exclusive)
        for f in folds
    ] == list(ev.EXPECTED_FOLDS)
    assert [len(f.validation_rows) for f in folds] == [135299, 11011, 14937]
    assert [sum(r.label for r in f.validation_rows) for f in folds] == [596, 552, 558]
    assert folds[1].previous_validation_entered_training is True
    assert folds[2].previous_validation_entered_training is True
    assert all(
        max(r.step for r in f.train_rows) < min(r.step for r in f.validation_rows) for f in folds
    )
