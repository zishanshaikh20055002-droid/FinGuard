"""Streaming PaySim validation and deterministic transfer selection."""

from __future__ import annotations

import csv
import hashlib
import math
import os
from collections import Counter, defaultdict
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

REQUIRED_COLUMNS = frozenset(
    {
        "step",
        "type",
        "amount",
        "nameOrig",
        "oldbalanceOrg",
        "newbalanceOrig",
        "nameDest",
        "oldbalanceDest",
        "newbalanceDest",
        "isFraud",
        "isFlaggedFraud",
    }
)
EXPECTED_TRANSACTION_TYPES = frozenset({"CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"})
FORBIDDEN_FEATURES = frozenset(
    {"isFraud", "isFlaggedFraud", "newbalanceOrig", "newbalanceDest", "nameOrig", "nameDest"}
)


class DatasetValidationError(ValueError):
    """The source dataset cannot safely be used for research."""

    def __init__(
        self,
        message: str,
        *,
        invalid_rows: int = 0,
        duplicate_rows: int = 0,
        invalid_amount_rows: int = 0,
        invalid_step_rows: int = 0,
    ):
        super().__init__(message)
        self.invalid_rows = invalid_rows
        self.duplicate_rows = duplicate_rows
        self.invalid_amount_rows = invalid_amount_rows
        self.invalid_step_rows = invalid_step_rows


@dataclass(frozen=True)
class PaySimRow:
    row_number: int
    step: int
    amount: float
    source: str
    destination: str
    label: int


@dataclass(frozen=True)
class DatasetAudit:
    path: str
    sha256: str
    file_size_bytes: int
    source_rows: int
    transfer_rows: int
    excluded_non_transfer_rows: int
    transfer_fraud: int
    transfer_legitimate: int
    duplicate_rows: int
    invalid_rows: int
    min_step: int | None
    max_step: int | None
    type_counts: dict[str, int]
    columns: list[str]
    data_types: dict[str, str]
    null_counts: dict[str, int]
    invalid_amount_rows: int
    invalid_step_rows: int
    unique_step_count: int
    step_gaps: list[int]
    chronological_order_valid: bool
    duplicate_transfer_rows: int
    label_counts_by_type: dict[str, dict[str, int]]
    nonpositive_amount_counts_by_type: dict[str, int]
    transfer_label_counts_by_step: dict[str, dict[str, int]]


def dataset_path() -> Path:
    value = os.environ.get("FINGUARD_FRAUD_DATASET_PATH")
    if not value:
        raise FileNotFoundError(
            "Set FINGUARD_FRAUD_DATASET_PATH to the locally acquired PaySim CSV. "
            "See docs/fraud-ml.md; no download is attempted."
        )
    return Path(value).expanduser()


def _parse(row: dict[str, str], row_number: int) -> PaySimRow:
    try:
        step = int(row["step"])
        amount = float(row["amount"])
        label = int(row["isFraud"])
        source, destination = row["nameOrig"].strip(), row["nameDest"].strip()
        transaction_type = row["type"].strip()
        if step < 0 or not math.isfinite(amount) or amount < 0:
            raise ValueError("step/amount out of range")
        if transaction_type == "TRANSFER" and amount <= 0:
            raise ValueError("TRANSFER amount must be positive")
        if label not in (0, 1) or not source or not destination or source == destination:
            raise ValueError("invalid label or account identifiers")
        # These values are parsed to catch malformed/non-finite source fields even though
        # post-transaction balance fields are never model inputs.
        for field in ("oldbalanceOrg", "newbalanceOrig", "oldbalanceDest", "newbalanceDest"):
            value = float(row[field])
            if not math.isfinite(value) or value < 0:
                raise ValueError(f"invalid {field}")
        flagged = int(row["isFlaggedFraud"])
        if flagged not in (0, 1):
            raise ValueError("invalid isFlaggedFraud")
        if transaction_type not in EXPECTED_TRANSACTION_TYPES:
            raise ValueError("invalid transaction type")
        return PaySimRow(row_number, step, amount, source, destination, label)
    except (AttributeError, KeyError, TypeError, ValueError, OverflowError) as exc:
        raise DatasetValidationError(f"invalid CSV row {row_number}: {exc}") from exc


def _raw_kind(value: str | None) -> str:
    if value is None or not value.strip():
        return "null"
    try:
        int(value)
        return "integer"
    except ValueError:
        try:
            parsed = float(value)
            return "float" if math.isfinite(parsed) else "nonfinite"
        except ValueError:
            return "string"


def _column_dtype(kinds: set[str]) -> str:
    numeric = kinds - {"null"}
    if not numeric:
        return "unknown"
    if numeric <= {"integer"}:
        return "int64"
    if numeric <= {"integer", "float"}:
        return "float64"
    if numeric == {"string"}:
        return "string"
    return "mixed[" + ",".join(sorted(numeric)) + "]"


def iter_validated(
    path: Path, *, detect_duplicates: bool = True
) -> Iterator[tuple[PaySimRow, str]]:
    """Yield validated rows; reject unsorted input and duplicate transfer identities."""
    seen: set[tuple[tuple[str, str], ...]] = set()
    previous_step = -1
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None or not REQUIRED_COLUMNS.issubset(reader.fieldnames):
            missing = sorted(REQUIRED_COLUMNS - set(reader.fieldnames or ()))
            raise DatasetValidationError(f"missing required columns: {missing}")
        for number, raw in enumerate(reader, start=2):
            row = _parse(raw, number)
            if row.step < previous_step:
                raise DatasetValidationError(
                    f"input is not chronological at row {number}; sort deterministically by step"
                )
            previous_step = row.step
            transaction_type = raw["type"].strip()
            if detect_duplicates and transaction_type == "TRANSFER":
                # PaySim has no event ID. Only byte-level semantic row duplicates are
                # rejected; repeated transfers with the same accounts and amount remain valid.
                key = tuple(sorted((name, value.strip()) for name, value in raw.items()))
                if key in seen:
                    raise DatasetValidationError(f"duplicate transfer identity at row {number}")
                seen.add(key)
            yield row, transaction_type


def audit_dataset(path: Path) -> DatasetAudit:
    if not path.is_file():
        raise FileNotFoundError(f"PaySim CSV not found: {path}")
    types: Counter[str] = Counter()
    source_rows = transfer_rows = fraud = legitimate = 0
    invalid_rows = duplicate_rows = duplicate_transfer_rows = 0
    invalid_amount_rows = invalid_step_rows = 0
    first_issue = None
    minimum: int | None = None
    maximum: int | None = None
    steps: set[int] = set()
    seen: set[bytes] = set()
    labels_by_type: dict[str, Counter[str]] = defaultdict(Counter)
    nonpositive_amounts_by_type: Counter[str] = Counter()
    transfer_labels_by_step: dict[int, Counter[str]] = defaultdict(Counter)
    previous_step = -1
    chronological_order_valid = True
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None or not REQUIRED_COLUMNS.issubset(reader.fieldnames):
            missing = sorted(REQUIRED_COLUMNS - set(reader.fieldnames or ()))
            raise DatasetValidationError(f"missing required columns: {missing}")
        columns = list(reader.fieldnames)
        raw_kinds = {column: set() for column in columns}
        null_counts = {column: 0 for column in columns}
        for number, raw in enumerate(reader, start=2):
            source_rows += 1
            for column in columns:
                kind = _raw_kind(raw.get(column))
                raw_kinds[column].add(kind)
                null_counts[column] += kind == "null"
            transaction_type = (raw.get("type") or "").strip()
            try:
                raw_amount = float(raw["amount"])
                if not math.isfinite(raw_amount) or raw_amount <= 0:
                    invalid_amount_rows += 1
                    nonpositive_amounts_by_type[transaction_type] += 1
            except (KeyError, TypeError, ValueError, OverflowError):
                invalid_amount_rows += 1
            try:
                raw_step = int(raw["step"])
                if raw_step < 0:
                    invalid_step_rows += 1
            except (KeyError, TypeError, ValueError, OverflowError):
                invalid_step_rows += 1
            canonical = "\0".join((raw.get(column) or "").strip() for column in columns)
            row_digest = hashlib.blake2b(canonical.encode("utf-8"), digest_size=16).digest()
            if row_digest in seen:
                duplicate_rows += 1
                if transaction_type == "TRANSFER":
                    duplicate_transfer_rows += 1
                    first_issue = first_issue or f"duplicate transfer record at row {number}"
            else:
                seen.add(row_digest)
            try:
                row = _parse(raw, number)
                if row.step < previous_step:
                    chronological_order_valid = False
                    raise DatasetValidationError(f"input is not chronological at row {number}")
                previous_step = row.step
                if transaction_type not in EXPECTED_TRANSACTION_TYPES:
                    raise DatasetValidationError(f"unexpected transaction type at row {number}")
                types[transaction_type] += 1
                steps.add(row.step)
                minimum = row.step if minimum is None else min(minimum, row.step)
                maximum = row.step if maximum is None else max(maximum, row.step)
                labels_by_type[transaction_type]["fraud" if row.label else "legitimate"] += 1
                if transaction_type == "TRANSFER":
                    transfer_rows += 1
                    fraud += row.label
                    legitimate += 1 - row.label
                    transfer_labels_by_step[row.step]["fraud" if row.label else "legitimate"] += 1
            except (DatasetValidationError, AttributeError, KeyError, TypeError, ValueError) as exc:
                invalid_rows += 1
                first_issue = first_issue or str(exc)
    if invalid_rows or duplicate_transfer_rows:
        raise DatasetValidationError(
            f"dataset validation failed: invalid_rows={invalid_rows}, "
            f"invalid_amount_rows={invalid_amount_rows}, invalid_step_rows={invalid_step_rows}, "
            f"duplicate_transfer_rows={duplicate_transfer_rows}, first_issue={first_issue}",
            invalid_rows=invalid_rows,
            duplicate_rows=duplicate_transfer_rows,
            invalid_amount_rows=invalid_amount_rows,
            invalid_step_rows=invalid_step_rows,
        )
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return DatasetAudit(
        str(path),
        digest.hexdigest(),
        path.stat().st_size,
        source_rows,
        transfer_rows,
        source_rows - transfer_rows,
        fraud,
        legitimate,
        duplicate_rows,
        invalid_rows,
        minimum,
        maximum,
        dict(types),
        columns,
        {column: _column_dtype(kinds) for column, kinds in raw_kinds.items()},
        null_counts,
        invalid_amount_rows,
        invalid_step_rows,
        len(steps),
        sorted(set(range(minimum, maximum + 1)) - steps) if minimum is not None else [],
        chronological_order_valid,
        duplicate_transfer_rows,
        {key: dict(value) for key, value in labels_by_type.items()},
        dict(nonpositive_amounts_by_type),
        {str(key): dict(value) for key, value in transfer_labels_by_step.items()},
    )
