"""Isolated, bounded PaySim event-role research adapter; no model features."""

from __future__ import annotations

import math
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

MAX_DEVELOPMENT_STEP = 631
WINDOW_STEPS = 168
SCHEMA_ID = "paysim-typed-history-v1"
TYPES = frozenset({"TRANSFER", "PAYMENT", "CASH_OUT", "DEBIT", "CASH_IN"})
_CUSTOMER = re.compile(r"C[0-9]+\Z")
_MERCHANT = re.compile(r"M[0-9]+\Z")


class EventRoleError(ValueError):
    """An event cannot safely enter typed history."""


@dataclass(frozen=True, slots=True)
class NormalizedEvent:
    row_id: int
    step: int
    transaction_type: str
    amount: float
    customer_debit: str | None
    customer_credit: str | None
    counterparty_namespace: str
    counterparty_id: str | None
    customer_graph_edge: bool
    history_eligible: bool
    scoring_candidate: bool


@dataclass(frozen=True, slots=True)
class TransferSnapshot:
    row_id: int
    step: int
    prior_events: tuple[NormalizedEvent, ...]


def _customer(value: object, field: str) -> str:
    if not isinstance(value, str) or _CUSTOMER.fullmatch(value) is None:
        raise EventRoleError(f"{field} must be a C-prefixed synthetic customer ID")
    return value


def _merchant(value: object, field: str) -> str:
    if not isinstance(value, str) or _MERCHANT.fullmatch(value) is None:
        raise EventRoleError(f"{field} must be an M-prefixed synthetic merchant ID")
    return value


def normalize_paysim_event(row: Mapping[str, object]) -> NormalizedEvent:
    """Normalize only documented roles; CASH_IN needs independent attribution.

    A raw PaySim row alone cannot establish its credited customer. The optional
    trusted attribution is for explicit synthetic/independently governed inputs.
    Labels and balances are neither read nor stored.
    """
    if not isinstance(row, Mapping):
        raise EventRoleError("row must be a mapping")
    kind = row.get("type")
    if not isinstance(kind, str) or kind not in TYPES:
        raise EventRoleError("unknown transaction type")
    row_id, step, amount = row.get("row_id"), row.get("step"), row.get("amount")
    if isinstance(row_id, bool) or not isinstance(row_id, int) or row_id < 1:
        raise EventRoleError("row_id must be a positive integer")
    if isinstance(step, bool) or not isinstance(step, int) or not 1 <= step <= MAX_DEVELOPMENT_STEP:
        raise EventRoleError("step must be in development range 1..631")
    if (
        isinstance(amount, bool)
        or not isinstance(amount, (int, float))
        or not math.isfinite(amount)
        or amount < 0
        or (kind == "TRANSFER" and amount == 0)
    ):
        raise EventRoleError("invalid transaction amount")
    origin = _customer(row.get("nameOrig"), "nameOrig")
    destination = row.get("nameDest")
    debit = credit = counterparty = None
    namespace = "NONE"
    graph = False
    if kind == "TRANSFER":
        credit = _customer(destination, "nameDest")
        if origin == credit:
            raise EventRoleError("self transfer is not a valid customer graph edge")
        debit, counterparty, namespace, graph = origin, credit, "CUSTOMER", True
    elif kind == "PAYMENT":
        debit = origin
        counterparty = _merchant(destination, "nameDest")
        namespace = "MERCHANT"
    elif kind in {"CASH_OUT", "DEBIT"}:
        debit = origin
        counterparty = _customer(destination, "nameDest")
        namespace = "EXTERNAL_CASH_OUT" if kind == "CASH_OUT" else "EXTERNAL_DEBIT"
    else:
        _customer(destination, "nameDest")
        attribution = row.get("credited_account_attribution")
        if (
            not isinstance(attribution, Mapping)
            or attribution.get("source") != "INDEPENDENTLY_VERIFIED"
        ):
            raise EventRoleError("CASH_IN credited customer is unresolved")
        credit = _customer(
            attribution.get("customer_id"), "credited_account_attribution.customer_id"
        )
        if credit not in {origin, destination}:
            raise EventRoleError("credited account must be a row endpoint")
        namespace = "EXTERNAL_CASH_IN"
    return NormalizedEvent(
        row_id=row_id,
        step=step,
        transaction_type=kind,
        amount=float(amount),
        customer_debit=debit,
        customer_credit=credit,
        counterparty_namespace=namespace,
        counterparty_id=counterparty,
        customer_graph_edge=graph,
        history_eligible=True,
        scoring_candidate=kind == "TRANSFER",
    )


class TypedEventHistory:
    """Whole-step snapshots over [t-168,t), with atomic batch validation."""

    def __init__(self) -> None:
        self.last_step = 0
        self._events: list[NormalizedEvent] = []
        self._seen: dict[int, NormalizedEvent] = {}

    def process_step(
        self, step: int, events: Iterable[Mapping[str, object]]
    ) -> tuple[TransferSnapshot, ...]:
        if (
            isinstance(step, bool)
            or not isinstance(step, int)
            or not 1 <= step <= MAX_DEVELOPMENT_STEP
        ):
            raise EventRoleError("step must be in development range 1..631")
        if step <= self.last_step:
            raise EventRoleError("steps must increase strictly")
        batch = [normalize_paysim_event(e) for e in events]
        ids: dict[int, NormalizedEvent] = {}
        for event in batch:
            if not isinstance(event, NormalizedEvent) or event.step != step:
                raise EventRoleError("event step/type does not match batch")
            if event.row_id in ids or event.row_id in self._seen:
                raise EventRoleError("duplicate or reused row_id")
            ids[event.row_id] = event
        retained = [e for e in self._events if e.step >= step - WINDOW_STEPS]
        prior = tuple(sorted(retained, key=lambda e: (e.step, e.row_id)))
        snapshots = tuple(
            TransferSnapshot(e.row_id, step, prior)
            for e in sorted(batch, key=lambda e: e.row_id)
            if e.scoring_candidate
        )
        self._events = retained + sorted(batch, key=lambda e: e.row_id)
        self._seen.update(ids)
        self.last_step = step
        return snapshots
