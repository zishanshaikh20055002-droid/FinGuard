"""Independent synthetic ledgers for typed PaySim history."""

from dataclasses import asdict

import pytest

from app.ml.typed_event_history import EventRoleError, TypedEventHistory, normalize_paysim_event


def row(row_id=1, step=1, kind="TRANSFER", origin="C1", destination="C2", amount=10.0, **extra):
    return {
        "row_id": row_id,
        "step": step,
        "type": kind,
        "nameOrig": origin,
        "nameDest": destination,
        "amount": amount,
        **extra,
    }


@pytest.mark.parametrize(
    ("kind", "destination", "debit", "credit", "namespace", "graph", "score"),
    [
        ("TRANSFER", "C2", "C1", "C2", "CUSTOMER", True, True),
        ("PAYMENT", "M2", "C1", None, "MERCHANT", False, False),
        ("CASH_OUT", "C2", "C1", None, "EXTERNAL_CASH_OUT", False, False),
        ("DEBIT", "C2", "C1", None, "EXTERNAL_DEBIT", False, False),
    ],
)
def test_typed_roles(kind, destination, debit, credit, namespace, graph, score):
    event = normalize_paysim_event(row(kind=kind, destination=destination))
    assert (event.customer_debit, event.customer_credit) == (debit, credit)
    assert (event.counterparty_namespace, event.customer_graph_edge, event.scoring_candidate) == (
        namespace,
        graph,
        score,
    )
    assert event.history_eligible


def test_cash_in_requires_independent_attribution():
    with pytest.raises(EventRoleError, match="unresolved"):
        normalize_paysim_event(row(kind="CASH_IN"))
    event = normalize_paysim_event(
        row(
            kind="CASH_IN",
            credited_account_attribution={"source": "INDEPENDENTLY_VERIFIED", "customer_id": "C2"},
        )
    )
    assert (event.customer_debit, event.customer_credit, event.counterparty_namespace) == (
        None,
        "C2",
        "EXTERNAL_CASH_IN",
    )
    assert event.history_eligible and not event.scoring_candidate and not event.customer_graph_edge


def test_cash_in_attribution_must_match_endpoint():
    with pytest.raises(EventRoleError):
        normalize_paysim_event(
            row(
                kind="CASH_IN",
                credited_account_attribution={
                    "source": "INDEPENDENTLY_VERIFIED",
                    "customer_id": "C9",
                },
            )
        )


@pytest.mark.parametrize(
    "kind,destination", [("TRANSFER", "M2"), ("PAYMENT", "C2"), ("CASH_OUT", "M2"), ("DEBIT", "M2")]
)
def test_namespace_validation(kind, destination):
    with pytest.raises(EventRoleError):
        normalize_paysim_event(row(kind=kind, destination=destination))


@pytest.mark.parametrize("field", ["nameOrig", "nameDest"])
def test_missing_role_identifier(field):
    case = row()
    case[field] = ""
    with pytest.raises(EventRoleError):
        normalize_paysim_event(case)


@pytest.mark.parametrize("amount", [-1, float("nan"), float("inf"), True])
def test_invalid_amount(amount):
    with pytest.raises(EventRoleError):
        normalize_paysim_event(row(amount=amount))


@pytest.mark.parametrize("step", [0, 632, -1, True])
def test_invalid_step(step):
    with pytest.raises(EventRoleError):
        normalize_paysim_event(row(step=step))


def test_zero_cash_out_allowed_but_zero_transfer_rejected():
    assert normalize_paysim_event(row(kind="CASH_OUT", amount=0)).amount == 0
    with pytest.raises(EventRoleError):
        normalize_paysim_event(row(amount=0))


def test_unknown_type_and_self_transfer():
    with pytest.raises(EventRoleError):
        normalize_paysim_event(row(kind="UNKNOWN"))
    with pytest.raises(EventRoleError, match="self transfer"):
        normalize_paysim_event(row(destination="C1"))


def test_same_step_isolation_mixed_events_and_order_invariance():
    seed = row(1, 1)
    batch = [row(2, 2), row(3, 2, kind="PAYMENT", destination="M1"), row(4, 2, origin="C3")]
    outputs = []
    for ordered in (batch, list(reversed(batch))):
        history = TypedEventHistory()
        history.process_step(1, [seed])
        snapshots = history.process_step(2, ordered)
        assert [s.row_id for s in snapshots] == [2, 4]
        assert [tuple(e.row_id for e in s.prior_events) for s in snapshots] == [(1,), (1,)]
        outputs.append(snapshots)
    assert outputs[0] == outputs[1]


def test_mixed_types_update_next_step_without_graph_conflation():
    history = TypedEventHistory()
    history.process_step(
        1,
        [
            row(1, 1),
            row(2, 1, kind="PAYMENT", destination="M1"),
            row(3, 1, kind="CASH_OUT"),
            row(4, 1, kind="DEBIT"),
        ],
    )
    snap = history.process_step(2, [row(5, 2)])[0]
    assert [e.transaction_type for e in snap.prior_events] == [
        "TRANSFER",
        "PAYMENT",
        "CASH_OUT",
        "DEBIT",
    ]
    assert [e.customer_graph_edge for e in snap.prior_events] == [True, False, False, False]


def test_duplicate_ids_changed_content_atomicity_and_retry():
    history = TypedEventHistory()
    with pytest.raises(EventRoleError):
        history.process_step(1, [row(1), row(1, amount=20)])
    assert history.last_step == 0
    history.process_step(1, [row(1)])
    with pytest.raises(EventRoleError):
        history.process_step(2, [row(1, 2, amount=20)])
    assert history.last_step == 1
    assert [e.row_id for e in history.process_step(2, [row(2, 2)])[0].prior_events] == [1]


def test_invalid_batch_has_no_partial_mutation_or_expiration():
    history = TypedEventHistory()
    history.process_step(1, [row(1)])
    with pytest.raises(EventRoleError):
        history.process_step(170, [row(2, 170), row(3, 170, kind="CASH_IN")])
    assert history.last_step == 1
    assert [e.row_id for e in history.process_step(169, [row(4, 169)])[0].prior_events] == [1]


def test_strict_order_and_168_step_boundary():
    history = TypedEventHistory()
    history.process_step(1, [row(1)])
    history.process_step(2, [row(2, 2)])
    assert [e.row_id for e in history.process_step(169, [row(3, 169)])[0].prior_events] == [1, 2]
    assert [e.row_id for e in history.process_step(170, [row(4, 170)])[0].prior_events] == [2, 3]
    assert [e.row_id for e in history.process_step(171, [row(5, 171)])[0].prior_events] == [3, 4]
    with pytest.raises(EventRoleError):
        history.process_step(170, [row(6, 170)])


def test_labels_balances_excluded_and_serialization_clean():
    baseline = normalize_paysim_event(row())
    contaminated = normalize_paysim_event(
        row(
            isFraud=1,
            isFlaggedFraud=1,
            oldbalanceOrg=99,
            newbalanceOrig=0,
            oldbalanceDest=5,
            newbalanceDest=8,
        )
    )
    assert baseline == contaminated
    serialized = asdict(contaminated)
    assert not any("fraud" in key.lower() or "balance" in key.lower() for key in serialized)


def test_repeated_execution_is_deterministic():
    def execute():
        history = TypedEventHistory()
        history.process_step(1, [row(2), row(1, kind="PAYMENT", destination="M1")])
        return history.process_step(2, [row(4, 2), row(3, 2)])

    assert execute() == execute()
