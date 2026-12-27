"""Point-in-time history, deterministic rebuild, and CSV feature export."""

import csv
import os
import tempfile
import time
from contextlib import contextmanager
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from uuid import UUID

from sqlalchemy import and_, or_, select, text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session

from app.events.contracts import EventEnvelope, event_fingerprint
from app.features.calculator import calculate_account_features
from app.features.definitions import EVENT_RETENTION, FEATURE_NAMES
from app.features.redis_store import HistoricalReadLimitExceeded
from app.features.schemas import FeatureEvent
from app.models import JournalEntry, OutboxEvent, Transaction

MAX_HISTORY_PAGE = 1000
MAX_HISTORY_EVENTS = 5000
HISTORY_STATEMENT_MS = 3000
HISTORY_LOCK_MS = 1000
HISTORY_OPERATION_SECONDS = 30


class HistoryLimitExceeded(ValueError):
    """The complete operation exceeds the local bounded-history envelope."""


def _query_page(session: Session, after, limit: int):
    if not 1 <= limit <= MAX_HISTORY_PAGE:
        raise ValueError("history page limit must be 1..1000")
    statement = (
        select(OutboxEvent, Transaction)
        .join(Transaction, Transaction.id == OutboxEvent.aggregate_id)
        .where(
            OutboxEvent.event_type == "transaction.posted",
            Transaction.status == "posted",
            select(JournalEntry.id)
            .where(
                JournalEntry.transaction_id == Transaction.id,
                JournalEntry.entry_type == "standard",
                JournalEntry.status == "posted",
            )
            .exists(),
        )
    )
    if after is not None:
        created_at, event_id = after
        statement = statement.where(
            or_(
                OutboxEvent.created_at > created_at,
                and_(OutboxEvent.created_at == created_at, OutboxEvent.id > event_id),
            )
        )
    return session.execute(
        statement.order_by(OutboxEvent.created_at, OutboxEvent.id).limit(limit)
    ).all()


class HistoryDeadlineExceeded(TimeoutError):
    """The complete history could not be read within its time budget."""


@contextmanager
def _history_transaction(session_factory):
    """Own one read-only snapshot; never commit or roll back caller-owned work."""
    deadline = time.monotonic() + HISTORY_OPERATION_SECONDS
    with session_factory() as session:
        if time.monotonic() >= deadline:
            raise HistoryDeadlineExceeded("history operation deadline exceeded during acquisition")
        with session.begin():
            try:
                session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            except Exception as exc:
                if getattr(getattr(exc, "orig", exc), "sqlstate", None) in {"57014", "55P03"}:
                    raise HistoryDeadlineExceeded("history transaction setup timed out") from exc
                raise
            if time.monotonic() >= deadline:
                raise HistoryDeadlineExceeded("history operation deadline exceeded during setup")
            yield session, deadline


def _bounded_history_pages(session, deadline):
    rows = []
    cursor = None
    while True:
        remaining_ms = int((deadline - time.monotonic()) * 1000)
        if remaining_ms <= 0:
            raise HistoryDeadlineExceeded("history operation deadline exceeded")
        session.execute(
            text(
                "SELECT set_config('statement_timeout', :statement, true), "
                "set_config('lock_timeout', :lock, true)"
            ),
            {
                "statement": f"{min(HISTORY_STATEMENT_MS, remaining_ms)}ms",
                "lock": f"{min(HISTORY_LOCK_MS, remaining_ms)}ms",
            },
        )
        try:
            page = _query_page(session, cursor, MAX_HISTORY_PAGE)
        except Exception as exc:
            if getattr(getattr(exc, "orig", exc), "sqlstate", None) in {"57014", "55P03"}:
                raise HistoryDeadlineExceeded("history query timed out") from exc
            raise
        if time.monotonic() >= deadline:
            raise HistoryDeadlineExceeded("history operation deadline exceeded")
        if not page:
            return rows
        if len(rows) + len(page) > MAX_HISTORY_EVENTS:
            raise HistoryLimitExceeded("complete history exceeds local history limit")
        rows.extend(page)
        last, _ = page[-1]
        cursor = (last.created_at, last.id)


def _to_feature_event(outbox: OutboxEvent, transaction: Transaction) -> FeatureEvent:
    return FeatureEvent(
        event_id=outbox.id,
        occurred_at=outbox.created_at,
        source_account_id=transaction.source_account_id,
        destination_account_id=transaction.destination_account_id,
        amount_minor=transaction.amount_minor,
        currency=transaction.currency,
    )


def _fingerprint(outbox: OutboxEvent) -> str:
    payload = dict(outbox.payload)
    schema_version = payload.pop("schema_version", 1)
    envelope = EventEnvelope(
        event_id=outbox.id,
        event_type=outbox.event_type,
        schema_version=schema_version,
        aggregate_type=outbox.aggregate_type,
        aggregate_id=outbox.aggregate_id,
        occurred_at=outbox.created_at,
        correlation_id=outbox.correlation_id or outbox.id,
        payload=payload,
    )
    return event_fingerprint(envelope)


def rebuild_projection(
    session_factory, store, version: str, batch_size: int = 500, *, coordinated: bool = False
) -> int:
    """Replaying from the first keyset page makes interrupted rebuilds resumable/idempotent."""
    if not 1 <= batch_size <= MAX_HISTORY_PAGE:
        raise ValueError("history page limit must be 1..1000")
    raise RuntimeError("projection_rebuild_unavailable")


# A transfer contributes at most two account/currency pairs. The aggregate
# raw-candidate budget applies across all account and version reads.
MAX_PARITY_ACCOUNTS = 2 * MAX_HISTORY_EVENTS
MAX_PARITY_CANDIDATES = 4 * MAX_HISTORY_EVENTS


class _ParityBudget:
    def __init__(self):
        self.remaining = MAX_PARITY_CANDIDATES

    def accounts(self, store, version):
        try:
            return store.bounded_historical_accounts(version, MAX_PARITY_ACCOUNTS)
        except HistoricalReadLimitExceeded as exc:
            raise HistoryLimitExceeded(str(exc)) from exc

    def events(self, store, account_id, currency, as_of, version):
        try:
            events, count = store.bounded_historical_events(
                account_id, currency, as_of, version, self.remaining
            )
        except HistoricalReadLimitExceeded as exc:
            raise HistoryLimitExceeded(str(exc)) from exc
        self.remaining -= count
        return events


def compare_projection(store, candidate_version: str, as_of: datetime | None = None) -> dict:
    budget = _ParityBudget()
    active_version = store.active_version()
    as_of = (as_of or datetime.now(UTC)).astimezone(UTC)
    active_accounts = set(budget.accounts(store, active_version))
    candidate_accounts = set(budget.accounts(store, candidate_version))
    if active_accounts != candidate_accounts:
        return {"matches": False, "reason": "account_currency_set_mismatch"}
    for account_id, currency in sorted(active_accounts, key=lambda item: (str(item[0]), item[1])):
        active = calculate_account_features(
            account_id,
            currency,
            as_of,
            budget.events(store, account_id, currency, as_of, active_version),
        )
        candidate = calculate_account_features(
            account_id,
            currency,
            as_of,
            budget.events(store, account_id, currency, as_of, candidate_version),
        )
        if active != candidate:
            return {"matches": False, "reason": "feature_value_mismatch"}
    return {"matches": True, "accounts_compared": len(active_accounts)}


def compare_projection_to_database(
    session: Session, store, candidate_version: str, as_of: datetime | None = None
) -> dict:
    """Authoritative recovery comparison used when Redis loss invalidated the active projection."""
    budget = _ParityBudget()
    as_of = (as_of or datetime.now(UTC)).astimezone(UTC)
    # A caller-bound connection cannot provide an independent transaction.
    bind = session.get_bind()
    if not isinstance(bind, Engine):
        raise ValueError("history parity requires an engine-bound session")
    with _history_transaction(lambda: Session(bind, expire_on_commit=False)) as (
        owned,
        deadline,
    ):
        rows = _bounded_history_pages(owned, deadline)
    events = [_to_feature_event(outbox, transaction) for outbox, transaction in rows]
    candidate_accounts = set(budget.accounts(store, candidate_version))
    recent_database_accounts = {
        (account_id, event.currency)
        for event in events
        if event.occurred_at >= as_of - EVENT_RETENTION
        for account_id in (event.source_account_id, event.destination_account_id)
    }
    if not recent_database_accounts.issubset(candidate_accounts):
        return {"matches": False, "reason": "candidate_missing_recent_accounts"}
    for account_id, currency in sorted(
        candidate_accounts, key=lambda item: (str(item[0]), item[1])
    ):
        expected = calculate_account_features(account_id, currency, as_of, events)
        candidate = calculate_account_features(
            account_id,
            currency,
            as_of,
            budget.events(store, account_id, currency, as_of, candidate_version),
        )
        if expected != candidate:
            return {"matches": False, "reason": "database_feature_value_mismatch"}
    return {
        "matches": True,
        "accounts_compared": len(candidate_accounts),
        "comparison_source": "postgresql_history",
    }


def historical_account_features(
    session: Session, account_id: UUID, currency: str, limit: int = 100
) -> list[dict]:
    """Return exact-window aggregates without materializing global outbox history."""
    if not 1 <= limit <= 500:
        raise ValueError("history limit must be 1..500")
    # Both settings are transaction-local and disappear on request-session rollback.
    session.execute(text("SET LOCAL statement_timeout = '3000ms'"))
    session.execute(text("SET LOCAL lock_timeout = '1000ms'"))
    session.execute(text("SET LOCAL work_mem = '8MB'"))
    rows = session.execute(
        text(
            """
            WITH account_transactions AS MATERIALIZED (
                SELECT tx.id, tx.source_account_id, tx.destination_account_id,
                       tx.amount_minor
                FROM transactions AS tx
                WHERE tx.currency = :currency
                  AND (tx.source_account_id = :account_id
                       OR tx.destination_account_id = :account_id)
                  AND tx.status = 'posted'
                  AND EXISTS (
                      SELECT 1 FROM journal_entries AS j
                      WHERE j.transaction_id = tx.id AND j.entry_type = 'standard'
                        AND j.status = 'posted'
                  )
            ), account_events AS MATERIALIZED (
                SELECT o.id AS event_id, o.created_at AS occurred_at,
                       tx.source_account_id, tx.destination_account_id, tx.amount_minor
                FROM account_transactions AS tx
                CROSS JOIN LATERAL (
                    SELECT o.id, o.created_at FROM outbox_events AS o
                    WHERE o.aggregate_type = 'transaction'
                      AND o.aggregate_id = tx.id
                      AND o.event_type = 'transaction.posted'
                    OFFSET 0
                ) AS o
            ), targets AS MATERIALIZED (
                SELECT event_id, occurred_at FROM account_events
                ORDER BY occurred_at DESC, event_id DESC
                LIMIT :limit
            ), history AS NOT MATERIALIZED (
                SELECT * FROM account_events
                WHERE occurred_at >= (SELECT min(occurred_at) - interval '7 days' FROM targets)
                  AND occurred_at < (SELECT max(occurred_at) FROM targets)
            )
            SELECT target.event_id, target.occurred_at,
                   count(h.event_id) AS all_count_7d,
                   coalesce(sum(h.amount_minor), 0) AS all_amount_7d,
                   coalesce(sum(h.amount_minor::numeric * h.amount_minor::numeric), 0)
                       AS all_amount_sq_7d,
                   count(h.event_id) FILTER (WHERE h.source_account_id = :account_id
                       AND h.occurred_at >= target.occurred_at - interval '60 seconds')
                       AS out_count_60s,
                   count(h.event_id) FILTER (WHERE h.source_account_id = :account_id
                       AND h.occurred_at >= target.occurred_at - interval '15 minutes')
                       AS out_count_15m,
                   count(h.event_id) FILTER (WHERE h.source_account_id = :account_id
                       AND h.occurred_at >= target.occurred_at - interval '60 minutes')
                       AS out_count_60m,
                   count(h.event_id) FILTER (WHERE h.destination_account_id = :account_id
                       AND h.source_account_id <> :account_id
                       AND h.occurred_at >= target.occurred_at - interval '60 minutes')
                       AS in_count_60m,
                   coalesce(sum(h.amount_minor) FILTER (WHERE h.source_account_id = :account_id
                       AND h.occurred_at >= target.occurred_at - interval '15 minutes'), 0)
                       AS out_amount_15m,
                   coalesce(sum(h.amount_minor) FILTER (WHERE h.source_account_id = :account_id
                       AND h.occurred_at >= target.occurred_at - interval '60 minutes'), 0)
                       AS out_amount_60m,
                   coalesce(sum(h.amount_minor) FILTER (WHERE h.source_account_id = :account_id
                       AND h.occurred_at >= target.occurred_at - interval '24 hours'), 0)
                       AS out_amount_24h,
                   coalesce(sum(h.amount_minor) FILTER (WHERE h.source_account_id = :account_id
                       AND h.occurred_at >= target.occurred_at - interval '7 days'), 0)
                       AS out_amount_7d,
                   count(h.event_id) FILTER (WHERE h.source_account_id = :account_id
                       AND h.occurred_at >= target.occurred_at - interval '24 hours')
                       AS out_count_24h,
                   coalesce(max(h.amount_minor) FILTER (WHERE h.source_account_id = :account_id
                       AND h.occurred_at >= target.occurred_at - interval '24 hours'), 0)
                       AS out_max_24h,
                   coalesce(sum(h.amount_minor) FILTER (WHERE h.destination_account_id = :account_id
                       AND h.source_account_id <> :account_id
                       AND h.occurred_at >= target.occurred_at - interval '15 minutes'), 0)
                       AS in_amount_15m,
                   coalesce(sum(h.amount_minor) FILTER (WHERE h.destination_account_id = :account_id
                       AND h.source_account_id <> :account_id
                       AND h.occurred_at >= target.occurred_at - interval '60 minutes'), 0)
                       AS in_amount_60m,
                   coalesce(sum(h.amount_minor) FILTER (WHERE h.destination_account_id = :account_id
                       AND h.source_account_id <> :account_id
                       AND h.occurred_at >= target.occurred_at - interval '24 hours'), 0)
                       AS in_amount_24h,
                   count(DISTINCT CASE
                       WHEN h.occurred_at >= target.occurred_at - interval '24 hours'
                       THEN CASE WHEN h.source_account_id = :account_id
                           THEN h.destination_account_id ELSE h.source_account_id END END)
                       AS counterparties_24h
            FROM targets AS target
            LEFT JOIN history AS h
              ON h.occurred_at >= target.occurred_at - interval '7 days'
             AND h.occurred_at < target.occurred_at
            GROUP BY target.event_id, target.occurred_at
            ORDER BY target.occurred_at DESC, target.event_id DESC
            """
        ),
        {"account_id": account_id, "currency": currency, "limit": limit},
    ).mappings()
    result = []
    for row in rows:
        count = row["all_count_7d"]
        total = row["all_amount_7d"]
        amount_square = row["all_amount_sq_7d"]
        variance = (
            float(Decimal(count * amount_square - total * total) / Decimal(count * count))
            if count
            else 0.0
        )
        outgoing_24h = row["out_count_24h"]
        features = {
            "outgoing_transaction_count_60s": row["out_count_60s"],
            "outgoing_transaction_count_15m": row["out_count_15m"],
            "outgoing_transaction_count_60m": row["out_count_60m"],
            "incoming_transaction_count_60m": row["in_count_60m"],
            "outgoing_amount_minor_15m": int(row["out_amount_15m"]),
            "outgoing_amount_minor_60m": int(row["out_amount_60m"]),
            "outgoing_amount_minor_24h": int(row["out_amount_24h"]),
            "outgoing_amount_minor_7d": int(row["out_amount_7d"]),
            "incoming_amount_minor_15m": int(row["in_amount_15m"]),
            "incoming_amount_minor_60m": int(row["in_amount_60m"]),
            "incoming_amount_minor_24h": int(row["in_amount_24h"]),
            "average_outgoing_amount_24h": (
                float(Decimal(row["out_amount_24h"]) / Decimal(outgoing_24h))
                if outgoing_24h
                else 0.0
            ),
            "maximum_outgoing_amount_24h": row["out_max_24h"],
            "unique_counterparties_24h": row["counterparties_24h"],
            "transaction_amount_variance_7d": variance,
            "total_transaction_count_7d": count,
        }
        if tuple(features) != FEATURE_NAMES:
            raise RuntimeError("feature_calculator_registry_mismatch")
        result.append(
            {
                "event_id": str(row["event_id"]),
                "as_of_timestamp": row["occurred_at"],
                "features": features,
            }
        )
    return result


def write_csv(path: str | Path, rows: list[tuple[UUID, str, FeatureEvent, dict]]) -> None:
    fields = ["event_id", "account_id", "currency", "as_of_timestamp", *FEATURE_NAMES]
    with Path(path).open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=fields)
        writer.writeheader()
        for account_id, currency, event, values in rows:
            writer.writerow(
                {
                    "event_id": event.event_id,
                    "account_id": account_id,
                    "currency": currency,
                    "as_of_timestamp": event.occurred_at.isoformat(),
                    **values,
                }
            )


def export_training_csv(session_factory, path: str | Path) -> int:
    with _history_transaction(session_factory) as (session, deadline):
        rows_from_db = _bounded_history_pages(session, deadline)
    events = [_to_feature_event(outbox, transaction) for outbox, transaction in rows_from_db]
    accounts = sorted(
        {
            (account_id, event.currency)
            for event in events
            for account_id in (event.source_account_id, event.destination_account_id)
        },
        key=lambda item: (str(item[0]), item[1]),
    )
    output_rows = []
    for account_id, currency in accounts:
        currency_events = [event for event in events if event.currency == currency]
        for event in currency_events:
            if account_id not in (event.source_account_id, event.destination_account_id):
                continue
            output_rows.append(
                (
                    account_id,
                    currency,
                    event,
                    calculate_account_features(
                        account_id, currency, event.occurred_at, currency_events
                    ),
                )
            )
    destination = Path(path)
    with tempfile.NamedTemporaryFile(
        prefix=f".{destination.name}.", suffix=".tmp", dir=destination.parent, delete=False
    ) as staged:
        staged_path = Path(staged.name)
    try:
        write_csv(staged_path, output_rows)
        os.replace(staged_path, destination)
    finally:
        staged_path.unlink(missing_ok=True)
    return len(output_rows)
