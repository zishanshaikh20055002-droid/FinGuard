"""Separate-process outbox worker demonstration in the dedicated test schema."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID, uuid4

from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from app.api.v1.schemas import TransactionCreate
from app.auth.permissions import Principal
from app.core.config import Settings
from app.ledger.posting import post_transfer, wallet_balance_minor
from app.models import Account, OutboxEvent, Transaction, User
from app.native_intelligence.disposable_guard import validate_test_url, verify_test_connection
from app.native_intelligence.models import NativeProcessedEvent, NativeRiskObservation
from app.transactions.service import create_transaction


def run(output: Path) -> dict:
    url = os.getenv("FINGUARD_04L_TEST_DATABASE_URL")
    if not url:
        raise RuntimeError("FINGUARD_04L_TEST_DATABASE_URL is required")
    schema = validate_test_url(url, require_schema=True)
    db = create_engine(url, hide_parameters=True, connect_args={"connect_timeout": 3})
    with db.connect() as connection:
        verify_test_connection(connection, schema=schema)
    output.mkdir(parents=True, exist_ok=True)
    customer_id, system_id, source_id, destination_id = uuid4(), uuid4(), uuid4(), uuid4()
    with Session(db) as session, session.begin():
        verify_test_connection(session.connection(), schema=schema)
        session.add(
            User(
                id=customer_id,
                email=f"native-live-demo-{customer_id}@example.test",
                password_hash="fixture",
                role="customer",
                status="active",
            )
        )
        session.flush()
        for account_id, kind, owner in (
            (system_id, "asset", None),
            (source_id, "liability", customer_id),
            (destination_id, "liability", customer_id),
        ):
            session.add(
                Account(
                    id=account_id,
                    reference=f"NATIVE-LIVE-{account_id}",
                    currency="INR",
                    account_type=kind,
                    status="open",
                    owner_user_id=owner,
                )
            )
        session.flush()
        funding = Transaction(
            id=uuid4(),
            source_account_id=system_id,
            destination_account_id=source_id,
            amount_minor=10_000,
            currency="INR",
            status="posted",
        )
        session.add(funding)
        session.flush()
        post_transfer(
            session,
            transaction_id=funding.id,
            source_id=system_id,
            destination_id=source_id,
            amount_minor=10_000,
            currency="INR",
        )
    with Session(db) as session:
        balance_before = wallet_balance_minor(session, session.get(Account, source_id))
    environment = os.environ.copy()
    environment["DATABASE_URL"] = url
    log = output / "outbox-worker.log"
    worker_start = time.perf_counter()
    with log.open("wb") as stream:
        process = subprocess.Popen(
            [sys.executable, "-m", "app.native_intelligence.worker", "--transport", "outbox"],
            cwd=Path(__file__).resolve().parents[2],
            env=environment,
            stdout=stream,
            stderr=subprocess.STDOUT,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        try:
            principal = Principal(
                customer_id,
                "fixture@example.test",
                "customer",
                "active",
                uuid4(),
                datetime.now(UTC),
            )
            request = TransactionCreate(
                source_account_id=source_id,
                destination_account_id=destination_id,
                amount_minor=125,
                currency="INR",
            )
            with Session(db, expire_on_commit=False) as session:
                result = create_transaction(
                    session, request, str(uuid4()), Settings(_env_file=None), principal
                )
            transaction_id = UUID(result.response.body["transaction_id"])
            with Session(db) as session:
                outbox = session.scalar(
                    select(OutboxEvent).where(
                        OutboxEvent.aggregate_id == transaction_id,
                        OutboxEvent.event_type == "transaction.posted",
                    )
                )
                event_id = outbox.id
            observation = None
            receipt = None
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    raise RuntimeError("outbox worker exited before observation")
                with Session(db) as session:
                    receipt = session.get(NativeProcessedEvent, event_id)
                    observation = session.scalar(
                        select(NativeRiskObservation).where(
                            NativeRiskObservation.event_id == event_id,
                            NativeRiskObservation.revision == 1,
                        )
                    )
                if observation is not None:
                    break
                time.sleep(0.05)
            if observation is None:
                raise TimeoutError("outbox worker did not persist observation")
            with Session(db) as session:
                balance_after = wallet_balance_minor(session, session.get(Account, source_id))
            report = {
                "transport": "committed_outbox_polling",
                "separate_worker_process": True,
                "kafka_delivery_verified": False,
                "worker_pid": process.pid,
                "transaction_id": str(transaction_id),
                "event_id": str(event_id),
                "transaction_status": result.response.body["status"],
                "source_balance_before_minor": balance_before,
                "source_balance_after_minor": balance_after,
                "expected_transfer_minor": 125,
                "receipt_status": receipt.status,
                "observation_revision": observation.revision,
                "observation_completeness": observation.completeness,
                "outbox_to_observation_ms": (
                    observation.processed_at - outbox.created_at
                ).total_seconds()
                * 1000,
                "elapsed_seconds": time.perf_counter() - worker_start,
            }
            (output / "live-demo.json").write_text(
                json.dumps(report, indent=2) + "\n", encoding="utf-8"
            )
            return report
        finally:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
            db.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(run(args.output), indent=2))
