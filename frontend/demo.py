"""Local 04M fixtures, worker and browser demonstration."""

import json
import os
import secrets
import socket
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID, uuid4

from sqlalchemy import create_engine, func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))
from backend.scripts.seed_demo import seed

from app.api.v1.schemas import TransactionCreate
from app.auth.permissions import Principal
from app.auth.security import hash_password
from app.core.config import Settings
from app.ledger.posting import wallet_balance_minor
from app.models import Account, JournalEntry, JournalLine, OutboxEvent, Transaction, User
from app.native_intelligence.disposable_guard import validate_test_url, verify_test_connection
from app.native_intelligence.models import (
    NativeInvestigationFeedback,
    NativeProcessedEvent,
    NativeRiskObservation,
    NativeStreamCursor,
)
from app.transactions.service import create_transaction

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent


def main():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 5417))
    verify = "--verify" in sys.argv
    state_backend = os.environ.get("FG_NATIVE_STATE_BACKEND", "legacy")
    if state_backend not in ("legacy", "account"):
        raise ValueError("FG_NATIVE_STATE_BACKEND must be legacy or account")
    schema = "finguard_04m_" + uuid4().hex[:12]
    url = make_url(
        os.environ.get("FG_LOCAL_URL", "postgresql+psycopg://postgres@127.0.0.1/postgres")
    )
    validate_test_url(url.render_as_string(hide_password=False), require_schema=False)
    with create_engine(url).begin() as c:
        verify_test_connection(c)
        if (
            c.scalar(text("select rolsuper from pg_roles where rolname = current_user"))
            is not False
        ):
            raise RuntimeError("disposable demo role must not be superuser")
        c.execute(text("create schema " + schema))
    uri = url.update_query_dict({"options": "-csearch_path=" + schema}).render_as_string(
        hide_password=False
    )
    env = dict(
        os.environ,
        DATABASE_URL=uri,
        APP_ENV="development",
        JWT_SECRET=secrets.token_urlsafe(48),
        OUTBOX_POLL_SECONDS="0.4",
        PYTHONPATH=str(ROOT / "backend"),
    )
    py = sys.executable
    subprocess.run([py, "-m", "alembic", "upgrade", "head"], cwd=ROOT, env=env, check=True)
    if state_backend == "account":
        subprocess.run(
            [py, "-m", "app.native_intelligence.migrate_04n", "--activate"],
            cwd=ROOT / "backend",
            env=env,
            check=True,
        )
    db = create_engine(uri)
    settings = Settings(_env_file=None)
    password = secrets.token_urlsafe(20)
    names = ["customer", "recipient", "analyst", "admin"]
    with Session(db) as s, s.begin():
        assert s.scalar(text("select current_schema()")) == schema
        for n in names:
            s.add(
                User(
                    email=n + "@demo.test",
                    password_hash=hash_password(password, settings),
                    role="customer" if n == "recipient" else n,
                    status="active",
                )
            )
    with Session(db) as s:
        data = seed(s, settings, ("customer@demo.test", "recipient@demo.test"))
        src, dst = [UUID(data["customer_" + k + "_account_id"]) for k in "ab"]
        u = s.scalar(select(User).where(User.email == "customer@demo.test"))
        user = Principal(u.id, u.email, u.role, u.status, uuid4(), datetime.now(UTC))
    for amount in [1200, 1599, 900, 800, 2300, 1450, 1950, 12500, 980, 1100]:
        with Session(db) as s:
            create_transaction(
                s,
                TransactionCreate(
                    source_account_id=src,
                    destination_account_id=dst,
                    currency="INR",
                    amount_minor=amount,
                ),
                str(uuid4()),
                settings,
                user,
            )

    def balances():
        with Session(db) as s:
            return [wallet_balance_minor(s, s.get(Account, k)) for k in [src, dst]]

    before = balances()
    children = []

    def start(cmd, cwd, variables):
        p = subprocess.Popen(
            cmd,
            cwd=cwd,
            env=variables,
            creationflags=getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0),
        )
        children.append(p)
        return p

    def worker():
        return start(
            [
                py,
                "-m",
                "app.native_intelligence.worker",
                "--transport",
                "outbox",
                "--state-backend",
                state_backend,
            ],
            ROOT / "backend",
            env,
        )

    def ready():
        for _ in range(100):
            with Session(db) as s:
                if s.scalar(text("select count(*) from native_risk_observations")) >= 10:
                    return
            time.sleep(0.2)
        raise TimeoutError("No worker progress")

    try:
        w = worker()
        subprocess.run(
            ["node", "build.mjs"], cwd=HERE, env=dict(os.environ, FG_FIXTURE="true"), check=True
        )
        start([py, "-m", "uvicorn", "serve:app", "--port", "5417", "--no-access-log"], HERE, env)
        import urllib.request

        for _ in range(60):
            if children[-1].poll() is not None:
                raise RuntimeError("Server stopped")
            try:
                urllib.request.urlopen("http://127.0.0.1:5417/", timeout=1).close()
                break
            except OSError:
                time.sleep(0.2)
        ready()
        if not verify:
            print(
                "http://127.0.0.1:5417  -  customer@demo.test / analyst@demo.test / "
                "admin@demo.test",
                flush=True,
            )
            print("Temporary fixture password", password, "Recipient", dst, flush=True)
            while all(p.poll() is None for p in children):
                time.sleep(2)
            raise RuntimeError("Child process stopped")
        out = Path(sys.argv[sys.argv.index("--verify") + 1]).resolve()
        out.mkdir(exist_ok=True, parents=True)
        subprocess.run(
            ["node", "browser.mjs", str(out)],
            cwd=HERE,
            env=dict(os.environ, FG_PASSWORD=password, FG_DEST=str(dst)),
            check=True,
        )
        receipt = json.loads((out / "browser.json").read_text())
        tx = UUID(receipt["tx"])
        w.terminate()
        w.wait()
        worker()
        time.sleep(1.8)
        with Session(db) as s:
            assert (
                s.scalar(select(func.count()).select_from(Transaction).where(Transaction.id == tx))
                == 1
            )
            assert (
                s.scalar(
                    select(func.count())
                    .select_from(OutboxEvent)
                    .where(
                        OutboxEvent.aggregate_id == tx,
                        OutboxEvent.event_type == "transaction.posted",
                    )
                )
                == 1
            )
            entry = s.scalars(
                select(JournalEntry).filter_by(transaction_id=tx, status="posted")
            ).one()
            lines = s.scalars(select(JournalLine).filter_by(journal_entry_id=entry.id)).all()
            assert (
                len(lines) == 2
                and sum(line.debit_minor for line in lines)
                == sum(line.credit_minor for line in lines)
                == 24900
            )
            assert balances() == [before[0] - 24900, before[1] + 24900]
            observation = s.scalars(
                select(NativeRiskObservation).filter_by(transaction_id=tx)
            ).one()
            assert observation.heuristic_score == receipt["score"]
            worker_backend = "account_v2" if state_backend == "account" else "legacy_jsonb"
            processed = s.get(NativeProcessedEvent, observation.event_id)
            assert processed is not None and processed.status == "processed"
            if state_backend == "account":
                cursor = s.get(NativeStreamCursor, 1)
                assert cursor.active and cursor.revision >= 11
            assert [
                f.status
                for f in s.scalars(
                    select(NativeInvestigationFeedback)
                    .filter_by(transaction_id=tx)
                    .order_by(NativeInvestigationFeedback.revision)
                )
            ] == ["confirmed_legitimate", "confirmed_fraud", "withdrawn"]
            assert children[-1].poll() is None
            (out / "restart.json").write_text(
                json.dumps(
                    dict(
                        schema=schema,
                        before=before,
                        after=balances(),
                        debit_credit_minor=24900,
                        revision_count=3,
                        worker_restarted=True,
                        worker_backend=worker_backend,
                        observation_event_id=str(observation.event_id),
                        observation_provenance="verified_committed_outbox",
                        account_cursor_active=(state_backend == "account"),
                        fixture=True,
                    ),
                    indent=2,
                )
            )
    finally:
        for p in children:
            if p.poll() is None:
                p.terminate()
        for p in children:
            p.wait()


if __name__ == "__main__":
    main()
