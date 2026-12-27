"""Real current-head HTTP policy checks. Only the projection store is in memory."""

import json
import os
import time
from pathlib import Path
from uuid import UUID, uuid4

import jwt
import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session
from test_auth_security import (
    PASSWORD,
    hash_password,
    headers,
    login,
    user_with_role,
)
from test_auth_security import (
    security_client as security_client,
)
from test_native_intelligence_04l import factory, seed_wallets, transfer

from app.features import routes
from app.features.fake_store import FakeFeatureStore
from app.main import app
from app.models import User
from app.native_intelligence.models import NativeRiskObservation
from app.native_intelligence.worker_v2 import process_message

pytestmark = pytest.mark.integration
ROOT = (
    Path(__file__).resolve().parents[3]
    / "artifacts/fraud-improvement/experiment-010B/security-financial-integrity-010B-04T"
)


def test_roles(security_client, pg_engine, monkeypatch):
    c, s = security_client
    store = FakeFeatureStore()
    monkeypatch.setattr(routes, "feature_store", lambda _: store)
    monkeypatch.setattr(routes, "_background_rebuild", lambda *_: None)
    a, b, owner, _ = seed_wallets(pg_engine)
    tx, raw = transfer(pg_engine, a, b, owner)
    assert process_message(factory(pg_engine), raw) == "processed"
    with Session(pg_engine) as db, db.begin():
        o = db.scalar(
            select(NativeRiskObservation).where(NativeRiskObservation.transaction_id == tx)
        )
        oid, eid = o.id, o.event_id
        user = db.get(User, owner.id)
        user.password_hash = hash_password(PASSWORD, s)
        email = user.email
    roles = {"anonymous": {}, "A": login(c, email)}
    cookies = {"A": c.cookies.get("fg_refresh")}
    for role in ["B", "analyst", "admin", "disabled", "revoked"]:
        mail, uid = user_with_role(pg_engine, role if role in ("analyst", "admin") else "customer")
        roles[role] = login(c, mail)
        cookies[role] = c.cookies.get("fg_refresh")
        if role == "disabled":
            with Session(pg_engine) as db, db.begin():
                db.get(User, uid).status = "disabled"
            assert (
                c.post(
                    "/api/v1/auth/refresh", headers={"X-CSRF-Token": roles[role]["csrf_token"]}
                ).status_code
                == 401
            )
        if role == "revoked":
            assert c.post(
                "/api/v1/auth/logout",
                headers={**headers(roles[role]), "X-CSRF-Token": roles[role]["csrf_token"]},
            ).is_success
    claims = jwt.decode(
        roles["A"]["access_token"],
        s.jwt_secret,
        algorithms=["HS256"],
        audience=s.jwt_audience,
        issuer=s.jwt_issuer,
    )

    def signed(data, alg="HS256"):
        return {"access_token": jwt.encode(data, s.jwt_secret, algorithm=alg)}

    roles["expired"] = signed({**claims, "exp": 1})
    for bad in [signed({k: v for k, v in claims.items() if k != key}) for key in claims] + [
        signed(claims, "HS384"),
        signed({**claims, "iat": int(time.time()) + 600}),
        signed({**claims, "sid": "bad"}),
        signed({**claims, "sid": 12}),
        signed({**claims, "iat": "1000"}),
        {"access_token": "not-a-token"},
    ]:
        assert c.get("/api/v1/auth/me", headers=headers(bad)).status_code == 401
    base = "/api/v1/native-intelligence/investigations"
    create = {"transaction_id": str(tx), "observation_id": str(oid)}
    r = c.post(base, headers=headers(roles["analyst"]), json=create)
    assert r.status_code == 201
    iid = r.json()["id"]
    url = f"{base}/{iid}/feedback"
    for path in [
        "/accounts?limit=26",
        "/transactions?limit=101",
        "/transactions?offset=" + str(2**65),
    ]:
        assert c.get("/api/v1" + path, headers=headers(roles["A"])).status_code == 422
    for path in [
        f"/features/accounts/{a}/history?limit=501",
        "/native-intelligence/investigations?limit=101",
        "/native-intelligence/observations?limit=101",
    ]:
        assert c.get("/api/v1" + path, headers=headers(roles["analyst"])).status_code == 422
    for role in ("A", "B"):
        for key in (tx, uuid4()):
            res = c.get(
                f"/api/v1/native-intelligence/observations?limit=1&transaction_id={key}",
                headers=headers(roles[role]),
            )
            assert res.status_code == 403 and set(res.json()) == {"error"}
    assert (
        c.post(
            "/api/v1/auth/register",
            json=dict(email="fixture@example.test", password=PASSWORD, role="admin"),
        ).status_code
        == 422
    )
    for field in [
        "actor_id",
        "role",
        "available_at",
        "revision",
        "investigation_id",
        "observation_id",
        "model_id",
        "completeness",
        "trusted",
    ]:
        assert (
            c.post(
                url,
                json={"status": "confirmed_legitimate", field: "fixture"},
                headers=headers(roles["analyst"]),
            ).status_code
            == 422
        )
    ops = json.loads((ROOT / "route-authorization-matrix.json").read_text())
    assert len(ops) == 36 and {(x["path"], x["method"]) for x in ops} == {
        (p, m.upper()) for p, methods in app.openapi()["paths"].items() for m in methods
    }
    ids = dict(
        user_id=user_with_role(pg_engine, "customer")[1],
        account_id=a,
        transaction_id=tx,
        observation_id=oid,
        investigation_id=iid,
        event_id=eid,
        version="fixture",
    )
    rows = []
    for x in sorted(ops, key=lambda x: x["path"].endswith("/logout")):
        p, m, policy = x["path"], x["method"], x["expected_policy"]
        for role, auth in roles.items():
            c.cookies.clear()
            h = headers(auth) if auth else {}
            h["Idempotency-Key"] = str(uuid4())
            body = None
            expected = 200
            if p.endswith("/register"):
                body = dict(email=f"{uuid4()}@example.test", password=PASSWORD)
                expected = 201
            elif p.endswith("/login"):
                body = dict(email=email, password=PASSWORD)
            elif p.endswith("/refresh"):
                h["X-CSRF-Token"] = "fixture"
                if role in cookies:
                    h.update(
                        {
                            "Cookie": "fg_refresh=" + cookies[role],
                            "X-CSRF-Token": auth["csrf_token"],
                        }
                    )
                elif role == "expired":
                    # Expired access alone does not revoke an independent refresh session.
                    fresh = login(c, email)
                    h["X-CSRF-Token"] = fresh["csrf_token"]
                if role in ("anonymous", "disabled", "revoked"):
                    expected = 401
            elif p.endswith("/logout") and role in ("A", "B", "admin", "analyst"):
                fresh = login(c, auth["user"]["email"])
                h["X-CSRF-Token"] = fresh["csrf_token"]
                h.update(headers(fresh))
            elif m == "PATCH":
                body = {"status": "active"}
            elif m == "POST":
                expected = 201
                if p.endswith("/accounts"):
                    body = {"currency": "USD"}
                if p.endswith("/transactions"):
                    body = dict(
                        source_account_id=str(a),
                        destination_account_id=str(b),
                        amount_minor=11,
                        currency="INR",
                    )
                if p == base:
                    body = create
                    expected = 409
                if p.endswith("/feedback"):
                    body = {
                        "status": "confirmed_fraud" if role == "analyst" else "confirmed_legitimate"
                    }
                if p.endswith("/replay"):
                    body = dict(reason="local fixture", idempotency_key=str(uuid4()))
                    expected = 202
                if "/rebuild/" in p:
                    expected = 202
                if p.endswith("/activate"):
                    expected = 409
            if not policy.startswith("public"):
                if role in ["anonymous", "disabled", "expired", "revoked"]:
                    expected = 401
                elif (
                    policy == "admin"
                    and role != "admin"
                    or policy == "analyst_or_admin"
                    and role not in ["analyst", "admin"]
                ):
                    expected = 403
                elif policy in ("customer", "customer_source_owner") and role in [
                    "admin",
                    "analyst",
                ]:
                    expected = 403
                elif role == "B" and (
                    policy in ("customer_source_owner", "customer_owner_or_investigator")
                    or "{transaction_id}" in p
                ):
                    expected = 404

            def writes():
                from sqlalchemy import text

                with pg_engine.connect() as conn:
                    return conn.execute(
                        text(
                            "select (select count(*) from transactions),"
                            "(select count(*) from accounts),"
                            "(select count(*) from native_investigations)"
                        )
                    ).one()

            protected = m != "GET" and expected in (401, 403, 404)
            before = writes() if protected else None
            start = time.perf_counter()
            response = c.request(m, p.format(**ids), headers=h, json=body)
            if protected:
                assert writes() == before
            leaked = (
                any(str(k) in response.text for k in [a, tx, iid, oid, eid])
                if expected in [401, 403, 404]
                else False
            )
            rows.append(
                dict(
                    operation=p,
                    method=m,
                    role=role,
                    expected=expected,
                    actual=response.status_code,
                    disclosed_id=leaked,
                    denied_write_counts_unchanged=True if protected else None,
                    ms=round((time.perf_counter() - start) * 1000, 2),
                )
            )
            assert response.headers["cache-control"] == "no-store"
            if expected != response.status_code or leaked:
                print("CASE", p, m, role, expected, response.status_code)
    if os.getenv("FG_MATRIX_OUT"):
        Path(os.environ["FG_MATRIX_OUT"]).write_text(json.dumps(rows, indent=2))
    assert all(x["expected"] == x["actual"] and not x["disclosed_id"] for x in rows)
    assert [
        x["status"]
        for x in c.get(f"{base}/{iid}", headers=headers(roles["admin"])).json()["feedback"]
    ] == ["confirmed_fraud", "confirmed_legitimate"]
    admin = headers(roles["admin"])
    assert c.post("/api/v1/features/projections/fixture/activate", headers=admin).status_code == 409

    def outcome(status):
        return c.post(url, headers=admin, json={"status": status}).status_code

    assert outcome("withdrawn") == 201
    assert outcome("withdrawn") == 409
    assert c.patch(f"{base}/{iid}", headers=admin, json={"status": "closed"}).is_success
    assert outcome("confirmed_fraud") == 409
    assert c.patch(f"{base}/{iid}", headers=admin, json={"status": "active"}).is_success
    from concurrent.futures import ThreadPoolExecutor

    with ThreadPoolExecutor(2) as executor:
        assert list(executor.map(outcome, ["confirmed_fraud", "confirmed_legitimate"])) == [
            201,
            201,
        ]
    history = c.get(f"{base}/{iid}", headers=admin).json()["feedback"]
    page = c.get(f"{base}/{iid}?feedback_limit=2", headers=admin).json()
    assert page["feedback"] == history[-2:] and page["older_feedback_before"] == 4
    assert c.get(f"{base}/{iid}?before_revision=4", headers=admin).json()["feedback"] == history[:3]
    assert c.get(f"{base}/{iid}?feedback_limit=101", headers=admin).status_code == 422
    assert [v["revision"] for v in history] == [1, 2, 3, 4, 5]
    assert [v["status"] for v in history[:3]] == [
        "confirmed_fraud",
        "confirmed_legitimate",
        "withdrawn",
    ]
    assert {v["status"] for v in history[3:]} == {"confirmed_fraud", "confirmed_legitimate"}
    assert all(v["recorded_by"] == roles["admin"]["user"]["user_id"] for v in history[1:])
    other, _ = transfer(pg_engine, a, b, owner)
    assert (
        c.post(base, headers=admin, json={**create, "transaction_id": str(other)}).status_code
        == 404
    )
    second = c.post(base, headers=admin, json={"transaction_id": str(other)}).json()["id"]
    assert (
        c.post(f"{base}/{second}/feedback", headers=admin, json={"status": "withdrawn"}).status_code
        == 409
    )
    assert c.get(f"{base}/{second}", headers=admin).json()["feedback"] == []
    from datetime import UTC, datetime, timedelta

    from app.models import AuthSession

    c.cookies.clear()
    fresh = login(c, email)
    sid = UUID(
        jwt.decode(
            fresh["access_token"],
            s.jwt_secret,
            algorithms=["HS256"],
            audience=s.jwt_audience,
            issuer=s.jwt_issuer,
        )["sid"]
    )
    with Session(pg_engine) as db, db.begin():
        sess = db.get(AuthSession, sid)
        sess.created_at = datetime.now(UTC) - timedelta(days=2)
        sess.expires_at = datetime.now(UTC) - timedelta(days=1)
    assert c.get("/api/v1/auth/me", headers=headers(fresh)).status_code == 401
    assert (
        c.post("/api/v1/auth/refresh", headers={"X-CSRF-Token": fresh["csrf_token"]}).status_code
        == 401
    )


def test_recovery_visibility(security_client, pg_engine):
    from app.native_intelligence.models import NativeReconciliationRequest
    from app.native_intelligence.reconciliation_04s_r2 import run_once
    from app.native_intelligence.worker_v2 import process_message as ingest

    c, _ = security_client
    a, b, principal, _ = seed_wallets(pg_engine)
    mail, _ = user_with_role(pg_engine, "analyst")
    h = headers(login(c, mail))
    customer = headers(login(c, user_with_role(pg_engine, "customer")[0]))
    f = factory(pg_engine)
    base = "/api/v1/native-intelligence"

    def health():
        r = c.get(base + "/health", headers=h)
        assert r.status_code == 200 and r.json()["completeness"].startswith("provisional")
        return r.json()

    def late():
        tx, early = transfer(pg_engine, a, b, principal, 23)
        _, later = transfer(pg_engine, a, b, principal, 27)
        assert ingest(f, later) == "processed"
        assert ingest(f, early) == "quarantined_late"
        assert ingest(f, early) == "duplicate"
        assert health()["replay_required"] and health()["recovery_status"] == "pending"
        return tx

    tx = late()
    query = base + "/observations?transaction_id=" + str(tx)
    assert c.get(query, headers=h).json()["items"] == []
    from app.native_intelligence.replay import rebuild

    with pytest.raises(ValueError, match="1000"):
        rebuild(f, max_events=1001)
    with pytest.raises(RuntimeError, match="unfenced"):
        rebuild(f)
    assert run_once(f)["status"] == "completed"
    assert health()["recovery_status"] == "completed" and not health()["replay_required"]
    first = c.get(query, headers=h).json()["items"][0]
    assert first["retrospective"] and first["revision"] == 1
    for suffix in ("", "/descriptive"):
        path = base + "/observations/" + first["id"] + suffix
        assert c.get(path, headers=h).status_code == 200
        assert c.get(path, headers=customer).status_code == 403
    late()
    with f() as db, db.begin():
        db.get(NativeReconciliationRequest, 1).trigger_event_ids = ["invalid"]
    assert run_once(f)["status"] == "idle"
    with pytest.raises(RuntimeError, match="unfenced"):
        rebuild(f)
    assert health()["recovery_status"] == "operator_required" and health()["replay_required"]
    assert run_once(f)["status"] == "idle"


def test_auth_bounds(security_client, pg_engine):
    from datetime import UTC, datetime, timedelta
    from hashlib import sha256

    from sqlalchemy import update

    from app.models import AuthAuditEvent

    c, _ = security_client
    email, _ = user_with_role(pg_engine, "customer")
    for _ in range(10):
        r = c.post("/api/v1/auth/login", json=dict(email=email, password="fixture_wrong"))
        assert r.status_code == 401
    assert (
        c.post("/api/v1/auth/login", json=dict(email=email, password=PASSWORD)).status_code == 429
    )
    with pg_engine.begin() as conn:
        conn.execute(
            update(AuthAuditEvent)
            .where(AuthAuditEvent.subject_hash == sha256(email.encode()).hexdigest())
            .values(created_at=datetime.now(UTC) - timedelta(minutes=16))
        )
    login(c, email)


def test_event_input(security_client, pg_engine):
    from datetime import UTC, datetime

    from app.events.contracts import EventEnvelope
    from app.models import JournalEntry, Transaction
    from app.native_intelligence.contracts import NativeEvent

    a, b, principal, _ = seed_wallets(pg_engine)
    tx, raw = transfer(pg_engine, a, b, principal, 46)
    with Session(pg_engine) as db:
        transaction = db.get(Transaction, tx)
        journal = db.scalar(select(JournalEntry).where(JournalEntry.transaction_id == tx))
        for field, value in [
            ("event_id", "malformed"),
            ("occurred_at", "2020-01-01"),
            ("event_type", "unsupported"),
            ("aggregate_id", str(uuid4())),
            ("amount_minor", 47),
            ("currency", "EUR"),
            ("transaction_id", str(uuid4())),
        ]:
            data = json.loads(raw)
            (data["payload"] if field in data["payload"] else data)[field] = value
            with pytest.raises(ValueError):
                NativeEvent.from_verified_records(
                    EventEnvelope.model_validate(data),
                    transaction,
                    journal,
                    available_at=datetime.now(UTC),
                )
