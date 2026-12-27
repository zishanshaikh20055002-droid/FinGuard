"""Real PostgreSQL authentication, ownership, and authorization tests."""

import hashlib
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import jwt
import pytest
from backend.scripts import create_admin
from backend.scripts.seed_demo import seed
from fastapi.testclient import TestClient
from sqlalchemy import Engine, event, func, insert, select, text, update
from sqlalchemy.orm import Session

from app.auth.dependencies import get_auth_db_session
from app.auth.security import hash_password, verify_password
from app.core.config import Settings, get_settings
from app.db.session import get_db_session
from app.ledger.posting import post_transfer
from app.main import app
from app.models import Account, AuthAuditEvent, AuthSession, RefreshToken, Transaction, User

pytestmark = pytest.mark.integration
PASSWORD = "Correct Battery Horse 123!"


@pytest.fixture
def security_client(pg_engine: Engine):
    settings = Settings(
        _env_file=None,
        app_env="development",
        database_url="postgresql+psycopg://unused@localhost/test",
        jwt_secret="test-only-secret-" + str(uuid4()) + str(uuid4()),
        local_insecure_cookie=True,
    )

    def db_session():
        with Session(pg_engine, expire_on_commit=False) as session:
            yield session

    app.dependency_overrides[get_db_session] = db_session
    app.dependency_overrides[get_auth_db_session] = db_session
    app.dependency_overrides[get_settings] = lambda: settings
    try:
        with TestClient(app) as client:
            yield client, settings
    finally:
        app.dependency_overrides.clear()


def register(client: TestClient, email: str) -> dict:
    response = client.post("/api/v1/auth/register", json={"email": email, "password": PASSWORD})
    assert response.status_code == 201, response.text
    return response.json()


def login(client: TestClient, email: str, password: str = PASSWORD) -> dict:
    response = client.post("/api/v1/auth/login", json={"email": email, "password": password})
    assert response.status_code == 200, response.text
    return response.json()


def headers(auth: dict) -> dict:
    return {"Authorization": f"Bearer {auth['access_token']}"}


def user_with_role(engine: Engine, role: str) -> tuple[str, UUID]:
    user_id = uuid4()
    email = f"{role}-{user_id}@example.test"
    settings = Settings(_env_file=None)
    with engine.begin() as connection:
        connection.execute(
            insert(User).values(
                id=user_id,
                email=email,
                password_hash=hash_password(PASSWORD, settings),
                role=role,
                status="active",
            )
        )
    return email, user_id


def test_registration_hash_login_and_generic_failures(security_client, pg_engine: Engine) -> None:
    client, _ = security_client
    email = f"  PERSON-{uuid4()}@Example.Test  "
    user = register(client, email)
    assert user["role"] == "customer" and user["status"] == "active"
    assert "password_hash" not in user
    assert user["email"] == email.strip().casefold()
    assert (
        client.post(
            "/api/v1/auth/register", json={"email": email.strip().lower(), "password": PASSWORD}
        ).status_code
        == 409
    )
    assert (
        client.post(
            "/api/v1/auth/register",
            json={"email": f"other-{uuid4()}@example.test", "password": PASSWORD, "role": "admin"},
        ).status_code
        == 422
    )
    assert (
        client.post(
            "/api/v1/auth/register",
            json={"email": f"other-{uuid4()}@example.test", "password": "short"},
        ).status_code
        == 422
    )
    with pg_engine.connect() as connection:
        stored = connection.scalar(
            select(User.password_hash).where(User.id == UUID(user["user_id"]))
        )
    assert stored.startswith("$argon2id$") and PASSWORD not in stored
    wrong = client.post("/api/v1/auth/login", json={"email": user["email"], "password": "wrong"})
    missing = client.post(
        "/api/v1/auth/login", json={"email": f"missing-{uuid4()}@example.test", "password": "wrong"}
    )
    assert wrong.status_code == missing.status_code == 401
    assert wrong.json() == missing.json()
    auth = login(client, user["email"])
    assert client.get("/api/v1/auth/me", headers=headers(auth)).json()["user_id"] == user["user_id"]
    assert "fg_refresh" not in auth
    assert client.cookies.get("fg_refresh")
    assert (
        "HttpOnly"
        in client.post(
            "/api/v1/auth/login", json={"email": user["email"], "password": PASSWORD}
        ).headers["set-cookie"]
    )


def test_access_token_validation_and_disabled_user(security_client, pg_engine: Engine) -> None:
    client, settings = security_client
    user = register(client, f"jwt-{uuid4()}@example.test")
    auth = login(client, user["email"])
    base = jwt.decode(
        auth["access_token"],
        settings.jwt_secret,
        algorithms=["HS256"],
        audience=settings.jwt_audience,
        issuer=settings.jwt_issuer,
    )
    for changes in (
        {"exp": datetime.now(UTC) - timedelta(seconds=1)},
        {"iss": "wrong"},
        {"aud": "wrong"},
    ):
        token = jwt.encode({**base, **changes}, settings.jwt_secret, algorithm="HS256")
        assert (
            client.get("/api/v1/auth/me", headers={"Authorization": f"Bearer {token}"}).status_code
            == 401
        )
    bad = jwt.encode(base, "different-signing-key-0123456789abcdef", algorithm="HS256")
    assert (
        client.get("/api/v1/auth/me", headers={"Authorization": f"Bearer {bad}"}).status_code == 401
    )
    with pg_engine.begin() as connection:
        connection.execute(
            update(User).where(User.id == UUID(user["user_id"])).values(status="disabled")
        )
    assert client.get("/api/v1/auth/me", headers=headers(auth)).status_code == 401
    assert (
        client.post(
            "/api/v1/auth/login", json={"email": user["email"], "password": PASSWORD}
        ).status_code
        == 401
    )


def test_refresh_rotation_reuse_revocation_and_csrf(security_client, pg_engine: Engine) -> None:
    client, _ = security_client
    user = register(client, f"rotate-{uuid4()}@example.test")
    auth = login(client, user["email"])
    old_cookie = client.cookies.get("fg_refresh")
    assert client.post("/api/v1/auth/refresh", headers={"X-CSRF-Token": "wrong"}).status_code == 403
    response = client.post("/api/v1/auth/refresh", headers={"X-CSRF-Token": auth["csrf_token"]})
    assert response.status_code == 200
    rotated = response.json()
    new_cookie = client.cookies.get("fg_refresh")
    assert new_cookie != old_cookie
    with pg_engine.connect() as connection:
        rows = connection.scalars(
            select(RefreshToken.token_hash).where(
                RefreshToken.session_id
                == UUID(
                    jwt.decode(auth["access_token"], options={"verify_signature": False})["sid"]
                )
            )
        ).all()
    assert old_cookie not in rows and new_cookie not in rows and len(rows) == 2
    assert client.get("/api/v1/auth/me", headers=headers(rotated)).status_code == 200
    client.cookies.set("fg_refresh", old_cookie, path="/api/v1/auth")
    reused = client.post("/api/v1/auth/refresh", headers={"X-CSRF-Token": auth["csrf_token"]})
    assert reused.status_code == 401 and reused.json()["error"]["code"] == "refresh_reuse"
    assert client.get("/api/v1/auth/me", headers=headers(rotated)).status_code == 401
    with pg_engine.connect() as connection:
        assert (
            connection.scalar(
                select(AuthAuditEvent.id).where(
                    AuthAuditEvent.event_type == "refresh.reuse_detected",
                    AuthAuditEvent.user_id == UUID(user["user_id"]),
                )
            )
            is not None
        )


def test_concurrent_refresh_reuse_revokes_session(security_client) -> None:
    client, _ = security_client
    user = register(client, f"parallel-refresh-{uuid4()}@example.test")
    auth = login(client, user["email"])
    cookie = client.cookies.get("fg_refresh")
    request_headers = {"X-CSRF-Token": auth["csrf_token"], "Cookie": f"fg_refresh={cookie}"}
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(client.post, "/api/v1/auth/refresh", headers=request_headers)
            for _ in range(2)
        ]
        responses = [future.result(timeout=10) for future in futures]
    assert sorted(response.status_code for response in responses) == [200, 401]
    assert any(
        response.json().get("error", {}).get("code") == "refresh_reuse" for response in responses
    )
    issued = next(response.json() for response in responses if response.status_code == 200)
    assert client.get("/api/v1/auth/me", headers=headers(issued)).status_code == 401


def test_logout_and_cookie_attributes(security_client) -> None:
    client, _ = security_client
    user = register(client, f"logout-{uuid4()}@example.test")
    response = client.post(
        "/api/v1/auth/login", json={"email": user["email"], "password": PASSWORD}
    )
    auth = response.json()
    cookie = response.headers["set-cookie"]
    assert "httponly" in cookie.lower() and "samesite=lax" in cookie.lower()
    assert "path=/api/v1/auth" in cookie.lower() and "secure" not in cookie.lower()
    assert (
        client.post(
            "/api/v1/auth/logout", headers={**headers(auth), "X-CSRF-Token": "bad"}
        ).status_code
        == 403
    )
    assert (
        client.post(
            "/api/v1/auth/logout", headers={**headers(auth), "X-CSRF-Token": auth["csrf_token"]}
        ).status_code
        == 200
    )
    assert client.get("/api/v1/auth/me", headers=headers(auth)).status_code == 401


def test_database_backed_login_throttle_is_bounded(security_client, pg_engine: Engine) -> None:
    client, _ = security_client
    email = f"throttle-{uuid4()}@example.test"
    register(client, email)
    digest = hashlib.sha256(email.encode()).hexdigest()
    with pg_engine.begin() as connection:
        connection.execute(
            insert(AuthAuditEvent),
            [
                {"id": uuid4(), "event_type": "login.failed", "subject_hash": digest}
                for _ in range(10)
            ],
        )
    response = client.post("/api/v1/auth/login", json={"email": email, "password": PASSWORD})
    assert response.status_code == 429
    assert response.json()["error"]["message"] == "Invalid credentials"


def test_ownership_roles_and_replay_isolation(security_client, pg_engine: Engine) -> None:
    client, _ = security_client
    first = register(client, f"first-{uuid4()}@example.test")
    second = register(client, f"second-{uuid4()}@example.test")
    first_auth = login(client, first["email"])
    second_auth = login(client, second["email"])
    assert client.get("/api/v1/auth/me").status_code == 401
    assert client.get("/api/v1/accounts/" + str(uuid4())).status_code == 401
    account_a = client.post(
        "/api/v1/accounts", json={"currency": "INR"}, headers=headers(first_auth)
    ).json()
    account_b = client.post(
        "/api/v1/accounts", json={"currency": "INR"}, headers=headers(second_auth)
    ).json()
    assert (
        client.post(
            "/api/v1/accounts",
            json={"currency": "INR", "owner_user_id": second["user_id"]},
            headers=headers(first_auth),
        ).status_code
        == 422
    )
    assert (
        client.get(
            f"/api/v1/accounts/{account_a['account_id']}", headers=headers(second_auth)
        ).status_code
        == 404
    )
    assert (
        client.get(
            f"/api/v1/accounts/{account_a['account_id']}/balance", headers=headers(second_auth)
        ).status_code
        == 404
    )
    assert (
        client.post(
            "/api/v1/transactions",
            headers={**headers(second_auth), "Idempotency-Key": str(uuid4())},
            json={
                "source_account_id": account_a["account_id"],
                "destination_account_id": account_b["account_id"],
                "amount_minor": 100,
                "currency": "INR",
            },
        ).status_code
        == 404
    )
    analyst_email, _ = user_with_role(pg_engine, "analyst")
    admin_email, admin_id = user_with_role(pg_engine, "admin")
    analyst = login(client, analyst_email)
    admin = login(client, admin_email)
    assert (
        client.get(
            f"/api/v1/accounts/{account_a['account_id']}", headers=headers(analyst)
        ).status_code
        == 200
    )
    assert (
        client.post(
            "/api/v1/accounts", json={"currency": "INR"}, headers=headers(analyst)
        ).status_code
        == 403
    )
    assert (
        client.post(
            "/api/v1/transactions",
            headers={**headers(analyst), "Idempotency-Key": str(uuid4())},
            json={
                "source_account_id": account_a["account_id"],
                "destination_account_id": account_b["account_id"],
                "amount_minor": 100,
                "currency": "INR",
            },
        ).status_code
        == 403
    )
    assert (
        client.post(
            "/api/v1/transactions",
            headers={**headers(admin), "Idempotency-Key": str(uuid4())},
            json={
                "source_account_id": account_a["account_id"],
                "destination_account_id": account_b["account_id"],
                "amount_minor": 100,
                "currency": "INR",
            },
        ).status_code
        == 403
    )
    assert client.get("/api/v1/investigations/audit", headers=headers(analyst)).status_code == 200
    assert (
        client.get(
            f"/api/v1/admin/users/{admin_id}/sessions", headers=headers(first_auth)
        ).status_code
        == 403
    )
    assert (
        client.get(f"/api/v1/admin/users/{admin_id}/sessions", headers=headers(admin)).status_code
        == 200
    )
    assert (
        client.patch(
            f"/api/v1/admin/users/{first['user_id']}",
            headers=headers(admin),
            json={"status": "disabled"},
        ).status_code
        == 200
    )
    assert client.get("/api/v1/auth/me", headers=headers(first_auth)).status_code == 401


def test_authorized_transfer_replay_and_reversal_hide_from_other_customer(
    security_client, pg_engine: Engine
) -> None:
    client, _ = security_client
    alice = register(client, f"alice-{uuid4()}@example.test")
    bob = register(client, f"bob-{uuid4()}@example.test")
    eve = register(client, f"eve-{uuid4()}@example.test")
    alice_auth, bob_auth, eve_auth = (login(client, user["email"]) for user in (alice, bob, eve))
    source = client.post(
        "/api/v1/accounts", json={"currency": "INR"}, headers=headers(alice_auth)
    ).json()["account_id"]
    destination = client.post(
        "/api/v1/accounts", json={"currency": "INR"}, headers=headers(bob_auth)
    ).json()["account_id"]
    settlement_id, opening_id = uuid4(), uuid4()
    with Session(pg_engine, expire_on_commit=False) as session, session.begin():
        session.add(
            Account(
                id=settlement_id,
                reference=f"SECURITY-SETTLEMENT-{settlement_id}",
                currency="INR",
                account_type="asset",
                status="open",
            )
        )
        session.flush()
        session.add(
            Transaction(
                id=opening_id,
                source_account_id=settlement_id,
                destination_account_id=UUID(source),
                amount_minor=2000,
                currency="INR",
                status="posted",
                memo="security test opening",
            )
        )
        session.flush()
        post_transfer(
            session,
            transaction_id=opening_id,
            source_id=settlement_id,
            destination_id=UUID(source),
            amount_minor=2000,
            currency="INR",
        )
    key = str(uuid4())
    payload = {
        "source_account_id": source,
        "destination_account_id": destination,
        "amount_minor": 100,
        "currency": "INR",
    }
    first = client.post(
        "/api/v1/transactions",
        headers={**headers(alice_auth), "Idempotency-Key": key},
        json=payload,
    )
    assert first.status_code == 201 and first.json()["status"] == "posted"
    replay = client.post(
        "/api/v1/transactions",
        headers={**headers(alice_auth), "Idempotency-Key": key},
        json=payload,
    )
    assert replay.status_code == 201 and replay.json() == first.json()
    assert replay.headers["Idempotency-Replayed"] == "true"
    alien = client.post(
        "/api/v1/transactions", headers={**headers(eve_auth), "Idempotency-Key": key}, json=payload
    )
    assert alien.status_code == 404 and "transaction_id" not in alien.json()
    transaction_id = first.json()["transaction_id"]
    assert client.get(f"/api/v1/accounts/{source}", headers=headers(eve_auth)).status_code == 404
    assert (
        client.get(f"/api/v1/accounts/{source}/balance", headers=headers(eve_auth)).status_code
        == 404
    )
    assert client.get("/api/v1/accounts?limit=25", headers=headers(eve_auth)).json()["items"] == []
    assert (
        client.get("/api/v1/transactions?limit=100", headers=headers(eve_auth)).json()["items"]
        == []
    )
    assert (
        client.get(
            f"/api/v1/native-intelligence/observations?transaction_id={transaction_id}",
            headers=headers(eve_auth),
        ).status_code
        == 403
    )
    analyst_email, _ = user_with_role(pg_engine, "analyst")
    analyst_auth = login(client, analyst_email)
    assert (
        client.get(
            f"/api/v1/transactions/{transaction_id}", headers=headers(analyst_auth)
        ).status_code
        == 200
    )
    investigation = client.post(
        "/api/v1/native-intelligence/investigations",
        json={"transaction_id": transaction_id},
        headers=headers(analyst_auth),
    )
    assert investigation.status_code == 201
    investigation_id = investigation.json()["id"]
    assert (
        client.get(
            f"/api/v1/native-intelligence/investigations/{investigation_id}",
            headers=headers(eve_auth),
        ).status_code
        == 403
    )
    assert (
        client.post(
            f"/api/v1/native-intelligence/investigations/{investigation_id}/feedback",
            json={"status": "confirmed_fraud"},
            headers=headers(eve_auth),
        ).status_code
        == 403
    )
    assert (
        client.get(
            "/api/v1/native-intelligence/investigations?limit=100&offset=0",
            headers=headers(analyst_auth),
        ).status_code
        == 200
    )
    assert (
        client.get(f"/api/v1/transactions/{transaction_id}", headers=headers(eve_auth)).status_code
        == 404
    )
    assert (
        client.get(f"/api/v1/transactions/{transaction_id}", headers=headers(bob_auth)).status_code
        == 200
    )
    assert all(
        item["transaction_id"] != transaction_id
        for item in client.get("/api/v1/transactions", headers=headers(eve_auth)).json()["items"]
    )
    assert (
        client.post(
            f"/api/v1/transactions/{transaction_id}/reverse",
            headers={**headers(bob_auth), "Idempotency-Key": str(uuid4())},
        ).status_code
        == 404
    )
    assert (
        client.post(
            f"/api/v1/transactions/{transaction_id}/reverse",
            headers={**headers(alice_auth), "Idempotency-Key": str(uuid4())},
        ).status_code
        == 201
    )


def test_owned_demo_seed_is_repeatable(security_client, pg_engine: Engine) -> None:
    client, settings = security_client
    alice = register(client, f"demo-a-{uuid4()}@example.test")
    bob = register(client, f"demo-b-{uuid4()}@example.test")
    owners = (alice["email"], bob["email"])
    with Session(pg_engine, expire_on_commit=False) as session:
        first = seed(session, settings, owners)
    with Session(pg_engine, expire_on_commit=False) as session:
        replay = seed(session, settings, owners)
    assert first["replayed"] is False and replay["replayed"] is True
    assert first["customer_a_account_id"] == replay["customer_a_account_id"]
    alice_auth = login(client, alice["email"])
    bob_auth = login(client, bob["email"])
    assert (
        client.get(
            f"/api/v1/accounts/{first['customer_a_account_id']}/balance",
            headers=headers(alice_auth),
        ).json()["balance_minor"]
        == 200000
    )
    assert (
        client.get(
            f"/api/v1/accounts/{first['customer_b_account_id']}/balance", headers=headers(bob_auth)
        ).json()["balance_minor"]
        == 100000
    )
    assert (
        client.get(
            f"/api/v1/accounts/{first['customer_b_account_id']}/balance",
            headers=headers(alice_auth),
        ).status_code
        == 404
    )


def test_admin_provisioning_requires_explicit_rotation(
    security_client, pg_engine: Engine, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    client, settings = security_client
    email = f"provision-{uuid4()}@example.test"
    monkeypatch.setattr(create_admin, "get_settings", lambda: settings)
    monkeypatch.setattr(create_admin, "get_engine", lambda url: pg_engine)
    monkeypatch.setattr(create_admin.getpass, "getpass", lambda prompt: PASSWORD)
    monkeypatch.setattr(
        sys,
        "argv",
        ["create_admin.py", "--email", email, "--confirm-admin"],
    )
    create_admin.main()
    with pg_engine.connect() as connection:
        assert connection.scalar(select(User.role).where(User.email == email)) == "admin"
    first = login(client, email)
    first_cookie = client.cookies.get("fg_refresh")
    second = login(client, email)
    second_cookie = client.cookies.get("fg_refresh")
    with pytest.raises(SystemExit):
        create_admin.main()
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "create_admin.py",
            "--email",
            email,
            "--confirm-admin",
            "--rotate-existing-password",
        ],
    )
    replacement = "Another Strong Fixture 456!"
    monkeypatch.setattr(create_admin.getpass, "getpass", lambda prompt: replacement)
    create_admin.main()
    for auth, cookie in ((first, first_cookie), (second, second_cookie)):
        assert client.get("/api/v1/auth/me", headers=headers(auth)).status_code == 401
        client.cookies.set("fg_refresh", cookie, path="/api/v1/auth")
        assert (
            client.post(
                "/api/v1/auth/refresh", headers={"X-CSRF-Token": auth["csrf_token"]}
            ).status_code
            == 401
        )
    assert (
        client.post("/api/v1/auth/login", json={"email": email, "password": PASSWORD}).status_code
        == 401
    )
    login(client, email, replacement)
    assert PASSWORD not in capsys.readouterr().out


@pytest.mark.parametrize(
    "operation,first",
    [("login", "auth"), ("login", "rotation"), ("refresh", "auth"), ("refresh", "rotation")],
)
def test_rotation_lock_order_20_schedules(
    security_client, pg_engine, monkeypatch, operation, first
):
    """Real service operations with an observed PostgreSQL blocker in every repetition."""
    from app.auth.schemas import LoginRequest
    from app.auth.service import login as service_login
    from app.auth.service import refresh_session
    from app.core.errors import DomainError

    client, settings = security_client
    replacement = "Different Valid Password 456!"
    monkeypatch.setattr(create_admin, "get_settings", lambda: settings)
    monkeypatch.setattr(create_admin, "get_engine", lambda url: pg_engine)
    monkeypatch.setattr(create_admin.getpass, "getpass", lambda prompt: replacement)

    for iteration in range(20):
        email, user_id = user_with_role(pg_engine, "admin")
        monkeypatch.setattr(
            sys,
            "argv",
            ["create_admin.py", "--email", email, "--confirm-admin", "--rotate-existing-password"],
        )
        with Session(pg_engine) as db:
            initial = service_login(db, LoginRequest(email=email, password=PASSWORD), settings)
        acquired, release, attempted = threading.Event(), threading.Event(), threading.Event()
        pids = {}

        def before(conn, cursor, statement, parameters, context, executemany):
            name = threading.current_thread().name
            if name not in ("er05-first", "er05-second"):
                return
            if "FOR UPDATE" in statement.upper() and "FROM users" in statement:
                cursor.execute(
                    "SELECT set_config('application_name', %s, true), pg_backend_pid()", (name,)
                )
                pids[name] = cursor.fetchone()[1]  # noqa: B023
                if name == "er05-second":
                    attempted.set()  # noqa: B023

        def after(conn, cursor, statement, parameters, context, executemany):
            if (
                threading.current_thread().name == "er05-first"
                and "FOR UPDATE" in statement.upper()
                and "FROM users" in statement
            ):
                acquired.set()  # noqa: B023
                if not release.wait(15):  # noqa: B023
                    raise TimeoutError("test barrier timed out")

        event.listen(pg_engine, "before_cursor_execute", before)
        event.listen(pg_engine, "after_cursor_execute", after)

        def auth():
            try:
                with Session(pg_engine, expire_on_commit=False) as db:
                    if operation == "login":
                        return service_login(
                            db,
                            LoginRequest(email=email, password=PASSWORD),  # noqa: B023
                            settings,
                        )
                    return refresh_session(db, initial.refresh_token, initial.csrf_token, settings)  # noqa: B023
            except DomainError as exc:
                return exc

        def rotation():
            create_admin.main()

        outcomes = {}

        def execute(label, fn):
            try:
                outcomes[label] = fn()  # noqa: B023
            except Exception as exc:
                outcomes[label] = exc  # noqa: B023

        first_fn, second_fn = (auth, rotation) if first == "auth" else (rotation, auth)
        a = threading.Thread(target=execute, args=("first", first_fn), name="er05-first")
        b = threading.Thread(target=execute, args=("second", second_fn), name="er05-second")
        try:
            a.start()
            assert acquired.wait(10), "first operation did not lock user"
            b.start()
            assert attempted.wait(10), "second operation did not attempt user lock"
            deadline = time.monotonic() + 10
            blocked = False
            with pg_engine.connect() as monitor:
                while time.monotonic() < deadline:
                    blocked = monitor.scalar(
                        text("SELECT :holder = ANY(pg_blocking_pids(:waiter))"),
                        {"holder": pids["er05-first"], "waiter": pids["er05-second"]},
                    )
                    if blocked:
                        break
                    threading.Event().wait(0.02)
            assert blocked, "PostgreSQL did not report expected blocking relationship"
        finally:
            release.set()
            a.join(15)
            if b.ident is not None:
                b.join(15)
            event.remove(pg_engine, "before_cursor_execute", before)
            event.remove(pg_engine, "after_cursor_execute", after)
        assert not a.is_alive() and not b.is_alive()
        rotated = outcomes["second" if first == "auth" else "first"]
        assert rotated is None
        auth_result = outcomes["first" if first == "auth" else "second"]
        assert (
            isinstance(auth_result, DomainError)
            if first == "rotation"
            else not isinstance(auth_result, Exception)
        )
        with Session(pg_engine) as db:
            assert verify_password(replacement, db.get(User, user_id).password_hash, settings)
            assert not verify_password(PASSWORD, db.get(User, user_id).password_hash, settings)
            assert (
                db.scalar(
                    select(func.count())
                    .select_from(AuthSession)
                    .where(AuthSession.user_id == user_id, AuthSession.revoked_at.is_(None))
                )
                == 0
            )
            assert (
                db.scalar(
                    select(func.count())
                    .select_from(RefreshToken)
                    .join(AuthSession, RefreshToken.session_id == AuthSession.id)
                    .where(AuthSession.user_id == user_id, RefreshToken.consumed_at.is_(None))
                )
                == 0
            )
            assert (
                db.scalar(
                    select(func.count())
                    .select_from(AuthAuditEvent)
                    .where(
                        AuthAuditEvent.user_id == user_id,
                        AuthAuditEvent.event_type == "admin.password_rotated",
                    )
                )
                == 1
            )
        prior = [initial]
        if first == "auth":
            prior.append(auth_result)
        for credentials in prior:
            assert (
                client.get(
                    "/api/v1/auth/me", headers=headers({"access_token": credentials.access_token})
                ).status_code
                == 401
            )
            with Session(pg_engine) as db, pytest.raises(DomainError):
                refresh_session(db, credentials.refresh_token, credentials.csrf_token, settings)
        with Session(pg_engine) as db:
            assert service_login(
                db, LoginRequest(email=email, password=replacement), settings
            ).access_token
        print(f"CASE er05 ordering={operation}-{first} iteration={iteration + 1} blocked=1")


@pytest.mark.parametrize("failure", ["after_revocation", "audit_database_error"])
def test_rotation_rollback_and_other_admin_isolation(
    security_client, pg_engine, monkeypatch, failure
):
    from sqlalchemy.exc import DBAPIError

    from app.auth.schemas import LoginRequest
    from app.auth.service import login as service_login
    from app.auth.service import refresh_session
    from app.core.errors import DomainError

    client, settings = security_client
    email, user_id = user_with_role(pg_engine, "admin")
    other_email, other_id = user_with_role(pg_engine, "admin")
    with Session(pg_engine) as db:
        original = service_login(db, LoginRequest(email=email, password=PASSWORD), settings)
    with Session(pg_engine) as db:
        other = service_login(db, LoginRequest(email=other_email, password=PASSWORD), settings)
    with Session(pg_engine) as db:
        other_user = db.get(User, other_id)
        other_before = (
            other_user.email,
            other_user.password_hash,
            other_user.role,
            other_user.status,
        )
    replacement = "Different Valid Password 456!"
    monkeypatch.setattr(create_admin, "get_settings", lambda: settings)
    monkeypatch.setattr(create_admin, "get_engine", lambda url: pg_engine)
    monkeypatch.setattr(create_admin.getpass, "getpass", lambda prompt: replacement)
    monkeypatch.setattr(
        sys,
        "argv",
        ["create_admin.py", "--email", email, "--confirm-admin", "--rotate-existing-password"],
    )
    original_audit = create_admin.audit

    def fail_insert(conn, cursor, statement, parameters, context, executemany):
        if statement.lstrip().upper().startswith("INSERT INTO AUTH_AUDIT_EVENTS"):
            cursor.execute("SELECT 1 / 0")

    def fail_audit(db, *args, **kwargs):
        db.flush()
        if failure == "audit_database_error":
            original_audit(db, *args, **kwargs)
            db.flush()
        raise RuntimeError("synthetic rollback")

    monkeypatch.setattr(create_admin, "audit", fail_audit)
    if failure == "audit_database_error":
        event.listen(pg_engine, "before_cursor_execute", fail_insert)
    try:
        with pytest.raises((RuntimeError, DBAPIError)):
            create_admin.main()
    finally:
        if failure == "audit_database_error":
            event.remove(pg_engine, "before_cursor_execute", fail_insert)
    with Session(pg_engine) as db:
        user = db.get(User, user_id)
        assert verify_password(PASSWORD, user.password_hash, settings)
        assert not verify_password(replacement, user.password_hash, settings)
        assert (
            db.scalar(
                select(func.count())
                .select_from(AuthSession)
                .where(AuthSession.user_id == user_id, AuthSession.revoked_at.is_not(None))
            )
            == 0
        )
        assert (
            db.scalar(
                select(func.count())
                .select_from(RefreshToken)
                .join(AuthSession, RefreshToken.session_id == AuthSession.id)
                .where(AuthSession.user_id == user_id, RefreshToken.consumed_at.is_not(None))
            )
            == 0
        )
        assert (
            db.scalar(
                select(func.count())
                .select_from(AuthAuditEvent)
                .where(
                    AuthAuditEvent.user_id == user_id,
                    AuthAuditEvent.event_type == "admin.password_rotated",
                )
            )
            == 0
        )
    with Session(pg_engine) as db:
        assert service_login(
            db, LoginRequest(email=email, password=PASSWORD), settings
        ).access_token
    with Session(pg_engine) as db, pytest.raises(DomainError):
        service_login(db, LoginRequest(email=email, password=replacement), settings)
    monkeypatch.setattr(create_admin, "audit", original_audit)
    create_admin.main()
    with Session(pg_engine) as db:
        other_user = db.get(User, other_id)
        assert (
            other_user.email,
            other_user.password_hash,
            other_user.role,
            other_user.status,
        ) == other_before
        assert (
            db.scalar(
                select(func.count())
                .select_from(AuthAuditEvent)
                .where(
                    AuthAuditEvent.user_id == user_id,
                    AuthAuditEvent.event_type == "admin.password_rotated",
                )
            )
            == 1
        )
        audit_row = db.scalar(
            select(AuthAuditEvent).where(
                AuthAuditEvent.user_id == user_id,
                AuthAuditEvent.event_type == "admin.password_rotated",
            )
        )
        assert audit_row.session_id is None and audit_row.subject_hash is None
        assert audit_row.event_type == "admin.password_rotated" and audit_row.user_id == user_id
        assert (
            db.scalar(
                select(func.count())
                .select_from(AuthSession)
                .where(AuthSession.user_id == other_id, AuthSession.revoked_at.is_not(None))
            )
            == 0
        )
    assert (
        client.get(
            "/api/v1/auth/me", headers=headers({"access_token": other.access_token})
        ).status_code
        == 200
    )
    with Session(pg_engine) as db:
        renewed = refresh_session(db, other.refresh_token, other.csrf_token, settings)
        assert renewed.access_token
    with Session(pg_engine) as db:
        with pytest.raises(DomainError):
            refresh_session(db, original.refresh_token, original.csrf_token, settings)


@pytest.mark.parametrize("iteration", range(5))
def test_er05_lock_timeout_and_connection_reuse(security_client, pg_engine, iteration):
    from sqlalchemy.exc import DBAPIError

    from app.auth.schemas import LoginRequest
    from app.auth.service import login as service_login

    _, settings = security_client
    email, user_id = user_with_role(pg_engine, "admin")
    with Session(pg_engine) as db:
        service_login(db, LoginRequest(email=email, password=PASSWORD), settings)
    started = threading.Event()
    result = {}

    def contender():
        with pg_engine.connect() as conn:
            transaction = conn.begin()
            try:
                conn.execute(text("SET LOCAL lock_timeout='2s'"))
                conn.execute(text("SET LOCAL statement_timeout='5s'"))
                result["pid"] = conn.scalar(text("SELECT pg_backend_pid()"))
                started.set()
                conn.execute(select(User.id).where(User.id == user_id).with_for_update())
            except DBAPIError as exc:
                result["sqlstate"] = exc.orig.sqlstate
            finally:
                transaction.rollback()
            result["reused"] = conn.scalar(text("SELECT 1")) == 1
            result["settings"] = tuple(conn.execute(text("SHOW lock_timeout")).one()) + tuple(
                conn.execute(text("SHOW statement_timeout")).one()
            )

    with pg_engine.connect() as holder:
        tx = holder.begin()
        defaults = (
            holder.scalar(text("SHOW lock_timeout")),
            holder.scalar(text("SHOW statement_timeout")),
        )
        holder_pid = holder.scalar(text("SELECT pg_backend_pid()"))
        holder.execute(select(User.id).where(User.id == user_id).with_for_update())
        thread = threading.Thread(target=contender)
        thread.start()
        try:
            assert started.wait(5)
            deadline = time.monotonic() + 1.5
            with pg_engine.connect() as monitor:
                while time.monotonic() < deadline:
                    if monitor.scalar(
                        text("SELECT :a = ANY(pg_blocking_pids(:b))"),
                        {"a": holder_pid, "b": result["pid"]},
                    ):
                        break
                    threading.Event().wait(0.01)
                else:
                    pytest.fail("timeout contender did not block")
            thread.join(5)
            assert not thread.is_alive()
            assert result["sqlstate"] == "55P03" and result["reused"]
            assert result["settings"] == defaults
        finally:
            tx.rollback()
            thread.join(6)
    with Session(pg_engine) as db:
        assert verify_password(PASSWORD, db.get(User, user_id).password_hash, settings)
        assert (
            db.scalar(
                select(func.count())
                .select_from(AuthSession)
                .where(AuthSession.user_id == user_id, AuthSession.revoked_at.is_not(None))
            )
            == 0
        )
        assert (
            db.scalar(
                select(func.count())
                .select_from(RefreshToken)
                .join(AuthSession, RefreshToken.session_id == AuthSession.id)
                .where(AuthSession.user_id == user_id, RefreshToken.consumed_at.is_not(None))
            )
            == 0
        )
        assert (
            db.scalar(
                select(func.count())
                .select_from(AuthAuditEvent)
                .where(
                    AuthAuditEvent.user_id == user_id,
                    AuthAuditEvent.event_type == "admin.password_rotated",
                )
            )
            == 0
        )
    with Session(pg_engine) as db:
        assert service_login(
            db, LoginRequest(email=email, password=PASSWORD), settings
        ).access_token
    print(f"CASE er05 timeout iteration={iteration + 1} sqlstate=55P03 blocked=1 reused=1")


@pytest.mark.parametrize("iteration", range(5))
def test_er05_controlled_deadlock_recovery(security_client, pg_engine, iteration):
    from sqlalchemy.exc import DBAPIError

    from app.auth.schemas import LoginRequest
    from app.auth.service import login as service_login

    _, settings = security_client
    email, user_id = user_with_role(pg_engine, "admin")
    with Session(pg_engine) as db:
        service_login(db, LoginRequest(email=email, password=PASSWORD), settings)
    with Session(pg_engine) as db:
        session_id = db.scalar(select(AuthSession.id).where(AuthSession.user_id == user_id))
    ready = [threading.Event(), threading.Event()]
    release = threading.Event()
    outcomes, pids, reused = {}, {}, {}
    with pg_engine.connect() as check:
        before_user = tuple(check.execute(select(User.__table__).where(User.id == user_id)).one())
        before_session = tuple(
            check.execute(select(AuthSession.__table__).where(AuthSession.id == session_id)).one()
        )
        before_tokens = check.execute(
            select(RefreshToken.__table__).where(RefreshToken.session_id == session_id)
        ).all()

    def run(label):
        with pg_engine.connect() as conn:
            tx = conn.begin()
            try:
                conn.execute(text("SET LOCAL statement_timeout='8s'"))
                pids[label] = conn.scalar(text("SELECT pg_backend_pid()"))
                first = (
                    select(User.id).where(User.id == user_id)
                    if label == 0
                    else select(AuthSession.id).where(AuthSession.id == session_id)
                )
                second = (
                    select(AuthSession.id).where(AuthSession.id == session_id)
                    if label == 0
                    else select(User.id).where(User.id == user_id)
                )
                conn.execute(first.with_for_update())
                ready[label].set()
                if not release.wait(5):
                    raise TimeoutError("deadlock barrier")
                conn.execute(second.with_for_update())
                tx.commit()
                outcomes[label] = "committed"
            except DBAPIError as exc:
                outcomes[label] = exc.orig.sqlstate
                tx.rollback()
            finally:
                if tx.is_active:
                    tx.rollback()
            reused[label] = conn.scalar(text("SELECT 1")) == 1

    threads = [threading.Thread(target=run, args=(i,)) for i in range(2)]
    for thread in threads:
        thread.start()
    try:
        assert all(signal.wait(5) for signal in ready)
        release.set()
        with pg_engine.connect() as monitor:
            deadline = time.monotonic() + 4
            while time.monotonic() < deadline:
                cycle = monitor.scalar(
                    text(
                        "SELECT :a = ANY(pg_blocking_pids(:b)) AND :b = ANY(pg_blocking_pids(:a))"
                    ),
                    {"a": pids[0], "b": pids[1]},
                )
                if cycle:
                    break
                threading.Event().wait(0.01)
            else:
                pytest.fail("wait cycle not observed")
    finally:
        release.set()
        for thread in threads:
            thread.join(12)
    assert all(not thread.is_alive() for thread in threads)
    assert sorted(outcomes.values()) == ["40P01", "committed"]
    assert reused == {0: True, 1: True}
    with pg_engine.connect() as check:
        assert (
            tuple(check.execute(select(User.__table__).where(User.id == user_id)).one())
            == before_user
        )
        assert (
            tuple(
                check.execute(
                    select(AuthSession.__table__).where(AuthSession.id == session_id)
                ).one()
            )
            == before_session
        )
        assert (
            check.execute(
                select(RefreshToken.__table__).where(RefreshToken.session_id == session_id)
            ).all()
            == before_tokens
        )
    with Session(pg_engine) as db:
        assert db.get(AuthSession, session_id).revoked_at is None
        assert (
            db.scalar(
                select(func.count())
                .select_from(AuthAuditEvent)
                .where(
                    AuthAuditEvent.user_id == user_id,
                    AuthAuditEvent.event_type == "admin.password_rotated",
                )
            )
            == 0
        )
    print(f"CASE er05 deadlock iteration={iteration + 1} sqlstate=40P01 cycle=1 reusable=1")


@pytest.mark.parametrize("iteration", range(5))
def test_er05_complete_unrelated_user_snapshot(security_client, pg_engine, monkeypatch, iteration):
    from app.auth.schemas import LoginRequest
    from app.auth.service import login as service_login
    from app.auth.service import refresh_session
    from app.core.errors import DomainError

    client, settings = security_client
    email, target_id = user_with_role(pg_engine, "admin")
    other_email, other_id = user_with_role(pg_engine, "admin")
    with Session(pg_engine) as db:
        target = service_login(db, LoginRequest(email=email, password=PASSWORD), settings)
    with Session(pg_engine) as db:
        other = service_login(db, LoginRequest(email=other_email, password=PASSWORD), settings)

    def snapshot():
        with pg_engine.connect() as conn:
            users = conn.execute(select(User.__table__).where(User.id == other_id)).all()
            sessions = conn.execute(
                select(AuthSession.__table__)
                .where(AuthSession.user_id == other_id)
                .order_by(AuthSession.id)
            ).all()
            tokens = conn.execute(
                select(RefreshToken.__table__)
                .join(AuthSession, RefreshToken.session_id == AuthSession.id)
                .where(AuthSession.user_id == other_id)
                .order_by(RefreshToken.id)
            ).all()
            return tuple(tuple(tuple(row) for row in group) for group in (users, sessions, tokens))

    before = snapshot()
    monkeypatch.setattr(create_admin, "get_settings", lambda: settings)
    monkeypatch.setattr(create_admin, "get_engine", lambda url: pg_engine)
    monkeypatch.setattr(
        create_admin.getpass, "getpass", lambda prompt: "Different Valid Password 456!"
    )
    monkeypatch.setattr(
        sys,
        "argv",
        ["create_admin.py", "--email", email, "--confirm-admin", "--rotate-existing-password"],
    )
    create_admin.main()
    after = snapshot()
    assert before == after
    assert (
        client.get(
            "/api/v1/auth/me", headers=headers({"access_token": other.access_token})
        ).status_code
        == 200
    )
    assert (
        client.get(
            "/api/v1/auth/me", headers=headers({"access_token": target.access_token})
        ).status_code
        == 401
    )
    with Session(pg_engine) as db:
        assert refresh_session(db, other.refresh_token, other.csrf_token, settings).access_token
    with Session(pg_engine) as db, pytest.raises(DomainError):
        refresh_session(db, target.refresh_token, target.csrf_token, settings)
    print(
        f"CASE er05 isolation iteration={iteration + 1} "
        f"users={len(before[0])} sessions={len(before[1])} tokens={len(before[2])} "
        f"columns={len(User.__table__.columns)}/{len(AuthSession.__table__.columns)}/"
        f"{len(RefreshToken.__table__.columns)} equal=1"
    )
