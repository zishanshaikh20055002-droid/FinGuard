"""Committed-record, observation-availability statistical adapter qualification."""

import os
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from backend.tests.integration.historical_target_guard import (
    validate_historical_url,
    verify_historical_connection,
)
from backend.tests.integration.test_native_intelligence_04n import transfer, wallets
from backend.tests.integration.test_native_recovery_04p_close import (
    _transfer_currency,
    _usd_wallets,
)
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select, text
from sqlalchemy.orm import Session

from app.auth.dependencies import get_current_user
from app.auth.permissions import Principal
from app.db.session import get_db_session
from app.events.contracts import EventEnvelope
from app.main import app
from app.models import OutboxEvent
from app.native_intelligence.models import NativeRiskObservation
from app.native_intelligence.statistical_adapter_04q_r1 import qualified_snapshot
from app.native_intelligence.worker_v2 import process_message


@pytest.mark.integration
def test_verified_history_cutoff_and_strict_past():
    url = os.getenv("FINGUARD_04Q_R1_TEST_DATABASE_URL")
    if not url:
        pytest.skip("fresh isolated 04Q-R1 database URL required")
    schema = validate_historical_url(url, "finguard_04q_r1_test_")
    db = create_engine(url, hide_parameters=True)
    with db.connect() as connection:
        verify_historical_connection(connection, schema)
        assert connection.scalar(text("SELECT current_schema()")).startswith(
            "finguard_04q_r1_test_"
        )
        assert connection.scalar(text("SELECT version_num FROM alembic_version")) == "010b04pc03"
    source, destination, principal = wallets(db)
    peer_source, peer_destination, peer_principal = wallets(db)
    usd_source, usd_destination, usd_principal = _usd_wallets(db)
    first = transfer(db, source, destination, principal, 120)
    first_id = EventEnvelope.model_validate_json(first).event_id
    peer = transfer(db, peer_source, peer_destination, peer_principal, 180)
    usd = _transfer_currency(db, usd_source, usd_destination, usd_principal, "USD", 500)
    target = transfer(db, source, destination, principal, 250)
    target_id = EventEnvelope.model_validate_json(target).event_id

    def factory():
        return Session(db, expire_on_commit=False)

    assert process_message(factory, first) == "processed"
    assert process_message(factory, peer) == "processed"
    assert process_message(factory, usd) == "processed"
    assert process_message(factory, first) == "duplicate"
    with Session(db) as session:
        observation_id = session.scalar(
            select(NativeRiskObservation.id).where(NativeRiskObservation.event_id == first_id)
        )

    def db_session():
        with Session(db) as session:
            yield session

    app.dependency_overrides[get_db_session] = db_session
    app.dependency_overrides[get_current_user] = lambda: principal
    try:
        client = TestClient(app)
        path = f"/api/v1/native-intelligence/observations/{observation_id}/descriptive"
        assert client.get(path).status_code == 403
        analyst = Principal(
            uuid4(), "analyst@fixture.test", "analyst", "active", uuid4(), datetime.now(UTC)
        )
        app.dependency_overrides[get_current_user] = lambda: analyst
        response = client.get(path)
        assert response.status_code == 200, response.text
        detail = response.json()
        assert detail["model"]["status"] == "disabled"
        assert detail["provenance"]["first_durable_worker_observed_at"] is not None
        assert detail["provenance"]["broker_first_arrival_at"] is None
        assert len(detail["explanations"]) == 5
        assert detail["descriptive"]["statistics"]["support_30d"] == 0
        assert (
            client.get(
                "/api/v1/native-intelligence/observations/not-a-uuid/descriptive"
            ).status_code
            == 422
        )
    finally:
        app.dependency_overrides.clear()
    with Session(db) as session:
        with_observation = qualified_snapshot(session, target_id, cutoff=datetime.now(UTC))
        paged_observation = qualified_snapshot(
            session, target_id, cutoff=datetime.now(UTC), candidate_limit=1
        )
        without_observation = qualified_snapshot(
            session, target_id, cutoff=EventEnvelope.model_validate_json(first).occurred_at
        )
    assert with_observation["statistics"]["support_30d"] == 1
    assert paged_observation == with_observation
    assert with_observation["statistics"]["reference_support_30d"] == 1
    assert with_observation["candidate_events"] == 3
    assert without_observation["status"] == "partial_unavailable_history"
    assert without_observation["statistics"]["support_30d"] == 0
    assert without_observation["unavailable_committed_events"] == 2
    with Session(db) as session, session.begin():
        row = session.get(OutboxEvent, target_id)
        row.created_at = session.get(OutboxEvent, first_id).created_at
    with Session(db) as session:
        equal_time = qualified_snapshot(session, target_id, cutoff=datetime.now(UTC))
    assert equal_time["statistics"]["support_30d"] == 0
    with Session(db) as session, session.begin():
        session.get(OutboxEvent, target_id).created_at += timedelta(seconds=2)
    with Session(db) as session:
        assert (
            qualified_snapshot(session, target_id, cutoff=datetime.now(UTC))["statistics"][
                "support_30d"
            ]
            == 1
        )
    # Isolated engineering records with no committed transaction/journal must remain
    # explicitly unverifiable even when they span multiple history pages.
    with Session(db) as session, session.begin():
        first_row = session.get(OutboxEvent, first_id)
        for _ in range(501):
            session.add(
                OutboxEvent(
                    id=uuid4(),
                    aggregate_type=first_row.aggregate_type,
                    aggregate_id=uuid4(),
                    event_type="transaction.posted",
                    payload=first_row.payload,
                    created_at=first_row.created_at,
                    correlation_id=first_row.correlation_id,
                )
            )
    with Session(db) as session:
        large = qualified_snapshot(session, target_id, cutoff=datetime.now(UTC))
        assert large["candidate_events"] == 504
        assert large["unverifiable_committed_events"] == 501
        assert large["status"] == "partial_unverifiable_history"
        assert large["statistics"] == with_observation["statistics"]
    db.dispose()
