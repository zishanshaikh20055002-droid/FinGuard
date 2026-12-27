"""Historical integration entrypoints reject unverified service targets."""

from unittest.mock import Mock

import pytest
from backend.tests.integration import (
    test_native_intelligence_04o as kafka_old,
)
from backend.tests.integration import (
    test_native_intelligence_04o_r1 as kafka_r1,
)
from backend.tests.integration import (
    test_ordering_04s_r1 as ordering,
)
from backend.tests.integration import (
    test_statistical_adapter_04q_r1 as statistical,
)
from backend.tests.integration import (
    test_worker_heartbeat_04u as heartbeat,
)


@pytest.mark.parametrize(
    "module, env, entry",
    [
        (
            ordering,
            "FINGUARD_04S_R1_TEST_DATABASE_URL",
            "test_service_events_out_of_order_equal_time_and_replay",
        ),
        (
            statistical,
            "FINGUARD_04Q_R1_TEST_DATABASE_URL",
            "test_verified_history_cutoff_and_strict_past",
        ),
    ],
)
def test_bad_historical_url_rejected_before_engine(monkeypatch, module, env, entry):
    monkeypatch.setenv(env, "postgresql+psycopg://other@remote.invalid/production")
    engine = Mock(side_effect=AssertionError("must not connect"))
    monkeypatch.setattr(module, "create_engine", engine)
    with pytest.raises(ValueError, match="verified disposable"):
        getattr(module, entry)()
    engine.assert_not_called()


@pytest.mark.parametrize(
    "module, env, entry",
    [
        (kafka_old, "FINGUARD_04O_DATABASE_URL", "test_native_kafka_database_commit_before_offset"),
        (
            kafka_r1,
            "FINGUARD_04O_R1_DATABASE_URL",
            "test_cross_partition_same_account_late_and_rebalance",
        ),
    ],
)
def test_unverified_broker_blocks_before_database_or_broker(monkeypatch, module, env, entry):
    monkeypatch.setenv(env, "postgresql+psycopg://other@remote.invalid/production")
    engine = Mock(side_effect=AssertionError("must not connect"))
    producer = Mock(side_effect=AssertionError("must not reach broker"))
    monkeypatch.setattr(module, "create_engine", engine)
    monkeypatch.setattr(module, "Producer", producer)
    with pytest.raises(pytest.skip.Exception, match="broker isolation"):
        getattr(module, entry)()
    engine.assert_not_called()
    producer.assert_not_called()


@pytest.mark.parametrize(
    "entry",
    ["test_owned_worker_poll_progress_and_crash_staleness", "test_worker_default_does_not_emit"],
)
def test_unattested_worker_is_never_launched(monkeypatch, entry):
    monkeypatch.setenv(
        "FINGUARD_04N_TEST_DATABASE_URL", "postgresql+psycopg://other@remote.invalid/production"
    )
    engine = Mock(side_effect=AssertionError("must not connect"))
    process = Mock(side_effect=AssertionError("must not start worker"))
    monkeypatch.setattr(heartbeat, "create_engine", engine)
    monkeypatch.setattr(heartbeat.subprocess, "Popen", process)
    with pytest.raises(ValueError, match="verified disposable"):
        getattr(heartbeat, entry)()
    engine.assert_not_called()
    process.assert_not_called()
