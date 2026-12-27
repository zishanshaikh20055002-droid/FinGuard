"""Injected service identity probes: no network, real Redis or Kafka."""

from dataclasses import replace
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from backend.tests.integration.service_safety import (
    ServiceIdentity,
    ServiceIsolationError,
    verify_service_isolation,
)

REDIS_URL = "redis://finguard_app:synthetic-only@127.0.0.1:6379/0"
REDIS_SCOPE = f"finguard:features:test:{uuid4()}"
REDIS = ServiceIdentity("redis", "127.0.0.1", 6379, "a" * 40, 123, True, 0)
KAFKA = ServiceIdentity("kafka", "127.0.0.1", 9092, "testcluster1234567890", 234, True)


def redis_check(*, endpoint=REDIS_URL, scope=REDIS_SCOPE, opt=True, anchor=REDIS, probe=None):
    return verify_service_isolation(
        service="redis",
        endpoint=endpoint,
        scope=scope,
        group=None,
        opted_in=opt,
        anchor=anchor,
        probe=probe or (lambda *_: REDIS),
    )


def kafka_check(
    *,
    endpoint="127.0.0.1:9092",
    scope="finguard.integration.events",
    group="finguard-kafka-test-123",
    opt=True,
    anchor=KAFKA,
    probe=None,
):
    return verify_service_isolation(
        service="kafka",
        endpoint=endpoint,
        scope=scope,
        group=group,
        opted_in=opt,
        anchor=anchor,
        probe=probe or (lambda *_: KAFKA),
    )


@pytest.mark.parametrize("opt,anchor", [(False, REDIS), (True, None)])
def test_missing_opt_in_or_trusted_anchor_never_probes(opt, anchor):
    probe = MagicMock(side_effect=AssertionError("probe reached"))
    with pytest.raises(ServiceIsolationError):
        redis_check(opt=opt, anchor=anchor, probe=probe)
    probe.assert_not_called()


@pytest.mark.parametrize(
    "endpoint,scope",
    [
        ("redis://finguard_app:synthetic-only@192.0.2.1:6379/0", REDIS_SCOPE),
        ("redis://other:synthetic-only@127.0.0.1:6379/0", REDIS_SCOPE),
        (REDIS_URL + "?host=other", REDIS_SCOPE),
        (REDIS_URL, "production:namespace"),
        (REDIS_URL, "finguard:features:test:not-a-uuid"),
    ],
)
def test_unsafe_redis_configuration_never_probes(endpoint, scope):
    probe = MagicMock(side_effect=AssertionError("probe reached"))
    with pytest.raises(ServiceIsolationError):
        redis_check(endpoint=endpoint, scope=scope, probe=probe)
    probe.assert_not_called()


@pytest.mark.parametrize(
    "scope,group",
    [
        ("production.events", "finguard-kafka-test-123"),
        ("finguard.integration.events", "production-group"),
    ],
)
def test_unsafe_kafka_scope_never_probes(scope, group):
    probe = MagicMock(side_effect=AssertionError("probe reached"))
    with pytest.raises(ServiceIsolationError):
        kafka_check(scope=scope, group=group, probe=probe)
    probe.assert_not_called()


def test_shared_service_and_wrong_endpoint_rejected_before_probe():
    probe = MagicMock(side_effect=AssertionError("probe reached"))
    with pytest.raises(ServiceIsolationError):
        redis_check(anchor=replace(REDIS, dedicated=False), probe=probe)
    with pytest.raises(ServiceIsolationError):
        kafka_check(anchor=replace(KAFKA, port=9093), probe=probe)
    probe.assert_not_called()


@pytest.mark.parametrize("check,identity", [(redis_check, REDIS), (kafka_check, KAFKA)])
def test_wrong_observed_identity_and_failed_probe_fail_closed(check, identity, capsys):
    with pytest.raises(ServiceIsolationError, match="identity mismatch"):
        check(probe=lambda *_: replace(identity, process_id=identity.process_id + 1))

    def failed(*_):
        raise RuntimeError("synthetic-sensitive-marker")

    with pytest.raises(ServiceIsolationError, match="probe failed") as exc:
        check(probe=failed)
    assert "synthetic-sensitive-marker" not in str(exc.value) + str(capsys.readouterr())


@pytest.mark.parametrize("check,identity", [(redis_check, REDIS), (kafka_check, KAFKA)])
def test_valid_injected_identity_allows_only_post_verification_factory(check, identity):
    steps = []

    def probe(host, port):
        steps.append("probe")
        return identity

    def initialize():
        steps.append("initialize")

    assert check(probe=probe) == identity
    initialize()
    assert steps == ["probe", "initialize"]


def test_rejected_configuration_does_not_initialize_or_expose_credentials(capsys):
    initialize = MagicMock()
    with pytest.raises(ServiceIsolationError) as exc:
        redis_check(endpoint="redis://finguard_app:synthetic-only@192.0.2.1:6379/0")
        initialize()
    initialize.assert_not_called()
    assert "synthetic-only" not in str(exc.value) + str(capsys.readouterr())
