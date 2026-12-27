"""Pre-connection allowlist for fresh disposable integration schemas."""

import os
import json
import re
import subprocess
from collections.abc import Callable
from dataclasses import dataclass
from urllib.parse import urlsplit
from uuid import UUID

from sqlalchemy.engine import make_url


def validate_integration_url(url: str) -> str:
    if not url or any(
        os.environ.get(k) for k in ("PGHOSTADDR", "PGSERVICE", "PGSERVICEFILE", "PGOPTIONS")
    ):
        raise ValueError("isolated integration target required")
    try:
        parsed = make_url(url)
    except Exception:
        raise ValueError("isolated integration target required") from None
    options = parsed.query.get("options")
    prefix = "-csearch_path="
    if (
        parsed.drivername != "postgresql+psycopg"
        or parsed.host != "127.0.0.1"
        or parsed.port not in (None, 5432, 55461)
        or parsed.database != "finguard_test"
        or parsed.username != "fg_test_owner"
        or set(parsed.query) != {"options"}
        or not isinstance(options, str)
        or not options.startswith(prefix)
        or not re.fullmatch(r"finguard_04t_head_[0-9a-f]{10}", options[len(prefix) :])
    ):
        raise ValueError("isolated integration target required")
    return options[len(prefix) :]


def require_external_isolation() -> None:
    """No trusted local Redis/broker isolation verifier is currently available."""
    raise RuntimeError("external test service isolation is not independently verified")


def verify_batch56_redis(container_id: str) -> int:
    """Verify the owner-created disposable Redis container before socket access."""
    if not re.fullmatch(r"[0-9a-f]{64}", container_id or ""):
        raise ServiceIsolationError("invalid disposable Redis container identity")
    try:
        def inspect(*args):
            result = subprocess.run(
                ["docker", *args], capture_output=True, text=True, timeout=8, check=True
            )
            return json.loads(result.stdout)[0]

        container = inspect("inspect", container_id)
        network_name = container["HostConfig"]["NetworkMode"]
        network = inspect("network", "inspect", network_name)
        bindings = container["NetworkSettings"]["Ports"]["6379/tcp"]
        if (
            container["Id"] != container_id
            or not container["State"]["Running"]
            or not re.fullmatch(r"/finguard-b56-[0-9a-f]{12}", container["Name"])
            or not re.fullmatch(r"finguard-b56-[0-9a-f]{12}", network_name)
            or container["Image"]
            != "sha256:f4ed7d6732f9a5dcc6b64e2b347860b9f329334bfd4839a672f78cd981a8bba6"
            or container["Mounts"]
            or not 0 < container["HostConfig"]["Memory"] <= 256 * 1024 * 1024
            or len(bindings) != 1
            or bindings[0]["HostIp"] != "127.0.0.1"
            or set(network["Containers"]) != {container_id}
        ):
            raise ValueError
        port = int(bindings[0]["HostPort"])
        if not 1024 <= port <= 65535:
            raise ValueError
        return port
    except (subprocess.SubprocessError, OSError, KeyError, TypeError, ValueError, IndexError):
        raise ServiceIsolationError("disposable Redis identity not verified") from None


# The following contract is deliberately not wired to live fixtures: this repository
# does not yet have a trusted owner/OS attestation provider or read-only probe.


@dataclass(frozen=True)
class ServiceIdentity:
    service: str
    host: str
    port: int
    instance_id: str
    process_id: int
    dedicated: bool
    database: int | None = None


class ServiceIsolationError(RuntimeError):
    """A sanitized failure; inputs and probe exception messages are never exposed."""


def _endpoint(endpoint: str, service: str) -> tuple[str, int, int | None]:
    try:
        if service == "redis":
            parsed = urlsplit(endpoint)
            if (
                parsed.scheme != "redis"
                or parsed.query
                or parsed.fragment
                or parsed.username != "finguard_app"
            ):
                raise ValueError
            host, port = parsed.hostname, parsed.port or 6379
            if not re.fullmatch(r"/(?:0|[1-9][0-9]?)", parsed.path):
                raise ValueError
            database = int(parsed.path[1:])
        elif service == "kafka":
            match = re.fullmatch(r"(127\.0\.0\.1):([0-9]{1,5})", endpoint)
            if match is None:
                raise ValueError
            host, port, database = match.group(1), int(match.group(2)), None
        else:
            raise ValueError
        if host != "127.0.0.1" or not 1024 <= port <= 65535:
            raise ValueError
        return host, port, database
    except Exception:
        raise ServiceIsolationError("invalid local test endpoint") from None


def verify_service_isolation(
    *,
    service: str,
    endpoint: str,
    scope: str,
    group: str | None,
    opted_in: bool,
    anchor: ServiceIdentity | None,
    probe: Callable[[str, int], ServiceIdentity],
) -> ServiceIdentity:
    """Compare a read-only probe with an independently trusted dedicated identity.

    The caller must obtain `anchor` outside untrusted endpoint configuration;
    a self-declared environment variable is not an attestation. This pure contract
    does not establish a real host's ownership or start a service.
    """
    if opted_in is not True or anchor is None:
        raise ServiceIsolationError("independent test isolation is required")
    host, port, database = _endpoint(endpoint, service)
    if service == "redis":
        parts = scope.split(":")
        if (
            len(parts) != 4
            or parts[:2] != ["finguard", "features"]
            or parts[2] not in {"test", "consumer-test", "preflight", "kafka-live", "poison"}
        ):
            raise ServiceIsolationError("invalid isolated test namespace")
        try:
            if str(UUID(parts[3])) != parts[3].lower():
                raise ValueError
        except Exception:
            raise ServiceIsolationError("invalid isolated test namespace") from None
        if group is not None:
            raise ServiceIsolationError("invalid test group")
    elif service == "kafka":
        if (
            scope != "finguard.integration.events"
            or not isinstance(group, str)
            or not re.fullmatch(r"finguard-kafka-[a-z0-9-]{1,80}", group)
        ):
            raise ServiceIsolationError("invalid isolated test topic or group")
    else:
        raise ServiceIsolationError("unsupported test service")
    if (
        anchor.service != service
        or anchor.host != host
        or anchor.port != port
        or anchor.database != database
        or anchor.dedicated is not True
        or type(anchor.process_id) is not int
        or anchor.process_id <= 0
        or not re.fullmatch(r"[A-Za-z0-9_-]{8,64}", anchor.instance_id)
    ):
        raise ServiceIsolationError("independent test identity mismatch")
    if service == "redis" and not re.fullmatch(r"[0-9a-f]{40}", anchor.instance_id):
        raise ServiceIsolationError("independent test identity mismatch")
    if service == "kafka" and not re.fullmatch(r"[A-Za-z0-9_-]{16,64}", anchor.instance_id):
        raise ServiceIsolationError("independent test identity mismatch")
    try:
        observed = probe(host, port)
    except Exception:
        raise ServiceIsolationError("service identity probe failed") from None
    if not isinstance(observed, ServiceIdentity) or observed != anchor:
        raise ServiceIsolationError("observed test identity mismatch")
    return observed
