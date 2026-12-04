"""Producer error codes map to one Host and one Queue outcome each.

Contract 1.3 defines the producer error codes; the Docker Host parses the
envelope error once and maps each code to a Host outcome (status reads,
Offline Reads, mutations) and to a Queue outcome (``queue list``).
"""

from __future__ import annotations

import json

import pytest

from agent_operator_contract import client as contract_client
from agent_operator_contract import documents
from agent_orchestrator.docker_host import DockerContractHost
from agent_orchestrator.host import (
    HostError,
    QueueUnavailableError,
    QueueUnsupportedError,
)

REPO = "example-owner/example-repo"

HOST_OUTCOME: dict[str, str] = {
    "rejected": "rejected",
    "repository_mismatch": "rejected",
    "payload_mismatch": "rejected",
    "invalid_argument": "rejected",
    "usage": "rejected",
    "unsupported": "incompatible",
    "contract_mismatch": "incompatible",
    "not_found": "rejected",
    "agent_unreachable": "unavailable",
    "internal": "unavailable",
    "unavailable": "unavailable",
}

QUEUE_UNSUPPORTED: frozenset[str] = frozenset({"unsupported"})


def _instance() -> contract_client.Instance:
    """Build one running Worker for the mocked discovery."""
    return contract_client.Instance(
        name="alpha",
        container_id="cid-alpha",
        backend="coding-agent",
        contract="1",
        exec_user="agent",
        state="running",
    )


def _with_instance(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make discovery return exactly one running Worker."""
    fleet = contract_client.Fleet(instances=(_instance(),), duplicates=frozenset())
    monkeypatch.setattr(
        contract_client, "discover", lambda docker, timeout=10.0: fleet
    )


def _error_result(code: str) -> contract_client.ExecResult:
    """Build an ``ok:false`` ExecResult for one producer error code."""
    table = documents.error_table()
    entry = table[code]
    assert isinstance(entry, dict)
    exit_code = int(entry["exit_code"])
    retryable = bool(entry["retryable"])
    details: dict[str, object] = {}
    if code == "contract_mismatch":
        details = {"supported": [1]}
    elif code == "unavailable":
        details = {"reason": "tracker_unreachable"}
    elif code == "unsupported":
        details = {"capability": "queue"}
    doc: dict[str, object] = {
        "contract": "1.3",
        "ok": False,
        "error": {
            "code": code,
            "message": f"probe {code}",
            "retryable": retryable,
            "details": details,
        },
    }
    return contract_client.ExecResult(
        exit_code=exit_code, stdout=(json.dumps(doc) + "\n").encode(), stderr=b""
    )


def _identity_result() -> contract_client.ExecResult:
    """Build a successful ``identity`` reply advertising ``queue``."""
    doc: dict[str, object] = {
        "contract": "1.3",
        "ok": True,
        "result": {
            "agent_version": "0.9.0",
            "backend": "coding-agent",
            "capabilities": ["queue"],
            "contract": {"major": 1, "minor": 3},
            "mode": "online",
            "process_started_at": "2026-11-06T08:00:00Z",
            "repository": REPO,
        },
    }
    return contract_client.ExecResult(
        exit_code=0, stdout=(json.dumps(doc) + "\n").encode(), stderr=b""
    )


def test_every_contract_error_code_has_a_host_outcome() -> None:
    """The Host table lists exactly the contract 1.3 error codes."""
    assert set(HOST_OUTCOME) == set(documents.error_table().keys())


@pytest.mark.parametrize("code", sorted(documents.error_table().keys()))
def test_status_read_maps_each_error_code(
    monkeypatch: pytest.MonkeyPatch, code: str
) -> None:
    """Each producer error code maps to one Host outcome on status reads."""
    _with_instance(monkeypatch)
    reply = _error_result(code)
    monkeypatch.setattr(
        contract_client,
        "invoke",
        lambda docker, instance, argv, timeout=10.0: reply,
    )
    host = DockerContractHost(docker="docker")

    with pytest.raises(HostError) as excinfo:
        host.read_status("cid-alpha")

    assert excinfo.value.outcome == HOST_OUTCOME[code]


@pytest.mark.parametrize("code", sorted(documents.error_table().keys()))
def test_queue_list_maps_each_error_code(
    monkeypatch: pytest.MonkeyPatch, code: str
) -> None:
    """Each producer error code maps to one Queue outcome for ``queue list``."""
    _with_instance(monkeypatch)
    identity = _identity_result()
    reply = _error_result(code)

    def _fake_invoke(
        docker: str,
        instance: contract_client.Instance,
        argv: list[str],
        timeout: float = 10.0,
        context: str | None = None,
    ) -> contract_client.ExecResult:
        if argv == ["identity"]:
            return identity
        return reply

    monkeypatch.setattr(contract_client, "invoke", _fake_invoke)
    host = DockerContractHost(docker="docker")

    if code in QUEUE_UNSUPPORTED:
        with pytest.raises(QueueUnsupportedError):
            host.read_queue("cid-alpha")
    else:
        with pytest.raises(QueueUnavailableError):
            host.read_queue("cid-alpha")
