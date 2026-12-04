"""Queue Count unavailable reasons: producer kept, host distinct, logged."""

from __future__ import annotations

import json
from datetime import datetime, timezone

import pytest

from agent_operator_contract import client as contract_client
from agent_operator_contract import documents
from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.docker_host import DockerContractHost
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import (
    DiscoveredContainer,
    QueueItem,
    QueueUnavailableError,
)
from agent_orchestrator.operation_log import format_entry_text
from agent_orchestrator.state_store import StateStore

REPO = "example-owner/example-repo"


def _instance(container_id: str, *, state: str) -> contract_client.Instance:
    """Build one discovered Worker for the mocked discovery."""
    return contract_client.Instance(
        name="alpha",
        container_id=container_id,
        backend="coding-agent",
        contract="1",
        exec_user="agent",
        state=state,
    )


def _with_fleet(
    monkeypatch: pytest.MonkeyPatch, instance: contract_client.Instance
) -> None:
    """Make discovery return exactly one instance."""
    fleet = contract_client.Fleet(instances=(instance,), duplicates=frozenset())
    monkeypatch.setattr(
        contract_client, "discover", lambda docker, timeout=10.0: fleet
    )


def _identity(
    capabilities: list[str], *, mode: str = "online"
) -> contract_client.ExecResult:
    """Build an `identity` reply advertising the given capabilities."""
    doc = {
        "contract": "1.3",
        "ok": True,
        "result": {
            "agent_version": "0.9.0",
            "backend": "coding-agent",
            "capabilities": capabilities,
            "contract": {"major": 1, "minor": 3},
            "mode": mode,
            "process_started_at": "2026-11-06T08:00:00Z",
            "repository": REPO,
        },
    }
    return contract_client.ExecResult(
        exit_code=0, stdout=(json.dumps(doc) + "\n").encode(), stderr=b""
    )


def _unavailable_reply(reason: str) -> contract_client.ExecResult:
    """Build a producer `unavailable` reply with the given details.reason."""
    doc = {
        "contract": "1.3",
        "ok": False,
        "error": {
            "code": "unavailable",
            "details": {"reason": reason},
            "message": f"tracker trouble: {reason}",
            "retryable": True,
        },
    }
    return contract_client.ExecResult(
        exit_code=8, stdout=(json.dumps(doc) + "\n").encode(), stderr=b""
    )


def _rejected_instance_running_reply() -> contract_client.ExecResult:
    """Build a Probe `rejected` reply for a live engine on the volume."""
    doc = {
        "contract": "1.3",
        "ok": False,
        "error": {
            "code": "rejected",
            "details": {"reason": "instance_running"},
            "message": "a live engine holds the volume; refusing the probe",
            "retryable": False,
        },
    }
    return contract_client.ExecResult(
        exit_code=1, stdout=(json.dumps(doc) + "\n").encode(), stderr=b""
    )


def _online_with(
    monkeypatch: pytest.MonkeyPatch, queue_reply: contract_client.ExecResult
) -> None:
    """Serve `identity` plus the given `queue list` reply online."""
    _with_fleet(monkeypatch, _instance("cid-alpha", state="running"))

    def _fake_invoke(
        docker: str,
        instance: contract_client.Instance,
        argv: list[str],
        timeout: float = 10.0,
        context: str | None = None,
    ) -> contract_client.ExecResult:
        if argv == ["identity"]:
            return _identity(["queue"])
        return queue_reply

    monkeypatch.setattr(contract_client, "invoke", _fake_invoke)


def test_producer_tracker_unreachable_reason_is_kept(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The tracker outage reason survives the Docker Host mapping."""
    doc = documents.load_fixture("queue-list-unavailable")
    reply = contract_client.ExecResult(
        exit_code=int(doc["exit_code"]),
        stdout=str(doc["stdout"]).encode(),
        stderr=b"",
    )
    _online_with(monkeypatch, reply)
    host = DockerContractHost(docker="docker")

    with pytest.raises(QueueUnavailableError) as excinfo:
        host.read_queue("cid-alpha")

    assert excinfo.value.reason == "tracker_unreachable"


def test_producer_credentials_missing_and_rate_limited_are_kept(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each contract `unavailable` reply keeps its own details.reason."""
    for expected in ("credentials_missing", "rate_limited"):
        _online_with(monkeypatch, _unavailable_reply(expected))
        host = DockerContractHost(docker="docker")

        with pytest.raises(QueueUnavailableError) as excinfo:
            host.read_queue("cid-alpha")

        assert excinfo.value.reason == expected


def test_probe_rejected_instance_running_has_own_reason(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A live engine found by the Probe is `instance_running`, not generic."""
    _online_with(monkeypatch, _rejected_instance_running_reply())
    host = DockerContractHost(docker="docker")

    with pytest.raises(QueueUnavailableError) as excinfo:
        host.read_queue("cid-alpha")

    assert excinfo.value.reason == "instance_running"


def test_online_timeout_and_docker_have_distinct_reasons(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A Probe timeout and a Docker failure never share a reason."""
    _with_fleet(monkeypatch, _instance("cid-alpha", state="running"))

    def _fake_identity(
        docker: str,
        instance: contract_client.Instance,
        argv: list[str],
        timeout: float = 10.0,
        context: str | None = None,
    ) -> contract_client.ExecResult:
        return _identity(["queue"])

    monkeypatch.setattr(contract_client, "invoke", _fake_identity)
    host = DockerContractHost(docker="docker")

    def _raise_timeout(
        docker: str,
        instance: contract_client.Instance,
        argv: list[str],
        timeout: float = 10.0,
        context: str | None = None,
    ) -> contract_client.ExecResult:
        raise contract_client.ExecFailedError("timed out after 30.0s")

    monkeypatch.setattr(contract_client, "invoke", _raise_timeout)
    # Identity still succeeds; only `queue list` times out via the second
    # invoke mock below, so restore identity handling for the first call.
    calls: list[list[str]] = []

    def _timeout_on_queue(
        docker: str,
        instance: contract_client.Instance,
        argv: list[str],
        timeout: float = 10.0,
        context: str | None = None,
    ) -> contract_client.ExecResult:
        calls.append(list(argv))
        if argv == ["identity"]:
            return _identity(["queue"])
        raise contract_client.ExecFailedError("timed out after 30.0s")

    monkeypatch.setattr(contract_client, "invoke", _timeout_on_queue)
    with pytest.raises(QueueUnavailableError) as timeout_info:
        host.read_queue("cid-alpha")
    assert timeout_info.value.reason == "timeout"

    def _docker_failure(
        docker: str,
        instance: contract_client.Instance,
        argv: list[str],
        timeout: float = 10.0,
        context: str | None = None,
    ) -> contract_client.ExecResult:
        if argv == ["identity"]:
            return _identity(["queue"])
        raise contract_client.DockerUnavailableError("daemon did not answer")

    monkeypatch.setattr(contract_client, "invoke", _docker_failure)
    with pytest.raises(QueueUnavailableError) as docker_info:
        host.read_queue("cid-alpha")
    assert docker_info.value.reason == "docker"
    assert timeout_info.value.reason != docker_info.value.reason


def utc() -> datetime:
    """Return a fixed UTC morning for queue-reason fixtures."""
    return datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)


def stopped_container(worker_name: str) -> DiscoveredContainer:
    """Return a stopped container fixture with the queue capability."""
    return DiscoveredContainer(
        container_id=f"c-{worker_name}",
        worker_name=worker_name,
        engine="engine-a",
        docker_state="stopped",
        capabilities=("queue",),
    )


def make_core(host: FakeHost) -> OrchestratorCore:
    """Build a core on the Fake Host with a fixed clock."""
    store = StateStore(None, clock=lambda: utc())
    core = OrchestratorCore(host, store)
    core.cycle()
    return core


def test_probe_log_records_tracker_reason_and_display_shows_it() -> None:
    """RUN logs the kept reason and shows it with the unknown Queue Count."""
    host = FakeHost([stopped_container("alpha")])
    host.set_queue_unavailable("alpha", True, reason="tracker_unreachable")
    core = make_core(host)
    core.set_selected("alpha", True)

    core.cycle()
    core.cycle()

    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["alpha"].queue_count is None
    assert rows["alpha"].queue_display == "unknown (tracker_unreachable)"
    assert "0" not in rows["alpha"].queue_display
    probes = [e for e in core.operation_entries() if e.action == "probe"]
    assert len(probes) == 1
    assert probes[0].outcome == "unavailable"
    assert probes[0].reason["reason"] == "tracker_unreachable"
    assert "tracker_unreachable" in format_entry_text(probes[0])


def test_instance_running_timeout_and_docker_are_distinct() -> None:
    """Host-side causes each have their own reason, never a zero count."""
    host = FakeHost(
        [
            stopped_container("running"),
            stopped_container("slow"),
            stopped_container("broken"),
        ]
    )
    host.set_queue_unavailable("running", True, reason="instance_running")
    host.set_queue_unavailable("slow", True, reason="timeout")
    host.set_queue_unavailable("broken", True, reason="docker")
    core = make_core(host)
    for name in ("running", "slow", "broken"):
        core.set_selected(name, True)

    for _ in range(6):
        core.cycle()

    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["running"].queue_display == "unknown (instance_running)"
    assert rows["slow"].queue_display == "unknown (timeout)"
    assert rows["broken"].queue_display == "unknown (docker)"
    for name in ("running", "slow", "broken"):
        assert rows[name].queue_count is None
        assert "0" not in rows[name].queue_display
    reasons = {
        e.worker_name: e.reason.get("reason")
        for e in core.operation_entries()
        if e.action == "probe"
    }
    assert reasons["running"] == "instance_running"
    assert reasons["slow"] == "timeout"
    assert reasons["broken"] == "docker"


def test_unknown_producer_reason_is_shown_as_unknown() -> None:
    """A reason this version does not know is kept but shown as unknown."""
    host = FakeHost([stopped_container("alpha")])
    host.set_queue_unavailable("alpha", True, reason="bogus_future_reason")
    core = make_core(host)
    core.set_selected("alpha", True)

    core.cycle()
    core.cycle()

    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["alpha"].queue_count is None
    assert rows["alpha"].queue_display == "unknown (unknown)"
    assert rows["alpha"].queue_unknown_reason == "unknown"
    probes = [e for e in core.operation_entries() if e.action == "probe"]
    assert probes[0].reason["reason"] == "bogus_future_reason"


def test_native_reason_is_kept_and_shown() -> None:
    """Engine `native.<name>` reasons are kept, never collapsed to zero."""
    host = FakeHost([stopped_container("alpha")])
    host.set_queue_unavailable("alpha", True, reason="native.tracker_maintenance")
    core = make_core(host)
    core.set_selected("alpha", True)

    core.cycle()
    core.cycle()

    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["alpha"].queue_count is None
    assert rows["alpha"].queue_display == "unknown (native.tracker_maintenance)"
