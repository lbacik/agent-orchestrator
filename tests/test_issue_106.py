"""Sealed historical Attempts never block RUN (issue #106)."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import datetime, timedelta, timezone

import pytest

from agent_operator_contract import client as contract_client
from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.docker_host import DockerContractHost
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer, QueueItem
from agent_orchestrator.state_store import StateStore
from tests.conftest import make_instance, mock_discovery
from tests.run_safety import assert_run_safety


def utc(hour: int = 12, minute: int = 0) -> datetime:
    """Return a fixed UTC morning for RUN fixtures."""
    return datetime(2026, 12, 2, hour, minute, tzinfo=timezone.utc)


def make_clock(start: datetime) -> tuple[list[datetime], Callable[[], datetime]]:
    """Return a mutable injected clock starting at `start`."""
    current: list[datetime] = [start]

    def clock() -> datetime:
        return current[0]

    return current, clock


def stopped(name: str) -> DiscoveredContainer:
    """Return a stopped container fixture with the queue capability."""
    return DiscoveredContainer(
        container_id=f"c-{name}",
        worker_name=name,
        engine="engine-a",
        docker_state="stopped",
        capabilities=("queue",),
    )


def make_core(
    host: FakeHost, start: datetime
) -> tuple[OrchestratorCore, list[datetime]]:
    """Build a core on the Fake Host with an injected clock."""
    current, clock = make_clock(start)
    store = StateStore(None, clock=clock)
    core = OrchestratorCore(host, store)
    core.cycle()
    return core, current


def _host_with_instance(
    monkeypatch: pytest.MonkeyPatch,
    instance: contract_client.Instance,
) -> DockerContractHost:
    """Build a host whose discovery returns one instance."""
    mock_discovery(monkeypatch, instance)
    return DockerContractHost(docker="docker")


def _offline_target(
    monkeypatch: pytest.MonkeyPatch, reply: contract_client.ExecResult
) -> None:
    """Serve one offline `status` reply for any stopped Worker."""

    def _fake_offline(
        docker: str,
        target: contract_client.OfflineTarget,
        argv: list[str],
        timeout: float = 10.0,
    ) -> contract_client.ExecResult:
        assert argv == ["status"]
        return reply

    monkeypatch.setattr(
        contract_client,
        "inspect_offline_target",
        lambda docker, instance, timeout=10.0: contract_client.OfflineTarget(
            image="img", mounts=(), exec_user="agent"
        ),
    )
    monkeypatch.setattr(contract_client, "invoke_offline", _fake_offline)


def _status_reply(
    *, last_attention: bool, last_sealed: bool, last_sealed_at: str | None = None
) -> contract_client.ExecResult:
    """Build an offline status whose last_finished carries sealed/attention."""
    sealed_at: str | None = None
    if last_sealed:
        sealed_at = last_sealed_at or "2026-11-06T08:45:01Z"
    doc = {
        "contract": "1.0",
        "ok": True,
        "result": {
            "generated_at": "2026-11-06T10:00:00Z",
            "identity": {
                "agent_version": "0.9.0",
                "backend": "coding-agent",
                "capabilities": ["next-issue"],
                "contract": {"major": 1, "minor": 0},
                "mode": "offline",
                "process_started_at": None,
                "repository": "example-owner/example-repo",
            },
            "instance": {
                "last_halt": None,
                "observed_at": "2026-11-06T10:00:00Z",
                "startup_check": None,
                "state": "stopped",
            },
            "intake": {
                "observed_at": "2026-11-06T10:00:00Z",
                "pending_stop": None,
                "priority": None,
                "state": "open",
                "stop_plan": None,
            },
            "current_attempt": None,
            "last_finished": {
                "attempt_id": "#41/1",
                "attention_required": last_attention,
                "delivery": None,
                "finished_at": "2026-11-06T08:44:52Z",
                "issue": {"number": 41, "title": "t"},
                "lifecycle_state": "finished",
                "outcome": None,
                "sealed": last_sealed,
                "sealed_at": sealed_at,
                "started_at": "2026-11-06T08:01:10Z",
            },
            "recent_commands": [],
            "recent_events": [],
            "truncated": False,
        },
    }
    return contract_client.ExecResult(
        exit_code=0, stdout=(json.dumps(doc) + "\n").encode(), stderr=b""
    )


def test_sealed_historical_archive_does_not_block_probe_and_start() -> None:
    """A sealed historical attention entry leaves the Gate clear for RUN."""
    host = FakeHost([stopped("solo")])
    host.set_queue_items("solo", [QueueItem("org/repo", 2)])
    core, current = make_core(host, utc())
    core.set_selected("solo", True)
    core.set_running_limit(1)
    core.set_run_enabled(True)
    # Newest finished successfully, older sealed entry still needs attention.
    host.set_attempts_list(
        "solo",
        [
            {
                "attempt_id": "att-new",
                "finished": True,
                "attention_required": False,
                "sealed": True,
            },
            {
                "attempt_id": "att-old",
                "finished": True,
                "attention_required": True,
                "sealed": True,
            },
        ],
    )
    current[0] = utc() + timedelta(seconds=121)
    for _ in range(6):
        core.cycle()
        if host.start_calls:
            break

    assert host.probe_start_counts.get("c-solo", 0) >= 1
    assert host.start_calls == ["c-solo"]
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["solo"].status_headline != "Needs attention"
    assert_run_safety(core, host)


def test_genuine_unsealed_retained_archive_still_blocks_start() -> None:
    """An unsealed attention entry still holds a stopped Worker for RUN."""
    host = FakeHost([stopped("solo")])
    host.set_queue_items("solo", [QueueItem("org/repo", 3)])
    core, current = make_core(host, utc())
    core.set_selected("solo", True)
    core.set_running_limit(1)
    core.set_run_enabled(True)
    host.set_attempts_list(
        "solo",
        [
            {
                "attempt_id": "att-9",
                "finished": True,
                "attention_required": True,
                "sealed": False,
            },
        ],
    )
    current[0] = utc() + timedelta(seconds=121)
    core.cycle()
    core.cycle()

    assert host.start_calls == []
    assert host.probe_start_counts.get("c-solo", 0) == 0
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["solo"].status_headline == "Needs attention"
    skips = [
        e
        for e in core.operation_entries()
        if e.action == "skip" and e.reason.get("code") == "needs-attention"
    ]
    assert skips != []
    assert any(e.reason.get("reason") == "retained-attempt" for e in skips)
    assert_run_safety(core, host)


def test_sealed_last_finished_is_not_a_retained_attempt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Offline status with sealed last_finished attention is not retained."""
    host = _host_with_instance(
        monkeypatch, make_instance("beta", "cid-beta", state="exited")
    )
    _offline_target(
        monkeypatch, _status_reply(last_attention=True, last_sealed=True)
    )

    status = host.read_status("cid-beta")

    assert status.has_retained_attempt is False


def test_unsealed_last_finished_attention_is_a_retained_attempt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Offline status with unsealed last_finished attention stays retained."""
    host = _host_with_instance(
        monkeypatch, make_instance("beta", "cid-beta", state="exited")
    )
    _offline_target(
        monkeypatch, _status_reply(last_attention=True, last_sealed=False)
    )

    status = host.read_status("cid-beta")

    assert status.has_retained_attempt is True


def test_discover_maps_created_to_stopped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Docker `created` after recreation with the same volume is stopped."""
    mock_discovery(
        monkeypatch, make_instance("alpha", "cid-alpha", state="created")
    )
    host = DockerContractHost(docker="docker")

    rows = host.discover()

    assert len(rows) == 1
    assert rows[0].worker_name == "alpha"
    assert rows[0].docker_state == "stopped"
