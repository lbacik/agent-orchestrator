"""Early-exit backoff while RUN was off (issue #102)."""

import json
import subprocess
from collections.abc import Callable
from datetime import datetime, timedelta, timezone

import pytest

from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.docker_host import DockerContractHost, _parse_docker_time
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer, QueueItem
from agent_orchestrator.state_store import StateStore
from tests.conftest import make_instance, mock_discovery


def utc(hour: int = 12, minute: int = 0) -> datetime:
    """Return a fixed UTC morning for fixtures."""
    return datetime(2026, 12, 2, hour, minute, tzinfo=timezone.utc)


def make_clock(start: datetime) -> tuple[list[datetime], Callable[[], datetime]]:
    """Return a mutable injected clock starting at `start`."""
    current: list[datetime] = [start]

    def clock() -> datetime:
        return current[0]

    return current, clock


def running(name: str) -> DiscoveredContainer:
    """Return a running container fixture."""
    return DiscoveredContainer(
        container_id=f"c-{name}",
        worker_name=name,
        engine="engine-a",
        docker_state="running",
        capabilities=("queue",),
    )


def stopped(
    name: str,
    *,
    exit_code: int | None = None,
    exit_error: str | None = None,
    started_at: datetime | None = None,
    finished_at: datetime | None = None,
) -> DiscoveredContainer:
    """Return a stopped container fixture with exit details."""
    return DiscoveredContainer(
        container_id=f"c-{name}",
        worker_name=name,
        engine="engine-a",
        docker_state="stopped",
        capabilities=("queue",),
        exit_code=exit_code,
        exit_error=exit_error,
        started_at=started_at,
        finished_at=finished_at,
    )


def make_core(
    host: FakeHost, start: datetime
) -> tuple[OrchestratorCore, StateStore, list[datetime]]:
    """Build a core on the Fake Host with an injected clock."""
    current, clock = make_clock(start)
    store = StateStore(None, clock=clock)
    core = OrchestratorCore(host, store)
    core.cycle()
    return core, store, current


def test_exit_while_run_off_is_not_judged_when_run_comes_on() -> None:
    """A deliberate operator stop while RUN is off never enters backoff."""
    start = utc()
    host = FakeHost([stopped("alpha")])
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
    core, _store, current = make_core(host, start)
    core.set_selected("alpha", True)
    core.set_running_limit(1)
    # RUN is off: operator starts the Worker outside RUN.
    assert core.run_enabled is False
    host.remove_container("c-alpha")
    host.add_container(running("alpha"))
    current[0] = start + timedelta(seconds=5)
    core.cycle()
    # Operator stops it while RUN is still off (non-zero to isolate the
    # stale-exit rule from the clean-exit rule).
    host.simulate_exit("c-alpha", exit_code=1, error="stopped by operator")
    current[0] = start + timedelta(seconds=11)
    core.cycle()
    # RUN comes on within 2 minutes of the start: no backoff.
    core.set_run_enabled(True)
    current[0] = start + timedelta(seconds=19)
    core.cycle()
    settings = core._store.get_worker("alpha")
    assert settings is not None
    assert settings.backoff_until is None
    assert settings.backoff_failures == 0
    exits = [
        e
        for e in core.operation_entries()
        if e.source == "run" and e.action == "exit" and e.outcome == "failed"
    ]
    assert exits == []


def test_run_seconds_uses_finished_at_not_observation_time() -> None:
    """The logged run time ends at the container exit, not at observation."""
    start = utc()
    host = FakeHost([running("alpha")])
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
    core, _store, current = make_core(host, start)
    core.set_selected("alpha", True)
    core.set_running_limit(1)
    core.set_run_enabled(True)
    core.cycle()
    host.remove_container("c-alpha")
    host.add_container(running("alpha"))
    core.cycle()
    # Actual run: 6 s from start to exit, observed 19 s after start.
    started_at = start + timedelta(seconds=5)
    finished_at = start + timedelta(seconds=11)
    host.remove_container("c-alpha")
    host.add_container(
        stopped(
            "alpha",
            exit_code=1,
            exit_error="crashed fast",
            started_at=started_at,
            finished_at=finished_at,
        )
    )
    current[0] = start + timedelta(seconds=24)
    core.cycle()
    exits = [
        e
        for e in core.operation_entries()
        if e.source == "run" and e.action == "exit" and e.outcome == "failed"
    ]
    assert len(exits) == 1
    assert exits[0].reason["run_seconds"] == 6
    assert exits[0].reason["exit_code"] == 1


def test_clean_exit_code_zero_is_not_an_early_crash() -> None:
    """A fresh exit with code 0 never enters backoff."""
    start = utc()
    host = FakeHost([stopped("alpha")])
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
    core, _store, current = make_core(host, start)
    core.set_selected("alpha", True)
    core.set_running_limit(1)
    core.cycle()
    core.set_run_enabled(True)
    core.cycle()
    assert host.start_calls == ["c-alpha"]
    host.simulate_exit("c-alpha", exit_code=0, error="")
    current[0] = start + timedelta(seconds=30)
    core.cycle()
    settings = core._store.get_worker("alpha")
    assert settings is not None
    assert settings.backoff_until is None
    assert settings.backoff_failures == 0

def test_parse_docker_time_handles_zero_and_nanos() -> None:
    """Zero Docker time is None; nanoseconds truncate to microseconds."""
    assert _parse_docker_time("0001-01-01T00:00:00Z") is None
    assert _parse_docker_time("not-a-time") is None
    assert _parse_docker_time(None) is None
    parsed = _parse_docker_time("2026-12-06T15:32:03.123456789Z")
    assert parsed is not None
    assert parsed.microsecond == 123456
    assert parsed.tzinfo is not None
    finished = _parse_docker_time("2026-12-06T15:32:03Z")
    assert finished is not None
    assert finished.second == 3


def test_docker_discover_reports_exit_code_and_times(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Discovery carries Docker's exit code and start/finish timestamps."""
    mock_discovery(
        monkeypatch,
        make_instance("alpha", "cid-alpha-001", state="running"),
        make_instance("beta", "cid-beta-002", state="exited"),
    )
    entries = [
        {
            "Id": "cid-alpha-001",
            "State": {
                "Status": "running",
                "Running": True,
                "ExitCode": 0,
                "StartedAt": "2026-12-06T15:31:57.123456789Z",
                "FinishedAt": "0001-01-01T00:00:00Z",
            },
        },
        {
            "Id": "cid-beta-002",
            "State": {
                "Status": "exited",
                "Running": False,
                "ExitCode": 0,
                "StartedAt": "2026-12-06T15:31:57Z",
                "FinishedAt": "2026-12-06T15:32:03Z",
            },
        },
    ]

    def _fake_run(
        argv: list[str],
        stdin: object = None,
        capture_output: bool = True,
        timeout: float | None = None,
        check: bool = False,
        env: object = None,
    ) -> subprocess.CompletedProcess[bytes]:
        assert argv[0] == "docker"
        assert argv[1] == "inspect"
        return subprocess.CompletedProcess(argv, 0, json.dumps(entries).encode(), b"")

    monkeypatch.setattr(subprocess, "run", _fake_run)
    host = DockerContractHost(docker="docker")
    rows = host.discover()
    by_name = {row.worker_name: row for row in rows}
    assert by_name["alpha"].docker_state == "running"
    assert by_name["alpha"].exit_code is None
    assert by_name["alpha"].finished_at is None
    assert by_name["alpha"].started_at is not None
    assert by_name["alpha"].started_at.microsecond == 123456
    assert by_name["beta"].docker_state == "stopped"
    assert by_name["beta"].exit_code == 0
    assert by_name["beta"].started_at is not None
    assert by_name["beta"].finished_at is not None
    elapsed = (
        by_name["beta"].finished_at - by_name["beta"].started_at
    ).total_seconds()
    assert elapsed == 6.0


def test_docker_discover_without_inspect_details_falls_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed exit-details inspect still returns the Inventory."""
    mock_discovery(
        monkeypatch,
        make_instance("alpha", "cid-alpha", state="exited"),
    )

    def _boom(
        argv: list[str],
        stdin: object = None,
        capture_output: bool = True,
        timeout: float | None = None,
        check: bool = False,
        env: object = None,
    ) -> subprocess.CompletedProcess[bytes]:
        raise FileNotFoundError("no docker")

    monkeypatch.setattr(subprocess, "run", _boom)
    host = DockerContractHost(docker="docker")
    rows = host.discover()
    assert len(rows) == 1
    assert rows[0].worker_name == "alpha"
    assert rows[0].exit_code is None
    assert rows[0].started_at is None
