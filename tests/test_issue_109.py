"""Startup window: Workers get time to become ready (issue #109)."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timedelta, timezone

from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer, HostError, QueueItem
from agent_orchestrator.state_store import StateStore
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
) -> tuple[OrchestratorCore, StateStore, list[datetime]]:
    """Build a core on the Fake Host with an injected clock."""
    current, clock = make_clock(start)
    store = StateStore(None, clock=clock)
    core = OrchestratorCore(host, store)
    core.cycle()
    return core, store, current


def test_startup_progresses_from_unreachable_to_starting_to_ready() -> None:
    """A Worker that becomes ready keeps one Docker start and logs started."""
    host = FakeHost([stopped("solo")])
    host.set_queue_items("solo", [QueueItem("org/repo", 1)])
    core, _store, current = make_core(host, utc())
    core.set_selected("solo", True)
    core.set_running_limit(1)
    core.set_run_enabled(True)
    core.cycle()
    host.set_negotiate_error(
        "solo",
        HostError("unavailable", "agent_unreachable: engine starting", exit_code=6),
    )
    host.set_instance_state("solo", "starting")
    core.cycle()

    # First readiness attempt fails retryably: no stop, no backoff, one start.
    assert host.start_calls == ["c-solo"]
    assert host.stop_calls == []
    settings = core._store.get_worker("solo")
    assert settings is not None
    assert settings.backoff_until is None
    assert settings.backoff_failures == 0
    started = [
        e
        for e in core.operation_entries()
        if e.source == "run" and e.action == "start" and e.worker_name == "solo"
    ]
    assert all(e.outcome != "started" for e in started)

    # Starting keeps startup pending: still one start, still running.
    host.set_negotiate_error("solo", None)
    current[0] = current[0] + timedelta(seconds=10)
    core.cycle()
    assert host.start_calls == ["c-solo"]
    assert host.stop_calls == []
    settings = core._store.get_worker("solo")
    assert settings is not None
    assert settings.backoff_until is None

    # Idle confirms readiness within the same Docker start.
    host.set_instance_state("solo", "idle")
    current[0] = current[0] + timedelta(seconds=10)
    core.cycle()
    assert host.start_calls == ["c-solo"]
    assert host.stop_calls == []
    ready = [
        e
        for e in core.operation_entries()
        if e.source == "run"
        and e.action == "start"
        and e.worker_name == "solo"
        and e.outcome == "started"
    ]
    assert len(ready) == 1
    assert_run_safety(core, host)


def test_startup_timeout_enters_backoff_without_early_ready() -> None:
    """A Worker that never becomes ready stops once and enters backoff."""
    host = FakeHost([stopped("solo")])
    host.set_queue_items("solo", [QueueItem("org/repo", 1)])
    core, _store, current = make_core(host, utc())
    core.set_selected("solo", True)
    core.set_running_limit(1)
    core.set_run_enabled(True)
    core.cycle()
    host.set_negotiate_error(
        "solo",
        HostError("unavailable", "agent_unreachable: engine starting", exit_code=6),
    )
    core.cycle()

    assert host.start_calls == ["c-solo"]
    assert host.stop_calls == []
    settings = core._store.get_worker("solo")
    assert settings is not None
    assert settings.backoff_until is None

    # Advance past the bounded startup window: one stop, one backoff.
    current[0] = current[0] + timedelta(minutes=3)
    core.cycle()
    assert host.start_calls == ["c-solo"]
    assert host.stop_calls == ["c-solo"]
    settings = core._store.get_worker("solo")
    assert settings is not None
    assert settings.backoff_until is not None
    assert settings.backoff_failures == 1
    failed = [
        e
        for e in core.operation_entries()
        if e.source == "run"
        and e.action == "start"
        and e.worker_name == "solo"
        and e.outcome == "failed"
    ]
    assert len(failed) == 1


def test_starting_worker_counts_toward_running_limit() -> None:
    """A starting Worker holds its slot while the next Worker waits."""
    host = FakeHost([stopped("high"), stopped("low")])
    host.set_queue_items("high", [QueueItem("org/repo", 1)])
    host.set_queue_items("low", [QueueItem("org/repo", 2)])
    core, _store, current = make_core(host, utc())
    core.set_selected("high", True)
    core.set_selected("low", True)
    core.set_priority("high", 90)
    core.set_priority("low", 10)
    core.set_running_limit(1)
    core.set_run_enabled(True)
    core.cycle()
    host.set_negotiate_error(
        "high",
        HostError("unavailable", "agent_unreachable: engine starting", exit_code=6),
    )
    host.set_instance_state("high", "starting")
    core.cycle()

    assert host.start_calls == ["c-high"]
    assert host.stop_calls == []
    assert core.running_count == 1
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["high"].docker_state == "running"
    # Let the low Worker's Probe finish while high stays starting; low then
    # waits for the slot high still holds.
    for _ in range(5):
        current[0] = current[0] + timedelta(seconds=10)
        core.cycle()
        if host.stop_calls:
            break
    assert host.start_calls == ["c-high"]
    assert host.stop_calls == []
    skips = {
        e.worker_name: e.reason.get("code")
        for e in core.operation_entries()
        if e.source == "run" and e.action == "skip"
    }
    assert skips.get("low") == "waiting-for-slot"

    host.set_negotiate_error("high", None)
    host.set_instance_state("high", "idle")
    core.cycle()
    assert host.start_calls == ["c-high"]
    assert host.stop_calls == []
    ready = [
        e
        for e in core.operation_entries()
        if e.source == "run"
        and e.action == "start"
        and e.worker_name == "high"
        and e.outcome == "started"
    ]
    assert len(ready) == 1
    assert_run_safety(core, host)
