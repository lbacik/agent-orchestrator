"""RUN skips are logged once per reason, also for running Workers.

A real background status read is never done in the cycle that starts it.
The orphaned-victim sweep looks at every running selected Worker each
cycle, so it must not log a pending read, and a skip logged for a running
Worker must not be written again on every cycle.
"""

from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from typing import Literal

from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer, QueueItem
from agent_orchestrator.state_store import StateStore


def utc(hour: int = 12, minute: int = 0) -> datetime:
    """Return a fixed UTC morning for skip fixtures."""
    return datetime(2026, 12, 2, hour, minute, tzinfo=timezone.utc)


def make_clock(current: list[datetime]) -> Callable[[], datetime]:
    """Return an injected clock reading the mutable `current[0]`."""

    def clock() -> datetime:
        return current[0]

    return clock


DockerState = Literal["running", "stopped"]


def container(name: str, docker_state: DockerState) -> DiscoveredContainer:
    """Return a container fixture in the given Docker state."""
    return DiscoveredContainer(
        container_id=f"c-{name}",
        worker_name=name,
        engine="engine-a",
        docker_state=docker_state,
        capabilities=("queue",),
    )


def set_docker_state(host: FakeHost, name: str, docker_state: DockerState) -> None:
    """Flip a Worker's container state outside RUN."""
    host.remove_container(f"c-{name}")
    host.add_container(container(name, docker_state))


def make_core(
    host: FakeHost, current: list[datetime] | None = None
) -> OrchestratorCore:
    """Build an in-memory core on the Fake Host and run its first cycle."""
    clock = make_clock(current if current is not None else [utc()])
    core = OrchestratorCore(host, StateStore(None, clock=clock))
    core.cycle()
    return core


def skips(core: OrchestratorCore, worker_name: str) -> list[str]:
    """Return the skip codes logged for one Worker, oldest first."""
    return [
        entry.reason["code"]
        for entry in core.operation_entries()
        if entry.action == "skip" and entry.worker_name == worker_name
    ]


def idle_running_worker() -> tuple[FakeHost, OrchestratorCore]:
    """One selected Worker running `idle` with an open Intake, RUN on."""
    host = FakeHost([container("solo", "running")])
    host.set_queue_items("solo", [QueueItem("org/repo", 1)])
    core = make_core(host)
    core.set_selected("solo", True)
    run_with_limit_one(core)
    return host, core


def select_low_high_pair(core: OrchestratorCore) -> None:
    """Select `low` (Priority 10) and `high` (Priority 90)."""
    core.set_selected("low", True)
    core.set_selected("high", True)
    core.set_priority("low", 10)
    core.set_priority("high", 90)


def run_with_limit_one(core: OrchestratorCore) -> None:
    """Turn RUN on with a Running limit of 1."""
    core.set_running_limit(1)
    core.set_run_enabled(True)


def test_idle_running_worker_logs_no_skip_when_reads_finish_late() -> None:
    """A read that is done one cycle late writes no skip for the Worker."""
    host, core = idle_running_worker()
    host.status_reads_finish_next_cycle = True
    for _ in range(10):
        core.cycle()
    assert skips(core, "solo") == []
    assert host.contract_resume_calls == []


def test_idle_running_worker_logs_no_status_pending_while_read_hangs() -> None:
    """A read still in flight is not a skip of the orphaned-victim sweep."""
    host, core = idle_running_worker()
    host.hold_status_reads = True
    for _ in range(10):
        core.cycle()
    assert "status-pending" not in skips(core, "solo")


def test_pending_drain_victim_logs_status_pending_once() -> None:
    """A Drain victim waiting on its status logs one skip, not one a cycle."""
    host = FakeHost([container("low", "running"), container("high", "running")])
    host.hold_status_reads = True
    core = make_core(host)
    select_low_high_pair(core)
    run_with_limit_one(core)
    for _ in range(6):
        core.cycle()
    assert skips(core, "low").count("status-pending") == 1
    assert host.contract_stop_calls == []
    host.hold_status_reads = False
    for _ in range(3):
        core.cycle()
    assert [call[0] for call in host.contract_stop_calls] == ["c-low"]


def test_orphaned_paused_victim_resumes_when_reads_finish_late() -> None:
    """A paused RUN-owned victim with no successor need is still resumed."""
    host = FakeHost([container("low", "running"), container("high", "running")])
    host.set_queue_items(
        "high", [QueueItem("org/repo", 1), QueueItem("org/repo", 2)]
    )
    host.set_queue_items("low", [QueueItem("org/repo", 1)])
    first = make_core(host)
    select_low_high_pair(first)
    first.cycle()
    run_with_limit_one(first)
    set_docker_state(host, "high", "stopped")
    first.cycle()
    assert first.drains_in_progress == ("low",)
    assert host.get_intake("low") == "closed"
    # A new core with no plan and no Operation log, while the successor
    # has lost its Demand: only the orphaned-victim sweep can resume `low`.
    host.set_queue_items("high", [])
    host.status_reads_finish_next_cycle = True
    second = make_core(host)
    select_low_high_pair(second)
    run_with_limit_one(second)
    for _ in range(6):
        second.cycle()
    assert host.get_intake("low") == "open"
    assert any(call[0] == "c-low" for call in host.contract_resume_calls)
    assert "c-low" not in host.stop_calls
    assert "status-pending" not in skips(second, "low")


def test_start_skip_logged_again_after_worker_runs_and_stops() -> None:
    """A Worker that ran in between logs its start skip again."""
    host = FakeHost([container("solo", "stopped")])
    host.set_queue_items("solo", [])
    current = [utc()]
    core = make_core(host, current)
    core.set_selected("solo", True)
    run_with_limit_one(core)
    core.cycle()
    core.cycle()
    core.cycle()
    assert skips(core, "solo")[-1] == "no-uncovered-demand"
    assert skips(core, "solo").count("no-uncovered-demand") == 1
    set_docker_state(host, "solo", "running")
    core.cycle()
    # A long run, so stopping it is not an early exit with a backoff.
    current[0] += timedelta(hours=1)
    core.cycle()
    set_docker_state(host, "solo", "stopped")
    core.cycle()
    core.cycle()
    assert skips(core, "solo").count("no-uncovered-demand") == 2


def test_stopped_worker_without_demand_does_not_flip_skip() -> None:
    """A stopped Worker with no Uncovered Demand logs one skip, not a flip."""
    host = FakeHost([container("a", "running"), container("b", "stopped")])
    host.set_queue_items("a", [])
    host.set_queue_items("b", [])
    host.status_reads_finish_next_cycle = True
    core = make_core(host)
    core.set_selected("a", True)
    core.set_selected("b", True)
    run_with_limit_one(core)
    for _ in range(6):
        core.cycle()
    assert "status-pending" not in skips(core, "b")
    assert skips(core, "b").count("no-uncovered-demand") == 1
