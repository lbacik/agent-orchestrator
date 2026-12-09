"""Action-candidate reads never block the RUN cycle."""

from collections.abc import Callable
from datetime import datetime, timezone

from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer, QueueItem
from agent_orchestrator.state_store import StateStore


def utc(hour: int = 12, minute: int = 0) -> datetime:
    """Return a fixed UTC morning for action fixtures."""
    return datetime(2026, 12, 2, hour, minute, tzinfo=timezone.utc)


def make_clock(start: datetime) -> tuple[list[datetime], Callable[[], datetime]]:
    """Return a mutable injected clock starting at `start`."""
    current: list[datetime] = [start]

    def clock() -> datetime:
        return current[0]

    return current, clock


def stopped(name: str) -> DiscoveredContainer:
    """Return a stopped container fixture."""
    return DiscoveredContainer(
        container_id=f"c-{name}",
        worker_name=name,
        engine="engine-a",
        docker_state="stopped",
        capabilities=("queue",),
    )


def running(name: str) -> DiscoveredContainer:
    """Return a running container fixture."""
    return DiscoveredContainer(
        container_id=f"c-{name}",
        worker_name=name,
        engine="engine-a",
        docker_state="running",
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


def rotation_pair() -> tuple[FakeHost, OrchestratorCore]:
    """Build a rotation pair: low running idle, high stopped with Demand."""
    host = FakeHost([running("low"), running("high")])
    host.set_queue_items("high", [QueueItem("org/repo", 1), QueueItem("org/repo", 2)])
    host.set_queue_items("low", [QueueItem("org/repo", 1)])
    core, _ = make_core(host, utc())
    core.set_selected("low", True)
    core.set_selected("high", True)
    core.set_priority("high", 90)
    core.set_priority("low", 10)
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    host.remove_container("c-high")
    host.add_container(stopped("high"))
    core.cycle()
    assert core.drains_in_progress == ("low",)
    return host, core


def test_hung_victim_postpones_docker_stop() -> None:
    """A hung victim read postpones docker-stop, never on stale state."""
    host, core = rotation_pair()
    # Hang the victim's future status reads; the last known gate is ready
    # (paused, no Attempt) after the stop, so a stale read would look ready.
    host.set_status_hung("low", True)
    host.set_offline_hung("low", True)
    core.cycle()
    # The Drain must not reach docker stop without a fresh no-Attempt read.
    assert host.stop_calls == []
    assert core.drains_in_progress == ("low",)
    # The postponement is logged, never silent.
    skips = [
        e
        for e in core.operation_entries()
        if e.action == "skip" and e.worker_name == "low"
    ]
    assert skips != []
    # No guessed state: the victim is not docker-stopped on stale data.
    assert host.stop_calls == []
    # Once the read answers, the Drain progresses without another trigger.
    host.set_status_hung("low", False)
    host.set_offline_hung("low", False)
    core.cycle()
    assert host.stop_calls == ["c-low"]
    assert len(core.drains_in_progress) == 0


def test_rotation_rechecks_successor_before_docker_stop() -> None:
    host, core = rotation_pair()
    host.set_status_hung("high", True)
    core.cycle()

    assert host.stop_calls == []
    assert core.drains_in_progress == ("low",)

    host.set_status_hung("high", False)
    core.cycle()
    assert host.stop_calls == ["c-low"]
    assert host.start_calls == ["c-high"]


def test_hung_action_does_not_block_other_worker() -> None:
    """A hung action read on one candidate never delays another Worker."""
    host = FakeHost([stopped("slow"), stopped("fast")])
    host.set_queue_items("slow", [QueueItem("org/repo", 1)])
    host.set_queue_items("fast", [QueueItem("org/repo", 2)])
    host.set_status_hung("slow", True)
    host.set_offline_hung("slow", True)
    core, _current = make_core(host, utc())
    core.set_selected("slow", True)
    core.set_selected("fast", True)
    core.set_running_limit(2)
    core.set_run_enabled(True)
    before = host.discover_calls
    core.cycle()
    core.cycle()
    core.cycle()
    # The cycle still runs discovery once per cycle despite the hung read.
    assert host.discover_calls > before
    # Fast still starts despite slow hanging; slow is skipped and logged.
    assert "c-fast" in host.start_calls
    assert "c-slow" not in host.start_calls
    skips = [
        e for e in core.operation_entries() if e.action == "skip" and e.worker_name == "slow"
    ]
    assert skips != []
    # Slow retries on a later cycle once its read answers.
    host.set_status_hung("slow", False)
    host.set_offline_hung("slow", False)
    # Flip fast back to stopped so both still need starts? Fast already
    # running, so only slow remains; next cycle must start slow.
    # Fast is running, slow stopped: slow should start now.
    core.cycle()
    core.cycle()
    assert "c-slow" in host.start_calls


def test_hung_command_read_does_not_block_cycle() -> None:
    """A hung command read postpones only that retry, never the cycle."""
    host = FakeHost([running("low"), running("high")])
    host.set_queue_items("high", [QueueItem("org/repo", 1), QueueItem("org/repo", 2)])
    host.set_queue_items("low", [QueueItem("org/repo", 1)])
    host.start_attempt("low", "att-1")
    host.ambiguous_stop.add("c-low")
    core, _current = make_core(host, utc())
    core.set_selected("low", True)
    core.set_selected("high", True)
    core.set_priority("high", 90)
    core.set_priority("low", 10)
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    host.remove_container("c-high")
    host.add_container(stopped("high"))
    core.cycle()
    assert len(host.contract_stop_calls) == 1
    pending_id = host.contract_stop_calls[0][1]
    # Hang command follow-ups for the victim; the retry must wait.
    host.set_command_hung("low", True)
    host.ambiguous_stop.clear()
    before = host.discover_calls
    stops_before = len(host.contract_stop_calls)
    core.cycle()
    # The cycle still runs discovery; the hung command postpones only its retry.
    assert host.discover_calls == before + 1
    assert len(host.contract_stop_calls) == stops_before
    # Once the command read answers, the same id is retried.
    host.set_command_hung("low", False)
    core.cycle()
    assert len(host.contract_stop_calls) == stops_before + 1
    assert host.contract_stop_calls[-1][1] == pending_id


def test_limit_drain_stop_reuses_the_cycles_fresh_status() -> None:
    """A fresh status read serves every caller of its cycle.

    A real background read is never done in the cycle that starts it.
    Deciding a limit Drain and sending its `stop` both need the victim's
    fresh status in the same cycle, so the second caller must not start a
    read of its own and drop the Drain while it runs.
    """
    host = FakeHost([running("low"), running("high")])
    host.status_reads_finish_next_cycle = True
    core, _ = make_core(host, utc())
    core.set_selected("low", True)
    core.set_selected("high", True)
    core.set_priority("low", 10)
    core.set_priority("high", 90)
    core.set_running_limit(1)
    core.set_run_enabled(True)
    # Each read is done one cycle after it starts, so a few cycles are
    # enough; before the fix no number of cycles sent the `stop`.
    for _ in range(4):
        core.cycle()
    assert [call[0] for call in host.contract_stop_calls] == ["c-low"]
