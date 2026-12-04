"""Online Queue Count reads never block the RUN cycle."""

from collections.abc import Callable
from datetime import datetime, timedelta, timezone

from agent_orchestrator.core import ONLINE_QUEUE_BUDGET_SECONDS, OrchestratorCore
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer, QueueItem
from agent_orchestrator.state_store import StateStore


def utc(hour: int = 12, minute: int = 0) -> datetime:
    """Return a fixed UTC morning for online non-blocking fixtures."""
    return datetime(2026, 12, 2, hour, minute, tzinfo=timezone.utc)


def make_clock(start: datetime) -> tuple[list[datetime], Callable[[], datetime]]:
    """Return a mutable injected clock starting at `start`."""
    current: list[datetime] = [start]

    def clock() -> datetime:
        return current[0]

    return current, clock


def running_container(worker_name: str) -> DiscoveredContainer:
    """Return a running container fixture with the queue capability."""
    return DiscoveredContainer(
        container_id=f"c-{worker_name}",
        worker_name=worker_name,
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


def test_slow_online_read_does_not_block_cycle_or_other_workers() -> None:
    """A hung `queue list` on one Worker never delays cycle() or others."""
    host = FakeHost([running_container("slow"), running_container("fast")])
    host.set_queue_items("fast", [QueueItem("org/repo", 7)])
    host.set_queue_items("slow", [QueueItem("org/repo", 1)])
    host.set_queue_hung("slow", True)
    core, _current = make_core(host, utc())
    core.set_selected("slow", True)
    core.set_selected("fast", True)

    core.cycle()
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["fast"].queue_count == 1
    assert rows["slow"].queue_count is None
    assert rows["slow"].queue_display == "unknown (stale)"

    before_discover = host.discover_calls
    core.cycle()
    assert host.discover_calls == before_discover + 1
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["fast"].queue_count == 1
    assert rows["slow"].queue_count is None

    host.set_queue_hung("slow", False)
    host.set_queue_items("slow", [QueueItem("org/repo", 2)])
    core.cycle()
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["slow"].queue_count == 1


def test_hung_online_read_ends_unavailable_never_zero() -> None:
    """A read past its budget ends as unavailable, never a zero count."""
    host = FakeHost([running_container("slow")])
    host.set_queue_items("slow", [QueueItem("org/repo", 1)])
    host.set_queue_hung("slow", True)
    core, current = make_core(host, utc())
    core.set_selected("slow", True)

    core.cycle()
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["slow"].queue_count is None

    current[0] = current[0] + timedelta(
        seconds=ONLINE_QUEUE_BUDGET_SECONDS + 1.0
    )
    core.cycle()
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["slow"].queue_count is None
    assert rows["slow"].queue_display == "unknown (unavailable)"
    assert rows["slow"].queue_count != 0


def test_queue_counts_age_while_read_in_flight() -> None:
    """Staleness advances exactly as today while an online read is hung."""
    host = FakeHost([running_container("alpha")])
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
    core, current = make_core(host, utc())
    core.set_selected("alpha", True)
    core.cycle()
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["alpha"].queue_count == 1

    host.set_queue_hung("alpha", True)
    current[0] = current[0] + timedelta(seconds=61.0)
    core.cycle()
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["alpha"].queue_count == 1
    assert "read" in rows["alpha"].queue_display
