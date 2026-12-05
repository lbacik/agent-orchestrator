"""Probe lane: stopped selected Workers are probed round-robin without blocking."""

from collections.abc import Callable
from datetime import datetime, timedelta, timezone

from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer, QueueItem
from agent_orchestrator.operation_log import format_entry_text
from agent_orchestrator.state_store import StateStore


def utc(hour: int = 12, minute: int = 0) -> datetime:
    """Return a fixed UTC morning for probe fixtures."""
    return datetime(2026, 12, 2, hour, minute, tzinfo=timezone.utc)


def make_clock(start: datetime) -> tuple[list[datetime], Callable[[], datetime]]:
    """Return a mutable injected clock starting at `start`."""
    current: list[datetime] = [start]

    def clock() -> datetime:
        return current[0]

    return current, clock


def stopped_container(worker_name: str) -> DiscoveredContainer:
    """Return a stopped container fixture with the queue capability."""
    return DiscoveredContainer(
        container_id=f"c-{worker_name}",
        worker_name=worker_name,
        engine="engine-a",
        docker_state="stopped",
        capabilities=("queue",),
    )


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


def test_stopped_selected_workers_are_probed_round_robin() -> None:
    host = FakeHost([stopped_container("alpha"), stopped_container("beta")])
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
    host.set_queue_items("beta", [QueueItem("org/repo", 2)])
    core, _current = make_core(host, utc())
    core.set_selected("alpha", True)
    core.set_selected("beta", True)

    core.cycle()
    assert core.probe_in_flight_worker == "alpha"

    core.cycle()
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["alpha"].queue_count == 1
    assert core.probe_in_flight_worker == "beta"

    core.cycle()
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["beta"].queue_count == 1


def test_each_worker_probed_at_most_every_two_minutes() -> None:
    host = FakeHost([stopped_container("alpha")])
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
    core, current = make_core(host, utc())
    core.set_selected("alpha", True)

    core.cycle()
    core.cycle()
    assert host.probe_start_counts.get("c-alpha", 0) == 1

    current[0] = utc() + timedelta(seconds=119)
    core.cycle()
    assert host.probe_start_counts.get("c-alpha", 0) == 1

    current[0] = utc() + timedelta(seconds=121)
    core.cycle()
    core.cycle()
    assert host.probe_start_counts.get("c-alpha", 0) == 2


def test_never_two_probes_at_once() -> None:
    host = FakeHost([stopped_container("alpha"), stopped_container("beta")])
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
    host.set_queue_items("beta", [QueueItem("org/repo", 2)])
    host.hold_probes = True
    core, _current = make_core(host, utc())
    core.set_selected("alpha", True)
    core.set_selected("beta", True)

    core.cycle()
    assert core.probe_in_flight_worker == "alpha"
    assert host.active_probe_count == 1

    core.cycle()
    core.cycle()
    assert core.probe_in_flight_worker == "alpha"
    assert host.active_probe_count == 1
    assert host.max_concurrent_probes == 1


def test_probes_never_count_toward_running_limit() -> None:
    host = FakeHost([stopped_container("alpha"), stopped_container("beta")])
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
    core, _current = make_core(host, utc())
    core.set_selected("alpha", True)
    core.set_selected("beta", True)

    core.cycle()
    assert core.probe_in_flight_worker is not None
    assert core.running_count == 0
    assert core.running_limit == 1

    host.hold_probes = False
    core.cycle()
    assert core.running_count == 0


def test_slow_probe_does_not_block_cycle() -> None:
    host = FakeHost([running_container("online"), stopped_container("slow")])
    host.set_queue_items("online", [QueueItem("org/repo", 9)])
    host.set_queue_items("slow", [QueueItem("org/repo", 1)])
    host.hold_probes = True
    core, _current = make_core(host, utc())
    core.set_selected("online", True)
    core.set_selected("slow", True)

    core.cycle()
    assert core.probe_in_flight_worker == "slow"

    before_discover = host.discover_calls
    before_reads = host.read_queue_calls
    core.cycle()
    assert host.discover_calls == before_discover + 1
    assert host.read_queue_calls >= before_reads
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["online"].queue_count == 1
    assert rows["slow"].queue_count is None
    assert rows["slow"].queue_display == "unknown (stale)"
    assert core.probe_in_flight_worker == "slow"

    host.add_container(stopped_container("fresh"))
    core.cycle()
    assert "fresh" in [row.worker_name for row in core.worker_rows()]
    assert core.probe_in_flight_worker == "slow"


def test_each_probe_appears_in_operation_log_with_outcome() -> None:
    host = FakeHost([stopped_container("alpha")])
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
    core, _current = make_core(host, utc())
    core.set_selected("alpha", True)

    core.cycle()
    core.cycle()

    probes = [e for e in core.operation_entries() if e.action == "probe"]
    assert len(probes) == 1
    assert probes[0].worker_name == "alpha"
    assert probes[0].source == "run"
    assert probes[0].outcome == "counted"
    assert probes[0].reason["count"] == 1
    assert "probed Worker alpha" in format_entry_text(probes[0])
    assert "counted 1 items" in format_entry_text(probes[0])


def test_failed_probe_shows_unknown_with_reason() -> None:
    host = FakeHost([stopped_container("alpha")])
    host.set_queue_unavailable("alpha", True)
    core, _current = make_core(host, utc())
    core.set_selected("alpha", True)

    core.cycle()
    core.cycle()

    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["alpha"].queue_count is None
    assert rows["alpha"].queue_display == "unknown (unknown)"

    probes = [e for e in core.operation_entries() if e.action == "probe"]
    assert len(probes) == 1
    assert probes[0].outcome == "unavailable"


def test_probed_count_shows_like_online_with_demand() -> None:
    host = FakeHost([stopped_container("alpha"), stopped_container("beta")])
    host.set_queue_items(
        "alpha", [QueueItem("org/repo", 1), QueueItem("org/repo", 2)]
    )
    host.set_queue_items(
        "beta", [QueueItem("org/repo", 2), QueueItem("org/repo", 3)]
    )
    core, _current = make_core(host, utc())
    core.set_selected("alpha", True)
    core.set_selected("beta", True)

    core.cycle()
    core.cycle()
    core.cycle()
    core.cycle()

    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["alpha"].queue_count == 2
    assert "read" in rows["alpha"].queue_display
    assert rows["beta"].queue_count == 2
    assert "read" in rows["beta"].queue_display
    assert core.demand_count == 3
    assert rows["alpha"].queue_uncovered == 2
    assert rows["beta"].queue_uncovered == 1


def test_incomplete_probe_shows_as_lower_bound() -> None:
    host = FakeHost([stopped_container("alpha")])
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)], complete=False)
    core, _current = make_core(host, utc())
    core.set_selected("alpha", True)

    core.cycle()
    core.cycle()

    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["alpha"].queue_count == 1
    assert rows["alpha"].queue_complete is False
    assert rows["alpha"].queue_display.startswith("\u22651")


def test_unselected_and_running_workers_are_never_probed() -> None:
    host = FakeHost(
        [running_container("online"), stopped_container("idle")]
    )
    host.set_queue_items("online", [QueueItem("org/repo", 1)])
    host.set_queue_items("idle", [QueueItem("org/repo", 2)])
    core, _current = make_core(host, utc())
    core.set_selected("online", True)

    core.cycle()
    core.cycle()

    assert host.probe_start_counts == {}
    assert core.probe_in_flight_worker is None
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["idle"].queue_count is None


def test_unsupported_stopped_worker_probe_logs_unsupported() -> None:
    host = FakeHost([stopped_container("plain")])
    host.set_capabilities("plain", ())
    core, _current = make_core(host, utc())
    core.set_selected("plain", True)

    core.cycle()

    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["plain"].queue_count is None
    assert rows["plain"].queue_display == "unknown (unsupported)"
    probes = [e for e in core.operation_entries() if e.action == "probe"]
    assert len(probes) == 1
    assert probes[0].outcome == "unsupported"


def test_same_item_in_another_repository_case_counts_once() -> None:
    """`Owner/Repo#1` and `owner/repo#1` are one Demand item across Workers."""
    host = FakeHost([stopped_container("alpha"), stopped_container("beta")])
    host.set_queue_items("alpha", [QueueItem("Owner/Repo", 1)])
    host.set_queue_items("beta", [QueueItem("owner/repo", 1)])
    core, _current = make_core(host, utc())
    core.set_selected("alpha", True)
    core.set_selected("beta", True)
    core.set_priority("alpha", 90)
    core.set_priority("beta", 10)

    core.cycle()
    core.cycle()
    core.cycle()
    core.cycle()

    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["alpha"].queue_count == 1
    assert rows["beta"].queue_count == 1
    assert core.demand_count == 1
    assert rows["alpha"].queue_uncovered == 1
    assert rows["beta"].queue_uncovered == 0
