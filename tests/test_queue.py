"""Queue Count and Demand: online reads, ranking, unknown and display."""

from collections.abc import Callable
from datetime import datetime, timedelta, timezone

from fastapi.testclient import TestClient

from agent_orchestrator.app import create_app
from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer, QueueItem
from agent_orchestrator.state_store import StateStore


def utc(hour: int = 12, minute: int = 0) -> datetime:
    """Return a fixed UTC morning for queue fixtures."""
    return datetime(2026, 12, 2, hour, minute, tzinfo=timezone.utc)


def make_clock(start: datetime) -> tuple[list[datetime], Callable[[], datetime]]:
    """Return a mutable injected clock starting at `start`."""
    current: list[datetime] = [start]

    def clock() -> datetime:
        return current[0]

    return current, clock


def make_core(
    host: FakeHost, start: datetime
) -> tuple[OrchestratorCore, list[datetime]]:
    """Build a core on the Fake Host with an injected clock."""
    current, clock = make_clock(start)
    store = StateStore(None, clock=clock)
    core = OrchestratorCore(host, store)
    core.cycle()
    return core, current


def running_container(
    worker_name: str, capabilities: tuple[str, ...] = ("queue",)
) -> DiscoveredContainer:
    """Return a running container fixture with the given capabilities."""
    return DiscoveredContainer(
        container_id=f"c-{worker_name}",
        worker_name=worker_name,
        engine="engine-a",
        docker_state="running",
        capabilities=capabilities,
    )


def stopped_container(worker_name: str) -> DiscoveredContainer:
    """Return a stopped container fixture with the queue capability."""
    return DiscoveredContainer(
        container_id=f"c-{worker_name}",
        worker_name=worker_name,
        engine="engine-a",
        docker_state="stopped",
        capabilities=("queue",),
    )


def select_and_read(core: OrchestratorCore, worker_name: str) -> None:
    """Select a Worker then run a cycle so its Queue Count is read."""
    core.set_selected(worker_name, True)
    core.cycle()


def test_running_selected_workers_read_at_most_every_60_seconds() -> None:
    host = FakeHost([running_container("alpha")])
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
    core, current = make_core(host, utc())
    select_and_read(core, "alpha")

    assert host.read_queue_counts.get("c-alpha", 0) == 1

    core.cycle()

    assert host.read_queue_counts.get("c-alpha", 0) == 1

    current[0] = utc() + timedelta(seconds=30)
    core.cycle()

    assert host.read_queue_counts.get("c-alpha", 0) == 1

    current[0] = utc() + timedelta(seconds=61)
    core.cycle()

    assert host.read_queue_counts.get("c-alpha", 0) == 2


def test_overlapping_demand_counts_once_and_uncovered_excludes_covered() -> None:
    host = FakeHost([running_container("alpha"), running_container("beta")])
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

    assert core.demand_count == 3
    assert core.demand_display == "3"

    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["alpha"].queue_count == 2
    assert rows["alpha"].queue_uncovered == 2
    assert rows["beta"].queue_count == 2
    assert rows["beta"].queue_uncovered == 1


def test_core_ranking_follows_priority_running_wait_and_name() -> None:
    host = FakeHost(
        [
            running_container("low"),
            stopped_container("high-priority-stopped"),
            stopped_container("old-stop"),
            stopped_container("recent-stop"),
        ]
    )
    start = utc()
    current, clock = make_clock(start)
    store = StateStore(None, clock=clock)
    core = OrchestratorCore(host, store)
    core.cycle()
    for name in ["low", "high-priority-stopped", "old-stop", "recent-stop"]:
        core.set_selected(name, True)
    core.set_priority("low", 10)
    core.set_priority("high-priority-stopped", 90)
    # Longest wait first among the stopped pair with equal Priority.
    store.record_running("old-stop", start - timedelta(hours=2))
    store.record_running("recent-stop", start - timedelta(hours=1))
    current[0] = start
    core.cycle()

    ranked = list(core.ranked_worker_names)
    assert ranked[0] == "high-priority-stopped"
    assert ranked.index("old-stop") < ranked.index("recent-stop")
    assert ranked[-1] == "low"


def test_unavailable_unsupported_and_stale_show_as_unknown_never_zero() -> None:
    host = FakeHost(
        [
            running_container("gone"),
            running_container("plain", capabilities=()),
            running_container("late"),
        ]
    )
    host.set_queue_items("late", [QueueItem("org/repo", 1)])
    host.set_queue_unavailable("gone", True)
    core, current = make_core(host, utc())
    for name in ["gone", "plain", "late"]:
        core.set_selected(name, True)
    core.cycle()

    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["gone"].queue_count is None
    assert rows["gone"].queue_display == "unknown (unknown)"
    assert rows["plain"].queue_count is None
    assert rows["plain"].queue_display == "unknown (unsupported)"
    assert "0" not in rows["gone"].queue_display
    assert "0" not in rows["plain"].queue_display

    # Stale: stop the known Worker and let its reading age past 10 minutes.
    host.remove_container("c-gone")
    host.remove_container("c-plain")
    host.remove_container("c-late")
    host.add_container(stopped_container("late"))
    current[0] = utc() + timedelta(minutes=11)
    core.cycle()

    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["late"].queue_count is None
    assert rows["late"].queue_display == "unknown (stale)"
    assert rows["late"].queue_unknown_reason == "stale"


def test_incomplete_count_shows_as_lower_bound() -> None:
    host = FakeHost([running_container("alpha")])
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)], complete=False)
    core, _current = make_core(host, utc())
    select_and_read(core, "alpha")

    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["alpha"].queue_count == 1
    assert rows["alpha"].queue_complete is False
    assert rows["alpha"].queue_display.startswith("≥1")
    assert core.demand_display == "≥1"


def test_table_shows_queue_with_read_time_and_strip_shows_demand() -> None:
    host = FakeHost([running_container("alpha"), running_container("beta")])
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
    app = create_app(core)
    client = TestClient(app)

    html = client.get("/").text

    assert "Queue Count" in html
    assert "Demand" in html
    assert ">3<" in html
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert str(rows["alpha"].queue_count) in html
    assert str(rows["beta"].queue_count) in html
    assert rows["alpha"].queue_read_at is not None
    assert rows["alpha"].queue_read_at.isoformat() in html
    assert "read" in html
