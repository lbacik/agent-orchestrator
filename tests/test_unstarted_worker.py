"""RUN probes and starts an Unstarted Worker like any stopped Worker."""

from collections.abc import Callable
from datetime import datetime, timezone

from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer, QueueItem
from agent_orchestrator.state_store import StateStore
from tests.run_safety import assert_run_safety


def utc(hour: int = 12, minute: int = 0) -> datetime:
    """Return a fixed UTC morning for the scenario."""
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


def test_fake_unstarted_worker_names_its_repository_only_once_started() -> None:
    """Offline the status names no repository; after a start it does."""
    host = FakeHost([stopped("alpha")])
    host.set_unstarted("alpha", "Owner/Alpha")

    assert host.read_status("c-alpha").repository == ""
    host.start("c-alpha")
    assert host.read_status("c-alpha").repository == "Owner/Alpha"


def test_run_probes_and_starts_a_selected_unstarted_worker() -> None:
    """A selected Unstarted Worker with Uncovered Demand and a free slot starts.

    Its Gate is clear, not unknown, and no `--expect-repo` carrying an empty
    repository is ever sent.
    """
    host = FakeHost([stopped("alpha")])
    host.set_unstarted("alpha", "owner/alpha")
    host.set_queue_items("alpha", [QueueItem("Owner/Alpha", 1)])
    _current, clock = make_clock(utc())
    store = StateStore(None, clock=clock)
    core = OrchestratorCore(host, store)
    core.cycle()
    core.set_selected("alpha", True)
    core.set_running_limit(1)
    core.set_run_enabled(True)

    for _ in range(6):
        core.cycle()
        if host.start_calls:
            break

    assert host.probe_start_counts.get("c-alpha", 0) >= 1
    assert host.start_calls == ["c-alpha"]
    starts = [
        entry
        for entry in core.operation_entries()
        if entry.source == "run" and entry.action == "start"
    ]
    assert [entry.outcome for entry in starts] == ["started"]
    assert starts[0].reason["uncovered"] == 1
    # Once started, its online status names the repository.
    assert host.read_status("c-alpha").repository == "owner/alpha"
    # Its Intake was open, so no `stop` or `resume` (and no `--expect-repo`)
    # was ever sent, least of all one with an empty repository.
    assert host.contract_stop_calls == []
    assert host.contract_resume_calls == []
    assert_run_safety(core, host)
