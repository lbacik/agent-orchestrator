"""Gate reads are throttled: no back-to-back reads when idle."""

from collections.abc import Callable
from datetime import datetime, timedelta, timezone

from agent_orchestrator.core import (
    GATE_REFRESH_SECONDS,
    GATE_STOPPED_REFRESH_SECONDS,
    GATE_UNSELECTED_REFRESH_SECONDS,
    OrchestratorCore,
)
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer, HostError, QueueItem
from agent_orchestrator.state_store import StateStore


def utc(hour: int = 12, minute: int = 0) -> datetime:
    """Return a fixed UTC morning for gate-throttle fixtures."""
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


def stopped(name: str) -> DiscoveredContainer:
    """Return a stopped container fixture."""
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


def test_selected_gate_reads_at_most_every_60_seconds() -> None:
    """An idle selected running Worker is not re-read every cycle."""
    host = FakeHost([running("alpha")])
    core, current = make_core(host, utc())
    assert len(host.status_reads) == 1
    assert len(host.attempt_reads) == 1
    core.set_selected("alpha", True)
    core.cycle()
    # Selecting makes the Gate due at once in the next cycle.
    assert len(host.status_reads) == 2
    assert len(host.attempt_reads) == 2

    core.cycle()
    assert len(host.status_reads) == 2
    assert len(host.attempt_reads) == 2

    current[0] = utc() + timedelta(seconds=30)
    core.cycle()
    assert len(host.status_reads) == 2
    assert len(host.attempt_reads) == 2

    current[0] = utc() + timedelta(seconds=int(GATE_REFRESH_SECONDS) + 1)
    core.cycle()
    assert len(host.status_reads) == 3
    assert len(host.attempt_reads) == 3


def test_unselected_gate_reads_less_often_than_selected() -> None:
    """Unselected Workers keep a staler panel gate instead of busy reads."""
    assert GATE_UNSELECTED_REFRESH_SECONDS > GATE_REFRESH_SECONDS
    host = FakeHost([stopped("solo")])
    core, current = make_core(host, utc())
    assert len(host.status_reads) == 1
    assert len(host.attempt_reads) == 1

    core.cycle()
    assert len(host.status_reads) == 1

    current[0] = utc() + timedelta(seconds=int(GATE_REFRESH_SECONDS) + 1)
    core.cycle()
    assert len(host.status_reads) == 1

    current[0] = utc() + timedelta(
        seconds=int(GATE_UNSELECTED_REFRESH_SECONDS) + 1
    )
    core.cycle()
    assert len(host.status_reads) == 2
    assert len(host.attempt_reads) == 2


def test_failed_gate_read_backs_off_instead_of_retrying_at_once() -> None:
    """A failing Offline Read and status read wait out the interval."""
    host = FakeHost([stopped("solo")])
    host.fail_offline_attempts.add("c-solo")
    host.status_read_errors["solo"] = HostError("unavailable", "boom")
    core, current = make_core(host, utc())
    assert core._gate_unknown("solo") is True
    assert len(host.status_reads) == 1
    assert len(host.attempt_reads) == 1

    core.cycle()
    assert len(host.status_reads) == 1
    assert len(host.attempt_reads) == 1
    assert core._gate_unknown("solo") is True

    current[0] = utc() + timedelta(
        seconds=int(GATE_UNSELECTED_REFRESH_SECONDS) + 1
    )
    core.cycle()
    assert len(host.status_reads) == 2
    assert len(host.attempt_reads) == 2
    assert core._gate_unknown("solo") is True


def test_selected_failed_gate_read_backs_off_for_120_seconds() -> None:
    """A selected stopped Worker's failed read is retried after 2 min, not at once."""
    host = FakeHost([stopped("solo")])
    core, current = make_core(host, utc())
    core.set_selected("solo", True)
    host.fail_offline_attempts.add("c-solo")
    host.status_read_errors["solo"] = HostError("unavailable", "boom")
    current[0] = utc() + timedelta(
        seconds=int(GATE_STOPPED_REFRESH_SECONDS) + 1
    )
    core.cycle()
    assert core._gate_unknown("solo") is False
    assert len(host.status_reads) == 2
    assert len(host.attempt_reads) == 2

    core.cycle()
    assert len(host.status_reads) == 2
    assert len(host.attempt_reads) == 2

    current[0] = current[0] + timedelta(
        seconds=int(GATE_STOPPED_REFRESH_SECONDS) + 1
    )
    core.cycle()
    assert len(host.status_reads) == 3
    assert len(host.attempt_reads) == 3


def test_docker_state_flip_rereads_at_once() -> None:
    """An external stop under the same container id re-reads immediately."""
    host = FakeHost([running("alpha")])
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
    core, current = make_core(host, utc())
    core.set_selected("alpha", True)
    core.cycle()
    # Selecting makes the Gate due at once in the next cycle.
    assert len(host.status_reads) == 2

    host.remove_container("c-alpha")
    host.add_container(stopped("alpha"))
    core.cycle()
    assert len(host.status_reads) == 3
    assert len(host.attempt_reads) == 3
    _ = current


def test_closed_intake_hold_appears_after_refresh_not_before() -> None:
    """A Hold is still shown once the throttled re-read runs."""
    host = FakeHost([stopped("solo")])
    host.set_queue_items("solo", [QueueItem("org/repo", 1)])
    core, current = make_core(host, utc())
    core.set_selected("solo", True)
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    host.set_intake("solo", "closed")
    core.cycle()
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["solo"].status_headline != "Hold"
    current[0] = utc() + timedelta(
        seconds=int(GATE_STOPPED_REFRESH_SECONDS) + 1
    )
    core.cycle()
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["solo"].status_headline == "Hold"


def test_selected_stopped_reads_at_most_every_120_seconds() -> None:
    """A selected stopped Worker is re-read at most every 120 s."""
    assert int(GATE_STOPPED_REFRESH_SECONDS) == 120
    host = FakeHost([stopped("solo")])
    core, current = make_core(host, utc())
    core.set_selected("solo", True)
    core.cycle()
    assert len(host.status_reads) == 2
    assert len(host.attempt_reads) == 2
    for _ in range(119):
        current[0] = current[0] + timedelta(seconds=1)
        core.cycle()
        assert len(host.status_reads) == 2
        assert len(host.attempt_reads) == 2
    current[0] = current[0] + timedelta(seconds=1)
    core.cycle()
    assert len(host.status_reads) == 3
    assert len(host.attempt_reads) == 3


def test_selecting_unselected_makes_gate_due_at_once() -> None:
    """Selecting an unselected Worker re-reads its Gate next cycle."""
    host = FakeHost([stopped("solo")])
    core, current = make_core(host, utc())
    assert len(host.status_reads) == 1
    current[0] = utc() + timedelta(seconds=10)
    core.cycle()
    assert len(host.status_reads) == 1
    core.set_selected("solo", True)
    core.cycle()
    assert len(host.status_reads) == 2
    assert len(host.attempt_reads) == 2
