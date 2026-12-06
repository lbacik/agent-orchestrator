"""Hold and needs-attention: RUN never overrides a deliberate pause."""

from collections.abc import Callable
from datetime import datetime, timedelta, timezone

from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer, QueueItem
from agent_orchestrator.state_store import StateStore


def utc(hour: int = 12, minute: int = 0) -> datetime:
    """Return a fixed UTC morning for Hold fixtures."""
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


def select_all(core: OrchestratorCore, names: list[str]) -> None:
    """Select every named Worker."""
    for name in names:
        core.set_selected(name, True)


def stop_external(host: FakeHost, worker_name: str) -> None:
    """Simulate an external docker stop without a RUN stop call."""
    host.remove_container(f"c-{worker_name}")
    host.add_container(stopped(worker_name))


def test_hold_external_stop_never_started_and_logged_once() -> None:
    """Closed Intake by non-orch- is Hold: no start/resume, hold logged once."""
    host = FakeHost([running("low"), running("high")])
    host.set_queue_items("high", [QueueItem("org/repo", 1)])
    host.set_queue_items("low", [QueueItem("org/repo", 1)])
    core, current = make_core(host, utc())
    select_all(core, ["low", "high"])
    core.set_priority("high", 90)
    core.set_priority("low", 10)
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    stop_external(host, "high")
    host.external_stop_command("high", "ext-1")
    core.cycle()
    core.cycle()
    core.cycle()
    assert "c-high" not in host.start_calls
    assert host.contract_resume_calls == []
    assert host.contract_stop_calls == []
    hold_skips = [
        e
        for e in core.operation_entries()
        if e.action == "skip" and e.reason.get("code") == "hold"
    ]
    assert len(hold_skips) == 1
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["high"].status_headline == "Hold"


def test_hold_closed_with_no_stop_is_hold() -> None:
    """Closed Intake with no stop among newest 20 is a Hold."""
    host = FakeHost([stopped("solo")])
    host.set_queue_items("solo", [QueueItem("org/repo", 1)])
    core, current = make_core(host, utc())
    select_all(core, ["solo"])
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    host.set_intake("solo", "closed")
    current[0] = utc() + timedelta(seconds=121)
    core.cycle()
    core.cycle()
    assert "c-solo" not in host.start_calls
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["solo"].status_headline == "Hold"
    hold_skips = [
        e
        for e in core.operation_entries()
        if e.action == "skip" and e.reason.get("code") == "hold"
    ]
    assert hold_skips != []


def test_held_paused_running_reclaimed_without_new_stop() -> None:
    """A held paused running Worker is docker-stopped when its slot is needed."""
    host = FakeHost([running("low"), stopped("high")])
    host.set_queue_items("high", [QueueItem("org/repo", 7)])
    host.set_queue_items("low", [QueueItem("org/repo", 7)])
    core, current = make_core(host, utc())
    select_all(core, ["low", "high"])
    core.set_priority("high", 90)
    core.set_priority("low", 10)
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    host.external_stop_command("low", "ext-hold")
    host.set_instance_state("low", "paused")
    current[0] = utc() + timedelta(seconds=61)
    core.cycle()
    assert "c-low" in host.stop_calls
    assert host.contract_stop_calls == []
    by_state = {c.worker_name: c.docker_state for c in host.discover()}
    assert by_state["low"] == "stopped"
    core.cycle()
    assert "c-high" in host.start_calls


def test_needs_attention_recovering_no_action_but_occupies_slot() -> None:
    """A recovering Worker is left alone but still counts toward the limit."""
    host = FakeHost([running("busy"), stopped("idle")])
    host.set_queue_items("busy", [QueueItem("org/repo", 1)])
    host.set_queue_items("idle", [QueueItem("org/repo", 2)])
    core, current = make_core(host, utc())
    select_all(core, ["busy", "idle"])
    core.set_priority("idle", 90)
    core.set_priority("busy", 10)
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    host.set_instance_state("busy", "recovering")
    current[0] = utc() + timedelta(seconds=61)
    core.cycle()
    core.cycle()
    assert host.contract_stop_calls == []
    assert "c-idle" not in host.start_calls
    assert "c-busy" not in host.stop_calls
    assert core.running_count == 1
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["busy"].status_headline == "Needs attention"


def test_needs_attention_retained_no_action() -> None:
    """A Worker holding a Retained Attempt is left alone."""
    host = FakeHost([running("low"), stopped("high")])
    host.set_queue_items("high", [QueueItem("org/repo", 5)])
    host.set_queue_items("low", [QueueItem("org/repo", 5)])
    core, current = make_core(host, utc())
    select_all(core, ["low", "high"])
    core.set_priority("high", 90)
    core.set_priority("low", 10)
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    host.set_retained_attempt("low", "att-9")
    host.set_instance_state("low", "recovering")
    current[0] = utc() + timedelta(seconds=61)
    core.cycle()
    core.cycle()
    assert host.contract_stop_calls == []
    assert "c-high" not in host.start_calls
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["low"].status_headline == "Needs attention"
    # A stopped Retained Attempt is skipped with needs-attention.
    host2 = FakeHost([stopped("solo")])
    host2.set_queue_items("solo", [QueueItem("org/repo", 5)])
    core2, current2 = make_core(host2, utc())
    select_all(core2, ["solo"])
    core2.cycle()
    core2.set_running_limit(1)
    core2.set_run_enabled(True)
    host2.set_retained_attempt("solo", "att-9")
    current2[0] = utc() + timedelta(seconds=121)
    core2.cycle()
    core2.cycle()
    assert "c-solo" not in host2.start_calls
    rows2 = {row.worker_name: row for row in core2.worker_rows()}
    assert rows2["solo"].status_headline == "Needs attention"
    skips2 = [
        e
        for e in core2.operation_entries()
        if e.action == "skip" and e.reason.get("code") == "needs-attention"
    ]
    assert skips2 != []


def test_needs_attention_unfinished_offline_no_start() -> None:
    """A stopped Worker with an unfinished Attempt (Offline Read) is left alone."""
    host = FakeHost([stopped("solo")])
    host.set_queue_items("solo", [QueueItem("org/repo", 3)])
    core, current = make_core(host, utc())
    select_all(core, ["solo"])
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    host.set_unfinished_attempt("solo", "att-u")
    current[0] = utc() + timedelta(seconds=121)
    core.cycle()
    core.cycle()
    assert "c-solo" not in host.start_calls
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["solo"].status_headline == "Needs attention"
    skips = [
        e
        for e in core.operation_entries()
        if e.action == "skip" and e.reason.get("code") == "needs-attention"
    ]
    assert skips != []


def test_new_hold_logged_as_observed() -> None:
    """A new Hold is logged with source observed."""
    host = FakeHost([running("alpha")])
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
    core, current = make_core(host, utc())
    select_all(core, ["alpha"])
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    core.cycle()
    before = [
        e
        for e in core.operation_entries()
        if e.source == "observed" and e.action == "hold"
    ]
    assert before == []
    host.external_stop_command("alpha", "ext-new")
    current[0] = utc() + timedelta(seconds=61)
    core.cycle()
    observed = [
        e
        for e in core.operation_entries()
        if e.source == "observed" and e.action == "hold"
    ]
    assert len(observed) == 1
    assert observed[0].worker_name == "alpha"


def test_hold_row_shows_closed_intake() -> None:
    """A held Worker shows the closed Intake the Orchestrator last read."""
    host = FakeHost([stopped("solo")])
    host.set_queue_items("solo", [QueueItem("org/repo", 1)])
    core, current = make_core(host, utc())
    select_all(core, ["solo"])
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    host.external_stop_command("solo", "ext-1")
    current[0] = utc() + timedelta(seconds=121)
    core.cycle()
    core.cycle()
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["solo"].status_headline == "Hold"
    assert rows["solo"].intake == "closed"


def test_unknown_gate_row_shows_unknown_intake() -> None:
    """A Worker whose gate was never read shows unknown Intake, not open."""
    host = FakeHost([stopped("solo")])
    host.set_queue_items("solo", [QueueItem("org/repo", 1)])
    host.hold_status_reads = True
    core, _current = make_core(host, utc())
    select_all(core, ["solo"])
    core.cycle()
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["solo"].intake == "unknown"
