"""Preemption and Running limit changes (#25)."""

from collections.abc import Callable
from datetime import datetime, timezone

from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer, QueueItem
from agent_orchestrator.operation_log import format_entry_text
from agent_orchestrator.state_store import StateStore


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


def stopped(name: str) -> DiscoveredContainer:
    """Return a stopped container fixture."""
    return DiscoveredContainer(
        container_id=f"c-{name}",
        worker_name=name,
        engine="engine-a",
        docker_state="stopped",
        capabilities=("queue",),
    )


def make_core(host: FakeHost, start: datetime) -> OrchestratorCore:
    """Build a core on the Fake Host with an injected clock."""
    _, clock = make_clock(start)
    store = StateStore(None, clock=clock)
    core = OrchestratorCore(host, store)
    core.cycle()
    return core


def select_all(core: OrchestratorCore, names: list[str]) -> None:
    """Select every named Worker."""
    for name in names:
        core.set_selected(name, True)


def stop_external(host: FakeHost, worker_name: str) -> None:
    """Simulate an external stop without recording a RUN stop call."""
    host.remove_container(f"c-{worker_name}")
    host.add_container(stopped(worker_name))


def test_preemption_drains_busy_lowest_priority() -> None:
    """Higher Priority stopped with Uncovered drains a busy lowest-Priority running."""
    host = FakeHost([running("low"), running("mid"), running("high")])
    host.set_queue_items("low", [QueueItem("org/repo", 1)])
    host.set_queue_items("mid", [QueueItem("org/repo", 2)])
    host.set_queue_items("high", [QueueItem("org/repo", 3)])
    core = make_core(host, utc())
    select_all(core, ["low", "mid", "high"])
    core.set_priority("low", 10)
    core.set_priority("mid", 20)
    core.set_priority("high", 90)
    core.cycle()
    core.set_running_limit(2)
    core.set_run_enabled(True)
    stop_external(host, "high")
    core.cycle()
    assert core.drains_in_progress == ("low",)
    views = core.drain_views
    assert len(views) == 1
    assert views[0].victim == "low"
    assert views[0].successor == "high"
    assert views[0].kind == "preemption"
    drains = [e for e in core.operation_entries() if e.action == "drain" and e.outcome == "draining"]
    assert len(drains) == 1
    assert drains[0].reason.get("kind") == "preemption"
    assert "preempted" in format_entry_text(drains[0])
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["low"].status_headline == "Preemption"


def test_equal_priority_never_preempts() -> None:
    """Equal Priority never causes a Drain."""
    host = FakeHost([running("low"), running("high")])
    host.set_queue_items("low", [QueueItem("org/repo", 1)])
    host.set_queue_items("high", [QueueItem("org/repo", 2)])
    core = make_core(host, utc())
    select_all(core, ["low", "high"])
    core.set_priority("low", 50)
    core.set_priority("high", 50)
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    stop_external(host, "high")
    core.cycle()
    assert len(core.drains_in_progress) == 0
    assert host.contract_stop_calls == []


def test_lowering_limit_drains_idle_first() -> None:
    """Lowering the limit Drains idle Workers before busy lower-Priority ones."""
    host = FakeHost([running("idle_high"), running("busy_low"), running("busy_mid")])
    for name in ["idle_high", "busy_low", "busy_mid"]:
        host.set_queue_items(name, [QueueItem("org/repo", 1)])
    core = make_core(host, utc())
    select_all(core, ["idle_high", "busy_low", "busy_mid"])
    core.set_priority("idle_high", 30)
    core.set_priority("busy_low", 10)
    core.set_priority("busy_mid", 20)
    core.set_running_limit(3)
    core.set_run_enabled(True)
    core.cycle()
    host.start_attempt("busy_low")
    host.start_attempt("busy_mid")
    core.set_running_limit(2)
    core.cycle()
    assert core.drains_in_progress == ("idle_high",)
    assert core.drain_views[0].kind == "limit"


def test_lowering_limit_drains_lowest_priority_never_unselected() -> None:
    """Lowering drains lowest Priority first, never unselected, until limit met."""
    host = FakeHost([running("a"), running("b"), running("c"), running("out")])
    for name in ["a", "b", "c", "out"]:
        host.set_queue_items(name, [QueueItem("org/repo", 1)])
    core = make_core(host, utc())
    select_all(core, ["a", "b", "c"])
    core.set_priority("a", 10)
    core.set_priority("b", 20)
    core.set_priority("c", 30)
    core.set_running_limit(4)
    core.set_run_enabled(True)
    core.cycle()
    assert len(core.drains_in_progress) == 0
    core.set_running_limit(2)
    core.cycle()
    victims: list[str] = sorted(core.drains_in_progress)
    assert victims == ["a", "b"]
    assert "out" not in victims
    for view in core.drain_views:
        assert view.kind == "limit"


def test_raising_limit_cancels_with_resume() -> None:
    """Raising the limit cancels the lowering Drains with resume."""
    host = FakeHost([running("a"), running("b")])
    for name in ["a", "b"]:
        host.set_queue_items(name, [QueueItem("org/repo", 1)])
    core = make_core(host, utc())
    select_all(core, ["a", "b"])
    core.set_priority("a", 10)
    core.set_priority("b", 20)
    core.set_running_limit(2)
    core.set_run_enabled(True)
    core.cycle()
    core.set_running_limit(1)
    core.cycle()
    assert len(core.drains_in_progress) == 1
    operation_id = core.drain_views[0].operation_id
    core.set_running_limit(2)
    core.cycle()
    assert len(core.drains_in_progress) == 0
    assert len(host.contract_resume_calls) >= 1
    cancelled = [e for e in core.operation_entries() if e.outcome == "cancelled"]
    assert operation_id in {e.operation_id for e in cancelled}
    assert any(e.reason.get("cause") == "limit-raised" for e in cancelled)


def test_cancelled_limit_drain_is_not_recovered_on_stale_status() -> None:
    """A cancelled limit Drain is not rebuilt when the Worker still shows it."""
    host = FakeHost([running("a"), running("b")])
    for name in ["a", "b"]:
        host.set_queue_items(name, [QueueItem("org/repo", 1)])
    core = make_core(host, utc())
    select_all(core, ["a", "b"])
    core.set_priority("a", 10)
    core.set_priority("b", 20)
    core.set_running_limit(2)
    core.set_run_enabled(True)
    core.cycle()
    host.start_attempt("a", "att-1")
    host.start_attempt("b", "att-1")
    core.set_running_limit(1)
    core.cycle()
    assert list(core.drains_in_progress) == ["a"]
    assert host.contract_stop_calls != []
    request_id = host.contract_stop_calls[-1][1]
    core.set_running_limit(2)
    core.cycle()
    assert len(core.drains_in_progress) == 0
    assert len(host.contract_resume_calls) == 1
    # The Worker has not applied the resume yet: its status still shows
    # the old `pending_stop` that RUN has just cancelled.
    host._pending_stop["a"] = request_id
    host.set_intake("a", "closed")
    host.set_instance_state("a", "draining")
    resumes_before = len(host.contract_resume_calls)
    drains_before = len(
        [e for e in core.operation_entries() if e.action == "drain"]
    )
    core.cycle()
    assert len(core.drains_in_progress) == 0
    assert len(host.contract_resume_calls) == resumes_before
    assert (
        len([e for e in core.operation_entries() if e.action == "drain"])
        == drains_before
    )
    recovered = [
        e
        for e in core.operation_entries()
        if e.action == "drain"
        and e.outcome == "draining"
        and e.reason.get("request_id") == request_id
        and e.reason.get("recovered") is True
    ]
    assert recovered == []


def test_manual_start_over_limit_converged_by_drain() -> None:
    """A manual docker start over the limit is converged back by Drains."""
    host = FakeHost([running("a"), stopped("b")])
    host.set_queue_items("a", [QueueItem("org/repo", 1)])
    host.set_queue_items("b", [QueueItem("org/repo", 1)])
    core = make_core(host, utc())
    select_all(core, ["a", "b"])
    core.set_priority("a", 10)
    core.set_priority("b", 20)
    core.set_running_limit(1)
    core.set_run_enabled(True)
    core.cycle()
    assert len(core.drains_in_progress) == 0
    host.start("c-b")
    core.cycle()
    assert len(core.drains_in_progress) == 1
    assert core.drain_views[0].kind == "limit"


def test_manually_stopped_selected_restarts_on_free_slot() -> None:
    """A manually stopped selected Worker with Uncovered Demand restarts."""
    host = FakeHost([running("a"), running("b")])
    host.set_queue_items("a", [QueueItem("org/repo", 1)])
    host.set_queue_items("b", [QueueItem("org/repo", 2)])
    core = make_core(host, utc())
    select_all(core, ["a", "b"])
    core.set_priority("a", 10)
    core.set_priority("b", 20)
    core.set_running_limit(2)
    core.set_run_enabled(True)
    core.cycle()
    stop_external(host, "b")
    core.cycle()
    assert "c-b" in host.start_calls


def test_log_and_status_distinguish_drain_kinds() -> None:
    """Operation log and Status distinguish preemption, limit and rotation Drains."""
    host = FakeHost([running("low"), running("high")])
    host.set_queue_items("high", [QueueItem("org/repo", 1), QueueItem("org/repo", 2)])
    host.set_queue_items("low", [QueueItem("org/repo", 1)])
    core = make_core(host, utc())
    select_all(core, ["low", "high"])
    core.set_priority("high", 90)
    core.set_priority("low", 10)
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    stop_external(host, "high")
    core.cycle()
    assert core.drain_views[0].kind == "rotation"
    rotation_entries = [e for e in core.operation_entries() if e.action == "drain"]
    assert any("rotation" in format_entry_text(e) for e in rotation_entries)
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["low"].status_headline == "Draining"
    assert "rotation" in rows["low"].status_detail

    host2 = FakeHost([running("a"), running("b")])
    for name in ["a", "b"]:
        host2.set_queue_items(name, [QueueItem("org/repo", 1)])
    core2 = make_core(host2, utc())
    select_all(core2, ["a", "b"])
    core2.set_priority("a", 10)
    core2.set_priority("b", 20)
    core2.set_running_limit(2)
    core2.set_run_enabled(True)
    core2.cycle()
    core2.set_running_limit(1)
    core2.cycle()
    assert core2.drain_views[0].kind == "limit"
    limit_entries = [e for e in core2.operation_entries() if e.action == "drain"]
    assert any("Running limit" in format_entry_text(e) for e in limit_entries)
    rows2 = {row.worker_name: row for row in core2.worker_rows()}
    limit_victim = core2.drain_views[0].victim
    assert "Running limit" in rows2[limit_victim].status_detail

def test_preemption_drain_records_uncovered_demand() -> None:
    """A preemption Drain logs the successor's and the victim's Uncovered Demand."""
    host = FakeHost([running("low"), running("mid"), running("high")])
    host.set_queue_items("low", [QueueItem("org/repo", 1)])
    host.set_queue_items("mid", [QueueItem("org/repo", 2)])
    host.set_queue_items("high", [QueueItem("org/repo", 3)])
    core = make_core(host, utc())
    select_all(core, ["low", "mid", "high"])
    core.set_priority("low", 10)
    core.set_priority("mid", 20)
    core.set_priority("high", 90)
    core.cycle()
    core.set_running_limit(2)
    core.set_run_enabled(True)
    stop_external(host, "high")
    core.cycle()
    drains = [
        entry
        for entry in core.operation_entries()
        if entry.action == "drain" and entry.outcome == "draining"
    ]
    assert len(drains) == 1
    assert drains[0].reason.get("kind") == "preemption"
    assert drains[0].reason.get("uncovered") == {"high": 1, "low": 1}
    text = format_entry_text(drains[0])
    assert "high: Uncovered Demand 1; low: Uncovered Demand 1" in text


def test_limit_drain_records_victim_uncovered_demand() -> None:
    """A limit Drain logs the victim's Uncovered Demand."""
    host = FakeHost([running("a"), running("b")])
    for name in ["a", "b"]:
        host.set_queue_items(name, [QueueItem("org/repo", 1)])
    core = make_core(host, utc())
    select_all(core, ["a", "b"])
    core.set_priority("a", 10)
    core.set_priority("b", 20)
    core.set_running_limit(2)
    core.set_run_enabled(True)
    core.cycle()
    core.set_running_limit(1)
    core.cycle()
    drains = [
        entry
        for entry in core.operation_entries()
        if entry.action == "drain" and entry.outcome == "draining"
    ]
    assert len(drains) == 1
    assert drains[0].reason.get("kind") == "limit"
    assert drains[0].reason.get("uncovered") == {"a": 0}
    text = format_entry_text(drains[0])
    assert "a: Uncovered Demand 0" in text


def test_limit_drain_records_unknown_uncovered_demand() -> None:
    """A limit Drain with an unknown Queue Count logs it as unknown."""
    host = FakeHost([running("a"), running("b")])
    host.set_queue_items("b", [QueueItem("org/repo", 1)])
    host.set_queue_unavailable("a", True)
    core = make_core(host, utc())
    select_all(core, ["a", "b"])
    core.set_priority("a", 10)
    core.set_priority("b", 20)
    core.set_running_limit(2)
    core.set_run_enabled(True)
    core.cycle()
    core.set_running_limit(1)
    core.cycle()
    drains = [
        entry
        for entry in core.operation_entries()
        if entry.action == "drain" and entry.outcome == "draining"
    ]
    assert len(drains) == 1
    assert drains[0].reason.get("kind") == "limit"
    assert drains[0].reason.get("uncovered") == {"a": None}
    text = format_entry_text(drains[0])
    assert "a: Uncovered Demand unknown" in text
