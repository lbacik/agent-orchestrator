"""Drain cancellation, release on unselect, and STOP (#24)."""

from collections.abc import Callable
from datetime import datetime, timezone

from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer, QueueItem
from agent_orchestrator.state_store import StateStore


def utc(hour: int = 12, minute: int = 0) -> datetime:
    return datetime(2026, 12, 2, hour, minute, tzinfo=timezone.utc)


def make_clock(start: datetime) -> tuple[list[datetime], Callable[[], datetime]]:
    current: list[datetime] = [start]
    def clock() -> datetime:
        return current[0]
    return current, clock


def running(name: str, engine: str = "engine-a") -> DiscoveredContainer:
    return DiscoveredContainer(
        container_id=f"c-{name}",
        worker_name=name,
        engine=engine,
        docker_state="running",
        capabilities=("queue",),
    )


def stopped(name: str, engine: str = "engine-a") -> DiscoveredContainer:
    return DiscoveredContainer(
        container_id=f"c-{name}",
        worker_name=name,
        engine=engine,
        docker_state="stopped",
        capabilities=("queue",),
    )


def make_core(host: FakeHost, start: datetime) -> OrchestratorCore:
    _, clock = make_clock(start)
    store = StateStore(None, clock=clock)
    core = OrchestratorCore(host, store)
    core.cycle()
    return core


def select_all(core: OrchestratorCore, names: list[str]) -> None:
    for name in names:
        core.set_selected(name, True)


def stop_external(host: FakeHost, worker_name: str) -> None:
    host.remove_container(f"c-{worker_name}")
    host.add_container(stopped(worker_name, engine=_engine_of(host, worker_name)))


def _engine_of(host: FakeHost, worker_name: str) -> str:
    for c in host.discover():
        if c.worker_name == worker_name:
            return c.engine
    return "engine-a"


def rotation_pair() -> tuple[FakeHost, OrchestratorCore]:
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
    return host, core


def test_cancel_when_successor_loses_uncovered_demand() -> None:
    host, core = rotation_pair()
    core.cycle()
    assert core.drains_in_progress == ("low",)
    operation_id = core.drain_views[0].operation_id
    # Successor loses Uncovered Demand: empty its queue.
    host.set_queue_items("high", [])
    core.cycle()
    assert len(core.drains_in_progress) == 0
    # Victim was resumed with RUN-owned Intake.
    assert ("c-low",) == tuple(c for c, _, _ in host.contract_resume_calls for c in [c] if c == "c-low") or any(c == "c-low" for c, _, _ in host.contract_resume_calls)
    assert host.get_intake("low") == "open"
    cancelled = [e for e in core.operation_entries() if e.outcome == "cancelled"]
    assert operation_id in {e.operation_id for e in cancelled}
    assert any(e.reason.get("cause") == "successor-no-uncovered-demand" for e in cancelled)


def test_cancel_when_successor_unselected() -> None:
    host, core = rotation_pair()
    core.cycle()
    assert core.drains_in_progress == ("low",)
    operation_id = core.drain_views[0].operation_id
    core.set_selected("high", False)
    core.cycle()
    assert len(core.drains_in_progress) == 0
    assert any(c == "c-low" for c, _, _ in host.contract_resume_calls)
    assert host.get_intake("low") == "open"
    cancelled = [e for e in core.operation_entries() if e.outcome == "cancelled"]
    assert operation_id in {e.operation_id for e in cancelled}
    assert any(e.reason.get("cause") == "successor-unselected" for e in cancelled)


def test_cancel_when_priority_change_outranks_successor() -> None:
    # Busy victim keeps Uncovered Demand, isolating the Priority reason:
    # a preemption Drain is cancelled once the victim outranks the successor.
    host = FakeHost([running("low"), running("high")])
    host.set_queue_items("high", [QueueItem("org/repo", 2)])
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
    assert core.drains_in_progress == ("low",)
    assert core.drain_views[0].kind == "preemption"
    operation_id = core.drain_views[0].operation_id
    core.set_priority("low", 95)
    core.cycle()
    assert len(core.drains_in_progress) == 0
    assert any(c == "c-low" for c, _, _ in host.contract_resume_calls)
    cancelled = [e for e in core.operation_entries() if e.outcome == "cancelled"]
    assert operation_id in {e.operation_id for e in cancelled}
    assert any(e.reason.get("cause") == "priority-changed" for e in cancelled)


def test_rotation_survives_priority_change_when_victim_idle() -> None:
    # Idle victim stays at zero Uncovered Demand: a rotation Drain ignores
    # Priority, so outranking the successor must not cancel it.
    host = FakeHost([running("low"), running("high")])
    host.set_queue_items("high", [QueueItem("org/repo", 1)])
    host.set_queue_items("low", [])
    core = make_core(host, utc())
    select_all(core, ["low", "high"])
    core.set_priority("high", 90)
    core.set_priority("low", 10)
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    stop_external(host, "high")
    core.cycle()
    assert core.drains_in_progress == ("low",)
    assert core.drain_views[0].kind == "rotation"
    operation_id = core.drain_views[0].operation_id
    core.set_priority("low", 95)
    core.cycle()
    cancelled = [e for e in core.operation_entries() if e.outcome == "cancelled"]
    assert not any(
        e.operation_id == operation_id and e.reason.get("cause") == "priority-changed"
        for e in cancelled
    )
    assert not any(c == "c-low" for c, _, _ in host.contract_resume_calls)
    # The rotation converges: victim Docker-stopped, successor started.
    assert "c-low" in host.stop_calls
    assert "c-high" in host.start_calls


def test_unselect_running_victim_cancels_with_resume() -> None:
    host, core = rotation_pair()
    core.cycle()
    assert core.drains_in_progress == ("low",)
    core.set_selected("low", False)
    core.cycle()
    assert len(core.drains_in_progress) == 0
    assert any(c == "c-low" for c, _, _ in host.contract_resume_calls)
    assert host.get_intake("low") == "open"


def test_unselect_stopped_produces_no_host_call() -> None:
    host = FakeHost([stopped("solo")])
    host.set_queue_items("solo", [])
    core = make_core(host, utc())
    core.set_selected("solo", True)
    core.cycle()
    calls_before = (list(host.start_calls), list(host.stop_calls), list(host.contract_stop_calls), list(host.contract_resume_calls))
    core.set_selected("solo", False)
    core.cycle()
    assert host.start_calls == calls_before[0]
    assert host.stop_calls == calls_before[1]
    assert host.contract_stop_calls == calls_before[2]
    assert host.contract_resume_calls == calls_before[3]


def test_unselected_running_counts_toward_limit_and_never_drained() -> None:
    host = FakeHost([running("out"), stopped("in")])
    host.set_queue_items("in", [QueueItem("org/repo", 1)])
    host.set_queue_items("out", [QueueItem("org/repo", 9)])
    core = make_core(host, utc())
    core.set_selected("in", True)
    # "out" stays unselected but running.
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    core.cycle()
    # Unselected running occupies the slot: no start, no drain.
    assert host.start_calls == []
    assert host.contract_stop_calls == []
    assert len(core.drains_in_progress) == 0
    assert core.running_count == 1
    assert core.running_unselected_count == 1


def test_stop_cancels_with_resume_and_inflight_completes() -> None:
    host, core = rotation_pair()
    core.cycle()
    assert core.drains_in_progress == ("low",)
    # Victim is paused with no Attempt: ready, Docker op in flight next cycle.
    status = host.read_status("c-low")
    assert status.instance_state == "paused"
    core.set_run_enabled(False)
    core.cycle()
    # STOP cancelled waiting drains with resume; ready drain completed its
    # Docker pair and is logged.
    assert len(core.drains_in_progress) == 0
    # Either resumed (waiting case) or finished (ready case) must be logged.
    actions = {(e.action, e.outcome) for e in core.operation_entries()}
    # Resume for RUN-owned Intake when victim still running, or docker ops when ready.
    assert ("drain", "cancelled") in actions or ("docker-stop", "stopped") in actions
    # If still running with RUN-owned Intake, intake is open after resume.
    # If finished, successor started and victim stopped.
    if host.get_intake("low") == "open":
        assert any(c == "c-low" for c, _, _ in host.contract_resume_calls)
    else:
        assert "c-low" in host.stop_calls


def test_stop_then_manual_start_shows_intake_closed() -> None:
    host, core = rotation_pair()
    core.cycle()
    core.cycle()
    # Rotation finished: low stopped with closed Intake, high running.
    assert host.get_intake("low") == "closed"
    core.set_run_enabled(False)
    # Operator starts the RUN-stopped Worker by hand after STOP.
    host.start("c-low")
    core.cycle()
    rows = {r.worker_name: r for r in core.worker_rows()}
    assert rows["low"].docker_state == "running"
    assert rows["low"].intake == "closed"
    assert "Intake is closed" in rows["low"].status_detail


def test_resume_on_open_intake_counts_as_success_both_engines() -> None:
    # coding-agent answers completed on open Intake.
    host = FakeHost([running("a", engine="coding-agent")])
    host.set_queue_items("a", [QueueItem("org/repo", 1)])
    core = make_core(host, utc())
    core.set_selected("a", True)
    core.cycle()
    # Intake already open: resume should succeed without failure.
    host.request_resume("c-a", "orch-test1", host.repository_for("a"))
    # FakeHost records completed for coding-agent; no exception means success.
    assert host.get_intake("a") == "open"
    # simple-coding-agent answers rejected on open Intake: core treats as success.
    host2 = FakeHost([running("b", engine="simple-coding-agent")])
    host2.set_queue_items("b", [QueueItem("org/repo", 1)])
    core2 = make_core(host2, utc())
    core2.set_selected("b", True)
    core2.cycle()
    try:
        host2.request_resume("c-b", "orch-test2", host2.repository_for("b"))
    except Exception as exc:
        from agent_orchestrator.host import HostError
        assert isinstance(exc, HostError)
        assert exc.outcome == "rejected"
    else:
        raise AssertionError("expected rejected for simple engine on open intake")
    # Core cancellation path treats rejected-on-open as resumed:
    # build a drain with simple engine victim, then cancel with intake open.
    host3 = FakeHost([running("low", engine="simple-coding-agent"), running("high", engine="simple-coding-agent")])
    host3.set_queue_items("high", [QueueItem("org/repo", 1), QueueItem("org/repo", 2)])
    host3.set_queue_items("low", [QueueItem("org/repo", 1)])
    core3 = make_core(host3, utc())
    core3.set_selected("low", True)
    core3.set_selected("high", True)
    core3.set_priority("high", 90)
    core3.set_priority("low", 10)
    core3.cycle()
    core3.set_running_limit(1)
    core3.set_run_enabled(True)
    # stop high externally, keeping simple engine
    c = [x for x in host3.discover() if x.worker_name == "high"][0]
    host3.remove_container(c.container_id)
    from agent_orchestrator.host import DiscoveredContainer as DC
    host3.add_container(DC(container_id=c.container_id, worker_name="high", engine="simple-coding-agent", docker_state="stopped", capabilities=("queue",)))
    core3.cycle()
    assert core3.drains_in_progress == ("low",)
    # Open the victim Intake without a command (simulates already-open race),
    # then invalidate the successor so cancellation resumes on open Intake.
    host3.set_intake("low", "open")
    host3.set_queue_items("high", [])
    core3.cycle()
    assert len(core3.drains_in_progress) == 0
    resumed = [e for e in core3.operation_entries() if e.action == "resume" and e.outcome == "resumed"]
    assert len(resumed) >= 1
