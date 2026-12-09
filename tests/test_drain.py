"""RUN lazy rotation: Drains, parallel progress, superseded and safety."""

from collections.abc import Callable
from datetime import datetime, timedelta, timezone

from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.host import DiscoveredContainer, QueueItem
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.operation_log import format_entry_text
from agent_orchestrator.state_store import StateStore


def utc(hour: int = 12, minute: int = 0) -> datetime:
    """Return a fixed UTC morning for rotation fixtures."""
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
    current, clock = make_clock(start)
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


def rotation_pair() -> tuple[FakeHost, OrchestratorCore]:
    """Build a full host: low running with zero Uncovered, high stopped with Demand."""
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


def test_drain_stopped_demand_rotates_zero_uncovered_victim() -> None:
    """A stopped Worker with Demand drains a running Worker with zero Uncovered."""
    host, core = rotation_pair()
    core.cycle()

    assert len(host.contract_stop_calls) == 1
    container_id, request_id, expect_repo = host.contract_stop_calls[0]
    assert container_id == "c-low"
    assert request_id.startswith("orch-")
    import re

    from agent_orchestrator.host import REQUEST_ID_PATTERN

    assert re.match(REQUEST_ID_PATTERN, request_id) is not None
    assert expect_repo != ""
    status = host.read_status("c-low")
    assert status.intake == "closed"
    assert status.instance_state == "paused"
    assert status.has_attempt is False
    assert core.drains_in_progress == ("low",)
    views = core.drain_views
    assert len(views) == 1
    assert views[0].victim == "low"
    assert views[0].successor == "high"

    # Second cycle finishes the rotation: docker stop then docker start.
    docker_stops_before = list(host.stop_calls)
    core.cycle()
    assert "c-low" in host.stop_calls[len(docker_stops_before):] or "c-low" in host.stop_calls
    assert "c-high" in host.start_calls
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["high"].docker_state == "running"
    assert rows["low"].docker_state == "stopped"
    assert len(core.drains_in_progress) == 0


def test_equal_priority_rotation_drains_idle_victim() -> None:
    """An idle running Worker rotates at equal Priority when its slot is needed."""
    host = FakeHost([running("low"), running("high")])
    host.set_queue_items("high", [QueueItem("org/repo", 1)])
    host.set_queue_items("low", [])
    core = make_core(host, utc())
    select_all(core, ["low", "high"])
    core.set_priority("high", 50)
    core.set_priority("low", 50)
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    stop_external(host, "high")
    core.cycle()
    assert core.drains_in_progress == ("low",)
    views = core.drain_views
    assert len(views) == 1
    assert views[0].victim == "low"
    assert views[0].successor == "high"
    assert views[0].kind == "rotation"
    core.cycle()
    assert "c-low" in host.stop_calls
    assert "c-high" in host.start_calls


def test_rotation_progresses_when_status_reads_finish_in_alternating_cycles() -> None:
    host = FakeHost([running("a"), stopped("b")])
    host.status_reads_finish_next_cycle = True
    host.set_queue_items("a", [])
    host.set_queue_items("b", [])
    start = utc()
    current, clock = make_clock(start)
    core = OrchestratorCore(host, StateStore(None, clock=clock))
    core.cycle()
    select_all(core, ["a", "b"])
    core.set_running_limit(1)
    core.set_run_enabled(True)

    for second in range(1, 5):
        current[0] = start + timedelta(seconds=second)
        core.cycle()
    # B gains Demand after A's background action reads are already cycling.
    host.set_queue_items("b", [QueueItem("org/repo-b", 1)])
    for second in range(130, 145):
        current[0] = start + timedelta(seconds=second)
        core.cycle()

    assert host.stop_calls == ["c-a"]
    assert host.start_calls == ["c-b"]


def test_unknown_queue_victim_is_not_drained() -> None:
    """A running Worker with unknown Queue Count is treated as busy."""
    host = FakeHost([running("low"), running("high")])
    host.set_queue_items("high", [QueueItem("org/repo", 1)])
    host.set_queue_unavailable("low", True)
    core = make_core(host, utc())
    select_all(core, ["low", "high"])
    core.set_priority("high", 90)
    core.set_priority("low", 10)
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    stop_external(host, "high")
    core.cycle()

    assert host.contract_stop_calls == []
    assert len(core.drains_in_progress) == 0
    assert "c-high" not in host.start_calls


def test_rotation_call_order_and_shared_operation_id() -> None:
    """Stop (orch-, expect-repo) before docker stop before docker start, one id."""
    host, core = rotation_pair()
    core.cycle()
    core.cycle()

    order = [entry[0] for entry in host.call_order]
    assert "stop" in order
    first_stop = order.index("stop")
    stop_entry = host.call_order[first_stop]
    assert stop_entry[1] == "c-low"
    assert str(stop_entry[2]).startswith("orch-")
    assert str(stop_entry[3]) != ""
    assert "status" in order
    assert "docker-stop" in order
    assert "docker-start" in order
    assert first_stop < order.index("docker-stop")
    assert first_stop < order.index("docker-start")
    statuses_after_stop = [
        index
        for index, kind in enumerate(order)
        if kind == "status" and index > first_stop
    ]
    assert statuses_after_stop != []
    assert min(statuses_after_stop) < order.index("docker-stop")
    assert order.index("docker-stop") < order.index("docker-start")

    groups = core.operation_groups()
    rotation = None
    for group in groups:
        actions = {entry.action for entry in group.entries}
        if {"drain", "docker-stop", "start"} <= actions:
            rotation = group
            break
    assert rotation is not None
    assert len(rotation.entries) >= 3
    assert len({entry.operation_id for entry in rotation.entries}) == 1


def test_resume_only_when_run_closed_intake() -> None:
    """Resume follows start only when the newest stop/resume carries orch-."""
    # RUN closed the successor's Intake: resume is sent.
    host = FakeHost([running("low"), running("high")])
    host.set_queue_items("high", [QueueItem("org/repo", 9)])
    host.set_queue_items("low", [QueueItem("org/repo", 9)])
    core = make_core(host, utc())
    select_all(core, ["low", "high"])
    core.set_priority("high", 90)
    core.set_priority("low", 10)
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    stop_external(host, "high")
    host.request_stop("c-high", "orch-prior1", host.repository_for("high"))
    core.cycle()
    core.cycle()
    assert "c-high" in host.start_calls
    assert len(host.contract_resume_calls) == 1
    resume_container, resume_id, resume_repo = host.contract_resume_calls[0]
    assert resume_container == "c-high"
    assert resume_id.startswith("orch-")
    assert resume_repo != ""
    resumed = [
        e
        for e in core.operation_entries()
        if e.action == "resume" and e.outcome == "resumed"
    ]
    assert len(resumed) == 1

    # Externally closed Intake is a Hold: no start and no resume.
    host2 = FakeHost([running("low"), running("high")])
    host2.set_queue_items("high", [QueueItem("org/repo", 9)])
    host2.set_queue_items("low", [QueueItem("org/repo", 9)])
    core2 = make_core(host2, utc())
    select_all(core2, ["low", "high"])
    core2.set_priority("high", 90)
    core2.set_priority("low", 10)
    core2.cycle()
    core2.set_running_limit(1)
    core2.set_run_enabled(True)
    stop_external(host2, "high")
    host2.external_stop_command("high", "ext-holder")
    core2.cycle()
    core2.cycle()
    assert "c-high" not in host2.start_calls
    assert host2.contract_resume_calls == []
    hold_skips = [
        e
        for e in core2.operation_entries()
        if e.action == "skip" and e.reason.get("code") == "hold"
    ]
    assert hold_skips != []
    rows2 = {row.worker_name: row for row in core2.worker_rows()}
    assert rows2["high"].status_headline == "Hold"
    hold_observed = [
        e
        for e in core2.operation_entries()
        if e.source == "observed" and e.action == "hold"
    ]
    assert hold_observed != []


def test_table_and_strip_show_drains_in_progress() -> None:
    """The table rows and control strip show Drains with start time."""
    from fastapi.testclient import TestClient

    from agent_orchestrator.app import create_app

    host, core = rotation_pair()
    core.cycle()
    assert core.drains_in_progress == ("low",)
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["low"].status_headline == "Draining"
    assert "since" in rows["low"].status_detail
    assert rows["high"].status_headline == "Waiting for Drain"
    app = create_app(core)
    html = TestClient(app).get("/").text
    assert "Drains in progress" in html
    assert "since" in html
    assert "low" in html
    assert "high" in html
    assert core.drain_views[0].started_at.isoformat() in html


def test_two_drains_progress_in_parallel_docker_serialized() -> None:
    """Two Drains wait in parallel while Docker operations never overlap."""
    host = FakeHost(
        [running("low1"), running("low2"), running("high1"), running("high2")]
    )
    host.set_queue_items("high1", [QueueItem("org/repo", 1)])
    host.set_queue_items("high2", [QueueItem("org/repo", 2)])
    host.set_queue_items("low1", [QueueItem("org/repo", 1)])
    host.set_queue_items("low2", [QueueItem("org/repo", 2)])
    core = make_core(host, utc())
    select_all(core, ["low1", "low2", "high1", "high2"])
    core.set_priority("high1", 90)
    core.set_priority("high2", 80)
    core.set_priority("low1", 10)
    core.set_priority("low2", 20)
    core.cycle()
    core.set_running_limit(2)
    core.set_run_enabled(True)
    stop_external(host, "high1")
    stop_external(host, "high2")
    host.start_attempt("low1", "att-1")
    host.start_attempt("low2", "att-2")
    core.cycle()

    assert len(host.contract_stop_calls) == 2
    assert len(core.drains_in_progress) == 2
    assert host.max_concurrent_docker == 0

    host.complete_attempt("low1")
    host.complete_attempt("low2")
    core.cycle()
    # Only one rotation's Docker pair runs per cycle: one successor running.
    running_now = sorted(
        c.worker_name for c in host.discover() if c.docker_state == "running"
    )
    assert len(core.drain_views) == 1
    assert host.max_concurrent_docker <= 1
    core.cycle()
    assert len(core.drain_views) == 0
    assert len(core.drains_in_progress) == 0
    assert host.max_concurrent_docker <= 1
    assert "c-high1" in host.start_calls
    assert "c-high2" in host.start_calls
    # Each rotation shares one operation id: exactly two rotation groups.
    groups = core.operation_groups()
    rotations = [
        g for g in groups if {e.action for e in g.entries} >= {"drain", "start"}
    ]
    assert len(rotations) == 2


def test_external_change_supersedes_rotation() -> None:
    """An external change overtaking a RUN Operation ends it superseded."""
    host, core = rotation_pair()
    core.cycle()
    assert core.drains_in_progress == ("low",)
    operation_id = core.drain_views[0].operation_id
    # External change: someone else stops the victim outside RUN.
    host.stop("c-low")
    core.cycle()
    assert len(core.drains_in_progress) == 0
    superseded = [
        e for e in core.operation_entries() if e.outcome == "superseded"
    ]
    assert len(superseded) >= 1
    assert operation_id in {e.operation_id for e in superseded}
    # The next cycle decides afresh: the freed slot lets RUN start high directly.
    assert "c-high" in host.start_calls
    fresh_starts = [
        e
        for e in core.operation_entries()
        if e.action == "start" and e.worker_name == "high"
    ]
    assert fresh_starts != []
    assert all(e.operation_id != operation_id for e in fresh_starts)

    # External Intake overtake also supersedes.
    host2, core2 = rotation_pair()
    core2.cycle()
    assert core2.drains_in_progress == ("low",)
    operation_id2 = core2.drain_views[0].operation_id
    host2.external_stop_command("low", "ext-overtake")
    core2.cycle()
    superseded2 = [
        e for e in core2.operation_entries() if e.outcome == "superseded"
    ]
    assert operation_id2 in {e.operation_id for e in superseded2}


def test_safety_no_stop_before_paused_no_start_before_exited() -> None:
    """No docker stop before paused; no successor start before predecessor exited."""
    host, core = rotation_pair()
    core.cycle()
    victim_status = host.read_status("c-low")
    assert victim_status.instance_state == "paused"
    assert victim_status.has_attempt is False
    docker_stops = [c for c in host.call_order if c[0] == "docker-stop"]
    assert docker_stops == []

    core.cycle()
    order = [entry[0] for entry in host.call_order]
    first_docker_stop = order.index("docker-stop")
    statuses_before = [
        entry for entry in host.call_order[:first_docker_stop] if entry[0] == "status"
    ]
    assert statuses_before != []
    first_start = order.index("docker-start")
    assert first_docker_stop < first_start
    # The predecessor is confirmed stopped before the successor starts:
    # Fake Host shows the victim stopped and the successor running at the end.
    by_container: dict[str, str] = {}
    for container in host.discover():
        by_container[container.worker_name] = container.docker_state
    assert by_container["low"] == "stopped"
    assert by_container["high"] == "running"


def test_rotation_drain_records_uncovered_demand() -> None:
    """A rotation Drain logs the successor's and the victim's Uncovered Demand."""
    host, core = rotation_pair()
    core.cycle()
    drains = [
        entry
        for entry in core.operation_entries()
        if entry.action == "drain" and entry.outcome == "draining"
    ]
    assert len(drains) == 1
    assert drains[0].reason.get("kind") == "rotation"
    assert drains[0].reason.get("uncovered") == {"high": 2, "low": 0}
    text = format_entry_text(drains[0])
    assert "high: Uncovered Demand 2; low: Uncovered Demand 0" in text


def test_drain_stop_carries_worker_repository() -> None:
    """RUN `stop` carries the victim Worker's own repository."""
    host, core = rotation_pair()
    core.cycle()
    assert len(host.contract_stop_calls) == 1
    container_id, _, expect_repo = host.contract_stop_calls[0]
    assert container_id == "c-low"
    assert expect_repo == host.repository_for("low")
    assert expect_repo == host.read_status("c-low").repository


def test_drain_resume_carries_worker_repository() -> None:
    """RUN `resume` carries the target Worker's own repository."""
    host = FakeHost([running("low"), running("high")])
    host.set_queue_items("high", [QueueItem("org/repo", 9)])
    host.set_queue_items("low", [QueueItem("org/repo", 9)])
    core = make_core(host, utc())
    select_all(core, ["low", "high"])
    core.set_priority("high", 90)
    core.set_priority("low", 10)
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    stop_external(host, "high")
    host.request_stop("c-high", "orch-prior1", host.repository_for("high"))
    core.cycle()
    core.cycle()
    assert len(host.contract_resume_calls) == 1
    resume_container, _, resume_repo = host.contract_resume_calls[0]
    assert resume_container == "c-high"
    assert resume_repo == host.repository_for("high")
    assert resume_repo == host.read_status("c-high").repository


def test_fake_host_rejects_mismatched_expect_repo() -> None:
    """A wrong `--expect-repo` is `rejected` and stores nothing."""
    from agent_orchestrator.host import HostError

    host = FakeHost([running("low")])
    good = host.repository_for("low")
    assert good != ""
    wrong = good + "-other"
    try:
        host.request_stop("c-low", "orch-wrong1", wrong)
    except HostError as exc:
        assert exc.outcome == "rejected"
    else:
        raise AssertionError("expected rejected for mismatched stop repo")
    assert host.get_intake("low") == "open"
    assert host.contract_stop_calls[0][2] == wrong
    assert host.recent_commands("low") == ()
    host.request_stop("c-low", "orch-good1", good)
    assert host.get_intake("low") == "closed"

    host2 = FakeHost([running("solo")])
    host2.request_stop("c-solo", "orch-s1", host2.repository_for("solo"))
    assert host2.get_intake("solo") == "closed"
    try:
        host2.request_resume("c-solo", "orch-wrong2", host2.repository_for("solo") + "-other")
    except HostError as exc:
        assert exc.outcome == "rejected"
    else:
        raise AssertionError("expected rejected for mismatched resume repo")
    assert host2.get_intake("solo") == "closed"
    host2.request_resume("c-solo", "orch-good2", host2.repository_for("solo"))
    assert host2.get_intake("solo") == "open"


def test_retried_stop_keeps_first_expect_repo() -> None:
    """A same-id retry keeps the `expect_repo` it was first sent with."""
    host = FakeHost(
        [running("low"), running("high")],
        repositories={"low": "example-owner/first", "high": "example-owner/high"},
    )
    host.set_queue_items("high", [QueueItem("org/repo", 1), QueueItem("org/repo", 2)])
    host.set_queue_items("low", [QueueItem("org/repo", 1)])
    host.start_attempt("low", "att-1")
    host.ambiguous_stop.add("c-low")
    core = make_core(host, utc())
    select_all(core, ["low", "high"])
    core.set_priority("high", 90)
    core.set_priority("low", 10)
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    stop_external(host, "high")
    core.cycle()
    assert len(host.contract_stop_calls) == 1
    first_repo = host.contract_stop_calls[0][2]
    assert first_repo == "example-owner/first"
    host.set_repository("low", "example-owner/second")
    host.ambiguous_stop.clear()
    core.cycle()
    assert len(host.contract_stop_calls) == 2
    assert host.contract_stop_calls[1][1] == host.contract_stop_calls[0][1]
    assert host.contract_stop_calls[1][2] == first_repo
