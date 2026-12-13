"""Restart recovery mid-rotation and command retry.

A second core on the same state directory and Fake Host recognises RUN's
own Drains from the Worker itself (`orch-` pending or RUN-owned paused
Intake) with the start time from `created_at`, with no local copy of the
plan. A restart after A received `stop` and before B started continues
correctly in every observed state of A.
"""

from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path as FsPath

from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.host import (
    ORCH_REQUEST_PREFIX,
    DiscoveredContainer,
    QueueItem,
)
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.operation_log import format_entry_text
from agent_orchestrator.state_store import StateStore


def utc(hour: int = 12, minute: int = 0) -> datetime:
    """Return a fixed UTC morning for restart fixtures."""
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


def stop_external(host: FakeHost, worker_name: str) -> None:
    """Simulate an external stop without recording a RUN stop call."""
    host.remove_container(f"c-{worker_name}")
    host.add_container(stopped(worker_name))


def rotation_host() -> FakeHost:
    """Build a host where high (stopped, Demand) should preempt low."""
    host = FakeHost([running("low"), running("high")])
    host.set_queue_items(
        "high", [QueueItem("org/repo", 1), QueueItem("org/repo", 2)]
    )
    host.set_queue_items("low", [QueueItem("org/repo", 1)])
    return host


def rotation_core(host: FakeHost, state_file: FsPath, start: datetime) -> tuple[OrchestratorCore, StateStore, list[datetime]]:
    """Build a file-backed core on the Fake Host with an injected clock."""
    current, clock = make_clock(start)
    store = StateStore(state_file, clock=clock)
    core = OrchestratorCore(host, store)
    core.cycle()
    for name in ("low", "high"):
        core.set_selected(name, True)
    core.set_priority("high", 90)
    core.set_priority("low", 10)
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    stop_external(host, "high")
    return core, store, current


def restart(host: FakeHost, state_file: FsPath, start: datetime) -> tuple[OrchestratorCore, StateStore, list[datetime]]:
    """Build a second core on the same state directory and Fake Host."""
    current, clock = make_clock(start)
    store = StateStore(state_file, clock=clock)
    core = OrchestratorCore(host, store)
    return core, store, current


def assert_limit_safety(core: OrchestratorCore, host: FakeHost) -> None:
    """Assert RUN never exceeds the limit nor touches unmanaged Workers."""
    limit = core.running_limit
    assert len(set(host.start_workers)) <= limit
    rows = {row.worker_name: row for row in core.worker_rows()}
    for worker_name in host.start_workers:
        row = rows.get(worker_name)
        assert row is not None
        assert row.selected is True
        assert row.docker_state not in ("duplicate", "missing")


def test_restart_recognises_drain_with_created_at(tmp_path: FsPath) -> None:
    """After restart a Drain shows the start time from the Worker's `created_at`."""
    state_file = tmp_path / "state.db"
    host = rotation_host()
    core, store, _ = rotation_core(host, state_file, utc())
    core.cycle()
    assert core.drains_in_progress == ("low",)
    first_request = host.contract_stop_calls[0][1]
    assert first_request.startswith(ORCH_REQUEST_PREFIX)
    worker_created = host.recent_commands("low")[0].created_at
    assert core.drain_views[0].started_at == worker_created
    store.close()

    restarted, store2, _ = restart(host, state_file, utc(13))
    restarted.cycle()
    assert restarted.drains_in_progress == ("low",)
    views = restarted.drain_views
    assert len(views) == 1
    assert views[0].victim == "low"
    assert views[0].successor == "high"
    assert views[0].started_at == worker_created
    # No new contract stop was sent on the observing restart cycle.
    assert len(host.contract_stop_calls) == 1
    assert_limit_safety(restarted, host)
    store2.close()


def test_restart_active_drain_continues(tmp_path: FsPath) -> None:
    """A still-active victim keeps draining after restart, no Docker stop."""
    state_file = tmp_path / "state.db"
    host = rotation_host()
    host.start_attempt("low", "att-1")
    host.start_attempt("high", "att-9")
    core, store, _ = rotation_core(host, state_file, utc())
    core.cycle()
    assert core.drains_in_progress == ("low",)
    status = host.read_status("c-low")
    assert status.has_attempt is True
    assert status.pending_stop is not None
    assert status.pending_stop.startswith(ORCH_REQUEST_PREFIX)
    store.close()

    restarted, store2, _ = restart(host, state_file, utc(13))
    restarted.cycle()
    assert restarted.drains_in_progress == ("low",)
    restarted.cycle()
    # Still active: no Docker stop, no successor start, Drain continues.
    assert "c-low" not in host.stop_calls
    assert "c-high" not in host.start_calls
    assert restarted.drains_in_progress == ("low",)
    assert_limit_safety(restarted, host)
    store2.close()


def test_restart_paused_rotates_when_successor_still_needs_slot(
    tmp_path: FsPath,
) -> None:
    """A paused RUN-owned victim is Docker-stopped and B started after restart."""
    state_file = tmp_path / "state.db"
    host = rotation_host()
    core, store, _ = rotation_core(host, state_file, utc())
    core.cycle()
    assert core.drains_in_progress == ("low",)
    status = host.read_status("c-low")
    assert status.instance_state == "paused"
    assert status.has_attempt is False
    assert status.intake == "closed"
    store.close()

    restarted, store2, _ = restart(host, state_file, utc(13))
    restarted.cycle()
    assert restarted.drains_in_progress == ("low",)
    restarted.cycle()
    by_container = {c.worker_name: c.docker_state for c in host.discover()}
    assert by_container["low"] == "stopped"
    assert by_container["high"] == "running"
    assert len(restarted.drains_in_progress) == 0
    assert_limit_safety(restarted, host)
    store2.close()


def test_restart_paused_resumes_when_successor_needs_nothing(
    tmp_path: FsPath,
) -> None:
    """A paused RUN-owned victim is resumed when B no longer needs the slot."""
    state_file = tmp_path / "state.db"
    host = rotation_host()
    core, store, _ = rotation_core(host, state_file, utc())
    core.cycle()
    assert core.drains_in_progress == ("low",)
    store.close()

    # Demand disappears before the restart finishes the rotation.
    host.set_queue_items("high", [])
    host.set_queue_items("low", [QueueItem("org/repo", 1)])

    restarted, store2, _ = restart(host, state_file, utc(13))
    restarted.cycle()
    restarted.cycle()
    # No Docker stop: the victim is resumed instead.
    assert "c-low" not in host.stop_calls
    assert "c-high" not in host.start_calls
    assert host.get_intake("low") == "open"
    assert len(restarted.drains_in_progress) == 0
    assert_limit_safety(restarted, host)
    store2.close()


def test_restart_paused_rotates_at_equal_priority_when_victim_idle(
    tmp_path: FsPath,
) -> None:
    """An idle victim still rotates after restart when Priorities are equal."""
    state_file = tmp_path / "state.db"
    host = FakeHost([running("low"), running("high")])
    host.set_queue_items("high", [QueueItem("org/repo", 1)])
    host.set_queue_items("low", [])
    current, clock = make_clock(utc())
    store = StateStore(state_file, clock=clock)
    core = OrchestratorCore(host, store)
    core.cycle()
    for name in ("low", "high"):
        core.set_selected(name, True)
    core.set_priority("high", 50)
    core.set_priority("low", 50)
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    stop_external(host, "high")
    core.cycle()
    assert core.drains_in_progress == ("low",)
    assert core.drain_views[0].kind == "rotation"
    store.close()

    restarted, store2, _ = restart(host, state_file, utc(13))
    restarted.cycle()
    assert restarted.drains_in_progress == ("low",)
    restarted.cycle()
    by_container = {c.worker_name: c.docker_state for c in host.discover()}
    assert by_container["low"] == "stopped"
    assert by_container["high"] == "running"
    assert len(restarted.drains_in_progress) == 0
    assert_limit_safety(restarted, host)
    store2.close()


def test_restart_exited_starts_successor(tmp_path: FsPath) -> None:
    """An exited victim frees the slot: B starts when it still has Demand."""
    state_file = tmp_path / "state.db"
    host = rotation_host()
    core, store, _ = rotation_core(host, state_file, utc())
    core.cycle()
    assert core.drains_in_progress == ("low",)
    # The victim exits on its own before the restart finishes.
    host.stop("c-low")
    store.close()

    restarted, store2, _ = restart(host, state_file, utc(13))
    restarted.cycle()
    restarted.cycle()
    assert "c-high" in host.start_calls
    by_container = {c.worker_name: c.docker_state for c in host.discover()}
    assert by_container["high"] == "running"
    assert_limit_safety(restarted, host)
    store2.close()


def test_restart_hand_stopped_mid_task_needs_attention(tmp_path: FsPath) -> None:
    """A victim stopped by hand mid-task needs attention; the slot is free."""
    state_file = tmp_path / "state.db"
    host = rotation_host()
    host.start_attempt("low", "att-1")
    core, store, _ = rotation_core(host, state_file, utc())
    core.cycle()
    assert core.drains_in_progress == ("low",)
    # Stopped by hand mid-task: Docker stop with an unfinished Attempt.
    host.stop("c-low")
    host.set_offline_attempts("low", [("att-1", False)])
    store.close()

    restarted, store2, _ = restart(host, state_file, utc(13))
    restarted.cycle()
    restarted.cycle()
    rows = {row.worker_name: row for row in restarted.worker_rows()}
    assert rows["low"].status_headline == "Needs attention"
    # Slot is free: the waiting successor with Demand starts.
    assert "c-high" in host.start_calls
    assert_limit_safety(restarted, host)
    store2.close()


def test_restart_retries_in_flight_command_with_same_id(
    tmp_path: FsPath,
) -> None:
    """A command in flight at crash time is retried with the same request id."""
    state_file = tmp_path / "state.db"
    host = rotation_host()
    host.start_attempt("low", "att-1")
    core, store, current = rotation_core(host, state_file, utc())
    # Persist a stop before sending, then crash before the send answers.
    store.save_pending_command(
        "orch-inflight1",
        "low",
        "c-low",
        "stop",
        host.repository_for("low"),
        "op-inflight",
        current[0],
    )
    store.close()

    restarted, store2, _ = restart(host, state_file, utc(13))
    restarted.cycle()
    restarted.cycle()
    assert host.contract_stop_calls != []
    first_id = host.contract_stop_calls[0][1]
    assert first_id == "orch-inflight1"
    assert restarted.drains_in_progress == ("low",)
    assert_limit_safety(restarted, host)
    store2.close()


def test_ambiguous_reply_retried_with_same_id(tmp_path: FsPath) -> None:
    """An ambiguous contract reply is retried with the same request id."""
    state_file = tmp_path / "state.db"
    host = rotation_host()
    host.start_attempt("low", "att-1")
    host.ambiguous_stop.add("c-low")
    core, store, _ = rotation_core(host, state_file, utc())
    core.cycle()
    assert len(host.contract_stop_calls) == 1
    first_id = host.contract_stop_calls[0][1]
    assert first_id.startswith(ORCH_REQUEST_PREFIX)
    # Ambiguous: the Worker committed but the caller saw an error.
    assert host.get_pending_stop("low") == first_id
    # The persisted command stays for a same-id retry.
    assert store.get_pending_for_worker("low", "stop") is not None
    host.ambiguous_stop.clear()
    core.cycle()
    assert len(host.contract_stop_calls) == 2
    assert host.contract_stop_calls[1][1] == first_id
    # Idempotent retry: only one recent entry for the same request id.
    matching = [
        cmd for cmd in host.recent_commands("low") if cmd.request_id == first_id
    ]
    assert len(matching) == 1
    store.close()

    # Same-id retry also holds across a restart: ambiguous then crash.
    state_file2 = tmp_path / "state2.db"
    host2 = rotation_host()
    host2.start_attempt("low", "att-1")
    host2.ambiguous_stop.add("c-low")
    core_a, store_a, _ = rotation_core(host2, state_file2, utc())
    core_a.cycle()
    assert len(host2.contract_stop_calls) == 1
    ambiguous_id = host2.contract_stop_calls[0][1]
    assert host2.get_pending_stop("low") == ambiguous_id
    store_a.close()
    host2.ambiguous_stop.clear()
    restarted, store2, _ = restart(host2, state_file2, utc(13))
    restarted.cycle()
    restarted.cycle()
    assert len(host2.contract_stop_calls) >= 2
    assert host2.contract_stop_calls[1][1] == ambiguous_id
    matching2 = [
        cmd for cmd in host2.recent_commands("low") if cmd.request_id == ambiguous_id
    ]
    assert len(matching2) == 1
    assert restarted.drains_in_progress == ("low",)
    store2.close()

def test_restarted_rotation_omits_uncovered_when_queues_unknown(
    tmp_path: FsPath,
) -> None:
    """A recovered rotation omits Uncovered Demand while Queues are unknown."""
    state_file = tmp_path / "state.db"
    host = rotation_host()
    core, store, _ = rotation_core(host, state_file, utc())
    core.cycle()
    assert core.drains_in_progress == ("low",)
    original = [
        entry
        for entry in core.operation_entries()
        if entry.action == "drain" and entry.outcome == "draining"
    ]
    assert len(original) == 1
    assert original[0].reason.get("uncovered") == {"high": 2, "low": 0}
    store.close()

    restarted, store2, _ = restart(host, state_file, utc(13))
    restarted.cycle()
    assert restarted.drains_in_progress == ("low",)
    recovered = [
        entry
        for entry in restarted.operation_entries()
        if entry.action == "drain"
        and entry.outcome == "draining"
        and entry.reason.get("recovered") is True
    ]
    assert len(recovered) == 1
    assert "uncovered" not in recovered[0].reason
    assert "Uncovered Demand" not in format_entry_text(recovered[0])
    assert_limit_safety(restarted, host)
    store2.close()


def test_restarted_limit_keeps_uncovered_when_queues_known(
    tmp_path: FsPath,
) -> None:
    """A recovered limit Drain records the victim's Uncovered Demand."""
    state_file = tmp_path / "state.db"
    host = FakeHost([running("a"), running("b")])
    for name in ["a", "b"]:
        host.set_queue_items(name, [QueueItem("org/repo", 1)])
    _, clock = make_clock(utc())
    store = StateStore(state_file, clock=clock)
    core = OrchestratorCore(host, store)
    core.cycle()
    for name in ["a", "b"]:
        core.set_selected(name, True)
    core.set_priority("a", 10)
    core.set_priority("b", 20)
    core.set_running_limit(2)
    core.set_run_enabled(True)
    core.cycle()
    core.set_running_limit(1)
    core.cycle()
    assert core.drains_in_progress == ("a",)
    store.close()

    restarted, store2, _ = restart(host, state_file, utc(13))
    restarted.cycle()
    assert restarted.drains_in_progress == ("a",)
    recovered = [
        entry
        for entry in restarted.operation_entries()
        if entry.action == "drain"
        and entry.outcome == "draining"
        and entry.reason.get("recovered") is True
    ]
    assert len(recovered) == 1
    assert recovered[0].reason.get("uncovered") == {"a": 0}
    assert "a: Uncovered Demand 0" in format_entry_text(recovered[0])
    assert_limit_safety(restarted, host)
    store2.close()


def test_restarted_rotation_waits_for_successor_probe(
    tmp_path: FsPath,
) -> None:
    """A recovered rotation Drain waits while the successor Queue is unknown."""
    state_file = tmp_path / "state.db"
    host = rotation_host()
    core, store, _ = rotation_core(host, state_file, utc())
    core.cycle()
    assert core.drains_in_progress == ("low",)
    store.close()

    host.hold_probes = True
    restarted, store2, _ = restart(host, state_file, utc(13))
    restarted.cycle()
    assert restarted.drains_in_progress == ("low",)
    restarted.cycle()
    # Probe still held: successor Uncovered Demand unknown, so the
    # recovered Drain waits instead of cancelling with resume.
    assert restarted.drains_in_progress == ("low",)
    cancelled = [
        entry
        for entry in restarted.operation_entries()
        if entry.outcome == "cancelled"
    ]
    assert cancelled == []
    assert host.get_intake("low") == "closed"
    assert "c-low" not in host.stop_calls
    assert host.contract_resume_calls == []
    assert_limit_safety(restarted, host)
    store2.close()


def test_orphaned_paused_victim_waits_for_successor_probe(
    tmp_path: FsPath,
) -> None:
    """A paused orphan without a Drain waits while successor Queues are unknown."""
    state_file = tmp_path / "state2.db"
    host = FakeHost([running("low"), stopped("high")])
    host.set_queue_items("low", [])
    host.set_queue_items("high", [QueueItem("org/repo", 2)])
    _, clock = make_clock(utc())
    store = StateStore(state_file, clock=clock)
    core = OrchestratorCore(host, store)
    core.cycle()
    for name in ("low", "high"):
        core.set_selected(name, True)
    core.set_priority("high", 90)
    core.set_priority("low", 10)
    core.set_running_limit(2)
    core.set_run_enabled(True)
    core.cycle()
    assert core.drains_in_progress == ()
    # Pause low outside any Drain: orphan with RUN-owned closed Intake.
    host.request_stop(
        "c-low", "orch-abc123def456", host.repository_for("low")
    )
    assert host.get_intake("low") == "closed"
    host.hold_probes = True
    core.cycle()
    core.cycle()
    # Successor Probe held: unknown demand is not "no demand", so no resume.
    assert host.get_intake("low") == "closed"
    assert host.contract_resume_calls == []
    assert core.drains_in_progress == ()
    store.close()


def test_recovered_rotation_with_closed_intake_and_overlapping_queues(
    tmp_path: FsPath,
) -> None:
    """A recovered rotation with closed Intake and overlapping queues completes.

    The victim is paused with closed Intake and no Attempt after RUN's own
    `stop`; both Workers are eligible for the same items. A closed Intake
    cannot claim work, so it must not cover the successor's Demand: the
    recovered rotation completes instead of leaving work queued behind it.
    """
    state_file = tmp_path / "state.db"
    host = FakeHost([running("low"), running("high")])
    host.set_queue_items("low", [])
    host.set_queue_items(
        "high", [QueueItem("org/repo", 1), QueueItem("org/repo", 2)]
    )
    _, clock = make_clock(utc())
    store = StateStore(state_file, clock=clock)
    core = OrchestratorCore(host, store)
    core.cycle()
    for name in ("low", "high"):
        core.set_selected(name, True)
        core.set_priority(name, 50)
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    stop_external(host, "high")
    core.cycle()
    assert core.drains_in_progress == ("low",)
    status = host.read_status("c-low")
    assert status.instance_state == "paused"
    assert status.intake == "closed"
    assert status.has_attempt is False
    # Both Workers become eligible for the same items while the victim
    # holds RUN-owned closed Intake with no Attempt. A free slot makes the
    # queued work claimable: the closed Intake must not cover the waiting
    # Worker's Demand.
    host.set_queue_items(
        "low", [QueueItem("org/repo", 1), QueueItem("org/repo", 2)]
    )
    core.set_running_limit(2)
    store.close()

    restarted, store2, _ = restart(host, state_file, utc(13))
    restarted.cycle()
    restarted.cycle()
    restarted.cycle()
    by_container = {c.worker_name: c.docker_state for c in host.discover()}
    assert by_container["high"] == "running"
    assert host.get_intake("low") == "open"
    assert len(restarted.drains_in_progress) == 0
    assert_limit_safety(restarted, host)
    store2.close()
