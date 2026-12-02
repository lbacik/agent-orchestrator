"""Backoff and incompatible Workers: failures free the slot with doubling delays."""

from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from pathlib import Path

from fastapi.testclient import TestClient

from agent_orchestrator.app import create_app
from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer, QueueItem
from agent_orchestrator.state_store import StateStore


def utc(hour: int = 12, minute: int = 0) -> datetime:
    """Return a fixed UTC morning for backoff fixtures."""
    return datetime(2026, 12, 2, hour, minute, tzinfo=timezone.utc)


def make_clock(start: datetime) -> tuple[list[datetime], Callable[[], datetime]]:
    """Return a mutable injected clock starting at `start`."""
    current: list[datetime] = [start]

    def clock() -> datetime:
        return current[0]

    return current, clock


def running(name: str) -> DiscoveredContainer:
    """Return a running container fixture with the queue capability."""
    return DiscoveredContainer(
        container_id=f"c-{name}",
        worker_name=name,
        engine="engine-a",
        docker_state="running",
        capabilities=("queue",),
    )


def stopped(name: str) -> DiscoveredContainer:
    """Return a stopped container fixture with the queue capability."""
    return DiscoveredContainer(
        container_id=f"c-{name}",
        worker_name=name,
        engine="engine-a",
        docker_state="stopped",
        capabilities=("queue",),
    )


def make_core(
    host: FakeHost, start: datetime
) -> tuple[OrchestratorCore, StateStore, list[datetime]]:
    """Build a core on the Fake Host with an injected clock."""
    current, clock = make_clock(start)
    store = StateStore(None, clock=clock)
    core = OrchestratorCore(host, store)
    core.cycle()
    return core, store, current


def select_all(core: OrchestratorCore, names: list[str]) -> None:
    """Select every named Worker."""
    for name in names:
        core.set_selected(name, True)


def test_failed_start_enters_backoff_with_doubling_delays() -> None:
    host = FakeHost([stopped("alpha")])
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
    core, _store, current = make_core(host, utc())
    select_all(core, ["alpha"])
    core.set_running_limit(1)
    core.set_run_enabled(True)
    core.cycle()
    host.set_start_failure("c-alpha", exit_code=2, error="boom")
    core.cycle()
    settings = core._store.get_worker("alpha")
    assert settings is not None
    assert settings.backoff_until is not None
    assert settings.backoff_failures == 1
    assert settings.backoff_error == "boom"
    assert settings.backoff_exit_code == 2
    expected_first = utc() + timedelta(minutes=5)
    assert settings.backoff_until == expected_first
    starts = [
        e
        for e in core.operation_entries()
        if e.source == "run" and e.action == "start" and e.outcome == "failed"
    ]
    assert len(starts) == 1
    assert starts[0].reason["error"] == "boom"
    assert starts[0].reason["exit_code"] == 2
    # Second failure doubles to 10 minutes.
    current[0] = expected_first + timedelta(seconds=1)
    core.cycle()
    settings2 = core._store.get_worker("alpha")
    assert settings2 is not None
    assert settings2.backoff_until is not None
    assert settings2.backoff_failures == 2
    assert settings2.backoff_until == current[0] + timedelta(minutes=10)
    # Third and fourth double to 20 and 40, then cap at 60.
    current[0] = settings2.backoff_until + timedelta(seconds=1)
    core.cycle()
    third = core._store.get_worker("alpha")
    assert third is not None
    assert third.backoff_until is not None
    assert third.backoff_failures == 3
    assert third.backoff_until == current[0] + timedelta(minutes=20)
    current[0] = third.backoff_until + timedelta(seconds=1)
    core.cycle()
    fourth = core._store.get_worker("alpha")
    assert fourth is not None
    assert fourth.backoff_until is not None
    assert fourth.backoff_failures == 4
    assert fourth.backoff_until == current[0] + timedelta(minutes=40)
    current[0] = fourth.backoff_until + timedelta(seconds=1)
    core.cycle()
    fifth = core._store.get_worker("alpha")
    assert fifth is not None
    assert fifth.backoff_until is not None
    assert fifth.backoff_failures == 5
    assert fifth.backoff_until == current[0] + timedelta(minutes=60)
    current[0] = fifth.backoff_until + timedelta(seconds=1)
    core.cycle()
    sixth = core._store.get_worker("alpha")
    assert sixth is not None
    assert sixth.backoff_until is not None
    assert sixth.backoff_failures == 6
    assert sixth.backoff_until == current[0] + timedelta(minutes=60)


def test_next_ranked_worker_gets_slot_while_top_is_in_backoff() -> None:
    host = FakeHost([stopped("high"), stopped("low")])
    host.set_queue_items("high", [QueueItem("org/repo", 1)])
    host.set_queue_items("low", [QueueItem("org/repo", 2)])
    core, _store, _current = make_core(host, utc())
    select_all(core, ["high", "low"])
    core.set_priority("high", 90)
    core.set_priority("low", 10)
    core.set_running_limit(1)
    core.set_run_enabled(True)
    core.cycle()
    host.set_start_failure("c-high", exit_code=1, error="nope")
    core.cycle()
    assert "c-high" in host.start_calls
    # Next cycle the low Worker gets the free slot.
    core.cycle()
    assert "c-low" in host.start_calls
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["low"].docker_state == "running"
    assert rows["high"].status_headline == "Backoff"
    skips = [
        e
        for e in core.operation_entries()
        if e.source == "run" and e.action == "skip" and e.worker_name == "high"
    ]
    assert any(e.reason.get("code") == "backoff" for e in skips)


def test_early_exit_enters_backoff_and_late_exit_does_not() -> None:
    host = FakeHost([running("alpha")])
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
    core, _store, current = make_core(host, utc())
    select_all(core, ["alpha"])
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    host.remove_container("c-alpha")
    host.add_container(stopped("alpha"))
    core.cycle()
    assert host.start_calls == ["c-alpha"]
    # Exit 30 seconds after start: early failure.
    current[0] = utc() + timedelta(seconds=30)
    host.simulate_exit("c-alpha", exit_code=7, error="crashed fast")
    core.cycle()
    settings = core._store.get_worker("alpha")
    assert settings is not None
    assert settings.backoff_failures == 1
    assert settings.backoff_exit_code == 7
    assert settings.backoff_error == "crashed fast"
    exits = [
        e
        for e in core.operation_entries()
        if e.source == "run" and e.action == "exit" and e.outcome == "failed"
    ]
    assert len(exits) == 1
    assert exits[0].reason["exit_code"] == 7
    # A start that runs longer than 2 minutes clears the backoff.
    core.clear_backoff("alpha")
    host.remove_container("c-alpha")
    host.add_container(stopped("alpha"))
    current[0] = current[0] + timedelta(minutes=6)
    core.cycle()
    assert host.start_calls[-1] == "c-alpha"
    current[0] = current[0] + timedelta(minutes=3)
    core.cycle()
    cleared = core._store.get_worker("alpha")
    assert cleared is not None
    assert cleared.backoff_failures == 0
    assert cleared.backoff_until is None
    # Exit after a long run causes no backoff.
    host.simulate_exit("c-alpha", exit_code=9, error="late crash")
    core.cycle()
    after = core._store.get_worker("alpha")
    assert after is not None
    assert after.backoff_failures == 0
    assert after.backoff_until is None


def test_incompatible_marks_worker_and_frees_slot() -> None:
    host = FakeHost([running("high"), running("low")])
    host.set_queue_items("high", [QueueItem("org/repo", 1)])
    host.set_queue_items("low", [QueueItem("org/repo", 2)])
    core, _store, _current = make_core(host, utc())
    select_all(core, ["high", "low"])
    core.set_priority("high", 90)
    core.set_priority("low", 10)
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    host.remove_container("c-high")
    host.add_container(stopped("high"))
    host.remove_container("c-low")
    host.add_container(stopped("low"))
    core.cycle()
    assert host.start_calls == ["c-high"]
    host.set_incompatible("high", True, exit_code=3, error="bad contract")
    # High is running after the first start; make it stop so RUN retries it.
    host.remove_container("c-high")
    host.add_container(stopped("high"))
    # Advance past 2 minutes so the stop is not an early exit; RUN will
    # restart high, negotiation fails, and low gets the slot next cycle.
    _current[0] = _current[0] + timedelta(minutes=3)
    core.cycle()
    settings = core._store.get_worker("high")
    assert settings is not None
    assert settings.incompatible is True
    assert settings.backoff_failures == 1
    assert settings.backoff_exit_code == 3
    incompat = [
        e
        for e in core.operation_entries()
        if e.source == "run" and e.action == "incompatible"
    ]
    assert len(incompat) == 1
    assert incompat[0].reason["exit_code"] == 3
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["high"].status_headline == "Backoff (incompatible)"
    assert "incompatible" in rows["high"].status_detail
    assert rows["high"].incompatible is True
    assert rows["high"].backoff_until is not None
    # The slot passes to the next Worker in the same or next cycle.
    if "c-low" not in host.start_calls:
        core.cycle()
    assert "c-low" in host.start_calls


def test_backoff_survives_restart_on_same_state_dir(tmp_path: Path) -> None:
    state_file = tmp_path / "state.db"
    host = FakeHost([stopped("alpha")])
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
    store = StateStore(state_file)
    core = OrchestratorCore(host, store)
    core.cycle()
    core.set_selected("alpha", True)
    core.set_running_limit(1)
    core.set_run_enabled(True)
    core.cycle()
    host.set_start_failure("c-alpha", exit_code=1, error="boom")
    core.cycle()
    assert store.get_worker("alpha") is not None
    first_settings = store.get_worker("alpha")
    assert first_settings is not None
    assert first_settings.backoff_until is not None
    retry = first_settings.backoff_until
    store.close()
    restarted_host = FakeHost([stopped("alpha")])
    restarted_host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
    restarted = OrchestratorCore(restarted_host, StateStore(state_file))
    restarted.cycle()
    settings = restarted._store.get_worker("alpha")
    assert settings is not None
    assert settings.backoff_until == retry
    assert settings.backoff_failures == 1


def test_clear_backoff_route_and_long_run_clear() -> None:
    host = FakeHost([stopped("alpha")])
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
    core, _store, current = make_core(host, utc())
    select_all(core, ["alpha"])
    core.set_running_limit(1)
    core.set_run_enabled(True)
    core.cycle()
    host.set_start_failure("c-alpha", exit_code=1, error="boom")
    core.cycle()
    assert core._store.get_worker("alpha") is not None
    tmp_settings = core._store.get_worker("alpha")
    assert tmp_settings is not None
    assert tmp_settings.backoff_until is not None
    app = create_app(core)
    client = TestClient(app)
    headers = {"HX-Request": "true"}
    # CSRF rules: GET and missing header are rejected.
    assert client.get("/workers/alpha/backoff/clear").status_code == 403
    assert client.post("/workers/alpha/backoff/clear").status_code == 403
    response = client.post("/workers/alpha/backoff/clear", headers=headers)
    assert response.status_code == 200
    assert "Clear backoff" not in response.text
    cleared = core._store.get_worker("alpha")
    assert cleared is not None
    assert cleared.backoff_until is None
    assert cleared.backoff_failures == 0
    assert cleared.incompatible is False
    ops = [
        e
        for e in core.operation_entries()
        if e.source == "operator" and e.action == "clear-backoff"
    ]
    assert len(ops) == 1
    # A long run clears automatically.
    host.clear_start_failure("c-alpha")
    core.cycle()
    assert host.start_calls[-1] == "c-alpha"
    # Fail again to re-enter backoff, then run long.
    host.set_start_failure("c-alpha", exit_code=1, error="again")
    host.remove_container("c-alpha")
    host.add_container(stopped("alpha"))
    current[0] = current[0] + timedelta(minutes=10)
    core.cycle()
    host.clear_start_failure("c-alpha")
    host.remove_container("c-alpha")
    host.add_container(stopped("alpha"))
    current[0] = current[0] + timedelta(minutes=10)
    core.cycle()
    assert core._store.get_worker("alpha") is not None
    tmp_settings = core._store.get_worker("alpha")
    assert tmp_settings is not None
    assert tmp_settings.backoff_until is not None
    current[0] = current[0] + timedelta(minutes=3)
    core.cycle()
    auto = core._store.get_worker("alpha")
    assert auto is not None
    assert auto.backoff_until is None
    assert auto.backoff_failures == 0


def test_row_shows_backoff_retry_and_run_skips_with_backoff_code() -> None:
    host = FakeHost([stopped("alpha")])
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
    core, _store, _current = make_core(host, utc())
    select_all(core, ["alpha"])
    core.set_running_limit(1)
    core.set_run_enabled(True)
    core.cycle()
    host.set_start_failure("c-alpha", exit_code=4, error="bad start")
    core.cycle()
    rows = {row.worker_name: row for row in core.worker_rows()}
    row = rows["alpha"]
    assert row.backoff_until is not None
    assert row.backoff_exit_code == 4
    assert row.backoff_error == "bad start"
    assert "Backoff" in row.status_headline
    assert row.backoff_until.isoformat() in row.status_detail
    assert "retry" in row.status_next.lower()
    app = create_app(core)
    client = TestClient(app)
    html = client.get("/").text
    assert "Backoff" in html
    assert "Clear backoff" in html
