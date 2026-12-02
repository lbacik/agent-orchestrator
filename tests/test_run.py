"""RUN starts Workers with Uncovered Demand into free slots."""

from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from pathlib import Path

from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import (
    DiscoveredContainer,
    DockerUnreadableError,
    QueueItem,
)
from agent_orchestrator.state_store import StateStore
from tests.run_safety import assert_run_safety


def utc(hour: int = 12, minute: int = 0) -> datetime:
    """Return a fixed UTC morning for RUN fixtures."""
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


def stop_external(host: FakeHost, worker_name: str) -> None:
    """Simulate an external stop without recording a RUN stop call."""
    host.remove_container(f"c-{worker_name}")
    host.add_container(stopped(worker_name))


def select_all(core: OrchestratorCore, names: list[str]) -> None:
    """Select every named Worker."""
    for name in names:
        core.set_selected(name, True)


def test_starts_in_ranking_order_up_to_limit_and_confirms_running() -> None:
    host = FakeHost([running("high"), running("mid"), running("low")])
    host.set_queue_items("high", [QueueItem("org/repo", 1), QueueItem("org/repo", 2)])
    host.set_queue_items("mid", [QueueItem("org/repo", 3)])
    host.set_queue_items("low", [QueueItem("org/repo", 4)])
    core, _store, _current = make_core(host, utc())
    select_all(core, ["high", "mid", "low"])
    core.set_priority("high", 90)
    core.set_priority("mid", 70)
    core.set_priority("low", 10)
    core.cycle()
    core.set_running_limit(2)
    core.set_run_enabled(True)
    for name in ["high", "mid", "low"]:
        stop_external(host, name)
    core.cycle()

    assert host.start_calls == ["c-high", "c-mid"]
    assert core.running_count == 2
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["high"].docker_state == "running"
    assert rows["mid"].docker_state == "running"
    assert rows["low"].docker_state == "stopped"
    assert "Waiting for a slot" in rows["low"].status_headline
    starts = [e for e in core.operation_entries() if e.source == "run" and e.action == "start"]
    assert len(starts) == 2
    assert starts[0].worker_name == "high"
    assert starts[0].outcome == "started"
    assert starts[0].reason["uncovered"] == 2
    assert starts[1].worker_name == "mid"
    assert_run_safety(core, host)


def test_no_uncovered_demand_is_skipped_once() -> None:
    host = FakeHost([running("high"), running("low")])
    host.set_queue_items("high", [QueueItem("org/repo", 1), QueueItem("org/repo", 2)])
    host.set_queue_items("low", [QueueItem("org/repo", 1)])
    core, _store, _current = make_core(host, utc())
    select_all(core, ["high", "low"])
    core.set_priority("high", 90)
    core.set_priority("low", 10)
    core.cycle()
    core.set_running_limit(2)
    core.set_run_enabled(True)
    stop_external(host, "high")
    stop_external(host, "low")
    core.cycle()

    assert host.start_calls == ["c-high"]
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["low"].status_headline == "No Uncovered Demand"
    assert "no-uncovered-demand" in rows["low"].status_detail
    skips = [
        e
        for e in core.operation_entries()
        if e.source == "run" and e.action == "skip" and e.worker_name == "low"
    ]
    assert len(skips) == 1
    assert skips[0].reason["code"] == "no-uncovered-demand"
    skips_before = [e for e in core.operation_entries() if e.source == "run" and e.action == "skip" and e.worker_name == "low"]
    core.cycle()
    skips_after = [e for e in core.operation_entries() if e.source == "run" and e.action == "skip" and e.worker_name == "low"]
    assert len(skips_after) == len(skips_before)
    assert host.start_calls == ["c-high"]
    assert_run_safety(core, host)


def test_queue_unknown_and_stale_are_not_started() -> None:
    host = FakeHost([running("known"), stopped("unknown")])
    host.set_queue_items("known", [QueueItem("org/repo", 1)])
    host.set_queue_unavailable("unknown", True)
    core, _store, current = make_core(host, utc())
    select_all(core, ["known", "unknown"])
    core.cycle()
    core.set_running_limit(2)
    core.set_run_enabled(True)
    stop_external(host, "known")
    core.cycle()

    assert host.start_calls == ["c-known"]
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert "queue-unknown" in rows["unknown"].status_detail
    assert rows["known"].docker_state == "running"
    skips = {
        e.worker_name: e.reason.get("code")
        for e in core.operation_entries()
        if e.source == "run" and e.action == "skip"
    }
    assert skips.get("unknown") == "queue-unknown"
    assert_run_safety(core, host)

    # Stale: a stopped Worker whose reading ages past 10 minutes is skipped.
    # Hold Probes so the stale reading is not refreshed before RUN decides.
    stale_host = FakeHost([running("late")])
    stale_host.set_queue_items("late", [QueueItem("org/repo", 9)])
    stale_host.hold_probes = True
    stale_core, _stale_store, stale_current = make_core(stale_host, utc())
    stale_core.set_selected("late", True)
    stale_core.cycle()
    stale_host.remove_container("c-late")
    stale_host.add_container(stopped("late"))
    stale_current[0] = utc() + timedelta(minutes=11)
    stale_core.cycle()
    stale_rows = {row.worker_name: row for row in stale_core.worker_rows()}
    assert stale_rows["late"].queue_unknown_reason == "stale"
    stale_core.set_running_limit(2)
    stale_core.set_run_enabled(True)
    stale_core.cycle()
    assert stale_host.start_calls == []
    stale_rows = {row.worker_name: row for row in stale_core.worker_rows()}
    assert "queue-stale" in stale_rows["late"].status_detail
    stale_skips = {
        e.worker_name: e.reason.get("code")
        for e in stale_core.operation_entries()
        if e.source == "run" and e.action == "skip"
    }
    assert stale_skips.get("late") == "queue-stale"
    assert_run_safety(stale_core, stale_host)
    assert_run_safety(core, host)


def test_duplicate_and_missing_are_skipped() -> None:
    host = FakeHost(
        [
            running("ok"),
            DiscoveredContainer(
                container_id="c-dup-1",
                worker_name="dup",
                engine="engine-a",
                docker_state="stopped",
            ),
            DiscoveredContainer(
                container_id="c-dup-2",
                worker_name="dup",
                engine="engine-a",
                docker_state="stopped",
            ),
        ]
    )
    host.set_queue_items("ok", [QueueItem("org/repo", 1)])
    core, _store, _current = make_core(host, utc())
    select_all(core, ["ok", "dup"])
    core.cycle()
    core.set_selected("ok", True)
    # Make dup known selected already; ensure missing worker exists.
    core.set_running_limit(2)
    core.set_run_enabled(True)
    # Create a missing selected Worker by selecting then removing.
    host.add_container(stopped("gone"))
    core.cycle()
    core.set_selected("gone", True)
    host.remove_container("c-gone")
    stop_external(host, "ok")
    # Refresh ok queue freshness: ok was running, now stopped fresh.
    core.cycle()

    assert "c-dup-1" not in host.start_calls
    assert "c-dup-2" not in host.start_calls
    skips = {
        e.worker_name: e.reason.get("code")
        for e in core.operation_entries()
        if e.source == "run" and e.action == "skip"
    }
    assert skips.get("dup") == "duplicate"
    assert skips.get("gone") == "missing"
    assert_run_safety(core, host)


def test_docker_unreadable_takes_no_action_and_logs() -> None:
    host = FakeHost([running("alpha")])
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
    core, _store, _current = make_core(host, utc())
    core.set_selected("alpha", True)
    core.cycle()
    core.set_running_limit(2)
    core.set_run_enabled(True)
    stop_external(host, "alpha")

    class FailingHost(FakeHost):
        def discover(self) -> list[DiscoveredContainer]:
            raise DockerUnreadableError("daemon down")

    core._host = FailingHost()
    core.cycle()

    assert core.discovery_error == "docker-unreadable"
    assert host.start_calls == []
    logged = [
        e
        for e in core.operation_entries()
        if e.source == "run" and e.action == "docker-unreadable"
    ]
    assert len(logged) >= 1
    assert logged[0].reason.get("outcome") == "docker-unreadable"


def test_restart_first_cycle_observes_only_with_banner() -> None:
    tmp = Path("/tmp")
    # Use a real temp dir via tmp_path fixture style: create under /tmp with unique name.
    import tempfile

    with tempfile.TemporaryDirectory() as directory:
        state_file = Path(directory) / "state.db"
        host = FakeHost([running("alpha"), running("beta")])
        host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
        host.set_queue_items("beta", [QueueItem("org/repo", 2)])
        store = StateStore(state_file)
        core = OrchestratorCore(host, store)
        core.cycle()
        core.set_selected("alpha", True)
        core.set_selected("beta", True)
        core.cycle()
        core.set_running_limit(2)
        core.set_run_enabled(True)
        stop_external(host, "alpha")
        stop_external(host, "beta")
        # Restart: new core on the same state file with RUN still on.
        store.close()
        store2 = StateStore(state_file)
        assert store2.is_run_enabled() is True
        restarted = OrchestratorCore(host, store2)
        restarted.cycle()

        assert host.start_calls == []
        assert restarted.run_banner is not None
        assert "nothing was started" in restarted.run_banner
        rows = {row.worker_name: row for row in restarted.worker_rows()}
        assert "nothing was started" in rows["alpha"].status_next
        # Second cycle resumes decisions with fresh reads.
        restarted.cycle()
        assert restarted.run_banner is None
        assert_run_safety(restarted, host)


def test_stop_freezes_starts_but_keeps_observing() -> None:
    host = FakeHost([running("alpha"), running("beta")])
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
    host.set_queue_items("beta", [QueueItem("org/repo", 2)])
    core, _store, _current = make_core(host, utc())
    select_all(core, ["alpha", "beta"])
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    stop_external(host, "alpha")
    stop_external(host, "beta")
    core.cycle()
    assert len(host.start_calls) == 1
    assert core.run_banner is None

    core.set_run_enabled(False)
    assert core.run_banner is not None
    assert "nothing will be started" in core.run_banner
    calls_before = list(host.start_calls)
    # External change while stopped: stop the running Worker outside RUN.
    running_now = [c for c in host.discover() if c.docker_state == "running"]
    assert running_now, "expected a running Worker to stop externally"
    host.remove_container(running_now[0].container_id)
    host.add_container(
        DiscoveredContainer(
            container_id=running_now[0].container_id,
            worker_name=running_now[0].worker_name,
            engine=running_now[0].engine,
            docker_state="stopped",
            capabilities=("queue",),
        )
    )
    core.cycle()
    assert host.start_calls == calls_before
    observed = [e for e in core.operation_entries() if e.source == "observed"]
    assert len(observed) >= 1
    rows = {row.worker_name: row for row in core.worker_rows()}
    assert "RUN is stopped" in rows["alpha"].status_next
    assert_run_safety(core, host)


def test_run_disabled_on_read_only_instance(tmp_path: Path) -> None:
    first = StateStore(tmp_path / "state.db")
    second = StateStore(tmp_path / "state.db")
    assert second.read_only is True
    host = FakeHost([running("alpha")])
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
    core = OrchestratorCore(host, first)
    core.cycle()
    core.set_selected("alpha", True)
    core.cycle()
    core.set_running_limit(2)
    core.set_run_enabled(True)
    stop_external(host, "alpha")
    readonly_core = OrchestratorCore(host, second)
    readonly_core.cycle()
    readonly_core.cycle()

    assert host.start_calls == []
    assert readonly_core.read_only is True
    try:
        readonly_core.set_run_enabled(True)
    except Exception as exc:
        assert "Read-only" in str(exc)
    else:
        raise AssertionError("expected read-only to refuse RUN")
    assert_run_safety(readonly_core, host)


def test_web_shows_run_banner_and_next_texts() -> None:
    """The panel banner and Next texts say nothing will be started when stopped."""
    from fastapi.testclient import TestClient

    from agent_orchestrator.app import create_app

    host = FakeHost([running("alpha")])
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
    core, _store, _current = make_core(host, utc())
    core.set_selected("alpha", True)
    core.cycle()
    stop_external(host, "alpha")
    core.cycle()
    app = create_app(core)
    client = TestClient(app)

    html_stopped = client.get("/").text
    assert "nothing will be started" in html_stopped
    assert "Next:" in html_stopped

    core.set_running_limit(2)
    core.set_run_enabled(True)
    core.cycle()
    html_running = client.get("/").text
    # After RUN starts the Worker, the banner clears and the row is running.
    assert core.running_count == 1
    assert_run_safety(core, host)
