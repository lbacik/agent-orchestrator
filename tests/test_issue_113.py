"""Issue 113: idle CPU and panel refresh cost regressions."""

from collections.abc import Callable
from datetime import datetime, timedelta, timezone

from fastapi.testclient import TestClient

from agent_orchestrator.app import create_app
from agent_orchestrator.core import (
    GATE_REFRESH_SECONDS,
    OPERATION_PANEL_LIMIT,
    OrchestratorCore,
)
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer
from agent_orchestrator.state_store import StateStore


def utc(hour: int = 12, minute: int = 0) -> datetime:
    """Return a fixed UTC morning for stepped-clock fixtures."""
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


def make_idle_core() -> tuple[OrchestratorCore, FakeHost, list[datetime]]:
    """Build three healthy selected running Workers at the limit."""
    host = FakeHost([running("a"), running("b"), running("c")])
    for name in ("a", "b", "c"):
        host.set_queue_items(name, [])
    current, clock = make_clock(utc())
    store = StateStore(None, clock=clock)
    core = OrchestratorCore(host, store)
    core.cycle()
    for name in ("a", "b", "c"):
        core.set_selected(name, True)
    core.set_running_limit(3)
    core.set_run_enabled(True)
    core.cycle()
    core.cycle()
    assert core.drains_in_progress == ()
    return core, host, current


def test_orphan_sweep_adds_no_status_reads_when_idle() -> None:
    """RUN adds zero orphan-recovery reads while Gate reads are throttled."""
    core, host, current = make_idle_core()
    # Warm-up has populated the Gate snapshot; the interval has not elapsed.
    assert core.drains_in_progress == ()
    baseline = len(host.status_reads)
    for _ in range(20):
        current[0] = current[0] + timedelta(seconds=1)
        core.cycle()
    assert core.drains_in_progress == ()
    assert len(host.status_reads) == baseline


def test_run_off_matches_run_on_idle_reads() -> None:
    """STOP and RUN agree when idle: neither re-reads the Gate early."""
    core, host, current = make_idle_core()
    core.set_run_enabled(False)
    core.cycle()
    baseline = len(host.status_reads)
    for _ in range(20):
        current[0] = current[0] + timedelta(seconds=1)
        core.cycle()
    assert len(host.status_reads) == baseline


def test_genuine_orphan_still_triggers_fresh_read_before_resume() -> None:
    """A paused RUN-owned orphan is revalidated with a fresh read."""
    host = FakeHost([running("solo")])
    host.set_queue_items("solo", [])
    current, clock = make_clock(utc())
    store = StateStore(None, clock=clock)
    core = OrchestratorCore(host, store)
    core.cycle()
    core.set_selected("solo", True)
    core.set_running_limit(1)
    core.set_run_enabled(True)
    core.cycle()
    core.cycle()
    assert host.get_intake("solo") == "open"
    host.request_stop("c-solo", "orch-abc123def456", host.repository_for("solo"))
    assert host.get_intake("solo") == "closed"
    before = len(host.status_reads)
    current[0] = current[0] + timedelta(seconds=int(GATE_REFRESH_SECONDS) + 1)
    core.cycle()
    assert host.get_intake("solo") == "open"
    assert any(call[0] == "c-solo" for call in host.contract_resume_calls)
    assert len(host.status_reads) > before


def _seed_many_operations(core: OrchestratorCore, total: int = 5724) -> None:
    """Seed a large retained history with mostly Probe entries."""
    base = datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc)
    probes = 5369
    for seq in range(total):
        moment = base + timedelta(seconds=seq)
        if seq < probes:
            core._store.append_operation(
                operation_id=f"probe-{seq}",
                source="run",
                worker_name=f"w{seq % 3}",
                action="probe",
                reason={"queue": 0},
                outcome="empty",
                recorded_at=moment,
            )
        else:
            core._store.append_operation(
                operation_id=f"op-{seq}",
                source="run",
                worker_name="w0",
                action="skip",
                reason={"code": "no-uncovered-demand"},
                outcome="skipped",
                recorded_at=moment,
            )


def test_default_workers_response_stays_small_with_large_history() -> None:
    """A 5,700-entry history keeps the default panel under 100 KiB."""
    host = FakeHost([running("w0"), running("w1"), running("w2")])
    core = OrchestratorCore(host, StateStore(None, clock=utc))
    core.cycle()
    _seed_many_operations(core)
    assert core.operation_count() >= 5700
    client = TestClient(create_app(core))
    body = client.get("/workers").text
    assert len(body.encode("utf-8")) < 100 * 1024
    assert "Showing newest" in body
    assert "Full export" in body
    assert "Show older history" in body
    # Bounded window shows only the newest slice, not the oldest probe.
    assert "probe-0" not in body


def test_history_pages_and_full_export_with_large_history() -> None:
    """Older history pages load on demand and export keeps all entries."""
    host = FakeHost([running("w0"), running("w1"), running("w2")])
    core = OrchestratorCore(host, StateStore(None, clock=utc))
    core.cycle()
    _seed_many_operations(core)
    total = core.operation_count()
    assert total >= 5700
    client = TestClient(create_app(core))
    default_body = client.get("/workers").text
    assert "probe-0" not in default_body
    page = client.get("/operations?limit=50")
    assert page.status_code == 200
    assert "probe-" in page.text or "op-" in page.text
    oldest_page = client.get("/operations?before=100&limit=50")
    assert oldest_page.status_code == 200
    assert "probe-" in oldest_page.text
    first_window = client.get("/operations?limit=50")
    assert oldest_page.text != first_window.text
    worker_page = client.get("/operations?worker=w0&limit=20")
    assert worker_page.status_code == 200
    assert "w0" in worker_page.text
    export = client.get("/operations/export")
    assert export.status_code == 200
    assert len(export.json()) == total
    # Grouping and retention are preserved: probe groups stay grouped.
    groups = core.recent_operation_groups(OPERATION_PANEL_LIMIT, None)
    assert len(groups) > 0
    assert sum(len(group.entries) for group in groups) <= OPERATION_PANEL_LIMIT
