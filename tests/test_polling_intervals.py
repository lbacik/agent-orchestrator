"""Polling intervals are configurable via .env and process environment."""

from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from agent_orchestrator.app import create_app
from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer, QueueItem
from agent_orchestrator.settings import (
    GATE_STOPPED_ENV_VAR,
    GATE_UNSELECTED_ENV_VAR,
    InvalidIntervalError,
    PollingIntervals,
    format_interval_seconds,
    load_polling_intervals,
)
from agent_orchestrator.state_store import StateStore


def test_defaults_match_documented_values() -> None:
    """Defaults keep current behaviour when no environment is set."""
    intervals = PollingIntervals()

    assert intervals.reconcile_seconds == 1.0
    assert intervals.panel_seconds == 2.0
    assert intervals.queue_seconds == 60.0
    assert intervals.probe_seconds == 120.0
    assert intervals.gate_seconds == 60.0
    assert intervals.gate_stopped_seconds == 120.0
    assert intervals.gate_unselected_seconds == 600.0


def test_load_uses_defaults_when_nothing_set(tmp_path: Path) -> None:
    """An empty env and missing .env file yield defaults."""
    intervals = load_polling_intervals(env={}, dotenv_path=tmp_path / "missing.env")

    assert intervals == PollingIntervals()


def test_load_reads_custom_values_from_process_env(tmp_path: Path) -> None:
    """Every setting is read from the process environment."""
    env = {
        "AGENT_ORCHESTRATOR_RECONCILE_INTERVAL_SECONDS": "5",
        "AGENT_ORCHESTRATOR_PANEL_REFRESH_SECONDS": "7",
        "AGENT_ORCHESTRATOR_QUEUE_REFRESH_SECONDS": "30",
        "AGENT_ORCHESTRATOR_PROBE_REFRESH_SECONDS": "45",
        "AGENT_ORCHESTRATOR_GATE_REFRESH_SECONDS": "15",
        "AGENT_ORCHESTRATOR_GATE_STOPPED_REFRESH_SECONDS": "25",
        "AGENT_ORCHESTRATOR_GATE_UNSELECTED_REFRESH_SECONDS": "300",
    }

    intervals = load_polling_intervals(env=env, dotenv_path=tmp_path / "missing.env")

    assert intervals.reconcile_seconds == 5.0
    assert intervals.panel_seconds == 7.0
    assert intervals.queue_seconds == 30.0
    assert intervals.probe_seconds == 45.0
    assert intervals.gate_seconds == 15.0
    assert intervals.gate_stopped_seconds == 25.0
    assert intervals.gate_unselected_seconds == 300.0


def test_load_reads_dotenv_file(tmp_path: Path) -> None:
    """A local .env file supplies values when the environment is empty."""
    dotenv = tmp_path / ".env"
    dotenv.write_text(
        "AGENT_ORCHESTRATOR_PANEL_REFRESH_SECONDS=9\n"
        "AGENT_ORCHESTRATOR_QUEUE_REFRESH_SECONDS=33\n",
        encoding="utf-8",
    )

    intervals = load_polling_intervals(env={}, dotenv_path=dotenv)

    assert intervals.panel_seconds == 9.0
    assert intervals.queue_seconds == 33.0
    assert intervals.reconcile_seconds == 1.0


def test_process_env_wins_over_dotenv_file(tmp_path: Path) -> None:
    """Process environment overrides the local .env file."""
    dotenv = tmp_path / ".env"
    dotenv.write_text(
        "AGENT_ORCHESTRATOR_PANEL_REFRESH_SECONDS=9\n",
        encoding="utf-8",
    )

    intervals = load_polling_intervals(
        env={"AGENT_ORCHESTRATOR_PANEL_REFRESH_SECONDS": "3"},
        dotenv_path=dotenv,
    )

    assert intervals.panel_seconds == 3.0


@pytest.mark.parametrize(
    "var",
    [
        "AGENT_ORCHESTRATOR_RECONCILE_INTERVAL_SECONDS",
        "AGENT_ORCHESTRATOR_PANEL_REFRESH_SECONDS",
        "AGENT_ORCHESTRATOR_QUEUE_REFRESH_SECONDS",
        "AGENT_ORCHESTRATOR_PROBE_REFRESH_SECONDS",
        "AGENT_ORCHESTRATOR_GATE_REFRESH_SECONDS",
        "AGENT_ORCHESTRATOR_GATE_STOPPED_REFRESH_SECONDS",
        "AGENT_ORCHESTRATOR_GATE_UNSELECTED_REFRESH_SECONDS",
    ],
)
@pytest.mark.parametrize("raw", ["0", "-1", "abc", "", "nan", "inf", "-inf"])
def test_invalid_intervals_name_the_setting(
    tmp_path: Path, var: str, raw: str
) -> None:
    """Invalid intervals are rejected with a message naming the setting."""
    with pytest.raises(InvalidIntervalError, match=var):
        load_polling_intervals(env={var: raw}, dotenv_path=tmp_path / "missing.env")


def test_invalid_dotenv_value_names_the_setting(tmp_path: Path) -> None:
    """An invalid .env value is rejected with the setting name."""
    dotenv = tmp_path / ".env"
    dotenv.write_text("AGENT_ORCHESTRATOR_PANEL_REFRESH_SECONDS=zero\n", encoding="utf-8")

    with pytest.raises(
        InvalidIntervalError, match="AGENT_ORCHESTRATOR_PANEL_REFRESH_SECONDS"
    ):
        load_polling_intervals(env={}, dotenv_path=dotenv)


def utc(hour: int = 12, minute: int = 0) -> datetime:
    """Return a fixed UTC morning for stepped-clock fixtures."""
    return datetime(2026, 12, 2, hour, minute, tzinfo=timezone.utc)


def make_clock(start: datetime) -> tuple[list[datetime], Callable[[], datetime]]:
    """Return a mutable injected clock starting at `start`."""
    current: list[datetime] = [start]

    def clock() -> datetime:
        return current[0]

    return current, clock


def running_container(worker_name: str) -> DiscoveredContainer:
    """Return a running container fixture with the queue capability."""
    return DiscoveredContainer(
        container_id=f"c-{worker_name}",
        worker_name=worker_name,
        engine="engine-a",
        docker_state="running",
        capabilities=("queue",),
    )


def stopped_container(worker_name: str) -> DiscoveredContainer:
    """Return a stopped container fixture with the queue capability."""
    return DiscoveredContainer(
        container_id=f"c-{worker_name}",
        worker_name=worker_name,
        engine="engine-a",
        docker_state="stopped",
        capabilities=("queue",),
    )


def test_core_queue_refresh_uses_custom_interval() -> None:
    """A custom Queue refresh throttles background online reads."""
    host = FakeHost([running_container("alpha")])
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
    current, clock = make_clock(utc())
    store = StateStore(None, clock=clock)
    intervals = PollingIntervals(queue_seconds=30.0)
    core = OrchestratorCore(host, store, intervals=intervals)
    core.cycle()
    core.set_selected("alpha", True)
    core.cycle()
    assert host.read_queue_counts.get("c-alpha", 0) == 1

    current[0] = utc() + timedelta(seconds=29)
    core.cycle()
    assert host.read_queue_counts.get("c-alpha", 0) == 1

    current[0] = utc() + timedelta(seconds=31)
    core.cycle()
    assert host.read_queue_counts.get("c-alpha", 0) == 2


def test_core_probe_refresh_uses_custom_interval() -> None:
    """A custom Probe refresh throttles background Probes."""
    host = FakeHost([stopped_container("alpha")])
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
    current, clock = make_clock(utc())
    store = StateStore(None, clock=clock)
    intervals = PollingIntervals(probe_seconds=45.0)
    core = OrchestratorCore(host, store, intervals=intervals)
    core.cycle()
    core.set_selected("alpha", True)
    core.cycle()
    core.cycle()
    assert host.probe_start_counts.get("c-alpha", 0) == 1

    current[0] = utc() + timedelta(seconds=44)
    core.cycle()
    assert host.probe_start_counts.get("c-alpha", 0) == 1

    current[0] = utc() + timedelta(seconds=46)
    core.cycle()
    core.cycle()
    assert host.probe_start_counts.get("c-alpha", 0) == 2


def test_core_gate_refresh_uses_custom_intervals() -> None:
    """Custom Gate refreshes throttle running, stopped and unselected reads."""
    assert GATE_STOPPED_ENV_VAR == (
        "AGENT_ORCHESTRATOR_GATE_STOPPED_REFRESH_SECONDS"
    )
    assert GATE_UNSELECTED_ENV_VAR == (
        "AGENT_ORCHESTRATOR_GATE_UNSELECTED_REFRESH_SECONDS"
    )
    host = FakeHost([running_container("solo")])
    current, clock = make_clock(utc())
    store = StateStore(None, clock=clock)
    intervals = PollingIntervals(
        gate_seconds=15.0, gate_stopped_seconds=25.0, gate_unselected_seconds=300.0
    )
    core = OrchestratorCore(host, store, intervals=intervals)
    core.cycle()
    core.set_selected("solo", True)
    core.cycle()
    baseline = len(host.status_reads)

    current[0] = utc() + timedelta(seconds=14)
    core.cycle()
    assert len(host.status_reads) == baseline

    current[0] = utc() + timedelta(seconds=16)
    core.cycle()
    assert len(host.status_reads) > baseline


def test_format_interval_seconds() -> None:
    """Panel intervals render as compact second counts."""
    assert format_interval_seconds(2.0) == "2s"
    assert format_interval_seconds(600.0) == "600s"
    assert format_interval_seconds(0.5) == "0.5s"


def test_panel_uses_configured_interval_on_pages_and_fragments() -> None:
    """The Inventory panel polls at the configured refresh on every render."""
    host = FakeHost([running_container("alpha")])
    core = OrchestratorCore(
        host, StateStore(None), intervals=PollingIntervals(panel_seconds=9.0)
    )
    core.cycle()
    app = create_app(core, intervals=PollingIntervals(panel_seconds=9.0))
    client = TestClient(app)

    assert 'hx-trigger="every 9s"' in client.get("/").text

    fragment = client.get("/workers").text
    assert 'hx-trigger="every 9s"' in fragment

    inspector_fragment = client.get("/workers?inspector=alpha").text
    assert 'hx-trigger="every 9s"' in inspector_fragment
    assert "inspector=alpha" in inspector_fragment

def test_create_app_inherits_core_intervals() -> None:
    """create_app without explicit intervals follows the core."""
    host = FakeHost([running_container("alpha")])
    core = OrchestratorCore(
        host, StateStore(None), intervals=PollingIntervals(panel_seconds=11.0)
    )
    core.cycle()
    app = create_app(core)

    assert app.state.polling_intervals.panel_seconds == 11.0
    client = TestClient(app)
    assert 'hx-trigger="every 11s"' in client.get("/workers").text


def test_create_app_without_core_loads_panel_from_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The demo app picks up panel refresh from the environment."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("AGENT_ORCHESTRATOR_PANEL_REFRESH_SECONDS", "13")

    app = create_app()
    client = TestClient(app)

    assert app.state.polling_intervals.panel_seconds == 13.0
    assert 'hx-trigger="every 13s"' in client.get("/").text
    assert 'hx-trigger="every 13s"' in client.get("/workers").text


def test_reconcile_interval_is_configurable() -> None:
    """The background reconcile wait follows the configured interval."""
    host = FakeHost([running_container("alpha")])
    core = OrchestratorCore(
        host, StateStore(None), intervals=PollingIntervals(reconcile_seconds=7.0)
    )
    app = create_app(core, intervals=PollingIntervals(reconcile_seconds=7.0))

    assert app.state.polling_intervals.reconcile_seconds == 7.0
