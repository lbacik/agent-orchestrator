"""Operation log: operator changes, observed host changes, persistence, UI and export."""

from datetime import datetime, timedelta, timezone
from pathlib import Path

from fastapi.testclient import TestClient

from agent_orchestrator.app import create_app
from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer
from agent_orchestrator.operation_log import format_entry_text
from agent_orchestrator.state_store import StateStore


def make_core(
    containers: list[DiscoveredContainer],
    clock: object = None,
) -> tuple[OrchestratorCore, FakeHost]:
    host = FakeHost(list(containers))
    store = StateStore(None, clock=clock) if clock is not None else StateStore(None)  # type: ignore[arg-type]
    core = OrchestratorCore(host, store)
    return core, host


def alpha_running() -> DiscoveredContainer:
    return DiscoveredContainer(
        container_id="c-alpha",
        worker_name="alpha",
        engine="engine-a",
        docker_state="running",
    )


def beta_stopped() -> DiscoveredContainer:
    return DiscoveredContainer(
        container_id="c-beta",
        worker_name="beta",
        engine="engine-b",
        docker_state="stopped",
    )


def test_each_setting_change_produces_operator_entry_with_old_and_new() -> None:
    core, host = make_core([alpha_running(), beta_stopped()])
    core.cycle()
    core.set_selected("alpha", True)
    core.set_priority("alpha", 80)
    core.set_running_limit(3)
    core.set_run_enabled(True)

    entries = core.operation_entries()
    by_action = {entry.action: entry for entry in entries if entry.source == "operator"}

    assert by_action["selection"].worker_name == "alpha"
    assert by_action["selection"].reason == {"old": False, "new": True}
    assert by_action["priority"].reason == {"old": 50, "new": 80}
    assert by_action["running_limit"].reason == {"old": 1, "new": 3}
    assert by_action["run"].reason == {"old": False, "new": True}

    host.remove_container("c-alpha")
    core.cycle()
    core.forget_worker("alpha")
    forgotten = [e for e in core.operation_entries() if e.action == "forget"]
    assert len(forgotten) == 1
    assert forgotten[0].source == "operator"
    assert forgotten[0].worker_name == "alpha"
    assert forgotten[0].reason["old_selected"] is True
    assert forgotten[0].reason["new"] is None


def test_worker_appearing_produces_one_observed_entry() -> None:
    core, host = make_core([alpha_running()])
    core.cycle()
    host.add_container(beta_stopped())
    core.cycle()

    appeared = [e for e in core.operation_entries() if e.action == "appeared"]
    assert len(appeared) == 1
    assert appeared[0].source == "observed"
    assert appeared[0].worker_name == "beta"


def test_worker_going_missing_produces_one_observed_entry() -> None:
    core, host = make_core([alpha_running()])
    core.cycle()
    core.set_selected("alpha", True)
    host.remove_container("c-alpha")
    core.cycle()

    missing = [e for e in core.operation_entries() if e.action == "missing"]
    assert len(missing) == 1
    assert missing[0].source == "observed"
    assert missing[0].worker_name == "alpha"


def test_worker_becoming_duplicate_produces_one_observed_entry() -> None:
    core, host = make_core([alpha_running()])
    core.cycle()
    host.add_container(
        DiscoveredContainer(
            container_id="c-alpha-2",
            worker_name="alpha",
            engine="engine-a",
            docker_state="stopped",
        )
    )
    core.cycle()

    duplicates = [e for e in core.operation_entries() if e.action == "duplicate"]
    assert len(duplicates) == 1
    assert duplicates[0].source == "observed"
    assert duplicates[0].worker_name == "alpha"
    assert sorted(duplicates[0].reason["container_ids"]) == ["c-alpha", "c-alpha-2"]


def test_manual_docker_start_and_stop_each_produce_one_observed_entry() -> None:
    core, host = make_core([beta_stopped()])
    core.cycle()
    host.remove_container("c-beta")
    host.add_container(
        DiscoveredContainer(
            container_id="c-beta",
            worker_name="beta",
            engine="engine-b",
            docker_state="running",
        )
    )
    core.cycle()
    starts = [e for e in core.operation_entries() if e.action == "docker_start"]
    assert len(starts) == 1
    assert starts[0].worker_name == "beta"

    host.remove_container("c-beta")
    host.add_container(beta_stopped())
    core.cycle()
    stops = [e for e in core.operation_entries() if e.action == "docker_stop"]
    assert len(stops) == 1
    assert stops[0].worker_name == "beta"


def test_entries_are_persisted_and_visible_after_core_restart(
    tmp_path: Path,
) -> None:
    host = FakeHost([alpha_running()])
    store = StateStore(tmp_path / "state.db")
    core = OrchestratorCore(host, store)
    core.cycle()
    core.set_selected("alpha", True)
    before = core.operation_entries()
    assert len(before) >= 1

    restarted_host = FakeHost([alpha_running()])
    restarted = OrchestratorCore(restarted_host, StateStore(tmp_path / "state.db"))
    restarted.cycle()
    after = restarted.operation_entries()
    assert len(after) == len(before)
    assert [e.to_dict() for e in after] == [e.to_dict() for e in before]


def test_log_is_rendered_folded_grouped_with_text_from_structured_fields() -> None:
    core, host = make_core([alpha_running(), beta_stopped()])
    core.cycle()
    core.set_selected("alpha", True)
    host.add_container(
        DiscoveredContainer(
            container_id="c-gamma",
            worker_name="gamma",
            engine="engine-g",
            docker_state="stopped",
        )
    )
    core.cycle()
    client = TestClient(create_app(core))

    html = client.get("/").text
    assert "<details" in html
    assert "<summary>" in html
    assert "Operation log" in html
    assert "data-operation-id" in html

    entries = core.operation_entries()
    assert len(entries) >= 2
    texts = [format_entry_text(entry) for entry in entries]
    for text in texts:
        assert text in html
    # Grouping: entries sharing one operation id render under one header.
    first_group_id = core.operation_groups()[0].operation_id
    assert html.count(f'data-operation-id="{first_group_id}"') == 1


def test_entries_older_than_30_days_are_pruned() -> None:
    current = {"now": datetime(2026, 5, 1, tzinfo=timezone.utc)}

    def clock() -> datetime:
        return current["now"]

    store = StateStore(None, clock=clock)
    store.append_operation(
        operation_id="fresh-op",
        source="operator",
        worker_name="alpha",
        action="selection",
        reason={"old": False, "new": True},
        outcome="applied",
    )
    assert len(store.list_operations()) == 1

    current["now"] = current["now"] + timedelta(days=31)
    removed = store.prune_operations()
    assert removed == 1
    assert store.list_operations() == []

    # Injected clock also prunes on the next write and on the next cycle.
    core, _host = make_core([alpha_running()], clock=clock)
    core.cycle()
    core.set_selected("alpha", True)
    assert len(core.operation_entries()) == 1
    current["now"] = current["now"] + timedelta(days=31)
    core.cycle()
    assert core.operation_entries() == []


def test_machine_readable_export_for_time_window_returns_structured_fields() -> None:
    base = datetime(2026, 4, 1, 12, 0, tzinfo=timezone.utc)
    current = {"now": base}

    def clock() -> datetime:
        return current["now"]

    core, _host = make_core([alpha_running()], clock=clock)
    core.cycle()
    core.set_selected("alpha", True)
    current["now"] = base + timedelta(hours=2)
    core.set_priority("alpha", 80)

    start = base + timedelta(hours=1)
    end = base + timedelta(hours=3)
    exported = core.export_operations(start=start, end=end)
    assert len(exported) == 1
    entry = exported[0]
    assert entry["action"] == "priority"
    assert entry["source"] == "operator"
    assert entry["worker_name"] == "alpha"
    assert entry["reason"] == {"new": 80, "old": 50}
    assert entry["outcome"] == "applied"
    assert "recorded_at" in entry
    assert "operation_id" in entry

    # The HTTP export serves the same structured entries for a window.
    client = TestClient(create_app(core))
    response = client.get(
        "/operations/export",
        params={"from": start.isoformat(), "to": end.isoformat()},
    )
    assert response.status_code == 200
    payload = response.json()
    assert isinstance(payload, list)
    assert len(payload) == 1
    assert payload[0]["action"] == "priority"

def test_drain_text_renders_uncovered_from_structured_fields() -> None:
    """Drain text renders each Worker's Uncovered Demand from the fields."""
    from agent_orchestrator.operation_log import OperationEntry

    when = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)
    rotation = OperationEntry(
        seq=1,
        recorded_at=when,
        operation_id="op-1",
        source="run",
        worker_name="acceptance-a",
        action="drain",
        reason={
            "successor": "acceptance-b",
            "request_id": "orch-abc",
            "container_id": "c-a",
            "kind": "rotation",
            "uncovered": {"acceptance-b": 1, "acceptance-a": 0},
        },
        outcome="draining",
    )
    text = format_entry_text(rotation)
    assert "acceptance-b: Uncovered Demand 1; acceptance-a: Uncovered Demand 0" in text

    unknown_limit = OperationEntry(
        seq=2,
        recorded_at=when,
        operation_id="op-2",
        source="run",
        worker_name="acceptance-s",
        action="drain",
        reason={
            "successor": "",
            "request_id": "orch-def",
            "container_id": "c-s",
            "kind": "limit",
            "uncovered": {"acceptance-s": None},
        },
        outcome="draining",
    )
    assert "acceptance-s: Uncovered Demand unknown" in format_entry_text(
        unknown_limit
    )

    legacy = OperationEntry(
        seq=3,
        recorded_at=when,
        operation_id="op-3",
        source="run",
        worker_name="acceptance-a",
        action="drain",
        reason={
            "successor": "acceptance-b",
            "request_id": "orch-abc",
            "container_id": "c-a",
            "kind": "rotation",
        },
        outcome="draining",
    )
    assert "Uncovered Demand" not in format_entry_text(legacy)
