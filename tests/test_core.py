"""Core Inventory tests: drive only cycle() and Fake Host changes, assert only on the core's views."""

from pathlib import Path

import pytest

from agent_orchestrator.core import InvalidSettingError, OrchestratorCore, WorkerRow
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer
from agent_orchestrator.state_store import StateStore


def make_core_with(containers: list[DiscoveredContainer]) -> tuple[OrchestratorCore, FakeHost]:
    host = FakeHost(list(containers))
    core = OrchestratorCore(host)
    return core, host


def make_core_with_state_dir(
    containers: list[DiscoveredContainer], state_dir: Path
) -> tuple[OrchestratorCore, FakeHost]:
    host = FakeHost(list(containers))
    core = OrchestratorCore(host, StateStore(state_dir / "state.db"))
    return core, host


def new_row(worker_name: str, engine: str, docker_state: str) -> WorkerRow:
    """Expect a newly discovered Worker: unselected, Priority 50, `new` badge."""
    assert docker_state in ("running", "stopped")
    if docker_state == "running":
        headline = "Not selected, running"
        detail = "Started outside the Orchestrator. It occupies a slot."
        next_step = "RUN never starts or stops it."
    else:
        headline = "Not selected, stopped"
        detail = "Not selected, so RUN never starts or stops it."
        next_step = "Select it to let RUN manage it."
    return WorkerRow(
        worker_name=worker_name,
        engine=engine,
        docker_state=docker_state,  # type: ignore[arg-type]
        selected=False,
        priority=50,
        is_new=True,
        status_headline="New Worker",
        status_detail="New Workers start unselected with Priority 50.",
        status_next="Select it to let RUN manage it.",
    )


def test_cycle_lists_each_worker_with_engine_and_docker_state() -> None:
    core, _host = make_core_with(
        [
            DiscoveredContainer(
                container_id="c-alpha",
                worker_name="alpha",
                engine="engine-a",
                docker_state="running",
            ),
            DiscoveredContainer(
                container_id="c-beta",
                worker_name="beta",
                engine="engine-b",
                docker_state="stopped",
            ),
        ]
    )

    core.cycle()

    assert core.worker_rows() == (
        new_row("alpha", "engine-a", "running"),
        new_row("beta", "engine-b", "stopped"),
    )


def test_worker_added_to_fake_host_appears_after_next_cycle() -> None:
    core, host = make_core_with(
        [
            DiscoveredContainer(
                container_id="c-alpha",
                worker_name="alpha",
                engine="engine-a",
                docker_state="running",
            ),
        ]
    )
    core.cycle()
    assert core.worker_rows() == (new_row("alpha", "engine-a", "running"),)

    host.add_container(
        DiscoveredContainer(
            container_id="c-beta",
            worker_name="beta",
            engine="engine-b",
            docker_state="stopped",
        )
    )
    # Without a new cycle the view is unchanged.
    assert core.worker_rows() == (new_row("alpha", "engine-a", "running"),)

    core.cycle()

    assert core.worker_rows() == (
        new_row("alpha", "engine-a", "running"),
        new_row("beta", "engine-b", "stopped"),
    )


def test_worker_removed_from_fake_host_disappears_after_next_cycle() -> None:
    core, host = make_core_with(
        [
            DiscoveredContainer(
                container_id="c-alpha",
                worker_name="alpha",
                engine="engine-a",
                docker_state="running",
            ),
            DiscoveredContainer(
                container_id="c-beta",
                worker_name="beta",
                engine="engine-b",
                docker_state="stopped",
            ),
        ]
    )
    core.cycle()
    assert len(core.worker_rows()) == 2

    host.remove_container("c-beta")
    # Without a new cycle the view is unchanged.
    assert len(core.worker_rows()) == 2

    core.cycle()

    assert core.worker_rows() == (new_row("alpha", "engine-a", "running"),)


def test_containers_sharing_worker_name_appear_as_one_duplicate_row() -> None:
    core, _host = make_core_with(
        [
            DiscoveredContainer(
                container_id="c-dup-1",
                worker_name="dup",
                engine="engine-a",
                docker_state="running",
            ),
            DiscoveredContainer(
                container_id="c-dup-2",
                worker_name="dup",
                engine="engine-a",
                docker_state="stopped",
            ),
            DiscoveredContainer(
                container_id="c-alpha",
                worker_name="alpha",
                engine="engine-a",
                docker_state="running",
            ),
        ]
    )

    core.cycle()

    assert core.worker_rows() == (
        new_row("alpha", "engine-a", "running"),
        WorkerRow(
            worker_name="dup",
            engine="engine-a",
            docker_state="duplicate",
            selected=False,
            priority=50,
            is_new=True,
            status_headline="Duplicate Worker name: 2 containers",
            status_detail="Containers c-dup-1 and c-dup-2 both carry instance=dup.",
            status_next="Unmanaged until only one container has this name.",
        ),
    )


def test_selecting_worker_marks_selected_and_groups_first() -> None:
    core, _host = make_core_with(
        [
            DiscoveredContainer(
                container_id="c-alpha",
                worker_name="alpha",
                engine="engine-a",
                docker_state="running",
            ),
            DiscoveredContainer(
                container_id="c-beta",
                worker_name="beta",
                engine="engine-b",
                docker_state="stopped",
            ),
        ]
    )
    core.cycle()

    core.set_selected("beta", True)

    rows = core.worker_rows()
    assert [row.worker_name for row in rows] == ["beta", "alpha"]
    assert rows[0].selected is True
    assert rows[0].status_headline == "Selected, stopped"
    assert rows[1].selected is False


def test_selected_workers_order_by_priority_descending() -> None:
    core, _host = make_core_with(
        [
            DiscoveredContainer(
                container_id="c-alpha",
                worker_name="alpha",
                engine="engine-a",
                docker_state="running",
            ),
            DiscoveredContainer(
                container_id="c-beta",
                worker_name="beta",
                engine="engine-b",
                docker_state="running",
            ),
            DiscoveredContainer(
                container_id="c-gamma",
                worker_name="gamma",
                engine="engine-c",
                docker_state="running",
            ),
        ]
    )
    core.cycle()
    core.set_selected("alpha", True)
    core.set_priority("alpha", 40)
    core.set_selected("beta", True)
    core.set_priority("beta", 80)
    core.set_selected("gamma", True)
    core.set_priority("gamma", 60)

    assert [row.worker_name for row in core.worker_rows()] == ["beta", "gamma", "alpha"]
    assert [row.priority for row in core.worker_rows()] == [80, 60, 40]


def test_priority_outside_0_to_100_is_rejected_and_keeps_old_value() -> None:
    core, _host = make_core_with(
        [
            DiscoveredContainer(
                container_id="c-alpha",
                worker_name="alpha",
                engine="engine-a",
                docker_state="running",
            ),
        ]
    )
    core.cycle()

    for bad in (-1, 101, 1000):
        with pytest.raises(InvalidSettingError):
            core.set_priority("alpha", bad)

    assert core.worker_rows()[0].priority == 50


def test_invalid_running_limit_is_rejected_and_keeps_old_value() -> None:
    core, _host = make_core_with([])
    core.cycle()

    for bad in (0, -1, -100):
        with pytest.raises(InvalidSettingError):
            core.set_running_limit(bad)

    assert core.running_limit == 1


def test_first_install_starts_with_run_off_and_limit_one() -> None:
    core, _host = make_core_with([])

    assert core.run_enabled is False
    assert core.running_limit == 1


def test_selection_priority_limit_and_run_survive_core_restart(tmp_path: Path) -> None:
    containers = [
        DiscoveredContainer(
            container_id="c-alpha",
            worker_name="alpha",
            engine="engine-a",
            docker_state="running",
        ),
    ]
    core, _host = make_core_with_state_dir(containers, tmp_path)
    core.cycle()
    core.set_selected("alpha", True)
    core.set_priority("alpha", 80)
    core.set_running_limit(3)
    core.set_run_enabled(True)

    restarted, _host = make_core_with_state_dir(containers, tmp_path)
    restarted.cycle()

    rows = restarted.worker_rows()
    assert len(rows) == 1
    assert rows[0].selected is True
    assert rows[0].priority == 80
    assert rows[0].is_new is False
    assert restarted.running_limit == 3
    assert restarted.run_enabled is True


def test_recreated_container_keeps_selection_and_priority() -> None:
    core, host = make_core_with(
        [
            DiscoveredContainer(
                container_id="c-alpha-old",
                worker_name="alpha",
                engine="engine-a",
                docker_state="running",
            ),
        ]
    )
    core.cycle()
    core.set_selected("alpha", True)
    core.set_priority("alpha", 80)

    host.remove_container("c-alpha-old")
    host.add_container(
        DiscoveredContainer(
            container_id="c-alpha-new",
            worker_name="alpha",
            engine="engine-a",
            docker_state="running",
        )
    )
    core.cycle()

    rows = core.worker_rows()
    assert len(rows) == 1
    assert rows[0].worker_name == "alpha"
    assert rows[0].docker_state == "running"
    assert rows[0].selected is True
    assert rows[0].priority == 80


def test_new_worker_is_unselected_priority_50_with_new_badge() -> None:
    core, host = make_core_with(
        [
            DiscoveredContainer(
                container_id="c-alpha",
                worker_name="alpha",
                engine="engine-a",
                docker_state="running",
            ),
        ]
    )
    core.cycle()
    core.set_selected("alpha", True)

    host.add_container(
        DiscoveredContainer(
            container_id="c-beta",
            worker_name="beta",
            engine="engine-b",
            docker_state="stopped",
        )
    )
    core.cycle()

    beta = [row for row in core.worker_rows() if row.worker_name == "beta"][0]
    assert beta.selected is False
    assert beta.priority == 50
    assert beta.is_new is True
    assert beta.status_headline == "New Worker"
    assert beta.status_detail == "New Workers start unselected with Priority 50."
    assert beta.status_next == "Select it to let RUN manage it."


def test_selected_worker_without_container_shows_missing_with_settings() -> None:
    core, host = make_core_with(
        [
            DiscoveredContainer(
                container_id="c-alpha",
                worker_name="alpha",
                engine="engine-a",
                docker_state="running",
            ),
            DiscoveredContainer(
                container_id="c-beta",
                worker_name="beta",
                engine="engine-b",
                docker_state="stopped",
            ),
        ]
    )
    core.cycle()
    core.set_selected("alpha", True)
    core.set_priority("alpha", 80)

    host.remove_container("c-alpha")
    core.cycle()

    rows = core.worker_rows()
    assert [row.worker_name for row in rows] == ["beta", "alpha"]
    missing = rows[1]
    assert missing.docker_state == "missing"
    assert missing.selected is True
    assert missing.priority == 80
    assert missing.status_headline == "Missing"
    assert (
        missing.status_detail
        == "Selected, but no container with this Worker name is on the host."
    )
    assert missing.status_next == "Kept until you forget it or it comes back."


def test_unselected_worker_without_container_disappears() -> None:
    core, host = make_core_with(
        [
            DiscoveredContainer(
                container_id="c-alpha",
                worker_name="alpha",
                engine="engine-a",
                docker_state="running",
            ),
            DiscoveredContainer(
                container_id="c-beta",
                worker_name="beta",
                engine="engine-b",
                docker_state="stopped",
            ),
        ]
    )
    core.cycle()

    host.remove_container("c-beta")
    core.cycle()

    assert [row.worker_name for row in core.worker_rows()] == ["alpha"]


def test_forget_is_only_offered_for_missing_workers() -> None:
    core, host = make_core_with(
        [
            DiscoveredContainer(
                container_id="c-alpha",
                worker_name="alpha",
                engine="engine-a",
                docker_state="running",
            ),
            DiscoveredContainer(
                container_id="c-beta",
                worker_name="beta",
                engine="engine-b",
                docker_state="stopped",
            ),
        ]
    )
    core.cycle()
    core.set_selected("alpha", True)

    with pytest.raises(InvalidSettingError):
        core.forget_worker("beta")
    with pytest.raises(InvalidSettingError):
        core.forget_worker("ghost")

    host.remove_container("c-alpha")
    core.cycle()
    core.forget_worker("alpha")
    core.cycle()

    assert [row.worker_name for row in core.worker_rows()] == ["beta"]


def test_duplicate_returns_to_normal_with_settings_intact() -> None:
    core, host = make_core_with(
        [
            DiscoveredContainer(
                container_id="c-dup-1",
                worker_name="dup",
                engine="engine-a",
                docker_state="running",
            ),
            DiscoveredContainer(
                container_id="c-dup-2",
                worker_name="dup",
                engine="engine-a",
                docker_state="stopped",
            ),
        ]
    )
    core.cycle()
    core.set_selected("dup", True)
    core.set_priority("dup", 80)

    host.remove_container("c-dup-2")
    core.cycle()

    rows = core.worker_rows()
    assert len(rows) == 1
    assert rows[0].docker_state == "running"
    assert rows[0].selected is True
    assert rows[0].priority == 80
    assert rows[0].status_headline == "Selected, running"


def test_control_strip_counts_running_and_unselected_running() -> None:
    core, _host = make_core_with(
        [
            DiscoveredContainer(
                container_id="c-alpha",
                worker_name="alpha",
                engine="engine-a",
                docker_state="running",
            ),
            DiscoveredContainer(
                container_id="c-beta",
                worker_name="beta",
                engine="engine-b",
                docker_state="running",
            ),
            DiscoveredContainer(
                container_id="c-gamma",
                worker_name="gamma",
                engine="engine-c",
                docker_state="stopped",
            ),
        ]
    )
    core.cycle()
    core.set_selected("alpha", True)
    core.set_running_limit(2)

    assert core.running_count == 2
    assert core.running_limit == 2
    assert core.running_unselected_count == 1


def test_status_states_the_reason_for_not_selected_workers() -> None:
    core, _host = make_core_with(
        [
            DiscoveredContainer(
                container_id="c-up",
                worker_name="up",
                engine="engine-a",
                docker_state="running",
            ),
            DiscoveredContainer(
                container_id="c-down",
                worker_name="down",
                engine="engine-a",
                docker_state="stopped",
            ),
        ]
    )
    core.cycle()
    core.clear_new("up")
    core.clear_new("down")

    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["up"].status_headline == "Not selected, running"
    assert rows["up"].status_detail == "Started outside the Orchestrator. It occupies a slot."
    assert rows["up"].status_next == "RUN never starts or stops it."
    assert rows["down"].status_headline == "Not selected, stopped"
    assert rows["down"].status_detail != ""
    assert rows["down"].status_next != ""


def test_selected_status_mentions_run_stopped_while_run_is_off() -> None:
    core, _host = make_core_with(
        [
            DiscoveredContainer(
                container_id="c-alpha",
                worker_name="alpha",
                engine="engine-a",
                docker_state="running",
            ),
        ]
    )
    core.cycle()
    core.set_selected("alpha", True)

    row = core.worker_rows()[0]
    assert row.status_headline == "Selected, running"
    assert row.status_detail == "Selected for RUN."
    assert "RUN is stopped" in row.status_next


def test_priority_boundaries_0_and_100_are_accepted() -> None:
    core, _host = make_core_with(
        [
            DiscoveredContainer(
                container_id="c-alpha",
                worker_name="alpha",
                engine="engine-a",
                docker_state="running",
            ),
        ]
    )
    core.cycle()

    core.set_priority("alpha", 0)
    assert core.worker_rows()[0].priority == 0
    core.set_priority("alpha", 100)
    assert core.worker_rows()[0].priority == 100
