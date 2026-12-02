"""Core Inventory tests: drive only cycle() and Fake Host changes, assert only on the core's views."""

from agent_orchestrator.core import OrchestratorCore, WorkerRow
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer


def make_core_with(containers: list[DiscoveredContainer]) -> tuple[OrchestratorCore, FakeHost]:
    host = FakeHost(list(containers))
    core = OrchestratorCore(host)
    return core, host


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
        WorkerRow(worker_name="alpha", engine="engine-a", docker_state="running"),
        WorkerRow(worker_name="beta", engine="engine-b", docker_state="stopped"),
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
    assert core.worker_rows() == (
        WorkerRow(worker_name="alpha", engine="engine-a", docker_state="running"),
    )

    host.add_container(
        DiscoveredContainer(
            container_id="c-beta",
            worker_name="beta",
            engine="engine-b",
            docker_state="stopped",
        )
    )
    # Without a new cycle the view is unchanged.
    assert core.worker_rows() == (
        WorkerRow(worker_name="alpha", engine="engine-a", docker_state="running"),
    )

    core.cycle()

    assert core.worker_rows() == (
        WorkerRow(worker_name="alpha", engine="engine-a", docker_state="running"),
        WorkerRow(worker_name="beta", engine="engine-b", docker_state="stopped"),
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

    assert core.worker_rows() == (
        WorkerRow(worker_name="alpha", engine="engine-a", docker_state="running"),
    )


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
        WorkerRow(worker_name="alpha", engine="engine-a", docker_state="running"),
        WorkerRow(worker_name="dup", engine="engine-a", docker_state="duplicate"),
    )
