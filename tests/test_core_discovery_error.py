"""Core keeps the last Inventory when Docker state cannot be read."""

from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer, DockerUnreadableError


class FailingHost(FakeHost):
    """Fake Host whose discovery fails with a domain outcome."""

    def discover(self) -> list[DiscoveredContainer]:
        raise DockerUnreadableError("daemon down")


def test_cycle_preserves_rows_when_docker_is_unreadable() -> None:
    host = FakeHost(
        [
            DiscoveredContainer(
                container_id="c-alpha",
                worker_name="alpha",
                engine="engine-a",
                docker_state="running",
            )
        ]
    )
    core = OrchestratorCore(host)
    core.cycle()
    assert len(core.worker_rows()) == 1

    # Reuse the same store and rows by swapping the host on the live core.
    core._host = FailingHost()
    core.cycle()

    assert [row.worker_name for row in core.worker_rows()] == ["alpha"]
    assert core.discovery_error == "docker-unreadable"


def test_first_cycle_failure_leaves_empty_inventory_with_error() -> None:
    core = OrchestratorCore(FailingHost())
    core.cycle()

    assert core.worker_rows() == ()
    assert core.discovery_error == "docker-unreadable"


def test_successful_cycle_clears_discovery_error() -> None:
    core = OrchestratorCore(FailingHost())
    core.cycle()
    assert core.discovery_error == "docker-unreadable"

    working = FakeHost(
        [
            DiscoveredContainer(
                container_id="c-beta",
                worker_name="beta",
                engine="engine-b",
                docker_state="stopped",
            )
        ]
    )
    core._host = working
    core.cycle()

    assert core.discovery_error is None
    assert [row.worker_name for row in core.worker_rows()] == ["beta"]
