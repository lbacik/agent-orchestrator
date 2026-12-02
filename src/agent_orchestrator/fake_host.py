"""Fake Host: in-memory Workers that tests can change from outside."""

from collections.abc import Sequence

from agent_orchestrator.host import DiscoveredContainer


class FakeHost:
    """In-memory Host for tests and local runs. Records discovery calls."""

    def __init__(self, containers: Sequence[DiscoveredContainer] | None = None) -> None:
        self._containers: list[DiscoveredContainer] = list(containers) if containers is not None else []
        self.discover_calls: int = 0

    def discover(self) -> list[DiscoveredContainer]:
        """Return the current containers and record the call."""
        self.discover_calls += 1
        return list(self._containers)

    def add_container(self, container: DiscoveredContainer) -> None:
        """Make discovery find one more container."""
        self._containers.append(container)

    def remove_container(self, container_id: str) -> None:
        """Make discovery stop finding the container with this id."""
        self._containers = [c for c in self._containers if c.container_id != container_id]
