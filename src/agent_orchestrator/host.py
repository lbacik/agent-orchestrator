"""Host port: discovery of Worker containers on the Docker host."""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal, Protocol

DockerState = Literal["running", "stopped"]


@dataclass(frozen=True)
class DiscoveredContainer:
    """One container seen by discovery that belongs to the Inventory."""

    container_id: str
    worker_name: str
    engine: str
    docker_state: DockerState


class Host(Protocol):
    """Discovery port of the Docker host."""

    def discover(self) -> Sequence[DiscoveredContainer]:
        """Return every Inventory container currently found on the host."""
        ...
