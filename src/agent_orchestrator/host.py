"""Host port: discovery of Worker containers on the Docker host."""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal, Protocol

DockerState = Literal["running", "stopped"]


@dataclass(frozen=True)
class QueueItem:
    """One tracker item a Worker could claim, by repository and number."""

    repository: str
    number: int

    def key(self) -> str:
        """Return the Demand identity `repository#number`."""
        return f"{self.repository}#{self.number}"


@dataclass(frozen=True)
class QueueReading:
    """Online Queue Count reading for one Worker."""

    items: tuple[QueueItem, ...]
    complete: bool = True


class QueueUnavailableError(Exception):
    """The Host could not read the Queue Count right now."""


class QueueUnsupportedError(Exception):
    """The Worker has no `queue` capability, so no Queue Count exists."""


@dataclass(frozen=True)
class DiscoveredContainer:
    """One container seen by discovery that belongs to the Inventory."""

    container_id: str
    worker_name: str
    engine: str
    docker_state: DockerState
    capabilities: tuple[str, ...] = ("queue",)


class Host(Protocol):
    """Discovery and Queue Count port of the Docker host."""

    def discover(self) -> Sequence[DiscoveredContainer]:
        """Return every Inventory container currently found on the host."""
        ...

    def read_queue(self, container_id: str) -> QueueReading:
        """Read the Queue Count online for one container.

        Raises QueueUnavailableError when the read fails and
        QueueUnsupportedError when the container has no `queue` capability.
        """
        ...
