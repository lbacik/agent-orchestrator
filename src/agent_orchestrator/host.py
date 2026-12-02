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


class HostError(Exception):
    """A domain outcome for a Host failure, never a leaked client exception."""

    def __init__(self, outcome: str, message: str) -> None:
        super().__init__(message)
        self.outcome = outcome


class DockerUnreadableError(HostError):
    """Docker state could not be read; RUN must not act on a stale picture."""

    def __init__(self, message: str) -> None:
        super().__init__("docker-unreadable", message)


class Host(Protocol):
    """Discovery port of the Docker host."""

    def discover(self) -> Sequence[DiscoveredContainer]:
        """Return every Inventory container currently found on the host.

        Raises HostError with a domain outcome (e.g. ``docker-unreadable``)
        when Docker state cannot be read.
        """
        ...
