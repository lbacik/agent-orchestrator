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
    exit_code: int | None = None
    exit_error: str | None = None


class HostError(Exception):
    """A domain outcome for a Host failure, never a leaked client exception."""

    def __init__(
        self, outcome: str, message: str, exit_code: int | None = None
    ) -> None:
        super().__init__(message)
        self.outcome = outcome
        self.exit_code = exit_code


class DockerUnreadableError(HostError):
    """Docker state could not be read; RUN must not act on a stale picture."""

    def __init__(self, message: str) -> None:
        super().__init__("docker-unreadable", message)


class Host(Protocol):
    """Discovery and Queue Count port of the Docker host."""

    def discover(self) -> Sequence[DiscoveredContainer]:
        """Return every Inventory container currently found on the host.

        Raises HostError with a domain outcome (e.g. ``docker-unreadable``)
        when Docker state cannot be read.
        """
        ...

    def read_queue(self, container_id: str) -> QueueReading:
        """Read the Queue Count online for one container.

        Raises QueueUnavailableError when the read fails and
        QueueUnsupportedError when the container has no `queue` capability.
        """
        ...

    def start(self, container_id: str) -> None:
        """Start one stopped container.

        Runs one Docker `start` at a time on the host. Raises HostError
        with a domain outcome (e.g. ``docker-unreadable`` or
        ``start-failed``) when the container cannot be started.
        """
        ...

    def stop(self, container_id: str) -> None:
        """Stop one running container with Docker `stop`.

        Runs one Docker `stop` at a time on the host. Raises HostError
        with a domain outcome when the container cannot be stopped.
        """
        ...

    def negotiate(self, container_id: str) -> None:
        """Check the contract negotiation of one running container.

        Runs after a `start` is confirmed running. Raises HostError
        with the ``incompatible`` outcome when the Worker's contract
        negotiation fails. Raises HostError with another outcome when
        the check itself cannot run.
        """
        ...

    def start_probe(self, container_id: str) -> str:
        """Start a Probe for one stopped container and return its probe id.

        A Probe is a short-lived, read-only container of the stopped
        Worker's image that reads its Queue Count without starting it.
        The call never blocks waiting for the Probe to finish; the result
        is collected later with ``poll_probe``. At most one Probe runs on
        the host at a time.

        Raises QueueUnavailableError when no Probe can start right now and
        QueueUnsupportedError when the container has no `queue` capability.
        """
        ...

    def poll_probe(self, probe_id: str) -> QueueReading | None:
        """Return a started Probe's result, or None while it still runs.

        Returns the QueueReading once the Probe has finished. Returns None
        when the Probe has not finished yet; the caller must not block.
        Raises QueueUnavailableError when the Probe failed and
        QueueUnsupportedError when the Worker has no `queue` capability.
        """
        ...
