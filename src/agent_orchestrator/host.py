"""Host port: discovery of Worker containers on the Docker host."""

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal, Protocol

DockerState = Literal["running", "stopped"]

REQUEST_ID_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$"

ORCH_REQUEST_PREFIX = "orch-"


@dataclass(frozen=True)
class QueueItem:
    """One tracker item a Worker could claim, by repository and number."""

    repository: str
    number: int

    def key(self) -> str:
        """Return `repository#number` in this item's spelling.

        Demand compares items ignoring repository case
        (``allocation.demand_key``); this key keeps the readable spelling.
        """
        return f"{self.repository}#{self.number}"


@dataclass(frozen=True)
class QueueReading:
    """Online Queue Count reading for one Worker."""

    items: tuple[QueueItem, ...]
    complete: bool = True


class QueueUnavailableError(Exception):
    """The Host could not read the Queue Count right now."""

    def __init__(self, message: str, *, reason: str = "unknown") -> None:
        super().__init__(message)
        self.reason = reason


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
    started_at: datetime | None = None
    finished_at: datetime | None = None


@dataclass(frozen=True)
class AttemptSummary:
    """One entry of an Offline Read `attempts list` (newest first)."""

    attempt_id: str
    finished: bool = True
    attention_required: bool = False
    sealed: bool = False


@dataclass(frozen=True)
class StatusCommand:
    """One committed operator command in `recent_commands` (newest first)."""

    kind: str
    request_id: str
    acknowledgement: str
    created_at: datetime
    repository: str = ""
    arguments: dict[str, object] = field(default_factory=dict)


@dataclass(frozen=True)
class WorkerStatus:
    """Contract status snapshot for one Worker used by Drain rotation."""

    intake: str = "open"
    instance_state: str = "idle"
    has_attempt: bool = False
    pending_stop: str | None = None
    recent_commands: tuple[StatusCommand, ...] = ()
    has_retained_attempt: bool = False
    repository: str = ""
    """The Worker's Target Repository; empty when unknown, as for an
    Unstarted Worker read offline. Never sent as ``--expect-repo`` empty."""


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

    def start_queue_read(self, container_id: str) -> str:
        """Start an online Queue Count read and return its read id.

        The call never blocks waiting for the read to finish; the result
        is collected later with ``poll_queue_read``. Reads for different
        Workers run independently, so a slow read never delays another.
        A read still running past its budget fails with
        QueueUnavailableError when polled, never with a zero Queue Count.

        Raises QueueUnavailableError when no read can start right now and
        QueueUnsupportedError when the container has no `queue` capability.
        """
        ...

    def poll_queue_read(self, read_id: str) -> QueueReading | None:
        """Return a started online read's result, or None while it runs.

        Returns the QueueReading once the read has finished. Returns None
        when the read has not finished yet; the caller must not block.
        Raises QueueUnavailableError when the read failed or ran past its
        budget and QueueUnsupportedError when the Worker has no `queue`
        capability.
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

    def request_stop(
        self, container_id: str, request_id: str, expect_repo: str
    ) -> None:
        """Close one Worker's Intake with the contract `stop` (Drain start).

        Sends the operator contract `stop` with the given request id (an
        `orch-` id when sent by RUN, matching the contract pattern) and
        `--expect-repo`. Never stops the container itself; the current
        Attempt always finishes first.
        """
        ...

    def request_resume(
        self, container_id: str, request_id: str, expect_repo: str
    ) -> None:
        """Reopen one Worker's Intake with the contract `resume`.

        Sends the operator contract `resume` with the given request id and
        `--expect-repo`. RUN sends it only when RUN itself closed the Intake.
        """
        ...

    def read_status(self, container_id: str) -> WorkerStatus:
        """Return the contract status snapshot for one container.

        Reports Intake state, `instance.state`, whether an Attempt is active,
        the pending stop request and `recent_commands` (newest 20 first).
        """
        ...

    def read_command(self, container_id: str, request_id: str) -> StatusCommand:
        """Fetch one committed operator command by request id.

        Used to follow up an ambiguous mutation with the same id instead
        of resubmitting it.
        """
        ...

    def read_attempts_offline(
        self, container_id: str
    ) -> tuple[AttemptSummary, ...]:
        """Return an Offline Read of `attempts list` for one container.

        Networkless and never reaching the tracker; used for stopped
        Workers to find unfinished Attempts. Raises HostError when the
        Offline Read cannot be served.
        """
        ...

    def start_status_read(self, container_id: str) -> str:
        """Start a background status read and return its read id.

        The call never blocks waiting for the read to finish; the result
        is collected later with ``poll_status_read``. Reads for different
        Workers run independently, so a slow read never delays another.
        A read still running past its budget stays unknown, never healthy.
        """
        ...

    def poll_status_read(self, read_id: str) -> WorkerStatus | None:
        """Return a started status read's result, or None while it runs.

        Returns the WorkerStatus once the read has finished. Returns None
        when the read has not finished yet; the caller must not block.
        Raises HostError when the read failed or ran past its budget.
        """
        ...

    def start_offline_read(self, container_id: str) -> str:
        """Start a background Offline Read and return its read id.

        The call never blocks waiting for the read to finish; the result
        is collected later with ``poll_offline_read``. Reads for different
        Workers run independently, so a slow read never delays another.
        A read still running past its budget stays unknown, never healthy.
        """
        ...

    def poll_offline_read(
        self, read_id: str
    ) -> tuple[AttemptSummary, ...] | None:
        """Return a started Offline Read's result, or None while it runs.

        Returns the attempts tuple once the read has finished. Returns None
        when the read has not finished yet; the caller must not block.
        Raises HostError when the read failed or ran past its budget.
        """
        ...

    def start_command_read(self, container_id: str, request_id: str) -> str:
        """Start a background command read and return its read id.

        The call never blocks waiting for the read to finish; the result
        is collected later with ``poll_command_read``. Reads for different
        Workers run independently, so a slow read never delays another.
        A read still running past its budget stays unknown, never healthy.
        """
        ...

    def poll_command_read(self, read_id: str) -> StatusCommand | None:
        """Return a started command read's result, or None while it runs.

        Returns the StatusCommand once the read has finished. Returns None
        when the read has not finished yet; the caller must not block.
        Raises HostError when the read failed or ran past its budget.
        """
        ...
