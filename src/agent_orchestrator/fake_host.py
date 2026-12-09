"""Fake Host: in-memory Workers that tests can change from outside."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone

from agent_orchestrator.host import (
    AttemptSummary,
    DiscoveredContainer,
    HostError,
    QueueItem,
    QueueReading,
    QueueUnavailableError,
    QueueUnsupportedError,
    StatusCommand,
    WorkerStatus,
)


@dataclass
class _ProbeRecord:
    """One started Probe that has not been polled to completion yet."""

    worker_name: str
    container_id: str


@dataclass
class _QueueReadRecord:
    """One started online read that has not been polled to completion yet."""

    worker_name: str
    container_id: str


@dataclass
class _GateReadRecord:
    """One started gate read that has not been polled to completion yet."""

    worker_name: str
    container_id: str


@dataclass
class _StatusReadRecord(_GateReadRecord):
    """One started status read, with the discovery count when it started."""

    discover_calls_at_start: int = 0


@dataclass
class _CommandReadRecord:
    """One started command read that has not been polled to completion."""

    worker_name: str
    container_id: str
    request_id: str


class FakeHost:
    """In-memory Host for tests and local runs. Records discovery calls."""

    def __init__(
        self,
        containers: Sequence[DiscoveredContainer] | None = None,
        queues: Mapping[str, Sequence[QueueItem]] | None = None,
        queue_complete: Mapping[str, bool] | None = None,
        unavailable: Sequence[str] | None = None,
        repositories: Mapping[str, str] | None = None,
    ) -> None:
        self._containers: list[DiscoveredContainer] = (
            list(containers) if containers is not None else []
        )
        self.discover_calls: int = 0
        self.read_queue_calls: int = 0
        self.read_queue_counts: dict[str, int] = {}
        self.start_calls: list[str] = []
        self.stop_calls: list[str] = []
        self.calls: list[tuple[str, str]] = []
        self.start_workers: list[str] = []
        self.stop_workers: list[str] = []
        self.fail_start: set[str] = set()
        self.fail_stop: set[str] = set()
        self.fail_start_exit_codes: dict[str, int] = {}
        self.fail_start_errors: dict[str, str] = {}
        self.incompatible_workers: set[str] = set()
        self.incompatible_exit_codes: dict[str, int] = {}
        self.incompatible_errors: dict[str, str] = {}
        self.negotiate_errors: dict[str, Exception] = {}
        self.crash_after_start: set[str] = set()
        self.crash_exit_codes: dict[str, int] = {}
        self.crash_errors: dict[str, str] = {}
        self._crash_pending: dict[str, int] = {}
        self._queues: dict[str, QueueReading] = {}
        if queues is not None:
            for worker_name, items in queues.items():
                complete = True
                if queue_complete is not None and worker_name in queue_complete:
                    complete = bool(queue_complete[worker_name])
                self._queues[worker_name] = QueueReading(
                    items=tuple(items), complete=complete
                )
        self._unavailable: set[str] = set(unavailable) if unavailable else set()
        self._unavailable_reasons: dict[str, str] = {}
        for worker_name in self._unavailable:
            self._unavailable_reasons[worker_name] = "unknown"
        self._repositories: dict[str, str] = (
            dict(repositories) if repositories is not None else {}
        )
        # Unstarted Workers by name, with the repository each records once
        # its engine first starts.
        self._unstarted: dict[str, str] = {}
        self._probe_seq: int = 0
        self._active_probes: dict[str, _ProbeRecord] = {}
        self.probe_start_counts: dict[str, int] = {}
        self.max_concurrent_probes: int = 0
        self.hold_probes: bool = False
        self._queue_read_seq: int = 0
        self._active_queue_reads: dict[str, _QueueReadRecord] = {}
        self.hold_queue_reads: bool = False
        self._hung_queues: set[str] = set()
        self._status_read_seq: int = 0
        self._active_status_reads: dict[str, _StatusReadRecord] = {}
        self.hold_status_reads: bool = False
        # A real background read takes wall time, so it is never done in the
        # cycle that starts it; set this to finish status reads only after
        # the next discovery (the next cycle).
        self.status_reads_finish_next_cycle: bool = False
        self._hung_status: set[str] = set()
        # Exceptions a finished status read raises, by Worker name.
        self.status_read_errors: dict[str, Exception] = {}
        self._offline_read_seq: int = 0
        self._active_offline_reads: dict[str, _GateReadRecord] = {}
        self.hold_offline_reads: bool = False
        self._hung_offline: set[str] = set()
        self._command_read_seq: int = 0
        self._active_command_reads: dict[str, _CommandReadRecord] = {}
        self.hold_command_reads: bool = False
        self._hung_command: set[str] = set()
        self.command_reads: list[tuple[str, str]] = []
        # Drain rotation state per Worker name.
        self._intakes: dict[str, str] = {}
        self._instance_states: dict[str, str] = {}
        self._attempts: dict[str, str | None] = {}
        self._recent: dict[str, list[StatusCommand]] = {}
        self._pending_stop: dict[str, str | None] = {}
        self._retained: dict[str, bool] = {}
        self._offline_attempts: dict[str, list[AttemptSummary]] = {}
        self.fail_offline_attempts: set[str] = set()
        self.attempt_reads: list[str] = []
        self._command_seq: int = 0
        # Contract + status call history.
        self.contract_stop_calls: list[tuple[str, str, str]] = []
        self.contract_resume_calls: list[tuple[str, str, str]] = []
        self.status_reads: list[str] = []
        self.call_order: list[tuple[str, ...]] = []
        self.fail_contract_stop: set[str] = set()
        self.fail_contract_resume: set[str] = set()
        self.ambiguous_stop: set[str] = set()
        self.ambiguous_resume: set[str] = set()
        # Serialized Docker tracking.
        self._docker_active: int = 0
        self.max_concurrent_docker: int = 0
        self.docker_ops: list[tuple[str, str]] = []
        for container in self._containers:
            self._ensure_drain_state(
                container.worker_name, container.docker_state
            )

    def _ensure_drain_state(
        self, worker_name: str, docker_state: str = "stopped"
    ) -> None:
        """Create default Intake/Attempt/recent state for a Worker."""
        if worker_name not in self._intakes:
            self._intakes[worker_name] = "open"
        if worker_name not in self._instance_states:
            if docker_state == "running":
                self._instance_states[worker_name] = "idle"
            else:
                self._instance_states[worker_name] = "stopped"
        if worker_name not in self._attempts:
            self._attempts[worker_name] = None
        if worker_name not in self._recent:
            self._recent[worker_name] = []
        if worker_name not in self._pending_stop:
            self._pending_stop[worker_name] = None
        if worker_name not in self._retained:
            self._retained[worker_name] = False
        if worker_name not in self._offline_attempts:
            self._offline_attempts[worker_name] = []

    def discover(self) -> list[DiscoveredContainer]:
        """Return the current containers and record the call."""
        self.discover_calls += 1
        if self._crash_pending:
            crashed: list[DiscoveredContainer] = []
            for container in self._containers:
                pending = self._crash_pending.get(container.container_id)
                if pending is None:
                    crashed.append(container)
                elif pending > 0:
                    self._crash_pending[container.container_id] = pending - 1
                    crashed.append(container)
                else:
                    del self._crash_pending[container.container_id]
                    crashed.append(
                        DiscoveredContainer(
                            container_id=container.container_id,
                            worker_name=container.worker_name,
                            engine=container.engine,
                            docker_state="stopped",
                            capabilities=container.capabilities,
                            exit_code=self.crash_exit_codes.get(
                                container.container_id, 1
                            ),
                            exit_error=self.crash_errors.get(
                                container.container_id,
                                f"Fake early exit: {container.container_id}.",
                            ),
                            started_at=container.started_at,
                            finished_at=container.finished_at,
                        )
                    )
            self._containers = crashed
        return list(self._containers)

    def add_container(self, container: DiscoveredContainer) -> None:
        """Make discovery find one more container."""
        self._containers.append(container)
        self._ensure_drain_state(container.worker_name, container.docker_state)

    def remove_container(self, container_id: str) -> None:
        """Make discovery stop finding the container with this id."""
        self._containers = [
            c for c in self._containers if c.container_id != container_id
        ]

    def set_queue_items(
        self,
        worker_name: str,
        items: Sequence[QueueItem | tuple[str, int]],
        complete: bool = True,
    ) -> None:
        """Set the queue items a Worker's next online read will return."""
        normalised: list[QueueItem] = []
        for item in items:
            if isinstance(item, QueueItem):
                normalised.append(item)
            else:
                repository, number = item
                normalised.append(
                    QueueItem(repository=repository, number=int(number))
                )
        self._queues[worker_name] = QueueReading(
            items=tuple(normalised), complete=complete
        )

    def set_queue_reading(self, worker_name: str, reading: QueueReading) -> None:
        """Set the exact QueueReading a Worker's next online read returns."""
        self._queues[worker_name] = reading

    def set_queue_unavailable(
        self, worker_name: str, unavailable: bool = True, reason: str = "unknown"
    ) -> None:
        """Make the next online and Probe reads for a Worker fail or succeed.

        ``reason`` is the QueueUnavailableError reason kept as is, shown with
        the unknown Queue Count (``unknown`` when this version does not know
        it). Host-side reasons are ``instance_running``, ``timeout`` and
        ``docker``; producer reasons come from ``details.reason`` such as
        ``tracker_unreachable``.
        """
        if unavailable:
            self._unavailable.add(worker_name)
            self._unavailable_reasons[worker_name] = reason
        else:
            self._unavailable.discard(worker_name)
            self._unavailable_reasons.pop(worker_name, None)

    def queue_unavailable_reason(self, worker_name: str) -> str:
        """Return the configured unavailable reason for one Worker."""
        return self._unavailable_reasons.get(worker_name, "unknown")

    def repository_for(self, worker_name: str) -> str:
        """Return the Worker's Target Repository, defaulting per Worker.

        An Unstarted Worker has none recorded yet: it answers empty.
        """
        if worker_name in self._unstarted:
            return ""
        configured = self._repositories.get(worker_name)
        if isinstance(configured, str) and configured:
            return configured
        return f"example-owner/{worker_name}"

    def set_repository(self, worker_name: str, repository: str) -> None:
        """Set the Target Repository one Worker's status reports."""
        self._repositories[worker_name] = repository

    def set_unstarted(self, worker_name: str, repository: str) -> None:
        """Make one Worker an Unstarted Worker (the contract's Unstarted Instance).

        Its status names no Target Repository until its first start, which
        records ``repository``; its Probe still returns its queue items.
        """
        self._unstarted[worker_name] = repository

    def set_capabilities(
        self, worker_name: str, capabilities: tuple[str, ...]
    ) -> None:
        """Replace the capabilities of every container of one Worker."""
        updated: list[DiscoveredContainer] = []
        for container in self._containers:
            if container.worker_name == worker_name:
                updated.append(
                    DiscoveredContainer(
                        container_id=container.container_id,
                        worker_name=container.worker_name,
                        engine=container.engine,
                        docker_state=container.docker_state,
                        capabilities=capabilities,
                        exit_code=container.exit_code,
                        exit_error=container.exit_error,
                        started_at=container.started_at,
                        finished_at=container.finished_at,
                    )
                )
            else:
                updated.append(container)
        self._containers = updated

    @property
    def active_probe_count(self) -> int:
        """Return how many Probes are currently running on the Fake Host."""
        return len(self._active_probes)

    def read_queue(self, container_id: str) -> QueueReading:
        """Read the Queue Count online for one container."""
        self.read_queue_calls += 1
        self.read_queue_counts[container_id] = (
            self.read_queue_counts.get(container_id, 0) + 1
        )
        target: DiscoveredContainer | None = None
        for container in self._containers:
            if container.container_id == container_id:
                target = container
                break
        if target is None:
            raise QueueUnavailableError(
                f"Unknown container: {container_id}.", reason="unknown"
            )
        if "queue" not in target.capabilities:
            raise QueueUnsupportedError(
                f"Worker {target.worker_name} has no queue capability."
            )
        if target.worker_name in self._unavailable:
            raise QueueUnavailableError(
                f"Queue read unavailable for Worker {target.worker_name}.",
                reason=self.queue_unavailable_reason(target.worker_name),
            )
        reading = self._queues.get(target.worker_name)
        if reading is None:
            return QueueReading(items=(), complete=True)
        return reading

    def set_queue_hung(self, worker_name: str, hung: bool = True) -> None:
        """Make online reads for one Worker hang until polled later."""
        if hung:
            self._hung_queues.add(worker_name)
        else:
            self._hung_queues.discard(worker_name)

    def start_queue_read(self, container_id: str) -> str:
        """Start a non-blocking online Queue Count read."""
        self.read_queue_calls += 1
        self.read_queue_counts[container_id] = (
            self.read_queue_counts.get(container_id, 0) + 1
        )
        target: DiscoveredContainer | None = None
        for container in self._containers:
            if container.container_id == container_id:
                target = container
                break
        if target is None:
            raise QueueUnavailableError(f"Unknown container: {container_id}.")
        if "queue" not in target.capabilities:
            raise QueueUnsupportedError(
                f"Worker {target.worker_name} has no queue capability."
            )
        self._queue_read_seq += 1
        read_id = f"qread-{self._queue_read_seq}"
        self._active_queue_reads[read_id] = _QueueReadRecord(
            worker_name=target.worker_name, container_id=container_id
        )
        return read_id

    def poll_queue_read(self, read_id: str) -> QueueReading | None:
        """Return a started online read's result, or None while it hangs."""
        record = self._active_queue_reads.get(read_id)
        if record is None:
            raise QueueUnavailableError(f"Unknown queue read: {read_id}.")
        if self.hold_queue_reads or record.worker_name in self._hung_queues:
            return None
        del self._active_queue_reads[read_id]
        target: DiscoveredContainer | None = None
        for container in self._containers:
            if container.container_id == record.container_id:
                target = container
                break
        if target is None:
            raise QueueUnavailableError(
                f"Unknown container: {record.container_id}."
            )
        if "queue" not in target.capabilities:
            raise QueueUnsupportedError(
                f"Worker {target.worker_name} has no queue capability."
            )
        if target.worker_name in self._unavailable:
            raise QueueUnavailableError(
                f"Queue read unavailable for Worker {target.worker_name}.",
                reason=self.queue_unavailable_reason(target.worker_name),
            )
        reading = self._queues.get(target.worker_name)
        if reading is None:
            return QueueReading(items=(), complete=True)
        return reading

    def set_status_hung(self, worker_name: str, hung: bool = True) -> None:
        """Make background status reads for one Worker hang until cleared."""
        if hung:
            self._hung_status.add(worker_name)
        else:
            self._hung_status.discard(worker_name)

    def set_offline_hung(self, worker_name: str, hung: bool = True) -> None:
        """Make background Offline Reads for one Worker hang until cleared."""
        if hung:
            self._hung_offline.add(worker_name)
        else:
            self._hung_offline.discard(worker_name)

    def set_command_hung(self, worker_name: str, hung: bool = True) -> None:
        """Make background command reads for one Worker hang until cleared."""
        if hung:
            self._hung_command.add(worker_name)
        else:
            self._hung_command.discard(worker_name)

    def start_status_read(self, container_id: str) -> str:
        """Start a non-blocking status read."""
        target: DiscoveredContainer | None = None
        for container in self._containers:
            if container.container_id == container_id:
                target = container
                break
        if target is None:
            raise HostError(
                "unavailable", f"Unknown container: {container_id}."
            )
        self.status_reads.append(container_id)
        self.calls.append(("status", container_id))
        self.call_order.append(("status", container_id))
        self._status_read_seq += 1
        read_id = f"sread-{self._status_read_seq}"
        self._active_status_reads[read_id] = _StatusReadRecord(
            worker_name=target.worker_name,
            container_id=container_id,
            discover_calls_at_start=self.discover_calls,
        )
        return read_id

    def poll_status_read(self, read_id: str) -> WorkerStatus | None:
        """Return a started status read's result, or None while it hangs."""
        record = self._active_status_reads.get(read_id)
        if record is None:
            raise HostError("unavailable", f"Unknown status read: {read_id}.")
        if self.hold_status_reads or record.worker_name in self._hung_status:
            return None
        if (
            self.status_reads_finish_next_cycle
            and self.discover_calls <= record.discover_calls_at_start
        ):
            return None
        del self._active_status_reads[read_id]
        target: DiscoveredContainer | None = None
        for container in self._containers:
            if container.container_id == record.container_id:
                target = container
                break
        if target is None:
            raise HostError(
                "unavailable", f"Unknown container: {record.container_id}."
            )
        worker_name = target.worker_name
        error = self.status_read_errors.get(worker_name)
        if error is not None:
            raise error
        self._ensure_drain_state(worker_name, target.docker_state)
        attempt = self._attempts.get(worker_name)
        return WorkerStatus(
            intake=self._intakes.get(worker_name, "open"),
            instance_state=self._instance_states.get(worker_name, "idle"),
            has_attempt=attempt is not None,
            pending_stop=self._pending_stop.get(worker_name),
            recent_commands=tuple(self._recent.get(worker_name, [])[:20]),
            has_retained_attempt=bool(self._retained.get(worker_name, False)),
            repository=self.repository_for(worker_name),
        )

    def start_offline_read(self, container_id: str) -> str:
        """Start a non-blocking Offline Read."""
        target: DiscoveredContainer | None = None
        for container in self._containers:
            if container.container_id == container_id:
                target = container
                break
        if target is None:
            raise HostError(
                "attempts-failed", f"Unknown container: {container_id}."
            )
        self.attempt_reads.append(container_id)
        self.calls.append(("attempts", container_id))
        self.call_order.append(("attempts", container_id))
        self._offline_read_seq += 1
        read_id = f"oread-{self._offline_read_seq}"
        self._active_offline_reads[read_id] = _GateReadRecord(
            worker_name=target.worker_name, container_id=container_id
        )
        return read_id

    def poll_offline_read(
        self, read_id: str
    ) -> tuple[AttemptSummary, ...] | None:
        """Return a started Offline Read's result, or None while it hangs."""
        record = self._active_offline_reads.get(read_id)
        if record is None:
            raise HostError("unavailable", f"Unknown offline read: {read_id}.")
        if self.hold_offline_reads or record.worker_name in self._hung_offline:
            return None
        del self._active_offline_reads[read_id]
        target: DiscoveredContainer | None = None
        for container in self._containers:
            if container.container_id == record.container_id:
                target = container
                break
        if target is None:
            raise HostError(
                "attempts-failed", f"Unknown container: {record.container_id}."
            )
        worker_name = target.worker_name
        self._ensure_drain_state(worker_name, target.docker_state)
        if record.container_id in self.fail_offline_attempts:
            raise HostError(
                "attempts-failed",
                f"Fake offline attempts failed: {record.container_id}.",
            )
        return tuple(self._offline_attempts.get(worker_name, ()))

    def set_start_failure(
        self, container_id: str, exit_code: int = 1, error: str | None = None
    ) -> None:
        """Make the next `start` of one container fail with error and code."""
        self.fail_start.add(container_id)
        self.fail_start_exit_codes[container_id] = exit_code
        self.fail_start_errors[container_id] = (
            error if error is not None else f"Fake start failed: {container_id}."
        )

    def clear_start_failure(self, container_id: str) -> None:
        """Let `start` of one container succeed again."""
        self.fail_start.discard(container_id)
        self.fail_start_exit_codes.pop(container_id, None)
        self.fail_start_errors.pop(container_id, None)

    def set_incompatible(
        self, worker_name: str, incompatible: bool = True,
        exit_code: int = 3, error: str | None = None,
    ) -> None:
        """Make contract negotiation of one Worker fail or succeed."""
        if incompatible:
            self.incompatible_workers.add(worker_name)
            self.incompatible_exit_codes[worker_name] = exit_code
            self.incompatible_errors[worker_name] = (
                error
                if error is not None
                else f"Fake negotiation failed: {worker_name}."
            )
        else:
            self.incompatible_workers.discard(worker_name)
            self.incompatible_exit_codes.pop(worker_name, None)
            self.incompatible_errors.pop(worker_name, None)

    def set_negotiate_error(
        self, worker_name: str, error: Exception | None,
    ) -> None:
        """Make `negotiate` of one Worker raise `error`, or succeed again."""
        if error is None:
            self.negotiate_errors.pop(worker_name, None)
        else:
            self.negotiate_errors[worker_name] = error

    def set_crash_after_start(
        self, container_id: str, crash: bool = True,
        exit_code: int = 1, error: str | None = None,
    ) -> None:
        """Make a container exit soon after the next `start`."""
        if crash:
            self.crash_after_start.add(container_id)
            self.crash_exit_codes[container_id] = exit_code
            self.crash_errors[container_id] = (
                error if error is not None else f"Fake early exit: {container_id}."
            )
        else:
            self.crash_after_start.discard(container_id)
            self.crash_exit_codes.pop(container_id, None)
            self.crash_errors.pop(container_id, None)

    def simulate_exit(
        self,
        container_id: str,
        exit_code: int = 1,
        error: str | None = None,
        started_at: datetime | None = None,
        finished_at: datetime | None = None,
    ) -> None:
        """Flip one running container to stopped with an exit code."""
        message = error if error is not None else f"Fake exit: {container_id}."
        updated_exit: list[DiscoveredContainer] = []
        for container in self._containers:
            if container.container_id == container_id:
                updated_exit.append(
                    DiscoveredContainer(
                        container_id=container.container_id,
                        worker_name=container.worker_name,
                        engine=container.engine,
                        docker_state="stopped",
                        capabilities=container.capabilities,
                        exit_code=exit_code,
                        exit_error=message,
                        started_at=started_at
                        if started_at is not None
                        else container.started_at,
                        finished_at=finished_at
                        if finished_at is not None
                        else container.finished_at,
                    )
                )
            else:
                updated_exit.append(container)
        self._containers = updated_exit

    def _docker_enter(self, kind: str, container_id: str) -> None:
        """Record Docker op entry and track serialization."""
        self._docker_active += 1
        if self._docker_active > self.max_concurrent_docker:
            self.max_concurrent_docker = self._docker_active
        self.docker_ops.append((kind, container_id))

    def _docker_exit(self) -> None:
        """Record Docker op exit."""
        self._docker_active -= 1

    def start(self, container_id: str) -> None:
        """Start one stopped container; records the call for safety checks."""
        target: DiscoveredContainer | None = None
        for container in self._containers:
            if container.container_id == container_id:
                target = container
                break
        worker_name = target.worker_name if target is not None else ""
        self.start_calls.append(container_id)
        self.calls.append(("start", container_id))
        self.call_order.append(("docker-start", container_id))
        self.start_workers.append(worker_name)
        self._docker_enter("start", container_id)
        try:
            if container_id in self.fail_start:
                raise HostError(
                    "start-failed",
                    self.fail_start_errors.get(
                        container_id, f"Fake start failed: {container_id}."
                    ),
                    exit_code=self.fail_start_exit_codes.get(container_id, 1),
                )
            if target is None:
                raise HostError(
                    "start-failed", f"Unknown container: {container_id}.", exit_code=1
                )
            updated: list[DiscoveredContainer] = []
            for container in self._containers:
                if container.container_id == container_id:
                    updated.append(
                        DiscoveredContainer(
                            container_id=container.container_id,
                            worker_name=container.worker_name,
                            engine=container.engine,
                            docker_state="running",
                            capabilities=container.capabilities,
                            started_at=container.started_at,
                        )
                    )
                else:
                    updated.append(container)
            self._containers = updated
            if container_id in self.crash_after_start:
                self._crash_pending[container_id] = 1
            if worker_name in self._unstarted:
                # The engine records its Target Repository on its first start.
                self._repositories[worker_name] = self._unstarted.pop(worker_name)
            if worker_name:
                self._ensure_drain_state(worker_name, "running")
                # A started Worker keeps its Intake; a closed Intake stays
                # paused until RUN resumes it, otherwise it goes idle.
                if self._intakes.get(worker_name) == "closed":
                    self._instance_states[worker_name] = "paused"
                else:
                    self._instance_states[worker_name] = "idle"
        finally:
            self._docker_exit()

    def negotiate(self, container_id: str) -> None:
        """Check contract negotiation; fail for `incompatible` Workers."""
        target: DiscoveredContainer | None = None
        for container in self._containers:
            if container.container_id == container_id:
                target = container
                break
        if target is None:
            raise HostError(
                "incompatible", f"Unknown container: {container_id}.", exit_code=3
            )
        if target.worker_name in self.incompatible_workers:
            raise HostError(
                "incompatible",
                self.incompatible_errors.get(
                    target.worker_name,
                    f"Fake negotiation failed: {target.worker_name}.",
                ),
                exit_code=self.incompatible_exit_codes.get(target.worker_name, 3),
            )
        error = self.negotiate_errors.get(target.worker_name)
        if error is not None:
            raise error

    def stop(self, container_id: str) -> None:
        """Stop one running container; records the call for safety checks."""
        target: DiscoveredContainer | None = None
        for container in self._containers:
            if container.container_id == container_id:
                target = container
                break
        worker_name = target.worker_name if target is not None else ""
        self.stop_calls.append(container_id)
        self.calls.append(("stop", container_id))
        self.call_order.append(("docker-stop", container_id))
        self.stop_workers.append(worker_name)
        self._docker_enter("stop", container_id)
        try:
            if container_id in self.fail_stop:
                raise HostError(
                    "stop-failed", f"Fake stop failed: {container_id}."
                )
            if target is None:
                raise HostError(
                    "stop-failed", f"Unknown container: {container_id}."
                )
            updated_stop: list[DiscoveredContainer] = []
            for container in self._containers:
                if container.container_id == container_id:
                    updated_stop.append(
                        DiscoveredContainer(
                            container_id=container.container_id,
                            worker_name=container.worker_name,
                            engine=container.engine,
                            docker_state="stopped",
                            capabilities=container.capabilities,
                            started_at=container.started_at,
                            finished_at=container.finished_at,
                        )
                    )
                else:
                    updated_stop.append(container)
            self._containers = updated_stop
            self._crash_pending.pop(container_id, None)
            if worker_name:
                self._ensure_drain_state(worker_name, "stopped")
                self._instance_states[worker_name] = "stopped"
        finally:
            self._docker_exit()

    # Drain rotation: Intake, Attempt and recent_commands.

    def _now(self) -> datetime:
        """Return the current time for `created_at` stamps."""
        return datetime.now(timezone.utc)

    def _record_command(
        self,
        worker_name: str,
        kind: str,
        request_id: str,
        acknowledgement: str,
        expect_repo: str = "",
    ) -> StatusCommand:
        """Append one command to a Worker's `recent_commands` (newest 20)."""
        self._command_seq += 1
        command = StatusCommand(
            kind=kind,
            request_id=request_id,
            acknowledgement=acknowledgement,
            created_at=self._now(),
            repository=expect_repo,
            arguments={},
        )
        history = self._recent.setdefault(worker_name, [])
        history.insert(0, command)
        del history[20:]
        return command

    def _update_recorded(
        self,
        worker_name: str,
        request_id: str,
        acknowledgement: str,
    ) -> None:
        """Update the acknowledgement of a recorded command."""
        history = self._recent.get(worker_name, [])
        for index, command in enumerate(history):
            if command.request_id == request_id:
                history[index] = StatusCommand(
                    kind=command.kind,
                    request_id=command.request_id,
                    acknowledgement=acknowledgement,
                    created_at=command.created_at,
                    repository=command.repository,
                    arguments=dict(command.arguments),
                )
                break

    def request_stop(
        self, container_id: str, request_id: str, expect_repo: str
    ) -> None:
        """Close Intake with contract `stop`; drain until paused with no Attempt."""
        target: DiscoveredContainer | None = None
        for container in self._containers:
            if container.container_id == container_id:
                target = container
                break
        worker_name = target.worker_name if target is not None else ""
        self.contract_stop_calls.append((container_id, request_id, expect_repo))
        self.calls.append(("contract-stop", container_id))
        self.call_order.append(("stop", container_id, request_id, expect_repo))
        if container_id in self.fail_contract_stop:
            raise HostError(
                "stop-failed", f"Fake contract stop failed: {container_id}."
            )
        if target is None:
            raise HostError(
                "stop-failed", f"Unknown container: {container_id}."
            )
        if not expect_repo:
            raise HostError("stop-failed", "Missing --expect-repo.")
        if expect_repo.casefold() != self.repository_for(worker_name).casefold():
            raise HostError(
                "rejected",
                f"Fake repository_mismatch: {container_id}.",
            )
        self._ensure_drain_state(worker_name, target.docker_state)
        for existing in self._recent.get(worker_name, []):
            if existing.request_id == request_id:
                return
        if self._attempts.get(worker_name) is None:
            self._record_command(
                worker_name, "stop", request_id, "completed", expect_repo
            )
            self._intakes[worker_name] = "closed"
            self._instance_states[worker_name] = "paused"
            self._pending_stop[worker_name] = None
        else:
            self._record_command(
                worker_name, "stop", request_id, "accepted", expect_repo
            )
            self._intakes[worker_name] = "closed"
            self._instance_states[worker_name] = "draining"
            self._pending_stop[worker_name] = request_id
        if container_id in self.ambiguous_stop:
            raise HostError(
                "stop-ambiguous", f"Fake contract stop ambiguous: {container_id}."
            )

    def request_resume(
        self, container_id: str, request_id: str, expect_repo: str
    ) -> None:
        """Reopen Intake with contract `resume`."""
        target: DiscoveredContainer | None = None
        for container in self._containers:
            if container.container_id == container_id:
                target = container
                break
        worker_name = target.worker_name if target is not None else ""
        self.contract_resume_calls.append((container_id, request_id, expect_repo))
        self.calls.append(("contract-resume", container_id))
        self.call_order.append(("resume", container_id, request_id, expect_repo))
        if container_id in self.fail_contract_resume:
            raise HostError(
                "resume-failed", f"Fake contract resume failed: {container_id}."
            )
        if target is None:
            raise HostError(
                "resume-failed", f"Unknown container: {container_id}."
            )
        if not expect_repo:
            raise HostError("resume-failed", "Missing --expect-repo.")
        if expect_repo.casefold() != self.repository_for(worker_name).casefold():
            raise HostError(
                "rejected",
                f"Fake repository_mismatch: {container_id}.",
            )
        self._ensure_drain_state(worker_name, target.docker_state)
        for existing in self._recent.get(worker_name, []):
            if existing.request_id == request_id:
                return
        # Engine-specific answer on an already open Intake: simple-coding-agent
        # answers `rejected` (nothing stored), coding-agent answers `completed`.
        # Both count as success for RUN; the core treats `rejected` with an
        # open Intake as success.
        if self._intakes.get(worker_name) == "open":
            engine = target.engine or ""
            if "simple" in engine.lower():
                raise HostError(
                    "rejected",
                    f"Fake resume rejected (already open): {container_id}.",
                )
            self._record_command(
                worker_name, "resume", request_id, "completed", expect_repo
            )
            self._intakes[worker_name] = "open"
            self._pending_stop[worker_name] = None
            if target.docker_state == "running":
                self._instance_states[worker_name] = "idle"
            else:
                self._instance_states[worker_name] = "stopped"
            return
        self._record_command(
            worker_name, "resume", request_id, "completed", expect_repo
        )
        self._intakes[worker_name] = "open"
        self._pending_stop[worker_name] = None
        if target.docker_state == "running":
            self._instance_states[worker_name] = "idle"
        else:
            self._instance_states[worker_name] = "stopped"
        if container_id in self.ambiguous_resume:
            raise HostError(
                "resume-ambiguous",
                f"Fake contract resume ambiguous: {container_id}.",
            )

    def read_status(self, container_id: str) -> WorkerStatus:
        """Return Intake, instance state, Attempt and newest-20 commands."""
        target: DiscoveredContainer | None = None
        for container in self._containers:
            if container.container_id == container_id:
                target = container
                break
        if target is None:
            raise QueueUnavailableError(f"Unknown container: {container_id}.")
        worker_name = target.worker_name
        error = self.status_read_errors.get(worker_name)
        if error is not None:
            raise error
        self._ensure_drain_state(worker_name, target.docker_state)
        self.status_reads.append(container_id)
        self.calls.append(("status", container_id))
        self.call_order.append(("status", container_id))
        attempt = self._attempts.get(worker_name)
        return WorkerStatus(
            intake=self._intakes.get(worker_name, "open"),
            instance_state=self._instance_states.get(worker_name, "idle"),
            has_attempt=attempt is not None,
            pending_stop=self._pending_stop.get(worker_name),
            recent_commands=tuple(self._recent.get(worker_name, [])[:20]),
            has_retained_attempt=bool(self._retained.get(worker_name, False)),
            repository=self.repository_for(worker_name),
        )

    def read_command(self, container_id: str, request_id: str) -> StatusCommand:
        """Fetch one recorded command by request id."""
        target: DiscoveredContainer | None = None
        for container in self._containers:
            if container.container_id == container_id:
                target = container
                break
        if target is None:
            raise HostError(
                "rejected", f"Unknown container: {container_id}."
            )
        self._ensure_drain_state(target.worker_name, target.docker_state)
        for command in self._recent.get(target.worker_name, []):
            if command.request_id == request_id:
                return command
        raise HostError("rejected", f"Unknown command: {request_id}.")

    def start_command_read(self, container_id: str, request_id: str) -> str:
        """Start a non-blocking command read."""
        target: DiscoveredContainer | None = None
        for container in self._containers:
            if container.container_id == container_id:
                target = container
                break
        if target is None:
            raise HostError(
                "unavailable", f"Unknown container: {container_id}."
            )
        self.command_reads.append((container_id, request_id))
        self.calls.append(("command", container_id))
        self.call_order.append(("command", container_id))
        self._command_read_seq += 1
        read_id = f"cread-{self._command_read_seq}"
        self._active_command_reads[read_id] = _CommandReadRecord(
            worker_name=target.worker_name,
            container_id=container_id,
            request_id=request_id,
        )
        return read_id

    def poll_command_read(self, read_id: str) -> StatusCommand | None:
        """Return a started command read's result, or None while it hangs."""
        record = self._active_command_reads.get(read_id)
        if record is None:
            raise HostError("unavailable", f"Unknown command read: {read_id}.")
        if self.hold_command_reads or record.worker_name in self._hung_command:
            return None
        del self._active_command_reads[read_id]
        target: DiscoveredContainer | None = None
        for container in self._containers:
            if container.container_id == record.container_id:
                target = container
                break
        if target is None:
            raise HostError(
                "unavailable", f"Unknown container: {record.container_id}."
            )
        worker_name = target.worker_name
        self._ensure_drain_state(worker_name, target.docker_state)
        for command in self._recent.get(worker_name, []):
            if command.request_id == record.request_id:
                return command
        raise HostError("rejected", f"Unknown command: {record.request_id}.")

    # Test helpers for Intake, Attempt and recent_commands.

    def get_intake(self, worker_name: str) -> str:
        """Return the Intake state (`open` or `closed`) for a Worker."""
        self._ensure_drain_state(worker_name)
        return self._intakes[worker_name]

    @property
    def intakes(self) -> dict[str, str]:
        """Return the Intake state by Worker name."""
        return dict(self._intakes)

    def set_intake(self, worker_name: str, state: str) -> None:
        """Set Intake state directly, simulating an external change."""
        self._ensure_drain_state(worker_name)
        self._intakes[worker_name] = state

    def get_instance_state(self, worker_name: str) -> str:
        """Return the `instance.state` for a Worker."""
        self._ensure_drain_state(worker_name)
        return self._instance_states[worker_name]

    def set_instance_state(self, worker_name: str, state: str) -> None:
        """Set `instance.state` directly, simulating the engine."""
        self._ensure_drain_state(worker_name)
        self._instance_states[worker_name] = state

    def get_pending_stop(self, worker_name: str) -> str | None:
        """Return the pending stop request id, if a Drain is waiting."""
        self._ensure_drain_state(worker_name)
        return self._pending_stop.get(worker_name)

    @property
    def pending_stops(self) -> dict[str, str | None]:
        """Return the pending stop request id by Worker name."""
        return dict(self._pending_stop)

    def get_attempt(self, worker_name: str) -> str | None:
        """Return the active Attempt id, or None when idle."""
        self._ensure_drain_state(worker_name)
        return self._attempts.get(worker_name)

    @property
    def attempts(self) -> dict[str, str | None]:
        """Return the active Attempt id by Worker name."""
        return dict(self._attempts)

    def start_attempt(self, worker_name: str, attempt_id: str = "att-1") -> None:
        """Simulate a Worker picking up an Attempt."""
        self._ensure_drain_state(worker_name)
        self._attempts[worker_name] = attempt_id
        if self._instance_states.get(worker_name) in (None, "idle", "stopped"):
            for container in self._containers:
                if container.worker_name == worker_name:
                    if container.docker_state == "running":
                        self._instance_states[worker_name] = "active"
                    break

    def set_attempt(self, worker_name: str, attempt_id: str | None) -> None:
        """Set the active Attempt directly."""
        self._ensure_drain_state(worker_name)
        self._attempts[worker_name] = attempt_id

    def complete_attempt(self, worker_name: str) -> None:
        """Simulate a Worker's active Attempt finishing.

        When a contract `stop` is pending, completing the Attempt finishes
        the Drain: the stop is acknowledged `completed` and the instance
        reaches `paused` with no current Attempt.
        """
        self._ensure_drain_state(worker_name)
        self._attempts[worker_name] = None
        pending = self._pending_stop.get(worker_name)
        if pending is not None:
            self._update_recorded(worker_name, pending, "completed")
            self._pending_stop[worker_name] = None
            self._instance_states[worker_name] = "paused"

    def complete_drain(self, worker_name: str) -> None:
        """Finish a pending Drain immediately, for tests without Attempts."""
        self.complete_attempt(worker_name)
        self._ensure_drain_state(worker_name)
        history = self._recent.get(worker_name, [])
        for command in history:
            if command.kind == "stop":
                self._update_recorded(
                    worker_name, command.request_id, "completed"
                )
                break
        self._intakes[worker_name] = "closed"
        self._pending_stop[worker_name] = None
        self._instance_states[worker_name] = "paused"

    def recent_commands(self, worker_name: str) -> tuple[StatusCommand, ...]:
        """Return `recent_commands` newest first (at most 20)."""
        self._ensure_drain_state(worker_name)
        return tuple(self._recent.get(worker_name, [])[:20])

    def external_stop_command(
        self, worker_name: str, request_id: str = "ext-1"
    ) -> None:
        """Record an externally sent `stop` (no `orch-` prefix)."""
        self._ensure_drain_state(worker_name)
        self._record_command(worker_name, "stop", request_id, "completed", "ext/repo")
        self._intakes[worker_name] = "closed"

    def external_resume_command(
        self, worker_name: str, request_id: str = "ext-2"
    ) -> None:
        """Record an externally sent `resume` (no `orch-` prefix)."""
        self._ensure_drain_state(worker_name)
        self._record_command(
            worker_name, "resume", request_id, "completed", "ext/repo"
        )
        self._intakes[worker_name] = "open"

    def read_attempts_offline(
        self, container_id: str
    ) -> tuple[AttemptSummary, ...]:
        """Return an Offline Read of `attempts list` for one container."""
        target: DiscoveredContainer | None = None
        for container in self._containers:
            if container.container_id == container_id:
                target = container
                break
        if target is None:
            raise HostError(
                "attempts-failed", f"Unknown container: {container_id}."
            )
        worker_name = target.worker_name
        self._ensure_drain_state(worker_name, target.docker_state)
        self.attempt_reads.append(container_id)
        self.calls.append(("attempts", container_id))
        self.call_order.append(("attempts", container_id))
        if container_id in self.fail_offline_attempts:
            raise HostError(
                "attempts-failed",
                f"Fake offline attempts failed: {container_id}.",
            )
        return tuple(self._offline_attempts.get(worker_name, ()))

    def read_attempts(
        self, container_id: str
    ) -> tuple[AttemptSummary, ...]:
        """Alias for the Offline Read of `attempts list`."""
        return self.read_attempts_offline(container_id)

    def list_attempts(
        self, container_id: str
    ) -> tuple[AttemptSummary, ...]:
        """Alias for the Offline Read of `attempts list`."""
        return self.read_attempts_offline(container_id)

    def set_attempts_list(
        self,
        worker_name: str,
        attempts: Sequence[AttemptSummary | tuple[str, bool] | dict[str, object]],
    ) -> None:
        """Set the Offline Read `attempts list` for a Worker (newest first)."""
        self._ensure_drain_state(worker_name)
        normalised: list[AttemptSummary] = []
        for item in attempts:
            if isinstance(item, AttemptSummary):
                normalised.append(item)
            elif isinstance(item, tuple):
                attempt_id, finished = item
                normalised.append(
                    AttemptSummary(
                        attempt_id=str(attempt_id), finished=bool(finished)
                    )
                )
            elif isinstance(item, dict):
                attempt_id_raw = item.get("attempt_id", "att-1")
                finished_raw = item.get("finished", True)
                attention_raw = item.get("attention_required", False)
                sealed_raw = item.get("sealed", False)
                normalised.append(
                    AttemptSummary(
                        attempt_id=str(attempt_id_raw),
                        finished=bool(finished_raw),
                        attention_required=bool(attention_raw),
                        sealed=bool(sealed_raw),
                    )
                )
            else:
                raise ValueError(f"Unsupported attempt entry: {item!r}.")
        self._offline_attempts[worker_name] = normalised

    def set_offline_attempts(
        self,
        worker_name: str,
        attempts: Sequence[AttemptSummary | tuple[str, bool] | dict[str, object]],
    ) -> None:
        """Alias for setting the Offline Read `attempts list`."""
        self.set_attempts_list(worker_name, attempts)

    def set_attempts(
        self,
        worker_name: str,
        attempts: Sequence[AttemptSummary | tuple[str, bool] | dict[str, object]],
    ) -> None:
        """Alias for setting the Offline Read `attempts list`."""
        self.set_attempts_list(worker_name, attempts)

    def add_attempt(
        self,
        worker_name: str,
        attempt_id: str = "att-1",
        finished: bool = False,
        attention_required: bool = False,
        sealed: bool = False,
    ) -> None:
        """Append one entry to the Offline Read `attempts list`."""
        self._ensure_drain_state(worker_name)
        current = list(self._offline_attempts.get(worker_name, []))
        current.insert(
            0,
            AttemptSummary(
                attempt_id=attempt_id,
                finished=finished,
                attention_required=attention_required,
                sealed=sealed,
            ),
        )
        self._offline_attempts[worker_name] = current

    def set_unfinished_attempt(
        self, worker_name: str, attempt_id: str = "att-1"
    ) -> None:
        """Record a stopped Worker with an unfinished Attempt (Offline Read)."""
        self.set_attempts_list(
            worker_name,
            [AttemptSummary(attempt_id=attempt_id, finished=False)],
        )

    def set_retained_attempt(
        self, worker_name: str, attempt_id: str = "att-1", retained: bool = True
    ) -> None:
        """Mark a Worker as holding a Retained Attempt."""
        self._ensure_drain_state(worker_name)
        self._retained[worker_name] = bool(retained)
        if retained:
            current = list(self._offline_attempts.get(worker_name, []))
            if not any(
                entry.attempt_id == attempt_id for entry in current
            ):
                current.insert(
                    0,
                    AttemptSummary(
                        attempt_id=attempt_id,
                        finished=False,
                        attention_required=True,
                        sealed=False,
                    ),
                )
                self._offline_attempts[worker_name] = current

    def clear_retained_attempt(self, worker_name: str) -> None:
        """Clear a Worker's Retained Attempt flag."""
        self._ensure_drain_state(worker_name)
        self._retained[worker_name] = False

    def get_retained_attempt(self, worker_name: str) -> bool:
        """Return whether a Worker holds a Retained Attempt."""
        self._ensure_drain_state(worker_name)
        return bool(self._retained.get(worker_name, False))

    def start_probe(self, container_id: str) -> str:
        """Start a Probe for one stopped container; never blocks."""
        target: DiscoveredContainer | None = None
        for container in self._containers:
            if container.container_id == container_id:
                target = container
                break
        if target is None:
            raise QueueUnavailableError(
                f"Unknown container: {container_id}.", reason="unknown"
            )
        if "queue" not in target.capabilities:
            raise QueueUnsupportedError(
                f"Worker {target.worker_name} has no queue capability."
            )
        self._probe_seq += 1
        probe_id = f"probe-{self._probe_seq}"
        self._active_probes[probe_id] = _ProbeRecord(
            worker_name=target.worker_name, container_id=container_id
        )
        self.probe_start_counts[container_id] = (
            self.probe_start_counts.get(container_id, 0) + 1
        )
        if len(self._active_probes) > self.max_concurrent_probes:
            self.max_concurrent_probes = len(self._active_probes)
        return probe_id

    def poll_probe(self, probe_id: str) -> QueueReading | None:
        """Return a Probe's result, or None while the Probe still runs."""
        record = self._active_probes.get(probe_id)
        if record is None:
            raise QueueUnavailableError(
                f"Unknown probe: {probe_id}.", reason="unknown"
            )
        if self.hold_probes:
            return None
        del self._active_probes[probe_id]
        target: DiscoveredContainer | None = None
        for container in self._containers:
            if container.container_id == record.container_id:
                target = container
                break
        if target is None:
            raise QueueUnavailableError(
                f"Unknown container: {record.container_id}.", reason="unknown"
            )
        if "queue" not in target.capabilities:
            raise QueueUnsupportedError(
                f"Worker {target.worker_name} has no queue capability."
            )
        if target.worker_name in self._unavailable:
            raise QueueUnavailableError(
                f"Probe failed for Worker {target.worker_name}.",
                reason=self.queue_unavailable_reason(target.worker_name),
            )
        reading = self._queues.get(target.worker_name)
        if reading is None:
            return QueueReading(items=(), complete=True)
        return reading
