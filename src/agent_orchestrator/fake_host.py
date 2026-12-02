"""Fake Host: in-memory Workers that tests can change from outside."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from agent_orchestrator.host import (
    DiscoveredContainer,
    HostError,
    QueueItem,
    QueueReading,
    QueueUnavailableError,
    QueueUnsupportedError,
)


@dataclass
class _ProbeRecord:
    """One started Probe that has not been polled to completion yet."""

    worker_name: str
    container_id: str


class FakeHost:
    """In-memory Host for tests and local runs. Records discovery calls."""

    def __init__(
        self,
        containers: Sequence[DiscoveredContainer] | None = None,
        queues: Mapping[str, Sequence[QueueItem]] | None = None,
        queue_complete: Mapping[str, bool] | None = None,
        unavailable: Sequence[str] | None = None,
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
        self._probe_seq: int = 0
        self._active_probes: dict[str, _ProbeRecord] = {}
        self.probe_start_counts: dict[str, int] = {}
        self.max_concurrent_probes: int = 0
        self.hold_probes: bool = False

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
                        )
                    )
            self._containers = crashed
        return list(self._containers)

    def add_container(self, container: DiscoveredContainer) -> None:
        """Make discovery find one more container."""
        self._containers.append(container)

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
        self, worker_name: str, unavailable: bool = True
    ) -> None:
        """Make the next online and Probe reads for a Worker fail or succeed."""
        if unavailable:
            self._unavailable.add(worker_name)
        else:
            self._unavailable.discard(worker_name)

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
            raise QueueUnavailableError(f"Unknown container: {container_id}.")
        if "queue" not in target.capabilities:
            raise QueueUnsupportedError(
                f"Worker {target.worker_name} has no queue capability."
            )
        if target.worker_name in self._unavailable:
            raise QueueUnavailableError(
                f"Queue read unavailable for Worker {target.worker_name}."
            )
        reading = self._queues.get(target.worker_name)
        if reading is None:
            return QueueReading(items=(), complete=True)
        return reading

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
        self, container_id: str, exit_code: int = 1, error: str | None = None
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
                    )
                )
            else:
                updated_exit.append(container)
        self._containers = updated_exit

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
        self.start_workers.append(worker_name)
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
                    )
                )
            else:
                updated.append(container)
        self._containers = updated
        if container_id in self.crash_after_start:
            self._crash_pending[container_id] = 1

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
        self.stop_workers.append(worker_name)
        if container_id in self.fail_stop:
            raise HostError("stop-failed", f"Fake stop failed: {container_id}.")
        if target is None:
            raise HostError("stop-failed", f"Unknown container: {container_id}.")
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
                    )
                )
            else:
                updated_stop.append(container)
        self._containers = updated_stop
        self._crash_pending.pop(container_id, None)

    def start_probe(self, container_id: str) -> str:
        """Start a Probe for one stopped container; never blocks."""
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
            raise QueueUnavailableError(f"Unknown probe: {probe_id}.")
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
                f"Unknown container: {record.container_id}."
            )
        if "queue" not in target.capabilities:
            raise QueueUnsupportedError(
                f"Worker {target.worker_name} has no queue capability."
            )
        if target.worker_name in self._unavailable:
            raise QueueUnavailableError(
                f"Probe failed for Worker {target.worker_name}."
            )
        reading = self._queues.get(target.worker_name)
        if reading is None:
            return QueueReading(items=(), complete=True)
        return reading
