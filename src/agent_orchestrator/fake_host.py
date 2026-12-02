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
            raise HostError("start-failed", f"Fake start failed: {container_id}.")
        if target is None:
            raise HostError("start-failed", f"Unknown container: {container_id}.")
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
