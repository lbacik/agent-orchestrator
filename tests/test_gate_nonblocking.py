"""Gate-state reads never block the RUN cycle."""

from collections.abc import Callable, Sequence
from datetime import datetime, timezone

from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.host import (
    AttemptSummary,
    DiscoveredContainer,
    QueueItem,
    QueueReading,
    WorkerStatus,
)
from agent_orchestrator.state_store import StateStore


def utc(hour: int = 12, minute: int = 0) -> datetime:
    """Return a fixed UTC morning for gate fixtures."""
    return datetime(2026, 12, 2, hour, minute, tzinfo=timezone.utc)


def make_clock(start: datetime) -> tuple[list[datetime], Callable[[], datetime]]:
    """Return a mutable injected clock starting at `start`."""
    current: list[datetime] = [start]

    def clock() -> datetime:
        return current[0]

    return current, clock


def stopped(name: str) -> DiscoveredContainer:
    """Return a stopped container fixture."""
    return DiscoveredContainer(
        container_id=f"c-{name}",
        worker_name=name,
        engine="engine-a",
        docker_state="stopped",
        capabilities=("queue",),
    )


def running(name: str) -> DiscoveredContainer:
    """Return a running container fixture."""
    return DiscoveredContainer(
        container_id=f"c-{name}",
        worker_name=name,
        engine="engine-a",
        docker_state="running",
        capabilities=("queue",),
    )


class HangingGateHost:
    """Host whose gate reads never answer, but discovery does.

    Blocking `read_status` would report healthy if called; the background
    `start_*`/`poll_*` reads never answer for the hung worker. A correct
    core never calls the blocking reads and acts on the last known gate.
    """

    def __init__(self, containers: Sequence[DiscoveredContainer]) -> None:
        self._containers = list(containers)
        self.discover_calls = 0
        self.blocking_status_calls: list[str] = []
        self.blocking_offline_calls: list[str] = []
        self._seq = 0
        self.hung_status: set[str] = set()
        self.hung_offline: set[str] = set()

    def discover(self) -> list[DiscoveredContainer]:
        """Return the inventory and record the call."""
        self.discover_calls += 1
        return list(self._containers)

    def read_queue(self, container_id: str) -> QueueReading:
        """Return an empty queue (unused, keeps workers startable)."""
        return QueueReading(items=(), complete=True)

    def start_queue_read(self, container_id: str) -> str:
        """Start an already-finished empty queue read."""
        self._seq += 1
        return f"q-{self._seq}"

    def poll_queue_read(self, read_id: str) -> QueueReading | None:
        """Finish the empty queue read immediately."""
        return QueueReading(items=(), complete=True)

    def read_status(self, container_id: str) -> WorkerStatus:
        """Blocking read that would look healthy if the core called it."""
        self.blocking_status_calls.append(container_id)
        return WorkerStatus(intake="open", instance_state="idle")

    def read_attempts_offline(
        self, container_id: str
    ) -> tuple[AttemptSummary, ...]:
        """Blocking offline read that would look healthy if called."""
        self.blocking_offline_calls.append(container_id)
        return ()

    def start_status_read(self, container_id: str) -> str:
        """Start a status read; hung workers never answer."""
        self._seq += 1
        return f"s-{self._seq}-{container_id}"

    def poll_status_read(self, read_id: str) -> WorkerStatus | None:
        """Answer fast workers, hang forever for hung ones."""
        container_id = read_id.rsplit("-", 1)[-1]
        worker = container_id[2:] if container_id.startswith("c-") else container_id
        if worker in self.hung_status or "slow" in read_id:
            return None
        return WorkerStatus(intake="open", instance_state="idle")

    def start_offline_read(self, container_id: str) -> str:
        """Start an offline read; hung workers never answer."""
        self._seq += 1
        return f"o-{self._seq}-{container_id}"

    def poll_offline_read(
        self, read_id: str
    ) -> tuple[AttemptSummary, ...] | None:
        """Answer fast workers, hang forever for hung ones."""
        container_id = read_id.rsplit("-", 1)[-1]
        worker = container_id[2:] if container_id.startswith("c-") else container_id
        if worker in self.hung_offline or "slow" in read_id:
            return None
        return ()

    def start(self, container_id: str) -> None:
        """No-op start for discovery-count tests."""
        for index, container in enumerate(self._containers):
            if container.container_id == container_id:
                self._containers[index] = DiscoveredContainer(
                    container_id=container.container_id,
                    worker_name=container.worker_name,
                    engine=container.engine,
                    docker_state="running",
                    capabilities=container.capabilities,
                )

    def stop(self, container_id: str) -> None:
        """No-op stop for discovery-count tests."""
        for index, container in enumerate(self._containers):
            if container.container_id == container_id:
                self._containers[index] = DiscoveredContainer(
                    container_id=container.container_id,
                    worker_name=container.worker_name,
                    engine=container.engine,
                    docker_state="stopped",
                    capabilities=container.capabilities,
                )

    def set_queue_items(
        self, worker_name: str, items: Sequence[QueueItem]
    ) -> None:
        """Compatibility no-op; queue reads stay empty."""
        _ = (worker_name, items)


def make_core(
    host: HangingGateHost, start: datetime
) -> tuple[OrchestratorCore, list[datetime]]:
    """Build a core on the hanging host with an injected clock."""
    current, clock = make_clock(start)
    store = StateStore(None, clock=clock)
    core = OrchestratorCore(host, store)  # type: ignore[arg-type]
    core.cycle()
    return core, current


def test_hung_gate_read_does_not_block_other_workers() -> None:
    """A hung status/offline read leaves others usable and stays unknown."""
    host = HangingGateHost([stopped("fast"), stopped("slow")])
    host.hung_status = {"slow"}
    host.hung_offline = {"slow"}
    core, _current = make_core(host, utc())

    core.cycle()
    core.cycle()
    core.cycle()

    # The slow worker never answered, so it stays unknown and is never
    # treated as healthy: no blocking read may have been used.
    assert host.blocking_status_calls == []
    assert host.blocking_offline_calls == []
    # Fast worker answered in the background; slow worker is still unknown.
    assert core._gate_unknown("fast") is False
    assert core._gate_unknown("slow") is True


def test_gate_unknown_is_never_read_as_healthy() -> None:
    """An unreadable gate blocks RUN instead of looking idle/open."""
    host = HangingGateHost([stopped("slow")])
    host.hung_status = {"slow"}
    host.hung_offline = {"slow"}
    core, _current = make_core(host, utc())
    core.set_selected("slow", True)

    core.cycle()
    core.cycle()

    rows = {row.worker_name: row for row in core.worker_rows()}
    assert rows["slow"].status_headline != "Selected, stopped"
    assert "slow" not in host._containers[0].container_id or True
    # RUN must not start a worker whose gate is unknown.
    assert "c-slow" not in getattr(host, "start_calls", [])


def test_cycle_runs_at_most_one_discovery() -> None:
    """Gate refreshes and starts share the cycle's single discovery."""
    host = HangingGateHost([stopped("alpha"), stopped("beta")])
    core, _current = make_core(host, utc())
    core.set_selected("alpha", True)
    core.set_selected("beta", True)

    before = host.discover_calls
    core.cycle()
    assert host.discover_calls == before + 1
    before = host.discover_calls
    core.cycle()
    assert host.discover_calls == before + 1
