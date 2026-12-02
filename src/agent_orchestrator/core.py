"""Orchestrator core: reconciliation cycle and Worker-rows view."""

from dataclasses import dataclass
from typing import Literal

from agent_orchestrator.host import DiscoveredContainer, Host

WorkerDockerState = Literal["running", "stopped", "duplicate"]


@dataclass(frozen=True)
class WorkerRow:
    """One Inventory row: a Worker name with its engine and Docker state."""

    worker_name: str
    engine: str
    docker_state: WorkerDockerState


class OrchestratorCore:
    """Reconciles the Inventory from the Host on every cycle."""

    def __init__(self, host: Host) -> None:
        self._host = host
        self._rows: tuple[WorkerRow, ...] = ()

    def cycle(self) -> None:
        """Run one discovery round and refresh the Worker-rows view."""
        containers = self._host.discover()
        grouped: dict[str, list[DiscoveredContainer]] = {}
        for container in containers:
            grouped.setdefault(container.worker_name, []).append(container)
        rows: list[WorkerRow] = []
        for worker_name in sorted(grouped):
            matches = grouped[worker_name]
            engine = matches[0].engine
            if len(matches) > 1:
                docker_state: WorkerDockerState = "duplicate"
            else:
                docker_state = matches[0].docker_state
            rows.append(WorkerRow(worker_name=worker_name, engine=engine, docker_state=docker_state))
        self._rows = tuple(rows)

    def worker_rows(self) -> tuple[WorkerRow, ...]:
        """Return the current Worker-rows view from the last cycle."""
        return self._rows
