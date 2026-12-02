"""Docker contract Host: discovery on the agent-operator-contract client v1.2.0."""

from __future__ import annotations

from dataclasses import dataclass

from agent_operator_contract import CONTRACT_MAJOR
from agent_operator_contract import client as contract_client

from agent_orchestrator.host import (
    DiscoveredContainer,
    DockerUnreadableError,
    QueueReading,
    QueueUnsupportedError,
)


@dataclass(frozen=True)
class QueueCount:
    """A Queue Count reading; unknown on contract 1.2, never zero."""

    count: int | None
    reason: str


class DockerContractHost:
    """Host adapter speaking to Docker through the contract client.

    Discovery lists Fleet members through ``docker ps`` and ``docker inspect``
    (running and stopped), drops Compose one-off containers inside the client,
    and keeps only the supported contract major here. Containers without the
    discovery labels, one-off runs and legacy role-only containers never reach
    us because the client filters on the contract label. Duplicates are kept:
    the core reports Workers sharing a name as ``duplicate``.
    """

    def __init__(self, docker: str | None = None, timeout: float = 10.0) -> None:
        self._docker = contract_client.docker_bin(docker)
        self._timeout = timeout

    @property
    def docker(self) -> str:
        """Return the configured Docker binary."""
        return self._docker

    def discover(self) -> list[DiscoveredContainer]:
        """Return every Inventory container, or raise DockerUnreadableError."""
        try:
            fleet = contract_client.discover(self._docker, timeout=self._timeout)
        except Exception as exc:
            raise DockerUnreadableError(f"docker unavailable: {exc}") from exc
        supported = str(CONTRACT_MAJOR)
        rows: list[DiscoveredContainer] = []
        for instance in fleet.instances:
            if instance.contract != supported:
                continue
            docker_state = "running" if instance.state == "running" else "stopped"
            rows.append(
                DiscoveredContainer(
                    container_id=instance.container_id,
                    worker_name=instance.name,
                    engine=instance.backend,
                    docker_state=docker_state,  # type: ignore[arg-type]
                )
            )
        rows.sort(key=lambda row: (row.worker_name, row.container_id))
        return rows

    def queue_count(self, worker_name: str) -> QueueCount:
        """Return the Queue Count as unknown: ``queue list`` is unsupported.

        Contract 1.2 has no ``queue`` capability, so every Queue Count is
        unknown with reason ``unsupported`` (never zero).
        """
        _ = worker_name
        return QueueCount(count=None, reason="unsupported")

    def read_queue(self, container_id: str) -> QueueReading:
        """Read the Queue Count online; always unsupported on contract 1.2.

        Contract 1.2 has no ``queue`` capability, so every read raises
        QueueUnsupportedError (never zero).
        """
        _ = container_id
        raise QueueUnsupportedError("Contract 1.2 has no queue capability.")

    def start_probe(self, container_id: str) -> str:
        """Start a Probe; always unsupported on contract 1.2.

        Contract 1.2 has no ``queue`` capability, so no Probe can start.
        """
        _ = container_id
        raise QueueUnsupportedError("Contract 1.2 has no queue capability.")

    def poll_probe(self, probe_id: str) -> QueueReading | None:
        """Poll a Probe; always unsupported on contract 1.2."""
        _ = probe_id
        raise QueueUnsupportedError("Contract 1.2 has no queue capability.")
