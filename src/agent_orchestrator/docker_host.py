"""Docker contract Host: discovery on the agent-operator-contract client v1.2.0."""

from __future__ import annotations

from dataclasses import dataclass

from agent_operator_contract import CONTRACT_MAJOR
from agent_operator_contract import client as contract_client

from agent_orchestrator.host import (
    AttemptSummary,
    DiscoveredContainer,
    DockerUnreadableError,
    HostError,
    QueueReading,
    QueueUnsupportedError,
    WorkerStatus,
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

        Contract 1.2 has no ``queue`` capability, so every Queue Count
        is unknown with reason ``unsupported`` (never zero).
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

    def start(self, container_id: str) -> None:
        """Start one stopped container with Docker `start`."""
        import subprocess

        try:
            completed = subprocess.run(
                [self._docker, "start", container_id],
                capture_output=True,
                timeout=self._timeout,
                check=False,
            )
        except Exception as exc:
            raise HostError("start-failed", f"docker start failed: {exc}") from exc
        if completed.returncode != 0:
            detail = completed.stderr.decode("utf-8", "replace").strip()
            raise HostError(
                "start-failed",
                f"docker start exited {completed.returncode}: {detail}",
                exit_code=completed.returncode,
            )

    def stop(self, container_id: str) -> None:
        """Stop one running container with Docker `stop`."""
        import subprocess

        try:
            completed = subprocess.run(
                [self._docker, "stop", container_id],
                capture_output=True,
                timeout=self._timeout,
                check=False,
            )
        except Exception as exc:
            raise HostError("stop-failed", f"docker stop failed: {exc}") from exc
        if completed.returncode != 0:
            detail = completed.stderr.decode("utf-8", "replace").strip()
            raise HostError(
                "stop-failed",
                f"docker stop exited {completed.returncode}: {detail}",
                exit_code=completed.returncode,
            )

    def negotiate(self, container_id: str) -> None:
        """Check contract negotiation of one running container.

        Runs the contract ``identity`` read and refuses Workers whose
        contract major does not match this client. Raises HostError with
        the ``incompatible`` outcome when negotiation fails.
        """
        import subprocess  # noqa: F401 - kept for symmetry with start/stop

        from agent_operator_contract import client as contract_client

        try:
            fleet = contract_client.discover(self._docker, timeout=self._timeout)
        except Exception as exc:
            raise HostError(
                "incompatible", f"negotiation failed: {exc}", exit_code=3
            ) from exc
        target = None
        for instance in fleet.instances:
            if instance.container_id == container_id:
                target = instance
                break
        if target is None:
            raise HostError(
                "incompatible",
                f"Worker {container_id} not found for negotiation.",
                exit_code=3,
            )
        try:
            result = contract_client.invoke(
                self._docker, target, ["identity"], timeout=self._timeout
            )
            envelope = contract_client.interpret(result)
            result_doc = envelope["result"]
            assert isinstance(result_doc, dict)
            contract_client.ensure_mutation_allowed(result_doc, None)
        except Exception as exc:
            outcome = "incompatible"
            code = 3
            message = str(exc) if str(exc) else "contract negotiation failed"
            raise HostError(outcome, message, exit_code=code) from exc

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

    def request_stop(
        self, container_id: str, request_id: str, expect_repo: str
    ) -> None:
        """Close Intake with the contract `stop` (Drain start)."""
        _ = container_id
        _ = request_id
        _ = expect_repo
        raise HostError(
            "stop-failed", "Contract stop is not supported on contract 1.2."
        )

    def request_resume(
        self, container_id: str, request_id: str, expect_repo: str
    ) -> None:
        """Reopen Intake with the contract `resume`."""
        _ = container_id
        _ = request_id
        _ = expect_repo
        raise HostError(
            "resume-failed", "Contract resume is not supported on contract 1.2."
        )

    def read_status(self, container_id: str) -> WorkerStatus:
        """Return contract status; unsupported on contract 1.2."""
        _ = container_id
        raise HostError(
            "status-failed", "Contract status is not supported on contract 1.2."
        )

    def read_attempts_offline(
        self, container_id: str
    ) -> tuple[AttemptSummary, ...]:
        """Return an Offline Read of `attempts list`; unsupported on 1.2."""
        _ = container_id
        raise HostError(
            "attempts-failed",
            "Contract attempts list is not supported on contract 1.2.",
        )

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
