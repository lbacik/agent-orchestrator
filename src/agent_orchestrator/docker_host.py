"""Docker contract Host on the agent-operator-contract client v1.4.0."""

from __future__ import annotations

import json
import subprocess
import tempfile
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import IO, Any, NoReturn

from agent_operator_contract import CONTRACT_MAJOR
from agent_operator_contract import client as contract_client
from agent_operator_contract import documents as contract_documents
from agent_operator_contract import status as contract_status

from agent_orchestrator.host import (
    AttemptSummary,
    DiscoveredContainer,
    DockerUnreadableError,
    HostError,
    QueueItem,
    QueueReading,
    QueueUnavailableError,
    QueueUnsupportedError,
    StatusCommand,
    WorkerStatus,
)


DOCKER_STOP_GRACE_SECONDS = 10.0
"""Docker's default wait between SIGTERM and SIGKILL in ``docker stop``."""


QUEUE_CAPABILITY = "queue"
"""The Operator Capability that advertises ``queue list`` (contract 1.3)."""


def _parse_docker_time(value: object) -> datetime | None:
    """Parse a ``docker inspect`` ``StartedAt``/``FinishedAt`` timestamp.

    Docker renders zero time as ``0001-01-01T00:00:00Z`` (a running
    container has no ``FinishedAt``); that parses as ``None``. Fractional
    seconds may carry nanoseconds, which are truncated to microseconds for
    ``datetime.fromisoformat``. Unparseable values are ``None`` so a odd
    daemon reply never breaks discovery.
    """
    if not isinstance(value, str) or not value or value.startswith("0001-01-01"):
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    # Truncate nanoseconds to microseconds for fromisoformat.
    if "." in text:
        dot = text.find(".")
        plus = text.find("+", dot)
        minus = text.find("-", dot)
        sep = -1
        if plus != -1 and minus != -1:
            sep = plus if plus < minus else minus
        elif plus != -1:
            sep = plus
        else:
            sep = minus
        if sep != -1:
            fraction = text[dot + 1 : sep]
            rest = text[sep:]
        else:
            fraction = text[dot + 1 :]
            rest = ""
        if len(fraction) > 6:
            fraction = fraction[:6]
        text = text[: dot + 1] + fraction + rest
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _producer_reason(details: object) -> str:
    """Return the producer's ``details.reason`` kept as is, or ``unknown``."""
    if isinstance(details, dict):
        raw = details.get("reason")
        if isinstance(raw, str) and raw:
            return raw
    return "unknown"


def _reason_for_failure(exc: Exception) -> str:
    """Map a Host-side queue failure to its distinct reason.

    ``instance_running`` is the Probe race, ``timeout`` is a Probe (or read)
    past its budget, ``docker`` is a Docker failure, and anything else is
    ``unknown``.
    """
    if isinstance(exc, contract_client.InstanceRunningError):
        return "instance_running"
    if isinstance(exc, contract_client.DockerUnavailableError):
        return "docker"
    if isinstance(exc, DockerUnreadableError):
        return "docker"
    if isinstance(exc, contract_client.ExecFailedError):
        if "timed out" in str(exc).lower():
            return "timeout"
        return "docker"
    if isinstance(exc, HostError):
        cause = exc.__cause__
        if isinstance(cause, Exception):
            nested = _reason_for_failure(cause)
            if nested != "unknown":
                return nested
        text = f"{exc} {getattr(exc, 'outcome', '')}".lower()
        if "timed out" in text or "timeout" in text:
            return "timeout"
        if "docker" in text:
            return "docker"
        return "unknown"
    text = str(exc).lower()
    if "timed out" in text or "timeout" in text:
        return "timeout"
    return "unknown"


@dataclass
class _RunningProbe:
    """One Probe's ``docker run`` process and where its output goes."""

    process: subprocess.Popen[bytes]
    stdout: IO[bytes]
    stderr: IO[bytes]
    container_name: str
    deadline: float
    repository: str | None

    def close(self) -> None:
        """Release the output files."""
        self.stdout.close()
        self.stderr.close()


@dataclass
class _RunningQueueRead:
    """One background online Queue Count read and where its outcome lands."""

    thread: threading.Thread
    deadline: float
    container_id: str
    result: QueueReading | None = None
    error: BaseException | None = None


@dataclass
class _RunningStatusRead:
    """One background status read and where its outcome lands."""

    thread: threading.Thread
    deadline: float
    container_id: str
    result: WorkerStatus | None = None
    error: BaseException | None = None


@dataclass
class _RunningOfflineRead:
    """One background Offline Read and where its outcome lands."""

    thread: threading.Thread
    deadline: float
    container_id: str
    result: tuple[AttemptSummary, ...] | None = None
    error: BaseException | None = None


@dataclass
class _RunningCommandRead:
    """One background command read and where its outcome lands."""

    thread: threading.Thread
    deadline: float
    container_id: str
    request_id: str
    result: StatusCommand | None = None
    error: BaseException | None = None


def _parse_time(value: str) -> datetime:
    """Parse a contract ``Z`` timestamp into an aware datetime."""
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


@dataclass(frozen=True)
class ProducerError:
    """One producer ``ok:false`` error read from its envelope."""

    code: str
    message: str
    details: dict[str, object]


@dataclass(frozen=True)
class ProducerErrorOutcome:
    """The domain outcome for one contract error code at each call site."""

    host: str
    queue: str


_PRODUCER_ERROR_OUTCOMES: dict[str, ProducerErrorOutcome] = {
    "rejected": ProducerErrorOutcome(host="rejected", queue="unavailable"),
    "repository_mismatch": ProducerErrorOutcome(
        host="rejected", queue="unavailable"
    ),
    "payload_mismatch": ProducerErrorOutcome(
        host="rejected", queue="unavailable"
    ),
    "invalid_argument": ProducerErrorOutcome(
        host="rejected", queue="unavailable"
    ),
    "usage": ProducerErrorOutcome(host="rejected", queue="unavailable"),
    "unsupported": ProducerErrorOutcome(
        host="incompatible", queue="unsupported"
    ),
    "contract_mismatch": ProducerErrorOutcome(
        host="incompatible", queue="unavailable"
    ),
    "not_found": ProducerErrorOutcome(host="rejected", queue="unavailable"),
    "agent_unreachable": ProducerErrorOutcome(
        host="unavailable", queue="unavailable"
    ),
    "internal": ProducerErrorOutcome(host="unavailable", queue="unavailable"),
    "unavailable": ProducerErrorOutcome(
        host="unavailable", queue="unavailable"
    ),
}
"""Contract 1.3 producer error codes with one outcome per call site.

``host`` is the HostError outcome for status reads, Offline Reads and
mutations; ``queue`` is the ``queue list`` outcome (``unsupported`` raises
QueueUnsupportedError, ``unavailable`` raises QueueUnavailableError).
"""


def _producer_error_from_envelope(
    envelope: dict[str, object],
) -> ProducerError:
    """Read a producer error (code, message, details) from its envelope."""
    error = envelope.get("error")
    if not isinstance(error, dict):
        return ProducerError(code="", message="", details={})
    raw_code = error.get("code")
    raw_message = error.get("message")
    raw_details = error.get("details")
    code = raw_code if isinstance(raw_code, str) else ""
    message = raw_message if isinstance(raw_message, str) else ""
    details: dict[str, object] = {}
    if isinstance(raw_details, dict):
        for key, value in raw_details.items():
            if isinstance(key, str):
                details[key] = value
    return ProducerError(code=code, message=message, details=details)


def _host_outcome_for_code(code: str) -> str:
    """Return the Host outcome for one producer error code."""
    outcome = _PRODUCER_ERROR_OUTCOMES.get(code)
    if outcome is None:
        return "unavailable"
    return outcome.host


def _queue_outcome_for_code(code: str) -> str:
    """Return the Queue outcome for one producer error code."""
    outcome = _PRODUCER_ERROR_OUTCOMES.get(code)
    if outcome is None:
        return "unavailable"
    return outcome.queue


def _error_for_envelope(
    envelope: dict[str, object], exit_code: int
) -> HostError:
    """Map a producer ``ok:false`` envelope to a domain outcome."""
    error = _producer_error_from_envelope(envelope)
    detail = (
        f"{error.code}: {error.message}"
        if error.message
        else error.code or "producer error"
    )
    return HostError(_host_outcome_for_code(error.code), detail, exit_code=exit_code)


def _error_for_client(exc: Exception) -> HostError:
    """Map a contract client failure to a domain outcome."""
    code = getattr(exc, "code", "")
    exit_code = getattr(exc, "exit_code", None)
    exit_value: int | None = exit_code if isinstance(exit_code, int) else None
    if isinstance(exc, contract_client.DockerUnavailableError):
        return DockerUnreadableError(str(exc) or "docker unavailable")
    if isinstance(exc, contract_client.ExecFailedError):
        return HostError(
            "unavailable", str(exc) or "docker exec failed", exit_code=exit_value
        )
    if isinstance(exc, contract_client.MalformedStdoutError):
        return HostError(
            "unavailable",
            str(exc) or "producer reply unreadable",
            exit_code=exit_value,
        )
    if isinstance(exc, contract_client.ClientError):
        # Includes unknown/duplicate instance, stopped/running guards,
        # contract mismatch and unsupported capability from the precheck.
        text = str(exc) or code or "contract client error"
        if code in ("client.contract_mismatch", "client.unsupported_capability"):
            return HostError("incompatible", text, exit_code=exit_value)
        if code in ("client.unknown_instance", "client.duplicate_instance"):
            return HostError("unavailable", text, exit_code=exit_value)
        if code in ("client.instance_stopped", "client.instance_running"):
            return HostError("rejected", text, exit_code=exit_value)
        return HostError("unavailable", text, exit_code=exit_value)
    return HostError("unavailable", str(exc) or "docker unavailable")


def _queue_reading(
    result: contract_client.ExecResult, repository: str | None
) -> QueueReading:
    """Map a ``queue list`` reply, online or from a Probe, to a QueueReading.

    Every item must belong to the Worker's Target Repository, compared
    case-insensitively (spec 7.7), and keeps that repository's spelling;
    any other item makes the reading unavailable. An Unstarted Worker has
    no Target Repository known (``repository`` is None): then no item is
    foreign, and each keeps the spelling the Probe reported. The reading
    is complete only when the producer saw the
    whole tracker and listed every item it counted: the domain counts items,
    so a list capped below ``count`` is a lower bound like an incomplete
    tracker read.
    """
    try:
        envelope = contract_client.interpret(result)
    except Exception as exc:
        raise QueueUnavailableError(
            f"queue list reply unreadable: {exc}", reason="docker"
        ) from exc
    if envelope.get("ok") is not True:
        error = _producer_error_from_envelope(envelope)
        raw_reason = error.details.get("reason")
        reason = raw_reason if isinstance(raw_reason, str) else ""
        detail = (
            f"{error.code}: {reason}"
            if reason
            else (error.code or "producer error")
        )
        if _queue_outcome_for_code(error.code) == "unsupported":
            raise QueueUnsupportedError(f"queue list refused: {detail}")
        raise QueueUnavailableError(
            f"queue list failed: {detail}",
            reason=_producer_reason(error.details),
        )
    doc = envelope.get("result")
    problems = contract_documents.validate_queue_list(doc)
    if problems or not isinstance(doc, dict):
        raise QueueUnavailableError(
            f"queue list result is invalid: {problems}", reason="unknown"
        )
    if repository is not None:
        foreign = [
            entry["repository"]
            for entry in doc["items"]
            if entry["repository"].casefold() != repository.casefold()
        ]
        if foreign:
            raise QueueUnavailableError(
                f"queue list names items outside {repository}: "
                f"{sorted(set(foreign))}",
                reason="unknown",
            )
    items = tuple(
        QueueItem(
            repository=repository or entry["repository"], number=entry["number"]
        )
        for entry in doc["items"]
    )
    complete = doc["complete"] is True and len(items) >= doc["count"]["value"]
    return QueueReading(items=items, complete=complete)


def _target_repository(identity: dict[str, Any]) -> str | None:
    """Return the Target Repository ``identity`` names, or None when unknown.

    An Unstarted Worker's Offline Read answers ``repository: null``
    (contract 1.4); it is never used as a repository.
    """
    repository = identity.get("repository")
    if isinstance(repository, str) and repository:
        return repository
    return None


def _raise_for_envelope(envelope: dict[str, object], exit_code: int) -> NoReturn:
    """Raise the domain outcome for a producer ``ok:false`` envelope."""
    raise _error_for_envelope(envelope, exit_code)


class DockerContractHost:
    """Host adapter speaking to Docker through the contract client.

    Discovery lists Fleet members through ``docker ps`` and ``docker inspect``
    (running and stopped), drops Compose one-off containers inside the client,
    and keeps only the supported contract major here. Containers without the
    discovery labels, one-off runs and legacy role-only containers never reach
    us because the client filters on the contract label. Duplicates are kept:
    the core reports Workers sharing a name as ``duplicate``.
    """

    def __init__(
        self,
        docker: str | None = None,
        timeout: float = 10.0,
        queue_timeout: float = contract_client.QUEUE_LIST_TIMEOUT,
    ) -> None:
        self._docker = contract_client.docker_bin(docker)
        self._timeout = timeout
        # `queue list` may read the tracker for up to 20 s (spec 3.3), so it
        # and the Probe get their own budget instead of the read timeout.
        self._queue_timeout = queue_timeout
        self._probes: dict[str, _RunningProbe] = {}
        self._queue_reads: dict[str, _RunningQueueRead] = {}
        self._status_reads: dict[str, _RunningStatusRead] = {}
        self._offline_reads: dict[str, _RunningOfflineRead] = {}
        self._command_reads: dict[str, _RunningCommandRead] = {}
        self._fleet_by_id: dict[str, contract_client.Instance] = {}
        # Cache for `docker inspect` exit details. When the Fleet
        # (container ids and running/stopped states) is unchanged since
        # the last discovery, the exit details cannot have changed, so
        # the `docker inspect` round is skipped. Any new, gone or
        # flipped container re-runs inspect and revalidates the state
        # required for actions.
        self._last_inspect_signature: tuple[tuple[str, str], ...] | None = (
            None
        )
        self._last_inspect_details: dict[
            str, tuple[int | None, datetime | None, datetime | None]
        ] = {}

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
        for instance in fleet.instances:
            self._fleet_by_id[instance.container_id] = instance
        supported = str(CONTRACT_MAJOR)
        pending: list[contract_client.Instance] = [
            instance for instance in fleet.instances if instance.contract == supported
        ]
        signature = tuple(
            sorted(
                (instance.container_id, str(instance.state))
                for instance in pending
            )
        )
        if (
            self._last_inspect_signature is not None
            and signature == self._last_inspect_signature
        ):
            details = dict(self._last_inspect_details)
        else:
            details = self._inspect_exit_details(
                [instance.container_id for instance in pending]
            )
            self._last_inspect_signature = signature
            self._last_inspect_details = dict(details)
        rows: list[DiscoveredContainer] = []
        for instance in pending:
            docker_state = "running" if instance.state == "running" else "stopped"
            exit_code: int | None = None
            started_at: datetime | None = None
            finished_at: datetime | None = None
            detail = details.get(instance.container_id)
            if detail is not None:
                exit_code, started_at, finished_at = detail
                if docker_state == "running":
                    # A running container has no exit; keep only its start.
                    exit_code = None
                    finished_at = None
            rows.append(
                DiscoveredContainer(
                    container_id=instance.container_id,
                    worker_name=instance.name,
                    engine=instance.backend,
                    docker_state=docker_state,  # type: ignore[arg-type]
                    exit_code=exit_code,
                    started_at=started_at,
                    finished_at=finished_at,
                )
            )
        rows.sort(key=lambda row: (row.worker_name, row.container_id))
        return rows

    def _inspect_exit_details(
        self, container_ids: list[str]
    ) -> dict[str, tuple[int | None, datetime | None, datetime | None]]:
        """Return exit details from ``docker inspect`` by container id.

        Maps each id to ``(exit code, started at, finished at)`` from its
        ``State``. Any failure (missing binary, daemon error, unreadable
        output) yields an empty map so discovery still returns the
        Inventory without exit details.
        """
        if not container_ids:
            return {}
        try:
            completed = subprocess.run(
                [self._docker, "inspect", *container_ids],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                timeout=self._timeout,
                check=False,
            )
        except Exception:
            return {}
        if completed.returncode != 0:
            return {}
        try:
            entries = json.loads(completed.stdout.decode("utf-8", "replace"))
        except ValueError:
            return {}
        if not isinstance(entries, list):
            return {}
        result: dict[str, tuple[int | None, datetime | None, datetime | None]] = {}
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            raw_id = entry.get("Id")
            container_id = raw_id if isinstance(raw_id, str) and raw_id else None
            if container_id is None:
                continue
            state = entry.get("State")
            if not isinstance(state, dict):
                continue
            raw_code = state.get("ExitCode")
            exit_code = raw_code if isinstance(raw_code, int) else None
            started_at = _parse_docker_time(state.get("StartedAt"))
            finished_at = _parse_docker_time(state.get("FinishedAt"))
            result[container_id] = (exit_code, started_at, finished_at)
        return result

    def _note_docker_state(self, container_id: str, state: str) -> None:
        """Optimistically update the cached Fleet state after start/stop."""
        cached = self._fleet_by_id.get(container_id)
        if cached is None:
            return
        self._fleet_by_id[container_id] = contract_client.Instance(
            name=cached.name,
            container_id=cached.container_id,
            backend=cached.backend,
            contract=cached.contract,
            exec_user=cached.exec_user,
            state=state,
        )

    def start_status_read(self, container_id: str) -> str:
        """Start a background status read, never blocking."""
        read_id = f"sread-{uuid.uuid4().hex[:12]}"
        deadline = (
            time.monotonic() + self._timeout * 2.0 + self._queue_timeout
        )
        record = _RunningStatusRead(
            thread=threading.Thread(daemon=True, target=lambda: None),
            deadline=deadline,
            container_id=container_id,
        )

        def _run() -> None:
            try:
                record.result = self.read_status(container_id)
            except BaseException as exc:  # noqa: BLE001 - ferried to poll
                record.error = exc

        record.thread = threading.Thread(daemon=True, target=_run)
        self._status_reads[read_id] = record
        record.thread.start()
        return read_id

    def poll_status_read(self, read_id: str) -> WorkerStatus | None:
        """Return a finished status read, or None while it runs."""
        record = self._status_reads.get(read_id)
        if record is None:
            raise HostError("unavailable", f"Unknown status read: {read_id}.")
        if record.thread.is_alive():
            if time.monotonic() < record.deadline:
                return None
            del self._status_reads[read_id]
            raise HostError(
                "unavailable", f"Status read {read_id} timed out."
            )
        del self._status_reads[read_id]
        if record.error is not None:
            if isinstance(record.error, HostError):
                raise record.error
            raise HostError(
                "unavailable", f"status read failed: {record.error}"
            ) from record.error
        assert record.result is not None
        return record.result

    def start_offline_read(self, container_id: str) -> str:
        """Start a background Offline Read, never blocking."""
        read_id = f"oread-{uuid.uuid4().hex[:12]}"
        deadline = (
            time.monotonic() + self._timeout * 2.0 + self._queue_timeout
        )
        record = _RunningOfflineRead(
            thread=threading.Thread(daemon=True, target=lambda: None),
            deadline=deadline,
            container_id=container_id,
        )

        def _run() -> None:
            try:
                record.result = self.read_attempts_offline(container_id)
            except BaseException as exc:  # noqa: BLE001 - ferried to poll
                record.error = exc

        record.thread = threading.Thread(daemon=True, target=_run)
        self._offline_reads[read_id] = record
        record.thread.start()
        return read_id

    def poll_offline_read(
        self, read_id: str
    ) -> tuple[AttemptSummary, ...] | None:
        """Return a finished Offline Read, or None while it runs."""
        record = self._offline_reads.get(read_id)
        if record is None:
            raise HostError("unavailable", f"Unknown offline read: {read_id}.")
        if record.thread.is_alive():
            if time.monotonic() < record.deadline:
                return None
            del self._offline_reads[read_id]
            raise HostError(
                "unavailable", f"Offline read {read_id} timed out."
            )
        del self._offline_reads[read_id]
        if record.error is not None:
            if isinstance(record.error, HostError):
                raise record.error
            raise HostError(
                "unavailable", f"offline read failed: {record.error}"
            ) from record.error
        assert record.result is not None
        return record.result

    def start_command_read(self, container_id: str, request_id: str) -> str:
        """Start a background command read, never blocking."""
        read_id = f"cread-{uuid.uuid4().hex[:12]}"
        deadline = (
            time.monotonic() + self._timeout * 2.0 + self._queue_timeout
        )
        record = _RunningCommandRead(
            thread=threading.Thread(daemon=True, target=lambda: None),
            deadline=deadline,
            container_id=container_id,
            request_id=request_id,
        )

        def _run() -> None:
            try:
                record.result = self.read_command(container_id, request_id)
            except BaseException as exc:  # noqa: BLE001 - ferried to poll
                record.error = exc

        record.thread = threading.Thread(daemon=True, target=_run)
        self._command_reads[read_id] = record
        record.thread.start()
        return read_id

    def poll_command_read(self, read_id: str) -> StatusCommand | None:
        """Return a finished command read, or None while it runs."""
        record = self._command_reads.get(read_id)
        if record is None:
            raise HostError("unavailable", f"Unknown command read: {read_id}.")
        if record.thread.is_alive():
            if time.monotonic() < record.deadline:
                return None
            del self._command_reads[read_id]
            raise HostError(
                "unavailable", f"Command read {read_id} timed out."
            )
        del self._command_reads[read_id]
        if record.error is not None:
            if isinstance(record.error, HostError):
                raise record.error
            raise HostError(
                "unavailable", f"command read failed: {record.error}"
            ) from record.error
        assert record.result is not None
        return record.result

    def read_queue(self, container_id: str) -> QueueReading:
        """Read a running Worker's Queue Count online with ``queue list``.

        ``identity`` is read first, and a Worker that does not advertise the
        ``queue`` capability raises QueueUnsupportedError without being sent
        ``queue list``. A stopped Worker is read through a Probe instead, so
        here it raises QueueUnavailableError, as does any failed read.
        """
        return self._read_queue_sync(container_id)

    def start_queue_read(self, container_id: str) -> str:
        """Start a background online Queue Count read, never blocking.

        The two synchronous Docker calls (``identity`` then ``queue list``)
        run on a daemon thread so ``cycle()`` never stalls. Collect the
        outcome with ``poll_queue_read``.
        """
        read_id = f"qread-{uuid.uuid4().hex[:12]}"
        # discover plus identity plus `queue list`; the core budget is the
        # fallback for a Host whose read never answers.
        deadline = (
            time.monotonic() + self._timeout * 2.0 + self._queue_timeout
        )
        # Placeholder thread replaced below once `_run` closes over `record`.
        record = _RunningQueueRead(
            thread=threading.Thread(daemon=True, target=lambda: None),
            deadline=deadline,
            container_id=container_id,
        )

        def _run() -> None:
            try:
                record.result = self._read_queue_sync(container_id)
            except BaseException as exc:  # noqa: BLE001 - ferried to poll
                record.error = exc

        record.thread = threading.Thread(daemon=True, target=_run)
        self._queue_reads[read_id] = record
        record.thread.start()
        return read_id

    def poll_queue_read(self, read_id: str) -> QueueReading | None:
        """Return a finished background read, or None while it runs.

        Never waits. A read still running past its budget is abandoned and
        raises QueueUnavailableError; a finished read re-raises its own
        QueueUnsupportedError or QueueUnavailableError.
        """
        record = self._queue_reads.get(read_id)
        if record is None:
            raise QueueUnavailableError(f"Unknown queue read: {read_id}.")
        if record.thread.is_alive():
            if time.monotonic() < record.deadline:
                return None
            del self._queue_reads[read_id]
            raise QueueUnavailableError(
                f"Queue read {read_id} timed out after "
                f"{self._timeout * 2.0 + self._queue_timeout}s.",
                reason="timeout",
            )
        del self._queue_reads[read_id]
        if record.error is not None:
            if isinstance(
                record.error, (QueueUnsupportedError, QueueUnavailableError)
            ):
                raise record.error
            raise QueueUnavailableError(
                f"queue read failed: {record.error}"
            ) from record.error
        assert record.result is not None
        return record.result

    def _read_queue_sync(self, container_id: str) -> QueueReading:
        """Run the blocking online Queue Count read on a worker thread."""
        instance = self._queue_instance(container_id)
        if instance.state != "running":
            raise QueueUnavailableError(
                f"Worker {container_id} is stopped; its queue is read by a Probe.",
                reason="unknown",
            )
        try:
            identity = self._read_online(instance, ["identity"], "identity")
        except HostError as exc:
            raise QueueUnavailableError(
                f"identity unreadable: {exc}",
                reason=_reason_for_failure(exc),
            ) from exc
        self._require_queue_capability(identity)
        repository = _target_repository(identity)
        if repository is None:
            # Only an Offline Read may name no Target Repository (spec 12.1).
            raise QueueUnavailableError(
                "identity names no Target Repository.", reason="unknown"
            )
        try:
            result = contract_client.invoke(
                self._docker,
                instance,
                ["queue", "list"],
                timeout=self._queue_timeout,
            )
        except Exception as exc:
            reason = _reason_for_failure(exc)
            if reason == "unknown":
                reason = "docker"
            raise QueueUnavailableError(
                f"queue list failed: {exc}", reason=reason
            ) from exc
        return _queue_reading(result, repository)

    def start(self, container_id: str) -> None:
        """Start one stopped container with Docker `start`."""
        try:
            completed = subprocess.run(
                [self._docker, "start", container_id],
                capture_output=True,
                timeout=self._timeout,
                check=False,
            )
        except FileNotFoundError as exc:
            raise DockerUnreadableError(f"docker unavailable: {exc}") from exc
        except OSError as exc:
            raise DockerUnreadableError(f"docker unavailable: {exc}") from exc
        except subprocess.TimeoutExpired as exc:
            raise DockerUnreadableError(f"docker start timed out: {exc}") from exc
        except Exception as exc:
            raise HostError("unavailable", f"docker start failed: {exc}") from exc
        if completed.returncode != 0:
            detail = completed.stderr.decode("utf-8", "replace").strip()
            raise HostError(
                "start-failed",
                f"docker start exited {completed.returncode}: {detail}",
                exit_code=completed.returncode,
            )
        self._note_docker_state(container_id, "running")

    def stop(self, container_id: str) -> None:
        """Stop one running container with Docker `stop`."""
        try:
            completed = subprocess.run(
                [self._docker, "stop", container_id],
                capture_output=True,
                # Docker waits out its grace period before SIGKILL, so the
                # call must outlast it to tell a slow stop from a dead daemon.
                timeout=DOCKER_STOP_GRACE_SECONDS + self._timeout,
                check=False,
            )
        except FileNotFoundError as exc:
            raise DockerUnreadableError(f"docker unavailable: {exc}") from exc
        except OSError as exc:
            raise DockerUnreadableError(f"docker unavailable: {exc}") from exc
        except subprocess.TimeoutExpired as exc:
            raise DockerUnreadableError(f"docker stop timed out: {exc}") from exc
        except Exception as exc:
            raise HostError("unavailable", f"docker stop failed: {exc}") from exc
        if completed.returncode != 0:
            detail = completed.stderr.decode("utf-8", "replace").strip()
            raise HostError(
                "stop-failed",
                f"docker stop exited {completed.returncode}: {detail}",
                exit_code=completed.returncode,
            )
        self._note_docker_state(container_id, "stopped")

    def negotiate(self, container_id: str) -> None:
        """Check contract negotiation of one running container.

        Runs the contract ``identity`` read and refuses Workers whose
        contract major does not match this client. Raises HostError with
        the ``incompatible`` outcome when negotiation fails.
        """
        try:
            instance = self._resolve_instance(container_id)
        except DockerUnreadableError:
            raise
        except HostError:
            raise
        except Exception as exc:
            raise HostError("unavailable", f"negotiation failed: {exc}") from exc
        try:
            result = contract_client.invoke(
                self._docker,
                instance,
                ["identity"],
                timeout=contract_client.timeout_for("identity", self._timeout),
            )
        except Exception as exc:
            raise _error_for_client(exc) from exc
        try:
            envelope = contract_client.interpret(result)
        except Exception as exc:
            raise _error_for_client(exc) from exc
        if envelope.get("ok") is not True:
            _raise_for_envelope(envelope, result.exit_code)
        result_doc = envelope["result"]
        assert isinstance(result_doc, dict)
        try:
            contract_client.ensure_mutation_allowed(result_doc, None)
        except contract_client.ClientError as exc:
            raise HostError(
                "incompatible",
                str(exc) or "contract negotiation failed",
                exit_code=exc.exit_code,
            ) from exc
        except Exception as exc:
            raise HostError(
                "incompatible",
                str(exc) or "contract negotiation failed",
                exit_code=3,
            ) from exc

    def start_probe(self, container_id: str) -> str:
        """Start a Probe of one stopped Worker and return its probe id.

        ``identity`` is read offline first, and a Worker that does not
        advertise ``queue`` raises QueueUnsupportedError without a Probe.
        The Probe is built from a fresh ``docker inspect`` right before it
        runs (spec 12.2) and runs in the background: ``poll_probe`` collects
        it. Raises QueueUnavailableError while another Probe still runs,
        for a running Worker and when the Probe cannot start.
        """
        if any(probe.process.poll() is None for probe in self._probes.values()):
            raise QueueUnavailableError(
                "A Probe is already running on the host.", reason="unknown"
            )
        instance = self._queue_instance(container_id)
        if instance.state == "running":
            # The cached state is the last discovery's: a Worker stopped
            # since then is probed, so only a fresh look refuses it.
            instance = self._queue_instance(container_id, fresh=True)
        if instance.state == "running":
            raise QueueUnavailableError(
                f"Worker {container_id} is running; its queue is read online.",
                reason="instance_running",
            )
        try:
            identity = self._read_offline(instance, ["identity"], "identity")
        except HostError as exc:
            raise QueueUnavailableError(
                f"identity unreadable: {exc}",
                reason=_reason_for_failure(exc),
            ) from exc
        self._require_queue_capability(identity)
        # An Unstarted Worker names none; its Probe then keeps every item.
        repository = _target_repository(identity)
        try:
            target = contract_client.inspect_probe_target(
                self._docker, instance, timeout=self._timeout
            )
        except Exception as exc:
            raise QueueUnavailableError(
                f"cannot build the Probe: {exc}",
                reason=_reason_for_failure(exc),
            ) from exc
        name = f"orch-probe-{uuid.uuid4().hex[:12]}"
        run_argv = contract_client.probe_docker_argv(target, ["queue", "list"])
        # A named Probe container can be removed if the Probe outlives its
        # budget; killing the `docker run` client alone would leave it running.
        argv = [self._docker, run_argv[0], "--name", name, *run_argv[1:]]
        stdout = tempfile.TemporaryFile()
        stderr = tempfile.TemporaryFile()
        try:
            process = subprocess.Popen(
                argv,
                stdin=subprocess.DEVNULL,
                stdout=stdout,
                stderr=stderr,
                env=contract_client.probe_environment(target),
            )
        except OSError as exc:
            stdout.close()
            stderr.close()
            raise QueueUnavailableError(
                f"cannot run the Probe: {exc}", reason="docker"
            ) from exc
        self._probes[name] = _RunningProbe(
            process=process,
            stdout=stdout,
            stderr=stderr,
            container_name=name,
            deadline=time.monotonic() + self._queue_timeout,
            repository=repository,
        )
        return name

    def poll_probe(self, probe_id: str) -> QueueReading | None:
        """Return a finished Probe's QueueReading, or None while it runs.

        Never waits for the Probe. A Probe past its budget is killed, its
        container removed, and it raises QueueUnavailableError; so does an
        unknown probe id or a failed Probe. A Probe answering ``unsupported``
        raises QueueUnsupportedError.
        """
        probe = self._probes.get(probe_id)
        if probe is None:
            raise QueueUnavailableError(
                f"Unknown Probe: {probe_id}.", reason="unknown"
            )
        exit_code = probe.process.poll()
        if exit_code is None:
            if time.monotonic() < probe.deadline:
                return None
            del self._probes[probe_id]
            probe.process.kill()
            probe.process.wait()
            probe.close()
            self._remove_probe_container(probe.container_name)
            raise QueueUnavailableError(
                f"Probe {probe_id} timed out after {self._queue_timeout}s.",
                reason="timeout",
            )
        del self._probes[probe_id]
        try:
            probe.stdout.seek(0)
            probe.stderr.seek(0)
            result = contract_client.ExecResult(
                exit_code=exit_code,
                stdout=probe.stdout.read(),
                stderr=probe.stderr.read(),
            )
        finally:
            probe.close()
        return _queue_reading(result, probe.repository)

    def request_stop(
        self, container_id: str, request_id: str, expect_repo: str
    ) -> None:
        """Close Intake with the contract `stop` (Drain start)."""
        self._mutate(container_id, "stop", request_id, expect_repo)

    def request_resume(
        self, container_id: str, request_id: str, expect_repo: str
    ) -> None:
        """Reopen Intake with the contract `resume`."""
        self._mutate(container_id, "resume", request_id, expect_repo)

    def read_status(self, container_id: str) -> WorkerStatus:
        """Return the contract status snapshot for one container.

        Reports Intake state, `instance.state`, whether an Attempt is active,
        the pending stop request and `recent_commands` (newest 20 first).
        A running Worker is read online; a stopped Worker is read offline
        from its volume without starting the engine.
        """
        instance = self._resolve_instance(container_id)
        if instance.state == "running":
            snapshot = self._read_online(instance, ["status"], "status")
        else:
            snapshot = self._read_offline(instance, ["status"], "status")
        return self._status_from_snapshot(snapshot)

    def read_command(self, container_id: str, request_id: str) -> StatusCommand:
        """Fetch one committed operator command by request id."""
        instance = self._resolve_instance(container_id)
        argv = ["command", request_id]
        if instance.state == "running":
            result_doc = self._read_online(instance, argv, "command")
        else:
            result_doc = self._read_offline(instance, argv, "command")
        command_raw = result_doc.get("command")
        if not isinstance(command_raw, dict):
            raise HostError(
                "unavailable", f"command {request_id!r} is unreadable"
            )
        return self._command_from_record(command_raw)

    def read_attempts_offline(
        self, container_id: str
    ) -> tuple[AttemptSummary, ...]:
        """Return an Offline Read of `attempts list` for one container.

        Networkless and never reaching the tracker; used for stopped
        Workers to find unfinished Attempts. A running Worker is read
        online so gate checks keep working; a stopped Worker is read
        offline from its volume. Raises HostError when the
        Offline Read cannot be served.
        """
        instance = self._resolve_instance(container_id)
        return self._attempts_for_instance(instance)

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

    def _queue_instance(
        self, container_id: str, *, fresh: bool = False
    ) -> contract_client.Instance:
        """Resolve one Worker for a queue read; failures are unavailable.

        ``fresh`` skips the last discovery's cached state.
        """
        try:
            if fresh:
                return self._rediscover_instance(container_id)
            return self._resolve_instance(container_id)
        except HostError as exc:
            raise QueueUnavailableError(
                str(exc), reason=_reason_for_failure(exc)
            ) from exc

    def _require_queue_capability(self, identity: dict[str, Any]) -> None:
        """Refuse a Worker whose ``identity`` does not advertise ``queue``."""
        try:
            # The client's capability gate covers reads such as `queue list`
            # too, despite its name.
            contract_client.ensure_mutation_allowed(
                identity, QUEUE_CAPABILITY, what="queue list"
            )
        except contract_client.ClientError as exc:
            if exc.code == "client.unsupported_capability":
                raise QueueUnsupportedError(str(exc)) from exc
            raise QueueUnavailableError(
                str(exc), reason=_reason_for_failure(exc)
            ) from exc

    def _remove_probe_container(self, name: str) -> None:
        """Remove a Probe container that outlived its budget, best effort."""
        try:
            subprocess.run(
                [self._docker, "rm", "--force", name],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                timeout=self._timeout,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired):
            # The producer ends the Probe within its own 20 s budget, and
            # `--rm` removes the container then; nothing is left to undo.
            pass

    def _resolve_instance(
        self, container_id: str
    ) -> contract_client.Instance:
        """Find one Fleet member by container id, or raise a domain outcome.

        Reuses the cycle's discovery result so gate refreshes never run a
        second discovery per Worker; only a cache miss rediscovers.
        """
        cached = self._fleet_by_id.get(container_id)
        if cached is not None:
            if cached.contract != str(CONTRACT_MAJOR):
                raise HostError(
                    "incompatible",
                    f"Worker {container_id} speaks contract "
                    f"{cached.contract!r}; this client speaks "
                    f"{CONTRACT_MAJOR}.",
                    exit_code=3,
                )
            return cached
        return self._rediscover_instance(container_id)

    def _rediscover_instance(
        self, container_id: str
    ) -> contract_client.Instance:
        """Find one Fleet member through a fresh discovery, refreshing the cache."""
        try:
            fleet = contract_client.discover(self._docker, timeout=self._timeout)
        except Exception as exc:
            raise DockerUnreadableError(f"docker unavailable: {exc}") from exc
        for instance in fleet.instances:
            self._fleet_by_id[instance.container_id] = instance
        for candidate in fleet.instances:
            if candidate.container_id == container_id:
                if candidate.contract != str(CONTRACT_MAJOR):
                    raise HostError(
                        "incompatible",
                        f"Worker {container_id} speaks contract "
                        f"{candidate.contract!r}; this client speaks "
                        f"{CONTRACT_MAJOR}.",
                        exit_code=3,
                    )
                return candidate
        raise HostError(
            "unavailable", f"Worker {container_id} is not in the Inventory."
        )

    def _read_online(
        self, instance: contract_client.Instance, argv: list[str], operation: str
    ) -> dict[str, Any]:
        """Run one online read and return its ``result`` document."""
        try:
            result = contract_client.invoke(
                self._docker,
                instance,
                argv,
                timeout=contract_client.timeout_for(operation, self._timeout),
            )
        except Exception as exc:
            raise _error_for_client(exc) from exc
        try:
            envelope = contract_client.interpret(result)
        except Exception as exc:
            raise _error_for_client(exc) from exc
        if envelope.get("ok") is not True:
            _raise_for_envelope(envelope, result.exit_code)
        result_doc = envelope["result"]
        assert isinstance(result_doc, dict)
        return result_doc

    def _read_offline(
        self, instance: contract_client.Instance, argv: list[str], operation: str
    ) -> dict[str, Any]:
        """Run one Offline Read and return its ``result`` document."""
        try:
            target = contract_client.inspect_offline_target(
                self._docker, instance, timeout=self._timeout
            )
        except Exception as exc:
            raise _error_for_client(exc) from exc
        try:
            result = contract_client.invoke_offline(
                self._docker,
                target,
                argv,
                timeout=contract_client.timeout_for(operation, self._timeout),
            )
        except Exception as exc:
            raise _error_for_client(exc) from exc
        try:
            envelope = contract_client.interpret(result)
        except Exception as exc:
            raise _error_for_client(exc) from exc
        if envelope.get("ok") is not True:
            _raise_for_envelope(envelope, result.exit_code)
        result_doc = envelope["result"]
        assert isinstance(result_doc, dict)
        return result_doc

    def _status_from_snapshot(self, result_doc: dict[str, Any]) -> WorkerStatus:
        """Map a status snapshot document to a domain WorkerStatus."""
        try:
            snapshot = contract_status.parse_status_lenient(result_doc)
        except Exception as exc:
            raise HostError(
                "unavailable", f"status snapshot is unreadable: {exc}"
            ) from exc
        pending: str | None = None
        if snapshot.intake.pending_stop is not None:
            pending = snapshot.intake.pending_stop.request_id
        commands: list[StatusCommand] = []
        # The producer serves oldest-first; the domain keeps newest first.
        for record in reversed(snapshot.recent_commands):
            try:
                created = _parse_time(record.created_at)
            except ValueError as exc:
                raise HostError(
                    "unavailable", f"status recent_commands unreadable: {exc}"
                ) from exc
            commands.append(
                StatusCommand(
                    kind=record.kind,
                    request_id=record.request_id,
                    acknowledgement=record.acknowledgement,
                    created_at=created,
                    repository=record.repository,
                    arguments=dict(record.arguments),
                )
            )
        has_retained = False
        if (
            snapshot.last_finished is not None
            and snapshot.last_finished.attention_required
            and not snapshot.last_finished.sealed
        ):
            has_retained = True
        elif (
            snapshot.instance.state == "recovering"
            and snapshot.current_attempt is not None
        ):
            # A recovering engine holding its active Attempt only clears it
            # through `recovery retry`/`release`; the snapshot carries no
            # explicit retained flag, so the recovering-plus-active pair
            # stands in for the Retained Attempt.
            has_retained = True
        return WorkerStatus(
            intake=snapshot.intake.state,
            instance_state=snapshot.instance.state,
            has_attempt=snapshot.current_attempt is not None,
            pending_stop=pending,
            recent_commands=tuple(commands),
            has_retained_attempt=has_retained,
            # An Unstarted Worker read offline names no Target Repository
            # (contract 1.4): the domain keeps it unknown, as an empty one.
            repository=snapshot.identity.repository or "",
        )

    def _command_from_record(self, record: dict[str, Any]) -> StatusCommand:
        """Map one ``command`` result record to a domain StatusCommand."""
        try:
            kind_raw = record.get("kind")
            request_raw = record.get("request_id")
            ack_raw = record.get("acknowledgement")
            created_raw = record.get("created_at")
            repo_raw = record.get("repository", "")
            args_raw = record.get("arguments", {})
            if (
                not isinstance(kind_raw, str)
                or not isinstance(request_raw, str)
                or not isinstance(ack_raw, str)
                or not isinstance(created_raw, str)
            ):
                raise ValueError("command record is missing required strings")
            created_at = _parse_time(created_raw)
            repository = repo_raw if isinstance(repo_raw, str) else ""
            arguments: dict[str, object] = (
                dict(args_raw) if isinstance(args_raw, dict) else {}
            )
            return StatusCommand(
                kind=kind_raw,
                request_id=request_raw,
                acknowledgement=ack_raw,
                created_at=created_at,
                repository=repository,
                arguments=arguments,
            )
        except HostError:
            raise
        except Exception as exc:
            raise HostError(
                "unavailable", f"command record is unreadable: {exc}"
            ) from exc

    def _attempts_for_instance(
        self, instance: contract_client.Instance
    ) -> tuple[AttemptSummary, ...]:
        """List Attempts online when running, offline when stopped."""
        collected: list[AttemptSummary] = []
        cursor: str | None = None
        while True:
            argv = ["attempts", "list"]
            if cursor is not None:
                argv += ["--before", cursor]
            if instance.state == "running":
                result_doc = self._read_online(instance, argv, "attempts-list")
            else:
                result_doc = self._read_offline(instance, argv, "attempts-list")
            attempts_raw = result_doc.get("attempts")
            if not isinstance(attempts_raw, list):
                raise HostError("unavailable", "attempts list is unreadable")
            for entry in attempts_raw:
                if not isinstance(entry, dict):
                    raise HostError("unavailable", "attempts list is unreadable")
                collected.append(self._attempt_from_entry(entry))
            next_cursor = result_doc.get("next_cursor")
            if not isinstance(next_cursor, str) or not next_cursor:
                break
            cursor = next_cursor
        return tuple(collected)

    def _attempt_from_entry(self, entry: dict[str, Any]) -> AttemptSummary:
        """Map one contract AttemptSummary entry to a domain summary."""
        try:
            attempt_id_raw = entry.get("attempt_id")
            if not isinstance(attempt_id_raw, str) or not attempt_id_raw:
                raise ValueError("attempt_id must be a non-empty string")
            finished_raw = entry.get("finished_at")
            finished = finished_raw is not None
            attention_raw = entry.get("attention_required", False)
            attention = attention_raw is True
            sealed_raw = entry.get("sealed", False)
            sealed = sealed_raw is True
            return AttemptSummary(
                attempt_id=attempt_id_raw,
                finished=finished,
                attention_required=attention,
                sealed=sealed,
            )
        except Exception as exc:
            raise HostError(
                "unavailable", f"attempt entry is unreadable: {exc}"
            ) from exc

    def _mutate(
        self, container_id: str, operation: str, request_id: str, expect_repo: str
    ) -> None:
        """Send one contract mutation with same-id retry on ambiguity."""
        instance = self._resolve_instance(container_id)
        if instance.state != "running":
            raise HostError(
                "rejected",
                f"Worker {container_id} is stopped; "
                f"mutations are never sent to a stopped instance.",
                exit_code=1,
            )
        try:
            identity_result = contract_client.invoke(
                self._docker,
                instance,
                ["identity"],
                timeout=contract_client.timeout_for("identity", self._timeout),
            )
        except Exception as exc:
            raise _error_for_client(exc) from exc
        try:
            identity_envelope = contract_client.interpret(identity_result)
        except Exception as exc:
            raise _error_for_client(exc) from exc
        if identity_envelope.get("ok") is not True:
            _raise_for_envelope(identity_envelope, identity_result.exit_code)
        identity_doc = identity_envelope["result"]
        assert isinstance(identity_doc, dict)
        try:
            contract_client.ensure_mutation_allowed(identity_doc, None)
        except contract_client.ClientError as exc:
            raise HostError(
                "incompatible", str(exc) or "mutation not allowed", exit_code=3
            ) from exc
        argv = [operation, "--request-id", request_id, "--expect-repo", expect_repo]
        try:
            _exec_result, envelope = contract_client.invoke_mutation_with_retry(
                self._docker,
                instance,
                argv,
                request_id,
                timeout=contract_client.timeout_for(operation, self._timeout),
            )
        except contract_client.AmbiguousMutationError as exc:
            raise HostError(
                "unavailable",
                f"ambiguous outcome for {request_id}: {exc}",
                exit_code=exc.exit_code,
            ) from exc
        except Exception as exc:
            raise _error_for_client(exc) from exc
        if envelope.get("ok") is not True:
            _raise_for_envelope(envelope, 1)
