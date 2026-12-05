"""Operation log: persisted, structured record of Operations and observations.

Every entry keeps structured fields (time, operation id, source, Worker
name, action, reason, outcome). Human-readable text is rendered from those
fields and never stored as the only record. Entries sharing one operation
id belong to one Operation and are shown grouped.
"""

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Literal

OperationSource = Literal["run", "operator", "observed"]

RETENTION_DAYS = 30

Clock = Callable[[], datetime]


def utcnow() -> datetime:
    """Return the current UTC time with timezone info."""
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class OperationEntry:
    """One structured Operation log entry."""

    seq: int
    recorded_at: datetime
    operation_id: str
    source: OperationSource
    worker_name: str
    action: str
    reason: dict[str, Any]
    outcome: str

    def to_dict(self) -> dict[str, Any]:
        """Return the machine-readable form with all structured fields."""
        return {
            "seq": self.seq,
            "recorded_at": self.recorded_at.isoformat(),
            "operation_id": self.operation_id,
            "source": self.source,
            "worker_name": self.worker_name,
            "action": self.action,
            "reason": dict(self.reason),
            "outcome": self.outcome,
        }


@dataclass(frozen=True)
class OperationGroup:
    """Entries sharing one operation id, in recorded order."""

    operation_id: str
    entries: tuple[OperationEntry, ...]


def group_by_operation(entries: Sequence[OperationEntry]) -> list[OperationGroup]:
    """Group entries by operation id, preserving first-seen order."""
    order: list[str] = []
    buckets: dict[str, list[OperationEntry]] = {}
    for entry in entries:
        if entry.operation_id not in buckets:
            buckets[entry.operation_id] = []
            order.append(entry.operation_id)
        buckets[entry.operation_id].append(entry)
    return [
        OperationGroup(operation_id=op_id, entries=tuple(buckets[op_id])) for op_id in order
    ]


def _format_bool(value: object) -> str:
    if value is True:
        return "on"
    if value is False:
        return "off"
    return str(value)


def _format_uncovered_detail(
    reason: dict[str, Any], successor: str, worker: str
) -> str | None:
    """Render Uncovered Demand counts from structured fields, if present."""
    uncovered = reason.get("uncovered")
    if not isinstance(uncovered, dict) or not uncovered:
        return None
    ordered: list[str] = []
    if isinstance(successor, str) and successor and successor in uncovered:
        ordered.append(successor)
    if worker not in ordered and worker in uncovered:
        ordered.append(worker)
    for key in uncovered:
        if key not in ordered:
            ordered.append(key)
    parts: list[str] = []
    for name in ordered:
        value = uncovered[name]
        if value is None:
            parts.append(f"{name}: Uncovered Demand unknown")
        else:
            parts.append(f"{name}: Uncovered Demand {value}")
    return "; ".join(parts)


def format_entry_text(entry: OperationEntry) -> str:
    """Render human-readable text from the entry's structured fields."""
    when = entry.recorded_at.isoformat()
    worker = entry.worker_name if entry.worker_name else "global"
    reason = entry.reason
    if entry.source == "operator":
        if entry.action == "selection":
            return (
                f"{when} operator set Selection of {worker}"
                f" from {_format_bool(reason.get('old'))}"
                f" to {_format_bool(reason.get('new'))} ({entry.outcome})"
            )
        if entry.action == "priority":
            return (
                f"{when} operator set Priority of {worker}"
                f" from {reason.get('old')} to {reason.get('new')} ({entry.outcome})"
            )
        if entry.action == "running_limit":
            return (
                f"{when} operator set Running limit"
                f" from {reason.get('old')} to {reason.get('new')} ({entry.outcome})"
            )
        if entry.action == "forget":
            return (
                f"{when} operator forgot {worker}"
                f" (was selected={_format_bool(reason.get('old_selected'))},"
                f" priority={reason.get('old_priority')}) ({entry.outcome})"
            )
        if entry.action == "run":
            return (
                f"{when} operator set RUN"
                f" from {_format_bool(reason.get('old'))}"
                f" to {_format_bool(reason.get('new'))} ({entry.outcome})"
            )
        if entry.action == "clear-backoff":
            return f"{when} operator cleared backoff of {worker} ({entry.outcome})"
        return (
            f"{when} operator {entry.action} of {worker}"
            f" {reason} ({entry.outcome})"
        )
    if entry.source == "observed":
        if entry.action == "appeared":
            container = str(reason.get("container_id", ""))
            engine = str(reason.get("engine", ""))
            extra = f" container {container} engine {engine}".rstrip()
            return f"{when} observed Worker {worker} appeared ({extra})".rstrip() + (
                f" ({entry.outcome})" if entry.outcome else ""
            )
        if entry.action == "missing":
            return f"{when} observed Worker {worker} went missing ({entry.outcome})"
        if entry.action == "duplicate":
            ids = reason.get("container_ids", [])
            joined = ", ".join(str(item) for item in ids) if isinstance(ids, list) else str(ids)
            return (
                f"{when} observed Worker {worker} became duplicate"
                f" ({joined}) ({entry.outcome})"
            )
        if entry.action == "docker_start":
            return f"{when} observed Worker {worker} started manually ({entry.outcome})"
        if entry.action == "docker_stop":
            return f"{when} observed Worker {worker} stopped manually ({entry.outcome})"
        return f"{when} observed Worker {worker} {entry.action} ({entry.outcome})"
    if entry.source == "run" and entry.action == "probe":
        container = str(reason.get("container_id", ""))
        if entry.outcome == "counted":
            count = reason.get("count", "?")
            complete = reason.get("complete", True)
            if complete:
                return (
                    f"{when} run probed Worker {worker}"
                    f" (container {container}): counted {count} items (counted)"
                )
            return (
                f"{when} run probed Worker {worker}"
                f" (container {container}): counted \u2265{count} items (counted)"
            )
        if entry.outcome == "unsupported":
            return (
                f"{when} run probed Worker {worker}"
                f" (container {container}): probe {entry.outcome} ({entry.outcome})"
            )
        queue_reason = str(reason.get("reason", entry.outcome))
        detail = reason.get("detail")
        if detail:
            queue_reason = f"{queue_reason}; detail: {detail}"
        return (
            f"{when} run probed Worker {worker}"
            f" (container {container}): probe {entry.outcome} "
            f"(reason: {queue_reason}) ({entry.outcome})"
        )
    if entry.source == "run":
        if entry.action == "start":
            uncovered = reason.get("uncovered", "?")
            queue = reason.get("queue", "?")
            if entry.outcome == "failed":
                error = reason.get("error", "?")
                code = reason.get("exit_code", "?")
                return (
                    f"{when} run failed to start Worker {worker}"
                    f" with {uncovered} uncovered items"
                    f" (queue {queue}): {error} (exit {code}) ({entry.outcome})"
                )
            return (
                f"{when} run started Worker {worker}"
                f" with {uncovered} uncovered items"
                f" (queue {queue}) ({entry.outcome})"
            )
        if entry.action == "incompatible":
            error = reason.get("error", "?")
            code = reason.get("exit_code", "?")
            return (
                f"{when} run found Worker {worker} incompatible:"
                f" {error} (exit {code}) ({entry.outcome})"
            )
        if entry.action == "exit":
            error = reason.get("error", "?")
            code = reason.get("exit_code", "?")
            return (
                f"{when} run Worker {worker} exited early:"
                f" {error} (exit {code}) ({entry.outcome})"
            )
        if entry.action == "backoff":
            if entry.outcome == "cleared":
                return (
                    f"{when} run cleared backoff of Worker {worker}"
                    f" after a long run ({entry.outcome})"
                )
            return (
                f"{when} run backed off Worker {worker}"
                f" {reason} ({entry.outcome})"
            )
        if entry.action == "skip":
            code = str(reason.get("code", "skipped"))
            detail = reason.get("detail")
            if detail:
                code = f"{code} (detail: {detail})"
            return f"{when} run skipped Worker {worker}: {code} ({entry.outcome})"
        if entry.action == "docker-unreadable":
            return f"{when} run could not read Docker state: docker-unreadable ({entry.outcome})"
        if entry.action == "drain":
            successor = reason.get("successor", "?")
            request_id = reason.get("request_id", "?")
            cause = reason.get("cause")
            kind = reason.get("kind", "rotation")
            successor_text = successor if isinstance(successor, str) else "?"
            detail = _format_uncovered_detail(reason, successor_text, worker)
            if kind == "limit":
                base = (
                    f"{when} run drained Worker {worker}"
                    f" to meet Running limit (request {request_id})"
                )
                if detail is not None:
                    base = f"{base}: {detail}"
                if cause is not None:
                    return f"{base} cancelled ({cause}) ({entry.outcome})"
                return f"{base} ({entry.outcome})"
            if kind == "preemption":
                base = (
                    f"{when} run preempted Worker {worker}"
                    f" for {successor} (request {request_id})"
                )
                if detail is not None:
                    base = f"{base}: {detail}"
                if cause is not None:
                    return f"{base} cancelled ({cause}) ({entry.outcome})"
                return f"{base} ({entry.outcome})"
            base = (
                f"{when} run drained Worker {worker}"
                f" for {successor} (rotation, request {request_id})"
            )
            if detail is not None:
                base = f"{base}: {detail}"
            if cause is not None:
                return f"{base} cancelled ({cause}) ({entry.outcome})"
            return f"{base} ({entry.outcome})"
        if entry.action == "docker-stop":
            container_id = reason.get("container_id", "?")
            return (
                f"{when} run Docker-stopped Worker {worker}"
                f" (container {container_id}) ({entry.outcome})"
            )
        if entry.action == "resume":
            container_id = reason.get("container_id", "?")
            if reason.get("already_open"):
                return (
                    f"{when} run resumed Worker {worker}"
                    f" (container {container_id} already open)"
                    f" ({entry.outcome})"
                )
            return (
                f"{when} run resumed Worker {worker}"
                f" (container {container_id}) ({entry.outcome})"
            )
        return (
            f"{when} run {entry.action} of {worker}"
            f" {reason} ({entry.outcome})"
        )
    return (
        f"{when} {entry.source} {entry.action} of {worker}"
        f" {reason} ({entry.outcome})"
    )
