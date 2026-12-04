"""The release acceptance judge: invariant checks over captured evidence.

Every check is a pure function from evidence to a list of violations; an
empty list is a pass. The evidence comes from four sources (see #12):

1. the Operation log export, written by the program under test;
2. ``docker events`` over the scenario window;
3. contract ``status`` and ``attempts list`` envelopes read with
   ``agentfleet --json``;
4. the tracker's issue events.

Sources 2-4 are independent of the Orchestrator, so a release can't pass on
the word of the program under test alone. The Operation log is used only to
check the expected Operation sequence and to pair a Drain's predecessor
with its successor; the ordering itself is always taken from Docker.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Literal

WORKER_LABEL = "io.github.lbacik.agent-operator.instance"
"""The contract discovery label carrying the Worker name."""

ORCH_PREFIX = "orch-"
"""Request id prefix of every contract command RUN sends."""

ViolationSource = Literal["operation-log", "docker", "contract", "tracker", "panel"]


@dataclass(frozen=True)
class Violation:
    """One failed invariant, with the evidence source that shows it."""

    source: ViolationSource
    message: str


def parse_time(value: object) -> datetime:
    """Parse an ISO time (``Z`` or offset) into an aware UTC datetime."""
    if not isinstance(value, str) or not value:
        raise ValueError(f"not a timestamp: {value!r}")
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    moment = datetime.fromisoformat(text)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc)


def _optional_time(value: object) -> datetime | None:
    return None if value is None else parse_time(value)


def _result(document: Mapping[str, Any]) -> Mapping[str, Any]:
    """Return a producer envelope's ``result``, or the document itself."""
    if "ok" in document:
        if document.get("ok") is not True:
            raise ValueError(f"producer envelope is not ok: {document.get('error')!r}")
        result = document.get("result")
        if not isinstance(result, Mapping):
            raise ValueError("producer envelope has no result document")
        return result
    return document


# docker events ----------------------------------------------------------


@dataclass(frozen=True)
class DockerEvent:
    """One container event of a Worker, from ``docker events``."""

    at: datetime
    worker: str
    action: str
    container_id: str


def parse_docker_events(lines: Iterable[str]) -> list[DockerEvent]:
    """Parse ``docker events --format '{{json .}}'`` lines of Workers.

    Only container events carrying the Worker discovery label are kept, so
    Probe and Offline Read containers (which carry no discovery labels) are
    left out. An action with details (``exec_start: ...``) keeps its name.
    """
    events: list[DockerEvent] = []
    for raw in lines:
        line = raw.strip()
        if not line:
            continue
        document = json.loads(line)
        if document.get("Type") != "container":
            continue
        actor = document.get("Actor") or {}
        attributes = actor.get("Attributes") or {}
        worker = attributes.get(WORKER_LABEL)
        if not isinstance(worker, str) or not worker:
            continue
        action = str(document.get("Action", "")).split(":", 1)[0].strip()
        nanos = document.get("timeNano")
        if isinstance(nanos, int):
            seconds, remainder = divmod(nanos, 1_000_000_000)
            at = datetime.fromtimestamp(seconds, timezone.utc).replace(
                microsecond=remainder // 1000
            )
        else:
            at = datetime.fromtimestamp(int(document.get("time", 0)), timezone.utc)
        events.append(
            DockerEvent(
                at=at,
                worker=worker,
                action=action,
                container_id=str(actor.get("ID", "")),
            )
        )
    events.sort(key=lambda event: event.at)
    return events


# contract ---------------------------------------------------------------


@dataclass(frozen=True)
class ContractCommand:
    """One Operator Command from a status snapshot's ``recent_commands``."""

    kind: str
    request_id: str
    acknowledgement: str
    sequence: int
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class AttemptRecord:
    """One Attempt from ``attempts list``."""

    attempt_id: str
    issue_number: int | None
    started_at: datetime
    finished_at: datetime | None
    lifecycle_state: str
    outcome_native: str | None
    outcome_reason: str | None
    attention_required: bool


@dataclass(frozen=True)
class WorkerContract:
    """A Worker's contract state as read at the end of a scenario."""

    worker: str
    intake: str
    instance_state: str
    commands: tuple[ContractCommand, ...]
    attempts: tuple[AttemptRecord, ...]


def _command(record: Mapping[str, Any]) -> ContractCommand:
    return ContractCommand(
        kind=str(record["kind"]),
        request_id=str(record["request_id"]),
        acknowledgement=str(record["acknowledgement"]),
        sequence=int(record.get("sequence", 0)),
        created_at=parse_time(record["created_at"]),
        updated_at=parse_time(record.get("updated_at", record["created_at"])),
    )


def _attempt(entry: Mapping[str, Any]) -> AttemptRecord:
    issue = entry.get("issue")
    number = issue.get("number") if isinstance(issue, Mapping) else None
    outcome = entry.get("outcome")
    native = outcome.get("native") if isinstance(outcome, Mapping) else None
    reason = outcome.get("reason") if isinstance(outcome, Mapping) else None
    return AttemptRecord(
        attempt_id=str(entry["attempt_id"]),
        issue_number=number if isinstance(number, int) else None,
        started_at=parse_time(entry["started_at"]),
        finished_at=_optional_time(entry.get("finished_at")),
        lifecycle_state=str(entry.get("lifecycle_state", "")),
        outcome_native=native if isinstance(native, str) else None,
        outcome_reason=reason if isinstance(reason, str) else None,
        attention_required=entry.get("attention_required") is True,
    )


def contract_from_documents(
    worker: str,
    status: Mapping[str, Any],
    attempt_pages: Sequence[Mapping[str, Any]],
) -> WorkerContract:
    """Build a Worker's contract state from ``agentfleet --json`` output.

    ``status`` is the ``status`` envelope (or its result document) and
    ``attempt_pages`` the ``attempts list`` pages in the order they were read.
    """
    snapshot = _result(status)
    intake = snapshot.get("intake") or {}
    instance = snapshot.get("instance") or {}
    commands = tuple(_command(record) for record in snapshot.get("recent_commands") or [])
    attempts: list[AttemptRecord] = []
    for page in attempt_pages:
        attempts.extend(_attempt(entry) for entry in _result(page).get("attempts") or [])
    return WorkerContract(
        worker=worker,
        intake=str(intake.get("state", "")),
        instance_state=str(instance.get("state", "")),
        commands=commands,
        attempts=tuple(attempts),
    )


def _newest_stop_or_resume(
    commands: Iterable[ContractCommand], before: datetime | None = None
) -> ContractCommand | None:
    """Return the newest ``stop``/``resume``, optionally created before a time."""
    candidates = [
        command
        for command in commands
        if command.kind in ("stop", "resume")
        and (before is None or command.created_at <= before)
    ]
    if not candidates:
        return None
    return max(candidates, key=lambda command: (command.created_at, command.sequence))


def _attempt_running_at(
    attempts: Iterable[AttemptRecord], moment: datetime
) -> AttemptRecord | None:
    for attempt in attempts:
        if attempt.started_at <= moment and (
            attempt.finished_at is None or attempt.finished_at > moment
        ):
            return attempt
    return None


def check_no_stop_before_paused(
    events: Sequence[DockerEvent], contracts: Mapping[str, WorkerContract]
) -> list[Violation]:
    """No ``stop``/``kill`` of a Worker before it reached ``paused``.

    ``paused`` is read from the Worker itself: at the moment of the Docker
    event, the newest ``stop``/``resume`` must be a ``stop`` that was already
    ``completed`` (Intake closed and drained), and no Attempt may be running.
    """
    violations: list[Violation] = []
    for event in events:
        if event.action not in ("stop", "kill"):
            continue
        contract = contracts.get(event.worker)
        if contract is None:
            violations.append(
                Violation(
                    "docker",
                    f"{event.action} of {event.worker} at {event.at.isoformat()}"
                    " has no contract evidence to show it was paused",
                )
            )
            continue
        running = _attempt_running_at(contract.attempts, event.at)
        if running is not None:
            violations.append(
                Violation(
                    "docker",
                    f"{event.action} of {event.worker} at {event.at.isoformat()}"
                    f" while Attempt {running.attempt_id} was running",
                )
            )
            continue
        newest = _newest_stop_or_resume(contract.commands, before=event.at)
        if (
            newest is None
            or newest.kind != "stop"
            or newest.acknowledgement != "completed"
            or newest.updated_at > event.at
        ):
            violations.append(
                Violation(
                    "docker",
                    f"{event.action} of {event.worker} at {event.at.isoformat()}"
                    " before it reached paused (no completed stop before it)",
                )
            )
    return violations


def check_no_lifecycle(
    events: Sequence[DockerEvent], workers: Iterable[str], actions: Iterable[str]
) -> list[Violation]:
    """None of the given Workers saw any of the given Docker actions."""
    watched = set(workers)
    forbidden = set(actions)
    return [
        Violation(
            "docker",
            f"unexpected {event.action} of {event.worker} at {event.at.isoformat()}",
        )
        for event in events
        if event.worker in watched and event.action in forbidden
    ]


def check_attempts(
    contracts: Iterable[WorkerContract], since: datetime
) -> list[Violation]:
    """No ``interrupted`` Attempt and no ``attention_required`` in the window.

    Attempts that finished before ``since`` belong to earlier runs and are
    left out.
    """
    violations: list[Violation] = []
    for contract in contracts:
        for attempt in contract.attempts:
            if attempt.finished_at is not None and attempt.finished_at < since:
                continue
            marks = " ".join(
                part
                for part in (
                    attempt.lifecycle_state,
                    attempt.outcome_native or "",
                    attempt.outcome_reason or "",
                )
            ).lower()
            if "interrupt" in marks:
                violations.append(
                    Violation(
                        "contract",
                        f"{contract.worker} Attempt {attempt.attempt_id} was interrupted"
                        f" ({marks.strip()})",
                    )
                )
            if attempt.attention_required:
                violations.append(
                    Violation(
                        "contract",
                        f"{contract.worker} Attempt {attempt.attempt_id} is"
                        " attention_required",
                    )
                )
    return violations


def check_intake_owner(
    contract: WorkerContract, *, kind: str, orch: bool
) -> list[Violation]:
    """The newest ``stop``/``resume`` has the given kind and owner.

    ``orch`` True expects RUN's ``orch-`` request id; False expects anyone
    else (a Hold from the CLI or agent-dashboard).
    """
    newest = _newest_stop_or_resume(contract.commands)
    owner = "RUN (orch-)" if orch else "not RUN"
    if newest is None:
        return [
            Violation(
                "contract",
                f"{contract.worker} has no stop/resume in recent_commands;"
                f" expected {kind} by {owner}",
            )
        ]
    if newest.kind != kind or newest.request_id.startswith(ORCH_PREFIX) != orch:
        return [
            Violation(
                "contract",
                f"{contract.worker} newest stop/resume is {newest.kind}"
                f" {newest.request_id}; expected {kind} by {owner}",
            )
        ]
    return []


# tracker ----------------------------------------------------------------


@dataclass(frozen=True)
class TrackerIssue:
    """One fixture issue and how many times it was claimed."""

    repository: str
    number: int
    claims: int


def count_claims(issue_events: Iterable[Mapping[str, Any]]) -> int:
    """Count Claims in an issue's events: each Claim assigns the issue.

    Both engines make a Claim visible as an assignment of the Worker's
    GitHub identity, so the count of ``assigned`` events is
    engine-independent.
    """
    return sum(1 for event in issue_events if event.get("event") == "assigned")


def check_claims(issues: Iterable[TrackerIssue]) -> list[Violation]:
    """Every fixture issue is claimed at most once."""
    return [
        Violation(
            "tracker",
            f"{issue.repository}#{issue.number} was claimed {issue.claims} times",
        )
        for issue in issues
        if issue.claims > 1
    ]


# Operation log ----------------------------------------------------------


@dataclass(frozen=True)
class Step:
    """One expected Operation log entry: Worker, action, outcome, reason."""

    worker: str
    action: str
    outcome: str | None = None
    reason: Mapping[str, object] = field(default_factory=dict)

    def matches(self, entry: Mapping[str, Any]) -> bool:
        if entry.get("worker_name") != self.worker or entry.get("action") != self.action:
            return False
        if self.outcome is not None and entry.get("outcome") != self.outcome:
            return False
        reason = entry.get("reason") or {}
        return all(reason.get(key) == value for key, value in self.reason.items())

    def describe(self) -> str:
        parts = [self.worker, self.action]
        if self.outcome is not None:
            parts.append(f"-> {self.outcome}")
        if self.reason:
            parts.append(str(dict(self.reason)))
        return " ".join(parts)


def _groups(operations: Sequence[Mapping[str, Any]]) -> list[list[Mapping[str, Any]]]:
    """Group exported entries by operation id, in recorded order."""
    order: list[str] = []
    buckets: dict[str, list[Mapping[str, Any]]] = {}
    for entry in sorted(operations, key=lambda item: (item.get("recorded_at", ""), item.get("seq", 0))):
        key = str(entry.get("operation_id", ""))
        if key not in buckets:
            buckets[key] = []
            order.append(key)
        buckets[key].append(entry)
    return [buckets[key] for key in order]


def _contains_in_order(entries: Sequence[Mapping[str, Any]], steps: Sequence[Step]) -> bool:
    position = 0
    for entry in entries:
        if position < len(steps) and steps[position].matches(entry):
            position += 1
    return position == len(steps)


def check_operation(
    operations: Sequence[Mapping[str, Any]], steps: Sequence[Step]
) -> list[Violation]:
    """Some Operation holds the steps in order under one operation id."""
    if any(_contains_in_order(group, steps) for group in _groups(operations)):
        return []
    expected = "; ".join(step.describe() for step in steps)
    return [
        Violation(
            "operation-log",
            f"no Operation with the expected steps in order: {expected}",
        )
    ]


def check_not_logged(
    operations: Sequence[Mapping[str, Any]], step: Step
) -> list[Violation]:
    """No Operation log entry matches the step."""
    return [
        Violation(
            "operation-log",
            f"unexpected entry {step.describe()} at {entry.get('recorded_at')}",
        )
        for entry in operations
        if step.matches(entry)
    ]


def check_successor_after_predecessor_die(
    events: Sequence[DockerEvent], operations: Sequence[Mapping[str, Any]]
) -> list[Violation]:
    """No successor ``start`` before the predecessor's ``die``.

    The Operation log pairs a Drain's predecessor with its successor (the
    ``drain`` and ``start`` entries of one Operation). Docker decides the
    order: the successor's first ``start`` after the Drain began must follow
    a ``die`` of the predecessor, and a logged start must show up in Docker.
    """
    violations: list[Violation] = []
    for group in _groups(operations):
        drains = [
            entry
            for entry in group
            if entry.get("action") == "drain" and entry.get("outcome") == "draining"
        ]
        starts = [
            entry
            for entry in group
            if entry.get("action") == "start" and entry.get("outcome") == "started"
        ]
        if not drains or not starts:
            continue
        predecessor = str(drains[0].get("worker_name"))
        began = parse_time(drains[0].get("recorded_at"))
        for start in starts:
            successor = str(start.get("worker_name"))
            if successor == predecessor:
                continue
            docker_start = next(
                (
                    event
                    for event in events
                    if event.worker == successor
                    and event.action == "start"
                    and event.at >= began
                ),
                None,
            )
            if docker_start is None:
                violations.append(
                    Violation(
                        "docker",
                        f"Operation log started {successor} after draining"
                        f" {predecessor}, but there is no docker start of {successor}",
                    )
                )
                continue
            died = any(
                event.worker == predecessor
                and event.action == "die"
                and began <= event.at <= docker_start.at
                for event in events
            )
            if not died:
                violations.append(
                    Violation(
                        "docker",
                        f"{successor} started at {docker_start.at.isoformat()}"
                        f" before {predecessor} died",
                    )
                )
    return violations


# panel ------------------------------------------------------------------

READ_ONLY_BANNER = "Read-only: another Orchestrator holds the state lock"
"""The banner a read-only second Orchestrator shows."""

_RUN_BUTTON = re.compile(r"<button\b[^>]*hx-post=\"/run[^>]*>", re.IGNORECASE)


def check_read_only_panel(html: str) -> list[Violation]:
    """A second Orchestrator shows the read-only banner and a disabled RUN."""
    violations: list[Violation] = []
    if READ_ONLY_BANNER not in html:
        violations.append(Violation("panel", "the read-only banner is not shown"))
    buttons = _RUN_BUTTON.findall(html)
    if not buttons or any(re.search(r"\sdisabled[\s>]", tag) is None for tag in buttons):
        violations.append(Violation("panel", "the RUN/STOP switch is not disabled"))
    return violations
