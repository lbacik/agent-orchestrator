"""The six real-host release scenarios of #12 and their verdicts.

Every scenario is judged on the common invariants (Docker, contract and
tracker, independent of the Orchestrator) plus its own expected Operation
sequence and expected Intake ownership. Scenario 2 (restart mid-rotation)
runs in two variants, one per observed state of A.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from acceptance.evidence import Evidence
from acceptance.judge import (
    Step,
    Violation,
    WorkerContract,
    check_attempts,
    check_claims,
    check_intake_owner,
    check_no_lifecycle,
    check_no_stop_before_paused,
    check_not_logged,
    check_operation,
    check_read_only_panel,
    check_successor_after_predecessor_die,
)

WORKER_A = "acceptance-a"
WORKER_B = "acceptance-b"
WORKER_S = "acceptance-s"

STOPPING_ACTIONS = ("kill", "stop", "die")
"""Docker actions that end a running container."""


@dataclass(frozen=True)
class AcceptanceWorker:
    """One acceptance Worker and the sandbox repository it works on."""

    name: str
    engine: str
    repository: str
    queue_label: str


WORKERS: dict[str, AcceptanceWorker] = {
    WORKER_A: AcceptanceWorker(
        WORKER_A, "coding-agent", "lbacik/coding-agent-sandbox", "agent:implement"
    ),
    WORKER_B: AcceptanceWorker(
        WORKER_B, "coding-agent", "lbacik/coding-agent-sandbox-b", "agent:implement"
    ),
    WORKER_S: AcceptanceWorker(
        WORKER_S,
        "simple-coding-agent",
        "lbacik/simple-coding-agent-sandbox",
        "ready-for-agent",
    ),
}
"""The acceptance Workers: separate repositories give disjoint Demand."""


Judge = Callable[[Evidence], list[Violation]]


@dataclass(frozen=True)
class Scenario:
    """One release scenario: title, Workers given fixture issues, verdict."""

    name: str
    title: str
    fixture_workers: tuple[str, ...]
    judge: Judge


def _contract(evidence: Evidence, worker: str) -> WorkerContract | None:
    return evidence.contracts.get(worker)


def _owner(evidence: Evidence, worker: str, kind: str, orch: bool) -> list[Violation]:
    contract = _contract(evidence, worker)
    if contract is None:
        return [Violation("contract", f"no contract evidence for {worker}")]
    return check_intake_owner(contract, kind=kind, orch=orch)


def _intake(evidence: Evidence, worker: str, state: str) -> list[Violation]:
    contract = _contract(evidence, worker)
    if contract is None:
        return [Violation("contract", f"no contract evidence for {worker}")]
    if contract.intake != state:
        return [
            Violation(
                "contract",
                f"{worker} Intake is {contract.intake or 'unknown'}; expected {state}",
            )
        ]
    return []


def _resumed_by_run(evidence: Evidence, worker: str) -> list[Violation]:
    """RUN reopened the Worker's Intake with an `orch-` `resume`.

    A `resume` answered `rejected` on an already open Intake counts as
    success; the Worker then stores no command, and the log says
    ``already_open``.
    """
    already_open = Step(worker, "resume", "resumed", {"already_open": True})
    if any(already_open.matches(entry) for entry in evidence.operations):
        return []
    return _owner(evidence, worker, "resume", orch=True)


def common_checks(evidence: Evidence) -> list[Violation]:
    """The invariants every scenario must keep, from independent sources."""
    return [
        *check_no_stop_before_paused(evidence.events, evidence.contracts),
        *check_successor_after_predecessor_die(evidence.events, evidence.operations),
        *check_attempts(evidence.contracts.values(), since=evidence.started_at),
        *check_claims(evidence.tracker),
    ]


def _rotation_steps(*, recovered: bool) -> list[Step]:
    drain_reason: dict[str, object] = {"successor": WORKER_B}
    if recovered:
        drain_reason["recovered"] = True
    else:
        drain_reason["kind"] = "rotation"
        drain_reason["uncovered"] = {WORKER_B: 1, WORKER_A: 0}
    return [
        Step(WORKER_A, "drain", "draining", drain_reason),
        Step(WORKER_A, "docker-stop", "stopped"),
        Step(WORKER_B, "start", "started"),
    ]


def judge_rotation_probe(evidence: Evidence) -> list[Violation]:
    """1. A drained after its last task; B, read by a Probe, starts after it."""
    return [
        *common_checks(evidence),
        *check_operation(evidence.operations, [Step(WORKER_B, "probe", "counted", {"count": 1})]),
        *check_operation(evidence.operations, _rotation_steps(recovered=False)),
        *_owner(evidence, WORKER_A, "stop", orch=True),
    ]


def judge_restart(evidence: Evidence) -> list[Violation]:
    """2. After a restart RUN recognises its Drain of A and finishes it."""
    return [
        *common_checks(evidence),
        *check_operation(evidence.operations, _rotation_steps(recovered=True)),
        *_owner(evidence, WORKER_A, "stop", orch=True),
    ]


def judge_stop_during_drain(evidence: Evidence) -> list[Violation]:
    """3. STOP cancels the Drain: A resumed, Intake open, nothing stopped."""
    steps = [
        Step(WORKER_A, "drain", "draining", {"successor": WORKER_B}),
        Step(WORKER_A, "resume", "resumed"),
        Step(WORKER_B, "drain", "cancelled", {"victim": WORKER_A, "cause": "run-stopped"}),
    ]
    return [
        *common_checks(evidence),
        *check_operation(evidence.operations, steps),
        *check_no_lifecycle(evidence.events, [WORKER_A, WORKER_B], STOPPING_ACTIONS),
        *_owner(evidence, WORKER_A, "resume", orch=True),
        *_intake(evidence, WORKER_A, "open"),
    ]


def judge_cli_hold(evidence: Evidence) -> list[Violation]:
    """4. A Hold from the CLI on stopped B: `hold` skip, B never started."""
    return [
        *common_checks(evidence),
        *check_operation(evidence.operations, [Step(WORKER_B, "skip", "skipped", {"code": "hold"})]),
        *check_not_logged(evidence.operations, Step(WORKER_B, "start")),
        *check_not_logged(evidence.operations, Step(WORKER_B, "resume")),
        *check_no_lifecycle(evidence.events, [WORKER_B], ("start",)),
        *_owner(evidence, WORKER_B, "stop", orch=False),
    ]


def judge_second_instance(evidence: Evidence) -> list[Violation]:
    """5. A second Orchestrator on the same state comes up read-only."""
    if evidence.panel_html is None:
        return [*common_checks(evidence), Violation("panel", "second-instance.html is missing")]
    return [*common_checks(evidence), *check_read_only_panel(evidence.panel_html)]


def judge_degraded_simple(evidence: Evidence) -> list[Violation]:
    """6. simple-coding-agent without `queue`: skipped, drained, resumed."""
    steps = [
        Step(WORKER_S, "drain", "draining", {"kind": "limit"}),
        Step(WORKER_S, "resume", "resumed"),
        Step(WORKER_S, "drain", "cancelled", {"kind": "limit", "cause": "limit-raised"}),
    ]
    return [
        *common_checks(evidence),
        *check_operation(
            evidence.operations, [Step(WORKER_S, "skip", "skipped", {"code": "queue-unknown"})]
        ),
        *check_operation(evidence.operations, [Step(WORKER_S, "docker_start")]),
        *check_operation(evidence.operations, steps),
        *check_no_lifecycle(evidence.events, [WORKER_S], STOPPING_ACTIONS),
        *_resumed_by_run(evidence, WORKER_S),
        *_intake(evidence, WORKER_S, "open"),
    ]


SCENARIOS: dict[str, Scenario] = {
    scenario.name: scenario
    for scenario in (
        Scenario(
            "1-rotation-probe",
            "Rotation with Probe",
            (WORKER_A, WORKER_B),
            judge_rotation_probe,
        ),
        Scenario(
            "2a-restart-active",
            "Orchestrator restart mid-rotation, A still active",
            (WORKER_A, WORKER_B),
            judge_restart,
        ),
        Scenario(
            "2b-restart-paused",
            "Orchestrator restart mid-rotation, A paused",
            (WORKER_A, WORKER_B),
            judge_restart,
        ),
        Scenario(
            "3-stop-during-drain",
            "STOP during a Drain",
            (WORKER_A, WORKER_B),
            judge_stop_during_drain,
        ),
        Scenario("4-cli-hold", "Hold from the CLI", (WORKER_B,), judge_cli_hold),
        Scenario("5-second-instance", "Second instance", (), judge_second_instance),
        Scenario(
            "6-degraded-simple-coding-agent",
            "Degraded simple-coding-agent",
            (WORKER_S,),
            judge_degraded_simple,
        ),
    )
}
"""The release gate, in runbook order."""


def judge_scenario(name: str, evidence: Evidence) -> list[Violation]:
    """Return every violation of one scenario; empty means it passed."""
    return SCENARIOS[name].judge(evidence)
