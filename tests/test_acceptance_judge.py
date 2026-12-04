"""Checks of the `realhost` judge over captured evidence.

The judge decides a release from four sources. These tests feed it small,
hand-written evidence (``docker events`` lines, contract envelopes, tracker
events and an Operation log export) and assert only the violations it
reports, so the judge itself is verified without a real Docker host.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from acceptance.judge import (
    Step,
    TrackerIssue,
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
    contract_from_documents,
    count_claims,
    parse_docker_events,
)

LABEL = "io.github.lbacik.agent-operator.instance"


def _ts(minute: int, second: int = 0) -> str:
    return f"2026-12-04T10:{minute:02d}:{second:02d}Z"


def _moment(minute: int, second: int = 0) -> datetime:
    return datetime(2026, 12, 4, 10, minute, second, tzinfo=timezone.utc)


def _event(worker: str | None, action: str, minute: int, second: int = 0) -> str:
    attributes: dict[str, str] = {"name": f"acceptance-{worker or 'probe'}-1"}
    if worker is not None:
        attributes[LABEL] = worker
    nanos = int(_moment(minute, second).timestamp()) * 1_000_000_000
    return json.dumps(
        {
            "Type": "container",
            "Action": action,
            "Actor": {"ID": f"id-{worker}", "Attributes": attributes},
            "time": nanos // 1_000_000_000,
            "timeNano": nanos,
        }
    )


def _command(
    kind: str,
    request_id: str,
    created: int,
    updated: int,
    acknowledgement: str = "completed",
    sequence: int = 1,
) -> dict[str, Any]:
    return {
        "request_id": request_id,
        "sequence": sequence,
        "kind": kind,
        "arguments": {},
        "repository": "lbacik/coding-agent-sandbox",
        "acknowledgement": acknowledgement,
        "detail": "",
        "created_at": _ts(created),
        "updated_at": _ts(updated),
    }


def _attempt(
    attempt_id: str,
    started: int,
    finished: int | None,
    *,
    native: str = "delivered",
    attention: bool = False,
    lifecycle: str = "finished",
) -> dict[str, Any]:
    return {
        "attempt_id": attempt_id,
        "issue": {"number": 7, "title": "Append a line"},
        "started_at": _ts(started),
        "finished_at": None if finished is None else _ts(finished),
        "lifecycle_state": lifecycle,
        "outcome": None
        if finished is None
        else {"native": native, "reason": None, "label": native},
        "delivery": None,
        "attention_required": attention,
        "sealed": False,
        "sealed_at": None,
    }


def _contract(
    worker: str,
    commands: list[dict[str, Any]],
    attempts: list[dict[str, Any]],
    *,
    intake: str = "closed",
    state: str = "paused",
) -> WorkerContract:
    status = {
        "contract": "1.3",
        "ok": True,
        "result": {
            "instance": {"state": state},
            "intake": {"state": intake, "pending_stop": None},
            "current_attempt": None,
            "last_finished": None,
            "recent_commands": commands,
        },
    }
    listing = {
        "contract": "1.3",
        "ok": True,
        "result": {"attempts": attempts, "next_cursor": None},
    }
    return contract_from_documents(worker, status, [listing])


def _entry(
    operation_id: str,
    worker: str,
    action: str,
    outcome: str,
    minute: int,
    second: int = 0,
    **reason: object,
) -> dict[str, Any]:
    return {
        "seq": 0,
        "recorded_at": _moment(minute, second).isoformat(),
        "operation_id": operation_id,
        "source": "run",
        "worker_name": worker,
        "action": action,
        "reason": dict(reason),
        "outcome": outcome,
    }


# docker events ----------------------------------------------------------


def test_parse_docker_events_keeps_only_worker_container_events() -> None:
    lines = [
        _event("acceptance-a", "start", 1),
        _event(None, "start", 2),  # a Probe container: no discovery label
        "",
        json.dumps({"Type": "network", "Action": "connect", "Actor": {}}),
        _event("acceptance-a", "exec_start: agentctl status", 3),
    ]

    events = parse_docker_events(lines)

    assert [(e.worker, e.action, e.at) for e in events] == [
        ("acceptance-a", "start", _moment(1)),
        ("acceptance-a", "exec_start", _moment(3)),
    ]


def test_stop_after_completed_stop_and_finished_attempt_passes() -> None:
    contract = _contract(
        "acceptance-a",
        [_command("stop", "orch-1", created=1, updated=5)],
        [_attempt("implement#7/1", started=0, finished=5)],
    )
    events = parse_docker_events(
        [_event("acceptance-a", "kill", 6), _event("acceptance-a", "stop", 6, 2)]
    )

    assert check_no_stop_before_paused(events, {"acceptance-a": contract}) == []


def test_stop_while_attempt_runs_is_a_violation() -> None:
    contract = _contract(
        "acceptance-a",
        [_command("stop", "orch-1", created=1, updated=2)],
        [_attempt("implement#7/1", started=0, finished=None, lifecycle="running")],
    )
    events = parse_docker_events([_event("acceptance-a", "kill", 3)])

    violations = check_no_stop_before_paused(events, {"acceptance-a": contract})

    assert [v.source for v in violations] == ["docker"]
    assert "implement#7/1" in violations[0].message


def test_stop_before_the_stop_command_completed_is_a_violation() -> None:
    contract = _contract(
        "acceptance-a",
        [_command("stop", "orch-1", created=1, updated=9)],
        [],
    )
    events = parse_docker_events([_event("acceptance-a", "stop", 4)])

    violations = check_no_stop_before_paused(events, {"acceptance-a": contract})

    assert len(violations) == 1
    assert "paused" in violations[0].message


def test_stop_after_a_newer_resume_is_a_violation() -> None:
    contract = _contract(
        "acceptance-a",
        [
            _command("stop", "orch-1", created=1, updated=2, sequence=1),
            _command("resume", "orch-2", created=3, updated=3, sequence=2),
        ],
        [],
        intake="open",
    )
    events = parse_docker_events([_event("acceptance-a", "kill", 4)])

    assert len(check_no_stop_before_paused(events, {"acceptance-a": contract})) == 1


def test_stop_of_worker_without_contract_evidence_is_a_violation() -> None:
    events = parse_docker_events([_event("acceptance-a", "stop", 4)])

    violations = check_no_stop_before_paused(events, {})

    assert len(violations) == 1
    assert "acceptance-a" in violations[0].message


def test_successor_started_after_predecessor_died_passes() -> None:
    operations = [
        _entry("op1", "acceptance-a", "drain", "draining", 1, successor="acceptance-b"),
        _entry("op1", "acceptance-a", "docker-stop", "stopped", 6),
        _entry("op1", "acceptance-b", "start", "started", 7),
    ]
    events = parse_docker_events(
        [
            _event("acceptance-a", "kill", 5, 50),
            _event("acceptance-a", "die", 5, 55),
            _event("acceptance-b", "start", 6, 10),
        ]
    )

    assert check_successor_after_predecessor_die(events, operations) == []


def test_successor_started_before_predecessor_died_is_a_violation() -> None:
    operations = [
        _entry("op1", "acceptance-a", "drain", "draining", 1, successor="acceptance-b"),
        _entry("op1", "acceptance-b", "start", "started", 7),
    ]
    events = parse_docker_events(
        [
            _event("acceptance-b", "start", 5),
            _event("acceptance-a", "die", 6),
        ]
    )

    violations = check_successor_after_predecessor_die(events, operations)

    assert [v.source for v in violations] == ["docker"]


def test_logged_start_without_docker_start_is_a_violation() -> None:
    operations = [
        _entry("op1", "acceptance-a", "drain", "draining", 1, successor="acceptance-b"),
        _entry("op1", "acceptance-b", "start", "started", 7),
    ]
    events = parse_docker_events([_event("acceptance-a", "die", 6)])

    violations = check_successor_after_predecessor_die(events, operations)

    assert len(violations) == 1
    assert "no docker start" in violations[0].message


def test_no_lifecycle_reports_any_stop_of_listed_workers() -> None:
    events = parse_docker_events(
        [
            _event("acceptance-a", "exec_start", 1),
            _event("acceptance-a", "kill", 2),
            _event("acceptance-b", "die", 3),
        ]
    )

    violations = check_no_lifecycle(events, ["acceptance-a"], ("kill", "stop", "die"))

    assert len(violations) == 1
    assert "acceptance-a" in violations[0].message


# contract ---------------------------------------------------------------


def test_attempts_without_interruption_or_attention_pass() -> None:
    contract = _contract(
        "acceptance-a", [], [_attempt("implement#7/1", started=1, finished=4)]
    )

    assert check_attempts([contract], since=_moment(0)) == []


def test_interrupted_attempt_is_a_violation() -> None:
    contract = _contract(
        "acceptance-a",
        [],
        [_attempt("implement#7/1", started=1, finished=4, native="interrupted")],
    )

    violations = check_attempts([contract], since=_moment(0))

    assert [v.source for v in violations] == ["contract"]
    assert "interrupted" in violations[0].message


def test_attention_required_attempt_is_a_violation() -> None:
    contract = _contract(
        "acceptance-s",
        [],
        [_attempt("2026-12-04T10:01:00Z", started=1, finished=4, attention=True)],
    )

    violations = check_attempts([contract], since=_moment(0))

    assert len(violations) == 1
    assert "attention_required" in violations[0].message


def test_attempts_finished_before_the_window_are_ignored() -> None:
    contract = _contract(
        "acceptance-a",
        [],
        [_attempt("implement#3/1", started=1, finished=2, native="interrupted")],
    )

    assert check_attempts([contract], since=_moment(5)) == []


def test_attempts_read_across_pages() -> None:
    status = {"ok": True, "result": {"intake": {"state": "open"}, "instance": {"state": "idle"}}}
    pages = [
        {"ok": True, "result": {"attempts": [_attempt("a#1/1", 1, 2)], "next_cursor": "c"}},
        {"ok": True, "result": {"attempts": [_attempt("a#2/1", 3, 4)], "next_cursor": None}},
    ]

    contract = contract_from_documents("acceptance-a", status, pages)

    assert [a.attempt_id for a in contract.attempts] == ["a#1/1", "a#2/1"]


def test_intake_owner_matches_newest_stop_or_resume() -> None:
    contract = _contract(
        "acceptance-a",
        [
            _command("stop", "orch-1", created=1, updated=2, sequence=1),
            _command("next_issue", "req-x", created=3, updated=3, sequence=2),
        ],
        [],
    )

    assert check_intake_owner(contract, kind="stop", orch=True) == []
    assert len(check_intake_owner(contract, kind="resume", orch=True)) == 1
    assert len(check_intake_owner(contract, kind="stop", orch=False)) == 1


def test_intake_owner_without_any_stop_or_resume_is_a_violation() -> None:
    contract = _contract("acceptance-b", [], [], intake="open", state="idle")

    violations = check_intake_owner(contract, kind="stop", orch=False)

    assert [v.source for v in violations] == ["contract"]


# tracker ----------------------------------------------------------------


def test_count_claims_counts_assignments_only() -> None:
    events = [
        {"event": "labeled"},
        {"event": "assigned"},
        {"event": "commented"},
        {"event": "unassigned"},
    ]

    assert count_claims(events) == 1


def test_issue_claimed_twice_is_a_violation() -> None:
    issues = [
        TrackerIssue("lbacik/coding-agent-sandbox", 7, claims=1),
        TrackerIssue("lbacik/coding-agent-sandbox-b", 3, claims=2),
        TrackerIssue("lbacik/simple-coding-agent-sandbox", 4, claims=0),
    ]

    violations = check_claims(issues)

    assert [v.source for v in violations] == ["tracker"]
    assert "lbacik/coding-agent-sandbox-b#3" in violations[0].message


# Operation log ----------------------------------------------------------


def test_operation_found_as_ordered_steps_sharing_one_operation_id() -> None:
    operations = [
        _entry("probe1", "acceptance-b", "probe", "counted", 0, count=1),
        _entry("op1", "acceptance-a", "drain", "draining", 1, successor="acceptance-b", kind="rotation"),
        _entry("op1", "acceptance-a", "docker-stop", "stopped", 6),
        _entry("op1", "acceptance-b", "start", "started", 7),
    ]

    steps = [
        Step("acceptance-a", "drain", "draining", {"kind": "rotation", "successor": "acceptance-b"}),
        Step("acceptance-a", "docker-stop", "stopped"),
        Step("acceptance-b", "start", "started"),
    ]

    assert check_operation(operations, steps) == []


def test_operation_split_across_operation_ids_is_a_violation() -> None:
    operations = [
        _entry("op1", "acceptance-a", "drain", "draining", 1, successor="acceptance-b"),
        _entry("op2", "acceptance-b", "start", "started", 7),
    ]

    violations = check_operation(
        operations,
        [Step("acceptance-a", "drain", "draining"), Step("acceptance-b", "start", "started")],
    )

    assert [v.source for v in violations] == ["operation-log"]


def test_operation_steps_out_of_order_are_a_violation() -> None:
    operations = [
        _entry("op1", "acceptance-b", "start", "started", 1),
        _entry("op1", "acceptance-a", "docker-stop", "stopped", 2),
    ]

    violations = check_operation(
        operations,
        [Step("acceptance-a", "docker-stop", "stopped"), Step("acceptance-b", "start", "started")],
    )

    assert len(violations) == 1


def test_not_logged_reports_a_matching_entry() -> None:
    operations = [_entry("op1", "acceptance-b", "skip", "skipped", 1, code="hold")]

    assert check_not_logged(operations, Step("acceptance-b", "start")) == []
    assert len(check_not_logged(operations, Step("acceptance-b", "skip"))) == 1


# panel ------------------------------------------------------------------


def test_read_only_panel_needs_banner_and_disabled_run_switch() -> None:
    banner = (
        '<p class="banner" role="alert">Read-only: another Orchestrator holds'
        " the state lock for this state directory. Controls are disabled.</p>"
    )
    disabled = '<button type="button" hx-post="/run" hx-vals=\'{"run": "on"}\' disabled>STOPPED</button>'
    enabled = '<button type="button" hx-post="/run" hx-vals=\'{"run": "on"}\'>STOPPED</button>'

    assert check_read_only_panel(banner + disabled) == []
    assert len(check_read_only_panel(enabled)) == 2
    assert len(check_read_only_panel(banner + enabled)) == 1
