"""Scenario verdicts of the `realhost` judge over an evidence directory.

Each test writes the files the recorder leaves for one scenario (window,
``docker events`` capture, Operation log export, ``agentfleet --json``
reads, tracker events) and asserts the judge's verdict, so the expected
sequences of #12 are checked without a real Docker host.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from acceptance.evidence import load_evidence, scenario_directories
from acceptance.scenarios import SCENARIOS, WORKER_A, WORKER_B, WORKER_S, judge_scenario

LABEL = "io.github.lbacik.agent-operator.instance"
T0 = datetime(2026, 12, 4, 10, 0, tzinfo=timezone.utc)


def at(minutes: float) -> datetime:
    return T0 + timedelta(minutes=minutes)


def iso(minutes: float) -> str:
    return at(minutes).isoformat().replace("+00:00", "Z")


class ScenarioDir:
    """Builds one scenario's evidence directory in the recorder's layout."""

    def __init__(self, root: Path, name: str) -> None:
        self.path = root / name
        self.path.mkdir(parents=True)
        self.events: list[str] = []
        self.operations: list[dict[str, Any]] = []
        self.contracts: dict[str, tuple[dict[str, Any], list[dict[str, Any]]]] = {}
        self.tracker: list[dict[str, Any]] = []
        self.panel: str | None = None

    def event(self, worker: str, action: str, minutes: float) -> None:
        nanos = int(at(minutes).timestamp() * 1_000_000_000)
        self.events.append(
            json.dumps(
                {
                    "Type": "container",
                    "Action": action,
                    "Actor": {"ID": f"id-{worker}", "Attributes": {LABEL: worker}},
                    "time": nanos // 1_000_000_000,
                    "timeNano": nanos,
                }
            )
        )

    def entry(
        self, op: str, worker: str, action: str, outcome: str, minutes: float, **reason: object
    ) -> None:
        self.operations.append(
            {
                "seq": len(self.operations) + 1,
                "recorded_at": at(minutes).isoformat(),
                "operation_id": op,
                "source": "run",
                "worker_name": worker,
                "action": action,
                "reason": dict(reason),
                "outcome": outcome,
            }
        )

    def contract(
        self,
        worker: str,
        commands: list[tuple[str, str, float, float]],
        attempts: list[tuple[str, float, float | None, str]] = [],
        intake: str = "closed",
    ) -> None:
        records = [
            {
                "request_id": request_id,
                "sequence": index,
                "kind": kind,
                "arguments": {},
                "repository": "lbacik/coding-agent-sandbox",
                "acknowledgement": "completed",
                "detail": "",
                "created_at": iso(created),
                "updated_at": iso(updated),
            }
            for index, (kind, request_id, created, updated) in enumerate(commands)
        ]
        status = {
            "ok": True,
            "result": {
                "instance": {"state": "paused" if intake == "closed" else "idle"},
                "intake": {"state": intake},
                "recent_commands": records,
            },
        }
        page = {
            "ok": True,
            "result": {
                "attempts": [
                    {
                        "attempt_id": attempt_id,
                        "issue": {"number": 1, "title": "x"},
                        "started_at": iso(started),
                        "finished_at": None if finished is None else iso(finished),
                        "lifecycle_state": "finished" if finished is not None else "running",
                        "outcome": None
                        if finished is None
                        else {"native": native, "reason": None, "label": native},
                        "delivery": None,
                        "attention_required": False,
                        "sealed": False,
                        "sealed_at": None,
                    }
                    for attempt_id, started, finished, native in attempts
                ],
                "next_cursor": None,
            },
        }
        self.contracts[worker] = (status, [page])

    def issue(self, repository: str, number: int, claims: int) -> None:
        self.tracker.append(
            {
                "repository": repository,
                "number": number,
                "events": [{"event": "assigned"}] * claims,
            }
        )

    def write(self, start: float = 0, end: float = 30) -> Path:
        (self.path / "window.json").write_text(
            json.dumps({"started_at": iso(start), "ended_at": iso(end)})
        )
        (self.path / "docker-events.jsonl").write_text("\n".join(self.events) + "\n")
        (self.path / "operations.json").write_text(json.dumps(self.operations))
        contract_dir = self.path / "contract"
        contract_dir.mkdir()
        for worker, (status, pages) in self.contracts.items():
            (contract_dir / f"{worker}.status.json").write_text(json.dumps(status))
            (contract_dir / f"{worker}.attempts.json").write_text(json.dumps(pages))
        (self.path / "tracker.json").write_text(json.dumps(self.tracker))
        if self.panel is not None:
            (self.path / "second-instance.html").write_text(self.panel)
        return self.path


def rotation(root: Path, *, stop_minute: float = 12) -> ScenarioDir:
    """A passing rotation: idle A drained, B started on its fixture issue."""
    s = ScenarioDir(root, "1-rotation-probe")
    s.entry("p1", WORKER_B, "probe", "counted", 1, count=1)
    s.entry(
        "op",
        WORKER_A,
        "drain",
        "draining",
        2,
        successor=WORKER_B,
        kind="rotation",
        uncovered={WORKER_B: 1, WORKER_A: 0},
    )
    s.entry("op", WORKER_A, "docker-stop", "stopped", 12.5)
    s.entry("op", WORKER_B, "start", "started", 13)
    s.event(WORKER_A, "kill", stop_minute)
    s.event(WORKER_A, "die", stop_minute + 0.1)
    s.event(WORKER_A, "stop", stop_minute + 0.2)
    s.event(WORKER_B, "start", 12.8)
    s.contract(WORKER_A, [("stop", "orch-abc", 2, 11)], [])
    s.contract(WORKER_B, [], [("implement#2/1", 13.5, None, "")], intake="open")
    s.issue("lbacik/coding-agent-sandbox-b", 2, 1)
    return s


def test_every_release_scenario_of_12_has_a_verdict() -> None:
    assert list(SCENARIOS) == [
        "1-rotation-probe",
        "2a-restart-active",
        "2b-restart-paused",
        "3-stop-during-drain",
        "4-cli-hold",
        "5-second-instance",
        "6-degraded-simple-coding-agent",
    ]


def test_rotation_with_probe_leaves_a_idle_with_no_fixture_of_its_own() -> None:
    assert SCENARIOS["1-rotation-probe"].fixture_workers == (WORKER_B,)


def test_rotation_with_probe_passes(tmp_path: Path) -> None:
    evidence = load_evidence(rotation(tmp_path).write())

    assert judge_scenario("1-rotation-probe", evidence) == []


def test_unreadable_contract_of_a_never_started_worker_is_left_out(tmp_path: Path) -> None:
    s = rotation(tmp_path)
    unreadable = {
        "contract": "1.2",
        "ok": False,
        "error": {"code": "internal", "message": "the stopped volume could not be read"},
    }
    s.contracts["acceptance-s"] = (unreadable, [unreadable])

    evidence = load_evidence(s.write())

    assert "acceptance-s" not in evidence.contracts
    assert judge_scenario("1-rotation-probe", evidence) == []


def test_rotation_with_a_stopped_mid_task_fails_on_docker(tmp_path: Path) -> None:
    evidence = load_evidence(rotation(tmp_path, stop_minute=5).write())

    sources = {v.source for v in judge_scenario("1-rotation-probe", evidence)}

    assert "docker" in sources


def test_rotation_without_the_probe_entry_fails_on_operation_log(tmp_path: Path) -> None:
    s = rotation(tmp_path)
    s.operations = [entry for entry in s.operations if entry["action"] != "probe"]
    evidence = load_evidence(s.write())

    violations = judge_scenario("1-rotation-probe", evidence)

    assert [v.source for v in violations] == ["operation-log"]


def test_rotation_with_a_double_claim_fails_on_tracker(tmp_path: Path) -> None:
    s = rotation(tmp_path)
    s.issue("lbacik/coding-agent-sandbox-b", 9, 2)
    evidence = load_evidence(s.write())

    assert [v.source for v in judge_scenario("1-rotation-probe", evidence)] == ["tracker"]


def test_cli_hold_passes_when_b_is_skipped_and_never_started(tmp_path: Path) -> None:
    s = ScenarioDir(tmp_path, "4-cli-hold")
    s.entry("k1", WORKER_B, "skip", "skipped", 1, code="hold")
    s.contract(WORKER_B, [("stop", "req-cli-1", -10, -10)])
    s.issue("lbacik/coding-agent-sandbox-b", 3, 0)

    assert judge_scenario("4-cli-hold", load_evidence(s.write())) == []


def test_cli_hold_fails_when_run_starts_b(tmp_path: Path) -> None:
    s = ScenarioDir(tmp_path, "4-cli-hold")
    s.entry("k1", WORKER_B, "skip", "skipped", 1, code="hold")
    s.entry("st", WORKER_B, "start", "started", 2)
    s.event(WORKER_B, "start", 2)
    s.contract(WORKER_B, [("stop", "req-cli-1", -10, -10)])

    sources = sorted(v.source for v in judge_scenario("4-cli-hold", load_evidence(s.write())))

    assert sources == ["docker", "operation-log"]


def test_stop_during_drain_passes_with_resume_and_no_container_stopped(
    tmp_path: Path,
) -> None:
    s = ScenarioDir(tmp_path, "3-stop-during-drain")
    s.entry("op", WORKER_A, "drain", "draining", 1, successor=WORKER_B, kind="rotation")
    s.entry("op", WORKER_A, "resume", "resumed", 3)
    s.entry("op", WORKER_B, "drain", "cancelled", 3, victim=WORKER_A, cause="run-stopped")
    s.contract(
        WORKER_A,
        [("stop", "orch-1", 1, 1), ("resume", "orch-2", 3, 3)],
        [("implement#4/1", 0.5, None, "")],
        intake="open",
    )

    assert judge_scenario("3-stop-during-drain", load_evidence(s.write())) == []


def test_degraded_simple_coding_agent_fails_when_s_is_stopped(tmp_path: Path) -> None:
    s = ScenarioDir(tmp_path, "6-degraded-simple-coding-agent")
    s.entry("k", WORKER_S, "skip", "skipped", 1, code="queue-unknown")
    s.entry("o", WORKER_S, "docker_start", "", 2)
    s.entry("op", WORKER_S, "drain", "draining", 4, successor="", kind="limit")
    s.entry("op", WORKER_S, "resume", "resumed", 6)
    s.entry("op", WORKER_S, "drain", "cancelled", 6, kind="limit", cause="limit-raised")
    s.event(WORKER_S, "start", 2)
    s.event(WORKER_S, "kill", 7)
    s.contract(
        WORKER_S,
        [("stop", "orch-1", 4, 4), ("resume", "orch-2", 6, 6)],
        intake="open",
    )

    violations = judge_scenario("6-degraded-simple-coding-agent", load_evidence(s.write()))

    assert any(v.source == "docker" and "kill" in v.message for v in violations)


def test_second_instance_needs_the_read_only_panel(tmp_path: Path) -> None:
    s = ScenarioDir(tmp_path, "5-second-instance")
    s.panel = "<html><button hx-post=\"/run\">RUN</button></html>"

    violations = judge_scenario("5-second-instance", load_evidence(s.write()))

    assert {v.source for v in violations} == {"panel"}


def test_missing_evidence_file_is_reported(tmp_path: Path) -> None:
    path = rotation(tmp_path).write()
    (path / "operations.json").unlink()

    with pytest.raises(FileNotFoundError):
        load_evidence(path)


def degraded(root: Path, *, already_open: bool) -> ScenarioDir:
    """Scenario 6 evidence; with ``already_open`` S answered `rejected`."""
    s = ScenarioDir(root, "6-degraded-simple-coding-agent")
    s.entry("k", WORKER_S, "skip", "skipped", 1, code="queue-unknown")
    s.entry("o", WORKER_S, "docker_start", "", 2)
    s.entry("op", WORKER_S, "drain", "draining", 4, successor="", kind="limit")
    resume_reason: dict[str, object] = {"already_open": True} if already_open else {}
    s.entry("op", WORKER_S, "resume", "resumed", 6, **resume_reason)
    s.entry("op", WORKER_S, "drain", "cancelled", 6, kind="limit", cause="limit-raised")
    s.event(WORKER_S, "start", 2)
    commands: list[tuple[str, str, float, float]] = [("stop", "orch-1", 4, 4)]
    if not already_open:
        commands.append(("resume", "orch-2", 6, 6))
    s.contract(WORKER_S, commands, intake="open")
    return s


def test_degraded_simple_coding_agent_passes_with_its_resume(tmp_path: Path) -> None:
    evidence = load_evidence(degraded(tmp_path, already_open=False).write())

    assert judge_scenario("6-degraded-simple-coding-agent", evidence) == []


def test_degraded_simple_coding_agent_accepts_resume_rejected_on_open_intake(
    tmp_path: Path,
) -> None:
    evidence = load_evidence(degraded(tmp_path, already_open=True).write())

    assert judge_scenario("6-degraded-simple-coding-agent", evidence) == []


def test_scenario_directories_resolve_across_runs_with_the_rerun_winning(
    tmp_path: Path,
) -> None:
    first = tmp_path / "run-1"
    rerun = tmp_path / "run-2"
    for name in ("1-rotation-probe", "4-cli-hold"):
        (first / name).mkdir(parents=True)
    (rerun / "1-rotation-probe").mkdir(parents=True)

    found = scenario_directories([first, rerun])

    assert found == {
        "1-rotation-probe": rerun / "1-rotation-probe",
        "4-cli-hold": first / "4-cli-hold",
    }
