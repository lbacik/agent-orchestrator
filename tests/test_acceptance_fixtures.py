"""Pure parts of the acceptance fixture scripts and their settings, and
teardown's tracker cleanup over a faked `gh`.

Setup refuses a host with other contract Workers; teardown reports, and
never cleans up, a Worker left `needs attention`, and discards only the
branches agents opened for the run's fixture issues.
"""

from __future__ import annotations

import subprocess
from pathlib import Path
from typing import Any

import pytest

import acceptance.fixtures
import acceptance.tools
from acceptance.fixtures import (
    _cleanup_repository,
    busy_reason,
    health_label,
    foreign_instances,
    fixture_issue,
    is_fixture_branch,
    needs_attention,
    unreadable_status_reasons,
)
from acceptance.scenarios import WORKERS
from acceptance.tools import Settings, read_env_file


def _status(
    *,
    state: str = "idle",
    current: dict[str, Any] | None = None,
    last_attention: bool = False,
) -> dict[str, Any]:
    return {
        "ok": True,
        "result": {
            "instance": {"state": state},
            "intake": {"state": "open"},
            "current_attempt": current,
            "last_finished": {"attempt_id": "implement#4/1", "attention_required": last_attention},
        },
    }


def _attempts(*entries: dict[str, Any]) -> list[dict[str, Any]]:
    return [{"ok": True, "result": {"attempts": list(entries), "next_cursor": None}}]


def _attempt(attempt_id: str, *, finished: bool = True, attention: bool = False) -> dict[str, Any]:
    return {
        "attempt_id": attempt_id,
        "finished_at": "2026-12-04T10:00:00Z" if finished else None,
        "attention_required": attention,
    }


def test_healthy_idle_worker_needs_no_attention() -> None:
    assert needs_attention(_status(), _attempts(_attempt("implement#4/1")), "running") == []


def test_recovering_worker_needs_attention() -> None:
    reasons = needs_attention(_status(state="recovering"), _attempts(), "running")

    assert reasons == ["instance is recovering"]


def test_attention_required_attempt_is_reported_once() -> None:
    reasons = needs_attention(
        _status(last_attention=True),
        _attempts(_attempt("implement#4/1", attention=True)),
        "exited",
    )

    assert reasons == ["Attempt implement#4/1 is attention_required"]


def test_stopped_worker_with_unfinished_attempt_needs_attention() -> None:
    reasons = needs_attention(
        _status(state="stopped"), _attempts(_attempt("implement#5/1", finished=False)), "exited"
    )

    assert reasons == ["stopped with unfinished Attempt implement#5/1"]


def test_running_worker_with_active_attempt_is_busy_not_needs_attention() -> None:
    status = _status(state="active", current={"attempt_id": "implement#6/1"})
    attempts = _attempts(_attempt("implement#6/1", finished=False))

    assert needs_attention(status, attempts, "running") == []
    assert busy_reason(status, "running") == "Attempt implement#6/1 is active"
    assert busy_reason(_status(), "running") is None


def test_foreign_instances_lists_every_non_acceptance_worker() -> None:
    listing = {
        "version": 1,
        "instances": [
            {"name": "acceptance-a", "backend": "coding-agent", "contract": "1", "state": "exited", "duplicate": False},
            {"name": "forge-alpha", "backend": "coding-agent", "contract": "1", "state": "exited", "duplicate": False},
        ],
    }

    assert foreign_instances(listing) == ["forge-alpha"]


def test_fixture_issue_uses_the_engine_queue_label_and_names_the_run() -> None:
    issue = fixture_issue("20261204-1", "1-rotation-probe", WORKERS["acceptance-s"])

    assert issue.label == "ready-for-agent"
    assert issue.repository == "lbacik/simple-coding-agent-sandbox"
    assert "20261204-1" in issue.title and "1-rotation-probe" in issue.title
    assert "ACCEPTANCE.md" in issue.body


@pytest.mark.parametrize(
    ("branch", "expected"),
    [
        ("agent/implement/7/1-append-a-line", True),  # coding-agent
        ("agent/issue-7", True),  # simple-coding-agent
        ("agent/implement/17/1-append-a-line", False),
        ("agent/issue-71", False),
        ("feature/7", False),
        ("main", False),
    ],
)
def test_fixture_branch_matches_only_agent_branches_of_the_issue(branch: str, expected: bool) -> None:
    assert is_fixture_branch(branch, 7) is expected


def test_read_env_file_ignores_comments_and_strips_quotes(tmp_path: Path) -> None:
    path = tmp_path / ".env"
    path.write_text(
        "# comment\n\nACCEPTANCE_DOCKER_CONTEXT=orbstack\nexport GITHUB_TOKEN='abc'\nEMPTY=\n"
    )

    assert read_env_file(path) == {
        "ACCEPTANCE_DOCKER_CONTEXT": "orbstack",
        "GITHUB_TOKEN": "abc",
        "EMPTY": "",
    }


def test_settings_require_an_explicit_docker_context(tmp_path: Path) -> None:
    with pytest.raises(SystemExit, match="ACCEPTANCE_DOCKER_CONTEXT"):
        Settings.load(tmp_path / "missing.env", environ={})


def test_settings_environment_wins_over_the_env_file(tmp_path: Path) -> None:
    path = tmp_path / ".env"
    path.write_text("ACCEPTANCE_DOCKER_CONTEXT=orbstack\nORCHESTRATOR_URL=http://127.0.0.1:9000\n")

    settings = Settings.load(path, environ={"ACCEPTANCE_DOCKER_CONTEXT": "colima"})

    assert settings.docker_context == "colima"
    assert settings.orchestrator_url == "http://127.0.0.1:9000"
    assert settings.docker("ps") == ["docker", "--context", "colima", "ps"]


def test_health_label_tells_busy_from_needs_attention() -> None:
    assert health_label([]) == "ok"
    assert health_label(["busy: Attempt implement#6/1 is active"]) == "BUSY"
    assert health_label(["busy: x", "instance is recovering"]) == "NEEDS ATTENTION"


def test_teardown_dry_run_lists_fixture_branches_from_raw_gh_output(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Teardown's branch query must survive real `gh` output (see gh_lines)."""

    def fake_gh(argv: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
        joined = " ".join(argv)
        if "/pulls" in joined:
            stdout = ""
        elif "/branches" in joined:
            # What `gh api ... --jq` prints for the query teardown sends.
            query = argv[argv.index("--jq") + 1]
            stdout = (
                "main\nagent/issue-7\n"
                if query == ".[].name"
                else '{"name":"main"}\n{"name":"agent/issue-7"}\n'
            )
        elif argv[:3] == ["gh", "issue", "view"]:
            stdout = "OPEN\n"
        else:
            raise AssertionError(f"unexpected command: {joined}")
        return subprocess.CompletedProcess(argv, 0, stdout=stdout, stderr="")

    monkeypatch.setattr(acceptance.tools, "run", fake_gh)
    monkeypatch.setattr(acceptance.fixtures, "run", fake_gh)

    actions = _cleanup_repository("lbacik/sandbox", [7], dry_run=True)

    assert actions == [
        "delete branch lbacik/sandbox:agent/issue-7",
        "close issue lbacik/sandbox#7",
    ]


def test_unreadable_status_of_a_never_started_worker_does_not_block_teardown() -> None:
    """An Offline Read of a never-started simple-coding-agent fails (no instance identity)."""
    refusal = {"ok": False, "error": {"code": "internal", "message": "instance.json is missing"}}

    assert unreadable_status_reasons(refusal, "created") == []
    assert unreadable_status_reasons(refusal, "exited") == [f"status unreadable: {refusal!r}"]
    assert unreadable_status_reasons(None, "running") == ["status unreadable: None"]
