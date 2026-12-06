"""Evidence of one acceptance scenario, as the recorder leaves it on disk.

Layout of ``<run dir>/<scenario>/``:

- ``window.json``: ``started_at`` and ``ended_at`` of the scenario window;
- ``docker-events.jsonl``: ``docker events --format '{{json .}}'`` lines;
- ``operations.json``: the Operation log export for the window;
- ``contract/<worker>.status.json``: ``agentfleet status --json``;
- ``contract/<worker>.attempts.json``: the ``agentfleet attempts list
  --json`` pages, as a JSON list;
- ``tracker.json``: per fixture issue, its repository, number and events;
- ``second-instance.html`` (scenario 5 only): the second Orchestrator's page.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from acceptance.judge import (
    DockerEvent,
    TrackerIssue,
    WorkerContract,
    contract_from_documents,
    count_claims,
    parse_docker_events,
    parse_time,
)

WINDOW_FILE = "window.json"
EVENTS_FILE = "docker-events.jsonl"
OPERATIONS_FILE = "operations.json"
CONTRACT_DIR = "contract"
TRACKER_FILE = "tracker.json"
PANEL_FILE = "second-instance.html"

STATUS_SUFFIX = ".status.json"
ATTEMPTS_SUFFIX = ".attempts.json"


@dataclass(frozen=True)
class Evidence:
    """Everything the judge reads for one scenario."""

    started_at: datetime
    ended_at: datetime
    events: tuple[DockerEvent, ...]
    operations: tuple[dict[str, Any], ...]
    contracts: dict[str, WorkerContract]
    tracker: tuple[TrackerIssue, ...]
    panel_html: str | None


def _read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def load_contracts(directory: Path) -> dict[str, WorkerContract]:
    """Read every Worker's ``status`` and ``attempts list`` captures.

    A Worker whose ``status`` capture is an error envelope is left out, as
    the recorder warned (a never-started simple-coding-agent has no
    readable Offline Read). The checks then treat it as a Worker with no
    contract evidence: a ``docker stop`` of it is still a violation.
    """
    contracts: dict[str, WorkerContract] = {}
    if not directory.is_dir():
        return contracts
    for status_path in sorted(directory.glob(f"*{STATUS_SUFFIX}")):
        worker = status_path.name[: -len(STATUS_SUFFIX)]
        status = _read_json(status_path)
        if status.get("ok") is False:
            continue
        attempts_path = directory / f"{worker}{ATTEMPTS_SUFFIX}"
        pages = _read_json(attempts_path) if attempts_path.exists() else []
        contracts[worker] = contract_from_documents(worker, status, pages)
    return contracts


def scenario_directories(run_dirs: Iterable[Path]) -> dict[str, Path]:
    """Map each recorded scenario to its directory across runs.

    A scenario rerun under a later run id wins over the earlier recording,
    so a rerun of one scenario needs no repeat of the whole run.
    """
    found: dict[str, Path] = {}
    for run_dir in run_dirs:
        for directory in sorted(run_dir.iterdir()):
            if directory.is_dir():
                found[directory.name] = directory
    return found


def load_evidence(directory: Path) -> Evidence:
    """Load one scenario's evidence; a missing required file raises."""
    window = _read_json(directory / WINDOW_FILE)
    lines = (directory / EVENTS_FILE).read_text(encoding="utf-8").splitlines()
    operations = _read_json(directory / OPERATIONS_FILE)
    tracker = _read_json(directory / TRACKER_FILE)
    panel_path = directory / PANEL_FILE
    return Evidence(
        started_at=parse_time(window["started_at"]),
        ended_at=parse_time(window["ended_at"]),
        events=tuple(parse_docker_events(lines)),
        operations=tuple(operations),
        contracts=load_contracts(directory / CONTRACT_DIR),
        tracker=tuple(
            TrackerIssue(
                repository=str(issue["repository"]),
                number=int(issue["number"]),
                claims=count_claims(issue.get("events") or []),
            )
            for issue in tracker
        ),
        panel_html=panel_path.read_text(encoding="utf-8") if panel_path.exists() else None,
    )
