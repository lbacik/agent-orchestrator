"""Record one scenario's evidence for the judge.

    python -m acceptance.record start --run RUN --scenario NAME
    python -m acceptance.record stop --run RUN --scenario NAME

``start`` opens the scenario window and captures ``docker events`` of the
Workers in the background. ``stop`` closes the window and collects the rest
into ``runs/RUN/NAME/`` (see ``acceptance.evidence`` for the layout): the
Operation log export of the window, each Worker's ``status`` and
``attempts list`` read with ``agentfleet --json``, the fixture issues'
tracker events and, for the second-instance scenario, the second
Orchestrator's page. The directory is the evidence attached to the release.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import time
import urllib.parse
import urllib.request
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from acceptance.evidence import (
    ATTEMPTS_SUFFIX,
    CONTRACT_DIR,
    EVENTS_FILE,
    OPERATIONS_FILE,
    PANEL_FILE,
    STATUS_SUFFIX,
    TRACKER_FILE,
    WINDOW_FILE,
)
from acceptance.fixtures import FIXTURES_FILE
from acceptance.judge import WORKER_LABEL
from acceptance.scenarios import SCENARIOS, WORKERS
from acceptance.tools import RUNS_DIR, Settings, gh_lines, read_json, run, write_json

PID_FILE = "docker-events.pid"
EVENTS_ERRORS_FILE = "docker-events.err"
SECOND_INSTANCE_SCENARIO = "5-second-instance"


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _scenario_dir(run_id: str, scenario: str) -> Path:
    return RUNS_DIR / run_id / scenario


def start(settings: Settings, run_id: str, scenario: str) -> None:
    """Open the window and start the background ``docker events`` capture."""
    directory = _scenario_dir(run_id, scenario)
    if (directory / WINDOW_FILE).exists():
        raise SystemExit(
            f"{directory} already holds a recording; use a new run id for a rerun"
        )
    directory.mkdir(parents=True, exist_ok=True)
    started = _now()
    argv = settings.docker(
        "events",
        # Unix seconds: replayed from the daemon, so no event is lost while
        # the capture connects.
        "--since", f"{started.timestamp():.6f}",
        "--format", "{{json .}}",
        "--filter", "type=container",
        "--filter", f"label={WORKER_LABEL}",
    )
    with (directory / EVENTS_FILE).open("wb") as out, (
        directory / EVENTS_ERRORS_FILE
    ).open("wb") as err:
        process = subprocess.Popen(
            argv, stdin=subprocess.DEVNULL, stdout=out, stderr=err, start_new_session=True
        )
    time.sleep(1)
    if process.poll() is not None:
        raise SystemExit(
            f"docker events exited at once; see {directory / EVENTS_ERRORS_FILE}"
        )
    (directory / PID_FILE).write_text(str(process.pid))
    write_json(
        directory / WINDOW_FILE,
        {
            "scenario": scenario,
            "title": SCENARIOS[scenario].title,
            "docker_context": settings.docker_context,
            "started_at": started.isoformat(),
        },
    )
    print(f"recording {scenario} since {started.isoformat()} into {directory}")


def _stop_capture(directory: Path) -> None:
    pid_path = directory / PID_FILE
    if not pid_path.exists():
        raise SystemExit(f"no docker events capture is running for {directory}")
    pid = int(pid_path.read_text())
    try:
        os.killpg(pid, signal.SIGTERM)
    except ProcessLookupError:
        print(f"warning: docker events capture {pid} had already exited")
    pid_path.unlink()


def _export_operations(settings: Settings, started: str, ended: str) -> Any:
    query = urllib.parse.urlencode({"from": started, "to": ended})
    url = f"{settings.orchestrator_url}/operations/export?{query}"
    with urllib.request.urlopen(url, timeout=30) as response:
        return json.loads(response.read().decode("utf-8"))


def _agentfleet_json(settings: Settings, *args: str) -> Any:
    result = run(settings.agentfleet(*args, "--json"), check=False)
    try:
        return json.loads(result.stdout)
    except json.JSONDecodeError:
        return {"ok": False, "error": {"code": "unreadable", "message": result.stderr.strip()}}


def _record_contracts(settings: Settings, directory: Path) -> list[str]:
    """Save each present Worker's status and attempts; return read problems."""
    problems: list[str] = []
    listing = _agentfleet_json(settings, "ls")
    present = {
        str(entry.get("name"))
        for entry in (listing.get("instances") or [] if isinstance(listing, Mapping) else [])
    }
    for name in WORKERS:
        if name not in present:
            continue
        status = _agentfleet_json(settings, "status", name)
        write_json(directory / CONTRACT_DIR / f"{name}{STATUS_SUFFIX}", status)
        if not isinstance(status, Mapping) or status.get("ok") is not True:
            problems.append(f"status of {name} unreadable")
        pages: list[Any] = []
        cursor: str | None = None
        while True:
            args = ["attempts", "list", name]
            if cursor is not None:
                args += ["--before", cursor]
            page = _agentfleet_json(settings, *args)
            pages.append(page)
            if not isinstance(page, Mapping) or page.get("ok") is not True:
                problems.append(f"attempts list of {name} unreadable")
                break
            result = page.get("result")
            next_cursor = result.get("next_cursor") if isinstance(result, Mapping) else None
            if not isinstance(next_cursor, str) or not next_cursor:
                break
            cursor = next_cursor
        write_json(directory / CONTRACT_DIR / f"{name}{ATTEMPTS_SUFFIX}", pages)
    return problems


def _record_tracker(run_id: str, scenario: str) -> list[dict[str, Any]]:
    """Read the events of the scenario's fixture issues."""
    recorded: list[dict[str, Any]] = read_json(RUNS_DIR / run_id / FIXTURES_FILE, default=[])
    issues: list[dict[str, Any]] = []
    for item in recorded:
        if item.get("scenario") != scenario:
            continue
        repository = str(item["repository"])
        number = int(item["number"])
        events = gh_lines(
            [
                "gh", "api", "--paginate",
                f"repos/{repository}/issues/{number}/events?per_page=100",
                "--jq", ".[] | {event, created_at, actor: .actor.login, assignee: .assignee.login}",
            ]
        )
        issues.append({"repository": repository, "number": number, "events": events})
    return issues


def stop(settings: Settings, run_id: str, scenario: str) -> None:
    """Close the window and collect the evidence the judge reads."""
    directory = _scenario_dir(run_id, scenario)
    window: dict[str, Any] = read_json(directory / WINDOW_FILE, default={})
    if "started_at" not in window:
        raise SystemExit(f"no recording was started for {scenario} in run {run_id}")
    _stop_capture(directory)
    ended = _now().isoformat()
    window["ended_at"] = ended
    write_json(directory / OPERATIONS_FILE, _export_operations(settings, window["started_at"], ended))
    problems = _record_contracts(settings, directory)
    write_json(directory / TRACKER_FILE, _record_tracker(run_id, scenario))
    if scenario == SECOND_INSTANCE_SCENARIO:
        with urllib.request.urlopen(f"{settings.second_orchestrator_url}/", timeout=30) as page:
            (directory / PANEL_FILE).write_bytes(page.read())
    window["problems"] = problems
    write_json(directory / WINDOW_FILE, window)
    for problem in problems:
        print(f"warning: {problem}")
    print(f"recorded {scenario}: {window['started_at']} .. {ended} in {directory}")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m acceptance.record")
    parser.add_argument("command", choices=["start", "stop"])
    parser.add_argument("--run", required=True, help="run id, e.g. 20261204-1")
    parser.add_argument("--scenario", required=True, choices=list(SCENARIOS))
    args = parser.parse_args(argv)
    settings = Settings.load()
    if args.command == "start":
        start(settings, args.run, args.scenario)
    else:
        stop(settings, args.run, args.scenario)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
