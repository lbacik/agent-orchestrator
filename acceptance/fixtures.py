"""Fixture setup and teardown for the release acceptance run.

    python -m acceptance.fixtures preflight
    python -m acceptance.fixtures check
    python -m acceptance.fixtures setup --run RUN --scenario NAME
    python -m acceptance.fixtures teardown --run RUN [--dry-run]

``setup`` checks that the acceptance host is clean (no contract Workers but
the acceptance ones) and creates fresh trivial issues for one scenario,
recorded in ``runs/RUN/fixtures.json``. ``check`` reports every Worker that
needs attention or is busy, and changes nothing. ``teardown`` closes the run's
issues and discards the pull requests and branches the Workers opened for
them. A
Worker left ``needs attention`` (or still busy) is reported and its
repository is left untouched: teardown never cleans it up silently, and it
exits non-zero so the run can't be mistaken for a clean one.
"""

from __future__ import annotations

import argparse
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from acceptance.scenarios import SCENARIOS, WORKERS, AcceptanceWorker
from acceptance.tools import (
    RUNS_DIR,
    Settings,
    agentfleet_json,
    envelope_result,
    gh_lines,
    read_attempt_pages,
    read_json,
    run,
    run_json,
    utcnow,
    write_json,
)

FIXTURES_FILE = "fixtures.json"
TEARDOWN_FILE = "teardown.json"

BUSY_PREFIX = "busy: "
"""Marks a reason that only says the Worker is still working."""

LABEL_COLOR = "0E8A16"
"""Colour of a queue label that setup creates when the repository lacks it."""


@dataclass(frozen=True)
class FixtureIssue:
    """One trivial issue to create for a Worker in a scenario."""

    repository: str
    title: str
    body: str
    label: str


def fixture_issue(run_id: str, scenario: str, worker: AcceptanceWorker) -> FixtureIssue:
    """Return the fresh trivial issue a Worker gets for one scenario."""
    marker = f"acceptance {run_id} {scenario} {worker.name}"
    return FixtureIssue(
        repository=worker.repository,
        title=f"Acceptance {run_id}/{scenario}: append a line to ACCEPTANCE.md",
        body=(
            "Release acceptance fixture of agent-orchestrator.\n\n"
            f"Append exactly this line to `ACCEPTANCE.md` at the repository root"
            f" (create the file if it does not exist):\n\n```\n{marker}\n```\n\n"
            "Change nothing else."
        ),
        label=worker.queue_label,
    )


def _attempt_entries(pages: Sequence[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    entries: list[Mapping[str, Any]] = []
    for page in pages:
        entries.extend(envelope_result(page).get("attempts") or [])
    return entries


def needs_attention(
    status: Mapping[str, Any],
    attempt_pages: Sequence[Mapping[str, Any]],
    docker_state: str,
) -> list[str]:
    """Return why a Worker needs attention; empty when it does not.

    A Worker needs attention when it is ``recovering``, holds an
    ``attention_required`` Attempt, or is stopped with an unfinished Attempt.
    """
    snapshot = envelope_result(status)
    reasons: list[str] = []
    instance = snapshot.get("instance") or {}
    if instance.get("state") == "recovering":
        reasons.append("instance is recovering")
    flagged: list[str] = []
    last = snapshot.get("last_finished")
    if isinstance(last, Mapping) and last.get("attention_required") is True:
        flagged.append(str(last.get("attempt_id", "?")))
    for entry in _attempt_entries(attempt_pages):
        if entry.get("attention_required") is True:
            flagged.append(str(entry.get("attempt_id", "?")))
    for attempt_id in dict.fromkeys(flagged):
        reasons.append(f"Attempt {attempt_id} is attention_required")
    if docker_state != "running":
        unfinished = [
            str(entry.get("attempt_id", "?"))
            for entry in _attempt_entries(attempt_pages)
            if entry.get("finished_at") is None
        ]
        current = snapshot.get("current_attempt")
        if isinstance(current, Mapping):
            unfinished.append(str(current.get("attempt_id", "?")))
        for attempt_id in dict.fromkeys(unfinished):
            reasons.append(f"stopped with unfinished Attempt {attempt_id}")
    return reasons


def busy_reason(status: Mapping[str, Any], docker_state: str) -> str | None:
    """Return why a running Worker is busy (an active Attempt), or None."""
    current = envelope_result(status).get("current_attempt")
    if docker_state == "running" and isinstance(current, Mapping):
        return f"Attempt {current.get('attempt_id', '?')} is active"
    return None


def health_label(reasons: Sequence[str]) -> str:
    """Name a Worker's health for reports: ``ok``, ``BUSY`` or ``NEEDS ATTENTION``."""
    if not reasons:
        return "ok"
    if all(reason.startswith(BUSY_PREFIX) for reason in reasons):
        return "BUSY"
    return "NEEDS ATTENTION"


def foreign_instances(listing: Mapping[str, Any]) -> list[str]:
    """Return the contract Workers on the host that are not acceptance ones."""
    return [
        str(entry.get("name"))
        for entry in listing.get("instances") or []
        if entry.get("name") not in WORKERS
    ]


def is_fixture_branch(branch: str, number: int) -> bool:
    """Tell whether an agent branch belongs to the given fixture issue.

    coding-agent names branches ``agent/<workflow>/<N>/<n>-<slug>`` and
    simple-coding-agent ``agent/issue-<N>``.
    """
    if not branch.startswith("agent/"):
        return False
    return re.search(rf"(?:/|issue-){number}(?:/|-|$)", branch) is not None


# commands ---------------------------------------------------------------


def _listing(settings: Settings) -> Mapping[str, Any]:
    document = run_json(settings.agentfleet("ls", "--json"))
    if not isinstance(document, Mapping):
        raise SystemExit("agentfleet ls --json did not print a listing")
    return document


def preflight(settings: Settings) -> Mapping[str, Any]:
    """Refuse a host that is not a clean acceptance host; return the listing."""
    listing = _listing(settings)
    foreign = foreign_instances(listing)
    if foreign:
        raise SystemExit(
            f"Docker context {settings.docker_context!r} is not a clean acceptance host:"
            f" it has other contract Workers ({', '.join(sorted(foreign))})."
        )
    duplicates = [
        str(entry.get("name"))
        for entry in listing.get("instances") or []
        if entry.get("duplicate") is True
    ]
    if duplicates:
        raise SystemExit(f"duplicate acceptance Workers: {', '.join(sorted(set(duplicates)))}")
    present = {str(entry.get("name")) for entry in listing.get("instances") or []}
    missing = sorted(set(WORKERS) - present)
    if missing:
        raise SystemExit(
            f"acceptance Workers not created: {', '.join(missing)}"
            " (run `docker compose create` in acceptance/, see the runbook)"
        )
    for worker in WORKERS.values():
        run(["gh", "repo", "view", worker.repository, "--json", "name"])
    print(f"preflight ok: {settings.docker_context} holds only {', '.join(sorted(present))}")
    return listing


def setup(settings: Settings, run_id: str, scenario: str) -> None:
    """Create the scenario's fresh fixture issues and record them."""
    preflight(settings)
    path = RUNS_DIR / run_id / FIXTURES_FILE
    recorded: list[dict[str, Any]] = read_json(path, default=[])
    if any(item.get("scenario") == scenario for item in recorded):
        raise SystemExit(f"fixtures for {scenario} already exist in {path}")
    for name in SCENARIOS[scenario].fixture_workers:
        issue = fixture_issue(run_id, scenario, WORKERS[name])
        run(
            [
                "gh", "label", "create", issue.label, "--repo", issue.repository,
                "--color", LABEL_COLOR, "--force",
            ]
        )
        url = run(
            [
                "gh", "issue", "create", "--repo", issue.repository,
                "--title", issue.title, "--body", issue.body, "--label", issue.label,
            ]
        ).stdout.strip().splitlines()[-1]
        number = int(url.rstrip("/").rsplit("/", 1)[-1])
        recorded.append(
            {
                "scenario": scenario,
                "worker": name,
                "repository": issue.repository,
                "number": number,
                "url": url,
                "created_at": utcnow().isoformat(),
            }
        )
        write_json(path, recorded)
        print(f"{scenario}: {name} -> {url}")
    if not SCENARIOS[scenario].fixture_workers:
        print(f"{scenario}: no fixture issues needed")


def unreadable_status_reasons(status: object, docker_state: str) -> list[str]:
    """Return why a Worker whose status is unreadable must not be cleaned up.

    A container Docker still reports as ``created`` never ran on its fresh
    volume, so it holds no Attempt to lose; simple-coding-agent can't read
    such a volume offline (it writes its instance identity at first start).
    Any other unreadable Worker needs attention.
    """
    if docker_state == "created":
        return []
    return [f"status unreadable: {status!r}"]


def _worker_health(settings: Settings, listing: Mapping[str, Any]) -> dict[str, list[str]]:
    """Return, per acceptance Worker, why it must not be cleaned up."""
    states = {
        str(entry.get("name")): str(entry.get("state"))
        for entry in listing.get("instances") or []
    }
    health: dict[str, list[str]] = {}
    for name in WORKERS:
        state = states.get(name)
        if state is None:
            health[name] = []
            continue
        status = agentfleet_json(settings, "status", name)
        if not isinstance(status, Mapping) or status.get("ok") is not True:
            health[name] = unreadable_status_reasons(status, state)
            continue
        pages = read_attempt_pages(settings, name)
        reasons = needs_attention(status, pages, state)
        busy = busy_reason(status, state)
        if busy is not None:
            reasons.append(f"{BUSY_PREFIX}{busy}; drain it first")
        health[name] = reasons
    return health


def _cleanup_repository(
    repository: str, numbers: Sequence[int], *, dry_run: bool
) -> list[str]:
    """Close fixture issues and the Workers' PRs and branches; return the actions."""
    actions: list[str] = []
    pulls = gh_lines(
        [
            "gh", "api", "--paginate", f"repos/{repository}/pulls?state=open&per_page=100",
            "--jq", ".[] | {number, head: .head.ref}",
        ]
    )
    for pull in pulls:
        branch = str(pull["head"])
        if any(is_fixture_branch(branch, number) for number in numbers):
            actions.append(f"close PR {repository}#{pull['number']} and delete {branch}")
            if not dry_run:
                run(
                    [
                        "gh", "pr", "close", str(pull["number"]), "--repo", repository,
                        "--delete-branch", "--comment", "Release acceptance teardown.",
                    ]
                )
    # `--jq` prints a bare string raw, not as JSON, so the names come wrapped
    # in objects to keep one JSON value per line for gh_lines.
    branches = gh_lines(
        ["gh", "api", "--paginate", f"repos/{repository}/branches?per_page=100", "--jq", ".[] | {name}"]
    )
    for branch in branches:
        name = str(branch["name"])
        if any(is_fixture_branch(name, number) for number in numbers):
            actions.append(f"delete branch {repository}:{name}")
            if not dry_run:
                run(["gh", "api", "-X", "DELETE", f"repos/{repository}/git/refs/heads/{name}"], check=False)
    for number in numbers:
        state = run(
            ["gh", "issue", "view", str(number), "--repo", repository, "--json", "state", "--jq", ".state"]
        ).stdout.strip()
        if state == "OPEN":
            actions.append(f"close issue {repository}#{number}")
            if not dry_run:
                run(
                    [
                        "gh", "issue", "close", str(number), "--repo", repository,
                        "--reason", "not planned", "--comment", "Release acceptance teardown.",
                    ]
                )
    return actions


def check(settings: Settings) -> int:
    """Report Workers that need attention or are busy; change nothing."""
    health = _worker_health(settings, preflight(settings))
    flagged = False
    for name in WORKERS:
        reasons = health.get(name, [])
        label = health_label(reasons)
        flagged = flagged or bool(reasons)
        print(f"{label} {name}: {'; '.join(reasons)}" if reasons else f"{label} {name}")
    return 1 if flagged else 0


def teardown(settings: Settings, run_id: str, *, dry_run: bool) -> int:
    """Clean up the run's fixtures; report Workers left needing attention."""
    listing = preflight(settings)
    recorded: list[dict[str, Any]] = read_json(RUNS_DIR / run_id / FIXTURES_FILE, default=[])
    health = _worker_health(settings, listing)
    report: dict[str, Any] = {"run": run_id, "at": utcnow().isoformat(), "dry_run": dry_run, "workers": {}}
    flagged = False
    for name, worker in WORKERS.items():
        reasons = health.get(name, [])
        numbers = [
            int(item["number"]) for item in recorded if item.get("worker") == name
        ]
        entry: dict[str, Any] = {"repository": worker.repository, "issues": numbers}
        if reasons:
            flagged = True
            entry["health"] = health_label(reasons)
            entry["reasons"] = reasons
            entry["left_untouched"] = True
            print(f"{health_label(reasons)} {name}: {'; '.join(reasons)} - left untouched")
        else:
            entry["actions"] = _cleanup_repository(worker.repository, numbers, dry_run=dry_run)
            for action in entry["actions"]:
                print(f"{'would ' if dry_run else ''}{action}")
        report["workers"][name] = entry
    write_json(RUNS_DIR / run_id / TEARDOWN_FILE, report)
    return 1 if flagged else 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m acceptance.fixtures")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("preflight", help="check that the acceptance host is clean")
    sub.add_parser("check", help="report Workers that need attention or are busy")
    setup_parser = sub.add_parser("setup", help="create a scenario's fixture issues")
    setup_parser.add_argument("--run", required=True, help="run id, e.g. 20261204-1")
    setup_parser.add_argument("--scenario", required=True, choices=list(SCENARIOS))
    teardown_parser = sub.add_parser("teardown", help="clean up a run's fixtures")
    teardown_parser.add_argument("--run", required=True)
    teardown_parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    settings = Settings.load()
    if args.command == "preflight":
        preflight(settings)
        return 0
    if args.command == "check":
        return check(settings)
    if args.command == "setup":
        setup(settings, args.run, args.scenario)
        return 0
    return teardown(settings, args.run, dry_run=args.dry_run)


if __name__ == "__main__":
    raise SystemExit(main())
