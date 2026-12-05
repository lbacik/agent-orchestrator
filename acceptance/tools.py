"""Settings and command runners shared by the acceptance scripts.

Secrets and host settings come from ``acceptance/.env`` (git-ignored) and
the process environment, which wins. Every Docker and ``agentfleet`` call
names the Docker context explicitly, so the scripts never act on whatever
context happens to be current (such as a production host).
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ACCEPTANCE_DIR = Path(__file__).resolve().parent
ENV_FILE = ACCEPTANCE_DIR / ".env"
RUNS_DIR = ACCEPTANCE_DIR / "runs"

CONTEXT_VARIABLE = "ACCEPTANCE_DOCKER_CONTEXT"


def read_env_file(path: Path) -> dict[str, str]:
    """Read ``KEY=VALUE`` lines; comments, blanks and ``export`` are allowed."""
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[len("export ") :].lstrip()
        key, value = line.split("=", 1)
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
            value = value[1:-1]
        values[key.strip()] = value
    return values


def agentfleet_binary() -> str:
    """Return ``agentfleet``: on PATH, else beside the running interpreter."""
    found = shutil.which("agentfleet")
    if found is not None:
        return found
    return str(Path(sys.executable).parent / "agentfleet")


@dataclass(frozen=True)
class Settings:
    """Where the acceptance host and the Orchestrators under test are."""

    docker_context: str
    orchestrator_url: str = "http://127.0.0.1:8000"
    second_orchestrator_url: str = "http://127.0.0.1:8001"

    @classmethod
    def load(
        cls, env_file: Path = ENV_FILE, environ: Mapping[str, str] | None = None
    ) -> Settings:
        """Read settings from the env file, overridden by the environment."""
        values = read_env_file(env_file)
        values.update(os.environ if environ is None else environ)
        context = values.get(CONTEXT_VARIABLE, "").strip()
        if not context:
            raise SystemExit(
                f"{CONTEXT_VARIABLE} is not set: name the Docker context of the clean"
                f" acceptance host in {env_file} (for example `orbstack`)."
            )
        return cls(
            docker_context=context,
            orchestrator_url=values.get("ORCHESTRATOR_URL") or cls.orchestrator_url,
            second_orchestrator_url=values.get("SECOND_ORCHESTRATOR_URL")
            or cls.second_orchestrator_url,
        )

    def docker(self, *args: str) -> list[str]:
        """Return a ``docker`` argv on the acceptance context."""
        return ["docker", "--context", self.docker_context, *args]

    def agentfleet(self, *args: str) -> list[str]:
        """Return an ``agentfleet`` argv on the acceptance context."""
        return [agentfleet_binary(), "--context", self.docker_context, *args]


def run(argv: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    """Run a command and capture its text output."""
    result = subprocess.run(
        argv, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=300
    )
    if check and result.returncode != 0:
        raise SystemExit(
            f"command failed ({result.returncode}): {' '.join(argv)}\n{result.stderr.strip()}"
        )
    return result


def run_json(argv: list[str], *, check: bool = True) -> Any:
    """Run a command that prints one JSON document and parse it."""
    result = run(argv, check=check)
    try:
        return json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        raise SystemExit(
            f"command did not print JSON: {' '.join(argv)}\n{result.stderr.strip()}"
        ) from exc


def utcnow() -> datetime:
    """Return the current UTC time."""
    return datetime.now(timezone.utc)


def envelope_result(document: Mapping[str, Any]) -> Mapping[str, Any]:
    """Return a producer envelope's ``result``, or the document itself."""
    result = document.get("result")
    return result if isinstance(result, Mapping) else document


def agentfleet_json(settings: Settings, *args: str) -> Any:
    """Run ``agentfleet ... --json``; an unreadable answer becomes an error envelope."""
    result = run(settings.agentfleet(*args, "--json"), check=False)
    try:
        return json.loads(result.stdout)
    except json.JSONDecodeError:
        return {"ok": False, "error": {"code": "unreadable", "message": result.stderr.strip()}}


def read_attempt_pages(settings: Settings, worker: str) -> list[Any]:
    """Read every ``attempts list`` page of one Worker, stopping at an error."""
    pages: list[Any] = []
    cursor: str | None = None
    while True:
        args = ["attempts", "list", worker]
        if cursor is not None:
            args += ["--before", cursor]
        page = agentfleet_json(settings, *args)
        pages.append(page)
        if not isinstance(page, Mapping) or page.get("ok") is not True:
            return pages
        next_cursor = envelope_result(page).get("next_cursor")
        if not isinstance(next_cursor, str) or not next_cursor:
            return pages
        cursor = next_cursor


def gh_lines(argv: list[str]) -> list[Any]:
    """Run ``gh api ... --jq '.[] | {...}'`` and parse one JSON value per line.

    The query must yield objects or arrays: ``--jq`` prints a string result
    raw, which is not JSON.
    """
    result = run(argv)
    return [json.loads(line) for line in result.stdout.splitlines() if line.strip()]


def write_json(path: Path, document: Any) -> None:
    """Write a JSON document, creating parent directories."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def read_json(path: Path, default: Any = None) -> Any:
    """Read a JSON document, or return ``default`` when it does not exist."""
    if not path.exists():
        return default
    return json.loads(path.read_text(encoding="utf-8"))
