"""The `realhost` judge stays out of default test runs.

It needs a recorded run on a real Docker host, so a plain `pytest`, even
one pointed at `acceptance/`, must not select it; `-m realhost` must.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def _collect(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "pytest", "--collect-only", "-q", *args],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=60,
    )


def test_default_run_does_not_collect_the_acceptance_directory() -> None:
    result = _collect()

    assert "acceptance/test_realhost.py" not in result.stdout


def test_realhost_tests_are_deselected_by_default() -> None:
    result = _collect("acceptance")

    assert result.returncode == 5, result.stdout + result.stderr
    assert "7 deselected" in result.stdout


def test_marker_selects_every_release_scenario() -> None:
    result = _collect("-m", "realhost", "acceptance")

    assert result.returncode == 0, result.stdout + result.stderr
    assert result.stdout.count("acceptance/test_realhost.py::test_release_scenario[") == 7
