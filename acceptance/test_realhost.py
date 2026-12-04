"""The `realhost` judge: the release gate over a recorded acceptance run.

    ACCEPTANCE_RUN_DIR=acceptance/runs/<run> uv run pytest -m realhost acceptance

``ACCEPTANCE_RUN_DIR`` may list several run directories separated by
``os.pathsep`` (``:``); a scenario rerun under a later run id wins.

Excluded from default test runs. Each scenario of #12 passes only when its
evidence directory exists and the judge finds no violation: the expected
Operation sequence (from the Operation log export) and the Docker,
contract and tracker invariants (from sources independent of the
Orchestrator). A missing scenario fails rather than skips, so a partial
run can never look like a passed gate.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from acceptance.evidence import load_evidence, scenario_directories
from acceptance.scenarios import SCENARIOS, judge_scenario

pytestmark = pytest.mark.realhost

RUN_DIR_VARIABLE = "ACCEPTANCE_RUN_DIR"


def _recorded() -> dict[str, Path]:
    value = os.environ.get(RUN_DIR_VARIABLE, "").strip()
    if not value:
        pytest.fail(f"set {RUN_DIR_VARIABLE} to the recorded run directory")
    run_dirs = [Path(part) for part in value.split(os.pathsep) if part]
    for path in run_dirs:
        if not path.is_dir():
            pytest.fail(f"{RUN_DIR_VARIABLE} names {path}, which is not a directory")
    return scenario_directories(run_dirs)


@pytest.mark.parametrize("name", list(SCENARIOS))
def test_release_scenario(name: str) -> None:
    directory = _recorded().get(name)
    if directory is None:
        pytest.fail(f"no evidence recorded for {name} ({SCENARIOS[name].title})")
    violations = judge_scenario(name, load_evidence(directory))
    assert not violations, "\n".join(
        f"[{violation.source}] {violation.message}" for violation in violations
    )
