"""Shared pytest configuration."""

from __future__ import annotations

import os
from collections.abc import Generator

import pytest

REQUIRE_DOCKER_ENV = "REQUIRE_DOCKER"
"""Set to ``1`` where Docker tests must run: a skipped one then fails."""


@pytest.hookimpl(wrapper=True)
def pytest_runtest_makereport(
    item: pytest.Item, call: pytest.CallInfo[None]
) -> Generator[None, pytest.TestReport, pytest.TestReport]:
    """Fail a skipped Docker test in the job that exists to run them."""
    report = yield
    if (
        report.skipped
        and os.environ.get(REQUIRE_DOCKER_ENV) == "1"
        and item.get_closest_marker("docker") is not None
    ):
        report.outcome = "failed"
        report.longrepr = (
            f"Docker test skipped while {REQUIRE_DOCKER_ENV}=1: {report.longrepr}"
        )
    return report
