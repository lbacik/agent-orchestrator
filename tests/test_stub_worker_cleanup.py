"""StubWorker setup failures must not leak containers or volumes.

No Docker daemon is needed: the Docker CLI boundary (``subprocess.run``) is
faked, so these tests run everywhere. They cover the shared ``stub_worker``
fixture used by ``tests/test_docker_host_queue.py`` and
``tests/test_docker_host_status.py``.
"""

from __future__ import annotations

import subprocess
from collections.abc import Sequence
from typing import Any

import pytest

from tests.conftest import StubWorker


class _FakeResult:
    """Minimal stand-in for ``subprocess.CompletedProcess``."""

    def __init__(self, argv: Sequence[str], returncode: int = 0, stdout: str = "") -> None:
        self.args = list(argv)
        self.returncode = returncode
        self.stdout = stdout
        self.stderr = "" if returncode == 0 else "boom"


def _install_fake(
    monkeypatch: pytest.MonkeyPatch,
    *,
    run_returncode: int = 0,
    exec_returncode: int = 0,
    exec_raises: BaseException | None = None,
) -> list[list[str]]:
    """Fake ``subprocess.run``; record every argv and simulate Docker."""
    calls: list[list[str]] = []

    def _fake(argv: Sequence[str], *args: Any, **kwargs: Any) -> _FakeResult:
        argv_list = list(argv)
        calls.append(argv_list)
        if argv_list[:2] == ["docker", "volume"] and argv_list[2:3] == ["create"]:
            return _FakeResult(argv_list)
        if argv_list[:2] == ["docker", "run"]:
            return _FakeResult(argv_list, returncode=run_returncode, stdout="cid-123\n")
        if argv_list[:2] == ["docker", "exec"]:
            if exec_raises is not None:
                raise exec_raises
            return _FakeResult(argv_list, returncode=exec_returncode)
        if argv_list[:3] == ["docker", "rm", "--force"]:
            return _FakeResult(argv_list)
        if argv_list[:3] == ["docker", "volume", "rm"]:
            return _FakeResult(argv_list)
        raise AssertionError(f"unexpected docker argv: {argv_list!r}")

    monkeypatch.setattr(subprocess, "run", _fake)
    return calls


def _names_from_calls(calls: list[list[str]]) -> tuple[str, str]:
    """Recover the container and volume names from the recorded calls."""
    run_argv = next(argv for argv in calls if argv[:2] == ["docker", "run"])
    name_index = run_argv.index("--name") + 1
    container = run_argv[name_index]
    volume_argv = next(
        argv
        for argv in calls
        if argv[:2] == ["docker", "volume"] and argv[2:3] == ["create"]
    )
    volume = volume_argv[-1]
    return container, volume


def test_failed_exec_write_removes_container_and_volume(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failing config write removes the container and volume before raising."""
    calls = _install_fake(monkeypatch, exec_returncode=1)

    with pytest.raises(AssertionError):
        StubWorker("stub-producer:ci")

    container, volume = _names_from_calls(calls)
    assert ["docker", "rm", "--force", container] in calls
    assert ["docker", "volume", "rm", volume] in calls


def test_failed_run_removes_volume(monkeypatch: pytest.MonkeyPatch) -> None:
    """A failing ``docker run`` removes the volume before raising."""
    calls = _install_fake(monkeypatch, run_returncode=1)

    with pytest.raises(AssertionError):
        StubWorker("stub-producer:ci")

    container, volume = _names_from_calls(calls)
    assert ["docker", "rm", "--force", container] in calls
    assert ["docker", "volume", "rm", volume] in calls


def test_interrupted_exec_removes_container_and_volume(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An interrupted config write still removes the container and volume."""
    calls = _install_fake(monkeypatch, exec_raises=KeyboardInterrupt())

    with pytest.raises(KeyboardInterrupt):
        StubWorker("stub-producer:ci")

    container, volume = _names_from_calls(calls)
    assert ["docker", "rm", "--force", container] in calls
    assert ["docker", "volume", "rm", volume] in calls


def test_successful_setup_does_not_remove(monkeypatch: pytest.MonkeyPatch) -> None:
    """A successful setup leaves removal to the fixture teardown."""
    calls = _install_fake(monkeypatch)

    worker = StubWorker("stub-producer:ci")

    assert worker.container_id == "cid-123"
    assert not [argv for argv in calls if argv[:3] == ["docker", "rm", "--force"]]
    assert not [
        argv
        for argv in calls
        if argv[:2] == ["docker", "volume"] and argv[2:3] == ["rm"]
    ]
