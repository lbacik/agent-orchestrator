"""The stub-producer image tag follows the pinned contract ref.

No Docker daemon is needed: the Docker CLI boundary (``subprocess.run``)
is faked, so these tests run everywhere.
"""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from tests import conftest


def _write_pyproject(tmp_path: Path, dependency_line: str) -> Path:
    target = tmp_path / "pyproject.toml"
    target.write_text(
        "[project]\n"
        "name = \"agent-orchestrator\"\n"
        "dependencies = [\n"
        f'    "{dependency_line}",\n'
        "]\n",
        encoding="utf-8",
    )
    return target


def test_pinned_contract_ref_reads_ref_from_pyproject(tmp_path: Path) -> None:
    target = _write_pyproject(
        tmp_path,
        "agent-operator-contract @ git+https://github.com/lbacik/agent-operator-contract@v1.4.0",
    )

    assert conftest.pinned_contract_ref(target) == "v1.4.0"


def test_pinned_contract_ref_returns_none_when_unpinned(tmp_path: Path) -> None:
    target = _write_pyproject(tmp_path, "agent-operator-contract @ ./vendor/contract")

    assert conftest.pinned_contract_ref(target) is None


def test_default_stub_producer_image_derives_tag_from_pin(tmp_path: Path) -> None:
    target = _write_pyproject(
        tmp_path,
        "agent-operator-contract @ git+https://github.com/lbacik/agent-operator-contract@v9.9.9",
    )

    assert conftest.default_stub_producer_image(target) == "stub-producer:v9.9.9"


def test_default_stub_image_uses_pinned_contract() -> None:
    pinned = conftest.pinned_contract_ref()
    assert pinned is not None
    assert pinned.startswith("v")
    assert conftest.DEFAULT_STUB_PRODUCER_IMAGE == f"stub-producer:{pinned}"
    assert conftest.DEFAULT_STUB_PRODUCER_IMAGE != "stub-producer:ci"


def _install_docker_fake(
    monkeypatch: pytest.MonkeyPatch, *, inspect_returncode: int
) -> None:
    monkeypatch.setattr("shutil.which", lambda _name: "/usr/bin/docker")

    def _fake(
        argv: object, *args: object, **kwargs: object
    ) -> subprocess.CompletedProcess[bytes]:
        assert isinstance(argv, list)
        if argv[:2] == ["docker", "info"]:
            return subprocess.CompletedProcess(argv, 0, b"", b"")
        if argv[:3] == ["docker", "image", "inspect"]:
            return subprocess.CompletedProcess(argv, inspect_returncode, b"", b"")
        raise AssertionError(f"unexpected docker argv: {argv!r}")

    monkeypatch.setattr(subprocess, "run", _fake)


def test_require_stub_image_missing_versioned_tag_names_pinned_contract(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_docker_fake(monkeypatch, inspect_returncode=1)
    monkeypatch.delenv(conftest.STUB_PRODUCER_IMAGE_ENV, raising=False)

    with pytest.raises(pytest.skip.Exception) as excinfo:
        conftest.require_stub_image()

    message = str(excinfo.value)
    pinned = conftest.pinned_contract_ref()
    assert pinned is not None
    assert conftest.DEFAULT_STUB_PRODUCER_IMAGE in message
    assert pinned in message
    assert "build" in message.lower()


def test_require_stub_image_missing_override_mentions_image(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_docker_fake(monkeypatch, inspect_returncode=1)
    monkeypatch.setenv(conftest.STUB_PRODUCER_IMAGE_ENV, "custom-producer:old")

    with pytest.raises(pytest.skip.Exception) as excinfo:
        conftest.require_stub_image()

    assert "custom-producer:old" in str(excinfo.value)


def test_require_stub_image_returns_image_when_present(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_docker_fake(monkeypatch, inspect_returncode=0)
    monkeypatch.delenv(conftest.STUB_PRODUCER_IMAGE_ENV, raising=False)

    assert conftest.require_stub_image() == conftest.DEFAULT_STUB_PRODUCER_IMAGE
