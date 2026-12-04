"""Entry point wiring: real Host, state directory and Docker binary."""

from pathlib import Path

import pytest

from agent_orchestrator import app as app_module
from agent_orchestrator.docker_host import DockerContractHost


def test_create_real_core_uses_docker_host_and_state_dir(tmp_path: Path) -> None:
    # A missing binary keeps the first cycle off the machine's real Docker:
    # with contract Workers running there, it reads each one and takes minutes.
    missing_docker = str(tmp_path / "no-docker")

    core = app_module.create_real_core(state_dir=tmp_path / "real", docker=missing_docker)

    assert isinstance(core._host, DockerContractHost)
    assert core._host.docker == missing_docker
    assert (tmp_path / "real" / "state.db").exists()
    assert core.discovery_error == "docker-unreadable"


def test_resolve_real_state_dir_defaults_to_data(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(app_module.STATE_DIR_ENV_VAR, raising=False)

    assert app_module.resolve_real_state_dir() == Path("/data")


def test_resolve_real_state_dir_prefers_explicit_over_env(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv(app_module.STATE_DIR_ENV_VAR, str(tmp_path / "env"))

    assert app_module.resolve_real_state_dir(tmp_path / "flag") == tmp_path / "flag"
    assert app_module.resolve_real_state_dir() == tmp_path / "env"


def test_docker_host_respects_agentfleet_docker_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("AGENTFLEET_DOCKER", "/custom/docker")

    assert DockerContractHost().docker == "/custom/docker"

    monkeypatch.delenv("AGENTFLEET_DOCKER", raising=False)

    assert DockerContractHost(docker="/flag/docker").docker == "/flag/docker"
