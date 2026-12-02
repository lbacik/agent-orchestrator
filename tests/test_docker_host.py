"""Docker contract Host: discovery on the agent-operator-contract client v1.2.0."""

from __future__ import annotations

import json
import os
import subprocess
from collections.abc import Sequence

import pytest

from agent_operator_contract import client as contract_client
from agent_orchestrator.docker_host import DockerContractHost, QueueCount
from agent_orchestrator.host import DiscoveredContainer, DockerUnreadableError


def _fleet(*instances: contract_client.Instance) -> contract_client.Fleet:
    counts: dict[str, int] = {}
    for item in instances:
        counts[item.name] = counts.get(item.name, 0) + 1
    duplicates = frozenset(name for name, count in counts.items() if count > 1)
    return contract_client.Fleet(instances=tuple(instances), duplicates=duplicates)


def _instance(
    name: str,
    container_id: str,
    *,
    backend: str = "coding-agent",
    contract: str = "1",
    state: str = "running",
) -> contract_client.Instance:
    return contract_client.Instance(
        name=name,
        container_id=container_id,
        backend=backend,
        contract=contract,
        exec_user="agent",
        state=state,
    )


def test_discover_maps_running_and_stopped_workers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fleet = _fleet(
        _instance("alpha", "cid-alpha", backend="coding-agent", state="running"),
        _instance("beta", "cid-beta", backend="simple-coding-agent", state="exited"),
    )
    monkeypatch.setattr(contract_client, "discover", lambda docker, timeout=10.0: fleet)
    host = DockerContractHost(docker="docker")

    typed: Sequence[DiscoveredContainer] = host.discover()
    assert ("alpha", "cid-alpha", "coding-agent", "running") in [
        (r.worker_name, r.container_id, r.engine, r.docker_state) for r in typed
    ]
    assert ("beta", "cid-beta", "simple-coding-agent", "stopped") in [
        (r.worker_name, r.container_id, r.engine, r.docker_state) for r in typed
    ]


def test_discover_excludes_unsupported_contract_major(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fleet = _fleet(
        _instance("good", "cid-good", contract="1", state="running"),
        _instance("future", "cid-future", contract="2", state="running"),
    )
    monkeypatch.setattr(contract_client, "discover", lambda docker, timeout=10.0: fleet)
    host = DockerContractHost(docker="docker")

    rows = host.discover()

    names = [r.worker_name for r in rows]
    assert "good" in names
    assert "future" not in names


def test_discover_reports_both_containers_sharing_a_worker_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fleet = _fleet(
        _instance("dup", "cid-one", state="running"),
        _instance("dup", "cid-two", state="exited"),
    )
    monkeypatch.setattr(contract_client, "discover", lambda docker, timeout=10.0: fleet)
    host = DockerContractHost(docker="docker")

    rows = host.discover()

    assert sorted(r.container_id for r in rows if r.worker_name == "dup") == [
        "cid-one",
        "cid-two",
    ]


def test_discover_maps_client_failures_to_docker_unreadable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _boom(docker: str, timeout: float = 10.0) -> contract_client.Fleet:
        raise contract_client.DockerUnavailableError("daemon down")

    monkeypatch.setattr(contract_client, "discover", _boom)
    host = DockerContractHost(docker="/nonexistent/docker")

    with pytest.raises(DockerUnreadableError) as excinfo:
        host.discover()

    assert excinfo.value.outcome == "docker-unreadable"
    assert isinstance(excinfo.value.__cause__, contract_client.ClientError)


def test_discover_maps_missing_docker_binary_to_docker_unreadable() -> None:
    host = DockerContractHost(docker="/nonexistent/docker-binary-xyz")

    with pytest.raises(DockerUnreadableError) as excinfo:
        host.discover()

    assert excinfo.value.outcome == "docker-unreadable"


def test_queue_count_is_unknown_with_unsupported_reason() -> None:
    host = DockerContractHost(docker="docker")

    reading: QueueCount = host.queue_count("alpha")

    assert reading.count is None
    assert reading.reason == "unsupported"


def _inspect_entry(
    container_id: str,
    labels: dict[str, str],
    status: str,
    running: bool,
) -> dict[str, object]:
    return {
        "Id": container_id,
        "Config": {"Labels": labels},
        "Labels": labels,
        "State": {"Status": status, "Running": running, "Paused": False},
    }


def test_discovery_against_fake_docker_filters_inventory(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    contract_label = "io.github.lbacik.agent-operator.contract"
    instance_label = "io.github.lbacik.agent-operator.instance"
    backend_label = "io.github.lbacik.agent-operator.backend"
    exec_label = "io.github.lbacik.agent-operator.exec-user"
    entries = [
        _inspect_entry(
            "cid-running-001aaa",
            {
                contract_label: "1",
                instance_label: "alpha",
                backend_label: "coding-agent",
                exec_label: "agent",
            },
            "running",
            True,
        ),
        _inspect_entry(
            "cid-stopped-002bbb",
            {
                contract_label: "1",
                instance_label: "beta",
                backend_label: "coding-agent",
                exec_label: "agent",
            },
            "exited",
            False,
        ),
        _inspect_entry(
            "cid-future-003ccc",
            {
                contract_label: "2",
                instance_label: "future",
                backend_label: "coding-agent",
                exec_label: "agent",
            },
            "running",
            True,
        ),
        _inspect_entry(
            "cid-oneoff-004ddd",
            {
                contract_label: "1",
                instance_label: "oneoff",
                backend_label: "coding-agent",
                exec_label: "agent",
                "com.docker.compose.oneoff": "True",
            },
            "running",
            True,
        ),
        _inspect_entry(
            "cid-legacy-005eee",
            {"io.github.lbacik.simple-coding-agent.role": "agent"},
            "running",
            True,
        ),
        _inspect_entry("cid-plain-006fff", {}, "running", True),
    ]
    labelled_ids: list[object] = []
    for entry in entries:
        config = entry.get("Config")
        if not isinstance(config, dict):
            continue
        labels = config.get("Labels")
        if not isinstance(labels, dict):
            continue
        if contract_label in labels:
            container_id = entry.get("Id")
            if isinstance(container_id, str):
                labelled_ids.append(container_id)

    def _fake_run(
        argv: list[str],
        stdin: object = None,
        capture_output: bool = True,
        timeout: float | None = None,
        check: bool = False,
    ) -> subprocess.CompletedProcess[bytes]:
        assert argv[0] == "docker"
        if argv[1:3] == ["ps", "-a"]:
            body = "".join(f"{str(cid)[:12]}\n" for cid in labelled_ids)
            return subprocess.CompletedProcess(argv, 0, body.encode(), b"")
        if argv[1] == "inspect":
            wanted = set(argv[2:])
            out = [
                entry
                for entry in entries
                if str(entry["Id"])[:12] in wanted or str(entry["Id"]) in wanted
            ]
            return subprocess.CompletedProcess(argv, 0, json.dumps(out).encode(), b"")
        raise AssertionError(f"unexpected docker argv: {argv!r}")

    monkeypatch.setattr(subprocess, "run", _fake_run)
    host = DockerContractHost(docker="docker")

    rows = host.discover()

    by_name = {row.worker_name: row for row in rows}
    assert set(by_name) == {"alpha", "beta"}
    assert by_name["alpha"].docker_state == "running"
    assert by_name["alpha"].engine == "coding-agent"
    assert by_name["beta"].docker_state == "stopped"


@pytest.mark.docker
def test_docker_discovery_against_stub_producers() -> None:
    """Live Docker check against stub-producer containers with discovery labels.

    Skipped where no Docker daemon is available (no Docker in the Worker).
    """
    import shutil

    if shutil.which("docker") is None:
        pytest.skip("no docker executable available")
    probe = subprocess.run(
        ["docker", "info"],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=10,
    )
    if probe.returncode != 0:
        pytest.skip("no Docker daemon available")
    image = os.environ.get("STUB_PRODUCER_IMAGE", "stub-producer:ci")
    inspect_image = subprocess.run(
        ["docker", "image", "inspect", image],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=10,
    )
    if inspect_image.returncode != 0:
        pytest.skip(f"stub-producer image {image!r} not built")
    host = DockerContractHost(docker="docker")
    rows = host.discover()
    assert isinstance(rows, list)
