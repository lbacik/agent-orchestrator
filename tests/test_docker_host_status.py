"""Docker Host status reads, Offline Reads and mutations."""

from __future__ import annotations

import json
import os
import subprocess
import uuid
from collections.abc import Sequence

import pytest

from agent_operator_contract import client as contract_client
from agent_operator_contract import documents
from agent_orchestrator.docker_host import DockerContractHost
from agent_orchestrator.host import HostError


def _fleet(*instances: contract_client.Instance) -> contract_client.Fleet:
    """Build a Fleet without duplicate bookkeeping surprises."""
    counts: dict[str, int] = {}
    for item in instances:
        counts[item.name] = counts.get(item.name, 0) + 1
    duplicates = frozenset(name for name, count in counts.items() if count > 1)
    return contract_client.Fleet(instances=tuple(instances), duplicates=duplicates)


def _instance(
    name: str,
    container_id: str,
    *,
    state: str = "running",
    contract: str = "1",
) -> contract_client.Instance:
    """Build one Fleet member for the mocked discovery."""
    return contract_client.Instance(
        name=name,
        container_id=container_id,
        backend="coding-agent",
        contract=contract,
        exec_user="agent",
        state=state,
    )


def _exec_from_fixture(name: str) -> contract_client.ExecResult:
    """Build an ExecResult from a contract agentctl fixture."""
    doc = documents.load_fixture(name)
    stdout_raw = doc["stdout"]
    stderr_raw = doc.get("stderr", "")
    stdout = stdout_raw.encode("utf-8") if isinstance(stdout_raw, str) else b""
    stderr = stderr_raw.encode("utf-8") if isinstance(stderr_raw, str) else b""
    exit_code = int(doc["exit_code"])
    return contract_client.ExecResult(
        exit_code=exit_code, stdout=stdout, stderr=stderr
    )


def _host_with_instance(
    monkeypatch: pytest.MonkeyPatch,
    instance: contract_client.Instance,
) -> DockerContractHost:
    """Build a host whose discovery returns one instance."""
    fleet = _fleet(instance)
    monkeypatch.setattr(
        contract_client, "discover", lambda docker, timeout=10.0: fleet
    )
    return DockerContractHost(docker="docker")


def test_online_status_returns_intake_recent_pending_and_attempt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A running Worker status maps Intake, pending stop and Attempt."""
    host = _host_with_instance(
        monkeypatch, _instance("alpha", "cid-alpha", state="running")
    )
    expected = _exec_from_fixture("status-draining")

    def _fake_invoke(
        docker: str,
        instance: contract_client.Instance,
        argv: list[str],
        timeout: float = 10.0,
    ) -> contract_client.ExecResult:
        assert argv == ["status"]
        return expected

    monkeypatch.setattr(contract_client, "invoke", _fake_invoke)

    status = host.read_status("cid-alpha")

    assert status.intake == "closed"
    assert status.instance_state == "draining"
    assert status.has_attempt is True
    assert status.pending_stop == "req-3f1c9a2b7d10"
    assert len(status.recent_commands) == 1
    newest = status.recent_commands[0]
    assert newest.kind == "stop"
    assert newest.request_id == "req-3f1c9a2b7d10"
    assert newest.acknowledgement == "accepted"
    assert newest.repository == "example-owner/example-repo"
    # `created_at` is a real timestamp, not an empty marker.
    assert newest.created_at.year == 2026
    assert newest.created_at.tzinfo is not None


def test_online_status_idle_has_no_pending_or_attempt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An idle Worker has open Intake and no active Attempt."""
    host = _host_with_instance(
        monkeypatch, _instance("alpha", "cid-alpha", state="running")
    )
    expected = _exec_from_fixture("status-idle")
    monkeypatch.setattr(
        contract_client,
        "invoke",
        lambda docker, instance, argv, timeout=10.0: expected,
    )

    status = host.read_status("cid-alpha")

    assert status.intake == "open"
    assert status.instance_state == "idle"
    assert status.has_attempt is False
    assert status.pending_stop is None
    assert status.recent_commands == ()


def test_offline_status_for_stopped_worker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stopped Worker status is read offline from its volume."""
    host = _host_with_instance(
        monkeypatch, _instance("beta", "cid-beta", state="exited")
    )
    expected = _exec_from_fixture("offline-status-halted")
    seen: dict[str, object] = {}

    def _fake_target(
        docker: str, instance: contract_client.Instance, timeout: float = 10.0
    ) -> contract_client.OfflineTarget:
        seen["instance"] = instance.container_id
        return contract_client.OfflineTarget(
            image="img", mounts=(), exec_user="agent"
        )

    def _fake_offline(
        docker: str,
        target: contract_client.OfflineTarget,
        argv: list[str],
        timeout: float = 10.0,
    ) -> contract_client.ExecResult:
        assert argv == ["status"]
        return expected

    monkeypatch.setattr(contract_client, "inspect_offline_target", _fake_target)
    monkeypatch.setattr(contract_client, "invoke_offline", _fake_offline)

    status = host.read_status("cid-beta")

    assert seen["instance"] == "cid-beta"
    assert status.instance_state == "stopped"
    assert status.has_attempt is False


def test_read_command_by_request_id_online(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fetching a command returns its acknowledgement and timestamp."""
    host = _host_with_instance(
        monkeypatch, _instance("alpha", "cid-alpha", state="running")
    )
    expected = _exec_from_fixture("command-found")
    captured: list[list[str]] = []

    def _fake_invoke(
        docker: str,
        instance: contract_client.Instance,
        argv: list[str],
        timeout: float = 10.0,
    ) -> contract_client.ExecResult:
        captured.append(list(argv))
        return expected

    monkeypatch.setattr(contract_client, "invoke", _fake_invoke)

    command = host.read_command("cid-alpha", "req-9d8f2a1b")

    assert captured == [["command", "req-9d8f2a1b"]]
    assert command.request_id == "req-3f1c9a2b7d10"
    assert command.kind == "stop"
    assert command.acknowledgement == "accepted"
    assert command.created_at.year == 2026


def test_read_command_not_found_maps_to_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unknown request id is a rejection with its reason."""
    host = _host_with_instance(
        monkeypatch, _instance("alpha", "cid-alpha", state="running")
    )
    expected = _exec_from_fixture("command-not-found")
    monkeypatch.setattr(
        contract_client,
        "invoke",
        lambda docker, instance, argv, timeout=10.0: expected,
    )

    with pytest.raises(HostError) as excinfo:
        host.read_command("cid-alpha", "req-missing")

    assert excinfo.value.outcome == "rejected"


def test_offline_attempts_list_maps_finished_and_attention(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Offline `attempts list` keeps newest-first summaries."""
    host = _host_with_instance(
        monkeypatch, _instance("beta", "cid-beta", state="exited")
    )
    listed = _exec_from_fixture("attempts-list")
    monkeypatch.setattr(
        contract_client,
        "inspect_offline_target",
        lambda docker, instance, timeout=10.0: contract_client.OfflineTarget(
            image="img", mounts=(), exec_user="agent"
        ),
    )
    monkeypatch.setattr(
        contract_client,
        "invoke_offline",
        lambda docker, target, argv, timeout=10.0: listed,
    )

    attempts = host.read_attempts_offline("cid-beta")

    assert [entry.attempt_id for entry in attempts] == ["#42/1", "2026-11-06T08:01:10Z"]
    assert all(entry.finished for entry in attempts)
    assert all(not entry.attention_required for entry in attempts)


def test_request_stop_sends_orch_id_and_expect_repo(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`stop` carries the given `orch-` id and `--expect-repo`."""
    host = _host_with_instance(
        monkeypatch, _instance("alpha", "cid-alpha", state="running")
    )
    identity = _exec_from_fixture("identity")
    monkeypatch.setattr(
        contract_client,
        "invoke",
        lambda docker, instance, argv, timeout=10.0: identity,
    )
    captured: dict[str, object] = {}

    def _fake_retry(
        docker: str,
        instance: contract_client.Instance,
        argv: list[str],
        request_id: str,
        timeout: float | None = None,
        max_attempts: int | None = None,
        backoff_base: float = 0.05,
        sleep: object = None,
    ) -> tuple[contract_client.ExecResult, dict[str, object]]:
        captured["argv"] = list(argv)
        captured["request_id"] = request_id
        envelope = contract_client.interpret(_exec_from_fixture("stop-accepted"))
        return (_exec_from_fixture("stop-accepted"), envelope)

    monkeypatch.setattr(contract_client, "invoke_mutation_with_retry", _fake_retry)

    host.request_stop("cid-alpha", "orch-abc123", "example-owner/example-repo")

    assert captured["argv"] == [
        "stop",
        "--request-id",
        "orch-abc123",
        "--expect-repo",
        "example-owner/example-repo",
    ]
    assert captured["request_id"] == "orch-abc123"


def test_ambiguous_stop_is_retried_with_same_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An ambiguous `stop` resends the same id instead of resubmitting."""
    instance = _instance("alpha", "cid-alpha", state="running")
    fleet = _fleet(instance)
    monkeypatch.setattr(
        contract_client, "discover", lambda docker, timeout=10.0: fleet
    )
    host = DockerContractHost(docker="docker")
    identity = _exec_from_fixture("identity")
    ambiguous = documents.load_fixture("agent-unreachable")
    accepted = _exec_from_fixture("stop-accepted")
    calls: list[list[str]] = []

    def _fake_invoke(
        docker: str,
        inst: contract_client.Instance,
        argv: list[str],
        timeout: float = 10.0,
        context: str | None = None,
    ) -> contract_client.ExecResult:
        if argv == ["identity"]:
            return identity
        calls.append(list(argv))
        if len(calls) == 1:
            return contract_client.ExecResult(
                exit_code=int(ambiguous["exit_code"]),
                stdout=str(ambiguous["stdout"]).encode(),
                stderr=b"",
            )
        return accepted

    monkeypatch.setattr(contract_client, "invoke", _fake_invoke)
    # Do not sleep between the ambiguous retry.
    host.request_stop("cid-alpha", "orch-same-id", "example-owner/example-repo")

    assert len(calls) == 2
    assert calls[0] == calls[1]
    assert calls[0] == [
        "stop",
        "--request-id",
        "orch-same-id",
        "--expect-repo",
        "example-owner/example-repo",
    ]


def test_request_resume_sends_orch_id_and_expect_repo(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`resume` carries the given `orch-` id and `--expect-repo`."""
    host = _host_with_instance(
        monkeypatch, _instance("alpha", "cid-alpha", state="running")
    )
    identity = _exec_from_fixture("identity")
    monkeypatch.setattr(
        contract_client,
        "invoke",
        lambda docker, instance, argv, timeout=10.0: identity,
    )
    captured: dict[str, object] = {}

    def _fake_retry(
        docker: str,
        instance: contract_client.Instance,
        argv: list[str],
        request_id: str,
        timeout: float | None = None,
        max_attempts: int | None = None,
        backoff_base: float = 0.05,
        sleep: object = None,
    ) -> tuple[contract_client.ExecResult, dict[str, object]]:
        captured["argv"] = list(argv)
        envelope = contract_client.interpret(_exec_from_fixture("resume-accepted"))
        return (_exec_from_fixture("resume-accepted"), envelope)

    monkeypatch.setattr(contract_client, "invoke_mutation_with_retry", _fake_retry)

    host.request_resume("cid-alpha", "orch-resume-1", "example-owner/example-repo")

    assert captured["argv"] == [
        "resume",
        "--request-id",
        "orch-resume-1",
        "--expect-repo",
        "example-owner/example-repo",
    ]


def test_rejected_stop_maps_to_rejected_with_reason(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A producer rejection keeps its reason under `rejected`."""
    host = _host_with_instance(
        monkeypatch, _instance("alpha", "cid-alpha", state="running")
    )
    identity = _exec_from_fixture("identity")
    rejected = _exec_from_fixture("rejected")
    monkeypatch.setattr(
        contract_client,
        "invoke",
        lambda docker, instance, argv, timeout=10.0: identity,
    )

    def _fake_retry(
        docker: str,
        instance: contract_client.Instance,
        argv: list[str],
        request_id: str,
        timeout: float | None = None,
        max_attempts: int | None = None,
        backoff_base: float = 0.05,
        sleep: object = None,
    ) -> tuple[contract_client.ExecResult, dict[str, object]]:
        envelope = contract_client.interpret(rejected)
        return (rejected, envelope)

    monkeypatch.setattr(contract_client, "invoke_mutation_with_retry", _fake_retry)

    with pytest.raises(HostError) as excinfo:
        host.request_stop("cid-alpha", "orch-rej", "example-owner/example-repo")

    assert excinfo.value.outcome == "rejected"


def test_unsupported_stop_maps_to_incompatible(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unsupported operation is `incompatible`, never a retry."""
    host = _host_with_instance(
        monkeypatch, _instance("alpha", "cid-alpha", state="running")
    )
    identity = _exec_from_fixture("identity")
    unsupported = _exec_from_fixture("unsupported")
    monkeypatch.setattr(
        contract_client,
        "invoke",
        lambda docker, instance, argv, timeout=10.0: identity,
    )

    def _fake_retry(
        docker: str,
        instance: contract_client.Instance,
        argv: list[str],
        request_id: str,
        timeout: float | None = None,
        max_attempts: int | None = None,
        backoff_base: float = 0.05,
        sleep: object = None,
    ) -> tuple[contract_client.ExecResult, dict[str, object]]:
        envelope = contract_client.interpret(unsupported)
        return (unsupported, envelope)

    monkeypatch.setattr(contract_client, "invoke_mutation_with_retry", _fake_retry)

    with pytest.raises(HostError) as excinfo:
        host.request_stop("cid-alpha", "orch-unsup", "example-owner/example-repo")

    assert excinfo.value.outcome == "incompatible"


def test_unreadable_status_maps_to_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Malformed producer output is `unavailable` with its reason."""
    host = _host_with_instance(
        monkeypatch, _instance("alpha", "cid-alpha", state="running")
    )
    broken = _exec_from_fixture("malformed-non-json")
    monkeypatch.setattr(
        contract_client,
        "invoke",
        lambda docker, instance, argv, timeout=10.0: broken,
    )

    with pytest.raises(HostError) as excinfo:
        host.read_status("cid-alpha")

    assert excinfo.value.outcome == "unavailable"


def test_docker_start_and_stop_by_container_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`docker start`/`docker stop` address the container id."""
    import subprocess as _subprocess

    seen: list[list[str]] = []

    def _fake_run(
        argv: list[str],
        capture_output: bool = True,
        timeout: float | None = None,
        check: bool = False,
    ) -> _subprocess.CompletedProcess[bytes]:
        seen.append(list(argv))
        return _subprocess.CompletedProcess(list(argv), 0, b"", b"")

    monkeypatch.setattr(subprocess, "run", _fake_run)
    host = DockerContractHost(docker="docker")
    host.start("cid-alpha")
    host.stop("cid-alpha")

    assert seen[0][:3] == ["docker", "start", "cid-alpha"]
    assert seen[1][:3] == ["docker", "stop", "cid-alpha"]


def test_docker_stop_outlasts_the_docker_grace_period(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`docker stop` may wait out its grace period before SIGKILL.

    The call's own timeout must be longer than that grace period, or a
    Worker that ignores SIGTERM always looks like an unreadable Docker.
    """
    import subprocess as _subprocess

    seen: list[float | None] = []

    def _fake_run(
        argv: list[str],
        capture_output: bool = True,
        timeout: float | None = None,
        check: bool = False,
    ) -> _subprocess.CompletedProcess[bytes]:
        seen.append(timeout)
        return _subprocess.CompletedProcess(list(argv), 0, b"", b"")

    monkeypatch.setattr(subprocess, "run", _fake_run)
    host = DockerContractHost(docker="docker", timeout=10.0)
    host.stop("cid-alpha")

    assert seen[0] is not None
    # Docker's 10 s grace period, plus the Host's own 10 s for the daemon.
    assert seen[0] >= 10.0 + 10.0


def test_docker_start_failure_maps_to_domain_outcome(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failing docker start keeps its exit code."""
    import subprocess as _subprocess

    def _fake_run(
        argv: list[str],
        capture_output: bool = True,
        timeout: float | None = None,
        check: bool = False,
    ) -> _subprocess.CompletedProcess[bytes]:
        return _subprocess.CompletedProcess(list(argv), 1, b"", b"no such container")

    monkeypatch.setattr(subprocess, "run", _fake_run)
    host = DockerContractHost(docker="docker")
    with pytest.raises(HostError) as excinfo:
        host.start("cid-missing")
    assert excinfo.value.outcome == "start-failed"
    assert excinfo.value.exit_code == 1


def test_docker_start_transport_maps_to_docker_unreadable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A missing Docker binary is docker-unreadable."""
    from agent_orchestrator.host import DockerUnreadableError

    def _boom(
        argv: list[str],
        capture_output: bool = True,
        timeout: float | None = None,
        check: bool = False,
    ) -> subprocess.CompletedProcess[bytes]:
        raise FileNotFoundError("no docker")

    monkeypatch.setattr(subprocess, "run", _boom)
    host = DockerContractHost(docker="docker")
    with pytest.raises(DockerUnreadableError) as excinfo:
        host.start("cid-alpha")
    assert excinfo.value.outcome == "docker-unreadable"


def test_offline_attempts_marks_unfinished_and_retained(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unfinished Attempts stay unfinished; attention is kept."""
    host = _host_with_instance(
        monkeypatch, _instance("beta", "cid-beta", state="exited")
    )
    listed = contract_client.ExecResult(
        exit_code=0,
        stdout=json.dumps(
            {
                "contract": "1.0",
                "ok": True,
                "result": {
                    "attempts": [
                        {
                            "attempt_id": "att-u",
                            "issue": {"number": 7, "title": "t"},
                            "started_at": "2026-11-06T08:50:00Z",
                            "finished_at": None,
                            "lifecycle_state": "active",
                            "outcome": None,
                            "delivery": None,
                            "attention_required": True,
                            "sealed": False,
                            "sealed_at": None,
                        }
                    ],
                    "next_cursor": None,
                },
            }
        ).encode(),
        stderr=b"",
    )
    monkeypatch.setattr(
        contract_client,
        "inspect_offline_target",
        lambda docker, instance, timeout=10.0: contract_client.OfflineTarget(
            image="img", mounts=(), exec_user="agent"
        ),
    )
    monkeypatch.setattr(
        contract_client,
        "invoke_offline",
        lambda docker, target, argv, timeout=10.0: listed,
    )

    attempts = host.read_attempts_offline("cid-beta")

    assert len(attempts) == 1
    assert attempts[0].finished is False
    assert attempts[0].attention_required is True


def test_offline_attempts_follows_next_cursor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Paged `attempts list` output is concatenated newest-first."""
    host = _host_with_instance(
        monkeypatch, _instance("beta", "cid-beta", state="exited")
    )
    first = contract_client.ExecResult(
        exit_code=0,
        stdout=json.dumps(
            {
                "contract": "1.0",
                "ok": True,
                "result": {
                    "attempts": [
                        {
                            "attempt_id": "#42/1",
                            "issue": {"number": 42, "title": "t"},
                            "started_at": "2026-11-06T08:50:00Z",
                            "finished_at": "2026-11-06T09:10:00Z",
                            "lifecycle_state": "finished",
                            "outcome": None,
                            "delivery": None,
                            "attention_required": False,
                            "sealed": True,
                            "sealed_at": "2026-11-06T09:10:30Z",
                        }
                    ],
                    "next_cursor": "cursor-1",
                },
            }
        ).encode(),
        stderr=b"",
    )
    second = contract_client.ExecResult(
        exit_code=0,
        stdout=json.dumps(
            {
                "contract": "1.0",
                "ok": True,
                "result": {
                    "attempts": [
                        {
                            "attempt_id": "#41/1",
                            "issue": {"number": 41, "title": "t"},
                            "started_at": "2026-11-06T08:01:10Z",
                            "finished_at": "2026-11-06T08:44:52Z",
                            "lifecycle_state": "finished",
                            "outcome": None,
                            "delivery": None,
                            "attention_required": False,
                            "sealed": True,
                            "sealed_at": "2026-11-06T08:45:01Z",
                        }
                    ],
                    "next_cursor": None,
                },
            }
        ).encode(),
        stderr=b"",
    )
    seen_argv: list[list[str]] = []

    def _fake_offline(
        docker: str,
        target: contract_client.OfflineTarget,
        argv: list[str],
        timeout: float = 10.0,
    ) -> contract_client.ExecResult:
        seen_argv.append(list(argv))
        return first if len(seen_argv) == 1 else second

    monkeypatch.setattr(
        contract_client,
        "inspect_offline_target",
        lambda docker, instance, timeout=10.0: contract_client.OfflineTarget(
            image="img", mounts=(), exec_user="agent"
        ),
    )
    monkeypatch.setattr(contract_client, "invoke_offline", _fake_offline)

    attempts = host.read_attempts_offline("cid-beta")

    assert [entry.attempt_id for entry in attempts] == ["#42/1", "#41/1"]
    assert seen_argv[1] == ["attempts", "list", "--before", "cursor-1"]


def _require_docker_image() -> str:
    """Return the stub-producer image, skipping without Docker."""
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
    return image


def _make_stub_container(image: str, worker_name: str) -> tuple[str, str, str]:
    """Start a labelled stub-producer container with a volume; return ids."""
    volume = f"orch-test-{uuid.uuid4().hex[:10]}-data"
    container = f"orch-test-{uuid.uuid4().hex[:10]}"
    subprocess.run(
        ["docker", "volume", "create", volume],
        check=False,
        capture_output=True,
        timeout=10,
    )
    run = subprocess.run(
        [
            "docker",
            "run",
            "-d",
            "--name",
            container,
            "--volume",
            f"{volume}:/data",
            "--env",
            "CONTRACT_REPOSITORY=example-owner/example-repo",
            "--env",
            "CONTRACT_CAPABILITIES=",
            "--label",
            "io.github.lbacik.agent-operator.contract=1",
            "--label",
            f"io.github.lbacik.agent-operator.instance={worker_name}",
            "--label",
            "io.github.lbacik.agent-operator.backend=coding-agent",
            "--label",
            "io.github.lbacik.agent-operator.exec-user=agent",
            image,
            "sleep",
            "infinity",
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert run.returncode == 0, run.stderr
    # The Offline Read runs without the environment, so the repository
    # and capabilities live on the volume like the harness writes them.
    config = json.dumps(
        {"repository": "example-owner/example-repo", "capabilities": []}
    )
    script = (
        "import os\n"
        "path='/data/agent-operator-contract.config.json'\n"
        "tmp=path+'.tmp'\n"
        f"open(tmp,'w').write({config!r})\n"
        "os.replace(tmp,path)\n"
    )
    written = subprocess.run(
        ["docker", "exec", "-i", "--user", "agent", container, "python3", "-"],
        input=script,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert written.returncode == 0, written.stderr
    inspected = subprocess.run(
        ["docker", "inspect", "--format", "{{.Id}}", container],
        capture_output=True,
        text=True,
        timeout=10,
    )
    container_id = inspected.stdout.strip()
    return (container, container_id, volume)


def _remove_stub_container(container: str, volume: str) -> None:
    """Remove one stub container and its volume, ignoring failures."""
    subprocess.run(
        ["docker", "rm", "--force", container],
        capture_output=True,
        timeout=15,
    )
    subprocess.run(
        ["docker", "volume", "rm", volume], capture_output=True, timeout=15
    )


@pytest.mark.docker
def test_docker_online_status_against_stub_producers() -> None:
    """Online `status` over stub producers reports domain values."""
    image = _require_docker_image()
    worker_name = f"orch-status-{uuid.uuid4().hex[:8]}"
    container, container_id, volume = _make_stub_container(image, worker_name)
    try:
        host = DockerContractHost(docker="docker")
        rows = host.discover()
        assert worker_name in [row.worker_name for row in rows]
        status = host.read_status(container_id)
        assert status.intake in ("open", "closed")
        assert status.instance_state != ""
        for command in status.recent_commands:
            assert command.request_id != ""
            assert command.created_at.tzinfo is not None
    finally:
        _remove_stub_container(container, volume)


@pytest.mark.docker
def test_docker_stop_resume_with_orch_id_against_stub_producers() -> None:
    """`stop`/`resume` send the `orch-` id with `--expect-repo`."""
    image = _require_docker_image()
    worker_name = f"orch-mut-{uuid.uuid4().hex[:8]}"
    container, container_id, volume = _make_stub_container(image, worker_name)
    try:
        host = DockerContractHost(docker="docker")
        request_id = f"orch-{uuid.uuid4().hex[:12]}"
        host.request_stop(container_id, request_id, "example-owner/example-repo")
        status = host.read_status(container_id)
        assert status.intake == "closed"
        assert status.pending_stop == request_id or any(
            command.request_id == request_id for command in status.recent_commands
        )
        fetched = host.read_command(container_id, request_id)
        assert fetched.request_id == request_id
        assert fetched.kind == "stop"
        resume_id = f"orch-{uuid.uuid4().hex[:12]}"
        host.request_resume(container_id, resume_id, "example-owner/example-repo")
        reopened = host.read_status(container_id)
        assert reopened.intake == "open"
    finally:
        _remove_stub_container(container, volume)


@pytest.mark.docker
def test_docker_offline_reads_against_stub_producers() -> None:
    """Offline Reads serve `status` and `attempts list` for a stopped Worker."""
    image = _require_docker_image()
    worker_name = f"orch-off-{uuid.uuid4().hex[:8]}"
    container, container_id, volume = _make_stub_container(image, worker_name)
    try:
        host = DockerContractHost(docker="docker")
        host.stop(container_id)
        rows = {row.container_id: row for row in host.discover()}
        assert rows[container_id].docker_state == "stopped"
        status = host.read_status(container_id)
        assert status.instance_state == "stopped"
        attempts: Sequence[object] = host.read_attempts_offline(container_id)
        assert isinstance(attempts, tuple)
        host.start(container_id)
        rows = {row.container_id: row for row in host.discover()}
        assert rows[container_id].docker_state == "running"
    finally:
        _remove_stub_container(container, volume)
