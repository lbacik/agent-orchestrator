"""Docker Host Queue Counts on contract 1.4: `queue list` online and the Probe."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any

import pytest

from agent_operator_contract import client as contract_client
from agent_operator_contract import documents
from agent_orchestrator.docker_host import DockerContractHost
from agent_orchestrator.host import (
    QueueReading,
    QueueUnavailableError,
    QueueUnsupportedError,
)
from tests.conftest import (
    StubWorkerFactory,
    exec_result_from_fixture,
    make_instance,
    mock_discovery,
)

REPO = "example-owner/example-repo"


def _identity(
    capabilities: list[str],
    *,
    mode: str = "online",
    repository: str | None = REPO,
) -> contract_client.ExecResult:
    """Build an `identity` reply advertising the given capabilities.

    ``repository=None`` is an Unstarted Worker's offline answer (contract 1.4).
    """
    doc = {
        "contract": "1.4",
        "ok": True,
        "result": {
            "agent_version": "0.9.0",
            "backend": "coding-agent",
            "capabilities": capabilities,
            "contract": {"major": 1, "minor": 4},
            "mode": mode,
            "process_started_at": (
                None if mode == "offline" else "2026-11-06T08:00:00Z"
            ),
            "repository": repository,
        },
    }
    return contract_client.ExecResult(
        exit_code=0, stdout=(json.dumps(doc) + "\n").encode(), stderr=b""
    )


def _online(
    monkeypatch: pytest.MonkeyPatch,
    capabilities: list[str],
    queue_reply: contract_client.ExecResult,
    *,
    repository: str | None = REPO,
) -> list[list[str]]:
    """Serve `identity` and `queue list` online; return the argv sent."""
    mock_discovery(monkeypatch, make_instance("alpha", "cid-alpha", state="running"))
    sent: list[list[str]] = []

    def _fake_invoke(
        docker: str,
        instance: contract_client.Instance,
        argv: list[str],
        timeout: float = 10.0,
        context: str | None = None,
    ) -> contract_client.ExecResult:
        sent.append(list(argv))
        if argv == ["identity"]:
            return _identity(capabilities, repository=repository)
        return queue_reply

    monkeypatch.setattr(contract_client, "invoke", _fake_invoke)
    return sent


def _keys(reading: QueueReading) -> list[str]:
    return [item.key() for item in reading.items]


def test_queue_list_on_running_worker_returns_items_and_complete(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A running Worker's eligible items come back by `repository#number`."""
    sent = _online(monkeypatch, ["queue"], exec_result_from_fixture("queue-list"))
    host = DockerContractHost(docker="docker")

    reading = host.read_queue("cid-alpha")

    assert _keys(reading) == [f"{REPO}#42", f"{REPO}#51", f"{REPO}#57"]
    assert reading.complete is True
    assert sent == [["identity"], ["queue", "list"]]


def test_queue_list_incomplete_read_is_not_complete(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A tracker read cut short is a lower bound, never a whole count."""
    _online(monkeypatch, ["queue"], exec_result_from_fixture("queue-list-incomplete"))
    host = DockerContractHost(docker="docker")

    reading = host.read_queue("cid-alpha")

    assert _keys(reading) == [f"{REPO}#42"]
    assert reading.complete is False


def test_queue_list_with_fewer_items_than_count_is_not_complete(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A list capped below `count` makes the items a lower bound."""
    _online(monkeypatch, ["queue"], exec_result_from_fixture("queue-list-truncated"))
    host = DockerContractHost(docker="docker")

    reading = host.read_queue("cid-alpha")

    assert len(reading.items) == 2
    assert reading.complete is False


def test_worker_without_queue_capability_is_unsupported(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No `queue` capability: unsupported, and `queue list` is never sent."""
    sent = _online(monkeypatch, ["stop-after"], exec_result_from_fixture("queue-list"))
    host = DockerContractHost(docker="docker")

    with pytest.raises(QueueUnsupportedError):
        host.read_queue("cid-alpha")

    assert sent == [["identity"]]


def test_producer_unsupported_reply_is_unsupported(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A producer refusing `queue list` as unsupported maps to unsupported."""
    _online(monkeypatch, ["queue"], exec_result_from_fixture("queue-list-unsupported"))
    host = DockerContractHost(docker="docker")

    with pytest.raises(QueueUnsupportedError):
        host.read_queue("cid-alpha")


def test_unreadable_tracker_is_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unreadable tracker is unavailable, never a zero Queue Count."""
    _online(monkeypatch, ["queue"], exec_result_from_fixture("queue-list-unavailable"))
    host = DockerContractHost(docker="docker")

    with pytest.raises(QueueUnavailableError):
        host.read_queue("cid-alpha")


def test_invalid_queue_list_result_is_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A result that breaks the QueueList shape is unavailable."""
    doc = {
        "contract": "1.3",
        "ok": True,
        "result": {
            "complete": True,
            "count": {"basis": "measured", "unit": "count", "value": 0},
            "items": [
                {"kind": "issue", "lane": "sweep", "number": 1, "repository": REPO}
            ],
            "observed_at": "2026-11-06T09:12:03Z",
        },
    }
    reply = contract_client.ExecResult(
        exit_code=0, stdout=(json.dumps(doc) + "\n").encode(), stderr=b""
    )
    _online(monkeypatch, ["queue"], reply)
    host = DockerContractHost(docker="docker")

    with pytest.raises(QueueUnavailableError):
        host.read_queue("cid-alpha")


def _reply_for(*repositories: str) -> contract_client.ExecResult:
    """A `queue list` reply with one item per given repository, numbered 3 up."""
    doc = {
        "contract": "1.4",
        "ok": True,
        "result": {
            "complete": True,
            "count": {
                "basis": "measured",
                "unit": "count",
                "value": len(repositories),
            },
            "items": [
                {
                    "kind": "issue",
                    "lane": "sweep",
                    "number": 3 + index,
                    "repository": repository,
                }
                for index, repository in enumerate(repositories)
            ],
            "observed_at": "2026-11-06T09:12:03Z",
        },
    }
    return contract_client.ExecResult(
        exit_code=0, stdout=(json.dumps(doc) + "\n").encode(), stderr=b""
    )


def test_item_of_another_repository_is_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An item outside the Target Repository never reaches Demand."""
    _online(monkeypatch, ["queue"], _reply_for("someone-else/other-repo"))
    host = DockerContractHost(docker="docker")

    with pytest.raises(QueueUnavailableError):
        host.read_queue("cid-alpha")


def test_item_repository_is_compared_case_insensitively(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A differently cased repository is the Target Repository's spelling."""
    _online(monkeypatch, ["queue"], _reply_for(REPO.upper()))
    host = DockerContractHost(docker="docker")

    reading = host.read_queue("cid-alpha")

    assert _keys(reading) == [f"{REPO}#3"]


def test_online_identity_without_repository_is_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Online, an `identity` naming no repository stays invalid."""
    sent = _online(
        monkeypatch, ["queue"], exec_result_from_fixture("queue-list"), repository=None
    )
    host = DockerContractHost(docker="docker")

    with pytest.raises(QueueUnavailableError):
        host.read_queue("cid-alpha")

    assert sent == [["identity"]]


def test_queue_list_on_stopped_worker_is_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stopped Worker is read through a Probe, never online."""
    mock_discovery(monkeypatch, make_instance("alpha", "cid-alpha", state="exited"))

    def _no_invoke(*args: object, **kwargs: object) -> contract_client.ExecResult:
        raise AssertionError("a stopped Worker must not be read online")

    monkeypatch.setattr(contract_client, "invoke", _no_invoke)
    host = DockerContractHost(docker="docker")

    with pytest.raises(QueueUnavailableError):
        host.read_queue("cid-alpha")


def test_queue_list_for_unknown_container_is_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A Worker that left the Inventory is unavailable."""
    mock_discovery(monkeypatch, make_instance("alpha", "cid-other", state="running"))
    host = DockerContractHost(docker="docker")

    with pytest.raises(QueueUnavailableError):
        host.read_queue("cid-alpha")


# --- Probe -----------------------------------------------------------------

_FAKE_DOCKER = """\
import json, os, sys, time
record = {"argv": sys.argv[1:], "token": os.environ.get("TRACKER_TOKEN")}
with open(os.environ["FAKE_DOCKER_LOG"], "a") as handle:
    handle.write(json.dumps(record) + "\\n")
release = os.environ.get("FAKE_DOCKER_RELEASE")
while release and sys.argv[1] == "run" and not os.path.exists(release):
    time.sleep(0.02)
reply = json.load(open(os.environ["FAKE_DOCKER_REPLY"]))
sys.stdout.write(reply["stdout"])
sys.exit(reply["exit_code"])
"""


def _exec_fake_docker_through_interpreter(
    monkeypatch: pytest.MonkeyPatch, path: Path
) -> None:
    """Launch the fake `docker` script through the interpreter.

    `tmp_path` may live on a `noexec` filesystem (this Worker's `/tmp`
    does), where executing the script fails with permission denied even
    with the execute bit set. Re-executing it through `sys.executable`
    only needs read permission, and the script observes the same
    `sys.argv[1:]` as a direct exec, so the recorded calls are unchanged.
    """
    real_popen = subprocess.Popen

    def _popen(argv: Any, *args: Any, **kwargs: Any) -> Any:
        if (
            isinstance(argv, (list, tuple))
            and len(argv) > 0
            and str(argv[0]) == str(path)
        ):
            argv = [sys.executable, str(path), *list(argv[1:])]
        return real_popen(argv, *args, **kwargs)

    monkeypatch.setattr(subprocess, "Popen", _popen)


_REPO_ROOT = Path(__file__).resolve().parent.parent


def _can_execute(directory: Path) -> bool:
    """Return True when a fresh executable runs from ``directory``."""
    probe = directory / f".exec-probe-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    try:
        probe.write_text("#!/bin/sh\nexit 0\n")
        probe.chmod(0o755)
        subprocess.run(
            [str(probe)],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        return True
    except OSError:
        return False
    finally:
        probe.unlink(missing_ok=True)


class _FakeDocker:
    """A `docker` executable that records each call and answers a fixture."""

    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        bindir = tmp_path
        self._exec_tmp: tempfile.TemporaryDirectory[str] | None = None
        if not _can_execute(tmp_path):
            # `/tmp` may be mounted `noexec` (as on some CI Workers): a
            # script there can never run as `docker`. Fall back to an
            # executable directory inside the checkout; it is removed with
            # the `_FakeDocker` once the test releases it.
            self._exec_tmp = tempfile.TemporaryDirectory(
                prefix=".fake-docker-", dir=str(_REPO_ROOT)
            )
            bindir = Path(self._exec_tmp.name)
        self.path = bindir / "docker"
        self.path.write_text(f"#!{sys.executable}\n{_FAKE_DOCKER}")
        self.path.chmod(0o755)
        _exec_fake_docker_through_interpreter(monkeypatch, self.path)
        self.log = tmp_path / "calls.jsonl"
        self.reply = tmp_path / "reply.json"
        self.release = tmp_path / "release"
        monkeypatch.setenv("FAKE_DOCKER_LOG", str(self.log))
        monkeypatch.setenv("FAKE_DOCKER_REPLY", str(self.reply))
        self.answer("queue-list-probe")

    def answer(self, fixture: str) -> None:
        doc = documents.load_fixture(fixture)
        self.reply.write_text(
            json.dumps({"stdout": doc["stdout"], "exit_code": doc["exit_code"]})
        )

    def answer_with(self, result: contract_client.ExecResult) -> None:
        self.reply.write_text(
            json.dumps(
                {"stdout": result.stdout.decode(), "exit_code": result.exit_code}
            )
        )

    def hold(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Keep every `docker run` running until ``let_go``."""
        monkeypatch.setenv("FAKE_DOCKER_RELEASE", str(self.release))

    def let_go(self) -> None:
        self.release.write_text("")

    def calls(self) -> list[dict[str, object]]:
        if not self.log.exists():
            return []
        return [json.loads(line) for line in self.log.read_text().splitlines()]


def _probe_target() -> contract_client.ProbeTarget:
    return contract_client.ProbeTarget(
        image="sha256:image",
        mounts=(contract_client.VolumeMount("volume", "alpha-data", "/data"),),
        exec_user="agent",
        networks=("tracker-net",),
        command=("agent", "worker"),
        environment=(("TRACKER_TOKEN", "s3cret-token"),),
    )


def _stopped(
    monkeypatch: pytest.MonkeyPatch,
    capabilities: list[str],
    *,
    repository: str | None = REPO,
) -> list[list[str]]:
    """A stopped Worker whose Offline Read `identity` advertises capabilities.

    ``repository=None`` makes it an Unstarted Worker.
    """
    mock_discovery(monkeypatch, make_instance("alpha", "cid-alpha", state="exited"))
    offline: list[list[str]] = []

    def _fake_offline(
        docker: str,
        target: contract_client.OfflineTarget,
        argv: list[str],
        timeout: float = 10.0,
        context: str | None = None,
    ) -> contract_client.ExecResult:
        offline.append(list(argv))
        return _identity(capabilities, mode="offline", repository=repository)

    monkeypatch.setattr(
        contract_client,
        "inspect_offline_target",
        lambda docker, instance, timeout=10.0, context=None: contract_client.OfflineTarget(
            image="sha256:image", mounts=(), exec_user="agent"
        ),
    )
    monkeypatch.setattr(contract_client, "invoke_offline", _fake_offline)
    monkeypatch.setattr(
        contract_client,
        "inspect_probe_target",
        lambda docker, instance, timeout=10.0, context=None: _probe_target(),
    )
    return offline


def _poll_until_done(
    host: DockerContractHost, probe_id: str, deadline: float = 10.0
) -> QueueReading:
    end = time.monotonic() + deadline
    while time.monotonic() < end:
        reading = host.poll_probe(probe_id)
        if reading is not None:
            return reading
        time.sleep(0.02)
    raise AssertionError("the Probe did not finish")


def test_probe_returns_queue_count_of_stopped_worker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A Probe reads a stopped Worker's queue through `docker run --probe`."""
    docker = _FakeDocker(tmp_path, monkeypatch)
    offline = _stopped(monkeypatch, ["queue"])
    host = DockerContractHost(docker=str(docker.path))

    probe_id = host.start_probe("cid-alpha")
    reading = _poll_until_done(host, probe_id)

    assert _keys(reading) == [f"{REPO}#42", f"{REPO}#57"]
    assert reading.complete is True
    assert offline == [["identity"]]
    [call] = docker.calls()
    argv = call["argv"]
    assert isinstance(argv, list)
    assert argv[0] == "run"
    assert argv[-6:] == ["--probe", "queue", "list", "--", "agent", "worker"]
    assert ["--network", "tracker-net"] == argv[
        argv.index("--network") : argv.index("--network") + 2
    ]
    # The credential reaches the Probe through the process environment only.
    assert ["-e", "TRACKER_TOKEN"] == argv[argv.index("-e") : argv.index("-e") + 2]
    assert "s3cret-token" not in " ".join(str(item) for item in argv)
    assert call["token"] == "s3cret-token"


def test_probe_does_not_block_while_running(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Polling an unfinished Probe answers None at once."""
    docker = _FakeDocker(tmp_path, monkeypatch)
    docker.hold(monkeypatch)
    _stopped(monkeypatch, ["queue"])
    host = DockerContractHost(docker=str(docker.path))

    probe_id = host.start_probe("cid-alpha")
    started = time.monotonic()
    assert host.poll_probe(probe_id) is None
    assert time.monotonic() - started < 1.0

    docker.let_go()
    reading = _poll_until_done(host, probe_id)
    assert len(reading.items) == 2


def test_only_one_probe_runs_at_a_time(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A second Probe cannot start while the first still runs."""
    docker = _FakeDocker(tmp_path, monkeypatch)
    docker.hold(monkeypatch)
    _stopped(monkeypatch, ["queue"])
    host = DockerContractHost(docker=str(docker.path))

    first = host.start_probe("cid-alpha")
    with pytest.raises(QueueUnavailableError):
        host.start_probe("cid-alpha")

    docker.let_go()
    _poll_until_done(host, first)
    second = host.start_probe("cid-alpha")
    _poll_until_done(host, second)


def test_stopped_worker_without_queue_capability_is_never_probed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No `queue` in the Offline Read `identity`: unsupported, no Probe."""
    docker = _FakeDocker(tmp_path, monkeypatch)
    _stopped(monkeypatch, ["stop-after"])
    host = DockerContractHost(docker=str(docker.path))

    with pytest.raises(QueueUnsupportedError):
        host.start_probe("cid-alpha")

    assert docker.calls() == []


def test_unstarted_worker_advertising_queue_is_probed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An Unstarted Worker is probed like any stopped Worker (contract 1.4)."""
    docker = _FakeDocker(tmp_path, monkeypatch)
    offline = _stopped(monkeypatch, ["queue"], repository=None)
    host = DockerContractHost(docker=str(docker.path))

    reading = _poll_until_done(host, host.start_probe("cid-alpha"))

    assert _keys(reading) == [f"{REPO}#42", f"{REPO}#57"]
    assert reading.complete is True
    assert offline == [["identity"]]


def test_unstarted_worker_offline_identity_fixture_is_probed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The contract's `offline-identity-unstarted` reply is no read failure."""
    docker = _FakeDocker(tmp_path, monkeypatch)
    _stopped(monkeypatch, ["queue"])
    monkeypatch.setattr(
        contract_client,
        "invoke_offline",
        lambda docker, target, argv, timeout=10.0, context=None: (
            exec_result_from_fixture("offline-identity-unstarted")
        ),
    )
    host = DockerContractHost(docker=str(docker.path))

    reading = _poll_until_done(host, host.start_probe("cid-alpha"))

    assert len(reading.items) == 2


def test_unstarted_worker_without_queue_capability_is_never_probed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An Unstarted Worker not advertising `queue` is still unsupported."""
    docker = _FakeDocker(tmp_path, monkeypatch)
    _stopped(monkeypatch, ["stop-after"], repository=None)
    host = DockerContractHost(docker=str(docker.path))

    with pytest.raises(QueueUnsupportedError):
        host.start_probe("cid-alpha")

    assert docker.calls() == []


def test_unstarted_worker_probe_keeps_every_repository_reported(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With no Target Repository known, no item is foreign (spec 7.7).

    Items keep the repository spelling the Probe reported.
    """
    docker = _FakeDocker(tmp_path, monkeypatch)
    docker.answer_with(_reply_for("Owner-A/Repo", "owner-b/other"))
    _stopped(monkeypatch, ["queue"], repository=None)
    host = DockerContractHost(docker=str(docker.path))

    reading = _poll_until_done(host, host.start_probe("cid-alpha"))

    assert _keys(reading) == ["Owner-A/Repo#3", "owner-b/other#4"]


def test_probe_item_outside_a_known_target_repository_is_unavailable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A Worker with a known Target Repository keeps the foreign-item check."""
    docker = _FakeDocker(tmp_path, monkeypatch)
    docker.answer_with(_reply_for(REPO, "someone-else/other-repo"))
    _stopped(monkeypatch, ["queue"])
    host = DockerContractHost(docker=str(docker.path))

    probe_id = host.start_probe("cid-alpha")
    with pytest.raises(QueueUnavailableError):
        _poll_until_done(host, probe_id)


def test_running_worker_is_never_probed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A running Worker is read online, so its Probe is unavailable."""
    docker = _FakeDocker(tmp_path, monkeypatch)
    mock_discovery(monkeypatch, make_instance("alpha", "cid-alpha", state="running"))
    host = DockerContractHost(docker=str(docker.path))

    with pytest.raises(QueueUnavailableError):
        host.start_probe("cid-alpha")

    assert docker.calls() == []


def test_worker_stopped_since_the_last_discovery_is_probed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A Worker cached as running but stopped since is probed, not refused."""
    docker = _FakeDocker(tmp_path, monkeypatch)
    mock_discovery(monkeypatch, make_instance("alpha", "cid-alpha", state="running"))
    host = DockerContractHost(docker=str(docker.path))
    host.discover()
    _stopped(monkeypatch, ["queue"])

    reading = _poll_until_done(host, host.start_probe("cid-alpha"))

    assert len(reading.items) == 2


def test_worker_started_before_the_probe_is_not_probed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The fresh inspect right before the Probe refuses a running container."""
    docker = _FakeDocker(tmp_path, monkeypatch)
    _stopped(monkeypatch, ["queue"])

    def _running(
        docker: str,
        instance: contract_client.Instance,
        timeout: float = 10.0,
        context: str | None = None,
    ) -> contract_client.ProbeTarget:
        raise contract_client.InstanceRunningError(instance.name, "a Probe")

    monkeypatch.setattr(contract_client, "inspect_probe_target", _running)
    host = DockerContractHost(docker=str(docker.path))

    with pytest.raises(QueueUnavailableError):
        host.start_probe("cid-alpha")

    assert docker.calls() == []


@pytest.mark.parametrize(
    ("fixture", "error"),
    [
        ("queue-list-unavailable", QueueUnavailableError),
        ("queue-list-unsupported", QueueUnsupportedError),
        ("queue-list-probe-running", QueueUnavailableError),
    ],
)
def test_probe_failures_map_to_queue_outcomes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    fixture: str,
    error: type[Exception],
) -> None:
    """A failed Probe maps to unavailable or unsupported, never a zero count."""
    docker = _FakeDocker(tmp_path, monkeypatch)
    docker.answer(fixture)
    _stopped(monkeypatch, ["queue"])
    host = DockerContractHost(docker=str(docker.path))

    probe_id = host.start_probe("cid-alpha")
    with pytest.raises(error):
        _poll_until_done(host, probe_id)


def test_probe_past_its_timeout_is_unavailable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A Probe that outlives its budget is stopped and unavailable."""
    docker = _FakeDocker(tmp_path, monkeypatch)
    docker.hold(monkeypatch)
    _stopped(monkeypatch, ["queue"])
    host = DockerContractHost(docker=str(docker.path), queue_timeout=0.2)

    probe_id = host.start_probe("cid-alpha")
    time.sleep(0.4)
    with pytest.raises(QueueUnavailableError):
        host.poll_probe(probe_id)

    # Another Probe may start again.
    docker.let_go()
    _poll_until_done(host, host.start_probe("cid-alpha"))


def test_polling_an_unknown_probe_is_unavailable() -> None:
    """A probe id the Host never issued is unavailable."""
    host = DockerContractHost(docker="docker")

    with pytest.raises(QueueUnavailableError):
        host.poll_probe("probe-unknown")


# --- Live Docker against contract 1.4 stub producers ----------------------


@pytest.mark.docker
def test_docker_queue_list_and_probe_against_stub_producers(
    stub_image: str, stub_worker: StubWorkerFactory
) -> None:
    """`queue list` online and a Probe once stopped read the same Queue Count."""
    worker = stub_worker(
        stub_image,
        capabilities=["queue"],
        eligible=[7, 9],
        backend="stub",
        command=(),
    )
    host = DockerContractHost(docker="docker")

    online = host.read_queue(worker.container_id)
    assert _keys(online) == [f"{REPO}#7", f"{REPO}#9"]
    assert online.complete is True

    worker.stop()
    probed = _poll_until_done(
        host, host.start_probe(worker.container_id), deadline=60.0
    )
    assert _keys(probed) == _keys(online)
    assert probed.complete is True
    # The Probe never started the Worker itself.
    states = {row.container_id: row.docker_state for row in host.discover()}
    assert states[worker.container_id] == "stopped"


@pytest.mark.docker
def test_docker_worker_without_queue_capability_is_unsupported(
    stub_image: str, stub_worker: StubWorkerFactory
) -> None:
    """A Worker not advertising `queue` is unsupported online and stopped."""
    worker = stub_worker(
        stub_image, capabilities=[], eligible=[7], backend="stub", command=()
    )
    host = DockerContractHost(docker="docker")

    with pytest.raises(QueueUnsupportedError):
        host.read_queue(worker.container_id)

    worker.stop()
    with pytest.raises(QueueUnsupportedError):
        host.start_probe(worker.container_id)


@pytest.mark.docker
def test_docker_unstarted_worker_is_read_offline_and_probed(
    stub_image: str, stub_worker: StubWorkerFactory
) -> None:
    """A Worker created but never started: Gate clear, probed (contract 1.4)."""
    worker = stub_worker(
        stub_image,
        capabilities=["queue"],
        eligible=[7, 9],
        backend="stub",
        command=(),
        started=False,
    )
    host = DockerContractHost(docker="docker")
    states = {row.container_id: row.docker_state for row in host.discover()}
    assert states[worker.container_id] == "stopped"

    status = host.read_status(worker.container_id)
    assert status.intake == "open"
    assert status.has_attempt is False
    assert status.has_retained_attempt is False
    assert status.repository == ""

    probed = _poll_until_done(
        host, host.start_probe(worker.container_id), deadline=60.0
    )
    assert _keys(probed) == [f"{REPO}#7", f"{REPO}#9"]
    assert probed.complete is True
    # Neither read started the Worker itself.
    states = {row.container_id: row.docker_state for row in host.discover()}
    assert states[worker.container_id] == "stopped"
