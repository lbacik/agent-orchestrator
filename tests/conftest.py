"""Shared pytest configuration."""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import uuid
from collections.abc import Callable, Generator, Sequence
from pathlib import Path

import pytest

from agent_operator_contract import client as contract_client
from agent_operator_contract import documents

REQUIRE_DOCKER_ENV = "REQUIRE_DOCKER"
"""Set to ``1`` where Docker tests must run: a skipped one then fails."""

STUB_PRODUCER_IMAGE_ENV = "STUB_PRODUCER_IMAGE"
"""Environment variable overriding the stub-producer image under test."""

_PINNED_CONTRACT_REF_RE = re.compile(r'agent-operator-contract@(v[0-9][0-9.]*)"')
"""Pinned contract ref in ``pyproject.toml``, parsed the way CI does."""


def pinned_contract_ref(pyproject_path: Path | None = None) -> str | None:
    """Return the pinned agent-operator-contract ref (for example ``v1.4.0``).

    The ref is parsed from ``pyproject.toml`` the same way
    ``.github/workflows/ci.yml`` does, so the default stub-producer tag
    tracks the pin. Returns ``None`` when the pin cannot be read.
    """
    path = (
        pyproject_path
        if pyproject_path is not None
        else Path(__file__).resolve().parent.parent / "pyproject.toml"
    )
    try:
        text = path.read_text(encoding="utf-8")
    except OSError:
        return None
    match = _PINNED_CONTRACT_REF_RE.search(text)
    if match is None:
        return None
    return match.group(1)


def default_stub_producer_image(pyproject_path: Path | None = None) -> str:
    """Return the default stub-producer image tag for the pinned contract.

    The tag carries the pinned contract ref (for example
    ``stub-producer:v1.4.0``) so a stale local ``stub-producer:ci`` is never
    used silently: a missing versioned tag skips with a message naming the
    tag to build. An explicit ``STUB_PRODUCER_IMAGE`` override still wins.
    """
    ref = pinned_contract_ref(pyproject_path)
    if ref is None:
        return "stub-producer:ci"
    return f"stub-producer:{ref}"


DEFAULT_STUB_PRODUCER_IMAGE = default_stub_producer_image()
"""Stub-producer image used when the environment does not override it."""

STUB_REPOSITORY = "example-owner/example-repo"
"""Repository advertised by stub-producer Workers in Docker tests."""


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


def require_stub_image() -> str:
    """Return the stub-producer image, skipping without Docker or the image.

    A missing versioned default tag skips with the pinned contract ref and
    the tag to build, so a stale local image is never mistaken for a product
    failure. An explicit ``STUB_PRODUCER_IMAGE`` override still wins.
    """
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
    image = os.environ.get(STUB_PRODUCER_IMAGE_ENV, DEFAULT_STUB_PRODUCER_IMAGE)
    inspect_image = subprocess.run(
        ["docker", "image", "inspect", image],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=10,
    )
    if inspect_image.returncode != 0:
        pinned = pinned_contract_ref()
        if pinned is not None and image == f"stub-producer:{pinned}":
            pytest.skip(
                f"stub-producer image {image!r} not built "
                f"for pinned contract {pinned!r}; build it with: "
                f"git clone --depth 1 --branch {pinned} "
                "https://github.com/lbacik/agent-operator-contract "
                "<contract-dir> && docker build "
                "-f <contract-dir>/stub-producer/Dockerfile "
                f"-t {image!r} <contract-dir>"
            )
        if pinned is not None:
            pytest.skip(
                f"stub-producer image {image!r} not built "
                f"(pinned contract {pinned!r})"
            )
        pytest.skip(f"stub-producer image {image!r} not built")
    return image


@pytest.fixture
def stub_image() -> str:
    """The stub-producer image, skipping without a Docker daemon or image."""
    return require_stub_image()


def make_instance(
    name: str,
    container_id: str,
    *,
    backend: str = "coding-agent",
    contract: str = "1",
    exec_user: str = "agent",
    state: str = "running",
) -> contract_client.Instance:
    """Build one discovered Worker for a mocked discovery."""
    return contract_client.Instance(
        name=name,
        container_id=container_id,
        backend=backend,
        contract=contract,
        exec_user=exec_user,
        state=state,
    )


def mock_discovery(
    monkeypatch: pytest.MonkeyPatch,
    *instances: contract_client.Instance,
) -> contract_client.Fleet:
    """Patch contract discovery to return exactly the given Workers."""
    counts: dict[str, int] = {}
    for item in instances:
        counts[item.name] = counts.get(item.name, 0) + 1
    duplicates = frozenset(name for name, count in counts.items() if count > 1)
    fleet = contract_client.Fleet(instances=tuple(instances), duplicates=duplicates)
    monkeypatch.setattr(contract_client, "discover", lambda docker, timeout=10.0: fleet)
    return fleet


def exec_result_from_fixture(name: str) -> contract_client.ExecResult:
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


class StubWorker:
    """A labelled stub-producer Worker with a state volume.

    The Worker carries the discovery labels and the volume layout the
    Offline Read expects, and is removed with :meth:`remove`.

    With ``started=False`` it is an Unstarted Worker, like harness ``setup``
    with ``started: false``: the container is created, never run, and its
    volume records the capabilities but no Target Repository.

    Setup never leaks: when any step after ``docker volume create`` fails
    or is interrupted, the container and volume are removed before the
    error propagates.
    """

    container_id: str
    """Container id reported by ``docker run`` once the Worker exists."""

    def __init__(
        self,
        image: str,
        *,
        worker_name: str | None = None,
        capabilities: Sequence[str] = (),
        eligible: Sequence[int] = (),
        backend: str = "coding-agent",
        repository: str = STUB_REPOSITORY,
        command: Sequence[str] = ("sleep", "infinity"),
        started: bool = True,
    ) -> None:
        suffix = uuid.uuid4().hex[:10]
        self.worker_name = (
            worker_name if worker_name is not None else f"orch-test-{suffix}"
        )
        self.name = (
            f"orch-test-{uuid.uuid4().hex[:10]}"
            if worker_name is not None
            else self.worker_name
        )
        self.container = self.name
        self.volume = f"{self.name}-data"
        subprocess.run(
            ["docker", "volume", "create", self.volume],
            check=True,
            capture_output=True,
            timeout=10,
        )
        try:
            run = subprocess.run(
                [
                    "docker",
                    *(["run", "-d"] if started else ["create"]),
                    "--name",
                    self.name,
                    "--volume",
                    f"{self.volume}:/data",
                    "--env",
                    f"CONTRACT_REPOSITORY={repository}",
                    "--env",
                    f"CONTRACT_CAPABILITIES={','.join(capabilities)}",
                    "--label",
                    "io.github.lbacik.agent-operator.contract=1",
                    "--label",
                    f"io.github.lbacik.agent-operator.instance={self.worker_name}",
                    "--label",
                    f"io.github.lbacik.agent-operator.backend={backend}",
                    "--label",
                    "io.github.lbacik.agent-operator.exec-user=agent",
                    image,
                    *command,
                ],
                capture_output=True,
                text=True,
                timeout=30,
            )
            assert run.returncode == 0, run.stderr
            self.container_id = run.stdout.strip()
            # The Offline Read runs without the environment, so the repository
            # and capabilities live on the volume like the harness writes them.
            # An Unstarted Worker's engine never ran to record its repository.
            config: dict[str, object] = {"capabilities": list(capabilities)}
            if started:
                config["repository"] = repository
            script = (
                "import json, os\n"
                "def put(name, doc):\n"
                "    path = '/data/' + name\n"
                "    open(path + '.tmp', 'w').write(json.dumps(doc))\n"
                "    os.replace(path + '.tmp', path)\n"
                f"put('agent-operator-contract.config.json', {config!r})\n"
            )
            if eligible:
                state: dict[str, object] = {
                    "issues": {
                        str(n): {"eligible": True, "title": f"#{n}"} for n in eligible
                    },
                }
                if started:
                    # Seeded closed, so no Claim takes an issue. An Unstarted
                    # Worker keeps its Intake open: it never runs to claim.
                    state["intake"] = "closed"
                script += f"put('agent-operator-contract.json', {state!r})\n"
            if started:
                writer = ["exec", "-i", "--user", "agent", self.name, "python3", "-"]
            else:
                # A throwaway container of the image writes the volume, as
                # the harness does, so the Worker itself is never started.
                writer = [
                    "run",
                    "--rm",
                    "-i",
                    "--network",
                    "none",
                    "--user",
                    "agent",
                    "--volume",
                    f"{self.volume}:/data",
                    "--entrypoint",
                    "python3",
                    image,
                    "-",
                ]
            written = subprocess.run(
                ["docker", *writer],
                input=script,
                capture_output=True,
                text=True,
                timeout=15,
            )
            assert written.returncode == 0, written.stderr
        except BaseException:
            try:
                self.remove()
            except BaseException:
                pass
            raise

    def stop(self) -> None:
        """Stop the Worker, skipping Docker's grace period."""
        # The stub's `sleep` ignores SIGTERM; skip Docker's grace period.
        subprocess.run(
            ["docker", "stop", "--time", "0", self.name],
            check=True,
            capture_output=True,
            timeout=30,
        )

    def remove(self) -> None:
        """Remove the Worker container and its volume, ignoring failures."""
        subprocess.run(
            ["docker", "rm", "--force", self.name],
            capture_output=True,
            timeout=30,
        )
        subprocess.run(
            ["docker", "volume", "rm", self.volume],
            capture_output=True,
            timeout=30,
        )


StubWorkerFactory = Callable[..., StubWorker]
"""Factory creating stub-producer Workers that are removed after the test."""


@pytest.fixture
def stub_worker() -> Generator[StubWorkerFactory, None, None]:
    """Create stub-producer Workers that are removed after the test.

    Docker tests run against the active Docker context, so point it at a
    local daemon before running ``pytest -m docker`` to avoid creating
    stub containers on a shared host.
    """
    workers: list[StubWorker] = []

    def _make(
        image: str,
        *,
        worker_name: str | None = None,
        capabilities: Sequence[str] = (),
        eligible: Sequence[int] = (),
        backend: str = "coding-agent",
        repository: str = STUB_REPOSITORY,
        command: Sequence[str] = ("sleep", "infinity"),
        started: bool = True,
    ) -> StubWorker:
        worker = StubWorker(
            image,
            worker_name=worker_name,
            capabilities=capabilities,
            eligible=eligible,
            backend=backend,
            repository=repository,
            command=command,
            started=started,
        )
        workers.append(worker)
        return worker

    yield _make
    for worker in workers:
        worker.remove()
