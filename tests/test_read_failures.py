"""Failed host reads are visible in the process log and the Operation log.

A failed status, Offline Read, Probe or online queue read logs one
`WARNING` per change of cause for each (Worker, read kind), and one `INFO`
when that read recovers. A failed fresh action status read is the skip
code `status-unreadable` with its cause, not `status-pending`, and Probe
failures carry their cause as `detail`.
"""

import logging
import time
from collections.abc import Callable
from datetime import datetime, timedelta, timezone

import pytest

from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import (
    DiscoveredContainer,
    HostError,
    QueueItem,
    QueueReading,
    QueueUnavailableError,
)
from agent_orchestrator.operation_log import OperationEntry, format_entry_text
from agent_orchestrator.read_failures import (
    DETAIL_LIMIT,
    OFFLINE_READ,
    PROBE,
    STATUS_READ,
    ReadFailureLog,
    cap_detail,
)
from agent_orchestrator.state_store import StateStore

READ_LOGGER = "agent_orchestrator.read_failures"


def utc(hour: int = 12, minute: int = 0) -> datetime:
    """Return a fixed UTC morning for read-failure fixtures."""
    return datetime(2026, 12, 5, hour, minute, tzinfo=timezone.utc)


def make_clock(current: list[datetime]) -> Callable[[], datetime]:
    """Return an injected clock reading the mutable `current[0]`."""

    def clock() -> datetime:
        return current[0]

    return clock


def stopped(name: str) -> DiscoveredContainer:
    """Return a stopped container fixture with the queue capability."""
    return DiscoveredContainer(
        container_id=f"c-{name}",
        worker_name=name,
        engine="engine-a",
        docker_state="stopped",
        capabilities=("queue",),
    )


def running(name: str) -> DiscoveredContainer:
    """Return a running container fixture with the queue capability."""
    return DiscoveredContainer(
        container_id=f"c-{name}",
        worker_name=name,
        engine="engine-a",
        docker_state="running",
        capabilities=("queue",),
    )


def make_core(
    host: FakeHost, current: list[datetime] | None = None
) -> OrchestratorCore:
    """Build an in-memory core on the host and run its first cycle."""
    clock = make_clock(current if current is not None else [utc()])
    core = OrchestratorCore(host, StateStore(None, clock=clock))
    core.cycle()
    return core


def skip_entries(core: OrchestratorCore, worker_name: str) -> list[OperationEntry]:
    """Return the skip entries logged for one Worker, oldest first."""
    return [
        entry
        for entry in core.operation_entries()
        if entry.action == "skip" and entry.worker_name == worker_name
    ]


def skips(core: OrchestratorCore, worker_name: str) -> list[str]:
    """Return the skip codes logged for one Worker, oldest first."""
    return [str(entry.reason["code"]) for entry in skip_entries(core, worker_name)]


def probe_entries(core: OrchestratorCore) -> list[OperationEntry]:
    """Return every `probe` entry, oldest first."""
    return [entry for entry in core.operation_entries() if entry.action == "probe"]


def read_records(
    caplog: pytest.LogCaptureFixture, level: int, kind: str
) -> list[logging.LogRecord]:
    """Return the read-failure process-log records of one level and kind."""
    return [
        record
        for record in caplog.records
        if record.name == READ_LOGGER
        and record.levelno == level
        and kind in record.getMessage()
    ]


def start_candidate(host: FakeHost) -> OrchestratorCore:
    """A stopped selected Worker with Demand and a known gate, RUN off."""
    host.set_queue_items("solo", [QueueItem("org/repo", 1)])
    core = make_core(host)
    core.set_selected("solo", True)
    core.set_running_limit(1)
    return core


# --- status-unreadable ------------------------------------------------------


def test_failed_status_read_logs_status_unreadable_with_cause() -> None:
    """A status read that raises is `status-unreadable`, never `status-pending`."""
    host = FakeHost([stopped("solo")])
    core = start_candidate(host)
    host.status_read_errors["solo"] = HostError("unavailable", "boom")
    core.set_run_enabled(True)
    for _ in range(4):
        core.cycle()
    assert "status-pending" not in skips(core, "solo")
    unreadable = [
        entry
        for entry in skip_entries(core, "solo")
        if entry.reason["code"] == "status-unreadable"
    ]
    assert len(unreadable) == 1
    assert "HostError: boom" in unreadable[0].reason["detail"]
    assert host.start_calls == []


def test_status_read_in_flight_stays_status_pending() -> None:
    """A read that has not answered yet is still `status-pending`."""
    host = FakeHost([stopped("solo")])
    core = start_candidate(host)
    host.hold_status_reads = True
    core.set_run_enabled(True)
    for _ in range(4):
        core.cycle()
    assert "status-pending" in skips(core, "solo")
    assert "status-unreadable" not in skips(core, "solo")
    assert host.start_calls == []


def test_status_read_past_budget_after_failure_is_status_pending() -> None:
    """A failed read followed by one dropped past its budget is pending again."""
    host = FakeHost([stopped("solo")])
    current = [utc()]
    host.set_queue_items("solo", [QueueItem("org/repo", 1)])
    core = make_core(host, current)
    core.set_selected("solo", True)
    core.set_running_limit(1)
    host.status_read_errors["solo"] = HostError("unavailable", "boom")
    core.set_run_enabled(True)
    for _ in range(3):
        core.cycle()
    assert skips(core, "solo")[-1] == "status-unreadable"
    host.status_read_errors.clear()
    host.hold_status_reads = True
    for _ in range(3):
        current[0] += timedelta(seconds=61)
        core.cycle()
    assert skips(core, "solo")[-1] == "status-pending"
    assert host.start_calls == []


def test_status_read_success_after_failure_starts_the_worker() -> None:
    """Once the status read answers again, RUN acts as before."""
    host = FakeHost([stopped("solo")])
    core = start_candidate(host)
    host.status_read_errors["solo"] = HostError("unavailable", "boom")
    core.set_run_enabled(True)
    for _ in range(3):
        core.cycle()
    assert host.start_calls == []
    host.status_read_errors.clear()
    for _ in range(3):
        core.cycle()
    assert host.start_calls == ["c-solo"]


class BlockingStatusHost(FakeHost):
    """A Fake Host with only the blocking `read_status`, no background pair."""

    start_status_read = None  # type: ignore[assignment]
    poll_status_read = None  # type: ignore[assignment]


def test_thread_fallback_failure_becomes_status_unreadable_detail() -> None:
    """The exception a fallback thread stored is the skip's `detail`."""
    host = BlockingStatusHost([stopped("solo")])
    host.set_queue_items("solo", [QueueItem("org/repo", 1)])
    core = make_core(host)
    core.set_selected("solo", True)
    core.set_running_limit(1)
    for _ in range(5):
        time.sleep(0.02)
        core.cycle()
    host.status_read_errors["solo"] = HostError("unavailable", "boom")
    core.set_run_enabled(True)
    for _ in range(6):
        time.sleep(0.02)
        core.cycle()
    unreadable = [
        entry
        for entry in skip_entries(core, "solo")
        if entry.reason["code"] == "status-unreadable"
    ]
    assert len(unreadable) == 1
    assert "HostError: boom" in unreadable[0].reason["detail"]
    assert host.start_calls == []


def test_failed_drain_victim_status_is_status_unreadable() -> None:
    """A Drain victim whose status read fails is never stopped."""
    host = FakeHost([running("low"), running("high")])
    core = make_core(host)
    core.set_selected("low", True)
    core.set_selected("high", True)
    core.set_priority("low", 10)
    core.set_priority("high", 90)
    core.cycle()
    host.status_read_errors["low"] = HostError("unavailable", "boom")
    core.set_running_limit(1)
    core.set_run_enabled(True)
    for _ in range(4):
        core.cycle()
    assert "status-unreadable" in skips(core, "low")
    assert "status-pending" not in skips(core, "low")
    assert all(call[0] != "c-low" for call in host.contract_stop_calls)
    assert "c-low" not in host.stop_calls


def test_failed_preemption_successor_status_takes_no_slot() -> None:
    """A successor whose status read fails is never handed a slot."""
    host = FakeHost([running("low"), stopped("high")])
    host.set_queue_items(
        "high", [QueueItem("org/repo", 1), QueueItem("org/repo", 2)]
    )
    host.set_queue_items("low", [QueueItem("org/repo", 1)])
    core = make_core(host)
    core.set_selected("low", True)
    core.set_selected("high", True)
    core.set_priority("low", 10)
    core.set_priority("high", 90)
    for _ in range(3):
        core.cycle()
    host.status_read_errors["high"] = HostError("unavailable", "boom")
    core.set_running_limit(1)
    core.set_run_enabled(True)
    for _ in range(4):
        core.cycle()
    assert "status-unreadable" in skips(core, "high")
    assert "status-pending" not in skips(core, "high")
    assert core.drains_in_progress == ()
    assert host.contract_stop_calls == []
    assert host.start_calls == []


# --- Probe detail -------------------------------------------------------------


class ProbeErrorHost(FakeHost):
    """A Fake Host whose Probe start or poll raises a configured exception."""

    start_error: Exception | None = None
    poll_error: Exception | None = None

    def start_probe(self, container_id: str) -> str:
        """Raise the configured start error, or start a Probe."""
        if self.start_error is not None:
            raise self.start_error
        return super().start_probe(container_id)

    def poll_probe(self, probe_id: str) -> QueueReading | None:
        """Raise the configured poll error, or poll the Probe."""
        if self.poll_error is not None:
            raise self.poll_error
        return super().poll_probe(probe_id)


def probe_core(host: ProbeErrorHost) -> OrchestratorCore:
    """Select one stopped Worker so the Probe lane starts and collects it."""
    core = make_core(host)
    core.set_selected("solo", True)
    core.cycle()
    core.cycle()
    return core


@pytest.mark.parametrize(
    ("error", "cause"),
    [
        (RuntimeError("kaboom"), "RuntimeError: kaboom"),
        (
            QueueUnavailableError("tracker gone", reason="unknown"),
            "QueueUnavailableError: tracker gone",
        ),
        (
            HostError("unavailable", "identity names no Target Repository."),
            "HostError: identity names no Target Repository.",
        ),
    ],
)
@pytest.mark.parametrize("stage", ["start", "poll"])
def test_failed_probe_entry_carries_detail(
    stage: str, error: Exception, cause: str
) -> None:
    """A Probe failure keeps `reason: unknown` and adds the cause as detail."""
    host = ProbeErrorHost([stopped("solo")])
    if stage == "start":
        host.start_error = error
    else:
        host.poll_error = error
    core = probe_core(host)
    entries = probe_entries(core)
    assert entries, "the Probe lane read the Worker"
    entry = entries[-1]
    assert entry.outcome == "unavailable"
    assert entry.reason["reason"] == "unknown"
    assert entry.reason["detail"] == cause
    assert entry.reason["container_id"] == "c-solo"


def test_probe_with_known_reason_carries_detail() -> None:
    """A known reason code keeps its code and also carries the cause."""
    host = ProbeErrorHost([stopped("solo")])
    host.poll_error = QueueUnavailableError(
        "rate limited", reason="tracker_unreachable"
    )
    core = probe_core(host)
    entry = probe_entries(core)[-1]
    assert entry.reason["reason"] == "tracker_unreachable"
    assert entry.reason["detail"] == "QueueUnavailableError: rate limited"


def test_long_probe_detail_is_capped() -> None:
    """A cause past the cap is cut to `DETAIL_LIMIT` characters ending in `…`."""
    host = ProbeErrorHost([stopped("solo")])
    host.start_error = RuntimeError("x" * 400)
    core = probe_core(host)
    detail = probe_entries(core)[-1].reason["detail"]
    assert len(detail) == DETAIL_LIMIT
    assert detail.endswith("…")
    assert detail.startswith("RuntimeError: xxx")


def test_counted_probe_has_no_detail() -> None:
    """A Probe that counts its items carries no `detail`."""
    host = ProbeErrorHost([stopped("solo")])
    core = probe_core(host)
    entry = probe_entries(core)[-1]
    assert entry.outcome == "counted"
    assert "detail" not in entry.reason


def test_cap_detail_keeps_short_text() -> None:
    """Text within the cap is kept as is."""
    assert cap_detail("HostError: boom") == "HostError: boom"
    exact = "y" * DETAIL_LIMIT
    assert cap_detail(exact) == exact


# --- process log ---------------------------------------------------------------


def test_failed_gate_status_read_logs_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A failing gate status read names the Worker, the kind and the cause."""
    caplog.set_level(logging.INFO, logger=READ_LOGGER)
    host = FakeHost([stopped("solo")])
    host.status_read_errors["solo"] = HostError("unavailable", "boom")
    make_core(host)
    records = read_records(caplog, logging.WARNING, "status read")
    assert len(records) == 1
    message = records[0].getMessage()
    assert "solo" in message
    assert "HostError: boom" in message


def test_failed_offline_read_logs_warning(caplog: pytest.LogCaptureFixture) -> None:
    """A failing Offline Read names the Worker, the kind and the cause."""
    caplog.set_level(logging.INFO, logger=READ_LOGGER)
    host = FakeHost([stopped("solo")])
    host.fail_offline_attempts.add("c-solo")
    make_core(host)
    records = read_records(caplog, logging.WARNING, "Offline Read")
    assert len(records) == 1
    message = records[0].getMessage()
    assert "solo" in message
    assert "HostError: Fake offline attempts failed: c-solo." in message


def test_failed_online_queue_read_logs_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A failing online queue read names the Worker, the kind and the cause."""
    caplog.set_level(logging.INFO, logger=READ_LOGGER)
    host = FakeHost([running("solo")])
    host.set_queue_unavailable("solo", reason="tracker_unreachable")
    core = make_core(host)
    core.set_selected("solo", True)
    core.cycle()
    records = read_records(caplog, logging.WARNING, "online queue read")
    assert len(records) == 1
    message = records[0].getMessage()
    assert "solo" in message
    assert "QueueUnavailableError:" in message


def test_failed_probe_logs_warning(caplog: pytest.LogCaptureFixture) -> None:
    """A failing Probe names the Worker, the kind and the cause."""
    caplog.set_level(logging.INFO, logger=READ_LOGGER)
    host = ProbeErrorHost([stopped("solo")])
    host.start_error = RuntimeError("kaboom")
    probe_core(host)
    records = read_records(caplog, logging.WARNING, "Probe")
    assert len(records) == 1
    message = records[0].getMessage()
    assert "solo" in message
    assert "RuntimeError: kaboom" in message


def test_repeated_failure_logs_once_per_cause_and_recovery(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Same cause: one WARNING; new cause: another; success: one INFO."""
    caplog.set_level(logging.INFO, logger=READ_LOGGER)
    host = FakeHost([stopped("solo")])
    host.status_read_errors["solo"] = HostError("unavailable", "boom")
    current: list[datetime] = [utc()]
    core = make_core(host, current)
    for _ in range(5):
        core.cycle()
    assert len(read_records(caplog, logging.WARNING, "status read")) == 1
    host.status_read_errors["solo"] = HostError("unavailable", "bang")
    current[0] = current[0] + timedelta(seconds=301)
    for _ in range(3):
        core.cycle()
    assert len(read_records(caplog, logging.WARNING, "status read")) == 2
    host.status_read_errors.clear()
    current[0] = current[0] + timedelta(seconds=301)
    for _ in range(3):
        core.cycle()
    assert len(read_records(caplog, logging.INFO, "status read")) == 1
    host.status_read_errors["solo"] = HostError("unavailable", "bang")
    current[0] = current[0] + timedelta(seconds=301)
    core.cycle()
    assert len(read_records(caplog, logging.WARNING, "status read")) == 3


def test_read_failure_log_tracks_kinds_separately(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Each (Worker, read kind) is deduped on its own."""
    caplog.set_level(logging.INFO, logger=READ_LOGGER)
    log = ReadFailureLog()
    log.failed("a", STATUS_READ, "HostError: boom")
    log.failed("a", OFFLINE_READ, "HostError: boom")
    log.failed("b", STATUS_READ, "HostError: boom")
    log.failed("a", STATUS_READ, "HostError: boom")
    log.succeeded("a", PROBE)
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    infos = [r for r in caplog.records if r.levelno == logging.INFO]
    assert len(warnings) == 3
    assert infos == []


# --- rendering -------------------------------------------------------------------


def run_entry(
    action: str, reason: dict[str, object], outcome: str
) -> OperationEntry:
    """Return one `run` entry for the renderer."""
    return OperationEntry(
        seq=1,
        recorded_at=utc(),
        operation_id="op-1",
        source="run",
        worker_name="solo",
        action=action,
        reason=dict(reason),
        outcome=outcome,
    )


def test_failed_probe_text_shows_detail() -> None:
    """The rendered Probe failure shows the detail after the reason."""
    text = format_entry_text(
        run_entry(
            "probe",
            {
                "container_id": "c-solo",
                "error": "unavailable",
                "reason": "unknown",
                "detail": "HostError: boom",
            },
            "unavailable",
        )
    )
    assert "(reason: unknown; detail: HostError: boom)" in text


def test_failed_probe_text_without_detail_is_unchanged() -> None:
    """An old Probe entry without detail renders as before."""
    text = format_entry_text(
        run_entry(
            "probe",
            {"container_id": "c-solo", "error": "unavailable", "reason": "unknown"},
            "unavailable",
        )
    )
    assert text == (
        f"{utc().isoformat()} run probed Worker solo (container c-solo):"
        " probe unavailable (reason: unknown) (unavailable)"
    )


def test_status_unreadable_skip_text_shows_detail() -> None:
    """The rendered `status-unreadable` skip shows its detail."""
    text = format_entry_text(
        run_entry(
            "skip",
            {"code": "status-unreadable", "detail": "HostError: boom"},
            "skipped",
        )
    )
    assert text == (
        f"{utc().isoformat()} run skipped Worker solo:"
        " status-unreadable (detail: HostError: boom) (skipped)"
    )


def test_skip_text_without_detail_is_unchanged() -> None:
    """A skip without detail renders as before."""
    text = format_entry_text(
        run_entry("skip", {"code": "status-pending"}, "skipped")
    )
    assert text == (
        f"{utc().isoformat()} run skipped Worker solo: status-pending (skipped)"
    )
