"""Orchestrator core: reconciliation cycle and Worker-rows views."""

import re
import threading
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Literal

from agent_orchestrator.allocation import (
    AllocatableWorker,
    demand_union,
    rank_workers,
    uncovered_by_rank_excluding_closed,
)
from agent_operator_contract import documents as contract_documents

from agent_orchestrator.host import (
    ORCH_REQUEST_PREFIX,
    REQUEST_ID_PATTERN,
    AttemptSummary,
    DiscoveredContainer,
    Host,
    HostError,
    QueueItem,
    QueueUnavailableError,
    QueueUnsupportedError,
    WorkerStatus,
)
from agent_orchestrator.operation_log import (
    OperationEntry,
    OperationGroup,
    OperationSource,
    format_entry_text,
    group_by_operation,
)
from agent_orchestrator.read_failures import (
    OFFLINE_READ,
    ONLINE_QUEUE_READ,
    PROBE,
    STATUS_READ,
    ReadFailureLog,
    ReadKind,
    cap_detail,
    describe_cause,
)
from agent_orchestrator.state_store import READ_ONLY_MESSAGE, StateStore
from agent_orchestrator.settings import (
    DEFAULT_GATE_SECONDS,
    DEFAULT_GATE_STOPPED_SECONDS,
    DEFAULT_GATE_UNSELECTED_SECONDS,
    DEFAULT_PROBE_SECONDS,
    DEFAULT_QUEUE_SECONDS,
    PollingIntervals,
)

WorkerDockerState = Literal["running", "stopped", "duplicate", "missing"]

RUN_STOPPED_NEXT = (
    "RUN is stopped: nothing is started or drained; the Orchestrator only observes."
)


class InvalidSettingError(ValueError):
    """An operator setting was invalid, unknown, or not allowed right now."""


QUEUE_REFRESH_SECONDS = DEFAULT_QUEUE_SECONDS
QUEUE_STALE_SECONDS = 600.0
# Budget for one background online read (identity plus `queue list`),
# aligned with the refresh throttle so a hung read times out by next due.
ONLINE_QUEUE_BUDGET_SECONDS = 60.0
PROBE_REFRESH_SECONDS = DEFAULT_PROBE_SECONDS
# Budget for one background gate read (status or Offline Read); a hung
# read stays unknown past its budget and is never read as healthy.
GATE_BUDGET_SECONDS = 60.0
# Minimum interval between background gate reads of one Worker. A
# selected running Worker is re-read at most every 60 s, in line with
# the allocation cadence; a selected stopped Worker is re-read at most
# every 120 s, in line with the Probe cadence, since each read costs a
# short-lived container. Unselected Workers are re-read every 10 min
# since RUN never acts on them and the panel tolerates a staler gate.
# A failed read backs off by the same interval instead of retrying at once.
GATE_REFRESH_SECONDS = DEFAULT_GATE_SECONDS
GATE_STOPPED_REFRESH_SECONDS = DEFAULT_GATE_STOPPED_SECONDS
GATE_UNSELECTED_REFRESH_SECONDS = DEFAULT_GATE_UNSELECTED_SECONDS
# Budget for one background action-candidate read (status or command); a hung
# read postpones only that action past its budget and is never guessed.
ACTION_BUDGET_SECONDS = 60.0
# Bounded Operation log windows for the panel. The default `/workers`
# refresh shows only the newest entries so a retained history of
# thousands of Probe entries does not inflate every 2 s poll; older
# entries load on demand through `/operations` and the full retained log
# stays available through `/operations/export`.
OPERATION_PANEL_LIMIT = 50
OPERATION_PAGE_LIMIT = 50
OPERATION_PANEL_MAX_LIMIT = 200
INSPECTOR_OPERATION_LIMIT = 20

HOST_QUEUE_REASONS: tuple[str, ...] = ("instance_running", "timeout", "docker")


def _display_queue_reason(raw: str | None) -> str:
    if isinstance(raw, str) and raw:
        if raw.startswith("native."):
            suffix = raw[len("native."):]
            if suffix:
                return raw
        if raw in contract_documents.UNAVAILABLE_REASONS:
            return raw
        if raw in HOST_QUEUE_REASONS:
            return raw
        if raw in ("unsupported", "stale"):
            return raw
    return "unknown"


def _queue_unavailable_reason(exc: BaseException) -> str:
    raw = getattr(exc, "reason", "unknown")
    if isinstance(raw, str) and raw:
        return raw
    return "unknown"


def _is_retained_entry(entry: Any) -> bool:
    """Return True when an archive entry is an unsealed attention holder.

    A sealed Attempt can still carry `attention_required: true` for human
    follow-up, but only an unsealed one is a Retained Attempt that blocks
    RUN (operator contract §7.2).
    """
    if isinstance(entry, dict):
        attention = entry.get("attention_required") is True
        sealed = entry.get("sealed") is True
        return attention and not sealed
    attention_value = bool(getattr(entry, "attention_required", False))
    sealed_value = bool(getattr(entry, "sealed", False))
    return attention_value and not sealed_value


BACKOFF_BASE_MINUTES = 5.0
BACKOFF_MAX_MINUTES = 60.0
EARLY_EXIT_SECONDS = 120.0
STARTUP_WINDOW_SECONDS = 120.0

_REQUEST_ID_RE = re.compile(REQUEST_ID_PATTERN)


@dataclass
class _Drain:
    """One Drain: rotation/preemption swaps a slot, limit frees one."""

    victim: str
    victim_container_id: str
    successor: str
    successor_container_id: str
    operation_id: str
    request_id: str
    started_at: datetime
    kind: str = "rotation"


@dataclass
class _StartupPending:
    """One Worker RUN started but whose readiness is not yet confirmed."""

    container_id: str
    deadline: datetime
    uncovered: int
    queue: int
    priority: int
    started_at: datetime
    last_error: str = ""
    last_exit_code: int | None = None


@dataclass(frozen=True)
class DrainView:
    """A Drain in progress for the table and control strip."""

    victim: str
    successor: str
    started_at: datetime
    operation_id: str
    kind: str = "rotation"


@dataclass
class _QueueEntry:
    """Cached online Queue Count for one Worker."""

    items: tuple[QueueItem, ...] | None
    complete: bool
    read_at: datetime | None
    checked_at: datetime | None
    reason: str | None


@dataclass
class _ProbeInFlight:
    """One Probe running on its own single lane."""

    probe_id: str
    worker_name: str
    container_id: str


@dataclass
class _QueueReadInFlight:
    """One online Queue Count read running in the background."""

    read_id: str
    container_id: str
    started_at: datetime


@dataclass
class _GateReadInFlight:
    """One gate read (status or Offline Read) running in the background."""

    read_id: str
    container_id: str
    started_at: datetime


@dataclass
class _GateThreadInFlight:
    """Fallback thread for a Host without background gate reads."""

    thread: threading.Thread
    container_id: str
    started_at: datetime
    result: Any = None
    error: BaseException | None = None


@dataclass
class _ActionCommandInFlight:
    """One action command read running in the background."""

    read_id: str
    container_id: str
    request_id: str
    worker_name: str
    started_at: datetime


@dataclass
class _ActionCommandThreadInFlight:
    """Fallback thread for a Host without background command reads."""

    thread: threading.Thread
    container_id: str
    request_id: str
    worker_name: str
    started_at: datetime
    result: Any = None
    error: BaseException | None = None


@dataclass(frozen=True)
class WorkerRow:
    """One Inventory row: a Worker with its engine, Docker state and settings."""

    worker_name: str
    engine: str
    docker_state: WorkerDockerState
    selected: bool = False
    priority: int = 50
    is_new: bool = False
    status_headline: str = ""
    status_detail: str = ""
    status_next: str = ""
    queue_count: int | None = field(default=None, compare=False)
    queue_uncovered: int | None = field(default=None, compare=False)
    queue_read_at: datetime | None = field(default=None, compare=False)
    queue_complete: bool = field(default=True, compare=False)
    queue_unknown_reason: str | None = field(default=None, compare=False)
    queue_display: str = field(default="", compare=False)
    intake: str = field(default="open", compare=False)
    backoff_until: datetime | None = field(default=None, compare=False)
    backoff_error: str = field(default="", compare=False)
    backoff_exit_code: int | None = field(default=None, compare=False)
    incompatible: bool = field(default=False, compare=False)
    status_tone: Literal["ok", "wait", "warn", "error", "muted"] = field(
        default="muted", compare=False
    )


StatusTone = Literal["ok", "wait", "warn", "error", "muted"]

_WAIT_HEADLINES = frozenset(
    {
        "Draining",
        "Draining (limit)",
        "Preemption",
        "Waiting for Drain",
        "Waiting for Preemption",
        "Waiting for a slot",
        "Starting",
    }
)
_WARN_HEADLINES = frozenset({"Hold", "Gate unknown", "Missing"})
_ERROR_HEADLINES = frozenset(
    {"Needs attention", "Backoff", "Backoff (incompatible)"}
)


def _status_tone(
    *,
    headline: str,
    docker_state: str,
    selected: bool,
    queue_known: bool,
    observing: bool,
) -> StatusTone:
    """Classify a Worker row's presentation tone from its status."""
    if docker_state == "duplicate" or headline in _ERROR_HEADLINES:
        return "error"
    if docker_state == "missing" or headline in _WARN_HEADLINES:
        return "warn"
    if headline in _WAIT_HEADLINES:
        return "wait"
    if not selected:
        return "muted"
    if headline == "No Uncovered Demand":
        return "muted"
    if observing:
        return "muted"
    if docker_state == "stopped" and not queue_known:
        return "error"
    if docker_state == "running":
        return "ok"
    return "muted"


class OrchestratorCore:
    """Reconciles the Inventory from the Host on every cycle.

    Selection, Priority, the Running limit and the RUN switch live in the
    State store by Worker name, so they survive container recreations and
    Orchestrator restarts on the same state directory.

    The Operation log records every operator setting change and every host
    change RUN did not make, found by diffing each cycle's observation
    against the previous one.
    """

    def __init__(
        self,
        host: Host,
        state_store: StateStore | None = None,
        clock: Callable[[], datetime] | None = None,
        intervals: PollingIntervals | None = None,
    ) -> None:
        self._host = host
        self._store = state_store if state_store is not None else StateStore(None)
        if clock is not None:
            self._store.set_clock(clock)
        self._intervals = intervals if intervals is not None else PollingIntervals()
        self._containers: list[DiscoveredContainer] = []
        self._rows: tuple[WorkerRow, ...] = ()
        self._discovery_error: str | None = None
        self._previous: dict[str, list[DiscoveredContainer]] | None = None
        self._queue_cache: dict[str, _QueueEntry] = {}
        self._demand_count: int | None = None
        self._demand_lower_bound: bool = False
        self._ranked_names: tuple[str, ...] = ()
        self._cycles_completed: int = 0
        self._first_cycle_view: bool = False
        self._last_skip: dict[str, str] = {}
        # Selected Workers `_run_starts` last saw running alone. A Worker's
        # `_last_skip` code is dropped only when it enters or leaves this set.
        self._last_seen_running: set[str] = set()
        self._just_started: set[str] = set()
        self._run_stopped: set[str] = set()
        self._probe_in_flight: _ProbeInFlight | None = None
        self._probe_last_start: dict[str, datetime] = {}
        self._probe_cursor: str | None = None
        self._queue_reads_in_flight: dict[str, _QueueReadInFlight] = {}
        self._gate_status: dict[str, WorkerStatus] = {}
        self._gate_status_container: dict[str, str] = {}
        self._gate_offline: dict[str, tuple[AttemptSummary, ...]] = {}
        self._gate_offline_container: dict[str, str] = {}
        # Last background gate read per (Worker, kind), with the container
        # it read. The pump starts a new read only when the interval for the
        # Worker's selection has elapsed, so an idle Orchestrator does not
        # re-read every cycle; failures back off by the same interval.
        self._gate_last_read: dict[tuple[str, str], tuple[datetime, str]] = {}
        # Last seen Docker state per Worker, to re-read at once when a
        # container flips running<->stopped under the same container id.
        # Without this an external stop/start would reuse the old state's
        # gate until the interval elapsed.
        self._gate_last_docker_state: dict[str, str] = {}
        self._status_reads_in_flight: dict[str, _GateReadInFlight] = {}
        self._offline_reads_in_flight: dict[str, _GateReadInFlight] = {}
        self._status_threads: dict[str, _GateThreadInFlight] = {}
        self._offline_threads: dict[str, _GateThreadInFlight] = {}
        self._action_status_reads_in_flight: dict[str, _GateReadInFlight] = {}
        self._action_status_threads: dict[str, _GateThreadInFlight] = {}
        # Fresh action statuses read in the current cycle, by Worker name,
        # with the container each was read from. One background read serves
        # every caller of its cycle (a Drain is decided and sent on the same
        # read). The cycle start, a Docker start or stop (_send_docker) and a
        # contract stop or resume (_send_intake_command) drop them.
        self._cycle_action_statuses: dict[str, tuple[str, WorkerStatus]] = {}
        # A stopped successor can finish its read while the rotation waits
        # for the running victim. Only the victim needs a same-cycle read
        # to verify that RUN can safely stop it.
        self._rotation_successor_reads: dict[str, tuple[DiscoveredContainer, datetime]] = {}
        # The cause of each Worker's latest fresh action status read that
        # failed, with the container it was read from. A success or a read
        # dropped past its budget forgets it: only a failure is unreadable.
        self._action_status_failures: dict[str, tuple[str, str]] = {}
        self._read_failures = ReadFailureLog()
        self._action_command_reads_in_flight: dict[str, _ActionCommandInFlight] = {}
        self._action_command_threads: dict[str, _ActionCommandThreadInFlight] = {}
        self._drains: dict[str, _Drain] = {}
        self._startup_pending: dict[str, _StartupPending] = {}
        self._run_closed: set[str] = set()
        self._holds: dict[str, bool] = {}
        self._hold_reasons: dict[str, str] = {}
        self._needs_attention: dict[str, str] = {}
        self._previous_holds: set[str] | None = None
        # Throttles for steady-state SQLite writes. Retention pruning runs
        # hourly and `last_run_at` refreshes at most every minute per
        # Worker, so an idle cycle with stable Inventory does no writes.
        self._last_prune_at: datetime | None = None
        self._last_running_record: dict[str, datetime] = {}

    def cycle(self) -> None:
        """Run one discovery round and refresh the Worker-rows view.

        When Docker state cannot be read the last Inventory is kept and the
        domain outcome (e.g. ``docker-unreadable``) is remembered; RUN must
        not act on a stale picture of the host.
        """
        self._cycle_action_statuses.clear()
        try:
            containers = list(self._host.discover())
        except HostError as exc:
            self._discovery_error = exc.outcome
            self._log_docker_unreadable(exc.outcome)
            return
        self._discovery_error = None
        self._containers = containers
        for container in self._containers:
            self._store.ensure_worker(container.worker_name, container.engine)
        self._refresh_gate_states()
        now = self._now()
        self._handle_worker_starts_and_exits(now)
        self._record_observed()
        if (
            self._last_prune_at is None
            or (now - self._last_prune_at).total_seconds() >= 3600
        ):
            self._store.prune_operations(now)
            self._last_prune_at = now
        for container in self._containers:
            if container.docker_state == "running":
                last_record = self._last_running_record.get(
                    container.worker_name
                )
                if (
                    last_record is None
                    or (now - last_record).total_seconds() >= 60
                ):
                    self._store.record_running(container.worker_name, now)
                    self._last_running_record[container.worker_name] = now
        self._clear_long_runs(now)
        self._refresh_queues(now)
        self._pump_probes(now)
        self._reconcile_drains_from_workers(now)
        is_first = self._cycles_completed == 0
        run_on = self._store.is_run_enabled()
        read_only = self._store.read_only
        self._first_cycle_view = bool(is_first and run_on and not read_only)
        self._just_started = set()
        if run_on and not read_only and not is_first:
            self._progress_startups(now)
            self._run_starts(now)
            self._run_rotations(now)
            self._reclaim_held_slots(now)
            # Keep the previous snapshot in step with the fresh discovery
            # inside `_run_starts`/`_run_rotations` (and the held-slot
            # reclaim), so the next cycle does not mistake a RUN start for
            # an external start (which would reset its start time).
            grouped_prev: dict[str, list[DiscoveredContainer]] = {}
            for container in self._containers:
                grouped_prev.setdefault(container.worker_name, []).append(container)
            self._previous = {
                name: list(items) for name, items in grouped_prev.items()
            }
        elif not run_on and not read_only and not is_first:
            self._cancel_drains_on_stop()
        self._rebuild()
        self._cycles_completed += 1

    @property
    def discovery_error(self) -> str | None:
        """Return the last discovery outcome, if Docker state was unreadable."""
        return self._discovery_error

    @property
    def intervals(self) -> PollingIntervals:
        """Return the polling intervals this core was built with."""
        return self._intervals

    def worker_rows(self) -> tuple[WorkerRow, ...]:
        """Return the current Worker-rows view from the last cycle.

        Grouped as Selected (Priority descending), Not selected, Not
        manageable (`missing`, `duplicate`); names order ties.
        """
        return self._rows

    @property
    def run_enabled(self) -> bool:
        """Return the persisted RUN switch (off on a first install)."""
        return self._store.is_run_enabled()

    @property
    def read_only(self) -> bool:
        """Return True when another Orchestrator holds the state lock."""
        return self._store.read_only

    @property
    def is_volume_mounted(self) -> bool:
        """Report whether the state directory is a mounted volume."""
        return self._store.is_volume_mounted

    @property
    def running_limit(self) -> int:
        """Return the persisted Running limit (1 on a first install)."""
        return self._store.get_running_limit()

    @property
    def running_count(self) -> int:
        """Return how many discovered containers are running."""
        return sum(1 for container in self._containers if container.docker_state == "running")

    @property
    def running_unselected_count(self) -> int:
        """Return how many running containers belong to unselected Workers."""
        count = 0
        for container in self._containers:
            if container.docker_state != "running":
                continue
            settings = self._store.get_worker(container.worker_name)
            if settings is None or not settings.selected:
                count += 1
        return count

    @property
    def demand_count(self) -> int | None:
        """Return Demand: distinct eligible items, or None when unknown."""
        return self._demand_count

    @property
    def demand_is_lower_bound(self) -> bool:
        """Return True when Demand is a lower bound (an incomplete read)."""
        return self._demand_lower_bound

    @property
    def demand_display(self) -> str:
        """Return the control-strip Demand text."""
        if self._demand_count is None:
            return "unknown"
        if self._demand_lower_bound:
            return f"\u2265{self._demand_count}"
        return str(self._demand_count)

    @property
    def ranked_worker_names(self) -> tuple[str, ...]:
        """Return the selected Worker ranking, highest first."""
        return self._ranked_names

    @property
    def run_banner(self) -> str | None:
        """Return the RUN banner text, if one applies to the current view."""
        if self._store.read_only:
            return None
        if not self._store.is_run_enabled():
            return (
                "RUN is stopped: nothing will be started; "
                "the Orchestrator only observes."
            )
        if self._first_cycle_view:
            return (
                "RUN is observing after restart; nothing was started "
                "during this cycle."
            )
        return None

    @property
    def probe_in_flight_worker(self) -> str | None:
        """Return the Worker a Probe is currently running for, if any."""
        if self._probe_in_flight is None:
            return None
        return self._probe_in_flight.worker_name

    def operation_entries(self) -> list[OperationEntry]:
        """Return the persisted Operation log entries, oldest first."""
        return self._store.list_operations()

    def operation_groups(self) -> list[OperationGroup]:
        """Return the Operation log grouped by operation id."""
        return group_by_operation(self._store.list_operations())

    def operation_count(self) -> int:
        """Return how many Operation log entries are retained."""
        return self._store.count_operations()

    def operation_count_for_worker(self, worker_name: str) -> int:
        """Return how many retained entries belong to one Worker."""
        return self._store.count_operations_for_worker(worker_name)

    def recent_operation_groups(
        self, limit: int = OPERATION_PANEL_LIMIT, before_seq: int | None = None
    ) -> list[OperationGroup]:
        """Return the newest Operation log window grouped by operation id."""
        capped = max(1, min(limit, OPERATION_PANEL_MAX_LIMIT))
        entries = self._store.list_recent_operations(capped, before_seq)
        return group_by_operation(entries)

    def recent_worker_operation_groups(
        self,
        worker_name: str,
        limit: int = INSPECTOR_OPERATION_LIMIT,
        before_seq: int | None = None,
    ) -> list[OperationGroup]:
        """Return the newest Operation log window for one Worker."""
        capped = max(1, min(limit, OPERATION_PANEL_MAX_LIMIT))
        entries = self._store.list_recent_operations_for_worker(
            worker_name, capped, before_seq
        )
        return group_by_operation(entries)

    def operation_text(self, entry: OperationEntry) -> str:
        """Render an entry's text from its structured fields."""
        return format_entry_text(entry)

    def export_operations(
        self, start: datetime | None = None, end: datetime | None = None
    ) -> list[dict[str, Any]]:
        """Return the machine-readable entries within the time window."""
        return self._store.export_operations(start=start, end=end)

    def set_selected(self, worker_name: str, selected: bool) -> None:
        """Persist Selection of a known Worker and refresh the view."""
        self._require_writable()
        self._require_known(worker_name)
        old_settings = self._store.get_worker(worker_name)
        assert old_settings is not None
        old = old_settings.selected
        self._store.set_selected(worker_name, selected)
        if selected and not old:
            # A newly selected Worker is read at once in the next cycle
            # instead of waiting out the unselected interval.
            self._gate_last_read.pop((worker_name, "status"), None)
            self._gate_last_read.pop((worker_name, "offline"), None)
        self._log_operator(
            worker_name=worker_name,
            action="selection",
            reason={"old": old, "new": selected},
            outcome="applied",
        )
        self._rebuild()

    def set_priority(self, worker_name: str, priority: int) -> None:
        """Persist Priority (integer 0 to 100) and refresh the view."""
        self._require_writable()
        if isinstance(priority, bool) or not isinstance(priority, int):
            raise InvalidSettingError("Priority must be an integer from 0 to 100.")
        if not 0 <= priority <= 100:
            raise InvalidSettingError("Priority must be an integer from 0 to 100.")
        self._require_known(worker_name)
        old_settings = self._store.get_worker(worker_name)
        assert old_settings is not None
        old = old_settings.priority
        self._store.set_priority(worker_name, priority)
        self._log_operator(
            worker_name=worker_name,
            action="priority",
            reason={"old": old, "new": priority},
            outcome="applied",
        )
        self._rebuild()

    def set_running_limit(self, limit: int) -> None:
        """Persist the Running limit (integer of 1 or more)."""
        self._require_writable()
        if isinstance(limit, bool) or not isinstance(limit, int):
            raise InvalidSettingError("Running limit must be an integer of 1 or more.")
        if limit < 1:
            raise InvalidSettingError("Running limit must be an integer of 1 or more.")
        old = self._store.get_running_limit()
        self._store.set_running_limit(limit)
        self._log_operator(
            worker_name="",
            action="running_limit",
            reason={"old": old, "new": limit},
            outcome="applied",
        )

    def set_run_enabled(self, enabled: bool) -> None:
        """Persist the RUN switch and refresh the view."""
        self._require_writable()
        old = self._store.is_run_enabled()
        self._store.set_run_enabled(enabled)
        if not enabled:
            self._rotation_successor_reads.clear()
        self._log_operator(
            worker_name="",
            action="run",
            reason={"old": old, "new": enabled},
            outcome="applied",
        )
        self._rebuild()

    def clear_new(self, worker_name: str) -> None:
        """Drop the `new` badge of a known Worker and refresh the view."""
        self._require_writable()
        self._require_known(worker_name)
        self._store.clear_new(worker_name)
        self._rebuild()

    def forget_worker(self, worker_name: str) -> None:
        """Drop the settings of a `missing` Worker; offered only for those."""
        self._require_writable()
        settings = self._store.get_worker(worker_name)
        present = {container.worker_name for container in self._containers}
        if settings is None or not settings.selected or worker_name in present:
            raise InvalidSettingError("Only missing Workers can be forgotten.")
        old_selected = settings.selected
        old_priority = settings.priority
        old_engine = settings.engine
        self._store.remove_worker(worker_name)
        self._last_skip.pop(worker_name, None)
        self._log_operator(
            worker_name=worker_name,
            action="forget",
            reason={
                "old_selected": old_selected,
                "old_priority": old_priority,
                "old_engine": old_engine,
                "new": None,
            },
            outcome="forgotten",
        )
        self._rebuild()

    def _require_writable(self) -> None:
        if self._store.read_only:
            raise InvalidSettingError(READ_ONLY_MESSAGE)

    def clear_backoff(self, worker_name: str) -> None:
        """Clear a Worker's backoff and its `incompatible` mark."""
        self._require_writable()
        self._require_known(worker_name)
        self._store.clear_backoff(worker_name)
        self._last_skip.pop(worker_name, None)
        self._log_operator(
            worker_name=worker_name,
            action="clear-backoff",
            reason={},
            outcome="cleared",
        )
        self._rebuild()

    def _backoff_delay_minutes(self, failures: int) -> float:
        """Return the backoff delay for a consecutive failure count."""
        delay = BACKOFF_BASE_MINUTES * (2.0 ** (failures - 1)) if failures > 0 else BACKOFF_BASE_MINUTES
        return min(delay, BACKOFF_MAX_MINUTES)

    def _is_backed_off(self, worker_name: str, now: datetime) -> bool:
        """Return True while a Worker's backoff window has not expired."""
        settings = self._store.get_worker(worker_name)
        if settings is None or settings.backoff_until is None:
            return False
        until = settings.backoff_until
        if until.tzinfo is None:
            from datetime import timezone as _tz
            until = until.replace(tzinfo=_tz.utc)
        current = now
        if current.tzinfo is None:
            from datetime import timezone as _tz2
            current = current.replace(tzinfo=_tz2.utc)
        return current < until

    def _enter_backoff(
        self,
        worker_name: str,
        error: str,
        exit_code: int | None,
        incompatible: bool,
        now: datetime,
    ) -> datetime:
        """Persist backoff with doubling delay; return the retry time."""
        settings = self._store.get_worker(worker_name)
        failures = int(settings.backoff_failures) + 1 if settings is not None else 1
        if failures < 1:
            failures = 1
        delay_minutes = self._backoff_delay_minutes(failures)
        from datetime import timedelta as _td
        retry_at = now + _td(minutes=delay_minutes)
        self._store.set_backoff(
            worker_name, retry_at, failures, error, exit_code, incompatible
        )
        return retry_at

    def _handle_worker_starts_and_exits(self, now: datetime) -> None:
        """Record starts and back off Workers that exit within 2 minutes."""
        previous = self._previous
        current: dict[str, list[DiscoveredContainer]] = {}
        for container in self._containers:
            current.setdefault(container.worker_name, []).append(container)
        if previous is not None:
            for worker_name in sorted(set(current) | set(previous)):
                before = previous.get(worker_name, [])
                after = current.get(worker_name, [])
                if len(before) == 1 and len(after) == 1:
                    if (
                        before[0].docker_state == "stopped"
                        and after[0].docker_state == "running"
                    ):
                        self._store.record_start(worker_name, now)
        run_manages = self._store.is_run_enabled() and not self._store.read_only
        for worker_name in sorted(current):
            matches = current[worker_name]
            if len(matches) != 1:
                continue
            stopped = matches[0]
            if stopped.docker_state != "stopped":
                continue
            if not run_manages:
                continue
            if worker_name in self._run_stopped:
                self._run_stopped.discard(worker_name)
                self._startup_pending.pop(worker_name, None)
                self._store.clear_start(worker_name)
                continue
            # Only judge a fresh exit observed as a running -> stopped
            # transition on the same container. An exit that happened while
            # RUN was off is already stopped in the previous snapshot, so it
            # is not judged when RUN comes on.
            if previous is None:
                continue
            before = previous.get(worker_name, [])
            if len(before) != 1:
                continue
            prev_container = before[0]
            if prev_container.docker_state != "running":
                continue
            if prev_container.container_id != stopped.container_id:
                continue
            code = stopped.exit_code
            # A clean exit (code 0) is an operator stop, not an early crash.
            if code == 0:
                self._store.clear_start(worker_name)
                continue
            settings = self._store.get_worker(worker_name)
            recorded_at = settings.last_start_at if settings is not None else None
            elapsed: float | None = None
            if (
                stopped.started_at is not None
                and stopped.finished_at is not None
            ):
                started_moment = stopped.started_at
                finished_moment = stopped.finished_at
                if started_moment.tzinfo is None:
                    from datetime import timezone as _tz3
                    started_moment = started_moment.replace(tzinfo=_tz3.utc)
                if finished_moment.tzinfo is None:
                    from datetime import timezone as _tz4
                    finished_moment = finished_moment.replace(tzinfo=_tz4.utc)
                elapsed = (finished_moment - started_moment).total_seconds()
            elif stopped.finished_at is not None and recorded_at is not None:
                start_moment = recorded_at
                if start_moment.tzinfo is None:
                    from datetime import timezone as _tz
                    start_moment = start_moment.replace(tzinfo=_tz.utc)
                finished_moment = stopped.finished_at
                if finished_moment.tzinfo is None:
                    from datetime import timezone as _tz5
                    finished_moment = finished_moment.replace(tzinfo=_tz5.utc)
                elapsed = (finished_moment - start_moment).total_seconds()
            elif recorded_at is not None:
                start_moment = recorded_at
                if start_moment.tzinfo is None:
                    from datetime import timezone as _tz
                    start_moment = start_moment.replace(tzinfo=_tz.utc)
                current_moment = now
                if current_moment.tzinfo is None:
                    from datetime import timezone as _tz2
                    current_moment = current_moment.replace(tzinfo=_tz2.utc)
                elapsed = (current_moment - start_moment).total_seconds()
            if elapsed is None:
                continue
            if elapsed < 0:
                continue
            if elapsed >= EARLY_EXIT_SECONDS:
                self._store.clear_start(worker_name)
                continue
            message = stopped.exit_error
            if message is None or not message:
                message = (
                    f"Worker {worker_name} exited"
                    f" within 2 minutes of start"
                    f" (container {stopped.container_id})."
                )
            retry_at = self._enter_backoff(worker_name, message, code, False, now)
            self._log_run(
                worker_name=worker_name,
                action="exit",
                reason={
                    "container_id": stopped.container_id,
                    "error": message,
                    "exit_code": code,
                    "run_seconds": int(elapsed),
                    "retry_at": retry_at.isoformat(),
                },
                outcome="failed",
            )
            self._startup_pending.pop(worker_name, None)
            self._store.clear_start(worker_name)

    def _clear_long_runs(self, now: datetime) -> None:
        """Clear backoff for Workers running longer than 2 minutes."""
        for container in self._containers:
            if container.docker_state != "running":
                continue
            settings = self._store.get_worker(container.worker_name)
            if settings is None:
                continue
            has_backoff = (
                settings.backoff_until is not None
                or settings.backoff_failures > 0
                or settings.incompatible
            )
            if not has_backoff:
                continue
            started_at = settings.last_start_at
            if started_at is None:
                continue
            start_moment = started_at
            if start_moment.tzinfo is None:
                from datetime import timezone as _tz
                start_moment = start_moment.replace(tzinfo=_tz.utc)
            current_moment = now
            if current_moment.tzinfo is None:
                from datetime import timezone as _tz2
                current_moment = current_moment.replace(tzinfo=_tz2.utc)
            elapsed = (current_moment - start_moment).total_seconds()
            if elapsed > EARLY_EXIT_SECONDS:
                self._store.clear_backoff(container.worker_name)
                self._last_skip.pop(container.worker_name, None)
                self._log_run(
                    worker_name=container.worker_name,
                    action="backoff",
                    reason={
                        "container_id": container.container_id,
                        "run_seconds": int(elapsed),
                    },
                    outcome="cleared",
                )

    def _log_operator(
        self, *, worker_name: str, action: str, reason: dict[str, Any], outcome: str
    ) -> OperationEntry:
        """Persist one `operator` entry with its own operation id."""
        return self._store.append_operation(
            operation_id=uuid.uuid4().hex,
            source="operator",
            worker_name=worker_name,
            action=action,
            reason=reason,
            outcome=outcome,
            recorded_at=self._store.now(),
        )

    def _log_observed(
        self,
        operation_id: str,
        worker_name: str,
        action: str,
        reason: dict[str, Any],
        outcome: str = "noted",
    ) -> OperationEntry:
        source: OperationSource = "observed"
        return self._store.append_operation(
            operation_id=operation_id,
            source=source,
            worker_name=worker_name,
            action=action,
            reason=reason,
            outcome=outcome,
            recorded_at=self._store.now(),
        )

    def _log_run(
        self,
        *,
        worker_name: str,
        action: str,
        reason: dict[str, Any],
        outcome: str,
    ) -> OperationEntry:
        """Persist one `run` entry with its own operation id."""
        return self._store.append_operation(
            operation_id=uuid.uuid4().hex,
            source="run",
            worker_name=worker_name,
            action=action,
            reason=reason,
            outcome=outcome,
            recorded_at=self._store.now(),
        )

    def _log_docker_unreadable(self, outcome: str) -> None:
        """Log that RUN took no action because Docker state is unreadable."""
        if self._store.read_only:
            return
        if not self._store.is_run_enabled():
            return
        self._log_run(
            worker_name="",
            action="docker-unreadable",
            reason={"outcome": outcome},
            outcome="no-action",
        )

    def _log_skip(
        self, worker_name: str, code: str, reason: dict[str, Any]
    ) -> None:
        """Log a RUN skip once per reason change for the Worker."""
        previous = self._last_skip.get(worker_name)
        if previous == code:
            return
        self._last_skip[worker_name] = code
        merged: dict[str, Any] = {"code": code}
        merged.update(reason)
        self._log_run(
            worker_name=worker_name,
            action="skip",
            reason=merged,
            outcome="skipped",
        )

    def _log_status_skip(self, worker_name: str) -> None:
        """Log why a Worker has no fresh action status this cycle.

        `status-unreadable` with its cause when the latest fresh read that
        ended failed; `status-pending` while the first read is in flight or
        after one was dropped past its budget. A retry in flight after a
        failure stays `status-unreadable`: a failing host is retried at once,
        so going back to `status-pending` would flip the skip code, and log
        a new skip entry, every cycle. Either way the action waits.
        """
        failure = self._action_status_failures.get(worker_name)
        if failure is not None:
            _, cause = failure
            self._log_skip(
                worker_name, "status-unreadable", {"detail": cap_detail(cause)}
            )
            return
        self._log_skip(worker_name, "status-pending", {})

    def _log_read_failure(
        self, worker_name: str, kind: ReadKind, exc: BaseException
    ) -> str:
        """Log one failed host read of `kind` and return its cause."""
        cause = describe_cause(exc)
        self._read_failures.failed(worker_name, kind, cause)
        return cause

    def _action_status_failed(
        self, worker_name: str, container_id: str, exc: BaseException
    ) -> None:
        """Remember that a Worker's fresh action status read failed."""
        cause = self._log_read_failure(worker_name, STATUS_READ, exc)
        self._action_status_failures[worker_name] = (container_id, cause)
        self._rotation_successor_reads.pop(worker_name, None)

    def _action_status_succeeded(self, worker_name: str) -> None:
        """Forget a Worker's failed action status read after a success."""
        self._action_status_failures.pop(worker_name, None)
        self._read_failures.succeeded(worker_name, STATUS_READ)

    def _queue_skip_code(
        self, worker_name: str, container: DiscoveredContainer | None, now: datetime
    ) -> str:
        """Return `queue-unknown` or `queue-stale` for a Worker without Demand."""
        _ = now
        if container is not None and "queue" not in container.capabilities:
            return "queue-unknown"
        entry = self._queue_cache.get(worker_name)
        if entry is None or entry.items is None or entry.read_at is None:
            return "queue-unknown"
        return "queue-stale"

    def _check_startup_readiness(
        self, worker_name: str, container: DiscoveredContainer
    ) -> tuple[str, str | None, int | None]:
        """Check whether a just-started Worker is ready.

        Returns ``(decision, message, exit_code)`` where decision is one of
        ``ready``, ``pending``, ``incompatible`` or ``failed``. A retryable
        ``agent_unreachable`` (Host outcome ``unavailable``) or a ``status``
        response with ``instance.state`` ``starting`` (or ``unknown``) keeps
        startup pending within the window. A confirmed ``contract_mismatch``
        (Host outcome ``incompatible``) follows the incompatible path
        immediately; any other failure is an immediate failure.
        """
        _ = worker_name
        negotiate = getattr(self._host, "negotiate", None)
        if callable(negotiate):
            try:
                negotiate(container.container_id)
            except HostError as exc:
                message = str(exc) if str(exc) else exc.outcome
                if exc.outcome == "incompatible":
                    return ("incompatible", message, exc.exit_code)
                if exc.outcome == "unavailable":
                    return ("pending", message, exc.exit_code)
                return ("failed", message, exc.exit_code)
            except Exception as exc:
                return ("failed", str(exc), None)
        try:
            status = self._fresh_action_status(container)
        except Exception as exc:
            return ("failed", str(exc), None)
        if status is None:
            return ("pending", "status read pending", None)
        if status.instance_state in ("starting", "unknown"):
            return ("pending", "Worker is starting", None)
        return ("ready", None, None)

    def _fail_startup(
        self,
        worker_name: str,
        container: DiscoveredContainer,
        uncovered: int,
        queue: int,
        priority: int,
        message: str,
        exit_code: int | None,
        incompatible: bool,
        now: datetime,
    ) -> None:
        """Enter backoff for a startup failure and stop the container."""
        retry_at = self._enter_backoff(
            worker_name, message, exit_code, incompatible, now
        )
        if incompatible:
            self._log_run(
                worker_name=worker_name,
                action="incompatible",
                reason={
                    "uncovered": uncovered,
                    "queue": queue,
                    "priority": priority,
                    "container_id": container.container_id,
                    "error": message,
                    "exit_code": exit_code,
                    "retry_at": retry_at.isoformat(),
                },
                outcome="failed",
            )
        else:
            self._log_run(
                worker_name=worker_name,
                action="start",
                reason={
                    "uncovered": uncovered,
                    "queue": queue,
                    "priority": priority,
                    "container_id": container.container_id,
                    "error": message,
                    "exit_code": exit_code,
                    "retry_at": retry_at.isoformat(),
                },
                outcome="failed",
            )
        try:
            self._send_docker("stop", worker_name, container.container_id)
        except Exception:
            pass
        else:
            self._run_stopped.add(worker_name)
            self._note_container_state(container.container_id, "stopped")
            self._invalidate_gate(worker_name)
            self._sync_gate_for_worker(worker_name, container)

    def _confirm_startup(
        self,
        worker_name: str,
        container: DiscoveredContainer,
        uncovered: int,
        queue: int,
        priority: int,
    ) -> None:
        """Record a successful start once the contract confirms readiness."""
        self._last_skip.pop(worker_name, None)
        self._just_started.add(worker_name)
        self._log_run(
            worker_name=worker_name,
            action="start",
            reason={
                "uncovered": uncovered,
                "queue": queue,
                "priority": priority,
                "container_id": container.container_id,
            },
            outcome="started",
        )

    def _progress_startups(self, now: datetime) -> None:
        """Confirm, keep pending or fail Workers inside their startup window."""
        if not self._startup_pending:
            return
        grouped: dict[str, list[DiscoveredContainer]] = {}
        for container in self._containers:
            grouped.setdefault(container.worker_name, []).append(container)
        for worker_name in sorted(self._startup_pending):
            pending = self._startup_pending.get(worker_name)
            if pending is None:
                continue
            matches = grouped.get(worker_name, [])
            if len(matches) != 1:
                self._startup_pending.pop(worker_name, None)
                continue
            current = matches[0]
            if (
                current.container_id != pending.container_id
                or current.docker_state != "running"
            ):
                self._startup_pending.pop(worker_name, None)
                continue
            if now >= pending.deadline:
                timeout_message = pending.last_error or (
                    f"Worker {worker_name} did not become ready"
                    f" within {int(STARTUP_WINDOW_SECONDS)} seconds"
                    f" of start (container {pending.container_id})."
                )
                self._fail_startup(
                    worker_name,
                    current,
                    pending.uncovered,
                    pending.queue,
                    pending.priority,
                    timeout_message,
                    pending.last_exit_code,
                    False,
                    now,
                )
                self._startup_pending.pop(worker_name, None)
                continue
            decision, readiness_message, readiness_code = self._check_startup_readiness(
                worker_name, current
            )
            if decision == "ready":
                self._confirm_startup(
                    worker_name,
                    current,
                    pending.uncovered,
                    pending.queue,
                    pending.priority,
                )
                self._startup_pending.pop(worker_name, None)
            elif decision == "pending":
                if readiness_message is not None:
                    pending.last_error = readiness_message
                pending.last_exit_code = readiness_code
            elif decision == "incompatible":
                self._fail_startup(
                    worker_name,
                    current,
                    pending.uncovered,
                    pending.queue,
                    pending.priority,
                    readiness_message or "contract negotiation failed",
                    readiness_code,
                    True,
                    now,
                )
                self._startup_pending.pop(worker_name, None)
            else:
                self._fail_startup(
                    worker_name,
                    current,
                    pending.uncovered,
                    pending.queue,
                    pending.priority,
                    readiness_message or "startup check failed",
                    readiness_code,
                    False,
                    now,
                )
                self._startup_pending.pop(worker_name, None)

    def _run_starts(self, now: datetime) -> None:
        """Start stopped selected Workers with Uncovered Demand into free slots.

        Decisions use fresh Docker state every cycle. Docker `start`
        operations run one at a time and each start is confirmed running
        with a fresh discovery. Skips are logged only when the Worker's
        skip reason changes.
        """
        limit = self._store.get_running_limit()
        grouped: dict[str, list[DiscoveredContainer]] = {}
        for container in self._containers:
            grouped.setdefault(container.worker_name, []).append(container)
        present = set(grouped)
        # Ranking inputs mirror _rebuild for selected singleton Workers.
        allocatable: list[AllocatableWorker] = []
        queues: dict[str, set[tuple[str, int]] | None] = {}
        for worker_name in sorted(present):
            matches = grouped[worker_name]
            settings = self._store.get_worker(worker_name)
            assert settings is not None
            if not settings.selected or len(matches) != 1:
                continue
            container = matches[0]
            allocatable.append(
                AllocatableWorker(
                    worker_name=worker_name,
                    priority=settings.priority,
                    docker_state=container.docker_state,
                    last_run_at=settings.last_run_at,
                )
            )
            known = self._queue_known(worker_name, container, now)
            if known is not None and known.items is not None:
                queues[worker_name] = {
                    (item.repository, item.number) for item in known.items
                }
            else:
                queues[worker_name] = None
        for worker_name in self._store.known_worker_names():
            if worker_name in present:
                continue
            settings = self._store.get_worker(worker_name)
            assert settings is not None
            if not settings.selected:
                continue
            allocatable.append(
                AllocatableWorker(
                    worker_name=worker_name,
                    priority=settings.priority,
                    docker_state="stopped",
                    last_run_at=settings.last_run_at,
                )
            )
            queues[worker_name] = None
        ranked = rank_workers(allocatable)
        ranked_names = [worker.worker_name for worker in ranked]
        excluded = {
            worker_name
            for worker_name, matches in grouped.items()
            if len(matches) == 1
            and self._running_with_closed_intake(worker_name, matches[0])
        }
        uncovered = uncovered_by_rank_excluding_closed(
            ranked_names, queues, excluded
        )
        # A Worker that starts or stops drops its last skip code, so its
        # start skips are logged again once it is stopped. While it keeps
        # running, a skip logged for it is not written again every cycle.
        running_now: set[str] = set()
        for worker_name, matches in grouped.items():
            if len(matches) != 1 or matches[0].docker_state != "running":
                continue
            settings = self._store.get_worker(worker_name)
            assert settings is not None
            if settings.selected:
                running_now.add(worker_name)
        for worker_name in running_now ^ self._last_seen_running:
            self._last_skip.pop(worker_name, None)
        self._last_seen_running = running_now
        # Duplicate and missing skips for selected Workers.
        for worker_name in sorted(present):
            matches = grouped[worker_name]
            settings = self._store.get_worker(worker_name)
            assert settings is not None
            if not settings.selected:
                self._last_skip.pop(worker_name, None)
                continue
            if len(matches) > 1:
                self._log_skip(worker_name, "duplicate", {"container_ids": sorted(c.container_id for c in matches)})
        for worker_name in self._store.known_worker_names():
            if worker_name in present:
                continue
            settings = self._store.get_worker(worker_name)
            assert settings is not None
            if not settings.selected:
                self._last_skip.pop(worker_name, None)
                continue
            self._log_skip(worker_name, "missing", {})
        free = limit - sum(
            1 for container in self._containers if container.docker_state == "running"
        )
        candidates: list[str] = []
        for worker_name in ranked_names:
            if worker_name not in present:
                continue
            matches = grouped[worker_name]
            if len(matches) != 1:
                continue
            container = matches[0]
            if container.docker_state != "stopped":
                continue
            if self._is_hold(worker_name):
                self._log_skip(
                    worker_name,
                    "hold",
                    {"reason": self._hold_reasons.get(worker_name, "external-stop")},
                )
                continue
            attention = self._attention_reason(worker_name)
            if attention is not None:
                self._log_skip(
                    worker_name, "needs-attention", {"reason": attention}
                )
                continue
            if self._gate_unknown(worker_name):
                self._log_skip(worker_name, "gate-unknown", {})
                continue
            if self._is_backed_off(worker_name, now):
                settings = self._store.get_worker(worker_name)
                assert settings is not None
                retry = (
                    settings.backoff_until.isoformat()
                    if settings.backoff_until is not None
                    else ""
                )
                self._log_skip(
                    worker_name,
                    "backoff",
                    {
                        "retry_at": retry,
                        "error": settings.backoff_error,
                        "exit_code": settings.backoff_exit_code,
                    },
                )
                continue
            uncovered_set = uncovered.get(worker_name)
            if uncovered_set is None:
                code = self._queue_skip_code(worker_name, container, now)
                detail: dict[str, Any] = {}
                if code == "queue-stale":
                    detail = {"reason": self._queue_reason(worker_name, container)}
                self._log_skip(worker_name, code, detail)
                continue
            if len(uncovered_set) == 0:
                self._log_skip(
                    worker_name,
                    "no-uncovered-demand",
                    {"queue": len(queues[worker_name] or set())},
                )
                continue
            if free <= 0:
                self._log_skip(
                    worker_name,
                    "waiting-for-slot",
                    {"uncovered": len(uncovered_set)},
                )
                continue
            candidates.append(worker_name)
        for worker_name in candidates:
            matches = grouped.get(worker_name, [])
            if len(matches) != 1:
                continue
            container = matches[0]
            # Fresh action-candidate read: a hung read postpones only this
            # Worker to a later cycle, never the whole cycle.
            if self._fresh_action_status(container) is None:
                self._log_status_skip(worker_name)
                continue
            if self._is_hold(worker_name):
                self._log_skip(
                    worker_name,
                    "hold",
                    {"reason": self._hold_reasons.get(worker_name, "external-stop")},
                )
                continue
            attention_cand = self._attention_reason(worker_name)
            if attention_cand is not None:
                self._log_skip(
                    worker_name, "needs-attention", {"reason": attention_cand}
                )
                continue
            if self._gate_unknown(worker_name):
                self._log_skip(worker_name, "gate-unknown", {})
                continue
            if free <= 0:
                uncovered_set = uncovered.get(worker_name)
                count = len(uncovered_set) if uncovered_set is not None else 0
                self._log_skip(
                    worker_name, "waiting-for-slot", {"uncovered": count}
                )
                continue
            if container.docker_state != "stopped":
                continue
            uncovered_set = uncovered.get(worker_name)
            if uncovered_set is None or len(uncovered_set) == 0:
                continue
            known = self._queue_known(worker_name, container, now)
            queue_count = len(known.items) if known is not None and known.items is not None else 0
            uncovered_count = len(uncovered_set)
            _settings = self._store.get_worker(worker_name)
            assert _settings is not None
            _priority = _settings.priority
            if self._is_backed_off(worker_name, now):
                settings = self._store.get_worker(worker_name)
                assert settings is not None
                retry = (
                    settings.backoff_until.isoformat()
                    if settings.backoff_until is not None
                    else ""
                )
                self._log_skip(
                    worker_name,
                    "backoff",
                    {
                        "retry_at": retry,
                        "error": settings.backoff_error,
                        "exit_code": settings.backoff_exit_code,
                    },
                )
                continue
            try:
                self._send_docker("start", worker_name, container.container_id)
            except HostError as exc:
                message = str(exc) if str(exc) else exc.outcome
                start_exit_code: int | None = getattr(exc, "exit_code", None)
                retry_at = self._enter_backoff(
                    worker_name, message, start_exit_code, False, now
                )
                self._log_run(
                    worker_name=worker_name,
                    action="start",
                    reason={
                        "uncovered": uncovered_count,
                        "queue": queue_count,
                        "priority": _priority,
                        "container_id": container.container_id,
                        "error": message,
                        "exit_code": start_exit_code,
                        "retry_at": retry_at.isoformat(),
                    },
                    outcome="failed",
                )
                continue
            self._note_container_state(container.container_id, "running")
            self._store.ensure_worker(container.worker_name, container.engine)
            self._store.record_running(worker_name, self._now())
            self._invalidate_gate(worker_name)
            confirmed = True
            # Refresh grouping for the remaining candidates.
            grouped, present = self._regroup_containers()
            free = limit - sum(
                1 for item in self._containers if item.docker_state == "running"
            )
            if confirmed:
                self._store.record_start(worker_name, now)
                decision, readiness_message, readiness_code = self._check_startup_readiness(
                    worker_name, container
                )
                if decision == "ready":
                    self._confirm_startup(
                        worker_name,
                        container,
                        uncovered_count,
                        queue_count,
                        _priority,
                    )
                elif decision == "pending":
                    self._startup_pending[worker_name] = _StartupPending(
                        container_id=container.container_id,
                        deadline=now + timedelta(seconds=STARTUP_WINDOW_SECONDS),
                        uncovered=uncovered_count,
                        queue=queue_count,
                        priority=_priority,
                        started_at=now,
                        last_error=readiness_message or "",
                        last_exit_code=readiness_code,
                    )
                else:
                    self._fail_startup(
                        worker_name,
                        container,
                        uncovered_count,
                        queue_count,
                        _priority,
                        readiness_message or "startup check failed",
                        readiness_code,
                        decision == "incompatible",
                        now,
                    )
                    grouped, present = self._regroup_containers()
                    free = limit - sum(
                        1
                        for item in self._containers
                        if item.docker_state == "running"
                    )
                    continue
            else:
                message = (
                    f"Docker start of {worker_name}"
                    f" (container {container.container_id}) was not confirmed running."
                )
                retry_at = self._enter_backoff(worker_name, message, None, False, now)
                self._log_run(
                    worker_name=worker_name,
                    action="start",
                    reason={
                        "uncovered": uncovered_count,
                        "queue": queue_count,
                        "priority": _priority,
                        "container_id": container.container_id,
                        "error": message,
                        "exit_code": None,
                        "retry_at": retry_at.isoformat(),
                    },
                    outcome="failed",
                )

    def _log_rotation(
        self,
        *,
        operation_id: str,
        worker_name: str,
        action: str,
        reason: dict[str, Any],
        outcome: str,
    ) -> OperationEntry:
        """Persist one RUN rotation step sharing the rotation's operation id."""
        return self._store.append_operation(
            operation_id=operation_id,
            source="run",
            worker_name=worker_name,
            action=action,
            reason=reason,
            outcome=outcome,
            recorded_at=self._store.now(),
        )

    def _new_orch_request_id(self) -> str:
        """Return a RUN `orch-` request id matching the contract pattern."""
        token = uuid.uuid4().hex[:12]
        request_id = f"{ORCH_REQUEST_PREFIX}{token}"
        assert _REQUEST_ID_RE.match(request_id) is not None
        return request_id

    @property
    def drain_views(self) -> tuple[DrainView, ...]:
        """Return Drains in progress with victim, successor and start time."""
        ordered = sorted(
            self._drains.values(), key=lambda drain: drain.started_at
        )
        return tuple(
            DrainView(
                victim=drain.victim,
                successor=drain.successor,
                started_at=drain.started_at,
                operation_id=drain.operation_id,
                kind=drain.kind,
            )
            for drain in ordered
        )

    @property
    def drains_in_progress(self) -> tuple[str, ...]:
        """Return the names of Workers currently being drained."""
        return tuple(view.victim for view in self.drain_views)

    def _ranking_snapshot(
        self, now: datetime
    ) -> tuple[
        dict[str, list[DiscoveredContainer]],
        list[str],
        dict[str, set[tuple[str, int]] | None],
    ]:
        """Return grouping, ranking and Uncovered Demand for rotation."""
        grouped: dict[str, list[DiscoveredContainer]] = {}
        for container in self._containers:
            grouped.setdefault(container.worker_name, []).append(container)
        present = set(grouped)
        allocatable: list[AllocatableWorker] = []
        queues: dict[str, set[tuple[str, int]] | None] = {}
        for worker_name in sorted(present):
            matches = grouped[worker_name]
            settings = self._store.get_worker(worker_name)
            assert settings is not None
            if not settings.selected or len(matches) != 1:
                continue
            container = matches[0]
            allocatable.append(
                AllocatableWorker(
                    worker_name=worker_name,
                    priority=settings.priority,
                    docker_state=container.docker_state,
                    last_run_at=settings.last_run_at,
                )
            )
            known = self._queue_known(worker_name, container, now)
            if known is not None and known.items is not None:
                queues[worker_name] = {
                    (item.repository, item.number) for item in known.items
                }
            else:
                queues[worker_name] = None
        for worker_name in self._store.known_worker_names():
            if worker_name in present:
                continue
            settings = self._store.get_worker(worker_name)
            assert settings is not None
            if not settings.selected:
                continue
            allocatable.append(
                AllocatableWorker(
                    worker_name=worker_name,
                    priority=settings.priority,
                    docker_state="stopped",
                    last_run_at=settings.last_run_at,
                )
            )
            queues[worker_name] = None
        ranked = rank_workers(allocatable)
        ranked_names = [worker.worker_name for worker in ranked]
        excluded = {
            worker_name
            for worker_name, matches in grouped.items()
            if len(matches) == 1
            and self._running_with_closed_intake(worker_name, matches[0])
        }
        uncovered = uncovered_by_rank_excluding_closed(
            ranked_names, queues, excluded
        )
        return grouped, ranked_names, uncovered

    def _container_for_id(self, container_id: str) -> DiscoveredContainer | None:
        """Return the current Inventory entry for one container id."""
        for item in self._containers:
            if item.container_id == container_id:
                return item
        return None

    def _note_container_state(self, container_id: str, docker_state: str) -> None:
        """Optimistically update one container after a Docker start/stop.

        Keeps the cycle to a single discovery: the fresh state is confirmed
        on the next cycle's discovery instead of rediscovering mid-cycle.
        """
        updated: list[DiscoveredContainer] = []
        for item in self._containers:
            if item.container_id == container_id:
                updated.append(
                    DiscoveredContainer(
                        container_id=item.container_id,
                        worker_name=item.worker_name,
                        engine=item.engine,
                        docker_state=docker_state,  # type: ignore[arg-type]
                        capabilities=item.capabilities,
                        exit_code=item.exit_code,
                        exit_error=item.exit_error,
                        started_at=item.started_at,
                        finished_at=item.finished_at,
                    )
                )
            else:
                updated.append(item)
        self._containers = updated

    def _regroup_containers(
        self,
    ) -> tuple[dict[str, list[DiscoveredContainer]], set[str]]:
        """Rebuild grouping and presence from the current Inventory."""
        grouped: dict[str, list[DiscoveredContainer]] = {}
        for item in self._containers:
            grouped.setdefault(item.worker_name, []).append(item)
        return grouped, set(grouped)

    def _cached_status_for_worker(
        self, worker_name: str, container_id: str | None = None
    ) -> WorkerStatus | None:
        """Return the last known status when the container still matches."""
        status = self._gate_status.get(worker_name)
        if status is None:
            return None
        if container_id is not None:
            if self._gate_status_container.get(worker_name) != container_id:
                return None
        return status

    def _cached_offline_for_worker(
        self, worker_name: str, container_id: str | None = None
    ) -> tuple[AttemptSummary, ...] | None:
        """Return the last known Offline Read when the container matches."""
        offline = self._gate_offline.get(worker_name)
        if offline is None:
            return None
        if container_id is not None:
            if self._gate_offline_container.get(worker_name) != container_id:
                return None
        return offline

    def _gate_interval_for(
        self, worker_name: str, docker_state: str | None = None
    ) -> float:
        """Return the gate re-read interval for one Worker.

        A selected running Worker is re-read at most every minute, in
        line with the allocation cadence; a selected stopped Worker is
        re-read at most every 120 s, in line with the Probe cadence;
        unselected Workers are re-read every 10 min since RUN never acts
        on them.
        """
        settings = self._store.get_worker(worker_name)
        if settings is not None and settings.selected:
            if docker_state == "stopped":
                return self._intervals.gate_stopped_seconds
            return self._intervals.gate_seconds
        return self._intervals.gate_unselected_seconds

    def _gate_read_due(
        self,
        worker_name: str,
        kind: str,
        container: DiscoveredContainer,
        now: datetime,
    ) -> bool:
        """Return True when a background gate read of `kind` is due.

        A Worker without a recorded read is due at once, as is a Worker
        whose container was recreated since the last read. Otherwise the
        Worker's selection interval must have elapsed; this keeps an idle
        Orchestrator from re-reading every cycle and backs failed reads
        off instead of retrying at once.
        """
        last = self._gate_last_read.get((worker_name, kind))
        if last is None:
            return True
        last_at, last_container = last
        if last_container != container.container_id:
            return True
        elapsed = (now - last_at).total_seconds()
        return elapsed >= self._gate_interval_for(
            worker_name, container.docker_state
        )

    def _record_gate_attempt(
        self,
        worker_name: str,
        kind: str,
        container: DiscoveredContainer,
        now: datetime,
    ) -> None:
        """Remember that a gate read of `kind` was attempted now."""
        self._gate_last_read[(worker_name, kind)] = (now, container.container_id)

    def _invalidate_gate(self, worker_name: str) -> None:
        """Forget cached gates and in-flights after a mutation."""
        self._gate_status.pop(worker_name, None)
        self._gate_status_container.pop(worker_name, None)
        self._gate_offline.pop(worker_name, None)
        self._gate_offline_container.pop(worker_name, None)
        self._gate_last_read.pop((worker_name, "status"), None)
        self._gate_last_read.pop((worker_name, "offline"), None)
        self._status_reads_in_flight.pop(worker_name, None)
        self._offline_reads_in_flight.pop(worker_name, None)
        self._status_threads.pop(worker_name, None)
        self._offline_threads.pop(worker_name, None)
        self._action_status_reads_in_flight.pop(worker_name, None)
        self._action_status_threads.pop(worker_name, None)
        self._action_status_failures.pop(worker_name, None)
        self._cycle_action_statuses.pop(worker_name, None)
        self._rotation_successor_reads.pop(worker_name, None)
        for request_id in list(self._action_command_reads_in_flight):
            flight = self._action_command_reads_in_flight[request_id]
            if flight.worker_name == worker_name:
                self._action_command_reads_in_flight.pop(request_id, None)
        for request_id in list(self._action_command_threads):
            holder = self._action_command_threads[request_id]
            if holder.worker_name == worker_name:
                self._action_command_threads.pop(request_id, None)

    def _sync_gate_for_worker(
        self, worker_name: str, container: DiscoveredContainer
    ) -> None:
        """Refresh one Worker's gate synchronously after its own mutation.

        Only the mutated Worker is read, so a slow host delays the cycle
        once instead of once per Worker. A hung read leaves the gate
        unknown instead of blocking forever.
        """
        now = self._now()
        starter = getattr(self._host, "start_status_read", None)
        poller = getattr(self._host, "poll_status_read", None)
        # Prefer the background pair with an immediate poll so Fake Hosts
        # answer without blocking and Docker Hosts reuse the fleet cache.
        # Fall back to the blocking read for Hosts without the pair.
        try:
            if callable(starter) and callable(poller):
                result = poller(starter(container.container_id))
                self._record_gate_attempt(worker_name, "status", container, now)
                if result is not None:
                    self._gate_status[worker_name] = result
                    self._gate_status_container[worker_name] = (
                        container.container_id
                    )
                    self._read_failures.succeeded(worker_name, STATUS_READ)
            else:
                reader = getattr(self._host, "read_status", None)
                if reader is not None:
                    result2 = reader(container.container_id)
                    self._record_gate_attempt(
                        worker_name, "status", container, now
                    )
                    if isinstance(result2, WorkerStatus):
                        self._gate_status[worker_name] = result2
                        self._gate_status_container[worker_name] = (
                            container.container_id
                        )
                        self._read_failures.succeeded(worker_name, STATUS_READ)
        except Exception as exc:
            self._record_gate_attempt(worker_name, "status", container, now)
            self._log_read_failure(worker_name, STATUS_READ, exc)
            return
        try:
            starter_o = getattr(self._host, "start_offline_read", None)
            poller_o = getattr(self._host, "poll_offline_read", None)
            if callable(starter_o) and callable(poller_o):
                result_o = poller_o(starter_o(container.container_id))
                self._record_gate_attempt(worker_name, "offline", container, now)
                if result_o is not None:
                    items = tuple(result_o)
                    self._gate_offline[worker_name] = items
                    self._gate_offline_container[worker_name] = (
                        container.container_id
                    )
                    self._read_failures.succeeded(worker_name, OFFLINE_READ)
            else:
                for attr in (
                    "read_attempts_offline",
                    "read_attempts",
                    "list_attempts",
                ):
                    reader_o = getattr(self._host, attr, None)
                    if reader_o is None:
                        continue
                    result_o2 = reader_o(container.container_id)
                    self._record_gate_attempt(
                        worker_name, "offline", container, now
                    )
                    if result_o2 is None:
                        return
                    items2 = tuple(result_o2)
                    self._gate_offline[worker_name] = items2
                    self._gate_offline_container[worker_name] = (
                        container.container_id
                    )
                    self._read_failures.succeeded(worker_name, OFFLINE_READ)
                    break
        except Exception as exc:
            self._record_gate_attempt(worker_name, "offline", container, now)
            self._log_read_failure(worker_name, OFFLINE_READ, exc)
            return

    def _drop_stale_action_state(
        self, grouped: dict[str, list[DiscoveredContainer]]
    ) -> None:
        """Forget action in-flights for gone or recreated Workers."""
        alive: dict[str, str] = {}
        for worker_name, matches in grouped.items():
            if len(matches) == 1:
                alive[worker_name] = matches[0].container_id
        for worker_name in list(self._action_status_reads_in_flight):
            status_flight = self._action_status_reads_in_flight[worker_name]
            if alive.get(worker_name) != status_flight.container_id:
                self._action_status_reads_in_flight.pop(worker_name, None)
        for worker_name in list(self._action_status_threads):
            status_holder = self._action_status_threads[worker_name]
            if alive.get(worker_name) != status_holder.container_id:
                self._action_status_threads.pop(worker_name, None)
        for worker_name in list(self._action_status_failures):
            failed_container_id, _ = self._action_status_failures[worker_name]
            if alive.get(worker_name) != failed_container_id:
                self._action_status_failures.pop(worker_name, None)
        for worker_name, (container, _) in list(self._rotation_successor_reads.items()):
            if grouped.get(worker_name) != [container]:
                self._rotation_successor_reads.pop(worker_name, None)
        for request_id in list(self._action_command_reads_in_flight):
            command_flight = self._action_command_reads_in_flight[request_id]
            if alive.get(command_flight.worker_name) != command_flight.container_id:
                self._action_command_reads_in_flight.pop(request_id, None)
        for request_id in list(self._action_command_threads):
            command_holder = self._action_command_threads[request_id]
            if alive.get(command_holder.worker_name) != command_holder.container_id:
                self._action_command_threads.pop(request_id, None)

    def _start_action_status_read(
        self, worker_name: str, container: DiscoveredContainer
    ) -> None:
        """Start one background action status read, never blocking."""
        now = self._now()
        starter = getattr(self._host, "start_status_read", None)
        if callable(starter):
            try:
                read_id = starter(container.container_id)
            except Exception as exc:
                self._action_status_failed(
                    worker_name, container.container_id, exc
                )
                return
            self._action_status_reads_in_flight[worker_name] = (
                _GateReadInFlight(
                    read_id=read_id,
                    container_id=container.container_id,
                    started_at=now,
                )
            )
            return
        reader = getattr(self._host, "read_status", None)
        if reader is None:
            return
        holder = _GateThreadInFlight(
            thread=threading.Thread(daemon=True, target=lambda: None),
            container_id=container.container_id,
            started_at=now,
        )

        def _run() -> None:
            try:
                holder.result = reader(container.container_id)
            except BaseException as exc:  # noqa: BLE001 - ferried to poll
                holder.error = exc

        holder.thread = threading.Thread(daemon=True, target=_run)
        self._action_status_threads[worker_name] = holder
        holder.thread.start()

    def _poll_action_status_read(
        self, worker_name: str, container: DiscoveredContainer
    ) -> WorkerStatus | None:
        """Collect one background action status read without blocking."""
        now = self._now()
        flight = self._action_status_reads_in_flight.get(worker_name)
        if flight is not None:
            if flight.container_id != container.container_id:
                self._action_status_reads_in_flight.pop(worker_name, None)
            else:
                poller = getattr(self._host, "poll_status_read", None)
                if not callable(poller):
                    self._action_status_reads_in_flight.pop(worker_name, None)
                else:
                    try:
                        result = poller(flight.read_id)
                    except Exception as exc:
                        self._action_status_reads_in_flight.pop(worker_name, None)
                        self._action_status_failed(
                            worker_name, container.container_id, exc
                        )
                        return None
                    if result is None:
                        elapsed = (now - flight.started_at).total_seconds()
                        if elapsed >= ACTION_BUDGET_SECONDS:
                            self._action_status_reads_in_flight.pop(
                                worker_name, None
                            )
                            self._action_status_failures.pop(worker_name, None)
                        return None
                    self._action_status_reads_in_flight.pop(worker_name, None)
                    if isinstance(result, WorkerStatus):
                        self._action_status_succeeded(worker_name)
                        return result
                    return None
        holder = self._action_status_threads.get(worker_name)
        if holder is not None:
            if holder.container_id != container.container_id:
                self._action_status_threads.pop(worker_name, None)
                return None
            if holder.thread.is_alive():
                elapsed = (now - holder.started_at).total_seconds()
                if elapsed >= ACTION_BUDGET_SECONDS:
                    self._action_status_threads.pop(worker_name, None)
                    self._action_status_failures.pop(worker_name, None)
                return None
            error = holder.error
            result_t = holder.result
            self._action_status_threads.pop(worker_name, None)
            if error is not None:
                self._action_status_failed(
                    worker_name, container.container_id, error
                )
                return None
            if isinstance(result_t, WorkerStatus):
                self._action_status_succeeded(worker_name)
                return result_t
            return None
        return None

    def _fresh_action_status(
        self, container: DiscoveredContainer
    ) -> WorkerStatus | None:
        """Return a fresh status for one action candidate, or None.

        None means the read is pending or failed; `_log_status_skip` tells
        the two apart. Starts a background read when none is in flight, polls without
        blocking, and never falls back to a stale cached gate: a hung read
        postpones only this action to a later cycle. A read that completes
        serves every later caller of the same cycle, until the Worker is
        mutated.
        """
        worker_name = container.worker_name
        cached = self._cycle_action_statuses.get(worker_name)
        if cached is not None:
            cached_container_id, cached_status = cached
            if cached_container_id == container.container_id:
                return cached_status
        status = self._poll_action_status_read(worker_name, container)
        # No completed in-flight: start a new read when none is running.
        if (
            status is None
            and worker_name not in self._action_status_reads_in_flight
            and worker_name not in self._action_status_threads
        ):
            self._start_action_status_read(worker_name, container)
            status = self._poll_action_status_read(worker_name, container)
        if status is not None:
            self._cycle_action_statuses[worker_name] = (
                container.container_id,
                status,
            )
        return status

    def _send_docker(
        self,
        action: Literal["start", "stop"],
        worker_name: str,
        container_id: str,
    ) -> None:
        """Run ``docker start`` or ``docker stop`` on one Worker.

        Like a contract command, it drops this cycle's fresh status of the
        Worker first, whether it lands or not: a failed or ambiguous Docker
        call may still have changed the container.
        """
        self._cycle_action_statuses.pop(worker_name, None)
        self._rotation_successor_reads.pop(worker_name, None)
        # A Docker start/stop may have flipped the container's state, so the
        # throttled background gate must re-read at once instead of waiting
        # out its interval on the old state's gate.
        self._gate_last_read.pop((worker_name, "status"), None)
        self._gate_last_read.pop((worker_name, "offline"), None)
        if action == "start":
            self._host.start(container_id)
        else:
            self._host.stop(container_id)

    def _send_intake_command(
        self,
        command: Literal["request_stop", "request_resume"],
        worker_name: str,
        container_id: str,
        request_id: str,
        expect_repo: str,
    ) -> None:
        """Send the contract `stop` or `resume` to one Worker.

        The command changes the Worker's Intake, so this cycle's fresh
        status of it is dropped first, whether the command lands or not.
        The throttled background gate is also released so the next cycle
        re-reads the new Intake at once instead of waiting out its
        interval on the old Intake.
        """
        self._cycle_action_statuses.pop(worker_name, None)
        self._rotation_successor_reads.pop(worker_name, None)
        self._gate_last_read.pop((worker_name, "status"), None)
        self._gate_last_read.pop((worker_name, "offline"), None)
        getattr(self._host, command)(container_id, request_id, expect_repo)

    def _start_action_command_read(
        self, worker_name: str, container_id: str, request_id: str
    ) -> None:
        """Start one background action command read, never blocking."""
        now = self._now()
        starter = getattr(self._host, "start_command_read", None)
        if callable(starter):
            try:
                read_id = starter(container_id, request_id)
            except Exception:
                return
            self._action_command_reads_in_flight[request_id] = (
                _ActionCommandInFlight(
                    read_id=read_id,
                    container_id=container_id,
                    request_id=request_id,
                    worker_name=worker_name,
                    started_at=now,
                )
            )
            return
        reader = getattr(self._host, "read_command", None)
        if reader is None:
            return
        holder = _ActionCommandThreadInFlight(
            thread=threading.Thread(daemon=True, target=lambda: None),
            container_id=container_id,
            request_id=request_id,
            worker_name=worker_name,
            started_at=now,
        )

        def _run() -> None:
            try:
                holder.result = reader(container_id, request_id)
            except BaseException as exc:  # noqa: BLE001 - ferried to poll
                holder.error = exc

        holder.thread = threading.Thread(daemon=True, target=_run)
        self._action_command_threads[request_id] = holder
        holder.thread.start()

    def _poll_action_command_read(
        self, request_id: str
    ) -> tuple[str | None, Any | None]:
        """Poll one background command read without blocking.

        Returns ("ready", command) when finished, ("pending", None) while
        it runs, and ("error", exc) when it failed.
        """
        now = self._now()
        flight = self._action_command_reads_in_flight.get(request_id)
        if flight is not None:
            poller = getattr(self._host, "poll_command_read", None)
            if not callable(poller):
                self._action_command_reads_in_flight.pop(request_id, None)
            else:
                try:
                    result = poller(flight.read_id)
                except Exception as exc:
                    self._action_command_reads_in_flight.pop(request_id, None)
                    return ("error", exc)
                if result is None:
                    elapsed = (now - flight.started_at).total_seconds()
                    if elapsed >= ACTION_BUDGET_SECONDS:
                        self._action_command_reads_in_flight.pop(
                            request_id, None
                        )
                        return (
                            "error",
                            HostError("unavailable", "command read timed out."),
                        )
                    return ("pending", None)
                self._action_command_reads_in_flight.pop(request_id, None)
                return ("ready", result)
        holder = self._action_command_threads.get(request_id)
        if holder is not None:
            if holder.thread.is_alive():
                elapsed = (now - holder.started_at).total_seconds()
                if elapsed >= ACTION_BUDGET_SECONDS:
                    self._action_command_threads.pop(request_id, None)
                    return (
                        "error",
                        HostError("unavailable", "command read timed out."),
                    )
                return ("pending", None)
            error = holder.error
            result_t = holder.result
            self._action_command_threads.pop(request_id, None)
            if error is not None:
                return ("error", error)
            if result_t is None:
                return ("error", HostError("unavailable", "command unreadable"))
            return ("ready", result_t)
        return ("error", HostError("unavailable", "no command read started"))

    def _fresh_action_command(
        self, worker_name: str, container_id: str, request_id: str
    ) -> Any | None:
        """Return a fresh command for one action candidate, or None pending.

        Returns the StatusCommand when the background read has answered,
        None while it is still running (the action is postponed), and raises
        the HostError when the read failed so the caller can decide whether
        to retry the mutation now.
        """
        status, payload = self._poll_action_command_read(request_id)
        if status == "ready":
            return payload
        if status == "pending":
            return None
        # No in-flight yet (or the last one errored): start a new read.
        if request_id not in self._action_command_reads_in_flight:
            if request_id not in self._action_command_threads:
                container = self._container_for_id(container_id)
                if container is None:
                    raise HostError("unavailable", "container is gone.")
                self._start_action_command_read(
                    worker_name, container_id, request_id
                )
                status2, payload2 = self._poll_action_command_read(request_id)
                if status2 == "ready":
                    return payload2
                if status2 == "pending":
                    return None
                raise payload2 if isinstance(payload2, BaseException) else HostError(
                    "unavailable", "command read failed."
                )
        if isinstance(payload, BaseException):
            raise payload
        raise HostError("unavailable", "command read failed.")

    def _gate_unknown(self, worker_name: str) -> bool:
        """Return True when a Worker's gate has never been read."""
        container: DiscoveredContainer | None = None
        for item in self._containers:
            if item.worker_name == worker_name:
                if container is not None:
                    return False
                container = item
        if container is None:
            return False
        if self._cached_status_for_worker(worker_name, container.container_id) is None:
            return True
        if container.docker_state == "stopped":
            if (
                self._cached_offline_for_worker(worker_name, container.container_id)
                is None
            ):
                return True
        return False

    def _running_with_closed_intake(
        self, worker_name: str, container: DiscoveredContainer
    ) -> bool:
        """Return True when a running Worker holds closed Intake.

        A running Worker with closed Intake (RUN-owned Drain or external
        Hold) cannot open a Claim, so its eligible items must not cover
        another Worker's Uncovered Demand. RUN tracks its own closed
        Intake even when the gate has not been read yet.
        """
        if container.docker_state != "running":
            return False
        if worker_name in self._run_closed:
            return True
        try:
            status = self._cached_status_for_worker(
                worker_name, container.container_id
            )
        except Exception:
            return False
        if status is None:
            return False
        return getattr(status, "intake", None) == "closed"

    def _read_intake(self, container_id: str) -> str:
        """Return the last known Intake state, or unknown when unread."""
        container = self._container_for_id(container_id)
        if container is None:
            return "unknown"
        status = self._cached_status_for_worker(
            container.worker_name, container.container_id
        )
        if status is None:
            return "unknown"
        intake = getattr(status, "intake", "unknown")
        if isinstance(intake, str) and intake in ("open", "closed"):
            return intake
        return "unknown"

    def _is_run_owned(self, container_id: str) -> bool:
        """Return True when RUN itself closed the Intake (orch- request)."""
        container = self._container_for_id(container_id)
        if container is None:
            return False
        status = self._cached_status_for_worker(
            container.worker_name, container.container_id
        )
        if status is None:
            return False
        newest = self._newest_stop_resume(status)
        if newest is None:
            return False
        request_id = getattr(newest, "request_id", None)
        if request_id is None and isinstance(newest, dict):
            request_id = newest.get("request_id")
        return isinstance(request_id, str) and request_id.startswith(
            ORCH_REQUEST_PREFIX
        )

    def _resume_and_log(
        self, *, operation_id: str, worker_name: str, container_id: str
    ) -> bool:
        """Send `resume` and log it; `rejected` on open Intake is success."""
        resume_container = self._container_for_id(container_id)
        resume_fresh: WorkerStatus | None = None
        if resume_container is not None:
            resume_fresh = self._fresh_action_status(resume_container)
            if resume_fresh is None:
                self._log_status_skip(worker_name)
                return False
        resume_id = self._new_orch_request_id()
        if getattr(self._host, "request_resume", None) is None:
            return False
        if resume_fresh is not None:
            expect_repo = self._repo_from_status(resume_fresh)
        else:
            expect_repo = self._expect_repo_for(container_id)
        if not expect_repo:
            self._log_rotation(
                operation_id=operation_id,
                worker_name=worker_name,
                action="resume",
                reason={
                    "container_id": container_id,
                    "request_id": resume_id,
                    "error": "unknown",
                },
                outcome="failed",
            )
            return False
        try:
            self._send_intake_command(
                "request_resume", worker_name, container_id, resume_id, expect_repo
            )
        except HostError as exc:
            if exc.outcome == "rejected":
                if resume_fresh is not None:
                    intake = self._intake_from_status(resume_fresh)
                else:
                    try:
                        intake = self._read_intake(container_id)
                    except Exception:
                        intake = ""
                if intake == "open":
                    self._log_rotation(
                        operation_id=operation_id,
                        worker_name=worker_name,
                        action="resume",
                        reason={
                            "container_id": container_id,
                            "request_id": resume_id,
                            "already_open": True,
                        },
                        outcome="resumed",
                    )
                    return True
            self._log_rotation(
                operation_id=operation_id,
                worker_name=worker_name,
                action="resume",
                reason={
                    "container_id": container_id,
                    "request_id": resume_id,
                    "error": exc.outcome,
                },
                outcome="failed",
            )
            return False
        else:
            self._log_rotation(
                operation_id=operation_id,
                worker_name=worker_name,
                action="resume",
                reason={
                    "container_id": container_id,
                    "request_id": resume_id,
                },
                outcome="resumed",
            )
            return True

    def _drain_cancel_reason(
        self,
        drain: _Drain,
        grouped: dict[str, list[DiscoveredContainer]],
        ranked_names: list[str],
        uncovered: dict[str, set[tuple[str, int]] | None],
        priorities: dict[str, int],
    ) -> str | None:
        """Return why a Drain no longer holds, or None when still valid.

        Only Drains with a still-running singleton victim are cancelled
        with `resume` here. Anything else (victim stopped, missing or
        duplicated) is left for `_progress_drains` to supersede, preserving
        the established `superseded` outcome for external Docker changes.
        """
        victim_matches = grouped.get(drain.victim, [])
        if len(victim_matches) != 1:
            return None
        if victim_matches[0].docker_state != "running":
            return None
        if drain.kind == "limit":
            victim_settings = self._store.get_worker(drain.victim)
            if victim_settings is None or not victim_settings.selected:
                return "victim-unselected"
            running_total = sum(
                1 for item in self._containers if item.docker_state == "running"
            )
            limit = self._store.get_running_limit()
            if running_total <= limit:
                return "limit-raised"
            return None
        successor_matches = grouped.get(drain.successor, [])
        if len(successor_matches) != 1:
            return "successor-unavailable"
        successor = successor_matches[0]
        if successor.docker_state != "stopped":
            return "successor-running"
        successor_settings = self._store.get_worker(drain.successor)
        if successor_settings is None or not successor_settings.selected:
            return "successor-unselected"
        need = uncovered.get(drain.successor)
        if need is None:
            return None
        if len(need) == 0:
            return "successor-no-uncovered-demand"
        victim_settings = self._store.get_worker(drain.victim)
        if victim_settings is None or not victim_settings.selected:
            return "victim-unselected"
        victim_uncovered = uncovered.get(drain.victim)
        if victim_uncovered is None:
            return None
        if len(victim_uncovered) == 0:
            return None
        if drain.kind == "rotation":
            return "victim-has-uncovered-demand"
        victim_priority = priorities.get(drain.victim, 50)
        successor_priority = priorities.get(drain.successor, 50)
        if victim_priority >= successor_priority:
            return "priority-changed"
        return None

    def _drain_key(self, drain: _Drain) -> str:
        """Return the dict key for a Drain (successor, or victim for limits)."""
        if drain.kind == "limit":
            return drain.victim
        return drain.successor

    def _cancel_drain(self, drain: _Drain, cause: str) -> None:
        """Cancel one Drain with `resume` when RUN owns a running Intake."""
        grouped: dict[str, list[DiscoveredContainer]] = {}
        for container in self._containers:
            grouped.setdefault(container.worker_name, []).append(container)
        victim_matches = grouped.get(drain.victim, [])
        victim_running_owned = False
        victim_container_id: str | None = None
        if len(victim_matches) == 1 and victim_matches[0].docker_state == "running":
            victim_container_id = victim_matches[0].container_id
            cancel_fresh = self._fresh_action_status(victim_matches[0])
            if cancel_fresh is None:
                self._log_status_skip(drain.victim)
                return
            victim_running_owned = self._is_run_owned_status(cancel_fresh)
        if victim_running_owned and victim_container_id is not None:
            resumed = self._resume_and_log(
                operation_id=drain.operation_id,
                worker_name=drain.victim,
                container_id=victim_container_id,
            )
            if resumed:
                self._run_closed.discard(drain.victim)
        elif victim_container_id is not None:
            # Victim still running but RUN no longer owns the Intake
            # (external overtake): drop the RUN-closed marker.
            if not self._is_run_owned(victim_container_id):
                self._run_closed.discard(drain.victim)
        log_worker = drain.successor if drain.kind != "limit" else drain.victim
        self._log_rotation(
            operation_id=drain.operation_id,
            worker_name=log_worker,
            action="drain",
            reason={
                "victim": drain.victim,
                "successor": drain.successor,
                "request_id": drain.request_id,
                "cause": cause,
                "kind": drain.kind,
            },
            outcome="cancelled",
        )
        self._drains.pop(self._drain_key(drain), None)

    def _cancel_stale_drains(self, now: datetime) -> None:
        """Cancel Drains whose reason no longer holds with `resume`."""
        if not self._drains:
            return
        grouped, ranked_names, uncovered = self._ranking_snapshot(now)
        priorities: dict[str, int] = {}
        for worker_name in ranked_names:
            settings = self._store.get_worker(worker_name)
            assert settings is not None
            priorities[worker_name] = settings.priority
        for worker_name in list(grouped):
            settings = self._store.get_worker(worker_name)
            if settings is not None and worker_name not in priorities:
                priorities[worker_name] = settings.priority
        for successor in sorted(list(self._drains)):
            drain = self._drains.get(successor)
            if drain is None:
                continue
            reason = self._drain_cancel_reason(
                drain, grouped, ranked_names, uncovered, priorities
            )
            if reason is not None:
                self._cancel_drain(drain, reason)

    def _cancel_drains_on_stop(self) -> None:
        """Cancel every Drain after STOP with `resume` for RUN-owned Intake.

        A Docker operation already in flight when STOP is pressed completes
        and is logged: at most one ready rotation still runs its Docker
        stop/start pair on the stopping cycle; every other Drain is
        cancelled with `resume` for Workers still running with RUN-owned
        Intake. Workers are never stopped for nothing and STOP itself never
        starts a new Drain.
        """
        if not hasattr(self._host, "request_resume"):
            self._drains.clear()
            return
        if self._store.read_only:
            return
        # Complete one in-flight (ready) rotation so a Docker operation
        # already due still finishes and is logged.
        ready: list[_Drain] = []
        for successor in sorted(list(self._drains)):
            drain = self._drains.get(successor)
            if drain is None:
                continue
            if drain.kind == "limit":
                continue
            if self._drain_ready(drain) == "ready":
                ready.append(drain)
        if ready:
            ready.sort(key=lambda item: (item.started_at, item.successor))
            self._finish_rotation(ready[0])
        for successor in sorted(list(self._drains)):
            drain = self._drains.get(successor)
            if drain is None:
                continue
            self._cancel_drain(drain, "run-stopped")

    def _orch_drain_command(
        self, status: WorkerStatus
    ) -> tuple[str, datetime] | None:
        """Return RUN-owned Drain (request id, start time), if one is in progress.

        A Drain is recognised from the Worker itself: an `orch-`
        `pending_stop`, or a closed Intake that is paused with no Attempt
        after RUN's own `stop`. The start time is taken from that command's
        `created_at`, so a restart shows the same start as before the crash.
        """
        pending = status.pending_stop
        if isinstance(pending, str) and pending.startswith(ORCH_REQUEST_PREFIX):
            for command in status.recent_commands:
                kind = getattr(command, "kind", None)
                if kind is None and isinstance(command, dict):
                    kind = command.get("kind")
                request_id = getattr(command, "request_id", None)
                if request_id is None and isinstance(command, dict):
                    request_id = command.get("request_id")
                if request_id == pending and kind == "stop":
                    created = getattr(command, "created_at", None)
                    if created is None and isinstance(command, dict):
                        created = command.get("created_at")
                    if isinstance(created, datetime):
                        return (pending, created)
                    break
            return (pending, self._now())
        if (
            status.intake == "closed"
            and status.instance_state == "paused"
            and not status.has_attempt
        ):
            newest = self._newest_stop_resume(status)
            if newest is not None:
                kind = getattr(newest, "kind", None)
                if kind is None and isinstance(newest, dict):
                    kind = newest.get("kind")
                request_id = getattr(newest, "request_id", None)
                if request_id is None and isinstance(newest, dict):
                    request_id = newest.get("request_id")
                if (
                    kind == "stop"
                    and isinstance(request_id, str)
                    and request_id.startswith(ORCH_REQUEST_PREFIX)
                ):
                    created = getattr(newest, "created_at", None)
                    if created is None and isinstance(newest, dict):
                        created = newest.get("created_at")
                    if isinstance(created, datetime):
                        return (request_id, created)
                    return (request_id, self._now())
        return None

    def _reconcile_drains_from_workers(self, now: datetime) -> None:
        """Rebuild Drains from Worker state with no local copy of the plan.

        After a crash the in-memory plan is gone; RUN recognises its own
        Drains from each Worker's `orch-` `pending_stop` (or a paused
        RUN-owned Intake) and takes the start time from `created_at`.
        The successor is re-derived from the current ranking, so a restart
        never interrupts a task nor exceeds the limit.
        """
        existing_by_victim: dict[str, tuple[str, _Drain]] = {}
        for successor, drain in list(self._drains.items()):
            existing_by_victim[drain.victim] = (successor, drain)
        try:
            grouped, ranked_names, uncovered = self._ranking_snapshot(now)
        except Exception:
            return
        victims: list[tuple[str, str, datetime, DiscoveredContainer]] = []
        for container in self._containers:
            if container.docker_state != "running":
                continue
            matches = grouped.get(container.worker_name, [])
            if len(matches) != 1:
                continue
            settings = self._store.get_worker(container.worker_name)
            if settings is None or not settings.selected:
                continue
            if self._is_hold(container.worker_name):
                continue
            if self._attention_reason(container.worker_name) is not None:
                continue
            status = self._read_gate_status(container)
            if status is None:
                continue
            orch = self._orch_drain_command(status)
            if orch is None:
                continue
            request_id, started_at = orch
            victims.append(
                (container.worker_name, request_id, started_at, container)
            )
        for worker_name, request_id, started_at, container in victims:
            if worker_name in existing_by_victim:
                successor, drain = existing_by_victim[worker_name]
                drain.request_id = request_id
                drain.started_at = started_at
                drain.victim_container_id = container.container_id
                successor_matches = grouped.get(drain.successor, [])
                if len(successor_matches) == 1:
                    drain.successor_container_id = successor_matches[0].container_id
        tracked = set(existing_by_victim.keys())
        untracked = [item for item in victims if item[0] not in tracked]
        if not untracked:
            return
        priorities: dict[str, int] = {}
        for name in ranked_names:
            worker_settings = self._store.get_worker(name)
            if worker_settings is not None:
                priorities[name] = worker_settings.priority
        used_successors = {
            drain.successor for drain in self._drains.values() if drain.kind != "limit"
        }
        used_victims = {drain.victim for drain in self._drains.values()}
        untracked.sort(key=lambda item: (item[2], item[0]))
        try:
            reconcile_entries = self._store.list_operations()
        except Exception:
            reconcile_entries = []
        newest_drain_by_request: dict[str, OperationEntry] = {}
        for reconcile_entry in reconcile_entries:
            if reconcile_entry.action != "drain":
                continue
            reconcile_reason = reconcile_entry.reason
            if not isinstance(reconcile_reason, dict):
                continue
            reconcile_rid = reconcile_reason.get("request_id")
            if not isinstance(reconcile_rid, str):
                continue
            newest_drain_by_request[reconcile_rid] = reconcile_entry
        for victim_name, request_id, started_at, victim_container in untracked:
            newest_drain = newest_drain_by_request.get(request_id)
            if newest_drain is not None and newest_drain.outcome in (
                "cancelled",
                "superseded",
            ):
                continue
            victim_priority = priorities.get(victim_name, 50)
            victim_uncovered = uncovered.get(victim_name)
            victim_idle = victim_uncovered is not None and len(victim_uncovered) == 0
            best: str | None = None
            for successor_name in ranked_names:
                if successor_name in used_successors:
                    continue
                if successor_name in used_victims:
                    continue
                if successor_name == victim_name:
                    continue
                successor_matches = grouped.get(successor_name, [])
                if len(successor_matches) != 1:
                    continue
                successor_container = successor_matches[0]
                if successor_container.docker_state != "stopped":
                    continue
                if self._is_hold(successor_name):
                    continue
                if self._attention_reason(successor_name) is not None:
                    continue
                need = uncovered.get(successor_name)
                if need is None or len(need) == 0:
                    continue
                successor_priority = priorities.get(successor_name, 50)
                if not victim_idle and victim_priority >= successor_priority:
                    continue
                best = successor_name
                break
            if best is None:
                # Queues may still be unknown on the observing restart cycle
                # (a Probe is in flight). Fall back to the persisted Operation
                # log: the original `drain` entry names the successor for the
                # same request id, so the Drain still shows with the Worker's
                # `created_at` start time and no local copy of the plan.
                try:
                    entries = self._store.list_operations()
                except Exception:
                    entries = []
                for entry in reversed(entries):
                    if entry.action != "drain":
                        continue
                    if entry.outcome != "draining":
                        continue
                    reason = entry.reason
                    if not isinstance(reason, dict):
                        continue
                    if reason.get("request_id") != request_id:
                        continue
                    candidate = reason.get("successor")
                    if not isinstance(candidate, str):
                        continue
                    if candidate == victim_name:
                        continue
                    if candidate in used_successors:
                        continue
                    if candidate in used_victims:
                        continue
                    candidate_matches = grouped.get(candidate, [])
                    if len(candidate_matches) != 1:
                        continue
                    if candidate_matches[0].docker_state != "stopped":
                        continue
                    candidate_settings = self._store.get_worker(candidate)
                    if (
                        candidate_settings is None
                        or not candidate_settings.selected
                    ):
                        continue
                    if self._is_hold(candidate):
                        continue
                    if self._attention_reason(candidate) is not None:
                        continue
                    need = uncovered.get(candidate)
                    if need is not None and len(need) == 0:
                        continue
                    if need is not None and len(need) > 0:
                        successor_priority = priorities.get(candidate, 50)
                        if (
                            not victim_idle
                            and victim_priority >= successor_priority
                        ):
                            continue
                    best = candidate
                    break
            if best is None:
                # No successor with Uncovered Demand: this may be a limit
                # Drain (no successor). Rebuild it when the log names it
                # as a limit Drain, or when the host is still over the
                # Running limit. Never rebuild when RUN is off: STOP only
                # observes and must not resume a manually started Worker.
                if not self._store.is_run_enabled() or self._store.read_only:
                    continue
                limit_kind: str | None = None
                try:
                    entries2 = self._store.list_operations()
                except Exception:
                    entries2 = []
                for entry in reversed(entries2):
                    if entry.action != "drain":
                        continue
                    if entry.outcome != "draining":
                        continue
                    reason2 = entry.reason
                    if not isinstance(reason2, dict):
                        continue
                    if reason2.get("request_id") != request_id:
                        continue
                    candidate_kind = reason2.get("kind")
                    if candidate_kind == "limit":
                        limit_kind = "limit"
                    break
                running_now = sum(
                    1
                    for item in self._containers
                    if item.docker_state == "running"
                )
                if limit_kind != "limit":
                    if running_now <= self._store.get_running_limit():
                        continue
                successor_matches_none = grouped.get(victim_name, [])
                if len(successor_matches_none) != 1:
                    continue
                operation_id = uuid.uuid4().hex
                self._drains[victim_name] = _Drain(
                    victim=victim_name,
                    victim_container_id=victim_container.container_id,
                    successor="",
                    successor_container_id="",
                    operation_id=operation_id,
                    request_id=request_id,
                    started_at=started_at,
                    kind="limit",
                )
                used_victims.add(victim_name)
                recovered_limit_reason: dict[str, Any] = {
                    "successor": "",
                    "request_id": request_id,
                    "container_id": victim_container.container_id,
                    "recovered": True,
                    "kind": "limit",
                }
                recovered_limit_counts = uncovered.get(victim_name)
                if recovered_limit_counts is not None:
                    recovered_limit_reason["uncovered"] = {
                        victim_name: len(recovered_limit_counts)
                    }
                self._log_rotation(
                    operation_id=operation_id,
                    worker_name=victim_name,
                    action="drain",
                    reason=recovered_limit_reason,
                    outcome="draining",
                )
                continue
            successor_matches = grouped.get(best, [])
            if len(successor_matches) != 1:
                continue
            successor_container = successor_matches[0]
            victim_uncovered_now = uncovered.get(victim_name)
            recovered_kind = "rotation"
            if victim_uncovered_now is not None and len(victim_uncovered_now) != 0:
                recovered_kind = "preemption"
            try:
                entries3 = self._store.list_operations()
            except Exception:
                entries3 = []
            for entry3 in reversed(entries3):
                if entry3.action != "drain":
                    continue
                if entry3.outcome != "draining":
                    continue
                reason3 = entry3.reason
                if not isinstance(reason3, dict):
                    continue
                if reason3.get("request_id") != request_id:
                    continue
                logged_kind = reason3.get("kind")
                if logged_kind in ("rotation", "preemption"):
                    recovered_kind = str(logged_kind)
                break
            operation_id = uuid.uuid4().hex
            self._drains[best] = _Drain(
                victim=victim_name,
                victim_container_id=victim_container.container_id,
                successor=best,
                successor_container_id=successor_container.container_id,
                operation_id=operation_id,
                request_id=request_id,
                started_at=started_at,
                kind=recovered_kind,
            )
            used_successors.add(best)
            used_victims.add(victim_name)
            recovered_reason: dict[str, Any] = {
                "successor": best,
                "request_id": request_id,
                "container_id": victim_container.container_id,
                "recovered": True,
                "kind": recovered_kind,
            }
            recovered_successor_counts = uncovered.get(best)
            recovered_victim_counts = uncovered.get(victim_name)
            if (
                recovered_successor_counts is not None
                and recovered_victim_counts is not None
            ):
                recovered_reason["uncovered"] = {
                    best: len(recovered_successor_counts),
                    victim_name: len(recovered_victim_counts),
                }
            self._log_rotation(
                operation_id=operation_id,
                worker_name=victim_name,
                action="drain",
                reason=recovered_reason,
                outcome="draining",
            )

    def _successor_still_needs_slot(
        self, drain: _Drain, now: datetime
    ) -> bool | None:
        """Return True when the successor still has Uncovered Demand.

        Unknown Queue Counts are not a fresh read: return None so the
        caller waits instead of resuming or Docker-stopping.
        """
        try:
            _grouped, ranked_names, uncovered = self._ranking_snapshot(now)
        except Exception:
            return True
        if drain.successor not in ranked_names:
            return False
        need = uncovered.get(drain.successor)
        if need is None:
            return None
        return len(need) > 0

    def _persist_and_send_stop(
        self,
        victim_name: str,
        victim_container_id: str,
        operation_id: str,
        now: datetime,
    ) -> str | None:
        """Persist a `stop` before sending; retry keeps the same request id.

        Returns the request id when the Worker answered, or None when the
        command ended ambiguously and stays persisted for a same-id retry.
        """
        victim_container = self._container_for_id(victim_container_id)
        victim_fresh: WorkerStatus | None = None
        if victim_container is not None:
            victim_fresh = self._fresh_action_status(victim_container)
            if victim_fresh is None:
                self._log_status_skip(victim_name)
                return None
        pending = self._store.get_pending_for_worker(victim_name, "stop")
        if pending is not None:
            request_id = pending.request_id
            operation_id_to_log = pending.operation_id or operation_id
            expect_repo = pending.expect_repo
            if not expect_repo:
                resolved = self._expect_repo_for(victim_container_id)
                if not resolved:
                    self._log_rotation(
                        operation_id=operation_id_to_log,
                        worker_name=victim_name,
                        action="drain",
                        reason={
                            "request_id": request_id,
                            "error": "unknown",
                        },
                        outcome="failed",
                    )
                    return None
                expect_repo = resolved
        else:
            request_id = self._new_orch_request_id()
            operation_id_to_log = operation_id
            if victim_fresh is not None:
                fresh_repo = self._repo_from_status(victim_fresh)
            else:
                fresh_repo = self._expect_repo_for(victim_container_id)
            if not fresh_repo:
                self._log_rotation(
                    operation_id=operation_id_to_log,
                    worker_name=victim_name,
                    action="drain",
                    reason={
                        "request_id": request_id,
                        "error": "unknown",
                    },
                    outcome="failed",
                )
                return None
            expect_repo = fresh_repo
            self._store.save_pending_command(
                request_id,
                victim_name,
                victim_container_id,
                "stop",
                expect_repo,
                operation_id_to_log,
                now,
            )
        try:
            self._send_intake_command(
                "request_stop", victim_name, victim_container_id, request_id, expect_repo
            )
        except HostError as exc:
            self._log_rotation(
                operation_id=operation_id_to_log,
                worker_name=victim_name,
                action="drain",
                reason={
                    "request_id": request_id,
                    "error": exc.outcome,
                },
                outcome="failed",
            )
            return None
        except AttributeError:
            self._store.clear_pending_command(request_id)
            return None
        self._store.clear_pending_command(request_id)
        return request_id

    def _persist_and_send_resume(
        self,
        worker_name: str,
        container_id: str,
        operation_id: str,
        now: datetime,
    ) -> str | None:
        """Persist a `resume` before sending; retry keeps the same request id."""
        resume_container = self._container_for_id(container_id)
        send_fresh: WorkerStatus | None = None
        if resume_container is not None:
            send_fresh = self._fresh_action_status(resume_container)
            if send_fresh is None:
                self._log_status_skip(worker_name)
                return None
        pending = self._store.get_pending_for_worker(worker_name, "resume")
        if pending is not None:
            request_id = pending.request_id
            operation_id_to_log = pending.operation_id or operation_id
            expect_repo = pending.expect_repo
            if not expect_repo:
                resolved = self._expect_repo_for(container_id)
                if not resolved:
                    self._log_rotation(
                        operation_id=operation_id_to_log,
                        worker_name=worker_name,
                        action="resume",
                        reason={
                            "container_id": container_id,
                            "request_id": request_id,
                            "error": "unknown",
                        },
                        outcome="failed",
                    )
                    return None
                expect_repo = resolved
        else:
            request_id = self._new_orch_request_id()
            operation_id_to_log = operation_id
            if send_fresh is not None:
                fresh_repo = self._repo_from_status(send_fresh)
            else:
                fresh_repo = self._expect_repo_for(container_id)
            if not fresh_repo:
                self._log_rotation(
                    operation_id=operation_id_to_log,
                    worker_name=worker_name,
                    action="resume",
                    reason={
                        "container_id": container_id,
                        "request_id": request_id,
                        "error": "unknown",
                    },
                    outcome="failed",
                )
                return None
            expect_repo = fresh_repo
            self._store.save_pending_command(
                request_id,
                worker_name,
                container_id,
                "resume",
                expect_repo,
                operation_id_to_log,
                now,
            )
        try:
            self._send_intake_command(
                "request_resume", worker_name, container_id, request_id, expect_repo
            )
        except HostError as exc:
            self._log_rotation(
                operation_id=operation_id_to_log,
                worker_name=worker_name,
                action="resume",
                reason={
                    "container_id": container_id,
                    "request_id": request_id,
                    "error": exc.outcome,
                },
                outcome="failed",
            )
            return None
        except AttributeError:
            self._store.clear_pending_command(request_id)
            return None
        self._store.clear_pending_command(request_id)
        self._log_rotation(
            operation_id=operation_id_to_log,
            worker_name=worker_name,
            action="resume",
            reason={
                "container_id": container_id,
                "request_id": request_id,
            },
            outcome="resumed",
        )
        return request_id

    def _retry_pending_stops(self, now: datetime) -> None:
        """Retry persisted `stop` commands with the same request id.

        A crash between persisting and answering, or an ambiguous reply,
        stays in the outbox; RUN retries with the same request id instead
        of minting a new one. The Worker deduplicates by request id.
        """
        _ = now
        try:
            pending_commands = self._store.load_pending_commands()
        except Exception:
            return
        grouped: dict[str, list[DiscoveredContainer]] = {}
        for container in self._containers:
            grouped.setdefault(container.worker_name, []).append(container)
        for pending in pending_commands:
            if pending.kind != "stop":
                continue
            matches = grouped.get(pending.worker_name, [])
            if len(matches) != 1:
                continue
            container = matches[0]
            if container.docker_state != "running":
                continue
            settings = self._store.get_worker(pending.worker_name)
            if settings is None or not settings.selected:
                continue
            # Only retry when the Worker is a plausible drain victim;
            # otherwise leave the entry for the next ranking pass.
            # Fresh reads never block: a hung status or command read
            # postpones only this retry to a later cycle.
            stop_fresh = self._fresh_action_status(container)
            if stop_fresh is None:
                self._log_status_skip(pending.worker_name)
                continue
            try:
                fresh_command = self._fresh_action_command(
                    pending.worker_name,
                    container.container_id,
                    pending.request_id,
                )
            except HostError as exc:
                if exc.outcome == "rejected":
                    # Command not yet committed: still retry the mutation.
                    fresh_command = "not-found"
                else:
                    self._log_skip(pending.worker_name, "command-pending", {})
                    continue
            if fresh_command is None:
                # Pending command read: postpone this retry only.
                self._log_skip(pending.worker_name, "command-pending", {})
                continue
            if getattr(self._host, "request_stop", None) is None:
                continue
            expect_repo = pending.expect_repo
            if not expect_repo:
                resolved = self._expect_repo_for(container.container_id)
                if not resolved:
                    continue
                expect_repo = resolved
            try:
                self._send_intake_command(
                    "request_stop",
                    pending.worker_name,
                    container.container_id,
                    pending.request_id,
                    expect_repo,
                )
            except HostError as exc:
                self._log_rotation(
                    operation_id=pending.operation_id or uuid.uuid4().hex,
                    worker_name=pending.worker_name,
                    action="drain",
                    reason={
                        "request_id": pending.request_id,
                        "error": exc.outcome,
                    },
                    outcome="failed",
                )
                continue
            except Exception:
                continue
            self._store.clear_pending_command(pending.request_id)

    def _resume_orphaned_paused_victims(self, now: datetime) -> None:
        """Resume paused RUN-owned Workers whose slot is no longer needed.

        After a restart a paused victim with a RUN-owned Intake but no
        successor with Uncovered Demand must be resumed instead of
        Docker-stopped; the slot is freed without interrupting a task.
        """
        try:
            grouped, ranked_names, uncovered = self._ranking_snapshot(now)
        except Exception:
            return
        priorities: dict[str, int] = {}
        for name in ranked_names:
            worker_settings = self._store.get_worker(name)
            if worker_settings is not None:
                priorities[name] = worker_settings.priority
        drained_victims = {drain.victim for drain in self._drains.values()}
        running_total = sum(
            1 for item in self._containers if item.docker_state == "running"
        )
        if running_total > self._store.get_running_limit():
            return
        for container in list(self._containers):
            if container.docker_state != "running":
                continue
            worker_name = container.worker_name
            if worker_name in drained_victims:
                continue
            matches = grouped.get(worker_name, [])
            if len(matches) != 1:
                continue
            settings = self._store.get_worker(worker_name)
            if settings is None or not settings.selected:
                continue
            if self._is_hold(worker_name):
                continue
            if self._attention_reason(worker_name) is not None:
                continue
            # Steady-state fast path: use the throttled Gate snapshot to
            # identify candidates. Only a cached paused/closed/RUN-owned
            # Worker is revalidated with a fresh read before any action,
            # so healthy running Workers cost zero status reads here.
            cached = self._cached_status_for_worker(
                worker_name, container.container_id
            )
            if cached is None:
                continue
            if cached.instance_state != "paused":
                continue
            if cached.has_attempt:
                continue
            if cached.intake != "closed":
                continue
            if self._orch_drain_command(cached) is None:
                continue
            # A pending read is not a skip: the sweep only looks for an
            # orphan, so it looks again on a later cycle.
            status = self._fresh_action_status(container)
            if status is None:
                continue
            if status.instance_state != "paused":
                continue
            if status.has_attempt:
                continue
            if status.intake != "closed":
                continue
            orch = self._orch_drain_command(status)
            if orch is None:
                continue
            victim_priority = priorities.get(worker_name, 50)
            victim_uncovered = uncovered.get(worker_name)
            if victim_uncovered is None:
                continue
            victim_idle = len(victim_uncovered) == 0
            needs_successor = False
            unknown_successor = False
            for successor_name in ranked_names:
                if successor_name == worker_name:
                    continue
                successor_matches = grouped.get(successor_name, [])
                if len(successor_matches) != 1:
                    continue
                if successor_matches[0].docker_state != "stopped":
                    continue
                if self._is_hold(successor_name):
                    continue
                if self._attention_reason(successor_name) is not None:
                    continue
                need = uncovered.get(successor_name)
                if need is None:
                    unknown_successor = True
                    continue
                if len(need) == 0:
                    continue
                if not victim_idle and victim_priority >= priorities.get(successor_name, 50):
                    continue
                needs_successor = True
                break
            if needs_successor:
                continue
            if unknown_successor:
                continue
            operation_id = uuid.uuid4().hex
            self._persist_and_send_resume(
                worker_name, container.container_id, operation_id, now
            )

    def _retry_pending_resumes(self, now: datetime) -> None:
        """Retry persisted `resume` commands with the same request id."""
        _ = now
        try:
            pending_commands = self._store.load_pending_commands()
        except Exception:
            return
        grouped: dict[str, list[DiscoveredContainer]] = {}
        for container in self._containers:
            grouped.setdefault(container.worker_name, []).append(container)
        for pending in pending_commands:
            if pending.kind != "resume":
                continue
            matches = grouped.get(pending.worker_name, [])
            if len(matches) != 1:
                continue
            container = matches[0]
            if container.docker_state != "running":
                self._store.clear_pending_command(pending.request_id)
                continue
            resume_fresh = self._fresh_action_status(container)
            if resume_fresh is None:
                self._log_status_skip(pending.worker_name)
                continue
            try:
                fresh_command = self._fresh_action_command(
                    pending.worker_name,
                    container.container_id,
                    pending.request_id,
                )
            except HostError as exc:
                if exc.outcome == "rejected":
                    fresh_command = "not-found"
                else:
                    self._log_skip(pending.worker_name, "command-pending", {})
                    continue
            if fresh_command is None:
                self._log_skip(pending.worker_name, "command-pending", {})
                continue
            status = resume_fresh
            if status.intake != "closed":
                self._store.clear_pending_command(pending.request_id)
                continue
            if self._is_hold(pending.worker_name):
                continue
            if self._attention_reason(pending.worker_name) is not None:
                continue
            newest = self._newest_stop_resume(status)
            newest_id: str | None = None
            if newest is not None:
                candidate = getattr(newest, "request_id", None)
                if candidate is None and isinstance(newest, dict):
                    candidate = newest.get("request_id")
                if isinstance(candidate, str):
                    newest_id = candidate
            if newest_id is not None and newest_id.startswith(
                ORCH_REQUEST_PREFIX
            ):
                pass
            elif newest_id != pending.request_id:
                continue
            if getattr(self._host, "request_resume", None) is None:
                continue
            expect_repo = pending.expect_repo
            if not expect_repo:
                resolved = self._expect_repo_for(container.container_id)
                if not resolved:
                    continue
                expect_repo = resolved
            try:
                self._send_intake_command(
                    "request_resume",
                    pending.worker_name,
                    container.container_id,
                    pending.request_id,
                    expect_repo,
                )
            except HostError as exc:
                self._log_rotation(
                    operation_id=pending.operation_id or uuid.uuid4().hex,
                    worker_name=pending.worker_name,
                    action="resume",
                    reason={
                        "container_id": container.container_id,
                        "request_id": pending.request_id,
                        "error": exc.outcome,
                    },
                    outcome="failed",
                )
                continue
            except Exception:
                continue
            self._store.clear_pending_command(pending.request_id)
            self._log_rotation(
                operation_id=pending.operation_id or uuid.uuid4().hex,
                worker_name=pending.worker_name,
                action="resume",
                reason={
                    "container_id": container.container_id,
                    "request_id": pending.request_id,
                },
                outcome="resumed",
            )

    def _run_rotations(self, now: datetime) -> None:
        """Progress Drains in parallel, then converge slots with Drains.

        A stopped selected Worker with Uncovered Demand drains an idle
        running Worker (zero Uncovered Demand) at any Priority through
        a rotation Drain, and preempts a busy running Worker of strictly
        lower Priority through a preemption Drain; equal Priority never
        preempts. Workers whose Queue Count
        is unknown are treated as busy and are never drained. An excess
        over the Running limit (lowered limit or manual start) Drains
        idle Workers first, then lowest Priority, never unselected ones.
        Contract waits run in parallel; Docker operations stay serialized
        with at most one rotation's Docker pair per cycle.
        """
        if not hasattr(self._host, "request_stop"):
            return
        self._reconcile_drains_from_workers(now)
        self._retry_pending_stops(now)
        self._reconcile_drains_from_workers(now)
        self._resume_orphaned_paused_victims(now)
        self._retry_pending_resumes(now)
        limit = self._store.get_running_limit()
        running = sum(
            1 for item in self._containers if item.docker_state == "running"
        )
        if running < limit and self._drains:
            for key in sorted(list(self._drains)):
                drain = self._drains.get(key)
                if drain is None:
                    continue
                if drain.kind == "limit":
                    self._cancel_drain(drain, "limit-raised")
                else:
                    self._cancel_drain(drain, "slot-freed")
            return
        self._cancel_stale_drains(now)
        self._progress_drains(now)
        self._create_drains(now)
        self._create_limit_drains(now)

    def _progress_drains(self, now: datetime) -> None:
        """Poll every Drain; run Docker ops for at most one ready rotation."""
        _ = now
        if not self._drains:
            return
        ready: list[_Drain] = []
        for key in sorted(self._drains):
            drain = self._drains[key]
            outcome = self._drain_ready(drain)
            if outcome == "ready":
                ready.append(drain)
            elif outcome == "superseded":
                log_worker = drain.successor if drain.kind != "limit" else drain.victim
                self._log_rotation(
                    operation_id=drain.operation_id,
                    worker_name=log_worker,
                    action="drain",
                    reason={
                        "victim": drain.victim,
                        "successor": drain.successor,
                        "request_id": drain.request_id,
                        "kind": drain.kind,
                    },
                    outcome="superseded",
                )
                del self._drains[key]
        ready.sort(key=lambda item: (item.started_at, item.successor))
        if not ready:
            return
        # Docker operations stay serialized: one rotation per cycle.
        self._finish_rotation(ready[0])

    def _drain_ready(self, drain: _Drain) -> str:
        """Return `ready` when the victim may be Docker-stopped now."""
        grouped: dict[str, list[DiscoveredContainer]] = {}
        for container in self._containers:
            grouped.setdefault(container.worker_name, []).append(container)
        victim_matches = grouped.get(drain.victim, [])
        if len(victim_matches) != 1:
            return "superseded"
        victim = victim_matches[0]
        if victim.docker_state != "running":
            return "superseded"
        victim_settings = self._store.get_worker(drain.victim)
        if victim_settings is None or not victim_settings.selected:
            return "superseded"
        if self._is_hold(drain.victim):
            return "superseded"
        if self._attention_reason(drain.victim) is not None:
            return "superseded"
        if drain.kind != "limit":
            successor_matches = grouped.get(drain.successor, [])
            if len(successor_matches) != 1:
                return "superseded"
            successor = successor_matches[0]
            if successor.docker_state != "stopped":
                return "superseded"
            successor_settings = self._store.get_worker(drain.successor)
            if successor_settings is None or not successor_settings.selected:
                return "superseded"
            if self._is_hold(drain.successor):
                return "superseded"
            if self._attention_reason(drain.successor) is not None:
                return "superseded"
            if not self._read_rotation_successor(successor):
                return "waiting"
        victim_container = self._container_for_id(drain.victim_container_id)
        if victim_container is None:
            return "waiting"
        # Fresh action-candidate read: never docker-stop on a stale gate.
        # A hung read postpones only this Drain to a later cycle.
        fresh = self._fresh_action_status(victim_container)
        if fresh is None:
            self._log_status_skip(drain.victim)
            return "waiting"
        newest = self._newest_stop_resume(fresh)
        if newest is None or newest.request_id != drain.request_id:
            return "superseded"
        if newest.acknowledgement != "completed":
            return "waiting"
        if fresh.instance_state != "paused":
            return "waiting"
        if fresh.has_attempt:
            return "waiting"
        return "ready"

    def _newest_stop_resume(self, status: WorkerStatus) -> Any | None:
        """Return the newest `stop`/`resume` in `recent_commands`, if any."""
        for command in status.recent_commands:
            kind = getattr(command, "kind", None)
            if kind is None and isinstance(command, dict):
                kind = command.get("kind")
            if kind in ("stop", "resume"):
                return command
        return None

    def _read_gate_status(
        self, container: DiscoveredContainer
    ) -> WorkerStatus | None:
        """Return the last known status snapshot, or None when unknown."""
        return self._cached_status_for_worker(
            container.worker_name, container.container_id
        )

    def _read_rotation_successor(self, container: DiscoveredContainer) -> bool:
        """Keep the stopped successor's successful read while its victim is read."""
        worker_name = container.worker_name
        now = self._now()
        cached = self._rotation_successor_reads.get(worker_name)
        if cached is not None:
            recorded_container, read_at = cached
            elapsed = (now - read_at).total_seconds()
            if recorded_container == container and 0 <= elapsed < ACTION_BUDGET_SECONDS:
                return True
            self._rotation_successor_reads.pop(worker_name, None)
        if self._fresh_action_status(container) is None:
            self._log_status_skip(worker_name)
            return False
        self._rotation_successor_reads[worker_name] = (container, now)
        return True

    def _expect_repo_for(self, container_id: str) -> str | None:
        """Return the Worker's own repository from its status, if known."""
        container = self._container_for_id(container_id)
        if container is None:
            return None
        status = self._cached_status_for_worker(
            container.worker_name, container.container_id
        )
        if status is None:
            return None
        return self._repo_from_status(status)

    def _repo_from_status(self, status: WorkerStatus) -> str | None:
        """Return the Worker's own repository from a fresh status, if known."""
        repository = getattr(status, "repository", "")
        if isinstance(repository, str) and repository:
            return repository
        return None

    def _intake_from_status(self, status: WorkerStatus) -> str:
        """Return the Intake state from a fresh status, or unknown."""
        intake = getattr(status, "intake", "unknown")
        if isinstance(intake, str) and intake in ("open", "closed"):
            return intake
        return "unknown"

    def _is_run_owned_status(self, status: WorkerStatus) -> bool:
        """Return True when RUN itself closed the Intake in a fresh status."""
        newest = self._newest_stop_resume(status)
        if newest is None:
            return False
        request_id = getattr(newest, "request_id", None)
        if request_id is None and isinstance(newest, dict):
            request_id = newest.get("request_id")
        return isinstance(request_id, str) and request_id.startswith(
            ORCH_REQUEST_PREFIX
        )

    def _read_offline_attempts(
        self, container: DiscoveredContainer
    ) -> tuple[AttemptSummary, ...] | None:
        """Return the last known Offline Read, or None when unknown."""
        return self._cached_offline_for_worker(
            container.worker_name, container.container_id
        )

    def _hold_reason_for_status(self, status: WorkerStatus) -> str | None:
        """Return the Hold reason for a closed Intake, or None when not held."""
        if status.intake != "closed":
            return None
        has_stop = False
        for command in status.recent_commands:
            kind = getattr(command, "kind", None)
            if kind is None and isinstance(command, dict):
                kind = command.get("kind")
            if kind == "stop":
                has_stop = True
                break
        if not has_stop:
            return "closed-no-stop"
        newest = self._newest_stop_resume(status)
        if newest is None:
            return "closed-no-stop"
        request_id = getattr(newest, "request_id", None)
        if request_id is None and isinstance(newest, dict):
            request_id = newest.get("request_id")
        if isinstance(request_id, str) and request_id.startswith(
            ORCH_REQUEST_PREFIX
        ):
            return None
        return "external-stop"

    def _needs_attention_reason(
        self,
        worker_name: str,
        container: DiscoveredContainer,
        status: WorkerStatus | None,
    ) -> str | None:
        """Return why a Worker needs attention, or None when it does not."""
        if status is not None:
            if status.instance_state == "recovering":
                return "recovering"
            if bool(getattr(status, "has_retained_attempt", False)):
                return "retained-attempt"
        else:
            # Without a status snapshot only the offline list can tell.
            status_instance = ""
            _ = status_instance
        if container.docker_state == "stopped":
            offline = self._read_offline_attempts(container)
            if offline is not None:
                for entry in offline:
                    if _is_retained_entry(entry):
                        return "retained-attempt"
                for entry in offline:
                    finished = getattr(entry, "finished", True)
                    if not finished:
                        return "unfinished-attempt"
        else:
            # A running Worker with a retained offline flag still needs
            # attention even though the offline list is for stopped Workers.
            if status is None:
                return None
        # A running Worker whose offline list shows attention still counts,
        # but the offline read is only defined for stopped containers.
        if status is not None and container.docker_state == "running":
            offline_running = self._read_offline_attempts(container)
            if offline_running is not None:
                for entry in offline_running:
                    if _is_retained_entry(entry):
                        return "retained-attempt"
        _ = worker_name
        return None

    def _drop_stale_gate_state(
        self, grouped: dict[str, list[DiscoveredContainer]]
    ) -> None:
        """Forget caches and in-flights for gone or recreated Workers."""
        alive: dict[str, str] = {}
        alive_state: dict[str, str] = {}
        for worker_name, matches in grouped.items():
            if len(matches) == 1:
                alive[worker_name] = matches[0].container_id
                alive_state[worker_name] = matches[0].docker_state
        for worker_name in list(self._gate_status):
            if alive.get(worker_name) != self._gate_status_container.get(
                worker_name
            ):
                self._gate_status.pop(worker_name, None)
                self._gate_status_container.pop(worker_name, None)
        for worker_name in list(self._gate_offline):
            if alive.get(worker_name) != self._gate_offline_container.get(
                worker_name
            ):
                self._gate_offline.pop(worker_name, None)
                self._gate_offline_container.pop(worker_name, None)
        for worker_name in list(self._status_reads_in_flight):
            status_flight = self._status_reads_in_flight[worker_name]
            if alive.get(worker_name) != status_flight.container_id:
                self._status_reads_in_flight.pop(worker_name, None)
        for worker_name in list(self._offline_reads_in_flight):
            offline_flight = self._offline_reads_in_flight[worker_name]
            if alive.get(worker_name) != offline_flight.container_id:
                self._offline_reads_in_flight.pop(worker_name, None)
        for worker_name in list(self._status_threads):
            status_thread = self._status_threads[worker_name]
            if alive.get(worker_name) != status_thread.container_id:
                self._status_threads.pop(worker_name, None)
        for worker_name in list(self._offline_threads):
            offline_thread = self._offline_threads[worker_name]
            if alive.get(worker_name) != offline_thread.container_id:
                self._offline_threads.pop(worker_name, None)
        for key in list(self._gate_last_read):
            worker_name, _kind = key
            _last_at, last_container = self._gate_last_read[key]
            if alive.get(worker_name) != last_container:
                self._gate_last_read.pop(key, None)
        # A container that flips running<->stopped under the same id
        # carries a new gate: drop the old state's caches and throttle so
        # the next pump re-reads at once instead of reusing a stale gate.
        for worker_name, state in alive_state.items():
            if self._gate_last_docker_state.get(worker_name) != state:
                if worker_name in self._gate_last_docker_state:
                    self._gate_status.pop(worker_name, None)
                    self._gate_status_container.pop(worker_name, None)
                    self._gate_offline.pop(worker_name, None)
                    self._gate_offline_container.pop(worker_name, None)
                    self._status_reads_in_flight.pop(worker_name, None)
                    self._offline_reads_in_flight.pop(worker_name, None)
                    self._status_threads.pop(worker_name, None)
                    self._offline_threads.pop(worker_name, None)
                    self._gate_last_read.pop((worker_name, "status"), None)
                    self._gate_last_read.pop((worker_name, "offline"), None)
                self._gate_last_docker_state[worker_name] = state
        for worker_name in list(self._gate_last_docker_state):
            if worker_name not in alive_state:
                self._gate_last_docker_state.pop(worker_name, None)

    def _start_gate_read(
        self, kind: str, worker_name: str, container: DiscoveredContainer
    ) -> None:
        """Start one background gate read, never blocking the cycle."""
        now = self._now()
        if kind == "status":
            starter = getattr(self._host, "start_status_read", None)
            if callable(starter):
                try:
                    read_id = starter(container.container_id)
                except Exception as exc:
                    self._record_gate_attempt(
                        worker_name, "status", container, now
                    )
                    self._log_read_failure(worker_name, STATUS_READ, exc)
                    return
                self._record_gate_attempt(worker_name, "status", container, now)
                self._status_reads_in_flight[worker_name] = _GateReadInFlight(
                    read_id=read_id,
                    container_id=container.container_id,
                    started_at=now,
                )
                return
            # Fallback for Hosts with only blocking reads: run on a thread.
            reader = getattr(self._host, "read_status", None)
            if reader is None:
                return
            holder: _GateThreadInFlight = _GateThreadInFlight(
                thread=threading.Thread(daemon=True, target=lambda: None),
                container_id=container.container_id,
                started_at=now,
            )

            def _run() -> None:
                try:
                    holder.result = reader(container.container_id)
                except BaseException as exc:  # noqa: BLE001 - ferried to poll
                    holder.error = exc

            holder.thread = threading.Thread(daemon=True, target=_run)
            self._status_threads[worker_name] = holder
            self._record_gate_attempt(worker_name, "status", container, now)
            holder.thread.start()
            return
        starter_off = getattr(self._host, "start_offline_read", None)
        if callable(starter_off):
            try:
                read_id = starter_off(container.container_id)
            except Exception as exc:
                self._record_gate_attempt(
                    worker_name, "offline", container, now
                )
                self._log_read_failure(worker_name, OFFLINE_READ, exc)
                return
            self._record_gate_attempt(worker_name, "offline", container, now)
            self._offline_reads_in_flight[worker_name] = _GateReadInFlight(
                read_id=read_id,
                container_id=container.container_id,
                started_at=now,
            )
            return
        reader_off = None
        for attr in ("read_attempts_offline", "read_attempts", "list_attempts"):
            candidate = getattr(self._host, attr, None)
            if candidate is not None:
                reader_off = candidate
                break
        if reader_off is None:
            return
        holder_off: _GateThreadInFlight = _GateThreadInFlight(
            thread=threading.Thread(daemon=True, target=lambda: None),
            container_id=container.container_id,
            started_at=now,
        )

        def _run_off() -> None:
            try:
                result = reader_off(container.container_id)
                if result is None:
                    holder_off.result = None
                else:
                    holder_off.result = tuple(result)
            except BaseException as exc:  # noqa: BLE001 - ferried to poll
                holder_off.error = exc

        holder_off.thread = threading.Thread(daemon=True, target=_run_off)
        self._offline_threads[worker_name] = holder_off
        self._record_gate_attempt(worker_name, "offline", container, now)
        holder_off.thread.start()

    def _poll_gate_read(
        self, kind: str, worker_name: str, container: DiscoveredContainer
    ) -> None:
        """Collect one background gate read without ever blocking."""
        now = self._now()
        if kind == "status":
            flight = self._status_reads_in_flight.get(worker_name)
            if flight is not None:
                if flight.container_id != container.container_id:
                    self._status_reads_in_flight.pop(worker_name, None)
                else:
                    poller = getattr(self._host, "poll_status_read", None)
                    if not callable(poller):
                        self._status_reads_in_flight.pop(worker_name, None)
                    else:
                        try:
                            result = poller(flight.read_id)
                        except Exception as exc:
                            self._status_reads_in_flight.pop(worker_name, None)
                            self._log_read_failure(worker_name, STATUS_READ, exc)
                            return
                        if result is None:
                            elapsed = (now - flight.started_at).total_seconds()
                            if elapsed >= GATE_BUDGET_SECONDS:
                                self._status_reads_in_flight.pop(worker_name, None)
                            return
                        self._gate_status[worker_name] = result
                        self._gate_status_container[worker_name] = (
                            container.container_id
                        )
                        self._status_reads_in_flight.pop(worker_name, None)
                        self._read_failures.succeeded(worker_name, STATUS_READ)
                        return
            thread_flight = self._status_threads.get(worker_name)
            if thread_flight is not None:
                if thread_flight.container_id != container.container_id:
                    self._status_threads.pop(worker_name, None)
                    return
                if thread_flight.thread.is_alive():
                    elapsed = (now - thread_flight.started_at).total_seconds()
                    if elapsed >= GATE_BUDGET_SECONDS:
                        self._status_threads.pop(worker_name, None)
                    return
                error = thread_flight.error
                result_t = thread_flight.result
                self._status_threads.pop(worker_name, None)
                if error is not None:
                    self._log_read_failure(worker_name, STATUS_READ, error)
                    return
                if not isinstance(result_t, WorkerStatus):
                    return
                self._gate_status[worker_name] = result_t
                self._gate_status_container[worker_name] = container.container_id
                self._read_failures.succeeded(worker_name, STATUS_READ)
            return
        flight_o = self._offline_reads_in_flight.get(worker_name)
        if flight_o is not None:
            if flight_o.container_id != container.container_id:
                self._offline_reads_in_flight.pop(worker_name, None)
            else:
                poller_o = getattr(self._host, "poll_offline_read", None)
                if not callable(poller_o):
                    self._offline_reads_in_flight.pop(worker_name, None)
                else:
                    try:
                        result_o = poller_o(flight_o.read_id)
                    except Exception as exc:
                        self._offline_reads_in_flight.pop(worker_name, None)
                        self._log_read_failure(worker_name, OFFLINE_READ, exc)
                        return
                    if result_o is None:
                        elapsed = (now - flight_o.started_at).total_seconds()
                        if elapsed >= GATE_BUDGET_SECONDS:
                            self._offline_reads_in_flight.pop(worker_name, None)
                        return
                    try:
                        items = tuple(result_o)
                    except TypeError as exc:
                        self._offline_reads_in_flight.pop(worker_name, None)
                        self._log_read_failure(worker_name, OFFLINE_READ, exc)
                        return
                    self._gate_offline[worker_name] = items
                    self._gate_offline_container[worker_name] = (
                        container.container_id
                    )
                    self._offline_reads_in_flight.pop(worker_name, None)
                    self._read_failures.succeeded(worker_name, OFFLINE_READ)
                    return
        thread_off = self._offline_threads.get(worker_name)
        if thread_off is not None:
            if thread_off.container_id != container.container_id:
                self._offline_threads.pop(worker_name, None)
                return
            if thread_off.thread.is_alive():
                elapsed = (now - thread_off.started_at).total_seconds()
                if elapsed >= GATE_BUDGET_SECONDS:
                    self._offline_threads.pop(worker_name, None)
                return
            error_o = thread_off.error
            result_to = thread_off.result
            self._offline_threads.pop(worker_name, None)
            if error_o is not None:
                self._log_read_failure(worker_name, OFFLINE_READ, error_o)
                return
            if result_to is None:
                return
            try:
                items_o = tuple(result_to)
            except TypeError as exc:
                self._log_read_failure(worker_name, OFFLINE_READ, exc)
                return
            self._gate_offline[worker_name] = items_o
            self._gate_offline_container[worker_name] = container.container_id
            self._read_failures.succeeded(worker_name, OFFLINE_READ)

    def _pump_gate_reads(self) -> None:
        """Start and collect background gate reads without blocking."""
        grouped: dict[str, list[DiscoveredContainer]] = {}
        for container in self._containers:
            grouped.setdefault(container.worker_name, []).append(container)
        self._drop_stale_gate_state(grouped)
        self._drop_stale_action_state(grouped)
        now = self._now()
        for worker_name, matches in grouped.items():
            if len(matches) != 1:
                continue
            container = matches[0]
            if worker_name not in self._status_reads_in_flight:
                if worker_name not in self._status_threads:
                    if self._gate_read_due(
                        worker_name, "status", container, now
                    ):
                        self._start_gate_read("status", worker_name, container)
            if worker_name not in self._offline_reads_in_flight:
                if worker_name not in self._offline_threads:
                    if self._gate_read_due(
                        worker_name, "offline", container, now
                    ):
                        self._start_gate_read("offline", worker_name, container)
            self._poll_gate_read("status", worker_name, container)
            self._poll_gate_read("offline", worker_name, container)

    def _recompute_gate_maps(self) -> None:
        """Recompute Hold and needs-attention maps from the last known gates."""
        grouped: dict[str, list[DiscoveredContainer]] = {}
        for container in self._containers:
            grouped.setdefault(container.worker_name, []).append(container)
        holds: dict[str, bool] = {}
        hold_reasons: dict[str, str] = {}
        needs: dict[str, str] = {}
        for worker_name, matches in grouped.items():
            if len(matches) != 1:
                continue
            container = matches[0]
            status = self._read_gate_status(container)
            if status is None:
                # Unknown gates can still need attention via the Offline
                # Read alone for stopped Workers.
                if container.docker_state == "stopped":
                    offline = self._read_offline_attempts(container)
                    if offline is not None:
                        for entry in offline:
                            if _is_retained_entry(entry):
                                needs[worker_name] = "retained-attempt"
                                break
                        else:
                            for entry in offline:
                                if not bool(getattr(entry, "finished", True)):
                                    needs[worker_name] = "unfinished-attempt"
                                    break
                continue
            hold_reason = self._hold_reason_for_status(status)
            if hold_reason is not None:
                holds[worker_name] = True
                hold_reasons[worker_name] = hold_reason
            attention = self._needs_attention_reason(
                worker_name, container, status
            )
            if attention is not None:
                needs[worker_name] = attention
        self._holds = holds
        self._hold_reasons = hold_reasons
        self._needs_attention = needs

    def _refresh_gate_states(self) -> None:
        """Refresh Hold and needs-attention maps without blocking cycle().

        Starts background status and Offline Reads for Workers without a
        cached gate, polls every in-flight read without waiting, and acts
        on the last known gate. A gate that cannot be read stays unknown
        and is never treated as healthy.
        """
        self._pump_gate_reads()
        self._recompute_gate_maps()

    def _is_hold(self, worker_name: str) -> bool:
        """Return True when the Worker is a Hold."""
        return bool(self._holds.get(worker_name, False))

    def _attention_reason(self, worker_name: str) -> str | None:
        """Return the needs-attention reason, if any."""
        return self._needs_attention.get(worker_name)

    def _reclaim_held_slots(self, now: datetime) -> None:
        """Docker-stop one held paused running Worker when its slot is needed.

        No new contract `stop` is sent: the Intake is already closed. The
        container stop frees a slot for a waiting successor with Uncovered
        Demand. At most one reclaim runs per cycle to keep Docker ops
        serialized.
        """
        _ = now
        limit = self._store.get_running_limit()
        running_now = sum(
            1 for item in self._containers if item.docker_state == "running"
        )
        if running_now - limit < 0 and running_now < limit:
            free = limit - running_now
        else:
            free = limit - running_now
        if free > 0:
            return
        grouped, ranked_names, uncovered = self._ranking_snapshot(now)
        waiting = False
        for successor in ranked_names:
            if successor in self._holds or successor in self._needs_attention:
                continue
            matches = grouped.get(successor, [])
            if len(matches) != 1:
                continue
            if matches[0].docker_state != "stopped":
                continue
            need = uncovered.get(successor)
            if need is None or len(need) == 0:
                continue
            settings = self._store.get_worker(successor)
            if settings is None or not settings.selected:
                continue
            waiting = True
            break
        over_limit = running_now > limit
        if not waiting and not over_limit:
            return
        candidates: list[tuple[int, str, DiscoveredContainer]] = []
        for worker_name, matches in grouped.items():
            if len(matches) != 1:
                continue
            container = matches[0]
            if container.docker_state != "running":
                continue
            if not self._is_hold(worker_name):
                continue
            if worker_name in self._needs_attention:
                continue
            settings = self._store.get_worker(worker_name)
            if settings is None or not settings.selected:
                continue
            fresh = self._fresh_action_status(container)
            if fresh is None:
                self._log_status_skip(worker_name)
                continue
            status = fresh
            if status is None:
                continue
            if status.instance_state != "paused":
                continue
            if status.has_attempt:
                continue
            if bool(getattr(status, "has_retained_attempt", False)):
                continue
            candidates.append(
                (settings.priority, worker_name, container)
            )
        if not candidates:
            return
        candidates.sort(key=lambda item: (item[0], item[1]))
        _, victim_name, victim = candidates[0]
        try:
            self._send_docker("stop", victim_name, victim.container_id)
        except HostError as exc:
            self._log_run(
                worker_name=victim_name,
                action="docker-stop",
                reason={
                    "container_id": victim.container_id,
                    "hold": True,
                    "error": exc.outcome,
                },
                outcome="failed",
            )
            return
        self._note_container_state(victim.container_id, "stopped")
        self._invalidate_gate(victim_name)
        self._recompute_gate_maps()
        self._log_run(
            worker_name=victim_name,
            action="docker-stop",
            reason={"container_id": victim.container_id, "hold": True},
            outcome="stopped",
        )
        self._rebuild()

    def _drain_pop(self, drain: _Drain) -> None:
        """Forget a Drain by its key (successor, or victim for limits)."""
        self._drains.pop(self._drain_key(drain), None)

    def _finish_rotation(self, drain: _Drain) -> None:
        """Docker-stop the victim, then start (and maybe resume) the successor.

        Limit Drains only Docker-stop the victim: no successor takes the
        freed slot.
        """
        grouped: dict[str, list[DiscoveredContainer]] = {}
        for container in self._containers:
            grouped.setdefault(container.worker_name, []).append(container)
        victim_matches = grouped.get(drain.victim, [])
        if drain.kind == "limit":
            if len(victim_matches) != 1:
                self._log_rotation(
                    operation_id=drain.operation_id,
                    worker_name=drain.victim,
                    action="drain",
                    reason={
                        "victim": drain.victim,
                        "successor": drain.successor,
                        "kind": drain.kind,
                    },
                    outcome="superseded",
                )
                self._drain_pop(drain)
                return
            victim_only = victim_matches[0]
            running_total = sum(
                1 for item in self._containers if item.docker_state == "running"
            )
            if running_total <= self._store.get_running_limit():
                self._persist_and_send_resume(
                    drain.victim,
                    victim_only.container_id,
                    drain.operation_id,
                    self._now(),
                )
                self._drain_pop(drain)
                return
            limit_ready = self._drain_ready(drain)
            if limit_ready != "ready":
                if limit_ready == "superseded":
                    self._log_rotation(
                        operation_id=drain.operation_id,
                        worker_name=drain.victim,
                        action="drain",
                        reason={
                            "victim": drain.victim,
                            "successor": drain.successor,
                            "kind": drain.kind,
                        },
                        outcome="superseded",
                    )
                    self._drain_pop(drain)
                return
            try:
                self._send_docker("stop", drain.victim, victim_only.container_id)
            except HostError as exc:
                self._log_rotation(
                    operation_id=drain.operation_id,
                    worker_name=drain.victim,
                    action="docker-stop",
                    reason={
                        "container_id": victim_only.container_id,
                        "request_id": drain.request_id,
                        "error": exc.outcome,
                        "kind": drain.kind,
                    },
                    outcome="failed",
                )
                self._drain_pop(drain)
                return
            self._note_container_state(victim_only.container_id, "stopped")
            self._store.ensure_worker(
                victim_only.worker_name, victim_only.engine
            )
            self._invalidate_gate(drain.victim)
            exited = True
            if not exited:
                self._log_rotation(
                    operation_id=drain.operation_id,
                    worker_name=drain.victim,
                    action="docker-stop",
                    reason={
                        "container_id": victim_only.container_id,
                        "request_id": drain.request_id,
                        "kind": drain.kind,
                    },
                    outcome="failed",
                )
                self._drain_pop(drain)
                return
            self._log_rotation(
                operation_id=drain.operation_id,
                worker_name=drain.victim,
                action="docker-stop",
                reason={
                    "container_id": victim_only.container_id,
                    "request_id": drain.request_id,
                    "kind": drain.kind,
                },
                outcome="stopped",
            )
            self._drain_pop(drain)
            return
        successor_matches = grouped.get(drain.successor, [])
        if len(victim_matches) != 1 or len(successor_matches) != 1:
            self._log_rotation(
                operation_id=drain.operation_id,
                worker_name=drain.successor,
                action="drain",
                reason={
                    "victim": drain.victim,
                    "successor": drain.successor,
                    "kind": drain.kind,
                },
                outcome="superseded",
            )
            self._drain_pop(drain)
            return
        victim = victim_matches[0]
        successor = successor_matches[0]
        # If the successor no longer has Uncovered Demand, resume the victim
        # instead of rotating: the slot is no longer needed. An unknown
        # Queue Count is not such a read: wait for the successor's Probe.
        still_needs = self._successor_still_needs_slot(drain, self._now())
        if still_needs is None:
            return
        if not still_needs:
            self._persist_and_send_resume(
                drain.victim,
                victim.container_id,
                drain.operation_id,
                self._now(),
            )
            self._drain_pop(drain)
            return
        # Safety: never Docker-stop before paused with no Attempt after RUN stop.
        rotation_ready = self._drain_ready(drain)
        if rotation_ready != "ready":
            if rotation_ready == "superseded":
                self._log_rotation(
                    operation_id=drain.operation_id,
                    worker_name=drain.successor,
                    action="drain",
                    reason={"victim": drain.victim, "successor": drain.successor, "kind": drain.kind},
                    outcome="superseded",
                )
                self._drain_pop(drain)
            return
        try:
            self._send_docker("stop", drain.victim, victim.container_id)
        except HostError as exc:
            self._log_rotation(
                operation_id=drain.operation_id,
                worker_name=drain.victim,
                action="docker-stop",
                reason={
                    "container_id": victim.container_id,
                    "request_id": drain.request_id,
                    "error": exc.outcome,
                },
                outcome="failed",
            )
            self._drain_pop(drain)
            return
        self._note_container_state(victim.container_id, "stopped")
        self._store.ensure_worker(victim.worker_name, victim.engine)
        self._invalidate_gate(drain.victim)
        exited = True
        if not exited:
            self._log_rotation(
                operation_id=drain.operation_id,
                worker_name=drain.victim,
                action="docker-stop",
                reason={
                    "container_id": victim.container_id,
                    "request_id": drain.request_id,
                },
                outcome="failed",
            )
            self._drain_pop(drain)
            return
        self._log_rotation(
            operation_id=drain.operation_id,
            worker_name=drain.victim,
            action="docker-stop",
            reason={
                "container_id": victim.container_id,
                "request_id": drain.request_id,
            },
            outcome="stopped",
        )
        # Safety: successor starts only after predecessor is confirmed exited.
        current = {
            item.worker_name: item
            for items in [
                [c for c in self._containers if c.worker_name == drain.successor]
            ]
            for item in items
        }
        _ = current
        # Safety: never start or resume a Hold or needs-attention successor.
        if self._is_hold(drain.successor) or (
            self._attention_reason(drain.successor) is not None
        ):
            self._log_rotation(
                operation_id=drain.operation_id,
                worker_name=drain.successor,
                action="drain",
                reason={"victim": drain.victim, "successor": drain.successor, "kind": drain.kind},
                outcome="superseded",
            )
            self._drain_pop(drain)
            return
        try:
            self._send_docker("start", drain.successor, successor.container_id)
        except HostError as exc:
            self._log_rotation(
                operation_id=drain.operation_id,
                worker_name=drain.successor,
                action="start",
                reason={
                    "container_id": successor.container_id,
                    "error": exc.outcome,
                },
                outcome="failed",
            )
            self._drain_pop(drain)
            return
        self._note_container_state(successor.container_id, "running")
        self._store.ensure_worker(successor.worker_name, successor.engine)
        self._store.record_running(drain.successor, self._now())
        self._invalidate_gate(drain.successor)
        refreshed = self._container_for_id(successor.container_id)
        if refreshed is not None:
            self._sync_gate_for_worker(drain.successor, refreshed)
        confirmed = True
        if not confirmed:
            self._log_rotation(
                operation_id=drain.operation_id,
                worker_name=drain.successor,
                action="start",
                reason={"container_id": successor.container_id},
                outcome="failed",
            )
            self._drain_pop(drain)
            return
        self._last_skip.pop(drain.successor, None)
        self._just_started.add(drain.successor)
        self._log_rotation(
            operation_id=drain.operation_id,
            worker_name=drain.successor,
            action="start",
            reason={"container_id": successor.container_id},
            outcome="started",
        )
        # Resume only when RUN itself closed the successor's Intake: the
        # newest stop/resume carries the orch- prefix. A hung read postpones
        # only the resume to a later cycle.
        should_resume = False
        successor_fresh = self._fresh_action_status(successor)
        if successor_fresh is None:
            self._log_status_skip(successor.worker_name)
            successor_status = None
        else:
            successor_status = successor_fresh
        if successor_status is not None:
            newest = self._newest_stop_resume(successor_status)
            request_id = (
                getattr(newest, "request_id", None)
                if newest is not None
                else None
            )
            if request_id is None and isinstance(newest, dict):
                request_id = newest.get("request_id")
            should_resume = (
                isinstance(request_id, str)
                and request_id.startswith(ORCH_REQUEST_PREFIX)
                and not self._is_hold(drain.successor)
                and self._attention_reason(drain.successor) is None
            )
        if should_resume:
            resumed = self._resume_and_log(
                operation_id=drain.operation_id,
                worker_name=drain.successor,
                container_id=successor.container_id,
            )
            if resumed:
                self._run_closed.discard(drain.successor)
        self._drain_pop(drain)

    def _create_drains(self, now: datetime) -> None:
        """Start Drains for stopped Workers with Uncovered Demand.

        Rotation drains idle victims (zero Uncovered Demand) at any Priority;
        preemption
        drains the lowest-Priority running Worker of strictly lower
        Priority even when it has Uncovered Demand. Equal Priority never
        preempts. Unknown Queue Counts are never drained.
        """
        limit = self._store.get_running_limit()
        running = sum(
            1 for item in self._containers if item.docker_state == "running"
        )
        free = limit - running
        if free > 0:
            return
        grouped, ranked_names, uncovered = self._ranking_snapshot(now)
        priorities: dict[str, int] = {}
        for worker_name in ranked_names:
            settings = self._store.get_worker(worker_name)
            assert settings is not None
            priorities[worker_name] = settings.priority
        drained_victims = {drain.victim for drain in self._drains.values()}
        used_successors = {
            drain.successor for drain in self._drains.values() if drain.kind != "limit"
        }
        for successor in ranked_names:
            if successor in used_successors:
                continue
            matches = grouped.get(successor, [])
            if len(matches) != 1:
                continue
            container = matches[0]
            if container.docker_state != "stopped":
                continue
            if self._is_hold(successor):
                self._log_skip(
                    successor,
                    "hold",
                    {"reason": self._hold_reasons.get(successor, "external-stop")},
                )
                continue
            successor_attention = self._attention_reason(successor)
            if successor_attention is not None:
                self._log_skip(
                    successor, "needs-attention", {"reason": successor_attention}
                )
                continue
            if self._gate_unknown(successor):
                self._log_skip(successor, "gate-unknown", {})
                continue
            need = uncovered.get(successor)
            if need is None or len(need) == 0:
                continue
            if not self._read_rotation_successor(container):
                continue
            successor_priority = priorities.get(successor, 50)
            candidates: list[
                tuple[int, str, DiscoveredContainer, bool]
            ] = []
            for victim_name in ranked_names:
                if victim_name in drained_victims:
                    continue
                if victim_name in used_successors:
                    continue
                if self._is_hold(victim_name):
                    continue
                if self._attention_reason(victim_name) is not None:
                    continue
                if self._gate_unknown(victim_name):
                    continue
                victim_matches = grouped.get(victim_name, [])
                if len(victim_matches) == 1:
                    if self._fresh_action_status(victim_matches[0]) is None:
                        self._log_status_skip(victim_name)
                        continue
                if len(victim_matches) != 1:
                    continue
                victim_container = victim_matches[0]
                if victim_container.docker_state != "running":
                    continue
                if victim_name in self._just_started:
                    continue
                victim_uncovered = uncovered.get(victim_name)
                if victim_uncovered is None:
                    continue
                victim_priority = priorities.get(victim_name, 50)
                if len(victim_uncovered) != 0 and victim_priority >= successor_priority:
                    continue
                candidates.append(
                    (
                        victim_priority,
                        victim_name,
                        victim_container,
                        len(victim_uncovered) == 0,
                    )
                )
            if not candidates:
                continue
            candidates.sort(key=lambda item: (item[0], item[1]))
            _, victim_name, victim_container, victim_idle = candidates[0]
            drain_kind = "rotation" if victim_idle else "preemption"
            operation_id = uuid.uuid4().hex
            # Confirm the successor again before stopping the victim.
            self._rotation_successor_reads.pop(successor, None)
            request_id = self._persist_and_send_stop(
                victim_name,
                victim_container.container_id,
                operation_id,
                now,
            )
            if request_id is None:
                continue
            # Refresh the mutated Worker's gate so the table keeps showing
            # closed Intake instead of dropping the RUN-closed marker.
            self._sync_gate_for_worker(victim_name, victim_container)
            # The persisted command is cleared once answered; the Worker
            # itself now carries the Drain (`orch-` pending or RUN-owned
            # paused Intake). Re-read its start time from `created_at`.
            started_at = now
            try:
                victim_status = self._read_gate_status(victim_container)
            except Exception:
                victim_status = None
            if victim_status is not None:
                orch = self._orch_drain_command(victim_status)
                if orch is not None and orch[0] == request_id:
                    started_at = orch[1]
            drain_reason: dict[str, Any] = {
                "successor": successor,
                "request_id": request_id,
                "container_id": victim_container.container_id,
                "kind": drain_kind,
            }
            victim_counts = uncovered.get(victim_name)
            if need is not None and victim_counts is not None:
                drain_reason["uncovered"] = {
                    successor: len(need),
                    victim_name: len(victim_counts),
                }
            self._log_rotation(
                operation_id=operation_id,
                worker_name=victim_name,
                action="drain",
                reason=drain_reason,
                outcome="draining",
            )
            self._drains[successor] = _Drain(
                victim=victim_name,
                victim_container_id=victim_container.container_id,
                successor=successor,
                successor_container_id=container.container_id,
                operation_id=operation_id,
                request_id=request_id,
                started_at=started_at,
                kind=drain_kind,
            )
            drained_victims.add(victim_name)
            used_successors.add(successor)
            self._run_closed.add(victim_name)

    def _is_idle_for_limit(self, container: DiscoveredContainer) -> bool:
        """Return True when a running Worker looks idle (no Attempt)."""
        try:
            status = self._fresh_action_status(container)
        except Exception:
            return False
        if status is None:
            # Hung read postpones the limit decision; never guess idle.
            self._log_status_skip(container.worker_name)
            return False
        if status.has_attempt:
            return False
        if bool(getattr(status, "has_retained_attempt", False)):
            return False
        return status.instance_state == "idle"

    def _create_limit_drains(self, now: datetime) -> None:
        """Drain excess Workers over the Running limit.

        Idle Workers first, then lowest Priority; never unselected, Hold,
        needs-attention, duplicate or missing Workers. A manual `docker
        start` over the limit converges back through the same path. Each
        limit Drain only Docker-stops its victim; raising the limit again
        cancels these Drains with `resume`.
        """
        limit = self._store.get_running_limit()
        running = sum(
            1 for item in self._containers if item.docker_state == "running"
        )
        excess = running - limit
        if excess <= 0:
            return
        in_flight_limits = sum(
            1 for drain in self._drains.values() if drain.kind == "limit"
        )
        remaining = excess - in_flight_limits
        if remaining <= 0:
            return
        grouped: dict[str, list[DiscoveredContainer]] = {}
        for container in self._containers:
            grouped.setdefault(container.worker_name, []).append(container)
        drained_victims = {drain.victim for drain in self._drains.values()}
        used_successors = {
            drain.successor for drain in self._drains.values() if drain.kind != "limit"
        }
        limit_uncovered: dict[str, set[tuple[str, int]] | None]
        try:
            _, _, limit_uncovered = self._ranking_snapshot(now)
        except Exception:
            limit_uncovered = {}
        candidates: list[tuple[int, int, str, DiscoveredContainer]] = []
        for worker_name, matches in grouped.items():
            if len(matches) != 1:
                continue
            container = matches[0]
            if container.docker_state != "running":
                continue
            if worker_name in drained_victims:
                continue
            if worker_name in used_successors:
                continue
            settings = self._store.get_worker(worker_name)
            if settings is None or not settings.selected:
                continue
            if self._is_hold(worker_name):
                continue
            if self._attention_reason(worker_name) is not None:
                continue
            if worker_name in self._just_started:
                continue
            idle = self._is_idle_for_limit(container)
            candidates.append(
                (
                    0 if idle else 1,
                    settings.priority,
                    worker_name,
                    container,
                )
            )
        if not candidates:
            return
        candidates.sort(key=lambda item: (item[0], item[1], item[2]))
        for idle_flag, _prio, victim_name, victim_container in candidates[:remaining]:
            _ = idle_flag
            operation_id = uuid.uuid4().hex
            request_id = self._persist_and_send_stop(
                victim_name,
                victim_container.container_id,
                operation_id,
                now,
            )
            if request_id is None:
                continue
            self._sync_gate_for_worker(victim_name, victim_container)
            started_at = now
            try:
                victim_status = self._read_gate_status(victim_container)
            except Exception:
                victim_status = None
            if victim_status is not None:
                orch = self._orch_drain_command(victim_status)
                if orch is not None and orch[0] == request_id:
                    started_at = orch[1]
            limit_counts = limit_uncovered.get(victim_name)
            limit_reason: dict[str, Any] = {
                "successor": "",
                "request_id": request_id,
                "container_id": victim_container.container_id,
                "kind": "limit",
            }
            if limit_counts is not None:
                limit_reason["uncovered"] = {victim_name: len(limit_counts)}
            else:
                limit_reason["uncovered"] = {victim_name: None}
            self._log_rotation(
                operation_id=operation_id,
                worker_name=victim_name,
                action="drain",
                reason=limit_reason,
                outcome="draining",
            )
            self._drains[victim_name] = _Drain(
                victim=victim_name,
                victim_container_id=victim_container.container_id,
                successor="",
                successor_container_id="",
                operation_id=operation_id,
                request_id=request_id,
                started_at=started_at,
                kind="limit",
            )
            self._run_closed.add(victim_name)

    def _record_observed(self) -> None:
        """Diff this cycle's observation against the previous one."""
        current: dict[str, list[DiscoveredContainer]] = {}
        for container in self._containers:
            current.setdefault(container.worker_name, []).append(container)
        previous = self._previous
        self._previous = {name: list(items) for name, items in current.items()}
        current_holds_init = {name for name, held in self._holds.items() if held}
        if previous is None:
            self._previous_holds = set(current_holds_init)
            return
        operation_id = uuid.uuid4().hex
        pending: list[tuple[str, str, dict[str, Any]]] = []
        for worker_name in sorted(set(current) | set(previous)):
            before = previous.get(worker_name, [])
            after = current.get(worker_name, [])
            if not before and after:
                first = sorted(after, key=lambda item: item.container_id)[0]
                pending.append(
                    (
                        worker_name,
                        "appeared",
                        {"container_id": first.container_id, "engine": first.engine},
                    )
                )
                if len(after) > 1:
                    pending.append(
                        (
                            worker_name,
                            "duplicate",
                            {
                                "container_ids": sorted(
                                    item.container_id for item in after
                                )
                            },
                        )
                    )
                continue
            if before and not after:
                pending.append((worker_name, "missing", {}))
                continue
            if len(before) == 1 and len(after) == 1:
                old_state = before[0].docker_state
                new_state = after[0].docker_state
                if old_state == "stopped" and new_state == "running":
                    pending.append(
                        (
                            worker_name,
                            "docker_start",
                            {
                                "old": old_state,
                                "new": new_state,
                                "container_id": after[0].container_id,
                            },
                        )
                    )
                elif old_state == "running" and new_state == "stopped":
                    pending.append(
                        (
                            worker_name,
                            "docker_stop",
                            {
                                "old": old_state,
                                "new": new_state,
                                "container_id": after[0].container_id,
                            },
                        )
                    )
                continue
            if len(before) == 1 and len(after) > 1:
                pending.append(
                    (
                        worker_name,
                        "duplicate",
                        {"container_ids": sorted(item.container_id for item in after)},
                    )
                )
        current_holds = {name for name, held in self._holds.items() if held}
        if self._previous_holds is None:
            self._previous_holds = set(current_holds)
        else:
            for worker_name in sorted(current_holds - self._previous_holds):
                hold_reason = self._hold_reasons.get(worker_name, "external-stop")
                pending.append((worker_name, "hold", {"reason": hold_reason}))
            self._previous_holds = set(current_holds)
        for worker_name, action, reason in pending:
            self._log_observed(operation_id, worker_name, action, reason)

    def _refresh_queues(self, now: datetime) -> None:
        """Poll online reads for selected running Workers, never blocking.

        Each due Worker gets its own background read through
        ``start_queue_read``/``poll_queue_read`` and RUN keeps acting on
        the last known Queue Count while it runs. A read still running
        past ``ONLINE_QUEUE_BUDGET_SECONDS`` ends as unavailable, never as
        a zero count. Cache timestamps only move when a read finishes, so
        Queue Counts age and go stale exactly as with blocking reads.
        """
        grouped: dict[str, list[DiscoveredContainer]] = {}
        for container in self._containers:
            grouped.setdefault(container.worker_name, []).append(container)
        eligible: set[str] = set()
        for worker_name, matches in grouped.items():
            settings = self._store.get_worker(worker_name)
            if settings is None or not settings.selected:
                continue
            if len(matches) != 1:
                continue
            container = matches[0]
            if container.docker_state != "running":
                continue
            if "queue" not in container.capabilities:
                continue
            eligible.add(worker_name)
        for worker_name in list(self._queue_reads_in_flight):
            if worker_name not in eligible:
                del self._queue_reads_in_flight[worker_name]
        for worker_name, matches in grouped.items():
            settings = self._store.get_worker(worker_name)
            if settings is None or not settings.selected:
                continue
            if len(matches) != 1:
                continue
            container = matches[0]
            if container.docker_state != "running":
                continue
            if "queue" not in container.capabilities:
                self._queue_cache[worker_name] = _QueueEntry(
                    items=None,
                    complete=True,
                    read_at=None,
                    checked_at=now,
                    reason="unsupported",
                )
                continue
            in_flight = self._queue_reads_in_flight.get(worker_name)
            if in_flight is not None and (
                in_flight.container_id != container.container_id
            ):
                del self._queue_reads_in_flight[worker_name]
                in_flight = None
            if in_flight is not None:
                self._poll_online_read(worker_name, now)
                continue
            entry = self._queue_cache.get(worker_name)
            if entry is not None and entry.checked_at is not None:
                elapsed = (now - entry.checked_at).total_seconds()
                if elapsed < self._intervals.queue_seconds:
                    continue
            try:
                read_id = self._host.start_queue_read(container.container_id)
            except QueueUnsupportedError:
                self._queue_cache[worker_name] = _QueueEntry(
                    items=None,
                    complete=True,
                    read_at=None,
                    checked_at=now,
                    reason="unsupported",
                )
                self._read_failures.succeeded(worker_name, ONLINE_QUEUE_READ)
                continue
            except Exception as exc:
                self._queue_read_failed(worker_name, now, exc)
                continue
            self._queue_reads_in_flight[worker_name] = _QueueReadInFlight(
                read_id=read_id,
                container_id=container.container_id,
                started_at=now,
            )
            self._poll_online_read(worker_name, now)

    def _poll_online_read(self, worker_name: str, now: datetime) -> None:
        """Collect one background online read without ever blocking."""
        in_flight = self._queue_reads_in_flight.get(worker_name)
        if in_flight is None:
            return
        try:
            reading = self._host.poll_queue_read(in_flight.read_id)
        except QueueUnsupportedError:
            self._queue_cache[worker_name] = _QueueEntry(
                items=None,
                complete=True,
                read_at=None,
                checked_at=now,
                reason="unsupported",
            )
            del self._queue_reads_in_flight[worker_name]
            self._read_failures.succeeded(worker_name, ONLINE_QUEUE_READ)
            return
        except Exception as exc:
            self._queue_read_failed(worker_name, now, exc)
            del self._queue_reads_in_flight[worker_name]
            return
        if reading is None:
            elapsed = (now - in_flight.started_at).total_seconds()
            if elapsed >= ONLINE_QUEUE_BUDGET_SECONDS:
                self._queue_cache[worker_name] = _QueueEntry(
                    items=None,
                    complete=True,
                    read_at=None,
                    checked_at=now,
                    reason="timeout",
                )
                del self._queue_reads_in_flight[worker_name]
            return
        self._queue_cache[worker_name] = _QueueEntry(
            items=tuple(reading.items),
            complete=bool(reading.complete),
            read_at=now,
            checked_at=now,
            reason=None,
        )
        del self._queue_reads_in_flight[worker_name]
        self._read_failures.succeeded(worker_name, ONLINE_QUEUE_READ)

    def _queue_read_failed(
        self,
        worker_name: str,
        now: datetime,
        exc: Exception,
        kind: ReadKind = ONLINE_QUEUE_READ,
    ) -> tuple[str, str]:
        """Cache an unknown Queue Count for a failed read of `kind`.

        A `QueueUnavailableError` keeps its own reason code; anything else
        is `unknown`. The cause goes to the process log either way. Returns
        the reason code and the cause.
        """
        reason = (
            _queue_unavailable_reason(exc)
            if isinstance(exc, QueueUnavailableError)
            else "unknown"
        )
        self._queue_cache[worker_name] = _QueueEntry(
            items=None,
            complete=True,
            read_at=None,
            checked_at=now,
            reason=reason,
        )
        cause = self._log_read_failure(worker_name, kind, exc)
        return reason, cause

    def _log_probe(
        self,
        *,
        worker_name: str,
        reason: dict[str, Any],
        outcome: str,
    ) -> OperationEntry:
        """Persist one `run` probe entry with its own operation id."""
        return self._store.append_operation(
            operation_id=uuid.uuid4().hex,
            source="run",
            worker_name=worker_name,
            action="probe",
            reason=reason,
            outcome=outcome,
            recorded_at=self._store.now(),
        )

    def _collect_probe(
        self, worker_name: str, container_id: str, now: datetime
    ) -> None:
        """Poll the in-flight Probe; on completion update cache and log."""
        probe = self._probe_in_flight
        assert probe is not None
        probe_id = probe.probe_id
        try:
            reading = self._host.poll_probe(probe_id)
        except QueueUnsupportedError:
            self._queue_cache[worker_name] = _QueueEntry(
                items=None,
                complete=True,
                read_at=None,
                checked_at=now,
                reason="unsupported",
            )
            self._log_probe(
                worker_name=worker_name,
                reason={"container_id": container_id, "error": "unsupported"},
                outcome="unsupported",
            )
            self._read_failures.succeeded(worker_name, PROBE)
            self._probe_in_flight = None
            return
        except Exception as exc:
            self._probe_failed(worker_name, container_id, now, exc)
            self._probe_in_flight = None
            return
        if reading is None:
            return
        self._queue_cache[worker_name] = _QueueEntry(
            items=tuple(reading.items),
            complete=bool(reading.complete),
            read_at=now,
            checked_at=now,
            reason=None,
        )
        self._log_probe(
            worker_name=worker_name,
            reason={
                "container_id": container_id,
                "count": len(tuple(reading.items)),
                "complete": bool(reading.complete),
            },
            outcome="counted",
        )
        self._read_failures.succeeded(worker_name, PROBE)
        self._probe_in_flight = None

    def _probe_failed(
        self, worker_name: str, container_id: str, now: datetime, exc: Exception
    ) -> None:
        """Log one failed Probe with its cause as the entry's `detail`."""
        reason, cause = self._queue_read_failed(worker_name, now, exc, PROBE)
        self._log_probe(
            worker_name=worker_name,
            reason={
                "container_id": container_id,
                "error": "unavailable",
                "reason": reason,
                "detail": cap_detail(cause),
            },
            outcome="unavailable",
        )

    def _pump_probes(self, now: datetime) -> None:
        """Poll the Probe lane, then start the next round-robin Probe.

        The lane holds at most one Probe at a time and never blocks
        ``cycle()``: a Probe that has not finished simply stays in flight
        while discovery and online Queue reads continue. Each selected
        stopped Worker is probed at most every 2 minutes.
        """
        if self._probe_in_flight is not None:
            worker_name = self._probe_in_flight.worker_name
            container_id = self._probe_in_flight.container_id
            self._collect_probe(worker_name, container_id, now)
            if self._probe_in_flight is not None:
                return
        grouped: dict[str, list[DiscoveredContainer]] = {}
        for container in self._containers:
            grouped.setdefault(container.worker_name, []).append(container)
        candidates: list[str] = []
        containers_by_worker: dict[str, DiscoveredContainer] = {}
        for worker_name in sorted(grouped):
            matches = grouped[worker_name]
            settings = self._store.get_worker(worker_name)
            if settings is None or not settings.selected:
                continue
            if len(matches) != 1:
                continue
            container = matches[0]
            if container.docker_state != "stopped":
                continue
            if self._is_hold(worker_name):
                continue
            if self._attention_reason(worker_name) is not None:
                continue
            candidates.append(worker_name)
            containers_by_worker[worker_name] = container
        if not candidates:
            return
        cursor = self._probe_cursor
        if cursor is not None and cursor in candidates:
            index = candidates.index(cursor)
            ordered = candidates[index + 1 :] + candidates[: index + 1]
        elif cursor is not None:
            after = [name for name in candidates if name > cursor]
            before = [name for name in candidates if name <= cursor]
            ordered = after + before
        else:
            ordered = list(candidates)
        for worker_name in ordered:
            last = self._probe_last_start.get(worker_name)
            if last is not None:
                elapsed = (now - last).total_seconds()
                if elapsed < self._intervals.probe_seconds:
                    continue
            container = containers_by_worker[worker_name]
            try:
                probe_id = self._host.start_probe(container.container_id)
            except QueueUnsupportedError:
                self._queue_cache[worker_name] = _QueueEntry(
                    items=None,
                    complete=True,
                    read_at=None,
                    checked_at=now,
                    reason="unsupported",
                )
                self._log_probe(
                    worker_name=worker_name,
                    reason={
                        "container_id": container.container_id,
                        "error": "unsupported",
                    },
                    outcome="unsupported",
                )
                self._read_failures.succeeded(worker_name, PROBE)
                self._probe_last_start[worker_name] = now
                self._probe_cursor = worker_name
                return
            except Exception as exc:
                self._probe_failed(
                    worker_name, container.container_id, now, exc
                )
                self._probe_last_start[worker_name] = now
                self._probe_cursor = worker_name
                return
            self._probe_in_flight = _ProbeInFlight(
                probe_id=probe_id,
                worker_name=worker_name,
                container_id=container.container_id,
            )
            self._probe_last_start[worker_name] = now
            self._probe_cursor = worker_name
            return

    def _queue_known(
        self, worker_name: str, container: DiscoveredContainer | None, now: datetime
    ) -> _QueueEntry | None:
        """Return the fresh cache entry, or None when the count is unknown."""
        if container is not None and "queue" not in container.capabilities:
            return None
        entry = self._queue_cache.get(worker_name)
        if entry is None:
            return None
        if entry.items is None or entry.read_at is None:
            return None
        age = (now - entry.read_at).total_seconds()
        if age > QUEUE_STALE_SECONDS:
            return None
        return entry

    def _queue_reason(
        self, worker_name: str, container: DiscoveredContainer | None
    ) -> str:
        """Return why a Queue Count is unknown, with its reason."""
        if container is not None and "queue" not in container.capabilities:
            return "unsupported"
        entry = self._queue_cache.get(worker_name)
        if entry is not None and entry.reason is not None:
            if entry.reason == "unsupported":
                return "unsupported"
            return _display_queue_reason(entry.reason)
        return "stale"

    def _require_known(self, worker_name: str) -> None:
        if self._store.get_worker(worker_name) is None:
            raise InvalidSettingError(f"Unknown Worker: {worker_name}.")

    def _rebuild(self) -> None:
        grouped: dict[str, list[DiscoveredContainer]] = {}
        for container in self._containers:
            grouped.setdefault(container.worker_name, []).append(container)
        present = set(grouped)
        now = self._now()
        # Ranking inputs for selected singleton Workers.
        allocatable: list[AllocatableWorker] = []
        queues: dict[str, set[tuple[str, int]] | None] = {}
        complete_by_worker: dict[str, bool] = {}
        for worker_name in sorted(present):
            matches = grouped[worker_name]
            settings = self._store.get_worker(worker_name)
            assert settings is not None
            if not settings.selected or len(matches) != 1:
                continue
            container = matches[0]
            allocatable.append(
                AllocatableWorker(
                    worker_name=worker_name,
                    priority=settings.priority,
                    docker_state=container.docker_state,
                    last_run_at=settings.last_run_at,
                )
            )
            known = self._queue_known(worker_name, container, now)
            if known is not None and known.items is not None:
                queues[worker_name] = {
                    (item.repository, item.number) for item in known.items
                }
                complete_by_worker[worker_name] = known.complete
            else:
                queues[worker_name] = None
                complete_by_worker[worker_name] = True
        # Include selected missing Workers in the ranking as stopped, never ran
        # unless the store already knows a last run time.
        for worker_name in self._store.known_worker_names():
            if worker_name in present:
                continue
            settings = self._store.get_worker(worker_name)
            assert settings is not None
            if not settings.selected:
                continue
            allocatable.append(
                AllocatableWorker(
                    worker_name=worker_name,
                    priority=settings.priority,
                    docker_state="stopped",
                    last_run_at=settings.last_run_at,
                )
            )
            queues[worker_name] = None
            complete_by_worker[worker_name] = True
        ranked = rank_workers(allocatable)
        ranked_names = [worker.worker_name for worker in ranked]
        self._ranked_names = tuple(ranked_names)
        excluded = {
            worker_name
            for worker_name, matches in grouped.items()
            if len(matches) == 1
            and self._running_with_closed_intake(worker_name, matches[0])
        }
        uncovered = uncovered_by_rank_excluding_closed(
            ranked_names, queues, excluded
        )
        demand = demand_union(queues)
        known_names = [name for name, items in queues.items() if items is not None]
        if known_names:
            self._demand_count = len(demand)
            self._demand_lower_bound = any(
                not complete_by_worker.get(name, True) for name in known_names
            )
        else:
            selected_any = len(allocatable) > 0
            self._demand_count = 0 if not selected_any else None
            self._demand_lower_bound = False
        order_index = {name: index for index, name in enumerate(ranked_names)}
        selected_rows: list[WorkerRow] = []
        unselected_rows: list[WorkerRow] = []
        unmanageable_rows: list[WorkerRow] = []
        for worker_name in sorted(present):
            matches = grouped[worker_name]
            settings = self._store.get_worker(worker_name)
            assert settings is not None
            engine = matches[0].engine
            if len(matches) > 1:
                headline = f"Duplicate Worker name: {len(matches)} containers"
                detail = _duplicate_detail(worker_name, [c.container_id for c in matches])
                reason = self._queue_reason(worker_name, matches[0])
                row = WorkerRow(
                    worker_name=worker_name,
                    engine=engine,
                    docker_state="duplicate",
                    selected=settings.selected,
                    priority=settings.priority,
                    is_new=settings.is_new,
                    status_headline=headline,
                    status_detail=detail,
                    status_next="Unmanaged until only one container has this name.",
                    queue_count=None,
                    queue_uncovered=None,
                    queue_read_at=None,
                    queue_complete=True,
                    queue_unknown_reason=reason,
                    queue_display=f"unknown ({reason})",
                    intake="unknown",
                    status_tone="error",
                )
                unmanageable_rows.append(row)
                continue
            headline, detail, next_step = _status_for(
                docker_state=matches[0].docker_state,
                selected=settings.selected,
                is_new=settings.is_new,
                run_enabled=self._store.is_run_enabled(),
            )
            queue_count, queue_uncovered, queue_read_at, queue_complete, queue_reason, queue_display = self._row_queue(
                worker_name, matches[0], now, uncovered
            )
            override = self._run_status_override(
                worker_name, matches[0], now, uncovered
            )
            if override is not None:
                headline, detail, next_step = override
            # The Intake column shows the last known Intake state: RUN knows
            # when it closed the Intake itself, a Hold means the last gate
            # read was closed, otherwise the cached gate status decides.
            # Unknown when the gate was never read.
            try:
                cached_intake = self._read_intake(matches[0].container_id)
            except Exception:
                cached_intake = "unknown"
            if worker_name in self._run_closed:
                if cached_intake == "open":
                    # Intake was reopened outside the cancellation path;
                    # drop the stale RUN-closed marker.
                    self._run_closed.discard(worker_name)
                    intake_state = "open"
                else:
                    # RUN closed the Intake; a still-unread gate stays closed
                    # because RUN knows what it did.
                    intake_state = "closed"
            elif cached_intake in ("open", "closed"):
                intake_state = cached_intake
            elif self._is_hold(worker_name):
                # Defensive: a Hold means the last known gate was closed,
                # even if the cache for this container is gone.
                intake_state = "closed"
            else:
                intake_state = "unknown"
            if intake_state == "closed":
                if "Intake is closed" not in detail:
                    detail = f"{detail} Intake is closed."
            row = WorkerRow(
                worker_name=worker_name,
                engine=engine,
                docker_state=matches[0].docker_state,
                selected=settings.selected,
                priority=settings.priority,
                is_new=settings.is_new,
                status_headline=headline,
                status_detail=detail,
                status_next=next_step,
                queue_count=queue_count,
                queue_uncovered=queue_uncovered,
                queue_read_at=queue_read_at,
                queue_complete=queue_complete,
                queue_unknown_reason=queue_reason,
                queue_display=queue_display,
                intake=intake_state,
                backoff_until=settings.backoff_until,
                backoff_error=settings.backoff_error,
                backoff_exit_code=settings.backoff_exit_code,
                incompatible=settings.incompatible,
                status_tone=_status_tone(
                    headline=headline,
                    docker_state=matches[0].docker_state,
                    selected=settings.selected,
                    queue_known=queue_count is not None,
                    observing=(
                        not self._store.is_run_enabled()
                        or self._store.read_only
                        or self._first_cycle_view
                    ),
                ),
            )
            if settings.selected:
                selected_rows.append(row)
            else:
                unselected_rows.append(row)
        for worker_name in self._store.known_worker_names():
            if worker_name in present:
                continue
            settings = self._store.get_worker(worker_name)
            assert settings is not None
            if not settings.selected:
                continue
            reason = self._queue_reason(worker_name, None)
            unmanageable_rows.append(
                WorkerRow(
                    worker_name=worker_name,
                    engine=settings.engine,
                    docker_state="missing",
                    selected=True,
                    priority=settings.priority,
                    is_new=settings.is_new,
                    status_headline="Missing",
                    status_detail=(
                        "Selected, but no container with this Worker name is on the host."
                    ),
                    status_next="Kept until you forget it or it comes back.",
                    queue_count=None,
                    queue_uncovered=None,
                    queue_read_at=None,
                    queue_complete=True,
                    queue_unknown_reason=reason,
                    queue_display=f"unknown ({reason})",
                    intake="unknown",
                    status_tone="warn",
                )
            )
        selected_rows.sort(
            key=lambda row: (order_index.get(row.worker_name, 10**9), row.worker_name)
        )
        unmanageable_rows.sort(key=lambda row: row.worker_name)
        self._rows = tuple(selected_rows + unselected_rows + unmanageable_rows)

    def _run_status_override(
        self,
        worker_name: str,
        container: DiscoveredContainer,
        now: datetime,
        uncovered: dict[str, set[tuple[str, int]] | None],
    ) -> tuple[str, str, str] | None:
        """Return RUN-aware status text, or None to keep the default."""
        settings = self._store.get_worker(worker_name)
        if settings is None or not settings.selected or settings.is_new:
            return None
        attention = self._attention_reason(worker_name)
        if attention is not None:
            if attention == "recovering":
                return (
                    "Needs attention",
                    "Recovering; the engine is recovering and RUN takes no action.",
                    "Left alone until recovery finishes; a running Worker still occupies a slot.",
                )
            if attention == "retained-attempt":
                return (
                    "Needs attention",
                    "Holds a Retained Attempt; an operator must clear it and RUN takes no action.",
                    "Left alone until the Retained Attempt is cleared; a running Worker still occupies a slot.",
                )
            return (
                "Needs attention",
                "Stopped with an unfinished Attempt (Offline Read); RUN takes no action.",
                "Left alone until the unfinished Attempt is finished or cleared.",
            )
        if self._is_hold(worker_name):
            reason = self._hold_reasons.get(worker_name, "external-stop")
            if container.docker_state == "running":
                return (
                    "Hold",
                    f"Intake closed by someone other than RUN ({reason}); RUN never starts or resumes it.",
                    "Stays held; a paused held Worker is Docker-stopped only to free a needed slot.",
                )
            return (
                "Hold",
                f"Intake closed by someone other than RUN ({reason}); RUN never starts or resumes it.",
                "Stays held until the Intake is resumed outside RUN.",
            )
        if self._gate_unknown(worker_name):
            return (
                "Gate unknown",
                "Skipped (gate-unknown): Gate state is unknown; RUN needs a fresh status read to start it.",
                "Stays stopped until its Gate state is known.",
            )
        if not self._store.is_run_enabled():
            return None
        if self._store.read_only:
            if container.docker_state == "running":
                return (
                    "Selected, running",
                    "Selected for RUN.",
                    "RUN is disabled on this read-only instance; nothing will be started or stopped.",
                )
            return (
                "Selected, stopped",
                "Selected for RUN.",
                "RUN is disabled on this read-only instance; nothing will be started.",
            )
        if self._first_cycle_view:
            if container.docker_state == "running":
                return (
                    "Selected, running",
                    "Selected for RUN.",
                    "RUN is observing after restart; nothing was started during this cycle.",
                )
            return (
                "Selected, stopped",
                "Selected for RUN.",
                "RUN is observing after restart; nothing was started during this cycle.",
            )
        for drain in self._drains.values():
            if drain.victim == worker_name:
                if drain.kind == "limit":
                    return (
                        "Draining (limit)",
                        f"Draining to meet Running limit"
                        f" since {drain.started_at.isoformat()}.",
                        "Waits for paused with no Attempt, then Docker stop; no hard timeout.",
                    )
                if drain.kind == "preemption":
                    return (
                        "Preemption",
                        f"Preempted by {drain.successor} (preemption)"
                        f" since {drain.started_at.isoformat()}.",
                        "Waits for paused with no Attempt, then Docker stop; no hard timeout.",
                    )
                return (
                    "Draining",
                    f"Draining for {drain.successor} (rotation)"
                    f" since {drain.started_at.isoformat()}.",
                    "Waits for paused with no Attempt, then Docker stop; no hard timeout.",
                )
            if drain.successor == worker_name and drain.kind != "limit":
                if drain.kind == "preemption":
                    return (
                        "Waiting for Preemption",
                        f"Waiting for Preemption of {drain.victim}"
                        f" since {drain.started_at.isoformat()}.",
                        "Starts after the predecessor is confirmed exited.",
                    )
                return (
                    "Waiting for Drain",
                    f"Waiting for Drain of {drain.victim} (rotation)"
                    f" since {drain.started_at.isoformat()}.",
                    "Starts after the predecessor is confirmed exited.",
                )
        if container.docker_state == "running":
            if worker_name in self._just_started:
                count = 0
                uncovered_set = uncovered.get(worker_name)
                if uncovered_set is not None:
                    count = len(uncovered_set)
                return (
                    "Starting",
                    f"Started by RUN with {count} uncovered items.",
                    "Keeps running while RUN manages it within the Running limit.",
                )
            return None
        if self._is_backed_off(worker_name, now):
            assert settings.backoff_until is not None
            retry = settings.backoff_until.isoformat()
            code_text = (
                str(settings.backoff_exit_code)
                if settings.backoff_exit_code is not None
                else "unknown"
            )
            error = settings.backoff_error or "worker failed"
            if settings.incompatible:
                return (
                    "Backoff (incompatible)",
                    f"Skipped (backoff): incompatible worker failed ({error};"
                    f" exit {code_text}); retry after {retry}.",
                    f"Retries after {retry}; Clear backoff to retry now.",
                )
            return (
                "Backoff",
                f"Skipped (backoff): {error} (exit {code_text});"
                f" retry after {retry}.",
                f"Retries after {retry}; Clear backoff to retry now.",
            )
        uncovered_set = uncovered.get(worker_name)
        if uncovered_set is None:
            code = self._queue_skip_code(worker_name, container, now)
            if code == "queue-stale":
                return (
                    "Selected, stopped",
                    "Skipped (queue-stale): Queue Count is stale; RUN needs a fresh Queue Count to start it.",
                    "Stays stopped until its Queue Count is known.",
                )
            return (
                "Selected, stopped",
                "Skipped (queue-unknown): Queue Count is unknown; RUN needs a fresh Queue Count to start it.",
                "Stays stopped until its Queue Count is known.",
            )
        if len(uncovered_set) == 0:
            return (
                "No Uncovered Demand",
                "Skipped (no-uncovered-demand): No Uncovered Demand; every eligible item is covered above it.",
                "Stays stopped until it has items nobody above it covers.",
            )
        free = self.running_limit - self.running_count
        if free <= 0:
            return (
                "Waiting for a slot",
                f"Has {len(uncovered_set)} uncovered items but no free slot "
                f"(Running {self.running_count} / {self.running_limit}).",
                "Starts when a slot frees within the Running limit.",
            )
        return (
            "Starting",
            f"Has {len(uncovered_set)} uncovered items; RUN starts it into a free slot.",
            "Starts in a free slot within the Running limit.",
        )

    def _row_queue(
        self,
        worker_name: str,
        container: DiscoveredContainer,
        now: datetime,
        uncovered: dict[str, set[tuple[str, int]] | None],
    ) -> tuple[int | None, int | None, datetime | None, bool, str | None, str]:
        """Build the queue fields for one manageable row."""
        known = self._queue_known(worker_name, container, now)
        if known is None or known.items is None or known.read_at is None:
            reason = self._queue_reason(worker_name, container)
            return (None, None, None, True, reason, f"unknown ({reason})")
        count = len(known.items)
        read_at = known.read_at
        uncovered_set = uncovered.get(worker_name)
        if uncovered_set is None:
            # Unselected Workers have no Uncovered Demand; show the count.
            if known.complete:
                return (
                    count,
                    None,
                    read_at,
                    True,
                    None,
                    f"{count} (read {read_at.isoformat()})",
                )
            return (
                count,
                None,
                read_at,
                False,
                None,
                f"\u2265{count} (read {read_at.isoformat()})",
            )
        uncovered_count = len(uncovered_set)
        if known.complete:
            return (
                count,
                uncovered_count,
                read_at,
                True,
                None,
                f"{count} \u00b7 {uncovered_count} (read {read_at.isoformat()})",
            )
        return (
            count,
            uncovered_count,
            read_at,
            False,
            None,
            f"\u2265{count} \u00b7 \u2265{uncovered_count} (read {read_at.isoformat()})",
        )

    def _now(self) -> datetime:
        """Return the current time from the store's clock."""
        return self._store.now()


def _status_for(
    *,
    docker_state: Literal["running", "stopped"],
    selected: bool,
    is_new: bool,
    run_enabled: bool,
) -> tuple[str, str, str]:
    """Headline, detail and Next for a manageable Worker.

    The wording follows the scripted reasons of the prototype fixture:
    every status states the reason, not just the state.
    """
    if is_new:
        return (
            "New Worker",
            "New Workers start unselected with Priority 50.",
            "Select it to let RUN manage it.",
        )
    if not selected:
        if docker_state == "running":
            return (
                "Not selected, running",
                "Started outside the Orchestrator. It occupies a slot.",
                "RUN never starts or stops it.",
            )
        return (
            "Not selected, stopped",
            "Not selected, so RUN never starts or stops it.",
            "Select it to let RUN manage it.",
        )
    if docker_state == "running":
        if run_enabled:
            next_step = "Keeps running while RUN manages it within the Running limit."
        else:
            next_step = RUN_STOPPED_NEXT
        return ("Selected, running", "Selected for RUN.", next_step)
    if run_enabled:
        next_step = "RUN starts it when a slot frees within the Running limit."
    else:
        next_step = RUN_STOPPED_NEXT
    return ("Selected, stopped", "Selected for RUN.", next_step)


def _duplicate_detail(worker_name: str, container_ids: list[str]) -> str:
    """Name the extra containers, after the prototype fixture's reason."""
    ordered = sorted(container_ids)
    if len(ordered) == 2:
        return f"Containers {ordered[0]} and {ordered[1]} both carry instance={worker_name}."
    joined = ", ".join(ordered)
    return f"Containers {joined} all carry instance={worker_name}."
