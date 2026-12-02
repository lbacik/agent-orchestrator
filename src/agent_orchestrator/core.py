"""Orchestrator core: reconciliation cycle and Worker-rows views."""

import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal

from agent_orchestrator.allocation import (
    AllocatableWorker,
    demand_union,
    rank_workers,
    uncovered_by_rank,
)
from agent_orchestrator.host import (
    DiscoveredContainer,
    Host,
    HostError,
    QueueItem,
    QueueUnavailableError,
    QueueUnsupportedError,
)
from agent_orchestrator.operation_log import (
    OperationEntry,
    OperationGroup,
    OperationSource,
    format_entry_text,
    group_by_operation,
)
from agent_orchestrator.state_store import READ_ONLY_MESSAGE, StateStore

WorkerDockerState = Literal["running", "stopped", "duplicate", "missing"]

RUN_STOPPED_NEXT = (
    "RUN is stopped: nothing is started or drained; the Orchestrator only observes."
)


class InvalidSettingError(ValueError):
    """An operator setting was invalid, unknown, or not allowed right now."""


QUEUE_REFRESH_SECONDS = 60.0
QUEUE_STALE_SECONDS = 600.0
PROBE_REFRESH_SECONDS = 120.0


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
    ) -> None:
        self._host = host
        self._store = state_store if state_store is not None else StateStore(None)
        if clock is not None:
            self._store.set_clock(clock)
        self._containers: list[DiscoveredContainer] = []
        self._rows: tuple[WorkerRow, ...] = ()
        self._discovery_error: str | None = None
        self._previous: dict[str, list[DiscoveredContainer]] | None = None
        self._queue_cache: dict[str, _QueueEntry] = {}
        self._demand_count: int | None = None
        self._demand_lower_bound: bool = False
        self._ranked_names: tuple[str, ...] = ()
        self._probe_in_flight: _ProbeInFlight | None = None
        self._probe_last_start: dict[str, datetime] = {}
        self._probe_cursor: str | None = None

    def cycle(self) -> None:
        """Run one discovery round and refresh the Worker-rows view.

        When Docker state cannot be read the last Inventory is kept and the
        domain outcome (e.g. ``docker-unreadable``) is remembered; RUN must
        not act on a stale picture of the host.
        """
        try:
            containers = list(self._host.discover())
        except HostError as exc:
            self._discovery_error = exc.outcome
            return
        self._discovery_error = None
        self._containers = containers
        for container in self._containers:
            self._store.ensure_worker(container.worker_name, container.engine)
        self._record_observed()
        self._store.prune_operations()
        now = self._now()
        for container in self._containers:
            if container.docker_state == "running":
                self._store.record_running(container.worker_name, now)
        self._refresh_queues(now)
        self._pump_probes(now)
        self._rebuild()

    @property
    def discovery_error(self) -> str | None:
        """Return the last discovery outcome, if Docker state was unreadable."""
        return self._discovery_error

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

    def _record_observed(self) -> None:
        """Diff this cycle's observation against the previous one."""
        current: dict[str, list[DiscoveredContainer]] = {}
        for container in self._containers:
            current.setdefault(container.worker_name, []).append(container)
        previous = self._previous
        self._previous = {name: list(items) for name, items in current.items()}
        if previous is None:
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
        for worker_name, action, reason in pending:
            self._log_observed(operation_id, worker_name, action, reason)

    def _refresh_queues(self, now: datetime) -> None:
        """Read Queue Counts online for selected running Workers, throttled."""
        grouped: dict[str, list[DiscoveredContainer]] = {}
        for container in self._containers:
            grouped.setdefault(container.worker_name, []).append(container)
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
            entry = self._queue_cache.get(worker_name)
            if entry is not None and entry.checked_at is not None:
                elapsed = (now - entry.checked_at).total_seconds()
                if elapsed < QUEUE_REFRESH_SECONDS:
                    continue
            try:
                reading = self._host.read_queue(container.container_id)
            except QueueUnsupportedError:
                self._queue_cache[worker_name] = _QueueEntry(
                    items=None,
                    complete=True,
                    read_at=None,
                    checked_at=now,
                    reason="unsupported",
                )
            except QueueUnavailableError:
                self._queue_cache[worker_name] = _QueueEntry(
                    items=None,
                    complete=True,
                    read_at=None,
                    checked_at=now,
                    reason="unavailable",
                )
            except Exception:
                self._queue_cache[worker_name] = _QueueEntry(
                    items=None,
                    complete=True,
                    read_at=None,
                    checked_at=now,
                    reason="unavailable",
                )
            else:
                self._queue_cache[worker_name] = _QueueEntry(
                    items=tuple(reading.items),
                    complete=bool(reading.complete),
                    read_at=now,
                    checked_at=now,
                    reason=None,
                )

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
            self._probe_in_flight = None
            return
        except QueueUnavailableError:
            self._queue_cache[worker_name] = _QueueEntry(
                items=None,
                complete=True,
                read_at=None,
                checked_at=now,
                reason="unavailable",
            )
            self._log_probe(
                worker_name=worker_name,
                reason={"container_id": container_id, "error": "unavailable"},
                outcome="unavailable",
            )
            self._probe_in_flight = None
            return
        except Exception:
            self._queue_cache[worker_name] = _QueueEntry(
                items=None,
                complete=True,
                read_at=None,
                checked_at=now,
                reason="unavailable",
            )
            self._log_probe(
                worker_name=worker_name,
                reason={"container_id": container_id, "error": "unavailable"},
                outcome="unavailable",
            )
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
        self._probe_in_flight = None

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
                if elapsed < PROBE_REFRESH_SECONDS:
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
                self._probe_last_start[worker_name] = now
                self._probe_cursor = worker_name
                return
            except QueueUnavailableError:
                self._queue_cache[worker_name] = _QueueEntry(
                    items=None,
                    complete=True,
                    read_at=None,
                    checked_at=now,
                    reason="unavailable",
                )
                self._log_probe(
                    worker_name=worker_name,
                    reason={
                        "container_id": container.container_id,
                        "error": "unavailable",
                    },
                    outcome="unavailable",
                )
                self._probe_last_start[worker_name] = now
                self._probe_cursor = worker_name
                return
            except Exception:
                self._queue_cache[worker_name] = _QueueEntry(
                    items=None,
                    complete=True,
                    read_at=None,
                    checked_at=now,
                    reason="unavailable",
                )
                self._log_probe(
                    worker_name=worker_name,
                    reason={
                        "container_id": container.container_id,
                        "error": "unavailable",
                    },
                    outcome="unavailable",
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
        """Return why a Queue Count is unknown: unavailable, unsupported, stale."""
        if container is not None and "queue" not in container.capabilities:
            return "unsupported"
        entry = self._queue_cache.get(worker_name)
        if entry is not None and entry.reason in ("unavailable", "unsupported"):
            assert entry.reason is not None
            return entry.reason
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
        uncovered = uncovered_by_rank(ranked_names, queues)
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
                )
            )
        selected_rows.sort(
            key=lambda row: (order_index.get(row.worker_name, 10**9), row.worker_name)
        )
        unmanageable_rows.sort(key=lambda row: row.worker_name)
        self._rows = tuple(selected_rows + unselected_rows + unmanageable_rows)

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
