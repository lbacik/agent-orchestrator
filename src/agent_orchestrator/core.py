"""Orchestrator core: reconciliation cycle and Worker-rows views."""

import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

from agent_orchestrator.host import DiscoveredContainer, Host, HostError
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

    def _require_known(self, worker_name: str) -> None:
        if self._store.get_worker(worker_name) is None:
            raise InvalidSettingError(f"Unknown Worker: {worker_name}.")

    def _rebuild(self) -> None:
        grouped: dict[str, list[DiscoveredContainer]] = {}
        for container in self._containers:
            grouped.setdefault(container.worker_name, []).append(container)
        present = set(grouped)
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
                )
                unmanageable_rows.append(row)
                continue
            headline, detail, next_step = _status_for(
                docker_state=matches[0].docker_state,
                selected=settings.selected,
                is_new=settings.is_new,
                run_enabled=self._store.is_run_enabled(),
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
                )
            )
        selected_rows.sort(key=lambda row: (-row.priority, row.worker_name))
        unmanageable_rows.sort(key=lambda row: row.worker_name)
        self._rows = tuple(selected_rows + unselected_rows + unmanageable_rows)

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
