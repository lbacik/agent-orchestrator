"""Orchestrator core: reconciliation cycle and Worker-rows views."""

from dataclasses import dataclass
from typing import Literal

from agent_orchestrator.host import DiscoveredContainer, Host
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
    """

    def __init__(self, host: Host, state_store: StateStore | None = None) -> None:
        self._host = host
        self._store = state_store if state_store is not None else StateStore(None)
        self._containers: list[DiscoveredContainer] = []
        self._rows: tuple[WorkerRow, ...] = ()

    def cycle(self) -> None:
        """Run one discovery round and refresh the Worker-rows view."""
        self._containers = list(self._host.discover())
        for container in self._containers:
            self._store.ensure_worker(container.worker_name, container.engine)
        self._rebuild()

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

    def set_selected(self, worker_name: str, selected: bool) -> None:
        """Persist Selection of a known Worker and refresh the view."""
        self._require_writable()
        self._require_known(worker_name)
        self._store.set_selected(worker_name, selected)
        self._rebuild()

    def set_priority(self, worker_name: str, priority: int) -> None:
        """Persist Priority (integer 0 to 100) and refresh the view."""
        self._require_writable()
        if isinstance(priority, bool) or not isinstance(priority, int):
            raise InvalidSettingError("Priority must be an integer from 0 to 100.")
        if not 0 <= priority <= 100:
            raise InvalidSettingError("Priority must be an integer from 0 to 100.")
        self._require_known(worker_name)
        self._store.set_priority(worker_name, priority)
        self._rebuild()

    def set_running_limit(self, limit: int) -> None:
        """Persist the Running limit (integer of 1 or more)."""
        self._require_writable()
        if isinstance(limit, bool) or not isinstance(limit, int):
            raise InvalidSettingError("Running limit must be an integer of 1 or more.")
        if limit < 1:
            raise InvalidSettingError("Running limit must be an integer of 1 or more.")
        self._store.set_running_limit(limit)

    def set_run_enabled(self, enabled: bool) -> None:
        """Persist the RUN switch and refresh the view."""
        self._require_writable()
        self._store.set_run_enabled(enabled)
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
        self._store.remove_worker(worker_name)
        self._rebuild()

    def _require_writable(self) -> None:
        if self._store.read_only:
            raise InvalidSettingError(READ_ONLY_MESSAGE)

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
