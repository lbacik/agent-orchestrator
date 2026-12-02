"""Allocation: pure ranking, Demand and Uncovered Demand rules.

The module is pure: no I/O, no clock, no Host. The core supplies the
selected Workers with their Priority, Docker state and last run time, plus
the known Queue Count items keyed by `repository#number`. Ranking walks
Priority descending, then running before stopped, then longest wait since
the last run, then Worker name. Demand is the union of eligible items.
Each Worker's Uncovered Demand is the part no Worker ranked above it covers.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone


@dataclass(frozen=True)
class AllocatableWorker:
    """One selected Worker as seen by the Allocation rules."""

    worker_name: str
    priority: int
    docker_state: str
    last_run_at: datetime | None = None


def _last_run_sort_key(value: datetime | None) -> datetime:
    """Map never-ran to the smallest time so longest wait ranks first."""
    if value is None:
        return datetime.min.replace(tzinfo=timezone.utc)
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value


def rank_workers(
    workers: Sequence[AllocatableWorker],
) -> list[AllocatableWorker]:
    """Rank selected Workers: Priority, running, longest wait, name."""
    return sorted(
        workers,
        key=lambda worker: (
            -worker.priority,
            0 if worker.docker_state == "running" else 1,
            _last_run_sort_key(worker.last_run_at),
            worker.worker_name,
        ),
    )


def demand_union(
    queues: Mapping[str, set[tuple[str, int]] | None],
) -> set[tuple[str, int]]:
    """Return Demand: the union of known eligible items by repository#number."""
    union: set[tuple[str, int]] = set()
    for items in queues.values():
        if items is None:
            continue
        union |= set(items)
    return union


def uncovered_by_rank(
    ranked_names: Sequence[str],
    queues: Mapping[str, set[tuple[str, int]] | None],
) -> dict[str, set[tuple[str, int]] | None]:
    """Walk the ranking; each Worker's items minus items covered above it.

    Workers with an unknown Queue Count keep an unknown (None) Uncovered
    Demand. Unknown Workers above cover nothing.
    """
    covered: set[tuple[str, int]] = set()
    result: dict[str, set[tuple[str, int]] | None] = {}
    for name in ranked_names:
        items = queues.get(name)
        if items is None:
            result[name] = None
            continue
        own = set(items)
        result[name] = own - covered
        covered |= own
    return result
