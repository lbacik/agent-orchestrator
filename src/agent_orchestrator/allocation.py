"""Allocation: pure ranking, Demand and Uncovered Demand rules.

The module is pure: no I/O, no clock, no Host. The core supplies the
selected Workers with their Priority, Docker state and last run time, plus
the known Queue Count items keyed by `repository#number`. Ranking walks
Priority descending, then running before stopped, then longest wait since
the last run, then Worker name. Demand is the union of eligible items.
Each Worker's Uncovered Demand is the part no Worker ranked above it covers.

Items are compared by `demand_key`: GitHub repository names are
case-insensitive, so `Owner/Repo#1` and `owner/repo#1` are one item. The
sets returned keep an item's original spelling, so logs and the panel stay
readable.
"""

from collections.abc import Iterable, Mapping, Sequence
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


def demand_key(item: tuple[str, int]) -> tuple[str, int]:
    """Return the Demand identity of one item: repository case is ignored."""
    repository, number = item
    return (repository.casefold(), number)


def _spelling_by_key(items: Iterable[tuple[str, int]]) -> dict[tuple[str, int], tuple[str, int]]:
    """Map each Demand identity to one spelling of it, the same every time."""
    distinct: dict[tuple[str, int], tuple[str, int]] = {}
    for item in sorted(items):
        distinct.setdefault(demand_key(item), item)
    return distinct


def demand_union(
    queues: Mapping[str, set[tuple[str, int]] | None],
) -> set[tuple[str, int]]:
    """Return Demand: the union of known eligible items by repository#number."""
    union: list[tuple[str, int]] = []
    for items in queues.values():
        if items is None:
            continue
        union.extend(items)
    return set(_spelling_by_key(union).values())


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
        own = _spelling_by_key(items)
        result[name] = {
            item for key, item in own.items() if key not in covered
        }
        covered |= own.keys()
    return result


def uncovered_by_rank_excluding_closed(
    ranked_names: Sequence[str],
    queues: Mapping[str, set[tuple[str, int]] | None],
    excluded: set[str],
) -> dict[str, set[tuple[str, int]] | None]:
    """Walk the ranking, ignoring excluded Workers for coverage below.

    Excluded Workers (running with closed Intake, which cannot open a
    Claim) keep their own Uncovered Demand from items covered above, but
    never contribute to the covered set for Workers below. Unknown Queue
    Counts stay unknown and cover nothing.
    """
    covered: set[tuple[str, int]] = set()
    result: dict[str, set[tuple[str, int]] | None] = {}
    for name in ranked_names:
        items = queues.get(name)
        if items is None:
            result[name] = None
            continue
        own = _spelling_by_key(items)
        result[name] = {
            item for key, item in own.items() if key not in covered
        }
        if name not in excluded:
            covered |= own.keys()
    return result
