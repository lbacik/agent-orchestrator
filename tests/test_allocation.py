"""Allocation rules: ranking, Demand union and Uncovered Demand."""

from datetime import datetime, timezone

from agent_orchestrator.allocation import (
    AllocatableWorker,
    demand_union,
    rank_workers,
    uncovered_by_rank,
)


def utc(year: int, month: int, day: int, hour: int = 12) -> datetime:
    """Return a UTC datetime literal for ranking fixtures."""
    return datetime(year, month, day, hour, tzinfo=timezone.utc)


def test_ranking_orders_by_priority_descending() -> None:
    workers = [
        AllocatableWorker("low", priority=10, docker_state="running"),
        AllocatableWorker("high", priority=90, docker_state="running"),
        AllocatableWorker("mid", priority=50, docker_state="running"),
    ]

    assert [w.worker_name for w in rank_workers(workers)] == ["high", "mid", "low"]


def test_ranking_prefers_running_over_stopped_on_priority_tie() -> None:
    workers = [
        AllocatableWorker("stopped", priority=50, docker_state="stopped"),
        AllocatableWorker("running", priority=50, docker_state="running"),
    ]

    assert [w.worker_name for w in rank_workers(workers)] == ["running", "stopped"]


def test_ranking_prefers_longest_wait_since_last_run() -> None:
    now = utc(2026, 12, 2)
    workers = [
        AllocatableWorker(
            "recent", priority=50, docker_state="stopped", last_run_at=now
        ),
        AllocatableWorker("never", priority=50, docker_state="stopped"),
        AllocatableWorker(
            "old", priority=50, docker_state="stopped", last_run_at=utc(2026, 11, 1)
        ),
    ]

    assert [w.worker_name for w in rank_workers(workers)] == [
        "never",
        "old",
        "recent",
    ]


def test_ranking_breaks_remaining_ties_by_worker_name() -> None:
    workers = [
        AllocatableWorker("beta", priority=50, docker_state="running"),
        AllocatableWorker("alpha", priority=50, docker_state="running"),
    ]

    assert [w.worker_name for w in rank_workers(workers)] == ["alpha", "beta"]


def test_demand_counts_each_repository_number_once() -> None:
    queues: dict[str, set[tuple[str, int]] | None] = {
        "alpha": {("org/repo", 1), ("org/repo", 2)},
        "beta": {("org/repo", 2), ("org/repo", 3)},
    }

    assert demand_union(queues) == {("org/repo", 1), ("org/repo", 2), ("org/repo", 3)}


def test_uncovered_excludes_items_covered_above() -> None:
    ranked = ["alpha", "beta"]
    queues: dict[str, set[tuple[str, int]] | None] = {
        "alpha": {("org/repo", 1), ("org/repo", 2)},
        "beta": {("org/repo", 2), ("org/repo", 3)},
    }

    uncovered = uncovered_by_rank(ranked, queues)

    assert uncovered["alpha"] == {("org/repo", 1), ("org/repo", 2)}
    assert uncovered["beta"] == {("org/repo", 3)}


def test_uncovered_keeps_unknown_as_unknown() -> None:
    uncovered = uncovered_by_rank(
        ["alpha", "beta"],
        {"alpha": {("org/repo", 1)}, "beta": None},
    )

    assert uncovered["alpha"] == {("org/repo", 1)}
    assert uncovered["beta"] is None


def test_demand_compares_repositories_case_insensitively() -> None:
    """One item spelled with different repository case counts once."""
    queues: dict[str, set[tuple[str, int]] | None] = {
        "alpha": {("Owner/Repo", 1)},
        "beta": {("owner/repo", 1), ("owner/repo", 2)},
    }

    demand = demand_union(queues)

    assert len(demand) == 2
    # Demand keeps a readable original spelling, never a lower-cased one.
    assert {repository for repository, _number in demand} <= {
        "Owner/Repo",
        "owner/repo",
    }


def test_uncovered_compares_repositories_case_insensitively() -> None:
    """An item covered above under another spelling is not uncovered below."""
    uncovered = uncovered_by_rank(
        ["alpha", "beta"],
        {
            "alpha": {("Owner/Repo", 1)},
            "beta": {("owner/repo", 1), ("owner/repo", 2)},
        },
    )

    assert uncovered["alpha"] == {("Owner/Repo", 1)}
    assert uncovered["beta"] == {("owner/repo", 2)}
