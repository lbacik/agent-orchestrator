"""Safety invariants over the Fake Host call history for RUN scenario tests."""

from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.fake_host import FakeHost


def assert_run_safety(core: OrchestratorCore, host: FakeHost) -> None:
    """Assert RUN never exceeds the limit nor touches unmanaged Workers.

    - Never more running Inventory Workers caused by RUN than the limit:
      when the host shows more running containers than the limit allows,
      RUN must not have started anything; distinct RUN-started Workers never
      exceed the limit on their own.
    - No RUN action on unselected, `duplicate` or `missing` Workers: every
      container RUN started belongs to a currently selected singleton Worker.
    """
    limit = core.running_limit
    running = core.running_count
    if running > limit:
        assert host.start_calls == [], (
            f"RUN started {host.start_calls} while {running} running > limit {limit}"
        )
    assert len(set(host.start_workers)) <= limit, (
        f"RUN started {host.start_workers} exceeding limit {limit}"
    )
    assert host.stop_calls == [], (
        f"RUN must not stop in this scenario, got {host.stop_calls}"
    )
    rows = {row.worker_name: row for row in core.worker_rows()}
    for worker_name in host.start_workers:
        assert worker_name, "RUN started an unknown container"
        row = rows.get(worker_name)
        assert row is not None, f"RUN started missing Worker {worker_name}"
        assert row.docker_state not in ("duplicate", "missing"), (
            f"RUN started unmanageable Worker {worker_name}: {row.docker_state}"
        )
        assert row.selected, f"RUN started unselected Worker {worker_name}"
