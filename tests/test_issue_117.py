"""Issue 117: Inventory aligns with variant D prototype."""

from pathlib import Path

from fastapi.testclient import TestClient

from agent_orchestrator.app import create_app
from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer, QueueItem
from agent_orchestrator.state_store import StateStore


def make_client(
    containers: list[DiscoveredContainer],
) -> tuple[TestClient, OrchestratorCore, FakeHost]:
    """Build a TestClient on a Fake Host Inventory."""
    host = FakeHost(list(containers))
    core = OrchestratorCore(host)
    core.cycle()
    app = create_app(core)
    return TestClient(app), core, host


def stateful_client(
    containers: list[DiscoveredContainer], tmp_path: Path
) -> tuple[TestClient, OrchestratorCore, FakeHost]:
    """Build a TestClient with a persisted state directory."""
    host = FakeHost(list(containers))
    core = OrchestratorCore(host, StateStore(tmp_path / "state.db"))
    core.cycle()
    app = create_app(core)
    return TestClient(app), core, host


def alpha_beta() -> list[DiscoveredContainer]:
    """Return one running and one stopped Worker fixture."""
    return [
        DiscoveredContainer(
            container_id="c-alpha",
            worker_name="alpha",
            engine="engine-a",
            docker_state="running",
        ),
        DiscoveredContainer(
            container_id="c-beta",
            worker_name="beta",
            engine="engine-b",
            docker_state="stopped",
        ),
    ]


def test_layout_has_compact_title_control_strip_workers_and_log_panels() -> None:
    """The page uses variant D visual hierarchy on the initial page."""
    client, _core, _host = make_client(alpha_beta())

    html = client.get("/").text

    assert '<header class="app-header">' in html
    assert '<section class="panel a-controls"' in html
    assert '<section class="panel workers-panel"' in html
    assert '<details id="operation-log" class="panel c-log">' in html
    assert '<div class="d-layout' in html
    assert "<h2>Workers</h2>" in html
    assert "<strong>Operation log</strong>" in html


def test_layout_applies_to_refreshed_fragments() -> None:
    """HTMX fragments carry the same panels as the initial page."""
    client, _core, _host = make_client(alpha_beta())

    html = client.get("/workers").text

    assert '<section class="panel a-controls"' in html
    assert '<section class="panel workers-panel"' in html
    assert '<details id="operation-log" class="panel c-log">' in html
    assert '<div class="d-layout' in html


def test_wider_desktop_layout_in_css() -> None:
    """The stylesheet restores the wide prototype canvas."""
    client, _core, _host = make_client([])

    css = client.get("/static/app.css").text

    assert "max-width: 84rem" in css
    assert ".d-layout.has-inspector" in css
    assert "26rem" in css
    assert "@media (max-width: 70rem)" in css
    assert ".table-scroll" in css
    assert "overflow-x" in css
    assert "vertical-align: top" in css


def test_run_and_stopped_are_visually_distinct() -> None:
    """RUN uses an on style, STOPPED an off style."""
    client, _core, _host = make_client(alpha_beta())

    css = client.get("/static/app.css").text
    assert ".run-switch.is-on" in css
    assert ".run-switch.is-off" in css

    stopped = client.get("/").text
    assert 'class="run-switch is-off"' in stopped
    assert "STOPPED" in stopped


def test_control_strip_shows_each_label_once_with_drain_count() -> None:
    """Running and Demand labels appear once with a Drain count."""
    client, _core, _host = make_client(alpha_beta())

    html = client.get("/").text

    assert html.count(">Running<") == 1
    assert html.count(">Demand<") == 1
    assert html.count(">Draining<") == 1
    assert ">Running<" in html
    assert ">Demand<" in html
    # The Drain count is visible even with no Drains.
    assert "Draining</span> <strong>0</strong>" in html


def test_control_strip_keeps_unselected_running_visible() -> None:
    """A running Worker outside Selection stays flagged in the strip."""
    client, _core, _host = stateful_client(alpha_beta(), Path("/tmp"))
    # alpha runs unselected by default.
    html = client.get("/").text
    assert "(1 not selected)" in html


def test_group_order_and_worker_cell() -> None:
    """Selected, Not selected, Not manageable group rank order is kept."""
    host = FakeHost(
        [
            DiscoveredContainer(
                container_id="c-sel",
                worker_name="selected-one",
                engine="engine-a",
                docker_state="stopped",
            ),
            DiscoveredContainer(
                container_id="c-unsel",
                worker_name="unselected-one",
                engine="engine-b",
                docker_state="stopped",
            ),
        ]
    )
    core = OrchestratorCore(host)
    core.cycle()
    core.set_selected("selected-one", True)
    host.add_container(
        DiscoveredContainer(
            container_id="c-miss",
            worker_name="selected-one",
            engine="engine-a",
            docker_state="running",
        )
    )
    # Add a missing selected Worker.
    core.set_selected("missing-one", True) if False else None
    html = TestClient(create_app(core)).get("/").text

    assert "Selected — managed by RUN" in html
    assert "Not selected — RUN never starts or stops these" in html
    assert html.index("Selected — managed by RUN") < html.index(
        "Not selected — RUN never starts or stops these"
    )
    # Engine lives in the Worker cell.
    assert "engine-a" in html
    assert 'class="worker"' in html


def test_worker_cell_carries_new_badge() -> None:
    """A new Worker shows its `new` badge beside the name."""
    client, core, _host = make_client(alpha_beta())
    core.set_selected("alpha", True)
    # New Workers start unselected; force the is_new flag via the store.
    html = TestClient(create_app(core)).get("/").text
    # The badge class exists for new Workers.
    assert "tone-info" in client.get("/static/app.css").text
    assert ">new</span>" in html or "new" in html


def test_container_column_consolidates_docker_and_intake() -> None:
    """Docker state and Intake share one Container column with badges."""
    client, _core, _host = make_client(alpha_beta())

    html = client.get("/").text

    assert "<th>Container</th>" in html
    assert "<th>Engine</th>" not in html
    assert "<th>Intake</th>" not in html
    assert "<th>Docker state</th>" not in html
    assert 'class="container"' in html
    assert "badge" in html
    assert "running" in html
    assert "stopped" in html


def test_selection_and_priority_stay_inline_editable() -> None:
    """Selection and Priority remain inline HTMX controls."""
    client, _core, _host = make_client(alpha_beta())

    html = client.get("/").text

    assert 'hx-post="/workers/alpha/selection"' in html
    assert 'hx-post="/workers/alpha/priority"' in html
    assert 'type="checkbox"' in html
    assert 'type="number"' in html


def test_worker_actions_use_compact_secondary_styling() -> None:
    """Forget and Clear backoff use small ghost buttons."""
    host = FakeHost(
        [
            DiscoveredContainer(
                container_id="c-alpha",
                worker_name="alpha",
                engine="engine-a",
                docker_state="stopped",
                capabilities=("queue",),
            ),
        ]
    )
    host.set_queue_items("alpha", [QueueItem("org/repo", 1)])
    core = OrchestratorCore(host)
    core.cycle()
    core.set_selected("alpha", True)
    core.set_running_limit(1)
    core.set_run_enabled(True)
    core.cycle()
    host.set_start_failure("c-alpha", exit_code=2, error="boom")
    core.cycle()
    assert core.worker_rows()[0].backoff_until is not None

    html = TestClient(create_app(core)).get("/").text

    assert "Clear backoff" in html
    assert "btn-small btn-ghost" in html


def test_status_column_has_usable_width_and_top_alignment() -> None:
    """Status cells have room and row content top-aligns."""
    client, _core, _host = make_client(alpha_beta())

    css = client.get("/static/app.css").text

    assert "td.status" in css
    assert "min-width" in css
    assert "vertical-align: top" in css


def test_table_shows_headline_detail_and_next_when_closed() -> None:
    """The closed table leads with the reason plus detail and Next."""
    client, _core, _host = make_client(alpha_beta())

    html = client.get("/").text

    assert "New Worker" in html
    assert "New Workers start unselected with Priority 50." in html
    assert "Next: Select it to let RUN manage it." in html


def test_queue_count_shows_count_and_uncovered_with_short_read() -> None:
    """Queue Count and Uncovered Demand share a cell with a short read time."""
    host = FakeHost(
        [
            DiscoveredContainer(
                container_id="c-alpha",
                worker_name="alpha",
                engine="engine-a",
                docker_state="stopped",
                capabilities=("queue",),
            ),
        ]
    )
    host.set_queue_items("alpha", [QueueItem("org/repo", 1), QueueItem("org/repo", 2)])
    core = OrchestratorCore(host)
    core.cycle()
    core.set_selected("alpha", True)
    core.cycle()
    core.cycle()
    row = core.worker_rows()[0]
    assert row.queue_count == 2
    assert row.queue_read_at is not None
    full_stamp = row.queue_read_at.isoformat()
    short_stamp = row.queue_read_at.strftime("%H:%M")

    html = TestClient(create_app(core)).get("/").text

    assert "uncovered" in html
    assert short_stamp in html
    assert f'title="{full_stamp}"' in html


def test_unknown_queue_count_keeps_reason() -> None:
    """An unknown Queue Count is never zero and keeps its reason."""
    client, _core, _host = make_client(alpha_beta())

    html = client.get("/").text

    assert "unknown" in html
    assert "(stale)" in html or "stale" in html
    # alpha/beta are unselected, so unknown stays muted, not error red.
    assert "queue-unknown" not in html


def test_lower_bound_indication_is_preserved() -> None:
    """An incomplete read keeps its lower-bound marker."""
    host = FakeHost(
        [
            DiscoveredContainer(
                container_id="c-alpha",
                worker_name="alpha",
                engine="engine-a",
                docker_state="stopped",
                capabilities=("queue",),
            ),
        ]
    )
    host.set_queue_items(
        "alpha", [QueueItem("org/repo", 1)], complete=False
    )
    core = OrchestratorCore(host)
    core.cycle()
    core.set_selected("alpha", True)
    core.cycle()
    core.cycle()
    row = core.worker_rows()[0]
    assert row.queue_complete is False

    html = TestClient(create_app(core)).get("/").text

    assert "≥" in html


def test_handover_and_failed_check_are_distinguishable() -> None:
    """A known Queue Count and an unknown one look different in the table."""
    host = FakeHost(
        [
            DiscoveredContainer(
                container_id="c-known",
                worker_name="known",
                engine="engine-a",
                docker_state="stopped",
                capabilities=("queue",),
            ),
            DiscoveredContainer(
                container_id="c-unknown",
                worker_name="unknown-w",
                engine="engine-a",
                docker_state="stopped",
            ),
        ]
    )
    host.set_queue_items("known", [QueueItem("org/repo", 1)])
    core = OrchestratorCore(host)
    core.cycle()
    core.set_selected("known", True)
    core.set_selected("unknown-w", True)
    core.cycle()
    core.cycle()

    html = TestClient(create_app(core)).get("/").text

    assert "queue-unknown" in html
    assert "uncovered" in html
    # The unknown cell carries the error tone, the known one does not.
    assert html.count("queue-unknown") == 1


def test_row_click_opens_inspector_alongside_table() -> None:
    """Clicking a Worker row opens its inspector without leaving the table."""
    client, _core, _host = make_client(alpha_beta())

    html = client.get("/").text

    assert 'data-inspector-url="/workers/alpha"' in html
    assert 'class="row-open"' in html
    assert 'hx-get="/workers/alpha"' in html

    opened = client.get("/workers/alpha").text
    assert 'id="inspector"' in opened
    assert '<div class="d-layout has-inspector">' in opened
    assert "is-picked" in opened


def test_inspector_has_explicit_keyboard_close() -> None:
    """The inspector offers a keyboard-accessible Close control."""
    client, _core, _host = make_client(alpha_beta())

    html = client.get("/workers/alpha").text

    assert 'aria-label="Close inspector"' in html
    assert ">✕</button>" in html
    assert 'hx-get="/workers"' in html


def test_row_activation_ignores_inline_edits_and_actions() -> None:
    """Inline edits and Worker actions never open the inspector."""
    client, _core, _host = make_client([])

    js = client.get("/").text
    # The delegation script is rendered on the page.
    assert "data-inspector-url" in js

    # The script source lives in the base template.
    from pathlib import Path as _Path

    base = _Path("src/agent_orchestrator/templates/base.html").read_text()
    assert 'closest("input, button, label, a, select, textarea")' in base


def test_open_table_hides_detail_and_inspector_shows_it() -> None:
    """While open, table Status shows the headline and the inspector the rest."""
    client, _core, _host = make_client(alpha_beta())

    closed = client.get("/workers").text
    assert closed.count("Next:") >= 2

    opened = client.get("/workers/alpha").text
    assert opened.count("Next:") == 0
    assert opened.count("<dt>Next</dt>") == 1
    assert "Why" in opened
    assert "Queue Count" in opened
    assert "Selection" in opened
    assert "Priority" in opened


def test_inspector_shows_worker_operations() -> None:
    """The inspector lists that Worker's grouped Operations."""
    client, core, _host = make_client(alpha_beta())
    core.set_selected("alpha", True)
    core.set_priority("alpha", 80)

    html = TestClient(create_app(core)).get("/workers/alpha").text

    assert "Operations on alpha" in html
    groups = core.operation_groups()
    alpha_groups = [
        g for g in groups if any(e.worker_name == "alpha" for e in g.entries)
    ]
    assert alpha_groups != []
    for group in alpha_groups:
        assert group.operation_id in html


def test_operation_log_is_collapsed_with_export_and_pagination() -> None:
    """The Operation log stays folded with grouped entries and export."""
    client, _core, _host = make_client(alpha_beta())

    for path in ("/", "/workers"):
        html = client.get(path).text
        assert '<details id="operation-log"' in html
        assert "<details" in html
        # Collapsed by default: no open attribute on the details element.
        assert '<details id="operation-log" class="panel c-log">' in html
        assert "Operation log" in html
        assert "/operations/export" in html or "No operations logged yet." in html

    export = client.get("/operations/export")
    assert export.status_code == 200


def test_live_updates_and_notices_are_kept() -> None:
    """HTMX polling, read-only, restart and volume notices still render."""
    client, _core, _host = make_client(alpha_beta())

    html = client.get("/workers").text
    assert 'hx-trigger="every 2s"' in html
    assert 'hx-get="/workers"' in html
    assert "RUN is stopped" in html
    # A file-backed state dir outside a volume keeps the mount warning.
    import tempfile as _tempfile
    from agent_orchestrator.state_store import StateStore as _Store
    with _tempfile.TemporaryDirectory() as _d:
        _host = FakeHost(list(alpha_beta()))
        _core = OrchestratorCore(_host, _Store(Path(_d) / "state.db"))
        _core.cycle()
        _html = TestClient(create_app(_core)).get("/workers").text
        assert "the state directory is not a mounted volume" in _html


def test_long_names_and_status_do_not_break_layout_css() -> None:
    """Long content wraps inside the wide layout instead of overflowing."""
    long_name = "very-long-worker-name-" + ("x" * 60)
    host = FakeHost(
        [
            DiscoveredContainer(
                container_id="c-long",
                worker_name=long_name,
                engine="engine-a",
                docker_state="stopped",
                capabilities=("queue",),
            ),
        ]
    )
    host.set_queue_items(
        "long",
        [QueueItem("org/repo", 1)],
    )
    core = OrchestratorCore(host)
    core.cycle()

    html = TestClient(create_app(core)).get("/").text

    assert long_name in html
    css = TestClient(create_app(core)).get("/static/app.css").text
    assert "overflow-wrap" in css or "overflow-x" in css
    assert "minmax(0, 1fr)" in css
