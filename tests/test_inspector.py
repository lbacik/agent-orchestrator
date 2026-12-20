"""Worker inspector tests: open one Worker in depth via HTMX fragments."""

from pathlib import Path

from fastapi.testclient import TestClient

from agent_orchestrator.app import create_app
from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer, QueueItem
from agent_orchestrator.state_store import StateStore


HX_HEADERS = {"HX-Request": "true"}


def make_client(containers: list[DiscoveredContainer]) -> tuple[TestClient, OrchestratorCore, FakeHost]:
    host = FakeHost(list(containers))
    core = OrchestratorCore(host)
    core.cycle()
    app = create_app(core)
    return TestClient(app), core, host


def alpha_beta() -> list[DiscoveredContainer]:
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


def test_row_offers_inspector_link_as_htmx_fragment() -> None:
    client, _core, _host = make_client(alpha_beta())

    html = client.get("/").text

    assert 'hx-get="/workers/alpha"' in html
    assert 'hx-target="#workers"' in html


def test_opening_inspector_shows_headline_why_next_queue_selection_priority() -> None:
    client, _core, _host = make_client(alpha_beta())

    response = client.get("/workers/alpha")

    assert response.status_code == 200
    html = response.text
    assert 'id="inspector"' in html
    assert "alpha" in html
    # Headline, Why and Next for a new Worker.
    assert "New Worker" in html
    assert "New Workers start unselected with Priority 50." in html
    assert "<dt>Next</dt>" in html
    # Queue Count, Selection and Priority are shown.
    assert "Queue Count" in html
    assert "Selection" in html
    assert "Priority" in html
    assert 'value="50"' in html


def test_inspector_lists_workers_operations_grouped_with_steps() -> None:
    client, core, _host = make_client(alpha_beta())
    core.set_selected("alpha", True)
    core.set_priority("alpha", 80)

    html = client.get("/workers/alpha").text

    groups = core.operation_groups()
    alpha_groups = [
        g for g in groups if any(e.worker_name == "alpha" for e in g.entries)
    ]
    assert alpha_groups != []
    for group in alpha_groups:
        assert group.operation_id in html
    # Steps are rendered as human-readable text.
    assert "alpha" in html
    assert "Selection" in html or "selection" in html or "Selected" in html


def test_while_inspector_open_status_column_shows_only_headline() -> None:
    client, _core, _host = make_client(alpha_beta())

    closed = client.get("/workers").text
    assert closed.count("Next:") >= 2

    opened = client.get("/workers/alpha").text
    # The table stays compact: only the inspector keeps Why/Next.
    assert opened.count("Next:") == 0
    assert opened.count("<dt>Next</dt>") == 1
    assert "New Worker" in opened


def test_inspector_shows_drain_start_time_when_draining(tmp_path: Path) -> None:
    host = FakeHost(
        [
            DiscoveredContainer(
                container_id="c-low",
                worker_name="low",
                engine="engine-a",
                docker_state="running",
                capabilities=("queue",),
            ),
            DiscoveredContainer(
                container_id="c-high",
                worker_name="high",
                engine="engine-a",
                docker_state="running",
                capabilities=("queue",),
            ),
        ]
    )
    host.set_queue_items("high", [QueueItem("org/repo", 1), QueueItem("org/repo", 2)])
    host.set_queue_items("low", [QueueItem("org/repo", 1)])
    store = StateStore(tmp_path / "state.db")
    core = OrchestratorCore(host, store)
    core.cycle()
    core.set_selected("low", True)
    core.set_selected("high", True)
    core.set_priority("high", 90)
    core.set_priority("low", 10)
    core.cycle()
    core.set_running_limit(1)
    core.set_run_enabled(True)
    host.remove_container("c-high")
    host.add_container(
        DiscoveredContainer(
            container_id="c-high",
            worker_name="high",
            engine="engine-a",
            docker_state="stopped",
            capabilities=("queue",),
        )
    )
    core.cycle()
    assert core.drains_in_progress == ("low",)
    started = core.drain_views[0].started_at.isoformat()

    html = TestClient(create_app(core)).get("/workers/low").text

    assert "Drain" in html
    assert started in html


def test_inspector_actions_follow_post_csrf_rules() -> None:
    client, _core, _host = make_client(alpha_beta())
    html = client.get("/workers/alpha").text

    assert 'hx-post="/workers/alpha/selection' in html
    assert 'hx-post="/workers/alpha/priority' in html

    # Non-POST or non-HTMX requests are rejected with 403.
    assert client.get("/workers/alpha/selection").status_code == 403
    assert client.post("/workers/alpha/selection", data={"selected": "on"}).status_code == 403

    # A valid HTMX POST works from the inspector too.
    response = client.post(
        "/workers/alpha/selection?inspector=alpha",
        data={"selected": "on"},
        headers=HX_HEADERS,
    )
    assert response.status_code == 200
    assert 'id="inspector"' in response.text


def test_unknown_worker_inspector_is_404() -> None:
    client, _core, _host = make_client(alpha_beta())

    assert client.get("/workers/nope").status_code == 404


def test_inspector_for_missing_worker_shows_forget_action() -> None:
    client, core, host = make_client(alpha_beta())
    core.set_selected("alpha", True)
    host.remove_container("c-alpha")
    core.cycle()

    html = client.get("/workers/alpha").text

    assert 'id="inspector"' in html
    assert "Missing" in html
    assert "Forget" in html
    assert 'hx-post="/workers/alpha/forget' in html


def test_inspector_for_backoff_worker_shows_clear_backoff_action() -> None:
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

    html = TestClient(create_app(core)).get("/workers/alpha").text

    assert 'id="inspector"' in html
    assert "Clear backoff" in html
    assert 'hx-post="/workers/alpha/backoff/clear' in html
