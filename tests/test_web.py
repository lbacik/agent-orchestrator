"""Web Inventory tests: build the app with a core on the Fake Host."""

import time
from pathlib import Path

from fastapi.testclient import TestClient

from agent_orchestrator.app import RECONCILE_INTERVAL_SECONDS, create_app
from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer
from agent_orchestrator.state_store import StateStore


def make_client(containers: list[DiscoveredContainer]) -> tuple[TestClient, OrchestratorCore, FakeHost]:
    host = FakeHost(list(containers))
    core = OrchestratorCore(host)
    core.cycle()
    app = create_app(core)
    return TestClient(app), core, host


def test_landing_page_shows_one_row_per_worker() -> None:
    client, _core, _host = make_client(
        [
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
    )

    response = client.get("/")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    html = response.text
    assert "<title>Agent Orchestrator</title>" in html
    assert "Inventory" in html
    assert "alpha" in html
    assert "engine-a" in html
    assert "running" in html
    assert "beta" in html
    assert "engine-b" in html
    assert "stopped" in html
    assert "Fixture data" not in html
    assert 'id="status"' not in html
    assert "https://" not in html


def test_worker_added_and_removed_appears_after_next_cycle_without_restart() -> None:
    client, core, host = make_client(
        [
            DiscoveredContainer(
                container_id="c-alpha",
                worker_name="alpha",
                engine="engine-a",
                docker_state="running",
            ),
        ]
    )
    assert "alpha" in client.get("/").text
    assert "beta" not in client.get("/workers").text

    host.add_container(
        DiscoveredContainer(
            container_id="c-beta",
            worker_name="beta",
            engine="engine-b",
            docker_state="stopped",
        )
    )
    # Same app instance: no new row until the next cycle.
    assert "beta" not in client.get("/").text

    core.cycle()

    assert "beta" in client.get("/").text
    assert "beta" in client.get("/workers").text

    host.remove_container("c-beta")
    assert "beta" in client.get("/").text

    core.cycle()

    # The Worker row is gone; the Operation log keeps the history.
    assert "<td>beta</td>" not in client.get("/").text
    assert "<td>beta</td>" not in client.get("/workers").text


def test_containers_sharing_worker_name_appear_as_one_duplicate_row() -> None:
    client, _core, _host = make_client(
        [
            DiscoveredContainer(
                container_id="c-dup-1",
                worker_name="dup",
                engine="engine-a",
                docker_state="running",
            ),
            DiscoveredContainer(
                container_id="c-dup-2",
                worker_name="dup",
                engine="engine-a",
                docker_state="stopped",
            ),
        ]
    )

    for path in ("/", "/workers"):
        html = client.get(path).text
        assert "dup" in html
        assert "duplicate" in html
        # One row only: the Worker name appears once in the table body.
        assert html.count("<td>dup</td>") == 1


def test_worker_table_refreshes_through_htmx_partial_update() -> None:
    client, _core, _host = make_client(
        [
            DiscoveredContainer(
                container_id="c-alpha",
                worker_name="alpha",
                engine="engine-a",
                docker_state="running",
            ),
        ]
    )

    landing = client.get("/").text
    assert 'hx-get="/workers"' in landing
    assert 'id="workers"' in landing

    fragment = client.get("/workers", headers={"HX-Request": "true"})
    assert fragment.status_code == 200
    assert fragment.headers["content-type"].startswith("text/html")
    html = fragment.text
    assert "<html" not in html
    assert 'id="workers"' in html
    assert "<td>alpha</td>" in html


def test_fixture_status_field_is_gone() -> None:
    client, _core, _host = make_client([])

    assert client.get("/status").status_code == 404
    assert "No Workers found." in client.get("/").text


def test_bundled_htmx_and_css_are_served_by_the_app() -> None:
    client, _core, _host = make_client([])

    htmx = client.get("/static/htmx.min.js")
    assert htmx.status_code == 200
    assert "javascript" in htmx.headers["content-type"]
    assert "htmx" in htmx.text

    css = client.get("/static/app.css")
    assert css.status_code == 200
    assert css.headers["content-type"].startswith("text/css")
    assert "#workers" in css.text


def test_reconciliation_loop_runs_discovery_on_its_own() -> None:
    host = FakeHost(
        [
            DiscoveredContainer(
                container_id="c-alpha",
                worker_name="alpha",
                engine="engine-a",
                docker_state="running",
            ),
        ]
    )
    core = OrchestratorCore(host)
    app = create_app(core)
    calls_before = host.discover_calls

    with TestClient(app):
        deadline = time.monotonic() + 5.0
        while host.discover_calls <= calls_before and time.monotonic() < deadline:
            time.sleep(0.05)

    assert host.discover_calls > calls_before
    assert RECONCILE_INTERVAL_SECONDS <= 2.0


def test_default_app_runs_on_fake_host_seeded_with_demo_workers() -> None:
    client = TestClient(create_app())

    html = client.get("/").text

    assert "demo-alpha" in html
    assert "demo-beta" in html


"""Operator panel (#16): Selection, Priority, Running limit and route guards."""

HX_HEADERS = {"HX-Request": "true"}


def make_stateful_client(
    containers: list[DiscoveredContainer], state_dir: Path
) -> tuple[TestClient, OrchestratorCore, FakeHost]:
    host = FakeHost(list(containers))
    core = OrchestratorCore(host, StateStore(state_dir / "state.db"))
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


def test_get_on_state_changing_routes_gets_403(tmp_path: Path) -> None:
    client, _core, _host = make_stateful_client(alpha_beta(), tmp_path)

    for path in (
        "/workers/alpha/selection",
        "/workers/alpha/priority",
        "/workers/alpha/forget",
        "/settings/limit",
        "/run",
    ):
        assert client.get(path).status_code == 403


def test_post_without_hx_request_gets_403_and_changes_nothing(tmp_path: Path) -> None:
    client, core, _host = make_stateful_client(alpha_beta(), tmp_path)

    response = client.post("/workers/alpha/selection", data={"selected": "on"})

    assert response.status_code == 403
    assert core.worker_rows()[0].selected is False


def test_post_with_foreign_origin_gets_403_and_changes_nothing(tmp_path: Path) -> None:
    client, core, _host = make_stateful_client(alpha_beta(), tmp_path)

    response = client.post(
        "/workers/alpha/selection",
        data={"selected": "on"},
        headers={"HX-Request": "true", "Origin": "http://evil.example"},
    )

    assert response.status_code == 403
    assert core.worker_rows()[0].selected is False


def test_valid_post_changes_selection_from_panel(tmp_path: Path) -> None:
    client, _core, _host = make_stateful_client(alpha_beta(), tmp_path)

    response = client.post(
        "/workers/alpha/selection", data={"selected": "on"}, headers=HX_HEADERS
    )

    assert response.status_code == 200
    assert "checked" in response.text
    assert "Selected, running" in client.get("/").text


def test_valid_post_changes_priority_and_reorders_selected(tmp_path: Path) -> None:
    client, _core, _host = make_stateful_client(alpha_beta(), tmp_path)
    client.post("/workers/alpha/selection", data={"selected": "on"}, headers=HX_HEADERS)
    client.post("/workers/beta/selection", data={"selected": "on"}, headers=HX_HEADERS)

    response = client.post(
        "/workers/beta/priority", data={"priority": "80"}, headers=HX_HEADERS
    )

    assert response.status_code == 200
    html = client.get("/").text
    assert html.index("beta") < html.index("alpha")
    assert 'value="80"' in html


def test_valid_post_changes_running_limit(tmp_path: Path) -> None:
    client, _core, _host = make_stateful_client(alpha_beta(), tmp_path)

    response = client.post(
        "/settings/limit", data={"limit": "3"}, headers=HX_HEADERS
    )

    assert response.status_code == 200
    assert "Running 1 / 3" in client.get("/").text


def test_invalid_priority_is_rejected_with_message_and_changes_nothing(
    tmp_path: Path,
) -> None:
    client, _core, _host = make_stateful_client(alpha_beta(), tmp_path)

    for bad in ("101", "-1", "many"):
        response = client.post(
            "/workers/alpha/priority", data={"priority": bad}, headers=HX_HEADERS
        )
        assert "Priority must be an integer from 0 to 100." in response.text

    assert 'value="50"' in client.get("/").text


def test_invalid_limit_is_rejected_with_message_and_changes_nothing(
    tmp_path: Path,
) -> None:
    client, _core, _host = make_stateful_client(alpha_beta(), tmp_path)

    for bad in ("0", "-2", "many"):
        response = client.post(
            "/settings/limit", data={"limit": bad}, headers=HX_HEADERS
        )
        assert "Running limit must be an integer of 1 or more." in response.text

    assert "Running 1 / 1" in client.get("/").text


def test_panel_shows_settings_after_core_restart_on_same_state_dir(
    tmp_path: Path,
) -> None:
    client, core, host = make_stateful_client(alpha_beta(), tmp_path)
    client.post("/workers/alpha/selection", data={"selected": "on"}, headers=HX_HEADERS)
    client.post("/workers/alpha/priority", data={"priority": "80"}, headers=HX_HEADERS)
    client.post("/settings/limit", data={"limit": "3"}, headers=HX_HEADERS)
    assert "Selected, running" in client.get("/").text

    restarted_host = FakeHost(alpha_beta())
    restarted = OrchestratorCore(restarted_host, StateStore(tmp_path / "state.db"))
    restarted.cycle()
    restarted_html = TestClient(create_app(restarted)).get("/").text

    assert "Selected, running" in restarted_html
    assert 'value="80"' in restarted_html
    assert "Running 1 / 3" in restarted_html
    assert core.running_limit == restarted.running_limit == 3


def test_missing_worker_shows_forget_which_removes_its_settings(
    tmp_path: Path,
) -> None:
    client, core, host = make_stateful_client(alpha_beta(), tmp_path)
    client.post("/workers/alpha/selection", data={"selected": "on"}, headers=HX_HEADERS)
    client.post("/workers/alpha/priority", data={"priority": "80"}, headers=HX_HEADERS)

    host.remove_container("c-alpha")
    core.cycle()

    html = client.get("/").text
    assert "Missing" in html
    assert "Selected, but no container with this Worker name is on the host." in html
    assert "Kept until you forget it or it comes back." in html
    assert "Forget" in html
    assert html.count("Forget") == 1

    response = client.post(
        "/workers/alpha/forget", headers=HX_HEADERS
    )
    assert response.status_code == 200
    # The Worker row is gone; the Operation log keeps the history.
    assert "<td>alpha</td>" not in TestClient(create_app(core)).get("/workers").text


def test_control_strip_shows_running_and_unselected_running_counts(
    tmp_path: Path,
) -> None:
    client, _core, _host = make_stateful_client(alpha_beta(), tmp_path)
    client.post("/settings/limit", data={"limit": "2"}, headers=HX_HEADERS)

    html = client.get("/").text

    assert "Running 1 / 2" in html
    assert "(1 not selected)" in html


def test_rows_group_selected_before_not_selected_before_not_manageable(
    tmp_path: Path,
) -> None:
    client, core, host = make_stateful_client(alpha_beta(), tmp_path)
    client.post("/workers/beta/selection", data={"selected": "on"}, headers=HX_HEADERS)
    host.add_container(
        DiscoveredContainer(
            container_id="c-dup-1",
            worker_name="dup",
            engine="engine-a",
            docker_state="running",
        )
    )
    host.add_container(
        DiscoveredContainer(
            container_id="c-dup-2",
            worker_name="dup",
            engine="engine-a",
            docker_state="stopped",
        )
    )
    core.cycle()

    html = client.get("/").text

    assert "Selected" in html
    assert "Not selected" in html
    assert "Not manageable" in html
    assert html.index("Selected") < html.index("Not selected")
    assert html.index("Not selected") < html.index("Not manageable")
    assert "Duplicate Worker name: 2 containers" in html
    assert "Unmanaged until only one container has this name." in html


def test_status_column_states_headline_detail_and_next(tmp_path: Path) -> None:
    client, _core, _host = make_stateful_client(alpha_beta(), tmp_path)

    html = client.get("/").text

    assert "New Worker" in html
    assert "New Workers start unselected with Priority 50." in html
    assert "Next: Select it to let RUN manage it." in html


def test_valid_post_toggles_run(tmp_path: Path) -> None:
    client, _core, _host = make_stateful_client(alpha_beta(), tmp_path)

    assert "STOPPED" in client.get("/").text

    response = client.post("/run", data={"run": "on"}, headers=HX_HEADERS)

    assert response.status_code == 200
    assert "STOPPED" not in client.get("/").text

    client.post("/run", data={"run": "off"}, headers=HX_HEADERS)

    assert "STOPPED" in client.get("/").text


def test_valid_post_unselects_when_checkbox_is_absent(tmp_path: Path) -> None:
    client, _core, _host = make_stateful_client(alpha_beta(), tmp_path)
    client.post("/workers/alpha/selection", data={"selected": "on"}, headers=HX_HEADERS)
    assert "Selected, running" in client.get("/").text

    response = client.post("/workers/alpha/selection", data={}, headers=HX_HEADERS)

    assert response.status_code == 200
    assert "Selected, running" not in client.get("/").text
