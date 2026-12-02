"""Web Inventory tests: build the app with a core on the Fake Host."""

import time

from fastapi.testclient import TestClient

from agent_orchestrator.app import RECONCILE_INTERVAL_SECONDS, create_app
from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer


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

    assert "beta" not in client.get("/").text
    assert "beta" not in client.get("/workers").text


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
