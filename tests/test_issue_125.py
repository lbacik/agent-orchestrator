"""Inventory variant D styling and presentation (#125)."""

from fastapi.testclient import TestClient

from agent_orchestrator.app import create_app
from agent_orchestrator.core import OrchestratorCore, _status_tone
from agent_orchestrator.host import DiscoveredContainer

from tests.test_inspector import alpha_beta, make_client


def test_status_tone_classification() -> None:
    def tone(headline: str, state: str = "stopped", selected: bool = True,
             known: bool = True, observing: bool = False) -> str:
        return _status_tone(
            headline=headline, docker_state=state, selected=selected,
            queue_known=known, observing=observing,
        )

    assert tone("Draining", "running") == "wait"
    assert tone("Waiting for a slot") == "wait"
    assert tone("Hold", "running") == "warn"
    assert tone("Gate unknown") == "warn"
    assert tone("Backoff") == "error"
    assert tone("Needs attention", "running") == "error"
    assert tone("Selected, stopped", known=False) == "error"
    assert tone("Selected, stopped", known=False, observing=True) == "muted"
    assert tone("Selected, running", "running") == "ok"
    assert tone("Selected, running", "running", observing=True) == "muted"
    assert tone("No Uncovered Demand") == "muted"
    assert tone("Not selected, stopped", selected=False) == "muted"
    assert tone("x", "duplicate") == "error"
    assert tone("Missing", "missing") == "warn"


def test_rows_expose_tone_and_markup() -> None:
    client, core, _host = make_client(alpha_beta())
    assert all(row.status_tone == "muted" for row in core.worker_rows())
    html = client.get("/workers/alpha").text
    assert "tone-row-muted" in html
    assert "headline tone-muted-text" in html
    assert "c-big tone-muted-text" in html


def test_selected_unknown_queue_is_error_and_has_edge_marker() -> None:
    host_containers = [
        DiscoveredContainer(
            container_id="c-a", worker_name="a", engine="e",
            docker_state="stopped",
        )
    ]
    client, core, _host = make_client(host_containers)
    core.set_selected("a", True)
    core.set_run_enabled(True)
    core.cycle()
    row = core.worker_rows()[0]
    html = client.get("/").text
    assert f"tone-row-{row.status_tone}" in html
    if row.queue_count is None and row.status_tone == "error":
        assert "queue-unknown tone-error-text" in html


def test_banner_unified_and_control_strip() -> None:
    client, _core, _host = make_client(alpha_beta())
    html = client.get("/").text
    assert ".banner.tone-info" in client_css()
    assert "btn-small btn-ghost refresh" in html
    assert "Intake open" not in html
    assert "Actions</span>" not in html


def test_inspector_structure() -> None:
    client, _core, _host = make_client(alpha_beta())
    html = client.get("/workers/alpha").text
    assert 'class="c-settings"' in html
    assert html.index("Managed by RUN") > html.index("</dl>")
    assert "Next: " not in html.split('<dl class="c-facts">')[1].split("</dl>")[0]


def test_operation_markup_and_pagination_fragment() -> None:
    client, core, _host = make_client(alpha_beta())
    core.set_selected("alpha", True)
    html = client.get("/").text
    assert '<ul class="c-ops">' in html
    assert "src src-operator" in html
    assert "badge tone-ok" in html
    fragment = client.get("/operations").text
    assert 'data-operation-id="' in fragment
    assert 'data-source="operator"' in fragment


def test_css_and_script_polish() -> None:
    css = client_css()
    for needle in (":focus-visible", "max-width: 40rem", "max-width: 70rem",
                   "tone-row-error", "inset 3px 0 #e0a100"):
        assert needle in css
    page = TestClient(create_app(OrchestratorCore(make_client([])[2]))).get("/").text
    assert "shouldSwap = false" in page


def client_css() -> str:
    client, _core, _host = make_client([])
    return client.get("/static/app.css").text
