import pytest
from fastapi.testclient import TestClient

from agent_orchestrator.app import create_app


@pytest.fixture
def client() -> TestClient:
    return TestClient(create_app())


def test_landing_page_renders_status_field_with_local_assets(client: TestClient) -> None:
    response = client.get("/")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    html = response.text
    assert "<title>Agent Orchestrator</title>" in html
    assert '<script src="/static/htmx.min.js"></script>' in html
    assert '<link rel="stylesheet" href="/static/app.css">' in html
    assert 'id="status"' in html
    assert 'hx-get="/status"' in html
    assert "https://" not in html


def test_status_fragment_replaces_status_field_with_fixture_data(client: TestClient) -> None:
    response = client.get("/status", headers={"HX-Request": "true"})

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    html = response.text
    assert "<html" not in html
    assert html.lstrip().startswith('<div id="status"')
    assert "Fixture data" in html
    assert "<dd>Idle</dd>" in html
    assert "Workers" not in html


def test_bundled_htmx_and_css_are_served_by_the_app(client: TestClient) -> None:
    htmx = client.get("/static/htmx.min.js")
    assert htmx.status_code == 200
    assert "javascript" in htmx.headers["content-type"]
    assert "htmx" in htmx.text

    css = client.get("/static/app.css")
    assert css.status_code == 200
    assert css.headers["content-type"].startswith("text/css")
    assert "#status" in css.text
