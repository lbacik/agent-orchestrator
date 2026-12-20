"""Collapsible state is preserved across HTMX swaps (issue #126)."""

from tests.test_issue_117 import alpha_beta, make_client


def test_details_default_collapsed_on_initial_render_and_refresh_fragment() -> None:
    client, _core, _host = make_client(alpha_beta())
    for path in ("/", "/workers"):
        html = client.get(path).text
        assert '<details id="operation-log" class="panel c-log">' in html


def test_page_carries_generic_details_state_preservation() -> None:
    client, _core, _host = make_client(alpha_beta())
    html = client.get("/").text
    assert "htmx:beforeSwap" in html
    assert "htmx:afterSwap" in html
    assert 'querySelectorAll("details[id]")' in html
