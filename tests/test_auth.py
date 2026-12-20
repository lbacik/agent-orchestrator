"""Operator authentication: sign-in, sign-out and unauthenticated denial."""

import pytest
from fastapi.testclient import TestClient

from agent_orchestrator.app import create_app
from agent_orchestrator.auth import (
    AuthConfig,
    InvalidAuthConfigError,
    hash_password,
    load_auth_config,
    verify_password,
)
from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer

PASSWORD = "correct horse"
CONFIG = AuthConfig("operator", hash_password(PASSWORD, iterations=1000))
HX = {"HX-Request": "true"}


def make_client(
    auth: AuthConfig | None = CONFIG, base_url: str = "http://testserver"
) -> TestClient:
    host = FakeHost(
        [
            DiscoveredContainer(
                container_id="c-alpha",
                worker_name="alpha",
                engine="engine-a",
                docker_state="running",
            )
        ]
    )
    core = OrchestratorCore(host)
    core.cycle()
    return TestClient(create_app(core, auth=auth), base_url=base_url)


def sign_in(
    client: TestClient,
    password: str = PASSWORD,
    headers: dict[str, str] | None = None,
) -> int:
    response = client.post(
        "/login",
        data={"username": "operator", "password": password},
        follow_redirects=False,
        headers=headers,
    )
    return response.status_code


def test_unauthenticated_requests_are_denied() -> None:
    client = make_client()
    assert client.get("/", headers={"accept": "text/html"}, follow_redirects=False).status_code == 303
    assert client.get("/workers", headers=HX).status_code == 401
    assert client.get("/workers", headers=HX).headers["HX-Redirect"] == "/login"
    assert client.get("/operations/export").status_code == 401
    assert client.get("/workers/alpha").status_code == 401
    assert client.get("/openapi.json").status_code == 401
    for path in ("/run", "/settings/limit", "/workers/alpha/priority"):
        assert client.post(path, data={"run": "on"}).status_code == 401
        assert client.post(path, data={"run": "on"}, headers=HX).status_code == 401


def test_login_page_and_assets_are_public() -> None:
    client = make_client()
    assert client.get("/login").status_code == 200
    assert client.get("/static/app.css").status_code == 200


def test_wrong_password_is_rejected_and_throttled() -> None:
    client = make_client()
    for _ in range(5):
        assert sign_in(client, "nope") == 401
    assert sign_in(client, PASSWORD) == 429
    assert client.get("/workers", headers=HX).status_code == 401


def test_sign_in_use_panel_and_sign_out() -> None:
    client = make_client()
    assert sign_in(client) == 303
    page = client.get("/")
    assert page.status_code == 200
    assert "alpha" in page.text
    assert "Sign out" in page.text
    assert client.get("/workers", headers=HX).status_code == 200
    assert client.get("/operations/export").status_code == 200
    assert client.post("/logout", follow_redirects=False).status_code == 303
    assert client.get("/workers", headers=HX).status_code == 401


def test_state_change_protections_still_apply_when_signed_in() -> None:
    client = make_client()
    sign_in(client)
    assert client.post("/run", data={"run": "on"}).status_code == 403
    foreign = {**HX, "Origin": "https://evil.example"}
    assert client.post("/run", data={"run": "on"}, headers=foreign).status_code == 403
    assert client.post("/run", data={"run": "on"}, headers=HX).status_code == 200


def test_cross_origin_login_and_logout_are_forbidden() -> None:
    client = make_client()
    foreign = {"Origin": "https://evil.example"}
    assert sign_in(client, headers=foreign) == 403
    sign_in(client)
    assert client.post("/logout", headers=foreign).status_code == 403
    assert client.get("/workers", headers=HX).status_code == 200


def test_cookie_flags_over_loopback_and_https_proxy() -> None:
    http_client = make_client(base_url="http://127.0.0.1:8000")
    response = http_client.post(
        "/login", data={"username": "operator", "password": PASSWORD}, follow_redirects=False
    )
    cookie = response.headers["set-cookie"].lower()
    assert "httponly" in cookie and "samesite=strict" in cookie
    assert "secure" not in cookie
    assert http_client.get("/workers", headers=HX).status_code == 200

    proxied = make_client()
    response = proxied.post(
        "/login",
        data={"username": "operator", "password": PASSWORD},
        headers={
            "X-Forwarded-Proto": "https",
            "Origin": "https://testserver",
        },
        follow_redirects=False,
    )
    assert response.status_code == 303
    assert "secure" in response.headers["set-cookie"].lower()


def test_auth_disabled_leaves_panel_open() -> None:
    client = make_client(auth=None)
    assert client.get("/workers", headers=HX).status_code == 200
    assert "Sign out" not in client.get("/").text


def test_password_hash_roundtrip() -> None:
    stored = hash_password("pw", iterations=1000)
    assert verify_password("pw", stored)
    assert not verify_password("other", stored)
    assert not verify_password("pw", "garbage")


def test_load_auth_config() -> None:
    assert load_auth_config({}) is None
    assert load_auth_config({"AGENT_ORCHESTRATOR_AUTH_ENABLED": "false"}) is None
    stored = hash_password("pw", iterations=1000)
    env = {
        "AGENT_ORCHESTRATOR_AUTH_ENABLED": "true",
        "AGENT_ORCHESTRATOR_AUTH_USERNAME": "op",
        "AGENT_ORCHESTRATOR_AUTH_PASSWORD_HASH": stored,
        "AGENT_ORCHESTRATOR_AUTH_SESSION_HOURS": "2",
    }
    config = load_auth_config(env)
    assert config == AuthConfig("op", stored, 7200.0)
    for drop in ("AGENT_ORCHESTRATOR_AUTH_USERNAME", "AGENT_ORCHESTRATOR_AUTH_PASSWORD_HASH"):
        with pytest.raises(InvalidAuthConfigError):
            load_auth_config({k: v for k, v in env.items() if k != drop})
    with pytest.raises(InvalidAuthConfigError):
        load_auth_config({**env, "AGENT_ORCHESTRATOR_AUTH_SESSION_HOURS": "0"})
    with pytest.raises(InvalidAuthConfigError):
        load_auth_config({**env, "AGENT_ORCHESTRATOR_AUTH_ENABLED": "maybe"})
