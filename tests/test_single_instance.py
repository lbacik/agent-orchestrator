"""Single-instance lock and state-volume warning (#18)."""

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from agent_orchestrator.app import create_app
from agent_orchestrator.core import InvalidSettingError, OrchestratorCore
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer
from agent_orchestrator.state_store import StateStore

HX_HEADERS = {"HX-Request": "true"}


def alpha_container() -> DiscoveredContainer:
    return DiscoveredContainer(
        container_id="c-alpha",
        worker_name="alpha",
        engine="engine-a",
        docker_state="running",
    )


def test_second_store_on_same_state_dir_is_read_only(tmp_path: Path) -> None:
    first = StateStore(tmp_path / "state.db")
    second = StateStore(tmp_path / "state.db")
    try:
        assert first.read_only is False
        assert second.read_only is True
    finally:
        first.close()
        second.close()


def test_second_core_refuses_every_operator_action(tmp_path: Path) -> None:
    first_store = StateStore(tmp_path / "state.db")
    second_store = StateStore(tmp_path / "state.db")
    try:
        first_core = OrchestratorCore(FakeHost([alpha_container()]), first_store)
        first_core.cycle()
        second_core = OrchestratorCore(FakeHost([alpha_container()]), second_store)
        second_core.cycle()

        assert second_core.read_only is True

        with pytest.raises(InvalidSettingError):
            second_core.set_selected("alpha", True)
        with pytest.raises(InvalidSettingError):
            second_core.set_priority("alpha", 80)
        with pytest.raises(InvalidSettingError):
            second_core.set_running_limit(3)
        with pytest.raises(InvalidSettingError):
            second_core.set_run_enabled(True)
        with pytest.raises(InvalidSettingError):
            second_core.forget_worker("alpha")

        # Nothing changed in the shared state.
        assert first_store.get_worker("alpha") is not None
        worker = first_store.get_worker("alpha")
        assert worker is not None
        assert worker.selected is False
        assert worker.priority == 50
        assert first_store.get_running_limit() == 1
        assert first_store.is_run_enabled() is False
    finally:
        first_store.close()
        second_store.close()


def test_read_only_panel_shows_banner_and_disabled_controls(tmp_path: Path) -> None:
    first_store = StateStore(tmp_path / "state.db")
    second_store = StateStore(tmp_path / "state.db")
    try:
        first_core = OrchestratorCore(FakeHost([alpha_container()]), first_store)
        first_core.cycle()
        second_core = OrchestratorCore(FakeHost([alpha_container()]), second_store)
        second_core.cycle()

        html = TestClient(create_app(second_core)).get("/").text

        assert "Read-only" in html
        assert "state lock" in html.lower() or "state lock" in html
        assert "disabled" in html
    finally:
        first_store.close()
        second_store.close()


def test_posts_to_read_only_instance_do_not_change_settings(tmp_path: Path) -> None:
    first_store = StateStore(tmp_path / "state.db")
    second_store = StateStore(tmp_path / "state.db")
    try:
        first_core = OrchestratorCore(FakeHost([alpha_container()]), first_store)
        first_core.cycle()
        second_core = OrchestratorCore(FakeHost([alpha_container()]), second_store)
        second_core.cycle()
        client = TestClient(create_app(second_core))

        for path, data in [
            ("/workers/alpha/selection", {"selected": "on"}),
            ("/workers/alpha/priority", {"priority": "80"}),
            ("/settings/limit", {"limit": "3"}),
            ("/run", {"run": "on"}),
        ]:
            response = client.post(path, data=data, headers=HX_HEADERS)
            assert response.status_code in (200, 403)
            assert "Read-only" in response.text or "Read-only" in client.get("/").text

        worker = first_store.get_worker("alpha")
        assert worker is not None
        assert worker.selected is False
        assert worker.priority == 50
        assert first_store.get_running_limit() == 1
        assert first_store.is_run_enabled() is False
    finally:
        first_store.close()
        second_store.close()


def test_state_dir_not_mounted_shows_warning(tmp_path: Path) -> None:
    store = StateStore(tmp_path / "state.db")
    try:
        core = OrchestratorCore(FakeHost([alpha_container()]), store)
        core.cycle()
        html = TestClient(create_app(core)).get("/").text
        assert "mounted volume" in html.lower() or "mounted volume" in html
        assert "lost on restart" in html.lower() or "lost on restart" in html
    finally:
        store.close()


def test_state_dir_mounted_hides_warning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import os.path

    monkeypatch.setattr(os.path, "ismount", lambda _path: True)
    store = StateStore(tmp_path / "state.db")
    try:
        core = OrchestratorCore(FakeHost([alpha_container()]), store)
        core.cycle()
        html = TestClient(create_app(core)).get("/").text
        assert "lost on restart" not in html.lower()
    finally:
        store.close()
