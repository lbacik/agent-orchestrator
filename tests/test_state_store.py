"""State store: operator settings persist in SQLite in the state directory."""

from pathlib import Path

from agent_orchestrator.state_store import (
    DEFAULT_PRIORITY,
    DEFAULT_RUNNING_LIMIT,
    StateStore,
)


def open_store(state_dir: Path) -> StateStore:
    return StateStore(state_dir / "state.db")


def test_first_install_starts_with_run_off_and_limit_one(tmp_path: Path) -> None:
    store = open_store(tmp_path)

    assert store.is_run_enabled() is False
    assert store.get_running_limit() == DEFAULT_RUNNING_LIMIT == 1


def test_new_worker_starts_unselected_with_priority_50(tmp_path: Path) -> None:
    store = open_store(tmp_path)

    settings = store.ensure_worker("alpha")

    assert settings.worker_name == "alpha"
    assert settings.selected is False
    assert settings.priority == DEFAULT_PRIORITY == 50
    assert settings.is_new is True


def test_selection_priority_limit_and_run_survive_reopen(tmp_path: Path) -> None:
    store = open_store(tmp_path)
    store.ensure_worker("alpha")
    store.set_selected("alpha", True)
    store.set_priority("alpha", 80)
    store.set_running_limit(3)
    store.set_run_enabled(True)

    reopened = open_store(tmp_path)

    assert reopened.get_worker("alpha") is not None
    worker = reopened.get_worker("alpha")
    assert worker is not None
    assert worker.selected is True
    assert worker.priority == 80
    assert reopened.get_running_limit() == 3
    assert reopened.is_run_enabled() is True


def test_recreated_worker_keeps_settings_by_name(tmp_path: Path) -> None:
    store = open_store(tmp_path)
    store.ensure_worker("alpha")
    store.set_selected("alpha", True)
    store.set_priority("alpha", 80)
    store.clear_new("alpha")

    reopened = open_store(tmp_path)
    settings = reopened.ensure_worker("alpha")

    assert settings.selected is True
    assert settings.priority == 80
    assert settings.is_new is False


def test_forget_removes_worker_settings(tmp_path: Path) -> None:
    store = open_store(tmp_path)
    store.ensure_worker("alpha")
    store.set_selected("alpha", True)

    store.remove_worker("alpha")

    assert open_store(tmp_path).get_worker("alpha") is None


def test_unknown_worker_has_no_settings(tmp_path: Path) -> None:
    store = open_store(tmp_path)

    assert store.get_worker("ghost") is None


def test_engine_is_remembered_for_missing_workers(tmp_path: Path) -> None:
    store = open_store(tmp_path)
    store.ensure_worker("alpha", engine="engine-a")

    assert open_store(tmp_path).ensure_worker("alpha").engine == "engine-a"


def test_known_worker_names_lists_stored_workers(tmp_path: Path) -> None:
    store = open_store(tmp_path)
    store.ensure_worker("beta", engine="engine-b")
    store.ensure_worker("alpha", engine="engine-a")

    assert open_store(tmp_path).known_worker_names() == ["alpha", "beta"]
