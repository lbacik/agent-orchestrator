"""Configurable polling intervals for the Orchestrator.

Operators on resource-constrained hosts trade slower refreshes for less
background CPU and Docker activity through deployment configuration. All
seven intervals are read at startup from the process environment, with
fallback to a local ``.env`` file in the working directory where the
process starts. Process environment wins over the ``.env`` file, and the
``.env`` file wins over the built-in defaults.
"""

import math
import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

RECONCILE_ENV_VAR = "AGENT_ORCHESTRATOR_RECONCILE_INTERVAL_SECONDS"
PANEL_ENV_VAR = "AGENT_ORCHESTRATOR_PANEL_REFRESH_SECONDS"
QUEUE_ENV_VAR = "AGENT_ORCHESTRATOR_QUEUE_REFRESH_SECONDS"
PROBE_ENV_VAR = "AGENT_ORCHESTRATOR_PROBE_REFRESH_SECONDS"
GATE_ENV_VAR = "AGENT_ORCHESTRATOR_GATE_REFRESH_SECONDS"
GATE_STOPPED_ENV_VAR = "AGENT_ORCHESTRATOR_GATE_STOPPED_REFRESH_SECONDS"
GATE_UNSELECTED_ENV_VAR = "AGENT_ORCHESTRATOR_GATE_UNSELECTED_REFRESH_SECONDS"

DEFAULT_RECONCILE_SECONDS = 1.0
DEFAULT_PANEL_SECONDS = 2.0
DEFAULT_QUEUE_SECONDS = 60.0
DEFAULT_PROBE_SECONDS = 120.0
DEFAULT_GATE_SECONDS = 60.0
DEFAULT_GATE_STOPPED_SECONDS = 120.0
DEFAULT_GATE_UNSELECTED_SECONDS = 600.0

DEFAULT_DOTENV_PATH = Path(".env")


class InvalidIntervalError(ValueError):
    """A polling interval setting is invalid."""


@dataclass(frozen=True)
class PollingIntervals:
    """Wait between background polling loops, in seconds."""

    reconcile_seconds: float = DEFAULT_RECONCILE_SECONDS
    panel_seconds: float = DEFAULT_PANEL_SECONDS
    queue_seconds: float = DEFAULT_QUEUE_SECONDS
    probe_seconds: float = DEFAULT_PROBE_SECONDS
    gate_seconds: float = DEFAULT_GATE_SECONDS
    gate_stopped_seconds: float = DEFAULT_GATE_STOPPED_SECONDS
    gate_unselected_seconds: float = DEFAULT_GATE_UNSELECTED_SECONDS

    def panel_trigger(self) -> str:
        """Return the HTMX polling interval, e.g. ``every 2s``."""
        return f"every {format_interval_seconds(self.panel_seconds)}"


def format_interval_seconds(seconds: float) -> str:
    """Format seconds for the panel, e.g. ``2s`` or ``0.5s``."""
    return f"{seconds:g}s"


def parse_interval(var: str, raw: str) -> float:
    """Parse one interval setting, naming the setting when invalid."""
    text = raw.strip()
    try:
        value = float(text)
    except (ValueError, TypeError):
        raise InvalidIntervalError(
            f"{var} must be a finite positive number of seconds "
            f"(got {raw!r})."
        ) from None
    if not math.isfinite(value) or value <= 0:
        raise InvalidIntervalError(
            f"{var} must be a finite positive number of seconds "
            f"(got {raw!r})."
        ) from None
    return value


def load_dotenv_values(path: Path | str) -> dict[str, str]:
    """Read ``KEY=VALUE`` pairs from a ``.env`` file, if it exists."""
    dotenv_path = Path(path)
    try:
        content = dotenv_path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return {}
    except OSError:
        return {}
    values: dict[str, str] = {}
    for line in content.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if stripped.startswith("export "):
            stripped = stripped[len("export ") :].strip()
        if "=" not in stripped:
            continue
        key, _, value = stripped.partition("=")
        key = key.strip()
        if not key or key.startswith("#"):
            continue
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
            value = value[1:-1]
        values[key] = value
    return values


def load_polling_intervals(
    env: Mapping[str, str] | None = None,
    dotenv_path: Path | str | None = None,
) -> PollingIntervals:
    """Load polling intervals, with process env winning over ``.env``.

    When ``dotenv_path`` is None, ``.env`` in the working directory where
    the process starts is used when it exists. Pass an explicit path (for
    example in tests) to read that file instead.
    """
    source: Mapping[str, str]
    if env is None:
        source = os.environ
    else:
        source = env
    resolved = Path(dotenv_path) if dotenv_path is not None else DEFAULT_DOTENV_PATH
    file_values = load_dotenv_values(resolved)
    specs: tuple[
        tuple[str, float, str],
        tuple[str, float, str],
        tuple[str, float, str],
        tuple[str, float, str],
        tuple[str, float, str],
        tuple[str, float, str],
        tuple[str, float, str],
    ] = (
        (RECONCILE_ENV_VAR, DEFAULT_RECONCILE_SECONDS, "reconcile_seconds"),
        (PANEL_ENV_VAR, DEFAULT_PANEL_SECONDS, "panel_seconds"),
        (QUEUE_ENV_VAR, DEFAULT_QUEUE_SECONDS, "queue_seconds"),
        (PROBE_ENV_VAR, DEFAULT_PROBE_SECONDS, "probe_seconds"),
        (GATE_ENV_VAR, DEFAULT_GATE_SECONDS, "gate_seconds"),
        (GATE_STOPPED_ENV_VAR, DEFAULT_GATE_STOPPED_SECONDS, "gate_stopped_seconds"),
        (
            GATE_UNSELECTED_ENV_VAR,
            DEFAULT_GATE_UNSELECTED_SECONDS,
            "gate_unselected_seconds",
        ),
    )
    parsed: dict[str, float] = {}
    for var, default, field in specs:
        raw: str | None = None
        if var in source:
            raw = source[var]
        elif var in file_values:
            raw = file_values[var]
        if raw is None:
            parsed[field] = default
        else:
            parsed[field] = parse_interval(var, raw)
    return PollingIntervals(
        reconcile_seconds=parsed["reconcile_seconds"],
        panel_seconds=parsed["panel_seconds"],
        queue_seconds=parsed["queue_seconds"],
        probe_seconds=parsed["probe_seconds"],
        gate_seconds=parsed["gate_seconds"],
        gate_stopped_seconds=parsed["gate_stopped_seconds"],
        gate_unselected_seconds=parsed["gate_unselected_seconds"],
    )
