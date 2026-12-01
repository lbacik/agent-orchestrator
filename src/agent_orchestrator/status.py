"""Orchestrator status shown in the web UI.

The status comes from fixture data so the UI can be developed without a
Docker socket. Real Worker and queue state arrives with #2 and #3.
"""

from dataclasses import dataclass
from datetime import UTC, datetime


@dataclass(frozen=True)
class StatusSnapshot:
    source: str
    mode: str
    checked_at: datetime


def fixture_status() -> StatusSnapshot:
    return StatusSnapshot(source="Fixture data", mode="Idle", checked_at=datetime.now(UTC))
