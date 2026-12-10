"""State store: persisted operator settings in SQLite in the state directory.

Settings are kept by Worker name, so they survive a container being
recreated (new container id, same Worker name) and an Orchestrator restart.
A first install starts with RUN off and a Running limit of 1; a newly
discovered Worker starts unselected with Priority 50.

Only one Orchestrator may manage the host at a time. The store takes an
exclusive lock on a lock file in the state directory; a second store on the
same directory starts read-only. The store also reports whether the state
directory is a mounted volume, so the panel can warn that settings will be
lost on restart.

The Operation log shares the same database file so entries survive an
Orchestrator restart on the same state directory.
"""

import json
import os
import sqlite3
import threading
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, IO

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows has no fcntl
    fcntl = None  # type: ignore[assignment]

from agent_orchestrator.operation_log import (
    RETENTION_DAYS,
    OperationEntry,
    OperationSource,
    utcnow,
)

DEFAULT_PRIORITY = 50
DEFAULT_RUNNING_LIMIT = 1
DEFAULT_RUN_ENABLED = False

LOCK_FILENAME = ".agent-orchestrator.lock"

READ_ONLY_MESSAGE = (
    "Read-only: another Orchestrator holds the state lock for this "
    "state directory. Controls are disabled."
)

VOLUME_WARNING_MESSAGE = (
    "Warning: the state directory is not a mounted volume. "
    "Settings will be lost on restart."
)

_RUN_KEY = "run_enabled"
_LIMIT_KEY = "running_limit"

_SCHEMA = """
CREATE TABLE IF NOT EXISTS worker_settings (
    worker_name TEXT PRIMARY KEY,
    engine TEXT NOT NULL DEFAULT '',
    selected INTEGER NOT NULL DEFAULT 0,
    priority INTEGER NOT NULL DEFAULT 50,
    is_new INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS global_settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS operation_log (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    recorded_at TEXT NOT NULL,
    operation_id TEXT NOT NULL,
    source TEXT NOT NULL,
    worker_name TEXT NOT NULL DEFAULT '',
    action TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT '{}',
    outcome TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_operation_log_time ON operation_log(recorded_at);
CREATE INDEX IF NOT EXISTS idx_operation_log_operation ON operation_log(operation_id);
CREATE TABLE IF NOT EXISTS contract_commands (
    request_id TEXT PRIMARY KEY,
    worker_name TEXT NOT NULL,
    container_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    expect_repo TEXT NOT NULL DEFAULT '',
    operation_id TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL
);
"""


def _entry_from_row(row: object) -> OperationEntry:
    """Build an entry from a database row; rows carry structured JSON reason."""
    seq = int(row[0])  # type: ignore[index]
    recorded = datetime.fromisoformat(str(row[1]))  # type: ignore[index]
    if recorded.tzinfo is None:
        recorded = recorded.replace(tzinfo=timezone.utc)
    raw_reason = str(row[6])  # type: ignore[index]
    try:
        parsed: object = json.loads(raw_reason) if raw_reason else {}
    except json.JSONDecodeError:
        parsed = {"text": raw_reason}
    reason: dict[str, object] = parsed if isinstance(parsed, dict) else {"value": parsed}
    source = str(row[3])  # type: ignore[index]
    assert source in ("run", "operator", "observed")
    typed_source: OperationSource = source  # type: ignore[assignment]
    return OperationEntry(
        seq=seq,
        recorded_at=recorded,
        operation_id=str(row[2]),  # type: ignore[index]
        source=typed_source,
        worker_name=str(row[4]),  # type: ignore[index]
        action=str(row[5]),  # type: ignore[index]
        reason=reason,
        outcome=str(row[7]),  # type: ignore[index]
    )


def _parse_last_run_at(raw: object) -> datetime | None:
    """Parse the stored last run time, if any, as UTC."""
    if raw is None:
        return None
    text_value = str(raw)
    if not text_value:
        return None
    try:
        moment = datetime.fromisoformat(text_value)
    except ValueError:
        return None
    if moment.tzinfo is None:
        return moment.replace(tzinfo=timezone.utc)
    return moment


@dataclass(frozen=True)
class WorkerSettings:
    """Persisted operator settings of one Worker, kept by Worker name."""

    worker_name: str
    engine: str
    selected: bool
    priority: int
    is_new: bool
    last_run_at: datetime | None = None
    backoff_until: datetime | None = None
    backoff_failures: int = 0
    backoff_error: str = ""
    backoff_exit_code: int | None = None
    incompatible: bool = False
    last_start_at: datetime | None = None


@dataclass(frozen=True)
class PendingCommand:
    """One contract command persisted before sending, cleared once answered.

    The request id and payload survive a crash so RUN retries with the
    same request id after a restart instead of minting a new one.
    """

    request_id: str
    worker_name: str
    container_id: str
    kind: str
    expect_repo: str
    operation_id: str
    created_at: datetime


def _pending_from_row(row: object) -> PendingCommand:
    """Build a pending command from a database row."""
    created = datetime.fromisoformat(str(row[6]))  # type: ignore[index]
    if created.tzinfo is None:
        created = created.replace(tzinfo=timezone.utc)
    return PendingCommand(
        request_id=str(row[0]),  # type: ignore[index]
        worker_name=str(row[1]),  # type: ignore[index]
        container_id=str(row[2]),  # type: ignore[index]
        kind=str(row[3]),  # type: ignore[index]
        expect_repo=str(row[4]),  # type: ignore[index]
        operation_id=str(row[5]),  # type: ignore[index]
        created_at=created,
    )


class StateStore:
    """SQLite-backed operator settings. `path` is the database file.

    Pass `None` for an in-memory database (tests and the Fake Host default).
    `clock` supplies the current time for Operation log entries; it defaults
    to UTC now and can be injected in tests.
    """

    def __init__(
        self,
        path: Path | str | None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._state_dir: Path | None = None
        self._lock_file: IO[bytes] | None = None
        self._read_only = False
        if path is None:
            filename = ":memory:"
        else:
            db_path = Path(path)
            if db_path.parent != Path(".") and str(db_path.parent) not in ("", "."):
                db_path.parent.mkdir(parents=True, exist_ok=True)
            filename = str(db_path)
            parent = db_path.parent
            if str(parent) in ("", "."):
                state_dir = Path(".")
            else:
                state_dir = parent
            self._state_dir = state_dir
            self._acquire_state_lock(state_dir)
        self._clock: Callable[[], datetime] = clock if clock is not None else utcnow
        self._lock = threading.Lock()
        self._connection = sqlite3.connect(filename, check_same_thread=False)
        with self._lock:
            self._connection.executescript(_SCHEMA)
            columns = {
                str(row[1])
                for row in self._connection.execute(
                    "PRAGMA table_info(worker_settings)"
                ).fetchall()
            }
            if "engine" not in columns:
                self._connection.execute(
                    "ALTER TABLE worker_settings ADD COLUMN engine TEXT NOT NULL DEFAULT ''"
                )
                self._connection.commit()
            columns = {
                str(row[1])
                for row in self._connection.execute("PRAGMA table_info(worker_settings)").fetchall()
            }
            if "last_run_at" not in columns:
                self._connection.execute(
                    "ALTER TABLE worker_settings ADD COLUMN last_run_at TEXT"
                )
                self._connection.commit()
            for column, ddl in (
                ("backoff_until", "ALTER TABLE worker_settings ADD COLUMN backoff_until TEXT"),
                (
                    "backoff_failures",
                    "ALTER TABLE worker_settings ADD COLUMN backoff_failures INTEGER NOT NULL DEFAULT 0",
                ),
                (
                    "backoff_error",
                    "ALTER TABLE worker_settings ADD COLUMN backoff_error TEXT NOT NULL DEFAULT ''",
                ),
                (
                    "backoff_exit_code",
                    "ALTER TABLE worker_settings ADD COLUMN backoff_exit_code INTEGER",
                ),
                (
                    "incompatible",
                    "ALTER TABLE worker_settings ADD COLUMN incompatible INTEGER NOT NULL DEFAULT 0",
                ),
                (
                    "last_start_at",
                    "ALTER TABLE worker_settings ADD COLUMN last_start_at TEXT",
                ),
            ):
                columns = {
                    str(row[1])
                    for row in self._connection.execute(
                        "PRAGMA table_info(worker_settings)"
                    ).fetchall()
                }
                if column not in columns:
                    self._connection.execute(ddl)
                    self._connection.commit()

    def _acquire_state_lock(self, state_dir: Path) -> None:
        """Hold an exclusive lock on the state directory, or go read-only."""
        if str(state_dir) in ("", "."):
            lock_path = Path(LOCK_FILENAME)
        else:
            lock_path = state_dir / LOCK_FILENAME
        try:
            lock_file: IO[bytes] = open(lock_path, "a+b")  # noqa: PTH123
        except OSError:
            self._lock_file = None
            self._read_only = True
            return
        if fcntl is None:
            self._lock_file = lock_file
            self._read_only = False
            return
        try:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            try:
                lock_file.close()
            except OSError:
                pass
            self._lock_file = None
            self._read_only = True
            return
        self._lock_file = lock_file
        self._read_only = False

    @property
    def read_only(self) -> bool:
        """Return True when another Orchestrator holds the state lock."""
        return self._read_only

    @property
    def state_dir(self) -> Path | None:
        """Return the state directory, or None for an in-memory store."""
        return self._state_dir

    @property
    def is_volume_mounted(self) -> bool:
        """Report whether the state directory is a mounted volume."""
        if self._state_dir is None:
            return True
        try:
            return os.path.ismount(str(self._state_dir))
        except OSError:
            return False

    def close(self) -> None:
        """Release the state lock and close the database connection."""
        with self._lock:
            try:
                self._connection.close()
            except sqlite3.Error:
                pass
            if self._lock_file is not None:
                try:
                    if fcntl is not None:
                        fcntl.flock(self._lock_file.fileno(), fcntl.LOCK_UN)
                except OSError:
                    pass
                try:
                    self._lock_file.close()
                except OSError:
                    pass
                self._lock_file = None

    def set_clock(self, clock: Callable[[], datetime]) -> None:
        """Replace the clock used for Operation log timestamps."""
        self._clock = clock

    def now(self) -> datetime:
        """Return the current time from the injected clock, as UTC."""
        current = self._clock()
        if current.tzinfo is None:
            return current.replace(tzinfo=timezone.utc)
        return current

    def get_worker(self, worker_name: str) -> WorkerSettings | None:
        """Return the stored settings, or None for an unknown Worker."""
        with self._lock:
            row = self._connection.execute(
                "SELECT worker_name, engine, selected, priority, is_new, last_run_at,"
                " backoff_until, backoff_failures, backoff_error,"
                " backoff_exit_code, incompatible, last_start_at"
                " FROM worker_settings WHERE worker_name = ?",
                (worker_name,),
            ).fetchone()
        if row is None:
            return None
        exit_code = row[9]
        return WorkerSettings(
            worker_name=row[0],
            engine=row[1],
            selected=bool(row[2]),
            priority=int(row[3]),
            is_new=bool(row[4]),
            last_run_at=_parse_last_run_at(row[5]),
            backoff_until=_parse_last_run_at(row[6]),
            backoff_failures=int(row[7]) if row[7] is not None else 0,
            backoff_error=str(row[8]) if row[8] is not None else "",
            backoff_exit_code=int(exit_code) if exit_code is not None else None,
            incompatible=bool(row[10]) if row[10] is not None else False,
            last_start_at=_parse_last_run_at(row[11]),
        )

    def get_last_run_at(self, worker_name: str) -> datetime | None:
        """Return when a Worker was last seen running, if ever."""
        settings = self.get_worker(worker_name)
        if settings is None:
            return None
        return settings.last_run_at

    def record_running(
        self, worker_name: str, at: datetime | None = None
    ) -> None:
        """Remember that a Worker was running at `at` (now by default)."""
        moment = at if at is not None else self.now()
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=timezone.utc)
        self.ensure_worker(worker_name)
        with self._lock:
            self._connection.execute(
                "UPDATE worker_settings SET last_run_at = ? WHERE worker_name = ?",
                (moment.isoformat(), worker_name),
            )
            self._connection.commit()

    def record_start(
        self, worker_name: str, at: datetime | None = None
    ) -> None:
        """Remember that a Worker started at `at` (now by default)."""
        moment = at if at is not None else self.now()
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=timezone.utc)
        self.ensure_worker(worker_name)
        with self._lock:
            self._connection.execute(
                "UPDATE worker_settings SET last_start_at = ? WHERE worker_name = ?",
                (moment.isoformat(), worker_name),
            )
            self._connection.commit()

    def clear_start(self, worker_name: str) -> None:
        """Forget when a Worker last started (after its exit was handled)."""
        self.ensure_worker(worker_name)
        with self._lock:
            self._connection.execute(
                "UPDATE worker_settings SET last_start_at = NULL WHERE worker_name = ?",
                (worker_name,),
            )
            self._connection.commit()

    def set_backoff(
        self,
        worker_name: str,
        retry_at: datetime,
        failures: int,
        error: str,
        exit_code: int | None,
        incompatible: bool,
    ) -> None:
        """Persist a backoff window for a Worker by name."""
        moment = retry_at
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=timezone.utc)
        self.ensure_worker(worker_name)
        existing = self.get_worker(worker_name)
        keep_incompatible = bool(existing is not None and existing.incompatible)
        flag = incompatible or keep_incompatible
        with self._lock:
            self._connection.execute(
                "UPDATE worker_settings SET backoff_until = ?, backoff_failures = ?,"
                " backoff_error = ?, backoff_exit_code = ?, incompatible = ?"
                " WHERE worker_name = ?",
                (
                    moment.isoformat(),
                    int(failures),
                    error,
                    exit_code,
                    1 if flag else 0,
                    worker_name,
                ),
            )
            self._connection.commit()

    def clear_backoff(self, worker_name: str) -> None:
        """Clear a Worker's backoff and its `incompatible` mark."""
        self.ensure_worker(worker_name)
        with self._lock:
            self._connection.execute(
                "UPDATE worker_settings SET backoff_until = NULL,"
                " backoff_failures = 0, backoff_error = '',"
                " backoff_exit_code = NULL, incompatible = 0"
                " WHERE worker_name = ?",
                (worker_name,),
            )
            self._connection.commit()

    def known_worker_names(self) -> list[str]:
        """Return every Worker name with stored settings, in name order."""
        with self._lock:
            rows = self._connection.execute(
                "SELECT worker_name FROM worker_settings ORDER BY worker_name"
            ).fetchall()
        return [str(row[0]) for row in rows]

    def ensure_worker(self, worker_name: str, engine: str = "") -> WorkerSettings:
        """Return stored settings, inserting defaults for a new Worker.

        The engine is refreshed whenever discovery reports one, so a
        `missing` Worker keeps its last seen engine.
        """
        existing = self.get_worker(worker_name)
        if existing is None:
            with self._lock:
                self._connection.execute(
                    "INSERT OR IGNORE INTO worker_settings"
                    " (worker_name, engine, selected, priority, is_new)"
                    " VALUES (?, ?, 0, 50, 1)",
                    (worker_name, engine),
                )
                self._connection.commit()
        elif engine and engine != existing.engine:
            with self._lock:
                self._connection.execute(
                    "UPDATE worker_settings SET engine = ? WHERE worker_name = ?",
                    (engine, worker_name),
                )
                self._connection.commit()
        stored = self.get_worker(worker_name)
        assert stored is not None
        return stored

    def set_selected(self, worker_name: str, selected: bool) -> WorkerSettings:
        """Persist Selection and clear the `new` badge."""
        self.ensure_worker(worker_name)
        with self._lock:
            self._connection.execute(
                "UPDATE worker_settings SET selected = ?, is_new = 0 WHERE worker_name = ?",
                (1 if selected else 0, worker_name),
            )
            self._connection.commit()
        stored = self.get_worker(worker_name)
        assert stored is not None
        return stored

    def set_priority(self, worker_name: str, priority: int) -> WorkerSettings:
        """Persist Priority and clear the `new` badge."""
        self.ensure_worker(worker_name)
        with self._lock:
            self._connection.execute(
                "UPDATE worker_settings SET priority = ?, is_new = 0 WHERE worker_name = ?",
                (priority, worker_name),
            )
            self._connection.commit()
        stored = self.get_worker(worker_name)
        assert stored is not None
        return stored

    def clear_new(self, worker_name: str) -> None:
        """Drop the `new` badge without changing anything else."""
        self.ensure_worker(worker_name)
        with self._lock:
            self._connection.execute(
                "UPDATE worker_settings SET is_new = 0 WHERE worker_name = ?",
                (worker_name,),
            )
            self._connection.commit()

    def remove_worker(self, worker_name: str) -> None:
        """Drop all stored settings of one Worker (Forget)."""
        with self._lock:
            self._connection.execute(
                "DELETE FROM worker_settings WHERE worker_name = ?",
                (worker_name,),
            )
            self._connection.commit()

    def get_running_limit(self) -> int:
        """Return the persisted Running limit (1 on a first install)."""
        value = self._get_global(_LIMIT_KEY)
        if value is None:
            return DEFAULT_RUNNING_LIMIT
        return int(value)

    def set_running_limit(self, limit: int) -> None:
        """Persist the Running limit."""
        self._set_global(_LIMIT_KEY, str(limit))

    def is_run_enabled(self) -> bool:
        """Return the persisted RUN switch (off on a first install)."""
        value = self._get_global(_RUN_KEY)
        if value is None:
            return DEFAULT_RUN_ENABLED
        return value == "1"

    def set_run_enabled(self, enabled: bool) -> None:
        """Persist the RUN switch."""
        self._set_global(_RUN_KEY, "1" if enabled else "0")

    def _get_global(self, key: str) -> str | None:
        with self._lock:
            row = self._connection.execute(
                "SELECT value FROM global_settings WHERE key = ?",
                (key,),
            ).fetchone()
        if row is None:
            return None
        return str(row[0])

    def _set_global(self, key: str, value: str) -> None:
        with self._lock:
            self._connection.execute(
                "INSERT INTO global_settings (key, value) VALUES (?, ?)"
                " ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, value),
            )
            self._connection.commit()

    def append_operation(
        self,
        operation_id: str,
        source: OperationSource,
        worker_name: str,
        action: str,
        reason: dict[str, Any],
        outcome: str,
        recorded_at: datetime | None = None,
    ) -> OperationEntry:
        """Persist one Operation log entry and prune entries past retention."""
        moment = recorded_at if recorded_at is not None else self.now()
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=timezone.utc)
        with self._lock:
            cursor = self._connection.execute(
                "INSERT INTO operation_log"
                " (recorded_at, operation_id, source, worker_name, action, reason, outcome)"
                " VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    moment.isoformat(),
                    operation_id,
                    source,
                    worker_name,
                    action,
                    json.dumps(reason, sort_keys=True),
                    outcome,
                ),
            )
            lastrowid = cursor.lastrowid
            assert lastrowid is not None
            seq = int(lastrowid)
            self._connection.commit()
        self.prune_operations(now=self.now())
        stored = self.get_operation(seq)
        if stored is not None:
            return stored
        return OperationEntry(
            seq=seq,
            recorded_at=moment,
            operation_id=operation_id,
            source=source,
            worker_name=worker_name,
            action=action,
            reason=dict(reason),
            outcome=outcome,
        )

    def get_operation(self, seq: int) -> OperationEntry | None:
        """Return one entry by its sequence number."""
        with self._lock:
            row = self._connection.execute(
                "SELECT seq, recorded_at, operation_id, source,"
                " worker_name, action, reason, outcome"
                " FROM operation_log WHERE seq = ?",
                (seq,),
            ).fetchone()
        if row is None:
            return None
        return _entry_from_row(row)

    def list_operations(self, limit: int | None = None) -> list[OperationEntry]:
        """Return entries in recorded order, oldest first."""
        query = (
            "SELECT seq, recorded_at, operation_id, source,"
            " worker_name, action, reason, outcome"
            " FROM operation_log ORDER BY seq ASC"
        )
        with self._lock:
            if limit is None:
                rows = self._connection.execute(query).fetchall()
            else:
                rows = self._connection.execute(query + " LIMIT ?", (limit,)).fetchall()
        return [_entry_from_row(row) for row in rows]

    def count_operations(self) -> int:
        """Return how many Operation log entries are retained."""
        with self._lock:
            row = self._connection.execute(
                "SELECT COUNT(*) FROM operation_log"
            ).fetchone()
        return int(row[0]) if row is not None else 0

    def list_recent_operations(
        self, limit: int, before_seq: int | None = None
    ) -> list[OperationEntry]:
        """Return the newest entries in recorded order, oldest first.

        At most `limit` entries older than `before_seq` (exclusive) are
        returned; without `before_seq` the newest retained entries are
        returned. Grouping and retention are unchanged: this is a bounded
        window over the same retained log.
        """
        if limit <= 0:
            return []
        base = (
            "SELECT seq, recorded_at, operation_id, source,"
            " worker_name, action, reason, outcome"
            " FROM operation_log"
        )
        with self._lock:
            if before_seq is None:
                rows = self._connection.execute(
                    base + " ORDER BY seq DESC LIMIT ?", (limit,)
                ).fetchall()
            else:
                rows = self._connection.execute(
                    base + " WHERE seq < ? ORDER BY seq DESC LIMIT ?",
                    (before_seq, limit),
                ).fetchall()
        return list(reversed([_entry_from_row(row) for row in rows]))

    def count_operations_for_worker(self, worker_name: str) -> int:
        """Return how many retained entries belong to one Worker."""
        with self._lock:
            row = self._connection.execute(
                "SELECT COUNT(*) FROM operation_log WHERE worker_name = ?",
                (worker_name,),
            ).fetchone()
        return int(row[0]) if row is not None else 0

    def list_recent_operations_for_worker(
        self, worker_name: str, limit: int, before_seq: int | None = None
    ) -> list[OperationEntry]:
        """Return the newest entries for one Worker, oldest first."""
        if limit <= 0:
            return []
        base = (
            "SELECT seq, recorded_at, operation_id, source,"
            " worker_name, action, reason, outcome"
            " FROM operation_log WHERE worker_name = ?"
        )
        with self._lock:
            if before_seq is None:
                rows = self._connection.execute(
                    base + " ORDER BY seq DESC LIMIT ?",
                    (worker_name, limit),
                ).fetchall()
            else:
                rows = self._connection.execute(
                    base + " AND seq < ? ORDER BY seq DESC LIMIT ?",
                    (worker_name, before_seq, limit),
                ).fetchall()
        return list(reversed([_entry_from_row(row) for row in rows]))

    def export_operations(
        self, start: datetime | None = None, end: datetime | None = None
    ) -> list[dict[str, Any]]:
        """Return the machine-readable entries within the time window."""
        entries = self.list_operations()
        result: list[dict[str, Any]] = []
        for entry in entries:
            if start is not None and entry.recorded_at < start:
                continue
            if end is not None and entry.recorded_at > end:
                continue
            result.append(entry.to_dict())
        return result

    def prune_operations(self, now: datetime | None = None) -> int:
        """Delete entries older than 30 days; return how many were removed."""
        moment = now if now is not None else self.now()
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=timezone.utc)
        cutoff = moment - timedelta(days=RETENTION_DAYS)
        with self._lock:
            cursor = self._connection.execute(
                "DELETE FROM operation_log WHERE recorded_at < ?",
                (cutoff.isoformat(),),
            )
            removed = int(cursor.rowcount)
            # End the transaction without a write when nothing expired so
            # an idle cycle does no SQLite write and releases the lock.
            if removed:
                self._connection.commit()
            else:
                self._connection.rollback()
            return removed

    def save_pending_command(
        self,
        request_id: str,
        worker_name: str,
        container_id: str,
        kind: str,
        expect_repo: str,
        operation_id: str,
        created_at: datetime | None = None,
    ) -> PendingCommand:
        """Persist a contract command before sending; retry uses the same id."""
        moment = created_at if created_at is not None else self.now()
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=timezone.utc)
        with self._lock:
            self._connection.execute(
                "INSERT INTO contract_commands"
                " (request_id, worker_name, container_id, kind,"
                " expect_repo, operation_id, created_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?)"
                " ON CONFLICT(request_id) DO NOTHING",
                (
                    request_id,
                    worker_name,
                    container_id,
                    kind,
                    expect_repo,
                    operation_id,
                    moment.isoformat(),
                ),
            )
            self._connection.commit()
        stored = self.get_pending_command(request_id)
        assert stored is not None
        return stored

    def get_pending_command(self, request_id: str) -> PendingCommand | None:
        """Return one persisted command by request id, if any."""
        with self._lock:
            row = self._connection.execute(
                "SELECT request_id, worker_name, container_id, kind,"
                " expect_repo, operation_id, created_at"
                " FROM contract_commands WHERE request_id = ?",
                (request_id,),
            ).fetchone()
        if row is None:
            return None
        return _pending_from_row(row)

    def get_pending_for_worker(
        self, worker_name: str, kind: str
    ) -> PendingCommand | None:
        """Return the oldest persisted command for one Worker and kind."""
        with self._lock:
            row = self._connection.execute(
                "SELECT request_id, worker_name, container_id, kind,"
                " expect_repo, operation_id, created_at"
                " FROM contract_commands WHERE worker_name = ? AND kind = ?"
                " ORDER BY created_at ASC LIMIT 1",
                (worker_name, kind),
            ).fetchone()
        if row is None:
            return None
        return _pending_from_row(row)

    def load_pending_commands(self) -> list[PendingCommand]:
        """Return every persisted contract command, oldest first."""
        with self._lock:
            rows = self._connection.execute(
                "SELECT request_id, worker_name, container_id, kind,"
                " expect_repo, operation_id, created_at"
                " FROM contract_commands ORDER BY created_at ASC"
            ).fetchall()
        return [_pending_from_row(row) for row in rows]

    def clear_pending_command(self, request_id: str) -> None:
        """Forget a contract command once it has been answered."""
        with self._lock:
            self._connection.execute(
                "DELETE FROM contract_commands WHERE request_id = ?",
                (request_id,),
            )
            self._connection.commit()
