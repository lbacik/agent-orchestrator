"""FastAPI application factory for the Orchestrator web UI."""

import asyncio
import os
import re
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.parse import parse_qsl, urlparse

from datetime import datetime

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, Response
from agent_orchestrator.auth import (
    SESSION_COOKIE,
    AuthConfig,
    SessionStore,
    load_auth_config,
)
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from agent_orchestrator.core import (
    INSPECTOR_OPERATION_LIMIT,
    OPERATION_PAGE_LIMIT,
    OPERATION_PANEL_LIMIT,
    OPERATION_PANEL_MAX_LIMIT,
    InvalidSettingError,
    OrchestratorCore,
)
from agent_orchestrator.operation_log import OperationEntry
from agent_orchestrator.docker_host import DockerContractHost
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer
from agent_orchestrator.state_store import READ_ONLY_MESSAGE, StateStore
from agent_orchestrator.settings import (
    DEFAULT_RECONCILE_SECONDS,
    PollingIntervals,
    format_interval_seconds,
    load_polling_intervals,
)

PACKAGE_DIR = Path(__file__).parent

RECONCILE_INTERVAL_SECONDS: float = DEFAULT_RECONCILE_SECONDS
STATE_DIR_ENV_VAR = "AGENT_ORCHESTRATOR_STATE_DIR"
DEFAULT_REAL_STATE_DIR = Path("/data")

FORBIDDEN_MESSAGE = (
    "State-changing routes require POST with an HX-Request header "
    "and a matching Origin."
)

_INT_RE = re.compile(r"[+-]?\d+")
_STATE_CHANGING_METHODS = ["GET", "POST", "PUT", "DELETE", "PATCH"]


def resolve_state_dir(state_dir: Path | None = None) -> Path:
    """Return the explicit state directory, the env override, or `./state`."""
    if state_dir is not None:
        return state_dir
    env_override = os.environ.get(STATE_DIR_ENV_VAR)
    if env_override:
        return Path(env_override)
    return Path("state")


def create_demo_core(
    state_dir: Path | None = None, intervals: PollingIntervals | None = None
) -> OrchestratorCore:
    """Build a core on a Fake Host seeded with demo Workers."""
    resolved = intervals if intervals is not None else load_polling_intervals()
    store = StateStore(resolve_state_dir(state_dir) / "state.db")
    host = FakeHost(
        [
            DiscoveredContainer(
                container_id="demo-c-alpha",
                worker_name="demo-alpha",
                engine="demo-engine",
                docker_state="running",
            ),
            DiscoveredContainer(
                container_id="demo-c-beta",
                worker_name="demo-beta",
                engine="demo-engine",
                docker_state="stopped",
            ),
        ]
    )
    core = OrchestratorCore(host, store, intervals=resolved)
    core.cycle()
    return core


def resolve_real_state_dir(state_dir: Path | None = None) -> Path:
    """Return the explicit state directory, the env override, or `/data`."""
    if state_dir is not None:
        return state_dir
    env_override = os.environ.get(STATE_DIR_ENV_VAR)
    if env_override:
        return Path(env_override)
    return DEFAULT_REAL_STATE_DIR


def create_real_core(
    state_dir: Path | None = None,
    docker: str | None = None,
    intervals: PollingIntervals | None = None,
) -> OrchestratorCore:
    """Build a core on the real Docker contract Host.

    The state directory defaults to `/data` (or the env override); the Docker
    binary defaults to the contract client's resolution (explicit flag, then
    `AGENTFLEET_DOCKER`, then `docker`). Discovery failures leave an empty
    Inventory with `discovery_error` set instead of raising.
    """
    resolved = intervals if intervals is not None else load_polling_intervals()
    store = StateStore(resolve_real_state_dir(state_dir) / "state.db")
    host = DockerContractHost(docker=docker)
    core = OrchestratorCore(host, store, intervals=resolved)
    core.cycle()
    return core


async def _form_fields(request: Request) -> dict[str, str]:
    """Read urlencoded form fields without extra dependencies."""
    body = await request.body()
    fields: dict[str, str] = {}
    for key, value in parse_qsl(body.decode("utf-8", "replace"), keep_blank_values=True):
        fields.setdefault(key, value)
    return fields


def _parse_int(raw: str | None) -> int | None:
    """Parse an operator integer field; None when it is not an integer."""
    if raw is None:
        return None
    text = raw.strip()
    if _INT_RE.fullmatch(text) is None:
        return None
    try:
        return int(text)
    except ValueError:
        return None


def _parse_checkbox(raw: object) -> bool:
    """Parse a Selection checkbox: present-and-on means selected."""
    if raw is None:
        return False
    return str(raw).strip().lower() in ("on", "true", "1", "yes")


def _parse_run(raw: object) -> bool:
    """Parse the RUN switch value."""
    text = "" if raw is None else str(raw).strip().lower()
    if text in ("on", "true", "1"):
        return True
    if text in ("off", "false", "0"):
        return False
    raise InvalidSettingError("RUN must be on or off.")


def _origin_matches_host(origin: str, request: Request) -> bool:
    """Check the Origin header against the served host."""
    try:
        hostname = urlparse(origin).hostname
    except ValueError:
        return False
    if not hostname:
        return False
    expected = request.url.hostname or ""
    return hostname.lower() == expected.lower()


def _state_change_forbidden(request: Request) -> HTMLResponse | None:
    """Reject non-POST, non-HTMX, or foreign-Origin state changes with 403."""
    if request.method != "POST":
        return HTMLResponse(FORBIDDEN_MESSAGE, status_code=403)
    if request.headers.get("hx-request") is None:
        return HTMLResponse(FORBIDDEN_MESSAGE, status_code=403)
    origin = request.headers.get("origin")
    if origin is not None and not _origin_matches_host(origin, request):
        return HTMLResponse(FORBIDDEN_MESSAGE, status_code=403)
    return None


def _parse_moment(raw: str) -> datetime | None:
    """Parse an ISO datetime query param; None when it is not a datetime."""
    text = raw.strip()
    if not text:
        return None
    try:
        moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    return moment


_OUTCOME_TONES: dict[str, str] = {
    **dict.fromkeys(
        (
            "applied",
            "started",
            "stopped",
            "resumed",
            "counted",
            "cleared",
            "forgotten",
        ),
        "ok",
    ),
    **dict.fromkeys(("draining", "cancelled", "superseded"), "wait"),
    **dict.fromkeys(("skipped", "no-action", "unsupported"), "warn"),
    "failed": "error",
}


def _outcome_tone(outcome: str) -> str:
    """Return the presentation tone of an Operation outcome."""
    return _OUTCOME_TONES.get(outcome, "muted")


def _is_https(request: Request) -> bool:
    """True when the client reached us over HTTPS, directly or via a proxy."""
    forwarded = request.headers.get("x-forwarded-proto", "")
    proto = forwarded.split(",")[0].strip().lower()
    return (proto or request.url.scheme) == "https"


def _install_auth(app: FastAPI, templates: Jinja2Templates, sessions: SessionStore) -> None:
    """Require a signed-in operator for every route except login and assets."""

    def login_form(request: Request, error: str | None, status: int) -> HTMLResponse:
        return templates.TemplateResponse(
            request,
            "login.html",
            {"error": error, "login_page": True},
            status_code=status,
        )

    def cross_origin(request: Request) -> bool:
        origin = request.headers.get("origin")
        return origin is not None and not _origin_matches_host(origin, request)

    @app.middleware("http")
    async def require_operator(
        request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        path = request.url.path
        if path in ("/login", "/logout") or path.startswith("/static/"):
            return await call_next(request)
        if sessions.valid(request.cookies.get(SESSION_COOKIE)):
            response = await call_next(request)
            response.headers["Cache-Control"] = "no-store"
            return response
        if request.headers.get("hx-request") is not None:
            return Response(
                "Sign in required.", status_code=401, headers={"HX-Redirect": "/login"}
            )
        if request.method in ("GET", "HEAD") and "text/html" in request.headers.get(
            "accept", ""
        ):
            return RedirectResponse("/login", status_code=303)
        return Response("Sign in required.", status_code=401)

    @app.get("/login", response_class=HTMLResponse)
    def login_page(request: Request) -> Response:
        if sessions.valid(request.cookies.get(SESSION_COOKIE)):
            return RedirectResponse("/", status_code=303)
        return login_form(request, None, 200)

    @app.post("/login")
    async def login_submit(request: Request) -> Response:
        if cross_origin(request):
            return HTMLResponse(FORBIDDEN_MESSAGE, status_code=403)
        client = request.client.host if request.client else ""
        if sessions.throttled(client):
            return login_form(request, "Too many failed attempts. Try again later.", 429)
        fields = await _form_fields(request)
        if not sessions.check_credentials(
            fields.get("username", ""), fields.get("password", "")
        ):
            sessions.record_failure(client)
            return login_form(request, "Invalid username or password.", 401)
        sessions.clear_failures(client)
        sessions.revoke(request.cookies.get(SESSION_COOKIE))
        response = RedirectResponse("/", status_code=303)
        response.set_cookie(
            SESSION_COOKIE,
            sessions.create(),
            max_age=int(sessions.session_seconds),
            httponly=True,
            samesite="strict",
            secure=_is_https(request),
            path="/",
        )
        return response

    @app.post("/logout")
    def logout(request: Request) -> Response:
        if cross_origin(request):
            return HTMLResponse(FORBIDDEN_MESSAGE, status_code=403)
        sessions.revoke(request.cookies.get(SESSION_COOKIE))
        response = RedirectResponse("/login", status_code=303)
        response.delete_cookie(SESSION_COOKIE, path="/")
        return response


def create_app(
    core: OrchestratorCore | None = None,
    intervals: PollingIntervals | None = None,
    auth: AuthConfig | None = None,
) -> FastAPI:
    """Build the web app around the given core, defaulting to demo data.

    Polling intervals default to the core's intervals when a core is given,
    otherwise they are loaded from the process environment and ``.env``.
    An explicit ``intervals`` always wins, keeping the reconcile loop and
    the panel on one configured cadence.
    """
    if intervals is None:
        if core is not None:
            intervals = core.intervals
        else:
            intervals = load_polling_intervals()
    polling = intervals
    reconciled = create_demo_core(intervals=polling) if core is None else core

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        stop = asyncio.Event()

        async def reconcile_loop() -> None:
            while not stop.is_set():
                reconciled.cycle()
                try:
                    await asyncio.wait_for(
                        stop.wait(), timeout=polling.reconcile_seconds
                    )
                except TimeoutError:
                    continue

        task = asyncio.create_task(reconcile_loop())
        try:
            yield
        finally:
            stop.set()
            await task

    app = FastAPI(title="Agent Orchestrator", lifespan=lifespan)
    app.state.core = reconciled
    app.state.polling_intervals = polling
    templates = Jinja2Templates(directory=PACKAGE_DIR / "templates")
    app.mount("/static", StaticFiles(directory=PACKAGE_DIR / "static"), name="static")
    if auth is None:
        auth = load_auth_config(os.environ)
    templates.env.globals["auth_enabled"] = auth is not None
    if auth is not None:
        _install_auth(app, templates, SessionStore(auth))

    def _known_worker_names() -> set[str]:
        """Return the Worker names in the current Inventory view."""
        return {row.worker_name for row in reconciled.worker_rows()}

    def _inspector_from_query(request: Request) -> str | None:
        """Return the preserved inspector Worker name, if it is still known."""
        raw = request.query_params.get("inspector")
        if raw is None:
            return None
        if raw in _known_worker_names():
            return raw
        return None

    def _render_entry(entry: OperationEntry) -> dict[str, object]:
        """Return the template view for one Operation log entry."""
        text = reconciled.operation_text(entry)
        return {
            "time_short": entry.recorded_at.strftime("%H:%M:%S"),
            "tone": _outcome_tone(entry.outcome),
            "seq": entry.seq,
            "recorded_at": entry.recorded_at.isoformat(),
            "operation_id": entry.operation_id,
            "source": entry.source,
            "worker_name": entry.worker_name,
            "action": entry.action,
            "reason": dict(entry.reason),
            "outcome": entry.outcome,
            "text": text,
        }

    def _parse_history_limit(raw: str | None, default: int) -> int:
        """Return a bounded history page size from a query param."""
        if raw is None:
            return default
        try:
            value = int(raw.strip())
        except (ValueError, AttributeError):
            return default
        return max(1, min(value, OPERATION_PANEL_MAX_LIMIT))

    def _parse_before(raw: str | None) -> int | None:
        """Return an exclusive `seq` cursor, or None when absent."""
        if raw is None:
            return None
        try:
            value = int(raw.strip())
        except (ValueError, AttributeError):
            return None
        return value if value > 0 else None

    def _render_groups(
        worker_name: str | None, limit: int, before: int | None
    ) -> tuple[list[dict[str, object]], int, int | None, bool]:
        """Render one bounded history window with its paging cursor."""
        if worker_name is None:
            raw_groups = reconciled.recent_operation_groups(limit, before)
        else:
            raw_groups = reconciled.recent_worker_operation_groups(
                worker_name, limit, before
            )
        groups: list[dict[str, object]] = []
        seqs: list[int] = []
        for group in raw_groups:
            rendered = [_render_entry(entry) for entry in group.entries]
            for item in rendered:
                seq_value = item.get("seq")
                if isinstance(seq_value, int):
                    seqs.append(seq_value)
            groups.append(
                {"operation_id": group.operation_id, "entries": rendered}
            )
        shown = len(seqs)
        oldest = min(seqs) if seqs else None
        has_more = False
        if oldest is not None:
            if worker_name is None:
                has_more = bool(reconciled.recent_operation_groups(1, oldest))
            else:
                has_more = bool(
                    reconciled.recent_worker_operation_groups(
                        worker_name, 1, oldest
                    )
                )
        return groups, shown, oldest, has_more

    def _preserve_inspector(inspector_name: str | None) -> str | None:
        """Return the inspector to keep open after a POST, if still known."""
        if inspector_name is None:
            return None
        if inspector_name in _known_worker_names():
            return inspector_name
        return None

    def _build_inspector(
        worker_name: str,
        worker_before: int | None = None,
        worker_limit: int = INSPECTOR_OPERATION_LIMIT,
    ) -> dict[str, object] | None:
        """Return the inspector view for one Worker, or None when unknown."""
        rows = {row.worker_name: row for row in reconciled.worker_rows()}
        row = rows.get(worker_name)
        if row is None:
            return None
        drain_started_at: str | None = None
        for view in reconciled.drain_views:
            if view.victim == worker_name:
                drain_started_at = view.started_at.isoformat()
                break
        worker_groups, worker_shown, worker_oldest, worker_has_more = (
            _render_groups(worker_name, worker_limit, worker_before)
        )
        return {
            "row": row,
            "drain_started_at": drain_started_at,
            "operation_groups": worker_groups,
            "operation_count": reconciled.operation_count_for_worker(
                worker_name
            ),
            "operation_shown": worker_shown,
            "operation_oldest_seq": worker_oldest,
            "operation_has_more": worker_has_more,
            "operation_limit": worker_limit,
        }

    def panel_context(
        error: str | None = None,
        inspector_name: str | None = None,
        operations_before: int | None = None,
        operations_limit: int = OPERATION_PANEL_LIMIT,
        worker_before: int | None = None,
        worker_limit: int = INSPECTOR_OPERATION_LIMIT,
    ) -> dict[str, object]:
        groups, shown, oldest, has_more = _render_groups(
            None, operations_limit, operations_before
        )
        return {
            "rows": reconciled.worker_rows(),
            "run_enabled": reconciled.run_enabled,
            "run_banner": reconciled.run_banner,
            "running_limit": reconciled.running_limit,
            "running_count": reconciled.running_count,
            "running_unselected_count": reconciled.running_unselected_count,
            "demand_display": reconciled.demand_display,
            "panel_refresh": format_interval_seconds(polling.panel_seconds),
            "drains": [
                {
                    "victim": view.victim,
                    "successor": view.successor,
                    "started_at": view.started_at.isoformat(),
                    "operation_id": view.operation_id,
                    "kind": view.kind,
                }
                for view in reconciled.drain_views
            ],
            "read_only": reconciled.read_only,
            "is_volume_mounted": reconciled.is_volume_mounted,
            "operation_groups": groups,
            "operation_count": reconciled.operation_count(),
            "operation_shown": shown,
            "operation_oldest_seq": oldest,
            "operation_has_more": has_more,
            "operation_limit": operations_limit,
            "error": error,
            "inspector": _build_inspector(
                inspector_name, worker_before, worker_limit
            )
            if inspector_name is not None
            else None,
            "inspector_name": inspector_name,
        }

    def _history_from_query(request: Request) -> tuple[int | None, int, int | None, int]:
        """Return bounded history cursors from query params."""
        operations_before = _parse_before(request.query_params.get("before"))
        if operations_before is None:
            operations_before = _parse_before(
                request.query_params.get("operations_before")
            )
        operations_limit = _parse_history_limit(
            request.query_params.get("limit") or request.query_params.get(
                "operations_limit"
            ),
            OPERATION_PANEL_LIMIT,
        )
        worker_before = _parse_before(request.query_params.get("worker_before"))
        worker_limit = _parse_history_limit(
            request.query_params.get("worker_limit"),
            INSPECTOR_OPERATION_LIMIT,
        )
        return operations_before, operations_limit, worker_before, worker_limit

    def render_panel(
        request: Request,
        error: str | None = None,
        status_code: int = 200,
        inspector_name: str | None = None,
    ) -> HTMLResponse:
        operations_before, operations_limit, worker_before, worker_limit = (
            _history_from_query(request)
        )
        return templates.TemplateResponse(
            request,
            "partials/workers.html",
            panel_context(
                error,
                inspector_name,
                operations_before,
                operations_limit,
                worker_before,
                worker_limit,
            ),
            status_code=status_code,
        )

    def read_only_panel(
        request: Request, inspector_name: str | None = None
    ) -> HTMLResponse:
        """Refuse an operator action on a read-only instance."""
        return render_panel(
            request,
            error=READ_ONLY_MESSAGE,
            status_code=403,
            inspector_name=inspector_name,
        )

    @app.get("/", response_class=HTMLResponse)
    def inventory_page(request: Request) -> HTMLResponse:
        operations_before, operations_limit, worker_before, worker_limit = (
            _history_from_query(request)
        )
        return templates.TemplateResponse(
            request,
            "index.html",
            panel_context(
                None,
                _inspector_from_query(request),
                operations_before,
                operations_limit,
                worker_before,
                worker_limit,
            ),
        )

    @app.get("/workers", response_class=HTMLResponse)
    def workers_table(request: Request) -> HTMLResponse:
        """Return the Worker panel as an HTML fragment for an HTMX swap."""
        return render_panel(request, inspector_name=_inspector_from_query(request))

    @app.get("/operations", response_class=HTMLResponse)
    def operations_page(request: Request) -> HTMLResponse:
        """Return an older Operation log window as an HTML fragment."""
        worker_name = request.query_params.get("worker")
        if worker_name is not None and worker_name not in _known_worker_names():
            return HTMLResponse(
                f"Unknown Worker: {worker_name}.", status_code=404
            )
        before = _parse_before(
            request.query_params.get("before")
            or request.query_params.get("operations_before")
            or request.query_params.get("worker_before")
        )
        limit = _parse_history_limit(
            request.query_params.get("limit")
            or request.query_params.get("operations_limit")
            or request.query_params.get("worker_limit"),
            OPERATION_PAGE_LIMIT,
        )
        groups, shown, oldest, has_more = _render_groups(
            worker_name, limit, before
        )
        total = (
            reconciled.operation_count_for_worker(worker_name)
            if worker_name is not None
            else reconciled.operation_count()
        )
        return templates.TemplateResponse(
            request,
            "partials/operations.html",
            {
                "operation_groups": groups,
                "operation_count": total,
                "operation_shown": shown,
                "operation_oldest_seq": oldest,
                "operation_has_more": has_more,
                "operation_limit": limit,
                "worker_name": worker_name,
                "inspector_name": _inspector_from_query(request),
            },
        )

    @app.get("/workers/{worker_name}", response_class=HTMLResponse)
    def worker_inspector(request: Request, worker_name: str) -> HTMLResponse:
        """Return the Worker panel with the inspector open for one Worker."""
        if worker_name not in _known_worker_names():
            return HTMLResponse(f"Unknown Worker: {worker_name}.", status_code=404)
        return render_panel(request, inspector_name=worker_name)

    @app.api_route(
        "/workers/{worker_name}/selection", methods=_STATE_CHANGING_METHODS
    )
    async def change_selection(request: Request, worker_name: str) -> HTMLResponse:
        forbidden = _state_change_forbidden(request)
        if forbidden is not None:
            return forbidden
        inspector_name = _inspector_from_query(request)
        if reconciled.read_only:
            return read_only_panel(request, inspector_name)
        fields = await _form_fields(request)
        try:
            reconciled.set_selected(worker_name, _parse_checkbox(fields.get("selected")))
        except InvalidSettingError as exc:
            if str(exc) == READ_ONLY_MESSAGE:
                return read_only_panel(request, inspector_name)
            return render_panel(request, error=str(exc), inspector_name=inspector_name)
        return render_panel(request, inspector_name=_preserve_inspector(inspector_name))

    @app.api_route("/workers/{worker_name}/priority", methods=_STATE_CHANGING_METHODS)
    async def change_priority(request: Request, worker_name: str) -> HTMLResponse:
        forbidden = _state_change_forbidden(request)
        if forbidden is not None:
            return forbidden
        inspector_name = _inspector_from_query(request)
        if reconciled.read_only:
            return read_only_panel(request, inspector_name)
        fields = await _form_fields(request)
        raw = fields.get("priority")
        priority = _parse_int(raw if isinstance(raw, str) else None)
        try:
            if priority is None:
                raise InvalidSettingError("Priority must be an integer from 0 to 100.")
            reconciled.set_priority(worker_name, priority)
        except InvalidSettingError as exc:
            if str(exc) == READ_ONLY_MESSAGE:
                return read_only_panel(request, inspector_name)
            return render_panel(request, error=str(exc), inspector_name=inspector_name)
        return render_panel(request, inspector_name=_preserve_inspector(inspector_name))

    @app.api_route("/workers/{worker_name}/forget", methods=_STATE_CHANGING_METHODS)
    async def forget_worker(request: Request, worker_name: str) -> HTMLResponse:
        forbidden = _state_change_forbidden(request)
        if forbidden is not None:
            return forbidden
        inspector_name = _inspector_from_query(request)
        if reconciled.read_only:
            return read_only_panel(request, inspector_name)
        try:
            reconciled.forget_worker(worker_name)
        except InvalidSettingError as exc:
            if str(exc) == READ_ONLY_MESSAGE:
                return read_only_panel(request, inspector_name)
            return render_panel(request, error=str(exc), inspector_name=inspector_name)
        return render_panel(request, inspector_name=_preserve_inspector(inspector_name))

    @app.api_route(
        "/workers/{worker_name}/backoff/clear", methods=_STATE_CHANGING_METHODS
    )
    async def clear_backoff(request: Request, worker_name: str) -> HTMLResponse:
        forbidden = _state_change_forbidden(request)
        if forbidden is not None:
            return forbidden
        inspector_name = _inspector_from_query(request)
        if reconciled.read_only:
            return read_only_panel(request, inspector_name)
        try:
            reconciled.clear_backoff(worker_name)
        except InvalidSettingError as exc:
            if str(exc) == READ_ONLY_MESSAGE:
                return read_only_panel(request, inspector_name)
            return render_panel(request, error=str(exc), inspector_name=inspector_name)
        return render_panel(request, inspector_name=_preserve_inspector(inspector_name))

    @app.api_route("/settings/limit", methods=_STATE_CHANGING_METHODS)
    async def change_limit(request: Request) -> HTMLResponse:
        forbidden = _state_change_forbidden(request)
        if forbidden is not None:
            return forbidden
        if reconciled.read_only:
            return read_only_panel(request)
        fields = await _form_fields(request)
        raw = fields.get("limit")
        limit = _parse_int(raw if isinstance(raw, str) else None)
        inspector_name = _inspector_from_query(request)
        try:
            if limit is None:
                raise InvalidSettingError("Running limit must be an integer of 1 or more.")
            reconciled.set_running_limit(limit)
        except InvalidSettingError as exc:
            if str(exc) == READ_ONLY_MESSAGE:
                return read_only_panel(request, inspector_name)
            return render_panel(request, error=str(exc), inspector_name=inspector_name)
        return render_panel(request, inspector_name=inspector_name)

    @app.api_route("/run", methods=_STATE_CHANGING_METHODS)
    async def change_run(request: Request) -> HTMLResponse:
        forbidden = _state_change_forbidden(request)
        if forbidden is not None:
            return forbidden
        inspector_name = _inspector_from_query(request)
        if reconciled.read_only:
            return read_only_panel(request, inspector_name)
        fields = await _form_fields(request)
        try:
            reconciled.set_run_enabled(_parse_run(fields.get("run")))
        except InvalidSettingError as exc:
            if str(exc) == READ_ONLY_MESSAGE:
                return read_only_panel(request, inspector_name)
            return render_panel(request, error=str(exc), inspector_name=inspector_name)
        return render_panel(request, inspector_name=inspector_name)


    @app.get("/operations/export")
    def export_operations(request: Request) -> object:
        """Return the machine-readable Operation log for a time window."""
        raw_from = request.query_params.get("from")
        raw_to = request.query_params.get("to")
        start = _parse_moment(raw_from) if raw_from else None
        end = _parse_moment(raw_to) if raw_to else None
        if (raw_from and start is None) or (raw_to and end is None):
            return JSONResponse(
                {"detail": "Query params 'from' and 'to' must be ISO datetimes."},
                status_code=400,
            )
        return JSONResponse(reconciled.export_operations(start=start, end=end))

    return app
