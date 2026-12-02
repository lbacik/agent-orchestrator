"""FastAPI application factory for the Orchestrator web UI."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from agent_orchestrator.core import OrchestratorCore
from agent_orchestrator.fake_host import FakeHost
from agent_orchestrator.host import DiscoveredContainer

PACKAGE_DIR = Path(__file__).parent

RECONCILE_INTERVAL_SECONDS: float = 1.0


def create_demo_core() -> OrchestratorCore:
    """Build a core on a Fake Host seeded with demo Workers."""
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
    core = OrchestratorCore(host)
    core.cycle()
    return core


def create_app(core: OrchestratorCore | None = None) -> FastAPI:
    """Build the web app around the given core, defaulting to demo data."""
    reconciled = create_demo_core() if core is None else core

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        stop = asyncio.Event()

        async def reconcile_loop() -> None:
            while not stop.is_set():
                reconciled.cycle()
                try:
                    await asyncio.wait_for(stop.wait(), timeout=RECONCILE_INTERVAL_SECONDS)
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
    templates = Jinja2Templates(directory=PACKAGE_DIR / "templates")
    app.mount("/static", StaticFiles(directory=PACKAGE_DIR / "static"), name="static")

    def render_with_workers(request: Request, template: str) -> HTMLResponse:
        return templates.TemplateResponse(request, template, {"rows": reconciled.worker_rows()})

    @app.get("/", response_class=HTMLResponse)
    def inventory_page(request: Request) -> HTMLResponse:
        return render_with_workers(request, "index.html")

    @app.get("/workers", response_class=HTMLResponse)
    def workers_table(request: Request) -> HTMLResponse:
        """Return the Worker table as an HTML fragment for an HTMX swap."""
        return render_with_workers(request, "partials/workers.html")

    return app
