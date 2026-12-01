"""FastAPI application factory for the Orchestrator web UI."""

from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from agent_orchestrator.status import fixture_status

PACKAGE_DIR = Path(__file__).parent


def create_app() -> FastAPI:
    app = FastAPI(title="Agent Orchestrator")
    templates = Jinja2Templates(directory=PACKAGE_DIR / "templates")
    app.mount("/static", StaticFiles(directory=PACKAGE_DIR / "static"), name="static")

    def render_with_status(request: Request, template: str) -> HTMLResponse:
        return templates.TemplateResponse(request, template, {"status": fixture_status()})

    @app.get("/", response_class=HTMLResponse)
    def landing_page(request: Request) -> HTMLResponse:
        return render_with_status(request, "index.html")

    @app.get("/status", response_class=HTMLResponse)
    def status_field(request: Request) -> HTMLResponse:
        """Return the status field as an HTML fragment for an HTMX swap."""
        return render_with_status(request, "partials/status.html")

    return app
