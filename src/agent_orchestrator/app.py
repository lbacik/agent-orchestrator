"""FastAPI application factory for the Orchestrator web UI."""

from pathlib import Path
from urllib.parse import parse_qs

from fastapi import FastAPI, Request, Response
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from agent_orchestrator import prototype_fixture as proto
from agent_orchestrator.status import fixture_status

PACKAGE_DIR = Path(__file__).parent

# PROTOTYPE (#6), throwaway: three variants of the operator panel on "/",
# switched with ?variant=A|B|C and ?scenario=<key> from the floating bar.
PROTOTYPE_VARIANTS: dict[str, str] = {
    "A": "Table",
    "B": "Slots board",
    "C": "Summary + inspector",
    "D": "Table + inspector (A+C)",
}


def create_app() -> FastAPI:
    app = FastAPI(title="Agent Orchestrator")
    templates = Jinja2Templates(directory=PACKAGE_DIR / "templates")
    app.mount("/static", StaticFiles(directory=PACKAGE_DIR / "static"), name="static")

    def render_with_status(request: Request, template: str) -> HTMLResponse:
        return templates.TemplateResponse(request, template, {"status": fixture_status()})

    @app.get("/", response_class=HTMLResponse)
    def landing_page(request: Request) -> HTMLResponse:
        variant = request.query_params.get("variant", "A").upper()
        if variant not in PROTOTYPE_VARIANTS:
            variant = "A"
        scenario = request.query_params.get("scenario", "handover")
        if scenario not in proto.SCENARIOS:
            scenario = "handover"
        state = proto.get_state(scenario)
        return templates.TemplateResponse(
            request,
            "prototype/page.html",
            {
                "s": state,
                "sum": proto.summary(state),
                "variant": variant,
                "variants": PROTOTYPE_VARIANTS,
                "scenarios": proto.SCENARIOS,
                "inspect": request.query_params.get("worker"),
            },
        )

    @app.get("/status", response_class=HTMLResponse)
    def status_field(request: Request) -> HTMLResponse:
        """Return the status field as an HTML fragment for an HTMX swap."""
        return render_with_status(request, "partials/status.html")

    # --- PROTOTYPE stubs: mutate the in-memory fixture, then reload the page. ---

    def refresh() -> Response:
        return Response(status_code=204, headers={"HX-Refresh": "true"})

    async def form(request: Request) -> dict[str, str]:
        body = (await request.body()).decode()
        return {k: v[-1] for k, v in parse_qs(body).items()}

    def writable(request: Request) -> dict[str, object] | None:
        state = proto.get_state(request.query_params.get("scenario", "handover"))
        return None if state["read_only"] else state

    def worker(state: dict[str, object], name: str) -> dict[str, object]:
        workers = state["workers"]
        assert isinstance(workers, list)
        return next(w for w in workers if w["name"] == name)

    @app.post("/prototype/run")
    def toggle_run(request: Request) -> Response:
        if (state := writable(request)) is not None:
            state["run"] = not state["run"]
            proto.log_operator(state, None, "RUN" if state["run"] else "STOP", "RUN switched by operator.")
        return refresh()

    @app.post("/prototype/limit")
    async def set_limit(request: Request) -> Response:
        if (state := writable(request)) is not None:
            new = int((await form(request)).get("limit", state["limit"]))  # type: ignore[call-overload]
            proto.log_operator(state, None, "Set Running limit", f"Running limit {state['limit']} → {new}.")
            state["limit"] = new
        return refresh()

    @app.post("/prototype/worker/{name}/select")
    def toggle_select(request: Request, name: str) -> Response:
        if (state := writable(request)) is not None:
            w = worker(state, name)
            w["selected"] = not w["selected"]
            proto.log_operator(
                state, name, "Select" if w["selected"] else "Unselect",
                "Selected for RUN." if w["selected"] else "Removed from RUN's Selection.",
            )
        return refresh()

    @app.post("/prototype/worker/{name}/priority")
    async def set_priority(request: Request, name: str) -> Response:
        if (state := writable(request)) is not None:
            w = worker(state, name)
            new = max(0, min(100, int((await form(request)).get("priority", w["priority"]))))  # type: ignore[call-overload]
            proto.log_operator(state, name, "Set Priority", f"Priority {w['priority']} → {new}.")
            w["priority"] = new
        return refresh()

    @app.post("/prototype/worker/{name}/forget")
    def forget(request: Request, name: str) -> Response:
        if (state := writable(request)) is not None:
            workers = state["workers"]
            assert isinstance(workers, list)
            workers.remove(worker(state, name))
            proto.log_operator(state, name, "Forget", "Missing Worker forgotten: Selection and Priority removed.")
        return refresh()

    @app.post("/prototype/worker/{name}/clear-backoff")
    def clear_backoff(request: Request, name: str) -> Response:
        if (state := writable(request)) is not None:
            w = worker(state, name)
            w.update(
                tone="wait",
                headline="Backoff cleared; next cycle may start it",
                detail="You cleared the backoff at 14:06.",
                next="RUN tries to start it in the next cycle if a slot is free.",
                actions=[],
            )
            proto.log_operator(state, name, "Clear backoff", "Backoff cleared by operator.")
        return refresh()

    @app.post("/prototype/reset")
    def reset() -> Response:
        proto.reset()
        return refresh()

    return app
