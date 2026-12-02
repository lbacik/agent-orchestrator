# Agent Orchestrator

A single-host Orchestrator for agent Worker containers, with a web UI built on
FastAPI, Jinja2, HTMX and plain CSS. HTMX is bundled in the package
(`src/agent_orchestrator/static/htmx.min.js`), so neither Node.js nor an
external CDN is needed to build or run the app.

The Inventory panel lists the Workers from a Fake Host seeded with demo Workers
and needs no Docker socket.

## Local development

Requirements: [uv](https://docs.astral.sh/uv/) (it installs Python 3.13 if needed).

```sh
uv sync --locked                  # install the locked dependency set from uv.lock
uv run agent-orchestrator         # serve the app on 127.0.0.1:8000
```

Open <http://127.0.0.1:8000/>. Use `--host` and `--port` to change the address.

For auto-reload while editing:

```sh
uv run uvicorn agent_orchestrator.app:create_app --factory --reload
```

## Checks

```sh
uv run pytest                     # Inventory core, page, fragment and asset tests
uv run mypy                       # type checking
```

## Docker

```sh
docker build -t agent-orchestrator .
docker run --rm -p 8000:8000 agent-orchestrator
```

Open <http://127.0.0.1:8000/>. The image contains the app, its templates and
static assets, and the dependencies installed from `uv.lock`.
