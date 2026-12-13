# Agent Orchestrator

A single-host Orchestrator for agent Worker containers, with a web UI built on
FastAPI, Jinja2, HTMX and plain CSS. HTMX is bundled in the package
(`src/agent_orchestrator/static/htmx.min.js`), so neither Node.js nor an
external CDN is needed to build or run the app.

The Inventory panel lists the Workers discovery finds on the Docker host,
running or stopped. Web tests build the app on a Fake Host seeded with demo
Workers and need no Docker socket.

## Local development

Requirements: [uv](https://docs.astral.sh/uv/) (it installs Python 3.13 if needed).

```sh
uv sync --locked                  # install the locked dependency set from uv.lock
uv run agent-orchestrator --state-dir ./state   # serve the app on 127.0.0.1:8000
```

Open <http://127.0.0.1:8000/>. Use `--host` and `--port` to change the address.
The entry point uses the real Docker contract Host: it reads Workers through
the Docker socket with the `agent-operator-contract` client (pinned at
`v1.4.0`). Without a Docker daemon the Inventory stays empty and discovery
reports `docker-unreadable`; the `create_app()` factory without arguments
still serves demo Workers for UI work.

Discovery keeps contract Workers, running or stopped, identified by their
contract `instance` label. It leaves out containers without the discovery
labels, with an unsupported contract major, created as one-off Compose runs
(`com.docker.compose.oneoff=True`), and legacy `simple-coding-agent`
containers carrying only the role label. Containers sharing a Worker name are
reported as one `duplicate` row.

Queue Counts come from the contract's `queue list`. A running Worker is read
online; a stopped one is read by a Probe, a throwaway `docker run` of its
image with its networks, environment and read-only volumes that never starts
the engine. One Probe runs at a time and needs Docker Engine 25 or later.
A Worker whose `identity` does not advertise the `queue` capability (such as
a contract 1.2 producer) shows `unknown` (`unsupported`, never zero).

## Polling intervals

On resource-constrained hosts (for example a Raspberry Pi 5) trade slower
refreshes for less background CPU and Docker activity through deployment
configuration. The reconcile loop polls Docker about once a second even with
RUN off, and every open panel tab requests `/workers` every two seconds.

| Environment variable | Default (seconds) | Controls |
| --- | ---: | --- |
| `AGENT_ORCHESTRATOR_RECONCILE_INTERVAL_SECONDS` | 1 | Wait between background reconcile cycles, including Docker discovery |
| `AGENT_ORCHESTRATOR_PANEL_REFRESH_SECONDS` | 2 | Automatic `/workers` refresh, including when a Worker inspector is open |
| `AGENT_ORCHESTRATOR_QUEUE_REFRESH_SECONDS` | 60 | Queue refresh for selected running Workers |
| `AGENT_ORCHESTRATOR_PROBE_REFRESH_SECONDS` | 120 | Queue Probe for selected stopped Workers |
| `AGENT_ORCHESTRATOR_GATE_REFRESH_SECONDS` | 60 | Background Gate refresh for selected running Workers |
| `AGENT_ORCHESTRATOR_GATE_STOPPED_REFRESH_SECONDS` | 120 | Background Gate refresh for selected stopped Workers |
| `AGENT_ORCHESTRATOR_GATE_UNSELECTED_REFRESH_SECONDS` | 600 | Background Gate refresh for unselected Workers |

Load location and precedence: at startup the Orchestrator reads these
settings from the process environment, with fallback to a local `.env` file
in the working directory where the process starts. Process environment wins
over `.env`; `.env` wins over the built-in defaults. See `.env.example` for
a copyable file. Intervals must be finite positive numbers of seconds;
an invalid value stops startup with a message naming the setting.

Local usage:

```sh
cp -n .env.example .env   # create the file without replacing an existing one
uv run agent-orchestrator --state-dir ./state
```

Restart the local process to apply changes (the same holds for
`uv run uvicorn agent_orchestrator.app:create_app --factory --reload`,
which reads the same environment).

Docker usage (the existing image is reused; no rebuild is needed):

```sh
docker run --rm \
  --env-file .env \
  -v /var/run/docker.sock:/var/run/docker.sock \
  -v orchestrator-data:/data \
  -p 127.0.0.1:8000:8000 \
  agent-orchestrator
```

or with the project Compose file. Create `.env` from `.env.example` if it does
not already exist, then set `DOCKER_GID` to the host's Docker group id and
adjust the listen address and port if needed:

```sh
docker --context rpi5 compose up -d --build
```

Compose reads `.env` both for its deployment settings and as the container's
environment. Recreate the container with the new environment to apply changes.
Worker actions still read fresh Gate and Queue state before they act;
the intervals above only throttle background refreshes.

For auto-reload while editing:

```sh
uv run uvicorn agent_orchestrator.app:create_app --factory --reload
```

## Checks

```sh
uv run pytest                     # Inventory core, page, fragment and asset tests
uv run mypy                       # type checking
```

Every operational release also passes the real-host gate in
[`acceptance/`](acceptance/README.md): a runbook for the six release
scenarios, Compose definitions for the acceptance Workers, fixture scripts
and the `pytest -m realhost` judge, which default test runs leave out.

## Docker

Build the image (it contains the app, its templates and static assets, the
Docker CLI and the pinned contract client):

```sh
docker build -t agent-orchestrator .
```

Run it against the host's Docker with a state volume, publishing only on
loopback:

```sh
docker run --rm \
  -v /var/run/docker.sock:/var/run/docker.sock \
  -v orchestrator-data:/data \
  -p 127.0.0.1:8000:8000 \
  agent-orchestrator
```

Open <http://127.0.0.1:8000/>. The image shows the host's Workers and their
Queue Counts; Workers without the `queue` capability show `unknown`.

What each flag does:

- `-v /var/run/docker.sock:/var/run/docker.sock` gives the container read
  access to the host's Docker daemon. Discovery runs `docker ps` and
  `docker inspect` through it; without the mount the Inventory stays empty
  with `docker-unreadable`.
- `-v orchestrator-data:/data` persists Selection, Priority, the Running
  limit, the RUN switch and the Operation log in `/data/state.db`. The image
  declares `/data` as a volume. Without a volume settings are lost on
  restart. Override with `--state-dir` or `AGENT_ORCHESTRATOR_STATE_DIR`.
- `-p 127.0.0.1:8000:8000` publishes the panel only on the host's loopback.
  The image listens on `0.0.0.0:8000` inside the container, but the default
  bind for local runs stays `127.0.0.1`. Never publish `0.0.0.0` without an
  authenticating layer in front.
- `--docker` (or `AGENTFLEET_DOCKER`) selects the Docker binary when it is
  not on `PATH`.

Socket permissions: the image runs as the non-root `orchestrator` user, but
`/var/run/docker.sock` is usually `root:docker` with mode `0660`. Grant
access with the host's `docker` group id:

```sh
DOCKER_GID="$(getent group docker | cut -d: -f3)"
docker run --rm \
  --group-add "$DOCKER_GID" \
  -v /var/run/docker.sock:/var/run/docker.sock \
  -v orchestrator-data:/data \
  -p 127.0.0.1:8000:8000 \
  agent-orchestrator
```

The root `compose.yaml` uses the same group id through `DOCKER_GID`, mounts the
Docker socket and state volume, and uses host networking. With host networking
there is no port mapping: the Orchestrator listens directly on the host address
and port set by `AGENT_ORCHESTRATOR_HOST` and `AGENT_ORCHESTRATOR_PORT`. The
address must exist on the host. Binding to `10.0.1.11` makes the panel
reachable on that network interface; the panel has no authentication, so use
`127.0.0.1` with an SSH tunnel or an authenticated reverse proxy unless network
access is otherwise protected.

Remote access: never expose the panel unauthenticated. Reach a loopback-only
publish through an SSH tunnel:

```sh
ssh -L 8000:localhost:8000 user@orchestrator-host
```

or put an authenticating reverse proxy (for example Caddy with `basic_auth`,
or your tailnet) in front of the container and keep the `-p 127.0.0.1:...`
publish.
