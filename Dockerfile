FROM python:3.13-slim

COPY --from=ghcr.io/astral-sh/uv:0.13.7 /uv /bin/uv
COPY --from=docker:27-cli /usr/local/bin/docker /usr/local/bin/docker

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PATH="/app/.venv/bin:$PATH"

WORKDIR /app

# Git is needed to fetch the pinned agent-operator-contract git dependency.
RUN apt-get update \
    && apt-get install -y --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/*

# Install dependencies first so they are cached independently of app changes.
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project

COPY src ./src
RUN uv sync --locked --no-dev --no-editable

RUN useradd --system --no-create-home orchestrator
RUN install -d -o orchestrator -g orchestrator /data
USER orchestrator

VOLUME ["/data"]

EXPOSE 8000
CMD ["agent-orchestrator", "--host", "0.0.0.0", "--port", "8000"]
