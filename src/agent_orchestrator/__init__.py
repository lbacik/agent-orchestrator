import argparse
import logging
import os
from pathlib import Path

import uvicorn


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the Agent Orchestrator web UI.")
    parser.add_argument("--host", default="127.0.0.1", help="interface to bind")
    parser.add_argument("--port", type=int, default=8000, help="port to listen on")
    parser.add_argument(
        "--state-dir",
        default="/data",
        help="state directory holding state.db (env AGENT_ORCHESTRATOR_STATE_DIR overrides when flag is default)",
    )
    parser.add_argument(
        "--docker",
        default=None,
        help="docker binary (default: AGENTFLEET_DOCKER env or 'docker')",
    )
    args = parser.parse_args()
    # One process log for every module logger, on the container's stderr.
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    # Import here so --help stays fast and unit imports stay light.
    from agent_orchestrator.app import create_app, create_real_core
    from agent_orchestrator.settings import InvalidIntervalError, load_polling_intervals

    from agent_orchestrator.auth import InvalidAuthConfigError, load_auth_config

    try:
        intervals = load_polling_intervals()
        auth = load_auth_config(os.environ)
    except (InvalidIntervalError, InvalidAuthConfigError) as exc:
        parser.error(str(exc))

    core = create_real_core(
        state_dir=Path(args.state_dir), docker=args.docker, intervals=intervals
    )
    app = create_app(core, intervals=intervals, auth=auth)
    uvicorn.run(app, host=args.host, port=args.port)
