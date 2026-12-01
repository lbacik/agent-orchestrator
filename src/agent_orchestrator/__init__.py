import argparse

import uvicorn


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the Agent Orchestrator web UI.")
    parser.add_argument("--host", default="127.0.0.1", help="interface to bind")
    parser.add_argument("--port", type=int, default=8000, help="port to listen on")
    args = parser.parse_args()
    uvicorn.run("agent_orchestrator.app:create_app", factory=True, host=args.host, port=args.port)
