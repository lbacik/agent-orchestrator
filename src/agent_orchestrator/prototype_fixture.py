"""PROTOTYPE (#6), throwaway: in-memory fixture for the operator panel variants.

Question: can an operator identify the desired Workers, set their priorities and
the Running limit, start management, and understand the outcome from one web
interface?

Nothing here talks to Docker or a tracker. Controls change these dicts and add an
`operator` entry to the Operation log; allocation is not recomputed, so the
Worker statuses stay as scripted for the chosen scenario.
"""

import copy
from typing import Any

SCENARIOS: dict[str, str] = {
    "handover": "B waits for A's task (normal handover)",
    "check-failed": "B: Queue Count check failed",
    "restart": "After restart: observe-only first cycle",
    "degraded": "No state volume + read-only lock",
}

NOW = "14:06"

# Worker statuses use a tone: ok, wait, warn, error, muted.
_BASE_WORKERS: list[dict[str, Any]] = [
    {
        "name": "forge-bravo",
        "engine": "coding-agent",
        "selected": True,
        "priority": 80,
        "docker": "exited",
        "contract": None,
        "queue": 3,
        "queue_at": "14:01",
        "uncovered": 2,
        "tone": "wait",
        "headline": "Waiting for forge-alpha to finish its current task",
        "detail": "forge-alpha is draining since 14:02 to free a slot. "
        "forge-bravo has 2 uncovered items and the higher Priority (80 > 40).",
        "next": "Starts in forge-alpha's slot as soon as forge-alpha stops.",
        "actions": [],
    },
    {
        "name": "forge-echo",
        "engine": "coding-agent",
        "selected": True,
        "priority": 70,
        "docker": "exited",
        "contract": None,
        "queue": 2,
        "queue_at": "13:58",
        "uncovered": 1,
        "tone": "error",
        "headline": "Backoff after a failed start",
        "detail": "Start at 14:00 failed: the container exited with code 1 after 6 s "
        "(3rd failure in a row).",
        "next": "RUN tries again after 14:16, unless you clear the backoff.",
        "actions": ["clear-backoff"],
    },
    {
        "name": "forge-charlie",
        "engine": "simple-coding-agent",
        "selected": True,
        "priority": 60,
        "docker": "running",
        "contract": "active",
        "queue": 1,
        "queue_at": "14:05",
        "uncovered": 1,
        "tone": "ok",
        "headline": "Working on lbacik/agent-forge#121",
        "detail": "Running; Intake open.",
        "next": "Keeps running while it has Uncovered Demand.",
        "actions": [],
    },
    {
        "name": "forge-foxtrot",
        "engine": "coding-agent",
        "selected": True,
        "priority": 55,
        "docker": "running",
        "contract": "paused",
        "queue": 2,
        "queue_at": "14:05",
        "uncovered": 0,
        "tone": "warn",
        "headline": "Hold: Intake closed outside RUN",
        "detail": "Intake was closed at 13:40 from agent-dashboard. "
        "It still occupies a slot.",
        "next": "RUN leaves it alone until someone resumes it outside RUN.",
        "actions": [],
    },
    {
        "name": "forge-golf",
        "engine": "coding-agent",
        "selected": True,
        "priority": 50,
        "docker": "running",
        "contract": "needs attention",
        "queue": None,
        "queue_at": None,
        "uncovered": None,
        "tone": "error",
        "headline": "Needs attention",
        "detail": "The Worker reports `needs attention`: its last Attempt on "
        "lbacik/site#44 stopped on a merge conflict.",
        "next": "RUN leaves it alone. Fix it on the Worker, then it rejoins.",
        "actions": [],
    },
    {
        "name": "forge-alpha",
        "engine": "coding-agent",
        "selected": True,
        "priority": 40,
        "docker": "running",
        "contract": "active",
        "queue": 0,
        "queue_at": "14:05",
        "uncovered": 0,
        "tone": "wait",
        "headline": "Draining since 14:02 for forge-bravo",
        "detail": "Intake closed by RUN (`stop`). Finishing lbacik/agent-forge#118; "
        "no new Claims.",
        "next": "When the task ends: `paused` → docker stop → forge-bravo starts.",
        "actions": [],
        "drain_since": "14:02",
    },
    {
        "name": "forge-hotel",
        "engine": "simple-coding-agent",
        "selected": True,
        "priority": 30,
        "docker": "exited",
        "contract": None,
        "queue": 2,
        "queue_at": "14:01",
        "uncovered": 0,
        "tone": "muted",
        "headline": "No Uncovered Demand",
        "detail": "Both of its items are also eligible for forge-bravo (80) or "
        "forge-charlie (60).",
        "next": "Stays stopped until it has items nobody above it covers.",
        "actions": [],
    },
    {
        "name": "docs-delta",
        "engine": "coding-agent",
        "selected": False,
        "priority": 50,
        "docker": "running",
        "contract": "active",
        "queue": None,
        "queue_at": None,
        "uncovered": None,
        "tone": "muted",
        "headline": "Not selected, running",
        "detail": "Started outside the Orchestrator. It occupies a slot.",
        "next": "RUN never starts or stops it.",
        "actions": [],
    },
    {
        "name": "forge-kilo",
        "engine": "coding-agent",
        "selected": False,
        "priority": 50,
        "docker": "exited",
        "contract": None,
        "queue": None,
        "queue_at": None,
        "uncovered": None,
        "tone": "muted",
        "headline": "New: discovered at 13:55",
        "detail": "New Workers start unselected with Priority 50.",
        "next": "Select it to let RUN manage it.",
        "actions": [],
        "new": True,
    },
    {
        "name": "forge-juliet",
        "engine": "coding-agent",
        "selected": True,
        "priority": 50,
        "docker": "duplicate",
        "contract": None,
        "queue": None,
        "queue_at": None,
        "uncovered": None,
        "tone": "error",
        "headline": "Duplicate Worker name: 2 containers",
        "detail": "Containers 3f9a1c and 81be02 both carry instance=forge-juliet.",
        "next": "Unmanaged until only one container has this name.",
        "actions": [],
    },
    {
        "name": "legacy-india",
        "engine": "coding-agent",
        "selected": True,
        "priority": 45,
        "docker": "missing",
        "contract": None,
        "queue": None,
        "queue_at": None,
        "uncovered": None,
        "tone": "muted",
        "headline": "Missing since 30 Nov 09:12",
        "detail": "Selected, but no container with this Worker name is on the host.",
        "next": "Kept until you forget it or it comes back.",
        "actions": ["forget"],
    },
]

# Operation log, newest first. One entry per operation id; steps oldest first.
_BASE_LOG: list[dict[str, Any]] = [
    {
        "op": "op-0142",
        "time": "14:02",
        "source": "run",
        "worker": "forge-alpha",
        "action": "Drain",
        "reason": "Preemption: forge-bravo (Priority 80) has 2 uncovered items; "
        "forge-alpha (Priority 40) is the lowest-ranked running selected Worker.",
        "outcome": ("wait", "in progress since 14:02"),
        "steps": [
            ("14:02:03", "contract `stop` sent (orch-0142)"),
            ("14:02:04", "Intake closed; waiting for lbacik/agent-forge#118"),
        ],
    },
    {
        "op": "op-0141",
        "time": "14:01",
        "source": "run",
        "worker": "forge-bravo",
        "action": "Probe",
        "reason": "Queue Count of a stopped selected Worker is older than 10 min.",
        "outcome": ("ok", "Queue Count 3"),
        "steps": [
            ("14:01:40", "Probe container started"),
            ("14:01:50", "Queue Count 3 read; Probe removed"),
        ],
    },
    {
        "op": "op-0140",
        "time": "14:00",
        "source": "run",
        "worker": "forge-echo",
        "action": "Start",
        "reason": "Free slot and 1 uncovered item.",
        "outcome": ("error", "failed: exited with code 1 after 6 s; backoff until 14:16"),
        "steps": [
            ("14:00:12", "docker start"),
            ("14:00:18", "container exited (code 1)"),
            ("14:00:18", "backoff 16 min (3rd failure)"),
        ],
    },
    {
        "op": "op-0139",
        "time": "14:00",
        "source": "run",
        "worker": "forge-hotel",
        "action": "Skip start",
        "reason": "No Uncovered Demand: its 2 items are covered by forge-bravo and "
        "forge-charlie.",
        "outcome": ("muted", "skipped"),
        "steps": [],
    },
    {
        "op": "op-0138",
        "time": "13:58",
        "source": "operator",
        "worker": "forge-bravo",
        "action": "Set Priority",
        "reason": "Priority 50 → 80.",
        "outcome": ("ok", "saved"),
        "steps": [],
    },
    {
        "op": "op-0137",
        "time": "13:57",
        "source": "operator",
        "worker": "forge-bravo",
        "action": "Select",
        "reason": "Selected for RUN.",
        "outcome": ("ok", "saved"),
        "steps": [],
    },
    {
        "op": "op-0136",
        "time": "13:55",
        "source": "observed",
        "worker": "forge-kilo",
        "action": "Discovered",
        "reason": "New Worker found on the host; unselected, Priority 50.",
        "outcome": ("muted", "observed"),
        "steps": [],
    },
    {
        "op": "op-0135",
        "time": "13:40",
        "source": "observed",
        "worker": "forge-foxtrot",
        "action": "Hold",
        "reason": "Intake closed by `stop` that RUN did not send (agent-dashboard).",
        "outcome": ("warn", "observed"),
        "steps": [],
    },
]


def _apply_scenario(scenario: str, state: dict[str, Any]) -> None:
    workers = {w["name"]: w for w in state["workers"]}
    alpha, bravo = workers["forge-alpha"], workers["forge-bravo"]

    if scenario == "check-failed":
        bravo.update(
            queue=None,
            queue_at="14:02",
            uncovered=None,
            tone="error",
            headline="Queue Count unavailable. Last check failed 4 minutes ago.",
            detail="Probe at 14:02 failed: tracker request timed out. "
            "RUN never starts a Worker whose Queue Count is unknown.",
            next="Next Probe at 14:07.",
        )
        alpha.update(
            queue=1,
            uncovered=1,
            tone="ok",
            headline="Working on lbacik/agent-forge#118",
            detail="Running; Intake open.",
            next="Keeps running while it has Uncovered Demand.",
        )
        alpha.pop("drain_since", None)
        log = state["log"]
        log[:] = [e for e in log if e["op"] not in ("op-0142", "op-0141")]
        log.insert(
            0,
            {
                "op": "op-0141",
                "time": "14:02",
                "source": "run",
                "worker": "forge-bravo",
                "action": "Probe",
                "reason": "Queue Count of a stopped selected Worker is older than 10 min.",
                "outcome": ("error", "failed: tracker request timed out; retry at 14:07"),
                "steps": [
                    ("14:02:00", "Probe container started"),
                    ("14:02:30", "tracker request timed out after 30 s; Probe removed"),
                ],
            },
        )

    if scenario == "restart":
        state["banners"].append(
            (
                "info",
                "Orchestrator restarted at 14:05. RUN is on, but this first cycle only "
                "observes; it acts from the next cycle (about 14:06).",
            )
        )
        state["first_cycle"] = True
        state["log"].insert(
            0,
            {
                "op": "op-0143",
                "time": "14:05",
                "source": "observed",
                "worker": "forge-alpha",
                "action": "Drain adopted",
                "reason": "After restart: orch-0142 found in the Worker's recent_commands; "
                "forge-alpha still `active`.",
                "outcome": ("wait", "continuing op-0142"),
                "steps": [],
            },
        )

    if scenario == "degraded":
        state["banners"].append(
            (
                "warn",
                "No state volume is mounted. Settings, RUN and the Operation log are "
                "lost when the container restarts.",
            )
        )
        state["banners"].append(
            (
                "error",
                "Read-only: another Orchestrator instance holds the lock "
                "(since 13:12). You can watch, but not change anything.",
            )
        )
        state["read_only"] = True


def new_state(scenario: str) -> dict[str, Any]:
    state: dict[str, Any] = {
        "scenario": scenario,
        "now": NOW,
        "run": True,
        "limit": 5,
        "banners": [],
        "read_only": False,
        "first_cycle": False,
        "last_cycle": "14:05:58",
        "demand": 7,
        "workers": copy.deepcopy(_BASE_WORKERS),
        "log": copy.deepcopy(_BASE_LOG),
    }
    _apply_scenario(scenario, state)
    return state


_STATES: dict[str, dict[str, Any]] = {}
_next_op = [200]


def get_state(scenario: str) -> dict[str, Any]:
    if scenario not in SCENARIOS:
        scenario = "handover"
    if scenario not in _STATES:
        _STATES[scenario] = new_state(scenario)
    return _STATES[scenario]


def reset() -> None:
    _STATES.clear()


def log_operator(state: dict[str, Any], worker: str | None, action: str, reason: str) -> None:
    _next_op[0] += 1
    state["log"].insert(
        0,
        {
            "op": f"op-{_next_op[0]:04d}",
            "time": NOW,
            "source": "operator",
            "worker": worker or "—",
            "action": action,
            "reason": reason,
            "outcome": ("ok", "saved"),
            "steps": [],
        },
    )


def running(state: dict[str, Any]) -> list[dict[str, Any]]:
    return [w for w in state["workers"] if w["docker"] == "running"]


def summary(state: dict[str, Any]) -> dict[str, Any]:
    run = running(state)
    return {
        "running": len(run),
        "running_unselected": sum(1 for w in run if not w["selected"]),
        "draining": [w for w in run if w.get("drain_since")],
        "attention": [w for w in state["workers"] if w["tone"] == "error"],
        "waiting": [
            w
            for w in state["workers"]
            if w["selected"] and w["docker"] == "exited" and w["tone"] in ("wait", "error")
        ],
    }
