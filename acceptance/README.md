# Release acceptance: the real-host gate

Every operational release (RUN on a real host) runs this gate on a clean
dev host before it ships. It covers the six scenarios decided in
[#12](https://github.com/lbacik/agent-orchestrator/issues/12), whose risk
sits on the boundary with real Docker or a real engine. Decision branches
are covered by the automated tests in CI, which gate the release too.

A run passes when the `realhost` judge finds no violation in any scenario.
The judge checks each scenario on four sources:

1. **Operation log:** the expected entries sharing one operation id, with
   the expected reasons and outcomes.
2. **Docker:** `docker events` over the scenario window show no
   `stop`/`kill` of a Worker before it reached `paused` (a `completed`
   `stop` and no running Attempt), and no successor `start` before the
   predecessor's `die`.
3. **Contract:** `attempts list` shows no `interrupted` Attempt and no
   `attention_required`; Intake ownership (`orch-` in `recent_commands`)
   is as expected.
4. **Tracker:** every fixture issue is claimed (assigned) at most once.

Sources 2-4 don't come from the Orchestrator, so a release can't pass on
the word of the program under test alone.

## What is here

| Path | What it is |
| --- | --- |
| `README.md` | This runbook. |
| `compose.yaml` | The acceptance Workers and the Orchestrator under test. |
| `coding-agent/Dockerfile` | Retargets coding-agent's reference deployment image at one sandbox repository. |
| `.env.example` | Settings and secrets; copy to `.env` (git-ignored). |
| `fixtures.py` | `preflight`, `check`, `setup` and `teardown` of fixture issues. |
| `record.py` | Opens and closes a scenario window and collects its evidence. |
| `test_realhost.py` | The `pytest -m realhost` judge (excluded from default runs). |
| `judge.py`, `scenarios.py`, `evidence.py` | The judge's checks, per-scenario verdicts and evidence layout. |
| `runs/` | Recorded runs (git-ignored); attach a run to the release. |

The acceptance Workers, each on its own sandbox repository, so A and B
have disjoint Demand:

| Worker | Engine | Repository | Queue label |
| --- | --- | --- | --- |
| `acceptance-a` | coding-agent | `lbacik/coding-agent-sandbox` | `agent:implement` |
| `acceptance-b` | coding-agent | `lbacik/coding-agent-sandbox-b` | `agent:implement` |
| `acceptance-s` | simple-coding-agent | `lbacik/simple-coding-agent-sandbox` | `ready-for-agent` |

## Prerequisites

- A clean dev host: a Docker context (for example OrbStack) where no
  contract Workers exist except the acceptance ones, with Docker Engine 25
  or newer (Probes) and Compose 2.17 or newer (`service:` build contexts).
  `fixtures preflight` refuses any other host, so a production context is
  never touched.
- The three sandbox repositories exist. `lbacik/coding-agent-sandbox` and
  `lbacik/coding-agent-sandbox-b` carry the Project Profile
  `docs/agents/project-profile.yml`; `lbacik/simple-coding-agent-sandbox`
  carries `docs/agents/simple-coding-agent-profile.yml`.
- A fine-grained PAT for the three repositories (contents, issues and pull
  requests, read & write) and the model credentials of both engines. The
  repositories are public, so reads succeed even with a read-only token: a
  Worker halting `claim-interrupted` on a 403 "Resource not accessible by
  personal access token" from `.../assignees` means the PAT lacks issues
  or pull requests write. Teardown then reports that Worker `NEEDS
  ATTENTION`: check that the issue has no assignee, close it by hand, note
  it, fix the PAT and start over with a reset under a new run id.
- `uv` and an authenticated `gh` with write access to the three
  repositories (fixture issues are created and closed as you).
- An Orchestrator build with `queue list` and the Probe (contract 1.3).

## One-time host setup

From the repository root:

```sh
cp acceptance/.env.example acceptance/.env   # then fill it in
uv sync --locked

CTX=orbstack                     # the same value as ACCEPTANCE_DOCKER_CONTEXT
dc() { docker --context "$CTX" compose -f acceptance/compose.yaml "$@"; }
af() { uv run agentfleet --context "$CTX" "$@"; }

dc --profile orchestrator build  # engines at the pinned refs, and the Orchestrator
dc rm -f acceptance-a acceptance-b acceptance-s   # on a host used before:
docker --context "$CTX" volume rm -f acceptance_state-a acceptance_state-b acceptance_data-s
dc create acceptance-a acceptance-b acceptance-s
dc up -d orchestrator            # the panel at http://127.0.0.1:8000
uv run python -m acceptance.fixtures preflight
```

`dc create` only creates the Worker containers, on fresh volumes. From
here on the Orchestrator and the steps below start and stop them.

## Running the gate

Pick a run id and keep these helpers in the shell for the whole run:

```sh
RUN=$(date -u +%Y%m%d)-1
fx() { uv run python -m acceptance.fixtures "$@"; }
rec() { uv run python -m acceptance.record "$1" --run "$RUN" --scenario "$2"; }
```

Keep notes of anything unusual in `acceptance/runs/$RUN/notes.md`.

Each scenario follows the same frame:

1. **Reset** the Workers (below) and set the panel as the scenario says.
2. `fx setup --run "$RUN" --scenario <name>` creates its fixture issues.
3. `rec start <name>` opens the window and starts the `docker events`
   capture.
4. Do the scenario's steps.
5. `rec stop <name>` closes the window and collects the evidence into
   `acceptance/runs/$RUN/<name>/`.

The window must cover every step, so don't stop the recording early.

### Reset between scenarios

A scenario starts with every Worker stopped, its Intake open and no
fixture issue of an earlier scenario left open (a leftover issue would be
claimed in the next scenario). Teardown closes the run's fixtures so far
and reports any Worker that is busy or needs attention; Intake is durable
on the Worker's state volume, so a fresh volume resets it:

```sh
fx teardown --run "$RUN"   # must exit 0 and print no BUSY or NEEDS ATTENTION
dc stop acceptance-a acceptance-b acceptance-s
dc rm -f acceptance-a acceptance-b acceptance-s
docker --context "$CTX" volume rm acceptance_state-a acceptance_state-b acceptance_data-s
dc create acceptance-a acceptance-b acceptance-s
```

Never reset over a `NEEDS ATTENTION` report: stop, investigate, and record
it in the notes. That is a failed run. A `BUSY` Worker is still working:
let it finish, or drain it (`af stop <worker> --expect-repo <repository>`)
and stop it once it is `paused`, then run teardown again.

In the panel, switch RUN to STOPPED before changing the settings of the
next scenario. The recreated containers keep their Selection and Priority
by Worker name.

### 1. Rotation with Probe (`1-rotation-probe`)

Running limit 1. A works on its last task while stopped B has 1 eligible
issue, read through a Probe. RUN drains A, runs `docker stop` A, observes
`exited` and starts B.

Panel: select `acceptance-a` and `acceptance-b`, both Priority 50; Running
limit 1; RUN STOPPED.

1. `fx setup --run "$RUN" --scenario 1-rotation-probe` (one issue for A,
   one for B).
2. `rec start 1-rotation-probe`.
3. `dc start acceptance-a`; wait until `af status acceptance-a` shows
   `active` on its fixture issue.
4. Switch RUN on. Within a Probe cadence (2 minutes) the log shows the
   Probe of B counting 1 and a rotation Drain of A for B.
5. Wait until A finishes its task: RUN runs `docker stop` A, then starts B.
6. Wait until `af status acceptance-b` shows `active`, then
   `rec stop 1-rotation-probe`.

Expected: one Operation with `drain` A (`rotation`, successor B) →
`docker-stop` A → `start` B; A's newest `stop`/`resume` is RUN's `orch-`
`stop`.

### 2a. Orchestrator restart mid-rotation, A still active (`2a-restart-active`)

Reset. Panel as in scenario 1.

1. `fx setup --run "$RUN" --scenario 2a-restart-active`.
2. `rec start 2a-restart-active`.
3. `dc start acceptance-a`; wait until it is `active`.
4. Switch RUN on and wait until the panel shows the Drain of A in progress
   and `af status acceptance-a` shows an `orch-` `pending_stop`.
5. While A is still `active`: `dc restart orchestrator`.
6. After the restart the panel shows the Drain in progress since the
   command's `created_at`. Wait until A finishes, is stopped, and B is
   started and `active`.
7. `rec stop 2a-restart-active`.

Expected: after the restart, one Operation with the recovered `drain` A
(`recovered: true`, successor B) → `docker-stop` A → `start` B.

### 2b. Orchestrator restart mid-rotation, A paused (`2b-restart-paused`)

Reset. Panel as in scenario 1.

1. `fx setup --run "$RUN" --scenario 2b-restart-paused`.
2. `rec start 2b-restart-paused`.
3. `dc start acceptance-a`; wait until it is `active`.
4. Switch RUN on and wait until the Drain of A is in progress.
5. `dc stop orchestrator`, so RUN can't act while A finishes.
6. Wait until `af status acceptance-a` shows `paused` with no current
   Attempt.
7. `dc start orchestrator`. RUN runs `docker stop` A, confirms `exited`
   and starts B. Wait until B is `active`.
8. `rec stop 2b-restart-paused`.

Expected: as in 2a.

### 3. STOP during a Drain (`3-stop-during-drain`)

Reset. Panel as in scenario 1.

1. `fx setup --run "$RUN" --scenario 3-stop-during-drain`.
2. `rec start 3-stop-during-drain`.
3. `dc start acceptance-a`; wait until it is `active`.
4. Switch RUN on and wait until the Drain of A is in progress.
5. Switch RUN to STOPPED.
6. Check `af status acceptance-a`: Intake `open`. Wait one minute.
7. `rec stop 3-stop-during-drain`.

Expected: one Operation with `drain` A → `resume` A (`resumed`) → `drain`
cancelled (`run-stopped`); no container stopped; A's newest
`stop`/`resume` is RUN's `orch-` `resume` and its Intake is open. Let A
finish its task before the next reset.

### 4. Hold from the CLI (`4-cli-hold`)

Reset. Panel: select `acceptance-b` only, Running limit 1, RUN STOPPED.

A contract mutation is never sent to a stopped Worker, so the Hold is set
while B runs, and B is stopped once it is `paused`:

1. `dc start acceptance-b`; wait until it is `idle` (it has no fixture
   issue yet).
2. `af stop acceptance-b --expect-repo lbacik/coding-agent-sandbox-b`;
   wait until `af status acceptance-b` shows `paused`.
3. `dc stop acceptance-b`.
4. `fx setup --run "$RUN" --scenario 4-cli-hold` (one issue for B).
5. `rec start 4-cli-hold`.
6. Switch RUN on. Wait at least 5 minutes: the panel shows B in Hold and
   the log a `hold` skip; B is never started.
7. `rec stop 4-cli-hold`, then switch RUN to STOPPED.

Expected: a `skip` of B with code `hold`; no `start` or `resume` of B in
the log or in Docker; B's newest `stop` is not RUN's.

### 5. Second instance (`5-second-instance`)

The Orchestrator from the setup runs. No reset is needed.

1. `rec start 5-second-instance`.
2. `dc up -d orchestrator-second` (same state volume, port 8001).
3. Open <http://127.0.0.1:8001/>: the read-only banner is shown and every
   control is disabled.
4. `rec stop 5-second-instance` (it saves that page).
5. `dc rm -sf orchestrator-second`.

Expected: the banner and a disabled RUN/STOP switch on the second
instance's page.

### 6. Degraded simple-coding-agent (`6-degraded-simple-coding-agent`)

simple-coding-agent has no `queue` yet, so RUN never starts it; started by
hand it occupies a slot, a lowered limit drains it, and a raised limit
cancels the Drain.

Reset. Panel: select `acceptance-s` (Priority 50), unselect `acceptance-a`
and `acceptance-b`; Running limit 2; RUN STOPPED.

1. `fx setup --run "$RUN" --scenario 6-degraded-simple-coding-agent`.
2. `rec start 6-degraded-simple-coding-agent`.
3. Switch RUN on. The log shows a `skip` of S with `queue-unknown`.
4. `dc start acceptance-a`: unselected and idle, it holds one slot that RUN
   never frees.
5. `dc start acceptance-s`; wait until `af status acceptance-s` shows
   `active` on its fixture issue.
6. Set the Running limit to 1: RUN drains S (a limit Drain), which stays in
   progress while S works.
7. Before S finishes, set the Running limit back to 2: RUN cancels the
   Drain with `resume`.
8. Wait one minute, then `rec stop 6-degraded-simple-coding-agent`.

Expected: `skip` S (`queue-unknown`); the observed `docker_start` of S;
one Operation with `drain` S (`limit`) → `resume` S → `drain` cancelled
(`limit-raised`); no stop of S in Docker; S's newest `stop`/`resume` is
RUN's `orch-` `resume`. A `rejected` answer to `resume` on an already open
Intake counts as success.

## Judging and teardown

When every scenario is recorded, switch RUN to STOPPED, let busy Workers
finish (or drain them), and run the judge:

```sh
ACCEPTANCE_RUN_DIR=acceptance/runs/$RUN uv run pytest -m realhost acceptance -v
```

A missing scenario fails, so a partial run never passes. Then clean up:

```sh
fx teardown --run "$RUN" --dry-run   # shows what it would close and delete
fx teardown --run "$RUN"
```

Teardown closes the run's fixture issues and discards the pull requests
and branches the Workers opened for them. A Worker left `needs attention`
is reported as `NEEDS ATTENTION` (a Worker still working as `BUSY`), its
repository is left untouched, and teardown exits non-zero. It is never cleaned up silently: investigate
it and add it to the notes. A Worker whose container was never started
(Docker state `created`) holds no Attempt and is reported `ok` even when
an Offline Read of its status fails, as simple-coding-agent's does before
its first start.

## Evidence

Attach `acceptance/runs/$RUN/` to the release issue or pull request
(`tar czf acceptance-$RUN.tgz -C acceptance/runs "$RUN"`). It holds, per
scenario, the Operation log export, the `docker events` capture, the
contract reads and the tracker events, plus `fixtures.json`,
`teardown.json` and the operator's `notes.md`.

## Reruns

- Only the invariants and the expected Operation sequence decide a pass;
  whether the Worker did its task well does not.
- A scenario interrupted by an external cause (the model failing the task,
  a GitHub rate limit, an engine error unrelated to RUN) may be rerun once
  under a new run id, with a note in the evidence. Judge both runs
  together, the rerun last:
  `ACCEPTANCE_RUN_DIR=acceptance/runs/$RUN:acceptance/runs/$RERUN`.
- An invariant violation blocks the release with no rerun: a `docker stop`
  without `paused`, an `interrupted` Attempt, or a double Claim.

## Known limits

- The coding-agent ref must answer a Probe of a Worker that never started:
  every reset leaves B never started when RUN probes it. v0.5.8 answers
  `internal` there (lbacik/coding-agent#808), so scenarios 1, 2a, 2b and 3
  fail on it; build from a release with the fix (`CODING_AGENT_REF`).
- acceptance-s starts only in scenario 6, so in the scenarios before it
  `rec stop` warns that its status and attempts list are unreadable. That is
  expected: an Offline Read of a never-started simple-coding-agent fails.

- RUN sends `resume` to a successor only when RUN itself closed its
  Intake, so scenario 1 doesn't require a `resume` of B on fresh volumes.
- The successor-after-`die` check pairs predecessor and successor through
  the Operation log's `drain` and `start` entries of one Operation; the
  order itself comes from Docker. A logged start missing from Docker fails.
- Claims are counted as `assigned` issue events: both engines make a Claim
  visible by assigning the issue to the Worker's GitHub identity.
