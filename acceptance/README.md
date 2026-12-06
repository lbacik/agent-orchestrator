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
| `coding-agent/Dockerfile` | Builds the acceptance coding-agent image from coding-agent's reference deployment image, retargeted at one sandbox repository. |
| `coding-agent/workflow.yml`, `coding-agent/project-profile.yml` | The acceptance Workflow Configuration and Project Profile of `acceptance-a` and `acceptance-b`. |
| `simple-coding-agent/profile.yml` | The acceptance repository profile of `acceptance-s`. |
| `park/park.sh` | Parks each claimed task; both acceptance profiles run it before setup. |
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

### Parked tasks

How long a model works on a task can't be controlled, and a Drain
scenario needs an Attempt in progress. So every acceptance Worker parks
each claimed task, before any model call, until the operator releases it.
A parked task is not a Hold: the Worker's Intake stays open. The Workers
run acceptance profiles instead of their sandboxes' own: coding-agent's
Workflow Configuration supplies its Project Profile (`target.profile`),
and simple-coding-agent reads its profile from `PROFILE_PATH`. Both
profiles run `park/park.sh` before the real setup command:

- coding-agent: in `bootstrap`, which the `preflight` (`check-readiness`)
  step runs right after the Claim;
- simple-coding-agent: in `setup`, before the baseline check.

While its task is parked, the Worker is `active` with a
`current_attempt`, so `stop` closes its Intake and leaves it
`pending_stop`, as on any Attempt in progress. `release <worker>`
(below) writes `/tmp/acceptance-release` in the container. The task then
goes on, and every later task of that container runs at once. A reset creates fresh containers, so every
scenario starts parked again.

With no release, the park fails after 20 minutes: coding-agent ends the
Attempt `unfinished` (with `ready-for-human`), and simple-coding-agent
reports a failed setup. Release every parked task before a reset.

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
- An Orchestrator build with `queue list`, the Probe and the Unstarted
  Worker (contract 1.4).
- The sandbox repositories' own profiles are not read: the acceptance
  profiles copy their commands, so keep them in step when a sandbox's
  profile changes. Likewise `coding-agent/workflow.yml` copies the
  reference Workflow Configuration at `CODING_AGENT_REF`: compare it with
  the new reference file when the ref changes.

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
release() { dc exec "$1" touch /tmp/acceptance-release; }
```

`release <worker>` lets a parked task go on (see "Parked tasks").

Keep notes of anything unusual in `acceptance/runs/$RUN/notes.md`.

Don't run this repository's test suite on the acceptance context during a
run: where Docker is reachable, its docker-marked tests start
contract-labelled stub Workers there, which the Orchestrator under test
discovers and counts against the Running limit.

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
on the Worker's state volume, so a fresh volume resets it. A Worker with
a parked task is `BUSY`: `release` it and let it finish first.

```sh
fx teardown --run "$RUN"   # must exit 0 and print no BUSY or NEEDS ATTENTION
dc stop orchestrator       # its reads and Probes mount the Workers' volumes
dc stop acceptance-a acceptance-b acceptance-s
dc rm -f acceptance-a acceptance-b acceptance-s
docker --context "$CTX" volume rm acceptance_state-a acceptance_state-b acceptance_data-s
dc create acceptance-a acceptance-b acceptance-s
dc start orchestrator
```

`volume rm` must remove all three volumes. The Orchestrator reads stopped
Workers and probes them through short-lived containers that mount their
volumes, even while RUN is STOPPED, so it is stopped for the reset: a
volume still in use is not removed, and the next scenario would start on
the old Intake.

Never reset over a `NEEDS ATTENTION` report: stop, investigate, and record
it in the notes. That is a failed run. A `BUSY` Worker is still working:
let it finish, or drain it (`af stop <worker> --expect-repo <repository>`)
and stop it once it is `paused`, then run teardown again.

In the panel, switch RUN to STOPPED before changing the settings of the
next scenario. The recreated containers keep their Selection and Priority
by Worker name.

### 1. Rotation with Probe (`1-rotation-probe`)

Running limit 1. A runs idle, with no task of its own, while stopped B
has 1 eligible issue, read through a Probe. RUN drains A, runs `docker
stop` A once it is `paused`, observes `exited` and starts B. Nothing is
parked on A: an idle A pauses as soon as its Intake closes.

Panel: select `acceptance-a` and `acceptance-b`, both Priority 50; Running
limit 1; RUN STOPPED.

1. `dc start acceptance-a`; wait until `af status acceptance-a` shows
   `idle`.
2. `fx setup --run "$RUN" --scenario 1-rotation-probe` (one issue, for B).
3. `rec start 1-rotation-probe`.
4. Switch RUN on. Within a Probe cadence (2 minutes) the log shows the
   Probe of B counting 1 and a rotation Drain of A for B; RUN runs `docker
   stop` A, then starts B.
5. Wait until `af status acceptance-b` shows `active` (its fixture issue
   parked), then `rec stop 1-rotation-probe`.
6. `release acceptance-b` and let B finish before the next reset.

Expected: one Operation with `drain` A (`rotation`, successor B) →
`docker-stop` A → `start` B; A's newest `stop`/`resume` is RUN's `orch-`
`stop`.

### 2a. Orchestrator restart mid-rotation, A still active (`2a-restart-active`)

Reset. Panel as in scenario 1.

1. `fx setup --run "$RUN" --scenario 2a-restart-active`.
2. `rec start 2a-restart-active`.
3. `dc start acceptance-a`; wait until it is `active` (its fixture issue
   parked).
4. Switch RUN on and wait until the panel shows the Drain of A in progress
   and `af status acceptance-a` shows an `orch-` `pending_stop`.
5. While A's task is still parked: `dc restart orchestrator`.
6. After the restart the panel shows the Drain in progress since the
   command's `created_at`. `release acceptance-a`, then wait until A
   finishes, is stopped, and B is started and `active` (parked).
7. `rec stop 2a-restart-active`, then `release acceptance-b`.

Expected: after the restart, one Operation with the recovered `drain` A
(`recovered: true`, successor B) → `docker-stop` A → `start` B.

### 2b. Orchestrator restart mid-rotation, A paused (`2b-restart-paused`)

Reset. Panel as in scenario 1.

1. `fx setup --run "$RUN" --scenario 2b-restart-paused`.
2. `rec start 2b-restart-paused`.
3. `dc start acceptance-a`; wait until it is `active` (parked).
4. Switch RUN on and wait until the Drain of A is in progress.
5. `dc stop orchestrator`, so RUN can't act while A finishes.
6. `release acceptance-a`; wait until `af status acceptance-a` shows
   `paused` with no current Attempt.
7. `dc start orchestrator`. RUN runs `docker stop` A, confirms `exited`
   and starts B. Wait until B is `active` (parked).
8. `rec stop 2b-restart-paused`, then `release acceptance-b`.

Expected: as in 2a.

### 3. STOP during a Drain (`3-stop-during-drain`)

Reset. Panel as in scenario 1.

1. `fx setup --run "$RUN" --scenario 3-stop-during-drain`.
2. `rec start 3-stop-during-drain`.
3. `dc start acceptance-a`; wait until it is `active` (parked).
4. Switch RUN on and wait until the Drain of A is in progress.
5. Switch RUN to STOPPED.
6. Check `af status acceptance-a`: Intake `open`. Wait one minute.
7. `rec stop 3-stop-during-drain`.
8. `release acceptance-a` and let it finish its task before the next
   reset.

Expected: one Operation with `drain` A → `resume` A (`resumed`) → `drain`
cancelled (`run-stopped`); no container stopped; A's newest
`stop`/`resume` is RUN's `orch-` `resume` and its Intake is open.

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
hand it counts against the Running limit, a lowered limit drains it, and
a raised limit cancels the Drain.

Reset. Panel: select `acceptance-s` (Priority 50), unselect `acceptance-a`
and `acceptance-b`; Running limit 2; RUN STOPPED.

On fresh volumes S is an Unstarted Worker, but simple-coding-agent (v0.9.5)
answers no Offline Read before its first start, so S's Gate would be
unknown and RUN would skip it as `gate-unknown` before it reads the
queue. Start S once with no task first. Keep it running for 2 minutes:
RUN puts a Worker that stopped within 2 minutes of its start in backoff.

1. `dc start acceptance-s`; wait until `af status acceptance-s` shows
   `idle` and 2 minutes have passed, then `dc stop acceptance-s`.
2. `fx setup --run "$RUN" --scenario 6-degraded-simple-coding-agent`.
3. `rec start 6-degraded-simple-coding-agent`.
4. Switch RUN on. The log shows a `skip` of S with `queue-unknown`.
5. `dc start acceptance-a`: unselected and idle, it counts against the
   Running limit, and RUN never stops it.
6. `dc start acceptance-s`; wait until `af status acceptance-s` shows
   `active` on its fixture issue (parked).
7. Set the Running limit to 1: RUN drains S (a limit Drain), which stays in
   progress while S's task is parked.
8. Set the Running limit back to 2: RUN cancels the Drain with `resume`.
9. Wait one minute, then `rec stop 6-degraded-simple-coding-agent`.
10. `release acceptance-s` and let it finish before the teardown.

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

- The coding-agent ref must read and probe a Worker that never started:
  every reset leaves B never started when RUN reads it. Before v0.5.9 its
  Probe answers `internal` there (lbacik/coding-agent#808), and before
  v0.5.10 its Offline Read names the repository `""`
  (lbacik/coding-agent#810), so RUN never probes B. Scenarios 1, 2a, 2b
  and 3 fail on an older `CODING_AGENT_REF`.
- acceptance-s starts only in scenario 6, so in the scenarios before it
  `rec stop` warns that its status and attempts list are unreadable. That is
  expected: an Offline Read of a never-started simple-coding-agent fails.
- simple-coding-agent's production image (v0.9.5) has no `uv`, and its
  profile commands see only `PATH=/bin:/usr/bin`, so after `release`
  acceptance-s fails the sandbox's `uv sync` and ends its Attempt
  `infrastructure_error` (no `attention_required`, and the issue loses
  `ready-for-agent`, so it isn't claimed again). The verdict doesn't
  depend on how the task ends (lbacik/simple-coding-agent#459).

- RUN sends `resume` to a successor only when RUN itself closed its
  Intake, so scenario 1 doesn't require a `resume` of B on fresh volumes.
- The successor-after-`die` check pairs predecessor and successor through
  the Operation log's `drain` and `start` entries of one Operation; the
  order itself comes from Docker. A logged start missing from Docker fails.
- Claims are counted as `assigned` issue events: both engines make a Claim
  visible by assigning the issue to the Worker's GitHub identity.
