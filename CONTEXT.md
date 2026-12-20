# Agent Orchestrator

A single-host Orchestrator that discovers the agent containers on one Docker host and, on the operator's command, manages a pool of them within a host-wide limit.

## Language

**Worker**:
One engine container on the host that carries the operator contract's discovery labels with a supported contract major; exactly one Managed Instance in the contract's terms.
_Avoid_: agent, container, Managed Instance (contract term), Instance (an agent-forge deployment of one or more Workers)

**Worker name**:
The value of a Worker's contract `instance` label; the Worker's identity, which survives the container being recreated. A container id is only the Worker's current address.
_Avoid_: worker id (an agent-forge claim-marker term), container name

**Selection**:
The operator's persisted choice of which Workers RUN manages, kept by Worker name. A newly discovered Worker is not selected.
_Avoid_: enabled, active

**Inventory**:
The set of Workers that discovery currently finds on the host, running or stopped. Containers without the contract labels, with an unsupported contract major, or created as one-off Compose runs are not in it.
_Avoid_: fleet, worker list

**Running limit**:
The operator's maximum number of Workers from the Inventory that may run at the same time on the host. A Probe does not count toward it.
_Avoid_: capacity, concurrency, slots (in prose)

**Queue Count**:
The number of tracker items on which a Worker would now open a new Claim under its own eligibility rules, whatever its Intake state. Items held by its active or Retained Attempt are excluded. An unknown Queue Count is never zero.
_Avoid_: backlog, queue length

**Demand**:
The set of distinct tracker items, identified by repository and number, that at least one selected Worker could claim. Workers whose eligible items overlap share Demand, so their Queue Counts are never added together.
_Avoid_: total queue, workload

**Probe**:
A short-lived, read-only container of a stopped Worker's image that reads its Queue Count from the tracker without starting the engine or opening a Claim.
_Avoid_: Offline Read (which is networkless and never reaches the tracker), dry run

**Offline Read**:
A networkless, read-only look at a stopped Worker's volume through its own image, without starting the engine or reaching the tracker.
_Avoid_: Probe (which reaches the tracker), offline status

**Unstarted Worker**:
A stopped Worker whose state volume records no Target Repository (the contract's Unstarted Instance): its Offline Read names no repository, yet its Gate can be clear and it is probed like any stopped Worker. It stops being one once its engine has started and recorded the repository.
_Avoid_: fresh Worker, new Worker, never-started Worker

**Priority**:
The operator's integer rank of a Worker from 0 to 100, kept by Worker name; a higher value wins a slot first. A newly discovered Worker has Priority 50.
_Avoid_: weight, order

**Uncovered Demand**:
The part of a Worker's eligible items that no Worker ranked above it already covers. A Worker with no Uncovered Demand is not started.
_Avoid_: residual queue, own backlog

**Drain**:
Closing a Worker's Intake with the contract `stop` and waiting until it has no active Attempt. The current task always finishes; a Drain is never `docker stop`.
_Avoid_: shutdown, graceful stop

**Preemption**:
Draining a running Worker so that a Worker of strictly higher Priority with Uncovered Demand takes its slot. Equal Priority never preempts.
_Avoid_: eviction, displacement

**Hold**:
A Worker's Intake closed by anyone other than RUN. RUN neither starts nor resumes a held Worker.
_Avoid_: paused (a contract instance state), disabled

**Needs attention**:
A Worker that RUN leaves alone until an operator deals with it: it holds a Retained Attempt, is stopped with an unfinished Attempt, or is recovering.
_Avoid_: broken, failed, unhealthy

**Gate**:
Whether a Worker is a Hold or Needs attention, as last read from its contract status and attempts. A Gate that cannot be read is unknown, and an unknown Gate is never clear: RUN does not start, resume or hand a slot to that Worker.
_Avoid_: health, gate state

**RUN**:
The operator's persisted switch under which the Orchestrator manages the selected Workers within the Running limit. With RUN off (STOP) the Orchestrator only observes and logs.
_Avoid_: autopilot, pause (a contract instance state), stop (a contract command)

**Operation**:
One action RUN takes on one Worker (a start, a Drain followed by `docker stop`, a resume, or a Probe) together with the reason it was chosen and how it ended.
_Avoid_: job, task (tracker work done by a Worker)

**Operation log**:
The persisted record of Operations, of RUN's skip decisions, of the operator's changes, and of changes observed on the host that RUN did not make.
_Avoid_: audit log, event log, history

**Operator session**:
A server-side, in-memory login of the single operator, identified by a random token in an HttpOnly cookie; it ends on sign-out, idle timeout or Orchestrator restart. Exists only when authentication is enabled.
_Avoid_: user session, JWT
