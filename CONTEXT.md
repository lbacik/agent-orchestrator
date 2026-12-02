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
