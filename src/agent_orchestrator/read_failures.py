"""Failed host reads, made visible in the process log and the Operation log.

A host read that fails leaves the Orchestrator acting on the last known
picture. That keeps RUN safe, but without a trace an operator cannot tell
why a Worker stays unreadable. Every failed status, Offline Read, Probe or
online queue read is therefore logged here as one `WARNING` per change of
cause for a (Worker, read kind), and one `INFO` when that read recovers.
"""

import logging

logger = logging.getLogger(__name__)

# Most characters an Operation log `detail` keeps; longer text is cut.
DETAIL_LIMIT = 300

STATUS_READ = "status read"
OFFLINE_READ = "Offline Read"
PROBE = "Probe"
ONLINE_QUEUE_READ = "online queue read"


def describe_cause(exc: BaseException) -> str:
    """Return a failed read's cause as `"{ExcType}: {message}"`."""
    return f"{type(exc).__name__}: {exc}"


def cap_detail(text: str) -> str:
    """Cut `text` to at most `DETAIL_LIMIT` characters, ending with `…`."""
    if len(text) <= DETAIL_LIMIT:
        return text
    return text[: DETAIL_LIMIT - 1] + "…"


class ReadFailureLog:
    """Process log of failed host reads, deduped per change of cause.

    A Worker whose read of one kind fails the same way every cycle logs
    one `WARNING`; a different cause logs again. The next success of that
    kind logs one `INFO` and forgets the cause, so a later failure logs
    again.
    """

    def __init__(self) -> None:
        self._causes: dict[tuple[str, str], str] = {}

    def failed(self, worker_name: str, kind: str, cause: str) -> None:
        """Record one failed read of `kind` for a Worker."""
        key = (worker_name, kind)
        if self._causes.get(key) == cause:
            return
        self._causes[key] = cause
        logger.warning("Worker %s: %s failed: %s", worker_name, kind, cause)

    def succeeded(self, worker_name: str, kind: str) -> None:
        """Record one successful read of `kind` for a Worker."""
        if self._causes.pop((worker_name, kind), None) is None:
            return
        logger.info("Worker %s: %s recovered", worker_name, kind)
