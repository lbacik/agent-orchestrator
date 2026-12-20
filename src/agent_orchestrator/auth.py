"""Operator authentication for the Orchestrator web panel.

Authentication is optional and off by default. When enabled through the
process environment, one operator account (a username and a PBKDF2 password
hash) signs in through ``/login``. Sessions are random tokens held on the
server, so signing out or restarting the Orchestrator revokes them. The
browser only holds an opaque ``HttpOnly``, ``SameSite=Strict`` cookie, marked
``Secure`` when the request reached the Orchestrator over HTTPS (directly or
through a reverse proxy sending ``X-Forwarded-Proto: https``).

Generate a password hash with ``python -m agent_orchestrator.auth``.
"""

import getpass
import hashlib
import hmac
import secrets
import sys
import time
from collections.abc import Mapping
from dataclasses import dataclass

ENABLED_ENV_VAR = "AGENT_ORCHESTRATOR_AUTH_ENABLED"
USERNAME_ENV_VAR = "AGENT_ORCHESTRATOR_AUTH_USERNAME"
PASSWORD_HASH_ENV_VAR = "AGENT_ORCHESTRATOR_AUTH_PASSWORD_HASH"
SESSION_HOURS_ENV_VAR = "AGENT_ORCHESTRATOR_AUTH_SESSION_HOURS"

DEFAULT_SESSION_HOURS = 12.0
DEFAULT_ITERATIONS = 600_000
HASH_SCHEME = "pbkdf2_sha256"
SESSION_COOKIE = "ao_session"

MAX_FAILURES = 5
FAILURE_WINDOW_SECONDS = 60.0

_TRUE = ("1", "true", "yes", "on")
_FALSE = ("", "0", "false", "no", "off")


class InvalidAuthConfigError(ValueError):
    """The authentication settings are invalid."""


def hash_password(
    password: str, *, iterations: int = DEFAULT_ITERATIONS, salt: bytes | None = None
) -> str:
    """Return ``pbkdf2_sha256:<iterations>:<salt hex>:<hash hex>``.

    The separator is ``:`` so the value survives Compose ``.env`` handling,
    where ``$`` is special.
    """
    used_salt = salt if salt is not None else secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac(
        "sha256", password.encode("utf-8"), used_salt, iterations
    )
    return f"{HASH_SCHEME}:{iterations}:{used_salt.hex()}:{digest.hex()}"


def _parse_hash(stored: str) -> tuple[int, bytes, bytes] | None:
    parts = stored.split(":")
    if len(parts) != 4 or parts[0] != HASH_SCHEME:
        return None
    try:
        iterations = int(parts[1])
        salt = bytes.fromhex(parts[2])
        digest = bytes.fromhex(parts[3])
    except ValueError:
        return None
    if iterations <= 0 or not salt or not digest:
        return None
    return iterations, salt, digest


def verify_password(password: str, stored: str) -> bool:
    """Check a password against a stored hash in constant time."""
    parsed = _parse_hash(stored)
    if parsed is None:
        return False
    iterations, salt, digest = parsed
    candidate = hashlib.pbkdf2_hmac(
        "sha256", password.encode("utf-8"), salt, iterations
    )
    return hmac.compare_digest(candidate, digest)


@dataclass(frozen=True)
class AuthConfig:
    """Operator credentials and session lifetime."""

    username: str
    password_hash: str
    session_seconds: float = DEFAULT_SESSION_HOURS * 3600


def load_auth_config(environ: Mapping[str, str]) -> AuthConfig | None:
    """Read the auth settings; ``None`` when authentication is disabled."""
    flag = environ.get(ENABLED_ENV_VAR, "").strip().lower()
    if flag in _FALSE:
        return None
    if flag not in _TRUE:
        raise InvalidAuthConfigError(
            f"{ENABLED_ENV_VAR} must be true or false (got {flag!r})."
        )
    username = environ.get(USERNAME_ENV_VAR, "").strip()
    if not username:
        raise InvalidAuthConfigError(
            f"{USERNAME_ENV_VAR} is required when {ENABLED_ENV_VAR} is true."
        )
    stored = environ.get(PASSWORD_HASH_ENV_VAR, "").strip()
    if _parse_hash(stored) is None:
        raise InvalidAuthConfigError(
            f"{PASSWORD_HASH_ENV_VAR} must be a hash made by "
            "`python -m agent_orchestrator.auth`."
        )
    hours = DEFAULT_SESSION_HOURS
    raw_hours = environ.get(SESSION_HOURS_ENV_VAR)
    if raw_hours is not None and raw_hours.strip():
        try:
            hours = float(raw_hours)
        except ValueError:
            hours = -1.0
        if not hours > 0 or hours == float("inf"):
            raise InvalidAuthConfigError(
                f"{SESSION_HOURS_ENV_VAR} must be a finite positive number "
                f"of hours (got {raw_hours!r})."
            )
    return AuthConfig(username, stored, hours * 3600)


class SessionStore:
    """Server-side operator sessions and a failed-sign-in throttle."""

    def __init__(self, config: AuthConfig) -> None:
        self._config = config
        self._sessions: dict[str, float] = {}
        self._failures: dict[str, list[float]] = {}

    def check_credentials(self, username: str, password: str) -> bool:
        """Verify both fields without leaking which one was wrong."""
        user_ok = hmac.compare_digest(
            username.encode("utf-8"), self._config.username.encode("utf-8")
        )
        pass_ok = verify_password(password, self._config.password_hash)
        return user_ok and pass_ok

    def create(self) -> str:
        token = secrets.token_urlsafe(32)
        self._sessions[token] = time.monotonic() + self._config.session_seconds
        return token

    def valid(self, token: str | None) -> bool:
        if not token:
            return False
        expires = self._sessions.get(token)
        if expires is None:
            return False
        if expires <= time.monotonic():
            del self._sessions[token]
            return False
        return True

    def revoke(self, token: str | None) -> None:
        if token:
            self._sessions.pop(token, None)

    @property
    def session_seconds(self) -> float:
        return self._config.session_seconds

    def throttled(self, client: str) -> bool:
        now = time.monotonic()
        recent = [t for t in self._failures.get(client, []) if now - t < FAILURE_WINDOW_SECONDS]
        if recent:
            self._failures[client] = recent
        else:
            self._failures.pop(client, None)
        return len(recent) >= MAX_FAILURES

    def record_failure(self, client: str) -> None:
        self._failures.setdefault(client, []).append(time.monotonic())

    def clear_failures(self, client: str) -> None:
        self._failures.pop(client, None)


def main() -> None:
    """Print a password hash for ``AGENT_ORCHESTRATOR_AUTH_PASSWORD_HASH``."""
    password = getpass.getpass("Operator password: ")
    if not password:
        sys.exit("Password must not be empty.")
    if getpass.getpass("Repeat password: ") != password:
        sys.exit("Passwords do not match.")
    print(f"{PASSWORD_HASH_ENV_VAR}={hash_password(password)}")


if __name__ == "__main__":
    main()
