"""Example InstaBox adapter for the keeper's ``PlatformClient`` interface.

⚠️  EXAMPLE, NOT TURNKEY.  This shows how to wire the generic keeper in
``src/keeper.py`` to an InstaBox-shaped REST API.  Endpoint paths and
response field names below are a *generalised shape* -- verify every
path, header and field against the provider's current API documentation
before pointing this at real machines, and run the keeper in shadow
mode (``plan()`` only, log what it would do) for 1-2 weeks first.

Configuration is environment-only.  Nothing real belongs in code:

    INSTABOX_API_BASE     e.g. https://api.example.com   (no default:
                          you must set it, so a forgotten config fails
                          closed instead of calling the wrong host)
    INSTABOX_API_KEY      your API key (secret store / env only)
    INSTABOX_MACHINE_IDS  comma-separated machine ids, e.g.
                          "machine-a,machine-b,machine-c" as placeholders
                          for your real ids
    INSTABOX_TIMEOUT_SECONDS   optional, default 10, capped at 30
    INSTABOX_MAX_ATTEMPTS      optional, default 3, capped at 3

Fail-Closed contract (the whole point of this kit):

* Any transport error, timeout, non-2xx status, malformed JSON, or a
  state value we do not recognise raises :class:`PlatformUnknownError`.
  It NEVER guesses "probably suspended" / "probably running".
* The keeper treats that exception as ``api_ok=False`` and touches
  nothing.  A guessed state is how resting machines get woken and run
  clocks align into a simultaneous cooldown.
* Retries are bounded (max 3 attempts, exponential backoff) and only
  for transient failures (network error, 429, 5xx).  4xx other than
  429 -- including 409 conflict, which means the state changed under
  us -- is raised immediately, never retried blind.
* Mutating calls carry one Idempotency-Key per logical action, reused
  across its retries, so a retried resume/suspend cannot double-apply
  on providers that honour the header.  If your provider does not,
  verify state via ``get_state`` before any manual retry.
* Redirects are refused: a redirect to an unexpected host must not
  silently carry the API key with it.
"""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from typing import Any, Callable, Optional

# States the keeper understands (see PlatformClient in src/keeper.py).
KNOWN_STATES = ("running", "suspended", "cooldown", "down")

# Provider status strings -> keeper states.  Extend only with values
# you have verified in the provider's docs / real responses; anything
# unmapped raises instead of guessing.
_STATE_ALIASES = {
    "running": "running",
    "active": "running",
    "suspended": "suspended",
    "paused": "suspended",
    "idle": "suspended",
    "idle_paused": "suspended",
    "cooldown": "cooldown",
    "cooling_down": "cooldown",
    "down": "down",
    "stopped": "down",
    "offline": "down",
}

_PLACEHOLDER_MARKERS = ("example.com", "replace", "your-", "changeme", "xxx")


class PlatformUnknownError(RuntimeError):
    """Platform state is unknown; the keeper must touch nothing."""


def _require_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise PlatformUnknownError(
            f"{name} is not set; refusing to guess (fail-closed)"
        )
    lowered = value.lower()
    if any(marker in lowered for marker in _PLACEHOLDER_MARKERS):
        raise PlatformUnknownError(
            f"{name} still contains a placeholder value; refusing to run"
        )
    return value


def machine_ids_from_env() -> list[str]:
    """Machine ids from INSTABOX_MACHINE_IDS (comma-separated)."""
    raw = _require_env("INSTABOX_MACHINE_IDS")
    ids = [part.strip() for part in raw.split(",") if part.strip()]
    if len(ids) < 2:
        raise PlatformUnknownError(
            "INSTABOX_MACHINE_IDS must list at least 2 machines"
        )
    if len(set(ids)) != len(ids):
        raise PlatformUnknownError("INSTABOX_MACHINE_IDS contains duplicates")
    return ids


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        raise PlatformUnknownError("redirect refused (fail-closed)")


class InstaBoxAdapter:
    """Implements the ``PlatformClient`` protocol for an InstaBox-shaped API.

    Generalised endpoint shape (verify against current provider docs):

        GET  {base}/v1/machines/{id}            -> {"status": "...", ...}
        POST {base}/v1/machines/{id}/resume
        POST {base}/v1/machines/{id}/suspend
        POST {base}/v1/machines/{id}/start

    Auth header: ``X-API-Key: <key>`` (verify; some providers use
    ``Authorization: Bearer <key>`` instead).
    """

    def __init__(
        self,
        *,
        api_base: Optional[str] = None,
        api_key: Optional[str] = None,
        timeout_seconds: Optional[float] = None,
        max_attempts: Optional[int] = None,
        opener: Optional[Callable[..., Any]] = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        # Explicit arguments win (tests); otherwise environment only.
        self._base = (api_base or _require_env("INSTABOX_API_BASE")).rstrip("/")
        if not self._base.startswith("https://"):
            raise PlatformUnknownError("INSTABOX_API_BASE must be https://")
        self._api_key = api_key or _require_env("INSTABOX_API_KEY")
        timeout = timeout_seconds
        if timeout is None:
            timeout = float(os.environ.get("INSTABOX_TIMEOUT_SECONDS", "10"))
        self._timeout = min(max(timeout, 1.0), 30.0)
        attempts = max_attempts
        if attempts is None:
            attempts = int(os.environ.get("INSTABOX_MAX_ATTEMPTS", "3"))
        # Hard cap: a keeper tick must never spin retrying while the
        # duty machine burns its run cap.
        self._max_attempts = min(max(attempts, 1), 3)
        self._opener = opener or urllib.request.build_opener(_NoRedirect()).open
        self._sleep = sleep

    # -- transport -----------------------------------------------------

    def _call(
        self,
        method: str,
        path: str,
        *,
        idempotency_key: Optional[str] = None,
    ) -> Any:
        """One logical API call with bounded retries; raises on unknown."""
        url = self._base + path
        last_error: Optional[Exception] = None
        for attempt in range(self._max_attempts):
            if attempt:
                self._sleep(min(2.0 ** (attempt - 1), 4.0))
            request = urllib.request.Request(
                url,
                data=b"{}" if method == "POST" else None,
                method=method,
            )
            request.add_header("X-API-Key", self._api_key)
            request.add_header("Accept", "application/json")
            if method == "POST":
                request.add_header("Content-Type", "application/json")
                if idempotency_key:
                    request.add_header("Idempotency-Key", idempotency_key)
            try:
                with self._opener(request, timeout=self._timeout) as response:
                    status = response.status
                    body = response.read().decode("utf-8", "replace")
            except urllib.error.HTTPError as exc:
                status = exc.code
                body = exc.read().decode("utf-8", "replace") if exc.fp else ""
                if status == 429 or status >= 500:
                    last_error = PlatformUnknownError(
                        f"{method} {path} -> HTTP {status} (transient)"
                    )
                    continue
                # 4xx (incl. 409 conflict): state is not what we assumed.
                # Raise immediately; never retry blind, never guess.
                raise PlatformUnknownError(
                    f"{method} {path} -> HTTP {status}; treating state as unknown"
                ) from exc
            except (urllib.error.URLError, TimeoutError, OSError) as exc:
                last_error = PlatformUnknownError(
                    f"{method} {path} transport error: {exc.__class__.__name__}"
                )
                continue
            if status == 429 or status >= 500:
                last_error = PlatformUnknownError(
                    f"{method} {path} -> HTTP {status} (transient)"
                )
                continue
            if not 200 <= status < 300:
                raise PlatformUnknownError(
                    f"{method} {path} -> HTTP {status}; treating state as unknown"
                )
            if not body.strip():
                return None
            try:
                return json.loads(body)
            except json.JSONDecodeError as exc:
                raise PlatformUnknownError(
                    f"{method} {path} returned malformed JSON; state unknown"
                ) from exc
        raise PlatformUnknownError(
            f"{method} {path} failed after {self._max_attempts} attempts; "
            "state unknown, touching nothing"
        ) from last_error

    # -- PlatformClient interface --------------------------------------

    def get_state(self, machine_id: str) -> str:
        """Return running / suspended / cooldown / down, or raise."""
        quoted = urllib.parse.quote(machine_id, safe="")
        payload = self._call("GET", f"/v1/machines/{quoted}")
        return self._extract_state(payload, machine_id)

    @staticmethod
    def _extract_state(payload: Any, machine_id: str) -> str:
        # Accept a bare object, or a {"machine": {...}} / {"data": {...}}
        # wrapper.  Anything else is unknown -- raise, do not guess.
        node = payload
        if isinstance(node, dict):
            for wrapper in ("machine", "data", "result"):
                if isinstance(node.get(wrapper), dict):
                    node = node[wrapper]
                    break
        if not isinstance(node, dict):
            raise PlatformUnknownError(
                f"unexpected payload shape for {machine_id}; state unknown"
            )
        # A future cooldown-until timestamp outranks a stale status word.
        for field in ("cooldown_until", "cooldownUntil"):
            value = node.get(field)
            if isinstance(value, (int, float)) and value > time.time():
                return "cooldown"
        raw = None
        for field in ("status", "state", "phase"):
            if isinstance(node.get(field), str) and node[field].strip():
                raw = node[field].strip().lower()
                break
        if raw is None or raw not in _STATE_ALIASES:
            raise PlatformUnknownError(
                f"unrecognised status {raw!r} for {machine_id}; state unknown"
            )
        return _STATE_ALIASES[raw]

    def _action(self, machine_id: str, action: str) -> None:
        quoted = urllib.parse.quote(machine_id, safe="")
        # One key per logical action, reused across bounded retries.
        self._call(
            "POST",
            f"/v1/machines/{quoted}/{action}",
            idempotency_key=uuid.uuid4().hex,
        )

    def resume(self, machine_id: str) -> None:
        self._action(machine_id, "resume")

    def suspend(self, machine_id: str) -> None:
        self._action(machine_id, "suspend")

    def start(self, machine_id: str) -> None:
        self._action(machine_id, "start")


if __name__ == "__main__":  # pragma: no cover - manual smoke check
    # Read-only smoke check: prints each configured machine's state.
    # It never resumes/suspends anything.
    adapter = InstaBoxAdapter()
    for mid in machine_ids_from_env():
        try:
            print(mid, adapter.get_state(mid))
        except PlatformUnknownError as exc:
            print(mid, "UNKNOWN:", exc)
