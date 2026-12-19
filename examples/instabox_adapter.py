"""Example InstaBox adapter for the keeper's ``PlatformClient`` interface.

⚠️  EXAMPLE, NOT TURNKEY.  This shows how to wire the generic keeper in
``src/keeper.py`` to an InstaBox-shaped REST API.  Endpoint paths and
response field names below are a *generalised shape* -- verify every
path, header and field against the provider's current API documentation
before pointing this at real machines, and run the keeper in shadow
mode (``plan()`` only, log what it would do) for 1-2 weeks first.

Configuration is environment-only.  Nothing real belongs in code.

Multi-account (the usual case: one machine per provider account, so a
single API key cannot see -- let alone control -- the other machines):

    ACCOUNT_A_API_KEY     account A's key (secret store / env only)
    ACCOUNT_A_MACHINE_ID  the machine that belongs to account A
    ACCOUNT_A_API_BASE    optional per-account API base; falls back to
                          the shared INSTABOX_API_BASE below
    ACCOUNT_B_API_KEY / ACCOUNT_B_MACHINE_ID [/ ACCOUNT_B_API_BASE]
    ACCOUNT_C_API_KEY / ACCOUNT_C_MACHINE_ID [/ ACCOUNT_C_API_BASE]
    ... any ACCOUNT_<LABEL>_... labels work; <LABEL> is [A-Z0-9]+.
    ACCOUNT_A_MACHINE_IDS (plural, comma-separated) is also accepted
    for an account that owns several machines.

:class:`MultiAccountAdapter` routes every call by an explicit
machine -> account mapping built from that config.  A machine id that
is not in the mapping, or that is presented to the wrong account, is
rejected *before* any network call -- it never tries the other
accounts' keys "to see which one works".  One account's outage, wrong
key or rate limit marks only that account's machines ``unknown`` in
:meth:`MultiAccountAdapter.get_all_states`; the other accounts keep
reporting normally.

Legacy single-account config (all machines under one key) still works
via :class:`InstaBoxAdapter` directly:

    INSTABOX_API_BASE     e.g. https://api.example.com   (no default:
                          you must set it, so a forgotten config fails
                          closed instead of calling the wrong host)
    INSTABOX_API_KEY      your API key (secret store / env only)
    INSTABOX_MACHINE_IDS  comma-separated machine ids, e.g.
                          "machine-a,machine-b,machine-c" as placeholders
                          for your real ids
    INSTABOX_TIMEOUT_SECONDS   optional, default 10, capped at 30
    INSTABOX_MAX_ATTEMPTS      optional, default 3, capped at 3

Use :func:`adapter_from_env` to get whichever shape is configured
(multi-account wins if any ``ACCOUNT_*`` variable is present).
Migration: split the old single key into per-account keys and move
each machine id under its owning account; nothing else changes,
because ``MultiAccountAdapter`` exposes the same
get_state/resume/suspend/start interface as the single adapter.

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

import concurrent.futures
import http.client
import json
import os
import re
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
# WARNING -- verify every alias against YOUR provider's real
# responses before use.  Ambiguous words are deliberately NOT
# mapped: "idle" can mean running-but-quiet on one platform and
# idle-paused on another; "stopped"/"offline" can mean suspended
# (resumable, clock preserved) or down (gone).  Guessing wrong
# here wakes resting machines or strands duty ones, so unmapped
# values raise (unknown) instead.  (Reference deployment this kit
# was extracted from: the platform reports state "running" vs
# not-running, a separate desiredState "suspended" for manual
# suspend, and a cooldown-until timestamp -- there is no "idle"
# state word at all.)
_STATE_ALIASES = {
    "running": "running",
    "active": "running",
    "suspended": "suspended",
    "paused": "suspended",
    "idle_paused": "suspended",
    "cooldown": "cooldown",
    "cooling_down": "cooldown",
    "down": "down",
}

# Exact placeholder values only.  Substring matching false-kills
# real keys/ids that merely contain e.g. "xxx" or "replace".
_PLACEHOLDER_VALUES = frozenset({
    "example.com", "https://api.example.com", "replace-me",
    "your-api-key", "your-machine-id", "changeme", "xxx",
    "placeholder", "todo",
})


def _is_placeholder(value: str) -> bool:
    v = value.strip().lower()
    if v in _PLACEHOLDER_VALUES:
        return True
    # Placeholder hosts incl. subdomains: api.example.com,
    # machine-a.example.com, example.org/.net -- but a real key/id
    # merely containing "example" is NOT a placeholder.
    host = urllib.parse.urlsplit(v).hostname if "://" in v else v
    host = (host or "").rstrip(".")
    return bool(host) and (host in ("example.com", "example.org", "example.net")
                           or host.endswith((".example.com", ".example.org",
                                             ".example.net")))


def _valid_machine_id(machine_id: Any) -> str:
    if (not isinstance(machine_id, str) or not machine_id.strip()
            or machine_id != machine_id.strip() or len(machine_id) > 128
            or any(ord(c) < 33 or ord(c) == 127 for c in machine_id)
            or _is_placeholder(machine_id)):
        raise PlatformUnknownError(f"invalid machine id {machine_id!r} (fail-closed)")
    return machine_id


def _retry_after_seconds(headers: Any) -> float:
    try:
        value = None
        if headers:
            value = headers.get("Retry-After")
            if value is None and hasattr(headers, "items"):
                for k2, v2 in headers.items():  # plain dicts may be lowercase
                    if str(k2).lower() == "retry-after":
                        value = v2; break
        if not value:
            return 0.0
        import math
        try:
            secs = float(value)
            if not math.isfinite(secs):  # "nan"/"inf" must not slip through
                return 0.0
            return min(max(secs, 0.0), 30.0)
        except (TypeError, ValueError):
            pass
        # HTTP-date form: "Wed, 21 Oct 2015 07:28:00 GMT"
        import datetime
        import email.utils
        when = email.utils.parsedate_to_datetime(str(value))
        if when is None:
            return 0.0
        if when.tzinfo is None:  # HTTP dates are GMT; never local time
            when = when.replace(tzinfo=datetime.timezone.utc)
        delta = when.timestamp() - time.time()
        if not math.isfinite(delta):
            return 0.0
        return min(max(delta, 0.0), 30.0)
    except Exception:
        return 0.0


class PlatformUnknownError(RuntimeError):
    """Platform state is unknown; the keeper must touch nothing."""


def _require_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise PlatformUnknownError(
            f"{name} is not set; refusing to guess (fail-closed)"
        )
    if _is_placeholder(value):
        raise PlatformUnknownError(
            f"{name} still contains a placeholder value; refusing to run"
        )
    return value


def machine_ids_from_env() -> list[str]:
    """Machine ids from INSTABOX_MACHINE_IDS (comma-separated)."""
    raw = _require_env("INSTABOX_MACHINE_IDS")
    ids = [_valid_machine_id(part.strip()) for part in raw.split(",") if part.strip()]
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
        allowed_machine_ids: Optional[Any] = None,
    ) -> None:
        # Explicit arguments win (tests); otherwise environment only.
        # Explicit "" is a config error, not "use the env instead".
        self._base = (api_base if api_base is not None
                      else _require_env("INSTABOX_API_BASE")).strip().rstrip("/")
        _parts = urllib.parse.urlsplit(self._base)
        if (_parts.scheme != "https" or not _parts.hostname
                or _parts.username or _parts.password
                or "@" in _parts.netloc or "?" in self._base or "#" in self._base
                or _parts.query or _parts.fragment):
            raise PlatformUnknownError(
                "INSTABOX_API_BASE must be https://host[/path] with no "
                "userinfo/query/fragment (fail-closed)")
        if _is_placeholder(self._base):
            raise PlatformUnknownError("api_base still contains a placeholder")
        self._api_key = (api_key if api_key is not None
                         else _require_env("INSTABOX_API_KEY")).strip()
        if not self._api_key:
            raise PlatformUnknownError("api_key is blank (fail-closed)")
        if _is_placeholder(self._api_key):
            raise PlatformUnknownError("api_key still contains a placeholder")
        timeout = timeout_seconds
        if timeout is None:
            try:
                timeout = float(os.environ.get("INSTABOX_TIMEOUT_SECONDS", "10"))
            except ValueError as exc:
                raise PlatformUnknownError("INSTABOX_TIMEOUT_SECONDS is not a number") from exc
        import math
        if not math.isfinite(timeout):
            raise PlatformUnknownError("timeout must be finite (fail-closed)")
        self._timeout = min(max(timeout, 1.0), 30.0)
        attempts = max_attempts
        if attempts is None:
            try:
                attempts = int(os.environ.get("INSTABOX_MAX_ATTEMPTS", "3"))
            except ValueError as exc:
                raise PlatformUnknownError("INSTABOX_MAX_ATTEMPTS is not an integer") from exc
        # Hard cap: a keeper tick must never spin retrying while the
        # duty machine burns its run cap.
        self._max_attempts = min(max(attempts, 1), 3)
        self._opener = opener or urllib.request.build_opener(_NoRedirect()).open
        self._sleep = sleep
        # Optional allowlist binding this client to its own account's
        # machines.  MultiAccountAdapter always sets it, so even a
        # direct call on the wrong account's client is rejected before
        # any network traffic -- a machine id is never presented to a
        # key that does not own it.
        if allowed_machine_ids is None:
            self._allowed: Optional[frozenset] = None
        else:
            allowed = frozenset(_valid_machine_id(str(mid).strip())
                                for mid in allowed_machine_ids if str(mid).strip())
            if not allowed:
                raise PlatformUnknownError(
                    "allowed_machine_ids is empty; refusing to run (fail-closed)"
                )
            self._allowed = allowed

    def _check_allowed(self, machine_id: str) -> None:
        _valid_machine_id(machine_id)
        if self._allowed is not None and machine_id not in self._allowed:
            raise PlatformUnknownError(
                f"machine {machine_id!r} does not belong to this account; "
                "refusing cross-account call (fail-closed)"
            )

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
        retry_after = 0.0
        # One logical call gets ONE deadline budget: worst case
        # (3 attempts x 30s timeout + backoffs) must not blow
        # through a handover window while the keeper waits.
        deadline = time.monotonic() + min(self._timeout * 2 + 10.0, 45.0)
        for attempt in range(self._max_attempts):
            if attempt:
                wait = min(max(2.0 ** (attempt - 1), retry_after), 30.0)
                if time.monotonic() + wait >= deadline:
                    break
                self._sleep(wait)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            retry_after = 0.0  # never carry a stale Retry-After across attempts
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
                with self._opener(request, timeout=min(self._timeout, remaining)) as response:
                    status = getattr(response, "status", None)
                    if not isinstance(status, int):
                        raise PlatformUnknownError(
                            "response has no integer status; state unknown")
                    retry_after = _retry_after_seconds(getattr(response, 'headers', None))
                    raw = response.read(1_000_001)
                    if isinstance(raw, bytes) and len(raw) > 1_000_000:
                        raise PlatformUnknownError("response too large; state unknown")
                    body = raw.decode("utf-8", "replace") if isinstance(raw, bytes) else str(raw)
                    if len(body.encode("utf-8", "replace")) > 1_000_000:
                        raise PlatformUnknownError("response too large; state unknown")
            except urllib.error.HTTPError as exc:
                status = exc.code
                retry_after = _retry_after_seconds(getattr(exc, 'headers', None))
                # Drain bounded + close; never log/echo the body
                # (it may contain account details) -- status only.
                try:
                    if exc.fp:
                        exc.read(65_536)
                except Exception:
                    pass
                finally:
                    try:
                        exc.close()
                    except Exception:
                        pass
                body = ""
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
            except PlatformUnknownError:
                raise  # e.g. redirect refused: fail closed, no retry
            except (urllib.error.URLError, TimeoutError, OSError,
                    http.client.HTTPException, ConnectionError) as exc:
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
            def _reject_constant(token: str) -> Any:
                raise PlatformUnknownError(
                    f"non-standard JSON constant {token!r}; state unknown")
            try:
                return json.loads(body, parse_constant=_reject_constant)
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
        self._check_allowed(machine_id)
        quoted = urllib.parse.quote(machine_id, safe="")
        payload = self._call("GET", f"/v1/machines/{quoted}")
        return self._extract_state(payload, machine_id)

    @staticmethod
    def _extract_state(payload: Any, machine_id: str) -> str:
        # Accept a bare object, or a {"machine": {...}} / {"data": {...}}
        # wrapper.  Anything else is unknown -- raise, do not guess.
        node = payload
        if isinstance(node, dict):
            # Outer id must match too: {"id":"other","data":{...}}
            # is not evidence about this machine.
            for id_field in ("id", "machine_id", "machineId"):
                named = node.get(id_field)
                if isinstance(named, str) and named and named != machine_id:
                    raise PlatformUnknownError(
                        f"payload is for {named!r}, not {machine_id!r}; state unknown")
            for wrapper in ("machine", "data", "result"):
                if isinstance(node.get(wrapper), dict):
                    node = node[wrapper]
                    break
        if not isinstance(node, dict):
            raise PlatformUnknownError(
                f"unexpected payload shape for {machine_id}; state unknown"
            )
        # If the payload names a different machine, it is not evidence
        # about this one (cache mix-up / wrong account): unknown.
        for id_field in ("id", "machine_id", "machineId"):
            named = node.get(id_field)
            if isinstance(named, str) and named and named != machine_id:
                raise PlatformUnknownError(
                    f"payload is for {named!r}, not {machine_id!r}; state unknown")
        # A future cooldown-until outranks a stale status word.
        # Accept epoch seconds, epoch milliseconds, or ISO-8601 --
        # mixing them up silently misreads cooldown by 1000x.
        for field in ("cooldown_until", "cooldownUntil"):
            value = node.get(field)
            if value is None:
                continue
            import datetime
            import math
            if isinstance(value, bool):
                raise PlatformUnknownError(
                    f"invalid {field} type for {machine_id}; state unknown")
            if isinstance(value, (int, float)):
                if not math.isfinite(value):
                    raise PlatformUnknownError(
                        f"non-finite {field} for {machine_id}; state unknown")
                ts = value / 1000.0 if value > 1e11 else float(value)
            elif isinstance(value, str):
                if not value.strip():
                    continue
                try:
                    dt = datetime.datetime.fromisoformat(
                        value.strip().replace("Z", "+00:00"))
                except ValueError:
                    raise PlatformUnknownError(
                        f"unparseable {field} for {machine_id}; state unknown")
                if dt.tzinfo is None:
                    # Naive ISO would be read as host-local time;
                    # guessing the zone misreads cooldown by hours.
                    raise PlatformUnknownError(
                        f"timezone-naive {field} for {machine_id}; state unknown")
                ts = dt.timestamp()
            else:
                raise PlatformUnknownError(
                    f"unexpected {field} type for {machine_id}; state unknown")
            if ts > time.time():
                return "cooldown"
        # desiredState=suspended with a non-running state word means
        # manually suspended (reference platform shape).
        desired = node.get("desiredState") or node.get("desired_state")
        raw = None
        for field in ("status", "state", "phase"):
            if isinstance(node.get(field), str) and node[field].strip():
                raw = node[field].strip().lower()
                break
        if raw is None or raw not in _STATE_ALIASES:
            raise PlatformUnknownError(
                f"unrecognised status {raw!r} for {machine_id}; state unknown"
            )
        state = _STATE_ALIASES[raw]
        # Never downgrade cooldown to suspended: keeper would try to
        # resume a cooling machine (409 at best, clock alignment at
        # worst) or skip the emergency cover it actually needs.
        if (state not in ("running", "cooldown") and isinstance(desired, str)
                and desired.strip().lower() == "suspended"):
            return "suspended"
        return state

    def _action(self, machine_id: str, action: str) -> None:
        self._check_allowed(machine_id)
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


_ACCOUNT_ENV_RE = re.compile(
    r"^ACCOUNT_([A-Z0-9]+)_(API_KEY|API_BASE|MACHINE_ID|MACHINE_IDS)$"
)
# The ACCOUNT_<LABEL>_ prefix is reserved for this adapter, but only
# variables that look like adapter config fail closed: a typo like
# ACCOUNT_C_KEY (or a lowercase label) must not silently drop an
# account, while unrelated ACCOUNT_ID / ACCOUNT_NAME variables from
# other programs are ignored.
_ACCOUNT_LIKE_RE = re.compile(r"^ACCOUNT_([A-Za-z0-9]+)_(.+)$")
_KNOWN_SUFFIXES = ("API_KEY", "API_BASE", "MACHINE_ID", "MACHINE_IDS")


def _account_labels_from_env() -> set[str]:
    labels: set[str] = set()
    for name in os.environ:
        match = _ACCOUNT_ENV_RE.match(name)
        if match:
            labels.add(match.group(1))
            continue
        like = _ACCOUNT_LIKE_RE.match(name)
        if not like:
            continue
        label, suffix = like.group(1), like.group(2)
        if suffix in _KNOWN_SUFFIXES:
            raise PlatformUnknownError(
                f"account label in {name!r} must be uppercase [A-Z0-9]+ "
                "(fail-closed)")
        if any(k in suffix for k in ("KEY", "MACHINE", "MACHIN", "BASE",
                                      "TOKEN", "API", "URL", "ID")):
            raise PlatformUnknownError(
                f"unrecognised account environment variable {name!r}; "
                "expected ACCOUNT_<LABEL>_API_KEY / _MACHINE_ID / "
                "_MACHINE_IDS / _API_BASE (fail-closed)")
        # else: unrelated ACCOUNT_* variable, ignore.
    return labels


class MultiAccountAdapter:
    """One :class:`InstaBoxAdapter` per provider account, routed by an
    explicit machine -> account mapping.

    Same interface as the single-account adapter, so the keeper does
    not care which shape it is holding.  Routing rules (fail-closed):

    * A machine id missing from the mapping raises immediately.  The
      adapter never probes other accounts to find out who owns it.
    * :meth:`get_state_for_account` (and the per-account clients'
      own allowlists) reject a machine presented to the wrong account
      before any network call.
    * :meth:`get_all_states` isolates failures per account: a dead
      API, wrong key (401/403) or rate limit (429) on account A
      yields ``"unknown"`` for A's machines only; B and C still
      report.  ``"unknown"`` is NOT a keeper state -- treat it as
      ``api_ok=False`` for that machine and touch nothing.
    """

    def __init__(
        self,
        accounts: dict[str, InstaBoxAdapter],
        machine_to_account: dict[str, str],
    ) -> None:
        if not accounts:
            raise PlatformUnknownError("no accounts configured (fail-closed)")
        if len(machine_to_account) < 2:
            raise PlatformUnknownError(
                "at least 2 machines must be mapped (fail-closed)"
            )
        for machine_id, label in machine_to_account.items():
            _valid_machine_id(machine_id)
            if label not in accounts:
                raise PlatformUnknownError(
                    f"machine {machine_id!r} maps to unconfigured "
                    f"account {label!r} (fail-closed)"
                )
        unmapped = set(accounts) - set(machine_to_account.values())
        if unmapped:
            raise PlatformUnknownError(
                f"accounts with no machines mapped: {sorted(unmapped)} "
                "(partial config; fail-closed)"
            )
        self._accounts = dict(accounts)
        self._machine_to_account = dict(machine_to_account)

    # -- introspection ---------------------------------------------------

    @property
    def machine_ids(self) -> list[str]:
        return sorted(self._machine_to_account)

    def account_of(self, machine_id: str) -> str:
        try:
            return self._machine_to_account[machine_id]
        except KeyError:
            raise PlatformUnknownError(
                f"machine {machine_id!r} is not in the machine->account "
                "mapping; refusing to guess its owner (fail-closed)"
            ) from None

    def _client_for(self, machine_id: str) -> InstaBoxAdapter:
        return self._accounts[self.account_of(machine_id)]

    # -- PlatformClient interface ----------------------------------------

    def get_state(self, machine_id: str) -> str:
        return self._client_for(machine_id).get_state(machine_id)

    def get_state_for_account(self, account_label: str, machine_id: str) -> str:
        """Explicit-account variant: cross-account ids are rejected."""
        owner = self.account_of(machine_id)
        if owner != account_label:
            raise PlatformUnknownError(
                f"machine {machine_id!r} belongs to account {owner!r}, "
                f"not {account_label!r}; refusing cross-account call"
            )
        return self._accounts[owner].get_state(machine_id)

    def get_all_states(self) -> dict[str, str]:
        """Per-machine states with per-account failure isolation.

        Values are keeper states, or ``"unknown"`` for machines whose
        account API failed (outage / wrong key / rate limit).  One
        account's failure never masks or blocks the others.
        """
        # Parallel per machine: serial calls stack each account's
        # deadline budget and can blow the keeper tick window.
        def _one(mid: str) -> str:
            try:
                return self.get_state(mid)
            except Exception:
                return "unknown"  # isolate; BaseException not caught
        ids = self.machine_ids
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(8, len(ids))) as pool:
            return dict(zip(ids, pool.map(_one, ids)))

    def resume(self, machine_id: str) -> None:
        self._client_for(machine_id).resume(machine_id)

    def suspend(self, machine_id: str) -> None:
        self._client_for(machine_id).suspend(machine_id)

    def start(self, machine_id: str) -> None:
        self._client_for(machine_id).start(machine_id)

    # -- construction ------------------------------------------------------

    @classmethod
    def from_env(
        cls,
        *,
        opener_factory: Optional[Callable[[str], Callable[..., Any]]] = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> "MultiAccountAdapter":
        """Build from ACCOUNT_<LABEL>_API_KEY / _MACHINE_ID(S) env vars.

        ``opener_factory(label)`` may supply a per-account opener
        (tests); production leaves it None.  Partial config -- a label
        with a key but no machine, a machine but no key, the same
        machine under two accounts -- raises instead of guessing.
        """
        labels = _account_labels_from_env()
        if not labels:
            raise PlatformUnknownError(
                "no ACCOUNT_<LABEL>_API_KEY / _MACHINE_ID variables set"
            )
        shared_base = os.environ.get("INSTABOX_API_BASE", "").strip() or None
        accounts: dict[str, InstaBoxAdapter] = {}
        machine_to_account: dict[str, str] = {}
        for label in sorted(labels):
            api_key = _require_env(f"ACCOUNT_{label}_API_KEY")
            machine_ids: list[str] = []
            single = os.environ.get(f"ACCOUNT_{label}_MACHINE_ID", "").strip()
            if single:
                machine_ids.append(_require_env(f"ACCOUNT_{label}_MACHINE_ID"))
            plural = os.environ.get(f"ACCOUNT_{label}_MACHINE_IDS", "").strip()
            if plural:
                machine_ids.extend(
                    part.strip()
                    for part in _require_env(f"ACCOUNT_{label}_MACHINE_IDS").split(",")
                    if part.strip()
                )
            if not machine_ids:
                raise PlatformUnknownError(
                    f"ACCOUNT_{label}_MACHINE_ID is not set; partial "
                    "account config (fail-closed)"
                )
            for machine_id in machine_ids:
                if machine_id in machine_to_account:
                    raise PlatformUnknownError(
                        f"machine {machine_id!r} is configured under both "
                        f"{machine_to_account[machine_id]!r} and {label!r}; "
                        "ambiguous ownership (fail-closed)"
                    )
                machine_to_account[machine_id] = label
            per_account_base = os.environ.get(
                f"ACCOUNT_{label}_API_BASE", ""
            ).strip()
            if per_account_base:
                api_base: Optional[str] = _require_env(f"ACCOUNT_{label}_API_BASE")
            elif shared_base:
                api_base = _require_env("INSTABOX_API_BASE")
            else:
                api_base = None  # constructor raises, fail-closed
            accounts[label] = InstaBoxAdapter(
                api_base=api_base,
                api_key=api_key,
                opener=opener_factory(label) if opener_factory else None,
                sleep=sleep,
                allowed_machine_ids=machine_ids,
            )
        return cls(accounts, machine_to_account)


def adapter_from_env() -> Any:
    """Multi-account if any ACCOUNT_* var is set, else legacy single.

    Both shapes expose get_state/resume/suspend/start.  The legacy
    single-account client is bound to INSTABOX_MACHINE_IDS as an
    allowlist when that variable is present.
    """
    if _account_labels_from_env():
        return MultiAccountAdapter.from_env()
    allowed = None
    if os.environ.get("INSTABOX_MACHINE_IDS", "").strip():
        allowed = machine_ids_from_env()
    return InstaBoxAdapter(allowed_machine_ids=allowed)


if __name__ == "__main__":  # pragma: no cover - manual smoke check
    # Read-only smoke check: prints each configured machine's state.
    # It never resumes/suspends anything.  This is step 1 of the
    # real-API verification in the README: get_state only, compare
    # against the provider console, then shadow-run before enabling
    # any write operation.
    adapter = adapter_from_env()
    if isinstance(adapter, MultiAccountAdapter):
        for mid, state in adapter.get_all_states().items():
            print(mid, f"(account {adapter.account_of(mid)})", state)
    else:
        for mid in machine_ids_from_env():
            try:
                print(mid, adapter.get_state(mid))
            except PlatformUnknownError as exc:
                print(mid, "UNKNOWN:", exc)
