"""Config-driven generic HTTP platform adapter (stdlib only).

Implements the keeper's ``PlatformClient`` interface
(``get_state`` / ``resume`` / ``suspend`` / ``start``) for any
provider whose machine control is a plain HTTP(S) JSON API, so a new
platform is a config change, not new code.  Compare
``instabox_adapter.py``, which hard-codes one provider's shape.

Configuration is one dict -- e.g. the ``platform`` section of
``config.json`` -- passed to :meth:`GenericHttpAdapter.from_config`.
The API key itself is NEVER in the dict: the dict only names the
environment variable that holds it.

    {
      "base_url": "https://api.your-provider.example",  # placeholder:
                                                        # replace it
      "api_key_env": "PROVIDER_API_KEY",   # secret lives in env only
      "auth_header": "Authorization",      # or e.g. "X-API-Key"
      "auth_prefix": "Bearer ",            # "" for a bare key header
      "paths": {                           # {machine_id} is required
        "get_state": "/v1/machines/{machine_id}",
        "resume":    "/v1/machines/{machine_id}/resume",
        "suspend":   "/v1/machines/{machine_id}/suspend",
        "start":     "/v1/machines/{machine_id}/start"
      },
      "methods": {                         # optional; shown = default
        "get_state": "GET", "resume": "POST",
        "suspend": "POST", "start": "POST"
      },
      "state_field": "status",             # dotted path ok: "data.status"
      "state_map": {                       # provider word -> keeper state
        "running": "running", "paused": "suspended",
        "cooling_down": "cooldown", "terminated": "down"
      },
      "timeout": 10,                       # seconds, (0, 30]
      "max_attempts": 3,                   # bounded retries, 1..3
      "max_response_bytes": 1000000,       # response size cap
      "allowed_machine_ids": ["machine-a", "machine-b"]   # optional
    }

Optional keys: ``headers`` (extra static, non-secret headers such as
an API-version pin), ``bodies`` (per-action JSON body template;
``{machine_id}`` inside string values is substituted),
``idempotency_header`` (default ``"Idempotency-Key"``),
``send_idempotency_key`` (default true; when false, mutating calls
are NOT retried -- a blind retry could double-apply),
``allow_non_json_action_response`` (default false), and
``allow_insecure_localhost`` (default false; permits ``http://`` only
for loopback hosts, for local testing -- never for a real provider).

Fail-Closed contract (the whole point of this kit):

* Any transport error, timeout, non-2xx status, malformed JSON, an
  oversized response, a redirect, or a state word missing from
  ``state_map`` raises :class:`PlatformUnknownError`.  It NEVER
  guesses "probably suspended" / "probably running".  The caller
  must treat that as ``api_ok=False`` and touch nothing.
* Placeholder config (``example.com`` hosts, ``replace-me`` keys,
  ``<...>`` / ``${...}`` templates, ...) is refused at construction,
  before any network call -- a forgotten edit must fail closed, not
  call the wrong host with a fake key.
* Retries are bounded (max 3 attempts, one overall deadline,
  exponential backoff honouring ``Retry-After``) and only for
  transient failures (network error, 429, 5xx).  Other 4xx --
  including 409 conflict, which means the state changed under us --
  raise immediately.
* Mutating calls carry one Idempotency-Key per logical action,
  reused across its retries.
* Redirects are refused: a redirect to an unexpected host must not
  silently carry the API key with it.
* ``base_url`` must be ``https://host[/path]`` with no userinfo,
  query or fragment, and path templates may not contain a query
  string (secrets and ids do not belong in URLs that get logged).
"""
from __future__ import annotations

import http.client
import json
import math
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from typing import Any, Callable, Mapping, Optional

# States the keeper understands (see PlatformClient in src/keeper.py).
KNOWN_STATES = ("running", "suspended", "cooldown", "down")

ACTIONS = ("get_state", "resume", "suspend", "start")
_MUTATING = ("resume", "suspend", "start")
_METHODS = ("GET", "POST", "PUT", "PATCH", "DELETE")

_KNOWN_KEYS = frozenset({
    "base_url", "api_key_env", "auth_env", "secret_env",
    "auth_header", "auth_prefix", "paths", "methods", "bodies",
    "headers", "state_field", "state_map", "timeout",
    "timeout_seconds", "max_attempts", "max_response_bytes",
    "allowed_machine_ids", "idempotency_header",
    "send_idempotency_key", "allow_non_json_action_response",
    "allow_insecure_localhost",
})

# Exact placeholder values only.  Substring matching false-kills real
# keys/ids that merely contain e.g. "xxx" or "replace".
_PLACEHOLDER_VALUES = frozenset({
    "example.com", "example.org", "example.net",
    "replace-me", "replace_me", "your-api-key", "your_api_key",
    "your-machine-id", "your_machine_id", "changeme", "change-me",
    "xxx", "placeholder", "todo", "tbd", "none", "null",
})
_PLACEHOLDER_HOSTS = ("example.com", "example.org", "example.net")
_PLACEHOLDER_TLDS = (".example", ".invalid", ".test", ".localhost")
_ENV_NAME_RE = re.compile(r"^[A-Z_][A-Z0-9_]*$")
_HEADER_NAME_RE = re.compile(r"^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$")
_STATE_FIELD_RE = re.compile(r"^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*$")
# Headers urllib / the transport owns; config must not fight them.
_FORBIDDEN_HEADERS = frozenset({
    "host", "content-length", "content-type", "connection",
    "transfer-encoding", "accept-encoding",
})


class PlatformUnknownError(RuntimeError):
    """Platform state is unknown; the keeper must touch nothing."""


def _is_placeholder(value: str) -> bool:
    v = value.strip().lower()
    if v in _PLACEHOLDER_VALUES:
        return True
    if v.startswith(("<", "${", "{{")) or v.endswith((">", "}")):
        return True  # unfilled template: <your-key>, ${KEY}, {{key}}
    if v.startswith(("your-", "your_")):
        return True
    host = urllib.parse.urlsplit(v).hostname if "://" in v else v
    host = (host or "").rstrip(".")
    return bool(host) and (
        host in _PLACEHOLDER_HOSTS
        or host.endswith(tuple("." + h for h in _PLACEHOLDER_HOSTS))
        or host.endswith(_PLACEHOLDER_TLDS)
    )


def _valid_machine_id(machine_id: Any) -> str:
    if (not isinstance(machine_id, str) or not machine_id.strip()
            or machine_id != machine_id.strip() or len(machine_id) > 128
            or any(ord(c) < 33 or ord(c) == 127 for c in machine_id)
            or _is_placeholder(machine_id)):
        raise PlatformUnknownError(
            f"invalid machine id {machine_id!r} (fail-closed)")
    return machine_id


def _clean_header_value(value: Any, what: str) -> str:
    if (not isinstance(value, str)
            or any(ord(c) < 32 or ord(c) == 127 for c in value)):
        raise PlatformUnknownError(f"{what} is not a clean header value")
    return value


def _retry_after_seconds(headers: Any) -> float:
    try:
        value = None
        if headers:
            value = headers.get("Retry-After")
            if value is None and hasattr(headers, "items"):
                for k2, v2 in headers.items():  # plain dicts may be lowercase
                    if str(k2).lower() == "retry-after":
                        value = v2
                        break
        if not value:
            return 0.0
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


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        raise PlatformUnknownError("redirect refused (fail-closed)")


class GenericHttpAdapter:
    """Config-driven adapter; see module docstring for the schema."""

    def __init__(
        self,
        cfg: Mapping[str, Any],
        *,
        opener: Optional[Callable[..., Any]] = None,
        sleep: Callable[[float], None] = time.sleep,
        environ: Optional[Mapping[str, str]] = None,
    ) -> None:
        if not isinstance(cfg, Mapping):
            raise PlatformUnknownError("platform config must be a dict")
        unknown = sorted(set(cfg) - _KNOWN_KEYS)
        if unknown:
            # A typo'd key (e.g. "timout") must not silently fall back
            # to a default the operator did not choose.
            raise PlatformUnknownError(
                f"unknown platform config keys {unknown} (fail-closed)")
        env = os.environ if environ is None else environ

        self._base = self._parse_base_url(cfg)
        self._api_key = self._load_api_key(cfg, env)

        auth_header = cfg.get("auth_header", "Authorization")
        if (not isinstance(auth_header, str)
                or not _HEADER_NAME_RE.match(auth_header)
                or auth_header.lower() in _FORBIDDEN_HEADERS):
            raise PlatformUnknownError(f"invalid auth_header {auth_header!r}")
        self._auth_header = auth_header
        prefix = cfg.get("auth_prefix")
        if prefix is None:
            prefix = "Bearer " if auth_header.lower() == "authorization" else ""
        self._auth_prefix = _clean_header_value(prefix, "auth_prefix")
        if _is_placeholder(self._auth_prefix.strip()):
            raise PlatformUnknownError("auth_prefix still contains a placeholder")

        self._paths = self._parse_paths(cfg.get("paths"))
        self._methods = self._parse_methods(cfg.get("methods"))
        self._bodies = self._parse_bodies(cfg.get("bodies"))
        self._headers = self._parse_headers(cfg.get("headers"))

        state_field = cfg.get("state_field", "status")
        if (not isinstance(state_field, str)
                or not _STATE_FIELD_RE.match(state_field)):
            raise PlatformUnknownError(f"invalid state_field {state_field!r}")
        self._state_field = state_field
        self._state_map = self._parse_state_map(cfg.get("state_map"))

        timeout = cfg.get("timeout", cfg.get("timeout_seconds", 10))
        if (isinstance(timeout, bool) or not isinstance(timeout, (int, float))
                or not math.isfinite(timeout) or not 0 < timeout <= 30):
            raise PlatformUnknownError(
                "timeout must be a number in (0, 30] seconds (fail-closed)")
        self._timeout = float(timeout)

        attempts = cfg.get("max_attempts", 3)
        if isinstance(attempts, bool) or not isinstance(attempts, int) \
                or not 1 <= attempts <= 3:
            raise PlatformUnknownError(
                "max_attempts must be an integer in 1..3 (bounded retries)")
        self._max_attempts = attempts

        cap = cfg.get("max_response_bytes", 1_000_000)
        if isinstance(cap, bool) or not isinstance(cap, int) \
                or not 1024 <= cap <= 5_000_000:
            raise PlatformUnknownError(
                "max_response_bytes must be an integer in 1024..5000000")
        self._max_response_bytes = cap

        idem_header = cfg.get("idempotency_header", "Idempotency-Key")
        if (not isinstance(idem_header, str)
                or not _HEADER_NAME_RE.match(idem_header)
                or idem_header.lower() in _FORBIDDEN_HEADERS
                or idem_header.lower() == self._auth_header.lower()):
            raise PlatformUnknownError(
                f"invalid idempotency_header {idem_header!r}")
        self._idempotency_header = idem_header
        for flag in ("send_idempotency_key",
                     "allow_non_json_action_response",
                     "allow_insecure_localhost"):
            if flag in cfg and not isinstance(cfg[flag], bool):
                raise PlatformUnknownError(f"{flag} must be true or false")
        self._send_idempotency = cfg.get("send_idempotency_key", True)
        self._allow_non_json_action = cfg.get(
            "allow_non_json_action_response", False)

        allowed = cfg.get("allowed_machine_ids")
        if allowed is None:
            self._allowed: Optional[frozenset] = None
        else:
            if isinstance(allowed, str) or not isinstance(allowed, (list, tuple)):
                raise PlatformUnknownError(
                    "allowed_machine_ids must be a list of machine ids")
            ids = frozenset(_valid_machine_id(mid) for mid in allowed)
            if not ids or len(ids) != len(allowed):
                raise PlatformUnknownError(
                    "allowed_machine_ids is empty or has duplicates "
                    "(fail-closed)")
            self._allowed = ids

        self._opener = opener or urllib.request.build_opener(_NoRedirect()).open
        self._sleep = sleep

    @classmethod
    def from_config(cls, cfg: Mapping[str, Any], **kwargs: Any) -> "GenericHttpAdapter":
        """Build from a config dict (see module docstring)."""
        return cls(cfg, **kwargs)

    # -- config parsing -------------------------------------------------

    def _parse_base_url(self, cfg: Mapping[str, Any]) -> str:
        raw = cfg.get("base_url")
        if not isinstance(raw, str) or not raw.strip():
            raise PlatformUnknownError(
                "base_url is not set; refusing to guess (fail-closed)")
        base = raw.strip().rstrip("/")
        if _is_placeholder(base):
            raise PlatformUnknownError("base_url still contains a placeholder")
        parts = urllib.parse.urlsplit(base)
        loopback = parts.hostname in ("localhost", "127.0.0.1", "::1")
        scheme_ok = parts.scheme == "https" or (
            parts.scheme == "http" and loopback
            and cfg.get("allow_insecure_localhost") is True)
        if (not scheme_ok or not parts.hostname
                or parts.username or parts.password
                or "@" in parts.netloc or "?" in base or "#" in base
                or parts.query or parts.fragment
                or any(ord(c) < 33 or ord(c) == 127 for c in base)):
            raise PlatformUnknownError(
                "base_url must be https://host[/path] with no "
                "userinfo/query/fragment (fail-closed); http is only "
                "allowed for loopback with allow_insecure_localhost")
        return base

    @staticmethod
    def _load_api_key(cfg: Mapping[str, Any],
                      env: Mapping[str, str]) -> str:
        names = {cfg[k] for k in ("api_key_env", "auth_env", "secret_env")
                 if k in cfg}
        if len(names) > 1:
            raise PlatformUnknownError(
                "api_key_env/auth_env/secret_env disagree (fail-closed)")
        name = names.pop() if names else "PROVIDER_API_KEY"
        if not isinstance(name, str) or not _ENV_NAME_RE.match(name):
            raise PlatformUnknownError(
                f"invalid api_key_env {name!r}: name the environment "
                "variable holding the key, never the key itself")
        value = str(env.get(name, "")).strip()
        if not value:
            raise PlatformUnknownError(
                f"{name} is not set; refusing to guess (fail-closed)")
        if _is_placeholder(value) or any(
                ord(c) < 33 or ord(c) == 127 for c in value):
            raise PlatformUnknownError(
                f"{name} still contains a placeholder or whitespace; "
                "refusing to run")
        return value

    @staticmethod
    def _parse_paths(raw: Any) -> dict:
        if not isinstance(raw, Mapping):
            raise PlatformUnknownError(
                "paths must be a dict with get_state/resume/suspend/start")
        unknown = sorted(set(raw) - set(ACTIONS))
        if unknown:
            raise PlatformUnknownError(f"unknown paths keys {unknown}")
        paths = {}
        for action in ACTIONS:
            template = raw.get(action)
            if not isinstance(template, str) or not template.startswith("/"):
                raise PlatformUnknownError(
                    f"paths.{action} must be a path starting with '/'")
            if template.count("{machine_id}") != 1 or \
                    template.replace("{machine_id}", "").count("{") or \
                    template.replace("{machine_id}", "").count("}"):
                raise PlatformUnknownError(
                    f"paths.{action} must contain exactly one "
                    "{machine_id} placeholder and no other braces")
            if ("://" in template or template.startswith("//")
                    or "\\" in template or "?" in template or "#" in template
                    or any(ord(c) < 33 or ord(c) == 127 for c in template)):
                raise PlatformUnknownError(
                    f"paths.{action} must be a plain path: no scheme, "
                    "query, fragment or placeholder (fail-closed)")
            paths[action] = template
        return paths

    @staticmethod
    def _parse_methods(raw: Any) -> dict:
        methods = {"get_state": "GET", "resume": "POST",
                   "suspend": "POST", "start": "POST"}
        if raw is None:
            return methods
        if not isinstance(raw, Mapping):
            raise PlatformUnknownError("methods must be a dict")
        unknown = sorted(set(raw) - set(ACTIONS))
        if unknown:
            raise PlatformUnknownError(f"unknown methods keys {unknown}")
        for action, method in raw.items():
            if not isinstance(method, str) or method.upper() not in _METHODS:
                raise PlatformUnknownError(
                    f"methods.{action} must be one of {_METHODS}")
            methods[action] = method.upper()
        if methods["get_state"] != "GET":
            raise PlatformUnknownError(
                "methods.get_state must be GET (a state read must not mutate)")
        for action in _MUTATING:
            if methods[action] == "GET":
                raise PlatformUnknownError(
                    f"methods.{action} must not be GET (mutating action)")
        return methods

    @staticmethod
    def _parse_bodies(raw: Any) -> dict:
        if raw is None:
            return {}
        if not isinstance(raw, Mapping):
            raise PlatformUnknownError("bodies must be a dict")
        unknown = sorted(set(raw) - set(_MUTATING))
        if unknown:
            raise PlatformUnknownError(
                f"bodies keys must be mutating actions, got {unknown}")
        for action, body in raw.items():
            try:
                json.dumps(body)
            except (TypeError, ValueError) as exc:
                raise PlatformUnknownError(
                    f"bodies.{action} is not JSON-serialisable") from exc
        return dict(raw)

    def _parse_headers(self, raw: Any) -> dict:
        if raw is None:
            return {}
        if not isinstance(raw, Mapping):
            raise PlatformUnknownError("headers must be a dict")
        headers = {}
        for name, value in raw.items():
            if (not isinstance(name, str)
                    or not _HEADER_NAME_RE.match(name)
                    or name.lower() in _FORBIDDEN_HEADERS
                    or name.lower() == self._auth_header.lower()):
                raise PlatformUnknownError(f"invalid header name {name!r}")
            value = _clean_header_value(value, f"headers.{name}")
            if _is_placeholder(value.strip()):
                raise PlatformUnknownError(
                    f"headers.{name} still contains a placeholder")
            headers[name] = value
        return headers

    @staticmethod
    def _parse_state_map(raw: Any) -> dict:
        if raw is None:
            # Identity only: provider words we have not verified are
            # unknown, never guessed.  Ambiguous words ("idle",
            # "stopped", "offline") must be mapped explicitly by the
            # operator after checking the provider's docs.
            return {state: state for state in KNOWN_STATES}
        if not isinstance(raw, Mapping) or not raw:
            raise PlatformUnknownError("state_map must be a non-empty dict")
        state_map = {}
        for word, state in raw.items():
            if not isinstance(word, str) or not word.strip() \
                    or _is_placeholder(word):
                raise PlatformUnknownError(f"invalid state_map key {word!r}")
            if state not in KNOWN_STATES:
                raise PlatformUnknownError(
                    f"state_map[{word!r}]={state!r} is not one of "
                    f"{KNOWN_STATES}")
            key = word.strip().lower()
            if key in state_map and state_map[key] != state:
                raise PlatformUnknownError(
                    f"state_map maps {key!r} to two different states")
            state_map[key] = state
        return state_map

    # -- transport ------------------------------------------------------

    def _check_allowed(self, machine_id: str) -> None:
        _valid_machine_id(machine_id)
        if self._allowed is not None and machine_id not in self._allowed:
            raise PlatformUnknownError(
                f"machine {machine_id!r} is not in allowed_machine_ids; "
                "refusing call (fail-closed)")

    def _render_body(self, action: str, machine_id: str) -> Optional[bytes]:
        if self._methods[action] in ("GET", "DELETE") \
                and action not in self._bodies:
            return None
        template = self._bodies.get(action, {})

        def subst(node: Any) -> Any:
            if isinstance(node, str):
                return node.replace("{machine_id}", machine_id)
            if isinstance(node, dict):
                return {k: subst(v) for k, v in node.items()}
            if isinstance(node, list):
                return [subst(v) for v in node]
            return node

        return json.dumps(subst(template)).encode("utf-8")

    def _call(self, action: str, machine_id: str) -> Any:
        """One logical API call with bounded retries; raises on unknown."""
        method = self._methods[action]
        path = self._paths[action].replace(
            "{machine_id}", urllib.parse.quote(machine_id, safe=""))
        url = self._base + path
        mutating = action in _MUTATING
        # One key per logical action, reused across its retries.  With
        # idempotency disabled a mutating call gets a single attempt:
        # retrying blind could double-apply on the provider.
        idempotency_key = uuid.uuid4().hex if (
            mutating and self._send_idempotency) else None
        attempts = self._max_attempts if (not mutating or idempotency_key) else 1
        data = self._render_body(action, machine_id)
        last_error: Optional[Exception] = None
        retry_after = 0.0
        # One logical call gets ONE deadline budget: worst case must
        # not blow through a handover window while the keeper waits.
        deadline = time.monotonic() + min(self._timeout * 2 + 10.0, 45.0)
        for attempt in range(attempts):
            if attempt:
                wait = min(max(2.0 ** (attempt - 1), retry_after), 30.0)
                if time.monotonic() + wait >= deadline:
                    break
                self._sleep(wait)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            retry_after = 0.0  # never carry a stale Retry-After across attempts
            request = urllib.request.Request(url, data=data, method=method)
            request.add_header(self._auth_header,
                               self._auth_prefix + self._api_key)
            request.add_header("Accept", "application/json")
            for name, value in self._headers.items():
                request.add_header(name, value)
            if data is not None:
                request.add_header("Content-Type", "application/json")
            if idempotency_key:
                request.add_header(self._idempotency_header, idempotency_key)
            try:
                with self._opener(request, timeout=min(self._timeout, remaining)) as response:
                    status = getattr(response, "status", None)
                    if not isinstance(status, int):
                        raise PlatformUnknownError(
                            "response has no integer status; state unknown")
                    retry_after = _retry_after_seconds(
                        getattr(response, "headers", None))
                    raw = response.read(self._max_response_bytes + 1)
                    if isinstance(raw, bytes) \
                            and len(raw) > self._max_response_bytes:
                        raise PlatformUnknownError(
                            "response too large; state unknown")
                    body = raw.decode("utf-8", "replace") \
                        if isinstance(raw, bytes) else str(raw)
                    if len(body.encode("utf-8", "replace")) \
                            > self._max_response_bytes:
                        raise PlatformUnknownError(
                            "response too large; state unknown")
            except urllib.error.HTTPError as exc:
                status = exc.code
                retry_after = _retry_after_seconds(getattr(exc, "headers", None))
                # Drain bounded + close; never log/echo the body (it
                # may contain account details) -- status only.  3xx
                # lands here too when the opener refuses the redirect
                # by raising: it is not 429/5xx, so it raises below.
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
                if status == 429 or status >= 500:
                    last_error = PlatformUnknownError(
                        f"{method} {path} -> HTTP {status} (transient)")
                    continue
                # 4xx (incl. 409 conflict) and 3xx: state is not what
                # we assumed.  Raise immediately; never guess.
                raise PlatformUnknownError(
                    f"{method} {path} -> HTTP {status}; treating state "
                    "as unknown") from exc
            except PlatformUnknownError:
                raise  # e.g. redirect refused / oversized: no retry
            except (urllib.error.URLError, TimeoutError, OSError,
                    http.client.HTTPException, ConnectionError) as exc:
                last_error = PlatformUnknownError(
                    f"{method} {path} transport error: "
                    f"{exc.__class__.__name__}")
                continue
            if status == 429 or status >= 500:
                last_error = PlatformUnknownError(
                    f"{method} {path} -> HTTP {status} (transient)")
                continue
            if not 200 <= status < 300:
                # Includes 3xx returned by a non-urllib opener.
                raise PlatformUnknownError(
                    f"{method} {path} -> HTTP {status}; treating state "
                    "as unknown")
            if not body.strip():
                return None
            def _reject_constant(token: str) -> Any:
                raise PlatformUnknownError(
                    f"non-standard JSON constant {token!r}; state unknown")
            try:
                return json.loads(body, parse_constant=_reject_constant)
            except json.JSONDecodeError as exc:
                if mutating and self._allow_non_json_action:
                    return None  # 2xx status is the evidence; body ignored
                raise PlatformUnknownError(
                    f"{method} {path} returned malformed JSON; state "
                    "unknown") from exc
        raise PlatformUnknownError(
            f"{method} {path} failed after {attempts} attempts; "
            "state unknown, touching nothing") from last_error

    # -- PlatformClient interface ---------------------------------------

    def get_state(self, machine_id: str) -> str:
        """Return running / suspended / cooldown / down, or raise."""
        self._check_allowed(machine_id)
        payload = self._call("get_state", machine_id)
        if not isinstance(payload, dict):
            raise PlatformUnknownError(
                f"unexpected payload shape for {machine_id}; state unknown")
        # If the payload names a different machine, it is not
        # evidence about this one (cache mix-up / wrong account).
        for id_field in ("id", "machine_id", "machineId"):
            named = payload.get(id_field)
            if isinstance(named, str) and named and named != machine_id:
                raise PlatformUnknownError(
                    f"payload is for {named!r}, not {machine_id!r}; "
                    "state unknown")
        node: Any = payload
        for segment in self._state_field.split("."):
            if not isinstance(node, dict) or segment not in node:
                raise PlatformUnknownError(
                    f"state_field {self._state_field!r} missing for "
                    f"{machine_id}; state unknown")
            node = node[segment]
        if not isinstance(node, str) or not node.strip():
            raise PlatformUnknownError(
                f"state value for {machine_id} is not a string; "
                "state unknown")
        state = self._state_map.get(node.strip().lower())
        if state is None:
            raise PlatformUnknownError(
                f"unrecognised status {node!r} for {machine_id}; "
                "state unknown (map it in state_map only after "
                "verifying it against the provider's docs)")
        return state

    def resume(self, machine_id: str) -> None:
        self._check_allowed(machine_id)
        self._call("resume", machine_id)

    def suspend(self, machine_id: str) -> None:
        self._check_allowed(machine_id)
        self._call("suspend", machine_id)

    def start(self, machine_id: str) -> None:
        self._check_allowed(machine_id)
        self._call("start", machine_id)


# Alias so callers can distinguish this module's error from the
# InstaBox example's identically-named one when catching both.
GenericPlatformUnknownError = PlatformUnknownError

__all__ = ["GenericHttpAdapter", "PlatformUnknownError",
           "GenericPlatformUnknownError", "KNOWN_STATES"]
