"""Machine-count-agnostic anti-cooldown scheduling core.

Pure functions plus small stateful helpers.  No network, no platform SDK,
no secrets: callers feed in observed state and act on the decisions here.

Core ideas
----------
* Exactly one *duty* machine serves at a time; the rest must be left
  alone so they can idle-pause and reset their continuous-run clocks.
* Phase offset between machines is ``shift_minutes / N`` so run clocks
  never line up and machines do not enter cooldown together.
* ``may_touch`` is the single gate for probing / health-checking a
  machine.  It is Fail-Closed: unknown API state means "do not touch".
  Probing a resting machine wakes it ("fake sleep"), resets its idle
  timer and aligns its run clock with the duty machine -- the root
  cause of simultaneous-cooldown accidents this kit exists to prevent.
* A monotonic fencing token arbitrates "who is allowed to act" so a
  stale coordinator that wakes up late cannot issue old commands.
* A pending-deployment queue supersedes only the same target, never
  truncates other targets, and is written atomically.
"""

from __future__ import annotations

import contextlib
import copy
import datetime
import fcntl
import glob as _glob
import math
import re
import json
import os
import threading
import tempfile
import uuid
import warnings
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable, Optional, Sequence

__all__ = [
    "load_config",
    "phase_offsets",
    "generate_rotation",
    "generate_pool_rotation",
    "eff_duty_minutes",
    "rotation_feasibility",
    "safe_window_minutes",
    "coordinator_deploy_window",
    "should_pad_handover",
    "may_touch",
    "inventory_completeness",
    "parse_generated_at_epoch",
    "pending_reconcile_decision",
    "alert_dedup_decision",
    "unreachable_alert_decision",
    "ObservationCounters",
    "OBSERVATION_COUNTER_NAMES",
    "parse_status_enum",
    "refresh_plan",
    "RefreshEpoch",
    "FencingArbiter",
    "PendingQueue",
    "PENDING_QUEUE_MAX_ITEMS",
    "PENDING_QUEUE_MAX_CORRUPT_FILES",
]


# ---------------------------------------------------------------------------
# Validation helpers / unified config
# ---------------------------------------------------------------------------

def _is_finite_number(value: Any) -> bool:
    """Overflow-safe finite check: ``math.isfinite(10**400)`` raises
    OverflowError converting the huge integer to float.  Such a value
    is simply not a usable finite number (Fail-Closed), never a crash
    in a gate that must answer True/False."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    try:
        return math.isfinite(float(value))
    except OverflowError:
        return False


def _finite(value: Any, name: str) -> float:
    if not _is_finite_number(value):
        raise ValueError(f"{name} must be a finite number")
    return float(value)


def _pos_int(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be a positive integer")
    return value


@contextlib.contextmanager
def _file_lock(path: Path):
    """Cross-process POSIX flock on a sibling lockfile.

    Aliases are resolved first: ``link/state.json`` and
    ``real/state.json`` are one state file and must share ONE
    lockfile, or two processes serialise on different locks and race
    the same file.  The lockfile itself is opened ``O_NOFOLLOW``: a
    planted ``state.json.lock`` symlink must not redirect the flock
    (or the fchmod below) onto an unrelated file -- that fails
    closed instead.  A pre-existing lockfile with wider permissions
    (older/umask-created deployment) is tightened to 0o600,
    best-effort: a lockfile owned by another user still flocks
    correctly, and refusing would break a shared state directory
    that otherwise works.
    """
    resolved = Path(path).resolve()
    # Same ancestor-durability rule as _atomic_write_json: creating
    # a fresh state-directory subtree here (the lock is usually the
    # first thing to touch it) must fsync each created ancestor's
    # parent, or a crash can lose the whole subtree.
    missing = []
    ancestor = resolved.parent
    while not ancestor.exists():
        missing.append(ancestor)
        if ancestor.parent == ancestor:
            break
        ancestor = ancestor.parent
    resolved.parent.mkdir(parents=True, exist_ok=True)
    for created in missing:
        _fsync_dir_best_effort(created.parent)
    fd = os.open(str(resolved) + ".lock",
                 os.O_CREAT | os.O_RDWR
                 | getattr(os, "O_NOFOLLOW", 0)
                 | getattr(os, "O_CLOEXEC", 0), 0o600)
    try:
        try:
            os.fchmod(fd, 0o600)
        except OSError:
            pass
        fcntl.flock(fd, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def _resolve_state_path(path: str | Path, *, label: str = "state") -> Path:
    """Canonical state-file path, alias-safe.

    Resolved once at construction: a relative path keeps naming the
    same file after a chdir, and symlink/``..`` aliases of one file
    share one lockfile (and one atomic-replace target -- replacing
    through a symlink path would replace the link itself and split
    the state in two).  A DANGLING symlink is refused: its target
    was deleted, and treating it as "new deployment" would silently
    reset the guard to zero and re-run/re-issue everything it
    existed to prevent.
    """
    raw = Path(path)
    if raw.is_symlink() and not raw.exists():
        raise RuntimeError(
            f"{label} state path {raw} is a dangling symlink; "
            "refusing to reset state to a fresh deployment")
    return raw.resolve()


def load_config(path: str | Path, *, allow_placeholders: bool = False) -> dict[str, Any]:
    """Load and validate the single config source (config.json).

    This is the ONE place machine/role/account and timing parameters
    are declared.  Derive the adapter's machine->account mapping and
    the sentinel's MACHINES table from the returned dict instead of
    hand-syncing three copies.  Secrets never live here (env only);
    ``keeper.fail_closed`` must stay true.  ``run_cap_tiers`` is the
    continuous-run cap ladder (120->240->480); ``cooldown_minutes``
    is the planning cooldown scalar, optionally refined by
    ``cooldown_tier_minutes`` when the platform escalates cooldowns.
    The legacy key ``cooldown_tiers`` is accepted as an alias for
    ``run_cap_tiers`` (it always meant the cap ladder).
    """
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError("config must be a JSON object")
    machines = data.get("machines")
    if not isinstance(machines, list) or len(machines) < 2:
        raise ValueError("config.machines must list at least 2 machines")
    seen: set[str] = set()
    for m in machines:
        if not isinstance(m, dict):
            raise ValueError("each machine must be an object")
        mid, role = m.get("id"), m.get("role")
        if not isinstance(mid, str) or not mid.strip() or mid != mid.strip():
            raise ValueError("machine id must be a non-empty trimmed string")
        if mid in seen:
            raise ValueError(f"duplicate machine id {mid!r}")
        seen.add(mid)
        if role not in ("service", "coordinator"):
            raise ValueError(f"machine {mid!r} role must be service/coordinator")
        account = m.get("account")
        if account is not None and not (isinstance(account, str) and re.fullmatch(r"[A-Z0-9]+", account)):
            raise ValueError(f"machine {mid!r} account must be an [A-Z0-9]+ env label")
        base = m.get("base_url", "")
        if not isinstance(base, str):
            raise ValueError(f"machine {mid!r} base_url must be a string")
        if base and not allow_placeholders:
            host = (re.sub(r"^https?://", "", str(base)).split("/")[0]
                    .split("@")[-1].split(":")[0].rstrip(".").lower())
            if host in ("example.com", "example.org", "example.net") or host.endswith(
                    (".example.com", ".example.org", ".example.net")):
                raise ValueError(f"machine {mid!r} base_url still a placeholder")
    if sum(1 for m in machines if m["role"] == "service") < 2:
        raise ValueError("need at least 2 service machines")
    keeper = data.get("keeper") or {}
    if not isinstance(keeper, dict):
        raise ValueError("config.keeper must be an object")
    if keeper.get("fail_closed", True) is not True:
        raise ValueError("keeper.fail_closed must stay true")
    out = dict(data)
    tiers = data.get("run_cap_tiers", data.get("cooldown_tiers"))
    if tiers is not None:
        if (not isinstance(tiers, list) or not tiers
                or any(_finite(t, "run_cap_tiers") <= 0 for t in tiers)
                or tiers != sorted(tiers)):
            raise ValueError("run_cap_tiers must be a non-empty ascending list")
        out["run_cap_tiers"] = [float(t) for t in tiers]
        out.pop("cooldown_tiers", None)
    cd_tiers = data.get("cooldown_tier_minutes")
    if cd_tiers is not None:
        if (not isinstance(cd_tiers, list) or not cd_tiers
                or any(_finite(t, "cooldown_tier_minutes") < 0 for t in cd_tiers)):
            raise ValueError("cooldown_tier_minutes must be a non-empty list >= 0")
        out["cooldown_tier_minutes"] = [float(t) for t in cd_tiers]
        # Planning scalar = worst tier, so feasibility checks are honest.
        out["cooldown_minutes"] = max(out["cooldown_tier_minutes"])
    for key in ("shift_minutes", "idle_pause_minutes", "run_cap_minutes"):
        if key in out and _finite(out[key], key) <= 0:
            raise ValueError(f"{key} must be > 0")
    for key in ("cooldown_minutes", "prewarm_minutes"):
        if key in out and _finite(out[key], key) < 0:
            raise ValueError(f"{key} must be >= 0")
    pad = (data.get("pad_skip") or {})
    if not isinstance(pad, dict):
        raise ValueError("config.pad_skip must be an object")
    for key in ("pad_minutes", "guard_minutes"):
        if key in pad and _finite(pad[key], key) < 0:
            raise ValueError(f"pad_skip.{key} must be >= 0")
    # Turnkey sections (all optional, validated when present).
    for section in ("platform", "rotation", "sentinel", "entry"):
        if section in data and not isinstance(data[section], dict):
            raise ValueError(f"config.{section} must be an object")
    platform = data.get("platform") or {}
    if platform.get("type", "instabox") not in ("instabox", "generic_http"):
        raise ValueError("platform.type must be instabox or generic_http")
    rotation = data.get("rotation") or {}
    if "anchor_epoch" in rotation and _finite(
            rotation["anchor_epoch"], "rotation.anchor_epoch") < 0:
        raise ValueError("rotation.anchor_epoch must be >= 0")
    for key in ("tick_seconds", "suspend_after_minutes",
                "api_timeout_seconds"):
        if key in keeper and _finite(keeper[key], f"keeper.{key}") <= 0:
            raise ValueError(f"keeper.{key} must be > 0")
    sentinel = data.get("sentinel") or {}
    if "enabled" in sentinel and not isinstance(sentinel["enabled"], bool):
        raise ValueError("sentinel.enabled must be true/false")
    if sentinel.get("enabled") and not allow_placeholders:
        base = str(sentinel.get("base_url") or "")
        if not base.startswith("https://") or "example." in base:
            raise ValueError("sentinel.enabled needs a real https base_url")
    # Optional completeness contract: when the operator declares the
    # full expected inventory, a node list missing one machine (or
    # carrying an unexpected one) is a config error at load time,
    # not a permanently-degraded runtime discovered weeks later.
    # Absent field = legacy behaviour (no inventory to check against).
    if "expected_machine_ids" in data:
        expected = data["expected_machine_ids"]
        check = inventory_completeness(expected, [m["id"] for m in machines])
        if check["degraded"]:
            raise ValueError(
                "config.expected_machine_ids does not match "
                f"config.machines: {'; '.join(check['problems'])}")
        out["expected_machine_ids"] = list(expected)
    out["machine_to_account"] = {
        m["id"]: m["account"] for m in machines if m.get("account")}
    out["sentinel_machines"] = [
        {"id": m["id"], "account": m.get("account"), "role": m["role"],
         "baseUrl": m.get("base_url", "")} for m in machines]
    return out


# ---------------------------------------------------------------------------
# Rotation / phase
# ---------------------------------------------------------------------------

def _check_ids(machine_ids: Sequence[str]) -> list[str]:
    ids = list(machine_ids)
    if len(ids) < 2:
        raise ValueError("need at least 2 machines for anti-cooldown rotation")
    if len(set(ids)) != len(ids):
        raise ValueError("machine ids must be unique")
    return ids


def phase_offsets(machine_ids: Sequence[str], shift_minutes: float) -> dict[str, float]:
    """Duty-start phase offset per machine: ``index * shift_minutes``.

    Machine i starts its duty shift this many minutes into the
    N * shift cycle, so duty windows (and run clocks) are staggered
    by one full effective shift -- matching generate_rotation's
    start times and the README gantt.  (An earlier shift/N
    definition was metadata inconsistent with the rotation table.)
    """
    ids = _check_ids(machine_ids)
    shift = _finite(shift_minutes, "shift_minutes")
    if shift <= 0:
        raise ValueError("shift_minutes must be positive")
    return {mid: i * shift for i, mid in enumerate(ids)}


def generate_rotation(
    machine_ids: Sequence[str],
    shift_minutes: float,
    rounds: int = 1,
    start_offset_minutes: float = 0.0,
) -> list[dict[str, Any]]:
    """Round-robin duty table for ``rounds`` full cycles.

    Each entry: duty machine, its phase offset, and the half-open
    ``[start, end)`` window in minutes relative to an arbitrary origin.
    """
    ids = _check_ids(machine_ids)
    shift_minutes = _finite(shift_minutes, "shift_minutes")
    start_offset_minutes = _finite(start_offset_minutes, "start_offset_minutes")
    if shift_minutes <= 0:
        raise ValueError("shift_minutes must be positive")
    rounds = _pos_int(rounds, "rounds")
    offsets = phase_offsets(ids, shift_minutes)
    table: list[dict[str, Any]] = []
    index = 0
    for _ in range(rounds):
        for mid in ids:
            start = start_offset_minutes + index * shift_minutes
            table.append(
                {
                    "index": index,
                    "duty": mid,
                    "phase_offset_minutes": offsets[mid],
                    "start_minutes": start,
                    "end_minutes": start + shift_minutes,
                    "standby": ids[(ids.index(mid) + 1) % len(ids)],
                    "resting": [m for m in ids if m not in (mid, ids[(ids.index(mid) + 1) % len(ids)])]
                    if len(ids) > 2
                    else [],
                }
            )
            index += 1
    return table


def generate_pool_rotation(
    machine_ids: Sequence[str],
    shift_minutes: float,
    rounds: int = 1,
    standby_count: int = 1,
) -> list[dict[str, Any]]:
    """Rotation for a service pool of >= 4 machines.

    One duty, ``standby_count`` warm standbys (the next in line, allowed
    a prewarm window only), everyone else resting and untouchable.
    With more machines the same shift length means each machine rests
    longer, so cooldown risk falls -- at the cost of more machines to
    keep configured and patched.
    """
    ids = _check_ids(machine_ids)
    if len(ids) < 4:
        raise ValueError("pool rotation is for >= 4 machines; use generate_rotation below that")
    standby_count = _pos_int(standby_count, "standby_count")
    if not 1 <= standby_count <= len(ids) - 2:
        raise ValueError("standby_count must leave at least one machine fully resting")
    base = generate_rotation(ids, shift_minutes, rounds=rounds)
    for entry in base:
        duty_pos = ids.index(entry["duty"])
        standby = [ids[(duty_pos + 1 + k) % len(ids)] for k in range(standby_count)]
        entry["standby"] = standby
        entry["resting"] = [m for m in ids if m != entry["duty"] and m not in standby]
    return base


# ---------------------------------------------------------------------------
# Effective duty / PAD (pre-emptive avoidance of the run cap)
# ---------------------------------------------------------------------------

def eff_duty_minutes(
    shift_minutes: float,
    run_cap_minutes: float,
    pad_minutes: float = 15.0,
) -> float:
    """Usable duty length: the shift, shortened so handover finishes
    ``pad_minutes`` before the continuous-run cap forces a cooldown.

    PAD = Pre-emptive Avoidance Deadline.  When the cap ladder is still
    low (e.g. 120) and the nominal shift is 180, effective duty is
    ``120 - pad``; once the cap rises above ``shift + pad`` the full
    shift is usable.
    """
    shift_minutes = _finite(shift_minutes, "shift_minutes")
    run_cap_minutes = _finite(run_cap_minutes, "run_cap_minutes")
    pad_minutes = _finite(pad_minutes, "pad_minutes")
    if shift_minutes <= 0 or run_cap_minutes <= 0:
        raise ValueError("shift and run cap must be positive")
    if pad_minutes < 0:
        raise ValueError("pad_minutes must be >= 0")
    return max(0.0, min(float(shift_minutes), float(run_cap_minutes) - float(pad_minutes)))


def rotation_feasibility(
    machine_count: int,
    shift_minutes: float,
    run_cap_minutes: float,
    *,
    pad_minutes: float = 15.0,
    idle_pause_minutes: float = 30.0,
    prewarm_minutes: float = 5.0,
    cooldown_minutes: float = 60.0,
    margin_minutes: float = 10.0,
    scheduler_max_delay_minutes: float = 0.0,
    handover_minutes: float = 5.0,
) -> dict[str, Any]:
    """Check rotation parameters against the hard feasibility formulas.

    Returns effective duty, the resting window each machine gets, and a
    list of violated constraints (empty = feasible).  The formulas:

    * Resting window ``(N-1) * eff_duty - prewarm`` (off-duty time
      before prewarm wakes it) must exceed ``idle_pause + margin``
      or a machine is called back
      before it ever idle-pauses and its run clock never resets.
      At N=2 this is the binding constraint.
    * One machine's cooldown must be coverable by the others:
      ``cooldown <= (N-1) * eff_duty``.
    * PAD must absorb keeper scheduling jitter:
      ``pad >= scheduler_max_delay + handover + margin`` when a delay
      estimate is supplied (e.g. GitHub Actions cron jitter).
    * Handover itself must fit inside one shift:
      ``handover < shift``.  A handover that takes a whole shift (or
      more) can never complete before the next rotation point, so
      every shift starts already behind.

    ``run_cap_minutes`` must be the *lowest* cap across machines: when
    caps differ (one machine tiered up after a cooldown), scheduling
    each machine by its own cap makes phases drift until they align.
    """
    machine_count = _pos_int(machine_count, "machine_count")
    if machine_count < 2:
        raise ValueError("need at least 2 machines")
    for _name, _val in (("idle_pause_minutes", idle_pause_minutes),
                        ("prewarm_minutes", prewarm_minutes),
                        ("cooldown_minutes", cooldown_minutes),
                        ("margin_minutes", margin_minutes),
                        ("scheduler_max_delay_minutes", scheduler_max_delay_minutes),
                        ("handover_minutes", handover_minutes)):
        if _finite(_val, _name) < 0:
            raise ValueError(f"{_name} must be >= 0")
    eff = eff_duty_minutes(shift_minutes, run_cap_minutes, pad_minutes)
    rest_window = (machine_count - 1) * eff - prewarm_minutes
    problems: list[str] = []
    if eff <= 0:
        problems.append("effective duty is zero: pad at/above run cap")
    if rest_window <= idle_pause_minutes + margin_minutes:
        problems.append(
            "resting window too short to idle-pause and reset the run clock"
        )
    if cooldown_minutes > (machine_count - 1) * eff:
        problems.append("cooldown longer than the other machines can cover")
    if scheduler_max_delay_minutes > 0 and pad_minutes < (
        scheduler_max_delay_minutes + handover_minutes + margin_minutes
    ):
        problems.append("pad too small for keeper scheduling jitter")
    if scheduler_max_delay_minutes > 0 and prewarm_minutes < (
        scheduler_max_delay_minutes + handover_minutes
    ):
        problems.append(
            "prewarm window too small for keeper scheduling jitter "
            "(prewarm >= scheduler max delay + resume/handover time)")
    if handover_minutes >= float(shift_minutes):
        problems.append(
            "handover not shorter than one shift "
            "(handover must finish within a single shift)")
    return {
        "feasible": not problems,
        "eff_duty_minutes": eff,
        "rest_window_minutes": rest_window,
        "problems": problems,
    }


def safe_window_minutes(shift_minutes: float, pad_minutes: float = 45.0) -> float:
    """Middle-of-shift window where a coordinator may safely do heavy
    work (refreshes, backups): ``shift - 2 * pad``.

    This is the tight constraint at N=2: a 180-minute shift with a
    45-minute guard on each side leaves only 90 safe minutes, which
    conflicts with hourly jobs -- hence refresh delegation below.
    """
    if _finite(pad_minutes, "pad_minutes") < 0:
        raise ValueError("pad_minutes must be >= 0")
    return max(0.0, _finite(shift_minutes, "shift_minutes") - 2.0 * float(pad_minutes))


def _state_age_ok(state_age_seconds: Any, max_state_age_seconds: Any) -> bool:
    """TOCTOU guard for snapshot-based gates: a state observed long
    ago must not authorise touching a machine now (it may have
    suspended/cooled since the snapshot).  ``None`` age keeps the
    legacy contract -- the caller owns freshness -- but a supplied
    age is judged strictly: finite, non-negative, within the TTL."""
    if state_age_seconds is None:
        return True
    return (_is_finite_number(state_age_seconds)
            and _is_finite_number(max_state_age_seconds)
            and 0 <= state_age_seconds <= max_state_age_seconds
            and max_state_age_seconds > 0)


def coordinator_deploy_window(
    minutes_into_shift: float,
    eff_duty: float,
    *,
    guard_minutes: float = 45.0,
    coordinator_state: Optional[str] = None,
    api_ok: bool = True,
    state_age_seconds: Optional[float] = None,
    max_state_age_seconds: float = 300.0,
) -> bool:
    """Whether pending work for the coordinator machine may be applied now.

    The coordinator never takes a duty shift, so the duty-window deploy
    rule ("apply pending when the machine becomes duty") would leave its
    pending items stuck forever.  Instead, coordinator deploys / heavy
    jobs run only in the middle of a shift: at least ``guard_minutes``
    after the last handover and at least ``guard_minutes`` before the
    next one, so coordinator activity can never align with a handover
    or wake a resting service machine.  Fail-Closed like everything
    else: unknown API state, or a coordinator whose state is unknown /
    cooldown / down, means wait.  A known-suspended coordinator may be
    resumed inside this window (that resume is the scheduled refresh
    window, not a probe); a running one is simply used.
    ``state_age_seconds`` (when supplied) must be within
    ``max_state_age_seconds``: a stale snapshot does not authorise
    acting on the coordinator now.
    """
    if api_ok is not True:
        return False
    if not _state_age_ok(state_age_seconds, max_state_age_seconds):
        return False
    try:
        minutes_into_shift = _finite(minutes_into_shift, "minutes_into_shift")
        eff_duty = _finite(eff_duty, "eff_duty")
        guard_minutes = _finite(guard_minutes, "guard_minutes")
    except ValueError:
        return False
    if guard_minutes < 0 or coordinator_state not in ("running", "suspended"):
        return False
    if eff_duty <= 2.0 * guard_minutes:
        return False
    return guard_minutes <= minutes_into_shift <= eff_duty - guard_minutes


def should_pad_handover(
    run_minutes: float,
    run_cap_minutes: float,
    pad_minutes: float = 15.0,
) -> bool:
    """True when the duty machine must hand over now to beat its cap.

    A pad at/above the cap is a misconfiguration, not "hand over at
    minute zero": clamp the threshold at 0 so the result is still
    monotone in run_minutes instead of trivially true for negatives.
    """
    run_minutes = _finite(run_minutes, "run_minutes")
    pad_minutes = _finite(pad_minutes, "pad_minutes")
    run_cap_minutes = _finite(run_cap_minutes, "run_cap_minutes")
    if pad_minutes < 0 or run_cap_minutes <= 0:
        # A negative pad pushes the threshold past the cap itself --
        # the exact collision this function exists to prevent.
        raise ValueError("pad_minutes >= 0 and run_cap_minutes > 0 required")
    return run_minutes >= max(0.0, run_cap_minutes - pad_minutes)


# ---------------------------------------------------------------------------
# may_touch: the Fail-Closed probing gate
# ---------------------------------------------------------------------------

def may_touch(
    state: Optional[str],
    *,
    api_ok: bool,
    is_duty: bool,
    minutes_into_shift: Optional[float] = None,
    eff_duty: Optional[float] = None,
    minutes_until_own_shift: Optional[float] = None,
    prewarm_minutes: float = 5.0,
    state_age_seconds: Optional[float] = None,
    max_state_age_seconds: float = 300.0,
) -> bool:
    """Decide whether probing / health-checking a machine is allowed.

    Rules (all must hold):
    * ``api_ok`` -- if the platform API is unreachable or its answer is
      unknown, Fail-Closed: touch nothing.  Guessing "probably asleep"
      and probing is exactly how resting machines get woken.
    * ``state == "running"`` -- never probe a suspended/cooldown/down
      or unknown-state machine; a probe may wake it.
    * The machine is the duty machine inside its effective-duty window,
      OR it is the next duty inside its prewarm window (the few minutes
      before handover where waking it is intentional).
    * Freshness: when ``state_age_seconds`` is supplied it must be
      within ``max_state_age_seconds`` (default 300 s).  A machine
      that was running in an old snapshot may have suspended since;
      probing it then is the fake-sleep wake.  ``None`` keeps the
      legacy contract (caller owns freshness).

    Resuming a machine on schedule is a separate, explicit keeper
    action -- it is not a "touch" and does not go through this gate.
    """
    if api_ok is not True or not isinstance(is_duty, bool):
        return False
    if state != "running":
        return False
    if not _state_age_ok(state_age_seconds, max_state_age_seconds):
        return False
    for _v in (minutes_into_shift, eff_duty, minutes_until_own_shift, prewarm_minutes):
        if _v is not None and not _is_finite_number(_v):
            return False
    if prewarm_minutes < 0:
        return False
    if is_duty:
        if minutes_into_shift is None or eff_duty is None:
            return False
        return 0.0 <= minutes_into_shift <= eff_duty
    if minutes_until_own_shift is None:
        return False
    return 0.0 <= minutes_until_own_shift <= prewarm_minutes


# ---------------------------------------------------------------------------
# Production-repair decision helpers (pure; no I/O, no alert channel)
#
# Small framework-level pieces distilled from a real multi-machine
# rotation system's repair round.  They decide; they do not persist,
# notify, probe or resend -- callers own storage/channels/transport,
# and must still honour may_touch / Fail-Closed before any probe.
# ---------------------------------------------------------------------------

def _id_list(value: Any) -> Optional[list[str]]:
    """A list/tuple of non-empty trimmed strings, else None."""
    if isinstance(value, (str, bytes)) or not isinstance(value, (list, tuple)):
        return None
    out = []
    for item in value:
        if not isinstance(item, str) or not item.strip() or item != item.strip():
            return None
        out.append(item)
    return out


def inventory_completeness(expected_ids: Any, actual_ids: Any) -> dict[str, Any]:
    """Is an inventory (node list, receiver list, ...) complete?

    A node list missing one machine must read as degraded, loudly
    and persistently, until fixed -- silently rotating over the
    remaining machines hides the loss.  The same check applies to
    per-node receiver lists: expected ``[self, peer]`` with both
    present is complete and legal (a node receiving its own pushes
    is not an error); ``[self]`` alone is degraded because the peer
    receiver is missing.  Unexpected ids and duplicates are also
    degraded: they mean the two sides disagree about the inventory.
    Malformed input is degraded, never an exception -- this feeds
    alerting paths, which must report, not crash.
    """
    expected, actual = _id_list(expected_ids), _id_list(actual_ids)
    problems: list[str] = []
    if expected is None or not expected:
        problems.append("expected inventory missing or malformed")
        expected = []
    if actual is None:
        problems.append("actual inventory malformed")
        actual = []
    duplicates = sorted({x for x in actual if actual.count(x) > 1}
                        | {x for x in expected if expected.count(x) > 1})
    if duplicates:
        problems.append(f"duplicate ids: {', '.join(duplicates)}")
    missing = [x for x in expected if x not in actual]
    unexpected = [x for x in actual if x not in expected]
    if missing:
        problems.append(f"missing ids: {', '.join(missing)}")
    if unexpected:
        problems.append(f"unexpected ids: {', '.join(unexpected)}")
    return {"degraded": bool(problems), "complete": not problems,
            "missing": missing, "unexpected": unexpected,
            "duplicates": duplicates, "problems": problems}


def parse_generated_at_epoch(value: Any) -> Optional[float]:
    """Parse a ``generatedAt``-style timestamp to epoch seconds.

    Accepts epoch seconds, epoch milliseconds (>1e11), numeric
    strings, and ISO-8601 strings (naive = UTC).  Anything else --
    bool, NaN/inf, negative, unparseable text -- returns None so
    callers can Fail-Closed instead of comparing garbage.  Compare
    the returned numbers, never the raw strings (lesson: manifest
    timestamps compare as epoch, strings only display).
    """
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        number = float(value) if _is_finite_number(value) else None
    elif isinstance(value, str) and value.strip():
        text = value.strip()
        try:
            number = float(text)
            if not math.isfinite(number):
                return None
        except ValueError:
            try:
                parsed = datetime.datetime.fromisoformat(
                    text.replace("Z", "+00:00").replace("z", "+00:00"))
            except ValueError:
                return None
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=datetime.timezone.utc)
            number = parsed.timestamp()
    else:
        return None
    if number is None or number < 0:
        return None
    return number / 1000.0 if number > 1e11 else number


def pending_reconcile_decision(
    owed_generated_at: Any,
    peer_push_records: Any,
    *,
    in_handover_window: bool = False,
    peer_is_effective_duty: bool = False,
) -> dict[str, Any]:
    """Reconcile one owed (pending) push against the peer's records
    BEFORE resending it.

    If the peer already holds a push record at or after the owed
    item's ``generatedAt`` epoch, the debt is settled: clear it,
    do not resend (a blind resend can roll the peer backwards).
    Peer behind the owed epoch (or holding no records) -> resend.
    Any parse failure -> keep the debt untouched this round:
    clearing on unparseable evidence loses the push silently.

    Probing the peer for its records is itself gated: only inside
    a handover window or when the peer is the effective-duty
    machine may the caller fetch peer status at all.  Outside that,
    this returns ``wait`` and ignores any records passed in --
    never probe a resting machine to settle bookkeeping.

    ``peer_push_records`` is a list of mappings carrying
    ``generatedAt`` (or a mapping with a ``pushRecords`` list).
    Actions: ``clear`` / ``resend`` / ``keep`` / ``wait``.
    """
    base = {"clear": False, "resend": False, "probe_allowed": False,
            "owed_epoch": None, "peer_epoch": None}
    if in_handover_window is not True and peer_is_effective_duty is not True:
        return {**base, "action": "wait",
                "reason": "outside handover window and peer not "
                          "effective duty; do not probe peer"}
    base["probe_allowed"] = True
    owed = parse_generated_at_epoch(owed_generated_at)
    base["owed_epoch"] = owed
    records = peer_push_records
    if isinstance(records, dict):
        records = records.get("pushRecords")
    if owed is None or not isinstance(records, (list, tuple)):
        return {**base, "action": "keep",
                "reason": "owed timestamp or peer records unparseable; "
                          "debt kept, not cleared"}
    epochs = []
    for record in records:
        raw = record.get("generatedAt", record.get("generated_at")) \
            if isinstance(record, dict) else None
        epoch = parse_generated_at_epoch(raw)
        if epoch is None:
            return {**base, "action": "keep",
                    "reason": "a peer push record is unparseable; "
                              "debt kept, not cleared"}
        epochs.append(epoch)
    if not epochs:
        return {**base, "action": "resend",
                "reason": "peer holds no push records"}
    peer = max(epochs)
    base["peer_epoch"] = peer
    if peer >= owed:
        return {**base, "action": "clear", "clear": True,
                "reason": "peer already at/after owed generatedAt; "
                          "clear without resending"}
    return {**base, "action": "resend", "resend": True,
            "reason": "peer behind owed generatedAt"}


# Observations an alert-dedup caller can report per signature.
_ALERT_OBSERVATIONS = ("unhealthy", "healthy", "unchecked",
                       "sleeping", "unreachable")


def alert_dedup_decision(
    last_notified: Any,
    signature: str,
    observation: str,
    *,
    now: float,
    renotify_after_seconds: Optional[float] = None,
    detail: Any = None,
) -> dict[str, Any]:
    """Multi-signature alert dedup decision (pure; caller persists).

    ``last_notified`` maps each alert signature to its own
    last-notified epoch -- signatures are independent, one fault
    recovering never clears another's dedup state.  Rules:

    * ``unhealthy`` (confirmed fault): notify unless this signature
      was already notified (and the optional re-notify interval has
      not elapsed); the alert carries ``detail``.
    * ``healthy`` (explicitly checked healthy): clear ONLY this
      signature, so a later fault is a new incident and notifies.
    * ``unchecked`` / ``sleeping`` / ``unreachable``: retain state,
      do not notify again, do not clear.  "We did not check" and
      "it is asleep" are not recovery, and clearing on them makes
      the next check re-alert the same incident.

    Returns the decision plus the new ``last_notified`` mapping to
    persist.  This is the decision helper only -- storage and the
    notification channel are the caller's (not provided here).
    """
    if not isinstance(signature, str) or not signature.strip():
        raise ValueError("alert signature must be a non-empty string")
    if observation not in _ALERT_OBSERVATIONS:
        raise ValueError(f"observation must be one of {_ALERT_OBSERVATIONS}")
    if not _is_finite_number(now) or now < 0:
        raise ValueError("now must be a finite epoch >= 0")
    if renotify_after_seconds is not None and (
            not _is_finite_number(renotify_after_seconds)
            or renotify_after_seconds < 0):
        raise ValueError("renotify_after_seconds must be finite >= 0")
    state = dict(last_notified) if isinstance(last_notified, dict) else {}
    previous = state.get(signature)
    if not _is_finite_number(previous) or previous < 0:
        previous = None  # corrupt/absent entry: rather repeat than miss
    result = {"signature": signature, "notify": False, "cleared": False,
              "detail": detail, "last_notified": state}
    if observation == "healthy":
        result["cleared"] = state.pop(signature, None) is not None
        result["reason"] = "explicitly healthy; signature cleared"
        return result
    if observation != "unhealthy":
        result["reason"] = f"{observation}: state retained, no re-notify"
        return result
    if previous is not None and (
            renotify_after_seconds is None
            or now - previous < renotify_after_seconds):
        result["reason"] = "already notified for this signature"
        return result
    state[signature] = float(now)
    result.update(notify=True, reason="confirmed unhealthy; notify")
    return result


def unreachable_alert_decision(
    *,
    woke_at: float,
    now: float,
    consecutive_unreachable_rounds: int,
    first_unreachable_at: Optional[float] = None,
    grace_seconds: float = 180.0,
) -> dict[str, Any]:
    """Just-woken unreachable grace (alerting layer, not wake logic).

    A machine that was only just woken is usually still booting:
    unreachable inside the grace window (default 3 minutes) is
    log-only.  Alert when the grace is exceeded OR two consecutive
    rounds are unreachable, and always report how long it has been
    unreachable so the alert carries duration, not just a flag.
    This does not change any takeover/wake decision.
    """
    for name, value in (("woke_at", woke_at), ("now", now),
                        ("grace_seconds", grace_seconds)):
        if not _is_finite_number(value) or value < 0:
            raise ValueError(f"{name} must be finite >= 0")
    if (isinstance(consecutive_unreachable_rounds, bool)
            or not isinstance(consecutive_unreachable_rounds, int)
            or consecutive_unreachable_rounds < 0):
        raise ValueError("consecutive_unreachable_rounds must be int >= 0")
    since = first_unreachable_at if _is_finite_number(
        first_unreachable_at) else woke_at
    duration = max(0.0, float(now) - float(since))
    if consecutive_unreachable_rounds == 0:
        return {"alert": False, "log_only": False,
                "unreachable_for_seconds": 0.0,
                "reason": "reachable"}
    past_grace = float(now) - float(woke_at) > float(grace_seconds)
    alert = past_grace or consecutive_unreachable_rounds >= 2
    return {"alert": alert, "log_only": not alert,
            "unreachable_for_seconds": duration,
            "grace_remaining_seconds": max(
                0.0, float(grace_seconds) - (float(now) - float(woke_at))),
            "reason": ("grace exceeded" if past_grace else
                       "two consecutive unreachable rounds" if alert
                       else "inside just-woken grace; log only")}


#: Observation-only counter names.  Counting these must never feed
#: back into takeover/handover decisions; they exist so operators
#: can see how often each soft failure happens inside a window.
OBSERVATION_COUNTER_NAMES = ("status_fetch_failed", "pad_probe_failed",
                             "eff_unconfirmed")


class ObservationCounters:
    """Sliding-window counts of soft failures, observation only.

    ``record``/``counts`` are the whole interface -- deliberately
    no decision method.  Which events a deployment actually emits
    depends on its layers (the bundled runtime emits
    ``status_fetch_failed``; ``pad_probe_failed`` /
    ``eff_unconfirmed`` are reserved names for layers that probe
    PAD / confirm effective duty, not emitted by this kit).
    """

    def __init__(self, window_seconds: float = 3600.0) -> None:
        if not _is_finite_number(window_seconds) or window_seconds <= 0:
            raise ValueError("window_seconds must be finite > 0")
        self.window_seconds = float(window_seconds)
        self._events: dict[str, list[float]] = {
            name: [] for name in OBSERVATION_COUNTER_NAMES}
        self._lock = threading.Lock()

    def record(self, name: str, at: float) -> None:
        if name not in self._events:
            raise ValueError(f"unknown observation counter {name!r}")
        if not _is_finite_number(at) or at < 0:
            raise ValueError("at must be a finite epoch >= 0")
        with self._lock:
            self._events[name].append(float(at))
            self._prune_locked(float(at))

    def _prune_locked(self, now: float) -> None:
        cutoff = now - self.window_seconds
        for name, stamps in self._events.items():
            self._events[name] = [t for t in stamps if t > cutoff]

    def counts(self, now: float) -> dict[str, Any]:
        if not _is_finite_number(now) or now < 0:
            raise ValueError("now must be a finite epoch >= 0")
        with self._lock:
            self._prune_locked(float(now))
            return {"window_seconds": self.window_seconds,
                    **{name: len(stamps)
                       for name, stamps in self._events.items()}}


def parse_status_enum(value: Any, known_statuses: Iterable[str]) -> dict[str, Any]:
    """Parse a status enum, preserving ``-stale`` variants.

    ``collision-stale`` must never be compressed into ``collision``
    and reported as a live collision: either the enum carries the
    stale variant itself, or the mapping attaches a stale marker.
    This returns both -- ``status`` plus ``stale``/``realtime`` --
    and callers must honour the marker.  An unknown enum raises:
    reject the whole packet, never pass the unknown value through
    or silently drop just that field (the rest of the packet was
    produced by a version whose semantics you do not know).
    """
    known = [s for s in known_statuses if isinstance(s, str) and s]
    if not isinstance(value, str) or not value:
        raise ValueError(f"unknown status enum {value!r}; reject packet")
    if value in known:
        stale = value.endswith("-stale") and value[:-6] in known
        return {"status": value, "stale": stale,
                "realtime": not stale, "raw": value}
    if value.endswith("-stale") and value[:-6] in known:
        return {"status": value[:-6], "stale": True,
                "realtime": False, "raw": value}
    raise ValueError(f"unknown status enum {value!r}; reject packet")


def _fsync_dir_best_effort(directory: Path) -> None:
    """fsync a directory so a rename/creation inside it is durable.

    Best-effort after a successful ``os.replace``: reporting failure
    at that point would tear caller state (disk updated, memory not)
    and invite a duplicate retry, which is worse than the small
    durability window on filesystems that reject directory fsync.
    """
    try:
        dir_fd = os.open(str(directory), os.O_DIRECTORY)
    except OSError:
        return
    try:
        os.fsync(dir_fd)
    except OSError:
        pass
    finally:
        try:
            os.close(dir_fd)
        except OSError:
            pass  # best-effort whole: close must not tear state


def _atomic_write_json(path: Path, payload: Any) -> None:
    # allow_nan=False, encoded before any file is touched:
    # NaN/Infinity must never reach disk, where they would poison
    # every later comparison.
    text = json.dumps(payload, ensure_ascii=False, indent=2,
                      allow_nan=False)
    path = Path(path)
    # Collect every ancestor this call creates: fsyncing only the
    # immediate parent leaves a freshly created intermediate
    # directory entry itself non-durable, so a crash can lose the
    # whole subtree (and the state in it) even though the file
    # write was fsynced.  This is the empty/new state directory
    # case: first write into ``a/b/c/state.json``.
    missing = []
    ancestor = path.parent
    while not ancestor.exists():
        missing.append(ancestor)
        if ancestor.parent == ancestor:
            break
        ancestor = ancestor.parent
    path.parent.mkdir(parents=True, exist_ok=True)
    for created in missing:
        _fsync_dir_best_effort(created.parent)
    fd, tmp_name = tempfile.mkstemp(dir=str(path.parent), prefix=f".{path.name}.", suffix=".tmp")
    try:
        # mkstemp already creates 0o600; set it explicitly so the
        # state file never exists with wider permissions than
        # intended, whatever the platform/umask does.
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush(); os.fsync(fh.fileno())
        os.replace(tmp_name, path)
    except BaseException:
        try: os.unlink(tmp_name)
        except OSError: pass
        raise
    _fsync_dir_best_effort(path.parent)


# ---------------------------------------------------------------------------
# Refresh placement: 2 machines delegate to duty, >= 3 use coordinator
# ---------------------------------------------------------------------------

def refresh_plan(service_count: int) -> dict[str, Any]:
    """Where periodic refresh jobs should run for a given fleet size.

    N=2 has no spare machine for a coordinator and the safe window is
    too tight for hourly work, so light refreshes are delegated to the
    duty machine itself, guarded by a per-shift epoch (see
    ``RefreshEpoch``) so a handover cannot make two machines run the
    same refresh.  Heavy / infrequent jobs still wait for the safe
    window.  N>=3 can afford a coordinator machine that runs refreshes
    inside the duty machine's safe window.
    """
    service_count = _pos_int(service_count, "service_count")
    if service_count < 2:
        raise ValueError("need at least 2 service machines")
    if service_count == 2:
        return {
            "mode": "duty_local",
            "light_refresh_owner": "duty",
            "heavy_refresh_owner": "duty_safe_window",
            "epoch_guard": True,
            "note": "no coordinator; epoch prevents double-run across handover",
        }
    return {
        "mode": "coordinator",
        "light_refresh_owner": "coordinator",
        "heavy_refresh_owner": "coordinator_safe_window",
        "epoch_guard": True,
        "note": "coordinator must still respect may_touch for resting machines",
    }


@dataclass
class RefreshEpoch:
    """Epoch guard for duty-local refreshes (the N=2 pattern).

    Each shift has a monotonically increasing epoch.  A refresh for
    epoch E may run only on the machine that owns epoch E and only if
    it has not already run for E.  After handover the old duty's epoch
    is stale, so a late timer on the old machine is rejected instead
    of double-running.
    """

    current_epoch: int = 0
    owner: Optional[str] = None
    state_path: Optional[str] = None
    _ran: set[tuple[int, str]] = field(default_factory=set)
    _lock: threading.RLock = field(default_factory=threading.RLock, repr=False)
    _state_established: bool = field(default=False, repr=False)

    # One shift per second for ~31 years; past this the epoch is
    # corrupt/forged, and begin_shift refuses rather than wrapping
    # or growing without bound.
    MAX_EPOCH = 1_000_000_000

    def __post_init__(self) -> None:
        # Restart must not re-run a refresh: restore epoch/owner/ran-set
        # when a state path is configured.  Corrupt state raises instead
        # of silently resetting to epoch 0 (which would double-run).
        # Missing-file semantics: a missing state file at construction
        # (incl. an empty/new state directory) means "new deployment"
        # and is created immediately, under the lock, so two processes
        # starting together cannot both see "missing" and diverge.  If
        # the file later disappears, operations raise instead of
        # silently resetting -- the state directory must be persistent;
        # pointing this at a tmpfs that clears on reboot defeats it.
        if (isinstance(self.current_epoch, bool)
                or not isinstance(self.current_epoch, int)
                or not 0 <= self.current_epoch <= self.MAX_EPOCH):
            raise ValueError(
                f"current_epoch must be an integer in [0, {self.MAX_EPOCH}]")
        if self.owner is not None and (
                not isinstance(self.owner, str) or not self.owner.strip()
                or len(self.owner) > 128):
            raise ValueError(
                "owner must be a non-empty string of at most 128 chars or None")
        if self.state_path:
            self.state_path = str(_resolve_state_path(
                self.state_path, label="epoch"))
            with self._lock, self._flock():
                if Path(self.state_path).exists():
                    self._load_locked()
                else:
                    self._persist()
                self._state_established = True

    def _load_locked(self) -> None:
        """Read+validate the state file.  Caller must hold the flock.
        Commits memory only after every field validated; a file that
        regressed below the in-memory epoch (stale restore/tamper)
        raises instead of silently rewinding the guard."""
        data = json.loads(Path(self.state_path).read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError("corrupt epoch state; expected JSON object")
        epoch = data.get("current_epoch")
        if (isinstance(epoch, bool) or not isinstance(epoch, int)
                or not 0 <= epoch <= self.MAX_EPOCH):
            raise ValueError("corrupt epoch state; refusing to reset")
        owner = data.get("owner")
        if owner is not None and (not isinstance(owner, str)
                                  or not owner.strip() or len(owner) > 128):
            raise ValueError("corrupt epoch state; bad owner")
        ran_raw = data.get("ran", [])
        if not isinstance(ran_raw, list):
            raise ValueError("corrupt epoch state; ran must be a list")
        ran: set[tuple[int, str]] = set()
        for entry in ran_raw:
            if (not isinstance(entry, (list, tuple)) or len(entry) != 2
                    or isinstance(entry[0], bool)
                    or not isinstance(entry[0], int)
                    or entry[0] < 0 or entry[0] > epoch
                    or not isinstance(entry[1], str) or not entry[1]):
                # A ran entry from a future epoch would poison the
                # guard (that job could never run when its epoch
                # arrives); anything malformed refuses to load.
                raise ValueError("corrupt epoch state; bad ran entry")
            if entry[0] == epoch:
                ran.add((entry[0], entry[1]))
        if epoch < self.current_epoch:
            raise RuntimeError(
                "epoch state regressed on disk; refusing to rewind "
                "the refresh guard -- inspect/resync manually")
        self.current_epoch, self.owner, self._ran = epoch, owner, ran

    def _persist(self, epoch=None, owner=None, ran=None) -> None:
        if not self.state_path:
            return
        epoch = self.current_epoch if epoch is None else epoch
        ran = self._ran if ran is None else ran
        _atomic_write_json(Path(self.state_path), {
            "current_epoch": epoch,
            "owner": self.owner if owner is None else owner,
            # Only the current epoch can ever run again; older entries
            # are pruned so the set/file cannot grow without bound.
            "ran": sorted([list(x) for x in ran if x[0] == epoch]),
        })

    def _flock(self):
        return _file_lock(Path(self.state_path)) if self.state_path else contextlib.nullcontext()

    def _reload_locked(self) -> None:
        if not self.state_path:
            return
        if not Path(self.state_path).exists():
            if self._state_established:
                raise RuntimeError(
                    "epoch state file disappeared; refusing to reset "
                    "to epoch 0 (would double-run refreshes)")
            return
        # Reload unconditionally under the lock: another process may
        # have begun a shift or marked a job ran since we last
        # looked.  (The file is the truth; memory is only a cache.)
        self._load_locked()

    def begin_shift(self, owner: str) -> int:
        if not isinstance(owner, str) or not owner.strip() or len(owner) > 128:
            raise ValueError(
                "owner must be a non-empty string of at most 128 chars")
        with self._lock, self._flock():
            self._reload_locked()
            if self.current_epoch >= self.MAX_EPOCH:
                raise RuntimeError(
                    "refresh epoch space exhausted; rotate the "
                    "fleet epoch manually")
            new_epoch = self.current_epoch + 1
            new_ran = {x for x in self._ran if x[0] == new_epoch}
            # Write first, commit memory after: a failed write must
            # not leave memory ahead of disk (state tearing).
            self._persist(new_epoch, owner, new_ran)
            self.current_epoch, self.owner, self._ran = new_epoch, owner, new_ran
            return self.current_epoch

    def _should_run_locked(self, machine_id: str, epoch: int, job: str) -> bool:
        if (isinstance(epoch, bool) or not isinstance(epoch, int) or epoch < 0
                or epoch != self.current_epoch or machine_id != self.owner):
            return False
        return (epoch, job) not in self._ran

    def should_run(self, machine_id: str, epoch: int, job: str) -> bool:
        # Cross-process: another keeper may have begun a shift or
        # marked this job ran; stale memory must not re-run it.
        with self._lock, self._flock():
            self._reload_locked()
            return self._should_run_locked(machine_id, epoch, job)

    def mark_ran(self, machine_id: str, epoch: int, job: str) -> bool:
        with self._lock, self._flock():
            self._reload_locked()
            if not self._should_run_locked(machine_id, epoch, job):
                return False
            new_ran = set(self._ran) | {(epoch, job)}
            self._persist(ran=new_ran)  # write before committing memory
            self._ran = new_ran
            return True


# ---------------------------------------------------------------------------
# Fencing tokens
# ---------------------------------------------------------------------------

class FencingArbiter:
    """Monotonic fencing-token arbitration.

    Only the holder of the current token may act.  Tokens only ever
    increase; a command carrying an older token is rejected, and a
    token above ``max_fence`` is rejected as corrupt/forged rather
    than adopted (adopting it would lock out every legitimate actor).
    A peer token implausibly far ahead (``max_observe_jump``) is
    likewise rejected -- fence poisoning via one forged far-future
    token must not lock the fleet out permanently -- with
    ``resync()`` as the explicit, operator-confirmed recovery path
    for a legitimately long-offline arbiter.
    """

    def __init__(self, max_fence: int = 1_000_000_000,
                 state_path: str | Path | None = None,
                 max_observe_jump: int = 1024) -> None:
        if isinstance(max_fence, bool) or not isinstance(max_fence, int) or max_fence < 1:
            raise ValueError("max_fence must be a positive integer")
        if (isinstance(max_observe_jump, bool)
                or not isinstance(max_observe_jump, int)
                or max_observe_jump < 1):
            raise ValueError("max_observe_jump must be a positive integer")
        self.max_fence = max_fence
        # A peer token further than this ahead of ours is treated as
        # corrupt/forged, not adopted: adopting a huge jump would
        # lock out every legitimate actor (fence poisoning).  Real
        # takeovers advance the token by small steps.
        self.max_observe_jump = max_observe_jump
        self.current_token = 0
        self.current_holder: Optional[str] = None
        # Persistence is what makes fencing survive a keeper restart:
        # without it a restarted arbiter re-issues token 1 and a stale
        # coordinator holding the old token 1 is accepted again.
        # Missing file at construction = new deployment (created
        # under lock); disappearing later raises rather than
        # re-issuing token 1.
        self.state_path = (_resolve_state_path(state_path, label="fencing")
                           if state_path else None)
        self._lock = threading.RLock()
        self._state_established = False
        # Last rejected observe() as (holder, token, reason): a jump
        # rejection is exactly the signal an operator needs to start
        # the resync procedure, so it is surfaced instead of
        # vanishing into a bare False.
        self.last_observe_rejection: Optional[tuple[Any, Any, str]] = None
        if self.state_path:
            with self._locked():
                if self.state_path.exists():
                    self._reload_locked()
                else:
                    self._persist_locked()
                self._state_established = True

    def _locked(self):
        return _file_lock(self.state_path) if self.state_path else contextlib.nullcontext()

    @staticmethod
    def _holder_ok(holder: Any) -> bool:
        return isinstance(holder, str) and bool(holder.strip()) and len(holder) <= 256

    def _reload_locked(self) -> None:
        if not self.state_path:
            return
        if not self.state_path.exists():
            if self._state_established:
                raise RuntimeError(
                    "fencing state file disappeared; refusing to "
                    "re-issue token 1")
            return
        data = json.loads(self.state_path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError("corrupt fencing state; expected JSON object")
        token = data.get("current_token")
        holder = data.get("current_holder")
        if isinstance(token, bool) or not isinstance(token, int) or not 0 <= token <= self.max_fence:
            raise ValueError("corrupt fencing state; refusing to reset token")
        if holder is not None and not self._holder_ok(holder):
            raise ValueError("corrupt fencing state; bad holder")
        if (token == 0) != (holder is None):
            raise ValueError("corrupt fencing state; token/holder mismatch")
        if token < self.current_token:
            # The file went BACKWARDS (reset/tampered/restored stale
            # copy): silently keeping memory ahead would let issue()
            # overwrite it and mask a split-brain.
            raise RuntimeError(
                "fencing state regressed on disk; refusing to "
                "continue -- inspect/resync manually")
        if token == self.current_token and holder != self.current_holder:
            raise RuntimeError(
                "fencing state holder conflict at the same token; "
                "refusing to continue -- inspect/resync manually")
        if token > self.current_token:
            self.current_token = token
            self.current_holder = holder

    def _persist_locked(self, token=None, holder=None) -> None:
        if self.state_path:
            _atomic_write_json(self.state_path, {
                "current_token": self.current_token if token is None else token,
                "current_holder": self.current_holder if holder is None else holder})

    def current(self) -> tuple[int, Optional[str]]:
        """Thread+cross-process safe (token, holder) snapshot."""
        with self._lock, self._locked():
            self._reload_locked()
            return self.current_token, self.current_holder

    def headroom(self) -> int:
        """Tokens left before exhaustion (cross-process safe)."""
        with self._lock, self._locked():
            self._reload_locked()
            return self.max_fence - self.current_token

    def exhaustion_warning(self, threshold_tokens: int = 1000) -> bool:
        """True when headroom is at/below ``threshold_tokens``.

        Poll this (or watch for the RuntimeWarning issue() emits
        inside the threshold) so token exhaustion is an alerted
        maintenance event, not a surprise lockout."""
        if (isinstance(threshold_tokens, bool)
                or not isinstance(threshold_tokens, int)
                or threshold_tokens < 0):
            raise ValueError(
                "threshold_tokens must be a non-negative integer")
        return self.headroom() <= threshold_tokens

    def resync(self, holder: str, token: int, *,
               expected_current: Optional[int] = None) -> bool:
        """Operator-confirmed resync past a rejected jump.

        observe() refuses a peer token further than
        ``max_observe_jump`` ahead (fence poisoning), but a
        legitimately long-offline arbiter would then be stuck stale
        forever with no recovery path.  This is that path -- and it
        is deliberately explicit: call it only after verifying the
        peer's (holder, token) out of band, never automatically on
        an observe() rejection (that would re-open the poisoning
        hole).  Forward-only, capped at ``max_fence``, optionally
        compare-and-swap on ``expected_current`` so a race with
        another resync fails instead of silently landing elsewhere.
        """
        if not self._holder_ok(holder):
            return False
        if (isinstance(token, bool) or not isinstance(token, int)
                or token < 1 or token > self.max_fence):
            return False
        if expected_current is not None and (
                isinstance(expected_current, bool)
                or not isinstance(expected_current, int)
                or expected_current < 0):
            return False
        with self._lock, self._locked():
            self._reload_locked()
            if (expected_current is not None
                    and expected_current != self.current_token):
                return False
            if token <= self.current_token:
                return False
            self._persist_locked(token, holder)  # disk first
            self.current_token, self.current_holder = token, holder
            self.last_observe_rejection = None
            return True

    def issue(self, holder: str) -> int:
        if not self._holder_ok(holder):
            raise ValueError(
                "holder must be a non-empty string of at most 256 chars")
        with self._lock, self._locked():
            self._reload_locked()
            if self.current_token >= self.max_fence:
                raise RuntimeError("fencing token space exhausted; rotate the fleet epoch manually")
            new_token = self.current_token + 1
            self._persist_locked(new_token, holder)  # disk first
            self.current_token, self.current_holder = new_token, holder
            if self.max_fence - new_token <= 1000:
                warnings.warn(
                    "fencing token space nearly exhausted: "
                    f"{self.max_fence - new_token} tokens left; "
                    "plan a fleet-epoch rotation",
                    RuntimeWarning, stacklevel=2)
            return new_token

    def accept(self, holder: str, token: int) -> bool:
        """True only for the current holder presenting the current token."""
        if isinstance(token, bool) or not isinstance(token, int) or token < 1 or token > self.max_fence:
            return False
        with self._lock, self._locked():
            self._reload_locked()
            return token == self.current_token and holder == self.current_holder

    def observe(self, holder: str, token: int) -> bool:
        """Adopt a strictly newer token seen from a peer; reject stale,
        out-of-range, or implausibly-jumping tokens (fence poisoning:
        a forged far-future token would lock out legitimate actors)
        without changing state.  Rejections are recorded in
        ``last_observe_rejection``; recovery from a genuine jump is
        the explicit ``resync()``, never automatic adoption."""
        if isinstance(token, bool) or not isinstance(token, int) or token < 1 or token > self.max_fence:
            self.last_observe_rejection = (holder, token, "out_of_range")
            return False
        if not self._holder_ok(holder):
            self.last_observe_rejection = (holder, token, "bad_holder")
            return False
        with self._lock, self._locked():
            self._reload_locked()
            if token <= self.current_token:
                self.last_observe_rejection = (holder, token, "stale")
                return False
            if token - self.current_token > self.max_observe_jump:
                self.last_observe_rejection = (holder, token, "jump")
                return False
            self._persist_locked(token, holder)  # disk first
            self.current_token, self.current_holder = token, holder
            self.last_observe_rejection = None
            return True


# ---------------------------------------------------------------------------
# Pending deployment queue
# ---------------------------------------------------------------------------

# Item-count cap: without one, a runaway producer grows the file
# without bound and every queue operation reloads/deep-copies it
# under the flock -- an OOM/lock-contention wedge, not a deployment
# queue.  Enqueue refuses (never truncates) past this; a file
# already past it is isolated as corrupt.
PENDING_QUEUE_MAX_ITEMS = 10_000
# Isolated corrupt files kept for forensics.  Without a cap, a
# repeatedly-corrupting writer fills the disk one queue file at a
# time.
PENDING_QUEUE_MAX_CORRUPT_FILES = 5


class PendingQueue:
    """Durable queue of pending deployments / commands.

    Semantics that matter under failure:
    * Enqueueing for a target supersedes only that target's pending
      items; other targets are untouched.
    * The queue is never truncated to a max length -- silently dropping
      the oldest pending item loses a deployment.  At
      ``PENDING_QUEUE_MAX_ITEMS`` enqueue *refuses* (the caller hears
      about it) instead of discarding.
    * Writes are atomic: unique temp file in the same directory,
      ``fsync`` the file, ``os.replace``, ``fsync`` the directory.
    * A corrupt queue file is isolated (renamed aside) and the queue
      restarts empty, instead of crashing the keeper or being silently
      overwritten -- the isolated file stays available for forensics
      (newest ``PENDING_QUEUE_MAX_CORRUPT_FILES`` kept).  Isolation is
      never silent: it warns and is counted in
      ``corrupt_isolation_count`` / ``last_corrupt_error``, because
      the pending deployments in the isolated file are NOT in the
      restarted queue and need manual recovery.
    """

    def __init__(self, path: str | Path, keep_done: int = 100) -> None:
        if (isinstance(keep_done, bool) or not isinstance(keep_done, int)
                or not 0 <= keep_done <= PENDING_QUEUE_MAX_ITEMS):
            raise ValueError(
                "keep_done must be an integer in "
                f"[0, {PENDING_QUEUE_MAX_ITEMS}]")
        self.keep_done = keep_done
        self._lock = threading.RLock()
        # Resolve once, at construction: a relative path must keep
        # naming the same queue (and the same sibling lockfile) after
        # the process chdirs, and symlink / ``..`` aliases of one
        # queue must not split into two queues with two locks.  A
        # dangling symlink is refused (its target queue was deleted;
        # silently starting empty would drop deployments).
        self.path = _resolve_state_path(path, label="queue")
        self.items: list[dict[str, Any]] = []
        self.isolated_corrupt_path: Optional[Path] = None
        # Corruption is never silent: every isolation warns, counts,
        # and records the error for alerting callers.
        self.corrupt_isolation_count = 0
        self.last_corrupt_error: Optional[str] = None
        with self._lock, self._locked():
            self._load()

    def _prune_corrupt_files(self, keep: Path) -> None:
        """Bound isolated-corrupt forensics to the newest
        PENDING_QUEUE_MAX_CORRUPT_FILES (``keep`` always kept)."""
        try:
            siblings = [
                q for q in self.path.parent.glob(
                    _glob.escape(self.path.name) + ".corrupt.*")
                if q != keep and q.is_file() and not q.is_symlink()]
        except OSError:
            return
        try:
            siblings.sort(key=lambda q: q.stat().st_mtime_ns, reverse=True)
        except OSError:
            return
        for stale in siblings[PENDING_QUEUE_MAX_CORRUPT_FILES - 1:]:
            try:
                stale.unlink()
            except OSError:
                pass

    # -- persistence ---------------------------------------------------
    def _load(self) -> None:
        if not self.path.exists():
            self.items = []  # missing file = empty queue, no ghost items
            return
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            if not isinstance(data, list) or not all(isinstance(x, dict) for x in data):
                raise ValueError("queue file is not a list of objects")
            if len(data) > PENDING_QUEUE_MAX_ITEMS:
                raise ValueError(
                    f"queue file has {len(data)} items, over "
                    f"the {PENDING_QUEUE_MAX_ITEMS}-item cap")
            self.items = data
        except (ValueError, UnicodeDecodeError) as exc:
            # Only genuine corruption is isolated.  OSError (permission,
            # transient IO) propagates fail-closed instead of
            # quarantining a healthy queue and losing deployments.
            isolated = self.path.with_name(
                f"{self.path.name}.corrupt.{uuid.uuid4().hex[:12]}"
            )
            try:
                os.replace(self.path, isolated)
            except OSError as replace_exc:
                # Fail-Closed: leaving the corrupt file in place and
                # clearing memory would let the next enqueue silently
                # overwrite the forensic evidence (and lose items).
                raise RuntimeError(
                    f"corrupt queue file {self.path} could not be isolated"
                ) from replace_exc
            self.isolated_corrupt_path = isolated
            self.items = []
            self.corrupt_isolation_count += 1
            self.last_corrupt_error = f"{type(exc).__name__}: {exc}"
            self._prune_corrupt_files(isolated)
            # NEVER silent: pending deployments in the isolated file
            # are not in the restarted queue, and the operator must
            # hear about it (attribute + warning for alerting
            # callers), not discover it later.
            warnings.warn(
                f"corrupt pending queue isolated to {isolated} "
                f"({self.last_corrupt_error}); queue restarted "
                "empty -- items in the isolated file need "
                "manual recovery",
                RuntimeWarning, stacklevel=3)

    def _save(self, items=None) -> None:
        _atomic_write_json(self.path, self.items if items is None else items)

    # -- queue operations ----------------------------------------------
    def _locked(self):
        return _file_lock(self.path)

    def _reload_locked(self) -> None:
        # Another process may have enqueued since we loaded; reloading
        # under the lock prevents lost updates.  Corrupt files keep the
        # isolate-and-restart behaviour of _load.
        self._load()

    def _pruned(self, items):
        done = [i for i in items if i.get("status") == "done"]
        if len(done) <= self.keep_done:
            return items
        excess = len(done) - self.keep_done
        kept = []
        for item in items:
            if excess > 0 and item.get("status") == "done":
                excess -= 1
                continue
            kept.append(item)
        return kept

    def _prune_done_locked(self) -> None:
        # Pending items are NEVER truncated; only finished history is
        # bounded so the file cannot grow forever.
        done = [i for i in self.items if i.get("status") == "done"]
        if len(done) <= self.keep_done:
            return
        # Drop by position, not object identity: identity only works
        # while the same dict objects are alive in this list.
        excess = len(done) - self.keep_done
        kept: list[dict[str, Any]] = []
        for item in self.items:
            if excess > 0 and item.get("status") == "done":
                excess -= 1
                continue
            kept.append(item)
        self.items = kept

    def enqueue(self, target: str, payload: dict[str, Any]) -> dict[str, Any]:
        """Add an item for ``target``, superseding that target's
        still-pending items only.  Returns the stored item."""
        if not isinstance(target, str) or not target.strip():
            raise ValueError("queue target must be a non-empty string")
        if not isinstance(payload, dict):
            raise ValueError("queue payload must be an object")
        with self._lock, self._locked():
            self._reload_locked()
            kept = [i for i in self.items
                    if not (i.get("target") == target and i.get("status") == "pending")]
            item = {"id": uuid.uuid4().hex, "target": target,
                    "payload": copy.deepcopy(payload), "status": "pending"}
            kept.append(item)
            kept = self._pruned(kept)
            if len(kept) > PENDING_QUEUE_MAX_ITEMS:
                raise ValueError(
                    "pending queue is full "
                    f"({PENDING_QUEUE_MAX_ITEMS} items); refusing "
                    "to enqueue rather than truncating")
            self._save(kept)  # disk first, then commit memory
            self.items = kept
            return copy.deepcopy(item)

    def pending(self, target: Optional[str] = None) -> list[dict[str, Any]]:
        with self._lock, self._locked():
            self._reload_locked()
            return copy.deepcopy([
                item for item in self.items
                if item.get("status") == "pending"
                and (target is None or item.get("target") == target)])

    def mark_done(self, item_id: str) -> bool:
        with self._lock, self._locked():
            self._reload_locked()
            new_items = copy.deepcopy(self.items)
            for item in new_items:
                if item.get("id") == item_id and item.get("status") == "pending":
                    item["status"] = "done"
                    new_items = self._pruned(new_items)
                    self._save(new_items)  # disk first
                    self.items = new_items
                    return True
            return False

    def __len__(self) -> int:
        with self._lock, self._locked():
            self._reload_locked()
            return len(self.items)
