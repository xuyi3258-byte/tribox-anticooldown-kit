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
import fcntl
import math
import re
import json
import os
import threading
import tempfile
import uuid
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
    "should_pad_handover",
    "may_touch",
    "refresh_plan",
    "RefreshEpoch",
    "FencingArbiter",
    "PendingQueue",
]


# ---------------------------------------------------------------------------
# Validation helpers / unified config
# ---------------------------------------------------------------------------

def _finite(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError(f"{name} must be a finite number")
    return float(value)


def _pos_int(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be a positive integer")
    return value


@contextlib.contextmanager
def _file_lock(path: Path):
    """Cross-process POSIX flock on a sibling lockfile."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(path) + ".lock", os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)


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


def coordinator_deploy_window(
    minutes_into_shift: float,
    eff_duty: float,
    *,
    guard_minutes: float = 45.0,
    coordinator_state: Optional[str] = None,
    api_ok: bool = True,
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
    """
    if not api_ok:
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

    Resuming a machine on schedule is a separate, explicit keeper
    action -- it is not a "touch" and does not go through this gate.
    """
    if not api_ok:
        return False
    if state != "running":
        return False
    for _v in (minutes_into_shift, eff_duty, minutes_until_own_shift, prewarm_minutes):
        if _v is not None and (isinstance(_v, bool) or not isinstance(_v, (int, float))
                               or not math.isfinite(_v)):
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


def _atomic_write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=str(path.parent), prefix=f".{path.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, indent=2)
            fh.flush(); os.fsync(fh.fileno())
        os.replace(tmp_name, path)
    except BaseException:
        try: os.unlink(tmp_name)
        except OSError: pass
        raise
    dir_fd = os.open(str(path.parent), os.O_DIRECTORY)
    try: os.fsync(dir_fd)
    finally: os.close(dir_fd)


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

    def __post_init__(self) -> None:
        # Restart must not re-run a refresh: restore epoch/owner/ran-set
        # when a state path is configured.  Corrupt state raises instead
        # of silently resetting to epoch 0 (which would double-run).
        if isinstance(self.current_epoch, bool) or not isinstance(self.current_epoch, int) or self.current_epoch < 0:
            raise ValueError("current_epoch must be a non-negative integer")
        if self.state_path and Path(self.state_path).exists():
            data = json.loads(Path(self.state_path).read_text(encoding="utf-8"))
            epoch = data["current_epoch"]
            if isinstance(epoch, bool) or not isinstance(epoch, int) or epoch < 0:
                raise ValueError("corrupt epoch state; refusing to reset")
            self.current_epoch = epoch
            self.owner = data.get("owner")
            self._ran = set()
            for e, j in data.get("ran", []):
                if isinstance(e, bool) or not isinstance(e, int) or e < 0:
                    raise ValueError("corrupt epoch state; refusing to reset")
                self._ran.add((e, str(j)))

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
        if self.state_path and Path(self.state_path).exists():
            fresh = RefreshEpoch(state_path=self.state_path)
            if fresh.current_epoch >= self.current_epoch:
                self.current_epoch, self.owner, self._ran = (
                    fresh.current_epoch, fresh.owner, fresh._ran)

    def begin_shift(self, owner: str) -> int:
        if not isinstance(owner, str) or not owner.strip():
            raise ValueError("owner must be a non-empty string")
        with self._lock, self._flock():
            self._reload_locked()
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
    """

    def __init__(self, max_fence: int = 1_000_000_000,
                 state_path: str | Path | None = None) -> None:
        if isinstance(max_fence, bool) or not isinstance(max_fence, int) or max_fence < 1:
            raise ValueError("max_fence must be a positive integer")
        self.max_fence = max_fence
        self.current_token = 0
        self.current_holder: Optional[str] = None
        # Persistence is what makes fencing survive a keeper restart:
        # without it a restarted arbiter re-issues token 1 and a stale
        # coordinator holding the old token 1 is accepted again.
        self.state_path = Path(state_path) if state_path else None
        self._lock = threading.RLock()
        if self.state_path:
            with self._locked():
                self._reload_locked()

    def _locked(self):
        return _file_lock(self.state_path) if self.state_path else contextlib.nullcontext()

    def _reload_locked(self) -> None:
        if not self.state_path or not self.state_path.exists():
            return
        data = json.loads(self.state_path.read_text(encoding="utf-8"))
        token = data.get("current_token")
        if isinstance(token, bool) or not isinstance(token, int) or not 0 <= token <= self.max_fence:
            raise ValueError("corrupt fencing state; refusing to reset token")
        if token > self.current_token:
            self.current_token = token
            self.current_holder = data.get("current_holder")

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

    def issue(self, holder: str) -> int:
        with self._lock, self._locked():
            self._reload_locked()
            if self.current_token >= self.max_fence:
                raise RuntimeError("fencing token space exhausted; rotate the fleet epoch manually")
            new_token = self.current_token + 1
            self._persist_locked(new_token, holder)  # disk first
            self.current_token, self.current_holder = new_token, holder
            return new_token

    def accept(self, holder: str, token: int) -> bool:
        """True only for the current holder presenting the current token."""
        if isinstance(token, bool) or not isinstance(token, int) or token < 1 or token > self.max_fence:
            return False
        with self._lock, self._locked():
            self._reload_locked()
            return token == self.current_token and holder == self.current_holder

    def observe(self, holder: str, token: int) -> bool:
        """Adopt a strictly newer token seen from a peer; reject stale
        or out-of-range tokens without changing state."""
        if isinstance(token, bool) or not isinstance(token, int) or token < 1 or token > self.max_fence:
            return False
        with self._lock, self._locked():
            self._reload_locked()
            if token <= self.current_token:
                return False
            self._persist_locked(token, holder)  # disk first
            self.current_token, self.current_holder = token, holder
            return True


# ---------------------------------------------------------------------------
# Pending deployment queue
# ---------------------------------------------------------------------------

class PendingQueue:
    """Durable queue of pending deployments / commands.

    Semantics that matter under failure:
    * Enqueueing for a target supersedes only that target's pending
      items; other targets are untouched.
    * The queue is never truncated to a max length -- silently dropping
      the oldest pending item loses a deployment.  (Bound it by
      alerting on length, not by discarding.)
    * Writes are atomic: unique temp file in the same directory,
      ``fsync`` the file, ``os.replace``, ``fsync`` the directory.
    * A corrupt queue file is isolated (renamed aside) and the queue
      restarts empty, instead of crashing the keeper or being silently
      overwritten -- the isolated file stays available for forensics.
    """

    def __init__(self, path: str | Path, keep_done: int = 100) -> None:
        if isinstance(keep_done, bool) or not isinstance(keep_done, int) or keep_done < 0:
            raise ValueError("keep_done must be a non-negative integer")
        self.keep_done = keep_done
        self._lock = threading.RLock()
        self.path = Path(path)
        self.items: list[dict[str, Any]] = []
        self.isolated_corrupt_path: Optional[Path] = None
        with self._lock, self._locked():
            self._load()

    # -- persistence ---------------------------------------------------
    def _load(self) -> None:
        if not self.path.exists():
            self.items = []  # missing file = empty queue, no ghost items
            return
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            if not isinstance(data, list) or not all(isinstance(x, dict) for x in data):
                raise ValueError("queue file is not a list of objects")
            self.items = data
        except (ValueError, UnicodeDecodeError):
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
