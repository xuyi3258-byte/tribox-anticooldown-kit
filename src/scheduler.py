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

import json
import os
import tempfile
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable, Optional, Sequence

__all__ = [
    "phase_offsets",
    "generate_rotation",
    "generate_pool_rotation",
    "eff_duty_minutes",
    "safe_window_minutes",
    "should_pad_handover",
    "may_touch",
    "refresh_plan",
    "RefreshEpoch",
    "FencingArbiter",
    "PendingQueue",
]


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
    """Per-machine phase offset: ``index * shift_minutes / N``.

    Spreading phases evenly over one shift is what keeps continuous-run
    clocks (and therefore cooldown instants) from aligning.
    """
    ids = _check_ids(machine_ids)
    if shift_minutes <= 0:
        raise ValueError("shift_minutes must be positive")
    step = shift_minutes / len(ids)
    return {mid: i * step for i, mid in enumerate(ids)}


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
    if shift_minutes <= 0:
        raise ValueError("shift_minutes must be positive")
    if rounds < 1:
        raise ValueError("rounds must be >= 1")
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
    if shift_minutes <= 0 or run_cap_minutes <= 0:
        raise ValueError("shift and run cap must be positive")
    if pad_minutes < 0:
        raise ValueError("pad_minutes must be >= 0")
    return max(0.0, min(float(shift_minutes), float(run_cap_minutes) - float(pad_minutes)))


def safe_window_minutes(shift_minutes: float, pad_minutes: float = 45.0) -> float:
    """Middle-of-shift window where a coordinator may safely do heavy
    work (refreshes, backups): ``shift - 2 * pad``.

    This is the tight constraint at N=2: a 180-minute shift with a
    45-minute guard on each side leaves only 90 safe minutes, which
    conflicts with hourly jobs -- hence refresh delegation below.
    """
    return max(0.0, float(shift_minutes) - 2.0 * float(pad_minutes))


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
    if coordinator_state not in ("running", "suspended"):
        return False
    if eff_duty <= 2.0 * guard_minutes:
        return False
    return guard_minutes <= minutes_into_shift <= eff_duty - guard_minutes


def should_pad_handover(
    run_minutes: float,
    run_cap_minutes: float,
    pad_minutes: float = 15.0,
) -> bool:
    """True when the duty machine must hand over now to beat its cap."""
    return run_minutes >= run_cap_minutes - pad_minutes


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
    if is_duty:
        if minutes_into_shift is None or eff_duty is None:
            return False
        return 0.0 <= minutes_into_shift <= eff_duty
    if minutes_until_own_shift is None:
        return False
    return 0.0 <= minutes_until_own_shift <= prewarm_minutes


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
    _ran: set[tuple[int, str]] = field(default_factory=set)

    def begin_shift(self, owner: str) -> int:
        self.current_epoch += 1
        self.owner = owner
        return self.current_epoch

    def should_run(self, machine_id: str, epoch: int, job: str) -> bool:
        if epoch != self.current_epoch or machine_id != self.owner:
            return False
        return (epoch, job) not in self._ran

    def mark_ran(self, machine_id: str, epoch: int, job: str) -> bool:
        if not self.should_run(machine_id, epoch, job):
            return False
        self._ran.add((epoch, job))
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

    def __init__(self, max_fence: int = 1_000_000_000) -> None:
        if max_fence < 1:
            raise ValueError("max_fence must be positive")
        self.max_fence = max_fence
        self.current_token = 0
        self.current_holder: Optional[str] = None

    def issue(self, holder: str) -> int:
        if self.current_token >= self.max_fence:
            raise RuntimeError("fencing token space exhausted; rotate the fleet epoch manually")
        self.current_token += 1
        self.current_holder = holder
        return self.current_token

    def accept(self, holder: str, token: int) -> bool:
        """True only for the current holder presenting the current token."""
        if not isinstance(token, int) or token < 1 or token > self.max_fence:
            return False
        return token == self.current_token and holder == self.current_holder

    def observe(self, holder: str, token: int) -> bool:
        """Adopt a strictly newer token seen from a peer; reject stale
        or out-of-range tokens without changing state."""
        if not isinstance(token, int) or token <= self.current_token or token > self.max_fence:
            return False
        self.current_token = token
        self.current_holder = holder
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

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.items: list[dict[str, Any]] = []
        self.isolated_corrupt_path: Optional[Path] = None
        self._load()

    # -- persistence ---------------------------------------------------
    def _load(self) -> None:
        if not self.path.exists():
            return
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            if not isinstance(data, list) or not all(isinstance(x, dict) for x in data):
                raise ValueError("queue file is not a list of objects")
            self.items = data
        except (ValueError, UnicodeDecodeError, OSError):
            isolated = self.path.with_name(
                f"{self.path.name}.corrupt.{uuid.uuid4().hex[:12]}"
            )
            try:
                os.replace(self.path, isolated)
                self.isolated_corrupt_path = isolated
            except OSError:
                self.isolated_corrupt_path = None
            self.items = []

    def _save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = json.dumps(self.items, ensure_ascii=False, indent=2)
        fd, tmp_name = tempfile.mkstemp(
            dir=str(self.path.parent),
            prefix=f".{self.path.name}.",
            suffix=f".{uuid.uuid4().hex}.tmp",
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(payload)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_name, self.path)
        except BaseException:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise
        # fsync the directory so the rename itself is durable.
        dir_fd = os.open(str(self.path.parent), os.O_DIRECTORY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)

    # -- queue operations ----------------------------------------------
    def enqueue(self, target: str, payload: dict[str, Any]) -> dict[str, Any]:
        """Add an item for ``target``, superseding that target's
        still-pending items only.  Returns the stored item."""
        kept: list[dict[str, Any]] = []
        for item in self.items:
            if item.get("target") == target and item.get("status") == "pending":
                continue  # superseded
            kept.append(item)
        item = {
            "id": uuid.uuid4().hex,
            "target": target,
            "payload": payload,
            "status": "pending",
        }
        kept.append(item)
        self.items = kept
        self._save()
        return item

    def pending(self, target: Optional[str] = None) -> list[dict[str, Any]]:
        return [
            item
            for item in self.items
            if item.get("status") == "pending"
            and (target is None or item.get("target") == target)
        ]

    def mark_done(self, item_id: str) -> bool:
        for item in self.items:
            if item.get("id") == item_id and item.get("status") == "pending":
                item["status"] = "done"
                self._save()
                return True
        return False

    def __len__(self) -> int:
        return len(self.items)
