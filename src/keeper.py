"""Fail-Closed keeper skeleton.

The keeper is the only component allowed to start / resume / suspend
machines.  Its prime directive:

    If the platform API answer is unknown (``api_ok`` is False, the
    call raised, or the payload is malformed), do nothing.

Fail-Open ("API failed, assume it is asleep, resume something") is how
two machines end up awake with aligned run clocks and cool down
together.  Fail-Closed costs availability in the worst case -- a
handover may be delayed until the API recovers -- but it never
*creates* a simultaneous-cooldown accident.  That trade is deliberate;
see the README safety section.

This is a skeleton: ``PlatformClient`` is an interface placeholder.
Implement it against your provider's API, reading credentials from
environment variables only -- never from config files or code.  An
InstaBox-shaped example lives in ``examples/instabox_adapter.py``
(including ``MultiAccountAdapter`` for the usual one-account-per-
machine free-tier shape, routed by an explicit machine -> account
mapping with cross-account calls rejected); verify its
endpoints/fields against your provider's current docs, read-only
first, and shadow-run before trusting it with real machines.
"""

from __future__ import annotations

import contextlib
import json
import math
import sys
import threading
import time
import uuid
from pathlib import Path
from dataclasses import dataclass, field
from typing import Any, Optional, Protocol

try:  # package import (src.keeper) or flat layout (core bundle)
    from .scheduler import (FencingArbiter, _atomic_write_json, _file_lock,
                            _is_finite_number, _resolve_state_path, may_touch)
except ImportError:  # run from src/ or flat: scheduler sits beside keeper
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from scheduler import (FencingArbiter, _atomic_write_json, _file_lock,
                           _is_finite_number, _resolve_state_path, may_touch)


# Anti-poisoning caps for persisted keeper state.  Sequence counters
# (heartbeat seq / keeper tick_seq / pending seq) above this are
# corrupt/forged, not a long-lived deployment: at one tick per
# second 1e9 is ~31 years.  Adopting a larger value would poison
# every later comparison, so it is an explicit corrupt-state error
# wherever a counter is loaded -- never silently clamped down
# (clamping a floor is what replays already-executed work).
MAX_SEQ_COUNTER = 1_000_000_000
MAX_FENCE_COUNTER = 1_000_000_000
# Executed-tick ledger capacity.  Retention is 7 days; at a 60 s
# tick that is 10,080 ticks, so the old 1,000-entry cap silently
# evicted ticks after ~16.7 h and an ancient tick id became
# re-executable long before its retention expired (capacity
# inversion).  16,384 covers a 60 s tick for the full 7 days with
# headroom, and _pruned_ticks additionally byte-bounds the ledger
# so long tick ids cannot bloat the state file without bound.
MAX_EXECUTED_TICKS = 16_384
EXECUTED_TICK_RETENTION_SECONDS = 7 * 24 * 3600
EXECUTED_TICKS_MAX_BYTES = 768 * 1024
# Retired boot ids remembered per machine (replay guard).  Rolling
# past this in the writer forgets the oldest boot; a persisted list
# LONGER than this is rejected as corrupt, not silently truncated
# (truncation drops the oldest retired boot and re-admits replay).
MAX_RETIRED_BOOTS = 64
MAX_TICK_ID_CHARS = 256
# Persisted wall timestamps further than this into the future are
# poison (clock step / forged floor): rejected as corrupt rather
# than clamped down.  Fix the clock/state explicitly; never
# silently reset.
MAX_FUTURE_SKEW_SECONDS = 300.0
_KNOWN_STATES = ("running", "suspended", "cooldown", "down")


class PlatformClient(Protocol):
    """Interface placeholder for a cloud-machine provider API.

    Implementations must raise (or return ``api_ok=False`` upstream) on
    any transport / auth / parse failure.  Returning a guessed state
    is a bug: the keeper treats "unknown" as "touch nothing".
    """

    def get_state(self, machine_id: str) -> str:
        """Return one of: running / suspended / cooldown / down."""
        ...

    def resume(self, machine_id: str) -> None:
        ...

    def suspend(self, machine_id: str) -> None:
        ...

    def start(self, machine_id: str) -> None:
        ...


@dataclass
class Heartbeat:
    """Anti-fake-alive heartbeat.

    A stale file or a replayed timestamp must not count as "alive".
    Freshness requires all of: same boot id, a strictly advancing
    sequence number, an advancing monotonic clock, and a wall-clock
    age within bounds.  A machine that rebooted gets a new boot id,
    which resets sequence expectations explicitly instead of looking
    like a replay.
    """

    machine_id: str
    boot_id: str
    seq: int
    monotonic_ts: float
    wall_ts: float
    fence_token: int = 0
    state: str = "running"

    @classmethod
    def new(cls, machine_id: str, fence_token: int = 0) -> "Heartbeat":
        return cls(
            machine_id=machine_id,
            boot_id=uuid.uuid4().hex,
            seq=0,
            monotonic_ts=time.monotonic(),
            wall_ts=time.time(),
            fence_token=fence_token,
        )

    def advance(self) -> "Heartbeat":
        return Heartbeat(
            machine_id=self.machine_id,
            boot_id=self.boot_id,
            seq=self.seq + 1,
            monotonic_ts=time.monotonic(),
            wall_ts=time.time(),
            fence_token=self.fence_token,
            state=self.state,
        )


def heartbeat_is_fresh(
    previous: Optional[Heartbeat],
    current: Heartbeat,
    *,
    now_wall: Optional[float] = None,
    max_age_seconds: float = 180.0,
    clock_skew_seconds: float = 5.0,
    retired_boot_ids: frozenset = frozenset(),
) -> bool:
    if isinstance(current.seq, bool) or not isinstance(current.seq, int) or current.seq < 0:
        return False
    now = time.time() if now_wall is None else now_wall
    # Small clock skew is normal; a heartbeat a few seconds "from the
    # future" is not a replay.  Beyond the tolerance it is rejected.
    if not (-clock_skew_seconds <= now - current.wall_ts <= max_age_seconds):
        return False
    if current.boot_id in retired_boot_ids:
        return False  # replay from a boot already superseded by a reboot
    if previous is None:
        return True
    if current.boot_id != previous.boot_id:
        # Reboot: sequence comparison across boots is invalid, but a
        # delayed packet from an OLD boot must not retire the new
        # one -- require wall-clock order (within skew tolerance).
        return current.wall_ts >= previous.wall_ts - clock_skew_seconds
    return (
        current.seq > previous.seq
        and current.monotonic_ts > previous.monotonic_ts
        and current.wall_ts >= previous.wall_ts - clock_skew_seconds
    )


@dataclass
class KeeperDecision:
    action: str  # none / resume / suspend / probe
    machine_id: Optional[str]
    reason: str


@dataclass
class Keeper:
    """Minimal Fail-Closed decision loop (one tick = one decision set).

    ``plan`` is pure: it takes observed states plus ``api_ok`` and
    returns decisions without executing them, so it is unit-testable
    and can be run in shadow mode ("log what you would do") before
    being trusted with real machines.  ``execute`` is the only place
    that calls the platform client, and it re-checks ``api_ok``.
    """

    client: PlatformClient
    prewarm_minutes: float = 5.0
    # Restart persistence: heartbeats + executed-tick ledger survive a
    # keeper restart, so a replayed heartbeat / re-run tick after a
    # crash is recognised instead of re-executed.  Corrupt state
    # raises (fail-closed) rather than silently resetting.
    state_path: Optional[str] = None
    holder_id: str = "keeper"
    arbiter: Optional[FencingArbiter] = None
    fence_token: Optional[int] = None
    _last_heartbeat: dict[str, Heartbeat] = field(default_factory=dict)
    # tick_id -> executed-at wall time; pruned by age (7 days) and a
    # hard cap, so an ancient tick id cannot silently become
    # re-executable while the ledger stays bounded.  Tick ids should
    # still embed a date/sequence (see execute docstring).
    _executed_ticks: dict[str, float] = field(default_factory=dict)
    _tick_seq: int = 0
    _pending_intent: Optional[dict] = None
    _retired_boots: dict[str, list[str]] = field(default_factory=dict)
    _lock: threading.RLock = field(default_factory=threading.RLock, repr=False)

    def __post_init__(self) -> None:
        if self.state_path:
            # Alias-safe like the other state files: symlink/``..``
            # spellings share one file+lock; a dangling symlink is
            # refused instead of silently resetting the ledger.
            self.state_path = str(_resolve_state_path(
                self.state_path, label="keeper"))
        with self._lock, self._flock():
            self._load_from_disk()

    def _load_from_disk(self) -> None:
        """Reload persisted state.  MUST be called under _flock before
        every read-modify-write: two keeper processes sharing a
        state_path (overlapping cron, rolling restart) otherwise
        re-execute finished ticks, accept replayed heartbeats and
        overwrite each other's ledgers from stale memory.

        Normalisation is strict, never silently repairing: counters
        above their caps, future wall timestamps (past the skew
        allowance), over-long retired-boot lists and malformed
        fields are corrupt state (ValueError, Fail-Closed), not
        values to clamp/truncate -- clamping a floor down is what
        replays already-executed work, and truncating retired boots
        re-admits their replay.  The one trim is the executed-tick
        ledger capacity (newest kept): refusing to load a full
        ledger would lock the keeper out entirely, and retention is
        still age+capacity+byte bounded on every write.
        """
        if not self.state_path or not Path(self.state_path).exists():
            return
        data = json.loads(Path(self.state_path).read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError("corrupt keeper state; expected JSON object")
        moment = time.time()
        fence_cap = (self.arbiter.max_fence if self.arbiter is not None
                     else MAX_FENCE_COUNTER)
        hbs = data.get("heartbeats", {})
        if not isinstance(hbs, dict):
            raise ValueError("corrupt keeper state; heartbeats must be object")
        heartbeats = {}
        for mid, hb in hbs.items():
            if (not isinstance(mid, str) or not mid or len(mid) > 128
                    or not isinstance(hb, dict)):
                raise ValueError("corrupt keeper state; heartbeat must be object")
            seq, fence = hb.get("seq"), hb.get("fence_token", 0)
            if (hb.get("machine_id") != mid
                    or not isinstance(hb.get("boot_id"), str)
                    or not hb.get("boot_id") or len(hb["boot_id"]) > 256
                    or isinstance(seq, bool) or not isinstance(seq, int)
                    or seq < 0 or seq > MAX_SEQ_COUNTER
                    or not _is_finite_number(hb.get("monotonic_ts"))
                    or hb["monotonic_ts"] < 0
                    or not _is_finite_number(hb.get("wall_ts"))
                    or hb["wall_ts"] < 0
                    or hb["wall_ts"] > moment + MAX_FUTURE_SKEW_SECONDS
                    or isinstance(fence, bool) or not isinstance(fence, int)
                    or fence < 0 or fence > fence_cap
                    or hb.get("state", "running") not in _KNOWN_STATES):
                # A persisted fence/seq above the cap or a future
                # wall_ts is corrupt/forged: adopting it would
                # poison the slot so every legitimate later
                # heartbeat looks stale.
                raise ValueError(
                    f"corrupt keeper state; bad heartbeat {mid!r}")
            try:
                heartbeats[mid] = Heartbeat(**hb)
            except TypeError as exc:
                raise ValueError(
                    f"corrupt keeper state; bad heartbeat {mid!r}") from exc
        raw_ticks = data.get("executed_ticks", {})
        if isinstance(raw_ticks, list):  # legacy format
            if any(not isinstance(x, str) or not x
                   or len(x) > MAX_TICK_ID_CHARS for x in raw_ticks):
                raise ValueError("corrupt keeper state; bad executed_ticks")
            raw_ticks = {x: moment for x in raw_ticks}
        if not isinstance(raw_ticks, dict):
            raise ValueError("corrupt keeper state; executed_ticks must be object")
        executed = {}
        for tick_id, at in raw_ticks.items():
            if (not isinstance(tick_id, str) or not tick_id
                    or len(tick_id) > MAX_TICK_ID_CHARS
                    or not _is_finite_number(at) or at < 0
                    or at > moment + MAX_FUTURE_SKEW_SECONDS):
                # A future ledger timestamp is a poisoned floor:
                # adopting it evicts real entries by capacity and
                # never ages out.  Reject, never clamp down.
                raise ValueError(
                    "corrupt keeper state; bad executed_ticks entry")
            executed[tick_id] = float(at)
        if len(executed) > MAX_EXECUTED_TICKS:
            executed = dict(sorted(
                executed.items(), key=lambda kv: kv[1])
                [-MAX_EXECUTED_TICKS:])
        tick_seq = data.get("tick_seq", 0)
        if (isinstance(tick_seq, bool) or not isinstance(tick_seq, int)
                or tick_seq < 0 or tick_seq > MAX_SEQ_COUNTER):
            raise ValueError(
                "corrupt keeper state; tick_seq must be an int in "
                f"[0, {MAX_SEQ_COUNTER}] (above the seq counter cap "
                "is corrupt/forged, refusing to adopt it)")
        retired_raw = data.get("retired_boots", {})
        if not isinstance(retired_raw, dict):
            raise ValueError("corrupt keeper state; retired_boots must be object")
        retired = {}
        for mid, boots in retired_raw.items():
            if (not isinstance(mid, str) or not mid or len(mid) > 128
                    or not isinstance(boots, list)
                    or len(boots) > MAX_RETIRED_BOOTS
                    or len(set(boots)) != len(boots)
                    or any(not isinstance(b, str) or not b
                           or len(b) > 256 for b in boots)):
                # Over-cap is REJECTED, not silently truncated:
                # truncating drops the oldest retired boot and
                # re-admits its replay.  Legitimate writers cap
                # at MAX_RETIRED_BOOTS themselves.
                raise ValueError("corrupt keeper state; bad retired_boots")
            retired[mid] = list(boots)
        pending = data.get("pending_intent")
        if pending is not None:
            if not isinstance(pending, dict):
                raise ValueError(
                    "corrupt keeper state; pending_intent must be object/null")
            acts = pending.get("actions")
            seq, at = pending.get("seq", 0), pending.get("at", 0)
            if (not isinstance(pending.get("tick_id"), str)
                    or not pending.get("tick_id")
                    or len(pending["tick_id"]) > MAX_TICK_ID_CHARS
                    or isinstance(seq, bool) or not isinstance(seq, int)
                    or seq < 0 or seq > MAX_SEQ_COUNTER
                    or not _is_finite_number(at) or at < 0
                    or at > moment + MAX_FUTURE_SKEW_SECONDS
                    or not isinstance(acts, list)
                    or any(not isinstance(a, (list, tuple)) or len(a) != 3
                           for a in acts)):
                raise ValueError("corrupt keeper state; bad pending_intent")
            # Rebuilt from exactly its schema fields: unknown keys
            # are stripped, never retained/re-persisted.
            pending = {
                "tick_id": pending["tick_id"], "seq": seq,
                "actions": [[a[0], a[1], a[2]] for a in acts],
                "at": float(at)}
        # Commit only after every field validated.
        self._last_heartbeat = heartbeats
        self._executed_ticks = executed
        self._tick_seq = tick_seq
        self._pending_intent = pending
        self._retired_boots = retired

    @staticmethod
    def _pruned_ticks(ticks: dict, *, now: float | None = None) -> dict:
        """Age (7 d) + capacity (16,384) + byte-bounded ledger prune.

        Capacity must cover the retention at a realistic tick rate
        (see MAX_EXECUTED_TICKS); the byte bound keeps long tick ids
        from bloating the state file.  Future timestamps past the
        skew allowance are dropped here only for in-memory callers
        -- on-disk future entries are corrupt and rejected in load.
        """
        moment = time.time() if now is None else now
        cutoff = moment - EXECUTED_TICK_RETENTION_SECONDS
        kept = {k2: v for k2, v in ticks.items()
                if _is_finite_number(v)
                and cutoff <= v <= moment + MAX_FUTURE_SKEW_SECONDS}
        if (len(kept) <= MAX_EXECUTED_TICKS
                and sum(len(k2) + 32 for k2 in kept)
                <= EXECUTED_TICKS_MAX_BYTES):
            return kept
        ordered = sorted(kept.items(), key=lambda kv: kv[1])
        ordered = ordered[-MAX_EXECUTED_TICKS:]
        total = sum(len(k2) + 32 for k2, _ in ordered)
        drop = 0
        while total > EXECUTED_TICKS_MAX_BYTES and drop < len(ordered):
            total -= len(ordered[drop][0]) + 32
            drop += 1
        return dict(ordered[drop:])

    def _state_payload(self, *, heartbeats=None, executed=None, tick_seq=None,
                       pending="__keep__", retired=None) -> dict:
        return {
            "heartbeats": {m: vars(h) for m, h in
                           (self._last_heartbeat if heartbeats is None else heartbeats).items()},
            "executed_ticks": self._pruned_ticks(
                self._executed_ticks if executed is None else executed),
            "tick_seq": self._tick_seq if tick_seq is None else tick_seq,
            "pending_intent": self._pending_intent if pending == "__keep__" else pending,
            "retired_boots": self._retired_boots if retired is None else retired,
        }

    def _persist(self, payload: Optional[dict] = None) -> None:
        # Prune even without a state_path: a long-lived in-memory
        # keeper must not grow the tick ledger without bound.
        self._executed_ticks = self._pruned_ticks(self._executed_ticks)
        if not self.state_path:
            return
        _atomic_write_json(Path(self.state_path),
                           payload if payload is not None else self._state_payload())

    def _flock(self):
        return _file_lock(Path(self.state_path)) if self.state_path else contextlib.nullcontext()

    def plan(
        self,
        *,
        api_ok: bool,
        states: dict[str, Optional[str]],
        duty_id: str,
        next_duty_id: Optional[str],
        minutes_into_shift: float,
        eff_duty: float,
        minutes_until_handover: float,
        prev_duty_id: Optional[str] = None,
        minutes_since_handover: Optional[float] = None,
        suspend_after_minutes: float = 5.0,
        states_age_seconds: Optional[float] = None,
        max_states_age_seconds: float = 300.0,
    ) -> list[KeeperDecision]:
        # states_age_seconds: age of the ``states`` snapshot.  When
        # supplied and past max_states_age_seconds the probe gate
        # (may_touch) fails closed -- the duty machine may have
        # suspended since the snapshot.  None = caller owns
        # freshness (legacy contract).
        if api_ok is not True:
            return [KeeperDecision("none", None, "api_unknown_fail_closed")]
        # Fail-Closed on malformed inputs instead of crashing the
        # tick (TypeError on None/NaN comparisons) or acting on them.
        _nums = [minutes_into_shift, eff_duty, minutes_until_handover,
                 suspend_after_minutes, self.prewarm_minutes]
        if minutes_since_handover is not None:
            _nums.append(minutes_since_handover)
        if (not isinstance(duty_id, str) or not duty_id
                or not isinstance(states, dict)
                or any(not _is_finite_number(v) for v in _nums)):
            return [KeeperDecision("none", None, "invalid_input_fail_closed")]

        decisions: list[KeeperDecision] = []
        duty_state = states.get(duty_id)
        if next_duty_id == duty_id:
            next_duty_id = None  # config guard: duty is not its own cover

        # Probe the duty machine only inside its effective-duty window.
        if may_touch(
            duty_state,
            api_ok=api_ok,
            is_duty=True,
            minutes_into_shift=minutes_into_shift,
            eff_duty=eff_duty,
            state_age_seconds=states_age_seconds,
            max_state_age_seconds=max_states_age_seconds,
        ):
            decisions.append(KeeperDecision("probe", duty_id, "duty_in_eff_window"))

        # Scheduled prewarm resume of the next duty is an explicit
        # action, not a probe.  Only inside the prewarm window, and
        # only if it is known to be suspended (never guess).
        if (
            next_duty_id is not None
            and 0.0 <= minutes_until_handover <= self.prewarm_minutes
            and states.get(next_duty_id) == "suspended"
        ):
            decisions.append(
                KeeperDecision("resume", next_duty_id, "scheduled_prewarm")
            )

        # If the duty machine is known down/cooldown and no handover is
        # imminent, resume the next duty as emergency cover.  Unknown
        # state (None) does not trigger this: Fail-Closed.
        if duty_state in ("down", "cooldown") and next_duty_id is not None:
            if states.get(next_duty_id) == "suspended":
                decisions.append(
                    KeeperDecision("resume", next_duty_id, "duty_unavailable_cover")
                )

        # Cold start / liveness: the duty machine itself is known
        # suspended (fresh deployment, cooldown just ended, idle-paused)
        # and nobody else is running.  Resuming the *duty* machine is
        # not touching a resting machine -- without this, a missed
        # prewarm window (e.g. API outage) leaves every machine
        # suspended and plan() returns "none" forever.
        next_state = states.get(next_duty_id) if next_duty_id else None
        # Fail-Closed cold start: ONLY when the next duty is known
        # non-running (or absent) AND no other machine is running
        # AND no state is unknown.  An unknown next/other state must
        # not be read as "nobody is serving".
        others_known_idle = all(
            st in ("suspended", "cooldown", "down")
            for mid, st in states.items() if mid != duty_id)
        # Never wake two machines in one tick: if prewarm/cover
        # already resumes the next duty, cold-starting the duty too
        # aligns both run clocks -- the accident this kit prevents.
        already_waking = any(d.action in ("resume", "start") for d in decisions)
        if (not already_waking and duty_state == "suspended" and others_known_idle
                and (next_duty_id is None
                     or next_state in ("suspended", "cooldown", "down"))):
            decisions.append(
                KeeperDecision("resume", duty_id, "duty_suspended_cold_start")
            )
        # Duty known down and nobody running/unknown: start the duty
        # machine itself (provider "start" for a stopped machine).
        if (not already_waking and duty_state == "down" and others_known_idle
                and (next_duty_id is None
                     or next_state in ("suspended", "cooldown", "down"))):
            decisions.append(
                KeeperDecision("start", duty_id, "duty_down_cold_start")
            )

        # Late prewarm: handover time already passed (window missed
        # during an API outage) but duty is still running and next is
        # known suspended.  Resume next now instead of waiting for
        # duty to hit its cap and cool down.
        if (
            next_duty_id is not None
            and minutes_until_handover < 0.0
            and duty_state == "running"
            and next_state == "suspended"
        ):
            decisions.append(
                KeeperDecision("resume", next_duty_id, "late_prewarm_missed_window")
            )

        # Post-handover suspend: the outgoing duty must be actively
        # suspended a few minutes after handover, or it keeps its run
        # clock accumulating ("fake sleep") and aligns with the new
        # duty.  Only the known-running previous duty, never a resting
        # machine, and never the current duty.  With a 2-machine service
        # pool the previous duty IS the next duty: suspend it anyway
        # (prewarm will resume it), unless its prewarm window is near.
        if (
            prev_duty_id is not None
            and prev_duty_id != duty_id
            and minutes_since_handover is not None
            and minutes_since_handover >= suspend_after_minutes
            and minutes_until_handover > self.prewarm_minutes
            and states.get(prev_duty_id) == "running"
        ):
            if duty_state == "running":
                decisions.append(
                    KeeperDecision("suspend", prev_duty_id, "post_handover_suspend")
                )
            else:
                # Never suspend the outgoing machine before the new
                # duty is confirmed running: that can leave ZERO
                # machines serving.  Surface it instead of acting.
                decisions.append(KeeperDecision(
                    "none", prev_duty_id,
                    "post_handover_suspend_skipped_duty_not_running"))

        # Deliberately absent: probing, resuming or suspending resting
        # machines.  Resting machines are left alone to idle-pause.
        # Dedupe: prewarm + cover + late-prewarm can all ask to resume
        # the same machine in one tick; executing it 2-3 times is
        # wasteful and, on providers without idempotency, unsafe.
        seen: set[tuple[str, Optional[str]]] = set()
        unique: list[KeeperDecision] = []
        for d in decisions:
            key = (d.action, d.machine_id)
            if key not in seen:
                seen.add(key); unique.append(d)
        decisions = unique
        if not decisions:
            decisions.append(KeeperDecision("none", None, "nothing_due"))
        return decisions

    def execute(self, decisions: list[KeeperDecision], *, api_ok: bool,
                tick_id: Optional[str] = None) -> list[str]:
        """Execute decisions; refuses everything when ``api_ok`` is False.

        Fencing: when an arbiter is configured, only the current
        holder/token may execute -- a stale keeper that wakes up late
        with an old token executes nothing.  Idempotency: pass a
        stable ``tick_id`` per logical tick; re-running the same tick
        (retry after a crash) is a no-op.  Note the residual
        at-least-once window: a crash after the provider applied an
        action but before the ledger persisted can re-apply it, which
        is why resume/suspend must be state-checked by the caller /
        provider idempotency keys used where available.
        """
        done: list[str] = []
        if tick_id is not None and (not isinstance(tick_id, str)
                                    or tick_id == ""
                                    or len(tick_id) > MAX_TICK_ID_CHARS):
            # An over-long id would be written to the ledger and
            # then rejected as corrupt on the next load -- refuse
            # it here instead of poisoning our own state file.
            raise ValueError(
                "tick_id must be a non-empty string of at most "
                f"{MAX_TICK_ID_CHARS} chars or None")
        if not api_ok:
            return done
        with self._lock, self._flock():
            self._load_from_disk()  # cross-process: never act on stale memory
            if self.arbiter is not None:
                if self.fence_token is None or not self.arbiter.accept(
                        self.holder_id, self.fence_token):
                    return done  # stale coordinator: touch nothing
            if tick_id is not None and tick_id in self._executed_ticks:
                return done
            # An unresolved intent from another tick must never be
            # silently overwritten: the caller must retry THAT tick
            # (recovery re-checks live state) before new work runs.
            if (self._pending_intent
                    and self._pending_intent.get("tick_id") != tick_id
                    and any(d.action in ("resume", "suspend", "start")
                            for d in decisions)):
                # Writes blocked until the crashed tick is retried;
                # probe-only ticks may still run.
                return [f"pending_intent_unresolved:"
                        f"{self._pending_intent.get('tick_id')}"]
            seen: set[tuple[str, Optional[str]]] = set()
            uniq = []
            for d in decisions:
                if (d.action, d.machine_id) not in seen:
                    seen.add((d.action, d.machine_id)); uniq.append(d)
            # Crash-atomicity: persist intent BEFORE any platform
            # call (disk first, then commit memory -- a failed write
            # leaves both untouched).  If we crash after the provider
            # applied an action but before the ledger write, the next
            # run with the same tick_id sees the intent and re-checks
            # live state per action instead of blindly re-applying.
            recovering = bool(tick_id and self._pending_intent
                              and self._pending_intent.get("tick_id") == tick_id)
            if recovering:
                # Replay the STORED intent, not whatever decisions
                # the caller happened to pass on retry.
                uniq = [KeeperDecision(str(a), m, str(r)) for a, m, r
                        in self._pending_intent.get("actions", [])]
            if tick_id is not None and not recovering:
                new_seq = self._tick_seq + 1
                intent = {
                    "tick_id": tick_id, "seq": new_seq,
                    "actions": [[d.action, d.machine_id, d.reason] for d in uniq],
                    "at": time.time()}
                self._persist(self._state_payload(tick_seq=new_seq, pending=intent))
                self._tick_seq, self._pending_intent = new_seq, intent
            for d in uniq:
                if d.machine_id is None or d.action == "none":
                    continue
                # Re-validate fencing before EVERY write: a slow first
                # action may span another coordinator taking a newer
                # token; stale-token writes must stop mid-tick.
                if self.arbiter is not None and d.action in ("resume", "suspend", "start"):
                    if self.fence_token is None or not self.arbiter.accept(
                            self.holder_id, self.fence_token):
                        done.append(f"fenced:{d.action}:{d.machine_id}:{d.reason}")
                        break
                try:
                    if d.action == "probe":
                        state = self.client.get_state(d.machine_id)
                        if state not in ("running", "suspended", "cooldown", "down"):
                            done.append(f"error:probe:{d.machine_id}:{d.reason}")
                        else:
                            done.append(f"probe:{d.machine_id}:{state}:{d.reason}")
                        continue
                    if recovering:
                        # Fail-Closed recovery: skip if already at the
                        # target; replay ONLY from the expected
                        # pre-state; cooldown/unknown/anything else
                        # means the world changed -- do not touch.
                        live = self.client.get_state(d.machine_id)
                        if (d.action in ("resume", "start") and live == "running") or \
                           (d.action == "suspend" and live == "suspended"):
                            done.append(f"already:{d.action}:{d.machine_id}:{d.reason}")
                            continue
                        expected = {"resume": "suspended", "start": "down",
                                    "suspend": "running"}.get(d.action)
                        if live != expected:
                            done.append(
                                f"skip_recover:{d.action}:{d.machine_id}:{live}:{d.reason}")
                            continue
                    if d.action == "resume":
                        self.client.resume(d.machine_id)
                    elif d.action == "suspend":
                        self.client.suspend(d.machine_id)
                    elif d.action == "start":
                        self.client.start(d.machine_id)
                    else:
                        continue
                except Exception:
                    done.append(f"error:{d.action}:{d.machine_id}:{d.reason}")
                    continue
                done.append(f"{d.action}:{d.machine_id}:{d.reason}")
            if tick_id is not None:
                # Partial failure still records the tick (contract):
                # re-applying a half-done tick is worse than skipping.
                new_ticks = dict(self._executed_ticks)
                new_ticks[tick_id] = time.time()
                new_ticks = self._pruned_ticks(new_ticks)
                self._persist(self._state_payload(executed=new_ticks, pending=None))
                self._executed_ticks, self._pending_intent = new_ticks, None
            else:
                self._executed_ticks = self._pruned_ticks(self._executed_ticks)
        return done

    def observe_heartbeat(self, hb: Heartbeat) -> bool:
        # A fence above the arbiter ceiling is corrupt/forged; storing
        # it would poison this machine's slot (every legitimate later
        # heartbeat would look stale by comparison).
        if (not isinstance(hb.machine_id, str) or not hb.machine_id
                or len(hb.machine_id) > 128
                or not isinstance(hb.boot_id, str) or not hb.boot_id
                or len(hb.boot_id) > 256
                # seq above the counter cap would poison the slot
                # (and be rejected as corrupt on the next load).
                or isinstance(hb.seq, bool) or not isinstance(hb.seq, int)
                or hb.seq < 0 or hb.seq > MAX_SEQ_COUNTER
                or not _is_finite_number(hb.wall_ts) or hb.wall_ts < 0
                or not _is_finite_number(hb.monotonic_ts)
                or hb.monotonic_ts < 0
                or hb.state not in _KNOWN_STATES):
            return False
        max_fence = self.arbiter.max_fence if self.arbiter else MAX_FENCE_COUNTER
        if (isinstance(hb.fence_token, bool)
                or not isinstance(hb.fence_token, int)
                or not 0 <= hb.fence_token <= max_fence):
            return False
        if self.arbiter is not None:
            # Reload the arbiter under its lock, and require EXACTLY
            # the current token: a forged future-but-in-range token
            # (e.g. max_fence-1) would otherwise poison the slot so
            # every real heartbeat afterwards looks stale.  The
            # arbiter is the sole issuer; peers adopt via observe().
            cur_token, _holder = self.arbiter.current()
            if hb.fence_token != cur_token:
                return False
        with self._lock, self._flock():
            self._load_from_disk()
            prev = self._last_heartbeat.get(hb.machine_id)
            if prev is not None and hb.fence_token < prev.fence_token:
                return False
            retired = frozenset(self._retired_boots.get(hb.machine_id, []))
            fresh = heartbeat_is_fresh(prev, hb, retired_boot_ids=retired)
            if fresh:
                new_heartbeats = dict(self._last_heartbeat)
                new_retired = {m: list(b) for m, b in self._retired_boots.items()}
                if prev is not None and prev.boot_id != hb.boot_id:
                    boots = new_retired.setdefault(hb.machine_id, [])
                    if prev.boot_id not in boots:
                        boots.append(prev.boot_id)
                    new_retired[hb.machine_id] = boots[-MAX_RETIRED_BOOTS:]
                new_heartbeats[hb.machine_id] = hb
                # Disk first, then commit memory (no tearing).
                self._persist(self._state_payload(
                    heartbeats=new_heartbeats, retired=new_retired))
                self._last_heartbeat, self._retired_boots = new_heartbeats, new_retired
            return fresh

class UnimplementedPlatformClient:
    """Placeholder client: wire this to your provider.

    Read any credential from an environment variable at call time.
    Do not hard-code credentials, machine ids, or URLs here.
    """

    def get_state(self, machine_id: str) -> str:
        raise NotImplementedError("implement against your provider API")

    def resume(self, machine_id: str) -> None:
        raise NotImplementedError("implement against your provider API")

    def suspend(self, machine_id: str) -> None:
        raise NotImplementedError("implement against your provider API")

    def start(self, machine_id: str) -> None:
        raise NotImplementedError("implement against your provider API")
