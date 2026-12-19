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

import json
import threading
import time
import uuid
from pathlib import Path
from dataclasses import dataclass, field
from typing import Any, Optional, Protocol

from scheduler import FencingArbiter, _atomic_write_json, may_touch  # run from src/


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
) -> bool:
    now = time.time() if now_wall is None else now_wall
    if not (0.0 <= now - current.wall_ts <= max_age_seconds):
        return False
    if previous is None:
        return True
    if current.boot_id != previous.boot_id:
        # Reboot: acceptable only if the new heartbeat itself is fresh
        # (checked above); sequence comparison across boots is invalid.
        return True
    return (
        current.seq > previous.seq
        and current.monotonic_ts > previous.monotonic_ts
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
    _executed_ticks: list[str] = field(default_factory=list)
    _lock: threading.RLock = field(default_factory=threading.RLock, repr=False)

    def __post_init__(self) -> None:
        if self.state_path and Path(self.state_path).exists():
            data = json.loads(Path(self.state_path).read_text(encoding="utf-8"))
            for mid, hb in data.get("heartbeats", {}).items():
                self._last_heartbeat[mid] = Heartbeat(**hb)
            self._executed_ticks = [str(x) for x in data.get("executed_ticks", [])][-200:]

    def _persist(self) -> None:
        if not self.state_path:
            return
        _atomic_write_json(Path(self.state_path), {
            "heartbeats": {m: vars(h) for m, h in self._last_heartbeat.items()},
            "executed_ticks": self._executed_ticks[-200:],
        })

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
    ) -> list[KeeperDecision]:
        if not api_ok:
            return [KeeperDecision("none", None, "api_unknown_fail_closed")]

        decisions: list[KeeperDecision] = []
        duty_state = states.get(duty_id)

        # Probe the duty machine only inside its effective-duty window.
        if may_touch(
            duty_state,
            api_ok=api_ok,
            is_duty=True,
            minutes_into_shift=minutes_into_shift,
            eff_duty=eff_duty,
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
        if duty_state == "suspended" and next_state != "running":
            decisions.append(
                KeeperDecision("resume", duty_id, "duty_suspended_cold_start")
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
            decisions.append(
                KeeperDecision("suspend", prev_duty_id, "post_handover_suspend")
            )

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
        if not api_ok:
            return done
        with self._lock:
            if self.arbiter is not None:
                if self.fence_token is None or not self.arbiter.accept(
                        self.holder_id, self.fence_token):
                    return done  # stale coordinator: touch nothing
            if tick_id is not None and tick_id in self._executed_ticks:
                return done
            # dedupe again at execution (callers may hand-build lists)
            seen: set[tuple[str, Optional[str]]] = set()
            uniq = []
            for d in decisions:
                if (d.action, d.machine_id) not in seen:
                    seen.add((d.action, d.machine_id)); uniq.append(d)
            for d in uniq:
                if d.machine_id is None or d.action == "none":
                    continue
                try:
                    if d.action == "resume":
                        self.client.resume(d.machine_id)
                    elif d.action == "suspend":
                        self.client.suspend(d.machine_id)
                    elif d.action == "probe":
                        self.client.get_state(d.machine_id)
                    else:  # pragma: no cover - defensive
                        continue
                except Exception:
                    # One failing provider call must not abort the
                    # rest of the tick or lose the tick ledger (which
                    # would re-apply earlier actions on retry).  The
                    # failed action is reported, not hidden; the next
                    # tick's plan re-decides it from observed state.
                    done.append(f"error:{d.action}:{d.machine_id}:{d.reason}")
                    continue
                done.append(f"{d.action}:{d.machine_id}:{d.reason}")
            if tick_id is not None:
                self._executed_ticks.append(tick_id)
                self._executed_ticks = self._executed_ticks[-200:]
                self._persist()
        return done

    def observe_heartbeat(self, hb: Heartbeat) -> bool:
        # A fence above the arbiter ceiling is corrupt/forged; storing
        # it would poison this machine's slot (every legitimate later
        # heartbeat would look stale by comparison).
        max_fence = self.arbiter.max_fence if self.arbiter else 1_000_000_000
        if (isinstance(hb.fence_token, bool)
                or not isinstance(hb.fence_token, int)
                or not 0 <= hb.fence_token <= max_fence):
            return False
        with self._lock:
            prev = self._last_heartbeat.get(hb.machine_id)
            # A heartbeat carrying an older fence than one already seen
            # from this machine is a stale coordinator replay.
            if prev is not None and hb.fence_token < prev.fence_token:
                return False
            fresh = heartbeat_is_fresh(prev, hb)
            if fresh:
                self._last_heartbeat[hb.machine_id] = hb
                self._persist()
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
