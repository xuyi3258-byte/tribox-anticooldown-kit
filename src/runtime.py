"""Turnkey keeper runtime: rotation clock + tick loop + heartbeat.

This is the missing glue that makes the kit runnable out of the box:
given config.json (single source) and a platform adapter, it computes
who is duty/next/prev from a wall-clock anchor, plans with the
Fail-Closed keeper, executes only when explicitly enabled (shadow by
default), issues/renews the fencing token, sends the sentinel
heartbeat, and optionally pushes the current duty target to an entry
layer (file and/or webhook).  PAD activity padding: while the duty
machine is inside its effective window the tick probes it via the
platform API state read (never the resting machines), which is the
activity signal that earns tier-up extensions on platforms that
grant them; resting machines are never touched.
"""
from __future__ import annotations

import json
import logging
import math
import os
import sys
import time
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Optional

try:
    from .keeper import Keeper
    from .scheduler import (FencingArbiter, ObservationCounters,
                            _atomic_write_json, _file_lock,
                            eff_duty_minutes, load_config,
                            rotation_feasibility)
except ImportError:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from keeper import Keeper
    from scheduler import (FencingArbiter, ObservationCounters,
                           _atomic_write_json, _file_lock,
                           eff_duty_minutes, load_config,
                           rotation_feasibility)

log = logging.getLogger("tribox.keeper")


@dataclass
class RotationSlot:
    duty_id: str
    next_duty_id: str
    prev_duty_id: str
    minutes_into_shift: float
    minutes_until_handover: float
    minutes_since_handover: float
    shift_index: int
    eff_duty: float


def rotation_slot(service_ids: list[str], *, eff_duty: float,
                  anchor_epoch: float, now: float) -> RotationSlot:
    """Duty/next/prev + timings from a fixed wall-clock anchor.

    Deterministic across restarts/processes: shift k covers
    [anchor + k*eff, anchor + (k+1)*eff), duty = ids[k mod N].
    """
    if len(service_ids) < 2:
        raise ValueError("need at least 2 service machines")
    if not math.isfinite(eff_duty) or eff_duty <= 0:
        raise ValueError("eff_duty must be positive")
    if not (math.isfinite(anchor_epoch) and math.isfinite(now)):
        raise ValueError("anchor/now must be finite")
    elapsed_min = (now - anchor_epoch) / 60.0
    k = math.floor(elapsed_min / eff_duty)
    into = elapsed_min - k * eff_duty
    n = len(service_ids)
    return RotationSlot(
        duty_id=service_ids[k % n],
        next_duty_id=service_ids[(k + 1) % n],
        prev_duty_id=service_ids[(k - 1) % n],
        minutes_into_shift=into,
        minutes_until_handover=eff_duty - into,
        minutes_since_handover=into,
        shift_index=k,
        eff_duty=eff_duty,
    )


def eff_from_config(cfg: dict[str, Any]) -> float:
    return eff_duty_minutes(
        cfg.get("shift_minutes", 180), cfg.get("run_cap_minutes", 120),
        (cfg.get("pad_skip") or {}).get("pad_minutes", 15))


def feasibility_from_config(cfg: dict[str, Any]) -> dict[str, Any]:
    service = [m for m in cfg["machines"] if m["role"] == "service"]
    return rotation_feasibility(
        len(service), cfg.get("shift_minutes", 180),
        cfg.get("run_cap_minutes", 120),
        pad_minutes=(cfg.get("pad_skip") or {}).get("pad_minutes", 15),
        idle_pause_minutes=cfg.get("idle_pause_minutes", 30),
        prewarm_minutes=cfg.get("prewarm_minutes", 5),
        cooldown_minutes=cfg.get("cooldown_minutes", 60))


class KeeperRunner:
    """One-process keeper: tick() once or run() the loop."""

    def __init__(self, cfg: dict[str, Any], adapter: Any, *,
                 state_dir: str | Path = ".keeper-state",
                 execute: bool = False,
                 holder_id: str = "keeper-main",
                 clock: Callable[[], float] = time.time,
                 heartbeat_post: Optional[Callable[[str, dict, str], int]] = None,
                 entry_push: Optional[Callable[[dict], None]] = None):
        self.cfg = cfg
        self.adapter = adapter
        self.execute_enabled = execute
        self.holder_id = holder_id
        self.clock = clock
        self.heartbeat_post = heartbeat_post or _http_post_json
        self.entry_push = entry_push
        self.state_dir = Path(state_dir)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        machines = cfg.get("machines") or []
        self.service_ids = [m["id"] for m in machines
                            if isinstance(m, dict) and m.get("role") == "service"
                            and isinstance(m.get("id"), str)]
        if len(self.service_ids) < 2:
            raise ValueError("config needs at least 2 service machines")
        self.eff = eff_from_config(cfg)
        if self.eff <= 0:
            raise ValueError("effective duty is zero: pad at/above run cap; "
                             "fix shift/run_cap/pad in config")
        rot = cfg.get("rotation") or {}
        try:
            self.anchor = float(rot.get("anchor_epoch", 0) or 0)
        except (TypeError, ValueError):
            raise ValueError("rotation.anchor_epoch must be a number")
        self.arbiter = FencingArbiter(state_path=self.state_dir / "fence.json")
        self._token: Optional[int] = None
        self._seq = self._load_seq()
        self._last_entry: Optional[tuple] = None
        # Observation only: soft-failure window counts for operators.
        # Never read back into plan/execute decisions.
        self.observations = ObservationCounters()
        self.keeper = Keeper(
            adapter, prewarm_minutes=cfg.get("prewarm_minutes", 5),
            state_path=str(self.state_dir / "keeper.json"),
            holder_id=holder_id, arbiter=self.arbiter, fence_token=None)

    # -- persistent heartbeat seq (global, monotonic across restarts)
    def _seq_path(self) -> Path:
        return self.state_dir / "heartbeat-seq.json"

    def _load_seq(self) -> int:
        try:
            data = json.loads(self._seq_path().read_text(encoding="utf-8"))
            seq = data.get("seq", 0)
            return seq if isinstance(seq, int) and not isinstance(seq, bool) \
                and seq >= 0 else 0
        except (OSError, ValueError, AttributeError):
            return 0

    def _next_seq(self) -> int:
        with _file_lock(self._seq_path()):
            self._seq = max(self._seq, self._load_seq()) + 1
            _atomic_write_json(self._seq_path(), {"seq": self._seq})
            return self._seq

    def _ensure_token(self) -> int:
        """Issue a fresh fence on start; renew if another holder took it."""
        cur, holder = self.arbiter.current()
        if self._token is None or cur != self._token or holder != self.holder_id:
            self._token = self.arbiter.issue(self.holder_id)
            self.keeper.fence_token = self._token
            log.info("fencing token issued: %s", self._token)
        return self._token

    def slot(self, now: Optional[float] = None) -> RotationSlot:
        return rotation_slot(self.service_ids, eff_duty=self.eff,
                             anchor_epoch=self.anchor,
                             now=self.clock() if now is None else now)

    def read_states(self, now: Optional[float] = None
                    ) -> tuple[dict[str, Optional[str]], bool]:
        at = self.clock() if now is None else now
        states: dict[str, Optional[str]] = {}
        api_ok = True
        get_all = getattr(self.adapter, "get_all_states", None)
        if callable(get_all):
            try:
                raw = get_all()
            except Exception:
                raw = {}
            for mid in self.service_ids:
                st = raw.get(mid)
                if st in ("running", "suspended", "cooldown", "down"):
                    states[mid] = st
                else:
                    states[mid] = None
                    api_ok = False
                    self.observations.record("status_fetch_failed", at)
            return states, api_ok
        for mid in self.service_ids:
            try:
                st = self.adapter.get_state(mid)
            except Exception:
                st = None
            if st in ("running", "suspended", "cooldown", "down"):
                states[mid] = st
            else:
                states[mid] = None
                api_ok = False
                self.observations.record("status_fetch_failed", at)
        return states, api_ok

    def tick(self, now: Optional[float] = None) -> dict[str, Any]:
        now = self.clock() if now is None else now
        slot = self.slot(now)
        token = self._ensure_token()
        states, api_ok = self.read_states(now)
        decisions = self.keeper.plan(
            api_ok=api_ok, states=states, duty_id=slot.duty_id,
            next_duty_id=slot.next_duty_id, prev_duty_id=slot.prev_duty_id,
            minutes_into_shift=slot.minutes_into_shift, eff_duty=self.eff,
            minutes_until_handover=slot.minutes_until_handover,
            minutes_since_handover=slot.minutes_since_handover,
            suspend_after_minutes=float(
                (self.cfg.get("keeper") or {}).get("suspend_after_minutes", 5)))
        plan = [f"{d.action}:{d.machine_id}:{d.reason}" for d in decisions]
        executed: list[str] = []
        # Probe-only ticks need no execute(): read_states() already
        # made the platform-API state read (the PAD activity signal),
        # and skipping avoids a ledger write every minute.
        if self.execute_enabled and any(
                d.action in ("resume", "suspend", "start") for d in decisions):
            # Stable tick id per minute bucket: cron retry/crash within
            # the same minute replays safely instead of double-acting.
            tick_id = f"tick-{int(now // 60)}-{slot.shift_index}"
            executed = self.keeper.execute(decisions, api_ok=api_ok,
                                           tick_id=tick_id)
        result = {
            "at": now, "duty": slot.duty_id, "next": slot.next_duty_id,
            "prev": slot.prev_duty_id, "states": states, "api_ok": api_ok,
            "fence": token, "plan": plan, "executed": executed,
            "shadow": not self.execute_enabled,
            "minutes_until_handover": round(slot.minutes_until_handover, 2),
            "observations": self.observations.counts(now),
        }
        log.info("tick duty=%s states=%s api_ok=%s plan=%s executed=%s shadow=%s",
                 slot.duty_id, states, api_ok, plan, executed,
                 not self.execute_enabled)
        self._send_heartbeat(slot, token, states)
        self._push_entry(slot, token)
        return result

    def _send_heartbeat(self, slot: RotationSlot, token: int,
                        states: dict) -> None:
        sentinel = self.cfg.get("sentinel") or {}
        if not sentinel.get("enabled"):
            return
        base = str(sentinel.get("base_url") or "").rstrip("/")
        token_env = sentinel.get("token_env", "SENTINEL_TOKEN")
        secret = os.environ.get(token_env, "")
        if not base or "example." in base or not secret:
            log.warning("sentinel enabled but base_url/token missing; skipped")
            return
        duty_machine = next((m for m in self.cfg["machines"]
                             if m["id"] == slot.duty_id), {})
        body = {
            "dutyId": slot.duty_id, "nextDutyId": slot.next_duty_id,
            "fence": token, "seq": self._next_seq(),
            # Sentinel contract: platformStatus is the DUTY machine's
            # status enum string (unknown enum = whole packet 400).
            "platformStatus": states.get(slot.duty_id) or "unknown",
            "dutyResumedAt": int(self.clock())
            if states.get(slot.duty_id) == "running" else None,
        }
        # dutyResumedAt is SECONDS (sentinel contract); drop nulls.
        body = {k: v for k, v in body.items() if v is not None}
        try:
            status = self.heartbeat_post(base + "/heartbeat", body, secret)
            if status >= 400:
                log.warning("sentinel heartbeat HTTP %s", status)
        except Exception as exc:  # heartbeat must never kill the tick
            log.warning("sentinel heartbeat failed: %s", type(exc).__name__)

    def _push_entry(self, slot: RotationSlot, token: int) -> None:
        entry = self.cfg.get("entry") or {}
        payload = {"duty": slot.duty_id, "next": slot.next_duty_id,
                   "fence": token, "at": int(self.clock())}
        key = (slot.duty_id, token)
        if key == self._last_entry:
            return
        pushed = False
        target_file = entry.get("target_file")
        if target_file:
            try:
                _atomic_write_json(Path(target_file), payload)
                pushed = True
            except OSError as exc:
                log.warning("entry target_file write failed: %s", exc)
        webhook = entry.get("webhook_url")
        if webhook and "example." not in str(webhook):
            try:
                secret = os.environ.get(entry.get("token_env", "ENTRY_TOKEN"), "")
                self.heartbeat_post(str(webhook), payload, secret)
                pushed = True
            except Exception as exc:
                log.warning("entry webhook failed: %s", type(exc).__name__)
        if self.entry_push is not None:
            self.entry_push(payload)
            pushed = True
        if pushed:
            self._last_entry = key

    def run(self, *, interval_seconds: float = 60.0,
            max_ticks: Optional[int] = None,
            sleep: Callable[[float], None] = time.sleep) -> int:
        if not math.isfinite(interval_seconds) or interval_seconds <= 0:
            raise ValueError("interval_seconds must be positive")
        ticks = 0
        while max_ticks is None or ticks < max_ticks:
            started = self.clock()
            try:
                self.tick()
            except Exception:
                log.exception("tick failed; continuing (Fail-Closed)")
            ticks += 1
            if max_ticks is not None and ticks >= max_ticks:
                break
            sleep(max(0.0, interval_seconds - (self.clock() - started)))
        return ticks


def _http_post_json(url: str, body: dict, bearer: str) -> int:
    if not url.startswith("https://"):
        raise ValueError("refusing non-https POST")
    req = urllib.request.Request(
        url, data=json.dumps(body).encode("utf-8"), method="POST",
        headers={"Content-Type": "application/json",
                 **({"Authorization": f"Bearer {bearer}"} if bearer else {})})

    class _NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *a, **k):
            return None

    opener = urllib.request.build_opener(_NoRedirect)
    with opener.open(req, timeout=10) as resp:
        resp.read(65536)
        return int(resp.status)


def check_adapter(cfg: dict[str, Any], adapter: Any) -> dict[str, Any]:
    """Read-only verification: states only, never resume/suspend/start."""
    runner_states: dict[str, Optional[str]] = {}
    ok = True
    for m in cfg["machines"]:
        if m["role"] != "service":
            continue
        try:
            st = adapter.get_state(m["id"])
        except Exception as exc:
            runner_states[m["id"]] = None
            ok = False
            log.warning("check %s failed: %s", m["id"], type(exc).__name__)
            continue
        runner_states[m["id"]] = st if st in (
            "running", "suspended", "cooldown", "down") else None
        if runner_states[m["id"]] is None:
            ok = False
    return {"ok": ok, "states": runner_states,
            "feasibility": feasibility_from_config(cfg)}
