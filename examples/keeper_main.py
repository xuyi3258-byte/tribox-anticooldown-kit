"""Production entry-point glue example (shadow by default).

Wires the pieces together for ONE keeper tick:
config.json (single source) -> adapter_from_env() -> FencingArbiter
+ Keeper (both with persistent state files) -> plan() -> execute()
only with --execute.  Run it from cron/systemd-timer with flock
(see examples/deploy/) so two keeper processes never overlap.

You still own: the rotation clock (which machine is duty/next/prev
and the shift timings fed to plan()), the sentinel heartbeat POST,
and entry-layer target pushes.  Those depend on your deployment;
this file shows the shape, not a turnkey daemon.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from instabox_adapter import PlatformUnknownError, adapter_from_env  # noqa: E402
from keeper import Keeper  # noqa: E402
from scheduler import FencingArbiter, eff_duty_minutes, load_config  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="config.json")
    ap.add_argument("--state-dir", default=".keeper-state")
    ap.add_argument("--execute", action="store_true",
                    help="actually execute; default is shadow (plan only)")
    ap.add_argument("--duty", required=True)
    ap.add_argument("--next-duty")
    ap.add_argument("--prev-duty")
    ap.add_argument("--minutes-into-shift", type=float, default=0.0)
    ap.add_argument("--minutes-until-handover", type=float, default=999.0)
    ap.add_argument("--minutes-since-handover", type=float)
    ap.add_argument("--tick-id", help="stable id per logical tick (idempotency)")
    args = ap.parse_args()

    cfg = load_config(args.config)
    service = [m["id"] for m in cfg["machines"] if m["role"] == "service"]
    if args.duty not in service:
        raise SystemExit(f"duty {args.duty!r} is not a service machine in config")
    adapter = adapter_from_env()
    state_dir = Path(args.state_dir)
    arbiter = FencingArbiter(state_path=state_dir / "fence.json")
    token = arbiter.issue("keeper-main")
    keeper = Keeper(adapter, prewarm_minutes=cfg.get("prewarm_minutes", 5),
                    state_path=str(state_dir / "keeper.json"),
                    holder_id="keeper-main", arbiter=arbiter, fence_token=token)
    states, api_ok = {}, True
    for mid in service:
        try:
            states[mid] = adapter.get_state(mid)
        except PlatformUnknownError:
            states[mid] = None
            api_ok = False  # any unknown -> Fail-Closed this tick
    eff = eff_duty_minutes(cfg.get("shift_minutes", 180),
                           cfg.get("run_cap_minutes", 120),
                           (cfg.get("pad_skip") or {}).get("pad_minutes", 15))
    decisions = keeper.plan(
        api_ok=api_ok, states=states, duty_id=args.duty,
        next_duty_id=args.next_duty, prev_duty_id=args.prev_duty,
        minutes_into_shift=args.minutes_into_shift, eff_duty=eff,
        minutes_until_handover=args.minutes_until_handover,
        minutes_since_handover=args.minutes_since_handover)
    for d in decisions:
        print("plan:", d.action, d.machine_id, d.reason)
    if args.execute:
        print("executed:", keeper.execute(decisions, api_ok=api_ok,
                                          tick_id=args.tick_id))
    else:
        print("shadow mode: nothing executed (pass --execute to act)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
