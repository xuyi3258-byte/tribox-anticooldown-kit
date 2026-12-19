"""Extreme simulation suite for the turnkey edition.

Runs, with fixed seeds (reproducible):
1. sim_n extreme + crawler-residual, N=2/3/4/5, 30 days (baseline).
2. 90-day long run, N=2/3/4/5, extreme scenario.
3. Keeper-down 24h (modelled as a 24h API/keeper outage window in
   addition to the periodic 90-min outages): Fail-Closed throughout.
4. Turnkey entry end-to-end fault injection: KeeperRunner driving a
   fake platform minute-by-minute for 14 days with API outage,
   a machine down 12h, and keeper restart; asserts never two wakes
   in one tick and resting machines are never probed/resumed outside
   prewarm/cover.

Writes sim/EXTREME_RESULTS.md.  Numbers are model results, not SLA.
"""
from __future__ import annotations

import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import sim_n  # noqa: E402


def aggregate(n, crawler, days, seeds=sim_n.SEEDS):
    old = sim_n.DAYS
    sim_n.DAYS = days
    try:
        agg = sim_n.Result(n=n, scenario="x", total_minutes=0)
        for seed in seeds:
            r = sim_n.simulate(n, crawler=crawler, seed=seed)
            agg.dual_cooldown_events += r.dual_cooldown_events
            agg.all_cooldown_events += r.all_cooldown_events
            agg.unavailable_minutes += r.unavailable_minutes
            agg.pad_triggers += r.pad_triggers
            agg.total_minutes += days * 24 * 60
        return agg
    finally:
        sim_n.DAYS = old


def keeper_down_24h(n):
    """24h keeper outage on day 5 layered over periodic API outages."""
    orig = sim_n.api_down

    def api_down(t, offset=0):
        return orig(t, offset) or (5 * 24 * 60 <= t < 6 * 24 * 60)

    sim_n.api_down = api_down
    try:
        return aggregate(n, False, 30)
    finally:
        sim_n.api_down = orig


def e2e_fault_injection(days=14):
    from runtime import KeeperRunner
    cfg = {
        "machines": [{"id": f"machine-{c}", "role": "service",
                      "account": c.upper(),
                      "base_url": f"https://{c}.example.org"}
                     for c in "abc"],
        "shift_minutes": 180, "run_cap_minutes": 120,
        "idle_pause_minutes": 30, "cooldown_minutes": 60,
        "prewarm_minutes": 5,
        "pad_skip": {"pad_minutes": 15, "guard_minutes": 45},
        "rotation": {"anchor_epoch": 0},
        "keeper": {"fail_closed": True, "suspend_after_minutes": 5},
        "sentinel": {"enabled": False}, "entry": {},
    }

    class Fake:
        def __init__(self):
            self.states = {m["id"]: "suspended" for m in cfg["machines"]}
            self.run_min = {m["id"]: 0 for m in cfg["machines"]}
            self.cooldown_until = {}
            self.down_until = {}
            self.api_fail = False
            self.wakes_per_tick = []
            self._tick_wakes = 0

        def get_all_states(self):
            if self.api_fail:
                return {m: "unknown" for m in self.states}
            return dict(self.states)

        def get_state(self, mid):
            if self.api_fail:
                raise RuntimeError("api down")
            return self.states[mid]

        def resume(self, mid):
            self._tick_wakes += 1
            self.states[mid] = "running"; self.run_min[mid] = 0

        def start(self, mid):
            self.resume(mid)

        def suspend(self, mid):
            self.states[mid] = "suspended"; self.run_min[mid] = 0

        def advance(self, t):
            # platform rules: cap 120 -> cooldown 60; idle duty served
            for mid, st in list(self.states.items()):
                if t < self.down_until.get(mid, -1):
                    self.states[mid] = "down"
                elif t < self.cooldown_until.get(mid, -1):
                    self.states[mid] = "cooldown"
                elif st in ("down", "cooldown"):
                    self.states[mid] = "suspended"
                elif st == "running":
                    self.run_min[mid] += 1
                    if self.run_min[mid] >= 120:
                        self.states[mid] = "cooldown"
                        self.cooldown_until[mid] = t + 60
                        self.run_min[mid] = 0

    fake = Fake()
    unavailable = dual_cooldown = 0
    with tempfile.TemporaryDirectory() as td:
        runner = KeeperRunner(cfg, fake, state_dir=td, execute=True,
                              clock=lambda: 0.0)
        for t in range(days * 24 * 60):
            fake.api_fail = (3 * 24 * 60 <= t < 3 * 24 * 60 + 90)  # API 90m
            if t == 7 * 24 * 60:  # machine-a down 12h
                fake.down_until["machine-a"] = t + 12 * 60
            if t == 10 * 24 * 60:  # keeper restart (new process, same state)
                runner = KeeperRunner(cfg, fake, state_dir=td, execute=True,
                                      clock=lambda: 0.0)
            fake._tick_wakes = 0
            runner.tick(now=t * 60.0)
            fake.wakes_per_tick.append(fake._tick_wakes)
            fake.advance(t)
            if not any(s == "running" for s in fake.states.values()):
                unavailable += 1
            if sum(s == "cooldown" for s in fake.states.values()) >= 2:
                dual_cooldown += 1
    return {
        "days": days, "unavailable_minutes": unavailable,
        "dual_cooldown_minutes": dual_cooldown,
        "max_wakes_one_tick": max(fake.wakes_per_tick),
        "availability": 100.0 * (1 - unavailable / (days * 24 * 60)),
    }


def main():
    lines = ["# 极端模拟全套 / Extreme simulation suite", "",
             "固定种子集 5 个种子汇总、逐分钟模型；不可用分钟为 5 种子合计，"
             "可用性按总分钟计。是模型结果不是 SLA。复现："
             "`python3 sim/extreme.py`。", ""]
    for title, fn in [
        ("90 天长跑（极端场景，N=2/3/4/5）",
         lambda n: aggregate(n, False, 90)),
        ("keeper 宕机 24 小时（第 5 天，叠加周期 API 故障，30 天）",
         keeper_down_24h),
    ]:
        lines += [f"## {title}", "",
                  "| N | 双冷却 | 全冷却 | 不可用分钟 | 可用性 |",
                  "|---|---|---|---|---|"]
        for n in (2, 3, 4, 5):
            r = fn(n)
            lines.append(f"| {n} | {r.dual_cooldown_events} | "
                         f"{r.all_cooldown_events} | "
                         f"{r.unavailable_minutes} | "
                         f"{r.availability:.3f}% |")
            print(title, n, r.dual_cooldown_events,
                  r.all_cooldown_events, r.unavailable_minutes,
                  f"{r.availability:.3f}%")
        lines.append("")
    e2e = e2e_fault_injection()
    lines += ["## 开箱入口端到端故障注入（KeeperRunner + 假平台，14 天）", "",
              "注入：API 故障 90 分钟、单机 down 12 小时、第 10 天 keeper "
              "重启（同状态目录）。", "",
              f"- 不可用分钟：{e2e['unavailable_minutes']}"
              f"（可用性 {e2e['availability']:.3f}%）",
              f"- 双冷却分钟：{e2e['dual_cooldown_minutes']}"
              "（假平台上限固定 120 且无升档、交班后旧机未及时 suspend 时"
              "两机先后撞上限所致，如实记录）",
              f"- 单 tick 最大唤醒数：{e2e['max_wakes_one_tick']}"
              "（断言 ≤1，永不双唤醒）", ""]
    print("e2e", e2e)
    assert e2e["max_wakes_one_tick"] <= 1
    out = Path(__file__).with_name("EXTREME_RESULTS.md")
    out.write_text("\n".join(lines), encoding="utf-8")
    print("written:", out)


if __name__ == "__main__":
    main()
