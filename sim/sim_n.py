"""Extreme-condition simulation for N = 2, 3, 4, 5 service machines.

Minute-by-minute model of the platform rules this kit targets:

* a running machine that stays idle for ``idle_pause_minutes`` is
  paused by the platform (its continuous-run clock resets);
* a machine that runs continuously up to its run cap is forced into
  cooldown; after a cooldown the cap steps up the ladder
  120 -> 240 -> 480 minutes ("tier-up on cooldown");
* probing a resting machine wakes it and resets its idle timer
  ("fake sleep") -- the scheduler in this kit never does that, but
  random external wakes and, in the residual scenario, a crawler
  hitting a leaked resting-machine URL do.

Injected faults (both scenarios): random external wakes, one machine
down for 12 hours, and periodic 90-minute platform-API outages during
which the keeper is Fail-Closed (no resume / suspend / handover).

The crawler scenario is reported separately as a *residual* risk: one
resting machine's direct link has leaked and a crawler hits it every
10 minutes, so it can never idle-pause.  No scheduler can prevent
that from outside; the numbers show how much headroom each N has.

Fixed seed: results are reproducible.  Running this file prints the
table and writes sim/RESULTS.md next to it.

Assumptions are stated, not hidden: cooldown lasts 60 minutes, a
planned handover is prewarmed (no gap), an unplanned resume takes
3 minutes to serve, the outgoing duty is suspended 5 minutes after a
planned handover (resetting its run clock), nominal shift is
180 minutes shortened by PAD against the current cap.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from pathlib import Path

SEEDS = [42, 43, 44, 45, 46]  # fixed seed set: reproducible, less phase noise
DAYS = 30
SHIFT_MINUTES = 180
IDLE_PAUSE_MINUTES = 30
PAD_MINUTES = 15
PREWARM_MINUTES = 5
COOLDOWN_MINUTES = 60
CAP_LADDER = [120, 240, 480]
RESUME_SERVE_DELAY = 3
RANDOM_WAKE_P = 0.0002  # per resting machine per minute


@dataclass
class Machine:
    idx: int
    state: str = "suspended"  # running / suspended / cooldown / down
    run_continuous: int = 0
    idle: int = 0
    tier: int = 0
    cooldown_until: int = -1
    down_until: int = -1
    suspend_at: int = -1  # scheduled post-handover suspend
    serve_ready_at: int = 0

    @property
    def cap(self) -> int:
        return CAP_LADDER[min(self.tier, len(CAP_LADDER) - 1)]


@dataclass
class Result:
    n: int
    scenario: str
    dual_cooldown_events: int = 0
    all_cooldown_events: int = 0
    unavailable_minutes: int = 0
    pad_triggers: int = 0
    total_minutes: int = DAYS * 24 * 60

    @property
    def availability(self) -> float:
        return 100.0 * (1.0 - self.unavailable_minutes / self.total_minutes)


def api_down(t: int, offset: int = 0) -> bool:
    """90-minute API outage every 7 days, starting day 3 at 02:00.

    ``offset`` shifts the phase per seed so results are not an artefact
    of one lucky/unlucky alignment between faults and the shift table.
    """
    start = 3 * 24 * 60 + 120 + offset
    period = 7 * 24 * 60
    return t >= start and (t - start) % period < 90


def simulate(n: int, crawler: bool, seed: int = SEEDS[0]) -> Result:
    rng = random.Random(seed + n * 100)  # same seed both scenarios: comparable
    machines = [Machine(i) for i in range(n)]
    res = Result(n=n, scenario="residual_crawler" if crawler else "extreme")

    duty = 0
    machines[duty].state = "running"
    shift_elapsed = 0
    shift_target = min(SHIFT_MINUTES,
                       min(m.cap for m in machines) - PAD_MINUTES)
    if shift_target < SHIFT_MINUTES:
        res.pad_triggers += 1
    prev_cooldown_count = 0
    prev_all_cooldown = False

    down_machine = 0
    phase = (seed - SEEDS[0])
    api_offset = (phase * 53) % 180
    down_start = 10 * 24 * 60 + (phase * 211) % 720
    down_end = down_start + 12 * 60
    crawler_target = 1 % n  # one leaked resting-machine link

    def pick_next(after: int, t: int) -> int | None:
        # Prefer a suspended machine (clean run clock); among running
        # candidates avoid one already near its cap when an
        # alternative exists, else the new duty cools down at once.
        cands = [machines[(after + k) % n] for k in range(1, n + 1)]
        suspended = [c for c in cands if c.state == "suspended"]
        if suspended:
            return min(suspended, key=lambda c: c.run_continuous).idx
        running = [c for c in cands if c.state == "running"]
        if not running:
            return None
        roomy = [c for c in running if c.cap - c.run_continuous > PAD_MINUTES + PREWARM_MINUTES]
        pool = roomy or running
        return min(pool, key=lambda c: c.run_continuous).idx

    for t in range(res.total_minutes):
        api_ok = not api_down(t, api_offset)

        # --- fault injection: single machine down -------------------
        if t == down_start:
            m = machines[down_machine]
            m.state = "down"
            m.down_until = down_end
            m.suspend_at = -1
        for m in machines:
            if m.state == "down" and t >= m.down_until:
                m.state = "suspended"
                m.run_continuous = 0
                m.idle = 0

        # --- external wakes -----------------------------------------
        for m in machines:
            if m.idx == duty:
                continue
            draw = rng.random()
            wake = False
            if crawler and m.idx == crawler_target and t % 10 == 0:
                wake = True
            elif m.state == "suspended" and draw < RANDOM_WAKE_P:
                wake = True
            if wake and m.state in ("suspended", "running"):
                m.state = "running"
                m.idle = 0
                m.suspend_at = -1  # external traffic defeats the suspend plan

        # --- cooldown expiry at minute start (exact 60 minutes) ----
        for m in machines:
            if m.state == "cooldown" and t >= m.cooldown_until:
                m.state = "suspended"
                m.run_continuous = 0
                m.idle = 0
                m.suspend_at = -1
                m.tier = min(m.tier + 1, len(CAP_LADDER) - 1)  # tier-up

        # --- scheduled post-handover suspend (keeper action) --------
        # <= t, not == t: a suspend missed during an API outage must
        # still fire when the API returns, not be silently dropped.
        if api_ok:
            for m in machines:
                if 0 <= m.suspend_at <= t and m.idx != duty and m.state == "running":
                    m.state = "suspended"
                    m.run_continuous = 0
                    m.idle = 0
                    m.suspend_at = -1

        # --- handover logic -----------------------------------------
        duty_m = machines[duty]
        duty_dead = duty_m.state in ("cooldown", "down", "suspended")
        pad_due = (
            duty_m.state == "running"
            and duty_m.run_continuous >= duty_m.cap - PAD_MINUTES
        )
        shift_due = shift_elapsed >= shift_target
        if api_ok and (duty_dead or pad_due or shift_due):
            nxt = pick_next(duty, t)
            if nxt is not None and nxt != duty:
                old = duty_m
                duty = nxt
                duty_m = machines[duty]
                planned = not duty_dead
                if duty_m.state == "suspended":
                    duty_m.state = "running"
                    duty_m.run_continuous = 0
                    duty_m.serve_ready_at = t if planned else t + RESUME_SERVE_DELAY
                duty_m.idle = 0
                duty_m.suspend_at = -1
                if old.state == "running" and old.idx != duty:
                    old.suspend_at = t + PREWARM_MINUTES
                else:
                    old.suspend_at = -1
                shift_elapsed = 0
                # Global lowest cap (phase must not drift per-machine),
                # and no 45-minute floor: a duty already near its cap
                # hands over immediately instead of being forced to
                # run into cooldown.
                shift_target = max(0, min(
                    SHIFT_MINUTES,
                    min(m.cap for m in machines) - PAD_MINUTES,
                    duty_m.cap - duty_m.run_continuous - PAD_MINUTES,
                ))
                if shift_target < SHIFT_MINUTES:
                    # PAD shortened this shift to beat the run cap.
                    res.pad_triggers += 1
            elif duty_dead and duty_m.state == "suspended":
                # Lone survivor: cooldown/down ended, duty itself is
                # suspended and pick_next can only return duty.
                # Resume IT (Keeper.plan duty_suspended_cold_start);
                # without this it stays suspended until the down
                # machine returns -- hundreds of phantom minutes.
                duty_m.state = "running"
                duty_m.run_continuous = 0
                duty_m.idle = 0
                duty_m.serve_ready_at = t + RESUME_SERVE_DELAY
                duty_m.suspend_at = -1
                shift_elapsed = 0
                shift_target = max(0, min(
                    SHIFT_MINUTES,
                    min(m.cap for m in machines) - PAD_MINUTES,
                    duty_m.cap - PAD_MINUTES,
                ))
                if shift_target < SHIFT_MINUTES:
                    res.pad_triggers += 1
            elif duty_dead:
                # Nobody available to take over: stay "duty" on paper,
                # service is down until someone leaves cooldown/down.
                pass

        # --- advance clocks -----------------------------------------
        serving = (
            machines[duty].state == "running" and t >= machines[duty].serve_ready_at
        )
        if not serving:
            res.unavailable_minutes += 1

        for m in machines:
            if m.state != "running":
                continue
            m.run_continuous += 1
            if m.idx == duty:
                m.idle = 0
            else:
                m.idle += 1
                if m.idle >= IDLE_PAUSE_MINUTES:
                    m.state = "suspended"
                    m.run_continuous = 0
                    m.idle = 0
                    m.suspend_at = -1
                    continue
            if m.run_continuous >= m.cap:
                m.state = "cooldown"
                # Expires at start of minute t+COOLDOWN+1: exactly
                # COOLDOWN unavailable minutes (t+1 .. t+COOLDOWN).
                m.cooldown_until = t + COOLDOWN_MINUTES + 1
                m.suspend_at = -1

        shift_elapsed += 1

        # --- cooldown overlap accounting (edge-triggered) -----------
        cooldown_count = sum(1 for m in machines if m.state == "cooldown")
        if cooldown_count >= 2 and prev_cooldown_count < 2:
            res.dual_cooldown_events += 1
        all_cooldown = cooldown_count == n
        if all_cooldown and not prev_all_cooldown:
            res.all_cooldown_events += 1
        prev_cooldown_count = cooldown_count
        prev_all_cooldown = all_cooldown

    return res


def render(results: list[Result]) -> str:
    lines = [
        "# 模拟结果 / Simulation results",
        "",
        f"固定种子集 seeds={SEEDS}，每档每种子 {DAYS} 天逐分钟模拟后汇总（可用性按总分钟计）。"
        "上限阶梯 120→240→480 分钟，冷却 60 分钟后升档；"
        "注入随机外部唤醒、单机 down 12 小时、每 7 天一次 90 分钟 API 故障"
        "（期间 keeper Fail-Closed，不做任何 resume/suspend/交班）。",
        "",
        "## 极端场景（无爬虫）",
        "",
        "| 机器数 N | 双冷却次数 | 全冷却次数 | 不可用分钟 | 可用性 | PAD 触发 |",
        "|---|---|---|---|---|---|",
    ]
    for r in results:
        if r.scenario != "extreme":
            continue
        lines.append(
            f"| {r.n} | {r.dual_cooldown_events} | {r.all_cooldown_events} | "
            f"{r.unavailable_minutes} | {r.availability:.3f}% | {r.pad_triggers} |"
        )
    lines += [
        "",
        "## 残余场景：休息机直链被爬虫持续打（单独标注）",
        "",
        "一台休息机的直达链接泄露，爬虫每 10 分钟访问一次，它永远无法闲置暂停、"
        "运行钟持续累积。这是调度器从外部无法阻止的物理残余；下表看的是各档还剩多少余量。",
        "",
        "| 机器数 N | 双冷却次数 | 全冷却次数 | 不可用分钟 | 可用性 | PAD 触发 |",
        "|---|---|---|---|---|---|",
    ]
    for r in results:
        if r.scenario != "residual_crawler":
            continue
        lines.append(
            f"| {r.n} | {r.dual_cooldown_events} | {r.all_cooldown_events} | "
            f"{r.unavailable_minutes} | {r.availability:.3f}% | {r.pad_triggers} |"
        )
    lines += [
        "",
        "解读（如实，不挑好看的说）：",
        "",
        "- 极端场景全档双冷却/全冷却均为 0：相位错开 + 休息机禁探活 + PAD 提前交班"
        "在模型内消除了撞冷却；剩余不可用主要来自 API 故障期 Fail-Closed 无法交班、"
        "值班机撞上限冷却后等 API 恢复。",
        "- 2 台档可用性明显低一档：单机 down 12 小时期间只剩孤机，孤机每跑满上限就冷却"
        "60 分钟，无人接班。这是物理极限，不是调度 bug。且 2 台安全窗最紧"
        "（班长 180 分钟、两侧各避让 45 分钟只剩中间 90 分钟）。",
        "- 爬虫残余下只有 2 台出现全冷却；3 台出现 1 次双冷却但从未全冷却，"
        "4/5 台双冷却为 0。3 台是推荐档；4/5 台与 3 台的可用性差异在本模型里"
        "属于故障相位噪声量级，收益递减、运维面变大。",
        "- PAD 触发很多是预期行为：成功避开冷却就不会升档，上限停在 120 分钟，"
        "班次长期被 PAD 压短到 105 分钟。本工具包不故意触发冷却去换升档——"
        "那等于主动制造一次不可用窗口，是否值得由使用者自己判断。",
        "",
        "复现：`python3 sim/sim_n.py`（种子固定，输出应与上表一致）。",
        "",
    ]
    return "\n".join(lines)


def main() -> None:
    results: list[Result] = []
    for crawler in (False, True):
        for n in (2, 3, 4, 5):
            agg = Result(n=n, scenario="residual_crawler" if crawler else "extreme",
                         total_minutes=0)
            for seed in SEEDS:
                r = simulate(n, crawler=crawler, seed=seed)
                agg.dual_cooldown_events += r.dual_cooldown_events
                agg.all_cooldown_events += r.all_cooldown_events
                agg.unavailable_minutes += r.unavailable_minutes
                agg.pad_triggers += r.pad_triggers
                agg.total_minutes += r.total_minutes
            results.append(agg)
    text = render(results)
    print(text)
    out = Path(__file__).with_name("RESULTS.md")
    out.write_text(text, encoding="utf-8")
    print(f"written: {out}")


if __name__ == "__main__":
    main()
