# tribox-anticooldown-kit

[![CI](https://github.com/xuyi3258-byte/tribox-anticooldown-kit/actions/workflows/ci.yml/badge.svg)](https://github.com/xuyi3258-byte/tribox-anticooldown-kit/actions/workflows/ci.yml)

[中文](README.md) · English (this file, abridged — the Chinese README is authoritative)

Anti-cooldown rotation kit for free-tier hosts: rotate 2–5 machines that
"idle-pause, have a continuous-run cap, and enter forced cooldown past the
cap" so they **never cool down at the same time**.

> ⚠️ This is a general framework + adapter example, **not** a turnkey
> keep-alive program. Before deploying you must (1) wire the adapter to
> your platform's current API docs, (2) give the keeper a resident home,
> and (3) run shadow mode (log decisions, don't execute) for 1–2 weeks
> with zero divergence. All machine IDs/domains here are placeholders.

## Root cause: fake sleep aligns run clocks

The usual simultaneous-cooldown accident is not bad scheduling, it's
**probing**: a health-check script pings the resting machine every
minute, its idle timer keeps resetting, it never pauses, and its
continuous-run clock accumulates in lockstep with the duty machine —
both hit the cap together. Two iron rules follow:

- **Never probe resting machines** — no ping, no public-URL checks, no
  load-balancer health checks against all backends. The ingress layer
  only reads the keeper-pushed current target (+ fence); it never scans
  backends itself.
- **Fail-Closed** — unknown API state means touch nothing: no start, no
  resume, no suspend. A late handover beats a manufactured alignment.

## Mechanisms

- **Duty-start phase offset = one effective shift** per machine, so run clocks never line up.
- **Effective duty** = `min(shift, cap − PAD)`, PAD = Pre-emptive
  Avoidance Deadline (handover buffer, default **15 min**). Cap 120 +
  shift 180 → effective duty 105.
- **`may_touch` gate**: the single probing entry point, Fail-Closed.
- **Monotonic fencing token**: only the current holder may act; stale
  or over-ceiling tokens are rejected. Issue tokens from a strongly
  consistent single-writer store — eventually-consistent KV is a
  distribution cache, not an arbitration lock.
- **Pending deploy queue**: supersedes only the same target, never
  truncates, atomic writes.
- **External sentinel** (optional): probes only the duty machine, wakes
  at most one machine after sustained loss of contact, defaults to
  credential-free `probe_only` mode.
- **Feasibility formulas** (resting window > idle threshold + prewarm +
  margin; cooldown coverable by the others; PAD absorbs scheduler
  jitter) — checkable in code via `scheduler.rotation_feasibility`.
- **Cold recovery** after a long API outage: freeze one tick, reconcile
  against platform state, rebuild phases from reality, bump the fence,
  then resume rotation. Never replay the pre-outage timetable blindly.

## Quick start

```bash
python3 -m unittest discover -s tests -v
node --test tests/sentinel.test.mjs
python3 sim/sim_n.py        # fixed-seed extreme simulation, N=2..5
cp config.example.json config.json   # placeholders only; secrets via env
```

Then: verify the adapter read-only against the real API, shadow-run
1–2 weeks against the quantified acceptance table in the Chinese
README, and only then enable `execute()`. Deployment checklist:
[docs/deployment.md](docs/deployment.md) (Chinese). Security model:
[SECURITY.md](SECURITY.md). Changes: [CHANGELOG.md](CHANGELOG.md).

Simulation results (author's fault model, fixed seeds — not an SLA):
extreme scenario zero dual/all-cooldown at every N; see
`sim/RESULTS.md`. N=3 is the recommended tier; N=2 works with the
thinnest margin.

## License

MIT, see [LICENSE](LICENSE).
