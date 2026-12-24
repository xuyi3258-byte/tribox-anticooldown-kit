# tribox-anticooldown-kit

[![CI](https://github.com/xuyi3258-byte/tribox-anticooldown-kit/actions/workflows/ci.yml/badge.svg)](https://github.com/xuyi3258-byte/tribox-anticooldown-kit/actions/workflows/ci.yml)

[中文](README.md) · English (this file, abridged — the Chinese README is authoritative)

Anti-cooldown rotation kit for free-tier hosts: rotate 2–5 machines that
"idle-pause, have a continuous-run cap, and enter forced cooldown past the
cap" so they **never cool down at the same time**.

> **Turnkey, but not zero-config.** `--init` generates the config and
> `.env` template; fill them in, verify read-only with `--check`, run in
> the default shadow mode, and only add `--execute` after shadow
> comparison passes. You still must provide three things: (1) your
> platform API keys (plus machine IDs / account mapping), (2) a resident
> home for the keeper, and (3) how ingress traffic switches to the duty
> machine. All machine IDs/domains here are placeholders; real keys go
> only in `.env`/secrets, never in the repo.

## 5-minute quick start (to shadow mode)

```bash
git clone https://github.com/xuyi3258-byte/tribox-anticooldown-kit.git
cd tribox-anticooldown-kit
python3 examples/keeper_main.py --init    # generates config.json + .env template
# Fill in machine IDs / account mapping in config.json and API keys in .env.
# Generic platforms: edit the `platform` section of config.json
# (API base/paths/auth/state mapping) — no scheduler code changes.
python3 examples/keeper_main.py --check   # read-only: config + machine states
python3 examples/keeper_main.py           # default shadow loop (log only)
python3 examples/keeper_main.py --once    # …or a single shadow tick
python3 examples/keeper_main.py --execute # only after shadow passes (1–2 weeks advised)
```

Run it resident via the Docker, systemd (`keeper.service`/`keeper.timer`),
or cron (`keeper.cron.example`, `flock`-guarded) templates in
`examples/deploy/` — shadow first, then add `--execute` in the same setup.
The external sentinel is optional: its one-click deploy script in
`examples/deploy/` defaults to `probe_only` (no platform credentials,
probes only the duty machine, records `needsWake`).

"5 minutes" gets you to shadow mode, not to execution. The iron rules
stand: never probe resting machines, Fail-Closed on unknown state, and
shadow-compare before executing.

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
- **Production-repair decision helpers** (pure functions in
  `src/scheduler.py`; see `docs/production-lessons.md` items 12-17,
  Chinese, incl. verification status): inventory completeness
  (optional `expected_machine_ids` contract in `load_config`),
  pending-push reconciliation before resend (peer record epoch >=
  owed clears without resending; parse failure never clears; no
  peer probing outside handover/effective-duty), multi-signature
  alert dedup decision (persistence/channel not included),
  just-woken unreachable alert grace, observation-only window
  counters (runtime emits `status_fetch_failed` only), and stale
  status-enum handling (never compressed into realtime; unknown
  enums reject the whole packet).
- **Cold recovery** after a long API outage: freeze one tick, reconcile
  against platform state, rebuild phases from reality, bump the fence,
  then resume rotation. Never replay the pre-outage timetable blindly.

## Self-checks and deployment

```bash
python3 -m unittest discover -s tests -v
node --test tests/sentinel.test.mjs
python3 sim/sim_n.py        # fixed-seed extreme simulation, N=2..5
```

Verify read-only (`--check`) against the real API, shadow-run 1–2 weeks
against the quantified acceptance table in the Chinese README, and only
then enable `--execute`. Deployment checklist:
[docs/deployment.md](docs/deployment.md) (Chinese). Security model:
[SECURITY.md](SECURITY.md). Changes: [CHANGELOG.md](CHANGELOG.md).

Simulation results (author's fault model, fixed seeds — not an SLA):
extreme scenario zero dual/all-cooldown at every N; see
`sim/RESULTS.md`. N=3 is the recommended tier; N=2 works with the
thinnest margin.

## License

MIT, see [LICENSE](LICENSE).
