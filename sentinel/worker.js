// Generic external sentinel (Cloudflare Workers style).
//
// Purpose: an outside watchdog for the case where every machine is
// asleep at once and no keeper is running to wake one.  It is a last
// resort, not a scheduler:
//
//   * It only ever probes the current DUTY machine.  Resting and
//     coordinator machines are protected: probing them wakes them
//     ("fake sleep"), aligns run clocks, and causes the simultaneous
//     cooldown this kit exists to prevent.  Protection applies to
//     every role, not just service machines.
//   * It wakes at most ONE machine, only after the duty machine has
//     been unreachable past a cold-start tolerance window.
//   * If the platform API says the duty machine is down/suspended,
//     it still checks the health endpoint before waking a standby:
//     platform status can lag reality, and waking a second machine
//     while the first is actually serving aligns their clocks.
//   * Fencing tokens above MAX_FENCE are rejected, never adopted.
//   * Public endpoints are rate-limited; the shared token is accepted
//     ONLY via the X-Sentinel-Token request header, never in a URL
//     (URLs end up in logs).
//
// Configuration is all placeholders: replace the example.com hosts and
// machine ids, bind a KV namespace as SENTINEL_KV, and set the
// SENTINEL_TOKEN secret via your platform's secret store (never in
// code).  The wake call itself is provider-specific: implement
// wakeMachine() against your provider's API with a credential taken
// from an environment secret.
//
// ⚠️  EXAMPLE, NOT TURNKEY -- pick ONE of two deployment modes:
//
//   Mode A (wake-capable): implement wakeMachine() for your provider
//   and store the provider credential ONLY as a Worker secret
//   (e.g. `wrangler secret put PROVIDER_CREDENTIAL`), never in code,
//   wrangler.toml vars, or the repo.  Understand the risk you accept:
//   whoever compromises this Worker can wake/suspend your machines.
//   Scope the credential as narrowly as the provider allows.
//
//   Mode B (probe-only, no provider credential): leave
//   PROVIDER_API_BASE / PROVIDER_CREDENTIAL unset.  wakeMachine()
//   then returns provider_not_configured and the sentinel can only
//   observe the duty machine and record state -- it cannot wake
//   anything.  Pair it with an external keeper/alert channel that
//   does the waking.  This is the safer default if you do not want
//   platform credentials living in a third-party Worker at all.
//
// Either way the sentinel is a last resort, not the keeper: it cannot
// run the rotation schedule, and it must never probe resting machines.

const MACHINES = [
  { id: "machine-a", role: "service", baseUrl: "https://machine-a.example.com" },
  { id: "machine-b", role: "service", baseUrl: "https://machine-b.example.com" },
  { id: "machine-c", role: "coordinator", baseUrl: "https://machine-c.example.com" },
];

const MAX_FENCE = 1_000_000_000;
const COLD_START_TOLERANCE_MS = 5 * 60 * 1000; // tolerate slow cold starts
const FAILURE_THRESHOLD = 3; // consecutive failed probes before waking
const RATE_LIMIT_PER_MINUTE = 30;
const STATE_KEY = "sentinel-state-v1";

// Isolate-local rate limiter.  It resets when the isolate recycles;
// that is acceptable for blunting casual abuse of public endpoints.
// Put a real rate-limiting rule in front for anything stronger.
const rateBuckets = new Map();

function rateLimited(request) {
  const ip = request.headers.get("cf-connecting-ip") || "unknown";
  const minute = Math.floor(Date.now() / 60000);
  const key = `${ip}:${minute}`;
  const count = (rateBuckets.get(key) || 0) + 1;
  rateBuckets.set(key, count);
  if (rateBuckets.size > 10000) rateBuckets.clear();
  return count > RATE_LIMIT_PER_MINUTE;
}

function tokenOk(request, env) {
  const presented = request.headers.get("x-sentinel-token");
  return Boolean(env.SENTINEL_TOKEN) && presented === env.SENTINEL_TOKEN;
}

// State is kept in both KV (durable) and the Cache API (fast).  Read
// both and take the newer by (fence, seq, updatedAt): either store can
// lag, and acting on a stale duty assignment means probing a resting
// machine.
async function readState(env) {
  const candidates = [];
  try {
    const kv = await env.SENTINEL_KV.get(STATE_KEY, "json");
    if (kv) candidates.push(kv);
  } catch (_) { /* fall through to cache */ }
  try {
    const hit = await caches.default.match(new Request("https://sentinel-state.example.com/" + STATE_KEY));
    if (hit) candidates.push(await hit.json());
  } catch (_) { /* KV copy may still exist */ }
  const valid = candidates.filter(
    (s) => s && Number.isInteger(s.fence) && s.fence >= 0 && s.fence <= MAX_FENCE
  );
  if (!valid.length) return null;
  valid.sort((a, b) =>
    (a.fence - b.fence) || ((a.seq || 0) - (b.seq || 0)) ||
    ((a.updatedAt || 0) - (b.updatedAt || 0)));
  return valid[valid.length - 1];
}

async function writeState(env, state) {
  if (!Number.isInteger(state.fence) || state.fence < 0 || state.fence > MAX_FENCE) {
    throw new Error("fence out of range");
  }
  await env.SENTINEL_KV.put(STATE_KEY, JSON.stringify(state));
  try {
    await caches.default.put(
      new Request("https://sentinel-state.example.com/" + STATE_KEY),
      new Response(JSON.stringify(state), { headers: { "content-type": "application/json" } })
    );
  } catch (_) { /* KV is the durable copy */ }
}

function machineById(id) {
  return MACHINES.find((m) => m.id === id) || null;
}

// Probe ONLY the duty machine's health endpoint.  Never call this for
// resting/coordinator machines.
async function dutyHealthy(duty) {
  try {
    const res = await fetch(duty.baseUrl + "/health", {
      signal: AbortSignal.timeout(8000),
    });
    return res.ok;
  } catch (_) {
    return false;
  }
}

// Provider-specific wake.  Placeholder shape only: the path and auth
// header below are a generalised example -- verify both against your
// provider's current API docs before use.  Call the resume/start API
// for exactly this one machine, with the credential read from env (a
// Worker secret binding), never hard-coded, never in a URL.  If the
// env vars are unset this is Mode B (probe-only) and wakes nothing.
async function wakeMachine(env, machine) {
  if (!env.PROVIDER_API_BASE || !env.PROVIDER_CREDENTIAL) {
    return { ok: false, reason: "provider_not_configured" };
  }
  const res = await fetch(`${env.PROVIDER_API_BASE}/machines/${machine.id}/resume`, {
    method: "POST",
    headers: { authorization: `Bearer ${env.PROVIDER_CREDENTIAL}` },
    signal: AbortSignal.timeout(10000),
  });
  return { ok: res.ok, reason: `provider_status_${res.status}` };
}

async function scheduledTick(env) {
  const state = await readState(env);
  if (!state || !state.dutyId) return { action: "none", reason: "no_state" };
  const duty = machineById(state.dutyId);
  if (!duty) return { action: "none", reason: "unknown_duty" };

  // Platform says down/suspended?  Verify against the health endpoint
  // before believing it -- status can lag, and a needless wake aligns
  // two run clocks.
  const platformSaysDown = state.platformStatus === "down" || state.platformStatus === "suspended";
  const healthy = await dutyHealthy(duty);
  if (healthy) {
    if (state.consecutiveFailures) {
      state.consecutiveFailures = 0;
      state.updatedAt = Date.now();
      await writeState(env, state);
    }
    return { action: "none", reason: platformSaysDown ? "status_lag_health_ok" : "duty_healthy" };
  }

  // Cold-start tolerance: a duty machine that was resumed moments ago
  // is not dead, it is booting.  Wait out the tolerance window and
  // require consecutive failures before waking anyone.
  const sinceResume = Date.now() - (state.dutyResumedAt || 0);
  state.consecutiveFailures = (state.consecutiveFailures || 0) + 1;
  state.updatedAt = Date.now();
  if (sinceResume < COLD_START_TOLERANCE_MS || state.consecutiveFailures < FAILURE_THRESHOLD) {
    await writeState(env, state);
    return { action: "wait", reason: "cold_start_tolerance", failures: state.consecutiveFailures };
  }

  // Wake at most one standby: the designated next duty, nothing else.
  const standby = machineById(state.nextDutyId);
  if (!standby || standby.id === duty.id) {
    await writeState(env, state);
    return { action: "none", reason: "no_standby_configured" };
  }
  const result = await wakeMachine(env, standby);
  state.consecutiveFailures = 0;
  state.lastWakeAt = Date.now();
  state.lastWakeId = standby.id;
  await writeState(env, state);
  return { action: "wake_one", machine: standby.id, ...result };
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    if (url.pathname === "/health") {
      if (rateLimited(request)) return new Response("rate limited", { status: 429 });
      return Response.json({ ok: true });
    }

    // Everything below requires the header token.  Tokens in the query
    // string are rejected outright so they never land in access logs.
    if (url.searchParams.has("token")) {
      return new Response("token must be sent via header", { status: 400 });
    }
    if (!tokenOk(request, env)) return new Response("unauthorized", { status: 401 });
    if (rateLimited(request)) return new Response("rate limited", { status: 429 });

    if (url.pathname === "/heartbeat" && request.method === "POST") {
      const body = await request.json().catch(() => null);
      if (!body || !machineById(body.dutyId)) {
        return new Response("bad heartbeat", { status: 400 });
      }
      if (!Number.isInteger(body.fence) || body.fence < 0 || body.fence > MAX_FENCE) {
        return new Response("fence out of range", { status: 400 });
      }
      const current = await readState(env);
      if (current && body.fence < current.fence) {
        return new Response("stale fence", { status: 409 });
      }
      const state = {
        dutyId: body.dutyId,
        nextDutyId: body.nextDutyId || null,
        fence: body.fence,
        seq: Number.isInteger(body.seq) ? body.seq : 0,
        platformStatus: body.platformStatus || "unknown",
        dutyResumedAt: body.dutyResumedAt || (current && current.dutyResumedAt) || 0,
        consecutiveFailures: current ? current.consecutiveFailures || 0 : 0,
        updatedAt: Date.now(),
      };
      await writeState(env, state);
      return Response.json({ ok: true });
    }

    if (url.pathname === "/status" && request.method === "GET") {
      const state = await readState(env);
      return Response.json({ ok: true, state });
    }

    return new Response("not found", { status: 404 });
  },

  async scheduled(event, env, ctx) {
    ctx.waitUntil(scheduledTick(env));
  },
};
