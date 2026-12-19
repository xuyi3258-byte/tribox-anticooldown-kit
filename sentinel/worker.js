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
// ⚠️  EXAMPLE, NOT TURNKEY -- pick ONE of two deployment modes and
// set it explicitly with the SENTINEL_MODE env var / var binding:
//
//   Mode A (SENTINEL_MODE="wake"): implement wakeMachine() for your
//   provider and store provider credentials ONLY as Worker secrets,
//   never in code, wrangler.toml vars, or the repo.  With one
//   account per machine (the usual free-tier shape) a single
//   credential CANNOT wake the other accounts' machines, so bind
//   one secret per account -- PROVIDER_CREDENTIAL_A / _B / _C,
//   matching each machine's `account` label in MACHINES below
//   (PROVIDER_API_BASE may be shared, or per-account
//   PROVIDER_API_BASE_A / _B / _C).  A machine whose account has no
//   bound credential is never woken with another account's key.
//   Understand the risk you accept: whoever compromises this
//   Worker can wake/suspend ALL your machines.  Scope credentials
//   as narrowly as the provider allows.  The wake endpoint/header
//   in wakeMachine() is a generalised example, NOT verified
//   against any provider's real API -- adapt and read-only-verify
//   it first (see README).  For three-account setups Mode B is
//   strongly preferred: three platform keys in a third-party
//   Worker is a lot of blast radius for a last-resort watchdog.
//
//   Mode B (SENTINEL_MODE="probe_only", the safe default): no
//   provider credential at all.  The sentinel only probes the duty
//   machine and records state, including a needsWake flag (visible
//   via /status) when the duty machine stays unreachable past the
//   tolerance window.  It wakes nothing -- even if a stray
//   PROVIDER_CREDENTIAL happens to be bound, probe_only mode
//   refuses to use it.  Pair it with an external keeper/alert
//   channel that watches needsWake and does the waking.  This is
//   the safer default if you do not want platform credentials
//   living in a third-party Worker at all.
//
//   If SENTINEL_MODE is unset the sentinel defaults to
//   "probe_only" (least privilege): merely binding a credential
//   secret must never silently arm the wake path.  Waking requires
//   explicitly setting SENTINEL_MODE="wake".  Any other value
//   fails closed: nothing is woken.
//
// Either way the sentinel is a last resort, not the keeper: it cannot
// run the rotation schedule, and it must never probe resting machines.

const MACHINES = [
  { id: "machine-a", account: "A", role: "service", baseUrl: "https://machine-a.example.com" },
  { id: "machine-b", account: "B", role: "service", baseUrl: "https://machine-b.example.com" },
  { id: "machine-c", account: "C", role: "coordinator", baseUrl: "https://machine-c.example.com" },
];

const MAX_FENCE = 1_000_000_000;
const COLD_START_TOLERANCE_MS = 5 * 60 * 1000; // tolerate slow cold starts
const FAILURE_THRESHOLD = 3; // consecutive failed probes before waking
const RATE_LIMIT_PER_MINUTE = 30;
const STATE_KEY = "sentinel-state-v1";
const WAKE_RETRY_COOLDOWN_MS = 10 * 60 * 1000; // bound failed wake attempts
const HEARTBEAT_STALE_MS = 15 * 60 * 1000; // duty assignment older than this is untrusted

// Explicit mode switch (see header).  Unknown values fail closed.
function sentinelMode(env) {
  const raw = (env.SENTINEL_MODE || "").trim().toLowerCase();
  if (raw === "probe_only" || raw === "wake") return raw;
  if (raw) return "invalid";
  return "probe_only"; // least privilege: waking must be opted into
}

// Per-account credential lookup.  A machine with an `account` label
// uses ONLY that account's secret -- never another account's, and
// never the legacy single PROVIDER_CREDENTIAL.  Machines without a
// label (single-account setups) use the legacy pair.
function credentialFor(env, machine) {
  if (machine.account) {
    const credential = env[`PROVIDER_CREDENTIAL_${machine.account}`];
    const base = env[`PROVIDER_API_BASE_${machine.account}`] || env.PROVIDER_API_BASE;
    return credential && base ? { base, credential } : null;
  }
  return env.PROVIDER_API_BASE && env.PROVIDER_CREDENTIAL
    ? { base: env.PROVIDER_API_BASE, credential: env.PROVIDER_CREDENTIAL }
    : null;
}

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
  const presented = request.headers.get("x-sentinel-token") || "";
  const expected = env.SENTINEL_TOKEN || "";
  if (!expected || presented.length !== expected.length) return false;
  let diff = 0;
  for (let i = 0; i < expected.length; i++) {
    diff |= presented.charCodeAt(i) ^ expected.charCodeAt(i);
  }
  return diff === 0;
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
// Worker secret binding), never hard-coded, never in a URL.  In
// probe_only mode (Mode B) this refuses to wake anything, even if a
// credential is bound; the caller records needsWake instead.
async function wakeMachine(env, machine) {
  const mode = sentinelMode(env);
  if (mode === "probe_only") return { ok: false, reason: "probe_only_mode" };
  if (mode !== "wake") return { ok: false, reason: "invalid_sentinel_mode" };
  const cred = credentialFor(env, machine);
  if (!cred) {
    return {
      ok: false,
      reason: machine.account
        ? `provider_not_configured_for_account_${machine.account}`
        : "provider_not_configured",
    };
  }
  const res = await fetch(`${cred.base}/machines/${machine.id}/resume`, {
    method: "POST",
    headers: { authorization: `Bearer ${cred.credential}` },
    signal: AbortSignal.timeout(10000),
  });
  return { ok: res.ok, reason: `provider_status_${res.status}` };
}

async function scheduledTick(env) {
  const state = await readState(env);
  if (!state || !state.dutyId) return { action: "none", reason: "no_state" };
  const duty = machineById(state.dutyId);
  if (!duty) return { action: "none", reason: "unknown_duty" };
  // A stale heartbeat means the duty assignment may have rotated:
  // probing the named machine could wake a now-resting machine.
  // Fail closed -- probe nothing, wake nothing, flag needsWake.
  if (Date.now() - (state.updatedAt || 0) > HEARTBEAT_STALE_MS) {
    if (!state.needsWake) {
      state.needsWake = true; state.lastWakeReason = "heartbeat_stale";
      await writeState(env, state);
    }
    return { action: "none", reason: "heartbeat_stale", needsWake: true };
  }

  // Platform says down/suspended?  Verify against the health endpoint
  // before believing it -- status can lag, and a needless wake aligns
  // two run clocks.
  const platformSaysDown = state.platformStatus === "down" || state.platformStatus === "suspended";
  const healthy = await dutyHealthy(duty);
  if (healthy) {
    if (state.consecutiveFailures || state.needsWake) {
      state.consecutiveFailures = 0;
      state.needsWake = false;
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
  // Only a service machine may be woken as cover -- never the
  // coordinator (its clock must stay decoupled from service shifts).
  if (!standby || standby.id === duty.id || standby.role !== "service") {
    state.needsWake = true;
    state.lastWakeReason = "no_standby_configured";
    await writeState(env, state);
    return { action: "none", reason: "no_standby_configured" };
  }
  // Bound failed wake attempts: a provider outage or rate limit must
  // not turn the cron into a hammer.  needsWake stays set meanwhile.
  const sinceAttempt = Date.now() - (state.lastWakeAttemptAt || 0);
  if (state.needsWake && sinceAttempt < WAKE_RETRY_COOLDOWN_MS) {
    await writeState(env, state);
    return { action: "wait", reason: "wake_retry_cooldown", needsWake: true };
  }
  const result = await wakeMachine(env, standby);
  state.lastWakeAttemptAt = Date.now();
  state.lastWakeId = standby.id;
  state.lastWakeReason = result.reason;
  if (result.ok) {
    // Standby woke, but the duty machine is still unreachable:
    // keep the failure count truthful in /status.
    state.needsWake = false;
    state.lastWakeAt = Date.now();
  } else {
    // Probe-only mode lands here by design: record needsWake for the
    // external keeper/alert channel instead of pretending we woke
    // something.  Failures are NOT reset -- the duty machine is
    // still unreachable and /status must keep saying so.
    state.needsWake = true;
  }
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
      const dutyMachine = body && machineById(body.dutyId);
      if (!dutyMachine || dutyMachine.role !== "service") {
        return new Response("bad heartbeat", { status: 400 });
      }
      if (body.nextDutyId != null) {
        const next = machineById(body.nextDutyId);
        if (!next || next.role !== "service" || next.id === body.dutyId) {
          return new Response("bad nextDutyId", { status: 400 });
        }
      }
      if (!Number.isInteger(body.fence) || body.fence < 0 || body.fence > MAX_FENCE) {
        return new Response("fence out of range", { status: 400 });
      }
      const current = await readState(env);
      if (current && body.fence < current.fence) {
        return new Response("stale fence", { status: 409 });
      }
      // Same fence, older/equal seq = replayed heartbeat; accepting it
      // would roll duty assignment backwards.
      if (current && body.fence === current.fence &&
          Number.isInteger(body.seq) && body.seq <= (current.seq || 0) &&
          current.dutyId === body.dutyId) {
        return new Response("stale seq", { status: 409 });
      }
      // A duty change means the failure history belongs to the OLD
      // duty machine.  Carrying consecutiveFailures/needsWake across
      // a handover would let one slow cold-start probe of the new
      // duty machine trigger an immediate wake of the resting
      // standby -- exactly the clock alignment this kit prevents.
      const dutyChanged = Boolean(current) && current.dutyId !== body.dutyId;
      const state = {
        dutyId: body.dutyId,
        nextDutyId: body.nextDutyId || null,
        fence: body.fence,
        seq: Number.isInteger(body.seq) ? body.seq : 0,
        platformStatus: body.platformStatus || "unknown",
        // Clamp to now: a keeper clock running ahead of the Worker
        // must not push dutyResumedAt into the future and stretch
        // the cold-start tolerance (delaying a needed wake).
        dutyResumedAt: Number.isFinite(body.dutyResumedAt) && body.dutyResumedAt > 0
          ? Math.min(body.dutyResumedAt, Date.now())
          : (dutyChanged ? Date.now() : (current && current.dutyResumedAt) || 0),
        consecutiveFailures: dutyChanged ? 0 : (current ? current.consecutiveFailures || 0 : 0),
        needsWake: dutyChanged ? false : (current ? Boolean(current.needsWake) : false),
        lastWakeAttemptAt: current ? current.lastWakeAttemptAt || 0 : 0,
        lastWakeId: current ? current.lastWakeId || null : null,
        lastWakeReason: current ? current.lastWakeReason || null : null,
        updatedAt: Date.now(),
      };
      await writeState(env, state);
      return Response.json({ ok: true });
    }

    if (url.pathname === "/status" && request.method === "GET") {
      const state = await readState(env);
      return Response.json({ ok: true, mode: sentinelMode(env), state });
    }

    return new Response("not found", { status: 404 });
  },

  async scheduled(event, env, ctx) {
    ctx.waitUntil(scheduledTick(env));
  },
};
