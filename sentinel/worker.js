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
//
// Positioning (pick this consciously): this sentinel handles ONE case
// -- the keeper is alive and heartbeating, but the duty machine it
// named is unreachable (wake mode: wake the named standby once;
// probe_only: raise needsWake for an alert channel).  If heartbeats
// STOP (keeper dead), the duty assignment is untrusted -- the named
// machine may now be resting -- so the sentinel probes NOTHING and
// wakes NOTHING; it only raises needsWake / heartbeat_stale.  It is
// therefore NOT a no-keeper fallback that resurrects a rotation by
// itself: pair it with an independent keeper-liveness alert (watch
// needsWake + heartbeat age via /status) whose job is to restart the
// keeper.  Waking a machine on a stale assignment is exactly how
// resting clocks get aligned.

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
const MAX_SEQ = 1_000_000_000; // absolute seq cap (cf. MAX_FENCE)
const MAX_SEQ_JUMP = 100_000; // seq leap cap, same value as keeper MAX_SEQ_JUMP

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
    const credential = (env[`PROVIDER_CREDENTIAL_${machine.account}`] || "").trim();
    const base = (env[`PROVIDER_API_BASE_${machine.account}`] || env.PROVIDER_API_BASE || "").trim();
    return credential && base ? { base, credential } : null;
  }
  const base = (env.PROVIDER_API_BASE || "").trim();
  const credential = (env.PROVIDER_CREDENTIAL || "").trim();
  return base && credential ? { base, credential } : null;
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
  if (rateBuckets.size > 10000) {
    // Evict expired minute buckets first -- clearing everything
    // would hand every abuser a fresh allowance at once.  If a
    // same-minute flood still exceeds the cap, evict oldest-inserted
    // buckets so the Map itself cannot grow without bound.
    for (const k of rateBuckets.keys()) {
      if (!k.endsWith(`:${minute}`)) rateBuckets.delete(k);
    }
    for (const k of rateBuckets.keys()) {
      if (rateBuckets.size <= 10000) break;
      if (k !== key) rateBuckets.delete(k);
    }
  }
  return count > RATE_LIMIT_PER_MINUTE;
}

async function tokenOk(request, env) {
  const presented = (request.headers.get("x-sentinel-token") || "").trim();
  const expected = (env.SENTINEL_TOKEN || "").trim();
  if (!expected) return false;
  // Compare fixed-length SHA-256 digests so neither length nor
  // prefix leaks through timing.
  const enc = new TextEncoder();
  const [a, b] = await Promise.all([
    crypto.subtle.digest("SHA-256", enc.encode(presented)),
    crypto.subtle.digest("SHA-256", enc.encode(expected)),
  ]);
  const av = new Uint8Array(a), bv = new Uint8Array(b);
  let diff = 0;
  for (let i = 0; i < av.length; i++) diff |= av[i] ^ bv[i];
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
    (s) => s && Number.isSafeInteger(s.fence) && s.fence >= 0 && s.fence <= MAX_FENCE
      && Number.isSafeInteger(s.seq) && s.seq >= 0 && s.seq <= MAX_SEQ
      && (s.updatedAt == null || Number.isFinite(s.updatedAt))
      && (s.lastHeartbeatAt == null || Number.isFinite(s.lastHeartbeatAt))
      && typeof s.dutyId === "string" && s.dutyId.length > 0
      && (s.consecutiveFailures == null
          || (Number.isSafeInteger(s.consecutiveFailures) && s.consecutiveFailures >= 0))
      && (s.dutyResumedAt == null || Number.isFinite(s.dutyResumedAt))
      && (s.lastWakeAttemptAt == null || Number.isFinite(s.lastWakeAttemptAt))
      && (s.platformStatusStale == null || typeof s.platformStatusStale === "boolean")
  );
  if (!valid.length) return null;
  valid.sort((a, b) =>
    (a.fence - b.fence) || ((a.seq || 0) - (b.seq || 0)) ||
    ((a.updatedAt || 0) - (b.updatedAt || 0)));
  return valid[valid.length - 1];
}

async function writeState(env, state) {
  if (!Number.isSafeInteger(state.fence) || state.fence < 0 || state.fence > MAX_FENCE) {
    throw new Error("fence out of range");
  }
  await env.SENTINEL_KV.put(STATE_KEY, JSON.stringify(state));
  try {
    await caches.default.put(
      new Request("https://sentinel-state.example.com/" + STATE_KEY),
      new Response(JSON.stringify(state), { headers: { "content-type": "application/json",
        // Internal virtual URL, never served externally: it MUST be
        // cacheable or the Cache API redundancy layer is a no-op.
        // (HTTP responses to clients keep NO_STORE, see below.)
        "cache-control": "public, max-age=3600" } })
    );
  } catch (_) { /* KV is the durable copy */ }
}

function machinesFromEnv(env) {
  // Turnkey: keeper_main --generate-sentinel writes SENTINEL_MACHINES_JSON
  // derived from config.json; fall back to the placeholder table above.
  try {
    const parsed = JSON.parse((env && env.SENTINEL_MACHINES_JSON) || "null");
    if (Array.isArray(parsed) && parsed.length >= 2 &&
        parsed.every((m) => m && typeof m.id === "string" && m.id &&
          (m.role === "service" || m.role === "coordinator") &&
          typeof m.baseUrl === "string")) return parsed;
  } catch (_) { /* fall through to defaults */ }
  return MACHINES;
}

function machineById(id, env) {
  return machinesFromEnv(env).find((m) => m.id === id) || null;
}

// Probe ONLY the duty machine's health endpoint.  Never call this for
// resting/coordinator machines.
async function dutyHealthy(duty) {
  try {
    // redirect:"manual": a platform sleep/landing page answering
    // 302->200 must not count as the duty machine being healthy.
    const res = await fetch(duty.baseUrl.replace(/\/+$/, "") + "/health", {
      redirect: "manual",
      signal: AbortSignal.timeout(8000),
    });
    if (res.status < 200 || res.status >= 300) { await res.body?.cancel().catch(() => {}); return false; }
    // A parked/sleep page can still answer 200 with HTML.  Require
    // the machine's own health contract: JSON with ok === true
    // (adapt to your service's health payload / custom header).
    const body = await res.json().catch(() => null);
    return Boolean(body) && body.ok === true;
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
  let base;
  try {
    const u = new URL(cred.base);
    if (u.protocol !== "https:" || u.username || u.password || u.search || u.hash) {
      return { ok: false, reason: "provider_base_invalid" };
    }
    base = u.origin + u.pathname.replace(/\/+$/, "");
  } catch (_) {
    return { ok: false, reason: "provider_base_invalid" };
  }
  try {
    // redirect:"manual" + 2xx-only: never let a redirect carry the
    // Bearer credential to another host.
    const res = await fetch(`${base}/machines/${encodeURIComponent(machine.id)}/resume`, {
      method: "POST",
      redirect: "manual",
      headers: {
        authorization: `Bearer ${cred.credential}`,
        "content-type": "application/json",
        // One key per wake attempt window; providers that honour it
        // dedupe a retried resume (see contract table in README).
        "idempotency-key": `sentinel-wake-${machine.id}-${Math.floor(Date.now() / WAKE_RETRY_COOLDOWN_MS)}`,
      },
      body: "{}",
      signal: AbortSignal.timeout(10000),
    });
    const ok = res.status >= 200 && res.status < 300;
    await res.body?.cancel().catch(() => {});
    return { ok, reason: `provider_status_${res.status}` };
  } catch (_) {
    return { ok: false, reason: "provider_fetch_error" };
  }
}

// KV has no CAS: a heartbeat landing mid-tick must not be clobbered
// by the tick's stale copy (lost update could resurrect an old duty
// assignment).  Re-read before writing; if (fence, seq,
// lastHeartbeatAt) moved, abandon this tick's write -- the next
// cron tick re-evaluates from fresh state.  The fundamental fix is
// a single-writer store (e.g. Durable Objects); see README.
async function writeStateIfUnchanged(env, state, readVersion) {
  const current = await readState(env);
  const version = current
    ? `${current.fence}:${current.seq || 0}:${current.lastHeartbeatAt || 0}`
    : null;
  if (version !== readVersion) return false;
  const { _readVersion, ...persisted } = state;
  persisted.updatedAt = Date.now();
  await writeState(env, persisted);
  return true;
}

async function scheduledTick(env) {
  const state = await readState(env);
  if (!state || !state.dutyId) return { action: "none", reason: "no_state" };
  state._readVersion = `${state.fence}:${state.seq || 0}:${state.lastHeartbeatAt || 0}`;
  const duty = machineById(state.dutyId, env);
  if (!duty) return { action: "none", reason: "unknown_duty" };
  // A stale heartbeat means the duty assignment may have rotated:
  // probing the named machine could wake a now-resting machine.
  // Fail closed -- probe nothing, wake nothing, flag needsWake.
  // Staleness is judged ONLY by lastHeartbeatAt (set solely by
  // POST /heartbeat).  updatedAt is refreshed by cron ticks
  // themselves; using it here would make stale never trigger and
  // the sentinel would probe a long-rotated duty assignment.
  if (Date.now() - (state.lastHeartbeatAt || 0) > HEARTBEAT_STALE_MS) {
    if (!state.needsWake || state.lastWakeReason !== "heartbeat_stale") {
      state.needsWake = true; state.lastWakeReason = "heartbeat_stale";
      await writeStateIfUnchanged(env, state, state._readVersion);
    }
    return { action: "none", reason: "heartbeat_stale", needsWake: true };
  }

  // Platform says down/suspended?  Verify against the health endpoint
  // before believing it -- status can lag, and a needless wake aligns
  // two run clocks.
  // A stale down/suspended is not a realtime down: never let it
  // drive wake decisions as if it were current.
  const platformSaysDown = !state.platformStatusStale &&
    (state.platformStatus === "down" || state.platformStatus === "suspended");
  const healthy = await dutyHealthy(duty);
  if (healthy) {
    if (state.consecutiveFailures || state.needsWake) {
      state.consecutiveFailures = 0;
      state.needsWake = false;
      if (state.lastWakeReason === "heartbeat_stale") state.lastWakeReason = null;
      state.updatedAt = Date.now();
      await writeStateIfUnchanged(env, state, state._readVersion);
    }
    return { action: "none", reason: platformSaysDown ? "status_lag_health_ok" : "duty_healthy" };
  }

  // Cold-start tolerance: a duty machine that was resumed moments ago
  // is not dead, it is booting.  Wait out the tolerance window and
  // require consecutive failures before waking anyone.
  const sinceResume = Date.now() - (state.dutyResumedAt || 0);
  if (sinceResume < COLD_START_TOLERANCE_MS) {
    // Booting, not dead: do NOT accumulate failures during the
    // tolerance window, or the first probe after it expires
    // instantly crosses the threshold and wakes a standby.
    return { action: "wait", reason: "cold_start_tolerance",
             failures: state.consecutiveFailures || 0 };
  }
  state.consecutiveFailures = (state.consecutiveFailures || 0) + 1;
  state.updatedAt = Date.now();
  if (state.consecutiveFailures < FAILURE_THRESHOLD) {
    await writeStateIfUnchanged(env, state, state._readVersion);
    return { action: "wait", reason: "failure_threshold_wait", failures: state.consecutiveFailures };
  }

  // Wake at most one standby: the designated next duty, nothing else.
  const standby = machineById(state.nextDutyId, env);
  // Only a service machine may be woken as cover -- never the
  // coordinator (its clock must stay decoupled from service shifts).
  if (!standby || standby.id === duty.id || standby.role !== "service") {
    state.needsWake = true;
    state.lastWakeReason = "no_standby_configured";
    await writeStateIfUnchanged(env, state, state._readVersion);
    return { action: "none", reason: "no_standby_configured" };
  }
  // Bound failed wake attempts: a provider outage or rate limit must
  // not turn the cron into a hammer.  needsWake stays set meanwhile.
  const sinceAttempt = Date.now() - (state.lastWakeAttemptAt || 0);
  // Cooldown binds after EVERY attempt, success included: a wake
  // that "succeeded" but did not restore service must not be
  // re-resumed every cron minute.
  if (sinceAttempt < WAKE_RETRY_COOLDOWN_MS) {
    await writeStateIfUnchanged(env, state, state._readVersion);
    return { action: "wait", reason: "wake_retry_cooldown", needsWake: Boolean(state.needsWake) };
  }
  // The health probe above can block ~8s; a handover heartbeat may
  // have landed meanwhile.  Waking on the stale assignment would
  // resume a now-resting machine with no lastWake record (the
  // version-checked write below would be abandoned).  Re-read and
  // re-validate assignment + heartbeat freshness BEFORE waking.
  const latest = await readState(env);
  const latestVersion = latest
    ? `${latest.fence}:${latest.seq || 0}:${latest.lastHeartbeatAt || 0}`
    : null;
  if (latestVersion !== state._readVersion) {
    return { action: "none", reason: "state_changed_before_wake" };
  }
  if (Date.now() - (latest.lastHeartbeatAt || 0) > HEARTBEAT_STALE_MS) {
    return { action: "none", reason: "heartbeat_stale", needsWake: true };
  }
  let result;
  try {
    result = await wakeMachine(env, standby);
  } catch (_) {
    result = { ok: false, reason: "wake_exception" };
  }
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
  await writeStateIfUnchanged(env, state, state._readVersion);
  const attempted = result.ok || result.reason.startsWith("provider_status_")
    || result.reason === "provider_fetch_error" || result.reason === "wake_exception";
  return { action: attempted ? "wake_one" : "none", machine: standby.id,
           needsWake: state.needsWake, ...result };
}

const NO_STORE = { "cache-control": "no-store" };
function text(body, status) { return new Response(body, { status, headers: NO_STORE }); }
function json(body, status = 200) {
  return Response.json(body, { status, headers: NO_STORE });
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    // Rate-limit BEFORE token checks so unauthenticated floods are
    // blunted before any crypto/KV work.
    if (rateLimited(request)) return text("rate limited", 429);

    if (url.pathname === "/health") {
      return json({ ok: true });
    }

    // Everything below requires the header token.  Tokens in the query
    // string are rejected outright so they never land in access logs.
    if (url.searchParams.has("token")) {
      return text("token must be sent via header", 400);
    }
    if (!(await tokenOk(request, env))) return text("unauthorized", 401);

    if (url.pathname === "/heartbeat" && request.method === "POST") {
      const body = await request.json().catch(() => null);
      const dutyMachine = body && machineById(body.dutyId, env);
      if (!dutyMachine || dutyMachine.role !== "service") {
        return text("bad heartbeat", 400);
      }
      if (body.nextDutyId != null) {
        const next = machineById(body.nextDutyId, env);
        if (!next || next.role !== "service" || next.id === body.dutyId) {
          return text("bad nextDutyId", 400);
        }
      }
      if (!Number.isSafeInteger(body.fence) || body.fence < 0 || body.fence > MAX_FENCE) {
        return text("fence out of range", 400);
      }
      // seq is the keeper's GLOBAL monotonic heartbeat sequence
      // (one counter for the whole rotation, not per machine).
      // Missing/null/float/string/negative seq must not bypass
      // replay protection by being coerced to 0.
      if (!Number.isSafeInteger(body.seq) || body.seq < 0 ||
          body.seq > MAX_SEQ) {
        return text("seq must be a non-negative integer within cap", 400);
      }
      const PLATFORM_STATUSES = ["running", "suspended", "cooldown", "down", "unknown"];
      // A "-stale" variant (e.g. "down-stale") is a DIFFERENT fact
      // from the live status: keep the stale marker instead of
      // compressing it into the base enum and acting as if it were
      // realtime.  Unknown enums reject the WHOLE packet (400) --
      // never pass them through or drop just the field.
      let platformStatus = "unknown";
      let platformStatusStale = false;
      if (body.platformStatus != null) {
        const raw = body.platformStatus;
        const staleBase = typeof raw === "string" && raw.endsWith("-stale")
          ? raw.slice(0, -6) : null;
        if (typeof raw !== "string" || raw.length > 32 ||
            !(PLATFORM_STATUSES.includes(raw) ||
              (staleBase && staleBase !== "unknown" &&
               PLATFORM_STATUSES.includes(staleBase)))) {
          return text("bad platformStatus", 400);
        }
        platformStatus = staleBase || raw;
        platformStatusStale = Boolean(staleBase);
      }
      const current = await readState(env);
      if (current && body.fence < current.fence) {
        return text("stale fence", 409);
      }
      // Seq jump cap (cf. fence jump): one buggy/compromised
      // heartbeat must not leap seq so far that every legitimate
      // keeper heartbeat is "stale" forever.  Applies across fence
      // changes too; a seq RESET is only allowed with a fence bump
      // (same-fence stale check below), never a leap.
      if (current && body.seq > (current.seq || 0) + MAX_SEQ_JUMP) {
        return text("seq jump too large", 409);
      }
      // Same fence, older/equal seq = replayed heartbeat; accepting it
      // would roll duty assignment backwards.
      // Same fence: seq must strictly advance GLOBALLY, whatever
      // dutyId the packet claims -- otherwise a replayed packet
      // naming a different duty machine rolls the assignment back.
      if (current && body.fence === current.fence &&
          body.seq <= (current.seq || 0)) {
        return text("stale seq", 409);
      }
      // A duty change means the failure history belongs to the OLD
      // duty machine.  Carrying consecutiveFailures/needsWake across
      // a handover would let one slow cold-start probe of the new
      // duty machine trigger an immediate wake of the resting
      // standby -- exactly the clock alignment this kit prevents.
      // dutyResumedAt is epoch SECONDS on the wire (Python keeper
      // convention); values already in milliseconds are accepted,
      // absurd future values are rejected instead of stretching
      // the cold-start tolerance.
      let dutyResumedAtMs = null;
      if (body.dutyResumedAt != null) {
        if (!Number.isFinite(body.dutyResumedAt) || body.dutyResumedAt < 0) {
          return text("bad dutyResumedAt", 400);
        }
        dutyResumedAtMs = body.dutyResumedAt < 1e11
          ? body.dutyResumedAt * 1000 : body.dutyResumedAt;
        if (dutyResumedAtMs > Date.now() + 5 * 60 * 1000) {
          return text("dutyResumedAt too far in future", 400);
        }
        dutyResumedAtMs = Math.min(dutyResumedAtMs, Date.now());
      }
      const dutyChanged = Boolean(current) && current.dutyId !== body.dutyId;
      const recoveredFromStale = Boolean(current)
        && current.lastWakeReason === "heartbeat_stale";
      const state = {
        dutyId: body.dutyId,
        nextDutyId: body.nextDutyId || null,
        fence: body.fence,
        seq: body.seq,
        platformStatus,
        platformStatusStale,
        // Clamp to now: a keeper clock running ahead of the Worker
        // must not push dutyResumedAt into the future and stretch
        // the cold-start tolerance (delaying a needed wake).
        dutyResumedAt: dutyResumedAtMs != null && dutyResumedAtMs > 0
          ? dutyResumedAtMs
          : (dutyChanged ? Date.now() : (current && current.dutyResumedAt) || 0),
        consecutiveFailures: (dutyChanged || recoveredFromStale)
          ? 0 : (current ? current.consecutiveFailures || 0 : 0),
        needsWake: (dutyChanged || recoveredFromStale)
          ? false : (current ? Boolean(current.needsWake) : false),
        // Wake bookkeeping belongs to the old duty's incident;
        // carrying it across a handover would suppress (or
        // misattribute) the new duty's first wake.
        lastWakeAttemptAt: dutyChanged ? 0 : (current ? current.lastWakeAttemptAt || 0 : 0),
        lastWakeId: dutyChanged ? null : (current ? current.lastWakeId || null : null),
        lastWakeReason: (dutyChanged || recoveredFromStale)
          ? null : (current ? current.lastWakeReason || null : null),
        lastWakeAt: dutyChanged ? null : (current ? current.lastWakeAt || null : null),
        lastHeartbeatAt: Date.now(),
        updatedAt: Date.now(),
      };
      await writeState(env, state);
      return json({ ok: true });
    }

    if (url.pathname === "/status" && request.method === "GET") {
      const state = await readState(env);
      return json({ ok: true, mode: sentinelMode(env), state });
    }

    return text("not found", 404);
  },

  async scheduled(event, env, ctx) {
    ctx.waitUntil(scheduledTick(env));
  },
};
