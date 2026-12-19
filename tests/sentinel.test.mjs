// Node tests for sentinel/worker.js (no network: fetch/KV/Cache stubbed).
// Run: node --test tests/sentinel.test.mjs
import test from "node:test";
import assert from "node:assert/strict";

// worker.js uses the Cache API global; stub it before importing.
globalThis.caches = {
  default: {
    async match() { return null; },
    async put() {},
  },
};

const worker = (await import("../sentinel/worker.js")).default;

function makeEnv(extra = {}) {
  const store = new Map();
  return {
    store,
    env: {
      SENTINEL_TOKEN: "test-token-not-real",
      SENTINEL_KV: {
        async get(key) { return store.get(key) ?? null; },
        async put(key, value) { store.set(key, JSON.parse(value)); },
      },
      ...extra,
    },
  };
}

async function heartbeat(env, body) {
  const res = await worker.fetch(
    new Request("https://sentinel.invalid/heartbeat", {
      method: "POST",
      headers: { "x-sentinel-token": "test-token-not-real" },
      body: JSON.stringify(body),
    }),
    env,
  );
  assert.equal(res.status, 200);
}

async function tick(env) {
  let pending;
  await worker.scheduled({}, env, { waitUntil(p) { pending = p; } });
  return pending;
}

function stubFetch(handler) {
  const calls = [];
  globalThis.fetch = async (url, opts = {}) => {
    calls.push({ url: String(url), opts });
    return handler(String(url), opts);
  };
  return calls;
}

test("duty change clears failure history and needsWake", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "probe_only" });
  stubFetch(async () => new Response("down", { status: 503 }));
  await heartbeat(env, {
    dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 1, dutyResumedAt: 1,
  });
  await tick(env); await tick(env); await tick(env);
  let state = store.get("sentinel-state-v1");
  assert.equal(state.needsWake, true);
  assert.ok(state.consecutiveFailures >= 3);

  // Handover: new duty machine must not inherit the old one's failures.
  await heartbeat(env, {
    dutyId: "machine-b", nextDutyId: "machine-a", fence: 2, seq: 1,
  });
  state = store.get("sentinel-state-v1");
  assert.equal(state.consecutiveFailures, 0);
  assert.equal(state.needsWake, false);
});

test("probe_only never wakes, even with a credential bound", async () => {
  const { env, store } = makeEnv({
    SENTINEL_MODE: "probe_only",
    PROVIDER_API_BASE: "https://api.invalid",
    PROVIDER_CREDENTIAL_B: "key-b-not-real",
  });
  const calls = stubFetch(async () => new Response("down", { status: 503 }));
  await heartbeat(env, {
    dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 1, dutyResumedAt: 1,
  });
  await tick(env); await tick(env);
  const result = await tick(env);
  assert.equal(result.reason, "probe_only_mode");
  assert.equal(store.get("sentinel-state-v1").needsWake, true);
  assert.ok(calls.every((c) => c.url.endsWith("/health")));
});

test("unset SENTINEL_MODE defaults to probe_only even with credentials", async () => {
  const { env, store } = makeEnv({
    PROVIDER_API_BASE: "https://api.invalid",
    PROVIDER_CREDENTIAL_B: "key-b-not-real",
  });
  const calls = stubFetch(async () => new Response("down", { status: 503 }));
  await heartbeat(env, {
    dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 1, dutyResumedAt: 1,
  });
  await tick(env); await tick(env);
  const result = await tick(env);
  assert.equal(result.reason, "probe_only_mode");
  assert.equal(store.get("sentinel-state-v1").needsWake, true);
  assert.ok(calls.every((c) => c.url.endsWith("/health")));
});

test("wake mode uses only the standby machine's account credential", async () => {
  const { env, store } = makeEnv({
    SENTINEL_MODE: "wake",
    PROVIDER_API_BASE: "https://api.invalid",
    PROVIDER_CREDENTIAL_A: "key-a-not-real", // wrong account for machine-b
  });
  const calls = stubFetch(async (url) =>
    url.endsWith("/health")
      ? new Response("down", { status: 503 })
      : new Response("{}", { status: 200 }));
  await heartbeat(env, {
    dutyId: "machine-a", nextDutyId: "machine-b",
    fence: 1, seq: 1, dutyResumedAt: 1,
  });
  await tick(env); await tick(env);
  let result = await tick(env);
  // No credential for account B: must NOT fall back to account A's key.
  assert.equal(result.reason, "provider_not_configured_for_account_B");
  assert.ok(calls.every((c) => c.url.endsWith("/health")));

  // Bind account B's credential, expire the retry cooldown, tick again.
  env.PROVIDER_CREDENTIAL_B = "key-b-not-real";
  const state = store.get("sentinel-state-v1");
  state.lastWakeAttemptAt = 1;
  store.set("sentinel-state-v1", state);
  result = await tick(env);
  assert.equal(result.ok, true);
  const wake = calls.find((c) => c.url.includes("/resume"));
  assert.ok(wake.url.includes("machine-b"));
  assert.equal(wake.opts.headers.authorization, "Bearer key-b-not-real");
  assert.equal(store.get("sentinel-state-v1").needsWake, false);
});

test("coordinator cannot be duty or next duty; stale seq rejected", async () => {
  const { env } = makeEnv({ SENTINEL_MODE: "probe_only" });
  const post = (body) => worker.fetch(new Request("https://sentinel.invalid/heartbeat", {
    method: "POST", headers: { "x-sentinel-token": "test-token-not-real" },
    body: JSON.stringify(body) }), env);
  assert.equal((await post({ dutyId: "machine-c", nextDutyId: "machine-a", fence: 1, seq: 1 })).status, 400);
  assert.equal((await post({ dutyId: "machine-a", nextDutyId: "machine-c", fence: 1, seq: 1 })).status, 400);
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 5 });
  assert.equal((await post({ dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 5 })).status, 409);
  assert.equal((await post({ dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 3 })).status, 409);
});

test("stale heartbeat: sentinel probes nothing", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "wake",
    PROVIDER_API_BASE: "https://api.invalid", PROVIDER_CREDENTIAL_B: "key-b-not-real" });
  const calls = stubFetch(async () => new Response("down", { status: 503 }));
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1, dutyResumedAt: 1 });
  const state = store.get("sentinel-state-v1");
  state.lastHeartbeatAt = Date.now() - 20 * 60 * 1000;
  store.set("sentinel-state-v1", state);
  const result = await tick(env);
  assert.equal(result.reason, "heartbeat_stale");
  assert.equal(calls.length, 0);
  assert.equal(store.get("sentinel-state-v1").needsWake, true);
});

test("cron refresh of updatedAt does not mask stale heartbeat", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "probe_only" });
  const calls = stubFetch(async () => new Response(JSON.stringify({ ok: true }), { status: 200 }));
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1 });
  const state = store.get("sentinel-state-v1");
  state.lastHeartbeatAt = Date.now() - 20 * 60 * 1000;
  state.updatedAt = Date.now(); // cron kept touching it
  store.set("sentinel-state-v1", state);
  const result = await tick(env);
  assert.equal(result.reason, "heartbeat_stale");
  assert.equal(calls.length, 0);
});

test("seq must be non-negative integer; replay across dutyId rejected", async () => {
  const { env } = makeEnv({ SENTINEL_MODE: "probe_only" });
  const post = (body) => worker.fetch(new Request("https://sentinel.invalid/heartbeat", {
    method: "POST", headers: { "x-sentinel-token": "test-token-not-real" },
    body: JSON.stringify(body) }), env);
  for (const seq of [undefined, null, 1.5, "2", -1]) {
    assert.equal((await post({ dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq })).status, 400, String(seq));
  }
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 5 });
  // Old packet naming the OTHER duty machine must not roll back.
  assert.equal((await post({ dutyId: "machine-b", nextDutyId: "machine-a", fence: 1, seq: 3 })).status, 409);
  assert.equal((await post({ dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 6, platformStatus: "bogus" })).status, 400);
});

test("successful wake still bound by retry cooldown; health needs ok body", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "wake",
    PROVIDER_API_BASE: "https://api.invalid", PROVIDER_CREDENTIAL_B: "key-b-not-real" });
  // 200 HTML sleep page is NOT healthy.
  const calls = stubFetch(async (url) => url.endsWith("/health")
    ? new Response("<html>sleeping</html>", { status: 200 })
    : new Response("{}", { status: 200 }));
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1, dutyResumedAt: 1 });
  await tick(env); await tick(env);
  let result = await tick(env);
  assert.equal(result.ok, true);
  const wakes = () => calls.filter((c) => c.url.includes("/resume")).length;
  assert.equal(wakes(), 1);
  result = await tick(env); // immediately again: cooldown binds despite success
  assert.equal(result.reason, "wake_retry_cooldown");
  assert.equal(wakes(), 1);
});

test("dutyResumedAt seconds, unsafe seq, future rejected; probe_only action none", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "probe_only" });
  stubFetch(async () => new Response("down", { status: 503 }));
  const post = (body) => worker.fetch(new Request("https://sentinel.invalid/heartbeat", {
    method: "POST", headers: { "x-sentinel-token": "test-token-not-real" },
    body: JSON.stringify(body) }), env);
  assert.equal((await post({ dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1e20 })).status, 400);
  assert.equal((await post({ dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1,
    dutyResumedAt: Date.now() / 1000 + 3600 })).status, 400);
  const secs = Math.floor(Date.now() / 1000) - 3600;
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1, dutyResumedAt: secs });
  assert.ok(Math.abs(store.get("sentinel-state-v1").dutyResumedAt - secs * 1000) < 2000);
  await tick(env); await tick(env);
  const result = await tick(env);
  assert.equal(result.action, "none"); // probe_only must not claim wake_one
  assert.equal(result.needsWake, true);
});

test("heartbeat recovers heartbeat_stale; lastWakeAt preserved", async () => {
  const { env, store } = makeEnv({ SENTINEL_MODE: "probe_only" });
  stubFetch(async () => new Response("down", { status: 503 }));
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 1, dutyResumedAt: 1 });
  const st = store.get("sentinel-state-v1");
  st.lastHeartbeatAt = Date.now() - 20 * 60 * 1000; st.lastWakeAt = 12345;
  store.set("sentinel-state-v1", st);
  await tick(env);
  assert.equal(store.get("sentinel-state-v1").lastWakeReason, "heartbeat_stale");
  await heartbeat(env, { dutyId: "machine-a", nextDutyId: "machine-b", fence: 1, seq: 2, dutyResumedAt: 1 });
  const after = store.get("sentinel-state-v1");
  assert.equal(after.needsWake, false);
  assert.equal(after.lastWakeReason, null);
  assert.equal(after.lastWakeAt, 12345);
});
