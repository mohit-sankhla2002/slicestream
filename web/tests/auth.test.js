import { test } from "node:test";
import assert from "node:assert/strict";
import { TOKEN_KEY, authHeaders, readSavedToken, writeSavedToken } from "../lib/auth.js";
import { startMetrics } from "../metrics.js";
import { startSeriesTable } from "../seriestable.js";

function memoryStorage(initial = {}) {
  const map = new Map(Object.entries(initial));
  return {
    getItem: (k) => (map.has(k) ? map.get(k) : null),
    setItem: (k, v) => map.set(k, String(v)),
    removeItem: (k) => map.delete(k),
  };
}

test("readSavedToken prefers input, then sessionStorage, then localStorage", () => {
  const ses = memoryStorage({ [TOKEN_KEY]: "  session-tok  " });
  const loc = memoryStorage({ [TOKEN_KEY]: "local-tok" });

  assert.equal(readSavedToken({ inputValue: " live-tok ", session: ses, local: loc }), "live-tok");
  assert.equal(readSavedToken({ inputValue: "   ", session: ses, local: loc }), "session-tok");
  assert.equal(readSavedToken({ session: memoryStorage(), local: loc }), "local-tok");
  assert.equal(readSavedToken({ session: memoryStorage(), local: memoryStorage() }), "");
});

test("readSavedToken and writeSavedToken survive throwing storage", () => {
  const throwing = {
    getItem() {
      throw new Error("SecurityError");
    },
    setItem() {
      throw new Error("QuotaExceededError");
    },
    removeItem() {
      throw new Error("SecurityError");
    },
  };
  assert.equal(readSavedToken({ session: throwing, local: throwing }), "");
  assert.doesNotThrow(() => writeSavedToken("abc", { session: throwing, local: throwing }));
});

test("writeSavedToken saves trimmed token and clears both stores when emptied", () => {
  const ses = memoryStorage();
  const loc = memoryStorage({ [TOKEN_KEY]: "stale-local" });

  writeSavedToken("  my-jwt  ", { session: ses, local: loc });
  assert.equal(ses.getItem(TOKEN_KEY), "my-jwt");

  writeSavedToken("   ", { session: ses, local: loc });
  assert.equal(ses.getItem(TOKEN_KEY), null);
  assert.equal(loc.getItem(TOKEN_KEY), null);
});

test("authHeaders attaches Bearer token only when non-empty", () => {
  assert.deepEqual(authHeaders(""), {});
  assert.deepEqual(authHeaders("   ", { Accept: "application/json" }), { Accept: "application/json" });
  assert.deepEqual(authHeaders(" secret-tok ", { Accept: "application/json" }), {
    Accept: "application/json",
    Authorization: "Bearer secret-tok",
  });
});

test("startMetrics attaches Authorization Bearer header to history and metrics fetches", async () => {
  const origFetch = globalThis.fetch;
  const seen = [];
  globalThis.fetch = async (url, init = {}) => {
    seen.push({ url, headers: init.headers });
    if (url === "/api/metrics/history") {
      return { ok: true, status: 200, json: async () => [] };
    }
    return {
      ok: true,
      status: 200,
      json: async () => ({ sampled_at_ms: 1000 }),
    };
  };

  try {
    await new Promise((resolve) => {
      const stop = startMetrics({
        getToken: () => "metrics-admin-token",
        onHistory: () => {},
        onSample: () => {
          stop();
          resolve();
        },
      });
    });
    assert.equal(seen.length, 2);
    assert.equal(seen[0].url, "/api/metrics/history");
    assert.equal(seen[0].headers.Authorization, "Bearer metrics-admin-token");
    assert.equal(seen[1].url, "/api/metrics");
    assert.equal(seen[1].headers.Authorization, "Bearer metrics-admin-token");
  } finally {
    globalThis.fetch = origFetch;
  }
});

test("startSeriesTable attaches Authorization Bearer header to /api/console/series", async () => {
  const origFetch = globalThis.fetch;
  const origDocument = globalThis.document;
  const origAdd = globalThis.addEventListener;
  const origRemove = globalThis.removeEventListener;

  const makeEl = () => ({
    hidden: false,
    textContent: "",
    children: [],
    addEventListener() {},
    replaceChildren() {},
    contains: () => false,
  });
  const els = new Map();
  globalThis.document = {
    getElementById(id) {
      if (!els.has(id)) els.set(id, makeEl());
      return els.get(id);
    },
  };
  globalThis.addEventListener = () => {};
  globalThis.removeEventListener = () => {};

  const seen = [];
  let resolveFetch;
  const fetched = new Promise((r) => {
    resolveFetch = r;
  });
  globalThis.fetch = async (url, init = {}) => {
    seen.push({ url, headers: init.headers });
    resolveFetch();
    return { ok: true, status: 200, text: async () => "[]" };
  };

  let stop;
  try {
    stop = startSeriesTable({
      onSelect: () => {},
      getToken: () => "console-series-token",
    });
    await fetched;
    assert.equal(seen.length, 1);
    assert.equal(seen[0].url, "/api/console/series");
    assert.equal(seen[0].headers.Authorization, "Bearer console-series-token");
  } finally {
    stop?.();
    globalThis.fetch = origFetch;
    globalThis.document = origDocument;
    globalThis.addEventListener = origAdd;
    globalThis.removeEventListener = origRemove;
  }
});
