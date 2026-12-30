import assert from "node:assert/strict";
import test from "node:test";
import {
  ALL_EVENTS,
  SliceStreamPlugin,
  SliceStreamWebSocketClient,
  signPayload,
  verifySignature,
} from "../index.mjs";

test("signPayload and verifySignature round-trip", () => {
  const sig = signPayload("my-secret", '{"a":1}');
  assert.ok(sig.startsWith("sha256="));
  assert.equal(verifySignature("my-secret", '{"a":1}', sig), true);
  assert.equal(verifySignature("other", '{"a":1}', sig), false);
  assert.equal(verifySignature("my-secret", '{"a":2}', sig), false);
});

test("SliceStreamPlugin handles hooks, HTTP routes, HMAC, and shutdown", async () => {
  const secret = "ts-sdk-secret";
  const events = [];
  const plugin = new SliceStreamPlugin({ name: "audit-test", secret })
    .onInstanceStored((ev) => {
      events.push({ type: "stored", uid: ev.sop_instance_uid });
    })
    .onDeleted((ev) => {
      events.push({ type: "deleted", scope: ev.scope });
    })
    .onRouteDecide((meta) => (meta.modality === "MR" ? ["MR_PACS"] : []))
    .route("GET", "/summary", () => ({
      status: 200,
      body: { count: events.length, events },
    }));

  const server = plugin.createServer();
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  const base = `http://127.0.0.1:${port}`;

  try {
    const h = await fetch(`${base}/healthz`);
    assert.equal(h.status, 200);

    // Invalid signature -> 401
    const bad = await fetch(`${base}/hooks/instance-stored`, {
      method: "POST",
      headers: { "x-slicestream-signature": "sha256=bad" },
      body: "{}",
    });
    assert.equal(bad.status, 401);

    // Valid stored hook
    const storedBody = JSON.stringify({
      event: "instance.stored",
      data: { series_instance_uid: "1.2", sop_instance_uid: "1.2.3" },
    });
    const r1 = await fetch(`${base}/hooks/instance-stored`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "x-slicestream-signature": signPayload(secret, storedBody),
      },
      body: storedBody,
    });
    assert.equal(r1.status, 200);

    // Valid deleted hook
    const delBody = JSON.stringify({
      event: "study.deleted",
      data: { scope: "study", study_uid: "1.2" },
    });
    const r2 = await fetch(`${base}/hooks/study-deleted`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "x-slicestream-signature": signPayload(secret, delBody),
      },
      body: delBody,
    });
    assert.equal(r2.status, 200);

    // Route decide
    const routeBody = JSON.stringify({ data: { modality: "MR" } });
    const r3 = await fetch(`${base}/hooks/route-decide`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "x-slicestream-signature": signPayload(secret, routeBody),
      },
      body: routeBody,
    });
    assert.deepEqual(await r3.json(), { destinations: ["MR_PACS"] });

    // HTTP route
    const r4 = await fetch(`${base}/http/summary`, {
      headers: { "x-slicestream-signature": signPayload(secret, "") },
    });
    const summary = await r4.json();
    assert.equal(summary.count, 2);

    // Graceful shutdown
    const shut = await fetch(`${base}/_shutdown`, {
      method: "POST",
      headers: { "x-slicestream-signature": signPayload(secret, "{}") },
      body: "{}",
    });
    assert.equal(shut.status, 200);
  } finally {
    server.close();
  }
});

test("ALL_EVENTS, new lifecycle hooks, and SliceStreamWebSocketClient URL builder", async () => {
  assert.equal(ALL_EVENTS.length, 11);
  assert.ok(ALL_EVENTS.includes("study.anonymized"));
  assert.ok(ALL_EVENTS.includes("routing.completed"));
  assert.ok(ALL_EVENTS.includes("archive.failed"));

  const secret = "ev-ts-secret";
  const seen = [];
  const plugin = new SliceStreamPlugin({ name: "ev-ts", secret })
    .onStudyAnonymized((ev) => seen.push(["study.anonymized", ev.study_instance_uid]))
    .onEvent("*", (name, ev) => seen.push([name, ev.job_id]));

  const server = plugin.createServer();
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  const base = `http://127.0.0.1:${port}`;
  try {
    const b1 = JSON.stringify({ event: "study.anonymized", data: { study_instance_uid: "2.25.1" } });
    const r1 = await fetch(`${base}/hooks/study-anonymized`, {
      method: "POST",
      headers: { "content-type": "application/json", "x-slicestream-signature": signPayload(secret, b1) },
      body: b1,
    });
    assert.equal(r1.status, 200);

    const b2 = JSON.stringify({ event: "archive.completed", data: { job_id: "job-9" } });
    const r2 = await fetch(`${base}/hooks/archive-completed`, {
      method: "POST",
      headers: { "content-type": "application/json", "x-slicestream-signature": signPayload(secret, b2) },
      body: b2,
    });
    assert.equal(r2.status, 200);

    assert.deepEqual(seen, [
      ["study.anonymized", "2.25.1"],
      ["archive.completed", "job-9"],
    ]);
  } finally {
    server.close();
  }

  const wsUrl = SliceStreamWebSocketClient.buildUrl("https://pacs.example.org", {
    since: 7,
    events: ["instance.stored", "study.stable"],
    studyUid: "1.2.3",
    token: "tok123",
  });
  assert.ok(wsUrl.startsWith("wss://pacs.example.org/api/events/ws?"));
  assert.ok(wsUrl.includes("since=7"));
  assert.ok(wsUrl.includes("access_token=tok123"));
});
