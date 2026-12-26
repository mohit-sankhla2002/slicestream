import { test } from "node:test";
import assert from "node:assert/strict";
import { creditFromSearch, needsAck, streamQuery } from "../lib/flow.js";

test("streamQuery: default plain, progressive, opt-in credit, and bearer access_token", () => {
  assert.equal(streamQuery(), "");
  assert.equal(streamQuery({ progressive: false, credit: false }), "");
  assert.equal(streamQuery({ progressive: true }), "?progressive=htj2k");
  assert.equal(streamQuery({ credit: true }), "?flow=credit");
  // The server refuses both together; progressive is ack-paced anyway.
  assert.equal(streamQuery({ progressive: true, credit: true }), "?progressive=htj2k");
  // WebSocket bearer tokens are passed via `?access_token=` (percent-encoded).
  assert.equal(streamQuery({ token: "   " }), "");
  assert.equal(streamQuery({ token: "tok123" }), "?access_token=tok123");
  assert.equal(
    streamQuery({ progressive: true, token: "a+b/c= d" }),
    "?progressive=htj2k&access_token=a%2Bb%2Fc%3D%20d",
  );
  assert.equal(
    streamQuery({ credit: true, token: "eyJ.abc.xyz" }),
    "?flow=credit&access_token=eyJ.abc.xyz",
  );
});

test("needsAck follows the hello, not the request", () => {
  assert.equal(needsAck({ type: "series", series: {} }), false);
  assert.equal(needsAck({ type: "series", series: {}, progressive: "htj2k" }), true);
  assert.equal(needsAck({ type: "series", series: {}, flow: "credit" }), true);
  assert.equal(needsAck({ type: "series", series: {}, flow: "other" }), false);
  assert.equal(needsAck(null), false);
  assert.equal(needsAck(undefined), false);
});

test("creditFromSearch reads the page opt-in", () => {
  assert.equal(creditFromSearch(""), false);
  assert.equal(creditFromSearch(undefined), false);
  assert.equal(creditFromSearch("?flow=credit"), true);
  assert.equal(creditFromSearch("?a=1&flow=credit"), true);
  assert.equal(creditFromSearch("?flow=fast"), false);
  assert.equal(creditFromSearch("?FLOW=credit"), false);
});
