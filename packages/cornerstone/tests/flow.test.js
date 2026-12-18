// Opt-in credit flow control on the plain stream (`?flow=credit`).
import { describe, it } from "node:test";
import assert from "node:assert/strict";

import { SeriesStream, buildStreamUrl } from "../src/index.js";

const textEncoder = new TextEncoder();

function sls(index, payloadLen) {
  const info = {
    rows: 1, columns: 1, bitsAllocated: 16, bitsStored: 12, samplesPerPixel: 1,
    pixelRepresentation: 0, photometricInterpretation: "MONOCHROME2",
    transferSyntax: "1.2.840.10008.1.2.1", rescaleSlope: 1, rescaleIntercept: 0,
    windowCenter: 40, windowWidth: 400,
  };
  const header = textEncoder.encode(JSON.stringify({ index, info }));
  const out = new Uint8Array(8 + header.byteLength + payloadLen);
  out.set([0x53, 0x4c, 0x53, 0x31], 0);
  new DataView(out.buffer).setUint32(4, header.byteLength, true);
  out.set(header, 8);
  return out.buffer;
}

class FakeWs {
  static OPEN = 1;
  static instances = [];
  constructor(url) {
    this.url = url;
    this.readyState = 0;
    this.sent = [];
    FakeWs.instances.push(this);
  }
  open() {
    this.readyState = FakeWs.OPEN;
    this.onopen?.({});
  }
  text(obj) {
    this.onmessage?.({ data: JSON.stringify(obj) });
  }
  binary(buf) {
    this.onmessage?.({ data: buf });
  }
  send(d) {
    this.sent.push(d);
  }
  close() {
    this.readyState = 3;
    this.onclose?.({});
  }
  acks() {
    return this.sent.map((s) => JSON.parse(s)).filter((m) => m.type === "ack");
  }
}

const hello = (extra = {}) => ({
  type: "series",
  series: { uid: "1.2.3", sliceCount: 4, first: null },
  ...extra,
});

function stream(options) {
  FakeWs.instances.length = 0;
  const s = new SeriesStream("http://h:1", "1.2.3", { WebSocket: FakeWs, ...options });
  const ws = FakeWs.instances.at(-1);
  ws.open();
  return { s, ws };
}

describe("plain stream credit flow control", () => {
  it("builds ?flow=credit only for the plain stream", () => {
    assert.equal(buildStreamUrl("http://h:1", "1.2.3"), "ws://h:1/api/series/1.2.3/stream");
    assert.equal(
      buildStreamUrl("http://h:1", "1.2.3", { flow: "credit" }),
      "ws://h:1/api/series/1.2.3/stream?flow=credit",
    );
    assert.equal(
      buildStreamUrl("http://h:1", "1.2.3", { flow: "credit", progressive: true }),
      "ws://h:1/api/series/1.2.3/stream?progressive=htj2k",
    );
    assert.equal(
      buildStreamUrl("http://h:1", "1.2.3", { flow: null }),
      "ws://h:1/api/series/1.2.3/stream",
    );
    assert.throws(() => buildStreamUrl("http://h:1", "1.2.3", { flow: "window" }), /flow/);
  });

  it("rejects an unknown flow option", () => {
    assert.throws(
      () => new SeriesStream("http://h:1", "1.2.3", { WebSocket: FakeWs, flow: "fast" }),
      /flow/,
    );
  });

  it("acks every plain frame with the cumulative payload once the server confirms", () => {
    const { s, ws } = stream({ flow: "credit" });
    assert.match(ws.url, /\?flow=credit$/);
    ws.text(hello({ flow: "credit" }));
    assert.equal(s.credit, true);
    ws.binary(sls(0, 10));
    ws.binary(sls(1, 6));
    assert.deepEqual(ws.acks(), [
      { type: "ack", bytes: 10 },
      { type: "ack", bytes: 16 },
    ]);
    assert.equal(s.stats().credit, true);
    assert.equal(s.stats().ackBytes, 16);
    s.close();
  });

  it("does not ack when the server ignores the parameter", () => {
    const { s, ws } = stream({ flow: "credit" });
    ws.text(hello());
    assert.equal(s.credit, false);
    ws.binary(sls(0, 10));
    assert.deepEqual(ws.acks(), []);
    s.close();
  });

  it("keeps the default plain stream unpaced", () => {
    const { s, ws } = stream({});
    assert.doesNotMatch(ws.url, /\?/);
    ws.text(hello());
    ws.binary(sls(0, 10));
    assert.deepEqual(ws.acks(), []);
    assert.equal(s.flow, null);
    assert.equal(s.stats().credit, false);
    s.close();
  });

  it("requests credit again after falling back from progressive", () => {
    FakeWs.instances.length = 0;
    const refused = new SeriesStream("http://h:1", "1.2.3", {
      WebSocket: FakeWs,
      progressive: true,
      fallbackToPlain: true,
      flow: "credit",
    });
    assert.match(FakeWs.instances[0].url, /\?progressive=htj2k$/);
    // Refused before opening: the stream falls back to plain, with credit.
    FakeWs.instances[0].close();
    const plain = FakeWs.instances.at(-1);
    assert.match(plain.url, /\?flow=credit$/);
    plain.open();
    plain.text(hello({ flow: "credit" }));
    plain.binary(sls(2, 5));
    assert.deepEqual(plain.acks(), [{ type: "ack", bytes: 5 }]);
    refused.close();
  });
});
