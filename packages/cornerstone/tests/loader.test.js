import { describe, it } from "node:test";
import assert from "node:assert/strict";

import {
  SeriesStream,
  StreamPool,
  applyFramePart,
  bindStackNewImage,
  buildCornerstoneImage,
  buildStreamUrl,
  createSlicestreamLoader,
  createUseSlicestream,
  encodeAckMessage,
  encodeCursorMessage,
  encodeEvictedMessage,
  parseImageId,
  parseSlsFrame,
  registerSlicestreamLoader,
} from "../src/index.js";

const textEncoder = new TextEncoder();

function encodeSlsMessage(headerObj, payloadBytes) {
  const headerBytes = textEncoder.encode(JSON.stringify(headerObj));
  const payload =
    payloadBytes instanceof Uint8Array
      ? payloadBytes
      : new Uint8Array(payloadBytes);
  const out = new Uint8Array(8 + headerBytes.byteLength + payload.byteLength);
  out.set([0x53, 0x4c, 0x53, 0x31], 0); // "SLS1"
  new DataView(out.buffer).setUint32(4, headerBytes.byteLength, true);
  out.set(headerBytes, 8);
  out.set(payload, 8 + headerBytes.byteLength);
  return out.buffer;
}

function makeInfo(overrides = {}) {
  return {
    rows: 2,
    columns: 2,
    bitsAllocated: 16,
    bitsStored: 12,
    samplesPerPixel: 1,
    pixelRepresentation: 1,
    photometricInterpretation: "MONOCHROME2",
    transferSyntax: "1.2.840.10008.1.2.1",
    rescaleSlope: 1,
    rescaleIntercept: -1024,
    windowCenter: 40,
    windowWidth: 400,
    ...overrides,
  };
}

class MockWebSocket {
  static CONNECTING = 0;
  static OPEN = 1;
  static CLOSING = 2;
  static CLOSED = 3;
  static instances = [];

  constructor(url) {
    this.url = url;
    this.binaryType = "blob";
    this.readyState = MockWebSocket.CONNECTING;
    this.sent = [];
    this.onopen = null;
    this.onmessage = null;
    this.onerror = null;
    this.onclose = null;
    MockWebSocket.instances.push(this);
  }

  open() {
    this.readyState = MockWebSocket.OPEN;
    this.onopen?.({ type: "open" });
  }

  emitText(objOrString) {
    const data = typeof objOrString === "string" ? objOrString : JSON.stringify(objOrString);
    this.onmessage?.({ data });
  }

  emitBinary(buf) {
    this.onmessage?.({ data: buf });
  }

  send(data) {
    this.sent.push(data);
  }

  close() {
    if (this.readyState === MockWebSocket.CLOSED) return;
    this.readyState = MockWebSocket.CLOSED;
    this.onclose?.({ type: "close" });
  }
}

function createMockEventTarget() {
  const listeners = new Map();
  return {
    listenerCount(type) {
      return listeners.get(type)?.size ?? 0;
    },
    addEventListener(type, fn) {
      let set = listeners.get(type);
      if (!set) {
        set = new Set();
        listeners.set(type, set);
      }
      set.add(fn);
    },
    removeEventListener(type, fn) {
      listeners.get(type)?.delete(fn);
    },
    dispatchEvent(evt) {
      const set = listeners.get(evt.type);
      if (!set) return true;
      for (const fn of [...set]) {
        fn(evt);
      }
      return true;
    },
  };
}

describe("protocol helpers", () => {
  it("parses full and relative slicestream imageIds", () => {
    assert.deepEqual(
      parseImageId("slicestream://localhost:8080/series/1.2.3.4/slice/42"),
      { baseUrl: "http://localhost:8080", seriesUid: "1.2.3.4", index: 42 },
    );

    assert.deepEqual(
      parseImageId(
        "slicestream://pacs.example.org/series/1.2%2E3/slice/0",
        "https://pacs.example.org/",
      ),
      { baseUrl: "https://pacs.example.org", seriesUid: "1.2.3", index: 0 },
    );

    assert.deepEqual(
      parseImageId("slicestream:1.2.840.113619/7", "http://127.0.0.1:9000/"),
      { baseUrl: "http://127.0.0.1:9000", seriesUid: "1.2.840.113619", index: 7 },
    );
  });

  it("throws on malformed imageIds", () => {
    const badIds = [
      "",
      null,
      "wadors://host/series/1/slice/0",
      "slicestream://",
      "slicestream://localhost/series//slice/0",
      "slicestream://localhost/series/1.2.3/slice/-1",
      "slicestream://localhost/series/1.2.3/slice/abc",
      "slicestream://localhost/other/1.2.3/slice/0",
      "slicestream:1.2.3",
      "slicestream:/0",
      "slicestream:1.2.3/0", // missing baseUrl
    ];
    for (const bad of badIds) {
      assert.throws(() => parseImageId(bad), Error, `Expected throw for ${String(bad)}`);
    }
  });

  it("builds WebSocket stream URLs with optional progressive flag", () => {
    assert.equal(
      buildStreamUrl("http://localhost:8080/", "1.2.3"),
      "ws://localhost:8080/api/series/1.2.3/stream",
    );
    assert.equal(
      buildStreamUrl("https://pacs.org/dicom/", "1.2/3", { progressive: true }),
      "wss://pacs.org/dicom/api/series/1.2%2F3/stream?progressive=htj2k",
    );
  });

  it("parses valid SLS1 frames and rejects invalid buffers", () => {
    const payload = new Uint8Array([10, 20, 30, 40]);
    const info = makeInfo();
    const part = { offset: 0, total: 10, level: 0 };
    const buf = encodeSlsMessage({ index: 3, info, part }, payload);

    const parsed = parseSlsFrame(buf);
    assert.ok(parsed);
    assert.equal(parsed.index, 3);
    assert.deepEqual(parsed.info, info);
    assert.deepEqual(parsed.part, part);
    assert.ok(parsed.data instanceof ArrayBuffer);
    assert.deepEqual(new Uint8Array(parsed.data), payload);

    // Works with a sliced TypedArray view (non-zero byteOffset).
    const padded = new Uint8Array(buf.byteLength + 5);
    padded.set(new Uint8Array(buf), 5);
    const view = padded.subarray(5);
    const parsedFromView = parseSlsFrame(view);
    assert.ok(parsedFromView);
    assert.equal(parsedFromView.index, 3);
    assert.deepEqual(new Uint8Array(parsedFromView.data), payload);

    assert.equal(parseSlsFrame(new ArrayBuffer(4)), null);
    assert.equal(parseSlsFrame(textEncoder.encode("NOPE0000{}")), null);
    assert.equal(parseSlsFrame(new Uint8Array([0x53, 0x4c, 0x53, 0x31, 0xff, 0xff, 0xff, 0xff])), null);
  });

  it("reassembles progressive parts monotonically and drops out-of-order chunks", () => {
    let state = applyFramePart(null, { offset: 0, total: 6, level: 0 }, new Uint8Array([1, 2]));
    assert.equal(state.received, 2);
    assert.equal(state.complete, false);

    // Gap chunk (offset 4 while received is 2) must be dropped without advancing received.
    const dropped = applyFramePart(state, { offset: 4, total: 6, level: 1 }, new Uint8Array([5, 6]));
    assert.equal(dropped.received, 2);
    assert.equal(dropped.complete, false);

    state = applyFramePart(dropped, { offset: 2, total: 6, level: 1 }, new Uint8Array([3, 4]));
    assert.equal(state.received, 4);
    assert.equal(state.level, 1);
    assert.equal(state.complete, false);

    state = applyFramePart(state, { offset: 4, total: 6, level: 2 }, new Uint8Array([5, 6]));
    assert.equal(state.received, 6);
    assert.equal(state.complete, true);
    assert.deepEqual(new Uint8Array(state.buf), new Uint8Array([1, 2, 3, 4, 5, 6]));

    // Offset 0 restarts a fresh buffer.
    const restarted = applyFramePart(state, { offset: 0, total: 4, level: 0 }, new Uint8Array([9, 8]));
    assert.equal(restarted.received, 2);
    assert.equal(restarted.total, 4);
    assert.equal(restarted.complete, false);
  });

  it("encodes cursor, evicted, and ack control messages", () => {
    assert.deepEqual(JSON.parse(encodeCursorMessage(12, -4.5)), {
      type: "cursor",
      index: 12,
      velocity: -4.5,
    });
    assert.deepEqual(JSON.parse(encodeEvictedMessage([1, 2, 5])), {
      type: "evicted",
      indices: [1, 2, 5],
    });
    assert.deepEqual(JSON.parse(encodeAckMessage(65536)), {
      type: "ack",
      bytes: 65536,
    });
  });
});

describe("SeriesStream and StreamPool", () => {
  it("tracks cursor velocity, progressive acks, LRU eviction, and async slice resolution", async () => {
    MockWebSocket.instances = [];
    let fakeNow = 1000;

    const stream = new SeriesStream("http://localhost:8080", "1.2.3", {
      WebSocket: MockWebSocket,
      progressive: true,
      maxCacheSlices: 2,
      cursorThrottleMs: 10,
      now: () => fakeNow,
    });

    const ws = MockWebSocket.instances.at(-1);
    assert.equal(ws.url, "ws://localhost:8080/api/series/1.2.3/stream?progressive=htj2k");

    ws.open();
    ws.emitText({
      type: "series",
      progressive: "htj2k",
      series: { uid: "1.2.3", sliceCount: 10, first: makeInfo() },
    });

    // Cursor updates & velocity calculation.
    stream.setCursor(2);
    fakeNow += 100; // 100 ms later
    stream.setCursor(4); // instVel = 2 / 0.1 = 20; smoothed = 0.4 * 20 = 8
    assert.equal(stream.cursor, 4);
    assert.ok(Math.abs(stream.velocity - 8) < 1e-6);

    const cursorMsgs = ws.sent.map((s) => JSON.parse(s)).filter((m) => m.type === "cursor");
    assert.equal(cursorMsgs.length, 2);
    assert.equal(cursorMsgs[1].index, 4);

    // Request slice 0, then deliver frame 0, 1, 2 -> slice 0 is accessed/cached, then slice 0 or 1 evicted.
    const pending0 = stream.requestSlice(0);
    const p0 = new Uint8Array([1, 2, 3, 4, 5, 6, 7, 8]);
    ws.emitBinary(encodeSlsMessage({ index: 0, info: makeInfo() }, p0));

    const f0 = await pending0;
    assert.equal(f0.index, 0);
    assert.deepEqual(new Uint8Array(f0.data), p0);

    // Ack payload bytes should equal p0.byteLength (8).
    let ackMsgs = ws.sent.map((s) => JSON.parse(s)).filter((m) => m.type === "ack");
    assert.equal(ackMsgs.at(-1).bytes, 8);

    // Deliver slice 1 (8 bytes).
    const p1 = new Uint8Array([10, 11, 12, 13, 14, 15, 16, 17]);
    ws.emitBinary(encodeSlsMessage({ index: 1, info: makeInfo() }, p1));

    // Access slice 0 so slice 1 becomes the LRU victim.
    const cached0 = await stream.requestSlice(0);
    assert.equal(cached0.index, 0);

    // Deliver slice 2 -> evicts slice 1 and sends { type: "evicted", indices: [1] }.
    const p2 = new Uint8Array([20, 21, 22, 23, 24, 25, 26, 27]);
    ws.emitBinary(encodeSlsMessage({ index: 2, info: makeInfo() }, p2));

    const evictedMsgs = ws.sent.map((s) => JSON.parse(s)).filter((m) => m.type === "evicted");
    assert.equal(evictedMsgs.length, 1);
    assert.deepEqual(evictedMsgs[0].indices, [1]);

    ackMsgs = ws.sent.map((s) => JSON.parse(s)).filter((m) => m.type === "ack");
    assert.equal(ackMsgs.at(-1).bytes, 24);

    assert.equal(stream.stats().cachedSlices, 2);
    assert.equal(stream.stats().evictedCount, 1);

    stream.close();
  });

  it("supports progressive HTJ2K previews and full-frame decoding", async () => {
    MockWebSocket.instances = [];
    const previews = [];

    const decoder = {
      decodeSamples(bytes, skipRes, info) {
        return {
          width: info.columns,
          height: info.rows,
          pixelData: new Int16Array([bytes.byteLength, skipRes, 3, 4]),
        };
      },
    };

    const stream = new SeriesStream("http://localhost:8080", "1.2.9", {
      WebSocket: MockWebSocket,
      progressive: true,
      htj2kDecoder: decoder,
      onPreview: (ev) => previews.push(ev),
    });

    const ws = MockWebSocket.instances.at(-1);
    ws.open();

    const htjInfo = makeInfo({ transferSyntax: "1.2.840.10008.1.2.4.202" });
    const req = stream.requestSlice(5);

    let resolved = false;
    req.then(() => {
      resolved = true;
    });

    // Part 1 of 2 (preview).
    ws.emitBinary(
      encodeSlsMessage(
        { index: 5, info: htjInfo, part: { offset: 0, total: 12, level: 0 } },
        new Uint8Array([1, 2, 3, 4, 5, 6]),
      ),
    );
    await Promise.resolve();
    assert.equal(previews.length, 1);
    assert.equal(previews[0].complete, false);
    assert.equal(resolved, false);

    // Part 2 of 2 (complete).
    ws.emitBinary(
      encodeSlsMessage(
        { index: 5, info: htjInfo, part: { offset: 6, total: 12, level: 1 } },
        new Uint8Array([7, 8, 9, 10, 11, 12]),
      ),
    );

    const frame = await req;
    assert.equal(frame.complete, true);
    assert.deepEqual(frame.decoded.pixelData, new Int16Array([12, 0, 3, 4]));
    stream.close();
  });

  it("reference-counts streams in StreamPool", () => {
    MockWebSocket.instances = [];
    const pool = new StreamPool({ WebSocket: MockWebSocket });
    const s1 = pool.acquire("http://localhost:8080", "1.2.3");
    const s2 = pool.acquire("http://localhost:8080/", "1.2.3");
    assert.equal(s1, s2);
    assert.equal(pool.size, 1);

    pool.release("http://localhost:8080", "1.2.3");
    assert.equal(s1.closed, false);
    assert.equal(pool.size, 1);

    pool.release("http://localhost:8080", "1.2.3");
    assert.equal(s1.closed, true);
    assert.equal(pool.size, 0);
    assert.equal(pool.get("http://localhost:8080", "1.2.3"), null);
  });
});

describe("buildCornerstoneImage and loader registration", () => {
  it("builds IImage for signed 16-bit, unsigned 16-bit MONOCHROME1, 8-bit, and RGBA", () => {
    // Signed 16-bit CT
    const s16 = new Int16Array([-1024, -50, 100, 1500]);
    const img16 = buildCornerstoneImage("slicestream://host/series/1/slice/0", {
      info: makeInfo({ pixelRepresentation: 1, bitsAllocated: 16 }),
      data: s16.buffer,
    });
    assert.ok(img16.getPixelData() instanceof Int16Array);
    assert.equal(img16.minPixelValue, -1024);
    assert.equal(img16.maxPixelValue, 1500);
    assert.equal(img16.slope, 1);
    assert.equal(img16.intercept, -1024);
    assert.equal(img16.windowCenter, 40);
    assert.equal(img16.windowWidth, 400);
    assert.equal(img16.invert, false);
    assert.equal(img16.color, false);
    assert.equal(img16.sizeInBytes, 8);

    // Unsigned 16-bit MONOCHROME1 with unaligned byteOffset
    const u16Raw = new Uint8Array(9);
    new DataView(u16Raw.buffer).setUint16(1, 50, true);
    new DataView(u16Raw.buffer).setUint16(3, 3000, true);
    const imgMono1 = buildCornerstoneImage("slicestream://host/series/1/slice/1", {
      info: makeInfo({
        rows: 1,
        columns: 2,
        pixelRepresentation: 0,
        photometricInterpretation: "MONOCHROME1",
        windowCenter: null,
        windowWidth: null,
      }),
      data: u16Raw.subarray(1, 5),
    });
    assert.ok(imgMono1.getPixelData() instanceof Uint16Array);
    assert.equal(imgMono1.minPixelValue, 50);
    assert.equal(imgMono1.maxPixelValue, 3000);
    assert.equal(imgMono1.invert, true);
    assert.equal(imgMono1.windowCenter, 40);
    assert.equal(imgMono1.windowWidth, 400);

    // 8-bit unsigned
    const u8 = new Uint8Array([5, 200, 10, 250]);
    const img8 = buildCornerstoneImage("slicestream://host/series/1/slice/2", {
      info: makeInfo({ bitsAllocated: 8, bitsStored: 8, pixelRepresentation: 0 }),
      data: u8.buffer,
    });
    assert.ok(img8.getPixelData() instanceof Uint8Array);
    assert.equal(img8.minPixelValue, 5);
    assert.equal(img8.maxPixelValue, 250);

    // Decoded RGBA
    const imgRgba = buildCornerstoneImage("slicestream://host/series/1/slice/3", {
      info: makeInfo({ transferSyntax: "1.2.840.10008.1.2.4.202" }),
      decoded: {
        width: 2,
        height: 2,
        rgba: new Uint8ClampedArray(16).fill(128),
      },
    });
    assert.ok(imgRgba.getPixelData() instanceof Uint8ClampedArray);
    assert.equal(imgRgba.color, true);
    assert.equal(imgRgba.rgba, true);
    assert.equal(imgRgba.invert, false);
  });

  it("registers loader with Cornerstone imageLoader and supports cancellation", async () => {
    MockWebSocket.instances = [];
    const registered = {};
    const mockImageLoader = {
      registerImageLoader(scheme, fn) {
        registered[scheme] = fn;
      },
    };

    const loader = registerSlicestreamLoader(mockImageLoader, {
      baseUrl: "http://localhost:8080",
      WebSocket: MockWebSocket,
    });

    assert.equal(typeof registered.slicestream, "function");

    const reqA = registered.slicestream("slicestream:1.2.3/0");
    const reqB = registered.slicestream("slicestream:1.2.3/0");
    const ws = MockWebSocket.instances.at(-1);
    ws.open();

    // Cancel reqA; reqB should still resolve cleanly when frame arrives.
    reqA.cancelFn();
    await assert.rejects(reqA.promise, (err) => err.name === "AbortError");

    const pixels = new Int16Array([0, 10, 20, 30]);
    ws.emitBinary(encodeSlsMessage({ index: 0, info: makeInfo() }, new Uint8Array(pixels.buffer)));

    const image = await reqB.promise;
    assert.equal(image.imageId, "slicestream:1.2.3/0");
    assert.deepEqual(image.getPixelData(), pixels);

    loader.destroy();
    assert.equal(loader.getStream("1.2.3"), null);
  });
});

describe("bindStackNewImage and createUseSlicestream", () => {
  it("binds STACK_NEW_IMAGE events and cleans up on unbind", () => {
    MockWebSocket.instances = [];
    const element = createMockEventTarget();
    const loader = createSlicestreamLoader({
      baseUrl: "http://localhost:8080",
      WebSocket: MockWebSocket,
      cursorThrottleMs: 0,
    });

    const unbind = bindStackNewImage(element, loader, {
      baseUrl: "http://localhost:8080",
      seriesUid: "1.2.3",
    });

    element.dispatchEvent({
      type: "CORNERSTONE_STACK_NEW_IMAGE",
      detail: { imageId: "slicestream://localhost:8080/series/1.2.3/slice/9" },
    });

    const stream = loader.getStream("1.2.3");
    const ws = MockWebSocket.instances.at(-1);
    ws.open();
    assert.equal(stream.cursor, 9);

    element.dispatchEvent({
      type: "STACK_NEW_IMAGE",
      detail: { imageIdIndex: 14 },
    });
    assert.equal(stream.cursor, 14);

    unbind();
    assert.equal(element.listenerCount("CORNERSTONE_STACK_NEW_IMAGE"), 0);
    assert.equal(element.listenerCount("STACK_NEW_IMAGE"), 0);

    element.dispatchEvent({
      type: "STACK_NEW_IMAGE",
      detail: { imageIdIndex: 22 },
    });
    assert.equal(stream.cursor, 14);
    loader.destroy();
  });

  it("wires React useEffect + useRef lifecycle in createUseSlicestream", () => {
    MockWebSocket.instances = [];
    const element = createMockEventTarget();

    let cleanups = [];
    const mockReact = {
      useRef(initial) {
        return { current: initial };
      },
      useEffect(fn) {
        const cleanup = fn();
        if (typeof cleanup === "function") cleanups.push(cleanup);
      },
    };

    const useSlicestream = createUseSlicestream(mockReact);
    const hook = useSlicestream("1.2.840.5", {
      baseUrl: "http://localhost:8080",
      element,
      WebSocket: MockWebSocket,
      cursorThrottleMs: 0,
      initialCursor: 1,
    });

    assert.ok(hook.stream instanceof SeriesStream);
    const ws = MockWebSocket.instances.at(-1);
    ws.open();
    assert.equal(hook.stream.cursor, 1);

    element.dispatchEvent({
      type: "STACK_NEW_IMAGE",
      detail: { imageId: "slicestream:1.2.840.5/18" },
    });
    assert.equal(hook.stream.cursor, 18);

    // Simulate unmount.
    const activeStream = hook.stream;
    for (const cleanup of cleanups) cleanup();
    assert.equal(hook.stream, null);
    assert.equal(activeStream.closed, true);
    assert.equal(element.listenerCount("STACK_NEW_IMAGE"), 0);
  });
});
