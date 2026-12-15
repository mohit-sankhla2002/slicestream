import { test } from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";

import { loadHtj2kDecoder } from "../lib/htj2k-wasm.js";
import {
  HTJ2K_TS,
  applyFramePart,
  decompositionLevels,
  frameSupport,
  parseFrame,
  skipResForPart,
} from "../lib/viewer-core.js";

const HERE = dirname(fileURLToPath(import.meta.url));
const WASM_PATH = resolve(HERE, "../lib/htj2k_decoder.wasm");
const FIXTURE_JPH_PATH = resolve(HERE, "./fixtures/sample_256x256.jph");
const FIXTURE_META_PATH = resolve(HERE, "./fixtures/sample_256x256.meta.json");

function expectedWindowedGray(sample, meta, invert = false) {
  const k = (meta.slope * 255) / meta.windowWidth;
  const b =
    ((meta.intercept - (meta.windowCenter - meta.windowWidth * 0.5)) * 255) /
    meta.windowWidth;
  const clamped = Math.min(255, Math.max(0, sample * k + b));
  const v = Math.round(clamped);
  return invert ? 255 - v : v;
}

function assertOpaqueGrayscale(rgba) {
  assert.equal(rgba.byteLength % 4, 0);
  for (let i = 0; i < rgba.byteLength; i += 4) {
    assert.equal(rgba[i], rgba[i + 1], `pixel ${i / 4} R !== G`);
    assert.equal(rgba[i], rgba[i + 2], `pixel ${i / 4} R !== B`);
    assert.equal(rgba[i + 3], 255, `pixel ${i / 4} A !== 255`);
  }
}

function info(over = {}) {
  return {
    rows: 512,
    columns: 512,
    bitsAllocated: 16,
    bitsStored: 12,
    samplesPerPixel: 1,
    pixelRepresentation: 0,
    photometricInterpretation: "MONOCHROME2",
    transferSyntax: "1.2.840.10008.1.2.4.202",
    rescaleSlope: 1,
    rescaleIntercept: -1024,
    windowCenter: 40,
    windowWidth: 400,
    ...over,
  };
}

function encodeSls1(header, payload) {
  const h = new TextEncoder().encode(JSON.stringify(header));
  const buf = new Uint8Array(8 + h.length + payload.length);
  buf.set([0x53, 0x4c, 0x53, 0x31], 0);
  new DataView(buf.buffer).setUint32(4, h.length, true);
  buf.set(h, 8);
  buf.set(payload, 8 + h.length);
  return buf.buffer;
}

test("HTJ2K_TS contains all three HTJ2K transfer syntax UIDs", () => {
  assert.equal(HTJ2K_TS.has("1.2.840.10008.1.2.4.201"), true);
  assert.equal(HTJ2K_TS.has("1.2.840.10008.1.2.4.202"), true);
  assert.equal(HTJ2K_TS.has("1.2.840.10008.1.2.4.203"), true);
  assert.equal(HTJ2K_TS.has("1.2.840.10008.1.2.1"), false);
});

test("parseFrame: preserves null part and decodes FramePart when present", () => {
  const whole = parseFrame(encodeSls1({ index: 2, info: info() }, new Uint8Array([10, 20])));
  assert.equal(whole.index, 2);
  assert.equal(whole.part, null);
  assert.deepEqual([...new Uint8Array(whole.data)], [10, 20]);

  const part = { offset: 64, total: 1024, level: 1 };
  const partial = parseFrame(encodeSls1({ index: 5, info: info(), part }, new Uint8Array([1, 2, 3])));
  assert.equal(partial.index, 5);
  assert.deepEqual(partial.part, part);
  assert.deepEqual([...new Uint8Array(partial.data)], [1, 2, 3]);
});

test("frameSupport: accepts HTJ2K only when opts.htj2k is true", () => {
  for (const ts of HTJ2K_TS) {
    assert.match(frameSupport(info({ transferSyntax: ts })), /unsupported transfer syntax/);
    assert.equal(frameSupport(info({ transferSyntax: ts }), { htj2k: true }), null);
  }
  assert.equal(frameSupport(info({ bitsAllocated: 8 }), { htj2k: true }), null);
  assert.match(frameSupport(info({ samplesPerPixel: 3 }), { htj2k: true }), /color/);
  assert.match(frameSupport(info({ bitsAllocated: 32 }), { htj2k: true }), /32-bit/);
});

test("applyFramePart: reassembles chunks, reuses buffer on offset > 0, and resets on offset 0", () => {
  const s1 = applyFramePart(null, { offset: 0, total: 8, level: 0 }, new Uint8Array([1, 2, 3]).buffer);
  assert.equal(s1.received, 3);
  assert.equal(s1.total, 8);
  assert.equal(s1.level, 0);
  assert.equal(s1.complete, false);
  assert.deepEqual([...new Uint8Array(s1.buf, 0, 3)], [1, 2, 3]);

  const s2 = applyFramePart(s1, { offset: 3, total: 8, level: 2 }, new Uint8Array([4, 5]));
  assert.equal(s2.buf, s1.buf); // reused backing ArrayBuffer
  assert.equal(s2.received, 5);
  assert.equal(s2.level, 2);
  assert.equal(s2.complete, false);

  const s3 = applyFramePart(s2, { offset: 5, total: 8, level: 3 }, new Uint8Array([6, 7, 8]).buffer);
  assert.equal(s3.buf, s1.buf);
  assert.equal(s3.received, 8);
  assert.equal(s3.level, 3);
  assert.equal(s3.complete, true);
  assert.deepEqual([...new Uint8Array(s3.buf)], [1, 2, 3, 4, 5, 6, 7, 8]);

  // Restarting from offset 0 allocates a fresh buffer and resets received.
  const restarted = applyFramePart(s3, { offset: 0, total: 8, level: 0 }, new Uint8Array([9, 9]));
  assert.notEqual(restarted.buf, s3.buf);
  assert.equal(restarted.received, 2);
  assert.equal(restarted.complete, false);
  assert.deepEqual([...new Uint8Array(restarted.buf)], [9, 9, 0, 0, 0, 0, 0, 0]);

  // Changing total allocates a fresh buffer even if offset > 0.
  const resized = applyFramePart(s3, { offset: 2, total: 10, level: 1 }, new Uint8Array([7]));
  assert.notEqual(resized.buf, s3.buf);
  assert.equal(resized.total, 10);
  assert.equal(resized.received, 3);
  assert.equal(resized.complete, false);
});

test("decompositionLevels and skipResForPart match progressive codec levels", () => {
  assert.equal(decompositionLevels(512, 512), 3);
  assert.equal(decompositionLevels(64, 64), 0);
  assert.equal(skipResForPart(null, 3), 0);
  assert.equal(skipResForPart({ level: 0, complete: false }, 3), 3);
  assert.equal(skipResForPart({ level: 2, complete: false }, 3), 1);
  assert.equal(skipResForPart({ level: 1, complete: true }, 3), 0);
  assert.equal(skipResForPart({ level: 5, complete: false }, 3), 0);
});

test("loadHtj2kDecoder: instantiates real web/lib/htj2k_decoder.wasm and propagates WASM errors", async () => {
  const wasmBytes = await readFile(WASM_PATH);
  const decoder = await loadHtj2kDecoder(wasmBytes);
  assert.equal(typeof decoder.decodeRgba, "function");

  // Also works with raw ArrayBuffer.
  const abDecoder = await loadHtj2kDecoder(
    wasmBytes.buffer.slice(wasmBytes.byteOffset, wasmBytes.byteOffset + wasmBytes.byteLength),
  );
  assert.equal(typeof abDecoder.decodeRgba, "function");

  assert.throws(() => decoder.decodeRgba(new Uint8Array(0), 0, info()), /empty HTJ2K codestream/);
  assert.throws(
    () => decoder.decodeRgba(new Uint8Array([0xde, 0xad, 0xbe, 0xef]), 0, info()),
    (err) => err instanceof Error && err.message.length > 0,
  );
  assert.throws(
    () => decoder.decodeRgba(new Uint8Array([0xff, 0x4f, 0xff, 0x51, 0x00]), 1, info()),
    (err) => err instanceof Error && err.message.length > 0,
  );
});

test("loadHtj2kDecoder: loads from string/URL via fetch with streaming fallback", async () => {
  const wasmBytes = await readFile(WASM_PATH);
  const origFetch = globalThis.fetch;
  const origStreaming = WebAssembly.instantiateStreaming;

  try {
    globalThis.fetch = async () =>
      new Response(wasmBytes, {
        status: 200,
        headers: { "content-type": "application/octet-stream" },
      });
    WebAssembly.instantiateStreaming = async () => {
      throw new TypeError("incorrect MIME type");
    };

    const decoder = await loadHtj2kDecoder("https://example.invalid/htj2k_decoder.wasm");
    assert.equal(typeof decoder.decodeRgba, "function");

    globalThis.fetch = async () => new Response("missing", { status: 404, statusText: "Not Found" });
    await assert.rejects(
      () => loadHtj2kDecoder(new URL("https://example.invalid/missing.wasm")),
      /404 Not Found/,
    );
  } finally {
    globalThis.fetch = origFetch;
    WebAssembly.instantiateStreaming = origStreaming;
  }
});

test("decodeRgba: ABI arguments, memory growth safety, MONOCHROME1 invert, and wasm_free symmetry", async () => {
  const origInstantiate = WebAssembly.instantiate;
  const memory = new WebAssembly.Memory({ initial: 1, maximum: 4 });
  const liveAllocs = new Map();
  let nextPtr = 64; // 8-byte aligned
  let lastCallArgs = null;
  let lastError = "";

  const mockExports = {
    memory,
    wasm_alloc(len) {
      const ptr = nextPtr;
      nextPtr += Math.max(8, Math.ceil(len / 8) * 8);
      liveAllocs.set(ptr, len);
      return ptr;
    },
    wasm_free(ptr, len) {
      assert.equal(liveAllocs.get(ptr), len, `mismatched free for ptr=${ptr}`);
      liveAllocs.delete(ptr);
    },
    wasm_decode_htj2k_rgba(inPtr, inLen, skipRes, slope, intercept, center, width, invert, outMetaPtr) {
      const copiedIn = new Uint8Array(memory.buffer, inPtr, inLen).slice();
      lastCallArgs = {
        inLen,
        copiedIn: [...copiedIn],
        skipRes,
        slope,
        intercept,
        center,
        width,
        invert,
      };
      // Grow memory inside WASM to verify the wrapper refreshes views on `memory.buffer`
      // and returns an independent Uint8ClampedArray copy.
      memory.grow(1);

      const outLen = 2 * 2 * 4;
      const outPtr = mockExports.wasm_alloc(outLen);
      new Uint8Array(memory.buffer, outPtr, outLen).set([
        10, 10, 10, 255, 20, 20, 20, 255,
        30, 30, 30, 255, 40, 40, 40, 255,
      ]);
      new Uint32Array(memory.buffer, outMetaPtr, 3).set([2, 2, outLen]);
      lastError = "";
      return outPtr;
    },
    wasm_last_error_ptr: () => 0,
    wasm_last_error_len: () => lastError.length,
  };

  try {
    WebAssembly.instantiate = async () => ({ instance: { exports: mockExports } });
    const decoder = await loadHtj2kDecoder(new ArrayBuffer(8));

    const res = decoder.decodeRgba(new Uint8Array([1, 2, 3, 4]), 2, {
      photometricInterpretation: "MONOCHROME1",
      rescaleSlope: 2,
      rescaleIntercept: -500,
      windowCenter: 100,
      windowWidth: 600,
    });

    assert.equal(res.width, 2);
    assert.equal(res.height, 2);
    assert.ok(res.rgba instanceof Uint8ClampedArray);
    assert.notEqual(res.rgba.buffer, memory.buffer);
    assert.deepEqual([...res.rgba.slice(0, 8)], [10, 10, 10, 255, 20, 20, 20, 255]);
    assert.deepEqual(lastCallArgs, {
      inLen: 4,
      copiedIn: [1, 2, 3, 4],
      skipRes: 2,
      slope: 2,
      intercept: -500,
      center: 100,
      width: 600,
      invert: 1,
    });
    assert.equal(liveAllocs.size, 0);

    // Missing VOI window passes (0, 0) so WASM uses auto min/max.
    decoder.decodeRgba(new Uint8Array([9, 8]), 0, {});
    assert.equal(lastCallArgs.center, 0);
    assert.equal(lastCallArgs.width, 0);
    assert.equal(lastCallArgs.slope, 1);
    assert.equal(lastCallArgs.intercept, 0);
    assert.equal(lastCallArgs.invert, 0);
    assert.equal(liveAllocs.size, 0);
  } finally {
    WebAssembly.instantiate = origInstantiate;
  }
});

test("decodeRgba: decodes real sample_256x256.jph codestream at full resolution (skipRes = 0)", async () => {
  const [wasmBytes, jphBytes, metaRaw] = await Promise.all([
    readFile(WASM_PATH),
    readFile(FIXTURE_JPH_PATH),
    readFile(FIXTURE_META_PATH, "utf8"),
  ]);
  const meta = JSON.parse(metaRaw);
  const decoder = await loadHtj2kDecoder(wasmBytes);

  const frameInfo = {
    rescaleSlope: meta.slope,
    rescaleIntercept: meta.intercept,
    windowCenter: meta.windowCenter,
    windowWidth: meta.windowWidth,
    photometricInterpretation: "MONOCHROME2",
  };

  const { width, height, rgba } = decoder.decodeRgba(jphBytes, 0, frameInfo);
  assert.equal(width, meta.width);
  assert.equal(height, meta.height);
  assert.equal(width, 256);
  assert.equal(height, 256);
  assert.ok(rgba instanceof Uint8ClampedArray);
  assert.equal(rgba.byteLength, 256 * 256 * 4);

  assertOpaqueGrayscale(rgba);

  const expectedTopLeft = expectedWindowedGray(meta.fullTopLeft, meta, false);
  const expectedBottomRight = expectedWindowedGray(meta.fullBottomRight, meta, false);
  const lastIdx = (width * height - 1) * 4;
  assert.equal(rgba[0], expectedTopLeft);
  assert.equal(rgba[lastIdx], expectedBottomRight);

  const inverted = decoder.decodeRgba(jphBytes, 0, {
    ...frameInfo,
    photometricInterpretation: "MONOCHROME1",
  });
  assert.equal(inverted.width, 256);
  assert.equal(inverted.height, 256);
  assert.equal(inverted.rgba[0], 255 - expectedTopLeft);
  assert.equal(inverted.rgba[(width * height - 1) * 4], 255 - expectedBottomRight);
});

test("decodeRgba: decodes truncated RPCL preview prefix of sample_256x256.jph (skipRes = 1)", async () => {
  const [wasmBytes, jphBytes, metaRaw] = await Promise.all([
    readFile(WASM_PATH),
    readFile(FIXTURE_JPH_PATH),
    readFile(FIXTURE_META_PATH, "utf8"),
  ]);
  const meta = JSON.parse(metaRaw);
  const decoder = await loadHtj2kDecoder(wasmBytes);

  const previewBytes = jphBytes.subarray(0, meta.ends[1]);
  assert.ok(previewBytes.byteLength < jphBytes.byteLength);

  const frameInfo = {
    rescaleSlope: meta.slope,
    rescaleIntercept: meta.intercept,
    windowCenter: meta.windowCenter,
    windowWidth: meta.windowWidth,
    photometricInterpretation: "MONOCHROME2",
  };

  const { width, height, rgba } = decoder.decodeRgba(previewBytes, 1, frameInfo);
  assert.equal(width, meta.previewWidth);
  assert.equal(height, meta.previewHeight);
  assert.equal(width, 128);
  assert.equal(height, 128);
  assert.ok(rgba instanceof Uint8ClampedArray);
  assert.equal(rgba.byteLength, 128 * 128 * 4);

  assertOpaqueGrayscale(rgba);

  const expectedPreviewTopLeft = expectedWindowedGray(meta.previewTopLeft, meta, false);
  assert.ok(
    Math.abs(rgba[0] - expectedPreviewTopLeft) <= 1,
    `expected top-left ${rgba[0]} to be within +/- 1 of ${expectedPreviewTopLeft}`,
  );
  assert.equal(rgba[0], expectedPreviewTopLeft);
});
