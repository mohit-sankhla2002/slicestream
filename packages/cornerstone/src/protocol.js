// Wire protocol helpers for slicestream SLS1 (docs/PROTOCOL.md).
// Zero dependencies; works in browsers and Node 24+.

export const NATIVE_TRANSFER_SYNTAXES = new Set([
  "1.2.840.10008.1.2.1",
  "1.2.840.10008.1.2",
]);

export const HTJ2K_TRANSFER_SYNTAXES = new Set([
  "1.2.840.10008.1.2.4.201",
  "1.2.840.10008.1.2.4.202",
  "1.2.840.10008.1.2.4.203",
]);

export const DEFAULT_WINDOW_LEVEL = Object.freeze({ center: 40, width: 400 });

const SLS1_MAGIC = [0x53, 0x4c, 0x53, 0x31]; // "SLS1"
const utf8Decoder = new TextDecoder();

function isFiniteNumber(v) {
  return typeof v === "number" && Number.isFinite(v);
}

function normalizeBaseUrl(baseUrl) {
  if (typeof baseUrl !== "string" || baseUrl.trim().length === 0) {
    throw new Error("baseUrl must be a non-empty string");
  }
  return baseUrl.trim().replace(/\/+$/, "");
}

function parseSliceIndex(rawIndex, imageId) {
  if (!/^\d+$/.test(rawIndex)) {
    throw new Error(`Invalid slice index in imageId: ${imageId}`);
  }
  const index = Number(rawIndex);
  if (!Number.isSafeInteger(index) || index < 0) {
    throw new Error(`Slice index out of range in imageId: ${imageId}`);
  }
  return index;
}

function resolveSchemeForHost(host, defaultBaseUrl) {
  if (typeof defaultBaseUrl === "string" && defaultBaseUrl.trim().length > 0) {
    try {
      const candidate = /^[a-zA-Z][a-zA-Z\d+\-.]*:\/\//.test(defaultBaseUrl)
        ? defaultBaseUrl
        : `http://${defaultBaseUrl}`;
      const parsed = new URL(candidate);
      if (parsed.host === host) {
        if (parsed.protocol === "https:" || parsed.protocol === "wss:") {
          return "https:";
        }
        return "http:";
      }
    } catch {
      // Fall through to default scheme.
    }
  }
  return "http:";
}

/**
 * Parse a `slicestream` Cornerstone imageId into `{ baseUrl, seriesUid, index }`.
 *
 * Supported formats:
 * - `slicestream://<origin-or-host>/series/<seriesUid>/slice/<index>`
 * - `slicestream:<seriesUid>/<index>` (uses `defaultBaseUrl`)
 *
 * @param {string} imageId
 * @param {string} [defaultBaseUrl]
 * @returns {{ baseUrl: string, seriesUid: string, index: number }}
 */
export function parseImageId(imageId, defaultBaseUrl) {
  if (typeof imageId !== "string" || !imageId.startsWith("slicestream:")) {
    throw new Error(`Malformed slicestream imageId: ${String(imageId)}`);
  }

  if (imageId.startsWith("slicestream://")) {
    const rest = imageId.slice("slicestream://".length);
    const firstSlash = rest.indexOf("/");
    if (firstSlash <= 0) {
      throw new Error(`Malformed slicestream imageId (missing host or path): ${imageId}`);
    }
    const host = rest.slice(0, firstSlash);
    const path = rest.slice(firstSlash);
    // Expected path: /series/<seriesUid>/slice/<index>
    const segments = path.split("/");
    if (
      segments.length !== 5 ||
      segments[0] !== "" ||
      segments[1] !== "series" ||
      segments[2].length === 0 ||
      segments[3] !== "slice" ||
      segments[4].length === 0
    ) {
      throw new Error(`Malformed slicestream imageId path: ${imageId}`);
    }
    let seriesUid;
    try {
      seriesUid = decodeURIComponent(segments[2]);
    } catch {
      throw new Error(`Malformed URL-encoded seriesUid in imageId: ${imageId}`);
    }
    if (!seriesUid) {
      throw new Error(`Empty seriesUid in imageId: ${imageId}`);
    }
    const index = parseSliceIndex(segments[4], imageId);
    const scheme = resolveSchemeForHost(host, defaultBaseUrl);
    return {
      baseUrl: `${scheme}//${host}`,
      seriesUid,
      index,
    };
  }

  // Relative form: slicestream:<seriesUid>/<index>
  const rel = imageId.slice("slicestream:".length);
  const slash = rel.indexOf("/");
  if (slash <= 0 || rel.indexOf("/", slash + 1) !== -1) {
    throw new Error(`Malformed relative slicestream imageId: ${imageId}`);
  }
  const rawUid = rel.slice(0, slash);
  const rawIndex = rel.slice(slash + 1);
  if (!rawUid || !rawIndex) {
    throw new Error(`Malformed relative slicestream imageId: ${imageId}`);
  }
  let seriesUid;
  try {
    seriesUid = decodeURIComponent(rawUid);
  } catch {
    throw new Error(`Malformed URL-encoded seriesUid in imageId: ${imageId}`);
  }
  if (!seriesUid) {
    throw new Error(`Empty seriesUid in imageId: ${imageId}`);
  }
  const index = parseSliceIndex(rawIndex, imageId);
  const baseUrl = normalizeBaseUrl(defaultBaseUrl);
  return { baseUrl, seriesUid, index };
}

/**
 * Build the WebSocket stream URL for a series. `flow: "credit"` opts the
 * plain stream in to ack-paced flow control; it is ignored when
 * `progressive` is set (the progressive stream is always ack-paced).
 *
 * @param {string} baseUrl
 * @param {string} seriesUid
 * @param {{ progressive?: boolean, flow?: "credit" | null }} [options]
 * @returns {string}
 */
export function buildStreamUrl(baseUrl, seriesUid, { progressive = false, flow = null } = {}) {
  const normalized = normalizeBaseUrl(baseUrl);
  if (typeof seriesUid !== "string" || seriesUid.trim().length === 0) {
    throw new Error("seriesUid must be a non-empty string");
  }
  if (flow !== null && flow !== undefined && flow !== "credit") {
    throw new Error('flow must be "credit" or null');
  }
  let wsBase;
  if (/^wss?:\/\//i.test(normalized)) {
    wsBase = normalized;
  } else if (/^https?:\/\//i.test(normalized)) {
    wsBase = normalized.replace(/^http/i, "ws");
  } else {
    wsBase = `ws://${normalized}`;
  }
  // The progressive stream is always ack-paced; `flow=credit` is plain-only
  // (the server refuses the combination).
  const query = progressive ? "?progressive=htj2k" : flow === "credit" ? "?flow=credit" : "";
  return `${wsBase}/api/series/${encodeURIComponent(seriesUid)}/stream${query}`;
}

/**
 * Decode an `SLS1` binary WebSocket message into `{ index, info, part, data }`.
 * Returns `null` if the payload is not a valid `SLS1` message.
 *
 * @param {ArrayBuffer | ArrayBufferView} buf
 * @returns {{ index: number, info: object, part: { offset: number, total: number, level: number } | null, data: ArrayBuffer } | null}
 */
export function parseSlsFrame(buf) {
  let bytes;
  if (buf instanceof ArrayBuffer) {
    bytes = new Uint8Array(buf);
  } else if (ArrayBuffer.isView(buf)) {
    bytes = new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength);
  } else {
    return null;
  }

  if (bytes.byteLength < 8) return null;
  for (let i = 0; i < 4; i++) {
    if (bytes[i] !== SLS1_MAGIC[i]) return null;
  }

  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const headerLen = view.getUint32(4, true);
  if (headerLen > bytes.byteLength - 8) return null;

  let header;
  try {
    const jsonBytes = bytes.subarray(8, 8 + headerLen);
    header = JSON.parse(utf8Decoder.decode(jsonBytes));
  } catch {
    return null;
  }

  if (!header || !Number.isInteger(header.index) || header.index < 0 || !header.info) {
    return null;
  }

  const payloadStart = bytes.byteOffset + 8 + headerLen;
  const payloadEnd = bytes.byteOffset + bytes.byteLength;
  return {
    index: header.index,
    info: header.info,
    part: header.part ?? null,
    data: bytes.buffer.slice(payloadStart, payloadEnd),
  };
}

/**
 * Reassemble progressive HTJ2K frame parts into a single codestream buffer,
 * tracking monotonic `received` byte count and `complete` status.
 *
 * @param {{ buf: ArrayBuffer, received: number, total: number, level: number, complete: boolean } | null | undefined} existing
 * @param {{ offset: number, total: number, level: number }} part
 * @param {ArrayBuffer | ArrayBufferView} chunk
 * @returns {{ buf: ArrayBuffer, received: number, total: number, level: number, complete: boolean }}
 */
export function applyFramePart(existing, part, chunk) {
  const src =
    chunk instanceof Uint8Array
      ? chunk
      : chunk instanceof ArrayBuffer
        ? new Uint8Array(chunk)
        : ArrayBuffer.isView(chunk)
          ? new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength)
          : new Uint8Array(0);

  const total = part.total;
  const offset = part.offset;
  const level = part.level ?? 0;

  if (!Number.isInteger(total) || total < 0 || !Number.isInteger(offset) || offset < 0) {
    return existing ?? {
      buf: new ArrayBuffer(0),
      received: 0,
      total: 0,
      level: 0,
      complete: false,
    };
  }

  if (offset === 0) {
    const bytes = new Uint8Array(total);
    let end = 0;
    if (total > 0 && src.byteLength > 0) {
      const copyLen = Math.min(src.byteLength, total);
      bytes.set(copyLen < src.byteLength ? src.subarray(0, copyLen) : src, 0);
      end = copyLen;
    }
    return {
      buf: bytes.buffer,
      received: end,
      total,
      level,
      complete: total > 0 && end >= total,
    };
  }

  // Only append contiguous parts matching the current buffer total and received offset.
  if (existing && existing.total === total && offset === existing.received) {
    const bytes =
      existing.buf instanceof ArrayBuffer
        ? new Uint8Array(existing.buf)
        : new Uint8Array(total);
    let end = existing.received;
    if (offset < total && src.byteLength > 0) {
      const copyLen = Math.min(src.byteLength, total - offset);
      bytes.set(copyLen < src.byteLength ? src.subarray(0, copyLen) : src, offset);
      end = Math.max(end, offset + copyLen);
    }
    return {
      buf: bytes.buffer,
      received: end,
      total,
      level: Math.max(existing.level ?? 0, level),
      complete: total > 0 && end >= total,
    };
  }

  // Drop out-of-order or stale parts without regressing monotonic state.
  return existing ?? {
    buf: new ArrayBuffer(0),
    received: 0,
    total,
    level: 0,
    complete: false,
  };
}

/**
 * DWT decomposition levels matching `slicestream_codec::decomposition_levels`.
 *
 * @param {number} rows
 * @param {number} columns
 * @returns {number}
 */
export function decompositionLevels(rows, columns) {
  const shortSide = Math.min(rows || 0, columns || 0);
  if (shortSide <= 0) return 0;
  let levels = 0;
  while (Math.ceil(shortSide / (1 << levels)) > 64) {
    levels += 1;
  }
  return levels;
}

/**
 * Number of finest resolution levels to skip when decoding a progressive part.
 *
 * @param {{ complete?: boolean, level?: number } | null | undefined} part
 * @param {number} [totalLevels=0]
 * @returns {number}
 */
export function skipResForPart(part, totalLevels = 0) {
  if (!part || part.complete) return 0;
  return Math.max(0, totalLevels - (part.level ?? 0));
}

/**
 * Resolve VOI window center & width from `FrameInfo`, falling back to CT soft-tissue defaults.
 *
 * @param {object} [info]
 * @returns {{ center: number, width: number }}
 */
export function windowLevel(info) {
  const ok =
    info &&
    isFiniteNumber(info.windowCenter) &&
    isFiniteNumber(info.windowWidth) &&
    info.windowWidth > 0;
  return ok ? { center: info.windowCenter, width: info.windowWidth } : { ...DEFAULT_WINDOW_LEVEL };
}

/**
 * Encode a client `cursor` control message.
 *
 * @param {number} index
 * @param {number} [velocity=0]
 * @returns {string}
 */
export function encodeCursorMessage(index, velocity = 0) {
  const safeIndex = Number.isFinite(index) ? Math.max(0, Math.trunc(index)) : 0;
  const safeVelocity = isFiniteNumber(velocity) ? velocity : 0;
  return JSON.stringify({ type: "cursor", index: safeIndex, velocity: safeVelocity });
}

/**
 * Encode a client `evicted` control message.
 *
 * @param {number[]} indices
 * @returns {string}
 */
export function encodeEvictedMessage(indices) {
  const clean = Array.isArray(indices)
    ? indices.filter((i) => Number.isInteger(i) && i >= 0)
    : [];
  return JSON.stringify({ type: "evicted", indices: clean });
}

/**
 * Encode a client `ack` flow-control message.
 *
 * @param {number} bytes
 * @returns {string}
 */
export function encodeAckMessage(bytes) {
  const safeBytes = Number.isFinite(bytes) ? Math.max(0, Math.trunc(bytes)) : 0;
  return JSON.stringify({ type: "ack", bytes: safeBytes });
}
