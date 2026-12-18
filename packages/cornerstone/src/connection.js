// WebSocket stream connection, LRU frame cache, progressive reassembly,
// flow-control acks, and reference-counted StreamPool.

import {
  HTJ2K_TRANSFER_SYNTAXES,
  applyFramePart,
  buildStreamUrl,
  decompositionLevels,
  encodeAckMessage,
  encodeCursorMessage,
  encodeEvictedMessage,
  parseSlsFrame,
  skipResForPart,
} from "./protocol.js";

const DEFAULT_MAX_CACHE_SLICES = 256;
const DEFAULT_CURSOR_THROTTLE_MS = 16;

function normalizeBaseUrl(baseUrl) {
  if (typeof baseUrl !== "string" || baseUrl.trim().length === 0) {
    throw new Error("baseUrl must be a non-empty string");
  }
  return baseUrl.trim().replace(/\/+$/, "");
}

function makeAbortError(message = "Slice request cancelled") {
  const err = new Error(message);
  err.name = "AbortError";
  return err;
}

function decodeWithHtj2k(decoder, codestreamBytes, skipRes, info) {
  if (typeof decoder.decodeSamples === "function") {
    return decoder.decodeSamples(codestreamBytes, skipRes, info);
  }
  if (typeof decoder.decodeRgba === "function") {
    return decoder.decodeRgba(codestreamBytes, skipRes, info);
  }
  throw new Error("htj2kDecoder must implement decodeSamples or decodeRgba");
}

/**
 * Single WebSocket connection to a slicestream series endpoint.
 * Manages LRU frame caching, `evicted` notifications, progressive HTJ2K
 * part reassembly, `ack` flow control, and throttled `cursor` updates.
 */
export class SeriesStream {
  /**
   * @param {string} baseUrl
   * @param {string} seriesUid
   * @param {object} [options]
   */
  constructor(baseUrl, seriesUid, options = {}) {
    this.baseUrl = normalizeBaseUrl(baseUrl);
    if (typeof seriesUid !== "string" || seriesUid.trim().length === 0) {
      throw new Error("seriesUid must be a non-empty string");
    }
    this.seriesUid = seriesUid;
    this.progressive = Boolean(options.progressive);
    if (options.flow !== undefined && options.flow !== null && options.flow !== "credit") {
      throw new Error('flow must be "credit" or null');
    }
    /** Requested plain-stream flow control (`"credit"` or `null`). */
    this.flow = options.flow ?? null;
    /** Whether the server confirmed credit mode in its hello. */
    this.credit = false;
    this.maxCacheSlices =
      Number.isInteger(options.maxCacheSlices) && options.maxCacheSlices > 0
        ? options.maxCacheSlices
        : DEFAULT_MAX_CACHE_SLICES;

    this._WsCtor = options.WebSocket ?? globalThis.WebSocket;
    if (typeof this._WsCtor !== "function") {
      throw new Error("A WebSocket constructor must be available or passed via options.WebSocket");
    }

    this._htj2kDecoder = options.htj2kDecoder ?? null;
    this._cursorThrottleMs =
      typeof options.cursorThrottleMs === "number" && options.cursorThrottleMs >= 0
        ? options.cursorThrottleMs
        : DEFAULT_CURSOR_THROTTLE_MS;
    this._minPreviewBytes =
      typeof options.minPreviewBytes === "number" && options.minPreviewBytes >= 0
        ? options.minPreviewBytes
        : 0;
    this._fallbackToPlain = Boolean(options.fallbackToPlain);
    this._onPreview = typeof options.onPreview === "function" ? options.onPreview : null;
    this._onSeries = typeof options.onSeries === "function" ? options.onSeries : null;
    this._onError = typeof options.onError === "function" ? options.onError : null;
    this._now = typeof options.now === "function" ? options.now : () => performance.now();

    this.series = null;
    this.sliceCount = null;
    this.first = null;
    this.cursor = null;
    this.velocity = 0;
    this.closed = false;

    this._cache = new Map(); // index -> stored frame (LRU insertion order)
    this._partials = new Map(); // index -> { info, partState }
    this._pending = new Map(); // index -> Set<{ resolve, reject, cleanup }>

    this._ackBytes = 0;
    this._evictedCount = 0;
    this._framesReceived = 0;
    this._lastMove = null;
    this._lastCursorSentAt = -Infinity;
    this._cursorDirty = false;
    this._cursorTimer = null;
    this._opened = false;
    this._connected = false;
    this._fallbackUsed = false;
    this._ws = null;

    this._openSocket(this.progressive);
  }

  _openSocket(progressive) {
    if (this.closed) return;
    this.progressive = Boolean(progressive);
    this.credit = false;
    this.url = buildStreamUrl(this.baseUrl, this.seriesUid, {
      progressive: this.progressive,
      flow: this.flow,
    });
    const ws = new this._WsCtor(this.url);
    ws.binaryType = "arraybuffer";
    this._ws = ws;
    this._opened = false;

    ws.onopen = () => {
      if (this.closed || this._ws !== ws) return;
      this._opened = true;
      this._connected = true;
      if (this.cursor !== null) {
        this._sendCursorNow(this._now());
      }
    };

    ws.onmessage = (event) => {
      if (this.closed || this._ws !== ws) return;
      const payload = event?.data;
      if (typeof payload === "string") {
        this._handleText(payload);
      } else if (payload && typeof payload.arrayBuffer === "function") {
        payload.arrayBuffer().then(
          (buf) => {
            if (!this.closed && this._ws === ws) this._handleBinary(buf);
          },
          (err) => this._onError?.(err),
        );
      } else if (payload) {
        this._handleBinary(payload);
      }
    };

    ws.onerror = (event) => {
      if (this.closed || this._ws !== ws) return;
      const err = event?.error instanceof Error ? event.error : new Error("WebSocket error");
      this._onError?.(err);
    };

    ws.onclose = () => {
      if (this._ws !== ws) return;
      this._connected = false;
      if (
        !this.closed &&
        this._fallbackToPlain &&
        this.progressive &&
        !this._opened &&
        !this._fallbackUsed
      ) {
        this._fallbackUsed = true;
        this._openSocket(false);
        return;
      }
      this._rejectAllPending(new Error("SeriesStream WebSocket closed"));
    };
  }

  _isOpen() {
    const openState = this._WsCtor.OPEN ?? 1;
    return Boolean(this._ws && this._ws.readyState === openState);
  }

  _send(text) {
    if (!this.closed && this._isOpen()) {
      this._ws.send(text);
      return true;
    }
    return false;
  }

  _sendCursorNow(now) {
    if (this.cursor === null) return;
    if (this._send(encodeCursorMessage(this.cursor, this.velocity))) {
      this._lastCursorSentAt = now;
      this._cursorDirty = false;
    } else {
      this._cursorDirty = true;
    }
  }

  _handleText(text) {
    let msg;
    try {
      msg = JSON.parse(text);
    } catch {
      return;
    }
    if (msg?.type === "series" && msg.series) {
      this.series = msg.series;
      this.sliceCount =
        typeof msg.series.sliceCount === "number" ? msg.series.sliceCount : null;
      this.first = msg.series.first ?? null;
      if (msg.progressive === "htj2k") {
        this.progressive = true;
      }
      // Ack plain frames only once the server confirms credit mode, so an
      // older server that ignores `?flow=credit` is not sent acks.
      this.credit = msg.flow === "credit";
      this._onSeries?.(msg.series);
    }
  }

  _handleBinary(buf) {
    const parsed = parseSlsFrame(buf);
    if (!parsed) return;

    this._framesReceived += 1;
    if (this.progressive || this.credit) {
      this._ackBytes += parsed.data.byteLength;
      this._send(encodeAckMessage(this._ackBytes));
    }

    if (parsed.part) {
      const prev = this._partials.get(parsed.index) ?? null;
      const partState = applyFramePart(prev?.partState ?? null, parsed.part, parsed.data);

      if (!partState.complete) {
        this._partials.set(parsed.index, { info: parsed.info, partState });
        this._maybeDecodePreview(parsed.index, parsed.info, partState);
        return;
      }

      this._partials.delete(parsed.index);
      const frame = {
        index: parsed.index,
        info: parsed.info,
        data: partState.buf,
        partState,
        complete: true,
      };
      this._finalizeFrame(frame);
      return;
    }

    this._partials.delete(parsed.index);
    const frame = {
      index: parsed.index,
      info: parsed.info,
      data: parsed.data,
      partState: null,
      complete: true,
    };
    this._finalizeFrame(frame);
  }

  _maybeDecodePreview(index, info, partState) {
    if (!this._htj2kDecoder || !this._onPreview) return;
    if (partState.received <= 0 || partState.received < this._minPreviewBytes) return;

    const totalLevels = decompositionLevels(info.rows, info.columns);
    const skipRes = skipResForPart(partState, totalLevels);
    const codestream = new Uint8Array(partState.buf, 0, partState.received);

    let result;
    try {
      result = decodeWithHtj2k(this._htj2kDecoder, codestream, skipRes, info);
    } catch {
      // Partial prefixes before the first complete resolution are expected to fail.
      return;
    }

    if (result && typeof result.then === "function") {
      result.then(
        (decoded) => {
          if (this.closed || this._cache.has(index)) return;
          this._onPreview?.({ index, info, decoded, partState, complete: false });
        },
        () => {
          // Ignore preview decode errors.
        },
      );
    } else if (result) {
      this._onPreview({ index, info, decoded: result, partState, complete: false });
    }
  }

  _finalizeFrame(frame) {
    const needsHtj2k =
      this._htj2kDecoder && HTJ2K_TRANSFER_SYNTAXES.has(frame.info?.transferSyntax);

    if (!needsHtj2k) {
      this._cacheSet(frame.index, frame);
      this._resolvePending(frame.index, frame);
      return;
    }

    let result;
    try {
      result = decodeWithHtj2k(this._htj2kDecoder, new Uint8Array(frame.data), 0, frame.info);
    } catch (err) {
      this._rejectPending(frame.index, err);
      return;
    }

    if (result && typeof result.then === "function") {
      result.then(
        (decoded) => {
          if (this.closed) return;
          frame.decoded = decoded;
          this._cacheSet(frame.index, frame);
          this._resolvePending(frame.index, frame);
        },
        (err) => {
          this._rejectPending(frame.index, err);
        },
      );
    } else {
      frame.decoded = result;
      this._cacheSet(frame.index, frame);
      this._resolvePending(frame.index, frame);
    }
  }

  _cacheGet(index) {
    const entry = this._cache.get(index);
    if (!entry) return undefined;
    // Refresh MRU position.
    this._cache.delete(index);
    this._cache.set(index, entry);
    return entry;
  }

  _cacheSet(index, frame) {
    if (this._cache.has(index)) {
      this._cache.delete(index);
    }
    this._cache.set(index, frame);

    const evicted = [];
    while (this._cache.size > this.maxCacheSlices) {
      const oldestKey = this._cache.keys().next().value;
      this._cache.delete(oldestKey);
      this._partials.delete(oldestKey);
      evicted.push(oldestKey);
    }
    if (evicted.length > 0) {
      this._evictedCount += evicted.length;
      this._send(encodeEvictedMessage(evicted));
    }
  }

  _resolvePending(index, frame) {
    const waiters = this._pending.get(index);
    if (!waiters) return;
    this._pending.delete(index);
    for (const waiter of waiters) {
      waiter.cleanup();
      waiter.resolve(frame);
    }
  }

  _rejectPending(index, err) {
    const waiters = this._pending.get(index);
    if (!waiters) return;
    this._pending.delete(index);
    for (const waiter of waiters) {
      waiter.cleanup();
      waiter.reject(err);
    }
  }

  _rejectAllPending(err) {
    for (const waiters of this._pending.values()) {
      for (const waiter of waiters) {
        waiter.cleanup();
        waiter.reject(err);
      }
    }
    this._pending.clear();
  }

  /**
   * Update the viewer cursor, compute smoothed velocity (slices/sec),
   * and send a throttled `{ type: "cursor", index, velocity }` message.
   *
   * @param {number} index
   */
  setCursor(index) {
    if (this.closed || !Number.isFinite(index)) return;
    let next = Math.max(0, Math.trunc(index));
    if (typeof this.sliceCount === "number" && this.sliceCount > 0) {
      next = Math.min(this.sliceCount - 1, next);
    }

    const now = this._now();
    if (this._lastMove !== null) {
      const dt = Math.max(1, now - this._lastMove.t) / 1000;
      const instVel = (next - this._lastMove.i) / dt;
      this.velocity = 0.6 * this.velocity + 0.4 * instVel;
    }
    this._lastMove = { t: now, i: next };
    this.cursor = next;

    const elapsed = now - this._lastCursorSentAt;
    if (this._cursorThrottleMs <= 0 || elapsed >= this._cursorThrottleMs) {
      if (this._cursorTimer !== null) {
        clearTimeout(this._cursorTimer);
        this._cursorTimer = null;
      }
      this._sendCursorNow(now);
    } else {
      this._cursorDirty = true;
      if (this._cursorTimer === null) {
        const delay = Math.max(1, Math.ceil(this._cursorThrottleMs - elapsed));
        this._cursorTimer = setTimeout(() => {
          this._cursorTimer = null;
          if (!this.closed && this._cursorDirty) {
            this._sendCursorNow(this._now());
          }
        }, delay);
        this._cursorTimer.unref?.();
      }
    }
  }

  /**
   * Request a complete frame for `index`, resolving from the LRU cache if present
   * or waiting until the server delivers the full frame.
   *
   * @param {number} index
   * @param {{ signal?: AbortSignal }} [options]
   * @returns {Promise<{ index: number, info: object, data: ArrayBuffer, partState: object | null, complete: boolean, decoded?: object }>}
   */
  requestSlice(index, { signal } = {}) {
    if (!Number.isInteger(index) || index < 0) {
      return Promise.reject(new Error(`Invalid slice index: ${index}`));
    }
    if (signal?.aborted) {
      return Promise.reject(makeAbortError());
    }

    const cached = this._cacheGet(index);
    if (cached) {
      return Promise.resolve(cached);
    }
    if (this.closed) {
      return Promise.reject(new Error("SeriesStream is closed"));
    }

    return new Promise((resolve, reject) => {
      let waiters = this._pending.get(index);
      if (!waiters) {
        waiters = new Set();
        this._pending.set(index, waiters);
      }

      const onAbort = () => {
        waiter.cleanup();
        waiters.delete(waiter);
        if (waiters.size === 0) {
          this._pending.delete(index);
        }
        reject(makeAbortError());
      };

      const waiter = {
        resolve,
        reject,
        cleanup: () => {
          signal?.removeEventListener("abort", onAbort);
        },
      };

      if (signal) {
        signal.addEventListener("abort", onAbort, { once: true });
      }
      waiters.add(waiter);
    });
  }

  /**
   * Close the WebSocket connection and reject any pending slice requests.
   */
  close() {
    if (this.closed) return;
    this.closed = true;
    this._connected = false;
    if (this._cursorTimer !== null) {
      clearTimeout(this._cursorTimer);
      this._cursorTimer = null;
    }
    const ws = this._ws;
    this._ws = null;
    if (ws) {
      ws.onopen = ws.onmessage = ws.onerror = ws.onclose = null;
      try {
        ws.close();
      } catch {
        // Ignore close errors from mock or already-closed sockets.
      }
    }
    this._partials.clear();
    this._rejectAllPending(new Error("SeriesStream closed"));
  }

  /**
   * Return diagnostic metrics and cache state for this stream.
   */
  stats() {
    return {
      baseUrl: this.baseUrl,
      seriesUid: this.seriesUid,
      sliceCount: this.sliceCount,
      cachedSlices: this._cache.size,
      partialSlices: this._partials.size,
      pendingSlices: this._pending.size,
      cursor: this.cursor,
      velocity: this.velocity,
      progressive: this.progressive,
      credit: this.credit,
      ackBytes: this._ackBytes,
      evictedCount: this._evictedCount,
      framesReceived: this._framesReceived,
      connected: this._connected,
      closed: this.closed,
    };
  }
}

/**
 * Reference-counted pool of active `SeriesStream` instances keyed by
 * `${baseUrl}|${seriesUid}`.
 */
export class StreamPool {
  /**
   * @param {object} [defaultOptions]
   */
  constructor(defaultOptions = {}) {
    this.defaultOptions = { ...defaultOptions };
    this._entries = new Map(); // key -> { stream, refCount }
  }

  _key(baseUrl, seriesUid) {
    return `${normalizeBaseUrl(baseUrl)}|${seriesUid}`;
  }

  /**
   * Acquire (or reuse) a `SeriesStream`, incrementing its reference count.
   *
   * @param {string} baseUrl
   * @param {string} seriesUid
   * @param {object} [options]
   * @returns {SeriesStream}
   */
  acquire(baseUrl, seriesUid, options = {}) {
    const key = this._key(baseUrl, seriesUid);
    const existing = this._entries.get(key);
    if (existing && !existing.stream.closed) {
      existing.refCount += 1;
      return existing.stream;
    }
    const stream = new SeriesStream(baseUrl, seriesUid, {
      ...this.defaultOptions,
      ...options,
    });
    this._entries.set(key, { stream, refCount: 1 });
    return stream;
  }

  /**
   * Look up an existing open `SeriesStream` without modifying its reference count.
   *
   * @param {string} baseUrl
   * @param {string} seriesUid
   * @returns {SeriesStream | null}
   */
  get(baseUrl, seriesUid) {
    const key = this._key(baseUrl, seriesUid);
    const existing = this._entries.get(key);
    if (!existing || existing.stream.closed) {
      return null;
    }
    return existing.stream;
  }

  /**
   * Decrement the reference count for a stream and close it when it reaches zero.
   *
   * @param {string} baseUrl
   * @param {string} seriesUid
   */
  release(baseUrl, seriesUid) {
    const key = this._key(baseUrl, seriesUid);
    const existing = this._entries.get(key);
    if (!existing) return;
    existing.refCount -= 1;
    if (existing.refCount <= 0) {
      this._entries.delete(key);
      existing.stream.close();
    }
  }

  /**
   * Close all pooled streams and clear the pool.
   */
  destroy() {
    for (const { stream } of this._entries.values()) {
      stream.close();
    }
    this._entries.clear();
  }

  get size() {
    return this._entries.size;
  }
}
