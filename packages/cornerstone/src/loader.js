// Cornerstone3D ImageLoaderFn adapter and IImage builder for slicestream.

import { StreamPool } from "./connection.js";
import { parseImageId, windowLevel } from "./protocol.js";

function isFiniteNumber(v) {
  return typeof v === "number" && Number.isFinite(v);
}

function computeMinMax(arr) {
  if (!arr || arr.length === 0) {
    return { min: 0, max: 0 };
  }
  let min = arr[0];
  let max = arr[0];
  for (let i = 1; i < arr.length; i++) {
    const v = arr[i];
    if (v < min) min = v;
    if (v > max) max = v;
  }
  return { min, max };
}

function extractByteSlice(data) {
  if (data instanceof ArrayBuffer) {
    return { buffer: data, byteOffset: 0, byteLength: data.byteLength };
  }
  if (ArrayBuffer.isView(data)) {
    return { buffer: data.buffer, byteOffset: data.byteOffset, byteLength: data.byteLength };
  }
  throw new TypeError("frame.data must be an ArrayBuffer or ArrayBufferView");
}

/**
 * Convert a decoded or native `SLS1` frame into a Cornerstone3D `IImage` object.
 *
 * @param {string} imageId
 * @param {{ info: object, data?: ArrayBuffer | ArrayBufferView, decoded?: object }} frame
 * @returns {object}
 */
export function buildCornerstoneImage(imageId, frame) {
  if (!frame || !frame.info) {
    throw new TypeError("frame with frame.info is required");
  }
  const { info } = frame;
  let rows = info.rows ?? 0;
  let columns = info.columns ?? 0;
  let slope = isFiniteNumber(info.rescaleSlope) ? info.rescaleSlope : 1;
  let intercept = isFiniteNumber(info.rescaleIntercept) ? info.rescaleIntercept : 0;
  const { center: windowCenter, width: windowWidth } = windowLevel(info);
  let invert = info.photometricInterpretation === "MONOCHROME1";
  const columnPixelSpacing = isFiniteNumber(info.columnPixelSpacing)
    ? info.columnPixelSpacing
    : 1;
  const rowPixelSpacing = isFiniteNumber(info.rowPixelSpacing) ? info.rowPixelSpacing : 1;

  let pixelData;
  let minPixelValue = 0;
  let maxPixelValue = 0;
  let color = false;
  let rgba = false;

  if (frame.decoded?.pixelData) {
    pixelData = frame.decoded.pixelData;
    rows = frame.decoded.height ?? rows;
    columns = frame.decoded.width ?? columns;
    const samples = frame.decoded.samplesPerPixel ?? info.samplesPerPixel ?? 1;
    color = samples > 1;
    rgba = samples === 4;
    if (
      isFiniteNumber(frame.decoded.minPixelValue) &&
      isFiniteNumber(frame.decoded.maxPixelValue)
    ) {
      minPixelValue = frame.decoded.minPixelValue;
      maxPixelValue = frame.decoded.maxPixelValue;
    } else {
      const mm = computeMinMax(pixelData);
      minPixelValue = mm.min;
      maxPixelValue = mm.max;
    }
  } else if (frame.decoded?.rgba) {
    const srcRgba = frame.decoded.rgba;
    pixelData = srcRgba instanceof Uint8ClampedArray ? srcRgba : new Uint8ClampedArray(srcRgba);
    rows = frame.decoded.height ?? rows;
    columns = frame.decoded.width ?? columns;
    color = true;
    rgba = true;
    minPixelValue = 0;
    maxPixelValue = 255;
    // decodeRgba already applies modality rescale, VOI window, and MONOCHROME1 inversion.
    slope = 1;
    intercept = 0;
    invert = false;
  } else {
    const { buffer, byteOffset, byteLength } = extractByteSlice(frame.data);
    const samples = info.samplesPerPixel ?? 1;
    const bitsAllocated = info.bitsAllocated ?? 8;
    const pixelRepresentation = info.pixelRepresentation ?? 0;

    if (samples === 4) {
      const count = Math.min(rows * columns * 4, byteLength);
      pixelData = new Uint8ClampedArray(buffer, byteOffset, count);
      color = true;
      rgba = true;
      minPixelValue = 0;
      maxPixelValue = 255;
    } else if (samples === 3) {
      const count = Math.min(rows * columns * 3, byteLength);
      pixelData = new Uint8ClampedArray(buffer, byteOffset, count);
      color = true;
      rgba = false;
      minPixelValue = 0;
      maxPixelValue = 255;
    } else if (bitsAllocated === 16) {
      const count = Math.min(rows * columns, Math.floor(byteLength / 2));
      let alignedBuffer = buffer;
      let alignedOffset = byteOffset;
      if (byteOffset % 2 !== 0) {
        alignedBuffer = buffer.slice(byteOffset, byteOffset + count * 2);
        alignedOffset = 0;
      }
      pixelData = pixelRepresentation
        ? new Int16Array(alignedBuffer, alignedOffset, count)
        : new Uint16Array(alignedBuffer, alignedOffset, count);
      const mm = computeMinMax(pixelData);
      minPixelValue = mm.min;
      maxPixelValue = mm.max;
    } else {
      const count = Math.min(rows * columns, byteLength);
      pixelData = pixelRepresentation
        ? new Int8Array(buffer, byteOffset, count)
        : new Uint8Array(buffer, byteOffset, count);
      const mm = computeMinMax(pixelData);
      minPixelValue = mm.min;
      maxPixelValue = mm.max;
    }
  }

  return {
    imageId,
    minPixelValue,
    maxPixelValue,
    slope,
    intercept,
    windowCenter,
    windowWidth,
    rows,
    columns,
    height: rows,
    width: columns,
    color,
    rgba,
    columnPixelSpacing,
    rowPixelSpacing,
    invert,
    sizeInBytes: pixelData.byteLength,
    getPixelData: () => pixelData,
  };
}

/**
 * Create a Cornerstone3D-compatible image loader backed by a `StreamPool`.
 *
 * @param {object} [options]
 * @returns {{
 *   loadImage: (imageId: string) => { promise: Promise<object>, cancelFn: () => void },
 *   setCursor: (baseUrlOrSeriesUid: string, seriesUidOrIndex: string | number, index?: number) => void,
 *   getStream: (baseUrlOrSeriesUid: string, seriesUid?: string) => import("./connection.js").SeriesStream | null,
 *   destroy: () => void,
 *   pool: StreamPool
 * }}
 */
export function createSlicestreamLoader(options = {}) {
  const pool = options.pool ?? new StreamPool(options);
  const ownsPool = !options.pool;
  const acquired = new Map(); // key -> { baseUrl, seriesUid }
  let destroyed = false;

  function ensureStream(baseUrl, seriesUid) {
    if (destroyed) {
      throw new Error("Slicestream loader has been destroyed");
    }
    const normalized = baseUrl.trim().replace(/\/+$/, "");
    const key = `${normalized}|${seriesUid}`;
    const existing = pool.get(normalized, seriesUid);
    if (existing && acquired.has(key)) {
      return existing;
    }
    const stream = pool.acquire(normalized, seriesUid, options);
    if (!acquired.has(key)) {
      acquired.set(key, { baseUrl: normalized, seriesUid });
    }
    return stream;
  }

  function loadImage(imageId) {
    let parsed;
    try {
      parsed = parseImageId(imageId, options.baseUrl);
    } catch (err) {
      return {
        promise: Promise.reject(err),
        cancelFn: () => {},
      };
    }

    let stream;
    try {
      stream = ensureStream(parsed.baseUrl, parsed.seriesUid);
    } catch (err) {
      return {
        promise: Promise.reject(err),
        cancelFn: () => {},
      };
    }

    const controller = new AbortController();
    const promise = stream
      .requestSlice(parsed.index, { signal: controller.signal })
      .then((frame) => buildCornerstoneImage(imageId, frame));

    return {
      promise,
      cancelFn: () => {
        controller.abort();
      },
    };
  }

  function setCursor(baseUrlOrSeriesUid, seriesUidOrIndex, maybeIndex) {
    let baseUrl;
    let seriesUid;
    let index;
    if (maybeIndex === undefined && typeof seriesUidOrIndex === "number") {
      baseUrl = options.baseUrl;
      seriesUid = baseUrlOrSeriesUid;
      index = seriesUidOrIndex;
    } else {
      baseUrl = baseUrlOrSeriesUid;
      seriesUid = seriesUidOrIndex;
      index = maybeIndex;
    }
    if (typeof baseUrl !== "string" || !baseUrl) {
      throw new Error("baseUrl is required for setCursor");
    }
    const stream = ensureStream(baseUrl, seriesUid);
    stream.setCursor(index);
  }

  function getStream(baseUrlOrSeriesUid, maybeSeriesUid) {
    if (maybeSeriesUid === undefined) {
      if (typeof options.baseUrl !== "string" || !options.baseUrl) {
        return null;
      }
      return pool.get(options.baseUrl, baseUrlOrSeriesUid);
    }
    return pool.get(baseUrlOrSeriesUid, maybeSeriesUid);
  }

  function destroy() {
    if (destroyed) return;
    destroyed = true;
    if (ownsPool) {
      pool.destroy();
    } else {
      for (const { baseUrl, seriesUid } of acquired.values()) {
        pool.release(baseUrl, seriesUid);
      }
    }
    acquired.clear();
  }

  return {
    loadImage,
    setCursor,
    getStream,
    destroy,
    pool,
  };
}

/**
 * Register the `"slicestream"` scheme with Cornerstone3D's `imageLoader` module.
 *
 * @param {{ registerImageLoader: (scheme: string, loaderFn: Function) => void }} imageLoader
 * @param {object} [options]
 */
export function registerSlicestreamLoader(imageLoader, options = {}) {
  if (!imageLoader || typeof imageLoader.registerImageLoader !== "function") {
    throw new TypeError("imageLoader.registerImageLoader function is required");
  }
  const loader = createSlicestreamLoader(options);
  imageLoader.registerImageLoader("slicestream", loader.loadImage);
  return loader;
}
