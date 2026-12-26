// Browser/Node WebAssembly HTJ2K decoder wrapper for `htj2k_decoder.wasm`.
// Zero dependencies; exposes `loadHtj2kDecoder(source)` -> `{ decodeRgba }`.

const META_BYTES = 12;
const utf8 = new TextDecoder();
const usable = (v) => typeof v === "number" && Number.isFinite(v);

function toUint8Array(data) {
  if (data instanceof Uint8Array) return data;
  if (data instanceof ArrayBuffer) return new Uint8Array(data);
  if (ArrayBuffer.isView(data)) {
    return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  }
  return null;
}

async function instantiateWasm(source, fetchInit) {
  if (typeof source === "string" || source instanceof URL) {
    const response = await fetch(source, fetchInit);
    if (!response.ok) {
      throw new Error(`failed to fetch HTJ2K WASM (${response.status} ${response.statusText})`);
    }
    if (typeof WebAssembly.instantiateStreaming === "function") {
      try {
        return await WebAssembly.instantiateStreaming(response.clone(), {});
      } catch {
        // Fallback for servers/mocks without `application/wasm` MIME type.
      }
    }
    const bytes = await response.arrayBuffer();
    return WebAssembly.instantiate(bytes, {});
  }
  if (source instanceof ArrayBuffer || ArrayBuffer.isView(source)) {
    return WebAssembly.instantiate(source, {});
  }
  throw new TypeError("invalid WASM source; expected string, URL, ArrayBuffer, or TypedArray");
}

/**
 * Load and instantiate the HTJ2K WebAssembly decoder module.
 *
 * @param {string | URL | ArrayBuffer | ArrayBufferView} [source="./lib/htj2k_decoder.wasm"]
 * @returns {Promise<{ decodeRgba: (codestreamBytes: Uint8Array | ArrayBuffer | ArrayBufferView, skipRes?: number, info?: object) => { width: number, height: number, rgba: Uint8ClampedArray } }>}
 */
export async function loadHtj2kDecoder(source = "./lib/htj2k_decoder.wasm", fetchInit = undefined) {
  const { instance } = await instantiateWasm(source, fetchInit);
  const {
    memory,
    wasm_alloc,
    wasm_free,
    wasm_decode_htj2k_rgba,
    wasm_last_error_ptr,
    wasm_last_error_len,
  } = instance.exports ?? {};

  if (
    !(memory instanceof WebAssembly.Memory) ||
    typeof wasm_alloc !== "function" ||
    typeof wasm_free !== "function" ||
    typeof wasm_decode_htj2k_rgba !== "function" ||
    typeof wasm_last_error_ptr !== "function" ||
    typeof wasm_last_error_len !== "function"
  ) {
    throw new Error("HTJ2K WASM module is missing required exports");
  }

  /**
   * Decode a single-component HTJ2K codestream (or RPCL prefix) into RGBA pixels.
   *
   * @param {Uint8Array | ArrayBuffer | ArrayBufferView} codestreamBytes
   * @param {number} [skipRes=0]
   * @param {object} [info={}]
   * @returns {{ width: number, height: number, rgba: Uint8ClampedArray }}
   */
  function decodeRgba(codestreamBytes, skipRes = 0, info = {}) {
    const bytes = toUint8Array(codestreamBytes);
    if (!bytes) {
      throw new TypeError("codestreamBytes must be a Uint8Array, ArrayBuffer, or TypedArray");
    }
    if (bytes.byteLength === 0) {
      throw new Error("empty HTJ2K codestream");
    }

    const slope = usable(info?.rescaleSlope) ? info.rescaleSlope : 1;
    const intercept = usable(info?.rescaleIntercept) ? info.rescaleIntercept : 0;
    const hasWindow =
      usable(info?.windowCenter) && usable(info?.windowWidth) && info.windowWidth > 0;
    const center = hasWindow ? info.windowCenter : 0;
    const width = hasWindow ? info.windowWidth : 0;
    const invert = info?.photometricInterpretation === "MONOCHROME1" ? 1 : 0;
    const skip = Number.isFinite(skipRes) && skipRes > 0 ? skipRes >>> 0 : 0;

    const inLen = bytes.byteLength >>> 0;
    let inPtr = 0;
    let metaPtr = 0;
    let outPtr = 0;
    let outLen = 0;

    try {
      inPtr = wasm_alloc(inLen) >>> 0;
      if (inPtr === 0) {
        throw new Error("wasm_alloc failed for input codestream");
      }
      metaPtr = wasm_alloc(META_BYTES) >>> 0;
      if (metaPtr === 0) {
        throw new Error("wasm_alloc failed for metadata buffer");
      }

      new Uint8Array(memory.buffer, inPtr, inLen).set(bytes);

      outPtr =
        wasm_decode_htj2k_rgba(
          inPtr,
          inLen,
          skip,
          slope,
          intercept,
          center,
          width,
          invert,
          metaPtr,
        ) >>> 0;

      if (outPtr === 0) {
        const errPtr = wasm_last_error_ptr() >>> 0;
        const errLen = wasm_last_error_len() >>> 0;
        const msg =
          errPtr !== 0 && errLen > 0
            ? utf8.decode(new Uint8Array(memory.buffer, errPtr, errLen))
            : "";
        throw new Error(msg || "HTJ2K WASM decode failed");
      }

      const meta = new Uint32Array(memory.buffer, metaPtr, 3);
      const decodedWidth = meta[0];
      const decodedHeight = meta[1];
      outLen = meta[2];
      // Copy out of WASM linear memory so subsequent memory growth cannot detach the pixels.
      const rgba = new Uint8ClampedArray(memory.buffer.slice(outPtr, outPtr + outLen));
      return { width: decodedWidth, height: decodedHeight, rgba };
    } finally {
      if (outPtr !== 0) wasm_free(outPtr, outLen);
      if (metaPtr !== 0) wasm_free(metaPtr, META_BYTES);
      if (inPtr !== 0) wasm_free(inPtr, inLen);
    }
  }

  return { decodeRgba };
}
