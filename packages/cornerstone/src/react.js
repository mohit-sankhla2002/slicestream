// Cornerstone3D STACK_NEW_IMAGE DOM helper and React hook factory.

import { SeriesStream } from "./connection.js";
import { parseImageId } from "./protocol.js";

const DEFAULT_STACK_EVENTS = ["CORNERSTONE_STACK_NEW_IMAGE", "STACK_NEW_IMAGE"];

function extractSliceTarget(detail, defaultBaseUrl) {
  if (!detail || typeof detail !== "object") return null;

  if (typeof detail.imageId === "string" && detail.imageId.startsWith("slicestream:")) {
    try {
      return parseImageId(detail.imageId, defaultBaseUrl);
    } catch {
      // Fall through to numeric index extraction if imageId cannot be parsed.
    }
  }

  if (Number.isInteger(detail.imageIdIndex) && detail.imageIdIndex >= 0) {
    return { baseUrl: defaultBaseUrl, seriesUid: undefined, index: detail.imageIdIndex };
  }
  if (Number.isInteger(detail.imageIndex) && detail.imageIndex >= 0) {
    return { baseUrl: defaultBaseUrl, seriesUid: undefined, index: detail.imageIndex };
  }
  return null;
}

/**
 * Attach a Cornerstone `STACK_NEW_IMAGE` listener to `element` that forwards
 * active slice changes to a `SeriesStream` or `createSlicestreamLoader()` handle.
 *
 * @param {EventTarget | null | undefined} element
 * @param {SeriesStream | { setCursor: Function, loadImage?: Function } | ((index: number, detail: object) => void)} target
 * @param {{ baseUrl?: string, seriesUid?: string, eventName?: string }} [options]
 * @returns {() => void} Cleanup function that detaches the listener(s).
 */
export function bindStackNewImage(element, target, options = {}) {
  if (!element || typeof element.addEventListener !== "function" || !target) {
    return () => {};
  }

  const eventNames = options.eventName ? [options.eventName] : DEFAULT_STACK_EVENTS;
  const isLoader = typeof target.loadImage === "function" && typeof target.setCursor === "function";

  const handler = (evt) => {
    const extracted = extractSliceTarget(evt?.detail, options.baseUrl);
    if (!extracted) return;

    const { index } = extracted;
    const baseUrl = extracted.baseUrl ?? options.baseUrl;
    const seriesUid = extracted.seriesUid ?? options.seriesUid;

    if (typeof target === "function") {
      target(index, evt.detail);
    } else if (isLoader) {
      if (baseUrl && seriesUid) {
        target.setCursor(baseUrl, seriesUid, index);
      } else if (seriesUid) {
        target.setCursor(seriesUid, index);
      }
    } else if (typeof target.setCursor === "function") {
      target.setCursor(index);
    }
  };

  for (const name of eventNames) {
    element.addEventListener(name, handler);
  }

  return () => {
    for (const name of eventNames) {
      element.removeEventListener(name, handler);
    }
  };
}

/**
 * Create a `useSlicestream(seriesUid, options)` React hook without importing
 * React directly at module load time (keeps runtime dependencies at zero).
 *
 * @param {{ useEffect: Function, useRef: Function }} React
 * @returns {(seriesUid: string | null | undefined, options?: object) => {
 *   readonly stream: SeriesStream | null,
 *   streamRef: { current: SeriesStream | null },
 *   setCursor: (index: number) => void
 * }}
 */
export function createUseSlicestream(React) {
  if (!React || typeof React.useEffect !== "function" || typeof React.useRef !== "function") {
    throw new TypeError("React with useEffect and useRef is required");
  }

  return function useSlicestream(seriesUid, options = {}) {
    const streamRef = React.useRef(null);
    const optionsRef = React.useRef(options);
    optionsRef.current = options;

    React.useEffect(() => {
      if (!seriesUid) {
        streamRef.current = null;
        return undefined;
      }

      const opts = optionsRef.current ?? {};
      let stream;
      let release;

      if (opts.stream) {
        stream = opts.stream;
        release = () => {
          if (opts.closeOnUnmount) stream.close();
        };
      } else if (opts.pool) {
        stream = opts.pool.acquire(opts.baseUrl, seriesUid, opts);
        release = () => opts.pool.release(opts.baseUrl, seriesUid);
      } else if (opts.loader?.pool) {
        stream = opts.loader.pool.acquire(opts.baseUrl, seriesUid, opts);
        release = () => opts.loader.pool.release(opts.baseUrl, seriesUid);
      } else {
        stream = new SeriesStream(opts.baseUrl, seriesUid, opts);
        release = () => stream.close();
      }

      streamRef.current = stream;

      if (typeof opts.initialCursor === "number") {
        stream.setCursor(opts.initialCursor);
      }

      const unbind = opts.element
        ? bindStackNewImage(opts.element, stream, {
            baseUrl: opts.baseUrl,
            seriesUid,
            eventName: opts.eventName,
          })
        : () => {};

      return () => {
        unbind();
        if (streamRef.current === stream) {
          streamRef.current = null;
        }
        release();
      };
    }, [
      seriesUid,
      options.baseUrl,
      options.element,
      options.progressive,
      options.pool,
      options.loader,
      options.stream,
      options.maxCacheSlices,
      options.eventName,
      options.initialCursor,
    ]);

    return {
      get stream() {
        return streamRef.current;
      },
      streamRef,
      setCursor(index) {
        streamRef.current?.setCursor(index);
      },
    };
  };
}
