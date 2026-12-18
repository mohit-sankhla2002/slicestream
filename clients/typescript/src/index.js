const textEncoder = new TextEncoder();

/**
 * Error thrown when the slicestream HTTP server responds with a non-2xx status.
 */
export class SlicestreamHttpError extends Error {
  /**
   * @param {number} status HTTP status code
   * @param {string} body Response body text
   * @param {string} [message] Optional custom message
   */
  constructor(status, body, message) {
    super(message ?? (body ? `HTTP ${status}: ${body}` : `HTTP ${status}`));
    this.name = "SlicestreamHttpError";
    this.status = status;
    this.body = body;
  }
}

function encodeSegment(value) {
  return encodeURIComponent(String(value));
}

function encodeFrameList(frames) {
  if (Array.isArray(frames)) {
    return frames.map((f) => encodeSegment(f)).join(",");
  }
  return String(frames)
    .split(",")
    .map((f) => encodeSegment(f.trim()))
    .join(",");
}

function buildSearchParams(params) {
  const search = new URLSearchParams();
  if (!params) return search;
  for (const [key, value] of Object.entries(params)) {
    if (value === undefined || value === null) continue;
    if (Array.isArray(value)) {
      if (value.length > 0) {
        search.set(key, value.map((v) => String(v)).join(","));
      }
    } else {
      search.set(key, String(value));
    }
  }
  return search;
}

function formatWindowParam(window) {
  if (window === undefined || window === null) return undefined;
  if (typeof window === "string") return window;
  const base = `${window.center},${window.width}`;
  return window.function ? `${base},${window.function}` : base;
}

function formatViewportParam(viewport) {
  if (viewport === undefined || viewport === null) return undefined;
  if (typeof viewport === "string") return viewport;
  const hasCrop =
    viewport.sx !== undefined ||
    viewport.sy !== undefined ||
    viewport.sw !== undefined ||
    viewport.sh !== undefined;
  if (!hasCrop) {
    return `${viewport.width},${viewport.height}`;
  }
  return [
    viewport.width,
    viewport.height,
    viewport.sx ?? "",
    viewport.sy ?? "",
    viewport.sw ?? "",
    viewport.sh ?? "",
  ].join(",");
}

function buildRenderQuery({ window, viewport, quality }) {
  return buildSearchParams({
    window: formatWindowParam(window),
    viewport: formatViewportParam(viewport),
    quality,
  });
}

function renderAcceptHeader(format, allowMultipart) {
  if (!format) return "*/*";
  const normalized = String(format).toLowerCase();
  if (normalized === "png" || normalized === "image/png") {
    return allowMultipart
      ? 'image/png, multipart/related; type="image/png"'
      : "image/png";
  }
  if (normalized === "jpeg" || normalized === "jpg" || normalized === "image/jpeg") {
    return allowMultipart
      ? 'image/jpeg, multipart/related; type="image/jpeg"'
      : "image/jpeg";
  }
  return String(format);
}

/**
 * Zero-dependency client for slicestream's HTTP REST and DICOMweb endpoints.
 */
export class SlicestreamClient {
  /**
   * @param {{ baseUrl: string, token?: string, fetch?: typeof globalThis.fetch }} options
   */
  constructor(options = {}) {
    if (!options || !options.baseUrl) {
      throw new TypeError("SlicestreamClient requires a non-empty baseUrl");
    }
    const fetchImpl = options.fetch ?? globalThis.fetch;
    if (typeof fetchImpl !== "function") {
      throw new TypeError("SlicestreamClient requires a fetch implementation");
    }
    this.baseUrl = String(options.baseUrl).replace(/\/+$/, "");
    this.token = options.token ?? null;
    this.fetch = fetchImpl;
  }

  /**
   * @param {string} path
   * @param {URLSearchParams} [query]
   * @returns {string}
   */
  _buildUrl(path, query) {
    const qs = query ? query.toString() : "";
    return qs ? `${this.baseUrl}${path}?${qs}` : `${this.baseUrl}${path}`;
  }

  /**
   * @param {string} path
   * @param {{ method?: string, headers?: Record<string, string>, body?: BodyInit, query?: URLSearchParams, auth?: boolean }} [opts]
   * @returns {Promise<Response>}
   */
  async _request(path, opts = {}) {
    const { method = "GET", headers = {}, body, query, auth = false } = opts;
    const reqHeaders = { ...headers };
    if (auth && this.token) {
      reqHeaders.Authorization = `Bearer ${this.token}`;
    }
    const url = this._buildUrl(path, query);
    const res = await (this.fetch)(url, {
      method,
      headers: reqHeaders,
      body,
    });
    if (!res.ok) {
      const errBody = await res.text().catch(() => "");
      throw new SlicestreamHttpError(res.status, errBody);
    }
    return res;
  }

  async _json(path, opts = {}) {
    const res = await this._request(path, opts);
    return res.json();
  }

  async _binary(path, opts = {}) {
    const res = await this._request(path, opts);
    return {
      data: await res.arrayBuffer(),
      contentType: res.headers.get("content-type") ?? "",
    };
  }

  /**
   * Fetch the OpenAPI specification (`GET /openapi.json`).
   * @returns {Promise<Record<string, unknown>>}
   */
  openapi() {
    return this._json("/openapi.json", {
      headers: { Accept: "application/json" },
    });
  }

  /**
   * List all indexed series (`GET /api/series`).
   * @returns {Promise<Array<import("./index.d.ts").SeriesSummary>>}
   */
  listSeries() {
    return this._json("/api/series", {
      headers: { Accept: "application/json" },
    });
  }

  /**
   * Get metadata summary for a single series (`GET /api/series/{uid}`).
   * @param {string} seriesUid
   * @returns {Promise<import("./index.d.ts").SeriesSummary>}
   */
  getSeries(seriesUid) {
    return this._json(`/api/series/${encodeSegment(seriesUid)}`, {
      headers: { Accept: "application/json" },
    });
  }

  /**
   * Fetch a single slice frame and its parsed `x-slicestream-frame-info` header
   * (`GET /api/series/{uid}/frames/{index}`).
   * @param {string} seriesUid
   * @param {number} index
   * @returns {Promise<{ info: import("./index.d.ts").FrameInfo | null, data: ArrayBuffer }>}
   */
  async getFrame(seriesUid, index) {
    const res = await this._request(
      `/api/series/${encodeSegment(seriesUid)}/frames/${encodeSegment(index)}`,
    );
    const rawInfo = res.headers.get("x-slicestream-frame-info");
    const info = rawInfo ? JSON.parse(rawInfo) : null;
    const data = await res.arrayBuffer();
    return { info, data };
  }

  /**
   * List studies with stability status and aggregates (`GET /api/studies`).
   * @param {{ stable?: boolean, limit?: number, offset?: number }} [opts]
   * @returns {Promise<Array<import("./index.d.ts").StudyStatusRow>>}
   */
  listStudies({ stable, limit, offset } = {}) {
    const query = buildSearchParams({ stable, limit, offset });
    return this._json("/api/studies", {
      query,
      headers: { Accept: "application/json" },
    });
  }

  /**
   * Get stability status and aggregates for one study (`GET /api/studies/{uid}`).
   * @param {string} studyUid
   * @returns {Promise<import("./index.d.ts").StudyStatusRow>}
   */
  getStudy(studyUid) {
    return this._json(`/api/studies/${encodeSegment(studyUid)}`, {
      headers: { Accept: "application/json" },
    });
  }

  /**
   * Ingest a single DICOM Part-10 instance (`POST /api/instances`).
   * Sends `Authorization: Bearer <token>` if configured.
   * @param {Uint8Array | ArrayBuffer | Blob} dicomBytes
   * @returns {Promise<import("./index.d.ts").PostInstanceResponse>}
   */
  postInstance(dicomBytes) {
    return this._json("/api/instances", {
      method: "POST",
      auth: true,
      headers: {
        "Content-Type": "application/dicom",
        Accept: "application/json",
      },
      body: dicomBytes,
    });
  }

  /**
   * Store one or more DICOM Part-10 instances via STOW-RS
   * (`POST /dicom-web/studies` or `POST /dicom-web/studies/{study}`).
   * Sends `Authorization: Bearer <token>` if configured.
   * @param {Array<Uint8Array | ArrayBuffer | Blob> | Uint8Array | ArrayBuffer | Blob} instances
   * @param {string} [studyUid]
   * @returns {Promise<Record<string, unknown>>}
   */
  stow(instances, studyUid) {
    const list = Array.isArray(instances) ? instances : [instances];
    if (list.length === 0) {
      throw new TypeError("stow requires at least one DICOM instance");
    }
    const boundary = `slicestream-${crypto.randomUUID()}`;
    const partHeader = textEncoder.encode(
      `--${boundary}\r\nContent-Type: application/dicom\r\n\r\n`,
    );
    const crlf = textEncoder.encode("\r\n");
    const closing = textEncoder.encode(`--${boundary}--\r\n`);

    const parts = [];
    for (const instance of list) {
      parts.push(partHeader, instance, crlf);
    }
    parts.push(closing);
    const body = new Blob(parts);

    const path = studyUid
      ? `/dicom-web/studies/${encodeSegment(studyUid)}`
      : "/dicom-web/studies";

    return this._json(path, {
      method: "POST",
      auth: true,
      headers: {
        "Content-Type": `multipart/related; type="application/dicom"; boundary=${boundary}`,
        Accept: "application/dicom+json",
      },
      body,
    });
  }

  /**
   * QIDO-RS study search (`GET /dicom-web/studies`).
   * @param {Record<string, unknown>} [params]
   * @returns {Promise<Array<Record<string, unknown>>>}
   */
  qidoStudies(params = {}) {
    return this._json("/dicom-web/studies", {
      query: buildSearchParams(params),
      headers: { Accept: "application/dicom+json" },
    });
  }

  /**
   * QIDO-RS series search (`GET /dicom-web/studies/{study}/series` or `/dicom-web/series`).
   * @param {string | null | undefined} [studyUid]
   * @param {Record<string, unknown>} [params]
   * @returns {Promise<Array<Record<string, unknown>>>}
   */
  qidoSeries(studyUid, params = {}) {
    const path = studyUid
      ? `/dicom-web/studies/${encodeSegment(studyUid)}/series`
      : "/dicom-web/series";
    return this._json(path, {
      query: buildSearchParams(params),
      headers: { Accept: "application/dicom+json" },
    });
  }

  /**
   * QIDO-RS instance search (`GET /dicom-web/.../instances`).
   * @param {string | null | undefined} [studyUid]
   * @param {string | null | undefined} [seriesUid]
   * @param {Record<string, unknown>} [params]
   * @returns {Promise<Array<Record<string, unknown>>>}
   */
  qidoInstances(studyUid, seriesUid, params = {}) {
    let path = "/dicom-web/instances";
    if (studyUid && seriesUid) {
      path = `/dicom-web/studies/${encodeSegment(studyUid)}/series/${encodeSegment(seriesUid)}/instances`;
    } else if (studyUid) {
      path = `/dicom-web/studies/${encodeSegment(studyUid)}/instances`;
    }
    return this._json(path, {
      query: buildSearchParams(params),
      headers: { Accept: "application/dicom+json" },
    });
  }

  /**
   * WADO-RS metadata retrieval at study, series, or instance level.
   * @param {{ studyUid: string, seriesUid?: string, sopUid?: string }} target
   * @returns {Promise<Array<Record<string, unknown>>>}
   */
  wadoMetadata({ studyUid, seriesUid, sopUid }) {
    if (!studyUid) {
      throw new TypeError("wadoMetadata requires studyUid");
    }
    let path = `/dicom-web/studies/${encodeSegment(studyUid)}/metadata`;
    if (seriesUid && sopUid) {
      path = `/dicom-web/studies/${encodeSegment(studyUid)}/series/${encodeSegment(seriesUid)}/instances/${encodeSegment(sopUid)}/metadata`;
    } else if (seriesUid) {
      path = `/dicom-web/studies/${encodeSegment(studyUid)}/series/${encodeSegment(seriesUid)}/metadata`;
    }
    return this._json(path, {
      headers: { Accept: "application/dicom+json" },
    });
  }

  /**
   * WADO-RS frame retrieval
   * (`GET /dicom-web/studies/{study}/series/{series}/instances/{sop}/frames/{frame}`).
   * @param {string} studyUid
   * @param {string} seriesUid
   * @param {string} sopUid
   * @param {number | string | number[]} [frame=1]
   * @param {{ accept?: string }} [opts]
   * @returns {Promise<{ data: ArrayBuffer, contentType: string }>}
   */
  wadoFrame(studyUid, seriesUid, sopUid, frame = 1, { accept } = {}) {
    const path = `/dicom-web/studies/${encodeSegment(studyUid)}/series/${encodeSegment(seriesUid)}/instances/${encodeSegment(sopUid)}/frames/${encodeFrameList(frame)}`;
    return this._binary(path, {
      headers: {
        Accept: accept ?? "application/octet-stream",
      },
    });
  }

  /**
   * WADO-RS rendered image retrieval (`/rendered`).
   * @param {import("./index.d.ts").WadoRenderedParams} params
   * @returns {Promise<{ data: ArrayBuffer, contentType: string }>}
   */
  wadoRendered({
    studyUid,
    seriesUid,
    sopUid,
    frames,
    format,
    window,
    viewport,
    quality,
  }) {
    if (!studyUid) {
      throw new TypeError("wadoRendered requires studyUid");
    }
    let path = `/dicom-web/studies/${encodeSegment(studyUid)}/rendered`;
    if (seriesUid && sopUid && frames !== undefined && frames !== null) {
      path = `/dicom-web/studies/${encodeSegment(studyUid)}/series/${encodeSegment(seriesUid)}/instances/${encodeSegment(sopUid)}/frames/${encodeFrameList(frames)}/rendered`;
    } else if (seriesUid && sopUid) {
      path = `/dicom-web/studies/${encodeSegment(studyUid)}/series/${encodeSegment(seriesUid)}/instances/${encodeSegment(sopUid)}/rendered`;
    } else if (seriesUid) {
      path = `/dicom-web/studies/${encodeSegment(studyUid)}/series/${encodeSegment(seriesUid)}/rendered`;
    }
    return this._binary(path, {
      query: buildRenderQuery({ window, viewport, quality }),
      headers: {
        Accept: renderAcceptHeader(format, true),
      },
    });
  }

  /**
   * WADO-RS thumbnail image retrieval (`/thumbnail`).
   * @param {import("./index.d.ts").WadoThumbnailParams} params
   * @returns {Promise<{ data: ArrayBuffer, contentType: string }>}
   */
  wadoThumbnail({
    studyUid,
    seriesUid,
    sopUid,
    frame,
    format,
    window,
    viewport,
    quality,
  }) {
    if (!studyUid) {
      throw new TypeError("wadoThumbnail requires studyUid");
    }
    let path = `/dicom-web/studies/${encodeSegment(studyUid)}/thumbnail`;
    if (seriesUid && sopUid && frame !== undefined && frame !== null) {
      path = `/dicom-web/studies/${encodeSegment(studyUid)}/series/${encodeSegment(seriesUid)}/instances/${encodeSegment(sopUid)}/frames/${encodeSegment(frame)}/thumbnail`;
    } else if (seriesUid && sopUid) {
      path = `/dicom-web/studies/${encodeSegment(studyUid)}/series/${encodeSegment(seriesUid)}/instances/${encodeSegment(sopUid)}/thumbnail`;
    } else if (seriesUid) {
      path = `/dicom-web/studies/${encodeSegment(studyUid)}/series/${encodeSegment(seriesUid)}/thumbnail`;
    }
    return this._binary(path, {
      query: buildRenderQuery({ window, viewport, quality }),
      headers: {
        Accept: renderAcceptHeader(format, false),
      },
    });
  }
}
