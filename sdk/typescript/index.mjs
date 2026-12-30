import crypto from "node:crypto";
import http from "node:http";

/** All 11 canonical lifecycle events published by SliceStream. */
export const ALL_EVENTS = Object.freeze([
  "instance.stored",
  "study.stable",
  "study.deleted",
  "series.deleted",
  "instance.deleted",
  "study.anonymized",
  "study.modified",
  "routing.completed",
  "routing.failed",
  "archive.completed",
  "archive.failed",
]);

/**
 * Compute `sha256=<hex>` matching SliceStream's `X-Slicestream-Signature` header.
 * @param {string} secret
 * @param {Buffer | Uint8Array | string} body
 * @returns {string}
 */
export function signPayload(secret, body) {
  const buf = Buffer.isBuffer(body) ? body : Buffer.from(body);
  const digest = crypto.createHmac("sha256", secret).update(buf).digest("hex");
  return `sha256=${digest}`;
}

/**
 * Constant-time verification of `X-Slicestream-Signature`.
 * @param {string} secret
 * @param {Buffer | Uint8Array | string} body
 * @param {string | undefined | null} headerValue
 * @returns {boolean}
 */
export function verifySignature(secret, body, headerValue) {
  if (!secret) return true;
  if (!headerValue) return false;
  const expected = Buffer.from(signPayload(secret, body), "utf8");
  const provided = Buffer.from(String(headerValue).trim(), "utf8");
  return expected.length === provided.length && crypto.timingSafeEqual(expected, provided);
}

/**
 * Zero-dependency SliceStream plugin server supporting both managed `exec`
 * subprocess mode and standalone `http` sidecar mode on Linux, macOS, and Windows.
 */
export class SliceStreamPlugin {
  /**
   * @param {{ name?: string, secret?: string, config?: Record<string, any> }} [opts]
   */
  constructor(opts = {}) {
    this.name = opts.name || process.env.SLICESTREAM_PLUGIN_NAME || "ts-plugin";
    this.apiUrl = process.env.SLICESTREAM_API_URL || "http://127.0.0.1:8080";
    this.secret =
      opts.secret !== undefined
        ? opts.secret
        : process.env.SLICESTREAM_PLUGIN_SECRET || "";
    if (opts.config !== undefined) {
      this.config = opts.config;
    } else {
      try {
        const raw = process.env.SLICESTREAM_PLUGIN_CONFIG || "{}";
        this.config = raw.trim() ? JSON.parse(raw) : {};
      } catch {
        this.config = {};
      }
    }
    /** @type {Map<string, Function>} */
    this._hooks = new Map();
    /** @type {Function | null} */
    this._wildcardHandler = null;
    /** @type {Map<string, Function>} */
    this._routes = new Map();
  }

  /** Register a handler for any canonical event name (e.g. `study.anonymized` or `*`). */
  onEvent(eventName, fn) {
    if (eventName === "*") {
      this._wildcardHandler = fn;
    } else {
      this._hooks.set(`/hooks/${String(eventName).replaceAll(".", "-")}`, fn);
    }
    return this;
  }

  onInstanceStored(fn) {
    this._hooks.set("/hooks/instance-stored", fn);
    return this;
  }

  onStudyStable(fn) {
    this._hooks.set("/hooks/study-stable", fn);
    return this;
  }

  onDeleted(fn) {
    this._hooks.set("/hooks/study-deleted", fn);
    this._hooks.set("/hooks/series-deleted", fn);
    this._hooks.set("/hooks/instance-deleted", fn);
    return this;
  }

  onStudyAnonymized(fn) {
    this._hooks.set("/hooks/study-anonymized", fn);
    return this;
  }

  onStudyModified(fn) {
    this._hooks.set("/hooks/study-modified", fn);
    return this;
  }

  onRoutingCompleted(fn) {
    this._hooks.set("/hooks/routing-completed", fn);
    return this;
  }

  onRoutingFailed(fn) {
    this._hooks.set("/hooks/routing-failed", fn);
    return this;
  }

  onArchiveCompleted(fn) {
    this._hooks.set("/hooks/archive-completed", fn);
    return this;
  }

  onArchiveFailed(fn) {
    this._hooks.set("/hooks/archive-failed", fn);
    return this;
  }

  onBeforeStore(fn) {
    this._hooks.set("/hooks/before-store", fn);
    return this;
  }

  onRouteDecide(fn) {
    this._hooks.set("/hooks/route-decide", fn);
    return this;
  }

  route(method, path, fn) {
    const norm = "/" + String(path).replace(/^\/+/, "");
    this._routes.set(`${String(method).toUpperCase()} ${norm}`, fn);
    return this;
  }

  createServer() {
    const plugin = this;
    const server = http.createServer(async (req, res) => {
      const sendJson = (status, payload) => {
        const raw = Buffer.from(JSON.stringify(payload), "utf8");
        res.writeHead(status, {
          "content-type": "application/json",
          "content-length": String(raw.length),
        });
        res.end(raw);
      };

      const urlObj = new URL(req.url || "/", "http://127.0.0.1");
      const pathname = urlObj.pathname;
      const method = (req.method || "GET").toUpperCase();

      if (method === "GET" && pathname === "/healthz") {
        return sendJson(200, { status: "ok", plugin: plugin.name });
      }

      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      const body = Buffer.concat(chunks);

      if (!verifySignature(plugin.secret, body, req.headers["x-slicestream-signature"])) {
        return sendJson(401, { error: "invalid signature" });
      }

      if (method === "POST" && pathname === "/_shutdown") {
        res.setHeader("connection", "close");
        sendJson(200, { stopping: true });
        server.close();
        if (typeof server.closeAllConnections === "function") {
          setImmediate(() => server.closeAllConnections());
        }
        return;
      }

      if (method === "POST" && pathname.startsWith("/hooks/")) {
        try {
          const envelope = body.length ? JSON.parse(body.toString("utf8")) : {};
          const data = envelope.data !== undefined ? envelope.data : envelope;
          if (plugin._hooks.has(pathname)) {
            const result = await plugin._hooks.get(pathname)(data, envelope);
            if (pathname === "/hooks/route-decide") {
              return sendJson(
                200,
                Array.isArray(result) ? { destinations: result } : result || { destinations: [] },
              );
            }
            if (pathname === "/hooks/before-store") {
              return sendJson(200, result || { decision: "accept" });
            }
            return sendJson(200, result !== undefined ? result : { ok: true });
          }
          if (plugin._wildcardHandler) {
            const evName = envelope.event || pathname.slice(7).replaceAll("-", ".");
            const result = await plugin._wildcardHandler(evName, data, envelope);
            return sendJson(200, result !== undefined ? result : { ok: true });
          }
        } catch (err) {
          return sendJson(500, { error: String(err) });
        }
      }

      if (pathname === "/http" || pathname.startsWith("/http/")) {
        const subpath = pathname.slice(5) || "/";
        const handler = plugin._routes.get(`${method} ${subpath}`);
        if (!handler) {
          return sendJson(404, { error: `no route for ${method} ${subpath}` });
        }
        try {
          const out = await handler({
            method,
            subpath,
            query: urlObj.search.replace(/^\?/, ""),
            headers: req.headers,
            body,
            subject: req.headers["x-slicestream-subject"] || null,
            roles: req.headers["x-slicestream-roles"]
              ? String(req.headers["x-slicestream-roles"]).split(",")
              : [],
          });
          const status = out && typeof out.status === "number" ? out.status : 200;
          const payload = out && out.body !== undefined ? out.body : out;
          return sendJson(status, payload);
        } catch (err) {
          return sendJson(500, { error: String(err) });
        }
      }

      return sendJson(404, { error: "not found" });
    });
    return server;
  }

  /**
   * Bind loopback HTTP and emit the single-line JSON readiness handshake to stdout.
   * @param {{ host?: string, port?: number }} [opts]
   * @returns {Promise<{ server: http.Server, port: number }>}
   */
  listen(opts = {}) {
    const host = opts.host || process.env.SLICESTREAM_PLUGIN_HOST || "127.0.0.1";
    const port =
      opts.port !== undefined
        ? opts.port
        : Number(process.env.SLICESTREAM_PLUGIN_PORT || "0");
    const server = this.createServer();
    return new Promise((resolve, reject) => {
      server.once("error", reject);
      server.listen(port, host, () => {
        const addr = server.address();
        const boundPort = typeof addr === "object" && addr ? addr.port : port;
        process.stdout.write(JSON.stringify({ ready: true, port: boundPort }) + "\n");
        resolve({ server, port: boundPort });
      });
    });
  }
}

/**
 * Zero-dependency WebSocket client using the standard global `WebSocket`
 * (built into Node.js 22+ and all modern browsers).
 *
 * Connects to `ws://<host>/api/events/ws` (or `/api/plugins/event-bridge/ws`),
 * streams sequenced events with `?since=` replay, and executes full-access
 * SliceStream API RPC requests (`request(method, path, opts)`) over one socket.
 */
export class SliceStreamWebSocketClient {
  /**
   * @param {string} baseUrl
   * @param {{ token?: string, since?: number, events?: string[], studyUid?: string }} [opts]
   */
  constructor(baseUrl, opts = {}) {
    this.url = SliceStreamWebSocketClient.buildUrl(baseUrl, opts);
    this.ws = null;
    this.lastSeq = opts.since || 0;
    this._seqId = 0;
    /** @type {Map<string, { resolve: Function, reject: Function }>} */
    this._pending = new Map();
    /** @type {Set<Function>} */
    this._eventListeners = new Set();
    /** @type {Set<Function>} */
    this._messageListeners = new Set();
  }

  static buildUrl(baseUrl, opts = {}) {
    let url = String(baseUrl);
    if (url.startsWith("http://")) url = "ws://" + url.slice(7);
    else if (url.startsWith("https://")) url = "wss://" + url.slice(8);
    const u = new URL(url);
    if (!u.pathname || u.pathname === "/") u.pathname = "/api/events/ws";
    if (opts.since !== undefined && opts.since !== null) u.searchParams.set("since", String(opts.since));
    if (opts.events && opts.events.length > 0) u.searchParams.set("events", opts.events.join(","));
    if (opts.studyUid) u.searchParams.set("study_uid", opts.studyUid);
    if (opts.token) u.searchParams.set("access_token", opts.token);
    return u.toString();
  }

  onEvent(fn) {
    this._eventListeners.add(fn);
    return () => this._eventListeners.delete(fn);
  }

  onMessage(fn) {
    this._messageListeners.add(fn);
    return () => this._messageListeners.delete(fn);
  }

  connect() {
    return new Promise((resolve, reject) => {
      const ws = new WebSocket(this.url);
      this.ws = ws;
      let settled = false;

      ws.addEventListener("open", () => {
        settled = true;
        resolve(this);
      });
      ws.addEventListener("error", (err) => {
        if (!settled) {
          settled = true;
          reject(err);
        }
      });
      ws.addEventListener("close", () => {
        for (const [, p] of this._pending) {
          p.reject(new Error("WebSocket closed"));
        }
        this._pending.clear();
      });
      ws.addEventListener("message", (ev) => {
        if (typeof ev.data !== "string") return;
        let msg;
        try {
          msg = JSON.parse(ev.data);
        } catch {
          return;
        }
        if (msg.type === "event" && typeof msg.seq === "number") {
          this.lastSeq = Math.max(this.lastSeq, msg.seq);
          for (const fn of this._eventListeners) fn(msg);
        }
        if (msg.id && this._pending.has(msg.id)) {
          const p = this._pending.get(msg.id);
          this._pending.delete(msg.id);
          p.resolve(msg);
        }
        for (const fn of this._messageListeners) fn(msg);
      });
    });
  }

  send(obj) {
    if (!this.ws) throw new Error("WebSocket is not connected");
    this.ws.send(JSON.stringify(obj));
  }

  subscribe({ events = [], studyUid, since } = {}) {
    const cmd = { op: "subscribe", events };
    if (studyUid) cmd.study_uid = studyUid;
    if (since !== undefined) cmd.since = since;
    this.send(cmd);
  }

  unsubscribe() {
    this.send({ op: "unsubscribe" });
  }

  /**
   * Execute any SliceStream REST / DICOMweb / plugin endpoint over this WebSocket.
   * @param {string} method
   * @param {string} path
   * @param {{ body?: any, bodyBase64?: string, headers?: Record<string, string> }} [opts]
   */
  request(method, path, opts = {}) {
    const id = `js-${++this._seqId}`;
    const cmd = {
      op: "request",
      id,
      method: String(method).toUpperCase(),
      path,
    };
    if (opts.headers) cmd.headers = opts.headers;
    if (opts.bodyBase64) cmd.body_base64 = opts.bodyBase64;
    else if (opts.body !== undefined) cmd.body = opts.body;
    return new Promise((resolve, reject) => {
      this._pending.set(id, { resolve, reject });
      this.send(cmd);
    });
  }

  changes({ since = 0, limit = 100 } = {}) {
    const id = `js-${++this._seqId}`;
    return new Promise((resolve, reject) => {
      this._pending.set(id, { resolve, reject });
      this.send({ op: "changes", id, since, limit });
    });
  }

  history({ since = 0, limit = 100, event } = {}) {
    const id = `js-${++this._seqId}`;
    const cmd = { op: "history", id, since, limit };
    if (event) cmd.event = event;
    return new Promise((resolve, reject) => {
      this._pending.set(id, { resolve, reject });
      this.send(cmd);
    });
  }

  close() {
    if (this.ws) {
      this.ws.close();
      this.ws = null;
    }
  }
}
