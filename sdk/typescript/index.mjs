import crypto from "node:crypto";
import http from "node:http";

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
    /** @type {Map<string, Function>} */
    this._routes = new Map();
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
        sendJson(200, { stopping: true });
        server.close();
        return;
      }

      if (method === "POST" && plugin._hooks.has(pathname)) {
        try {
          const envelope = body.length ? JSON.parse(body.toString("utf8")) : {};
          const data = envelope.data !== undefined ? envelope.data : envelope;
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
