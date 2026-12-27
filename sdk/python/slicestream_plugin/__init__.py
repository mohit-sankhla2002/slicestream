"""Zero-dependency Python 3.10+ SDK for SliceStream `exec` and `http` plugins.

Handles the loopback HTTP server, `{"ready": true, "port": ...}` startup handshake,
constant-time HMAC-SHA256 signature verification, typed hook decorators, and
cross-platform `/_shutdown` termination on Linux, macOS, and Windows.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable


def sign_payload(secret: str, body: bytes) -> str:
    """Compute `sha256=<hex>` matching SliceStream's `X-Slicestream-Signature`."""
    digest = hmac.new(secret.encode("utf-8"), body, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def verify_signature(secret: str, body: bytes, header_value: str | None) -> bool:
    """Constant-time verification of `X-Slicestream-Signature`."""
    if not secret:
        return True
    if not header_value:
        return False
    return hmac.compare_digest(sign_payload(secret, body), header_value.strip())


class SliceStreamPlugin:
    """Decorator-based SliceStream plugin server (`exec` or external `http`)."""

    def __init__(
        self,
        name: str | None = None,
        secret: str | None = None,
        config: dict[str, Any] | None = None,
    ) -> None:
        self.name = name or os.environ.get("SLICESTREAM_PLUGIN_NAME", "python-plugin")
        self.secret = (
            secret
            if secret is not None
            else os.environ.get("SLICESTREAM_PLUGIN_SECRET", "")
        )
        if config is not None:
            self.config = config
        else:
            raw_cfg = os.environ.get("SLICESTREAM_PLUGIN_CONFIG", "{}")
            try:
                self.config = json.loads(raw_cfg) if raw_cfg.strip() else {}
            except json.JSONDecodeError:
                self.config = {}

        self._hooks: dict[str, Callable[[dict[str, Any]], Any]] = {}
        self._routes: dict[tuple[str, str], Callable[[dict[str, Any]], tuple[int, Any]]] = {}

    def on_instance_stored(self, fn: Callable[[dict[str, Any]], Any]):
        self._hooks["/hooks/instance-stored"] = fn
        return fn

    def on_study_stable(self, fn: Callable[[dict[str, Any]], Any]):
        self._hooks["/hooks/study-stable"] = fn
        return fn

    def on_deleted(self, fn: Callable[[dict[str, Any]], Any]):
        self._hooks["/hooks/study-deleted"] = fn
        self._hooks["/hooks/series-deleted"] = fn
        self._hooks["/hooks/instance-deleted"] = fn
        return fn

    def on_before_store(self, fn: Callable[[dict[str, Any]], dict[str, Any]]):
        self._hooks["/hooks/before-store"] = fn
        return fn

    def on_route_decide(self, fn: Callable[[dict[str, Any]], list[str] | dict[str, Any]]):
        self._hooks["/hooks/route-decide"] = fn
        return fn

    def route(self, path: str, method: str = "GET"):
        norm = "/" + path.lstrip("/")

        def decorator(fn: Callable[[dict[str, Any]], tuple[int, Any]]):
            self._routes[(method.upper(), norm)] = fn
            return fn

        return decorator

    def make_server(
        self, host: str | None = None, port: int | None = None
    ) -> ThreadingHTTPServer:
        plugin = self
        bind_host = host or os.environ.get("SLICESTREAM_PLUGIN_HOST", "127.0.0.1")
        bind_port = (
            port
            if port is not None
            else int(os.environ.get("SLICESTREAM_PLUGIN_PORT", "0"))
        )

        class _Handler(BaseHTTPRequestHandler):
            def log_message(self, fmt: str, *args: Any) -> None:
                sys.stderr.write(f"[{plugin.name}] " + (fmt % args) + "\n")

            def _write_json(self, status: int, payload: Any) -> None:
                raw = json.dumps(payload).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def _read_body(self) -> bytes:
                n = int(self.headers.get("Content-Length", "0"))
                return self.rfile.read(n) if n > 0 else b""

            def _dispatch(self, method: str) -> None:
                path_only, _, query = self.path.partition("?")
                if method == "GET" and path_only == "/healthz":
                    self._write_json(200, {"status": "ok", "plugin": plugin.name})
                    return

                body = self._read_body()
                sig = self.headers.get("X-Slicestream-Signature")
                if not verify_signature(plugin.secret, body, sig):
                    self._write_json(401, {"error": "invalid signature"})
                    return

                if method == "POST" and path_only == "/_shutdown":
                    self._write_json(200, {"stopping": True})
                    threading.Thread(
                        target=self.server.shutdown, daemon=True
                    ).start()
                    return

                if method == "POST" and path_only in plugin._hooks:
                    envelope = json.loads(body.decode("utf-8")) if body else {}
                    data = envelope.get("data", envelope)
                    result = plugin._hooks[path_only](data)
                    if path_only == "/hooks/route-decide":
                        if isinstance(result, list):
                            self._write_json(200, {"destinations": result})
                        else:
                            self._write_json(200, result or {"destinations": []})
                    elif path_only == "/hooks/before-store":
                        self._write_json(200, result or {"decision": "accept"})
                    else:
                        self._write_json(200, result if result is not None else {"ok": True})
                    return

                if path_only == "/http" or path_only.startswith("/http/"):
                    sub = path_only[5:] or "/"
                    fn = plugin._routes.get((method, sub))
                    if fn is None:
                        self._write_json(404, {"error": f"no route for {method} {sub}"})
                        return
                    req_ctx = {
                        "method": method,
                        "subpath": sub,
                        "query": query,
                        "headers": dict(self.headers.items()),
                        "body": body,
                        "subject": self.headers.get("X-Slicestream-Subject"),
                        "roles": (self.headers.get("X-Slicestream-Roles") or "").split(",")
                        if self.headers.get("X-Slicestream-Roles")
                        else [],
                    }
                    status, payload = fn(req_ctx)
                    self._write_json(status, payload)
                    return

                self._write_json(404, {"error": "not found"})

            def do_GET(self) -> None:
                self._dispatch("GET")

            def do_POST(self) -> None:
                self._dispatch("POST")

            def do_PUT(self) -> None:
                self._dispatch("PUT")

            def do_DELETE(self) -> None:
                self._dispatch("DELETE")

        return ThreadingHTTPServer((bind_host, bind_port), _Handler)

    def run(self, host: str | None = None, port: int | None = None) -> None:
        server = self.make_server(host=host, port=port)
        bound_port = server.server_address[1]
        # Single-line readiness handshake consumed by SliceStream's `exec` driver.
        print(json.dumps({"ready": True, "port": bound_port}), flush=True)
        try:
            server.serve_forever()
        finally:
            server.server_close()
