"""Zero-dependency Python 3.10+ SDK for SliceStream plugins & WebSockets.

Includes:
1. `SliceStreamPlugin` — decorator-based server for managed `exec` subprocesses
   and external `http` sidecars covering all 11 SliceStream lifecycle events,
   `before_store`, `route_decide`, and forwarded `/http/*` routes with
   constant-time HMAC-SHA256 verification and `/_shutdown`.
2. `SliceStreamWebSocketClient` — pure-stdlib RFC 6455 WebSocket client for
   `ws://<host>/api/events/ws` (and `/api/plugins/event-bridge/ws`), providing
   real-time event streaming, `?since=` replay, live `subscribe`, and full-access
   RBAC-enforced API RPC (`request(method, path, body=...)`) with zero pip deps.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import secrets
import socket
import ssl
import struct
import sys
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Iterator

ALL_EVENTS: tuple[str, ...] = (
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
)

_WS_MAGIC = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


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
        self.api_url = os.environ.get("SLICESTREAM_API_URL", "http://127.0.0.1:8080")
        if config is not None:
            self.config = config
        else:
            raw_cfg = os.environ.get("SLICESTREAM_PLUGIN_CONFIG", "{}")
            try:
                self.config = json.loads(raw_cfg) if raw_cfg.strip() else {}
            except json.JSONDecodeError:
                self.config = {}

        self._hooks: dict[str, Callable[[dict[str, Any]], Any]] = {}
        self._wildcard_event_handler: Callable[[str, dict[str, Any]], Any] | None = None
        self._routes: dict[tuple[str, str], Callable[[dict[str, Any]], tuple[int, Any]]] = {}

    def on_event(self, event_name: str):
        """Register a handler for any canonical event name (e.g. `study.anonymized` or `*`)."""

        def decorator(fn: Callable[..., Any]):
            if event_name == "*":
                self._wildcard_event_handler = fn
            else:
                self._hooks[f"/hooks/{event_name.replace('.', '-')}"] = fn
            return fn

        return decorator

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

    def on_study_anonymized(self, fn: Callable[[dict[str, Any]], Any]):
        self._hooks["/hooks/study-anonymized"] = fn
        return fn

    def on_study_modified(self, fn: Callable[[dict[str, Any]], Any]):
        self._hooks["/hooks/study-modified"] = fn
        return fn

    def on_routing_completed(self, fn: Callable[[dict[str, Any]], Any]):
        self._hooks["/hooks/routing-completed"] = fn
        return fn

    def on_routing_failed(self, fn: Callable[[dict[str, Any]], Any]):
        self._hooks["/hooks/routing-failed"] = fn
        return fn

    def on_archive_completed(self, fn: Callable[[dict[str, Any]], Any]):
        self._hooks["/hooks/archive-completed"] = fn
        return fn

    def on_archive_failed(self, fn: Callable[[dict[str, Any]], Any]):
        self._hooks["/hooks/archive-failed"] = fn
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

                if method == "POST" and path_only.startswith("/hooks/"):
                    envelope = json.loads(body.decode("utf-8")) if body else {}
                    data = envelope.get("data", envelope)
                    if path_only in plugin._hooks:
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
                    if plugin._wildcard_event_handler is not None:
                        ev_name = envelope.get("event") or path_only[7:].replace("-", ".")
                        result = plugin._wildcard_event_handler(ev_name, data)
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

        class _Server(ThreadingHTTPServer):
            daemon_threads = True
            allow_reuse_address = True

        return _Server((bind_host, bind_port), _Handler)

    def run(self, host: str | None = None, port: int | None = None) -> None:
        server = self.make_server(host=host, port=port)
        bound_port = server.server_address[1]
        # Single-line readiness handshake consumed by SliceStream's `exec` driver.
        print(json.dumps({"ready": True, "port": bound_port}), flush=True)
        try:
            server.serve_forever()
        finally:
            server.server_close()


class SliceStreamWebSocketClient:
    """Zero-dependency pure-stdlib RFC 6455 WebSocket client for SliceStream.

    Connects to `ws://<host>/api/events/ws` (or `/api/plugins/event-bridge/ws`),
    receives sequenced lifecycle events with `?since=` replay, and executes
    full-access API RPC calls (`request(method, path, body=...)`) over the
    same persistent WebSocket connection.
    """

    def __init__(
        self,
        url: str,
        *,
        token: str | None = None,
        since: int | None = None,
        events: list[str] | None = None,
        study_uid: str | None = None,
        timeout: float = 10.0,
        headers: dict[str, str] | None = None,
    ) -> None:
        self.url = self._build_url(url, since=since, events=events, study_uid=study_uid)
        self.token = token
        self.timeout = timeout
        self.extra_headers = dict(headers or {})
        self._sock: socket.socket | None = None
        self._buf = bytearray()
        self._req_counter = 0
        self.hello: dict[str, Any] | None = None

    @staticmethod
    def _build_url(
        url: str,
        *,
        since: int | None,
        events: list[str] | None,
        study_uid: str | None,
    ) -> str:
        if url.startswith("http://"):
            url = "ws://" + url[7:]
        elif url.startswith("https://"):
            url = "wss://" + url[8:]
        parsed = urllib.parse.urlsplit(url)
        qs = urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
        if since is not None:
            qs.append(("since", str(since)))
        if events:
            qs.append(("events", ",".join(events)))
        if study_uid:
            qs.append(("study_uid", study_uid))
        return urllib.parse.urlunsplit(
            (parsed.scheme, parsed.netloc, parsed.path or "/api/events/ws", urllib.parse.urlencode(qs), "")
        )

    def connect(self) -> dict[str, Any] | None:
        parsed = urllib.parse.urlsplit(self.url)
        is_tls = parsed.scheme == "wss"
        host = parsed.hostname or "127.0.0.1"
        port = parsed.port or (443 if is_tls else 80)
        path = parsed.path or "/"
        if parsed.query:
            path = f"{path}?{parsed.query}"

        raw_sock = socket.create_connection((host, port), timeout=self.timeout)
        raw_sock.settimeout(self.timeout)
        if is_tls:
            ctx = ssl.create_default_context()
            raw_sock = ctx.wrap_socket(raw_sock, server_hostname=host)
        self._sock = raw_sock
        self._buf.clear()

        ws_key = base64.b64encode(secrets.token_bytes(16)).decode("ascii")
        host_header = f"{host}:{port}" if parsed.port else host
        custom_host = next((v for k, v in self.extra_headers.items() if k.lower() == "host"), None)
        req_lines = [
            f"GET {path} HTTP/1.1",
            f"Host: {custom_host or host_header}",
            "Upgrade: websocket",
            "Connection: Upgrade",
            f"Sec-WebSocket-Key: {ws_key}",
            "Sec-WebSocket-Version: 13",
        ]
        if self.token:
            req_lines.append(f"Authorization: Bearer {self.token}")
        for k, v in self.extra_headers.items():
            if k.lower() == "host":
                continue
            req_lines.append(f"{k}: {v}")
        req_lines.extend(["", ""])
        self._sock.sendall("\r\n".join(req_lines).encode("utf-8"))

        # Read HTTP 101 handshake response headers.
        while b"\r\n\r\n" not in self._buf:
            chunk = self._sock.recv(4096)
            if not chunk:
                raise ConnectionError("WebSocket closed during handshake")
            self._buf.extend(chunk)
        header_end = self._buf.index(b"\r\n\r\n")
        header_bytes = bytes(self._buf[:header_end])
        del self._buf[: header_end + 4]

        lines = header_bytes.decode("iso-8859-1").split("\r\n")
        if not lines or " 101 " not in lines[0]:
            raise ConnectionError(f"WebSocket handshake rejected: {lines[0] if lines else ''}")
        resp_headers = {}
        for line in lines[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                resp_headers[k.strip().lower()] = v.strip()
        expected_accept = base64.b64encode(
            hashlib.sha1(ws_key.encode("ascii") + _WS_MAGIC).digest()
        ).decode("ascii")
        if resp_headers.get("sec-websocket-accept") != expected_accept:
            raise ConnectionError("Invalid Sec-WebSocket-Accept from server")

        # SliceStream's /api/events/ws and /api/plugins/event-bridge/ws emit an
        # initial hello frame; read it if the caller is connecting to an events endpoint.
        return None

    def __enter__(self) -> "SliceStreamWebSocketClient":
        self.connect()
        return self

    def __exit__(self, *_exc: Any) -> None:
        self.close()

    def _read_exact(self, n: int) -> bytes:
        assert self._sock is not None
        while len(self._buf) < n:
            chunk = self._sock.recv(max(4096, n - len(self._buf)))
            if not chunk:
                raise EOFError("WebSocket stream closed")
            self._buf.extend(chunk)
        out = bytes(self._buf[:n])
        del self._buf[:n]
        return out

    def _send_frame(self, opcode: int, payload: bytes) -> None:
        assert self._sock is not None
        mask = secrets.token_bytes(4)
        length = len(payload)
        header = bytearray([0x80 | (opcode & 0x0F)])
        if length < 126:
            header.append(0x80 | length)
        elif length < 65536:
            header.append(0x80 | 126)
            header.extend(struct.pack("!H", length))
        else:
            header.append(0x80 | 127)
            header.extend(struct.pack("!Q", length))
        header.extend(mask)
        masked = bytes(b ^ mask[i & 3] for i, b in enumerate(payload))
        self._sock.sendall(bytes(header) + masked)

    def send_json(self, obj: dict[str, Any]) -> None:
        self._send_frame(0x1, json.dumps(obj).encode("utf-8"))

    def recv_raw(self) -> tuple[int, bytes]:
        """Receive one complete WebSocket message (auto-answering Ping frames)."""
        fragments = bytearray()
        first_opcode: int | None = None
        while True:
            b1, b2 = self._read_exact(2)
            fin = bool(b1 & 0x80)
            opcode = b1 & 0x0F
            masked = bool(b2 & 0x80)
            length = b2 & 0x7F
            if length == 126:
                length = struct.unpack("!H", self._read_exact(2))[0]
            elif length == 127:
                length = struct.unpack("!Q", self._read_exact(8))[0]
            mask_key = self._read_exact(4) if masked else b""
            payload = self._read_exact(length) if length else b""
            if masked:
                payload = bytes(b ^ mask_key[i & 3] for i, b in enumerate(payload))

            if opcode == 0x9:  # Ping -> reply Pong
                self._send_frame(0xA, payload)
                continue
            if opcode == 0xA:  # Pong
                continue
            if opcode == 0x8:  # Close
                self.close()
                raise EOFError("WebSocket closed by peer")

            if first_opcode is None:
                first_opcode = opcode
            fragments.extend(payload)
            if fin:
                return first_opcode, bytes(fragments)

    def recv_json(self) -> dict[str, Any]:
        opcode, payload = self.recv_raw()
        if opcode != 0x1:
            raise ValueError(f"expected text JSON frame, got opcode {opcode}")
        return json.loads(payload.decode("utf-8"))

    def iter_events(self) -> Iterator[dict[str, Any]]:
        """Yield live and replayed `event` frames from the WebSocket."""
        while True:
            try:
                msg = self.recv_json()
            except EOFError:
                return
            if msg.get("type") == "event":
                yield msg

    def subscribe(
        self,
        *,
        events: list[str] | None = None,
        study_uid: str | None = None,
        since: int | None = None,
    ) -> None:
        cmd: dict[str, Any] = {"op": "subscribe", "events": events or []}
        if study_uid is not None:
            cmd["study_uid"] = study_uid
        if since is not None:
            cmd["since"] = since
        self.send_json(cmd)

    def unsubscribe(self) -> None:
        self.send_json({"op": "unsubscribe"})

    def ping(self) -> dict[str, Any]:
        self.send_json({"op": "ping"})
        while True:
            msg = self.recv_json()
            if msg.get("type") == "pong":
                return msg

    def request(
        self,
        method: str,
        path: str,
        *,
        body: Any = None,
        headers: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """Execute any SliceStream REST/DICOMweb/plugin call over this WebSocket."""
        self._req_counter += 1
        req_id = f"py-{self._req_counter}"
        cmd: dict[str, Any] = {
            "op": "request",
            "id": req_id,
            "method": method.upper(),
            "path": path,
        }
        if headers:
            cmd["headers"] = headers
        if isinstance(body, (bytes, bytearray)):
            cmd["body_base64"] = base64.b64encode(bytes(body)).decode("ascii")
        elif body is not None:
            cmd["body"] = body
        self.send_json(cmd)
        while True:
            msg = self.recv_json()
            if msg.get("type") == "response" and msg.get("id") == req_id:
                return msg

    def close(self) -> None:
        if self._sock is not None:
            try:
                self._send_frame(0x8, b"")
            except OSError:
                pass
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None
