"""Unit tests for the SliceStream Python Plugin SDK."""

from __future__ import annotations

import json
import threading
import unittest
import urllib.error
import urllib.request

from slicestream_plugin import (
    ALL_EVENTS,
    SliceStreamPlugin,
    SliceStreamWebSocketClient,
    sign_payload,
    verify_signature,
)


class TestPythonPluginSdk(unittest.TestCase):
    def test_hmac_sign_and_verify(self) -> None:
        sig = sign_payload("top-secret", b'{"hello":"world"}')
        self.assertTrue(sig.startswith("sha256="))
        self.assertTrue(verify_signature("top-secret", b'{"hello":"world"}', sig))
        self.assertFalse(verify_signature("wrong-secret", b'{"hello":"world"}', sig))
        self.assertFalse(verify_signature("top-secret", b"{}", sig))

    def test_hooks_http_and_shutdown(self) -> None:
        secret = "sdk-test-secret"
        plugin = SliceStreamPlugin(name="qa-test", secret=secret, config={"block": "OT"})
        seen: list[str] = []

        @plugin.on_before_store
        def before_store(meta: dict) -> dict:
            if meta.get("modality") == plugin.config["block"]:
                return {"decision": "reject", "status": 422, "reason": "OT blocked"}
            return {"decision": "accept"}

        @plugin.on_instance_stored
        def stored(ev: dict) -> None:
            seen.append(ev["sop_instance_uid"])

        @plugin.on_route_decide
        def route(meta: dict) -> list[str]:
            return ["ARCHIVE_A"] if meta.get("modality") == "CT" else []

        @plugin.route("/stats")
        def stats(_req: dict) -> tuple[int, dict]:
            return 200, {"seen": len(seen)}

        server = plugin.make_server(host="127.0.0.1", port=0)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            # Health check (no signature required)
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz") as r:
                self.assertEqual(r.status, 200)
                self.assertEqual(json.loads(r.read())["status"], "ok")

            def post(path: str, payload: dict, sig_override: str | None = None) -> tuple[int, dict]:
                raw = json.dumps(payload).encode()
                sig = sig_override if sig_override is not None else sign_payload(secret, raw)
                req = urllib.request.Request(
                    f"http://127.0.0.1:{port}{path}",
                    data=raw,
                    method="POST",
                    headers={
                        "Content-Type": "application/json",
                        "X-Slicestream-Signature": sig,
                    },
                )
                try:
                    with urllib.request.urlopen(req) as resp:
                        return resp.status, json.loads(resp.read())
                except urllib.error.HTTPError as e:
                    return e.code, json.loads(e.read())

            # Bad signature -> 401
            st, _ = post("/hooks/before-store", {"data": {"modality": "CT"}}, sig_override="sha256=bad")
            self.assertEqual(st, 401)

            # before_store accept & reject
            st, body = post("/hooks/before-store", {"data": {"modality": "CT"}})
            self.assertEqual(st, 200)
            self.assertEqual(body["decision"], "accept")

            st, body = post("/hooks/before-store", {"data": {"modality": "OT"}})
            self.assertEqual(st, 200)
            self.assertEqual(body["decision"], "reject")
            self.assertEqual(body["status"], 422)

            # route.decide
            st, body = post("/hooks/route-decide", {"data": {"modality": "CT"}})
            self.assertEqual(st, 200)
            self.assertEqual(body["destinations"], ["ARCHIVE_A"])

            # instance.stored + forwarded HTTP GET /http/stats
            st, _ = post("/hooks/instance-stored", {"data": {"sop_instance_uid": "1.2.3"}})
            self.assertEqual(st, 200)

            req = urllib.request.Request(
                f"http://127.0.0.1:{port}/http/stats",
                headers={"X-Slicestream-Signature": sign_payload(secret, b"")},
            )
            with urllib.request.urlopen(req) as resp:
                self.assertEqual(json.loads(resp.read())["seen"], 1)

            # Graceful shutdown endpoint
            st, body = post("/_shutdown", {})
            self.assertEqual(st, 200)
            self.assertTrue(body["stopping"])
            thread.join(timeout=3)
            self.assertFalse(thread.is_alive())
        finally:
            server.shutdown()
            server.server_close()

    def test_new_events_and_websocket_url_builder(self) -> None:
        self.assertIn("study.anonymized", ALL_EVENTS)
        self.assertIn("routing.completed", ALL_EVENTS)
        self.assertIn("archive.completed", ALL_EVENTS)
        self.assertEqual(len(ALL_EVENTS), 11)

        secret = "ev-secret"
        plugin = SliceStreamPlugin(name="ev-test", secret=secret)
        captured: list[tuple[str, dict]] = []

        @plugin.on_study_anonymized
        def on_anon(data: dict) -> None:
            captured.append(("study.anonymized", data))

        @plugin.on_event("*")
        def on_any(name: str, data: dict) -> None:
            captured.append((name, data))

        server = plugin.make_server(host="127.0.0.1", port=0)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            for path, ev in [
                ("/hooks/study-anonymized", "study.anonymized"),
                ("/hooks/routing-completed", "routing.completed"),
            ]:
                raw = json.dumps({"event": ev, "data": {"id": "42"}}).encode()
                req = urllib.request.Request(
                    f"http://127.0.0.1:{port}{path}",
                    data=raw,
                    method="POST",
                    headers={
                        "Content-Type": "application/json",
                        "X-Slicestream-Signature": sign_payload(secret, raw),
                    },
                )
                with urllib.request.urlopen(req) as resp:
                    self.assertEqual(resp.status, 200)
            self.assertEqual([c[0] for c in captured], ["study.anonymized", "routing.completed"])
        finally:
            server.shutdown()
            server.server_close()

        ws = SliceStreamWebSocketClient(
            "http://localhost:8080",
            since=10,
            events=["instance.stored", "study.anonymized"],
            study_uid="1.2.3",
        )
        self.assertTrue(ws.url.startswith("ws://localhost:8080/api/events/ws?"))
        self.assertIn("since=10", ws.url)
        self.assertIn("study_uid=1.2.3", ws.url)


if __name__ == "__main__":
    unittest.main()
