"""Tests for slicestream embedded FFI bindings and HTTP/DICOMweb client."""

from __future__ import annotations

import http.server
import json
import os
import threading
import unittest
import urllib.parse
from pathlib import Path
from typing import Any

from slicestream import Frame, Series, SlicestreamClient, SlicestreamError, version
from slicestream.embedded import _load_library

REPO_ROOT = Path(__file__).resolve().parents[3]
PHANTOM_DIR = REPO_ROOT / "data" / "phantom"


def _ffi_available() -> bool:
    try:
        _load_library()
        return True
    except SlicestreamError:
        return False


class EmbeddedValidationTests(unittest.TestCase):
    """Tests for embedded loader validation that do not require a compiled library."""

    def test_explicit_missing_lib_path_raises(self) -> None:
        with self.assertRaises(SlicestreamError):
            version(lib_path="/nonexistent/libslicestream_ffi.so")

    def test_invalid_env_lib_path_raises(self) -> None:
        old = os.environ.get("SLICESTREAM_LIB_PATH")
        os.environ["SLICESTREAM_LIB_PATH"] = "/nonexistent/env_libslicestream_ffi.so"
        try:
            with self.assertRaises(SlicestreamError):
                version()
        finally:
            if old is None:
                os.environ.pop("SLICESTREAM_LIB_PATH", None)
            else:
                os.environ["SLICESTREAM_LIB_PATH"] = old


class EmbeddedFfiTests(unittest.TestCase):
    """Integration tests against libslicestream_ffi and data/phantom."""

    @classmethod
    def setUpClass(cls) -> None:
        if not _ffi_available():
            raise unittest.SkipTest("libslicestream_ffi shared library not built")
        if not PHANTOM_DIR.is_dir():
            raise unittest.SkipTest(f"phantom dataset missing at {PHANTOM_DIR}")

    def test_version(self) -> None:
        ver = version()
        self.assertIsInstance(ver, str)
        self.assertTrue(ver.strip())

    def test_series_lifecycle_read_render_transcode(self) -> None:
        with Series.open(PHANTOM_DIR) as series:
            count = len(series)
            self.assertGreater(count, 0)

            summary = series.summary()
            self.assertEqual(summary["sliceCount"], count)
            self.assertIn("uid", summary)
            self.assertIn("first", summary)

            frame = series.read_frame(0)
            self.assertIsInstance(frame, Frame)
            self.assertIn("rows", frame.info)
            self.assertIn("columns", frame.info)
            self.assertGreater(len(frame.data), 0)

            png = series.render_frame(0, fmt="png", max_dim=64)
            self.assertTrue(png.startswith(b"\x89PNG\r\n\x1a\n"))

            jpeg = series.render_frame(0, fmt="jpeg", quality=85, window=(40.0, 400.0))
            self.assertTrue(jpeg.startswith(b"\xff\xd8\xff"))

            jls = series.transcode_frame(0, "1.2.840.10008.1.2.4.80")
            self.assertIsInstance(jls, bytes)
            self.assertGreater(len(jls), 0)

            with self.assertRaises(SlicestreamError):
                series.read_frame(count)
            with self.assertRaises(SlicestreamError):
                series.read_frame(-1)

        with self.assertRaises(SlicestreamError):
            series.summary()

    def test_missing_directory_raises(self) -> None:
        with self.assertRaises(SlicestreamError):
            Series.open(REPO_ROOT / "data" / "does-not-exist")


class _MockServer(http.server.ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self) -> None:
        self.requests: list[dict[str, Any]] = []
        super().__init__(("127.0.0.1", 0), _MockHandler)


class _MockHandler(http.server.BaseHTTPRequestHandler):
    server: _MockServer

    def log_message(self, format: str, *args: Any) -> None:
        pass

    def _record_and_read_body(self) -> tuple[urllib.parse.ParseResult, bytes]:
        length = int(self.headers.get("Content-Length") or "0")
        body = self.rfile.read(length) if length > 0 else b""
        parsed = urllib.parse.urlsplit(self.path)
        self.server.requests.append(
            {
                "method": self.command,
                "path": parsed.path,
                "query": urllib.parse.parse_qs(parsed.query, keep_blank_values=True),
                "headers": {k.lower(): v for k, v in self.headers.items()},
                "body": body,
            }
        )
        return parsed, body

    def _send_bytes(
        self,
        status: int,
        content_type: str,
        payload: bytes,
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, v)
        self.end_headers()
        self.wfile.write(payload)

    def _send_json(self, status: int, obj: Any, content_type: str = "application/json") -> None:
        self._send_bytes(status, content_type, json.dumps(obj).encode("utf-8"))

    def do_GET(self) -> None:
        parsed, _ = self._record_and_read_body()
        path = parsed.path

        if path == "/openapi.json":
            self._send_json(200, {"openapi": "3.1.0", "info": {"title": "slicestream"}})
        elif path == "/api/series":
            self._send_json(200, [{"uid": "1.2.3", "sliceCount": 120}])
        elif path == "/api/series/1.2.3":
            self._send_json(200, {"uid": "1.2.3", "sliceCount": 120})
        elif path == "/api/series/1.2.3/frames/0":
            info = {"rows": 256, "columns": 256, "bitsAllocated": 16}
            self._send_bytes(
                200,
                "application/octet-stream",
                b"\x01\x02\x03\x04",
                extra_headers={"x-slicestream-frame-info": json.dumps(info)},
            )
        elif path == "/api/studies":
            self._send_json(200, [{"studyInstanceUid": "1.2.3.4", "stable": True}])
        elif path == "/api/studies/1.2.3.4":
            self._send_json(200, {"studyInstanceUid": "1.2.3.4", "stable": True})
        elif path == "/dicom-web/studies":
            self._send_json(
                200,
                [{"0020000D": {"vr": "UI", "Value": ["1.2.3.4"]}}],
                content_type="application/dicom+json",
            )
        elif path == "/dicom-web/studies/1.2.3.4/series":
            self._send_json(
                200,
                [{"0020000E": {"vr": "UI", "Value": ["1.2.3.4.5"]}}],
                content_type="application/dicom+json",
            )
        elif path == "/dicom-web/studies/1.2/series/1.3/instances/1.4/metadata":
            self._send_json(
                200,
                [{"00080018": {"vr": "UI", "Value": ["1.4"]}}],
                content_type="application/dicom+json",
            )
        elif path == "/dicom-web/studies/1.2/series/1.3/instances/1.4/frames/2":
            self._send_bytes(200, "application/octet-stream", b"\xaa\xbb\xcc")
        elif path == "/dicom-web/studies/1.2/series/1.3/instances/1.4/frames/1/rendered":
            self._send_bytes(200, "image/png", b"\x89PNG\r\n\x1a\nmock")
        elif path == "/dicom-web/studies/1.2/series/1.3/thumbnail":
            self._send_bytes(200, "image/jpeg", b"\xff\xd8\xffmock")
        elif path == "/api/studies/missing":
            self._send_bytes(404, "text/plain", b"study not found")
        else:
            self._send_bytes(404, "text/plain", b"not found")

    def do_POST(self) -> None:
        parsed, body = self._record_and_read_body()
        if parsed.path in ("/dicom-web/studies", "/dicom-web/studies/1.2.3"):
            ct = self.headers.get("Content-Type", "")
            if "multipart/related" not in ct or 'type="application/dicom"' not in ct:
                self._send_bytes(415, "text/plain", b"unsupported media type")
                return
            if b"FAKE_DICOM_PAYLOAD" not in body:
                self._send_bytes(400, "text/plain", b"missing payload")
                return
            self._send_json(
                200,
                {
                    "00081199": {
                        "vr": "SQ",
                        "Value": [{"00081155": {"vr": "UI", "Value": ["1.4"]}}],
                    }
                },
                content_type="application/dicom+json",
            )
        else:
            self._send_bytes(409, "text/plain", b"conflict")


class ClientTests(unittest.TestCase):
    """Tests for SlicestreamClient against an in-process mock HTTP server."""

    server: _MockServer
    thread: threading.Thread
    client: SlicestreamClient

    @classmethod
    def setUpClass(cls) -> None:
        cls.server = _MockServer()
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        host, port = cls.server.server_address
        cls.client = SlicestreamClient(f"http://{host}:{port}", token="secret-token")

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join(timeout=2.0)

    def setUp(self) -> None:
        self.server.requests.clear()

    def test_openapi_and_series_and_frame(self) -> None:
        spec = self.client.openapi()
        self.assertEqual(spec["openapi"], "3.1.0")
        self.assertEqual(
            self.server.requests[-1]["headers"]["authorization"],
            "Bearer secret-token",
        )

        series = self.client.list_series()
        self.assertEqual(series[0]["uid"], "1.2.3")

        summary = self.client.get_series("1.2.3")
        self.assertEqual(summary["sliceCount"], 120)

        frame = self.client.get_frame("1.2.3", 0)
        self.assertIsInstance(frame, Frame)
        self.assertEqual(frame.info["rows"], 256)
        self.assertEqual(frame.data, b"\x01\x02\x03\x04")

    def test_studies_and_qido(self) -> None:
        studies = self.client.list_studies(stable=True, limit=10, offset=5)
        self.assertEqual(studies[0]["studyInstanceUid"], "1.2.3.4")
        q = self.server.requests[-1]["query"]
        self.assertEqual(q, {"stable": ["true"], "limit": ["10"], "offset": ["5"]})

        study = self.client.get_study("1.2.3.4")
        self.assertTrue(study["stable"])

        qido = self.client.qido_studies(
            PatientName="DOE*",
            includefield=["00100010", "00080060"],
            fuzzymatching=False,
        )
        self.assertEqual(qido[0]["0020000D"]["Value"], ["1.2.3.4"])
        qido_req = self.server.requests[-1]
        self.assertEqual(qido_req["headers"]["accept"], "application/dicom+json")
        self.assertEqual(qido_req["query"]["PatientName"], ["DOE*"])
        self.assertEqual(qido_req["query"]["includefield"], ["00100010,00080060"])
        self.assertEqual(qido_req["query"]["fuzzymatching"], ["false"])

        qido_ser = self.client.qido_series("1.2.3.4", Modality="CT")
        self.assertEqual(qido_ser[0]["0020000E"]["Value"], ["1.2.3.4.5"])

    def test_wado_metadata_frame_rendered_thumbnail(self) -> None:
        meta = self.client.wado_metadata("1.2", "1.3", "1.4")
        self.assertEqual(meta[0]["00080018"]["Value"], ["1.4"])

        raw_frame, ct = self.client.wado_frame(
            "1.2", "1.3", "1.4", frame=2, accept="application/octet-stream"
        )
        self.assertEqual(raw_frame, b"\xaa\xbb\xcc")
        self.assertEqual(ct, "application/octet-stream")
        self.assertEqual(
            self.server.requests[-1]["headers"]["accept"],
            "application/octet-stream",
        )

        rendered, rct = self.client.wado_rendered(
            "1.2",
            series_uid="1.3",
            sop_uid="1.4",
            frame=1,
            fmt="png",
            window="40,400",
            viewport="128,128",
            quality=85,
        )
        self.assertTrue(rendered.startswith(b"\x89PNG"))
        self.assertEqual(rct, "image/png")
        rreq = self.server.requests[-1]
        self.assertEqual(rreq["headers"]["accept"], "image/png")
        self.assertEqual(
            rreq["query"],
            {"window": ["40,400"], "viewport": ["128,128"], "quality": ["85"]},
        )

        thumb, tct = self.client.wado_thumbnail(
            "1.2",
            series_uid="1.3",
            fmt="jpeg",
            viewport="64,64",
        )
        self.assertTrue(thumb.startswith(b"\xff\xd8\xff"))
        self.assertEqual(tct, "image/jpeg")

    def test_stow_and_error_handling(self) -> None:
        res_all = self.client.stow_instance(b"FAKE_DICOM_PAYLOAD")
        self.assertIn("00081199", res_all)
        self.assertEqual(self.server.requests[-1]["path"], "/dicom-web/studies")

        res_study = self.client.stow_instance(b"FAKE_DICOM_PAYLOAD", study_uid="1.2.3")
        self.assertIn("00081199", res_study)
        self.assertEqual(self.server.requests[-1]["path"], "/dicom-web/studies/1.2.3")

        with self.assertRaises(SlicestreamError) as ctx:
            self.client.get_study("missing")
        self.assertEqual(ctx.exception.status_code, 404)
        self.assertEqual(ctx.exception.body, "study not found")

        with self.assertRaises(SlicestreamError):
            self.client.wado_rendered("1.2", frame=1)

        with self.assertRaises(SlicestreamError):
            self.client.wado_rendered("1.2", fmt="webp")


if __name__ == "__main__":
    unittest.main()
