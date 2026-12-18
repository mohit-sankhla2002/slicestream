"""Zero-dependency urllib.request HTTP and DICOMweb client for slicestream."""

from __future__ import annotations

import gzip
import json
import urllib.error
import urllib.parse
import urllib.request
import uuid
from typing import Any

from .embedded import Frame, SlicestreamError

_CHUNK_SIZE = 65536

_IMAGE_ACCEPT: dict[str, str] = {
    "jpeg": "image/jpeg",
    "jpg": "image/jpeg",
    "image/jpeg": "image/jpeg",
    "png": "image/png",
    "image/png": "image/png",
}


def _quote(segment: str) -> str:
    return urllib.parse.quote(segment, safe="")


def _encode_query(params: dict[str, Any]) -> str:
    pairs: list[tuple[str, str]] = []
    for key, value in params.items():
        if value is None:
            continue
        if isinstance(value, bool):
            pairs.append((key, "true" if value else "false"))
        elif isinstance(value, (list, tuple)):
            pairs.append((key, ",".join(str(item) for item in value)))
        else:
            pairs.append((key, str(value)))
    if not pairs:
        return ""
    return "?" + urllib.parse.urlencode(pairs)


def _read_response_bytes(resp: Any) -> bytes:
    buf = bytearray()
    while True:
        chunk = resp.read(_CHUNK_SIZE)
        if not chunk:
            break
        buf.extend(chunk)
    raw = bytes(buf)
    encoding = (resp.headers.get("Content-Encoding") or "").strip().lower()
    if encoding == "gzip":
        return gzip.decompress(raw)
    return raw


class SlicestreamClient:
    """Typed zero-dependency client for slicestream's HTTP and DICOMweb APIs."""

    def __init__(
        self,
        base_url: str,
        token: str | None = None,
        timeout: float = 30.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.timeout = timeout
        hostname = (urllib.parse.urlsplit(self.base_url).hostname or "").lower()
        self._opener = (
            urllib.request.build_opener(urllib.request.ProxyHandler({}))
            if hostname in ("127.0.0.1", "localhost", "::1")
            else None
        )

    def close(self) -> None:
        """No-op close for context manager compatibility."""

    def __enter__(self) -> SlicestreamClient:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    def _build_url(self, path: str, query: dict[str, Any] | None = None) -> str:
        qs = _encode_query(query) if query else ""
        return f"{self.base_url}{path}{qs}"

    def _request(
        self,
        method: str,
        path: str,
        *,
        query: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        data: bytes | None = None,
    ) -> tuple[bytes, dict[str, str]]:
        url = self._build_url(path, query)
        req_headers: dict[str, str] = {}
        if self.token:
            req_headers["Authorization"] = f"Bearer {self.token}"
        if headers:
            req_headers.update(headers)

        req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
        open_fn = self._opener.open if self._opener is not None else urllib.request.urlopen
        try:
            with open_fn(req, timeout=self.timeout) as resp:
                body = _read_response_bytes(resp)
                resp_headers = {k.lower(): v for k, v in resp.headers.items()}
                return body, resp_headers
        except urllib.error.HTTPError as exc:
            err_body = ""
            try:
                err_body = _read_response_bytes(exc).decode("utf-8", errors="replace").strip()
            except Exception:
                pass
            detail = f": {err_body}" if err_body else ""
            raise SlicestreamError(
                f"HTTP {exc.code} {exc.reason}{detail}",
                status_code=exc.code,
                body=err_body or None,
            ) from exc
        except urllib.error.URLError as exc:
            raise SlicestreamError(f"request to {url} failed: {exc.reason}") from exc
        except TimeoutError as exc:
            raise SlicestreamError(f"request to {url} timed out") from exc

    def _get_json(
        self,
        path: str,
        *,
        query: dict[str, Any] | None = None,
        accept: str = "application/json",
    ) -> Any:
        body, _ = self._request("GET", path, query=query, headers={"Accept": accept})
        try:
            return json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise SlicestreamError(f"invalid JSON response from {path}: {exc}") from exc

    def openapi(self) -> dict[str, Any]:
        """Fetch the server's OpenAPI specification (`GET /openapi.json`)."""
        return self._get_json("/openapi.json")

    def list_series(self) -> list[dict[str, Any]]:
        """List all indexed series summaries (`GET /api/series`)."""
        return self._get_json("/api/series")

    def get_series(self, series_uid: str) -> dict[str, Any]:
        """Fetch one series summary (`GET /api/series/{uid}`)."""
        return self._get_json(f"/api/series/{_quote(series_uid)}")

    def get_frame(self, series_uid: str, index: int) -> Frame:
        """Fetch one frame and its `x-slicestream-frame-info` metadata header."""
        body, headers = self._request(
            "GET",
            f"/api/series/{_quote(series_uid)}/frames/{index}",
        )
        raw_info = headers.get("x-slicestream-frame-info")
        if raw_info:
            try:
                info = json.loads(raw_info)
            except json.JSONDecodeError as exc:
                raise SlicestreamError(
                    f"invalid x-slicestream-frame-info header: {exc}"
                ) from exc
        else:
            info = {}
        return Frame(info=info, data=body)

    def list_studies(
        self,
        stable: bool | None = None,
        limit: int | None = None,
        offset: int | None = None,
    ) -> list[dict[str, Any]]:
        """List studies with stability status (`GET /api/studies`)."""
        return self._get_json(
            "/api/studies",
            query={"stable": stable, "limit": limit, "offset": offset},
        )

    def get_study(self, study_uid: str) -> dict[str, Any]:
        """Fetch stability status and aggregates for one study (`GET /api/studies/{uid}`)."""
        return self._get_json(f"/api/studies/{_quote(study_uid)}")

    def qido_studies(self, **params: Any) -> list[dict[str, Any]]:
        """Query studies via QIDO-RS (`GET /dicom-web/studies`)."""
        return self._get_json(
            "/dicom-web/studies",
            query=params,
            accept="application/dicom+json",
        )

    def qido_series(self, study_uid: str, **params: Any) -> list[dict[str, Any]]:
        """Query series within a study via QIDO-RS (`GET /dicom-web/studies/{study}/series`)."""
        return self._get_json(
            f"/dicom-web/studies/{_quote(study_uid)}/series",
            query=params,
            accept="application/dicom+json",
        )

    def wado_metadata(
        self,
        study_uid: str,
        series_uid: str,
        sop_uid: str,
    ) -> list[dict[str, Any]]:
        """Retrieve DICOM JSON metadata for an instance (`WADO-RS .../metadata`)."""
        path = (
            f"/dicom-web/studies/{_quote(study_uid)}"
            f"/series/{_quote(series_uid)}"
            f"/instances/{_quote(sop_uid)}/metadata"
        )
        return self._get_json(path, accept="application/dicom+json")

    def wado_frame(
        self,
        study_uid: str,
        series_uid: str,
        sop_uid: str,
        frame: int = 1,
        accept: str | None = None,
    ) -> tuple[bytes, str]:
        """Retrieve a single 1-based frame via WADO-RS, returning `(bytes, content_type)`."""
        path = (
            f"/dicom-web/studies/{_quote(study_uid)}"
            f"/series/{_quote(series_uid)}"
            f"/instances/{_quote(sop_uid)}"
            f"/frames/{frame}"
        )
        headers = {"Accept": accept} if accept is not None else None
        body, resp_headers = self._request("GET", path, headers=headers)
        return body, resp_headers.get("content-type", "application/octet-stream")

    def _wado_image(
        self,
        resource: str,
        study_uid: str,
        *,
        series_uid: str | None = None,
        sop_uid: str | None = None,
        frame: int | None = None,
        fmt: str = "jpeg",
        window: str | None = None,
        viewport: str | None = None,
        quality: int | None = None,
    ) -> tuple[bytes, str]:
        if frame is not None and (series_uid is None or sop_uid is None):
            raise SlicestreamError(
                "series_uid and sop_uid are required when frame is provided"
            )
        if sop_uid is not None and series_uid is None:
            raise SlicestreamError("series_uid is required when sop_uid is provided")

        accept = _IMAGE_ACCEPT.get(fmt.lower())
        if accept is None:
            raise SlicestreamError(f"unsupported rendered format: {fmt!r}")

        parts = [f"/dicom-web/studies/{_quote(study_uid)}"]
        if series_uid is not None:
            parts.append(f"/series/{_quote(series_uid)}")
        if sop_uid is not None:
            parts.append(f"/instances/{_quote(sop_uid)}")
        if frame is not None:
            parts.append(f"/frames/{frame}")
        parts.append(f"/{resource}")
        path = "".join(parts)

        body, resp_headers = self._request(
            "GET",
            path,
            query={"window": window, "viewport": viewport, "quality": quality},
            headers={"Accept": accept},
        )
        return body, resp_headers.get("content-type", accept)

    def wado_rendered(
        self,
        study_uid: str,
        *,
        series_uid: str | None = None,
        sop_uid: str | None = None,
        frame: int | None = None,
        fmt: str = "jpeg",
        window: str | None = None,
        viewport: str | None = None,
        quality: int | None = None,
    ) -> tuple[bytes, str]:
        """Retrieve a WADO-RS `/rendered` image, returning `(bytes, content_type)`."""
        return self._wado_image(
            "rendered",
            study_uid,
            series_uid=series_uid,
            sop_uid=sop_uid,
            frame=frame,
            fmt=fmt,
            window=window,
            viewport=viewport,
            quality=quality,
        )

    def wado_thumbnail(
        self,
        study_uid: str,
        *,
        series_uid: str | None = None,
        sop_uid: str | None = None,
        frame: int | None = None,
        fmt: str = "jpeg",
        window: str | None = None,
        viewport: str | None = None,
        quality: int | None = None,
    ) -> tuple[bytes, str]:
        """Retrieve a WADO-RS `/thumbnail` image, returning `(bytes, content_type)`."""
        return self._wado_image(
            "thumbnail",
            study_uid,
            series_uid=series_uid,
            sop_uid=sop_uid,
            frame=frame,
            fmt=fmt,
            window=window,
            viewport=viewport,
            quality=quality,
        )

    def stow_instance(
        self,
        dicom_bytes: bytes,
        study_uid: str | None = None,
    ) -> dict[str, Any]:
        """Store a Part-10 DICOM instance via STOW-RS (`multipart/related`)."""
        path = (
            "/dicom-web/studies"
            if study_uid is None
            else f"/dicom-web/studies/{_quote(study_uid)}"
        )
        boundary = f"slicestream-{uuid.uuid4().hex}"
        payload = (
            f"--{boundary}\r\n"
            f"Content-Type: application/dicom\r\n"
            f"\r\n"
        ).encode("ascii") + bytes(dicom_bytes) + f"\r\n--{boundary}--\r\n".encode("ascii")

        body, _ = self._request(
            "POST",
            path,
            headers={
                "Content-Type": f'multipart/related; type="application/dicom"; boundary={boundary}',
                "Accept": "application/dicom+json",
            },
            data=payload,
        )
        try:
            return json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise SlicestreamError(f"invalid STOW-RS JSON response: {exc}") from exc
