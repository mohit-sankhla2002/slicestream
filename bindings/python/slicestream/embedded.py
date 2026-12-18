"""Embedded ctypes FFI bindings for libslicestream_ffi."""

from __future__ import annotations

import ctypes
import ctypes.util
import json
import os
import sys
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_RENDER_FORMATS: dict[str, int] = {
    "jpeg": 0,
    "jpg": 0,
    "png": 1,
}

_LIB_CACHE: dict[str, ctypes.CDLL] = {}
_LIB_LOCK = threading.Lock()


class SlicestreamError(Exception):
    """Error raised by slicestream FFI calls or HTTP client operations."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        body: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.body = body


@dataclass
class Frame:
    """One DICOM frame with its metadata dictionary and payload bytes."""

    info: dict[str, Any]
    data: bytes


def _platform_lib_names() -> list[str]:
    if sys.platform == "darwin":
        return ["libslicestream_ffi.dylib"]
    if sys.platform == "win32":
        return ["slicestream_ffi.dll", "libslicestream_ffi.dll"]
    return ["libslicestream_ffi.so"]


def _repo_target_candidates() -> list[Path]:
    names = _platform_lib_names()
    roots: list[Path] = []
    seen: set[Path] = set()

    for start in (Path(__file__).resolve(), Path.cwd().resolve()):
        for ancestor in (start, *start.parents):
            if ancestor not in seen:
                seen.add(ancestor)
                roots.append(ancestor)

    candidates: list[Path] = []
    for root in roots:
        target_dir = root / "target"
        if not target_dir.is_dir():
            continue
        for profile in ("release", "debug"):
            for name in names:
                candidate = target_dir / profile / name
                if candidate.is_file():
                    candidates.append(candidate)
    return candidates


def _configure_library(lib: ctypes.CDLL) -> ctypes.CDLL:
    """Declare exact C ABI argtypes and restypes on the loaded CDLL."""
    # Borrowed const char* (do NOT free) — read via c_void_p + string_at.
    lib.slicestream_version.argtypes = []
    lib.slicestream_version.restype = ctypes.c_void_p

    lib.slicestream_last_error.argtypes = []
    lib.slicestream_last_error.restype = ctypes.c_void_p

    lib.slicestream_string_free.argtypes = [ctypes.c_void_p]
    lib.slicestream_string_free.restype = None

    lib.slicestream_bytes_free.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
    lib.slicestream_bytes_free.restype = None

    lib.slicestream_series_open.argtypes = [ctypes.c_char_p]
    lib.slicestream_series_open.restype = ctypes.c_void_p

    lib.slicestream_series_free.argtypes = [ctypes.c_void_p]
    lib.slicestream_series_free.restype = None

    lib.slicestream_series_slice_count.argtypes = [ctypes.c_void_p]
    lib.slicestream_series_slice_count.restype = ctypes.c_size_t

    lib.slicestream_series_summary_json.argtypes = [ctypes.c_void_p]
    lib.slicestream_series_summary_json.restype = ctypes.c_void_p

    lib.slicestream_series_read_frame.argtypes = [
        ctypes.c_void_p,
        ctypes.c_size_t,
        ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(ctypes.c_size_t),
    ]
    lib.slicestream_series_read_frame.restype = ctypes.c_int

    lib.slicestream_render_frame.argtypes = [
        ctypes.c_void_p,
        ctypes.c_size_t,
        ctypes.c_uint32,
        ctypes.c_uint8,
        ctypes.c_double,
        ctypes.c_double,
        ctypes.c_uint32,
        ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(ctypes.c_size_t),
    ]
    lib.slicestream_render_frame.restype = ctypes.c_int

    lib.slicestream_transcode_frame.argtypes = [
        ctypes.c_void_p,
        ctypes.c_size_t,
        ctypes.c_char_p,
        ctypes.c_uint8,
        ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(ctypes.c_size_t),
    ]
    lib.slicestream_transcode_frame.restype = ctypes.c_int
    return lib


def _load_cdll(path_or_name: str) -> ctypes.CDLL:
    with _LIB_LOCK:
        cached = _LIB_CACHE.get(path_or_name)
        if cached is not None:
            return cached
        lib = _configure_library(ctypes.CDLL(path_or_name))
        _LIB_CACHE[path_or_name] = lib
        return lib


def _load_library(lib_path: str | os.PathLike[str] | None = None) -> ctypes.CDLL:
    """Discover and load libslicestream_ffi according to search order."""
    if lib_path is not None:
        resolved = str(Path(lib_path))
        try:
            return _load_cdll(resolved)
        except OSError as exc:
            raise SlicestreamError(
                f"failed to load slicestream library from {resolved!r}: {exc}"
            ) from exc

    env_path = os.environ.get("SLICESTREAM_LIB_PATH")
    if env_path:
        try:
            return _load_cdll(env_path)
        except OSError as exc:
            raise SlicestreamError(
                f"failed to load slicestream library from SLICESTREAM_LIB_PATH={env_path!r}: {exc}"
            ) from exc

    for candidate in _repo_target_candidates():
        try:
            return _load_cdll(str(candidate))
        except OSError:
            continue

    found = ctypes.util.find_library("slicestream_ffi")
    if found:
        try:
            return _load_cdll(found)
        except OSError as exc:
            raise SlicestreamError(
                f"failed to load slicestream library {found!r}: {exc}"
            ) from exc

    for name in _platform_lib_names():
        try:
            return _load_cdll(name)
        except OSError:
            continue

    raise SlicestreamError(
        "could not locate slicestream_ffi shared library; "
        "build slicestream-ffi, set SLICESTREAM_LIB_PATH, or pass lib_path"
    )


def _read_c_str(ptr: int | None) -> str:
    if not ptr:
        return ""
    return ctypes.string_at(ptr).decode("utf-8", errors="replace")


def _last_error(lib: ctypes.CDLL) -> str:
    return _read_c_str(lib.slicestream_last_error())


def version(lib_path: str | os.PathLike[str] | None = None) -> str:
    """Return the slicestream FFI library version string."""
    lib = _load_library(lib_path)
    ptr = lib.slicestream_version()
    if not ptr:
        raise SlicestreamError(_last_error(lib) or "failed to read slicestream version")
    return _read_c_str(ptr)


class Series:
    """Handle to an indexed DICOM series opened via the slicestream C FFI."""

    def __init__(self, lib: ctypes.CDLL, handle: int) -> None:
        self._lib = lib
        self._handle: int | None = handle

    @classmethod
    def open(
        cls,
        path: str | os.PathLike[str],
        lib_path: str | os.PathLike[str] | None = None,
    ) -> Series:
        """Open a directory of DICOM instances and sort its slices anatomically."""
        lib = _load_library(lib_path)
        raw_path = str(os.fspath(path)).encode("utf-8")
        handle = lib.slicestream_series_open(raw_path)
        if not handle:
            raise SlicestreamError(_last_error(lib) or f"failed to open series at {path!r}")
        return cls(lib, handle)

    def _require_handle(self) -> int:
        if not self._handle:
            raise SlicestreamError("series handle is closed")
        return self._handle

    def close(self) -> None:
        """Release the underlying native series handle (idempotent)."""
        handle = self._handle
        if handle:
            self._handle = None
            self._lib.slicestream_series_free(handle)

    def __enter__(self) -> Series:
        self._require_handle()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass

    def __len__(self) -> int:
        handle = self._require_handle()
        return int(self._lib.slicestream_series_slice_count(handle))

    def summary(self) -> dict[str, Any]:
        """Return the series summary metadata dictionary."""
        handle = self._require_handle()
        ptr = self._lib.slicestream_series_summary_json(handle)
        if not ptr:
            raise SlicestreamError(_last_error(self._lib) or "failed to get series summary")
        try:
            raw_json = ctypes.string_at(ptr).decode("utf-8")
        finally:
            self._lib.slicestream_string_free(ptr)
        return json.loads(raw_json)

    def read_frame(self, index: int) -> Frame:
        """Read slice `index` returning its metadata dictionary and raw/encapsulated bytes."""
        handle = self._require_handle()
        if index < 0:
            raise SlicestreamError(f"slice index {index} is out of range")

        out_info = ctypes.c_void_p()
        out_data = ctypes.c_void_p()
        out_len = ctypes.c_size_t()
        try:
            rc = self._lib.slicestream_series_read_frame(
                handle,
                index,
                ctypes.byref(out_info),
                ctypes.byref(out_data),
                ctypes.byref(out_len),
            )
            if rc != 0:
                raise SlicestreamError(
                    _last_error(self._lib) or f"failed to read frame {index} (rc={rc})"
                )
            info_str = (
                ctypes.string_at(out_info.value).decode("utf-8")
                if out_info.value
                else "{}"
            )
            data = (
                ctypes.string_at(out_data.value, out_len.value)
                if out_data.value and out_len.value
                else b""
            )
        finally:
            if out_info.value:
                self._lib.slicestream_string_free(out_info.value)
            if out_data.value:
                self._lib.slicestream_bytes_free(out_data.value, out_len.value)

        return Frame(info=json.loads(info_str), data=data)

    def render_frame(
        self,
        index: int,
        *,
        fmt: str = "jpeg",
        quality: int = 90,
        window: tuple[float, float] | None = None,
        max_dim: int = 0,
    ) -> bytes:
        """Render slice `index` to JPEG or PNG bytes with optional VOI windowing and resize."""
        handle = self._require_handle()
        if index < 0:
            raise SlicestreamError(f"slice index {index} is out of range")

        fmt_code = _RENDER_FORMATS.get(fmt.lower())
        if fmt_code is None:
            raise SlicestreamError(f"unsupported render format: {fmt!r}")
        if not (0 <= quality <= 255):
            raise SlicestreamError(f"quality must be in 0..=255, got {quality}")
        if max_dim < 0:
            raise SlicestreamError(f"max_dim must be non-negative, got {max_dim}")

        if window is None:
            window_center = 0.0
            window_width = 0.0
        else:
            window_center, window_width = window
            if window_width <= 0.0:
                raise SlicestreamError("window width must be positive when window is provided")

        out_data = ctypes.c_void_p()
        out_len = ctypes.c_size_t()
        try:
            rc = self._lib.slicestream_render_frame(
                handle,
                index,
                fmt_code,
                quality,
                float(window_center),
                float(window_width),
                max_dim,
                ctypes.byref(out_data),
                ctypes.byref(out_len),
            )
            if rc != 0:
                raise SlicestreamError(
                    _last_error(self._lib) or f"failed to render frame {index} (rc={rc})"
                )
            return (
                ctypes.string_at(out_data.value, out_len.value)
                if out_data.value and out_len.value
                else b""
            )
        finally:
            if out_data.value:
                self._lib.slicestream_bytes_free(out_data.value, out_len.value)

    def transcode_frame(
        self,
        index: int,
        target_ts: str,
        *,
        quality: int = 90,
    ) -> bytes:
        """Transcode slice `index` to `target_ts` (transfer syntax UID)."""
        handle = self._require_handle()
        if index < 0:
            raise SlicestreamError(f"slice index {index} is out of range")
        if not (0 <= quality <= 255):
            raise SlicestreamError(f"quality must be in 0..=255, got {quality}")

        out_data = ctypes.c_void_p()
        out_len = ctypes.c_size_t()
        try:
            rc = self._lib.slicestream_transcode_frame(
                handle,
                index,
                target_ts.encode("utf-8"),
                quality,
                ctypes.byref(out_data),
                ctypes.byref(out_len),
            )
            if rc != 0:
                raise SlicestreamError(
                    _last_error(self._lib) or f"failed to transcode frame {index} (rc={rc})"
                )
            return (
                ctypes.string_at(out_data.value, out_len.value)
                if out_data.value and out_len.value
                else b""
            )
        finally:
            if out_data.value:
                self._lib.slicestream_bytes_free(out_data.value, out_len.value)
