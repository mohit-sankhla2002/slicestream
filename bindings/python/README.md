# slicestream Python Bindings & Client

Zero-dependency Python 3.10+ package providing:

1. **Embedded FFI bindings (`slicestream.Series`, `slicestream.version`)**: Direct `ctypes` bindings to `libslicestream_ffi` for opening DICOM series directories, reading raw/encapsulated frames, rendering JPEG/PNG images with windowing, and transcoding frames without running a server.
2. **HTTP & DICOMweb client (`slicestream.SlicestreamClient`)**: Pure-stdlib `urllib.request` client for slicestream's native HTTP API (`/openapi.json`, `/api/series`, `/api/studies`) and DICOMweb endpoints (QIDO-RS, WADO-RS metadata/frames/rendered/thumbnail, and STOW-RS).

## Installation

```bash
pip install -e bindings/python
```

No third-party runtime dependencies are required.

## Quick Start

### Embedded mode (FFI)

Ensure `libslicestream_ffi` is built (e.g. `cargo build --release -p slicestream-ffi`) or set `SLICESTREAM_LIB_PATH`:

```python
from slicestream import Series, version

print("slicestream version:", version())

with Series.open("data/phantom") as series:
    print("slices:", len(series))
    print("summary:", series.summary())

    frame = series.read_frame(0)
    png_bytes = series.render_frame(0, fmt="png", max_dim=256)
    jls_bytes = series.transcode_frame(0, "1.2.840.10008.1.2.4.80")
```

### HTTP / DICOMweb Client

```python
from slicestream import SlicestreamClient

client = SlicestreamClient("http://127.0.0.1:8080")
series_list = client.list_series()
studies = client.qido_studies(PatientName="PHANTOM*")
rendered_jpeg, content_type = client.wado_rendered(
    studies[0]["0020000D"]["Value"][0],
    fmt="jpeg",
    quality=90,
)
```
