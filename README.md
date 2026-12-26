# slicestream

**A fast, memory-safe DICOM server in Rust that streams slices to the browser in the order the user scrolls through them.**

> Status: pre-1.0 (`v0.1`, M1–M8 + Track 1 performance & M12 plugins). The
> streaming core, progressive HTJ2K and extended M7 codec pipeline (Deflated
> Explicit VR LE, JPEG Lossless `.57`/`.70`, JPEG 2000 Part 1 `.90`/`.91`,
> verified `[compression]` policy), browser WASM decoder, production controls
> (OIDC/JWT + RBAC `[auth]`, IHE ATNA `[audit]`, Prometheus `/metrics`,
> in-memory `[frame_cache]`, distroless `Dockerfile` & Helm chart), PostgreSQL
> multi-writer horizontal scaling (`[storage.index] backend = "postgres"` +
> stateless `Deployment` + HPA), Track 1 storage durability & streaming
> performance architecture, extensible HTTP/sidecar plugins (`[[plugins]]`),
> and language/viewer integrations work end to end, with a browser test
> console. Instances can be stored over STOW-RS, a single-file upload, or DIMSE
> C-STORE (on local disk or S3/GCS/Azure object storage with a local LRU
> cache), read back over DICOMweb (QIDO-RS and WADO-RS, including `/rendered`,
> `/thumbnail`, and on-demand frame transcoding) or DIMSE Query/Retrieve
> (C-FIND, C-MOVE, C-GET), and integrated via the OpenAPI 3.1.0 spec
> (`/openapi.json`), `@slicestream/cornerstone-loader` (`useSlicestream`),
> TypeScript/Go/Python clients, C ABI (`slicestream-ffi`), and HMAC-SHA256
> webhooks (`[webhooks]`), so [OHIF](#use-with-ohif) and standard
> PACS/modalities work with no plugin. Study stability tracking
> (`GET /api/studies`, SSE `study_stable` events) is included.
> Not for clinical use.

![The slicestream test console after uploading a 120-slice phantom](docs/images/console.png)

## Why this project

Web viewers such as [OHIF](https://ohif.org) and [Cornerstone3D](https://cornerstonejs.org)
are mature. The bottleneck is usually the server:

- **Scroll lag.** Viewers fetch frames one request at a time and prefetch in a fixed
  order. OHIF maintainers note that scrolling turns laggy once one image takes more
  than about 250 ms to arrive.
- **Progressive codecs need server support.** Cornerstone3D can draw a usable
  image from the first bytes of an HTJ2K (RPCL) stream. In their 4G test, first
  render took 66 ms with streamed HTJ2K and about 4.6 s with JPEG-LS. Their docs
  also say most DICOMweb servers do not support this yet.
- **Rust options are thin.** [dicom-rs](https://github.com/Enet4/dicom-rs) covers
  parsing well. [DICOM-RST](https://github.com/UMEssen/DICOM-RST) is a DICOMweb
  gateway, but it does not serve pixel data or bulk data from S3. No Rust server
  does scroll-aware or progressive streaming.

Verdict: worth building. There is a real, measurable gap. The best way in is to
make **any standard DICOMweb client faster**, without replacing viewers. A
custom protocol only helps if clients can adopt it in a few lines of code.

## Why Rust

| Need | How Rust helps |
|---|---|
| Parse untrusted DICOM from the network | Memory safety rules out a whole class of parser CVEs that C/C++ PACS code has had. |
| Thousands of concurrent streams | `tokio` async I/O, no GC pauses, so tail latency stays predictable while users scroll. |
| Zero-copy frame serving | Frame offsets are recorded at ingest; `pread` and `bytes::Bytes` send frame bytes straight from disk to socket. |
| CPU-heavy transcoding (JPEG → HTJ2K) | Native speed and safe parallelism (`rayon`), with no GIL. |
| Same code in the browser | The core crate can compile to **WASM** for a client-side scheduler and decoders. |
| Use from other languages | One core, many bindings: C ABI, Python (PyO3), Node (napi-rs). |
| Simple deployment | One static binary, small Docker image, low memory use. |

Trade-offs: the Rust medical-imaging ecosystem is younger than DCMTK or pydicom.
HTJ2K runs in pure Rust via vendored `openjph-core` (on both server and WASM,
with no C/C++ toolchain required), alongside pure-Rust JPEG 2000 Part 1
(Lossless `.90` and Irreversible `.91`), JPEG Lossless Process 14 / SV1
(`.57` / `.70`), Deflated Explicit VR Little Endian (`.99`), JPEG-LS (Lossless
and Near-Lossless), RLE Lossless, and JPEG Baseline; JPEG XL remains passthrough
only (stored and served as-is without transcoding).

## What works today

- `slicestream-core`: indexes a folder of DICOM files into ordered stacks.
  It sorts by `ImagePositionPatient` along the slice normal, not just
  `InstanceNumber`. It extracts native or encapsulated frames, including
  multi-frame files with a Basic Offset Table. It contains the scroll-aware
  `PrefetchScheduler` and the wire protocol.
- `slicestream-store`: crash-safe ingest into content-addressed blobs (local
  filesystem or `object_store` for S3, GCS, Azure and in-memory, with a bounded
  LRU local disk cache) plus either an embedded SQLite index (single-writer,
  with configurable `[storage] durability = "strict" | "relaxed"`) or a shared
  PostgreSQL multi-writer index (`[storage.index] backend = "postgres"`,
  lock-free horizontal scaling with `FOR UPDATE SKIP LOCKED` and
  `LISTEN/NOTIFY` cross-replica cache invalidation), de-duplication, startup
  recovery, and study stability tracking (`stable_at`). At ingest it records
  where each frame and each large value sits in the file, and stores the
  instance's DICOM JSON.
- `slicestream-dicomweb`: QIDO-RS query parsing, `/rendered` and `/thumbnail`
  query parsing (`window`, `viewport`, `quality`), `Accept` negotiation
  (including `image/jpeg`, `image/png`, and on-demand frame transcoding),
  the `multipart/related` writer, `Range` parsing and URL helpers.
- `slicestream-codec`: lossless and lossy HTJ2K (`openjph-core`, with
  sample-by-sample verification of lossless RPCL copies and native
  skipped-resolution IDWT decoding), JPEG 2000 Part 1 Lossless (`.90`) and
  Irreversible (`.91`), JPEG Lossless Process 14 (`.57`) and SV1 (`.70`),
  Deflated Explicit VR Little Endian (`.99`), JPEG-LS Lossless
  (`1.2.840.10008.1.2.4.80`) and Near-Lossless (`1.2.840.10008.1.2.4.81`,
  `8-bit`/`16-bit` gray and `8-bit` RGB), DICOM RLE Lossless, JPEG Baseline,
  on-demand frame transcoding across all supported syntaxes, verified
  compression policies with round-trip integrity and PSNR guardrails
  (`[compression]`), and `/rendered` / `/thumbnail` rasterization (`PNG` and
  `JPEG` with Modality/VOI windowing and viewport scaling/cropping).
- `slicestream-wasm`: standalone `wasm32` HTJ2K decoder and DICOM grayscale
  windowing kernel (`openjph-core`), compiled to `web/lib/htj2k_decoder.wasm`
  for progressive in-browser rendering.
- `slicestream-archive`: opens ZIP, 7z, RAR, tar, tar.gz and plain gzip
  files (nested in any combination) and finds DICOM and NIfTI files inside,
  with limits against zip bombs.
- `slicestream-dimse`: a DIMSE SCP supporting C-ECHO, C-STORE, C-FIND, C-MOVE,
  and C-GET (default port 11112).
- `slicestream-server`: an axum server with a JSON API, an OpenAPI 3.1.0 spec
  (`GET /openapi.json`), single-frame HTTP fetch, study stability endpoints
  (`GET /api/studies`, `GET /api/studies/{uid}`, and the `GET /api/events/studies`
  SSE stream), outbound HMAC-SHA256 webhooks (`[webhooks]`), extensible
  HTTP/sidecar plugins (`[[plugins]]`, `GET /api/plugins`,
  `ANY /api/plugins/{name}/{*path}`), production controls (`[auth]` OIDC/JWT +
  RBAC, `[audit]` IHE ATNA XML/JSONL, `[metrics]` Prometheus `/metrics`,
  content-addressed `[frame_cache]` and sharded `InstanceLookupCache`), and a
  WebSocket stream (with opt-in `?flow=credit` pacing and `?progressive=htj2k`)
  that changes its send order on every scroll event. It also accepts STOW-RS
  uploads, serves the DICOMweb read routes (QIDO-RS search; WADO-RS instances,
  metadata, frames with on-demand transcoding, bulk data, `/rendered`, and
  `/thumbnail`), and runs the DIMSE SCP. The series list comes from the storage
  index, so new instances are streamable at once.
- `slicestream-ffi`: C ABI library (`cdylib`, `staticlib`, `rlib`) and
  `include/slicestream.h` header (including M7 transfer syntax UID constants)
  for opening DICOM series directories, reading frame payloads, rendering
  JPEG/PNG images with windowing, and transcoding frames in-process.
- `packages/cornerstone` (`@slicestream/cornerstone-loader`): zero-dependency
  Cornerstone3D `slicestream:` image loader, WebSocket `StreamPool`, LRU frame
  cache, progressive HTJ2K chunk reassembly, `bindStackNewImage`, and
  `useSlicestream` React hook (`createUseSlicestream(React)`).
- Language clients (`clients/typescript`, `clients/go`, `bindings/python`):
  zero-dependency TypeScript (`@slicestream/client`), Go stdlib, and Python
  (`SlicestreamClient` HTTP/DICOMweb client plus `ctypes` FFI `Series` bindings)
  packages backed by `GET /openapi.json` (`docs/openapi.json`).
- `web/`: a dependency-free browser test console, served by the server itself:
  - **Upload**: drop files or a folder and send them one request each, over
    STOW-RS or as single files, with an optional bearer token.
  - **Archives and NIfTI**: drop a ZIP, 7z, RAR, tar or tar.gz, or a `.nii` /
    `.nii.gz` file. The console shows upload and processing progress, an
    expandable row per archive and a patient summary when it is done.
  - **Ingest results**: a stored / duplicate / failed line per file, with the
    reason for each failure.
  - **Process**: live CPU, memory, disk, ingest latency and connection counts
    for the server process, with the last five minutes as charts.
  - **Stored series**: every series in storage, updated as instances arrive.
  - **Viewer**: click a series to scroll through it (mouse wheel, arrow keys,
    or scrub bar) over the streaming WebSocket, decoding native grayscale frames
    and progressive HTJ2K (`?progressive=htj2k`) in-browser via
    `slicestream-wasm` (`web/lib/htj2k_decoder.wasm`).

- Archive ingest: DICOM inside archives goes through the normal ingest path.
  NIfTI volumes are stored as they are and linked to a patient or study when
  the archive makes that clear. See
  [docs/CONFORMANCE.md](docs/CONFORMANCE.md#archive-ingest).

On a local synthetic series of 120 slices at 256×256, the first frame arrives in
about 26 ms. Frames then come in this order: the cursor slice, the slices ahead
in scroll direction, then the slices behind.

## Quick start

Unix (Linux, macOS) is the supported platform: durable storage relies on
fsyncing directories, which Windows does not offer. Building needs Rust 1.88
or newer.

```sh
# 1. Generate a synthetic CT series (no patient data needed)
cargo run -p slicestream-core --example make_phantom -- data/phantom 120

# 2. Import it into storage (./storage by default)
cargo run -p slicestream-server -- import data/phantom

# 3. Serve it (HTTP on 127.0.0.1:8080, DIMSE SCP on port 11112)
cargo run -p slicestream-server -- serve

# 4. Open http://127.0.0.1:8080: the console shows the stored series, live
#    server metrics and an upload panel. Click the series and scroll.
```

`import <PATH>` takes a folder or a single file. A folder is read for
Part-10 files (`--recursive` descends into subfolders); archives and NIfTI
files inside it are opened or stored too. A file can be a ZIP, 7z, RAR, tar,
tar.gz, NIfTI or DICOM file. Files without the `DICM` preamble are skipped.
It prints one line per patient, then a summary line
`stored N · duplicate N · nifti N (linked N, unassigned N) · skipped N · failed N`.
The exit code is 0 on success, and 1 if any file failed or the import was
aborted (for example by a limit). Server logs go to stderr, so the summary on
stdout stays clean. One process owns a storage root (it
holds a lock on `<root>/LOCK`), so run `import` only while the server is
stopped. While `serve` runs, push instances with STOW-RS,
`POST /api/instances`, or C-STORE from a modality or another PACS (called AE
title `SLICESTREAM`). They show up without a restart.

Every setting has a default. To change them, copy
[`slicestream.example.toml`](slicestream.example.toml) and pass
`--config slicestream.toml` to `serve` or `import`. Unknown keys are an error.
`Ctrl-C` or `SIGTERM` stops the server gracefully.

## HTTP API (current)

| Method | Path | Returns |
|---|---|---|
| POST | `/dicom-web/studies` | STOW-RS: store a `multipart/related; type="application/dicom"` body |
| POST | `/dicom-web/studies/{study}` | STOW-RS into one study (each part must match) |
| POST | `/api/instances` | Store one Part-10 file sent as `application/dicom`; returns JSON |
| POST | `/api/archives` | Store an archive (ZIP, 7z, RAR, tar, tar.gz, gzip), a NIfTI file or one DICOM file sent as the raw body. Returns 202 `{"job", "upload_id"}`. Send the file name in `x-filename`, percent-encoded UTF-8 (`encodeURIComponent(name)`). Errors: 400 unsupported file, 401 bad token, 413 too large, 503 job queue full, 507 not enough free disk space. |
| GET | `/api/archives/{job}` | Progress and results of a job: `status` (`queued`, `running`, `done`, `aborted`), counts, per-entry results and a patient summary. 404 for an unknown job. Shows patient names, no token, no CORS. |
| GET | `/api/studies` | JSON list of studies with stability status and counts. Query params: `?stable=true\|false`, `limit`, `offset`. |
| GET | `/api/studies/{uid}` | Study stability status (`stable`, `stable_at`) and series/instance/byte counts |
| GET | `/api/events/studies` | SSE stream of `study_stable` events |
| GET | `/api/series` | JSON list of series summaries |
| GET | `/api/series/{uid}` | One series summary |
| GET | `/api/series/{uid}/frames/{index}` | Raw frame bytes. Metadata is in the `x-slicestream-frame-info` header. |
| GET | `/api/metrics` | Latest process, storage, ingest and connection numbers. Off with `metrics_enabled = false`, which also turns off the console's metrics and series panels. |
| GET | `/api/metrics/history` | The last 300 one-second samples, oldest first |
| GET | `/api/console/series` | Every series with study and patient details, for the test console |
| GET | `/api/plugins` | Loaded plugins, their active hooks, and execution counters (URLs/secrets omitted) |
| ANY | `/api/plugins/{name}/{*path}` | Forward authenticated HTTP requests to a registered plugin's `http` hook |
| GET | `/healthz` | Liveness probe (`200 {"status":"ok"}`) |
| GET | `/readyz` | Readiness probe checking index connectivity (`200` or `503`) |
| GET | `/metrics` | Prometheus text exposition metrics (`[metrics] prometheus_enabled = true`) |
| GET | `/openapi.json` | OpenAPI 3.1.0 specification (static copy at `docs/openapi.json`) |
| GET (WS) | `/api/series/{uid}/stream` | Scroll-aware frame stream (`?progressive=htj2k` or `?flow=credit`; accepts `?access_token=` when `[auth]` is enabled). See [docs/PROTOCOL.md](docs/PROTOCOL.md). |
| GET | `/dicom-web/studies` | QIDO-RS: search for studies |
| GET | `/dicom-web/series` | QIDO-RS: search for series of all studies |
| GET | `/dicom-web/instances` | QIDO-RS: search for instances of all studies |
| GET | `/dicom-web/studies/{study}/series` | QIDO-RS: search for series of one study |
| GET | `/dicom-web/studies/{study}/instances` | QIDO-RS: search for instances of one study |
| GET | `/dicom-web/studies/{study}/series/{series}/instances` | QIDO-RS: search for instances of one series |
| GET | `/dicom-web/studies/{study}` | WADO-RS: every instance of the study, as stored |
| GET | `/dicom-web/studies/{study}/series/{series}` | WADO-RS: every instance of the series |
| GET | `/dicom-web/studies/{study}/series/{series}/instances/{instance}` | WADO-RS: one instance |
| GET | `/dicom-web/studies/{study}/metadata` | WADO-RS: DICOM JSON of every instance of the study |
| GET | `/dicom-web/studies/{study}/series/{series}/metadata` | WADO-RS: DICOM JSON of every instance of the series |
| GET | `/dicom-web/studies/{study}/series/{series}/instances/{instance}/metadata` | WADO-RS: DICOM JSON of one instance |
| GET | `/dicom-web/studies/{study}/series/{series}/instances/{instance}/frames/{list}` | WADO-RS: frames (e.g. `frames/1,3`), as stored, from HTJ2K copy, or transcoded on demand (`Explicit VR LE`, `Deflated Explicit VR LE` source, `RLE`, `JPEG Baseline`, `JPEG Lossless .57/.70`, `JPEG-LS .80/.81`, `JPEG 2000 Part 1 .90/.91`, `HTJ2K .202/.203`) |
| GET | `/dicom-web/studies/{study}/series/{series}/instances/{instance}/bulk/{path}` | WADO-RS: one bulk data value (the `BulkDataURI`s in the metadata) |
| GET | `/dicom-web/studies/{study}/rendered` | WADO-RS: rendered representative image (`image/jpeg` or `image/png`) |
| GET | `/dicom-web/studies/{study}/series/{series}/rendered` | WADO-RS: rendered representative image of the series |
| GET | `/dicom-web/studies/{study}/series/{series}/instances/{instance}/rendered` | WADO-RS: rendered frame(s) of one instance |
| GET | `/dicom-web/studies/{study}/series/{series}/instances/{instance}/frames/{list}/rendered` | WADO-RS: rendered frame(s) (`multipart/related` for multiple frames) |
| GET | `/dicom-web/studies/{study}/thumbnail` | WADO-RS: thumbnail of the study's representative image (default `128x128` aspect-fit) |
| GET | `/dicom-web/studies/{study}/series/{series}/thumbnail` | WADO-RS: thumbnail of the series' representative image |
| GET | `/dicom-web/studies/{study}/series/{series}/instances/{instance}/thumbnail` | WADO-RS: thumbnail of one instance's representative frame |
| GET | `/dicom-web/studies/{study}/series/{series}/instances/{instance}/frames/{list}/thumbnail` | WADO-RS: thumbnail of a single frame |

Examples of `/rendered`, `/thumbnail`, and on-demand frame transcoding:

```sh
# Rendered PNG with explicit VOI window and 512x512 viewport
curl -H 'Accept: image/png' \
  'http://127.0.0.1:8080/dicom-web/studies/{study}/series/{series}/instances/{instance}/frames/1/rendered?window=40,400&viewport=512,512' \
  -o frame1.png

# Series thumbnail (JPEG, default 128x128 aspect-fit, quality 85)
curl -H 'Accept: image/jpeg' \
  'http://127.0.0.1:8080/dicom-web/studies/{study}/series/{series}/thumbnail?quality=85' \
  -o thumb.jpg

# On-demand frame transcode to Lossy HTJ2K (1.2.840.10008.1.2.4.203) or RLE Lossless
curl -H 'Accept: image/jphc; transfer-syntax=1.2.840.10008.1.2.4.203' \
  'http://127.0.0.1:8080/dicom-web/studies/{study}/series/{series}/instances/{instance}/frames/1' \
  -o frame1.j2c
```

The `/dicom-web` GET routes follow PS3.18. Media types, matching keys,
status codes and every deviation are listed in
[docs/CONFORMANCE.md](docs/CONFORMANCE.md#dicomweb-read). By default
(`[auth] enabled = false`) they have no authentication: anyone who can reach
the HTTP port can read patient data. Enable `[auth]` (OIDC/JWT + RBAC), keep
`[http] addr` on loopback (the default), or put the server behind a reverse
proxy that authenticates. `[dicomweb] enabled = false` turns them off (STOW-RS
stays). `[dicomweb] max_results` (default 1000) is the QIDO-RS `limit` default
and maximum. Retrieve URLs and `BulkDataURI`s start with `[http] public_url`
when it is set (for example `https://example.org/pacs` behind a reverse proxy),
otherwise with `http://<Host header>`.

When `[auth] enabled = true`, Bearer authentication (OIDC/JWT `RS256`/`ES256`
via JWKS, `HS256` shared secret, or `[[auth.static_tokens]]`) replaces legacy
`[http] stow_token` and enforces `reader`, `writer`, and `admin` roles across
every non-public route (the WebSocket stream route accepts `?access_token=` for
browser clients). When `[auth]` is disabled, setting `[http] stow_token`
protects the four ingest POST endpoints with `Authorization: Bearer <token>`.
Ingest endpoints never have CORS headers, so web pages on other origins cannot
upload. The read endpoints send CORS headers only for the origins in
`[http] cors_allowed_origins` (empty by default: no CORS), and the WebSocket
stream refuses other cross-origin pages with 403. The test console is
same-origin and attaches any token saved in its bearer-token box to upload,
metrics, series, and WebSocket requests.

Every request must carry an allowed `Host` header, or it gets 421 Misdirected
Request. This blocks DNS rebinding. By default the allowed hosts are
`localhost`, `127.0.0.1`, `[::1]` and the host of `[http] addr`. To reach the
server by another name (for example when binding `0.0.0.0`), list it in
`[http] allowed_hosts`.

Archive uploads can be turned off with `[archives] enabled = false` (both
routes then return 404). Limits are in the `[archives]` section of
[`slicestream.example.toml`](slicestream.example.toml).

### Object storage and study stability

Blobs default to the local filesystem under `[storage] root`, and can also be
stored in S3, GCS, Azure, or memory (`object_store`) with a bounded local LRU
disk cache (`index.sqlite` and `LOCK` always remain local under `root`):

```toml
[storage]
backend = "s3"

[storage.object_store]
bucket = "my-dicom-bucket"
prefix = "pacs"
region = "us-east-1"

[storage.cache]
enabled = true
max_bytes = 10737418240  # 10 GiB
```

Study stability detection marks a study stable once no new or replaced instance
arrives for `stable_age_secs` (duplicates do not reset stability), and emits
`study_stable` events on `GET /api/events/studies`:

```toml
[stability]
enabled = true
stable_age_secs = 60
check_interval_secs = 5
```

See [docs/CONFORMANCE.md](docs/CONFORMANCE.md#object-storage-and-tiered-cache)
for key layout, multipart streaming, cache behavior, and stability rules.

### Production controls, scaling, and performance (M6, M7, M8, Track 1)

- **Authentication & RBAC (`[auth]`):** OIDC/JWT (`RS256`, `ES256`, `HS256`)
  and static bearer tokens (`[[auth.static_tokens]]`) with `reader`, `writer`,
  and `admin` roles; disabled by default (`enabled = false`).
- **Audit logging (`[audit]`):** non-blocking IHE ATNA XML (`RFC 3881` /
  `PS3.15`) or JSONL audit trail to `file`, `stdout`, `syslog_udp`, or
  `syslog_tcp`.
- **Prometheus & Helm (`[metrics]`, `Dockerfile`, `deploy/helm/slicestream`):**
  route-templated HTTP latency/counters, cache, ingest, compression, and
  webhook metrics at `GET /metrics`; non-root distroless Docker image (~97 MB)
  and Helm chart supporting both single-replica `StatefulSet` and multi-replica
  stateless `Deployment` + `HorizontalPodAutoscaler` modes (see
  [`deploy/README.md`](deploy/README.md)).
- **Extended codecs & verified compression (M7, `[compression]`):** pure-Rust
  Deflated Explicit VR LE (`.99`), JPEG Lossless Process 14 / SV1 (`.57`/`.70`),
  and JPEG 2000 Part 1 Lossless / Irreversible (`.90`/`.91`) alongside HTJ2K,
  JPEG-LS, RLE, and JPEG Baseline, with optional per-modality verified
  compression policies (round-trip bit-exact checks and adaptive PSNR
  guardrails).
- **PostgreSQL multi-writer scaling (M8, `[storage.index]`):** set
  `[storage.index] backend = "postgres"` (with `SLICESTREAM_DATABASE_URL` or
  `url`) paired with `s3`, `gcs`, or `azure` object storage to run multiple
  active-active replicas without `<root>/LOCK`, using `FOR UPDATE SKIP LOCKED`
  for background workers and PostgreSQL `LISTEN/NOTIFY` (`slicestream_events`)
  for cross-replica cache invalidation and SSE fan-out.
- **Storage durability & performance architecture (Track 1):** configurable
  `[storage] durability = "strict"` (per-blob `fsync` + SQLite `SYNCHRONOUS =
  FULL`, default) or `"relaxed"` (SQLite WAL `SYNCHRONOUS = NORMAL` for higher
  ingest throughput where OS crash durability suffices), content-addressed
  in-memory `[frame_cache]` (256 MiB default), sharded `InstanceLookupCache`
  for lock-free WADO-RS metadata/frame-table hits, `TCP_NODELAY` +
  `TCP_NOTSENT_LOWAT` socket tuning, and opt-in `?flow=credit` WebSocket
  pacing.

### Extensible plugins (`[[plugins]]`)

Register out-of-process HTTP/sidecar plugins (in any language, keeping the
distroless server image lean) or in-process Rust `Plugin` trait
implementations:

```toml
[[plugins]]
name = "ai-triage"
kind = "http"
url = "http://127.0.0.1:9100"
hooks = ["instance.stored", "study.stable", "route.decide", "http"]
secret = "plgsec_..."
timeout_secs = 5
fail_open = true
```

Configured hooks send HMAC-SHA256-signed (`X-Slicestream-Signature`) JSON
callbacks to `{url}/hooks/{instance-stored,study-stable,route-decide}`, and
`ANY /api/plugins/{name}/{*path}` proxies authenticated requests (under
`[auth]`, stripping raw `Authorization` headers and attaching
`X-Slicestream-Subject` / `X-Slicestream-Roles`) to `{url}/http/{path}`.
`GET /api/plugins` lists loaded plugins, active hooks, and execution counters
without exposing URLs or secrets.

## Integrations

### Cornerstone3D loader and `useSlicestream`

[`packages/cornerstone`](packages/cornerstone/README.md) publishes
`@slicestream/cornerstone-loader`, a zero-dependency Cornerstone3D image loader
and React hook for the `SLS1` WebSocket protocol ([docs/PROTOCOL.md](docs/PROTOCOL.md)):

```js
import React from "react";
import { imageLoader } from "@cornerstonejs/core";
import {
  registerSlicestreamLoader,
  bindStackNewImage,
  createUseSlicestream,
} from "@slicestream/cornerstone-loader";

const loader = registerSlicestreamLoader(imageLoader, {
  baseUrl: "http://127.0.0.1:8080",
  maxCacheSlices: 256,
  progressive: false, // or true with an htj2kDecoder for progressive HTJ2K
});
const useSlicestream = createUseSlicestream(React);

// Bind viewport STACK_NEW_IMAGE events (or use useSlicestream in React):
const unbind = bindStackNewImage(viewportElement, loader);
```

Image IDs use either `slicestream://host:port/series/<uid>/slice/<index>` or the
relative form `slicestream:<uid>/<index>`.

### OpenAPI and TypeScript / Go / Python clients

- **OpenAPI 3.1.0:** served live at `GET /openapi.json` and checked in at
  [`docs/openapi.json`](docs/openapi.json).
- **TypeScript (`@slicestream/client`):** zero-dependency ESM/TypeScript client in
  [`clients/typescript`](clients/typescript/README.md) (`SlicestreamClient`,
  `SlicestreamHttpError`) wrapping `/api/*` and DICOMweb (QIDO-RS, WADO-RS,
  STOW-RS).
- **Go (`github.com/mohit-sankhla2002/slicestream/clients/go/slicestream`):**
  stdlib-only Go client in [`clients/go`](clients/go/README.md)
  (`slicestream.NewClient`, `ListSeries`, `GetFrame`, `ListStudies`,
  `QIDOStudies`, `WADORendered`).
- **Python (`slicestream`):** zero-dependency Python 3.10+ package in
  [`bindings/python`](bindings/python/README.md) providing both
  `SlicestreamClient` (stdlib `urllib.request` HTTP/DICOMweb client) and
  `Series` / `version` (`ctypes` bindings to `libslicestream_ffi`).

### C ABI (`slicestream-ffi`)

[`crates/slicestream-ffi`](crates/slicestream-ffi/include/slicestream.h) builds
`cdylib`, `staticlib`, and `rlib` targets with a C header at
`crates/slicestream-ffi/include/slicestream.h`:

- `slicestream_series_open` / `slicestream_series_free` — open a directory as an
  opaque `SlicestreamSeries *` handle.
- `slicestream_series_slice_count` / `slicestream_series_summary_json` — inspect
  slice count and series metadata JSON.
- `slicestream_series_read_frame` — read raw/encapsulated frame bytes and
  `FrameInfo` JSON.
- `slicestream_render_frame` — decode and rasterize a slice to JPEG or PNG with
  optional VOI windowing and `max_dim` scaling.
- `slicestream_transcode_frame` — transcode a slice to Explicit VR LE, RLE
  Lossless, JPEG Baseline, JPEG Lossless (`.57`/`.70`), JPEG-LS
  Lossless/Near-Lossless (`.80`/`.81`), JPEG 2000 Part 1 Lossless/Lossy
  (`.90`/`.91`), or HTJ2K Lossless/Lossy (`.202`/`.203`).

### Outbound webhooks

Configure `[webhooks]` in `slicestream.toml` to deliver signed JSON `POST`
events for `instance.stored` and `study.stable`:

```toml
[webhooks]
enabled = true

[[webhooks.endpoints]]
url = "https://hooks.example.org/dicom"
events = ["instance.stored", "study.stable"]
secret = "whsec_..."
timeout_secs = 10
max_retries = 3

[webhooks.endpoints.headers]
X-Api-Key = "token-123"
```

Deliveries carry `X-Slicestream-Event`, `X-Slicestream-Delivery`, and
`X-Slicestream-Signature` (`sha256=<hex>` HMAC-SHA256 of the raw body), use a
256-item queue per endpoint with exponential backoff on transport/429/5xx
failures, and bypass proxy env vars for loopback URLs. See
[docs/CONFORMANCE.md](docs/CONFORMANCE.md#outbound-webhooks) for full details.

## Use with OHIF

slicestream is a standard DICOMweb server, so [OHIF](https://ohif.org) v3 uses
it through its built-in `dicomweb` data source. No plugin and no
slicestream-specific option is needed. Add this entry to `dataSources` in
OHIF's `app-config.js`, and set `defaultDataSourceName: 'slicestream'`:

```js
{
  namespace: '@ohif/extension-default.dataSourcesModule.dicomweb',
  sourceName: 'slicestream',
  configuration: {
    friendlyName: 'slicestream',
    name: 'slicestream',
    qidoRoot: 'http://localhost:8080/dicom-web',
    wadoRoot: 'http://localhost:8080/dicom-web',
    wadoUriRoot: 'http://localhost:8080/dicom-web',
    imageRendering: 'wadors',
    thumbnailRendering: 'wadors',
    enableStudyLazyLoad: true,
    supportsFuzzyMatching: false,
    supportsWildcard: true,
    qidoSupportsIncludeField: true,
    staticWado: false,
    bulkDataURI: { enabled: true },
    omitQuotationForMultipartRequest: true,
  },
}
```

OHIF runs on another origin (for example `http://localhost:3000`), so allow it
in the server's configuration:

```toml
[http]
cors_allowed_origins = ["http://localhost:3000"]
```

The study list, its filters (patient name, MRN, accession, date range,
modality, description), thumbnails and scrolling work. This was checked with
the `ohif/app:v3.13.14` Docker image, also with
`omitQuotationForMultipartRequest: false` and with
`singlepart: 'bulkdata,video'`. Remember that `[auth]` is disabled by default;
enable `[auth]` or bind to loopback / authenticate at a reverse proxy (see
[SECURITY.md](SECURITY.md)).

![OHIF showing the synthetic phantom from slicestream](docs/images/ohif.png)

### Slow links: progressive HTJ2K

For viewing over a slow connection, slicestream keeps a lossless HTJ2K copy
of each eligible instance (native, monochrome, 8 or 16 bit) next to the
original, and serves its frames as `image/jphc` (streamed, or by HTTP
`Range`), so a viewer shows a low-resolution image from the first bytes and
sharpens it.
Originals are never changed, and a copy is served only after it decodes to
exactly the original pixels. Settings, with their defaults, are in the
`[htj2k]` section of `slicestream.example.toml`:

```toml
[htj2k]
mode = "background"          # background | on-demand (copy requested instances) | off
workers = 0                  # 0 = half the cores, at least 1
preview_size = 256           # long side of the first preview, in pixels
preview_ahead = 32           # slices whose preview goes before any final stage
prefer_for_wildcard = false  # true: */* and transfer-syntax=* get HTJ2K too
```

The rules for what is served, and `Range`, are in
[docs/CONFORMANCE.md](docs/CONFORMANCE.md). The WebSocket stream has an
opt-in progressive mode (`?progressive=htj2k`), described in
[docs/PROTOCOL.md](docs/PROTOCOL.md).

A second OHIF data source entry for this setup asks for the HTJ2K copy and
has Cornerstone decode each frame while it streams in, so a lower-resolution
preview shows first and then the exact image. Add it to `dataSources` and
make it the default (`defaultDataSourceName: 'slicestream-slow'`): OHIF
reads `acceptHeader` and `stackRetrieveOptions` from the active data source
when the viewer starts, and in testing, picking the entry with
`?datasources=` in the URL still sent the default entry's `Accept`.

```js
{
  namespace: '@ohif/extension-default.dataSourcesModule.dicomweb',
  sourceName: 'slicestream-slow',
  configuration: {
    friendlyName: 'slicestream (slow links)',
    name: 'slicestream-slow',
    qidoRoot: 'http://localhost:8080/dicom-web',
    wadoRoot: 'http://localhost:8080/dicom-web',
    wadoUriRoot: 'http://localhost:8080/dicom-web',
    imageRendering: 'wadors',
    thumbnailRendering: 'wadors',
    enableStudyLazyLoad: true,
    supportsFuzzyMatching: false,
    supportsWildcard: true,
    qidoSupportsIncludeField: true,
    staticWado: false,
    bulkDataURI: { enabled: true },
    omitQuotationForMultipartRequest: true,
    // Frames: the HTJ2K copy, or the stored frame for an instance without one.
    acceptHeader: [
      'multipart/related; type="image/jphc"; transfer-syntax=1.2.840.10008.1.2.4.202, ' +
        'multipart/related; type="application/octet-stream"; transfer-syntax=*',
    ],
    // Stack viewports: decode the partial frame every 16 KiB, at most one
    // resolution level down (256 x 256 for a 512 x 512 CT).
    stackRetrieveOptions: {
      retrieveOptions: { single: { streaming: true, decodeLevel: 1, minChunkSize: 16384 } },
    },
  },
}
```

`acceptHeader` is the Accept header OHIF sends for frames (through
Cornerstone's `beforeSend`); `stackRetrieveOptions` is merged into the
retrieve configuration OHIF gives Cornerstone for stack viewports.
`minChunkSize` defaults to 128 KiB, which is most of a lossless CT frame,
so without it no preview would show. This was checked with the
`ohif/app:v3.13.14` image (Cornerstone 5.6.8) through a simulated 10 Mbit/s,
80 ms link: the frames came back as `image/jphc`, the final pixels in
Cornerstone's cache equalled the stored ones, and there were no console
errors. On a real CT series a preview was drawn before the full image every
time; the phantom's frames are so small (about 25 KB) that they sometimes
arrive whole before a preview is drawn. The phantom's first image was drawn
about 0.27 s after its frame was requested, against about 0.55 s with the
M1 entry (the one in "Use with OHIF" above). The stream's numbers are in
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) (M4).

The other keys are those of the M1 entry. Its
`omitQuotationForMultipartRequest: false` and `singlepart` variants were
not tested with this entry.

Byte ranges instead of streaming also work, with one catch. Cornerstone
5.6.8 sends range requests with a fixed
`Accept: multipart/related; type=application/octet-stream; transfer-syntax=*`
(they bypass `beforeSend`, so `acceptHeader` does not apply), and the server
answers that with HTJ2K only when `[htj2k] prefer_for_wildcard = true`. With
that set, these retrieve stages fetch the first 64 KiB of each frame and
then the rest:

```js
stackRetrieveOptions: {
  stages: [
    { id: 'lossySequential', retrieveType: 'singleFast' },
    { id: 'finalSequential', retrieveType: 'singleFinal' },
  ],
  retrieveOptions: {
    singleFast: { rangeIndex: 0, chunkSize: 65536, decodeLevel: 1 },
    singleFinal: { rangeIndex: -1 },
  },
},
```

To try it without patient data, store the phantom and a synthetic RLE
multi-frame instance, then serve with a `slicestream.toml` that holds the
`cors_allowed_origins` line above:

```sh
cargo run -p slicestream-core --example make_phantom -- data/phantom 120
cargo run -p slicestream-core --example make_rle_multiframe -- data/rle 16
cargo run -p slicestream-server -- import data/phantom
cargo run -p slicestream-server -- import data/rle
cargo run -p slicestream-server -- --config slicestream.toml serve
```

## RAR and the UnRAR licence

RAR reading uses the bundled UnRAR library (through the `unrar_sys` crate).
Its licence is the "UnRAR freeware" licence by Alexander Roshal. It is free to
use, but it is not OSI-approved. It says UnRAR source code may be used in any
software to handle RAR archives free of charge, but it may not be used to
develop a RAR-compatible archiver or to re-create the RAR compression
algorithm. If you redistribute it, keep the full licence text
(`license.txt` in `unrar_sys`).

The `rar` cargo feature is on by default. To build without it:

```sh
cargo build --no-default-features
```

Without it, RAR entries fail with "RAR support not built in". Everything else
works the same.

## DIMSE

The DIMSE SCP listens on `0.0.0.0:11112` with AE title `SLICESTREAM`
(`[dimse]` in the config). It handles C-ECHO, C-STORE, and Query/Retrieve
(Patient Root and Study Root C-FIND, C-MOVE, and C-GET).
`allowed_peers` limits which calling AE titles may connect,
`query_retrieve_enabled` toggles Q/R (default `true`), `max_find_results` caps
C-FIND responses (default `1000`), and `[[dimse.move_destinations]]` maps C-MOVE
destination AE titles (`ae_title`) to `addr` (`host:port`).
Set `enabled = false` to turn the SCP off.
`scripts/interop-dcmtk.sh` runs DCMTK interoperability checks against the SCP
(see [docs/CONFORMANCE.md](docs/CONFORMANCE.md) for the conformance statement).

## Project layout

```
crates/slicestream-core     transport-agnostic library (index, frames, scheduler, protocol)
crates/slicestream-store    ingest pipeline, blob store, SQLite/PostgreSQL index and instance scan
crates/slicestream-dicomweb QIDO-RS/WADO-RS query parsing, Accept negotiation, multipart writer
crates/slicestream-archive  archive walking (ZIP/7z/RAR/tar/gzip), NIfTI header parsing
crates/slicestream-codec    HTJ2K (openjph-core), J2K Part 1 (.90/.91), JPEG Lossless (.57/.70), Deflated (.99), JPEG-LS (.80/.81), RLE, JPEG Baseline, transcoding, PNG/JPEG rendering
crates/slicestream-wasm     in-browser WASM HTJ2K decoder and grayscale windowing (openjph-core)
crates/slicestream-dimse    DIMSE C-ECHO / C-STORE / C-FIND / C-MOVE / C-GET SCP
crates/slicestream-ffi      C ABI bindings and include/slicestream.h header
crates/slicestream-server   reference HTTP + WebSocket server (axum/tokio), auth/audit/metrics, plugins
deploy/                     distroless deployment docs and Kubernetes Helm chart (StatefulSet & Deployment+HPA)
packages/cornerstone        @slicestream/cornerstone-loader (WS image loader + React hook)
clients/typescript          @slicestream/client (zero-dependency TypeScript/ESM client)
clients/go                  Go stdlib HTTP & DICOMweb client
bindings/python             Python ctypes FFI bindings and HTTP/DICOMweb client
slicestream.example.toml    configuration with every default
web/                        browser test console (upload, metrics, series, progressive WASM viewer)
docs/ARCHITECTURE.md        target architecture and roadmap
docs/PROTOCOL.md            language-neutral wire protocol spec
docs/CONFORMANCE.md         DICOM conformance: DIMSE, STOW-RS, DICOMweb read, webhooks
docs/openapi.json           OpenAPI 3.1.0 specification (served at GET /openapi.json)
scripts/                    interop checks (DCMTK, dicomweb-client) and a benchmark
```

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). **Never attach real patient data
(PHI) to issues or pull requests.** Use the phantom generator or public
anonymized datasets such as [TCIA](https://www.cancerimagingarchive.net/).

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
