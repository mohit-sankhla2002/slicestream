# Architecture and roadmap

Goal: a PACS-grade DICOM server in the spirit of Orthanc, with streaming
performance as the main feature. It must work with Cornerstone3D/OHIF in React
without custom code, and with backends written in any language.

## Design principles

1. **Standards first, fast path second.** Every feature is reachable through
   standard DICOMweb (QIDO-RS, WADO-RS, STOW-RS) and DIMSE. Any viewer or
   backend therefore works with no custom code. The scroll-aware WebSocket
   stream is an *optional* speed-up on top.
2. **Language-neutral contracts.** The HTTP API has an OpenAPI spec. The wire
   protocol has a written spec ([PROTOCOL.md](PROTOCOL.md)). The core can be
   embedded through a C ABI. No consumer has to use Rust.
3. **Pluggable everything.** Storage, index database, codecs and auth sit behind
   traits, like Orthanc plugins, but with compile-time safety.
4. **Bytes never copied twice.** Index byte offsets at ingest time. Then serve
   frames with `pread`, mmap or object-store range reads.

## Comparison with Orthanc

| Area | Orthanc | slicestream target |
|---|---|---|
| Language / safety | C++ | Rust (memory-safe parser and network code) |
| Concurrency | Thread pool | Async (tokio); 10k+ concurrent streams |
| DICOMweb | Plugin | Built in, including frame-level WADO-RS and byte ranges |
| Progressive HTJ2K | No | Yes: lossless RPCL copies of stored instances, streamed progressively |
| Scroll-aware prefetch | No | Yes: server-side scheduler driven by the viewer cursor |
| Storage | Filesystem, DB plugins | Filesystem, S3/GCS/Azure (`object_store`), tiered cache |
| Index | SQLite / PostgreSQL | SQLite (embedded) / PostgreSQL |
| Extensibility | C plugins, Lua, Python | Rust traits, WASM plugins, webhooks |
| Bindings | REST only | REST, C ABI, Python, Node |

## Target crate layout

```
slicestream-core       index, frame extraction, scheduler, protocol      (exists)
slicestream-server     axum binary: wires everything together             (exists)
slicestream-archive    ZIP/7z/RAR/tar/gzip walker, NIfTI header            (exists)
slicestream-store      ingest, blob store, SQLite index, scan           (exists; filesystem, object_store S3/GCS/Azure/memory, tiered local cache)
slicestream-index      Index trait: SQLite (sqlx), PostgreSQL              planned
slicestream-dicomweb   QIDO-RS parsing, Accept negotiation, multipart      (exists)
slicestream-dimse      C-ECHO/C-STORE/C-FIND/C-MOVE/C-GET SCP              (exists)
slicestream-codec      lossless/lossy HTJ2K, JPEG 2000 Part 1 (.90/.91), JPEG-LS (.80/.81), JPEG Lossless (.57/.70), RLE Lossless, JPEG Baseline, PALETTE COLOR/YBR_*, verified compression profiles, /rendered PNG/JPEG (exists; JPEG XL future)
slicestream-wasm       in-browser WASM HTJ2K decoder via vendored openjph-core (exists)
slicestream-ffi        C ABI + include/slicestream.h                     (exists)
bindings/python        ctypes FFI bindings + HTTP/DICOMweb client          (exists)
packages/cornerstone   npm: @slicestream/cornerstone-loader (WS + React)   (exists)
clients/typescript     npm: @slicestream/client (HTTP + DICOMweb)          (exists)
clients/go             Go stdlib HTTP + DICOMweb client                    (exists)
docs/openapi.json      OpenAPI 3.1.0 spec (served at GET /openapi.json)    (exists)
```

## Integration with Cornerstone3D in React

Two levels, so teams can adopt step by step:

1. **No custom code.** Point `@cornerstonejs/dicom-image-loader` (or OHIF's
   DICOMweb data source) at `/dicom-web`. Standard `wadors:` image IDs work.
   The README has a tested OHIF data source entry.
   For slow links, the server serves lossless HTJ2K copies of eligible
   frames (`image/jphc`, `transfer-syntax=1.2.840.10008.1.2.4.202`), whole
   or by HTTP byte range. Cornerstone decodes them progressively as they
   stream in; see the README for the tested OHIF "slow links" entry.
2. **Fast path.** Install `@slicestream/cornerstone-loader`. It registers a
   `slicestream:` image loader scheme. It opens one WebSocket per series and
   reports the viewport's current image index (from the `STACK_NEW_IMAGE`
   event) as the cursor. It resolves Cornerstone image-load promises from the
   frame cache. A `useSlicestream(seriesUid)` React hook (created via
   `createUseSlicestream(React)`) wraps this.

## Integration with backends in other languages

- **As a service:** run the binary or the Docker image, then call DICOMweb or
  REST from any language. The OpenAPI 3.1.0 spec is served at
  `GET /openapi.json` (and checked in at `docs/openapi.json`), alongside
  zero-dependency TypeScript (`clients/typescript`), Go (`clients/go`), and
  Python (`bindings/python`) clients (Java planned).
- **As a sidecar:** your app server keeps auth and business logic. slicestream
  handles DICOM. A JWT/OIDC verifier (`[auth]`) plus webhooks (`[webhooks]`)
  keep the two in sync.
- **Embedded:** load `libslicestream_ffi` through the C ABI
  (`crates/slicestream-ffi` and `include/slicestream.h`), or use the Python
  package (`bindings/python`), to index series or read, render, and transcode
  frames in-process.
- **Events:** outbound HMAC-SHA256 webhooks (`[webhooks]`) for
  `instance.stored` and `study.stable`, plus `GET /api/events/studies` SSE
  (and an optional NATS/Kafka sink in the future).

## Roadmap

**M0 — Streaming core (done).** Folder index, frame extraction, scheduler,
WebSocket stream, console viewer, CI.

**M1 — Standard DICOMweb read path (done).** QIDO-RS (studies, series,
instances), WADO-RS instances, metadata, frames and bulk data, as
`multipart/related` or single part. OHIF v3.13 works with its stock DICOMweb
data source. A byte-offset index is built at ingest, so frames and bulk data
are served with `pread`; the WebSocket stream and `/api/series` frames use it
too. Stores from before M1 are indexed in the background.

**M2 — Storage and ingest (done).** STOW-RS, SQLite index, de-duplication, and
an `import` command are done, along with archive and NIfTI ingest (ZIP, 7z,
RAR, tar and gzip files, nested, through `POST /api/archives`, the console, and
`import`). Blob storage supports both the local filesystem and `object_store`
backends (S3, GCS, Azure, and in-memory) with a bounded LRU local disk cache.
Study "stable" detection tracks `stable_at` after a quiet window, broadcasts
`StudyStableEvent`, and exposes `GET /api/studies`, `GET /api/studies/{uid}`,
and the `GET /api/events/studies` SSE stream.

**M3 — DIMSE (done).** C-ECHO, C-STORE, C-FIND, C-MOVE, and C-GET SCPs are
done through `dicom-ul`, so modalities and other PACS can push to, query, and
retrieve from the server (Patient Root and Study Root models, SCP/SCU role
selection for C-GET, and configured C-MOVE destinations).

**M4 — Progressive codecs (done).**
Part 1: lossless progressive HTJ2K copies (RPCL, `1.2.840.10008.1.2.4.202`,
verified sample by sample, made in the background or on demand, never at
ingest), a progressive WebSocket stream with an acknowledgement window
(`?progressive=htj2k`, see [PROTOCOL.md](PROTOCOL.md)), and WADO-RS frames as
HTJ2K with HTTP `Range`.
Part 2: on-demand WADO-RS frame transcoding across Explicit VR Little Endian
(`1.2.840.10008.1.2.1`), RLE Lossless (`1.2.840.10008.1.2.5`), JPEG Baseline
(`1.2.840.10008.1.2.4.50`), JPEG-LS Lossless (`1.2.840.10008.1.2.4.80`),
JPEG-LS Near-Lossless (`1.2.840.10008.1.2.4.81`), HTJ2K Lossless RPCL
(`1.2.840.10008.1.2.4.202`), and HTJ2K Lossy (`1.2.840.10008.1.2.4.203`);
WADO-RS `/rendered` and `/thumbnail` rasterization (`image/png` and
`image/jpeg` with Modality/VOI windowing and viewport scaling/cropping across
native, RLE, JPEG, JPEG-LS `.80`/`.81`, and HTJ2K sources); and
`slicestream-wasm` for progressive in-browser HTJ2K decoding and grayscale
windowing in the console viewer.

Slow-link benchmark (`scripts/bench-slowlink.sh` on the 181-slice
512 x 512 16-bit phantom; 10 Mbit/s, 80 ms round trip, 4 MiB proxy buffer
per direction; release build, Intel Core i7-11850H laptop, Linux; one run):
first image 626 ms as stored, 238 ms progressive; every slice lossless
76.2 s as stored, 4.0 s progressive (5.2 %); after a cursor jump to slice 0
at 1 s, its first image after 4,665 ms as stored, 197 ms progressive. The
phantom compresses about 20:1 losslessly, real CT about 3:1, so on real CT
the lossless total shrinks less. In OHIF on the same link, the "slow links"
entry drew the phantom's first image about 0.27 s after its frame request
against about 0.55 s with the M1 entry (a preview first when one is drawn:
small phantom frames sometimes arrive whole before it is).

The encoder is `openjph-core` 0.1.0, a pure Rust port of OpenJPH. It is
vendored in `vendor/openjph-core` and wired in with `[patch.crates-io]`. Three
patches (resolution boundaries, a packet-header termination fix, and Patch #3
for `restrict_input_resolution` native skipped-resolution IDWT and truncated
RPCL prefix support) are described in `vendor/openjph-core/PATCHES.md`. The
packet-header fix is proposed upstream as knopkem/openjph-rs#3; the resolution
boundaries and skipped-resolution IDWT patches are not proposed yet. The build
needs no C or C++ toolchain.

**M5 — Integrations (done).** `@slicestream/cornerstone-loader` and its
`useSlicestream` React hook (`createUseSlicestream(React)` in
`packages/cornerstone`), an OpenAPI 3.1.0 specification (`GET /openapi.json`
and static `docs/openapi.json`), zero-dependency TypeScript
(`clients/typescript`) and Go (`clients/go`) clients, a C ABI crate
(`crates/slicestream-ffi` with `include/slicestream.h`), Python `ctypes`
bindings and HTTP/DICOMweb client (`bindings/python`), and outbound
HMAC-SHA256 webhooks (`[webhooks]`) for `instance.stored` and `study.stable`
events.

**M6 — Production (done).** Bearer authentication and RBAC (`[auth]`: OIDC/JWT
verification supporting RS256/ES256 via JWKS and HS256 shared secrets, plus
static API tokens with `reader`/`writer`/`admin` roles across HTTP, DICOMweb,
and WebSocket routes), ATNA audit logging (`[audit]`: RFC 3881 / DICOM PS3.15
Annex A.5 XML or JSONL to file, stdout, or UDP/TCP syslog), Prometheus text
exposition (`GET /metrics`, `[metrics]`), a content-addressed bounded LRU
in-memory frame cache (`[frame_cache]`), opt-in client-acknowledged credit flow
control (`?flow=credit`) on the plain WebSocket stream, a multi-stage distroless
`Dockerfile` and Kubernetes Helm chart in `deploy/helm/slicestream/`, and a PACS
benchmark harness (`scripts/bench-pacs.sh`, `docs/BENCHMARKS.md`).

**M7 — Full DICOM Codecs & Heavy Compression (done).** Pure-Rust JPEG 2000 Part 1
Lossless (`1.2.840.10008.1.2.4.90`) and Irreversible (`1.2.840.10008.1.2.4.91`)
encoding and decoding, JPEG Lossless Process 14 (`1.2.840.10008.1.2.4.57`) and
Selection Value 1 (`1.2.840.10008.1.2.4.70`) encoding and decoding, Deflated
Explicit VR Little Endian (`1.2.840.10008.1.2.1.99`) ingest, scanning, and
native frame serving, full photometric color conversion (`PALETTE COLOR`,
`YBR_FULL`, `YBR_FULL_422`, `YBR_ICT`, `YBR_RCT`, and planar RGB), on-demand
WADO-RS frame transcoding and `/rendered`/`/thumbnail` support across all of
these transfer syntaxes, and a verified frame compression policy (`[compression]`)
with bit-exact lossless round-trip checks, bounded-error JPEG-LS near-lossless,
adaptive PSNR-guarded lossy compression with optional lossless fallback,
per-modality profile overrides, and Prometheus compression counters.

**M8 — PostgreSQL Multi-Writer Horizontal Scaling (done).** Dual-backend index
(`[storage.index] backend = "sqlite" | "postgres"`) with embedded PostgreSQL
migrations (`migrations_pg/`), PostgreSQL-native QIDO-RS, DIMSE Q/R, HTJ2K copy
claims (`FOR UPDATE SKIP LOCKED`), and cluster-safe study stability sweeps
(`FOR UPDATE SKIP LOCKED` so each study transitions to stable exactly once).
Pairing `postgres` with an `object_store` blob backend (`s3`, `gcs`, `azure`, or
`memory`) enables lock-free multi-writer mode: `<root>/LOCK` is skipped,
startup `recover()` is scoped to each replica's local ephemeral `tmp/` spool,
and PostgreSQL `LISTEN/NOTIFY` (`slicestream_events`) invalidates `SeriesCatalog`
and `FrameCache` across sibling replicas while broadcasting remote `study_stable`
events to local SSE listeners without duplicating outbound webhooks.

## Known limits of the current scaffold

- Frames are read at offsets recorded at ingest. Instances stored before
  M1 have none until the background scan reaches them, and are read by
  parsing the whole file.
- JPIP Referenced Deflate (`1.2.840.10008.1.2.4.95`) and JPIP HTJ2K Referenced
  Deflate (`1.2.840.10008.1.2.4.205`) are not accepted for storage.
- `[auth]` provides OIDC/JWT and static-token RBAC across HTTP, DICOMweb, and
  WebSocket routes, but is disabled by default (`enabled = false`). Keep the
  server on loopback, enable `[auth]`, or run behind an authenticating proxy
  before exposing it beyond loopback.
- Instances are sent as stored. Frames support cached lossless HTJ2K copies
  (eligible native monochrome 8/16-bit frames) as well as on-demand
  transcoding to Explicit VR Little Endian (`1.2.840.10008.1.2.1`), RLE
  Lossless (`1.2.840.10008.1.2.5`), JPEG Baseline (`1.2.840.10008.1.2.4.50`),
  JPEG Lossless Process 14 (`1.2.840.10008.1.2.4.57`), JPEG Lossless SV1
  (`1.2.840.10008.1.2.4.70`), JPEG-LS Lossless (`1.2.840.10008.1.2.4.80`),
  JPEG-LS Near-Lossless (`1.2.840.10008.1.2.4.81`), JPEG 2000 Part 1 Lossless
  (`1.2.840.10008.1.2.4.90`), JPEG 2000 Part 1 Irreversible
  (`1.2.840.10008.1.2.4.91`), HTJ2K Lossless RPCL (`1.2.840.10008.1.2.4.202`),
  and HTJ2K Lossy (`1.2.840.10008.1.2.4.203`). WADO-RS `/rendered` and
  `/thumbnail` serve `image/jpeg` and `image/png` (plus `multipart/related`
  for multi-frame `/rendered`). JPEG XL transcoding/rendering and
  `application/dicom+xml` responses remain unimplemented. HTTP `Range` is
  supported only for single-frame HTJ2K answers from a copy.
- Each HTJ2K copy is a second file next to its original, so eligible
  instances take extra disk: about a third more for uncompressed CT in
  testing (3:1 lossless), up to about the size of the originals for noisy
  images. Set `[htj2k] mode = "off"` to make no copies. Copies already made
  stay on disk until their `derived_htj2k` rows are deleted with the server
  stopped; the next start then removes them (see CONFORMANCE.md).
- The plain stream (no `?progressive=htj2k`) defaults to unpaced delivery for
  backward compatibility, sending frames as fast as TCP accepts them so priority
  changes take effect only after socket and proxy buffers drain (4.7 s for a
  jump in the slow-link benchmark). Passing `?flow=credit` enables
  client-acknowledged credit pacing on the plain stream; the progressive stream
  (`?progressive=htj2k`) is always ack-paced (see PROTOCOL.md). Because acks
  come from the client, the window also covers a proxy's buffer.
- The console viewer renders native (uncompressed) grayscale frames and
  progressive HTJ2K (`1.2.840.10008.1.2.4.202`) via `slicestream-wasm`
  (`web/lib/htj2k_decoder.wasm`); other encapsulated transfer syntaxes and
  color frames are not decoded in the embedded viewer.
- Blob storage supports the local filesystem and `object_store` backends (S3,
  GCS, Azure, in-memory) with a bounded local LRU disk cache. By default
  (`[storage.index] backend = "sqlite"`), `index.sqlite` and `LOCK` are local
  to `[storage] root` and one process owns the storage root (`serve` and
  `import` take an exclusive lock on `<root>/LOCK`; use `import` only while
  the server is stopped, or ingest via STOW-RS, `POST /api/instances`, or
  C-STORE).
- For horizontal multi-replica scaling, pair `[storage.index] backend =
  "postgres"` with an `object_store` blob backend (`s3`, `gcs`, `azure`). In
  this mode `<root>/LOCK` is skipped, startup recovery only cleans each
  replica's local ephemeral `tmp/` directory, `FOR UPDATE SKIP LOCKED`
  coordinates background HTJ2K copies and study stability transitions so each
  study transitions once per cluster, and PostgreSQL `LISTEN/NOTIFY`
  propagates cache invalidation and SSE `study_stable` events across replicas.
  The series catalog is rebuilt from the index on demand.
