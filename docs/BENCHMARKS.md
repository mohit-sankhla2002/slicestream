# Benchmarks: SliceStream vs Orthanc vs dcm4chee

`scripts/bench-pacs.sh` measures the DICOMweb paths every PACS shares
(STOW-RS, QIDO-RS, WADO-RS) against one identical generated dataset, plus
SliceStream-only measurements (WebSocket stream, server RSS). It runs
SliceStream by itself by default and adds Orthanc and/or dcm4chee when their
DICOMweb endpoints are configured.

> [!IMPORTANT]
> Head-to-head Docker benchmarks for **SliceStream vs. Orthanc** (`linux/arm64`
> native, 4 vCPU / 4 GiB RAM per container, container-to-container Linux bridge)
> are recorded below, including DICOMweb, concurrent multi-client frame reads,
> WebSocket/HTJ2K streaming, and 1–32 worker concurrent study ZIP downloads.
> **dcm4chee numbers are not yet recorded**; use the reproduction commands below
> to add them. All results are from a local development machine and represent a
> reproducible baseline rather than a clinical SLA.

## Running

```sh
# CI-sized smoke (4 instances, 3 iterations, SliceStream only; < 2 min once built)
scripts/bench-pacs.sh --smoke

# SliceStream standalone, medium dataset
scripts/bench-pacs.sh --instances 64 --iterations 20

# Comparison mode
export ORTHANC_URL=http://127.0.0.1:8042/dicom-web            # ORTHANC_AUTH=user:pass optional
export DCM4CHEE_URL=http://127.0.0.1:8080/dcm4chee-arc/aets/DCM4CHEE/rs   # DCM4CHEE_AUTH / _TOKEN optional
scripts/bench-pacs.sh --targets slicestream,orthanc,dcm4chee --instances 64 --iterations 20

# Print docker commands for local Orthanc and dcm4chee-arc-light stacks
scripts/bench-pacs.sh --docker
```

Options: `--targets` (comma list, default `slicestream`), `--instances N`
(default 64), `--iterations N` timed requests per measurement (default 20),
`--warmup N` untimed requests first (default 2), `--batch N` instances per
STOW-RS request (default 16), `--ws-iterations N` (default 5), `--out DIR`
(default `target/bench-pacs/<timestamp>`), `--no-build` (reuse the binaries
in `target/release`). An external target whose `*_URL` is unset is skipped
with a message. HTTP Basic credentials come from `ORTHANC_AUTH` /
`DCM4CHEE_AUTH` (`user:pass`), Bearer tokens from `ORTHANC_TOKEN` /
`DCM4CHEE_TOKEN`.

Output: `<out>/<target>.json` per target (all percentiles, min/max/mean,
response sizes, errors, machine info) and a Markdown table on stdout. The
script exits non-zero when any request failed (in every mode, including
`--smoke`).

Requirements: Linux (`/proc`), `cargo`, `python3` (standard library only;
the driver is `scripts/bench-pacs.py`), `curl`; Node 22+ for the WebSocket
measurements (skipped without it).

### Starting Orthanc and dcm4chee with Docker

`scripts/bench-pacs.sh --docker` prints (and never runs) these commands:

```sh
docker run -d --rm --name bench-orthanc -p 127.0.0.1:8042:8042 \
  -e ORTHANC__AUTHENTICATION_ENABLED=false -e DICOM_WEB_PLUGIN_ENABLED=true \
  orthancteam/orthanc:latest
export ORTHANC_URL=http://127.0.0.1:8042/dicom-web

docker network create bench-dcm4chee
docker run -d --rm --network=bench-dcm4chee --name ldap dcm4che/slapd-dcm4chee:${SLAPD_TAG:-2.6.8-34.1}
docker run -d --rm --network=bench-dcm4chee --name db \
  -e POSTGRES_DB=pacsdb -e POSTGRES_USER=pacs -e POSTGRES_PASSWORD=pacs \
  dcm4che/postgres-dcm4chee:${POSTGRES_TAG:-17.4-34}
docker run -d --rm --network=bench-dcm4chee --name arc -p 127.0.0.1:8080:8080 \
  -e POSTGRES_DB=pacsdb -e POSTGRES_USER=pacs -e POSTGRES_PASSWORD=pacs \
  -e WILDFLY_CHOWN=/storage -e WILDFLY_WAIT_FOR="ldap:389 db:5432" \
  dcm4che/dcm4chee-arc-psql:5.34.1
until curl -sf --noproxy '*' http://127.0.0.1:8080/dcm4chee-arc/aets/DCM4CHEE/rs/studies?limit=1 >/dev/null; do sleep 5; done
export DCM4CHEE_URL=http://127.0.0.1:8080/dcm4chee-arc/aets/DCM4CHEE/rs
```

The image tags are defaults (`ORTHANC_IMAGE`, `DCM4CHEE_VERSION`,
`SLAPD_TAG`, `POSTGRES_TAG` override them); check the
[dcm4chee-arc-light Docker wiki](https://github.com/dcm4che/dcm4chee-arc-light/wiki/Running-on-Docker)
for the slapd/postgres tags that match an archive release. These setups use
container-internal storage, no TLS and no authentication: benchmark use only.

## Methodology

| Step | What is measured | Request |
|---|---|---|
| Dataset | `make_phantom` CT-like series, N instances of 512×512, 16-bit (12 stored), Explicit VR Little Endian, uncompressed (~0.5 MiB each) | — |
| STOW-RS ingest | wall time over all batches → instances/s and MiB/s of request body | `POST {root}/studies`, `multipart/related; type="application/dicom"`, `--batch` instances per request, streamed from disk with `Content-Length` |
| QIDO-RS | latency of the full response, p50/p95/p99 | `GET /studies?StudyInstanceUID=…`, `GET /studies/{st}/series`, `GET /studies/{st}/series/{se}/instances` (`application/dicom+json`) |
| WADO-RS metadata | same | `GET /studies/{st}/series/{se}/metadata` |
| WADO-RS frame | same; request *i* fetches instance *i mod N* | `GET …/instances/{sop}/frames/1`, `Accept: multipart/related; type="application/octet-stream"; transfer-syntax=*` |
| WADO-RS rendered | same | `GET …/instances/{sop}/frames/1/rendered`, `Accept: image/jpeg` |
| WebSocket (SliceStream only) | time to first whole frame and to all frames, plain (as stored) stream, measured by `scripts/slowlink-client.mjs` from socket open | `ws://…/api/series/{uid}/stream` |
| RSS (local SliceStream only) | `VmRSS` before STOW, after STOW, at the end, and `VmHWM` (peak) from `/proc/<pid>/status` | — |

Percentiles use the nearest-rank method over the timed iterations, so with
few iterations p95 and p99 are the maximum. Each latency is measured from
sending the request to reading the last body byte.

### Fairness notes

- **Same bytes for everyone.** One dataset is generated per script run and
  sent unchanged to every target. Its Study/Series/SOP Instance UIDs get a
  run-unique, same-length prefix (`bench-pacs.py prepare`), so a PACS that
  keeps data between runs never sees a duplicate and no DICOM length changes.
- **Same client.** One Python driver with one keep-alive HTTP/1.1 connection
  per measurement (a fresh connection per STOW-RS batch). `http.client` never
  consults `HTTP_PROXY`, and the script sets `NO_PROXY` for loopback, so a
  proxy in the environment cannot sit in the path.
- **Warmup.** `--warmup` untimed requests precede each timed loop; the
  WebSocket measurement discards its first run. Page cache, SQLite/PostgreSQL
  caches and JIT (dcm4chee's JVM) are therefore warm: these are hot-path
  numbers, not cold-start numbers.
- **Indexing.** After STOW-RS the driver polls QIDO-RS until every instance
  is visible (up to 60 s) before timing reads, since some archives index
  asynchronously. That wait is not part of the ingest figure.
- **Transfer syntax.** `transfer-syntax=*` lets each server return frames as
  stored (here uncompressed), so no server pays for transcoding. `/rendered`
  does decode, window and JPEG-encode on every server; JPEG quality and
  windowing defaults differ between servers, compare response sizes in the
  JSON.
- **Caching.** Repeated metadata/QIDO requests may hit server-side caches
  (Orthanc's metadata cache, SliceStream's frame cache); this is part of what
  is measured. Frame requests rotate over instances to limit single-object
  cache effects, but with small N every instance is cached after warmup.
- **Loopback.** All targets should run on the same host as the driver and be
  reached over loopback (Docker publishes on `127.0.0.1`). Docker adds a NAT
  hop that the natively run SliceStream does not have; run SliceStream in
  Docker too (see `Dockerfile`) for a strict comparison.
- **Configuration.** Defaults for every server: SliceStream with DIMSE off and
  a temporary storage root; Orthanc and dcm4chee as started above. RSS is only
  read for the locally started SliceStream; use `docker stats` for the others.
- **Not covered here.** Progressive HTJ2K streaming and cursor-jump latency
  over a throttled link are measured by `scripts/bench-slowlink.sh`; large
  series memory behaviour by `scripts/bench-dicomweb.sh`.

## Results

### Smoke baseline (SliceStream only)

Local development machine: 11th Gen Intel Core i7-11850H @ 2.50GHz, 16
logical CPUs (`nproc`), 31.0 GiB RAM, Linux 7.0.0-44-generic, Python 3.12.3,
Node v24.14.0. Release build (`cargo build --release --offline`) of the
working tree on 2026-12-18 while other M6 changes were in progress. Loopback.
Not a performance claim: 4 instances and 3 iterations are far too few for
stable percentiles.

`scripts/bench-pacs.sh --smoke --out /tmp/bench-pacs-smoke` (35 s wall time
including the incremental build), exact output:

```
== build (release, offline)
== dataset: 4 CT-like 512x512 16-bit instances (make_phantom)
   study 2.25.1797585163759000000000000000002, series 2.25.1797585163759000000000000000001
== slicestream at http://127.0.0.1:59425 (pid 174)
   [slicestream] STOW-RS 4 instances in 0.024 s
   [slicestream] qido_studies: p50 0.231 ms
   [slicestream] qido_series: p50 0.162 ms
   [slicestream] qido_instances: p50 0.234 ms
   [slicestream] wado_metadata: p50 0.305 ms
   [slicestream] wado_frame: p50 0.998 ms
   [slicestream] wado_rendered: p50 3.267 ms
   [slicestream] ws plain: TTFF p50 43.6 ms, full p50 46.2 ms

Dataset: 4 instances, 512x512 16-bit, STOW batch 4; 3 timed iterations after 1 warmup; latencies in ms (p50 / p95 / p99).

| Metric | slicestream |
|---|---|
| Instances (bytes) | 4 (2100214) |
| STOW-RS batch size | 4 |
| STOW-RS wall time (s) | 0.024 |
| STOW-RS instances/s | 166.78 |
| STOW-RS MiB/s | 83.53 |
| QIDO-RS studies p50/p95/p99 ms | 0.231 / 0.431 / 0.431 |
| QIDO-RS series p50/p95/p99 ms | 0.162 / 0.254 / 0.254 |
| QIDO-RS instances p50/p95/p99 ms | 0.234 / 0.238 / 0.238 |
| WADO-RS series metadata p50/p95/p99 ms | 0.305 / 0.483 / 0.483 |
| WADO-RS frame (octet-stream, ts=*) p50/p95/p99 ms | 0.998 / 1.067 / 1.067 |
| WADO-RS frame /rendered (JPEG) p50/p95/p99 ms | 3.267 / 3.41 / 3.41 |
| WS plain TTFF p50/p95/p99 ms | 43.6 / 43.8 / 43.8 |
| WS plain full series p50/p95/p99 ms | 46.2 / 47.8 / 47.8 |
| RSS before (MiB) | 17.5 |
| RSS after STOW (MiB) | 20.2 |
| RSS after all (MiB) | 25.5 |
| Peak RSS VmHWM (MiB) | 25.5 |
| Errors | 0 |

JSON results: /tmp/bench-pacs-smoke
```

The frame response was 524,443 bytes (the 524,288-byte frame plus multipart
framing). WebSocket times include the WebSocket handshake.

### Medium local baseline (SliceStream only)

Same local development machine as above (final M6 release build on 2026-12-18, loopback):

`scripts/bench-pacs.sh --instances 64 --iterations 20 --out /tmp/bench-pacs-medium`, exact output:

```
== build (release, offline)
== dataset: 64 CT-like 512x512 16-bit instances (make_phantom)
   study 2.25.1797586106373000000000000000002, series 2.25.1797586106373000000000000000001
== slicestream at http://127.0.0.1:44277 (pid 173)
   [slicestream] STOW-RS 64 instances in 0.227 s
   [slicestream] qido_studies: p50 0.122 ms
   [slicestream] qido_series: p50 0.11 ms
   [slicestream] qido_instances: p50 1.152 ms
   [slicestream] wado_metadata: p50 0.743 ms
   [slicestream] wado_frame: p50 0.889 ms
   [slicestream] wado_rendered: p50 2.903 ms
   [slicestream] ws plain: TTFF p50 32.9 ms, full p50 63.9 ms

Dataset: 64 instances, 512x512 16-bit, STOW batch 16; 20 timed iterations after 2 warmup; latencies in ms (p50 / p95 / p99).

| Metric | slicestream |
|---|---|
| Instances (bytes) | 64 (33603480) |
| STOW-RS batch size | 16 |
| STOW-RS wall time (s) | 0.2272 |
| STOW-RS instances/s | 281.66 |
| STOW-RS MiB/s | 141.06 |
| QIDO-RS studies p50/p95/p99 ms | 0.122 / 0.156 / 0.185 |
| QIDO-RS series p50/p95/p99 ms | 0.11 / 0.118 / 0.133 |
| QIDO-RS instances p50/p95/p99 ms | 1.152 / 1.222 / 1.266 |
| WADO-RS series metadata p50/p95/p99 ms | 0.743 / 0.875 / 0.896 |
| WADO-RS frame (octet-stream, ts=*) p50/p95/p99 ms | 0.889 / 1.069 / 1.071 |
| WADO-RS frame /rendered (JPEG) p50/p95/p99 ms | 2.903 / 3.017 / 3.066 |
| WS plain TTFF p50/p95/p99 ms | 32.9 / 33.5 / 33.5 |
| WS plain full series p50/p95/p99 ms | 63.9 / 64.6 / 64.6 |
| RSS before (MiB) | 17.9 |
| RSS after STOW (MiB) | 25.9 |
| RSS after all (MiB) | 59.9 |
| Peak RSS VmHWM (MiB) | 59.9 |
| Errors | 0 |

JSON results: /tmp/bench-pacs-medium
```

### SliceStream vs. Orthanc (Docker container-to-container, `linux/arm64`)

Recorded on 2026-12-27 on a quiet Apple Silicon macOS host running Docker
Desktop `29.10.2` (`linux/arm64` native for both images, zero emulation). Each
server container was capped at `--cpus=4 --memory=4g` with fresh container-local
storage and run sequentially (never concurrently). A `python:3.12-alpine` client
container ran on the same Docker bridge network to avoid macOS host-to-VM port
forwarding ceilings.

- **Dataset:** 64 × `512×512` 16-bit CT Explicit VR Little Endian Part-10 slices
  (`33.6 MB`, ~524 KiB/slice), STOW-RS batch size 16; 30 timed iterations after
  3 warmup iterations for read endpoints.
- **Images:** `orthancteam/orthanc:latest` (`DICOM_WEB_PLUGIN_ENABLED=true`,
  `ORTHANC__AUTHENTICATION_ENABLED=false`) vs. `slicestream:local` built from
  `Dockerfile` (commit `82da038`, Track 1 + M9–M12 + streaming ZIP export).

#### DICOMweb, Ingest, Concurrency, Streaming & Footprint

| Metric | Orthanc (`latest`) | SliceStream (`strict`, default) | SliceStream (`relaxed`) | SliceStream (`no-cache`) | SliceStream vs. Orthanc |
|---|---:|---:|---:|---:|---|
| **Docker image (disk / compressed)** | 1.58 GB / 400 MB | **102.7 MB / 24.4 MB** | 102.7 MB / 24.4 MB | 102.7 MB / 24.4 MB | **15.4× smaller** |
| **Cold startup to HTTP 200** | 352.4 ms | **155.8 ms** | **145.2 ms** | 173.4 ms | **2.3×–2.4× faster** |
| **Memory (idle → after load)** | 119.8 → 223.2 MiB | **9.9 → 53.5 MiB** | **5.1 → 47.8 MiB** | **4.8 → 19.6 MiB** | **4.2×–11.4× less RAM** |
| **STOW-RS ingest (64 inst, 32 MiB)** | 0.234 s (273.4 inst/s · 137.0 MiB/s) | **0.140 s (456.8 inst/s · 228.8 MiB/s)** | **0.111 s (574.7 inst/s · 287.9 MiB/s)** | **0.137 s (466.9 inst/s · 233.9 MiB/s)** | **1.67× (`strict`) / 2.10× (`relaxed`) faster** |
| **QIDO-RS studies** (p50 / p99) | 0.369 / 0.441 ms | **0.139 / 0.208 ms** | 0.199 / 0.243 ms | **0.122 / 0.202 ms** | **2.7×–3.0× faster** |
| **QIDO-RS series** (p50 / p99) | 0.535 / 0.651 ms | **0.165 / 0.220 ms** | 0.196 / 0.237 ms | **0.132 / 0.171 ms** | **3.2×–4.1× faster** |
| **QIDO-RS instances (64)** (p50 / p99) | 22.17 / 31.79 ms | **0.980 / 1.222 ms** | **0.974 / 1.058 ms** | **0.981 / 1.318 ms** | **22.8× faster** |
| **WADO-RS metadata (64)** (p50 / p99) | 0.975 / 1.096 ms | **0.724 / 0.802 ms** | **0.728 / 0.818 ms** | **0.719 / 0.803 ms** | **1.35× faster** |
| **WADO-RS single frame (512 KiB)** (p50 / p99) | 0.800 / 0.852 ms | **0.637 / 0.990 ms** | **0.624 / 0.695 ms** | **0.521 / 0.718 ms** | **1.26×–1.54× faster** |
| **WADO-RS `/rendered` JPEG** (p50 / p99) | 1.118 / 1.221 ms | **0.802 / 0.930 ms** | **0.806 / 0.845 ms** | **0.884 / 0.928 ms** *(uncached LUT)* | **1.26×–1.39× faster** *(pure Rust)* |
| **WADO-RS `/thumbnail` JPEG** (p50 / p99) | 1.081 / 1.164 ms | **0.408 / 0.431 ms** | **0.397 / 0.423 ms** | **0.732 / 0.764 ms** *(uncached)* | **2.65×–2.72× faster** |
| **Full-series WADO scroll (64)** | 49.5 ms (1,292 fps) | **31.2 ms (2,050 fps)** | **31.9 ms (2,006 fps)** | **30.5 ms (2,097 fps)** | **1.55×–1.62× faster** |
| **Concurrent WADO 8w (128 reqs)** | 2,269 fps (1,136 MiB/s) · p99 4.99 ms | 1,943 fps · p99 12.67 ms | **2,661 fps (1,331 MiB/s)** · p99 5.18 ms | **2,583 fps (1,292 MiB/s)** · p99 4.86 ms | **+14%–17% faster** |
| **Concurrent WADO 16w (256 reqs)** | 2,486 fps (1,244 MiB/s) · p99 12.74 ms | **2,851 fps (1,426 MiB/s)** · p99 **9.91 ms** | **2,867 fps (1,434 MiB/s)** · p99 **10.40 ms** | **2,768 fps (1,384 MiB/s)** · p99 12.20 ms | **+15% throughput · ~22% lower p99** |
| **WS `SLS1` plain stream** *(SliceStream only)* | — | **1.16 ms TTFF · 33.4 ms full (1,914 fps)** | **1.07 ms TTFF · 32.9 ms full (1,948 fps)** | **1.19 ms TTFF · 33.2 ms full (1,928 fps)** | **1.5× faster** than Orthanc HTTP scroll |
| **WS `?progressive=htj2k`** *(SliceStream only)* | — | **0.73 ms TTFF · 16.3 ms full (3,920 fps)** | — | — | **3.0× faster · 20.8× less wire bytes** *(phantom)* |

#### Study ZIP Download Concurrency & Failure-Rate Benchmark

Compares Orthanc `GET /studies/{id}/archive` (DEFLATE) vs. SliceStream
`GET /api/studies/{uid}/archive?compression=deflate` (default, parallel
per-entry `zlib-rs` level 1 + zero-temp-file PKZIP/ZIP64 streaming) and
`?compression=store` (uncompressed). Every downloaded archive (146 per server)
was verified with `zipfile.ZipFile.testzip()` and exact 64-entry count.

| Concurrency | Metric | Orthanc (`deflate`) | SliceStream (`deflate`, default) | SliceStream (`store`) | SliceStream (`deflate`) vs. Orthanc |
|---|---|---:|---:|---:|---|
| **1w** (10 reqs) | Throughput · TTFB p50 · Total p50 / p99 · Fail | 10.13/s · 17.50 ms · 66.37 / 67.24 ms · 0.0% | **27.22/s · 1.83 ms · 6.33 / 7.22 ms · 0.0%** | 27.12/s · 1.40 ms · 17.43 / 18.93 ms · 0.0% | **2.69× throughput · 10.5× lower p50 · 9.6× faster TTFB** |
| **8w** (24 reqs) | Throughput · TTFB p50 · Total p50 / p99 · Fail | 28.25/s · 105.53 ms · 155.65 / 807.12 ms · 0.0% | **46.54/s · 6.16 ms · 34.25 / 41.35 ms · 0.0%** | 25.92/s · 4.90 ms · 230.03 / 260.98 ms · 0.0% | **1.65× throughput · 4.5× lower p50 · 19.5× lower p99** |
| **16w** (48 reqs) | Throughput · TTFB p50 · Total p50 / p99 · Fail | 28.89/s · 171.93 ms · 222.35 / 1,616.01 ms · 0.0% | **46.53/s · 11.56 ms · 71.08 / 119.80 ms · 0.0%** | 25.31/s · 8.71 ms · 503.06 / 594.47 ms · 0.0% | **1.61× throughput · 3.1× lower p50 · 13.5× lower p99** |
| **32w** (64 reqs) | Throughput · TTFB p50 · Total p50 / p99 · Fail | 29.06/s · 176.42 ms · 227.33 / 2,157.99 ms · 0.0% | **47.42/s · 19.36 ms · 141.52 / 182.57 ms · 0.0%** | 24.75/s · 18.96 ms · 1,011.21 / 1,344.16 ms · 0.0% | **1.63× throughput · 1.6× lower p50 · 11.8× lower p99** |
| **ZIP bytes / RAM** | Archive bytes · Memory (idle → after 32w) | 293,646 B · 116.3 → 177.8 MiB | **842,529 B · 9.4 → 82.8 MiB** | 33,632,902 B · 5.8 → 112.1 MiB | **2.15× less RAM** under 32w storm |

### dcm4chee

Not yet run. To add dcm4chee results on a machine with Docker:

```sh
scripts/bench-pacs.sh --docker        # copy and run the printed commands
export ORTHANC_URL=http://127.0.0.1:8042/dicom-web
export DCM4CHEE_URL=http://127.0.0.1:8080/dcm4chee-arc/aets/DCM4CHEE/rs
scripts/bench-pacs.sh --targets slicestream,orthanc,dcm4chee --instances 64 --iterations 20 --out bench-results
```
