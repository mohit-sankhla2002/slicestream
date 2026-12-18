# Benchmarks: SliceStream vs Orthanc vs dcm4chee

`scripts/bench-pacs.sh` measures the DICOMweb paths every PACS shares
(STOW-RS, QIDO-RS, WADO-RS) against one identical generated dataset, plus
SliceStream-only measurements (WebSocket stream, server RSS). It runs
SliceStream by itself by default and adds Orthanc and/or dcm4chee when their
DICOMweb endpoints are configured.

> [!IMPORTANT]
> Only SliceStream has been run in this repository's environment (no
> network, no Docker daemon). **No Orthanc or dcm4chee numbers are recorded
> here**; the reproduction commands below produce them. The SliceStream
> numbers are from a local development machine over loopback and are a
> baseline for regressions, not a performance claim.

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

### Orthanc and dcm4chee

Not run in this environment: there is no network access to pull images and
no Docker daemon (`docker info` fails: `/var/run/docker.sock` does not
exist). To produce the comparison on a machine with Docker:

```sh
scripts/bench-pacs.sh --docker        # copy and run the printed commands
export ORTHANC_URL=http://127.0.0.1:8042/dicom-web
export DCM4CHEE_URL=http://127.0.0.1:8080/dcm4chee-arc/aets/DCM4CHEE/rs
scripts/bench-pacs.sh --targets slicestream,orthanc,dcm4chee --instances 64 --iterations 20 --out bench-results
```

and paste the printed table here together with the machine description and
image tags.

| Metric | slicestream | orthanc | dcm4chee |
|---|---|---|---|
| all metrics | see above | not run | not run |
