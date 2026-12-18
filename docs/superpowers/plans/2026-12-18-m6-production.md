# M6 — Production Implementation Plan

> **For agentic workers:** Follow the existing workspace conventions: `#![forbid(unsafe_code)]` on all non-FFI/non-WASM crates, offline builds (`--offline` / `--locked`), zero Clippy warnings (`-D warnings`), and loopback HTTP tests must call `reqwest::Client::builder().no_proxy()` because the dev environment sets `HTTP_PROXY`/`HTTPS_PROXY`.

**Goal:** Harden SliceStream for multi-tenant, regulated, cloud-native clinical and PACS deployments with standards-based authentication, audit logging, bounded in-memory frame caching, plain-stream credit flow control, Prometheus observability, a production Helm chart, and reproducible PACS benchmarks.

**Offline dependency readiness (verified in `Cargo.lock`):**
No new external crates are required! All primitives needed for M6 are already vendored/cached in `Cargo.lock`:
- **OIDC/JWT & crypto:** `ring` (RS256/ES256 signature verification), `base64`, `hmac`, `sha2`, `hex`, `reqwest` (`rustls-tls-native-roots`, `http2`), `serde`, `serde_json`
- **Caching & concurrency:** `tokio`, `tokio-util`, `lru-slab` (or pure bounded `HashMap` + `VecDeque` under `tokio::sync::RwLock`/`Mutex`)
- **Prometheus & ATNA:** pure Rust formatting / XML & JSON serialization (`chrono` / `time` / `serde_json`)

---

## Configuration Schema Extensions (`slicestream-server/src/config.rs` & `slicestream.toml.example`)

```toml
[auth]
enabled = false
mode = "oidc"                      # "off" | "bearer" | "oidc"
issuer = ""                        # OIDC issuer URL (e.g. https://idp.example.com/realms/pacs)
audience = "slicestream"           # Expected `aud` claim
jwks_url = ""                      # Optional override; defaults to <issuer>/.well-known/openid-configuration
jwks_cache_secs = 300
clock_skew_secs = 60
static_tokens = []                 # Optional static bearer tokens / API keys: [{ token = "...", subject = "...", roles = ["reader", "writer", "admin"] }]
allow_anonymous_health = true      # Keep /healthz and /readyz public for Kubernetes probes

[audit]
enabled = false
format = "atna_xml"                # "atna_xml" (RFC 3881 / DICOM PS3.15 Annex A.5) | "jsonl"
sink = "file"                      # "file" | "stdout" | "syslog_tcp" | "syslog_udp"
path = "./storage/audit.log"
syslog_addr = ""                   # host:port when sink is syslog_tcp or syslog_udp
queue_capacity = 4096

[cache.frames]
enabled = true
max_bytes = 268435456              # 256 MiB bounded in-memory LRU frame cache

[metrics]
prometheus_enabled = true          # Expose GET /metrics (Prometheus text/plain; version=0.0.4)
prometheus_require_auth = false    # Require auth on /metrics when [auth].enabled = true

[stream]
plain_credit_flow = true           # Enable credit/ack pacing on plain WebSocket stream when client opts in
initial_credits = 16
```

---

## Wave Breakdown (Parallel Subagent Execution)

### Wave 1 — Core Security, Caching & Flow Control (4 parallel workers)

#### 1. OIDC/JWT & Bearer Auth (`crates/slicestream-server/src/auth.rs`)
- **Responsibilities:**
  - Implement `AuthConfig`, `AuthState`, `Principal` (`subject`, `roles`, `scopes`, `token_kind`), and Axum extractor/middleware `auth_middleware`.
  - Support JWKS discovery (`/.well-known/openid-configuration` -> `jwks_uri`) and direct `jwks_url` fetch using `reqwest` (`rustls-tls-native-roots`), cached with TTL refresh and `kid` miss single-flight refresh.
  - Verify JWT header/claims (`alg`: `RS256`, `ES256`, `HS256` via `ring` + `hmac`/`sha2`; `exp`, `nbf` with configurable `clock_skew_secs`; `iss`; `aud`).
  - Support static bearer tokens/API keys for service-to-service callers and Cornerstone/WebSocket `?token=` or `Sec-WebSocket-Protocol` / `Authorization: Bearer` header extraction.
  - Enforce RBAC route policy:
    - Public bypass (when `allow_anonymous_health = true`): `/healthz`, `/readyz`, `/openapi.json`, optional `/metrics`
    - `reader`: `GET`/`HEAD` on QIDO-RS, WADO-RS, `/api/studies*`, `/api/series*`, `/ws/series/*`
    - `writer`: `reader` + STOW-RS `POST /studies*`, `POST /api/instances`, `POST /api/import*`
    - `admin`: full access including `DELETE`, `/api/webhooks*`, `/api/metrics*`, and server admin endpoints
- **Tests:** Unit tests with ephemeral RSA/EC/HMAC keys + mock HTTP JWKS server (`axum::serve` + `.no_proxy()`), expired token rejection, wrong `aud`/`iss`, `kid` rotation refresh, WS query/header token auth, and RBAC 401/403 assertions.

#### 2. ATNA Audit Log (`crates/slicestream-server/src/audit.rs`)
- **Responsibilities:**
  - Implement RFC 3881 / DICOM PS3.15 Annex A.5 compliant `AuditEvent` builder (`ATNA XML` `<AuditMessage>` and `JSONL` serializer).
  - Cover standard healthcare audit event IDs:
    - `ApplicationActivity` (startup/shutdown)
    - `UserAuthentication` (success/failure from `auth_middleware`)
    - `Query` (QIDO-RS and DIMSE `C-FIND`)
    - `DICOMInstancesAccessed` (WADO-RS `/instances`, `/frames`, `/rendered`, WS stream open, DIMSE `C-GET`/`C-MOVE`)
    - `DICOMInstancesTransferred` (STOW-RS, `/api/instances`, DIMSE `C-STORE`, `DELETE`)
  - Non-blocking background task draining bounded `tokio::sync::mpsc` channel to `file` (append + flush), `stdout`, `syslog_udp` (RFC 5424), or `syslog_tcp`.
  - Expose audit counters (`events_written`, `events_dropped`) for `/metrics`.
- **Tests:** XML schema structural assertions (`EventIdentification`, `ActiveParticipant`, `AuditSourceIdentification`, `ParticipantObjectIdentification`), XML escaping safety, file & UDP loopback sink delivery tests, queue-full drop counter behavior.

#### 3. Bounded Byte-Budget LRU Frame Cache (`crates/slicestream-server/src/frame_cache.rs`)
- **Responsibilities:**
  - Implement thread-safe `FrameCache` keyed by `(sop_instance_uid, frame_number, variant)` where `variant` distinguishes `Raw`, `Htj2k`, or rendered cache keys.
  - Enforce strict `max_bytes` memory budget via O(1) LRU eviction (`lru_slab` or `HashMap` + doubly-linked index list / `VecDeque`). Oversized frames (`len > max_bytes`) bypass caching cleanly.
  - Expose `invalidate_instance(sop_uid)` / `invalidate_series(series_uid)` called on delete/overwrite.
  - Wire into WADO-RS `/frames`, `/rendered` (source frame fetch), and WebSocket `stream.rs` / `progressive.rs` reads.
  - Expose atomic metrics (`entries`, `bytes_used`, `max_bytes`, `hits`, `misses`, `evictions`).
- **Tests:** Byte-budget eviction ordering, hit/miss accounting, oversized-frame bypass, invalidation correctness, concurrent multi-task stress test.

#### 4. Plain WebSocket Credit Flow Control (`crates/slicestream-core/src/flow.rs` & `crates/slicestream-server/src/stream.rs`)
- **Responsibilities:**
  - Reuse / generalize `FlowWindow` in `slicestream-core` for both progressive HTJ2K and plain WebSocket frame streaming.
  - Keep legacy `?progressive=htj2k` and default unpaced clients 100% backward compatible; enable credit pacing on `/ws/series/{uid}` when `?flow=credit` (or when client sends `credit` / `ack` control messages).
  - Add protocol documentation in `docs/PROTOCOL.md` and wire credit handling in `web/` test console + `packages/cornerstone`.
- **Tests:** Deterministic scheduler + credit pause/resume tests proving cursor jumps preempt unacked backlog immediately instead of stalling behind socket buffers.

---

### Wave 2 — Observability, Cloud Deployment & Benchmarks (3 parallel workers)

#### 5. Prometheus Exposition Endpoint (`crates/slicestream-server/src/prometheus.rs`)
- **Responsibilities:**
  - Implement `GET /metrics` returning `text/plain; version=0.0.4; charset=utf-8` alongside existing JSON `/api/metrics`.
  - Track per-route-group HTTP request totals and latency histograms (`slicestream_http_requests_total`, `slicestream_http_request_duration_seconds`), active WebSocket streams (`slicestream_ws_streams_active`), ingest stats (`slicestream_ingest_*`), storage counts & bytes (`slicestream_studies_total`, `slicestream_instances_total`, `slicestream_storage_bytes`), frame cache (`slicestream_frame_cache_hits_total`, `_misses_total`, `_bytes`), disk cache stats, webhook delivery totals (`slicestream_webhooks_delivered_total`, `_failed_total`), audit counters, and process RSS/CPU/FDs.
- **Tests:** Response `Content-Type` header verification, Prometheus exposition parser assertions (`# HELP`, `# TYPE`, counter/histogram bucket monotonicity).

#### 6. Helm Chart & Container Packaging (`Dockerfile`, `.dockerignore`, `deploy/helm/slicestream/`)
- **Responsibilities:**
  - Multi-stage `Dockerfile` (Rust builder with offline/locked build + slim distroless/Debian runtime image running non-root UID `10001`, exposing `8080` HTTP/DICOMweb/WS and `11112` DIMSE).
  - Helm chart under `deploy/helm/slicestream/`:
    - `Chart.yaml`, `values.yaml`, `values.schema.json`
    - `templates/deployment.yaml` (securityContext, `livenessProbe` `/healthz`, `readinessProbe` `/readyz`, resource limits, volume mounts)
    - `templates/service.yaml` (HTTP + DIMSE ports), `ingress.yaml` (WebSocket upgrade annotations), `configmap.yaml`, `pvc.yaml`, `servicemonitor.yaml`, `hpa.yaml`, `pdb.yaml`, `NOTES.txt`
- **Verification:** `helm lint deploy/helm/slicestream` & `helm template` (when `helm` is installed), plus YAML syntax check across all templates.

#### 7. PACS Benchmarks vs Orthanc & dcm4chee (`scripts/bench-pacs.sh`, `docs/BENCHMARKS.md`)
- **Responsibilities:**
  - Scripted reproducible benchmark suite measuring:
    1. STOW-RS ingest throughput (frames/s, MiB/s)
    2. QIDO-RS study/series query p50/p95/p99 latency
    3. WADO-RS full frame & `/rendered` retrieval latency
    4. WebSocket progressive vs plain TTFF (time-to-first-frame) and cursor-jump latency
    5. Steady-state RSS memory footprint
  - Support both **SliceStream standalone** mode (default offline CI/local run) and **multi-PACS comparison** mode when Orthanc (`ORTHANC_URL`) and/or dcm4chee (`DCM4CHEE_URL`) endpoints/containers are configured.
  - Document hardware specs, methodology, and recorded baseline results in `docs/BENCHMARKS.md`.

---

### Wave 3 — Wiring, OpenAPI/Docs & Full Verification

- Wire `auth`, `audit`, `frame_cache`, `prometheus`, and plain-stream flow control in:
  - `crates/slicestream-server/src/lib.rs`
  - `crates/slicestream-server/src/config.rs`
  - `crates/slicestream-server/src/openapi.rs` & regenerate `docs/openapi.json`
  - `slicestream.toml.example`
  - `docs/ARCHITECTURE.md`, `docs/CONFORMANCE.md`, `docs/PROTOCOL.md`
- **Final Verification Gates (all must pass before commit/push):**
  1. `cargo fmt --all --check`
  2. `cargo check --all-targets --locked --offline`
  3. `cargo clippy --all-targets --offline -- -D warnings`
  4. `cargo test --all --offline`
  5. `node --test 'web/tests/*.test.js' 'packages/cornerstone/tests/*.test.js' 'clients/typescript/tests/*.test.js'`
  6. `python3 -m unittest discover -s bindings/python/tests -v`
  7. `(cd clients/go && go test ./...)`
  8. `bash scripts/bench-pacs.sh --smoke`
