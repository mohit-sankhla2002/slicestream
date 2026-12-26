# Security Policy

slicestream handles medical images. Please report vulnerabilities privately.

## Reporting a vulnerability

Use GitHub's private vulnerability reporting:
**Security → Report a vulnerability** on this repository.
Do not open a public issue.

Include:

- affected version or commit
- steps to reproduce
- impact (data loss, unauthorized read or write, denial of service, …)

**Never include real patient data (PHI).** Reproduce with the synthetic
phantom (`cargo run -p slicestream-core --example make_phantom`).

We aim to acknowledge reports within 7 days.

## Supported versions

slicestream is pre-1.0. Security fixes land on `main` only.

## Deployment notes

- slicestream is **not** certified for clinical use.
- DICOM AE titles are not authentication. Restrict DIMSE with `allowed_peers` and a firewall.
- **Authentication and RBAC (`[auth]`):** OIDC/JWT verification (`RS256`, `ES256` via JWKS; `HS256` via shared secret) and static API tokens (`[[auth.static_tokens]]`) with `reader` / `writer` / `admin` role enforcement are implemented, and **disabled by default** (`[auth] enabled = false`). When `[auth] enabled = true`, it replaces `[http] stow_token` and enforces Bearer authentication across HTTP, DICOMweb, console, metrics, plugin, and WebSocket (`?access_token=` on `/api/series/{uid}/stream`) routes. When `[auth]` is left disabled, keep `[http] addr` on loopback (the default; on any non-loopback address the server logs a warning at startup) or place the server behind a reverse proxy that terminates TLS and authenticates requests.
- **DICOMweb read routes (`GET /dicom-web/...`):** With `[auth] enabled = true`, QIDO-RS and WADO-RS require at least the `reader` role. With `[auth] enabled = false` (the default), anyone who can reach the HTTP port can search and download every stored instance, patient data included. `[dicomweb] enabled = false` unmounts them. They send CORS headers only for the origins in `[http] cors_allowed_origins` (empty by default), so other web pages cannot read them unless you list their origin.
- **HTJ2K copies (`[htj2k]`):** Hold the same pixel data as the originals and are served by the same read routes, so the authentication and network controls above apply equally. They are stored in the blob store under `<root>/objects/` (or the configured object store); protect and delete them like the originals.
- **Console, metrics, and plugin routes:** `/api/metrics`, `/api/metrics/history`, and `/api/console/series` reveal the process id, bind addresses, storage path, server load, and patient names. With `[auth] enabled = true` they require the `admin` role (and `/metrics` requires `admin` when `[metrics] prometheus_require_auth = true`, the default). `/api/plugins` and `GET`/`HEAD` on `/api/plugins/{name}/{*path}` require `reader`, while mutating plugin methods require `admin`; raw `Authorization` headers are never forwarded to HTTP plugin sidecars. With `[auth] enabled = false`, set `[http] metrics_enabled = false` or keep the server on localhost.
- **Audit logging (`[audit]`):** IHE ATNA XML and JSONL audit trails (file, stdout, or syslog) are available and disabled by default (`[audit] enabled = false`). Enable them when deploying in regulated environments.
- **Archive uploads (`POST /api/archives` and `GET /api/archives/{job}`):** Checked against limits in `[archives]`: nesting depth, number of entries, total expanded bytes (zip bombs), and a free-disk guard that refuses or aborts uploads when the volume is nearly full. Archive metadata is capped too (ZIP central directory 256 MiB, 7z header 64 MiB and dictionary 256 MiB, bounded tar headers). Entry names are never used as file paths. Nothing is read into memory whole; data streams through `<root>/tmp/`. Encrypted archives fail. They require `writer` (`POST`) / `reader` (`GET`) when `[auth] enabled = true` (or `[http] stow_token` on `POST` when `[auth]` is disabled) and never send CORS headers. Set `[archives] enabled = false` to remove both routes.
- **Legacy `[http] stow_token`:** When `[auth]` is disabled, setting `[http] stow_token` protects only ingest POST routes; enable `[auth]` instead for full read/write/admin protection.
- RAR reading uses the bundled UnRAR C++ library, which parses untrusted input. Build with `--no-default-features` if you do not need RAR.
- HTJ2K copies are made by the vendored `openjph-core` (`vendor/openjph-core`), which contains `unsafe` code (`mem.rs`, the wavelet and colour transforms, and the SIMD modules under `coding/simd` and `transform/simd`). It receives pixel data and image dimensions taken from ingested instances (STOW-RS, C-STORE, uploads), which may be untrusted. Frames above 64 Mpixel are never given to it. Set `[htj2k] mode = "off"` to never run it.

See [docs/CONFORMANCE.md](docs/CONFORMANCE.md) for the defaults and limits.
