# SliceStream Plugin Guide

SliceStream supports a **hybrid, zero-unsafe plugin architecture** so you can extend PACS workflows across **Linux, macOS, and Windows** without risking host memory safety or native ABI breakage.

## Three Plugin Runtimes

| Runtime (`kind`) | Best For | Portability | Isolation |
|---|---|---|---|
| **`wasm`** (WASI Preview 2) | Routing policies, pre-store QA filters, lightweight HTTP extensions | **Single `.wasm` file** runs identically on Linux, macOS & Windows | Sandboxed per-call `wasmtime::Store` with memory, fuel & timeout caps; zero host FS/network access |
| **`exec`** (Managed Subprocess) | Python/Node/native tools supervised directly by `slicestream-server` | Native binary or script (`[targets]` map per OS/arch) | Separate OS process over loopback HTTP (`127.0.0.1:0`) with per-session ephemeral HMAC-SHA256 |
| **`http`** (External Sidecar) | GPU AI inference (MONAI/Triton), remote microservices, containerized plugins | Any language / container | Independent network service signed with `X-Slicestream-Signature` |

## Supported Hooks

| Hook Name | HTTP Path (`exec`/`http`) | WIT Method (`wasm`) | Behavior |
|---|---|---|---|
| `instance.stored` | `POST /hooks/instance-stored` | `on-instance-stored` | Async after instance commit |
| `study.stable` | `POST /hooks/study-stable` | `on-study-stable` | Async when study becomes stable |
| `study.deleted` | `POST /hooks/study-deleted` | `on-deleted("study.deleted", ...)` | Async after study deletion |
| `series.deleted` | `POST /hooks/series-deleted` | `on-deleted("series.deleted", ...)` | Async after series deletion |
| `instance.deleted` | `POST /hooks/instance-deleted` | `on-deleted("instance.deleted", ...)` | Async after instance deletion |
| `instance.before_store` | `POST /hooks/before-store` | `on-before-store` | Synchronous accept/reject before commit |
| `route.decide` | `POST /hooks/route-decide` | `on-route-decide` | Dynamic routing targets merged into `routing_jobs` |
| `http` | `ANY /http/{*path}` | `handle-http` | Mounted at `ANY /api/plugins/{name}/{*path}` |

Live health checks are available at `GET /api/plugins/{name}/health`, and execution metrics are exported on `GET /metrics` (`slicestream_plugins_loaded`, `slicestream_plugin_hook_total`, `slicestream_plugin_hook_errors_total`, `slicestream_plugin_events_dropped_total`).

## Managing Plugins with the CLI

Drop-in plugins live in `[plugin_manager] dir` (default `<storage.root>/plugins`).

```bash
# List installed plugins
slicestream-server plugin list

# Install from a local .wasm, folder, .tar.gz, .zip, HTTPS URL, or GitHub Release
slicestream-server plugin install ./modality-router.wasm --name modality-router --enable
slicestream-server plugin install github:mohit-sankhla2002/slicestream@v0.1.0 --enable

# Inspect manifest & SHA-256 checksum
slicestream-server plugin inspect modality-router

# Toggle or remove
slicestream-server plugin disable modality-router
slicestream-server plugin enable modality-router
slicestream-server plugin remove modality-router

# Scaffold a new plugin project
slicestream-server plugin new my-router --lang rust-wasm
slicestream-server plugin new my-qa --lang python
slicestream-server plugin new my-audit --lang typescript
```

## Official SDKs & Examples

- **Rust WASI P2 SDK:** `crates/slicestream-plugin-sdk` + WIT contract in `wit/slicestream-plugin.wit`
  - Example: `plugins/examples/modality-router-wasm`
  - Build: `rustup target add wasm32-wasip2 && cargo build --manifest-path plugins/examples/modality-router-wasm/Cargo.toml --target wasm32-wasip2 --release`
- **Python SDK (zero deps, Python 3.10+):** `sdk/python/slicestream_plugin`
  - Example: `plugins/examples/qa-filter-python`
- **TypeScript / Node.js SDK (zero deps, Node 20+):** `sdk/typescript`
  - Example: `plugins/examples/audit-notifier-ts`

## `plugin.toml` Manifest Reference (`api_version = "1"`)

```toml
api_version = "1"
name = "modality-router"
version = "0.1.0"
description = "Universal WASI P2 modality router"
kind = "wasm"                  # "wasm" | "exec" | "http"
enabled = true
wasm = "plugin.wasm"
sha256 = "<optional-lowercase-hex-sha256>"
hooks = ["instance.before_store", "route.decide", "http"]
timeout_secs = 5
fail_open = true
max_memory_mb = 64
max_fuel = 50000000

[config]
blocked_modalities = []
```

For native `kind = "exec"` plugins distributed across OS/architectures, use `[targets."<rust-triple>"]`:

```toml
[targets."x86_64-unknown-linux-gnu"]
command = ["./bin/my-plugin-linux-amd64"]

[targets."aarch64-apple-darwin"]
command = ["./bin/my-plugin-darwin-arm64"]

[targets."x86_64-pc-windows-msvc"]
command = ["./bin/my-plugin-windows-amd64.exe"]
```
