# SliceStream Plugin & Real-Time WebSocket Guide

SliceStream supports a **hybrid, zero-unsafe plugin architecture** and **full-duplex WebSocket access to everything** so you can build PACS extensions and external integrations in **Python, Java, JavaScript/TypeScript, or Rust/WASM** across **Linux, macOS, and Windows**.

## Three Plugin Runtimes

| Runtime (`kind`) | Best For | Portability | Isolation |
|---|---|---|---|
| **`wasm`** (WASI Preview 2) | Routing policies, pre-store QA filters, lightweight HTTP extensions | **Single `.wasm` file** runs identically on Linux, macOS & Windows | Sandboxed per-call `wasmtime::Store` with memory, fuel & timeout caps; zero host FS/network access |
| **`exec`** (Managed Subprocess) | Python, Java, Node.js, or native tools supervised directly by `slicestream-server` | Native binary or script (`[targets]` map per OS/arch) | Separate OS process over loopback HTTP/WS (`127.0.0.1:0`) with per-session ephemeral HMAC-SHA256 |
| **`http`** (External Sidecar) | GPU AI inference (MONAI/Triton), Spring Boot/FastAPI microservices, containerized plugins | Any language / container | Independent network service signed with `X-Slicestream-Signature` |

## Complete Lifecycle Events & Hooks (Up to Date — 14 Hooks)

Every SliceStream lifecycle event is published in real time on both the core `EventBus` (`/api/events/ws` + `/api/events/history`) and to any plugin declaring the hook:

| Hook / Event Name | HTTP Path (`exec`/`http`) | Behavior |
|---|---|---|
| `instance.stored` | `POST /hooks/instance-stored` | Async after instance commit (enriched with `study_instance_uid`, `series_instance_uid`, `sop_instance_uid`) |
| `study.stable` | `POST /hooks/study-stable` | Async when study becomes stable |
| `study.deleted` | `POST /hooks/study-deleted` | Async after study deletion |
| `series.deleted` | `POST /hooks/series-deleted` | Async after series deletion |
| `instance.deleted` | `POST /hooks/instance-deleted` | Async after instance deletion |
| `study.anonymized` | `POST /hooks/study-anonymized` | Async after copy-on-write `POST /api/studies/{study}/anonymize` |
| `study.modified` | `POST /hooks/study-modified` | Async after copy-on-write `POST /api/studies/{study}/modify` |
| `routing.completed` | `POST /hooks/routing-completed` | Async when an auto-routing job completes |
| `routing.failed` | `POST /hooks/routing-failed` | Async when an auto-routing job exhausts retries |
| `archive.completed` | `POST /hooks/archive-completed` | Async when an archive upload job finishes |
| `archive.failed` | `POST /hooks/archive-failed` | Async when an archive upload job fails or aborts |
| `instance.before_store` | `POST /hooks/before-store` | Synchronous accept/reject QA filter before commit |
| `route.decide` | `POST /hooks/route-decide` | Dynamic outbound routing targets merged into `routing_jobs` |
| `http` | `ANY /http/{*path}` + WebSocket upgrade | Mounted at `ANY /api/plugins/{name}/{*path}` (streams HTTP, SSE, ZIPs, **and** tunnels WebSockets bidirectionally) |

Live health checks are available at `GET /api/plugins/{name}/health`, and execution metrics are exported on `GET /metrics`.

## Full-Access WebSocket Gateway (`/api/events/ws`)

SliceStream exposes a single persistent, full-duplex WebSocket at **`ws://<host>:8080/api/events/ws`** (plus REST pagination at `GET /api/events/history`) that gives any language real-time access to **every event AND every SliceStream REST / DICOMweb / plugin endpoint**:

- **Query parameters on connect:** `?since=<seq>&events=instance.stored,study.anonymized&study_uid=<uid>&access_token=<jwt>`
- **Server frames:**
  - `{"type":"hello","last_seq":42,"available_events":[...],"ws_rpc":true}`
  - `{"type":"event","seq":43,"event":"study.anonymized","timestamp":...,"orthanc":{...},"data":{...}}`
  - `{"type":"response","id":"req-1","status":200,"content_type":"application/json","body":...}`
- **Client commands (JSON text frames):**
  - `{"op":"subscribe","events":["instance.stored","study.stable"],"study_uid":"...","since":0}`
  - `{"op":"unsubscribe"}`
  - `{"op":"ping"}`
  - `{"op":"history","id":"h1","since":0,"limit":100}`
  - `{"op":"changes","id":"c1","since":0,"limit":100}` (Orthanc `/changes` shape over WebSocket)
  - **`{"op":"request","id":"r1","method":"GET","path":"/dicom-web/studies"}`** — full-access RBAC-enforced WebSocket RPC to any SliceStream endpoint (DICOMweb QIDO/WADO, studies, anonymize, modify, routing, plugins, metrics). Binary responses are base64-encoded in `body_base64`.

### Custom Plugin WebSocket Tunneling

Any `exec` or `http` plugin declaring `"http"` in `hooks` can expose its own WebSocket endpoints under `/http/...` and SliceStream transparently tunnels `Upgrade: websocket` connections at `ws://<host>:8080/api/plugins/{name}/{*path}` (including `X-Slicestream-Signature`, `X-Slicestream-Subject`, and `X-Slicestream-Roles` headers). For example, the bundled `event-bridge` plugin exposes `ws://<host>:8080/api/plugins/event-bridge/ws`.

## Polyglot SDKs (Zero External Runtime Dependencies — Bundled Directly in SliceStream)

Every SliceStream download (**Linux `.tar.gz`**, **macOS `.tar.gz`**, **Windows `.zip`**, and **Docker image**) ships with the Python, JavaScript/TypeScript, and Java SDKs **both on disk (`sdk/`) AND embedded inside the `slicestream-server` binary itself**:

- **Download directly from any running SliceStream server (Windows, Linux, macOS, Docker):**
  ```bash
  curl http://localhost:8080/api/sdks
  curl -O http://localhost:8080/api/sdks/python/slicestream_plugin.py
  curl -O http://localhost:8080/api/sdks/javascript/index.mjs
  curl -O http://localhost:8080/api/sdks/java/SliceStreamWebSocketClient.java
  ```
- **Or extract offline straight from the binary:**
  ```bash
  slicestream-server plugin sdk all --out ./slicestream-sdk
  ```

### Python (Python 3.10+, zero `pip` deps) — `sdk/python/slicestream_plugin`
```python
from slicestream_plugin import SliceStreamPlugin, SliceStreamWebSocketClient

# 1. Connect to all live events + full-access API RPC over WebSocket
with SliceStreamWebSocketClient("ws://localhost:8080/api/events/ws", since=0) as ws:
    hello = ws.recv_json()
    studies = ws.request("GET", "/dicom-web/studies")
    print("Studies:", studies["status"], studies["body"])
    for ev in ws.iter_events():
        print(ev["seq"], ev["event"], ev["data"])

# 2. Or write a supervised plugin receiving all lifecycle hooks
plugin = SliceStreamPlugin(name="my-py-plugin")

@plugin.on_study_anonymized
def on_anon(data):
    print("Anonymized study:", data["study_instance_uid"])

plugin.run()
```

### JavaScript / TypeScript (Node.js 22+ & Browsers, zero `npm` deps) — `sdk/typescript`
```js
import { SliceStreamWebSocketClient } from "./sdk/typescript/index.mjs";

const ws = new SliceStreamWebSocketClient("ws://localhost:8080", { since: 0 });
ws.onEvent((ev) => console.log(ev.seq, ev.event, ev.data));
await ws.connect();

// Query or control any SliceStream endpoint over the same WebSocket
const res = await ws.request("GET", "/api/studies");
console.log(res.status, res.body);
```

### Java (JDK 11+, zero Maven runtime deps) — `sdk/java`
```java
import io.slicestream.plugin.SliceStreamWebSocketClient;
import java.util.List;

try (var ws = new SliceStreamWebSocketClient("ws://localhost:8080", null, 0L, List.of(), null)) {
    ws.onEvent(ev -> System.out.println("Event: " + ev));
    ws.connect().join();
    String studiesJson = ws.request("GET", "/dicom-web/studies", null).join();
    System.out.println("Studies RPC: " + studiesJson);
}
```
Example Java `exec` plugin: `plugins/examples/event-logger-java` (`java EventLoggerPlugin.java`).

## Managing Plugins with the CLI

```bash
slicestream-server plugin list
slicestream-server plugin install ./plugins/event-bridge --enable
slicestream-server plugin new my-router --lang rust-wasm
slicestream-server plugin new my-qa --lang python
slicestream-server plugin new my-audit --lang typescript
slicestream-server plugin new my-listener --lang java
```

## Bundled Drop-In Plugins (Included in Every Linux, macOS, Windows & Docker Pack)

### 1. `event-bridge` — Universal Event Capture (`ws`, `sse`, Orthanc `/changes`, Webhooks)
Captures all 11 lifecycle events into a ring buffer + optional append-only JSONL journal and exposes:
- **Live WebSocket:** `ws://localhost:8080/api/plugins/event-bridge/ws?since=0`
- **Orthanc-compatible `/changes` polling:** `GET /api/plugins/event-bridge/changes?since=0&limit=100`
- **Live SSE stream:** `GET /api/plugins/event-bridge/events?since=0`
- **History, stats & replay:** `/history`, `/stats`, `POST /replay`
- **Outbound HTTP webhook push fan-out** (`format = "slicestream"` or `"orthanc"`).

### 2. `orthanc-compat` — Drop-In Orthanc REST Compatibility Bridge
Mounted at `/api/plugins/orthanc-compat/` (`/system`, `/statistics`, `/changes`, `/studies[?expand]`, `/studies/{uid}/archive`, `/series/{uid}/archive`).
