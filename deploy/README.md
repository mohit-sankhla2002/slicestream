# Deploying SliceStream

This directory contains the Helm chart for deploying `slicestream-server` on
Kubernetes. The multi-stage container build lives at the repository root in
[`Dockerfile`](../Dockerfile).

## Container image (Docker)

The image is built in two stages:

1. `rust:1.88-bookworm` compiles `slicestream-server --release --locked` with
   BuildKit cache mounts for the Cargo registry and `target/`.
2. `gcr.io/distroless/cc-debian12:nonroot` packages only the binary, the web
   viewer assets (`/usr/share/slicestream/web`), and a default
   `/etc/slicestream/slicestream.toml`. It runs as UID/GID `65532` with no
   shell or package manager.

### Build and run

```bash
docker build -t slicestream:local .

docker run --rm \
  -p 8080:8080 \
  -p 11112:11112 \
  -v slicestream-data:/var/lib/slicestream \
  slicestream:local
```

To supply your own configuration file, mount it read-only over
`/etc/slicestream/slicestream.toml`:

```bash
docker run --rm \
  -p 8080:8080 \
  -p 11112:11112 \
  -v slicestream-data:/var/lib/slicestream \
  -v "$(pwd)/slicestream.toml:/etc/slicestream/slicestream.toml:ro" \
  slicestream:local
```

Make sure your custom config sets `[storage] root = "/var/lib/slicestream"`,
`[http] addr = "0.0.0.0:8080"`, `[http] web_dir = "/usr/share/slicestream/web"`,
and `[dimse] addr = "0.0.0.0:11112"`. When using a host bind mount instead of a
named volume, ensure the host directory is writable by UID/GID `65532`.

## Helm chart

The chart is located at [`deploy/helm/slicestream`](helm/slicestream) and
targets Kubernetes `>= 1.25`.

### Install and upgrade

```bash
# Install with defaults (single-replica StatefulSet + 100Gi PVC)
helm install slicestream ./deploy/helm/slicestream \
  --namespace pacs --create-namespace

# Upgrade with a custom values file
helm upgrade --install slicestream ./deploy/helm/slicestream \
  --namespace pacs \
  -f values-prod.yaml
```

The chart renders `.Values.config` (merged with `.Values.secretConfig`) into
`/etc/slicestream/slicestream.toml`. Whenever `secretConfig` is non-empty (or
`configFile.renderAsSecret: true`), the rendered file is stored in a Kubernetes
`Secret` rather than a `ConfigMap`. If you manage secrets externally (External
Secrets Operator, Sealed Secrets), set `configFile.existingSecret` to mount a
pre-existing `Secret` containing the complete `slicestream.toml`.

### Exposing HTTP / WebSocket and DIMSE

- **HTTP / DICOMweb / WebSocket**: Enable `ingress.enabled: true` and configure
  `ingress.hosts` and `ingress.tls`. The default `ingress.annotations` configure
  `ingress-nginx` for unbuffered streaming uploads (`proxy-body-size: "0"`,
  `proxy-request-buffering: "off"`), unbuffered responses
  (`proxy-buffering: "off"`), and 1-hour WebSocket timeouts. If you use another
  controller (Traefik, Envoy Gateway, AWS ALB), translate those settings so
  large STOW-RS/archive uploads are not buffered or rejected and WebSocket slice
  streams are not cut off early. Also set `config.http.public_url` to your
  external URL so Retrieve URLs and `BulkDataURI`s point at the ingress.
- **DIMSE (C-STORE / C-FIND / C-MOVE / C-GET)**: DIMSE is raw TCP and cannot
  pass through an HTTP Ingress. Enable `dimseService.enabled: true` to expose a
  dedicated `LoadBalancer` (or `NodePort`) Service on port `11112`.
  `externalTrafficPolicy: Local` is enabled by default so modalities' source IPs
  are preserved.

## Storage model and single-writer lock

One `slicestream-server` process owns one storage root (`persistence.mountPath`,
default `/var/lib/slicestream`):

- On startup, the server acquires an exclusive advisory lock on `<root>/LOCK`.
- `<root>/index.sqlite` (SQLite WAL), `<root>/tmp/` (in-flight streaming
  uploads), and `<root>/cache/` (disk LRU cache for remote object stores) all
  live on that persistent volume.

Because two servers cannot share a storage root, the chart deploys a
**single-replica `StatefulSet`** (`replicaCount: 1`, `podManagementPolicy:
OrderedReady`, `persistentVolumeClaimRetentionPolicy: Retain`). Kubernetes will
not start a replacement pod until the previous pod has terminated and released
the volume, and the PVC survives `helm uninstall`.

The chart fails template rendering if `replicaCount > 1` or
`autoscaling.maxReplicas > 1` unless `scaling.allowIndependentReplicas: true` is
explicitly set. Even then, each StatefulSet ordinal gets its own independent
PVC and index—nothing is replicated between pods.

### Remote object storage (`s3`, `gcs`, `azure`)

Setting `config.storage.backend` to `s3`, `gcs`, or `azure` moves DICOM object
blobs to the bucket, while `index.sqlite`, `LOCK`, `tmp/`, and the local disk
cache (`config.storage.cache`) remain on the pod's persistent volume:

```yaml
config:
  storage:
    backend: s3
    object_store:
      bucket: dicom-archive
      prefix: site-a/
      region: eu-west-1
    cache:
      enabled: true
      max_bytes: 10737418240 # 10 GiB on the PVC

# Prefer workload identity on EKS/GKE/AKS:
serviceAccount:
  annotations:
    eks.amazonaws.com/role-arn: arn:aws:iam::123456789012:role/slicestream-s3

# Or inject static credentials from a pre-existing Secret (AWS_ACCESS_KEY_ID,
# AWS_SECRET_ACCESS_KEY, GOOGLE_SERVICE_ACCOUNT, AZURE_STORAGE_ACCOUNT_KEY, ...):
# objectStore:
#   existingSecret: slicestream-s3-creds
```

> **Important:** With SQLite (`index.backend = "sqlite"`, the default), never
> point two SliceStream instances at the same `bucket`/`prefix`. Each instance
> runs startup recovery against its own local `index.sqlite` and treats objects
> missing from its index as orphans. For multi-replica scaling against a shared
> bucket, use PostgreSQL multi-writer mode below.

## Horizontal Multi-Writer Scaling (PostgreSQL + Object Storage)

To scale `slicestream-server` horizontally across multiple active-active
replicas, switch the workload to a stateless `Deployment` backed by a shared
PostgreSQL metadata index (`config.storage.index.backend: postgres`) and a
remote object store (`s3`, `gcs`, or `azure`):

- Every replica mounts an ephemeral `emptyDir` at `/data` for local disk cache
  and in-flight upload spooling (no `PersistentVolumeClaim` or single-writer
  `LOCK` contention).
- Database credentials are injected via `SLICESTREAM_DATABASE_URL` from a
  pre-existing Kubernetes `Secret` (`database.existingSecret`, default key
  `DATABASE_URL`), so credentials never enter the rendered `ConfigMap`.
- `HorizontalPodAutoscaler` (`autoscaling.enabled: true`) automatically targets
  the `Deployment` when `workload.kind: deployment`.

First create the PostgreSQL credentials secret in your target namespace:

```bash
kubectl create secret generic slicestream-pg-creds \
  --namespace pacs \
  --from-literal=DATABASE_URL="postgres://slicestream:CHANGE_ME@postgres.pacs.svc.cluster.local:5432/slicestream"
```

Then install or upgrade the chart in multi-replica `Deployment` mode:

```bash
helm upgrade --install slicestream ./deploy/helm/slicestream \
  --namespace pacs --create-namespace \
  --set workload.kind=deployment \
  --set replicaCount=3 \
  --set autoscaling.enabled=true \
  --set autoscaling.minReplicas=3 \
  --set autoscaling.maxReplicas=10 \
  --set podDisruptionBudget.enabled=true \
  --set podDisruptionBudget.minAvailable=1 \
  --set config.storage.backend=s3 \
  --set config.storage.object_store.bucket=dicom-archive \
  --set config.storage.object_store.region=eu-west-1 \
  --set config.storage.index.backend=postgres \
  --set config.storage.index.max_connections=16 \
  --set config.storage.index.min_connections=2 \
  --set config.storage.index.acquire_timeout_secs=10 \
  --set database.existingSecret=slicestream-pg-creds
```

The chart's validation still fails fast if `replicaCount > 1` or
`autoscaling.enabled: true` is requested with SQLite (`index.backend: sqlite`)
or local filesystem blobs (`storage.backend: filesystem`).

## Enabling authentication (`[auth]`)

Configure OIDC (JWT/JWKS) or static bearer tokens under `config.auth`, keeping
static secrets in `secretConfig` so the chart renders into a `Secret`:

```yaml
config:
  auth:
    enabled: true
    mode: oidc
    issuer: https://idp.example.org/realms/pacs
    audience: slicestream
    jwks_cache_secs: 300
    clock_skew_secs: 60
    allow_anonymous_health: true

secretConfig:
  auth:
    static_tokens:
      - token: "replace-with-strong-token"
        subject: "ingest-router"
        roles: ["writer"]
```

Keep `allow_anonymous_health: true` so Kubernetes liveness/readiness/startup
probes remain reachable without credentials.

## Enabling audit logging (`[audit]`)

SliceStream emits IHE ATNA XML or JSONL audit events to `stdout`, a file on the
persistent volume, or a syslog collector (`syslog_tcp` / `syslog_udp`):

```yaml
config:
  audit:
    enabled: true
    format: atna_xml     # atna_xml | jsonl
    sink: stdout         # stdout | file | syslog_tcp | syslog_udp
    queue_capacity: 4096
```

If you use `sink: file`, set `path: /var/lib/slicestream/audit.log` so it lands
on the writable persistent volume (the container root filesystem is read-only).
If you use `syslog_tcp` or `syslog_udp` with `networkPolicy.egress.enabled:
true`, add an egress rule allowing traffic to your syslog collector.

## Prometheus metrics (`/metrics`)

Enable the Prometheus exposition endpoint in `config.metrics` and the Prometheus
Operator `ServiceMonitor` in `metrics.serviceMonitor`:

```yaml
config:
  metrics:
    prometheus_enabled: true
    prometheus_require_auth: false

metrics:
  serviceMonitor:
    enabled: true
    path: /metrics
    interval: 30s
    scrapeTimeout: 10s
    usePodDnsName: true
```

`usePodDnsName: true` relabels the scrape target to
`<pod>.<headless-service>.<namespace>.svc.<clusterDomain>:<port>` so the `Host`
header sent by Prometheus is included in `config.http.allowed_hosts` (scraping a
bare pod IP would receive `421 Misdirected Request`). If you set
`prometheus_require_auth: true` with `[auth]` enabled, pass a bearer token via
`metrics.serviceMonitor.extraEndpointFields.authorization`.
