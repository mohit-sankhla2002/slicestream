//! Prometheus text exposition (`GET /metrics`, format 0.0.4).
//!
//! HTTP request counts and latencies are recorded by [`record_http`], a
//! middleware keyed by the matched route template (never the raw path, so
//! label cardinality stays bounded). Everything else (storage counts, ingest
//! counters, caches, webhooks, process numbers) is read at scrape time.
//! The text format is written by hand; see [`Exposition`].

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::{MatchedPath, Request, State};
use axum::http::{HeaderValue, Method, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};

use crate::AppState;
use crate::prod::ProdState;
use crate::webhooks::WebhookStats;

/// `Content-Type` of the Prometheus text exposition format 0.0.4.
pub const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Upper bounds (seconds) of `slicestream_http_request_duration_seconds`.
pub const DURATION_BUCKETS: [f64; 11] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

/// Route label for requests no route template matched (static files, 404s).
pub const UNMATCHED_ROUTE: &str = "other";

/// Longest the scrape waits for storage counts from the index.
const STORAGE_QUERY_TIMEOUT: Duration = Duration::from_secs(2);

/// Linux `USER_HZ`: `/proc` CPU times are in these ticks. Fixed at 100 on
/// every mainstream architecture (the Go `procfs` package assumes it too).
#[cfg(target_os = "linux")]
const CLOCK_TICKS_PER_SEC: f64 = 100.0;

/// The `[metrics]` section of the configuration file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MetricsConfig {
    /// Mount `GET /metrics` (Prometheus text format).
    pub prometheus_enabled: bool,
    /// With `[auth]` enabled, require an admin principal on `/metrics`.
    /// `false` lets an unauthenticated scraper read it. (Enforced by the
    /// auth middleware, not here.)
    pub prometheus_require_auth: bool,
}

impl Default for MetricsConfig {
    fn default() -> Self {
        MetricsConfig {
            prometheus_enabled: true,
            prometheus_require_auth: true,
        }
    }
}

/// Prometheus registry: HTTP request metrics plus the counters other
/// subsystems update (webhooks). `Default` is disabled with zero counters.
#[derive(Default)]
pub struct Prometheus {
    enabled: bool,
    http: Mutex<BTreeMap<(String, &'static str), RouteStats>>,
    webhooks: Arc<WebhookStats>,
}

/// Per `(route, method)` request counts by status, and latency histogram.
#[derive(Default)]
struct RouteStats {
    by_status: BTreeMap<u16, u64>,
    duration: Histogram,
}

impl Prometheus {
    /// Build from the `[metrics]` section.
    pub fn from_config(config: &MetricsConfig) -> Prometheus {
        Prometheus {
            enabled: config.prometheus_enabled,
            ..Prometheus::default()
        }
    }

    /// Whether `GET /metrics` is mounted and HTTP requests are recorded.
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// Counters the webhook dispatcher updates.
    pub fn webhook_stats(&self) -> Arc<WebhookStats> {
        Arc::clone(&self.webhooks)
    }

    /// Record one finished HTTP request.
    pub fn observe_http(&self, method: &Method, route: &str, status: u16, elapsed: Duration) {
        let Ok(mut map) = self.http.lock() else {
            return;
        };
        let key = (route.to_owned(), method_label(method));
        let stats = map.entry(key).or_default();
        *stats.by_status.entry(status).or_insert(0) += 1;
        stats.duration.observe(elapsed.as_secs_f64());
    }

    /// Append the HTTP request families to `e`.
    fn render_http(&self, e: &mut Exposition) {
        let Ok(map) = self.http.lock() else {
            return;
        };
        e.header(
            "slicestream_http_requests_total",
            "HTTP requests by method, matched route template and status code.",
            MetricType::Counter,
        );
        for ((route, method), stats) in map.iter() {
            for (status, count) in &stats.by_status {
                let status = status.to_string();
                e.sample(
                    "slicestream_http_requests_total",
                    &[("method", method), ("route", route), ("status", &status)],
                    *count,
                );
            }
        }
        e.header(
            "slicestream_http_request_duration_seconds",
            "HTTP request latency until the response head, by method and matched route template.",
            MetricType::Histogram,
        );
        for ((route, method), stats) in map.iter() {
            e.histogram(
                "slicestream_http_request_duration_seconds",
                &[("method", method), ("route", route)],
                &stats.duration,
            );
        }
    }
}

/// Bounded method label: the standard methods, anything else `"other"`.
fn method_label(m: &Method) -> &'static str {
    match *m {
        Method::GET => "GET",
        Method::HEAD => "HEAD",
        Method::POST => "POST",
        Method::PUT => "PUT",
        Method::DELETE => "DELETE",
        Method::OPTIONS => "OPTIONS",
        Method::PATCH => "PATCH",
        Method::CONNECT => "CONNECT",
        Method::TRACE => "TRACE",
        _ => "other",
    }
}

/// Middleware recording `slicestream_http_requests_total` and
/// `slicestream_http_request_duration_seconds`. Must be added with
/// `Router::layer` so [`MatchedPath`] is available; requests without one
/// get the route label [`UNMATCHED_ROUTE`].
pub async fn record_http(prod: Arc<ProdState>, req: Request, next: Next) -> Response {
    if !prod.prometheus.enabled() {
        return next.run(req).await;
    }
    let method = req.method().clone();
    let route = req
        .extensions()
        .get::<MatchedPath>()
        .map_or_else(|| UNMATCHED_ROUTE.to_owned(), |p| p.as_str().to_owned());
    let start = Instant::now();
    let res = next.run(req).await;
    prod.prometheus
        .observe_http(&method, &route, res.status().as_u16(), start.elapsed());
    res
}

/// `GET /metrics`: every family in the Prometheus text format.
pub async fn get_metrics(State(state): State<Arc<AppState>>) -> Response {
    let body = render(&state).await;
    let mut res = body.into_response();
    let h = res.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static(CONTENT_TYPE));
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    res
}

/// Render the whole exposition for `state`.
pub async fn render(state: &AppState) -> String {
    let mut e = Exposition::new();
    e.header(
        "slicestream_build_info",
        "Build information; the value is always 1.",
        MetricType::Gauge,
    );
    e.sample(
        "slicestream_build_info",
        &[("version", env!("CARGO_PKG_VERSION"))],
        1u64,
    );

    state.prod.prometheus.render_http(&mut e);
    e.single(
        "slicestream_http_requests_in_flight",
        "HTTP requests currently being served.",
        MetricType::Gauge,
        state.gauges.http_in_flight.load(Ordering::Relaxed),
    );
    e.single(
        "slicestream_ws_streams_active",
        "Open WebSocket series streams.",
        MetricType::Gauge,
        state.gauges.ws_streams.load(Ordering::Relaxed),
    );

    let snapshot = state.metrics.as_ref().and_then(|m| m.latest());
    if let Some(active) = snapshot
        .as_ref()
        .and_then(|s| s.sample.connections.dimse_active)
    {
        e.single(
            "slicestream_dimse_associations_active",
            "Open DIMSE associations.",
            MetricType::Gauge,
            active,
        );
    }

    render_ingest(&mut e, &state.ingestor.stats());

    // The sampler (when enabled) refreshes storage every 5 s; reuse it
    // rather than querying the index on every scrape.
    let storage = match snapshot {
        Some(s) => Some(s.sample.storage),
        None => storage_from_index(&state.ingestor).await,
    };
    if let Some(s) = &storage {
        render_storage(&mut e, s);
    }

    if let Some(cs) = state.ingestor.blobs().cache_stats() {
        render_blob_cache(
            &mut e,
            &BlobCacheSnapshot {
                entries: cs.entries as u64,
                bytes: cs.bytes,
                max_bytes: cs.max_bytes,
                hits: cs.hits,
                misses: cs.misses,
                evictions: cs.evictions,
            },
        );
    }

    if let Some(fc) = frame_cache_snapshot(&state.prod) {
        render_frame_cache(&mut e, &fc);
    }
    if let Some(a) = audit_snapshot(&state.prod) {
        render_audit(&mut e, &a);
    }
    if let Some(comp) = compression_snapshot(&state.prod) {
        render_compression(&mut e, &comp);
    }
    if !state.prod.plugins.is_empty() {
        render_plugins(&mut e, &state.prod.plugins.list());
    }

    render_webhooks(&mut e, &state.prod.prometheus.webhooks);

    let process = tokio::task::spawn_blocking(read_process)
        .await
        .unwrap_or_default();
    render_process(&mut e, &process);

    e.finish()
}

async fn storage_from_index(
    ing: &slicestream_store::Ingestor,
) -> Option<crate::metrics::StorageSample> {
    match tokio::time::timeout(STORAGE_QUERY_TIMEOUT, ing.index().storage_counts()).await {
        Ok(Ok(c)) => Some(crate::metrics::StorageSample {
            objects_bytes: Some(c.objects_bytes),
            objects_count: Some(c.objects_count),
            nifti_count: Some(c.nifti_count),
            nifti_bytes: Some(c.nifti_bytes),
            studies: Some(c.studies),
            stable_studies: Some(c.stable_studies),
            series: Some(c.series),
            instances: Some(c.instances),
            ..Default::default()
        }),
        Ok(Err(e)) => {
            tracing::debug!(error = %e, "prometheus: storage_counts failed");
            None
        }
        Err(_) => {
            tracing::debug!("prometheus: storage_counts timed out");
            None
        }
    }
}

fn render_ingest(e: &mut Exposition, st: &slicestream_store::IngestStats) {
    e.header(
        "slicestream_ingest_instances_total",
        "DICOM ingest outcomes since start.",
        MetricType::Counter,
    );
    for (result, v) in [
        ("stored", st.stored),
        ("duplicate", st.duplicate),
        ("failed", st.failed),
    ] {
        e.sample(
            "slicestream_ingest_instances_total",
            &[("result", result)],
            v,
        );
    }
    e.header(
        "slicestream_ingest_nifti_total",
        "NIfTI ingest outcomes since start.",
        MetricType::Counter,
    );
    for (result, v) in [
        ("stored", st.nifti_stored),
        ("duplicate", st.nifti_duplicate),
    ] {
        e.sample("slicestream_ingest_nifti_total", &[("result", result)], v);
    }
    e.single(
        "slicestream_ingest_bytes_total",
        "Spooled bytes of every successful ingest since start.",
        MetricType::Counter,
        st.bytes,
    );
    let quantiles: Vec<(&str, f64)> = [("0.5", st.latency_p50_ms), ("0.95", st.latency_p95_ms)]
        .into_iter()
        .filter_map(|(q, ms)| ms.map(|ms| (q, ms / 1000.0)))
        .collect();
    if !quantiles.is_empty() {
        e.header(
            "slicestream_ingest_latency_seconds",
            "DICOM ingest latency quantiles over the last 60 s.",
            MetricType::Gauge,
        );
        for (q, secs) in quantiles {
            e.sample(
                "slicestream_ingest_latency_seconds",
                &[("quantile", q)],
                secs,
            );
        }
    }
}

fn render_storage(e: &mut Exposition, s: &crate::metrics::StorageSample) {
    let ints: [(&str, &str, Option<i64>); 8] = [
        ("slicestream_studies", "Indexed studies.", s.studies),
        (
            "slicestream_stable_studies",
            "Indexed studies marked stable.",
            s.stable_studies,
        ),
        ("slicestream_series", "Indexed series.", s.series),
        ("slicestream_instances", "Indexed instances.", s.instances),
        (
            "slicestream_storage_bytes",
            "Bytes over distinct stored DICOM blobs.",
            s.objects_bytes,
        ),
        (
            "slicestream_storage_objects",
            "Distinct stored DICOM blobs.",
            s.objects_count,
        ),
        (
            "slicestream_nifti_volumes",
            "Stored NIfTI volumes.",
            s.nifti_count,
        ),
        (
            "slicestream_nifti_bytes",
            "Bytes over stored NIfTI volumes.",
            s.nifti_bytes,
        ),
    ];
    for (name, help, v) in ints {
        if let Some(v) = v {
            e.single(name, help, MetricType::Gauge, v);
        }
    }
    let uints: [(&str, &str, Option<u64>); 3] = [
        (
            "slicestream_storage_index_bytes",
            "Size of the SQLite index files.",
            s.index_bytes,
        ),
        (
            "slicestream_storage_tmp_bytes",
            "Bytes in the storage tmp directory.",
            s.tmp_bytes,
        ),
        (
            "slicestream_storage_volume_free_bytes",
            "Free bytes on the storage volume.",
            s.volume_free_bytes,
        ),
    ];
    for (name, help, v) in uints {
        if let Some(v) = v {
            e.single(name, help, MetricType::Gauge, v);
        }
    }
}

/// Disk tier blob cache numbers (object-store backends only).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BlobCacheSnapshot {
    pub entries: u64,
    pub bytes: u64,
    pub max_bytes: u64,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
}

fn render_blob_cache(e: &mut Exposition, c: &BlobCacheSnapshot) {
    use MetricType::{Counter, Gauge};
    e.single(
        "slicestream_blob_cache_entries",
        "Blobs in the disk cache.",
        Gauge,
        c.entries,
    );
    e.single(
        "slicestream_blob_cache_bytes",
        "Bytes in the disk cache.",
        Gauge,
        c.bytes,
    );
    e.single(
        "slicestream_blob_cache_max_bytes",
        "Disk cache byte budget.",
        Gauge,
        c.max_bytes,
    );
    e.single(
        "slicestream_blob_cache_hits_total",
        "Disk cache hits.",
        Counter,
        c.hits,
    );
    e.single(
        "slicestream_blob_cache_misses_total",
        "Disk cache misses.",
        Counter,
        c.misses,
    );
    e.single(
        "slicestream_blob_cache_evictions_total",
        "Disk cache evictions.",
        Counter,
        c.evictions,
    );
}

/// In-memory frame cache numbers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FrameCacheSnapshot {
    pub entries: u64,
    pub bytes: u64,
    pub max_bytes: u64,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub inserts: u64,
}

/// The frame cache's stats, `None` while the cache is disabled.
fn frame_cache_snapshot(prod: &ProdState) -> Option<FrameCacheSnapshot> {
    let s = prod.frame_cache.stats();
    (s.max_bytes > 0).then_some(FrameCacheSnapshot {
        entries: s.entries,
        bytes: s.bytes,
        max_bytes: s.max_bytes,
        hits: s.hits,
        misses: s.misses,
        evictions: s.evictions,
        inserts: s.inserts,
    })
}

fn render_frame_cache(e: &mut Exposition, c: &FrameCacheSnapshot) {
    use MetricType::{Counter, Gauge};
    e.single(
        "slicestream_frame_cache_entries",
        "Frames in the in-memory frame cache.",
        Gauge,
        c.entries,
    );
    e.single(
        "slicestream_frame_cache_bytes",
        "Bytes in the in-memory frame cache.",
        Gauge,
        c.bytes,
    );
    e.single(
        "slicestream_frame_cache_max_bytes",
        "In-memory frame cache byte budget.",
        Gauge,
        c.max_bytes,
    );
    e.single(
        "slicestream_frame_cache_hits_total",
        "Frame cache hits.",
        Counter,
        c.hits,
    );
    e.single(
        "slicestream_frame_cache_misses_total",
        "Frame cache misses.",
        Counter,
        c.misses,
    );
    e.single(
        "slicestream_frame_cache_evictions_total",
        "Frame cache evictions.",
        Counter,
        c.evictions,
    );
    e.single(
        "slicestream_frame_cache_inserts_total",
        "Frame cache inserts.",
        Counter,
        c.inserts,
    );
}

/// Audit log writer numbers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AuditSnapshot {
    pub written: u64,
    pub dropped: u64,
}

/// The audit writer's stats, `None` while auditing is disabled.
fn audit_snapshot(prod: &ProdState) -> Option<AuditSnapshot> {
    prod.audit.is_enabled().then(|| {
        let s = prod.audit.stats();
        AuditSnapshot {
            written: s.written,
            dropped: s.dropped,
        }
    })
}

fn render_audit(e: &mut Exposition, a: &AuditSnapshot) {
    e.single(
        "slicestream_audit_events_written_total",
        "Audit events written to the sink.",
        MetricType::Counter,
        a.written,
    );
    e.single(
        "slicestream_audit_events_dropped_total",
        "Audit events dropped (queue full or sink error).",
        MetricType::Counter,
        a.dropped,
    );
}

fn render_plugins(e: &mut Exposition, summaries: &[crate::plugins::PluginSummary]) {
    use MetricType::{Counter, Gauge};
    e.single(
        "slicestream_plugins_loaded",
        "Number of active plugins loaded in the server.",
        Gauge,
        summaries.len() as u64,
    );
    e.header(
        "slicestream_plugin_hook_total",
        "Successful plugin hook executions by plugin and hook.",
        Counter,
    );
    for p in summaries {
        for (hook, val) in [
            ("instance.stored", p.stats.instance_stored_ok),
            ("study.stable", p.stats.study_stable_ok),
            ("deleted", p.stats.deleted_ok),
            ("instance.before_store", p.stats.before_store_ok),
            ("route.decide", p.stats.route_decide_ok),
            ("http", p.stats.http_requests),
        ] {
            e.sample(
                "slicestream_plugin_hook_total",
                &[("plugin", &p.name), ("kind", &p.kind), ("hook", hook)],
                val,
            );
        }
    }
    e.header(
        "slicestream_plugin_hook_errors_total",
        "Failed plugin hook executions by plugin and hook.",
        Counter,
    );
    for p in summaries {
        for (hook, val) in [
            ("instance.stored", p.stats.instance_stored_err),
            ("study.stable", p.stats.study_stable_err),
            ("deleted", p.stats.deleted_err),
            ("instance.before_store", p.stats.before_store_err),
            ("route.decide", p.stats.route_decide_err),
            ("http", p.stats.http_errors),
        ] {
            e.sample(
                "slicestream_plugin_hook_errors_total",
                &[("plugin", &p.name), ("kind", &p.kind), ("hook", hook)],
                val,
            );
        }
    }
    e.header(
        "slicestream_plugin_events_dropped_total",
        "Async plugin events dropped because a plugin queue was full.",
        Counter,
    );
    for p in summaries {
        e.sample(
            "slicestream_plugin_events_dropped_total",
            &[("plugin", &p.name), ("kind", &p.kind)],
            p.stats.events_dropped,
        );
    }
}

/// Verified compression policy numbers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CompressionSnapshot {
    pub frames_compressed: u64,
    pub frames_failed: u64,
    pub raw_bytes: u64,
    pub compressed_bytes: u64,
}

/// Compression policy stats, `None` while `[compression]` is disabled.
fn compression_snapshot(prod: &ProdState) -> Option<CompressionSnapshot> {
    prod.compression.is_enabled().then(|| {
        let s = prod.compression.stats();
        CompressionSnapshot {
            frames_compressed: s.frames_compressed,
            frames_failed: s.frames_failed,
            raw_bytes: s.raw_bytes,
            compressed_bytes: s.compressed_bytes,
        }
    })
}

fn render_compression(e: &mut Exposition, c: &CompressionSnapshot) {
    e.single(
        "slicestream_compression_frames_total",
        "Frames compressed and verified by the compression policy.",
        MetricType::Counter,
        c.frames_compressed,
    );
    e.single(
        "slicestream_compression_errors_total",
        "Frame compression or verification failures.",
        MetricType::Counter,
        c.frames_failed,
    );
    e.single(
        "slicestream_compression_raw_bytes_total",
        "Uncompressed input bytes processed by the compression policy.",
        MetricType::Counter,
        c.raw_bytes,
    );
    e.single(
        "slicestream_compression_compressed_bytes_total",
        "Compressed output bytes produced by the compression policy.",
        MetricType::Counter,
        c.compressed_bytes,
    );
}

fn render_webhooks(e: &mut Exposition, w: &WebhookStats) {
    e.header(
        "slicestream_webhook_deliveries_total",
        "Webhook deliveries by final result (dropped: endpoint queue full).",
        MetricType::Counter,
    );
    for (result, v) in [
        ("delivered", &w.delivered),
        ("failed", &w.failed),
        ("dropped", &w.dropped),
    ] {
        e.sample(
            "slicestream_webhook_deliveries_total",
            &[("result", result)],
            v.load(Ordering::Relaxed),
        );
    }
    e.single(
        "slicestream_webhook_retries_total",
        "Webhook delivery attempts retried after a failure.",
        MetricType::Counter,
        w.retries.load(Ordering::Relaxed),
    );
}

/// Process numbers from `/proc` (all `None` elsewhere).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ProcessStats {
    pub cpu_seconds: Option<f64>,
    pub resident_bytes: Option<u64>,
    pub virtual_bytes: Option<u64>,
    pub start_time_seconds: Option<f64>,
    pub open_fds: Option<u64>,
    pub max_fds: Option<u64>,
    pub threads: Option<u64>,
}

/// Blocking: read our own process numbers.
#[cfg(target_os = "linux")]
fn read_process() -> ProcessStats {
    let read = |p: &str| std::fs::read_to_string(p).ok();
    let btime = read("/proc/stat").and_then(|s| parse_btime(&s));
    let mut ps = read("/proc/self/stat")
        .and_then(|s| parse_stat(&s, btime))
        .unwrap_or_default();
    ps.resident_bytes = read("/proc/self/status").and_then(|s| parse_vm_rss(&s));
    ps.max_fds = read("/proc/self/limits").and_then(|s| parse_max_fds(&s));
    ps.open_fds = std::fs::read_dir("/proc/self/fd")
        .ok()
        .map(|d| d.count() as u64);
    ps
}

#[cfg(not(target_os = "linux"))]
fn read_process() -> ProcessStats {
    ProcessStats::default()
}

/// `btime` (boot time, Unix seconds) from `/proc/stat`.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn parse_btime(stat: &str) -> Option<u64> {
    stat.lines()
        .find_map(|l| l.strip_prefix("btime "))
        .and_then(|v| v.trim().parse().ok())
}

/// CPU time, start time, virtual size and threads from `/proc/self/stat`.
/// `comm` may contain spaces and `)`, so fields are counted from the last
/// `)`.
#[cfg(target_os = "linux")]
fn parse_stat(stat: &str, btime: Option<u64>) -> Option<ProcessStats> {
    let rest = &stat[stat.rfind(')')? + 1..];
    // `rest` starts at field 3 (state); field N is index N - 3.
    let f: Vec<&str> = rest.split_whitespace().collect();
    let num = |n: usize| f.get(n - 3).and_then(|v| v.parse::<u64>().ok());
    let cpu = match (num(14), num(15)) {
        (Some(u), Some(s)) => Some((u + s) as f64 / CLOCK_TICKS_PER_SEC),
        _ => None,
    };
    let start = match (num(22), btime) {
        (Some(ticks), Some(bt)) => Some(bt as f64 + ticks as f64 / CLOCK_TICKS_PER_SEC),
        _ => None,
    };
    Some(ProcessStats {
        cpu_seconds: cpu,
        start_time_seconds: start,
        threads: num(20),
        virtual_bytes: num(23),
        ..ProcessStats::default()
    })
}

/// `VmRSS` (reported in kB) from `/proc/self/status`, in bytes.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn parse_vm_rss(status: &str) -> Option<u64> {
    let v = status.lines().find_map(|l| l.strip_prefix("VmRSS:"))?;
    let kb: u64 = v.split_whitespace().next()?.parse().ok()?;
    Some(kb * 1024)
}

/// Soft `Max open files` limit from `/proc/self/limits`; `None` when
/// unlimited.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn parse_max_fds(limits: &str) -> Option<u64> {
    let v = limits
        .lines()
        .find_map(|l| l.strip_prefix("Max open files"))?;
    v.split_whitespace().next()?.parse().ok()
}

fn render_process(e: &mut Exposition, p: &ProcessStats) {
    use MetricType::{Counter, Gauge};
    if let Some(v) = p.cpu_seconds {
        e.single(
            "process_cpu_seconds_total",
            "Total user and system CPU time spent in seconds.",
            Counter,
            v,
        );
    }
    if let Some(v) = p.resident_bytes {
        e.single(
            "process_resident_memory_bytes",
            "Resident memory size in bytes.",
            Gauge,
            v,
        );
    }
    if let Some(v) = p.virtual_bytes {
        e.single(
            "process_virtual_memory_bytes",
            "Virtual memory size in bytes.",
            Gauge,
            v,
        );
    }
    if let Some(v) = p.open_fds {
        e.single(
            "process_open_fds",
            "Number of open file descriptors.",
            Gauge,
            v,
        );
    }
    if let Some(v) = p.max_fds {
        e.single(
            "process_max_fds",
            "Maximum number of open file descriptors.",
            Gauge,
            v,
        );
    }
    if let Some(v) = p.threads {
        e.single("process_threads", "Number of OS threads.", Gauge, v);
    }
    if let Some(v) = p.start_time_seconds {
        e.single(
            "process_start_time_seconds",
            "Start time of the process since unix epoch in seconds.",
            Gauge,
            v,
        );
    }
}

/// Cumulative-on-render histogram over [`DURATION_BUCKETS`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Histogram {
    /// Observations per bucket (non-cumulative); values above the last
    /// bound are only in `count`.
    buckets: [u64; DURATION_BUCKETS.len()],
    sum: f64,
    count: u64,
}

impl Histogram {
    /// Record one observation (seconds).
    pub fn observe(&mut self, v: f64) {
        if let Some(i) = DURATION_BUCKETS.iter().position(|b| v <= *b) {
            self.buckets[i] += 1;
        }
        self.sum += v;
        self.count += 1;
    }

    /// `(upper bound, cumulative count)` pairs, ending with `+Inf`.
    pub fn cumulative(&self) -> Vec<(f64, u64)> {
        let mut acc = 0;
        let mut out: Vec<(f64, u64)> = DURATION_BUCKETS
            .iter()
            .zip(self.buckets)
            .map(|(b, n)| {
                acc += n;
                (*b, acc)
            })
            .collect();
        out.push((f64::INFINITY, self.count));
        out
    }

    pub fn sum(&self) -> f64 {
        self.sum
    }

    pub fn count(&self) -> u64 {
        self.count
    }
}

/// Metric family type for the `# TYPE` line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetricType {
    Counter,
    Gauge,
    Histogram,
}

impl MetricType {
    fn as_str(self) -> &'static str {
        match self {
            MetricType::Counter => "counter",
            MetricType::Gauge => "gauge",
            MetricType::Histogram => "histogram",
        }
    }
}

/// A sample value, written in the text format's number syntax.
pub trait MetricValue {
    fn write_to(&self, out: &mut String);
}

macro_rules! int_value {
    ($($t:ty),*) => {$(
        impl MetricValue for $t {
            fn write_to(&self, out: &mut String) {
                let _ = write!(out, "{self}");
            }
        }
    )*};
}
int_value!(u64, i64, usize);

impl MetricValue for f64 {
    fn write_to(&self, out: &mut String) {
        out.push_str(&format_float(*self));
    }
}

/// A float in the text format: `NaN`, `+Inf`, `-Inf`, or Rust's shortest
/// round-trip decimal.
pub fn format_float(v: f64) -> String {
    if v.is_nan() {
        "NaN".to_owned()
    } else if v == f64::INFINITY {
        "+Inf".to_owned()
    } else if v == f64::NEG_INFINITY {
        "-Inf".to_owned()
    } else {
        v.to_string()
    }
}

/// Escape a label value: `\` → `\\`, `"` → `\"`, newline → `\n`.
pub fn escape_label_value(v: &str) -> String {
    let mut out = String::with_capacity(v.len());
    for c in v.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
    out
}

/// Escape `# HELP` text: `\` → `\\`, newline → `\n`.
pub fn escape_help(v: &str) -> String {
    v.replace('\\', "\\\\").replace('\n', "\\n")
}

/// Writer for the Prometheus text exposition format 0.0.4. Callers emit
/// each family's [`header`](Exposition::header) once, followed by all of
/// its samples.
#[derive(Default)]
pub struct Exposition {
    out: String,
}

impl Exposition {
    pub fn new() -> Exposition {
        Exposition::default()
    }

    /// `# HELP` and `# TYPE` lines of a family.
    pub fn header(&mut self, name: &str, help: &str, kind: MetricType) {
        let _ = writeln!(self.out, "# HELP {name} {}", escape_help(help));
        let _ = writeln!(self.out, "# TYPE {name} {}", kind.as_str());
    }

    /// One sample line `name{labels} value`.
    pub fn sample(&mut self, name: &str, labels: &[(&str, &str)], value: impl MetricValue) {
        self.out.push_str(name);
        self.write_labels(labels, None);
        self.out.push(' ');
        value.write_to(&mut self.out);
        self.out.push('\n');
    }

    /// A label-less family: header plus one sample.
    pub fn single(&mut self, name: &str, help: &str, kind: MetricType, value: impl MetricValue) {
        self.header(name, help, kind);
        self.sample(name, &[], value);
    }

    /// The `_bucket` (cumulative, ending `le="+Inf"`), `_sum` and `_count`
    /// lines of one histogram series. The header is written separately.
    pub fn histogram(&mut self, name: &str, labels: &[(&str, &str)], h: &Histogram) {
        for (le, n) in h.cumulative() {
            let _ = write!(self.out, "{name}_bucket");
            self.write_labels(labels, Some(&format_float(le)));
            let _ = writeln!(self.out, " {n}");
        }
        let _ = write!(self.out, "{name}_sum");
        self.write_labels(labels, None);
        let _ = writeln!(self.out, " {}", format_float(h.sum()));
        let _ = write!(self.out, "{name}_count");
        self.write_labels(labels, None);
        let _ = writeln!(self.out, " {}", h.count());
    }

    fn write_labels(&mut self, labels: &[(&str, &str)], le: Option<&str>) {
        if labels.is_empty() && le.is_none() {
            return;
        }
        self.out.push('{');
        let mut first = true;
        for (k, v) in labels.iter().copied().chain(le.map(|le| ("le", le))) {
            if !first {
                self.out.push(',');
            }
            first = false;
            let _ = write!(self.out, "{k}=\"{}\"", escape_label_value(v));
        }
        self.out.push('}');
    }

    pub fn finish(self) -> String {
        self.out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn help_and_type_lines() {
        let mut e = Exposition::new();
        e.single(
            "x_total",
            "Line one\nback\\slash",
            MetricType::Counter,
            3u64,
        );
        assert_eq!(
            e.finish(),
            "# HELP x_total Line one\\nback\\\\slash\n# TYPE x_total counter\nx_total 3\n"
        );
    }

    #[test]
    fn label_values_are_escaped() {
        assert_eq!(escape_label_value(r#"a\b"c"#), r#"a\\b\"c"#);
        assert_eq!(escape_label_value("l1\nl2"), "l1\\nl2");
        let mut e = Exposition::new();
        e.sample("m", &[("a", "x\"y"), ("b", "p\\q\nr")], 1u64);
        assert_eq!(e.finish(), "m{a=\"x\\\"y\",b=\"p\\\\q\\nr\"} 1\n");
    }

    #[test]
    fn float_formatting() {
        assert_eq!(format_float(0.005), "0.005");
        assert_eq!(format_float(1.0), "1");
        assert_eq!(format_float(2.5), "2.5");
        assert_eq!(format_float(f64::INFINITY), "+Inf");
        assert_eq!(format_float(f64::NEG_INFINITY), "-Inf");
        assert_eq!(format_float(f64::NAN), "NaN");
        let mut s = String::new();
        (-4i64).write_to(&mut s);
        assert_eq!(s, "-4");
    }

    #[test]
    fn histogram_buckets_are_cumulative() {
        let mut h = Histogram::default();
        for v in [0.001, 0.005, 0.02, 0.3, 7.0, 42.0] {
            h.observe(v);
        }
        let c = h.cumulative();
        assert_eq!(c.len(), DURATION_BUCKETS.len() + 1);
        assert_eq!(c[0], (0.005, 2)); // 0.001 and 0.005 (le is inclusive)
        assert_eq!(c[1], (0.01, 2));
        assert_eq!(c[2], (0.025, 3));
        assert_eq!(c[6], (0.5, 4));
        assert_eq!(c[10], (10.0, 5));
        assert_eq!(c[11], (f64::INFINITY, 6));
        assert!(c.windows(2).all(|w| w[0].1 <= w[1].1));
        assert_eq!(h.count(), 6);
        assert!((h.sum() - 49.326).abs() < 1e-9);

        let mut e = Exposition::new();
        e.histogram("d", &[("route", "/r")], &h);
        let text = e.finish();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines[0], "d_bucket{route=\"/r\",le=\"0.005\"} 2");
        assert_eq!(lines[7], "d_bucket{route=\"/r\",le=\"1\"} 4");
        assert_eq!(lines[11], "d_bucket{route=\"/r\",le=\"+Inf\"} 6");
        assert_eq!(lines[12], "d_sum{route=\"/r\"} 49.326");
        assert_eq!(lines[13], "d_count{route=\"/r\"} 6");
        assert_eq!(lines.len(), 14);
    }

    #[test]
    fn http_observations_group_by_route_method_status() {
        let p = Prometheus::from_config(&MetricsConfig::default());
        assert!(p.enabled());
        let ms = Duration::from_millis;
        p.observe_http(&Method::GET, "/api/series/{uid}", 200, ms(3));
        p.observe_http(&Method::GET, "/api/series/{uid}", 200, ms(30));
        p.observe_http(&Method::GET, "/api/series/{uid}", 404, ms(1));
        p.observe_http(&Method::from_bytes(b"BREW").unwrap(), "other", 404, ms(1));
        let mut e = Exposition::new();
        p.render_http(&mut e);
        let text = e.finish();
        assert!(text.contains(
            "slicestream_http_requests_total{method=\"GET\",route=\"/api/series/{uid}\",status=\"200\"} 2\n"
        ));
        assert!(text.contains(
            "slicestream_http_requests_total{method=\"GET\",route=\"/api/series/{uid}\",status=\"404\"} 1\n"
        ));
        assert!(text.contains(
            "slicestream_http_requests_total{method=\"other\",route=\"other\",status=\"404\"} 1\n"
        ));
        assert!(text.contains(
            "slicestream_http_request_duration_seconds_count{method=\"GET\",route=\"/api/series/{uid}\"} 3\n"
        ));
        assert!(text.contains(
            "slicestream_http_request_duration_seconds_bucket{method=\"GET\",route=\"/api/series/{uid}\",le=\"0.005\"} 2\n"
        ));
        assert_eq!(
            text.matches("# TYPE slicestream_http_requests_total counter")
                .count(),
            1
        );
        assert_eq!(
            text.matches("# TYPE slicestream_http_request_duration_seconds histogram")
                .count(),
            1
        );
    }

    #[test]
    fn default_is_disabled_and_empty() {
        let p = Prometheus::default();
        assert!(!p.enabled());
        let mut e = Exposition::new();
        p.render_http(&mut e);
        let text = e.finish();
        assert!(!text.lines().any(|l| !l.starts_with('#')));
    }

    #[test]
    fn metrics_config_defaults_and_toml() {
        let c = MetricsConfig::default();
        assert!(c.prometheus_enabled);
        assert!(c.prometheus_require_auth);
        let c: MetricsConfig = toml::from_str("prometheus_enabled = false").unwrap();
        assert!(!c.prometheus_enabled);
        assert!(toml::from_str::<MetricsConfig>("bogus = 1").is_err());
    }

    #[test]
    fn webhook_and_cache_sections() {
        let w = WebhookStats::default();
        w.delivered.store(4, Ordering::Relaxed);
        w.dropped.store(1, Ordering::Relaxed);
        let mut e = Exposition::new();
        render_webhooks(&mut e, &w);
        render_frame_cache(
            &mut e,
            &FrameCacheSnapshot {
                hits: 9,
                inserts: 2,
                ..Default::default()
            },
        );
        render_audit(
            &mut e,
            &AuditSnapshot {
                written: 5,
                dropped: 0,
            },
        );
        render_blob_cache(
            &mut e,
            &BlobCacheSnapshot {
                bytes: 10,
                ..Default::default()
            },
        );
        let text = e.finish();
        for want in [
            "slicestream_webhook_deliveries_total{result=\"delivered\"} 4",
            "slicestream_webhook_deliveries_total{result=\"failed\"} 0",
            "slicestream_webhook_deliveries_total{result=\"dropped\"} 1",
            "slicestream_webhook_retries_total 0",
            "slicestream_frame_cache_hits_total 9",
            "slicestream_frame_cache_inserts_total 2",
            "slicestream_audit_events_written_total 5",
            "slicestream_blob_cache_bytes 10",
        ] {
            assert!(text.lines().any(|l| l == want), "missing {want}:\n{text}");
        }
    }

    #[test]
    fn ingest_latency_only_when_known() {
        let mut st = slicestream_store::IngestStats::default();
        let mut e = Exposition::new();
        render_ingest(&mut e, &st);
        assert!(!e.finish().contains("latency"));
        st.stored = 2;
        st.latency_p50_ms = Some(12.0);
        let mut e = Exposition::new();
        render_ingest(&mut e, &st);
        let text = e.finish();
        assert!(text.contains("slicestream_ingest_instances_total{result=\"stored\"} 2\n"));
        assert!(text.contains("slicestream_ingest_latency_seconds{quantile=\"0.5\"} 0.012\n"));
        assert!(!text.contains("quantile=\"0.95\""));
    }

    #[test]
    fn procfs_parsers() {
        assert_eq!(
            parse_btime("cpu 1 2 3\nbtime 1700000000\nprocesses 5\n"),
            Some(1_700_000_000)
        );
        assert_eq!(
            parse_vm_rss("Name:\tx\nVmRSS:\t   2048 kB\n"),
            Some(2048 * 1024)
        );
        let limits = "Limit                     Soft Limit           Hard Limit           Units     \n\
                      Max open files            1024                 524288               files     \n";
        assert_eq!(parse_max_fds(limits), Some(1024));
        let unlimited =
            "Max open files            unlimited            unlimited            files\n";
        assert_eq!(parse_max_fds(unlimited), None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn parse_stat_handles_odd_comm() {
        // Fields 3.. after a comm containing ") (" and spaces.
        let mut fields = vec!["S"]; // 3
        fields.extend(["1"; 10]); // 4..=13
        fields.extend(["250", "150"]); // 14 utime, 15 stime
        fields.extend(["0", "0", "20", "0"]); // 16..=19
        fields.push("7"); // 20 threads
        fields.push("0"); // 21
        fields.push("500"); // 22 starttime
        fields.push("4096"); // 23 vsize
        fields.push("10"); // 24 rss
        let stat = format!("123 (we) (ird name) {}", fields.join(" "));
        let ps = parse_stat(&stat, Some(1000)).unwrap();
        assert_eq!(ps.cpu_seconds, Some(4.0));
        assert_eq!(ps.start_time_seconds, Some(1005.0));
        assert_eq!(ps.threads, Some(7));
        assert_eq!(ps.virtual_bytes, Some(4096));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn reads_own_process() {
        let ps = read_process();
        assert!(ps.resident_bytes.unwrap() > 0);
        assert!(ps.open_fds.unwrap() > 0);
        assert!(ps.cpu_seconds.is_some());
        assert!(ps.start_time_seconds.unwrap() > 1_000_000_000.0);
    }
}
