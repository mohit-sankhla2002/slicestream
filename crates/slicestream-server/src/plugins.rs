//! Extensible plugin hook system (`[[plugins]]`): zero-unsafe Rust [`Plugin`]
//! trait, [`PluginRegistry`] on [`crate::prod::ProdState`], and a built-in
//! out-of-process HTTP/sidecar driver with HMAC-SHA256 payload signing.
//!
//! Out-of-process plugins run as sidecars in any language and receive signed
//! hook callbacks (`instance.stored`, `study.stable`, `route.decide`) and
//! authenticated HTTP requests forwarded from `ANY /api/plugins/{name}/{*path}`,
//! keeping the distroless server image lean with zero dynamic native loading.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, bail};
use axum::Json;
use axum::body::Body;
use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use slicestream_store::{Ingestor, StoredEvent, StudyStableEvent};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::AppState;
use crate::prod::Principal;
use crate::webhooks::sign_payload;

/// Hook fired when a DICOM instance is stored or scanned.
pub const HOOK_INSTANCE_STORED: &str = "instance.stored";
/// Hook fired when a study transitions to stable.
pub const HOOK_STUDY_STABLE: &str = "study.stable";
/// Hook queried to decide outbound routing destinations for a DICOM object.
pub const HOOK_ROUTE_DECIDE: &str = "route.decide";
/// Hook enabling HTTP forwarding on `ANY /api/plugins/{name}/{*path}`.
pub const HOOK_HTTP: &str = "http";

/// Every hook name recognized in `[[plugins]]`.
pub const KNOWN_HOOKS: [&str; 4] = [
    HOOK_INSTANCE_STORED,
    HOOK_STUDY_STABLE,
    HOOK_ROUTE_DECIDE,
    HOOK_HTTP,
];

/// Bounded per-plugin queue capacity for async event hooks.
const PLUGIN_QUEUE_CAP: usize = 256;
/// Maximum time spent draining queued plugin events during graceful shutdown.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
/// Maximum forwarded HTTP request or response body size (16 MiB).
const MAX_PLUGIN_HTTP_BODY: usize = 16 * 1024 * 1024;
/// Maximum plugin name length.
const MAX_PLUGIN_NAME_LEN: usize = 64;

/// Boxed `Send` future returned by async [`Plugin`] trait methods.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Driver kind for a `[[plugins]]` configuration entry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PluginKind {
    /// Out-of-process HTTP/sidecar plugin.
    #[default]
    Http,
}

impl PluginKind {
    pub fn as_str(self) -> &'static str {
        match self {
            PluginKind::Http => "http",
        }
    }
}

/// One `[[plugins]]` entry in the TOML configuration.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PluginConfig {
    /// Unique plugin identifier (mounted under `/api/plugins/{name}/...`).
    pub name: String,
    /// Plugin driver kind (currently `"http"`).
    pub kind: PluginKind,
    /// Whether this plugin is active. Disabled entries are validated but not loaded.
    pub enabled: bool,
    /// Base `http://` or `https://` URL for an HTTP sidecar plugin.
    pub url: String,
    /// Active hooks (`"instance.stored"`, `"study.stable"`, `"route.decide"`, `"http"`).
    pub hooks: Vec<String>,
    /// Optional HMAC-SHA256 signing secret (`X-Slicestream-Signature: sha256=<hex>`).
    pub secret: Option<String>,
    /// Per-request HTTP timeout in seconds (at least 1).
    pub timeout_secs: u64,
    /// When `true` (default), hook errors are logged and skipped instead of failing callers.
    pub fail_open: bool,
    /// Optional static HTTP headers added to every outbound call to this plugin.
    pub headers: BTreeMap<String, String>,
}

impl Default for PluginConfig {
    fn default() -> Self {
        Self {
            name: String::new(),
            kind: PluginKind::Http,
            enabled: true,
            url: String::new(),
            hooks: Vec::new(),
            secret: None,
            timeout_secs: 5,
            fail_open: true,
            headers: BTreeMap::new(),
        }
    }
}

impl std::fmt::Debug for PluginConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PluginConfig")
            .field("name", &self.name)
            .field("kind", &self.kind)
            .field("enabled", &self.enabled)
            .field("url", &self.url)
            .field("hooks", &self.hooks)
            .field("secret", &self.secret.as_deref().map(|_| "<redacted>"))
            .field("timeout_secs", &self.timeout_secs)
            .field("fail_open", &self.fail_open)
            .field("headers", &self.headers)
            .finish()
    }
}

fn is_valid_plugin_name(name: &str) -> bool {
    if name.is_empty() || name.len() > MAX_PLUGIN_NAME_LEN {
        return false;
    }
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    first.is_ascii_alphanumeric()
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

fn has_http_host(url: &str) -> bool {
    let rest = url
        .strip_prefix("http://")
        .or_else(|| url.strip_prefix("https://"));
    rest.is_some_and(|r| !r.is_empty() && !r.starts_with('/'))
}

fn is_loopback_url(url: &str) -> bool {
    let rest = url
        .strip_prefix("http://")
        .or_else(|| url.strip_prefix("https://"))
        .unwrap_or("");
    let authority = rest.split('/').next().unwrap_or("");
    let host = if let Some(bracketed) = authority.strip_prefix('[') {
        bracketed.split(']').next().unwrap_or("")
    } else {
        authority.split(':').next().unwrap_or("")
    };
    host.eq_ignore_ascii_case("localhost") || host == "127.0.0.1" || host == "::1"
}

/// Validate every `[[plugins]]` configuration entry.
pub fn validate_plugins(plugins: &[PluginConfig]) -> anyhow::Result<()> {
    let mut seen_names = BTreeSet::new();
    for (idx, cfg) in plugins.iter().enumerate() {
        if !is_valid_plugin_name(&cfg.name) {
            bail!(
                "[plugins[{idx}]] name must be 1..={MAX_PLUGIN_NAME_LEN} ASCII alphanumeric, '-' or '_' characters starting with an alphanumeric: {:?}",
                cfg.name
            );
        }
        if !seen_names.insert(cfg.name.as_str()) {
            bail!("[plugins[{idx}]] duplicate plugin name {:?}", cfg.name);
        }
        if !has_http_host(&cfg.url) {
            bail!(
                "[plugins[{idx}]] url must start with http:// or https:// and name a host: {:?}",
                cfg.url
            );
        }
        if cfg.timeout_secs == 0 {
            bail!("[plugins[{idx}]] timeout_secs must be at least 1");
        }
        if cfg.hooks.is_empty() {
            bail!("[plugins[{idx}]] hooks must not be empty");
        }
        let mut seen_hooks = BTreeSet::new();
        for hook in &cfg.hooks {
            if !KNOWN_HOOKS.contains(&hook.as_str()) {
                bail!(
                    "[plugins[{idx}]] unknown hook {hook:?}; expected one of {}",
                    KNOWN_HOOKS.join(", ")
                );
            }
            if !seen_hooks.insert(hook.as_str()) {
                bail!("[plugins[{idx}]] duplicate hook {hook:?}");
            }
        }
        if let Some(secret) = &cfg.secret
            && secret.trim().is_empty()
        {
            bail!("[plugins[{idx}]] secret must not be empty when set");
        }
        for (name, value) in &cfg.headers {
            HeaderName::from_bytes(name.as_bytes())
                .with_context(|| format!("[plugins[{idx}]] invalid header name {name:?}"))?;
            HeaderValue::from_str(value)
                .with_context(|| format!("[plugins[{idx}]] invalid header value for {name:?}"))?;
        }
    }
    Ok(())
}

/// Metadata supplied to [`Plugin::on_route_decide`] when evaluating outbound routing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteMeta {
    pub study_instance_uid: String,
    pub series_instance_uid: String,
    pub sop_instance_uid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modality: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub patient_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
}

/// Extension trait implemented by in-process Rust plugins and the built-in
/// [`HttpPlugin`] sidecar driver.
pub trait Plugin: Send + Sync {
    /// Unique identifier for this plugin (used in `/api/plugins/{name}/...` and logs).
    fn name(&self) -> &str;

    /// Driver kind reported by `GET /api/plugins` (e.g. `"http"` or `"native"`).
    fn kind(&self) -> &str {
        "native"
    }

    /// Hooks this plugin subscribes to.
    fn hooks(&self) -> Vec<String> {
        KNOWN_HOOKS.iter().map(|h| (*h).to_owned()).collect()
    }

    /// Invoked after a DICOM instance is stored or scanned.
    fn on_instance_stored<'a>(
        &'a self,
        _event: &'a StoredEvent,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }

    /// Invoked when a study transitions to stable.
    fn on_study_stable<'a>(
        &'a self,
        _event: &'a StudyStableEvent,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }

    /// Return destination targets (e.g. AE titles or route names) for `meta`.
    fn on_route_decide<'a>(
        &'a self,
        _meta: &'a RouteMeta,
    ) -> BoxFuture<'a, Result<Vec<String>, String>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    /// Handle an HTTP request forwarded from `ANY /api/plugins/{name}/{*path}`.
    fn handle_http<'a>(&'a self, _subpath: &'a str, _req: Request) -> BoxFuture<'a, Response> {
        Box::pin(async { StatusCode::NOT_FOUND.into_response() })
    }
}

/// Out-of-process HTTP/sidecar plugin driver built from a `[[plugins]]` entry.
pub struct HttpPlugin {
    name: String,
    base_url: String,
    hooks: Vec<String>,
    secret: Option<String>,
    timeout: Duration,
    custom_headers: Vec<(HeaderName, HeaderValue)>,
    client: reqwest::Client,
}

impl std::fmt::Debug for HttpPlugin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpPlugin")
            .field("name", &self.name)
            .field("base_url", &self.base_url)
            .field("hooks", &self.hooks)
            .field("secret", &self.secret.as_deref().map(|_| "<redacted>"))
            .field("timeout", &self.timeout)
            .finish()
    }
}

impl HttpPlugin {
    /// Construct an HTTP sidecar driver from `config`.
    pub fn from_config(config: &PluginConfig) -> Self {
        let mut builder = reqwest::Client::builder();
        if is_loopback_url(&config.url) {
            builder = builder.no_proxy();
        }
        let client = builder.build().unwrap_or_else(|_| reqwest::Client::new());
        let custom_headers = config
            .headers
            .iter()
            .filter_map(|(k, v)| {
                match (
                    HeaderName::from_bytes(k.as_bytes()),
                    HeaderValue::from_str(v),
                ) {
                    (Ok(name), Ok(val)) => Some((name, val)),
                    _ => {
                        tracing::warn!(
                            plugin = %config.name,
                            header = %k,
                            "ignoring invalid plugin header"
                        );
                        None
                    }
                }
            })
            .collect();
        Self {
            name: config.name.clone(),
            base_url: config.url.trim_end_matches('/').to_owned(),
            hooks: config.hooks.clone(),
            secret: config.secret.clone(),
            timeout: Duration::from_secs(config.timeout_secs.max(1)),
            custom_headers,
            client,
        }
    }

    async fn post_hook_json(
        &self,
        hook: &'static str,
        endpoint_suffix: &'static str,
        data: serde_json::Value,
    ) -> Result<reqwest::Response, String> {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let envelope = serde_json::json!({
            "event": hook,
            "timestamp": timestamp,
            "data": data,
        });
        let body =
            serde_json::to_vec(&envelope).map_err(|e| format!("serialize hook body: {e}"))?;
        let url = format!("{}{}", self.base_url, endpoint_suffix);
        let mut req = self
            .client
            .post(&url)
            .timeout(self.timeout)
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-slicestream-plugin", &self.name)
            .header("x-slicestream-hook", hook);
        for (name, val) in &self.custom_headers {
            req = req.header(name, val);
        }
        if let Some(secret) = self.secret.as_deref() {
            req = req.header("x-slicestream-signature", sign_payload(secret, &body));
        }
        let resp = req
            .body(body)
            .send()
            .await
            .map_err(|e| format!("POST {url}: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!("POST {url}: HTTP {}", resp.status()));
        }
        Ok(resp)
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum RouteDecisionPayload {
    Object { destinations: Vec<String> },
    List(Vec<String>),
}

/// Headers that must not be proxied hop-by-hop or leak raw caller credentials.
fn should_skip_request_header(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "host"
            | "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "trailers"
            | "transfer-encoding"
            | "upgrade"
            | "content-length"
            | "authorization"
            | "cookie"
    )
}

fn should_skip_response_header(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "trailers"
            | "transfer-encoding"
            | "upgrade"
            | "content-length"
    )
}

impl Plugin for HttpPlugin {
    fn name(&self) -> &str {
        &self.name
    }

    fn kind(&self) -> &str {
        PluginKind::Http.as_str()
    }

    fn hooks(&self) -> Vec<String> {
        self.hooks.clone()
    }

    fn on_instance_stored<'a>(
        &'a self,
        event: &'a StoredEvent,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let data = serde_json::json!({
                "series_instance_uid": event.series_instance_uid,
                "sop_instance_uid": event.sop_instance_uid,
            });
            self.post_hook_json(HOOK_INSTANCE_STORED, "/hooks/instance-stored", data)
                .await?;
            Ok(())
        })
    }

    fn on_study_stable<'a>(
        &'a self,
        event: &'a StudyStableEvent,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let data = serde_json::to_value(event)
                .map_err(|e| format!("serialize study.stable event: {e}"))?;
            self.post_hook_json(HOOK_STUDY_STABLE, "/hooks/study-stable", data)
                .await?;
            Ok(())
        })
    }

    fn on_route_decide<'a>(
        &'a self,
        meta: &'a RouteMeta,
    ) -> BoxFuture<'a, Result<Vec<String>, String>> {
        Box::pin(async move {
            let data = serde_json::to_value(meta)
                .map_err(|e| format!("serialize route.decide metadata: {e}"))?;
            let resp = self
                .post_hook_json(HOOK_ROUTE_DECIDE, "/hooks/route-decide", data)
                .await?;
            let bytes = resp
                .bytes()
                .await
                .map_err(|e| format!("reading route.decide response: {e}"))?;
            if bytes.is_empty() {
                return Ok(Vec::new());
            }
            let parsed: RouteDecisionPayload = serde_json::from_slice(&bytes)
                .map_err(|e| format!("invalid route.decide JSON response: {e}"))?;
            let dests = match parsed {
                RouteDecisionPayload::Object { destinations } => destinations,
                RouteDecisionPayload::List(destinations) => destinations,
            };
            Ok(dests)
        })
    }

    fn handle_http<'a>(&'a self, subpath: &'a str, req: Request) -> BoxFuture<'a, Response> {
        Box::pin(async move {
            let trimmed = subpath.trim_start_matches('/');
            let mut url = if trimmed.is_empty() {
                format!("{}/http", self.base_url)
            } else {
                format!("{}/http/{trimmed}", self.base_url)
            };
            if let Some(query) = req.uri().query()
                && !query.is_empty()
            {
                url.push('?');
                url.push_str(query);
            }

            let method = req.method().clone();
            let req_headers: HeaderMap = req.headers().clone();
            let principal = req.extensions().get::<Principal>().cloned();

            let body = match axum::body::to_bytes(req.into_body(), MAX_PLUGIN_HTTP_BODY).await {
                Ok(b) => b,
                Err(_) => {
                    return (
                        StatusCode::PAYLOAD_TOO_LARGE,
                        "plugin request body exceeds limit",
                    )
                        .into_response();
                }
            };

            let mut upstream = self.client.request(method, &url).timeout(self.timeout);
            for (name, value) in &req_headers {
                if !should_skip_request_header(name) {
                    upstream = upstream.header(name, value);
                }
            }
            for (name, value) in &self.custom_headers {
                upstream = upstream.header(name, value);
            }
            upstream = upstream
                .header("x-slicestream-plugin", &self.name)
                .header("x-slicestream-hook", HOOK_HTTP);
            if let Some(p) = principal {
                if let Ok(v) = HeaderValue::from_str(&p.subject) {
                    upstream = upstream.header("x-slicestream-subject", v);
                }
                if !p.roles.is_empty()
                    && let Ok(v) = HeaderValue::from_str(&p.roles.join(","))
                {
                    upstream = upstream.header("x-slicestream-roles", v);
                }
            }
            if let Some(secret) = self.secret.as_deref() {
                upstream = upstream.header("x-slicestream-signature", sign_payload(secret, &body));
            }

            let resp = match upstream.body(body).send().await {
                Ok(r) => r,
                Err(e) if e.is_timeout() => {
                    tracing::warn!(plugin = %self.name, error = %e, "plugin HTTP request timed out");
                    return (StatusCode::GATEWAY_TIMEOUT, "plugin timed out").into_response();
                }
                Err(e) => {
                    tracing::warn!(plugin = %self.name, error = %e, "plugin HTTP request failed");
                    return (StatusCode::BAD_GATEWAY, "plugin upstream error").into_response();
                }
            };

            let status = resp.status();
            let resp_headers = resp.headers().clone();
            let mut resp = resp;
            let mut resp_body = Vec::new();
            loop {
                match resp.chunk().await {
                    Ok(Some(chunk)) => {
                        if resp_body.len() + chunk.len() > MAX_PLUGIN_HTTP_BODY {
                            tracing::warn!(
                                plugin = %self.name,
                                "plugin HTTP response exceeded size limit"
                            );
                            return (
                                StatusCode::BAD_GATEWAY,
                                "plugin response body exceeds limit",
                            )
                                .into_response();
                        }
                        resp_body.extend_from_slice(&chunk);
                    }
                    Ok(None) => break,
                    Err(e) => {
                        tracing::warn!(
                            plugin = %self.name,
                            error = %e,
                            "reading plugin HTTP response failed"
                        );
                        return (StatusCode::BAD_GATEWAY, "plugin upstream read error")
                            .into_response();
                    }
                }
            }

            let mut builder = Response::builder().status(status);
            for (name, value) in &resp_headers {
                if !should_skip_response_header(name) {
                    builder = builder.header(name, value);
                }
            }
            builder
                .body(Body::from(resp_body))
                .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
        })
    }
}

/// Atomic per-plugin hook execution counters.
#[derive(Debug, Default)]
pub struct PluginStats {
    pub instance_stored_ok: AtomicU64,
    pub instance_stored_err: AtomicU64,
    pub study_stable_ok: AtomicU64,
    pub study_stable_err: AtomicU64,
    pub route_decide_ok: AtomicU64,
    pub route_decide_err: AtomicU64,
    pub http_requests: AtomicU64,
    pub http_errors: AtomicU64,
    pub events_dropped: AtomicU64,
}

/// JSON snapshot of a plugin's execution counters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PluginStatsSnapshot {
    pub instance_stored_ok: u64,
    pub instance_stored_err: u64,
    pub study_stable_ok: u64,
    pub study_stable_err: u64,
    pub route_decide_ok: u64,
    pub route_decide_err: u64,
    pub http_requests: u64,
    pub http_errors: u64,
    pub events_dropped: u64,
}

impl PluginStats {
    pub fn snapshot(&self) -> PluginStatsSnapshot {
        PluginStatsSnapshot {
            instance_stored_ok: self.instance_stored_ok.load(Ordering::Relaxed),
            instance_stored_err: self.instance_stored_err.load(Ordering::Relaxed),
            study_stable_ok: self.study_stable_ok.load(Ordering::Relaxed),
            study_stable_err: self.study_stable_err.load(Ordering::Relaxed),
            route_decide_ok: self.route_decide_ok.load(Ordering::Relaxed),
            route_decide_err: self.route_decide_err.load(Ordering::Relaxed),
            http_requests: self.http_requests.load(Ordering::Relaxed),
            http_errors: self.http_errors.load(Ordering::Relaxed),
            events_dropped: self.events_dropped.load(Ordering::Relaxed),
        }
    }
}

/// Public summary of a loaded plugin returned by `GET /api/plugins`.
/// Intentionally omits internal URLs and secrets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PluginSummary {
    pub name: String,
    pub kind: String,
    pub hooks: Vec<String>,
    pub fail_open: bool,
    pub stats: PluginStatsSnapshot,
}

#[derive(Clone)]
struct RegisteredPlugin {
    plugin: Arc<dyn Plugin>,
    hooks: BTreeSet<String>,
    fail_open: bool,
    stats: Arc<PluginStats>,
}

impl RegisteredPlugin {
    fn has_hook(&self, hook: &str) -> bool {
        self.hooks.contains(hook)
    }
}

/// Thread-safe registry of loaded plugins stored on [`crate::prod::ProdState`].
///
/// `Default` constructs an empty registry with zero overhead.
#[derive(Clone, Default)]
pub struct PluginRegistry {
    entries: Arc<RwLock<Vec<RegisteredPlugin>>>,
}

impl std::fmt::Debug for PluginRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PluginRegistry")
            .field("count", &self.len())
            .finish()
    }
}

enum PluginEvent {
    InstanceStored(StoredEvent),
    StudyStable(StudyStableEvent),
}

impl PluginRegistry {
    /// Create an empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Build a registry from `[[plugins]]` config entries, skipping disabled plugins.
    pub fn from_config(configs: &[PluginConfig]) -> Self {
        let registry = Self::new();
        for cfg in configs {
            if !cfg.enabled {
                continue;
            }
            let plugin: Arc<dyn Plugin> = match cfg.kind {
                PluginKind::Http => Arc::new(HttpPlugin::from_config(cfg)),
            };
            if let Err(e) = registry.register_with_fail_open(plugin, cfg.fail_open) {
                tracing::warn!(plugin = %cfg.name, error = %e, "skipping plugin registration");
            }
        }
        registry
    }

    /// Register an in-process Rust plugin with `fail_open = true`.
    pub fn register(&self, plugin: Arc<dyn Plugin>) -> Result<(), String> {
        self.register_with_fail_open(plugin, true)
    }

    /// Register an in-process Rust plugin with explicit `fail_open` behavior.
    pub fn register_with_fail_open(
        &self,
        plugin: Arc<dyn Plugin>,
        fail_open: bool,
    ) -> Result<(), String> {
        let name = plugin.name();
        if !is_valid_plugin_name(name) {
            return Err(format!("invalid plugin name {name:?}"));
        }
        let hooks: BTreeSet<String> = plugin.hooks().into_iter().collect();
        let mut guard = self
            .entries
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if guard.iter().any(|e| e.plugin.name() == name) {
            return Err(format!("plugin {name:?} is already registered"));
        }
        guard.push(RegisteredPlugin {
            plugin,
            hooks,
            fail_open,
            stats: Arc::new(PluginStats::default()),
        });
        Ok(())
    }

    /// Number of registered plugins.
    pub fn len(&self) -> usize {
        self.entries
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }

    /// Whether no plugins are registered.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// List all loaded plugins, their active hooks, and execution counters.
    pub fn list(&self) -> Vec<PluginSummary> {
        let guard = self
            .entries
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard
            .iter()
            .map(|e| PluginSummary {
                name: e.plugin.name().to_owned(),
                kind: e.plugin.kind().to_owned(),
                hooks: e.hooks.iter().cloned().collect(),
                fail_open: e.fail_open,
                stats: e.stats.snapshot(),
            })
            .collect()
    }

    fn snapshot_entries(&self) -> Vec<RegisteredPlugin> {
        self.entries
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn lookup(&self, name: &str) -> Option<RegisteredPlugin> {
        self.entries
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .find(|e| e.plugin.name() == name)
            .cloned()
    }

    /// Invoke `on_instance_stored` on every plugin declaring `"instance.stored"`.
    pub async fn dispatch_instance_stored(&self, event: &StoredEvent) {
        let entries: Vec<RegisteredPlugin> = self
            .snapshot_entries()
            .into_iter()
            .filter(|e| e.has_hook(HOOK_INSTANCE_STORED))
            .collect();
        let futs = entries.into_iter().map(|entry| async move {
            match entry.plugin.on_instance_stored(event).await {
                Ok(()) => {
                    entry
                        .stats
                        .instance_stored_ok
                        .fetch_add(1, Ordering::Relaxed);
                }
                Err(err) => {
                    entry
                        .stats
                        .instance_stored_err
                        .fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        plugin = %entry.plugin.name(),
                        hook = HOOK_INSTANCE_STORED,
                        error = %err,
                        "plugin hook failed"
                    );
                }
            }
        });
        join_all(futs).await;
    }

    /// Invoke `on_study_stable` on every plugin declaring `"study.stable"`.
    pub async fn dispatch_study_stable(&self, event: &StudyStableEvent) {
        let entries: Vec<RegisteredPlugin> = self
            .snapshot_entries()
            .into_iter()
            .filter(|e| e.has_hook(HOOK_STUDY_STABLE))
            .collect();
        let futs = entries.into_iter().map(|entry| async move {
            match entry.plugin.on_study_stable(event).await {
                Ok(()) => {
                    entry.stats.study_stable_ok.fetch_add(1, Ordering::Relaxed);
                }
                Err(err) => {
                    entry.stats.study_stable_err.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        plugin = %entry.plugin.name(),
                        hook = HOOK_STUDY_STABLE,
                        error = %err,
                        "plugin hook failed"
                    );
                }
            }
        });
        join_all(futs).await;
    }

    /// Query every plugin declaring `"route.decide"` and collect deduplicated
    /// routing destinations in registration order.
    ///
    /// A failing plugin with `fail_open = true` is logged and skipped; a
    /// failing plugin with `fail_open = false` returns `Err`.
    pub async fn decide_routes(&self, meta: &RouteMeta) -> Result<Vec<String>, String> {
        let entries: Vec<RegisteredPlugin> = self
            .snapshot_entries()
            .into_iter()
            .filter(|e| e.has_hook(HOOK_ROUTE_DECIDE))
            .collect();
        let mut seen = BTreeSet::new();
        let mut out = Vec::new();
        for entry in entries {
            match entry.plugin.on_route_decide(meta).await {
                Ok(dests) => {
                    entry.stats.route_decide_ok.fetch_add(1, Ordering::Relaxed);
                    for d in dests {
                        let d = d.trim().to_owned();
                        if !d.is_empty() && seen.insert(d.clone()) {
                            out.push(d);
                        }
                    }
                }
                Err(err) => {
                    entry.stats.route_decide_err.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        plugin = %entry.plugin.name(),
                        hook = HOOK_ROUTE_DECIDE,
                        fail_open = entry.fail_open,
                        error = %err,
                        "plugin route.decide hook failed"
                    );
                    if !entry.fail_open {
                        return Err(format!(
                            "plugin {:?} route.decide failed: {err}",
                            entry.plugin.name()
                        ));
                    }
                }
            }
        }
        Ok(out)
    }

    /// Forward an HTTP request to plugin `name` if it is registered and exposes
    /// the `"http"` hook.
    pub async fn handle_http(&self, name: &str, subpath: &str, req: Request) -> Response {
        let Some(entry) = self.lookup(name) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        if !entry.has_hook(HOOK_HTTP) {
            return (StatusCode::NOT_FOUND, "plugin does not expose an http hook").into_response();
        }
        entry.stats.http_requests.fetch_add(1, Ordering::Relaxed);
        let resp = entry.plugin.handle_http(subpath, req).await;
        if resp.status().is_server_error() {
            entry.stats.http_errors.fetch_add(1, Ordering::Relaxed);
        }
        resp
    }

    /// Subscribe to `ingestor.subscribe()` and `ingestor.subscribe_local_stable()`
    /// synchronously and spawn the background event dispatcher when at least one
    /// registered plugin subscribes to `instance.stored` or `study.stable`.
    pub fn spawn_event_worker(
        &self,
        ingestor: Arc<Ingestor>,
        shutdown: CancellationToken,
    ) -> Option<JoinHandle<()>> {
        let subscribers: Vec<RegisteredPlugin> = self
            .snapshot_entries()
            .into_iter()
            .filter(|e| e.has_hook(HOOK_INSTANCE_STORED) || e.has_hook(HOOK_STUDY_STABLE))
            .collect();
        if subscribers.is_empty() {
            return None;
        }

        // Subscribe synchronously so events emitted immediately after startup are never missed.
        let mut stored_rx = ingestor.subscribe();
        let mut stable_rx = ingestor.subscribe_local_stable();

        Some(tokio::spawn(async move {
            let mut workers = Vec::with_capacity(subscribers.len());
            let mut handles = Vec::with_capacity(subscribers.len());
            for entry in subscribers {
                let (tx, mut rx) = mpsc::channel::<PluginEvent>(PLUGIN_QUEUE_CAP);
                let worker_entry = entry.clone();
                let handle = tokio::spawn(async move {
                    while let Some(ev) = rx.recv().await {
                        match ev {
                            PluginEvent::InstanceStored(ref stored) => {
                                match worker_entry.plugin.on_instance_stored(stored).await {
                                    Ok(()) => {
                                        worker_entry
                                            .stats
                                            .instance_stored_ok
                                            .fetch_add(1, Ordering::Relaxed);
                                    }
                                    Err(err) => {
                                        worker_entry
                                            .stats
                                            .instance_stored_err
                                            .fetch_add(1, Ordering::Relaxed);
                                        tracing::warn!(
                                            plugin = %worker_entry.plugin.name(),
                                            hook = HOOK_INSTANCE_STORED,
                                            error = %err,
                                            "plugin hook failed"
                                        );
                                    }
                                }
                            }
                            PluginEvent::StudyStable(ref stable) => {
                                match worker_entry.plugin.on_study_stable(stable).await {
                                    Ok(()) => {
                                        worker_entry
                                            .stats
                                            .study_stable_ok
                                            .fetch_add(1, Ordering::Relaxed);
                                    }
                                    Err(err) => {
                                        worker_entry
                                            .stats
                                            .study_stable_err
                                            .fetch_add(1, Ordering::Relaxed);
                                        tracing::warn!(
                                            plugin = %worker_entry.plugin.name(),
                                            hook = HOOK_STUDY_STABLE,
                                            error = %err,
                                            "plugin hook failed"
                                        );
                                    }
                                }
                            }
                        }
                    }
                });
                workers.push((entry, tx));
                handles.push(handle);
            }

            let mut stored_open = true;
            let mut stable_open = true;
            while stored_open || stable_open {
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    res = stored_rx.recv(), if stored_open => match res {
                        Ok(ev) => {
                            for (entry, tx) in &workers {
                                if entry.has_hook(HOOK_INSTANCE_STORED)
                                    && let Err(err) = tx.try_send(PluginEvent::InstanceStored(ev.clone()))
                                {
                                    entry.stats.events_dropped.fetch_add(1, Ordering::Relaxed);
                                    tracing::warn!(
                                        plugin = %entry.plugin.name(),
                                        hook = HOOK_INSTANCE_STORED,
                                        error = %err,
                                        "dropping plugin event"
                                    );
                                }
                            }
                        }
                        Err(RecvError::Lagged(n)) => {
                            tracing::warn!(missed = n, hook = HOOK_INSTANCE_STORED, "plugin event dispatcher lagged");
                        }
                        Err(RecvError::Closed) => stored_open = false,
                    },
                    res = stable_rx.recv(), if stable_open => match res {
                        Ok(ev) => {
                            for (entry, tx) in &workers {
                                if entry.has_hook(HOOK_STUDY_STABLE)
                                    && let Err(err) = tx.try_send(PluginEvent::StudyStable(ev.clone()))
                                {
                                    entry.stats.events_dropped.fetch_add(1, Ordering::Relaxed);
                                    tracing::warn!(
                                        plugin = %entry.plugin.name(),
                                        hook = HOOK_STUDY_STABLE,
                                        error = %err,
                                        "dropping plugin event"
                                    );
                                }
                            }
                        }
                        Err(RecvError::Lagged(n)) => {
                            tracing::warn!(missed = n, hook = HOOK_STUDY_STABLE, "plugin event dispatcher lagged");
                        }
                        Err(RecvError::Closed) => stable_open = false,
                    },
                }
            }

            // Close channels so per-plugin workers drain queued events and exit.
            drop(workers);
            if tokio::time::timeout(DRAIN_TIMEOUT, join_all(&mut handles))
                .await
                .is_err()
            {
                tracing::warn!("plugin event drain grace period over; aborting remaining tasks");
                for h in handles {
                    h.abort();
                }
            }
        }))
    }
}

/// `GET /api/plugins`: list loaded plugins, active hooks, and execution counters.
pub async fn list_plugins(State(state): State<Arc<AppState>>) -> Response {
    let mut res = Json(state.prod.plugins.list()).into_response();
    res.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    res
}

/// `ANY /api/plugins/{name}`: forward root request to a registered plugin.
pub async fn forward_plugin_root(
    State(state): State<Arc<AppState>>,
    Path(name): Path<String>,
    req: Request,
) -> Response {
    state.prod.plugins.handle_http(&name, "", req).await
}

/// `ANY /api/plugins/{name}/{*path}`: forward subpath request to a registered plugin.
pub async fn forward_plugin_http(
    State(state): State<Arc<AppState>>,
    Path((name, path)): Path<(String, String)>,
    req: Request,
) -> Response {
    state.prod.plugins.handle_http(&name, &path, req).await
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use axum::Router;
    use axum::body::Bytes;
    use axum::http::Method;
    use axum::routing::{any, post};
    use http_body_util::BodyExt;
    use slicestream_core::SchedulerConfig;
    use slicestream_store::StorageConfig;
    use tower::ServiceExt;

    use crate::auth::{AuthConfig, StaticToken};
    use crate::config::{Config, DicomwebConfig, Htj2kConfig, HttpConfig};
    use crate::prod::ProdState;
    use crate::{SeriesCatalog, app, metrics, phantom};

    use super::*;

    struct TestNativePlugin {
        name: String,
        hooks: Vec<String>,
        fail_route: bool,
        stored: Mutex<Vec<String>>,
        stable: Mutex<Vec<String>>,
        routes: Vec<String>,
    }

    impl Plugin for TestNativePlugin {
        fn name(&self) -> &str {
            &self.name
        }

        fn hooks(&self) -> Vec<String> {
            self.hooks.clone()
        }

        fn on_instance_stored<'a>(
            &'a self,
            event: &'a StoredEvent,
        ) -> BoxFuture<'a, Result<(), String>> {
            Box::pin(async move {
                self.stored
                    .lock()
                    .unwrap()
                    .push(event.sop_instance_uid.clone());
                Ok(())
            })
        }

        fn on_study_stable<'a>(
            &'a self,
            event: &'a StudyStableEvent,
        ) -> BoxFuture<'a, Result<(), String>> {
            Box::pin(async move {
                self.stable
                    .lock()
                    .unwrap()
                    .push(event.study_instance_uid.clone());
                Ok(())
            })
        }

        fn on_route_decide<'a>(
            &'a self,
            _meta: &'a RouteMeta,
        ) -> BoxFuture<'a, Result<Vec<String>, String>> {
            Box::pin(async move {
                if self.fail_route {
                    return Err("router unavailable".into());
                }
                Ok(self.routes.clone())
            })
        }

        fn handle_http<'a>(&'a self, subpath: &'a str, req: Request) -> BoxFuture<'a, Response> {
            let subpath = subpath.to_owned();
            Box::pin(async move {
                let method = req.method().as_str().to_owned();
                let query = req.uri().query().unwrap_or("").to_owned();
                Json(serde_json::json!({
                    "plugin": self.name,
                    "method": method,
                    "subpath": subpath,
                    "query": query,
                }))
                .into_response()
            })
        }
    }

    #[test]
    fn config_parsing_redaction_and_validation() {
        let cfg: Config = toml::from_str(
            r#"
[[plugins]]
name = "ai-triage"
kind = "http"
url = "http://127.0.0.1:9100"
hooks = ["instance.stored", "study.stable", "route.decide", "http"]
secret = "super-secret-plugin-key"
timeout_secs = 8
fail_open = false

[plugins.headers]
X-Sidecar-Version = "1"
"#,
        )
        .unwrap();
        assert_eq!(cfg.plugins.len(), 1);
        assert!(cfg.validate().is_ok());

        let p = &cfg.plugins[0];
        assert_eq!(p.name, "ai-triage");
        assert_eq!(p.kind, PluginKind::Http);
        assert!(p.enabled);
        assert_eq!(p.timeout_secs, 8);
        assert!(!p.fail_open);
        assert_eq!(
            p.headers.get("X-Sidecar-Version").map(String::as_str),
            Some("1")
        );

        let dbg = format!("{p:?}");
        assert!(!dbg.contains("super-secret-plugin-key"), "{dbg}");
        assert!(dbg.contains("<redacted>"), "{dbg}");

        // Unknown field rejected.
        let err = toml::from_str::<Config>(
            "[[plugins]]\nname = \"x\"\nurl = \"http://127.0.0.1:9100\"\nhooks = [\"http\"]\nbogus = 1\n",
        )
        .unwrap_err();
        assert!(err.to_string().contains("unknown field"), "{err}");
    }

    #[test]
    fn validation_rejects_invalid_plugins() {
        let valid = PluginConfig {
            name: "my_plugin-1".into(),
            url: "http://127.0.0.1:9100".into(),
            hooks: vec![HOOK_HTTP.into()],
            ..Default::default()
        };
        assert!(validate_plugins(&[valid.clone()]).is_ok());

        // Duplicate names.
        assert!(validate_plugins(&[valid.clone(), valid.clone()]).is_err());

        // Bad name (traversal / empty / leading dash).
        for bad_name in ["", "../etc", "a/b", "-lead", "has space"] {
            let mut p = valid.clone();
            p.name = bad_name.into();
            assert!(validate_plugins(&[p]).is_err(), "accepted {bad_name:?}");
        }

        // Bad URL.
        let mut p = valid.clone();
        p.url = "ftp://example.org".into();
        assert!(validate_plugins(&[p]).is_err());

        // Zero timeout.
        let mut p = valid.clone();
        p.timeout_secs = 0;
        assert!(validate_plugins(&[p]).is_err());

        // Empty hooks / unknown hook / duplicate hook.
        let mut p = valid.clone();
        p.hooks.clear();
        assert!(validate_plugins(&[p]).is_err());

        let mut p = valid.clone();
        p.hooks = vec!["study.deleted".into()];
        assert!(validate_plugins(&[p]).is_err());

        let mut p = valid.clone();
        p.hooks = vec![HOOK_HTTP.into(), HOOK_HTTP.into()];
        assert!(validate_plugins(&[p]).is_err());

        // Blank secret.
        let mut p = valid.clone();
        p.secret = Some("   ".into());
        assert!(validate_plugins(&[p]).is_err());
    }

    #[tokio::test]
    async fn native_plugin_route_decide_fail_open_and_fail_closed() {
        let registry = PluginRegistry::new();
        let p1 = Arc::new(TestNativePlugin {
            name: "p1".into(),
            hooks: vec![HOOK_ROUTE_DECIDE.into()],
            fail_route: false,
            stored: Mutex::new(Vec::new()),
            stable: Mutex::new(Vec::new()),
            routes: vec!["PACS_A".into(), "PACS_B".into()],
        });
        let p2_fail_open = Arc::new(TestNativePlugin {
            name: "p2".into(),
            hooks: vec![HOOK_ROUTE_DECIDE.into()],
            fail_route: true,
            stored: Mutex::new(Vec::new()),
            stable: Mutex::new(Vec::new()),
            routes: Vec::new(),
        });
        let p3 = Arc::new(TestNativePlugin {
            name: "p3".into(),
            hooks: vec![HOOK_ROUTE_DECIDE.into()],
            fail_route: false,
            stored: Mutex::new(Vec::new()),
            stable: Mutex::new(Vec::new()),
            routes: vec!["PACS_B".into(), "AI_NODE".into()],
        });
        registry.register(p1).unwrap();
        registry
            .register_with_fail_open(p2_fail_open, true)
            .unwrap();
        registry.register(p3).unwrap();

        let meta = RouteMeta {
            study_instance_uid: "1.2.3".into(),
            series_instance_uid: "1.2.3.4".into(),
            sop_instance_uid: "1.2.3.4.5".into(),
            modality: Some("CT".into()),
            patient_id: Some("P1".into()),
            source: Some("stow".into()),
        };

        // p2 fails open, so p1 + p3 destinations are returned deduplicated in order.
        let dests = registry.decide_routes(&meta).await.unwrap();
        assert_eq!(dests, vec!["PACS_A", "PACS_B", "AI_NODE"]);

        // Now add a fail-closed failing plugin -> decide_routes returns Err.
        let p4_fail_closed = Arc::new(TestNativePlugin {
            name: "p4".into(),
            hooks: vec![HOOK_ROUTE_DECIDE.into()],
            fail_route: true,
            stored: Mutex::new(Vec::new()),
            stable: Mutex::new(Vec::new()),
            routes: Vec::new(),
        });
        registry
            .register_with_fail_open(p4_fail_closed, false)
            .unwrap();
        assert!(registry.decide_routes(&meta).await.is_err());
    }

    #[tokio::test]
    async fn http_plugin_sidecar_hooks_hmac_and_http_proxy_with_auth() {
        let secret = "test-plugin-hmac-secret";
        let captured = Arc::new(Mutex::new(Vec::<(String, String, String, String)>::new()));
        let cap_stored = Arc::clone(&captured);
        let cap_stable = Arc::clone(&captured);
        let cap_route = Arc::clone(&captured);
        let cap_http = Arc::clone(&captured);

        let sidecar = Router::new()
            .route(
                "/hooks/instance-stored",
                post(move |headers: HeaderMap, body: Bytes| {
                    let cap = Arc::clone(&cap_stored);
                    async move {
                        let sig = headers
                            .get("x-slicestream-signature")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_owned();
                        assert_eq!(sig, sign_payload(secret, &body));
                        let hook = headers
                            .get("x-slicestream-hook")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_owned();
                        cap.lock().unwrap().push((
                            hook,
                            sig,
                            String::from_utf8_lossy(&body).into_owned(),
                            String::new(),
                        ));
                        StatusCode::OK
                    }
                }),
            )
            .route(
                "/hooks/study-stable",
                post(move |headers: HeaderMap, body: Bytes| {
                    let cap = Arc::clone(&cap_stable);
                    async move {
                        let sig = headers
                            .get("x-slicestream-signature")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_owned();
                        assert_eq!(sig, sign_payload(secret, &body));
                        let hook = headers
                            .get("x-slicestream-hook")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_owned();
                        cap.lock().unwrap().push((
                            hook,
                            sig,
                            String::from_utf8_lossy(&body).into_owned(),
                            String::new(),
                        ));
                        StatusCode::OK
                    }
                }),
            )
            .route(
                "/hooks/route-decide",
                post(move |headers: HeaderMap, body: Bytes| {
                    let cap = Arc::clone(&cap_route);
                    async move {
                        let sig = headers
                            .get("x-slicestream-signature")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_owned();
                        assert_eq!(sig, sign_payload(secret, &body));
                        cap.lock().unwrap().push((
                            HOOK_ROUTE_DECIDE.to_owned(),
                            sig,
                            String::from_utf8_lossy(&body).into_owned(),
                            String::new(),
                        ));
                        Json(serde_json::json!({ "destinations": ["WORKSTATION1", "AI_ROUTER"] }))
                    }
                }),
            )
            .route(
                "/http/{*rest}",
                any(move |Path(rest): Path<String>, req: Request| {
                    let cap = Arc::clone(&cap_http);
                    async move {
                        let method = req.method().as_str().to_owned();
                        let query = req.uri().query().unwrap_or("").to_owned();
                        let subject = req
                            .headers()
                            .get("x-slicestream-subject")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_owned();
                        // Caller's raw Authorization header must NOT be forwarded.
                        assert!(req.headers().get(header::AUTHORIZATION).is_none());
                        let sig = req
                            .headers()
                            .get("x-slicestream-signature")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_owned();
                        let body = axum::body::to_bytes(req.into_body(), 1024 * 1024)
                            .await
                            .unwrap();
                        assert_eq!(sig, sign_payload(secret, &body));
                        cap.lock().unwrap().push((
                            HOOK_HTTP.to_owned(),
                            sig,
                            rest.clone(),
                            subject.clone(),
                        ));
                        (
                            StatusCode::CREATED,
                            [(
                                HeaderName::from_static("x-from-plugin"),
                                HeaderValue::from_static("yes"),
                            )],
                            Json(serde_json::json!({
                                "method": method,
                                "rest": rest,
                                "query": query,
                                "subject": subject,
                                "echo": String::from_utf8_lossy(&body),
                            })),
                        )
                    }
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let sidecar_task = tokio::spawn(async move {
            let _ = axum::serve(listener, sidecar).await;
        });

        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        phantom::write_phantom(&src, 1, 16).unwrap();

        let cfg = Config {
            storage: StorageConfig {
                root: dir.path().join("store"),
                ..StorageConfig::default()
            },
            auth: AuthConfig {
                enabled: true,
                static_tokens: vec![
                    StaticToken {
                        token: "reader-tok".into(),
                        subject: "bob-reader".into(),
                        roles: vec!["reader".into()],
                    },
                    StaticToken {
                        token: "admin-tok".into(),
                        subject: "alice-admin".into(),
                        roles: vec!["admin".into()],
                    },
                ],
                ..AuthConfig::default()
            },
            plugins: vec![PluginConfig {
                name: "triage".into(),
                kind: PluginKind::Http,
                enabled: true,
                url: format!("http://{addr}"),
                hooks: KNOWN_HOOKS.iter().map(|s| (*s).to_owned()).collect(),
                secret: Some(secret.into()),
                timeout_secs: 5,
                fail_open: true,
                headers: BTreeMap::new(),
            }],
            ..Config::default()
        };
        cfg.validate().unwrap();

        let prod = ProdState::from_config(&cfg);
        let ingestor = Ingestor::open(cfg.storage.clone()).await.unwrap();
        let shutdown = CancellationToken::new();
        let worker = prod
            .plugins
            .spawn_event_worker(Arc::clone(&ingestor), shutdown.clone())
            .expect("worker spawned");

        // Trigger instance.stored and study.stable through Ingestor.
        ingestor
            .import_file(&src.join("IM00001.dcm"))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let stable_events = ingestor
            .check_stable_studies(Duration::ZERO, 16)
            .await
            .unwrap();
        assert_eq!(stable_events.len(), 1);

        // Wait until both event hooks arrive at sidecar.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let count = captured.lock().unwrap().len();
            if count >= 2 || tokio::time::Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        {
            let events = captured.lock().unwrap();
            assert!(events.iter().any(|e| e.0 == HOOK_INSTANCE_STORED));
            assert!(events.iter().any(|e| e.0 == HOOK_STUDY_STABLE));
        }

        // Test route.decide against sidecar.
        let dests = prod
            .plugins
            .decide_routes(&RouteMeta {
                study_instance_uid: "1.2.3".into(),
                series_instance_uid: "1.2.3.4".into(),
                sop_instance_uid: "1.2.3.4.5".into(),
                modality: Some("CT".into()),
                patient_id: None,
                source: Some("dimse".into()),
            })
            .await
            .unwrap();
        assert_eq!(dests, vec!["WORKSTATION1", "AI_ROUTER"]);

        // Test HTTP API routes under [auth].
        let catalog = SeriesCatalog::new(Arc::clone(&ingestor));
        let state = Arc::new(AppState {
            catalog,
            ingestor,
            scheduler: SchedulerConfig::default(),
            http: HttpConfig::default(),
            dicomweb: DicomwebConfig::default(),
            htj2k: Htj2kConfig::default(),
            metrics: None,
            gauges: Arc::new(metrics::Gauges::default()),
            archives: None,
            prod: Arc::clone(&prod),
        });
        let router = app(state);

        // Unauthenticated GET /api/plugins -> 401.
        let res = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/plugins")
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

        // Reader POST /api/plugins/triage/v1/infer -> 403 (mutating requires admin).
        let res = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/plugins/triage/v1/infer?model=lung")
                    .header(header::HOST, "localhost")
                    .header(header::AUTHORIZATION, "Bearer reader-tok")
                    .body(Body::from("payload"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN);

        // Admin POST /api/plugins/triage/v1/infer -> 201 proxied from sidecar.
        let res = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/plugins/triage/v1/infer?model=lung")
                    .header(header::HOST, "localhost")
                    .header(header::AUTHORIZATION, "Bearer admin-tok")
                    .body(Body::from("hello-sidecar"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CREATED);
        assert_eq!(
            res.headers()
                .get("x-from-plugin")
                .and_then(|v| v.to_str().ok()),
            Some("yes")
        );
        let body_bytes = res.into_body().collect().await.unwrap().to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
        assert_eq!(json["method"], "POST");
        assert_eq!(json["rest"], "v1/infer");
        assert_eq!(json["query"], "model=lung");
        assert_eq!(json["subject"], "alice-admin");
        assert_eq!(json["echo"], "hello-sidecar");

        // Unknown plugin -> 404.
        let res = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/plugins/does-not-exist/ping")
                    .header(header::HOST, "localhost")
                    .header(header::AUTHORIZATION, "Bearer reader-tok")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);

        // Reader GET /api/plugins -> 200 with summary & stats (no URL or secret).
        let res = router
            .oneshot(
                Request::builder()
                    .uri("/api/plugins")
                    .header(header::HOST, "localhost")
                    .header(header::AUTHORIZATION, "Bearer reader-tok")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let list_bytes = res.into_body().collect().await.unwrap().to_bytes();
        let list_text = String::from_utf8_lossy(&list_bytes);
        assert!(!list_text.contains(secret));
        assert!(!list_text.contains(&addr.to_string()));
        let list: Vec<PluginSummary> = serde_json::from_slice(&list_bytes).unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].name, "triage");
        assert_eq!(list[0].kind, "http");
        assert_eq!(list[0].stats.instance_stored_ok, 1);
        assert_eq!(list[0].stats.study_stable_ok, 1);
        assert_eq!(list[0].stats.route_decide_ok, 1);
        assert_eq!(list[0].stats.http_requests, 1);
        assert_eq!(list[0].stats.http_errors, 0);

        shutdown.cancel();
        let _ = worker.await;
        sidecar_task.abort();
    }

    #[test]
    fn example_toml_parses_and_validates() {
        let path =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../slicestream.example.toml");
        let cfg =
            Config::load(Some(&path)).expect("slicestream.example.toml must parse and validate");
        assert!(cfg.plugins.is_empty());
    }
}
