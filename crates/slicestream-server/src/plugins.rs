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
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, bail};
use axum::Json;
use axum::body::Body;
use axum::extract::ws::{Message as AxumWsMessage, WebSocket as AxumWebSocket, WebSocketUpgrade};
use axum::extract::{FromRequestParts, Path, Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use futures_util::future::join_all;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use slicestream_store::{DeleteScope, DeletedEvent, Ingestor, StoredEvent, StudyStableEvent};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message as TungMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_util::sync::CancellationToken;

use crate::AppState;
use crate::events::{ALL_EVENTS, EventBus, ServerEvent};
use crate::prod::Principal;
use crate::webhooks::sign_payload;

/// Hook fired when a DICOM instance is stored or scanned.
pub const HOOK_INSTANCE_STORED: &str = "instance.stored";
/// Hook fired when a study transitions to stable.
pub const HOOK_STUDY_STABLE: &str = "study.stable";
/// Hook fired when a study is deleted.
pub const HOOK_STUDY_DELETED: &str = "study.deleted";
/// Hook fired when a series is deleted.
pub const HOOK_SERIES_DELETED: &str = "series.deleted";
/// Hook fired when an instance is deleted.
pub const HOOK_INSTANCE_DELETED: &str = "instance.deleted";
/// Hook fired when a study is anonymized via `POST /api/studies/{study}/anonymize`.
pub const HOOK_STUDY_ANONYMIZED: &str = "study.anonymized";
/// Hook fired when a study is modified via `POST /api/studies/{study}/modify`.
pub const HOOK_STUDY_MODIFIED: &str = "study.modified";
/// Hook fired when an auto-routing job finishes successfully.
pub const HOOK_ROUTING_COMPLETED: &str = "routing.completed";
/// Hook fired when an auto-routing job exhausts retries and fails.
pub const HOOK_ROUTING_FAILED: &str = "routing.failed";
/// Hook fired when an archive upload job completes.
pub const HOOK_ARCHIVE_COMPLETED: &str = "archive.completed";
/// Hook fired when an archive upload job fails or is aborted.
pub const HOOK_ARCHIVE_FAILED: &str = "archive.failed";
/// Synchronous pre-ingest validation / QA filter hook.
pub const HOOK_INSTANCE_BEFORE_STORE: &str = "instance.before_store";
/// Hook queried to decide outbound routing destinations for a DICOM object.
pub const HOOK_ROUTE_DECIDE: &str = "route.decide";
/// Hook enabling HTTP and WebSocket forwarding on `ANY /api/plugins/{name}/{*path}`.
pub const HOOK_HTTP: &str = "http";

/// Every hook name recognized in `[[plugins]]` and `plugin.toml`.
pub const KNOWN_HOOKS: [&str; 14] = [
    HOOK_INSTANCE_STORED,
    HOOK_STUDY_STABLE,
    HOOK_STUDY_DELETED,
    HOOK_SERIES_DELETED,
    HOOK_INSTANCE_DELETED,
    HOOK_STUDY_ANONYMIZED,
    HOOK_STUDY_MODIFIED,
    HOOK_ROUTING_COMPLETED,
    HOOK_ROUTING_FAILED,
    HOOK_ARCHIVE_COMPLETED,
    HOOK_ARCHIVE_FAILED,
    HOOK_INSTANCE_BEFORE_STORE,
    HOOK_ROUTE_DECIDE,
    HOOK_HTTP,
];

/// Bounded per-plugin queue capacity for async event hooks.
const PLUGIN_QUEUE_CAP: usize = 256;
/// Maximum time spent draining queued plugin events during graceful shutdown.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
/// Maximum forwarded HTTP request or response body size (16 MiB).
pub(crate) const MAX_PLUGIN_HTTP_BODY: usize = 16 * 1024 * 1024;
/// Maximum plugin name length.
const MAX_PLUGIN_NAME_LEN: usize = 64;

/// Boxed `Send` future returned by async [`Plugin`] trait methods.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Driver kind for a `[[plugins]]` or `plugin.toml` entry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PluginKind {
    /// Out-of-process external HTTP/sidecar plugin.
    #[default]
    Http,
    /// Supervised local executable communicating over ephemeral loopback HTTP.
    Exec,
    /// Sandboxed WASI Preview 2 (`.wasm`) component running in-process.
    Wasm,
}

impl PluginKind {
    pub fn as_str(self) -> &'static str {
        match self {
            PluginKind::Http => "http",
            PluginKind::Exec => "exec",
            PluginKind::Wasm => "wasm",
        }
    }
}

/// Restart behavior for supervised `kind = "exec"` plugins.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RestartPolicy {
    #[default]
    OnFailure,
    Never,
}

/// One `[[plugins]]` entry in the TOML configuration (or materialized from `plugin.toml`).
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PluginConfig {
    /// Unique plugin identifier (mounted under `/api/plugins/{name}/...`).
    pub name: String,
    /// Plugin driver kind (`"http"`, `"exec"`, or `"wasm"`).
    pub kind: PluginKind,
    /// Whether this plugin is active. Disabled entries are validated but not loaded.
    pub enabled: bool,
    /// Base `http://` or `https://` URL for `kind = "http"`.
    pub url: String,
    /// Active hooks (`instance.stored`, `study.stable`, `study.deleted`, `series.deleted`,
    /// `instance.deleted`, `instance.before_store`, `route.decide`, `http`).
    pub hooks: Vec<String>,
    /// Optional HMAC-SHA256 signing secret (`X-Slicestream-Signature: sha256=<hex>`).
    pub secret: Option<String>,
    /// Per-request timeout in seconds (at least 1).
    pub timeout_secs: u64,
    /// When `true` (default), hook errors are logged and skipped instead of failing callers.
    pub fail_open: bool,
    /// Optional static HTTP headers added to every outbound call (`kind = "http"`).
    pub headers: BTreeMap<String, String>,
    /// Executable command + arguments (`kind = "exec"`).
    pub command: Vec<String>,
    /// Optional working directory for `kind = "exec"`.
    pub working_dir: Option<PathBuf>,
    /// Optional extra environment variables for `kind = "exec"`.
    pub env: BTreeMap<String, String>,
    /// Restart policy for `kind = "exec"`.
    pub restart_policy: RestartPolicy,
    /// Maximum consecutive restarts for `kind = "exec"`.
    pub max_restarts: u32,
    /// Path to a compiled WASI P2 `.wasm` component (`kind = "wasm"`).
    pub wasm_path: Option<PathBuf>,
    /// Linear memory budget in MiB for `kind = "wasm"` (default 64).
    pub max_memory_mb: u32,
    /// Instruction fuel limit per call for `kind = "wasm"` (default 50_000_000).
    pub max_fuel: u64,
    /// Free-form plugin configuration forwarded as JSON (`exec` and `wasm`).
    pub config: serde_json::Value,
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
            command: Vec::new(),
            working_dir: None,
            env: BTreeMap::new(),
            restart_policy: RestartPolicy::OnFailure,
            max_restarts: 5,
            wasm_path: None,
            max_memory_mb: 64,
            max_fuel: 50_000_000,
            config: serde_json::Value::Object(serde_json::Map::new()),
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
            .field("command", &self.command)
            .field("working_dir", &self.working_dir)
            .field("wasm_path", &self.wasm_path)
            .field("max_memory_mb", &self.max_memory_mb)
            .field("max_fuel", &self.max_fuel)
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
        match cfg.kind {
            PluginKind::Http => {
                if !has_http_host(&cfg.url) {
                    bail!(
                        "[plugins[{idx}]] url must start with http:// or https:// and name a host: {:?}",
                        cfg.url
                    );
                }
            }
            PluginKind::Exec => {
                if cfg.command.is_empty() || cfg.command[0].trim().is_empty() {
                    bail!("[plugins[{idx}]] exec plugin requires a non-empty command");
                }
            }
            PluginKind::Wasm => {
                if cfg
                    .wasm_path
                    .as_ref()
                    .is_none_or(|p| p.as_os_str().is_empty())
                {
                    bail!("[plugins[{idx}]] wasm plugin requires wasm_path");
                }
                if cfg.max_memory_mb == 0 {
                    bail!("[plugins[{idx}]] max_memory_mb must be at least 1");
                }
                if cfg.max_fuel == 0 {
                    bail!("[plugins[{idx}]] max_fuel must be at least 1");
                }
            }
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

/// Metadata supplied to [`Plugin::on_before_store`] prior to committing a DICOM instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeforeStoreMeta {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sop_instance_uid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub series_instance_uid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub study_instance_uid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sop_class_uid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transfer_syntax_uid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modality: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub patient_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub study_description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub calling_ae: Option<String>,
}

/// Decision returned by [`Plugin::on_before_store`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "lowercase")]
pub enum BeforeStoreDecision {
    Accept,
    Reject {
        #[serde(default = "default_reject_status")]
        status: u16,
        #[serde(default = "default_reject_reason")]
        reason: String,
    },
}

fn default_reject_status() -> u16 {
    422
}

fn default_reject_reason() -> String {
    "rejected by plugin".to_owned()
}

/// Live health status returned by `GET /api/plugins/{name}/health`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PluginHealth {
    pub name: String,
    pub kind: String,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    pub restarts: u64,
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

/// Upstream WebSocket connection target returned by [`Plugin::ws_target`]
/// when a plugin supports bidirectional WebSocket tunneling over
/// `GET /api/plugins/{name}/{*path}`.
#[derive(Debug, Clone)]
pub struct PluginWsTarget {
    pub url: String,
    pub secret: Option<String>,
    pub custom_headers: Vec<(HeaderName, HeaderValue)>,
}

/// Extension trait implemented by in-process Rust plugins, [`HttpPlugin`],
/// [`crate::plugin_exec::ExecPlugin`], and [`crate::plugin_wasm::WasmPlugin`].
pub trait Plugin: Send + Sync {
    /// Unique identifier for this plugin (used in `/api/plugins/{name}/...` and logs).
    fn name(&self) -> &str;

    /// Driver kind reported by `GET /api/plugins` (e.g. `"http"`, `"exec"`, `"wasm"`, `"native"`).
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

    /// Invoked when a study, series, or instance is deleted.
    fn on_deleted<'a>(&'a self, _event: &'a DeletedEvent) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }

    /// Generic lifecycle hook for newer events (`study.anonymized`, `study.modified`,
    /// `routing.completed`, `routing.failed`, `archive.completed`, `archive.failed`,
    /// and enriched JSON events).
    fn on_event<'a>(
        &'a self,
        _event: &'a str,
        _data: &'a serde_json::Value,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }

    /// Unified dispatch entry point invoked by the [`EventBus`] plugin worker.
    ///
    /// Default implementation routes the 5 original store events to the typed
    /// trait methods (preserving compatibility with in-process Rust and WASM
    /// plugins) and routes all newer events to [`Self::on_event`].
    fn on_server_event<'a>(&'a self, event: &'a ServerEvent) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            match event.event.as_str() {
                HOOK_INSTANCE_STORED => {
                    let stored = StoredEvent {
                        series_instance_uid: event
                            .data
                            .get("series_instance_uid")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or("")
                            .to_owned(),
                        sop_instance_uid: event
                            .data
                            .get("sop_instance_uid")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or("")
                            .to_owned(),
                    };
                    self.on_instance_stored(&stored).await
                }
                HOOK_STUDY_STABLE => {
                    let s = |k: &str| {
                        event
                            .data
                            .get(k)
                            .and_then(serde_json::Value::as_str)
                            .map(str::to_owned)
                    };
                    let stable = StudyStableEvent {
                        study_instance_uid: s("study_instance_uid").unwrap_or_default(),
                        patient_id: s("patient_id").unwrap_or_default(),
                        patient_name: s("patient_name"),
                        study_date: s("study_date"),
                        study_description: s("study_description"),
                        series_count: event
                            .data
                            .get("series_count")
                            .and_then(serde_json::Value::as_i64)
                            .unwrap_or(0),
                        instance_count: event
                            .data
                            .get("instance_count")
                            .and_then(serde_json::Value::as_i64)
                            .unwrap_or(0),
                        stable_at: s("stable_at").unwrap_or_default(),
                    };
                    self.on_study_stable(&stable).await
                }
                HOOK_STUDY_DELETED | HOOK_SERIES_DELETED | HOOK_INSTANCE_DELETED => {
                    let deleted: DeletedEvent = serde_json::from_value(event.data.clone())
                        .map_err(|e| format!("deserialize deleted event: {e}"))?;
                    self.on_deleted(&deleted).await
                }
                other => self.on_event(other, &event.data).await,
            }
        })
    }

    /// Resolve an upstream WebSocket URL when a caller upgrades
    /// `GET /api/plugins/{name}/{*path}` with `Upgrade: websocket`.
    fn ws_target<'a>(
        &'a self,
        _subpath: &'a str,
        _query: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Option<PluginWsTarget>, String>> {
        Box::pin(async { Ok(None) })
    }

    /// Synchronous pre-ingest filter/QA hook.
    fn on_before_store<'a>(
        &'a self,
        _meta: &'a BeforeStoreMeta,
    ) -> BoxFuture<'a, Result<BeforeStoreDecision, String>> {
        Box::pin(async { Ok(BeforeStoreDecision::Accept) })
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

    /// Report live plugin health for `GET /api/plugins/{name}/health`.
    fn health<'a>(&'a self) -> BoxFuture<'a, PluginHealth> {
        let name = self.name().to_owned();
        let kind = self.kind().to_owned();
        Box::pin(async move {
            PluginHealth {
                name,
                kind,
                status: "healthy".into(),
                detail: None,
                restarts: 0,
            }
        })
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
        hook: &str,
        endpoint_suffix: &str,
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

#[derive(Deserialize)]
#[serde(untagged)]
enum BeforeStorePayload {
    Tagged(BeforeStoreDecision),
    Bool {
        accept: bool,
        #[serde(default = "default_reject_status")]
        status: u16,
        #[serde(default)]
        reason: Option<String>,
    },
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

    fn on_deleted<'a>(&'a self, event: &'a DeletedEvent) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let (hook, suffix) = match event.scope {
                DeleteScope::Study => (HOOK_STUDY_DELETED, "/hooks/study-deleted"),
                DeleteScope::Series => (HOOK_SERIES_DELETED, "/hooks/series-deleted"),
                DeleteScope::Instance => (HOOK_INSTANCE_DELETED, "/hooks/instance-deleted"),
            };
            let data =
                serde_json::to_value(event).map_err(|e| format!("serialize deleted event: {e}"))?;
            self.post_hook_json(hook, suffix, data).await?;
            Ok(())
        })
    }

    fn on_event<'a>(
        &'a self,
        event: &'a str,
        data: &'a serde_json::Value,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let suffix = format!("/hooks/{}", event.replace('.', "-"));
            self.post_hook_json(event, &suffix, data.clone()).await?;
            Ok(())
        })
    }

    fn on_server_event<'a>(&'a self, event: &'a ServerEvent) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move { self.on_event(&event.event, &event.data).await })
    }

    fn ws_target<'a>(
        &'a self,
        subpath: &'a str,
        query: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Option<PluginWsTarget>, String>> {
        Box::pin(async move {
            let ws_base = if let Some(rest) = self.base_url.strip_prefix("https://") {
                format!("wss://{rest}")
            } else if let Some(rest) = self.base_url.strip_prefix("http://") {
                format!("ws://{rest}")
            } else {
                return Err(format!(
                    "plugin {:?} base URL {:?} cannot be upgraded to WebSocket",
                    self.name, self.base_url
                ));
            };
            let trimmed = subpath.trim_start_matches('/');
            let mut url = if trimmed.is_empty() {
                format!("{ws_base}/http")
            } else {
                format!("{ws_base}/http/{trimmed}")
            };
            if let Some(q) = query
                && !q.is_empty()
            {
                url.push('?');
                url.push_str(q);
            }
            Ok(Some(PluginWsTarget {
                url,
                secret: self.secret.clone(),
                custom_headers: self.custom_headers.clone(),
            }))
        })
    }

    fn on_before_store<'a>(
        &'a self,
        meta: &'a BeforeStoreMeta,
    ) -> BoxFuture<'a, Result<BeforeStoreDecision, String>> {
        Box::pin(async move {
            let data = serde_json::to_value(meta)
                .map_err(|e| format!("serialize before_store metadata: {e}"))?;
            let resp = self
                .post_hook_json(HOOK_INSTANCE_BEFORE_STORE, "/hooks/before-store", data)
                .await?;
            let bytes = resp
                .bytes()
                .await
                .map_err(|e| format!("reading before_store response: {e}"))?;
            if bytes.is_empty() {
                return Ok(BeforeStoreDecision::Accept);
            }
            let parsed: BeforeStorePayload = serde_json::from_slice(&bytes)
                .map_err(|e| format!("invalid before_store JSON response: {e}"))?;
            Ok(match parsed {
                BeforeStorePayload::Tagged(d) => d,
                BeforeStorePayload::Bool { accept: true, .. } => BeforeStoreDecision::Accept,
                BeforeStorePayload::Bool {
                    accept: false,
                    status,
                    reason,
                } => BeforeStoreDecision::Reject {
                    status: if (400..600).contains(&status) {
                        status
                    } else {
                        422
                    },
                    reason: reason.unwrap_or_else(default_reject_reason),
                },
            })
        })
    }

    fn health<'a>(&'a self) -> BoxFuture<'a, PluginHealth> {
        Box::pin(async move {
            let url = format!("{}/healthz", self.base_url);
            let mut req = self
                .client
                .get(&url)
                .timeout(self.timeout.min(Duration::from_secs(3)));
            for (name, val) in &self.custom_headers {
                req = req.header(name, val);
            }
            match req.send().await {
                Ok(resp) if resp.status().is_success() => PluginHealth {
                    name: self.name.clone(),
                    kind: PluginKind::Http.as_str().to_owned(),
                    status: "healthy".into(),
                    detail: Some(format!("HTTP {}", resp.status().as_u16())),
                    restarts: 0,
                },
                Ok(resp) if resp.status() == StatusCode::NOT_FOUND => PluginHealth {
                    name: self.name.clone(),
                    kind: PluginKind::Http.as_str().to_owned(),
                    status: "healthy".into(),
                    detail: Some("reachable (no /healthz endpoint)".into()),
                    restarts: 0,
                },
                Ok(resp) => PluginHealth {
                    name: self.name.clone(),
                    kind: PluginKind::Http.as_str().to_owned(),
                    status: "degraded".into(),
                    detail: Some(format!("HTTP {}", resp.status().as_u16())),
                    restarts: 0,
                },
                Err(err) => PluginHealth {
                    name: self.name.clone(),
                    kind: PluginKind::Http.as_str().to_owned(),
                    status: "unhealthy".into(),
                    detail: Some(err.to_string()),
                    restarts: 0,
                },
            }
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

            let mut upstream = self.client.request(method, &url);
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

            // Enforce `timeout` for connection + response headers, then stream
            // the body directly so SSE event feeds and large study ZIP archives
            // flow through plugins without buffering or hitting request timeouts.
            let resp = match tokio::time::timeout(self.timeout, upstream.body(body).send()).await {
                Ok(Ok(r)) => r,
                Err(_) => {
                    tracing::warn!(plugin = %self.name, "plugin HTTP request timed out");
                    return (StatusCode::GATEWAY_TIMEOUT, "plugin timed out").into_response();
                }
                Ok(Err(e)) if e.is_timeout() => {
                    tracing::warn!(plugin = %self.name, error = %e, "plugin HTTP request timed out");
                    return (StatusCode::GATEWAY_TIMEOUT, "plugin timed out").into_response();
                }
                Ok(Err(e)) => {
                    tracing::warn!(plugin = %self.name, error = %e, "plugin HTTP request failed");
                    return (StatusCode::BAD_GATEWAY, "plugin upstream error").into_response();
                }
            };

            let status = resp.status();
            let resp_headers = resp.headers().clone();
            let mut builder = Response::builder().status(status);
            for (name, value) in &resp_headers {
                if !should_skip_response_header(name) {
                    builder = builder.header(name, value);
                }
            }
            let stream = futures_util::stream::unfold(resp, |mut r| async move {
                match r.chunk().await {
                    Ok(Some(chunk)) => Some((Ok::<_, std::io::Error>(chunk), r)),
                    Ok(None) => None,
                    Err(e) => Some((Err(std::io::Error::other(e)), r)),
                }
            });
            builder
                .body(Body::from_stream(stream))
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
    pub deleted_ok: AtomicU64,
    pub deleted_err: AtomicU64,
    pub other_events_ok: AtomicU64,
    pub other_events_err: AtomicU64,
    pub before_store_ok: AtomicU64,
    pub before_store_rejected: AtomicU64,
    pub before_store_err: AtomicU64,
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
    #[serde(default)]
    pub deleted_ok: u64,
    #[serde(default)]
    pub deleted_err: u64,
    #[serde(default)]
    pub other_events_ok: u64,
    #[serde(default)]
    pub other_events_err: u64,
    #[serde(default)]
    pub before_store_ok: u64,
    #[serde(default)]
    pub before_store_rejected: u64,
    #[serde(default)]
    pub before_store_err: u64,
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
            deleted_ok: self.deleted_ok.load(Ordering::Relaxed),
            deleted_err: self.deleted_err.load(Ordering::Relaxed),
            other_events_ok: self.other_events_ok.load(Ordering::Relaxed),
            other_events_err: self.other_events_err.load(Ordering::Relaxed),
            before_store_ok: self.before_store_ok.load(Ordering::Relaxed),
            before_store_rejected: self.before_store_rejected.load(Ordering::Relaxed),
            before_store_err: self.before_store_err.load(Ordering::Relaxed),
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
    Deleted(DeletedEvent),
}

impl PluginRegistry {
    /// Create an empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Build a registry from `[[plugins]]` config entries, skipping disabled plugins.
    ///
    /// For `kind = "exec"` plugins, prefer [`Self::from_config_with_shutdown`] so
    /// child processes terminate cleanly on server shutdown.
    pub fn from_config(configs: &[PluginConfig]) -> Self {
        Self::from_config_with_shutdown(configs, CancellationToken::new(), None)
    }

    /// Build a registry from `configs` (explicit and/or auto-discovered), wiring
    /// `shutdown` and `api_base_url` into supervised `exec` plugins and compiling
    /// `wasm` components.
    pub fn from_config_with_shutdown(
        configs: &[PluginConfig],
        shutdown: CancellationToken,
        api_base_url: Option<String>,
    ) -> Self {
        let registry = Self::new();
        for cfg in configs {
            if !cfg.enabled {
                continue;
            }
            let plugin: Arc<dyn Plugin> = match cfg.kind {
                PluginKind::Http => Arc::new(HttpPlugin::from_config(cfg)),
                PluginKind::Exec => Arc::new(crate::plugin_exec::ExecPlugin::spawn(
                    cfg,
                    api_base_url.clone(),
                    shutdown.clone(),
                )),
                PluginKind::Wasm => {
                    #[cfg(feature = "wasm-plugins")]
                    {
                        match crate::plugin_wasm::WasmPlugin::from_config(cfg) {
                            Ok(p) => Arc::new(p),
                            Err(e) => {
                                tracing::warn!(
                                    plugin = %cfg.name,
                                    error = %e,
                                    "failed to load WASM plugin; skipping"
                                );
                                continue;
                            }
                        }
                    }
                    #[cfg(not(feature = "wasm-plugins"))]
                    {
                        tracing::warn!(
                            plugin = %cfg.name,
                            "WASM plugin support not built in (enable the `wasm-plugins` feature)"
                        );
                        continue;
                    }
                }
            };
            if let Err(e) = registry.register_with_fail_open(plugin, cfg.fail_open) {
                tracing::warn!(plugin = %cfg.name, error = %e, "skipping plugin registration");
            }
        }
        registry
    }

    /// Fast O(n) check for whether any registered plugin declares `hook`.
    pub fn has_hook(&self, hook: &str) -> bool {
        self.entries
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .any(|e| e.has_hook(hook))
    }

    /// Query live health for `name`, returning `None` if no such plugin is registered.
    pub async fn health(&self, name: &str) -> Option<PluginHealth> {
        let entry = self.lookup(name)?;
        Some(entry.plugin.health().await)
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

    /// Invoke `on_deleted` on every plugin declaring the matching deletion hook
    /// (`study.deleted`, `series.deleted`, or `instance.deleted`).
    pub async fn dispatch_deleted(&self, event: &DeletedEvent) {
        let hook = match event.scope {
            DeleteScope::Study => HOOK_STUDY_DELETED,
            DeleteScope::Series => HOOK_SERIES_DELETED,
            DeleteScope::Instance => HOOK_INSTANCE_DELETED,
        };
        let entries: Vec<RegisteredPlugin> = self
            .snapshot_entries()
            .into_iter()
            .filter(|e| e.has_hook(hook))
            .collect();
        let futs = entries.into_iter().map(|entry| async move {
            match entry.plugin.on_deleted(event).await {
                Ok(()) => {
                    entry.stats.deleted_ok.fetch_add(1, Ordering::Relaxed);
                }
                Err(err) => {
                    entry.stats.deleted_err.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        plugin = %entry.plugin.name(),
                        hook,
                        error = %err,
                        "plugin delete hook failed"
                    );
                }
            }
        });
        join_all(futs).await;
    }

    /// Evaluate all plugins declaring `"instance.before_store"` synchronously.
    /// The first rejection short-circuits and rejects ingest. Failing plugins
    /// honor `fail_open`.
    pub async fn evaluate_before_store(
        &self,
        meta: &BeforeStoreMeta,
    ) -> Result<BeforeStoreDecision, String> {
        let entries: Vec<RegisteredPlugin> = self
            .snapshot_entries()
            .into_iter()
            .filter(|e| e.has_hook(HOOK_INSTANCE_BEFORE_STORE))
            .collect();
        for entry in entries {
            match entry.plugin.on_before_store(meta).await {
                Ok(BeforeStoreDecision::Accept) => {
                    entry.stats.before_store_ok.fetch_add(1, Ordering::Relaxed);
                }
                Ok(rej @ BeforeStoreDecision::Reject { .. }) => {
                    entry
                        .stats
                        .before_store_rejected
                        .fetch_add(1, Ordering::Relaxed);
                    return Ok(rej);
                }
                Err(err) => {
                    entry.stats.before_store_err.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        plugin = %entry.plugin.name(),
                        hook = HOOK_INSTANCE_BEFORE_STORE,
                        fail_open = entry.fail_open,
                        error = %err,
                        "plugin before_store hook failed"
                    );
                    if !entry.fail_open {
                        return Err(format!(
                            "plugin {:?} before_store failed: {err}",
                            entry.plugin.name()
                        ));
                    }
                }
            }
        }
        Ok(BeforeStoreDecision::Accept)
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

    /// Forward an HTTP or WebSocket upgrade request to plugin `name` if it is
    /// registered and exposes the `"http"` hook.
    pub async fn handle_http(&self, name: &str, subpath: &str, req: Request) -> Response {
        let Some(entry) = self.lookup(name) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        if !entry.has_hook(HOOK_HTTP) {
            return (StatusCode::NOT_FOUND, "plugin does not expose an http hook").into_response();
        }
        entry.stats.http_requests.fetch_add(1, Ordering::Relaxed);
        if is_websocket_upgrade(req.headers(), req.method()) {
            let resp = self.handle_websocket(&entry, subpath, req).await;
            if resp.status().is_server_error() {
                entry.stats.http_errors.fetch_add(1, Ordering::Relaxed);
            }
            return resp;
        }
        let resp = entry.plugin.handle_http(subpath, req).await;
        if resp.status().is_server_error() {
            entry.stats.http_errors.fetch_add(1, Ordering::Relaxed);
        }
        resp
    }

    async fn handle_websocket(
        &self,
        entry: &RegisteredPlugin,
        subpath: &str,
        req: Request,
    ) -> Response {
        let (mut parts, _body) = req.into_parts();
        let ws = match WebSocketUpgrade::from_request_parts(&mut parts, &()).await {
            Ok(ws) => ws,
            Err(err) => return err.into_response(),
        };
        let target = match entry.plugin.ws_target(subpath, parts.uri.query()).await {
            Ok(Some(t)) => t,
            Ok(None) => {
                return (
                    StatusCode::NOT_IMPLEMENTED,
                    "plugin does not support WebSocket tunneling",
                )
                    .into_response();
            }
            Err(msg) => return (StatusCode::SERVICE_UNAVAILABLE, msg).into_response(),
        };

        let mut upstream_req = match target.url.as_str().into_client_request() {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(plugin = %entry.plugin.name(), error = %e, "invalid plugin WS URL");
                return (StatusCode::BAD_GATEWAY, "invalid plugin WebSocket target")
                    .into_response();
            }
        };
        for (name, value) in &target.custom_headers {
            upstream_req.headers_mut().insert(name, value.clone());
        }
        if let Ok(v) = HeaderValue::from_str(entry.plugin.name()) {
            upstream_req
                .headers_mut()
                .insert(HeaderName::from_static("x-slicestream-plugin"), v);
        }
        upstream_req.headers_mut().insert(
            HeaderName::from_static("x-slicestream-hook"),
            HeaderValue::from_static(HOOK_HTTP),
        );
        if let Some(p) = parts.extensions.get::<Principal>() {
            if let Ok(v) = HeaderValue::from_str(&p.subject) {
                upstream_req
                    .headers_mut()
                    .insert(HeaderName::from_static("x-slicestream-subject"), v);
            }
            if !p.roles.is_empty()
                && let Ok(v) = HeaderValue::from_str(&p.roles.join(","))
            {
                upstream_req
                    .headers_mut()
                    .insert(HeaderName::from_static("x-slicestream-roles"), v);
            }
        }
        if let Some(secret) = target.secret.as_deref()
            && let Ok(v) = HeaderValue::from_str(&sign_payload(secret, b""))
        {
            upstream_req
                .headers_mut()
                .insert(HeaderName::from_static("x-slicestream-signature"), v);
        }

        let connect_res = tokio::time::timeout(
            Duration::from_secs(10),
            tokio_tungstenite::connect_async(upstream_req),
        )
        .await;
        let upstream_ws = match connect_res {
            Ok(Ok((socket, _resp))) => socket,
            Ok(Err(e)) => {
                tracing::warn!(
                    plugin = %entry.plugin.name(),
                    error = %e,
                    "plugin upstream WebSocket connect failed"
                );
                return (StatusCode::BAD_GATEWAY, "plugin WebSocket upstream error")
                    .into_response();
            }
            Err(_) => {
                tracing::warn!(
                    plugin = %entry.plugin.name(),
                    "plugin upstream WebSocket connect timed out"
                );
                return (StatusCode::GATEWAY_TIMEOUT, "plugin WebSocket timed out").into_response();
            }
        };

        ws.on_upgrade(move |client_ws| bridge_websockets(client_ws, upstream_ws))
    }

    /// Subscribe to the unified [`EventBus`] synchronously and spawn per-plugin
    /// background workers delivering all 11 canonical lifecycle events.
    pub fn spawn_event_worker_with_bus(
        &self,
        events: EventBus,
        shutdown: CancellationToken,
    ) -> Option<JoinHandle<()>> {
        let subscribers: Vec<RegisteredPlugin> = self
            .snapshot_entries()
            .into_iter()
            .filter(|e| ALL_EVENTS.iter().any(|h| e.has_hook(h)))
            .collect();
        if subscribers.is_empty() {
            return None;
        }

        let mut rx = events.subscribe();
        Some(tokio::spawn(async move {
            let mut workers = Vec::with_capacity(subscribers.len());
            let mut handles = Vec::with_capacity(subscribers.len());
            for entry in subscribers {
                let (tx, mut erx) = mpsc::channel::<ServerEvent>(PLUGIN_QUEUE_CAP);
                let worker_entry = entry.clone();
                let handle = tokio::spawn(async move {
                    while let Some(ev) = erx.recv().await {
                        let res = worker_entry.plugin.on_server_event(&ev).await;
                        match (ev.event.as_str(), res) {
                            (HOOK_INSTANCE_STORED, Ok(())) => {
                                worker_entry
                                    .stats
                                    .instance_stored_ok
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                            (HOOK_INSTANCE_STORED, Err(err)) => {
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
                            (HOOK_STUDY_STABLE, Ok(())) => {
                                worker_entry
                                    .stats
                                    .study_stable_ok
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                            (HOOK_STUDY_STABLE, Err(err)) => {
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
                            (
                                HOOK_STUDY_DELETED | HOOK_SERIES_DELETED | HOOK_INSTANCE_DELETED,
                                Ok(()),
                            ) => {
                                worker_entry
                                    .stats
                                    .deleted_ok
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                            (
                                hook @ (HOOK_STUDY_DELETED
                                | HOOK_SERIES_DELETED
                                | HOOK_INSTANCE_DELETED),
                                Err(err),
                            ) => {
                                worker_entry
                                    .stats
                                    .deleted_err
                                    .fetch_add(1, Ordering::Relaxed);
                                tracing::warn!(
                                    plugin = %worker_entry.plugin.name(),
                                    hook,
                                    error = %err,
                                    "plugin delete hook failed"
                                );
                            }
                            (_, Ok(())) => {
                                worker_entry
                                    .stats
                                    .other_events_ok
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                            (hook, Err(err)) => {
                                worker_entry
                                    .stats
                                    .other_events_err
                                    .fetch_add(1, Ordering::Relaxed);
                                tracing::warn!(
                                    plugin = %worker_entry.plugin.name(),
                                    hook,
                                    error = %err,
                                    "plugin lifecycle hook failed"
                                );
                            }
                        }
                    }
                });
                workers.push((entry, tx));
                handles.push(handle);
            }

            loop {
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    res = rx.recv() => match res {
                        Ok(ev) => {
                            for (entry, tx) in &workers {
                                if entry.has_hook(&ev.event)
                                    && let Err(err) = tx.try_send(ev.clone())
                                {
                                    entry.stats.events_dropped.fetch_add(1, Ordering::Relaxed);
                                    tracing::warn!(
                                        plugin = %entry.plugin.name(),
                                        hook = %ev.event,
                                        error = %err,
                                        "dropping plugin event"
                                    );
                                }
                            }
                        }
                        Err(RecvError::Lagged(n)) => {
                            tracing::warn!(missed = n, "plugin event bus dispatcher lagged");
                        }
                        Err(RecvError::Closed) => break,
                    }
                }
            }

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

    /// Subscribe to `ingestor.subscribe()`, `ingestor.subscribe_local_stable()`,
    /// and `ingestor.subscribe_deleted()` synchronously and spawn the background
    /// event dispatcher when at least one registered plugin subscribes to an async event hook.
    pub fn spawn_event_worker(
        &self,
        ingestor: Arc<Ingestor>,
        shutdown: CancellationToken,
    ) -> Option<JoinHandle<()>> {
        let subscribers: Vec<RegisteredPlugin> = self
            .snapshot_entries()
            .into_iter()
            .filter(|e| {
                e.has_hook(HOOK_INSTANCE_STORED)
                    || e.has_hook(HOOK_STUDY_STABLE)
                    || e.has_hook(HOOK_STUDY_DELETED)
                    || e.has_hook(HOOK_SERIES_DELETED)
                    || e.has_hook(HOOK_INSTANCE_DELETED)
            })
            .collect();
        if subscribers.is_empty() {
            return None;
        }

        // Subscribe synchronously so events emitted immediately after startup are never missed.
        let mut stored_rx = ingestor.subscribe();
        let mut stable_rx = ingestor.subscribe_local_stable();
        let mut deleted_rx = ingestor.subscribe_deleted();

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
                            PluginEvent::Deleted(ref deleted) => {
                                match worker_entry.plugin.on_deleted(deleted).await {
                                    Ok(()) => {
                                        worker_entry
                                            .stats
                                            .deleted_ok
                                            .fetch_add(1, Ordering::Relaxed);
                                    }
                                    Err(err) => {
                                        worker_entry
                                            .stats
                                            .deleted_err
                                            .fetch_add(1, Ordering::Relaxed);
                                        tracing::warn!(
                                            plugin = %worker_entry.plugin.name(),
                                            hook = "deleted",
                                            error = %err,
                                            "plugin delete hook failed"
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
            let mut deleted_open = true;
            while stored_open || stable_open || deleted_open {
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
                    res = deleted_rx.recv(), if deleted_open => match res {
                        Ok(ev) => {
                            let hook = match ev.scope {
                                DeleteScope::Study => HOOK_STUDY_DELETED,
                                DeleteScope::Series => HOOK_SERIES_DELETED,
                                DeleteScope::Instance => HOOK_INSTANCE_DELETED,
                            };
                            for (entry, tx) in &workers {
                                if entry.has_hook(hook)
                                    && let Err(err) = tx.try_send(PluginEvent::Deleted(ev.clone()))
                                {
                                    entry.stats.events_dropped.fetch_add(1, Ordering::Relaxed);
                                    tracing::warn!(
                                        plugin = %entry.plugin.name(),
                                        hook,
                                        error = %err,
                                        "dropping plugin event"
                                    );
                                }
                            }
                        }
                        Err(RecvError::Lagged(n)) => {
                            tracing::warn!(missed = n, hook = "deleted", "plugin event dispatcher lagged");
                        }
                        Err(RecvError::Closed) => deleted_open = false,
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

/// `GET /api/plugins/{name}/health`: live plugin health check.
pub async fn plugin_health(
    State(state): State<Arc<AppState>>,
    Path(name): Path<String>,
) -> Response {
    let Some(health) = state.prod.plugins.health(&name).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let status = if health.status == "unhealthy" {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::OK
    };
    let mut res = (status, Json(health)).into_response();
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

fn is_websocket_upgrade(headers: &HeaderMap, method: &Method) -> bool {
    if *method != Method::GET {
        return false;
    }
    let upgrade_ws = headers
        .get(header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
    let conn_upgrade = headers
        .get(header::CONNECTION)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(',')
                .any(|t| t.trim().eq_ignore_ascii_case("upgrade"))
        });
    upgrade_ws && conn_upgrade
}

async fn bridge_websockets(
    client_ws: AxumWebSocket,
    upstream_ws: tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
) {
    let (mut client_tx, mut client_rx) = client_ws.split();
    let (mut up_tx, mut up_rx) = upstream_ws.split();

    loop {
        tokio::select! {
            c = client_rx.next() => match c {
                Some(Ok(AxumWsMessage::Text(t))) => {
                    if up_tx.send(TungMessage::Text(t.as_str().into())).await.is_err() {
                        break;
                    }
                }
                Some(Ok(AxumWsMessage::Binary(b))) => {
                    if up_tx.send(TungMessage::Binary(b)).await.is_err() {
                        break;
                    }
                }
                Some(Ok(AxumWsMessage::Ping(p))) => {
                    if up_tx.send(TungMessage::Ping(p)).await.is_err() {
                        break;
                    }
                }
                Some(Ok(AxumWsMessage::Pong(p))) => {
                    if up_tx.send(TungMessage::Pong(p)).await.is_err() {
                        break;
                    }
                }
                Some(Ok(AxumWsMessage::Close(_))) | None | Some(Err(_)) => {
                    let _ = up_tx.send(TungMessage::Close(None)).await;
                    break;
                }
            },
            u = up_rx.next() => match u {
                Some(Ok(TungMessage::Text(t))) => {
                    if client_tx.send(AxumWsMessage::Text(t.as_str().into())).await.is_err() {
                        break;
                    }
                }
                Some(Ok(TungMessage::Binary(b))) => {
                    if client_tx.send(AxumWsMessage::Binary(b)).await.is_err() {
                        break;
                    }
                }
                Some(Ok(TungMessage::Ping(p))) => {
                    if client_tx.send(AxumWsMessage::Ping(p)).await.is_err() {
                        break;
                    }
                }
                Some(Ok(TungMessage::Pong(p))) => {
                    if client_tx.send(AxumWsMessage::Pong(p)).await.is_err() {
                        break;
                    }
                }
                Some(Ok(TungMessage::Close(_))) | None | Some(Err(_)) => {
                    let _ = client_tx.send(AxumWsMessage::Close(None)).await;
                    break;
                }
                Some(Ok(TungMessage::Frame(_))) => {}
            }
        }
    }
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
        assert!(validate_plugins(std::slice::from_ref(&valid)).is_ok());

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
        p.hooks = vec!["unknown.hook".into()];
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
                ..PluginConfig::default()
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
