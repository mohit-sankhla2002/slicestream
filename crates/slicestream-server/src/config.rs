//! Server configuration: one TOML file with `[storage]`, `[http]`,
//! `[dimse]`, `[archives]`, `[dicomweb]`, `[htj2k]`, `[stability]` and
//! `[webhooks]`.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use reqwest::header::{HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use slicestream_archive::Limits;
use slicestream_dimse::ScpConfig;
use slicestream_store::StorageConfig;

/// The whole configuration file. Every section and key has a default, and
/// unknown keys are rejected so typos do not silently fall back to defaults.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub storage: StorageConfig,
    pub http: HttpConfig,
    pub dimse: ScpConfig,
    pub archives: ArchivesConfig,
    pub dicomweb: DicomwebConfig,
    pub htj2k: Htj2kConfig,
    pub stability: StabilityConfig,
    pub webhooks: WebhooksConfig,
    pub retention: RetentionConfig,
    /// `[metrics]`: Prometheus `GET /metrics` exposition.
    #[serde(default)]
    pub metrics: crate::prometheus::MetricsConfig,
    /// `[frame_cache]`: in-memory LRU cache of frame bytes.
    #[serde(default)]
    pub frame_cache: crate::frame_cache::FrameCacheConfig,
    /// `[auth]`: bearer authentication (OIDC/JWT and static API tokens).
    #[serde(default)]
    pub auth: crate::auth::AuthConfig,
    /// `[audit]`: ATNA audit trail.
    #[serde(default)]
    pub audit: crate::audit::AuditConfig,
    /// `[compression]`: verified frame compression policy and telemetry.
    #[serde(default)]
    pub compression: crate::compression::CompressionConfig,
    /// `[plugin_manager]`: drop-in plugin directory discovery and CLI management.
    #[serde(default)]
    pub plugin_manager: crate::plugin_manifest::PluginManagerConfig,
    /// `[[plugins]]`: extensible plugins (`http`, `exec`, `wasm`).
    #[serde(default)]
    pub plugins: Vec<crate::plugins::PluginConfig>,
    /// `[routing]`: event-driven auto-routing rules (DIMSE peer and DICOMweb STOW-RS).
    #[serde(default)]
    pub routing: crate::routing::RoutingConfig,
}

impl Config {
    /// Read `path` as TOML, or return the defaults when `path` is `None`.
    pub fn load(path: Option<&Path>) -> anyhow::Result<Config> {
        let Some(path) = path else {
            return Ok(Config::default());
        };
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("reading config {}", path.display()))?;
        let config: Config =
            toml::from_str(&text).with_context(|| format!("parsing config {}", path.display()))?;
        config
            .validate()
            .with_context(|| format!("checking config {}", path.display()))?;
        Ok(config)
    }

    /// Check values that parse but make no sense.
    pub fn validate(&self) -> anyhow::Result<()> {
        self.storage
            .validate()
            .map_err(|m| anyhow::anyhow!("{m}"))?;
        self.dimse.validate().map_err(|m| anyhow::anyhow!("{m}"))?;
        self.auth
            .validate(&self.http)
            .map_err(|m| anyhow::anyhow!("{m}"))?;
        self.audit.validate().map_err(|m| anyhow::anyhow!("{m}"))?;
        self.compression
            .validate()
            .map_err(|m| anyhow::anyhow!("{m}"))?;
        crate::plugins::validate_plugins(&self.plugins)?;
        self.routing
            .validate(&self.dimse)
            .map_err(|m| anyhow::anyhow!("{m}"))?;
        if let Some(url) = &self.http.public_url
            && !has_http_host(url)
        {
            bail!("[http] public_url must start with http:// or https:// and name a host: {url:?}");
        }
        if self.dicomweb.max_results == 0 {
            bail!("[dicomweb] max_results must be at least 1");
        }
        if self.htj2k.preview_size == 0 {
            bail!("[htj2k] preview_size must be at least 1");
        }
        if self.stability.stable_age_secs == 0 {
            bail!("[stability] stable_age_secs must be at least 1");
        }
        if self.stability.check_interval_secs == 0 {
            bail!("[stability] check_interval_secs must be at least 1");
        }
        if self.retention.check_interval_secs == 0 {
            bail!("[retention] check_interval_secs must be at least 1");
        }
        if self.retention.max_study_age_days == Some(0) {
            bail!("[retention] max_study_age_days must be at least 1");
        }
        if self.retention.max_storage_bytes == Some(0) {
            bail!("[retention] max_storage_bytes must be at least 1");
        }
        for (idx, ep) in self.webhooks.endpoints.iter().enumerate() {
            if !has_http_host(&ep.url) {
                bail!(
                    "[webhooks.endpoints[{idx}]] url must start with http:// or https:// and name a host: {:?}",
                    ep.url
                );
            }
            if ep.timeout_secs == 0 {
                bail!("[webhooks.endpoints[{idx}]] timeout_secs must be at least 1");
            }
            if ep.events.is_empty() {
                bail!("[webhooks.endpoints[{idx}]] events must not be empty");
            }
            for ev in &ep.events {
                if !matches!(
                    ev.as_str(),
                    "instance.stored"
                        | "study.stable"
                        | "study.deleted"
                        | "series.deleted"
                        | "instance.deleted"
                        | "*"
                ) {
                    bail!(
                        "[webhooks.endpoints[{idx}]] unknown webhook event {ev:?}; expected \"instance.stored\", \"study.stable\", \"study.deleted\", \"series.deleted\", \"instance.deleted\", or \"*\""
                    );
                }
            }
            for (name, value) in &ep.headers {
                HeaderName::from_bytes(name.as_bytes()).with_context(|| {
                    format!("[webhooks.endpoints[{idx}]] invalid header name {name:?}")
                })?;
                HeaderValue::from_str(value).with_context(|| {
                    format!("[webhooks.endpoints[{idx}]] invalid header value for {name:?}")
                })?;
            }
        }
        Ok(())
    }
}

fn has_http_host(url: &str) -> bool {
    let rest = url
        .strip_prefix("http://")
        .or_else(|| url.strip_prefix("https://"));
    rest.is_some_and(|r| !r.is_empty() && !r.starts_with('/'))
}

/// HTTP server settings. Every field has a default, so `[http]` may be empty.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct HttpConfig {
    /// Listen address.
    pub addr: SocketAddr,
    /// Largest accepted STOW-RS request body, in bytes.
    pub max_request_bytes: u64,
    /// If set, ingest endpoints require `Authorization: Bearer <token>`.
    pub stow_token: Option<String>,
    /// Static files for the demo viewer.
    pub web_dir: PathBuf,
    /// Origins (e.g. `https://viewer.example.org`) allowed to read the API
    /// cross-origin. Empty: no CORS headers anywhere. Ingest routes never
    /// get CORS.
    pub cors_allowed_origins: Vec<String>,
    /// Accepted `Host` header values (`host` or `host:port`); others get
    /// 421. Empty: `localhost`, `127.0.0.1`, `[::1]` and the host of `addr`,
    /// each with or without the port of `addr`.
    pub allowed_hosts: Vec<String>,
    /// Serve `/api/metrics`, `/api/metrics/history` and `/api/console/series`
    /// and run the background sampler.
    pub metrics_enabled: bool,
    /// Base of Retrieve URLs and BulkDataURIs (for example
    /// `https://pacs.example.org` behind a reverse proxy). Unset:
    /// `http://<Host header>`.
    pub public_url: Option<String>,
}

impl HttpConfig {
    /// Resolve `web_dir` so unpacked release archives (Linux, macOS, Windows)
    /// find their bundled `web/` folder automatically when the default `"web"`
    /// path is not present in the current working directory.
    pub fn resolved_web_dir(&self) -> PathBuf {
        if self.web_dir.exists() || self.web_dir != Path::new("web") {
            return self.web_dir.clone();
        }
        if let Ok(exe) = std::env::current_exe()
            && let Some(exe_dir) = exe.parent()
        {
            for candidate in [
                exe_dir.join("web"),
                exe_dir.join("../share/slicestream/web"),
            ] {
                if candidate.is_dir() {
                    return candidate;
                }
            }
        }
        self.web_dir.clone()
    }
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            addr: SocketAddr::from(([127, 0, 0, 1], 8080)),
            max_request_bytes: 17_179_869_184,
            stow_token: None,
            web_dir: PathBuf::from("web"),
            cors_allowed_origins: Vec::new(),
            allowed_hosts: Vec::new(),
            metrics_enabled: true,
            public_url: None,
        }
    }
}

impl std::fmt::Debug for HttpConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpConfig")
            .field("addr", &self.addr)
            .field("max_request_bytes", &self.max_request_bytes)
            .field(
                "stow_token",
                &self.stow_token.as_ref().map(|_| "<redacted>"),
            )
            .field("web_dir", &self.web_dir)
            .field("cors_allowed_origins", &self.cors_allowed_origins)
            .field("allowed_hosts", &self.allowed_hosts)
            .field("metrics_enabled", &self.metrics_enabled)
            .field("public_url", &self.public_url)
            .finish()
    }
}

/// Archive / NIfTI uploads (`POST /api/archives`). Every field has a
/// default, so `[archives]` may be empty.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ArchivesConfig {
    /// Mount `POST /api/archives` and `GET /api/archives/{job}`.
    pub enabled: bool,
    /// Nesting levels allowed below the uploaded file.
    pub max_depth: u32,
    /// Files seen across one whole upload.
    pub max_entries: u64,
    /// Decompressed bytes written to `tmp/` per upload.
    pub max_expanded_bytes: u64,
    /// Free space to keep on the storage volume: uploads are refused (507)
    /// or aborted below it.
    pub min_free_bytes: u64,
    /// Jobs processed at once; further uploads wait in a queue of
    /// `4 × max_concurrent_jobs` (queued and running).
    pub max_concurrent_jobs: usize,
    /// Finished jobs kept in memory for `GET /api/archives/{job}` (at
    /// least 1).
    pub job_retention: usize,
    /// Seconds an upload body may go without delivering data before it is
    /// refused (408) and its queue place released (at least 1).
    pub body_idle_timeout_secs: u64,
}

impl Default for ArchivesConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_depth: 4,
            max_entries: 200_000,
            max_expanded_bytes: 68_719_476_736,
            min_free_bytes: 2_147_483_648,
            max_concurrent_jobs: 2,
            job_retention: 50,
            body_idle_timeout_secs: 60,
        }
    }
}

impl ArchivesConfig {
    /// The walker limits for one upload.
    pub fn limits(&self) -> Limits {
        Limits {
            max_depth: self.max_depth,
            max_entries: self.max_entries,
            max_expanded_bytes: self.max_expanded_bytes,
            min_free_bytes: self.min_free_bytes,
        }
    }
}

/// DICOMweb read routes (QIDO-RS and WADO-RS). Every field has a default, so
/// `[dicomweb]` may be empty. STOW-RS is not affected.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DicomwebConfig {
    /// Mount the `/dicom-web` GET routes.
    pub enabled: bool,
    /// QIDO-RS `limit`: its default and its maximum (at least 1).
    pub max_results: u32,
}

impl Default for DicomwebConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_results: 1000,
        }
    }
}

/// When HTJ2K copies of stored instances are made.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Htj2kMode {
    /// A background worker copies every eligible instance, newest first
    /// (instances a request asked for go first).
    Background,
    /// A request that wants HTJ2K frames without a copy encodes them on the
    /// spot; the worker then stores the copy of that instance. Instances no
    /// request asked for get no copy.
    OnDemand,
    /// No copies are made.
    Off,
}

/// Progressive HTJ2K copies. Every field has a default, so `[htj2k]` may be
/// empty.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Htj2kConfig {
    /// When copies are made.
    pub mode: Htj2kMode,
    /// Instances encoded at once by the copy worker, and frames encoded at
    /// once on demand across all requests (a separate limit of the same
    /// size); 0 is half the cores (at least 1).
    pub workers: usize,
    /// Longest side, in pixels, of the first preview a progressive stream
    /// sends (at least 1).
    pub preview_size: u32,
    /// Slices whose preview is sent before any final stage (other than the
    /// final of the slice in view) on the progressive stream.
    pub preview_ahead: usize,
    /// Answer `transfer-syntax=*`, `*/*` and a missing `Accept` with HTJ2K
    /// copies where one exists.
    pub prefer_for_wildcard: bool,
}

impl Default for Htj2kConfig {
    fn default() -> Self {
        Self {
            mode: Htj2kMode::Background,
            workers: 0,
            preview_size: 256,
            preview_ahead: 32,
            prefer_for_wildcard: false,
        }
    }
}

impl Htj2kConfig {
    /// Instances the copy worker encodes at once, and the limit of
    /// on-demand encodes.
    pub fn worker_count(&self) -> usize {
        if self.workers > 0 {
            return self.workers;
        }
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
        (cores / 2).max(1)
    }
}

/// Study stability tracking (`[stability]`). Every field has a default, so
/// `[stability]` may be empty.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StabilityConfig {
    /// Run the background study stability worker.
    pub enabled: bool,
    /// Seconds without new instances before a study is marked stable (at least 1).
    pub stable_age_secs: u64,
    /// Seconds between stability sweeps (at least 1).
    pub check_interval_secs: u64,
}

impl Default for StabilityConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            stable_age_secs: 60,
            check_interval_secs: 5,
        }
    }
}

/// Automated study retention & blob garbage collection (`[retention]`). Every
/// field has a default, so `[retention]` may be empty.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RetentionConfig {
    /// Enable automated TTL / LRU study eviction. (Tombstone blob GC for
    /// deleted objects still runs even when automated eviction is disabled.)
    pub enabled: bool,
    /// Evict studies not updated in more than this many days (at least 1 when set).
    pub max_study_age_days: Option<u64>,
    /// High-watermark for total indexed DICOM storage bytes; oldest studies are
    /// evicted when exceeded (at least 1 when set).
    pub max_storage_bytes: Option<u64>,
    /// Seconds between retention and garbage-collection sweeps (at least 1).
    pub check_interval_secs: u64,
    /// Grace period in seconds before a deleted blob tombstone is reclaimed from
    /// the blob store (protects concurrent ingests and deduplication).
    pub gc_grace_secs: u64,
}

impl Default for RetentionConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_study_age_days: None,
            max_storage_bytes: None,
            check_interval_secs: 300,
            gc_grace_secs: 60,
        }
    }
}

/// Outbound webhook delivery (`[webhooks]`). Every field has a default, so
/// `[webhooks]` may be empty.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WebhooksConfig {
    /// Enable background webhook delivery for stored and stable events.
    pub enabled: bool,
    /// Destination endpoints receiving matching webhook events.
    pub endpoints: Vec<WebhookEndpoint>,
}

/// One destination endpoint under `[[webhooks.endpoints]]`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WebhookEndpoint {
    /// Destination `http://` or `https://` URL.
    pub url: String,
    /// Event names subscribed to (`"instance.stored"`, `"study.stable"`, or `"*"`).
    pub events: Vec<String>,
    /// Optional HMAC-SHA256 signing secret (`X-Slicestream-Signature`).
    pub secret: Option<String>,
    /// Per-attempt HTTP request timeout in seconds (at least 1).
    pub timeout_secs: u64,
    /// Maximum retry attempts after an initial failed attempt.
    pub max_retries: u32,
    /// Extra HTTP headers included on every delivery to this endpoint.
    pub headers: BTreeMap<String, String>,
}

impl Default for WebhookEndpoint {
    fn default() -> Self {
        Self {
            url: String::new(),
            events: vec!["instance.stored".into(), "study.stable".into()],
            secret: None,
            timeout_secs: 10,
            max_retries: 3,
            headers: BTreeMap::new(),
        }
    }
}

impl std::fmt::Debug for WebhookEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebhookEndpoint")
            .field("url", &self.url)
            .field("events", &self.events)
            .field("secret", &self.secret.as_deref().map(|_| "***"))
            .field("timeout_secs", &self.timeout_secs)
            .field("max_retries", &self.max_retries)
            .field("headers", &self.headers)
            .finish()
    }
}

#[cfg(test)]
mod htj2k_tests {
    use super::*;

    #[test]
    fn htj2k_defaults() {
        let c: Config = toml::from_str("[htj2k]\n").unwrap();
        assert_eq!(c.htj2k.mode, Htj2kMode::Background);
        assert_eq!(c.htj2k.workers, 0);
        assert_eq!(c.htj2k.preview_size, 256);
        assert_eq!(c.htj2k.preview_ahead, 32);
        assert!(!c.htj2k.prefer_for_wildcard);
        assert_eq!(c.htj2k, Config::default().htj2k);
    }

    #[test]
    fn htj2k_mode_values() {
        let c: Config = toml::from_str("[htj2k]\nmode = \"on-demand\"").unwrap();
        assert_eq!(c.htj2k.mode, Htj2kMode::OnDemand);
        let c: Config = toml::from_str("[htj2k]\nmode = \"off\"").unwrap();
        assert_eq!(c.htj2k.mode, Htj2kMode::Off);
        let e = toml::from_str::<Config>("[htj2k]\nmode = \"sometimes\"").unwrap_err();
        assert!(e.to_string().contains("mode"), "{e}");
    }

    #[test]
    fn worker_count_zero_means_half_cores() {
        assert!(Htj2kConfig::default().worker_count() >= 1);
        let c = Htj2kConfig {
            workers: 3,
            ..Default::default()
        };
        assert_eq!(c.worker_count(), 3);
    }

    #[test]
    fn validate_rejects_zero_preview_size() {
        let mut c = Config::default();
        c.htj2k.preview_size = 0;
        assert!(c.validate().is_err());
    }
}

#[cfg(test)]
mod stability_and_storage_tests {
    use super::*;
    use slicestream_store::StorageBackend;

    #[test]
    fn stability_defaults() {
        let c: Config = toml::from_str("[stability]\n").unwrap();
        assert!(c.stability.enabled);
        assert_eq!(c.stability.stable_age_secs, 60);
        assert_eq!(c.stability.check_interval_secs, 5);
        assert_eq!(c.stability, Config::default().stability);
        assert!(c.validate().is_ok());
    }

    #[test]
    fn stability_custom_and_unknown_field() {
        let c: Config = toml::from_str(
            "[stability]\nenabled = false\nstable_age_secs = 120\ncheck_interval_secs = 10\n",
        )
        .unwrap();
        assert!(!c.stability.enabled);
        assert_eq!(c.stability.stable_age_secs, 120);
        assert_eq!(c.stability.check_interval_secs, 10);
        assert!(c.validate().is_ok());

        let err = toml::from_str::<Config>("[stability]\ntypo = 1\n").unwrap_err();
        assert!(err.to_string().contains("unknown field"), "{err}");
    }

    #[test]
    fn validate_rejects_zero_stability_durations() {
        let mut c = Config::default();
        c.stability.stable_age_secs = 0;
        let err = c.validate().unwrap_err();
        assert!(err.to_string().contains("stable_age_secs"), "{err}");

        let mut c = Config::default();
        c.stability.check_interval_secs = 0;
        let err = c.validate().unwrap_err();
        assert!(err.to_string().contains("check_interval_secs"), "{err}");
    }

    #[test]
    fn storage_toml_parsing_and_validation() {
        let c: Config = toml::from_str(
            r#"
[storage]
backend = "s3"

[storage.object_store]
bucket = "dicom-archive"
prefix = "site-a/"
region = "us-east-1"
endpoint = "http://127.0.0.1:9000"
allow_http = true
path_style = true

[storage.cache]
enabled = true
dir = "/tmp/dicom-cache"
max_bytes = 1048576
"#,
        )
        .unwrap();
        assert_eq!(c.storage.backend, StorageBackend::S3);
        assert_eq!(c.storage.object_store.bucket, "dicom-archive");
        assert_eq!(c.storage.object_store.prefix, "site-a/");
        assert_eq!(c.storage.object_store.region.as_deref(), Some("us-east-1"));
        assert_eq!(
            c.storage.object_store.endpoint.as_deref(),
            Some("http://127.0.0.1:9000")
        );
        assert!(c.storage.object_store.allow_http);
        assert!(c.storage.object_store.path_style);
        assert!(c.storage.cache.enabled);
        assert_eq!(c.storage.cache.dir, Some(PathBuf::from("/tmp/dicom-cache")));
        assert_eq!(c.storage.cache.max_bytes, 1_048_576);
        assert!(c.validate().is_ok());

        let missing_bucket: Config = toml::from_str(
            r#"
[storage]
backend = "s3"
"#,
        )
        .unwrap();
        let err = missing_bucket.validate().unwrap_err();
        assert!(err.to_string().contains("bucket"), "{err}");

        let disallowed_http: Config = toml::from_str(
            r#"
[storage]
backend = "s3"

[storage.object_store]
bucket = "b"
endpoint = "http://127.0.0.1:9000"
allow_http = false
"#,
        )
        .unwrap();
        let err = disallowed_http.validate().unwrap_err();
        assert!(err.to_string().contains("allow_http"), "{err}");
    }
}

#[cfg(test)]
mod webhooks_tests {
    use super::*;

    #[test]
    fn webhooks_defaults_and_toml() {
        let c: Config = toml::from_str("[webhooks]\n").unwrap();
        assert!(!c.webhooks.enabled);
        assert!(c.webhooks.endpoints.is_empty());
        assert_eq!(c.webhooks, Config::default().webhooks);
        assert!(c.validate().is_ok());

        let parsed: Config = toml::from_str(
            r#"
[webhooks]
enabled = true

[[webhooks.endpoints]]
url = "https://hooks.example.org/dicom"
secret = "my-super-secret"

[webhooks.endpoints.headers]
X-Api-Key = "token-123"
"#,
        )
        .unwrap();
        assert!(parsed.webhooks.enabled);
        assert_eq!(parsed.webhooks.endpoints.len(), 1);
        let ep = &parsed.webhooks.endpoints[0];
        assert_eq!(ep.url, "https://hooks.example.org/dicom");
        assert_eq!(
            ep.events,
            vec!["instance.stored".to_string(), "study.stable".to_string()]
        );
        assert_eq!(ep.secret.as_deref(), Some("my-super-secret"));
        assert_eq!(ep.timeout_secs, 10);
        assert_eq!(ep.max_retries, 3);
        assert_eq!(
            ep.headers.get("X-Api-Key").map(String::as_str),
            Some("token-123")
        );
        assert!(parsed.validate().is_ok());

        let dbg = format!("{ep:?}");
        assert!(!dbg.contains("my-super-secret"), "{dbg}");
        assert!(dbg.contains("Some(\"***\")"), "{dbg}");
    }

    #[test]
    fn webhooks_unknown_field_rejected() {
        let err = toml::from_str::<Config>("[webhooks]\nextra = 1\n").unwrap_err();
        assert!(err.to_string().contains("unknown field"), "{err}");

        let err = toml::from_str::<Config>(
            "[[webhooks.endpoints]]\nurl = \"http://127.0.0.1:9000\"\nbogus = true\n",
        )
        .unwrap_err();
        assert!(err.to_string().contains("unknown field"), "{err}");
    }

    #[test]
    fn webhooks_validation_rejects_invalid_endpoints() {
        let mut c = Config::default();
        c.webhooks.endpoints.push(WebhookEndpoint {
            url: "ftp://example.org/hook".into(),
            ..Default::default()
        });
        assert!(c.validate().is_err());

        let mut c = Config::default();
        c.webhooks.endpoints.push(WebhookEndpoint {
            url: "http://127.0.0.1:8080/hook".into(),
            timeout_secs: 0,
            ..Default::default()
        });
        assert!(c.validate().is_err());

        let mut c = Config::default();
        c.webhooks.endpoints.push(WebhookEndpoint {
            url: "http://127.0.0.1:8080/hook".into(),
            events: Vec::new(),
            ..Default::default()
        });
        assert!(c.validate().is_err());

        let mut c = Config::default();
        c.webhooks.endpoints.push(WebhookEndpoint {
            url: "http://127.0.0.1:8080/hook".into(),
            events: vec!["study.unknown".into()],
            ..Default::default()
        });
        assert!(c.validate().is_err());

        let mut c = Config::default();
        c.webhooks.endpoints.push(WebhookEndpoint {
            url: "http://127.0.0.1:8080/hook".into(),
            events: vec![
                "study.deleted".into(),
                "series.deleted".into(),
                "instance.deleted".into(),
            ],
            ..Default::default()
        });
        assert!(c.validate().is_ok());

        let mut c = Config::default();
        let mut headers = BTreeMap::new();
        headers.insert("bad header\n".into(), "ok".into());
        c.webhooks.endpoints.push(WebhookEndpoint {
            url: "http://127.0.0.1:8080/hook".into(),
            headers,
            ..Default::default()
        });
        assert!(c.validate().is_err());

        let mut c = Config::default();
        let mut headers = BTreeMap::new();
        headers.insert("X-Ok".into(), "bad\nvalue".into());
        c.webhooks.endpoints.push(WebhookEndpoint {
            url: "http://127.0.0.1:8080/hook".into(),
            headers,
            ..Default::default()
        });
        assert!(c.validate().is_err());
    }
}

#[cfg(test)]
mod retention_tests {
    use super::*;

    #[test]
    fn retention_defaults_and_toml() {
        let c: Config = toml::from_str("[retention]\n").unwrap();
        assert!(!c.retention.enabled);
        assert_eq!(c.retention.max_study_age_days, None);
        assert_eq!(c.retention.max_storage_bytes, None);
        assert_eq!(c.retention.check_interval_secs, 300);
        assert_eq!(c.retention.gc_grace_secs, 60);
        assert_eq!(c.retention, Config::default().retention);
        assert!(c.validate().is_ok());

        let custom: Config = toml::from_str(
            r#"
[retention]
enabled = true
max_study_age_days = 30
max_storage_bytes = 1073741824
check_interval_secs = 60
gc_grace_secs = 15
"#,
        )
        .unwrap();
        assert!(custom.retention.enabled);
        assert_eq!(custom.retention.max_study_age_days, Some(30));
        assert_eq!(custom.retention.max_storage_bytes, Some(1_073_741_824));
        assert_eq!(custom.retention.check_interval_secs, 60);
        assert_eq!(custom.retention.gc_grace_secs, 15);
        assert!(custom.validate().is_ok());
    }

    #[test]
    fn retention_rejects_unknown_fields_and_invalid_values() {
        let err = toml::from_str::<Config>("[retention]\nbogus = 1\n").unwrap_err();
        assert!(err.to_string().contains("unknown field"), "{err}");

        let mut c = Config::default();
        c.retention.check_interval_secs = 0;
        assert!(c.validate().is_err());

        let mut c = Config::default();
        c.retention.max_study_age_days = Some(0);
        assert!(c.validate().is_err());

        let mut c = Config::default();
        c.retention.max_storage_bytes = Some(0);
        assert!(c.validate().is_err());

        // gc_grace_secs = 0 is valid.
        let mut c = Config::default();
        c.retention.gc_grace_secs = 0;
        assert!(c.validate().is_ok());
    }
}
