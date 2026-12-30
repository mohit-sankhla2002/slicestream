//! M6 production subsystems (auth, audit, frame cache, Prometheus), shared
//! through [`crate::AppState::prod`].
//!
//! Every field must be cheap to construct in its disabled state and implement
//! `Default` (meaning "disabled"), so tests and embedders can build an
//! `AppState` with `prod: Default::default()`.

use std::sync::Arc;

use tokio_util::sync::CancellationToken;

use crate::config::Config;

/// Identity attached to an authenticated request.
///
/// The auth middleware inserts a `Principal` into the request extensions
/// and copies it into the response extensions, so outer layers (audit,
/// metrics) can read who made the call after the handler returns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Principal {
    /// `sub` claim, static-token subject, or `"anonymous"`.
    pub subject: String,
    /// Granted roles: `"reader"`, `"writer"`, `"admin"`.
    pub roles: Vec<String>,
    /// How the caller authenticated: `"jwt"`, `"static"`, `"anonymous"`.
    pub method: &'static str,
}

/// Marker the auth middleware inserts into the *response* extensions when a
/// request is rejected (401 or 403), so the audit layer can log a failed
/// `UserAuthentication` event.
#[derive(Clone, Debug)]
pub struct AuthFailure {
    pub subject: Option<String>,
    pub reason: String,
}

#[derive(Default)]
pub struct ProdState {
    /// Bearer authentication state (`[auth]`).
    pub auth: crate::auth::AuthState,
    /// ATNA audit log writer (`[audit]`).
    pub audit: crate::audit::AuditLog,
    /// In-memory LRU cache of frame bytes (`[frame_cache]`).
    pub frame_cache: crate::frame_cache::FrameCache,
    /// Sharded in-memory cache of WADO-RS instance metadata + frame tables.
    pub instance_cache: crate::frame_cache::InstanceLookupCache,
    /// Prometheus registry and `/metrics` switch (`[metrics]`).
    pub prometheus: crate::prometheus::Prometheus,
    /// Verified frame compression policy and telemetry (`[compression]`).
    pub compression: crate::compression::CompressionPolicy,
    /// Extensible plugin hook registry (`[[plugins]]`).
    pub plugins: crate::plugins::PluginRegistry,
    /// Unified real-time lifecycle event bus (`/api/events/ws`, `/api/events/history`).
    pub events: crate::events::EventBus,
    /// DIMSE configuration (`[dimse]`), used by outbound SCU endpoints (`/api/peers/*`).
    pub dimse: slicestream_dimse::ScpConfig,
}

impl ProdState {
    /// Build from configuration. Background tasks (audit writer, JWKS
    /// refresh) must be spawned here only when a Tokio runtime is active.
    pub fn from_config(config: &Config) -> Arc<ProdState> {
        Self::from_config_with_shutdown(config, CancellationToken::new(), None)
    }

    /// Build from configuration with explicit shutdown token and local HTTP API
    /// base URL (forwarded to supervised `exec` plugins as `SLICESTREAM_API_URL`).
    pub fn from_config_with_shutdown(
        config: &Config,
        shutdown: CancellationToken,
        api_base_url: Option<String>,
    ) -> Arc<ProdState> {
        let mut discovered_configs = Vec::new();
        if config.plugin_manager.enabled && config.plugin_manager.auto_discover {
            let dir = config.plugin_manager.resolved_dir(&config.storage.root);
            match crate::plugin_manifest::discover_plugins(&dir) {
                Ok(found) => {
                    for item in found {
                        if !item.manifest.enabled {
                            continue;
                        }
                        match item.to_plugin_config() {
                            Ok(pcfg) => discovered_configs.push(pcfg),
                            Err(e) => {
                                tracing::warn!(
                                    plugin = %item.manifest.name,
                                    dir = %item.dir.display(),
                                    error = %e,
                                    "skipping plugin that failed manifest/checksum validation"
                                );
                            }
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(dir = %dir.display(), error = %e, "plugin auto-discovery failed");
                }
            }
        }
        let merged_plugins =
            crate::plugin_manifest::merge_plugin_configs(discovered_configs, &config.plugins);
        Arc::new(ProdState {
            auth: crate::auth::AuthState::from_config_with_metrics(
                &config.auth,
                config.metrics.prometheus_require_auth,
            ),
            audit: crate::audit::AuditLog::new(&config.audit, &config.storage.root),
            frame_cache: crate::frame_cache::FrameCache::new(&config.frame_cache),
            instance_cache: crate::frame_cache::InstanceLookupCache::new(),
            prometheus: crate::prometheus::Prometheus::from_config(&config.metrics),
            compression: crate::compression::CompressionPolicy::new(&config.compression),
            plugins: crate::plugins::PluginRegistry::from_config_with_shutdown(
                &merged_plugins,
                shutdown,
                api_base_url,
            ),
            events: crate::events::EventBus::new(),
            dimse: config.dimse.clone(),
        })
    }
}
