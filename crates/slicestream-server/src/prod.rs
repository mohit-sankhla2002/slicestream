//! M6 production subsystems (auth, audit, frame cache, Prometheus), shared
//! through [`crate::AppState::prod`].
//!
//! Every field must be cheap to construct in its disabled state and implement
//! `Default` (meaning "disabled"), so tests and embedders can build an
//! `AppState` with `prod: Default::default()`.

use std::sync::Arc;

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
    /// DIMSE configuration (`[dimse]`), used by outbound SCU endpoints (`/api/peers/*`).
    pub dimse: slicestream_dimse::ScpConfig,
}

impl ProdState {
    /// Build from configuration. Background tasks (audit writer, JWKS
    /// refresh) must be spawned here only when a Tokio runtime is active.
    pub fn from_config(config: &Config) -> Arc<ProdState> {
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
            plugins: crate::plugins::PluginRegistry::from_config(&config.plugins),
            dimse: config.dimse.clone(),
        })
    }
}
