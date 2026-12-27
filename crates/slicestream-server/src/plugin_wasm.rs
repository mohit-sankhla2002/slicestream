//! Sandboxed WASI Preview 2 (`kind = "wasm"`) plugin adapter implementing [`Plugin`].

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::Request;
use axum::http::{HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use slicestream_plugin_wasm::{WasmHttpRequest, WasmPluginOptions, WasmPluginRuntime};
use slicestream_store::{DeleteScope, DeletedEvent, StoredEvent, StudyStableEvent};

use crate::plugins::{
    BeforeStoreDecision, BeforeStoreMeta, BoxFuture, HOOK_INSTANCE_DELETED, HOOK_SERIES_DELETED,
    HOOK_STUDY_DELETED, MAX_PLUGIN_HTTP_BODY, Plugin, PluginConfig, PluginHealth, PluginKind,
    RouteMeta,
};
use crate::prod::Principal;

/// Sandboxed WASI P2 Component plugin compiled once and run per-call on
/// Tokio's blocking pool with strict memory, fuel, and wall-clock limits.
#[derive(Debug)]
pub struct WasmPlugin {
    name: String,
    hooks: Vec<String>,
    runtime: Arc<WasmPluginRuntime>,
}

impl WasmPlugin {
    /// Compile and initialize a `.wasm` plugin from `config`.
    pub fn from_config(config: &PluginConfig) -> anyhow::Result<Self> {
        let path = config
            .wasm_path
            .as_deref()
            .ok_or_else(|| anyhow::anyhow!("plugin {:?} missing wasm_path", config.name))?;
        let config_json = serde_json::to_string(&config.config).unwrap_or_else(|_| "{}".to_owned());
        let max_memory_bytes = usize::try_from(config.max_memory_mb.max(1))
            .unwrap_or(64)
            .saturating_mul(1024 * 1024);
        let options = WasmPluginOptions {
            name: config.name.clone(),
            config_json,
            max_memory_bytes,
            max_fuel: config.max_fuel.max(10_000),
            timeout: Duration::from_secs(config.timeout_secs.max(1)),
        };
        let runtime = WasmPluginRuntime::from_file(path, options)?;
        Ok(Self {
            name: config.name.clone(),
            hooks: config.hooks.clone(),
            runtime: Arc::new(runtime),
        })
    }
}

impl Plugin for WasmPlugin {
    fn name(&self) -> &str {
        &self.name
    }

    fn kind(&self) -> &str {
        PluginKind::Wasm.as_str()
    }

    fn hooks(&self) -> Vec<String> {
        self.hooks.clone()
    }

    fn on_instance_stored<'a>(
        &'a self,
        event: &'a StoredEvent,
    ) -> BoxFuture<'a, Result<(), String>> {
        let rt = Arc::clone(&self.runtime);
        let payload = serde_json::json!({
            "series_instance_uid": event.series_instance_uid,
            "sop_instance_uid": event.sop_instance_uid,
        })
        .to_string();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || rt.on_instance_stored(&payload))
                .await
                .map_err(|e| format!("wasm task panicked: {e}"))?
        })
    }

    fn on_study_stable<'a>(
        &'a self,
        event: &'a StudyStableEvent,
    ) -> BoxFuture<'a, Result<(), String>> {
        let rt = Arc::clone(&self.runtime);
        let payload =
            serde_json::to_string(event).map_err(|e| format!("serialize study.stable event: {e}"));
        Box::pin(async move {
            let payload = payload?;
            tokio::task::spawn_blocking(move || rt.on_study_stable(&payload))
                .await
                .map_err(|e| format!("wasm task panicked: {e}"))?
        })
    }

    fn on_deleted<'a>(&'a self, event: &'a DeletedEvent) -> BoxFuture<'a, Result<(), String>> {
        let rt = Arc::clone(&self.runtime);
        let hook = match event.scope {
            DeleteScope::Study => HOOK_STUDY_DELETED,
            DeleteScope::Series => HOOK_SERIES_DELETED,
            DeleteScope::Instance => HOOK_INSTANCE_DELETED,
        };
        let payload =
            serde_json::to_string(event).map_err(|e| format!("serialize deleted event: {e}"));
        Box::pin(async move {
            let payload = payload?;
            tokio::task::spawn_blocking(move || rt.on_deleted(hook, &payload))
                .await
                .map_err(|e| format!("wasm task panicked: {e}"))?
        })
    }

    fn on_before_store<'a>(
        &'a self,
        meta: &'a BeforeStoreMeta,
    ) -> BoxFuture<'a, Result<BeforeStoreDecision, String>> {
        let rt = Arc::clone(&self.runtime);
        let payload =
            serde_json::to_string(meta).map_err(|e| format!("serialize before_store meta: {e}"));
        Box::pin(async move {
            let payload = payload?;
            let dec = tokio::task::spawn_blocking(move || rt.on_before_store(&payload))
                .await
                .map_err(|e| format!("wasm task panicked: {e}"))??;
            if dec.accept {
                Ok(BeforeStoreDecision::Accept)
            } else {
                Ok(BeforeStoreDecision::Reject {
                    status: if dec.status >= 400 && dec.status < 600 {
                        dec.status
                    } else {
                        422
                    },
                    reason: dec
                        .reason
                        .unwrap_or_else(|| "rejected by WASM plugin".to_owned()),
                })
            }
        })
    }

    fn on_route_decide<'a>(
        &'a self,
        meta: &'a RouteMeta,
    ) -> BoxFuture<'a, Result<Vec<String>, String>> {
        let rt = Arc::clone(&self.runtime);
        let payload =
            serde_json::to_string(meta).map_err(|e| format!("serialize route.decide meta: {e}"));
        Box::pin(async move {
            let payload = payload?;
            tokio::task::spawn_blocking(move || rt.on_route_decide(&payload))
                .await
                .map_err(|e| format!("wasm task panicked: {e}"))?
        })
    }

    fn handle_http<'a>(&'a self, subpath: &'a str, req: Request) -> BoxFuture<'a, Response> {
        let rt = Arc::clone(&self.runtime);
        let subpath = subpath.trim_start_matches('/').to_owned();
        let method = req.method().as_str().to_owned();
        let query = req.uri().query().unwrap_or("").to_owned();
        let principal = req.extensions().get::<Principal>().cloned();
        let headers: Vec<(String, String)> = req
            .headers()
            .iter()
            .filter(|(name, _)| !matches!(name.as_str(), "authorization" | "cookie" | "host"))
            .filter_map(|(k, v)| Some((k.as_str().to_owned(), v.to_str().ok()?.to_owned())))
            .collect();

        Box::pin(async move {
            let body = match axum::body::to_bytes(req.into_body(), MAX_PLUGIN_HTTP_BODY).await {
                Ok(b) => b.to_vec(),
                Err(_) => {
                    return (
                        StatusCode::PAYLOAD_TOO_LARGE,
                        "plugin request body exceeds limit",
                    )
                        .into_response();
                }
            };
            let wasm_req = WasmHttpRequest {
                method,
                subpath,
                query,
                headers,
                body,
                subject: principal.as_ref().map(|p| p.subject.clone()),
                roles: principal.map(|p| p.roles).unwrap_or_default(),
            };
            let res = tokio::task::spawn_blocking(move || rt.handle_http(&wasm_req)).await;
            match res {
                Ok(Ok(resp)) => {
                    let status =
                        StatusCode::from_u16(resp.status).unwrap_or(StatusCode::BAD_GATEWAY);
                    let mut builder = Response::builder().status(status);
                    for (k, v) in resp.headers {
                        if let (Ok(hn), Ok(hv)) = (
                            HeaderName::from_bytes(k.as_bytes()),
                            HeaderValue::from_str(&v),
                        ) {
                            builder = builder.header(hn, hv);
                        }
                    }
                    builder
                        .body(Body::from(resp.body))
                        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
                }
                Ok(Err(err)) => {
                    tracing::warn!(plugin = %self.name, error = %err, "WASM plugin HTTP error");
                    (StatusCode::BAD_GATEWAY, err).into_response()
                }
                Err(e) => {
                    tracing::warn!(plugin = %self.name, error = %e, "WASM plugin task panicked");
                    (StatusCode::INTERNAL_SERVER_ERROR, "wasm plugin panicked").into_response()
                }
            }
        })
    }

    fn health<'a>(&'a self) -> BoxFuture<'a, PluginHealth> {
        let opts = self.runtime.options().clone();
        Box::pin(async move {
            PluginHealth {
                name: self.name.clone(),
                kind: PluginKind::Wasm.as_str().to_owned(),
                status: "healthy".into(),
                detail: Some(format!(
                    "compiled WASI P2 component (mem {} MiB, fuel {})",
                    opts.max_memory_bytes / (1024 * 1024),
                    opts.max_fuel
                )),
                restarts: 0,
            }
        })
    }
}
