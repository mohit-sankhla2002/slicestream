//! Example universal WASI Preview 2 SliceStream plugin (`modality-router`).
//!
//! Reads a modality -> destination peer map from `[config]` in `plugin.toml`
//! (e.g. `{"routes": {"CT": ["CT_ARCHIVE"], "MR": ["MR_WORKSTATION"]}}`),
//! decides dynamic routes in `on_route_decide`, rejects disallowed modalities
//! in `on_before_store` when `blocked_modalities` is configured, and exposes
//! `GET /api/plugins/modality-router/rules`.

use std::collections::BTreeMap;
use std::sync::Mutex;

use serde::Deserialize;
use slicestream_plugin_sdk::{
    BeforeStoreDecision, BeforeStoreMeta, Guest, HttpRequest, HttpResponse, RouteMeta, accept,
    export_wit_plugin, json_response, reject,
};

#[derive(Debug, Default, Deserialize)]
struct RouterConfig {
    #[serde(default)]
    routes: BTreeMap<String, Vec<String>>,
    #[serde(default)]
    blocked_modalities: Vec<String>,
}

static CONFIG: Mutex<Option<RouterConfig>> = Mutex::new(None);

struct ModalityRouter;

impl Guest for ModalityRouter {
    fn init(config_json: String) -> Result<(), String> {
        let parsed: RouterConfig = if config_json.trim().is_empty() {
            RouterConfig::default()
        } else {
            serde_json::from_str(&config_json).map_err(|e| format!("invalid router config: {e}"))?
        };
        *CONFIG.lock().map_err(|e| e.to_string())? = Some(parsed);
        Ok(())
    }

    fn on_instance_stored(_event_json: String) -> Result<(), String> {
        Ok(())
    }

    fn on_study_stable(_event_json: String) -> Result<(), String> {
        Ok(())
    }

    fn on_deleted(_hook: String, _event_json: String) -> Result<(), String> {
        Ok(())
    }

    fn on_before_store(meta_json: String) -> Result<BeforeStoreDecision, String> {
        let meta: BeforeStoreMeta =
            serde_json::from_str(&meta_json).map_err(|e| format!("parse before_store meta: {e}"))?;
        let guard = CONFIG.lock().map_err(|e| e.to_string())?;
        if let Some(cfg) = guard.as_ref()
            && let Some(mod_str) = meta.modality.as_deref()
            && cfg
                .blocked_modalities
                .iter()
                .any(|b| b.eq_ignore_ascii_case(mod_str))
        {
            return Ok(reject(
                422,
                format!("modality {mod_str:?} blocked by modality-router policy"),
            ));
        }
        Ok(accept())
    }

    fn on_route_decide(meta_json: String) -> Result<Vec<String>, String> {
        let meta: RouteMeta =
            serde_json::from_str(&meta_json).map_err(|e| format!("parse route meta: {e}"))?;
        let guard = CONFIG.lock().map_err(|e| e.to_string())?;
        let Some(cfg) = guard.as_ref() else {
            return Ok(Vec::new());
        };
        let Some(modality) = meta.modality.as_deref() else {
            return Ok(Vec::new());
        };
        for (k, dests) in &cfg.routes {
            if k.eq_ignore_ascii_case(modality) || k == "*" {
                return Ok(dests.clone());
            }
        }
        Ok(Vec::new())
    }

    fn handle_http(req: HttpRequest) -> Result<HttpResponse, String> {
        let guard = CONFIG.lock().map_err(|e| e.to_string())?;
        let routes = guard
            .as_ref()
            .map(|c| &c.routes)
            .cloned()
            .unwrap_or_default();
        let blocked = guard
            .as_ref()
            .map(|c| &c.blocked_modalities)
            .cloned()
            .unwrap_or_default();
        Ok(json_response(
            200,
            &serde_json::json!({
                "plugin": "modality-router",
                "method": req.method,
                "subpath": req.subpath,
                "routes": routes,
                "blocked_modalities": blocked,
            }),
        ))
    }
}

export_wit_plugin!(ModalityRouter with_types_in slicestream_plugin_sdk);
