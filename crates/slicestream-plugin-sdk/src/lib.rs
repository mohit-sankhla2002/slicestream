//! Ergonomic guest SDK for building universal WASI Preview 2 (`.wasm`)
//! SliceStream plugins that run identically on Linux, macOS, and Windows.

pub use serde;
pub use serde_json;
pub use wit_bindgen;

wit_bindgen::generate!({
    path: "../../wit/slicestream-plugin.wit",
    world: "slicestream-plugin",
    pub_export_macro: true,
    export_macro_name: "export_wit_plugin",
});

pub use exports::slicestream::plugin::handler::{
    BeforeStoreDecision, Guest, HttpRequest, HttpResponse,
};

use serde::{Deserialize, Serialize};

/// Payload delivered to `on_instance_stored`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredEvent {
    pub series_instance_uid: String,
    pub sop_instance_uid: String,
}

/// Payload delivered to `on_before_store`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BeforeStoreMeta {
    pub sop_instance_uid: Option<String>,
    pub series_instance_uid: Option<String>,
    pub study_instance_uid: Option<String>,
    pub sop_class_uid: Option<String>,
    pub transfer_syntax_uid: Option<String>,
    pub modality: Option<String>,
    pub patient_id: Option<String>,
    pub study_description: Option<String>,
    pub source: Option<String>,
    pub calling_ae: Option<String>,
}

/// Payload delivered to `on_route_decide`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RouteMeta {
    pub study_instance_uid: String,
    pub series_instance_uid: String,
    pub sop_instance_uid: String,
    pub modality: Option<String>,
    pub patient_id: Option<String>,
    pub source: Option<String>,
}

/// Helper to construct an accepted `BeforeStoreDecision`.
pub fn accept() -> BeforeStoreDecision {
    BeforeStoreDecision {
        accept: true,
        status: 200,
        reason: None,
    }
}

/// Helper to construct a rejected `BeforeStoreDecision`.
pub fn reject(status: u16, reason: impl Into<String>) -> BeforeStoreDecision {
    BeforeStoreDecision {
        accept: false,
        status,
        reason: Some(reason.into()),
    }
}

/// Helper to construct a JSON `HttpResponse`.
pub fn json_response(status: u16, value: &serde_json::Value) -> HttpResponse {
    HttpResponse {
        status,
        headers: vec![("content-type".to_owned(), "application/json".to_owned())],
        body: value.to_string().into_bytes(),
    }
}
