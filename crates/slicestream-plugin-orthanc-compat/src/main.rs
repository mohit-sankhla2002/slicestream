//! Native cross-platform `orthanc-compat` plugin for SliceStream (`kind = "exec"` or `"http"`).
//!
//! Exposes familiar Orthanc REST endpoints mounted at `/api/plugins/orthanc-compat/...`
//! backed by SliceStream's high-speed DICOMweb, metrics, deletion, and streaming ZIP APIs:
//!
//! - `GET /system`
//! - `GET /statistics`
//! - `GET /changes?since=0&limit=100`
//! - `GET /studies[?expand]`, `GET /studies/{uid}`, `GET /studies/{uid}/archive`, `DELETE /studies/{uid}`
//! - `GET /series[?expand]`, `GET /series/{uid}`, `GET /series/{uid}/archive`, `DELETE /series/{uid}`

#![forbid(unsafe_code)]

use std::collections::VecDeque;
use std::io::Write;
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use axum::Json;
use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use chrono::Utc;
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use subtle::ConstantTimeEq;
use tokio_util::sync::CancellationToken;

type HmacSha256 = Hmac<Sha256>;

const DEFAULT_MAX_CHANGES: usize = 10_000;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
struct CompatConfig {
    /// Optional override for SliceStream base URL (defaults to `SLICESTREAM_API_URL`).
    api_url: Option<String>,
    /// Optional Bearer token when SliceStream `[auth]` is enabled.
    api_token: Option<String>,
    /// Max in-memory Orthanc `/changes` records retained.
    max_changes: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ChangeRecord {
    #[serde(rename = "Seq")]
    seq: u64,
    #[serde(rename = "ChangeType")]
    change_type: String,
    #[serde(rename = "ResourceType")]
    resource_type: String,
    #[serde(rename = "ID")]
    id: String,
    #[serde(rename = "Path")]
    path: String,
    #[serde(rename = "Date")]
    date: String,
}

struct ChangeLog {
    next_seq: u64,
    max_len: usize,
    items: VecDeque<ChangeRecord>,
}

impl ChangeLog {
    fn new(max_len: usize) -> Self {
        Self {
            next_seq: 1,
            max_len: max_len.max(1),
            items: VecDeque::new(),
        }
    }

    fn push(&mut self, change_type: &str, resource_type: &str, id: String, path: String) -> u64 {
        let seq = self.next_seq;
        self.next_seq = self.next_seq.saturating_add(1);
        if self.items.len() >= self.max_len {
            self.items.pop_front();
        }
        self.items.push_back(ChangeRecord {
            seq,
            change_type: change_type.to_owned(),
            resource_type: resource_type.to_owned(),
            id,
            path,
            date: Utc::now().format("%Y%m%dT%H%M%S").to_string(),
        });
        seq
    }
}

struct CompatState {
    name: String,
    secret: String,
    api_url: String,
    api_token: Option<String>,
    client: reqwest::Client,
    changes: RwLock<ChangeLog>,
    shutdown: CancellationToken,
}

fn sign_payload(secret: &str, body: &[u8]) -> String {
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC key");
    mac.update(body);
    format!("sha256={}", hex::encode(mac.finalize().into_bytes()))
}

fn verify_signature(secret: &str, headers: &HeaderMap, body: &[u8]) -> bool {
    if secret.is_empty() {
        return true;
    }
    let Some(provided) = headers
        .get("x-slicestream-signature")
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let expected = sign_payload(secret, body);
    expected.as_bytes().ct_eq(provided.trim().as_bytes()).into()
}

impl CompatState {
    fn api_req(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        let url = format!("{}{}", self.api_url.trim_end_matches('/'), path);
        let mut req = self.client.request(method, url);
        if let Some(ref tok) = self.api_token
            && !tok.is_empty()
        {
            req = req.header(header::AUTHORIZATION, format!("Bearer {tok}"));
        }
        req
    }
}

/// Extract the first string value of a DICOM JSON tag (e.g. `"0020000D"`).
fn dicom_tag_str(obj: &serde_json::Value, tag: &str) -> Option<String> {
    let val = obj.get(tag)?.get("Value")?.as_array()?.first()?;
    if let Some(s) = val.as_str() {
        return Some(s.to_owned());
    }
    if let Some(alpha) = val.get("Alphabetic").and_then(serde_json::Value::as_str) {
        return Some(alpha.to_owned());
    }
    val.as_i64()
        .map(|n| n.to_string())
        .or_else(|| val.as_u64().map(|n| n.to_string()))
}

fn qido_study_to_orthanc(obj: &serde_json::Value, series_uids: Vec<String>) -> serde_json::Value {
    let study_uid = dicom_tag_str(obj, "0020000D").unwrap_or_default();
    let mut main_tags = serde_json::Map::new();
    for (tag, name) in [
        ("0020000D", "StudyInstanceUID"),
        ("00080020", "StudyDate"),
        ("00080030", "StudyTime"),
        ("00080050", "AccessionNumber"),
        ("00081030", "StudyDescription"),
        ("00200010", "StudyID"),
    ] {
        if let Some(v) = dicom_tag_str(obj, tag) {
            main_tags.insert(name.to_owned(), serde_json::Value::String(v));
        }
    }
    let mut patient_tags = serde_json::Map::new();
    for (tag, name) in [
        ("00100010", "PatientName"),
        ("00100020", "PatientID"),
        ("00100030", "PatientBirthDate"),
        ("00100040", "PatientSex"),
    ] {
        if let Some(v) = dicom_tag_str(obj, tag) {
            patient_tags.insert(name.to_owned(), serde_json::Value::String(v));
        }
    }
    serde_json::json!({
        "ID": study_uid,
        "Type": "Study",
        "MainDicomTags": main_tags,
        "PatientMainDicomTags": patient_tags,
        "Series": series_uids,
    })
}

fn qido_series_to_orthanc(obj: &serde_json::Value) -> serde_json::Value {
    let series_uid = dicom_tag_str(obj, "0020000E").unwrap_or_default();
    let study_uid = dicom_tag_str(obj, "0020000D").unwrap_or_default();
    let mut main_tags = serde_json::Map::new();
    for (tag, name) in [
        ("0020000E", "SeriesInstanceUID"),
        ("00080060", "Modality"),
        ("0008103E", "SeriesDescription"),
        ("00200011", "SeriesNumber"),
    ] {
        if let Some(v) = dicom_tag_str(obj, tag) {
            main_tags.insert(name.to_owned(), serde_json::Value::String(v));
        }
    }
    serde_json::json!({
        "ID": series_uid,
        "Type": "Series",
        "ParentStudy": study_uid,
        "MainDicomTags": main_tags,
    })
}

#[derive(Deserialize)]
struct HookEnvelope {
    #[serde(default)]
    data: serde_json::Value,
}

async fn record_hook(
    state: Arc<CompatState>,
    change_type: &'static str,
    resource_type: &'static str,
    id_key: &'static str,
    path_prefix: &'static str,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if !verify_signature(&state.secret, &headers, &body) {
        return (StatusCode::UNAUTHORIZED, "invalid signature").into_response();
    }
    let env: HookEnvelope = serde_json::from_slice(&body).unwrap_or(HookEnvelope {
        data: serde_json::Value::Null,
    });
    let id = env
        .data
        .get(id_key)
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .to_owned();
    let path = format!("{path_prefix}/{id}");
    let seq = state
        .changes
        .write()
        .unwrap_or_else(|p| p.into_inner())
        .push(change_type, resource_type, id, path);
    Json(serde_json::json!({ "ok": true, "seq": seq })).into_response()
}

async fn healthz(State(state): State<Arc<CompatState>>) -> Response {
    Json(serde_json::json!({ "status": "ok", "plugin": state.name })).into_response()
}

async fn shutdown_handler(
    State(state): State<Arc<CompatState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if !verify_signature(&state.secret, &headers, &body) {
        return (StatusCode::UNAUTHORIZED, "invalid signature").into_response();
    }
    state.shutdown.cancel();
    Json(serde_json::json!({ "stopping": true })).into_response()
}

async fn get_system(State(state): State<Arc<CompatState>>, headers: HeaderMap) -> Response {
    if !verify_signature(&state.secret, &headers, &[]) {
        return (StatusCode::UNAUTHORIZED, "invalid signature").into_response();
    }
    Json(serde_json::json!({
        "Name": "SliceStream",
        "Version": env!("CARGO_PKG_VERSION"),
        "ApiVersion": 24,
        "DatabaseVersion": 6,
        "DicomAet": "SLICESTREAM",
        "PluginsEnabled": true,
        "SliceStream": true,
    }))
    .into_response()
}

async fn get_statistics(State(state): State<Arc<CompatState>>, headers: HeaderMap) -> Response {
    if !verify_signature(&state.secret, &headers, &[]) {
        return (StatusCode::UNAUTHORIZED, "invalid signature").into_response();
    }
    let resp = match state
        .api_req(reqwest::Method::GET, "/api/metrics")
        .timeout(Duration::from_secs(5))
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => r,
        _ => {
            return Json(serde_json::json!({
                "CountPatients": 0,
                "CountStudies": 0,
                "CountSeries": 0,
                "CountInstances": 0,
                "TotalDiskSize": "0",
                "TotalDiskSizeMB": 0,
            }))
            .into_response();
        }
    };
    let bytes = resp.bytes().await.unwrap_or_default();
    let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap_or_default();
    let storage = &v["sample"]["storage"];
    let bytes_used = storage["objects_bytes"].as_u64().unwrap_or(0);
    Json(serde_json::json!({
        "CountPatients": storage["patients"].as_u64().unwrap_or(0),
        "CountStudies": storage["studies"].as_u64().unwrap_or(0),
        "CountSeries": storage["series"].as_u64().unwrap_or(0),
        "CountInstances": storage["instances"].as_u64().unwrap_or(0),
        "TotalDiskSize": bytes_used.to_string(),
        "TotalDiskSizeMB": bytes_used / (1024 * 1024),
    }))
    .into_response()
}

#[derive(Deserialize)]
struct ChangesQuery {
    #[serde(default)]
    since: u64,
    #[serde(default = "default_limit")]
    limit: usize,
}

fn default_limit() -> usize {
    100
}

async fn get_changes(
    State(state): State<Arc<CompatState>>,
    headers: HeaderMap,
    Query(q): Query<ChangesQuery>,
) -> Response {
    if !verify_signature(&state.secret, &headers, &[]) {
        return (StatusCode::UNAUTHORIZED, "invalid signature").into_response();
    }
    let limit = q.limit.clamp(1, 1000);
    let guard = state.changes.read().unwrap_or_else(|p| p.into_inner());
    let last = guard.next_seq.saturating_sub(1);
    let mut out = Vec::new();
    let mut more = false;
    for rec in &guard.items {
        if rec.seq <= q.since {
            continue;
        }
        if out.len() >= limit {
            more = true;
            break;
        }
        out.push(rec.clone());
    }
    Json(serde_json::json!({
        "Changes": out,
        "Done": !more,
        "Last": last,
    }))
    .into_response()
}

#[derive(Deserialize)]
struct ExpandQuery {
    #[serde(default)]
    expand: Option<String>,
}

async fn get_studies(
    State(state): State<Arc<CompatState>>,
    headers: HeaderMap,
    Query(q): Query<ExpandQuery>,
) -> Response {
    if !verify_signature(&state.secret, &headers, &[]) {
        return (StatusCode::UNAUTHORIZED, "invalid signature").into_response();
    }
    let resp = match state
        .api_req(reqwest::Method::GET, "/dicom-web/studies")
        .timeout(Duration::from_secs(10))
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => r,
        Ok(r) => return (r.status(), "upstream error").into_response(),
        Err(e) => return (StatusCode::BAD_GATEWAY, e.to_string()).into_response(),
    };
    let bytes = resp.bytes().await.unwrap_or_default();
    let arr: Vec<serde_json::Value> = serde_json::from_slice(&bytes).unwrap_or_default();
    if q.expand.is_some() {
        let expanded: Vec<serde_json::Value> = arr
            .iter()
            .map(|s| qido_study_to_orthanc(s, Vec::new()))
            .collect();
        Json(expanded).into_response()
    } else {
        let ids: Vec<String> = arr
            .iter()
            .filter_map(|s| dicom_tag_str(s, "0020000D"))
            .collect();
        Json(ids).into_response()
    }
}

async fn get_study(
    State(state): State<Arc<CompatState>>,
    headers: HeaderMap,
    Path(uid): Path<String>,
) -> Response {
    if !verify_signature(&state.secret, &headers, &[]) {
        return (StatusCode::UNAUTHORIZED, "invalid signature").into_response();
    }
    let resp = match state
        .api_req(
            reqwest::Method::GET,
            &format!("/dicom-web/studies?StudyInstanceUID={uid}"),
        )
        .timeout(Duration::from_secs(10))
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => r,
        Ok(r) => return (r.status(), "upstream error").into_response(),
        Err(e) => return (StatusCode::BAD_GATEWAY, e.to_string()).into_response(),
    };
    let bytes = resp.bytes().await.unwrap_or_default();
    let arr: Vec<serde_json::Value> = serde_json::from_slice(&bytes).unwrap_or_default();
    let Some(study) = arr.first() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let series_uids = match state
        .api_req(
            reqwest::Method::GET,
            &format!("/dicom-web/studies/{uid}/series"),
        )
        .timeout(Duration::from_secs(10))
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => {
            let b = r.bytes().await.unwrap_or_default();
            serde_json::from_slice::<Vec<serde_json::Value>>(&b)
                .unwrap_or_default()
                .iter()
                .filter_map(|s| dicom_tag_str(s, "0020000E"))
                .collect()
        }
        _ => Vec::new(),
    };
    Json(qido_study_to_orthanc(study, series_uids)).into_response()
}

async fn stream_archive(state: &CompatState, upstream_path: &str) -> Response {
    let resp = match state
        .api_req(reqwest::Method::GET, upstream_path)
        .send()
        .await
    {
        Ok(r) => r,
        Err(e) => return (StatusCode::BAD_GATEWAY, e.to_string()).into_response(),
    };
    let status = resp.status();
    let ct = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .cloned()
        .unwrap_or_else(|| header::HeaderValue::from_static("application/zip"));
    let cd = resp.headers().get(header::CONTENT_DISPOSITION).cloned();
    let stream = futures_util::stream::unfold(resp, |mut r| async move {
        match r.chunk().await {
            Ok(Some(chunk)) => Some((Ok::<_, std::io::Error>(chunk), r)),
            Ok(None) => None,
            Err(e) => Some((Err(std::io::Error::other(e)), r)),
        }
    });
    let mut builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, ct);
    if let Some(cd_val) = cd {
        builder = builder.header(header::CONTENT_DISPOSITION, cd_val);
    }
    builder
        .body(Body::from_stream(stream))
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
}

async fn get_study_archive(
    State(state): State<Arc<CompatState>>,
    headers: HeaderMap,
    Path(uid): Path<String>,
) -> Response {
    if !verify_signature(&state.secret, &headers, &[]) {
        return (StatusCode::UNAUTHORIZED, "invalid signature").into_response();
    }
    stream_archive(&state, &format!("/api/studies/{uid}/archive")).await
}

async fn delete_study(
    State(state): State<Arc<CompatState>>,
    headers: HeaderMap,
    Path(uid): Path<String>,
) -> Response {
    if !verify_signature(&state.secret, &headers, &[]) {
        return (StatusCode::UNAUTHORIZED, "invalid signature").into_response();
    }
    match state
        .api_req(reqwest::Method::DELETE, &format!("/api/studies/{uid}"))
        .timeout(Duration::from_secs(15))
        .send()
        .await
    {
        Ok(r) => {
            let st = r.status();
            let b = r.bytes().await.unwrap_or_default();
            (st, b).into_response()
        }
        Err(e) => (StatusCode::BAD_GATEWAY, e.to_string()).into_response(),
    }
}

async fn get_series_list(
    State(state): State<Arc<CompatState>>,
    headers: HeaderMap,
    Query(q): Query<ExpandQuery>,
) -> Response {
    if !verify_signature(&state.secret, &headers, &[]) {
        return (StatusCode::UNAUTHORIZED, "invalid signature").into_response();
    }
    let resp = match state
        .api_req(reqwest::Method::GET, "/dicom-web/series")
        .timeout(Duration::from_secs(10))
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => r,
        Ok(r) => return (r.status(), "upstream error").into_response(),
        Err(e) => return (StatusCode::BAD_GATEWAY, e.to_string()).into_response(),
    };
    let bytes = resp.bytes().await.unwrap_or_default();
    let arr: Vec<serde_json::Value> = serde_json::from_slice(&bytes).unwrap_or_default();
    if q.expand.is_some() {
        let expanded: Vec<serde_json::Value> = arr.iter().map(qido_series_to_orthanc).collect();
        Json(expanded).into_response()
    } else {
        let ids: Vec<String> = arr
            .iter()
            .filter_map(|s| dicom_tag_str(s, "0020000E"))
            .collect();
        Json(ids).into_response()
    }
}

async fn get_series_one(
    State(state): State<Arc<CompatState>>,
    headers: HeaderMap,
    Path(uid): Path<String>,
) -> Response {
    if !verify_signature(&state.secret, &headers, &[]) {
        return (StatusCode::UNAUTHORIZED, "invalid signature").into_response();
    }
    let resp = match state
        .api_req(
            reqwest::Method::GET,
            &format!("/dicom-web/series?SeriesInstanceUID={uid}"),
        )
        .timeout(Duration::from_secs(10))
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => r,
        Ok(r) => return (r.status(), "upstream error").into_response(),
        Err(e) => return (StatusCode::BAD_GATEWAY, e.to_string()).into_response(),
    };
    let bytes = resp.bytes().await.unwrap_or_default();
    let arr: Vec<serde_json::Value> = serde_json::from_slice(&bytes).unwrap_or_default();
    let Some(series) = arr.first() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    Json(qido_series_to_orthanc(series)).into_response()
}

async fn get_series_archive(
    State(state): State<Arc<CompatState>>,
    headers: HeaderMap,
    Path(uid): Path<String>,
) -> Response {
    if !verify_signature(&state.secret, &headers, &[]) {
        return (StatusCode::UNAUTHORIZED, "invalid signature").into_response();
    }
    stream_archive(&state, &format!("/api/series/{uid}/archive")).await
}

async fn delete_series(
    State(state): State<Arc<CompatState>>,
    headers: HeaderMap,
    Path(uid): Path<String>,
) -> Response {
    if !verify_signature(&state.secret, &headers, &[]) {
        return (StatusCode::UNAUTHORIZED, "invalid signature").into_response();
    }
    match state
        .api_req(reqwest::Method::DELETE, &format!("/api/series/{uid}"))
        .timeout(Duration::from_secs(15))
        .send()
        .await
    {
        Ok(r) => {
            let st = r.status();
            let b = r.bytes().await.unwrap_or_default();
            (st, b).into_response()
        }
        Err(e) => (StatusCode::BAD_GATEWAY, e.to_string()).into_response(),
    }
}

fn build_router(state: Arc<CompatState>) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/_shutdown", post(shutdown_handler))
        .route(
            "/hooks/instance-stored",
            post(
                |State(st): State<Arc<CompatState>>, h: HeaderMap, b: Bytes| {
                    record_hook(
                        st,
                        "NewInstance",
                        "Instance",
                        "sop_instance_uid",
                        "/instances",
                        h,
                        b,
                    )
                },
            ),
        )
        .route(
            "/hooks/study-stable",
            post(
                |State(st): State<Arc<CompatState>>, h: HeaderMap, b: Bytes| {
                    record_hook(
                        st,
                        "StableStudy",
                        "Study",
                        "study_instance_uid",
                        "/studies",
                        h,
                        b,
                    )
                },
            ),
        )
        .route(
            "/hooks/study-deleted",
            post(
                |State(st): State<Arc<CompatState>>, h: HeaderMap, b: Bytes| {
                    record_hook(st, "Deleted", "Study", "study_uid", "/studies", h, b)
                },
            ),
        )
        .route(
            "/hooks/series-deleted",
            post(
                |State(st): State<Arc<CompatState>>, h: HeaderMap, b: Bytes| {
                    record_hook(st, "Deleted", "Series", "series_uid", "/series", h, b)
                },
            ),
        )
        .route(
            "/hooks/instance-deleted",
            post(
                |State(st): State<Arc<CompatState>>, h: HeaderMap, b: Bytes| {
                    record_hook(st, "Deleted", "Instance", "sop_uid", "/instances", h, b)
                },
            ),
        )
        .route("/http", get(get_system))
        .route("/http/system", get(get_system))
        .route("/http/statistics", get(get_statistics))
        .route("/http/changes", get(get_changes))
        .route("/http/studies", get(get_studies))
        .route("/http/studies/{uid}", get(get_study).delete(delete_study))
        .route("/http/studies/{uid}/archive", get(get_study_archive))
        .route("/http/series", get(get_series_list))
        .route(
            "/http/series/{uid}",
            get(get_series_one).delete(delete_series),
        )
        .route("/http/series/{uid}/archive", get(get_series_archive))
        .with_state(state)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();

    let name = std::env::var("SLICESTREAM_PLUGIN_NAME").unwrap_or_else(|_| "orthanc-compat".into());
    let host = std::env::var("SLICESTREAM_PLUGIN_HOST").unwrap_or_else(|_| "127.0.0.1".into());
    let port: u16 = std::env::var("SLICESTREAM_PLUGIN_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let secret = std::env::var("SLICESTREAM_PLUGIN_SECRET").unwrap_or_default();
    let cfg: CompatConfig = std::env::var("SLICESTREAM_PLUGIN_CONFIG")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(|s| serde_json::from_str(&s))
        .transpose()?
        .unwrap_or_default();

    let api_url = cfg
        .api_url
        .or_else(|| std::env::var("SLICESTREAM_API_URL").ok())
        .unwrap_or_else(|| "http://127.0.0.1:8080".to_owned());

    let shutdown = CancellationToken::new();
    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());

    let state = Arc::new(CompatState {
        name,
        secret,
        api_url,
        api_token: cfg.api_token,
        client,
        changes: RwLock::new(ChangeLog::new(
            cfg.max_changes.unwrap_or(DEFAULT_MAX_CHANGES),
        )),
        shutdown: shutdown.clone(),
    });

    let addr: SocketAddr = format!("{host}:{port}").parse()?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let bound_port = listener.local_addr()?.port();

    println!(r#"{{"ready":true,"port":{bound_port}}}"#);
    let _ = std::io::stdout().flush();

    axum::serve(listener, build_router(state))
        .with_graceful_shutdown(async move {
            tokio::select! {
                _ = shutdown.cancelled() => {}
                _ = tokio::signal::ctrl_c() => {}
            }
        })
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use axum::http::{Method, Request};
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    use super::*;

    #[tokio::test]
    async fn system_and_changes_match_orthanc_shape() {
        let secret = "compat-secret";
        let state = Arc::new(CompatState {
            name: "orthanc-compat".into(),
            secret: secret.into(),
            api_url: "http://127.0.0.1:8080".into(),
            api_token: None,
            client: reqwest::Client::new(),
            changes: RwLock::new(ChangeLog::new(100)),
            shutdown: CancellationToken::new(),
        });
        let app = build_router(state);

        // /http/system
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/http/system")
                    .header("x-slicestream-signature", sign_payload(secret, &[]))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let sys: serde_json::Value =
            serde_json::from_slice(&res.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(sys["Name"], "SliceStream");
        assert_eq!(sys["SliceStream"], true);

        // Push a study.stable hook and verify /http/changes.
        let body = serde_json::to_vec(&serde_json::json!({
            "event": "study.stable",
            "data": { "study_instance_uid": "1.2.840.100" }
        }))
        .unwrap();
        let hook_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/hooks/study-stable")
                    .header("x-slicestream-signature", sign_payload(secret, &body))
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(hook_res.status(), StatusCode::OK);

        let changes_res = app
            .oneshot(
                Request::builder()
                    .uri("/http/changes?since=0")
                    .header("x-slicestream-signature", sign_payload(secret, &[]))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let ch: serde_json::Value =
            serde_json::from_slice(&changes_res.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert_eq!(ch["Done"], true);
        assert_eq!(ch["Last"], 1);
        assert_eq!(ch["Changes"][0]["ChangeType"], "StableStudy");
        assert_eq!(ch["Changes"][0]["ID"], "1.2.840.100");
    }
}
