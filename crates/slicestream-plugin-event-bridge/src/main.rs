//! Native cross-platform `event-bridge` plugin for SliceStream (`kind = "exec"` or `"http"`).
//!
//! Captures every SliceStream lifecycle event (`instance.stored`, `study.stable`,
//! `study.deleted`, `series.deleted`, `instance.deleted`) and makes it effortless
//! for external applications—especially software migrating off Orthanc—to connect via:
//!
//! 1. **Orthanc-compatible `/changes` polling:**
//!    `GET /api/plugins/event-bridge/changes?since=0&limit=100`
//! 2. **Live Server-Sent Events (SSE) stream with replay:**
//!    `GET /api/plugins/event-bridge/events?since=0` (or `Last-Event-ID` header)
//! 3. **Queryable JSON event history & stats:**
//!    `GET /api/plugins/event-bridge/history`, `GET /api/plugins/event-bridge/stats`
//! 4. **Outbound HTTP push fan-out & replay:**
//!    Configured via `[config] targets = [...]`, plus `POST /api/plugins/event-bridge/replay`.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, VecDeque};
use std::convert::Infallible;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use chrono::Utc;
use futures_util::stream::{self, Stream};
use futures_util::{SinkExt, StreamExt};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use subtle::ConstantTimeEq;
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

type HmacSha256 = Hmac<Sha256>;

const DEFAULT_MAX_EVENTS: usize = 10_000;
const BROADCAST_CAP: usize = 1024;

/// Outbound push target configured under `[config] targets` in `plugin.toml`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ForwardTarget {
    pub url: String,
    /// `"slicestream"` (default) or `"orthanc"`.
    pub format: String,
    /// Subscribed event names, or `["*"]` for all events.
    pub events: Vec<String>,
    /// Optional HMAC-SHA256 secret sent in `X-Slicestream-Signature`.
    pub secret: Option<String>,
    pub timeout_secs: u64,
    pub max_retries: u32,
    pub headers: BTreeMap<String, String>,
}

impl Default for ForwardTarget {
    fn default() -> Self {
        Self {
            url: String::new(),
            format: "slicestream".to_owned(),
            events: vec!["*".to_owned()],
            secret: None,
            timeout_secs: 5,
            max_retries: 3,
            headers: BTreeMap::new(),
        }
    }
}

/// Plugin runtime configuration deserialized from `SLICESTREAM_PLUGIN_CONFIG`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct BridgeConfig {
    /// Maximum captured events kept in the in-memory ring buffer.
    pub max_events: usize,
    /// Optional path to an append-only JSONL journal file so events survive restarts.
    pub journal_path: Option<PathBuf>,
    /// Optional outbound HTTP targets to push captured events to.
    pub targets: Vec<ForwardTarget>,
}

impl Default for BridgeConfig {
    fn default() -> Self {
        Self {
            max_events: DEFAULT_MAX_EVENTS,
            journal_path: None,
            targets: Vec::new(),
        }
    }
}

/// Normalized captured event stored in the ring buffer and optional JSONL journal.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapturedEvent {
    pub seq: u64,
    pub event: String,
    pub timestamp: u64,
    pub date_orthanc: String,
    pub change_type: String,
    pub resource_type: String,
    pub resource_id: String,
    pub path: String,
    pub data: serde_json::Value,
}

impl CapturedEvent {
    /// Render in Orthanc `/changes` item shape (including SliceStream extensions).
    pub fn to_orthanc_change(&self) -> serde_json::Value {
        serde_json::json!({
            "Seq": self.seq,
            "ChangeType": self.change_type,
            "ResourceType": self.resource_type,
            "ID": self.resource_id,
            "Path": self.path,
            "Date": self.date_orthanc,
            "SliceStreamEvent": self.event,
            "Data": self.data,
        })
    }
}

struct EventStore {
    next_seq: u64,
    max_events: usize,
    events: VecDeque<CapturedEvent>,
    by_event: BTreeMap<String, u64>,
    journal_path: Option<PathBuf>,
}

impl EventStore {
    fn load(max_events: usize, journal_path: Option<PathBuf>) -> Self {
        let cap = max_events.max(1);
        let mut store = Self {
            next_seq: 1,
            max_events: cap,
            events: VecDeque::with_capacity(cap.min(1024)),
            by_event: BTreeMap::new(),
            journal_path: journal_path.clone(),
        };
        if let Some(path) = journal_path
            && path.is_file()
            && let Ok(file) = File::open(&path)
        {
            for line in BufReader::new(file).lines().map_while(Result::ok) {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                if let Ok(ev) = serde_json::from_str::<CapturedEvent>(trimmed) {
                    store.next_seq = store.next_seq.max(ev.seq.saturating_add(1));
                    *store.by_event.entry(ev.event.clone()).or_insert(0) += 1;
                    if store.events.len() >= store.max_events {
                        store.events.pop_front();
                    }
                    store.events.push_back(ev);
                }
            }
        }
        store
    }

    fn append(&mut self, event: &str, timestamp: u64, data: serde_json::Value) -> CapturedEvent {
        let seq = self.next_seq;
        self.next_seq = self.next_seq.saturating_add(1);
        let (change_type, resource_type, resource_id, path) = map_orthanc_fields(event, &data);
        let date_orthanc = Utc::now().format("%Y%m%dT%H%M%S").to_string();

        let captured = CapturedEvent {
            seq,
            event: event.to_owned(),
            timestamp,
            date_orthanc,
            change_type: change_type.to_owned(),
            resource_type: resource_type.to_owned(),
            resource_id,
            path,
            data,
        };

        *self.by_event.entry(captured.event.clone()).or_insert(0) += 1;
        if self.events.len() >= self.max_events {
            self.events.pop_front();
        }
        self.events.push_back(captured.clone());

        if let Some(ref journal) = self.journal_path {
            if let Some(parent) = journal.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(journal)
                && let Ok(line) = serde_json::to_string(&captured)
            {
                let _ = writeln!(f, "{line}");
            }
        }

        captured
    }

    fn since(
        &self,
        since_seq: u64,
        limit: usize,
        event_filter: Option<&str>,
    ) -> (Vec<CapturedEvent>, bool, u64) {
        let last = self.next_seq.saturating_sub(1);
        let mut out = Vec::new();
        let mut has_more = false;
        for ev in &self.events {
            if ev.seq <= since_seq {
                continue;
            }
            if let Some(filter) = event_filter
                && ev.event != filter
            {
                continue;
            }
            if out.len() >= limit {
                has_more = true;
                break;
            }
            out.push(ev.clone());
        }
        (!out.is_empty() || !has_more)
            .then_some((out, !has_more, last))
            .unwrap()
    }
}

fn map_orthanc_fields(
    event: &str,
    data: &serde_json::Value,
) -> (&'static str, &'static str, String, String) {
    let str_field = |key: &str| -> String {
        data.get(key)
            .and_then(serde_json::Value::as_str)
            .unwrap_or("")
            .to_owned()
    };
    match event {
        "instance.stored" => {
            let id = str_field("sop_instance_uid");
            let path = format!("/instances/{id}");
            ("NewInstance", "Instance", id, path)
        }
        "study.stable" => {
            let id = str_field("study_instance_uid");
            let path = format!("/studies/{id}");
            ("StableStudy", "Study", id, path)
        }
        "study.deleted" => {
            let id = str_field("study_uid");
            let path = format!("/studies/{id}");
            ("Deleted", "Study", id, path)
        }
        "series.deleted" => {
            let id = str_field("series_uid");
            let path = format!("/series/{id}");
            ("Deleted", "Series", id, path)
        }
        "instance.deleted" => {
            let id = str_field("sop_uid");
            let path = format!("/instances/{id}");
            ("Deleted", "Instance", id, path)
        }
        "study.anonymized" | "study.modified" => {
            let id = str_field("study_instance_uid");
            let path = format!("/studies/{id}");
            ("UpdatedAttachment", "Study", id, path)
        }
        "routing.completed" | "routing.failed" => {
            let id = str_field("target_uid");
            let path = format!("/routing/{id}");
            ("JobSuccess", "System", id, path)
        }
        "archive.completed" | "archive.failed" => {
            let id = str_field("job_id");
            let path = format!("/archives/{id}");
            ("JobSuccess", "System", id, path)
        }
        _ => ("Custom", "System", String::new(), "/".to_owned()),
    }
}

struct BridgeState {
    name: String,
    secret: String,
    store: RwLock<EventStore>,
    tx: broadcast::Sender<CapturedEvent>,
    targets: Vec<ForwardTarget>,
    client: reqwest::Client,
    forwarded_ok: AtomicU64,
    forwarded_err: AtomicU64,
    shutdown: CancellationToken,
}

fn sign_payload(secret: &str, body: &[u8]) -> String {
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key size");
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

fn target_matches(target: &ForwardTarget, event: &str) -> bool {
    target.events.iter().any(|e| e == "*" || e == event)
}

async fn forward_to_targets(state: Arc<BridgeState>, ev: CapturedEvent) {
    for target in &state.targets {
        if target.url.trim().is_empty() || !target_matches(target, &ev.event) {
            continue;
        }
        let payload = if target.format.eq_ignore_ascii_case("orthanc") {
            ev.to_orthanc_change()
        } else {
            serde_json::json!({
                "seq": ev.seq,
                "event": ev.event,
                "timestamp": ev.timestamp,
                "data": ev.data,
            })
        };
        let body = match serde_json::to_vec(&payload) {
            Ok(b) => b,
            Err(_) => continue,
        };
        let timeout = Duration::from_secs(target.timeout_secs.max(1));
        let attempts = target.max_retries.saturating_add(1);
        let mut delivered = false;
        for attempt in 0..attempts {
            let mut req = state
                .client
                .post(&target.url)
                .timeout(timeout)
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-slicestream-event", &ev.event)
                .header("x-slicestream-seq", ev.seq.to_string());
            for (k, v) in &target.headers {
                if let (Ok(hn), Ok(hv)) = (
                    HeaderName::from_bytes(k.as_bytes()),
                    HeaderValue::from_str(v),
                ) {
                    req = req.header(hn, hv);
                }
            }
            if let Some(ref sec) = target.secret
                && !sec.is_empty()
            {
                req = req.header("x-slicestream-signature", sign_payload(sec, &body));
            }
            match req.body(body.clone()).send().await {
                Ok(resp) if resp.status().is_success() => {
                    state.forwarded_ok.fetch_add(1, Ordering::Relaxed);
                    delivered = true;
                    break;
                }
                Ok(resp) => {
                    tracing::warn!(
                        target = %target.url,
                        seq = ev.seq,
                        status = %resp.status(),
                        attempt = attempt + 1,
                        "event-bridge target returned non-2xx"
                    );
                }
                Err(err) => {
                    tracing::warn!(
                        target = %target.url,
                        seq = ev.seq,
                        error = %err,
                        attempt = attempt + 1,
                        "event-bridge target request failed"
                    );
                }
            }
            if attempt + 1 < attempts {
                let delay = Duration::from_millis(250u64.saturating_mul(1u64 << attempt.min(5)));
                tokio::time::sleep(delay).await;
            }
        }
        if !delivered {
            state.forwarded_err.fetch_add(1, Ordering::Relaxed);
        }
    }
}

#[derive(Deserialize)]
struct HookEnvelope {
    #[serde(default)]
    event: Option<String>,
    #[serde(default)]
    timestamp: Option<u64>,
    #[serde(default)]
    data: serde_json::Value,
}

async fn handle_hook(
    state: Arc<BridgeState>,
    default_event: &str,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if !verify_signature(&state.secret, &headers, &body) {
        return (StatusCode::UNAUTHORIZED, "invalid signature").into_response();
    }
    let env: HookEnvelope = serde_json::from_slice(&body).unwrap_or(HookEnvelope {
        event: Some(default_event.to_owned()),
        timestamp: None,
        data: serde_json::Value::Null,
    });
    let event_name = env.event.as_deref().unwrap_or(default_event);
    let ts = env
        .timestamp
        .unwrap_or_else(|| Utc::now().timestamp().max(0) as u64);
    let captured = {
        let mut guard = state.store.write().unwrap_or_else(|p| p.into_inner());
        guard.append(event_name, ts, env.data)
    };
    let _ = state.tx.send(captured.clone());
    if !state.targets.is_empty() {
        let st = Arc::clone(&state);
        tokio::spawn(forward_to_targets(st, captured.clone()));
    }
    Json(serde_json::json!({ "ok": true, "seq": captured.seq })).into_response()
}

async fn healthz(State(state): State<Arc<BridgeState>>) -> Response {
    let last_seq = state
        .store
        .read()
        .unwrap_or_else(|p| p.into_inner())
        .next_seq
        .saturating_sub(1);
    Json(serde_json::json!({
        "status": "ok",
        "plugin": state.name,
        "last_seq": last_seq,
    }))
    .into_response()
}

async fn shutdown_handler(
    State(state): State<Arc<BridgeState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if !verify_signature(&state.secret, &headers, &body) {
        return (StatusCode::UNAUTHORIZED, "invalid signature").into_response();
    }
    state.shutdown.cancel();
    Json(serde_json::json!({ "stopping": true })).into_response()
}

#[derive(Deserialize)]
struct ChangesQuery {
    #[serde(default)]
    since: u64,
    #[serde(default = "default_limit")]
    limit: usize,
    #[serde(default)]
    last: Option<String>,
}

fn default_limit() -> usize {
    100
}

/// `GET /http/changes?since=0&limit=100` (mounted at `/api/plugins/event-bridge/changes`).
/// Returns Orthanc-compatible `{ "Changes": [...], "Done": bool, "Last": u64 }`.
async fn get_changes(
    State(state): State<Arc<BridgeState>>,
    headers: HeaderMap,
    Query(q): Query<ChangesQuery>,
) -> Response {
    if !verify_signature(&state.secret, &headers, &[]) {
        return (StatusCode::UNAUTHORIZED, "invalid signature").into_response();
    }
    let limit = q.limit.clamp(1, 1000);
    let guard = state.store.read().unwrap_or_else(|p| p.into_inner());
    if q.last.is_some() {
        let last_ev: Vec<serde_json::Value> = guard
            .events
            .back()
            .map(|e| vec![e.to_orthanc_change()])
            .unwrap_or_default();
        let last = guard.next_seq.saturating_sub(1);
        return Json(serde_json::json!({
            "Changes": last_ev,
            "Done": true,
            "Last": last,
        }))
        .into_response();
    }
    let (events, done, last) = guard.since(q.since, limit, None);
    let changes: Vec<serde_json::Value> = events
        .iter()
        .map(CapturedEvent::to_orthanc_change)
        .collect();
    Json(serde_json::json!({
        "Changes": changes,
        "Done": done,
        "Last": last,
    }))
    .into_response()
}

#[derive(Deserialize)]
struct HistoryQuery {
    #[serde(default)]
    since: u64,
    #[serde(default = "default_limit")]
    limit: usize,
    #[serde(default)]
    event: Option<String>,
}

/// `GET /http/history?since=0&limit=100&event=study.stable`
async fn get_history(
    State(state): State<Arc<BridgeState>>,
    headers: HeaderMap,
    Query(q): Query<HistoryQuery>,
) -> Response {
    if !verify_signature(&state.secret, &headers, &[]) {
        return (StatusCode::UNAUTHORIZED, "invalid signature").into_response();
    }
    let limit = q.limit.clamp(1, 1000);
    let (events, done, last) = {
        let guard = state.store.read().unwrap_or_else(|p| p.into_inner());
        guard.since(q.since, limit, q.event.as_deref())
    };
    Json(serde_json::json!({
        "events": events,
        "done": done,
        "last": last,
    }))
    .into_response()
}

/// `GET /http/stats`
async fn get_stats(State(state): State<Arc<BridgeState>>, headers: HeaderMap) -> Response {
    if !verify_signature(&state.secret, &headers, &[]) {
        return (StatusCode::UNAUTHORIZED, "invalid signature").into_response();
    }
    let (last_seq, buffered, by_event) = {
        let guard = state.store.read().unwrap_or_else(|p| p.into_inner());
        (
            guard.next_seq.saturating_sub(1),
            guard.events.len(),
            guard.by_event.clone(),
        )
    };
    Json(serde_json::json!({
        "plugin": state.name,
        "last_seq": last_seq,
        "buffered": buffered,
        "by_event": by_event,
        "sse_subscribers": state.tx.receiver_count(),
        "targets_configured": state.targets.len(),
        "forwarded_ok": state.forwarded_ok.load(Ordering::Relaxed),
        "forwarded_err": state.forwarded_err.load(Ordering::Relaxed),
    }))
    .into_response()
}

#[derive(Deserialize)]
struct ReplayRequest {
    #[serde(default)]
    since: u64,
    #[serde(default = "default_limit")]
    limit: usize,
    #[serde(default)]
    event: Option<String>,
}

/// `POST /http/replay`: re-deliver captured events to configured outbound targets.
async fn post_replay(
    State(state): State<Arc<BridgeState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if !verify_signature(&state.secret, &headers, &body) {
        return (StatusCode::UNAUTHORIZED, "invalid signature").into_response();
    }
    let req: ReplayRequest = serde_json::from_slice(&body).unwrap_or(ReplayRequest {
        since: 0,
        limit: 100,
        event: None,
    });
    let events = {
        let guard = state.store.read().unwrap_or_else(|p| p.into_inner());
        guard
            .since(req.since, req.limit.clamp(1, 1000), req.event.as_deref())
            .0
    };
    let count = events.len();
    for ev in events {
        let st = Arc::clone(&state);
        tokio::spawn(forward_to_targets(st, ev));
    }
    Json(serde_json::json!({
        "replayed": count,
        "targets": state.targets.len(),
    }))
    .into_response()
}

#[derive(Deserialize)]
struct SseQuery {
    #[serde(default)]
    since: Option<u64>,
    #[serde(default)]
    event: Option<String>,
}

/// `GET /http/events?since=0`: real-time Server-Sent Events stream with replay.
async fn get_events_sse(
    State(state): State<Arc<BridgeState>>,
    headers: HeaderMap,
    Query(q): Query<SseQuery>,
) -> Response {
    if !verify_signature(&state.secret, &headers, &[]) {
        return (StatusCode::UNAUTHORIZED, "invalid signature").into_response();
    }
    let since_seq = q.since.or_else(|| {
        headers
            .get("last-event-id")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok())
    });

    // Subscribe BEFORE snapshotting backlog so no event is missed in between.
    let rx = state.tx.subscribe();
    let backlog: Vec<CapturedEvent> = if let Some(since) = since_seq {
        let guard = state.store.read().unwrap_or_else(|p| p.into_inner());
        guard.since(since, guard.max_events, q.event.as_deref()).0
    } else {
        Vec::new()
    };
    let last_replayed = backlog.last().map(|e| e.seq).unwrap_or(0);
    let filter = q.event;

    let backlog_stream = stream::iter(backlog.into_iter().map(|ev| {
        let payload = serde_json::to_string(&ev).unwrap_or_default();
        Ok::<Event, Infallible>(
            Event::default()
                .id(ev.seq.to_string())
                .event(ev.event)
                .data(payload),
        )
    }));

    let live_stream = stream::unfold(
        (rx, last_replayed, filter),
        |(mut rx, last_seq, filter)| async move {
            loop {
                match rx.recv().await {
                    Ok(ev) => {
                        if ev.seq <= last_seq {
                            continue;
                        }
                        if let Some(ref f) = filter
                            && ev.event != *f
                        {
                            continue;
                        }
                        let payload = serde_json::to_string(&ev).unwrap_or_default();
                        let sse_ev = Event::default()
                            .id(ev.seq.to_string())
                            .event(ev.event)
                            .data(payload);
                        return Some((Ok::<Event, Infallible>(sse_ev), (rx, ev.seq, filter)));
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => return None,
                }
            }
        },
    );

    let combined: std::pin::Pin<Box<dyn Stream<Item = Result<Event, Infallible>> + Send>> =
        Box::pin(futures_util::StreamExt::chain(backlog_stream, live_stream));

    Sse::new(combined)
        .keep_alive(
            KeepAlive::new()
                .interval(Duration::from_secs(15))
                .text("keepalive"),
        )
        .into_response()
}

#[derive(Deserialize)]
struct WsQuery {
    #[serde(default)]
    since: Option<u64>,
    #[serde(default)]
    events: Option<String>,
    #[serde(default)]
    event: Option<String>,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum BridgeWsCommand {
    Ping,
    Subscribe {
        #[serde(default)]
        events: Vec<String>,
        #[serde(default)]
        since: Option<u64>,
    },
    Unsubscribe,
    Changes {
        #[serde(default)]
        id: Option<String>,
        #[serde(default)]
        since: u64,
        #[serde(default = "default_limit")]
        limit: usize,
    },
    History {
        #[serde(default)]
        id: Option<String>,
        #[serde(default)]
        since: u64,
        #[serde(default = "default_limit")]
        limit: usize,
        #[serde(default)]
        event: Option<String>,
    },
}

fn ws_matches(ev: &CapturedEvent, filter: Option<&[String]>) -> bool {
    match filter {
        Some(list) if !list.is_empty() => list.iter().any(|f| f == "*" || f == &ev.event),
        _ => true,
    }
}

fn ws_event_frame(ev: &CapturedEvent) -> serde_json::Value {
    serde_json::json!({
        "type": "event",
        "seq": ev.seq,
        "event": ev.event,
        "timestamp": ev.timestamp,
        "orthanc": ev.to_orthanc_change(),
        "data": ev.data,
    })
}

/// `GET /http/ws?since=0&events=...`: live bidirectional WebSocket feed
/// (mounted at `ws://<host>/api/plugins/event-bridge/ws`).
async fn get_events_ws(
    ws: WebSocketUpgrade,
    State(state): State<Arc<BridgeState>>,
    headers: HeaderMap,
    Query(q): Query<WsQuery>,
) -> Response {
    if !verify_signature(&state.secret, &headers, &[]) {
        return (StatusCode::UNAUTHORIZED, "invalid signature").into_response();
    }
    let filter: Option<Vec<String>> = q.events.or(q.event).map(|raw| {
        raw.split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect()
    });
    let since = q.since;
    ws.on_upgrade(move |socket| run_bridge_ws(socket, state, filter, since))
}

async fn run_bridge_ws(
    socket: WebSocket,
    state: Arc<BridgeState>,
    mut filter: Option<Vec<String>>,
    initial_since: Option<u64>,
) {
    let (mut tx, mut rx) = socket.split();
    let mut sub = state.tx.subscribe();
    let mut subscribed = true;
    let mut last_sent_seq = 0u64;

    let last_seq = state
        .store
        .read()
        .unwrap_or_else(|p| p.into_inner())
        .next_seq
        .saturating_sub(1);
    let hello = serde_json::json!({
        "type": "hello",
        "plugin": state.name,
        "last_seq": last_seq,
    });
    if tx
        .send(WsMessage::Text(hello.to_string().into()))
        .await
        .is_err()
    {
        return;
    }

    if let Some(since) = initial_since {
        let backlog: Vec<CapturedEvent> = {
            let guard = state.store.read().unwrap_or_else(|p| p.into_inner());
            guard
                .events
                .iter()
                .filter(|ev| ev.seq > since && ws_matches(ev, filter.as_deref()))
                .cloned()
                .collect()
        };
        for ev in backlog {
            last_sent_seq = last_sent_seq.max(ev.seq);
            let frame = ws_event_frame(&ev);
            if tx
                .send(WsMessage::Text(frame.to_string().into()))
                .await
                .is_err()
            {
                return;
            }
        }
    }

    loop {
        tokio::select! {
            ev_res = sub.recv() => match ev_res {
                Ok(ev) => {
                    if !subscribed || ev.seq <= last_sent_seq || !ws_matches(&ev, filter.as_deref()) {
                        continue;
                    }
                    last_sent_seq = ev.seq;
                    let frame = ws_event_frame(&ev);
                    if tx.send(WsMessage::Text(frame.to_string().into())).await.is_err() {
                        break;
                    }
                }
                Err(broadcast::error::RecvError::Lagged(missed)) => {
                    let warn = serde_json::json!({ "type": "warning", "code": "lagged", "missed": missed });
                    if tx.send(WsMessage::Text(warn.to_string().into())).await.is_err() {
                        break;
                    }
                }
                Err(broadcast::error::RecvError::Closed) => break,
            },
            msg = rx.next() => match msg {
                Some(Ok(WsMessage::Text(text))) => {
                    match serde_json::from_str::<BridgeWsCommand>(&text) {
                        Ok(BridgeWsCommand::Ping) => {
                            let last = state.store.read().unwrap_or_else(|p| p.into_inner()).next_seq.saturating_sub(1);
                            let pong = serde_json::json!({ "type": "pong", "last_seq": last });
                            if tx.send(WsMessage::Text(pong.to_string().into())).await.is_err() {
                                break;
                            }
                        }
                        Ok(BridgeWsCommand::Subscribe { events, since }) => {
                            subscribed = true;
                            filter = (!events.is_empty()).then_some(events);
                            let ack = serde_json::json!({ "type": "subscribed", "events": filter });
                            if tx.send(WsMessage::Text(ack.to_string().into())).await.is_err() {
                                break;
                            }
                            if let Some(s) = since {
                                let backlog: Vec<CapturedEvent> = {
                                    let guard = state.store.read().unwrap_or_else(|p| p.into_inner());
                                    guard.events.iter().filter(|ev| ev.seq > s && ws_matches(ev, filter.as_deref())).cloned().collect()
                                };
                                for ev in backlog {
                                    last_sent_seq = last_sent_seq.max(ev.seq);
                                    if tx.send(WsMessage::Text(ws_event_frame(&ev).to_string().into())).await.is_err() {
                                        return;
                                    }
                                }
                            }
                        }
                        Ok(BridgeWsCommand::Unsubscribe) => {
                            subscribed = false;
                            if tx.send(WsMessage::Text(r#"{"type":"unsubscribed"}"#.into())).await.is_err() {
                                break;
                            }
                        }
                        Ok(BridgeWsCommand::Changes { id, since, limit }) => {
                            let (events, done, last) = {
                                let guard = state.store.read().unwrap_or_else(|p| p.into_inner());
                                guard.since(since, limit.clamp(1, 1000), None)
                            };
                            let changes: Vec<serde_json::Value> = events.iter().map(CapturedEvent::to_orthanc_change).collect();
                            let resp = serde_json::json!({ "type": "changes", "id": id, "Changes": changes, "Done": done, "Last": last });
                            if tx.send(WsMessage::Text(resp.to_string().into())).await.is_err() {
                                break;
                            }
                        }
                        Ok(BridgeWsCommand::History { id, since, limit, event }) => {
                            let (events, done, last) = {
                                let guard = state.store.read().unwrap_or_else(|p| p.into_inner());
                                guard.since(since, limit.clamp(1, 1000), event.as_deref())
                            };
                            let resp = serde_json::json!({ "type": "history", "id": id, "events": events, "done": done, "last": last });
                            if tx.send(WsMessage::Text(resp.to_string().into())).await.is_err() {
                                break;
                            }
                        }
                        Err(e) => {
                            let err = serde_json::json!({ "type": "error", "error": format!("invalid command JSON: {e}") });
                            if tx.send(WsMessage::Text(err.to_string().into())).await.is_err() {
                                break;
                            }
                        }
                    }
                }
                Some(Ok(WsMessage::Ping(p))) => {
                    if tx.send(WsMessage::Pong(p)).await.is_err() {
                        break;
                    }
                }
                Some(Ok(WsMessage::Close(_))) | None | Some(Err(_)) => break,
                _ => {}
            }
        }
    }
}

async fn handle_dynamic_hook(
    State(st): State<Arc<BridgeState>>,
    Path(hook): Path<String>,
    h: HeaderMap,
    b: Bytes,
) -> Response {
    let canonical = hook.replace('-', ".");
    handle_hook(st, &canonical, h, b).await
}

fn build_router(state: Arc<BridgeState>) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/_shutdown", post(shutdown_handler))
        .route("/hooks/{hook}", post(handle_dynamic_hook))
        .route("/http", get(get_stats))
        .route("/http/stats", get(get_stats))
        .route("/http/changes", get(get_changes))
        .route("/http/history", get(get_history))
        .route("/http/events", get(get_events_sse))
        .route("/http/ws", get(get_events_ws))
        .route("/http/replay", post(post_replay))
        .with_state(state)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();

    let name = std::env::var("SLICESTREAM_PLUGIN_NAME").unwrap_or_else(|_| "event-bridge".into());
    let host = std::env::var("SLICESTREAM_PLUGIN_HOST").unwrap_or_else(|_| "127.0.0.1".into());
    let port: u16 = std::env::var("SLICESTREAM_PLUGIN_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let secret = std::env::var("SLICESTREAM_PLUGIN_SECRET").unwrap_or_default();
    let cfg: BridgeConfig = std::env::var("SLICESTREAM_PLUGIN_CONFIG")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(|s| serde_json::from_str(&s))
        .transpose()?
        .unwrap_or_default();

    let shutdown = CancellationToken::new();
    let (tx, _) = broadcast::channel(BROADCAST_CAP);
    let client = reqwest::Client::builder()
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());

    let state = Arc::new(BridgeState {
        name,
        secret,
        store: RwLock::new(EventStore::load(cfg.max_events, cfg.journal_path)),
        tx,
        targets: cfg.targets,
        client,
        forwarded_ok: AtomicU64::new(0),
        forwarded_err: AtomicU64::new(0),
        shutdown: shutdown.clone(),
    });

    let addr: SocketAddr = format!("{host}:{port}").parse()?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let bound_port = listener.local_addr()?.port();

    // Emit the SliceStream `exec` readiness handshake line to stdout.
    println!(r#"{{"ready":true,"port":{bound_port}}}"#);
    let _ = std::io::stdout().flush();

    let app = build_router(state);
    axum::serve(listener, app)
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
    use axum::body::Body;
    use axum::http::{Method, Request};
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    use super::*;

    fn test_state(secret: &str, journal: Option<PathBuf>) -> Arc<BridgeState> {
        let (tx, _) = broadcast::channel(64);
        Arc::new(BridgeState {
            name: "event-bridge".into(),
            secret: secret.into(),
            store: RwLock::new(EventStore::load(100, journal)),
            tx,
            targets: Vec::new(),
            client: reqwest::Client::new(),
            forwarded_ok: AtomicU64::new(0),
            forwarded_err: AtomicU64::new(0),
            shutdown: CancellationToken::new(),
        })
    }

    #[tokio::test]
    async fn captures_events_exposes_orthanc_changes_history_and_journal_persistence() {
        let dir = tempfile::tempdir().unwrap();
        let journal = dir.path().join("events.jsonl");
        let secret = "bridge-test-secret";
        let router = build_router(test_state(secret, Some(journal.clone())));

        // Bad signature rejected with 401.
        let bad = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/hooks/instance-stored")
                    .header("x-slicestream-signature", "sha256=wrong")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(bad.status(), StatusCode::UNAUTHORIZED);

        // Deliver instance.stored + study.stable + study.deleted.
        for (path, payload) in [
            (
                "/hooks/instance-stored",
                serde_json::json!({
                    "event": "instance.stored",
                    "timestamp": 1000,
                    "data": { "series_instance_uid": "1.2.3", "sop_instance_uid": "1.2.3.4" }
                }),
            ),
            (
                "/hooks/study-stable",
                serde_json::json!({
                    "event": "study.stable",
                    "timestamp": 1005,
                    "data": { "study_instance_uid": "1.2" }
                }),
            ),
            (
                "/hooks/study-deleted",
                serde_json::json!({
                    "event": "study.deleted",
                    "timestamp": 1010,
                    "data": { "study_uid": "1.2" }
                }),
            ),
        ] {
            let body = serde_json::to_vec(&payload).unwrap();
            let res = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri(path)
                        .header("x-slicestream-signature", sign_payload(secret, &body))
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::OK);
        }

        // Orthanc-compatible /changes?since=0&limit=2 returns paginated Orthanc objects.
        let res = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/http/changes?since=0&limit=2")
                    .header("x-slicestream-signature", sign_payload(secret, &[]))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body: serde_json::Value =
            serde_json::from_slice(&res.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(body["Done"], false);
        assert_eq!(body["Last"], 3);
        assert_eq!(body["Changes"][0]["Seq"], 1);
        assert_eq!(body["Changes"][0]["ChangeType"], "NewInstance");
        assert_eq!(body["Changes"][0]["ResourceType"], "Instance");
        assert_eq!(body["Changes"][0]["ID"], "1.2.3.4");
        assert_eq!(body["Changes"][1]["ChangeType"], "StableStudy");
        assert_eq!(body["Changes"][1]["ID"], "1.2");

        // Reloading EventStore from the JSONL journal preserves seq & all 3 events.
        let reloaded = EventStore::load(100, Some(journal));
        let (all, done, last) = reloaded.since(0, 10, None);
        assert!(done);
        assert_eq!(last, 3);
        assert_eq!(all.len(), 3);
        assert_eq!(all[2].change_type, "Deleted");
    }
}
