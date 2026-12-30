//! Unified real-time SliceStream [`EventBus`] and full-access WebSocket gateway
//! (`GET /api/events/ws` + `GET /api/events/history`).
//!
//! Captures every SliceStream lifecycle event into a monotonically sequenced
//! ring buffer (`instance.stored`, `study.stable`, `study.deleted`,
//! `series.deleted`, `instance.deleted`, `study.anonymized`, `study.modified`,
//! `routing.completed`, `routing.failed`, `archive.completed`, `archive.failed`)
//! and exposes:
//!
//! 1. **Real-time WebSocket event streaming** with `?since=<seq>` replay and
//!    live `{"op":"subscribe"}` filtering.
//! 2. **Full-access WebSocket RPC** (`{"op":"request","id":"1","method":"GET","path":"..."}`)
//!    so Python, Java, JavaScript, or any other client can query and control
//!    every SliceStream REST / DICOMweb / plugin endpoint over one persistent
//!    WebSocket connection while inheriting the session's RBAC credentials.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::Json;
use axum::body::Body;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::http::{Extensions, HeaderMap, HeaderName, HeaderValue, Method, Request, header};
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use http_body_util::BodyExt;
use serde::{Deserialize, Serialize};
use slicestream_store::{DeleteScope, Ingestor, RetrieveFilter};
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::RecvError;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

use crate::AppState;

/// All canonical event names published on the SliceStream [`EventBus`].
pub const ALL_EVENTS: [&str; 11] = [
    "instance.stored",
    "study.stable",
    "study.deleted",
    "series.deleted",
    "instance.deleted",
    "study.anonymized",
    "study.modified",
    "routing.completed",
    "routing.failed",
    "archive.completed",
    "archive.failed",
];

const RING_CAPACITY: usize = 10_000;
const BROADCAST_CAPACITY: usize = 1024;
const MAX_WS_RPC_BODY: usize = 16 * 1024 * 1024;

/// Orthanc-compatible `/changes` projection attached to every [`ServerEvent`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrthancChange {
    #[serde(rename = "Seq")]
    pub seq: u64,
    #[serde(rename = "ChangeType")]
    pub change_type: String,
    #[serde(rename = "ResourceType")]
    pub resource_type: String,
    #[serde(rename = "ID")]
    pub id: String,
    #[serde(rename = "Path")]
    pub path: String,
    #[serde(rename = "Date")]
    pub date: String,
}

/// One sequenced lifecycle event published on the [`EventBus`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerEvent {
    pub seq: u64,
    pub event: String,
    pub timestamp: u64,
    pub orthanc: OrthancChange,
    pub data: serde_json::Value,
}

struct BusInner {
    next_seq: u64,
    ring: VecDeque<ServerEvent>,
}

/// Shared, cheap-to-clone real-time event bus stored on [`crate::prod::ProdState`].
#[derive(Clone)]
pub struct EventBus {
    inner: Arc<RwLock<BusInner>>,
    tx: broadcast::Sender<ServerEvent>,
}

impl Default for EventBus {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for EventBus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EventBus")
            .field("last_seq", &self.last_seq())
            .finish()
    }
}

impl EventBus {
    pub fn new() -> Self {
        let (tx, _) = broadcast::channel(BROADCAST_CAPACITY);
        Self {
            inner: Arc::new(RwLock::new(BusInner {
                next_seq: 1,
                ring: VecDeque::with_capacity(256),
            })),
            tx,
        }
    }

    /// Publish an event, assign a monotonic sequence number, store it in the
    /// replay buffer, and broadcast it to all WebSocket and plugin listeners.
    pub fn publish(&self, event: &str, data: serde_json::Value) -> ServerEvent {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let date = Utc::now().format("%Y%m%dT%H%M%S").to_string();
        let (change_type, resource_type, id, path) = map_orthanc(event, &data);

        let mut guard = self.inner.write().unwrap_or_else(|p| p.into_inner());
        let seq = guard.next_seq;
        guard.next_seq = guard.next_seq.saturating_add(1);
        let ev = ServerEvent {
            seq,
            event: event.to_owned(),
            timestamp,
            orthanc: OrthancChange {
                seq,
                change_type: change_type.to_owned(),
                resource_type: resource_type.to_owned(),
                id,
                path,
                date,
            },
            data,
        };
        if guard.ring.len() >= RING_CAPACITY {
            guard.ring.pop_front();
        }
        guard.ring.push_back(ev.clone());
        drop(guard);

        let _ = self.tx.send(ev.clone());
        ev
    }

    /// Subscribe to live events published after this call.
    pub fn subscribe(&self) -> broadcast::Receiver<ServerEvent> {
        self.tx.subscribe()
    }

    /// Highest sequence number published so far (`0` if none).
    pub fn last_seq(&self) -> u64 {
        self.inner
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .next_seq
            .saturating_sub(1)
    }

    /// Query buffered events strictly after `since_seq`, optionally filtered by
    /// event names and/or `study_uid`. Returns `(events, done, last_seq)`.
    pub fn since(
        &self,
        since_seq: u64,
        limit: usize,
        events_filter: Option<&[String]>,
        study_uid: Option<&str>,
    ) -> (Vec<ServerEvent>, bool, u64) {
        let guard = self.inner.read().unwrap_or_else(|p| p.into_inner());
        let last = guard.next_seq.saturating_sub(1);
        let mut out = Vec::new();
        let mut more = false;
        for ev in &guard.ring {
            if ev.seq <= since_seq {
                continue;
            }
            if !matches_filter(ev, events_filter, study_uid) {
                continue;
            }
            if out.len() >= limit {
                more = true;
                break;
            }
            out.push(ev.clone());
        }
        (out, !more, last)
    }

    /// Subscribe synchronously to `ingestor` broadcasts (`instance.stored`,
    /// `study.stable`, `*.deleted`) and bridge them into this [`EventBus`].
    pub fn spawn_store_bridge(
        &self,
        ingestor: Arc<Ingestor>,
        shutdown: CancellationToken,
    ) -> JoinHandle<()> {
        let mut stored_rx = ingestor.subscribe();
        let mut stable_rx = ingestor.subscribe_local_stable();
        let mut deleted_rx = ingestor.subscribe_deleted();
        let bus = self.clone();

        tokio::spawn(async move {
            let mut stored_open = true;
            let mut stable_open = true;
            let mut deleted_open = true;
            while stored_open || stable_open || deleted_open {
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    res = stored_rx.recv(), if stored_open => match res {
                        Ok(ev) => {
                            // Enrich with study_instance_uid when present in the index so
                            // downstream apps never need an extra round-trip per slice.
                            let study_uid = ingestor
                                .index()
                                .retrieve_instances(&RetrieveFilter {
                                    sop_uids: vec![ev.sop_instance_uid.clone()],
                                    ..RetrieveFilter::default()
                                })
                                .await
                                .ok()
                                .and_then(|mut v| v.pop())
                                .map(|i| i.study_uid);
                            let mut obj = serde_json::json!({
                                "series_instance_uid": ev.series_instance_uid,
                                "sop_instance_uid": ev.sop_instance_uid,
                            });
                            if let Some(suid) = study_uid {
                                obj["study_instance_uid"] = serde_json::Value::String(suid);
                            }
                            bus.publish("instance.stored", obj);
                        }
                        Err(RecvError::Lagged(_)) => {}
                        Err(RecvError::Closed) => stored_open = false,
                    },
                    res = stable_rx.recv(), if stable_open => match res {
                        Ok(ev) => {
                            if let Ok(val) = serde_json::to_value(&ev) {
                                bus.publish("study.stable", val);
                            }
                        }
                        Err(RecvError::Lagged(_)) => {}
                        Err(RecvError::Closed) => stable_open = false,
                    },
                    res = deleted_rx.recv(), if deleted_open => match res {
                        Ok(ev) => {
                            let name = match ev.scope {
                                DeleteScope::Study => "study.deleted",
                                DeleteScope::Series => "series.deleted",
                                DeleteScope::Instance => "instance.deleted",
                            };
                            if let Ok(val) = serde_json::to_value(&ev) {
                                bus.publish(name, val);
                            }
                        }
                        Err(RecvError::Lagged(_)) => {}
                        Err(RecvError::Closed) => deleted_open = false,
                    },
                }
            }
        })
    }
}

fn map_orthanc(
    event: &str,
    data: &serde_json::Value,
) -> (&'static str, &'static str, String, String) {
    let str_field = |k: &str| -> String {
        data.get(k)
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

fn matches_filter(
    ev: &ServerEvent,
    events_filter: Option<&[String]>,
    study_uid: Option<&str>,
) -> bool {
    if let Some(list) = events_filter
        && !list.is_empty()
        && !list.iter().any(|f| f == "*" || f == &ev.event)
    {
        return false;
    }
    if let Some(want_study) = study_uid
        && !want_study.is_empty()
    {
        let ev_study = ev
            .data
            .get("study_instance_uid")
            .or_else(|| ev.data.get("study_uid"))
            .or_else(|| ev.data.get("source_study_uid"))
            .and_then(serde_json::Value::as_str);
        if ev_study != Some(want_study) {
            return false;
        }
    }
    true
}

#[derive(Deserialize)]
pub struct HistoryQuery {
    #[serde(default)]
    pub since: u64,
    #[serde(default = "default_limit")]
    pub limit: usize,
    #[serde(default)]
    pub event: Option<String>,
    #[serde(default)]
    pub study_uid: Option<String>,
}

fn default_limit() -> usize {
    100
}

/// `GET /api/events/history`: query buffered SliceStream events with optional filters.
pub async fn get_events_history(
    State(state): State<Arc<AppState>>,
    Query(q): Query<HistoryQuery>,
) -> Response {
    let filter_vec: Option<Vec<String>> = q.event.map(|e| {
        e.split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect()
    });
    let (events, done, last) = state.prod.events.since(
        q.since,
        q.limit.clamp(1, 1000),
        filter_vec.as_deref(),
        q.study_uid.as_deref(),
    );
    let mut res = Json(serde_json::json!({
        "events": events,
        "done": done,
        "last": last,
    }))
    .into_response();
    res.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    res
}

#[derive(Deserialize)]
pub struct WsEventsQuery {
    #[serde(default)]
    pub since: Option<u64>,
    #[serde(default)]
    pub events: Option<String>,
    #[serde(default)]
    pub study_uid: Option<String>,
    #[serde(default)]
    pub access_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum WsClientCommand {
    Ping,
    Subscribe {
        #[serde(default)]
        events: Vec<String>,
        #[serde(default)]
        study_uid: Option<String>,
        #[serde(default)]
        since: Option<u64>,
    },
    Unsubscribe,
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
    Changes {
        #[serde(default)]
        id: Option<String>,
        #[serde(default)]
        since: u64,
        #[serde(default = "default_limit")]
        limit: usize,
    },
    Request {
        #[serde(default)]
        id: Option<String>,
        #[serde(default = "default_method")]
        method: String,
        path: String,
        #[serde(default)]
        headers: BTreeMap<String, String>,
        #[serde(default)]
        body: Option<serde_json::Value>,
        #[serde(default)]
        body_base64: Option<String>,
    },
}

fn default_method() -> String {
    "GET".to_owned()
}

/// `GET /api/events/ws`: full-duplex WebSocket event stream + full-access API RPC.
pub async fn ws_events(
    ws: WebSocketUpgrade,
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<WsEventsQuery>,
    ext: Extensions,
) -> Response {
    // Capture the authenticated caller's Bearer token (validated by auth_middleware
    // from either Authorization header or stripped ?access_token= query param)
    // so internal WebSocket RPC calls (`op: "request"`) run under the exact same
    // RBAC identity and never bypass `[auth]`.
    let auth_header = ext
        .get::<crate::auth::VerifiedToken>()
        .map(|tok| format!("Bearer {}", tok.0))
        .or_else(|| {
            headers
                .get(header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        })
        .or_else(|| {
            q.access_token
                .as_deref()
                .filter(|t| !t.trim().is_empty())
                .map(|t| format!("Bearer {}", t.trim()))
        });
    let host_header = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("localhost")
        .to_owned();

    let initial_events: Option<Vec<String>> = q.events.map(|s| {
        s.split(',')
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_owned)
            .collect()
    });
    let initial_study = q.study_uid;
    let initial_since = q.since;

    ws.on_upgrade(move |socket| {
        run_ws_session(
            socket,
            state,
            auth_header,
            host_header,
            initial_events,
            initial_study,
            initial_since,
        )
    })
}

async fn send_json(
    tx: &mut futures_util::stream::SplitSink<WebSocket, Message>,
    val: &serde_json::Value,
) -> bool {
    tx.send(Message::Text(val.to_string().into())).await.is_ok()
}

async fn run_ws_session(
    socket: WebSocket,
    state: Arc<AppState>,
    auth_header: Option<String>,
    host_header: String,
    mut events_filter: Option<Vec<String>>,
    mut study_filter: Option<String>,
    initial_since: Option<u64>,
) {
    let (mut ws_tx, mut ws_rx) = socket.split();
    let mut rx = state.prod.events.subscribe();
    let mut subscribed = true;
    let mut last_sent_seq: u64 = 0;

    // 1. Hello handshake with current sequence watermark and supported events.
    let hello = serde_json::json!({
        "type": "hello",
        "last_seq": state.prod.events.last_seq(),
        "available_events": ALL_EVENTS,
        "ws_rpc": true,
    });
    if !send_json(&mut ws_tx, &hello).await {
        return;
    }

    // 2. Optional replay on connect (`?since=<seq>`).
    if let Some(since) = initial_since {
        let (backlog, _, _) = state.prod.events.since(
            since,
            RING_CAPACITY,
            events_filter.as_deref(),
            study_filter.as_deref(),
        );
        for ev in backlog {
            last_sent_seq = last_sent_seq.max(ev.seq);
            let frame = event_frame(&ev);
            if !send_json(&mut ws_tx, &frame).await {
                return;
            }
        }
    }

    // 3. Full-duplex loop: live event delivery + client commands / API RPC.
    loop {
        tokio::select! {
            ev_res = rx.recv() => match ev_res {
                Ok(ev) => {
                    if !subscribed || ev.seq <= last_sent_seq {
                        continue;
                    }
                    if !matches_filter(&ev, events_filter.as_deref(), study_filter.as_deref()) {
                        continue;
                    }
                    last_sent_seq = ev.seq;
                    let frame = event_frame(&ev);
                    if !send_json(&mut ws_tx, &frame).await {
                        break;
                    }
                }
                Err(RecvError::Lagged(missed)) => {
                    let warn = serde_json::json!({
                        "type": "warning",
                        "code": "lagged",
                        "missed": missed,
                        "last_seq": state.prod.events.last_seq(),
                    });
                    if !send_json(&mut ws_tx, &warn).await {
                        break;
                    }
                }
                Err(RecvError::Closed) => break,
            },
            msg = ws_rx.next() => match msg {
                Some(Ok(Message::Text(text))) => {
                    match serde_json::from_str::<WsClientCommand>(&text) {
                        Ok(WsClientCommand::Ping) => {
                            let pong = serde_json::json!({
                                "type": "pong",
                                "last_seq": state.prod.events.last_seq(),
                            });
                            if !send_json(&mut ws_tx, &pong).await {
                                break;
                            }
                        }
                        Ok(WsClientCommand::Subscribe { events, study_uid, since }) => {
                            subscribed = true;
                            events_filter = (!events.is_empty()).then_some(events);
                            study_filter = study_uid;
                            let ack = serde_json::json!({
                                "type": "subscribed",
                                "events": events_filter,
                                "study_uid": study_filter,
                            });
                            if !send_json(&mut ws_tx, &ack).await {
                                break;
                            }
                            if let Some(s) = since {
                                let (backlog, _, _) = state.prod.events.since(
                                    s,
                                    RING_CAPACITY,
                                    events_filter.as_deref(),
                                    study_filter.as_deref(),
                                );
                                for ev in backlog {
                                    last_sent_seq = last_sent_seq.max(ev.seq);
                                    if !send_json(&mut ws_tx, &event_frame(&ev)).await {
                                        return;
                                    }
                                }
                            }
                        }
                        Ok(WsClientCommand::Unsubscribe) => {
                            subscribed = false;
                            let ack = serde_json::json!({ "type": "unsubscribed" });
                            if !send_json(&mut ws_tx, &ack).await {
                                break;
                            }
                        }
                        Ok(WsClientCommand::History { id, since, limit, event }) => {
                            let filt = event.map(|e| vec![e]);
                            let (events, done, last) = state.prod.events.since(
                                since,
                                limit.clamp(1, 1000),
                                filt.as_deref(),
                                None,
                            );
                            let resp = serde_json::json!({
                                "type": "history",
                                "id": id,
                                "events": events,
                                "done": done,
                                "last": last,
                            });
                            if !send_json(&mut ws_tx, &resp).await {
                                break;
                            }
                        }
                        Ok(WsClientCommand::Changes { id, since, limit }) => {
                            let (events, done, last) = state.prod.events.since(
                                since,
                                limit.clamp(1, 1000),
                                None,
                                None,
                            );
                            let changes: Vec<serde_json::Value> = events
                                .iter()
                                .map(|ev| serde_json::json!({
                                    "Seq": ev.orthanc.seq,
                                    "ChangeType": ev.orthanc.change_type,
                                    "ResourceType": ev.orthanc.resource_type,
                                    "ID": ev.orthanc.id,
                                    "Path": ev.orthanc.path,
                                    "Date": ev.orthanc.date,
                                    "SliceStreamEvent": ev.event,
                                    "Data": ev.data,
                                }))
                                .collect();
                            let resp = serde_json::json!({
                                "type": "changes",
                                "id": id,
                                "Changes": changes,
                                "Done": done,
                                "Last": last,
                            });
                            if !send_json(&mut ws_tx, &resp).await {
                                break;
                            }
                        }
                        Ok(WsClientCommand::Request { id, method, path, headers, body, body_base64 }) => {
                            let resp = execute_ws_rpc(
                                &state,
                                &auth_header,
                                &host_header,
                                id,
                                &method,
                                &path,
                                headers,
                                body,
                                body_base64,
                            )
                            .await;
                            if !send_json(&mut ws_tx, &resp).await {
                                break;
                            }
                        }
                        Err(e) => {
                            let err = serde_json::json!({
                                "type": "error",
                                "error": format!("invalid command JSON: {e}"),
                            });
                            if !send_json(&mut ws_tx, &err).await {
                                break;
                            }
                        }
                    }
                }
                Some(Ok(Message::Ping(p))) => {
                    if ws_tx.send(Message::Pong(p)).await.is_err() {
                        break;
                    }
                }
                Some(Ok(Message::Close(_))) | None => break,
                Some(Err(_)) => break,
                _ => {}
            },
        }
    }
}

fn event_frame(ev: &ServerEvent) -> serde_json::Value {
    serde_json::json!({
        "type": "event",
        "seq": ev.seq,
        "event": ev.event,
        "timestamp": ev.timestamp,
        "orthanc": ev.orthanc,
        "data": ev.data,
    })
}

#[allow(clippy::too_many_arguments)]
async fn execute_ws_rpc(
    state: &Arc<AppState>,
    auth_header: &Option<String>,
    host_header: &str,
    id: Option<String>,
    method: &str,
    path: &str,
    req_headers: BTreeMap<String, String>,
    body: Option<serde_json::Value>,
    body_base64: Option<String>,
) -> serde_json::Value {
    let err_resp = |status: u16, msg: String| {
        serde_json::json!({
            "type": "response",
            "id": id,
            "status": status,
            "error": msg,
        })
    };

    if !path.starts_with('/') {
        return err_resp(400, "path must start with '/'".into());
    }
    let path_only = path.split('?').next().unwrap_or(path);
    if path_only == "/api/events/ws" || path_only.ends_with("/stream") {
        return err_resp(
            400,
            "WebSocket upgrade paths cannot be nested inside op=request".into(),
        );
    }

    let Ok(http_method) = Method::from_bytes(method.trim().to_ascii_uppercase().as_bytes()) else {
        return err_resp(400, format!("invalid HTTP method {method:?}"));
    };

    let raw_body: Vec<u8> = if let Some(b64) = body_base64 {
        match BASE64.decode(b64.trim()) {
            Ok(bytes) => bytes,
            Err(e) => return err_resp(400, format!("invalid body_base64: {e}")),
        }
    } else if let Some(val) = body {
        match val {
            serde_json::Value::String(s) => s.into_bytes(),
            other => serde_json::to_vec(&other).unwrap_or_default(),
        }
    } else {
        Vec::new()
    };

    let mut builder = Request::builder()
        .method(http_method)
        .uri(path)
        .header(header::HOST, host_header);

    if let Some(auth) = auth_header {
        builder = builder.header(header::AUTHORIZATION, auth.as_str());
    }
    let mut has_ct = false;
    for (k, v) in req_headers {
        if k.eq_ignore_ascii_case("host") || k.eq_ignore_ascii_case("authorization") {
            continue;
        }
        if k.eq_ignore_ascii_case("content-type") {
            has_ct = true;
        }
        if let (Ok(hn), Ok(hv)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(&v),
        ) {
            builder = builder.header(hn, hv);
        }
    }
    if !has_ct && !raw_body.is_empty() {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
    }

    let req = match builder.body(Body::from(raw_body)) {
        Ok(r) => r,
        Err(e) => return err_resp(400, format!("invalid request: {e}")),
    };

    let router = crate::app(Arc::clone(state));
    let response = match router.oneshot(req).await {
        Ok(r) => r,
        Err(e) => return err_resp(500, format!("internal dispatch error: {e}")),
    };

    let status = response.status().as_u16();
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_owned();
    let mut resp_headers = BTreeMap::new();
    for (k, v) in response.headers() {
        if let Ok(vs) = v.to_str() {
            resp_headers.insert(k.as_str().to_owned(), vs.to_owned());
        }
    }

    let bytes = match response.into_body().collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(e) => return err_resp(500, format!("reading response body failed: {e}")),
    };
    if bytes.len() > MAX_WS_RPC_BODY {
        return err_resp(
            413,
            "response exceeds 16 MiB WebSocket RPC frame limit".into(),
        );
    }

    let is_json = content_type.contains("json");
    let is_text = content_type.starts_with("text/");
    if is_json && let Ok(parsed) = serde_json::from_slice::<serde_json::Value>(&bytes) {
        return serde_json::json!({
            "type": "response",
            "id": id,
            "status": status,
            "content_type": content_type,
            "headers": resp_headers,
            "body": parsed,
        });
    }
    if is_text && let Ok(text) = std::str::from_utf8(&bytes) {
        return serde_json::json!({
            "type": "response",
            "id": id,
            "status": status,
            "content_type": content_type,
            "headers": resp_headers,
            "body": text,
        });
    }
    serde_json::json!({
        "type": "response",
        "id": id,
        "status": status,
        "content_type": content_type,
        "headers": resp_headers,
        "body_base64": BASE64.encode(&bytes),
    })
}
