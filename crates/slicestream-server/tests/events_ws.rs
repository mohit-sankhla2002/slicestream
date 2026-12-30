//! Integration tests for SliceStream's unified real-time EventBus,
//! full-access WebSocket gateway (`/api/events/ws` + `/api/events/history`),
//! RBAC-enforced WebSocket RPC (`op: "request"`), and bidirectional plugin
//! WebSocket tunneling (`GET /api/plugins/{name}/{*path}` with `Upgrade: websocket`).

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

use axum::Router;
use axum::extract::ws::{Message as AxumWsMsg, WebSocketUpgrade};
use axum::http::HeaderMap;
use axum::routing::get;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use slicestream_server::auth::{AuthConfig, StaticToken};
use slicestream_server::config::Config;
use slicestream_server::plugin_cli::{ScaffoldLang, scaffold_plugin};
use slicestream_server::plugins::{PluginConfig, PluginKind};
use slicestream_server::webhooks::sign_payload;
use slicestream_store::StorageConfig;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message as TungMsg;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_util::sync::CancellationToken;

#[allow(dead_code)]
#[path = "../../slicestream-core/examples/make_phantom.rs"]
mod phantom;

fn base_config(root: std::path::PathBuf) -> Config {
    let mut cfg = Config {
        storage: StorageConfig {
            root,
            ..StorageConfig::default()
        },
        ..Config::default()
    };
    cfg.http.addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    cfg.http.metrics_enabled = false;
    cfg.dimse.enabled = false;
    cfg.archives.enabled = false;
    cfg
}

async fn next_json(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
) -> Value {
    let msg = tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await
        .expect("timed out waiting for WebSocket frame")
        .expect("WebSocket closed unexpectedly")
        .expect("WebSocket error");
    match msg {
        TungMsg::Text(t) => serde_json::from_str(t.as_str()).expect("valid JSON frame"),
        other => panic!("expected text JSON frame, got {other:?}"),
    }
}

#[tokio::test]
async fn ws_events_streams_all_lifecycle_events_replays_and_executes_rpc() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = base_config(dir.path().join("store"));
    let shutdown = CancellationToken::new();
    let running = slicestream_server::start(cfg, shutdown.clone())
        .await
        .unwrap();
    let addr = running.http_addr;

    // Connect WebSocket client to /api/events/ws
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/api/events/ws"))
        .await
        .unwrap();

    // 1. Hello handshake lists all 11 events + ws_rpc = true
    let hello = next_json(&mut ws).await;
    assert_eq!(hello["type"], "hello");
    assert_eq!(hello["ws_rpc"], true);
    assert_eq!(hello["available_events"].as_array().unwrap().len(), 11);

    // 2. Upload a real DICOM instance via HTTP -> receive enriched `instance.stored` over WS
    let phantom_dir = dir.path().join("phantom");
    phantom::write_phantom(&phantom_dir, 1, 16).unwrap();
    let dcm_bytes = std::fs::read(phantom_dir.join("IM00001.dcm")).unwrap();

    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let resp = http
        .post(format!("http://{addr}/api/instances"))
        .header("content-type", "application/dicom")
        .body(dcm_bytes)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let stored_body: Value = serde_json::from_slice(&resp.bytes().await.unwrap()).unwrap();
    let study_uid = stored_body["studyInstanceUid"].as_str().unwrap().to_owned();
    let sop_uid = stored_body["sopInstanceUid"].as_str().unwrap().to_owned();

    let ev1 = next_json(&mut ws).await;
    assert_eq!(ev1["type"], "event");
    assert_eq!(ev1["event"], "instance.stored");
    assert_eq!(ev1["data"]["sop_instance_uid"], sop_uid);
    assert_eq!(ev1["data"]["study_instance_uid"], study_uid);
    assert_eq!(ev1["orthanc"]["ChangeType"], "NewInstance");
    let seq1 = ev1["seq"].as_u64().unwrap();

    // 3. Full-access WebSocket RPC: query /dicom-web/studies and /api/studies over the SAME socket!
    ws.send(TungMsg::Text(
        json!({
            "op": "request",
            "id": "rpc-1",
            "method": "GET",
            "path": "/dicom-web/studies"
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let rpc1 = next_json(&mut ws).await;
    assert_eq!(rpc1["type"], "response");
    assert_eq!(rpc1["id"], "rpc-1");
    assert_eq!(rpc1["status"], 200);
    assert_eq!(rpc1["body"].as_array().unwrap().len(), 1);

    // 4. Anonymize study via WebSocket RPC -> emits both `instance.stored` (new copy) AND `study.anonymized`!
    ws.send(TungMsg::Text(
        json!({
            "op": "request",
            "id": "rpc-anon",
            "method": "POST",
            "path": format!("/api/studies/{study_uid}/anonymize"),
            "body": { "replaceTags": { "PatientID": "WS-ANON" } }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();

    let mut saw_anon_rpc = false;
    let mut saw_anon_event = false;
    let mut anon_study_uid = String::new();
    for _ in 0..8 {
        let msg = next_json(&mut ws).await;
        if msg["type"] == "response" && msg["id"] == "rpc-anon" {
            assert_eq!(msg["status"], 201);
            anon_study_uid = msg["body"]["studyInstanceUid"].as_str().unwrap().to_owned();
            saw_anon_rpc = true;
        } else if msg["type"] == "event" && msg["event"] == "study.anonymized" {
            assert_eq!(msg["data"]["source_study_uid"], study_uid);
            saw_anon_event = true;
        }
        if saw_anon_rpc && saw_anon_event {
            break;
        }
    }
    assert!(saw_anon_rpc, "did not receive anonymize RPC response");
    assert!(saw_anon_event, "did not receive study.anonymized event");
    assert!(!anon_study_uid.is_empty());

    // 5. Delete anonymized study via WebSocket RPC -> emits `study.deleted`
    ws.send(TungMsg::Text(
        json!({
            "op": "request",
            "id": "rpc-del",
            "method": "DELETE",
            "path": format!("/api/studies/{anon_study_uid}")
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let mut saw_del_rpc = false;
    let mut saw_del_event = false;
    for _ in 0..6 {
        let msg = next_json(&mut ws).await;
        if msg["type"] == "response" && msg["id"] == "rpc-del" {
            assert_eq!(msg["status"], 200);
            saw_del_rpc = true;
        } else if msg["type"] == "event" && msg["event"] == "study.deleted" {
            assert_eq!(msg["data"]["study_uid"], anon_study_uid);
            saw_del_event = true;
        }
        if saw_del_rpc && saw_del_event {
            break;
        }
    }
    assert!(saw_del_rpc && saw_del_event);

    // 6. Second client connecting with ?since=0 replays the full event sequence
    let (mut ws2, _) = tokio_tungstenite::connect_async(format!(
        "ws://{addr}/api/events/ws?since=0&events=study.anonymized,study.deleted"
    ))
    .await
    .unwrap();
    let hello2 = next_json(&mut ws2).await;
    assert_eq!(hello2["type"], "hello");
    assert!(hello2["last_seq"].as_u64().unwrap() >= seq1 + 2);
    let rep1 = next_json(&mut ws2).await;
    let rep2 = next_json(&mut ws2).await;
    assert_eq!(rep1["event"], "study.anonymized");
    assert_eq!(rep2["event"], "study.deleted");

    // 7. REST history endpoint matches
    let hist_bytes = http
        .get(format!("http://{addr}/api/events/history?since=0&limit=50"))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let hist: Value = serde_json::from_slice(&hist_bytes).unwrap();
    assert!(hist["events"].as_array().unwrap().len() >= 3);

    shutdown.cancel();
    let _ = running.task.await;
}

#[tokio::test]
async fn ws_rpc_enforces_rbac_and_plugin_websocket_tunneling_works() {
    let dir = tempfile::tempdir().unwrap();
    let secret = "ws-tunnel-secret".to_owned();

    // Start a mock HTTP plugin exposing a WebSocket endpoint at /http/ws that verifies HMAC!
    let secret_clone = secret.clone();
    let mock_plugin_app = Router::new().route(
        "/http/ws",
        get(move |ws: WebSocketUpgrade, headers: HeaderMap| {
            let expected_sig = sign_payload(&secret_clone, b"");
            let sig = headers
                .get("x-slicestream-signature")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_owned();
            let subj = headers
                .get("x-slicestream-subject")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_owned();
            async move {
                assert_eq!(sig, expected_sig, "plugin WS upgrade must be HMAC signed");
                ws.on_upgrade(move |mut socket| async move {
                    let _ = socket
                        .send(AxumWsMsg::Text(
                            json!({ "welcome": true, "subject": subj })
                                .to_string()
                                .into(),
                        ))
                        .await;
                    if let Some(Ok(AxumWsMsg::Text(t))) = socket.next().await {
                        let _ = socket
                            .send(AxumWsMsg::Text(format!("echo:{t}").into()))
                            .await;
                    }
                })
            }
        }),
    );
    let mock_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = mock_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(mock_listener, mock_plugin_app).await;
    });

    let mut cfg = base_config(dir.path().join("store"));
    cfg.auth = AuthConfig {
        enabled: true,
        static_tokens: vec![StaticToken {
            token: "reader-only-tok".into(),
            subject: "alice-reader".into(),
            roles: vec!["reader".into()],
        }],
        ..AuthConfig::default()
    };
    cfg.plugins.push(PluginConfig {
        name: "ws-echo".into(),
        kind: PluginKind::Http,
        enabled: true,
        url: format!("http://{mock_addr}"),
        hooks: vec!["http".into()],
        secret: Some(secret),
        ..PluginConfig::default()
    });

    let shutdown = CancellationToken::new();
    let running = slicestream_server::start(cfg, shutdown.clone())
        .await
        .unwrap();
    let addr = running.http_addr;

    // 1. Unauthenticated /api/events/ws is rejected with 401
    let unauth = tokio_tungstenite::connect_async(format!("ws://{addr}/api/events/ws")).await;
    assert!(unauth.is_err(), "unauthenticated WS must be rejected");

    // 2. Reader token connects via ?access_token= -> GET /api/studies succeeds (200),
    //    but mutating POST /api/studies/1.2.3/anonymize is denied (403 Forbidden)!
    let (mut ws, _) = tokio_tungstenite::connect_async(format!(
        "ws://{addr}/api/events/ws?access_token=reader-only-tok"
    ))
    .await
    .unwrap();
    let _hello = next_json(&mut ws).await;

    ws.send(TungMsg::Text(
        json!({ "op": "request", "id": "r1", "method": "GET", "path": "/api/studies" })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let r1 = next_json(&mut ws).await;
    assert_eq!(r1["status"], 200);

    ws.send(TungMsg::Text(
        json!({ "op": "request", "id": "r2", "method": "POST", "path": "/api/studies/1.2.3/anonymize" })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let r2 = next_json(&mut ws).await;
    assert_eq!(
        r2["status"], 403,
        "WebSocket RPC must enforce RBAC roles, got {r2}"
    );

    // 3. Bidirectional WebSocket tunneling through /api/plugins/ws-echo/ws with Authorization header!
    let mut req = format!("ws://{addr}/api/plugins/ws-echo/ws")
        .into_client_request()
        .unwrap();
    req.headers_mut()
        .insert("authorization", "Bearer reader-only-tok".parse().unwrap());
    let (mut pws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
    let welcome = next_json(&mut pws).await;
    assert_eq!(welcome["welcome"], true);
    assert_eq!(welcome["subject"], "alice-reader");

    pws.send(TungMsg::Text("ping-plugin".into())).await.unwrap();
    let echo = tokio::time::timeout(Duration::from_secs(5), pws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(echo.into_text().unwrap().as_str(), "echo:ping-plugin");

    shutdown.cancel();
    let _ = running.task.await;
}

#[test]
fn scaffold_java_generates_valid_manifest_and_source() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("my-java-plugin");
    scaffold_plugin("my-java-plugin", ScaffoldLang::Java, &out).unwrap();
    assert!(out.join("plugin.toml").is_file());
    assert!(out.join("Plugin.java").is_file());
    let manifest = std::fs::read_to_string(out.join("plugin.toml")).unwrap();
    assert!(manifest.contains("study.anonymized"));
    assert!(manifest.contains("java"));
}

#[tokio::test]
async fn embedded_sdks_are_downloadable_over_http_and_exportable_offline() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = base_config(dir.path().join("store"));
    let shutdown = CancellationToken::new();
    let running = slicestream_server::start(cfg, shutdown.clone())
        .await
        .unwrap();
    let addr = running.http_addr;
    let http = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. GET /api/sdks lists all 11 events, WebSockets, and Python/JS/Java downloads
    let cat_bytes = http
        .get(format!("http://{addr}/api/sdks"))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let cat: Value = serde_json::from_slice(&cat_bytes).unwrap();
    assert_eq!(cat["events"].as_array().unwrap().len(), 11);
    assert_eq!(cat["websockets"]["gateway"], "/api/events/ws");
    assert!(cat["sdks"]["python"].is_object());
    assert!(cat["sdks"]["javascript"].is_object());
    assert!(cat["sdks"]["java"].is_object());

    // 2. Directly download each embedded language SDK file over HTTP
    for (url, marker) in [
        (
            "/api/sdks/python/slicestream_plugin.py",
            "class SliceStreamWebSocketClient",
        ),
        (
            "/api/sdks/javascript/index.mjs",
            "export class SliceStreamWebSocketClient",
        ),
        (
            "/api/sdks/javascript/index.d.ts",
            "export class SliceStreamWebSocketClient",
        ),
        (
            "/api/sdks/java/SliceStreamPlugin.java",
            "public class SliceStreamPlugin",
        ),
        (
            "/api/sdks/java/SliceStreamWebSocketClient.java",
            "public class SliceStreamWebSocketClient",
        ),
        (
            "/api/sdks/java/HmacSigner.java",
            "public final class HmacSigner",
        ),
        (
            "/api/sdks/java/pom.xml",
            "<artifactId>slicestream-plugin-sdk</artifactId>",
        ),
    ] {
        let resp = http
            .get(format!("http://{addr}{url}"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200, "failed downloading {url}");
        let body = resp.text().await.unwrap();
        assert!(body.contains(marker), "{url} missing {marker}");
    }

    // 3. Offline CLI export writes all 3 language SDKs cleanly
    let export_dir = dir.path().join("exported-sdk");
    let written = slicestream_server::sdks::export_sdks("all", &export_dir).unwrap();
    assert_eq!(written.len(), 7);
    assert!(
        export_dir
            .join("python/slicestream_plugin/__init__.py")
            .is_file()
    );
    assert!(export_dir.join("typescript/index.mjs").is_file());
    assert!(
        export_dir
            .join("java/src/main/java/io/slicestream/plugin/SliceStreamWebSocketClient.java")
            .is_file()
    );

    shutdown.cancel();
    let _ = running.task.await;
}
