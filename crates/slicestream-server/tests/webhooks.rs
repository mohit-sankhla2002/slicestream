//! End-to-end integration tests for outbound webhooks (`instance.stored`,
//! `study.stable`, HMAC-SHA256 signatures, event filtering, custom headers,
//! retry on 5xx) and `GET /openapi.json` (OpenAPI 3.1.0).

mod support;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use serde_json::Value;
use slicestream_server::config::{
    Config, Htj2kMode, StabilityConfig, WebhookEndpoint, WebhooksConfig,
};
use slicestream_server::webhooks::{WebhookEnvelope, sign_payload};
use slicestream_server::{Running, start};
use slicestream_store::StorageConfig;
use tokio::sync::{Mutex, Notify};
use tokio_util::sync::CancellationToken;

use support::{dicom, http_get, series_uid, sop, stow, study_uid};

#[derive(Clone, Debug)]
struct RecordedWebhook {
    headers: HeaderMap,
    body: Bytes,
}

impl RecordedWebhook {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }

    fn envelope(&self) -> WebhookEnvelope {
        serde_json::from_slice(&self.body).expect("valid WebhookEnvelope JSON")
    }
}

#[derive(Clone, Default)]
struct ReceiverLog {
    items: Arc<Mutex<Vec<RecordedWebhook>>>,
    notify: Arc<Notify>,
}

impl ReceiverLog {
    async fn push(&self, item: RecordedWebhook) {
        self.items.lock().await.push(item);
        self.notify.notify_waiters();
    }

    async fn wait_for_count(&self, count: usize, timeout: Duration) -> Vec<RecordedWebhook> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.notify.notified();
            {
                let items = self.items.lock().await;
                if items.len() >= count {
                    return items.clone();
                }
            }
            tokio::time::timeout_at(deadline, notified)
                .await
                .unwrap_or_else(|_| panic!("timed out waiting for {count} webhook deliveries"));
        }
    }
}

async fn start_server(
    webhooks: WebhooksConfig,
    stability: StabilityConfig,
) -> (Running, CancellationToken, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = Config {
        storage: StorageConfig {
            root: dir.path().join("store"),
            ..Default::default()
        },
        stability,
        webhooks,
        ..Default::default()
    };
    cfg.http.addr = "127.0.0.1:0".parse().unwrap();
    cfg.http.web_dir = dir.path().join("web");
    cfg.dimse.enabled = false;
    cfg.htj2k.mode = Htj2kMode::Off;

    let shutdown = CancellationToken::new();
    let running = start(cfg, shutdown.clone()).await.unwrap();
    (running, shutdown, dir)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn webhooks_deliver_signed_stored_and_stable_events_and_filter() {
    let all_log = ReceiverLog::default();
    let stable_log = ReceiverLog::default();

    #[derive(Clone)]
    struct MockState {
        all: ReceiverLog,
        stable: ReceiverLog,
    }

    let mock_router = Router::new()
        .route(
            "/all",
            post(
                |State(st): State<MockState>, headers: HeaderMap, body: Bytes| async move {
                    st.all.push(RecordedWebhook { headers, body }).await;
                    StatusCode::OK
                },
            ),
        )
        .route(
            "/stable-only",
            post(
                |State(st): State<MockState>, headers: HeaderMap, body: Bytes| async move {
                    st.stable.push(RecordedWebhook { headers, body }).await;
                    StatusCode::OK
                },
            ),
        )
        .with_state(MockState {
            all: all_log.clone(),
            stable: stable_log.clone(),
        });

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let recv_addr: SocketAddr = listener.local_addr().unwrap();
    let mock_shutdown = CancellationToken::new();
    let mock_token = mock_shutdown.clone();
    let mock_task = tokio::spawn(async move {
        axum::serve(listener, mock_router)
            .with_graceful_shutdown(mock_token.cancelled_owned())
            .await
            .unwrap();
    });

    let secret = "webhook-signing-secret";
    let mut custom_headers = BTreeMap::new();
    custom_headers.insert("X-Custom-Header".into(), "dicom-integration".into());

    let webhooks = WebhooksConfig {
        enabled: true,
        endpoints: vec![
            WebhookEndpoint {
                url: format!("http://{recv_addr}/all"),
                events: vec!["*".into()],
                secret: Some(secret.into()),
                timeout_secs: 5,
                max_retries: 2,
                headers: custom_headers,
            },
            WebhookEndpoint {
                url: format!("http://{recv_addr}/stable-only"),
                events: vec!["study.stable".into()],
                secret: None,
                timeout_secs: 5,
                max_retries: 2,
                headers: BTreeMap::new(),
            },
        ],
    };

    let (running, shutdown, _dir) = start_server(
        webhooks,
        StabilityConfig {
            enabled: true,
            stable_age_secs: 1,
            check_interval_secs: 1,
        },
    )
    .await;

    let res = stow(
        running.http_addr,
        "/dicom-web/studies",
        &[dicom(1, 1, 1, 1)],
        &[],
    )
    .await;
    assert_eq!(res.status, 200, "{}", res.text());

    let all_deliveries = all_log.wait_for_count(2, Duration::from_secs(10)).await;
    let stable_deliveries = stable_log.wait_for_count(1, Duration::from_secs(10)).await;

    // Verify `/all` received both `instance.stored` and `study.stable` with
    // valid signatures, delivery IDs, and custom headers.
    let mut seen_stored = false;
    let mut seen_stable = false;
    for d in &all_deliveries {
        let env = d.envelope();
        assert_eq!(env.id.len(), 32);
        assert!(env.id.chars().all(|c| c.is_ascii_hexdigit()));
        assert!(env.timestamp > 0);
        assert_eq!(d.header("content-type"), Some("application/json"));
        assert_eq!(d.header("x-slicestream-event"), Some(env.event.as_str()));
        assert_eq!(d.header("x-slicestream-delivery"), Some(env.id.as_str()));
        assert_eq!(d.header("x-custom-header"), Some("dicom-integration"));
        assert_eq!(
            d.header("x-slicestream-signature"),
            Some(sign_payload(secret, &d.body).as_str())
        );

        match env.event.as_str() {
            "instance.stored" => {
                seen_stored = true;
                assert_eq!(env.data["sop_instance_uid"], sop(1, 1, 1, 1));
                assert_eq!(env.data["series_instance_uid"], series_uid(1, 1, 1));
            }
            "study.stable" => {
                seen_stable = true;
                assert_eq!(env.data["study_instance_uid"], study_uid(1, 1));
                assert_eq!(env.data["series_count"], 1);
                assert_eq!(env.data["instance_count"], 1);
            }
            other => panic!("unexpected webhook event: {other}"),
        }
    }
    assert!(seen_stored, "expected instance.stored on /all");
    assert!(seen_stable, "expected study.stable on /all");

    // Verify `/stable-only` filtered out `instance.stored` and omitted signature.
    assert_eq!(stable_deliveries.len(), 1);
    let stable_only = &stable_deliveries[0];
    let stable_env = stable_only.envelope();
    assert_eq!(stable_env.event, "study.stable");
    assert_eq!(stable_env.data["study_instance_uid"], study_uid(1, 1));
    assert_eq!(
        stable_only.header("x-slicestream-event"),
        Some("study.stable")
    );
    assert!(stable_only.header("x-slicestream-signature").is_none());

    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(5), running.task)
        .await
        .expect("server shuts down")
        .unwrap()
        .unwrap();
    mock_shutdown.cancel();
    let _ = mock_task.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn webhooks_retry_on_500_then_succeed() {
    #[derive(Clone)]
    struct FlakyState {
        attempts: Arc<AtomicUsize>,
        log: ReceiverLog,
    }

    let attempts = Arc::new(AtomicUsize::new(0));
    let log = ReceiverLog::default();

    let mock_router = Router::new()
        .route(
            "/flaky",
            post(
                |State(st): State<FlakyState>, headers: HeaderMap, body: Bytes| async move {
                    let n = st.attempts.fetch_add(1, Ordering::SeqCst);
                    if n < 2 {
                        return StatusCode::INTERNAL_SERVER_ERROR;
                    }
                    st.log.push(RecordedWebhook { headers, body }).await;
                    StatusCode::OK
                },
            ),
        )
        .with_state(FlakyState {
            attempts: Arc::clone(&attempts),
            log: log.clone(),
        });

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let recv_addr = listener.local_addr().unwrap();
    let mock_shutdown = CancellationToken::new();
    let mock_token = mock_shutdown.clone();
    let mock_task = tokio::spawn(async move {
        axum::serve(listener, mock_router)
            .with_graceful_shutdown(mock_token.cancelled_owned())
            .await
            .unwrap();
    });

    let webhooks = WebhooksConfig {
        enabled: true,
        endpoints: vec![WebhookEndpoint {
            url: format!("http://{recv_addr}/flaky"),
            events: vec!["instance.stored".into()],
            secret: None,
            timeout_secs: 5,
            max_retries: 3,
            headers: BTreeMap::new(),
        }],
    };

    let (running, shutdown, _dir) = start_server(
        webhooks,
        StabilityConfig {
            enabled: false,
            ..Default::default()
        },
    )
    .await;

    let res = stow(
        running.http_addr,
        "/dicom-web/studies",
        &[dicom(2, 1, 1, 1)],
        &[],
    )
    .await;
    assert_eq!(res.status, 200, "{}", res.text());

    let deliveries = log.wait_for_count(1, Duration::from_secs(10)).await;
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    assert_eq!(deliveries.len(), 1);
    let env = deliveries[0].envelope();
    assert_eq!(env.event, "instance.stored");
    assert_eq!(env.data["sop_instance_uid"], sop(2, 1, 1, 1));

    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(5), running.task)
        .await
        .expect("server shuts down")
        .unwrap()
        .unwrap();
    mock_shutdown.cancel();
    let _ = mock_task.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn openapi_endpoint_returns_valid_3_1_spec() {
    let (running, shutdown, _dir) =
        start_server(WebhooksConfig::default(), StabilityConfig::default()).await;

    let res = http_get(running.http_addr, "/openapi.json", &[]).await;
    assert_eq!(res.status, 200, "{}", res.text());
    let ct = res
        .headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("content-type"))
        .map(|(_, v)| v.as_str())
        .unwrap_or("");
    assert!(ct.contains("application/json"), "content-type: {ct:?}");

    let spec: Value = res.json();
    assert_eq!(spec["openapi"], "3.1.0");
    let paths = spec["paths"].as_object().expect("paths object");
    for expected in [
        "/api/series",
        "/api/series/{uid}/stream",
        "/api/studies",
        "/api/studies/{uid}",
        "/api/events/studies",
        "/api/instances",
        "/api/archives",
        "/api/metrics",
        "/openapi.json",
        "/dicom-web/studies",
        "/dicom-web/studies/{study}/rendered",
        "/dicom-web/studies/{study}/series/{series}/instances/{instance}/frames/{list}",
    ] {
        assert!(paths.contains_key(expected), "missing path {expected}");
    }

    let schemas = spec["components"]["schemas"]
        .as_object()
        .expect("schemas object");
    for schema in [
        "SeriesSummary",
        "FrameInfo",
        "StudyStatusRow",
        "StudyStableEvent",
        "WebhookEnvelope",
    ] {
        assert!(schemas.contains_key(schema), "missing schema {schema}");
    }

    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(5), running.task)
        .await
        .expect("server shuts down")
        .unwrap()
        .unwrap();
}
