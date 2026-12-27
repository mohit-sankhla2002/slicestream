//! Outbound HTTP webhook dispatcher for `instance.stored` and `study.stable`
//! events with HMAC-SHA256 signing and exponential backoff retries.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use futures_util::future::join_all;
use hmac::{Hmac, Mac};
use reqwest::header::{CONTENT_TYPE, HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use slicestream_store::{DeleteScope, DeletedEvent, Ingestor, StoredEvent, StudyStableEvent};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::config::{WebhookEndpoint, WebhooksConfig};

type HmacSha256 = Hmac<Sha256>;

/// Webhook event name emitted when an instance is stored or scanned.
pub const EVENT_INSTANCE_STORED: &str = "instance.stored";
/// Webhook event name emitted when a study transitions to stable.
pub const EVENT_STUDY_STABLE: &str = "study.stable";
/// Webhook event name emitted when a study is deleted.
pub const EVENT_STUDY_DELETED: &str = "study.deleted";
/// Webhook event name emitted when a series is deleted.
pub const EVENT_SERIES_DELETED: &str = "series.deleted";
/// Webhook event name emitted when an instance is deleted.
pub const EVENT_INSTANCE_DELETED: &str = "instance.deleted";

/// Per-endpoint bounded queue capacity so slow endpoints never stall fast ones
/// or the ingest pipeline.
const ENDPOINT_QUEUE_CAP: usize = 256;
/// Maximum time spent draining queued deliveries after shutdown is requested.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// JSON envelope sent as the body of every webhook POST request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WebhookEnvelope {
    /// 32-character lowercase hex delivery identifier (matches `X-Slicestream-Delivery`).
    pub id: String,
    /// Event name (`"instance.stored"` or `"study.stable"`).
    pub event: String,
    /// Unix timestamp in seconds when the envelope was created.
    pub timestamp: u64,
    /// Event-specific JSON payload.
    pub data: serde_json::Value,
}

#[derive(Clone, Debug)]
struct WebhookDelivery {
    id: String,
    event: &'static str,
    body: Bytes,
}

/// Compute `sha256=<hex>` HMAC-SHA256 signature for a webhook payload body.
pub fn sign_payload(secret: &str, body: &[u8]) -> String {
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts keys of any length");
    mac.update(body);
    let sig = mac.finalize().into_bytes();
    format!("sha256={}", hex::encode(sig))
}

/// Return `true` when `ep` subscribes to `event_name` (exact match or `"*"`).
pub fn endpoint_matches(ep: &WebhookEndpoint, event_name: &str) -> bool {
    ep.events.iter().any(|e| e == "*" || e == event_name)
}

fn is_loopback_url(url: &str) -> bool {
    let rest = url
        .strip_prefix("http://")
        .or_else(|| url.strip_prefix("https://"))
        .unwrap_or("");
    let authority = rest.split('/').next().unwrap_or("");
    let host = if let Some(bracketed) = authority.strip_prefix('[') {
        bracketed.split(']').next().unwrap_or("")
    } else {
        authority.split(':').next().unwrap_or("")
    };
    host.eq_ignore_ascii_case("localhost") || host == "127.0.0.1" || host == "::1"
}

/// Delivery counters exported as Prometheus metrics.
#[derive(Debug, Default)]
pub struct WebhookStats {
    /// Deliveries an endpoint accepted (2xx).
    pub delivered: AtomicU64,
    /// Deliveries given up after the last attempt or a non-retryable status.
    pub failed: AtomicU64,
    /// Deliveries dropped because the endpoint queue was full.
    pub dropped: AtomicU64,
    /// Attempts retried after a retryable failure.
    pub retries: AtomicU64,
}

/// Subscribe to ingestor events synchronously and spawn the background webhook
/// dispatcher task.
///
/// Subscribing before returning guarantees no events emitted immediately after
/// server startup are missed.
pub fn spawn_dispatcher(
    ingestor: Arc<Ingestor>,
    config: WebhooksConfig,
    shutdown: CancellationToken,
) -> JoinHandle<()> {
    spawn_dispatcher_with_stats(ingestor, config, shutdown, Arc::default())
}

/// [`spawn_dispatcher`] that counts deliveries into `stats`.
pub fn spawn_dispatcher_with_stats(
    ingestor: Arc<Ingestor>,
    config: WebhooksConfig,
    shutdown: CancellationToken,
    stats: Arc<WebhookStats>,
) -> JoinHandle<()> {
    let mut stored_rx = ingestor.subscribe();
    // Subscribe only to locally detected stability transitions (not remote
    // PostgreSQL LISTEN/NOTIFY echoes) so webhooks fire once per cluster.
    let mut stable_rx = ingestor.subscribe_local_stable();
    let mut deleted_rx = ingestor.subscribe_deleted();

    tokio::spawn(async move {
        let proxy_client = reqwest::Client::builder()
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        let direct_client = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap_or_else(|_| proxy_client.clone());

        let mut endpoints = Vec::with_capacity(config.endpoints.len());
        let mut handles = Vec::with_capacity(config.endpoints.len());
        for ep in config.endpoints {
            let (tx, rx) = mpsc::channel::<WebhookDelivery>(ENDPOINT_QUEUE_CAP);
            let client = if is_loopback_url(&ep.url) {
                direct_client.clone()
            } else {
                proxy_client.clone()
            };
            endpoints.push((ep.clone(), tx));
            let worker = tokio::spawn(endpoint_worker(
                client,
                ep,
                rx,
                shutdown.clone(),
                Arc::clone(&stats),
            ));
            handles.push(worker);
        }

        let mut stored_open = true;
        let mut stable_open = true;
        let mut deleted_open = true;
        while stored_open || stable_open || deleted_open {
            let delivery = tokio::select! {
                _ = shutdown.cancelled() => break,
                res = stored_rx.recv(), if stored_open => match res {
                    Ok(ev) => build_stored_delivery(&ev),
                    Err(RecvError::Lagged(n)) => {
                        tracing::warn!(missed = n, event = EVENT_INSTANCE_STORED, "webhook dispatcher lagged");
                        continue;
                    }
                    Err(RecvError::Closed) => {
                        stored_open = false;
                        continue;
                    }
                },
                res = stable_rx.recv(), if stable_open => match res {
                    Ok(ev) => build_stable_delivery(&ev),
                    Err(RecvError::Lagged(n)) => {
                        tracing::warn!(missed = n, event = EVENT_STUDY_STABLE, "webhook dispatcher lagged");
                        continue;
                    }
                    Err(RecvError::Closed) => {
                        stable_open = false;
                        continue;
                    }
                },
                res = deleted_rx.recv(), if deleted_open => match res {
                    Ok(ev) => build_deleted_delivery(&ev),
                    Err(RecvError::Lagged(n)) => {
                        tracing::warn!(missed = n, event = "deleted", "webhook dispatcher lagged");
                        continue;
                    }
                    Err(RecvError::Closed) => {
                        deleted_open = false;
                        continue;
                    }
                },
            };

            let Some(delivery) = delivery else { continue };
            for (ep, tx) in &endpoints {
                if endpoint_matches(ep, delivery.event)
                    && let Err(err) = tx.try_send(delivery.clone())
                {
                    stats.dropped.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        url = %ep.url,
                        event = delivery.event,
                        delivery_id = %delivery.id,
                        error = %err,
                        "dropping webhook delivery"
                    );
                }
            }
        }

        // Drop senders so endpoint workers drain queued items and exit.
        drop(endpoints);

        if tokio::time::timeout(DRAIN_TIMEOUT, join_all(&mut handles))
            .await
            .is_err()
        {
            tracing::warn!("webhook drain grace period over; aborting remaining deliveries");
            for handle in handles {
                handle.abort();
            }
        }
    })
}

fn build_stored_delivery(ev: &StoredEvent) -> Option<WebhookDelivery> {
    let data = serde_json::json!({
        "series_instance_uid": ev.series_instance_uid,
        "sop_instance_uid": ev.sop_instance_uid,
    });
    build_delivery(EVENT_INSTANCE_STORED, data)
}

fn build_stable_delivery(ev: &StudyStableEvent) -> Option<WebhookDelivery> {
    match serde_json::to_value(ev) {
        Ok(data) => build_delivery(EVENT_STUDY_STABLE, data),
        Err(e) => {
            tracing::error!(event = EVENT_STUDY_STABLE, error = %e, "failed to serialize webhook payload");
            None
        }
    }
}

fn build_deleted_delivery(ev: &DeletedEvent) -> Option<WebhookDelivery> {
    let event = match ev.scope {
        DeleteScope::Study => EVENT_STUDY_DELETED,
        DeleteScope::Series => EVENT_SERIES_DELETED,
        DeleteScope::Instance => EVENT_INSTANCE_DELETED,
    };
    match serde_json::to_value(ev) {
        Ok(data) => build_delivery(event, data),
        Err(e) => {
            tracing::error!(event, error = %e, "failed to serialize webhook payload");
            None
        }
    }
}

fn build_delivery(event: &'static str, data: serde_json::Value) -> Option<WebhookDelivery> {
    let id = format!("{:032x}", rand::random::<u128>());
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let envelope = WebhookEnvelope {
        id: id.clone(),
        event: event.to_owned(),
        timestamp,
        data,
    };
    match serde_json::to_vec(&envelope) {
        Ok(bytes) => Some(WebhookDelivery {
            id,
            event,
            body: Bytes::from(bytes),
        }),
        Err(e) => {
            tracing::error!(event, error = %e, "failed to serialize webhook envelope");
            None
        }
    }
}

async fn endpoint_worker(
    client: reqwest::Client,
    ep: WebhookEndpoint,
    mut rx: mpsc::Receiver<WebhookDelivery>,
    shutdown: CancellationToken,
    stats: Arc<WebhookStats>,
) {
    let custom_headers: Vec<(HeaderName, HeaderValue)> = ep
        .headers
        .iter()
        .filter_map(|(k, v)| {
            match (
                HeaderName::from_bytes(k.as_bytes()),
                HeaderValue::from_str(v),
            ) {
                (Ok(name), Ok(val)) => Some((name, val)),
                _ => {
                    tracing::warn!(url = %ep.url, header = %k, "ignoring invalid webhook header");
                    None
                }
            }
        })
        .collect();

    while let Some(delivery) = rx.recv().await {
        let ok =
            deliver_with_retries(&client, &ep, &custom_headers, &delivery, &shutdown, &stats).await;
        let counter = if ok { &stats.delivered } else { &stats.failed };
        counter.fetch_add(1, Ordering::Relaxed);
        if !ok && shutdown.is_cancelled() {
            break;
        }
    }
}

async fn deliver_with_retries(
    client: &reqwest::Client,
    ep: &WebhookEndpoint,
    custom_headers: &[(HeaderName, HeaderValue)],
    delivery: &WebhookDelivery,
    shutdown: &CancellationToken,
    stats: &WebhookStats,
) -> bool {
    let timeout = Duration::from_secs(ep.timeout_secs);
    for attempt in 0..=ep.max_retries {
        let mut req = client.post(&ep.url).timeout(timeout);
        for (name, value) in custom_headers {
            req = req.header(name, value);
        }
        req = req
            .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
            .header("x-slicestream-event", delivery.event)
            .header("x-slicestream-delivery", &delivery.id);
        if let Some(secret) = ep.secret.as_deref() {
            req = req.header(
                "x-slicestream-signature",
                sign_payload(secret, &delivery.body),
            );
        }

        let res = req.body(delivery.body.clone()).send().await;
        match res {
            Ok(resp) if resp.status().is_success() => return true,
            Ok(resp) => {
                let status = resp.status();
                let retryable =
                    status == reqwest::StatusCode::TOO_MANY_REQUESTS || status.is_server_error();
                if !retryable {
                    tracing::warn!(
                        url = %ep.url,
                        event = delivery.event,
                        delivery_id = %delivery.id,
                        status = %status,
                        "webhook delivery failed with non-retryable status"
                    );
                    return false;
                }
                tracing::warn!(
                    url = %ep.url,
                    event = delivery.event,
                    delivery_id = %delivery.id,
                    attempt = attempt + 1,
                    max_attempts = ep.max_retries + 1,
                    status = %status,
                    "webhook delivery failed"
                );
            }
            Err(err) => {
                tracing::warn!(
                    url = %ep.url,
                    event = delivery.event,
                    delivery_id = %delivery.id,
                    attempt = attempt + 1,
                    max_attempts = ep.max_retries + 1,
                    error = %err,
                    "webhook delivery transport error"
                );
            }
        }

        if attempt == ep.max_retries || shutdown.is_cancelled() {
            return false;
        }

        stats.retries.fetch_add(1, Ordering::Relaxed);
        let backoff = Duration::from_millis(100_u64 << attempt.min(5)).min(Duration::from_secs(5));
        tokio::select! {
            _ = shutdown.cancelled() => return false,
            _ = tokio::time::sleep(backoff) => {}
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sign_payload_matches_rfc_and_known_vector() {
        // Known HMAC-SHA256 vector: key="secret", msg="hello"
        // echo -n "hello" | openssl dgst -sha256 -hmac "secret"
        // = 88aab3ede8d3adf94d26ab90d3bafd4a2083070c3bcce9c014ee04a443847c0b
        assert_eq!(
            sign_payload("secret", b"hello"),
            "sha256=88aab3ede8d3adf94d26ab90d3bafd4a2083070c3bcce9c014ee04a443847c0b"
        );
        // Empty body still produces a valid sha256=64-hex string.
        let empty_sig = sign_payload("k", b"");
        assert!(empty_sig.starts_with("sha256="));
        assert_eq!(empty_sig.len(), 7 + 64);
    }

    #[test]
    fn endpoint_matches_exact_and_wildcard() {
        let ep_all = WebhookEndpoint {
            url: "http://127.0.0.1:9000".into(),
            events: vec!["*".into()],
            ..Default::default()
        };
        assert!(endpoint_matches(&ep_all, EVENT_INSTANCE_STORED));
        assert!(endpoint_matches(&ep_all, EVENT_STUDY_STABLE));
        assert!(endpoint_matches(&ep_all, "custom.event"));

        let ep_stable = WebhookEndpoint {
            url: "http://127.0.0.1:9000".into(),
            events: vec![EVENT_STUDY_STABLE.into()],
            ..Default::default()
        };
        assert!(!endpoint_matches(&ep_stable, EVENT_INSTANCE_STORED));
        assert!(endpoint_matches(&ep_stable, EVENT_STUDY_STABLE));
    }

    #[test]
    fn envelope_schema_round_trip() {
        let delivery = build_stored_delivery(&StoredEvent {
            series_instance_uid: "1.2.3.4".into(),
            sop_instance_uid: "1.2.3.4.5".into(),
        })
        .expect("stored delivery builds");
        let env: WebhookEnvelope = serde_json::from_slice(&delivery.body).unwrap();
        assert_eq!(env.id, delivery.id);
        assert_eq!(env.id.len(), 32);
        assert!(env.id.chars().all(|c| c.is_ascii_hexdigit()));
        assert_eq!(env.event, EVENT_INSTANCE_STORED);
        assert!(env.timestamp > 0);
        assert_eq!(env.data["series_instance_uid"], "1.2.3.4");
        assert_eq!(env.data["sop_instance_uid"], "1.2.3.4.5");

        let stable = build_stable_delivery(&StudyStableEvent {
            study_instance_uid: "1.2.3".into(),
            patient_id: "P1".into(),
            patient_name: Some("DOE^JANE".into()),
            study_date: Some("20260101".into()),
            study_description: None,
            series_count: 2,
            instance_count: 10,
            stable_at: "2026-01-01T00:00:00Z".into(),
        })
        .expect("stable delivery builds");
        let env: WebhookEnvelope = serde_json::from_slice(&stable.body).unwrap();
        assert_eq!(env.event, EVENT_STUDY_STABLE);
        assert_eq!(env.data["study_instance_uid"], "1.2.3");
        assert_eq!(env.data["patient_id"], "P1");
        assert_eq!(env.data["series_count"], 2);
        assert_eq!(env.data["instance_count"], 10);

        for (scope, expected_event) in [
            (DeleteScope::Study, EVENT_STUDY_DELETED),
            (DeleteScope::Series, EVENT_SERIES_DELETED),
            (DeleteScope::Instance, EVENT_INSTANCE_DELETED),
        ] {
            let deleted = build_deleted_delivery(&DeletedEvent {
                scope,
                study_uid: Some("1.2.3".into()),
                series_uid: Some("1.2.3.4".into()),
                sop_uid: Some("1.2.3.4.5".into()),
                deleted_instances: 1,
                deleted_series: 1,
                deleted_studies: 1,
                study_uids: vec!["1.2.3".into()],
                series_uids: vec!["1.2.3.4".into()],
                sop_uids: vec!["1.2.3.4.5".into()],
            })
            .expect("deleted delivery builds");
            let env: WebhookEnvelope = serde_json::from_slice(&deleted.body).unwrap();
            assert_eq!(env.event, expected_event);
            assert_eq!(env.data["deleted_instances"], 1);
        }
    }

    #[tokio::test]
    async fn failed_delivery_counts_retries() {
        // Bind then drop a listener so the port refuses connections.
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let ep = WebhookEndpoint {
            url: format!("http://127.0.0.1:{port}/hook"),
            events: vec!["*".into()],
            max_retries: 2,
            timeout_secs: 2,
            ..Default::default()
        };
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let delivery = build_delivery(EVENT_INSTANCE_STORED, serde_json::json!({})).unwrap();
        let stats = WebhookStats::default();
        let ok = deliver_with_retries(
            &client,
            &ep,
            &[],
            &delivery,
            &CancellationToken::new(),
            &stats,
        )
        .await;
        assert!(!ok);
        assert_eq!(stats.retries.load(Ordering::Relaxed), 2);
    }
}
