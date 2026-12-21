//! End-to-end integration tests for `[auth]` (OIDC/JWKS ES256 verification,
//! static tokens, RBAC roles, JWKS key rotation, and WebSocket `?access_token=`).

mod support;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::extract::State;
use axum::routing::get;
use axum::{Json, Router};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use futures_util::{SinkExt, StreamExt};
use ring::rand::SystemRandom;
use ring::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair};
use serde_json::{Value, json};
use slicestream_core::protocol::decode_frame;
use slicestream_server::auth::StaticToken;
use support::{STOW_BOUNDARY, TestServer, dicom, series_uid, stow_body};
use tokio::sync::RwLock;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use tokio_util::sync::CancellationToken;

const AUDIENCE: &str = "slicestream-test";

fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap()
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}

fn b64_json(v: &Value) -> String {
    URL_SAFE_NO_PAD.encode(serde_json::to_vec(v).unwrap())
}

struct EcKey {
    pair: EcdsaKeyPair,
    kid: String,
}

impl EcKey {
    fn new(kid: &str) -> Self {
        let rng = SystemRandom::new();
        let pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng).unwrap();
        let pair = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, pkcs8.as_ref(), &rng)
            .unwrap();
        Self {
            pair,
            kid: kid.to_owned(),
        }
    }

    fn jwk(&self) -> Value {
        let pub_bytes = self.pair.public_key().as_ref();
        json!({
            "kty": "EC",
            "crv": "P-256",
            "use": "sig",
            "alg": "ES256",
            "kid": self.kid,
            "x": URL_SAFE_NO_PAD.encode(&pub_bytes[1..33]),
            "y": URL_SAFE_NO_PAD.encode(&pub_bytes[33..65]),
        })
    }

    fn sign(&self, claims: &Value) -> String {
        let header = json!({
            "alg": "ES256",
            "typ": "JWT",
            "kid": self.kid,
        });
        let input = format!("{}.{}", b64_json(&header), b64_json(claims));
        let sig = self
            .pair
            .sign(&SystemRandom::new(), input.as_bytes())
            .unwrap();
        format!("{input}.{}", URL_SAFE_NO_PAD.encode(sig.as_ref()))
    }
}

struct MockIdpState {
    issuer: String,
    jwks: RwLock<Value>,
    jwks_hits: AtomicUsize,
}

struct MockIdp {
    issuer: String,
    state: Arc<MockIdpState>,
    shutdown: CancellationToken,
}

impl MockIdp {
    async fn start(initial_keys: &[&EcKey]) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr: SocketAddr = listener.local_addr().unwrap();
        let issuer = format!("http://{addr}");
        let jwks = json!({
            "keys": initial_keys.iter().map(|k| k.jwk()).collect::<Vec<_>>(),
        });
        let state = Arc::new(MockIdpState {
            issuer: issuer.clone(),
            jwks: RwLock::new(jwks),
            jwks_hits: AtomicUsize::new(0),
        });
        let router = Router::new()
            .route(
                "/.well-known/openid-configuration",
                get(|State(s): State<Arc<MockIdpState>>| async move {
                    Json(json!({
                        "issuer": s.issuer,
                        "jwks_uri": format!("{}/jwks.json", s.issuer),
                    }))
                }),
            )
            .route(
                "/jwks.json",
                get(|State(s): State<Arc<MockIdpState>>| async move {
                    s.jwks_hits.fetch_add(1, Ordering::SeqCst);
                    Json(s.jwks.read().await.clone())
                }),
            )
            .with_state(Arc::clone(&state));
        let shutdown = CancellationToken::new();
        let token = shutdown.clone();
        tokio::spawn(async move {
            let _ = axum::serve(listener, router)
                .with_graceful_shutdown(token.cancelled_owned())
                .await;
        });
        Self {
            issuer,
            state,
            shutdown,
        }
    }

    async fn set_keys(&self, keys: &[&EcKey]) {
        *self.state.jwks.write().await = json!({
            "keys": keys.iter().map(|k| k.jwk()).collect::<Vec<_>>(),
        });
    }

    fn jwks_hits(&self) -> usize {
        self.state.jwks_hits.load(Ordering::SeqCst)
    }

    fn claims(&self, sub: &str, roles: &[&str]) -> Value {
        json!({
            "sub": sub,
            "iss": self.issuer,
            "aud": AUDIENCE,
            "exp": now_secs() + 600,
            "nbf": now_secs() - 10,
            "roles": roles,
        })
    }
}

impl Drop for MockIdp {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

fn stow_ct() -> String {
    format!("multipart/related; type=\"application/dicom\"; boundary={STOW_BOUNDARY}")
}

#[tokio::test]
async fn missing_token_returns_401_and_public_routes_stay_open() {
    let key = EcKey::new("k1");
    let idp = MockIdp::start(&[&key]).await;
    let issuer = idp.issuer.clone();
    let server = TestServer::start(|cfg| {
        cfg.auth.enabled = true;
        cfg.auth.issuer = Some(issuer);
        cfg.auth.audience = Some(AUDIENCE.to_owned());
        cfg.auth.allow_anonymous_health = true;
        cfg.http.metrics_enabled = true;
        cfg.metrics.prometheus_enabled = true;
    })
    .await;

    let client = http_client();
    let base = format!("http://{}", server.addr());

    // (a) Missing token -> 401 with WWW-Authenticate: Bearer
    for path in ["/dicom-web/studies", "/api/metrics", "/metrics"] {
        let resp = client.get(format!("{base}{path}")).send().await.unwrap();
        assert_eq!(resp.status(), 401, "GET {path} should require auth");
        let www_auth = resp
            .headers()
            .get(reqwest::header::WWW_AUTHENTICATE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(
            www_auth.starts_with("Bearer"),
            "GET {path} WWW-Authenticate={www_auth:?}"
        );
    }

    let stow_resp = client
        .post(format!("{base}/dicom-web/studies"))
        .header(reqwest::header::CONTENT_TYPE, stow_ct())
        .body(stow_body(&[dicom(1, 1, 1, 1)]))
        .send()
        .await
        .unwrap();
    assert_eq!(stow_resp.status(), 401, "POST STOW should require auth");
    let www_auth = stow_resp
        .headers()
        .get(reqwest::header::WWW_AUTHENTICATE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(
        www_auth.starts_with("Bearer"),
        "STOW WWW-Authenticate={www_auth:?}"
    );

    // (b) Public route /openapi.json remains accessible when allow_anonymous_health = true
    let openapi = client
        .get(format!("{base}/openapi.json"))
        .send()
        .await
        .unwrap();
    assert_eq!(openapi.status(), 200);
    let body = openapi.bytes().await.unwrap();
    let doc: Value = serde_json::from_slice(&body).unwrap();
    assert!(doc.get("openapi").is_some());

    server.stop().await;
}

#[tokio::test]
async fn role_based_access_control_reader_writer_admin() {
    let key = EcKey::new("k1");
    let idp = MockIdp::start(&[&key]).await;
    let issuer = idp.issuer.clone();
    let server = TestServer::start(|cfg| {
        cfg.auth.enabled = true;
        cfg.auth.issuer = Some(issuer);
        cfg.auth.audience = Some(AUDIENCE.to_owned());
        cfg.auth.static_tokens = vec![StaticToken {
            token: "static-admin-secret".to_owned(),
            subject: "svc-admin".to_owned(),
            roles: vec!["admin".to_owned()],
        }];
        cfg.http.metrics_enabled = true;
        cfg.metrics.prometheus_enabled = true;
    })
    .await;

    let client = http_client();
    let base = format!("http://{}", server.addr());

    let reader_tok = key.sign(&idp.claims("alice-reader", &["reader"]));
    let writer_tok = key.sign(&idp.claims("bob-writer", &["writer"]));
    let admin_tok = key.sign(&idp.claims("carol-admin", &["admin"]));

    // (c) reader -> 200 on QIDO & /api/series, 403 on STOW & /metrics
    let resp = client
        .get(format!("{base}/dicom-web/studies"))
        .bearer_auth(&reader_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let resp = client
        .get(format!("{base}/api/series"))
        .bearer_auth(&reader_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let resp = client
        .post(format!("{base}/dicom-web/studies"))
        .bearer_auth(&reader_tok)
        .header(reqwest::header::CONTENT_TYPE, stow_ct())
        .body(stow_body(&[dicom(1, 1, 1, 1)]))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 403);

    let resp = client
        .get(format!("{base}/metrics"))
        .bearer_auth(&reader_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 403);

    // (d) writer -> 200 on STOW-RS upload and QIDO, 403 on /metrics
    let resp = client
        .post(format!("{base}/dicom-web/studies"))
        .bearer_auth(&writer_tok)
        .header(reqwest::header::CONTENT_TYPE, stow_ct())
        .body(stow_body(&[dicom(1, 1, 1, 1)]))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let resp = client
        .get(format!("{base}/dicom-web/studies"))
        .bearer_auth(&writer_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let resp = client
        .get(format!("{base}/metrics"))
        .bearer_auth(&writer_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 403);

    // (e) admin -> 200 on /metrics and /api/metrics (poll briefly for first metrics sample)
    let resp = client
        .get(format!("{base}/metrics"))
        .bearer_auth(&admin_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let prom_text = resp.text().await.unwrap();
    assert!(prom_text.contains("slicestream_"), "{prom_text}");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let resp = client
            .get(format!("{base}/api/metrics"))
            .bearer_auth(&admin_tok)
            .send()
            .await
            .unwrap();
        if resp.status() == 200 {
            break;
        }
        assert_eq!(
            resp.status(),
            503,
            "expected 200 or 503 while sampler warms up"
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "/api/metrics never became ready"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Static admin token also works on /metrics.
    let resp = client
        .get(format!("{base}/metrics"))
        .bearer_auth("static-admin-secret")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    server.stop().await;
}

#[tokio::test]
async fn expired_token_and_wrong_audience_return_401() {
    let key = EcKey::new("k1");
    let idp = MockIdp::start(&[&key]).await;
    let issuer = idp.issuer.clone();
    let server = TestServer::start(|cfg| {
        cfg.auth.enabled = true;
        cfg.auth.issuer = Some(issuer);
        cfg.auth.audience = Some(AUDIENCE.to_owned());
        cfg.auth.clock_skew_secs = 5;
    })
    .await;

    let client = http_client();
    let base = format!("http://{}", server.addr());

    // Expired token (well past clock_skew_secs)
    let mut expired_claims = idp.claims("expired-user", &["reader"]);
    expired_claims["exp"] = json!(now_secs() - 120);
    let expired_tok = key.sign(&expired_claims);

    let resp = client
        .get(format!("{base}/dicom-web/studies"))
        .bearer_auth(&expired_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);

    // Wrong audience
    let mut wrong_aud_claims = idp.claims("wrong-aud-user", &["reader"]);
    wrong_aud_claims["aud"] = json!("some-other-service");
    let wrong_aud_tok = key.sign(&wrong_aud_claims);

    let resp = client
        .get(format!("{base}/dicom-web/studies"))
        .bearer_auth(&wrong_aud_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);

    server.stop().await;
}

#[tokio::test]
async fn unknown_kid_triggers_jwks_refresh_and_succeeds() {
    let key1 = EcKey::new("kid-1");
    let key2 = EcKey::new("kid-2");
    let idp = MockIdp::start(&[&key1]).await;
    let issuer = idp.issuer.clone();
    let server = TestServer::start(|cfg| {
        cfg.auth.enabled = true;
        cfg.auth.issuer = Some(issuer);
        cfg.auth.audience = Some(AUDIENCE.to_owned());
        cfg.auth.jwks_cache_secs = 300;
    })
    .await;

    let client = http_client();
    let base = format!("http://{}", server.addr());

    // Prime the JWKS cache with kid-1.
    let tok1 = key1.sign(&idp.claims("alice", &["reader"]));
    let resp = client
        .get(format!("{base}/api/series"))
        .bearer_auth(&tok1)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(idp.jwks_hits(), 1);

    // Rotate the IdP to publish kid-2.
    idp.set_keys(&[&key1, &key2]).await;

    // A token signed by kid-2 is not in the cached JWKS, so the server
    // forces a refresh from the mock JWKS server and accepts the request.
    let tok2 = key2.sign(&idp.claims("alice", &["reader"]));
    let resp = client
        .get(format!("{base}/api/series"))
        .bearer_auth(&tok2)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(idp.jwks_hits(), 2);

    server.stop().await;
}

#[tokio::test]
async fn websocket_stream_requires_valid_access_token() {
    let key = EcKey::new("k1");
    let idp = MockIdp::start(&[&key]).await;
    let issuer = idp.issuer.clone();
    let server = TestServer::start(|cfg| {
        cfg.auth.enabled = true;
        cfg.auth.issuer = Some(issuer);
        cfg.auth.audience = Some(AUDIENCE.to_owned());
    })
    .await;

    let client = http_client();
    let base = format!("http://{}", server.addr());

    // Upload one instance so the series exists for streaming.
    let writer_tok = key.sign(&idp.claims("uploader", &["writer"]));
    let resp = client
        .post(format!("{base}/dicom-web/studies"))
        .bearer_auth(&writer_tok)
        .header(reqwest::header::CONTENT_TYPE, stow_ct())
        .body(stow_body(&[dicom(1, 1, 1, 1)]))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let uid = series_uid(1, 1, 1);

    // Missing token -> 401
    let missing_url = format!("ws://{}/api/series/{uid}/stream", server.addr());
    match tokio_tungstenite::connect_async(&missing_url).await {
        Err(WsError::Http(r)) => assert_eq!(r.status().as_u16(), 401),
        other => panic!("expected 401 for missing WS token, got {other:?}"),
    }

    // Invalid token -> 401
    let bad_url = format!(
        "ws://{}/api/series/{uid}/stream?access_token=not-a-valid-token",
        server.addr()
    );
    match tokio_tungstenite::connect_async(&bad_url).await {
        Err(WsError::Http(r)) => assert_eq!(r.status().as_u16(), 401),
        other => panic!("expected 401 for invalid WS token, got {other:?}"),
    }

    // Valid reader token -> upgrades and streams series hello + frame
    let reader_tok = key.sign(&idp.claims("viewer", &["reader"]));
    let ok_url = format!(
        "ws://{}/api/series/{uid}/stream?access_token={reader_tok}",
        server.addr()
    );
    let (mut ws, _) = tokio_tungstenite::connect_async(&ok_url).await.unwrap();
    let hello_msg = tokio::time::timeout(Duration::from_secs(10), ws.next())
        .await
        .expect("hello within 10 s")
        .expect("stream open")
        .unwrap();
    let hello: Value = match hello_msg {
        Message::Text(t) => serde_json::from_str(&t).unwrap(),
        other => panic!("expected text hello, got {other:?}"),
    };
    assert_eq!(hello["type"], "series");

    ws.send(Message::Text(
        json!({"type": "cursor", "index": 0, "velocity": 0})
            .to_string()
            .into(),
    ))
    .await
    .unwrap();

    let frame_msg = tokio::time::timeout(Duration::from_secs(10), ws.next())
        .await
        .expect("frame within 10 s")
        .expect("stream open")
        .unwrap();
    let bytes = match frame_msg {
        Message::Binary(b) => b,
        other => panic!("expected binary frame, got {other:?}"),
    };
    let (header, payload) = decode_frame(&bytes).expect("valid slicestream frame");
    assert_eq!(header.index, 0);
    assert!(!payload.is_empty());

    drop(ws);
    server.stop().await;
}

#[tokio::test]
async fn health_and_prometheus_auth_flags_are_honored() {
    let key = EcKey::new("k1");
    let idp = MockIdp::start(&[&key]).await;

    // 1. Default flags: allow_anonymous_health = true, prometheus_require_auth = true
    let issuer = idp.issuer.clone();
    let server = TestServer::start(|cfg| {
        cfg.auth.enabled = true;
        cfg.auth.issuer = Some(issuer);
        cfg.auth.audience = Some(AUDIENCE.to_owned());
        cfg.auth.allow_anonymous_health = true;
        cfg.metrics.prometheus_enabled = true;
        cfg.metrics.prometheus_require_auth = true;
    })
    .await;

    let client = http_client();
    let base = format!("http://{}", server.addr());

    let healthz = client.get(format!("{base}/healthz")).send().await.unwrap();
    assert_eq!(healthz.status(), 200);
    let body: Value = serde_json::from_slice(&healthz.bytes().await.unwrap()).unwrap();
    assert_eq!(body, json!({ "status": "ok" }));

    let readyz = client.get(format!("{base}/readyz")).send().await.unwrap();
    assert_eq!(readyz.status(), 200);
    let body: Value = serde_json::from_slice(&readyz.bytes().await.unwrap()).unwrap();
    assert_eq!(body, json!({ "status": "ready" }));

    let metrics = client.get(format!("{base}/metrics")).send().await.unwrap();
    assert_eq!(
        metrics.status(),
        401,
        "/metrics must require auth when prometheus_require_auth = true"
    );

    server.stop().await;

    // 2. Inverted flags: allow_anonymous_health = false, prometheus_require_auth = false
    let issuer = idp.issuer.clone();
    let server = TestServer::start(|cfg| {
        cfg.auth.enabled = true;
        cfg.auth.issuer = Some(issuer);
        cfg.auth.audience = Some(AUDIENCE.to_owned());
        cfg.auth.allow_anonymous_health = false;
        cfg.metrics.prometheus_enabled = true;
        cfg.metrics.prometheus_require_auth = false;
    })
    .await;

    let base = format!("http://{}", server.addr());
    let reader_tok = key.sign(&idp.claims("alice-reader", &["reader"]));

    for path in ["/healthz", "/readyz"] {
        let resp = client.get(format!("{base}{path}")).send().await.unwrap();
        assert_eq!(
            resp.status(),
            401,
            "{path} must require auth when allow_anonymous_health = false"
        );
        let resp = client
            .get(format!("{base}{path}"))
            .bearer_auth(&reader_tok)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200, "{path} should accept a reader token");
    }

    let metrics = client.get(format!("{base}/metrics")).send().await.unwrap();
    assert_eq!(
        metrics.status(),
        200,
        "/metrics must be public when prometheus_require_auth = false"
    );
    let text = metrics.text().await.unwrap();
    assert!(text.contains("slicestream_"), "{text}");

    server.stop().await;
}
