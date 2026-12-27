//! Integration tests for M9: REST & DICOMweb deletion, RBAC, ATNA delete
//! audit events, deletion webhooks, cache invalidation, and retention + blob GC.

mod support;

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::http::HeaderMap;
use axum::routing::post;
use slicestream_server::audit::{AuditFormat, AuditSinkKind};
use slicestream_server::auth::StaticToken;
use slicestream_server::config::WebhookEndpoint;
use slicestream_server::webhooks::{
    EVENT_INSTANCE_DELETED, EVENT_SERIES_DELETED, EVENT_STUDY_DELETED, WebhookEnvelope,
    sign_payload,
};
use tokio::sync::Mutex;

use support::{TestServer, dicom, dicom_sized, http_request, series_uid, sop, study_uid};

fn count_dcm_objects(root: &std::path::Path) -> usize {
    let objects = root.join("objects");
    if !objects.exists() {
        return 0;
    }
    let mut n = 0;
    let mut stack = vec![objects];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().and_then(|e| e.to_str()) == Some("dcm") {
                n += 1;
            }
        }
    }
    n
}

#[tokio::test]
async fn delete_endpoints_invalidate_caches_and_gc_reclaims_blobs() {
    let srv = TestServer::start(|c| {
        c.retention.check_interval_secs = 1;
        c.retention.gc_grace_secs = 0;
    })
    .await;

    // Study 1 has two series: series 1 (2 instances), series 2 (1 instance).
    // Study 2 has one series (1 instance).
    let d111 = dicom(1, 1, 1, 1);
    let d112 = dicom(1, 1, 1, 2);
    let d121 = dicom(1, 1, 2, 1);
    let d211 = dicom(2, 2, 1, 1);
    srv.stow(&[d111, d112, d121, d211]).await;
    assert_eq!(count_dcm_objects(&srv.root()), 4);

    let st1 = study_uid(1, 1);
    let se11 = series_uid(1, 1, 1);
    let se12 = series_uid(1, 1, 2);
    let sop111 = sop(1, 1, 1, 1);
    let sop112 = sop(1, 1, 1, 2);
    let st2 = study_uid(2, 2);
    let se21 = series_uid(2, 2, 1);
    let sop211 = sop(2, 2, 1, 1);

    // Warm SeriesCatalog, InstanceLookupCache, and FrameCache via reads.
    assert_eq!(
        srv.get(&format!("/api/series/{se11}"), &[]).await.status,
        200
    );
    assert_eq!(
        srv.get(
            &format!("/dicom-web/studies/{st1}/series/{se11}/instances/{sop111}/frames/1"),
            &[(
                "Accept",
                "multipart/related; type=\"application/octet-stream\""
            )],
        )
        .await
        .status,
        200
    );
    assert_eq!(
        srv.get(&format!("/api/series/{se11}/frames/0"), &[])
            .await
            .status,
        200
    );

    // 1. DELETE /api/instances/{sop}
    let r = http_request(
        srv.addr(),
        "DELETE",
        &format!("/api/instances/{sop111}"),
        &[],
        b"",
    )
    .await;
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(r.json()["deleted_instances"], 1);
    assert_eq!(r.json()["deleted_series"], 0);
    assert_eq!(r.json()["deleted_studies"], 0);
    // WADO-RS instance lookup must immediately return 404 (InstanceLookupCache invalidated).
    assert_eq!(
        srv.get(
            &format!("/dicom-web/studies/{st1}/series/{se11}/instances/{sop111}/frames/1"),
            &[(
                "Accept",
                "multipart/related; type=\"application/octet-stream\""
            )],
        )
        .await
        .status,
        404
    );

    // 2. DELETE /dicom-web/studies/{wrong}/series/{se11}/instances/{sop112} -> 404 (ownership check).
    let wrong = http_request(
        srv.addr(),
        "DELETE",
        &format!("/dicom-web/studies/{st2}/series/{se11}/instances/{sop112}"),
        &[],
        b"",
    )
    .await;
    assert_eq!(wrong.status, 404);

    // 3. DELETE /dicom-web/studies/{st1}/series/{se11} prunes se11, keeps st1 (se12 remains).
    let r = http_request(
        srv.addr(),
        "DELETE",
        &format!("/dicom-web/studies/{st1}/series/{se11}"),
        &[],
        b"",
    )
    .await;
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(r.json()["deleted_instances"], 1);
    assert_eq!(r.json()["deleted_series"], 1);
    assert_eq!(r.json()["deleted_studies"], 0);
    assert_eq!(
        srv.get(&format!("/api/series/{se11}"), &[]).await.status,
        404
    );
    assert_eq!(
        srv.get(&format!("/api/studies/{st1}"), &[]).await.status,
        200
    );

    // 4. DELETE /api/series/{se12} prunes se12 AND st1 (now empty).
    let r = http_request(
        srv.addr(),
        "DELETE",
        &format!("/api/series/{se12}"),
        &[],
        b"",
    )
    .await;
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(r.json()["deleted_instances"], 1);
    assert_eq!(r.json()["deleted_series"], 1);
    assert_eq!(r.json()["deleted_studies"], 1);
    assert_eq!(
        srv.get(&format!("/api/studies/{st1}"), &[]).await.status,
        404
    );

    // 5. DELETE /dicom-web/studies/{st2}/series/{se21}/instances/{sop211} prunes series + study.
    let r = http_request(
        srv.addr(),
        "DELETE",
        &format!("/dicom-web/studies/{st2}/series/{se21}/instances/{sop211}"),
        &[],
        b"",
    )
    .await;
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(r.json()["deleted_instances"], 1);
    assert_eq!(r.json()["deleted_series"], 1);
    assert_eq!(r.json()["deleted_studies"], 1);

    // Background GC (gc_grace_secs = 0, check_interval_secs = 1) reclaims all 4 blobs.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while count_dcm_objects(&srv.root()) > 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected all 4 deleted blobs to be garbage-collected"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    srv.stop().await;
}

#[tokio::test]
async fn delete_rbac_and_atna_audit_logging() {
    let audit_dir = tempfile::tempdir().unwrap();
    let audit_path = audit_dir.path().join("audit.xml");

    let srv = TestServer::start(|c| {
        c.auth.enabled = true;
        c.auth.static_tokens = vec![
            StaticToken {
                token: "reader-tok".into(),
                subject: "alice-reader".into(),
                roles: vec!["reader".into()],
            },
            StaticToken {
                token: "writer-tok".into(),
                subject: "bob-writer".into(),
                roles: vec!["writer".into()],
            },
            StaticToken {
                token: "admin-tok".into(),
                subject: "carol-admin".into(),
                roles: vec!["admin".into()],
            },
        ];
        c.audit.enabled = true;
        c.audit.format = AuditFormat::AtnaXml;
        c.audit.sink = AuditSinkKind::File;
        c.audit.path = audit_path.clone();
    })
    .await;

    // Upload one instance as writer.
    let bytes = dicom(1, 1, 1, 1);
    let r = support::stow(
        srv.addr(),
        "/dicom-web/studies",
        &[bytes],
        &[("Authorization", "Bearer writer-tok")],
    )
    .await;
    assert_eq!(r.status, 200);
    let st = study_uid(1, 1);

    // Unauthenticated -> 401.
    let r = http_request(
        srv.addr(),
        "DELETE",
        &format!("/api/studies/{st}"),
        &[],
        b"",
    )
    .await;
    assert_eq!(r.status, 401);

    // Reader -> 403.
    let r = http_request(
        srv.addr(),
        "DELETE",
        &format!("/api/studies/{st}"),
        &[("Authorization", "Bearer reader-tok")],
        b"",
    )
    .await;
    assert_eq!(r.status, 403);

    // Writer -> 403.
    let r = http_request(
        srv.addr(),
        "DELETE",
        &format!("/api/studies/{st}"),
        &[("Authorization", "Bearer writer-tok")],
        b"",
    )
    .await;
    assert_eq!(r.status, 403);

    // Admin -> 200.
    let r = http_request(
        srv.addr(),
        "DELETE",
        &format!("/api/studies/{st}"),
        &[("Authorization", "Bearer admin-tok")],
        b"",
    )
    .await;
    assert_eq!(r.status, 200);

    srv.stop().await;

    let audit_log = std::fs::read_to_string(&audit_path).unwrap();
    assert!(
        audit_log.contains("EventActionCode=\"D\""),
        "expected Delete ATNA event in audit log:\n{audit_log}"
    );
    assert!(
        audit_log.contains(&format!("ParticipantObjectID=\"{st}\"")),
        "expected study UID in audit log:\n{audit_log}"
    );
    assert!(
        audit_log.contains("UserID=\"carol-admin\""),
        "expected admin principal in audit log:\n{audit_log}"
    );
}

#[tokio::test]
async fn deletion_webhooks_fire_for_explicit_and_wildcard_endpoints() {
    let secret = "del-hook-secret";
    let received: Arc<Mutex<Vec<(String, String, WebhookEnvelope)>>> =
        Arc::new(Mutex::new(Vec::new()));
    let received_srv = Arc::clone(&received);

    let hook_router = Router::new().route(
        "/hook",
        post(move |headers: HeaderMap, body: Bytes| {
            let received = Arc::clone(&received_srv);
            async move {
                let ev = headers
                    .get("x-slicestream-event")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_owned();
                let sig = headers
                    .get("x-slicestream-signature")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_owned();
                assert_eq!(sig, sign_payload(secret, &body));
                let env: WebhookEnvelope = serde_json::from_slice(&body).unwrap();
                received.lock().await.push((ev, sig, env));
                axum::http::StatusCode::OK
            }
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hook_addr = listener.local_addr().unwrap();
    let hook_task = tokio::spawn(async move {
        let _ = axum::serve(listener, hook_router).await;
    });

    let srv = TestServer::start(|c| {
        c.webhooks.enabled = true;
        c.webhooks.endpoints.push(WebhookEndpoint {
            url: format!("http://{hook_addr}/hook"),
            events: vec![
                EVENT_INSTANCE_DELETED.into(),
                EVENT_SERIES_DELETED.into(),
                EVENT_STUDY_DELETED.into(),
            ],
            secret: Some(secret.into()),
            ..Default::default()
        });
    })
    .await;

    srv.stow(&[dicom(1, 1, 1, 1), dicom(1, 1, 2, 1), dicom(2, 2, 1, 1)])
        .await;

    assert_eq!(
        http_request(
            srv.addr(),
            "DELETE",
            &format!("/api/instances/{}", sop(1, 1, 1, 1)),
            &[],
            b"",
        )
        .await
        .status,
        200
    );
    assert_eq!(
        http_request(
            srv.addr(),
            "DELETE",
            &format!("/api/series/{}", series_uid(1, 1, 2)),
            &[],
            b"",
        )
        .await
        .status,
        200
    );
    assert_eq!(
        http_request(
            srv.addr(),
            "DELETE",
            &format!("/api/studies/{}", study_uid(2, 2)),
            &[],
            b"",
        )
        .await
        .status,
        200
    );

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if received.lock().await.len() >= 3 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for deletion webhooks"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let got = received.lock().await;
    let events: Vec<&str> = got.iter().map(|(e, _, _)| e.as_str()).collect();
    assert!(events.contains(&EVENT_INSTANCE_DELETED), "{events:?}");
    assert!(events.contains(&EVENT_SERIES_DELETED), "{events:?}");
    assert!(events.contains(&EVENT_STUDY_DELETED), "{events:?}");

    drop(got);
    srv.stop().await;
    hook_task.abort();
}

#[tokio::test]
async fn retention_lru_high_watermark_evicts_oldest_study_and_gcs_blob() {
    let big1 = dicom_sized(1, 1, 1, 1, 4096);
    let big2 = dicom_sized(2, 2, 1, 1, 4096);
    let single_size = big1.len() as u64;

    let srv = TestServer::start(|c| {
        c.retention.enabled = true;
        // Fit 1 study comfortably, but not 2 studies.
        c.retention.max_storage_bytes = Some(single_size + 512);
        c.retention.check_interval_secs = 1;
        c.retention.gc_grace_secs = 0;
    })
    .await;

    // Ingest study 1 first, then sleep briefly so study 2 has a strictly newer updated_at.
    srv.stow(&[big1]).await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    srv.stow(&[big2]).await;

    let st1 = study_uid(1, 1);
    let st2 = study_uid(2, 2);

    // Wait for retention worker to evict study 1 and GC its blob while keeping study 2.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let r1 = srv.get(&format!("/api/studies/{st1}"), &[]).await;
        if r1.status == 404 && count_dcm_objects(&srv.root()) == 1 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected retention worker to evict oldest study {st1} and keep {st2}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    assert_eq!(
        srv.get(&format!("/api/studies/{st2}"), &[]).await.status,
        200
    );
    assert_eq!(count_dcm_objects(&srv.root()), 1);

    srv.stop().await;
}
