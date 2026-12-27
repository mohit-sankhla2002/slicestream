#![forbid(unsafe_code)]
//! End-to-end integration tests for M11 auto-routing engine (`[routing]`) and
//! DIMSE peer HTTP endpoints (`/api/routing/jobs`, `/api/peers/{ae}/echo`,
//! `/api/peers/{ae}/store`).

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use dicom_core::{DataElement, PrimitiveValue, VR};
use dicom_dictionary_std::tags;
use http_body_util::BodyExt;
use slicestream_core::SchedulerConfig;
use slicestream_dimse::{MoveDestination, ScpConfig, StoreScp};
use slicestream_server::config::{Config, DicomwebConfig, Htj2kConfig, HttpConfig};
use slicestream_server::prod::ProdState;
use slicestream_server::routing::{
    PeerEchoResponse, PeerStoreResponse, RoutingConfig, RoutingRule, spawn_dispatcher_with_backoff,
};
use slicestream_server::{AppState, SeriesCatalog, app, metrics, start};
use slicestream_store::{Ingestor, RoutingJobRow, StorageConfig};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

#[allow(dead_code)]
#[path = "../../slicestream-core/examples/make_phantom.rs"]
mod phantom;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auto_routing_forwards_to_dimse_peer_and_remote_stow_rs() {
    let dir = tempfile::tempdir().unwrap();
    let phantom_dir = dir.path().join("phantom");
    phantom::write_phantom(&phantom_dir, 2, 16).unwrap();

    // 1. Start destination DIMSE SCP ("DEST_PACS").
    let dest_ingestor = Ingestor::open(StorageConfig {
        root: dir.path().join("dest_dimse"),
        ..StorageConfig::default()
    })
    .await
    .unwrap();
    let dest_scp = StoreScp::bind(
        ScpConfig {
            ae_title: "DEST_PACS".into(),
            addr: "127.0.0.1:0".parse().unwrap(),
            ..ScpConfig::default()
        },
        Arc::clone(&dest_ingestor),
    )
    .await
    .unwrap();
    let dest_dimse_addr = dest_scp.local_addr();
    let dest_shutdown = CancellationToken::new();
    let dest_scp_task = tokio::spawn(dest_scp.run(dest_shutdown.clone()));

    // 2. Start destination remote DICOMweb STOW-RS server (with Bearer token).
    let mut stow_dest_cfg = Config::default();
    stow_dest_cfg.storage.root = dir.path().join("dest_stow");
    stow_dest_cfg.http.addr = "127.0.0.1:0".parse().unwrap();
    stow_dest_cfg.http.stow_token = Some("route-secret".into());
    stow_dest_cfg.http.metrics_enabled = false;
    stow_dest_cfg.dimse.enabled = false;
    stow_dest_cfg.stability.enabled = false;
    let stow_dest_shutdown = CancellationToken::new();
    let stow_dest_running = start(stow_dest_cfg, stow_dest_shutdown.clone())
        .await
        .unwrap();
    let stow_url = format!("http://{}/dicom-web/studies", stow_dest_running.http_addr);

    // 3. Start source slicestream server with [routing] rules for BOTH DIMSE and STOW-RS.
    let mut src_cfg = Config::default();
    src_cfg.storage.root = dir.path().join("src_store");
    src_cfg.http.addr = "127.0.0.1:0".parse().unwrap();
    src_cfg.http.metrics_enabled = false;
    src_cfg.dimse.enabled = true;
    src_cfg.dimse.addr = "127.0.0.1:0".parse().unwrap();
    src_cfg.dimse.move_destinations = vec![MoveDestination {
        ae_title: "DEST_PACS".into(),
        addr: dest_dimse_addr.to_string(),
        tls: false,
    }];
    src_cfg.stability.enabled = true;
    src_cfg.stability.stable_age_secs = 1;
    src_cfg.stability.check_interval_secs = 1;
    src_cfg.routing = RoutingConfig {
        enabled: true,
        rules: vec![
            RoutingRule {
                name: "ct-to-dimse".into(),
                on: "instance.stored".into(),
                modality: Some("CT".into()),
                peer: Some("DEST_PACS".into()),
                max_retries: 2,
                ..RoutingRule::default()
            },
            RoutingRule {
                name: "mr-unmatched".into(),
                on: "instance.stored".into(),
                modality: Some("MR".into()),
                peer: Some("DEST_PACS".into()),
                ..RoutingRule::default()
            },
            RoutingRule {
                name: "stable-to-stow".into(),
                on: "study.stable".into(),
                study_description: Some("Phantom".into()),
                stow_url: Some(stow_url),
                stow_token: Some("route-secret".into()),
                max_retries: 2,
                ..RoutingRule::default()
            },
        ],
    };

    let src_shutdown = CancellationToken::new();
    let src_running = start(src_cfg, src_shutdown.clone()).await.unwrap();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // Ingest 2 phantom CT instances (with StudyDescription set) into source server via POST /api/instances.
    for idx in 1..=2 {
        let mut obj =
            dicom_object::open_file(phantom_dir.join(format!("IM0000{idx}.dcm"))).unwrap();
        obj.put(DataElement::new(
            tags::STUDY_DESCRIPTION,
            VR::LO,
            PrimitiveValue::from("CT Phantom Study"),
        ));
        let mut bytes = Vec::new();
        obj.write_all(&mut bytes).unwrap();
        let resp = client
            .post(format!("http://{}/api/instances", src_running.http_addr))
            .header("content-type", "application/dicom")
            .body(bytes)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    // Wait for both DIMSE C-STORE forwarding (2 instances) and STOW-RS study forwarding.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    let mut dimse_done = false;
    let mut stow_done = false;
    while tokio::time::Instant::now() < deadline {
        let dest_series = dest_ingestor.index().list_series().await.unwrap();
        if dest_series.first().is_some_and(|s| s.instance_count == 2) {
            dimse_done = true;
        }
        let stow_series_resp = client
            .get(format!("http://{}/api/series", stow_dest_running.http_addr))
            .send()
            .await
            .unwrap();
        if stow_series_resp.status().is_success() {
            let body = stow_series_resp.bytes().await.unwrap();
            let list: Vec<serde_json::Value> = serde_json::from_slice(&body).unwrap();
            if list.first().and_then(|s| s["sliceCount"].as_u64()) == Some(2) {
                stow_done = true;
            }
        }
        if dimse_done && stow_done {
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert!(
        dimse_done,
        "DEST_PACS did not receive 2 routed CT instances"
    );
    assert!(
        stow_done,
        "STOW-RS destination did not receive stable study"
    );

    // Verify GET /api/routing/jobs reports completed jobs for both rules and none for mr-unmatched.
    let mut jobs: Vec<RoutingJobRow> = Vec::new();
    let jobs_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < jobs_deadline {
        let resp = client
            .get(format!("http://{}/api/routing/jobs", src_running.http_addr))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = resp.bytes().await.unwrap();
        jobs = serde_json::from_slice(&body).unwrap();
        let completed_dimse = jobs
            .iter()
            .filter(|j| j.rule_name == "ct-to-dimse" && j.status == "completed")
            .count();
        let completed_stow = jobs
            .iter()
            .filter(|j| j.rule_name == "stable-to-stow" && j.status == "completed")
            .count();
        if completed_dimse == 2 && completed_stow == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        jobs.iter()
            .filter(|j| j.rule_name == "ct-to-dimse" && j.status == "completed")
            .count(),
        2,
        "jobs: {jobs:?}"
    );
    assert_eq!(
        jobs.iter()
            .filter(|j| j.rule_name == "stable-to-stow" && j.status == "completed")
            .count(),
        1,
        "jobs: {jobs:?}"
    );
    assert!(
        !jobs.iter().any(|j| j.rule_name == "mr-unmatched"),
        "unmatched MR rule should not enqueue jobs: {jobs:?}"
    );

    src_shutdown.cancel();
    src_running.task.await.unwrap().unwrap();
    stow_dest_shutdown.cancel();
    stow_dest_running.task.await.unwrap().unwrap();
    dest_shutdown.cancel();
    dest_scp_task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn peers_echo_and_store_http_endpoints() {
    let dir = tempfile::tempdir().unwrap();
    let phantom_dir = dir.path().join("phantom");
    phantom::write_phantom(&phantom_dir, 1, 16).unwrap();

    // Start remote DIMSE SCP.
    let remote_ingestor = Ingestor::open(StorageConfig {
        root: dir.path().join("remote"),
        ..StorageConfig::default()
    })
    .await
    .unwrap();
    let remote_scp = StoreScp::bind(
        ScpConfig {
            ae_title: "REMOTE_SCP".into(),
            addr: "127.0.0.1:0".parse().unwrap(),
            ..ScpConfig::default()
        },
        Arc::clone(&remote_ingestor),
    )
    .await
    .unwrap();
    let remote_addr = remote_scp.local_addr();
    let remote_shutdown = CancellationToken::new();
    let remote_task = tokio::spawn(remote_scp.run(remote_shutdown.clone()));

    // Build source AppState with REMOTE_SCP configured in prod.dimse.
    let src_ingestor = Ingestor::open(StorageConfig {
        root: dir.path().join("local"),
        ..StorageConfig::default()
    })
    .await
    .unwrap();
    let stored = src_ingestor
        .import_file(&phantom_dir.join("IM00001.dcm"))
        .await
        .unwrap();

    let mut cfg = Config::default();
    cfg.storage.root = dir.path().join("local");
    cfg.dimse.move_destinations = vec![MoveDestination {
        ae_title: "REMOTE_SCP".into(),
        addr: remote_addr.to_string(),
        tls: false,
    }];
    let prod = ProdState::from_config(&cfg);
    let state = Arc::new(AppState {
        catalog: SeriesCatalog::new(Arc::clone(&src_ingestor)),
        ingestor: src_ingestor,
        scheduler: SchedulerConfig::default(),
        http: HttpConfig::default(),
        dicomweb: DicomwebConfig::default(),
        htj2k: Htj2kConfig::default(),
        metrics: None,
        gauges: Arc::new(metrics::Gauges::default()),
        archives: None,
        prod,
    });
    let router = app(state);

    // 1. POST /api/peers/REMOTE_SCP/echo -> 200 OK
    let res = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/peers/REMOTE_SCP/echo")
                .header(header::HOST, "localhost")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = res.into_body().collect().await.unwrap().to_bytes();
    let echo: PeerEchoResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(echo.ae_title, "REMOTE_SCP");
    assert_eq!(echo.status, "ok");
    assert!(!echo.tls);

    // 2. POST /api/peers/UNKNOWN/echo -> 404 Not Found
    let res = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/peers/UNKNOWN/echo")
                .header(header::HOST, "localhost")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND);

    // 3. POST /api/peers/REMOTE_SCP/store with empty JSON -> 400 Bad Request
    let res = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/peers/REMOTE_SCP/store")
                .header(header::HOST, "localhost")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    // 4. POST /api/peers/REMOTE_SCP/store with studyUid -> 200 OK & received by REMOTE_SCP
    let payload = serde_json::json!({ "studyUid": stored.study_instance_uid }).to_string();
    let res = router
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/peers/REMOTE_SCP/store")
                .header(header::HOST, "localhost")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(payload))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = res.into_body().collect().await.unwrap().to_bytes();
    let pushed: PeerStoreResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(pushed.ae_title, "REMOTE_SCP");
    assert_eq!(pushed.completed, 1);
    assert_eq!(pushed.failed, 0);
    assert!(pushed.failed_uids.is_empty());

    let remote_series = remote_ingestor.index().list_series().await.unwrap();
    assert_eq!(remote_series.len(), 1);
    assert_eq!(remote_series[0].instance_count, 1);

    remote_shutdown.cancel();
    remote_task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn routing_retries_with_backoff_and_marks_failed() {
    let dir = tempfile::tempdir().unwrap();
    let phantom_dir = dir.path().join("phantom");
    phantom::write_phantom(&phantom_dir, 1, 16).unwrap();

    // Allocate an unused closed port.
    let dead_port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();

    let ingestor = Ingestor::open(StorageConfig {
        root: dir.path().join("store"),
        ..StorageConfig::default()
    })
    .await
    .unwrap();

    let dimse = ScpConfig {
        connect_timeout_secs: 1,
        move_destinations: vec![MoveDestination {
            ae_title: "DEAD_PEER".into(),
            addr: format!("127.0.0.1:{dead_port}"),
            tls: false,
        }],
        ..ScpConfig::default()
    };
    let routing = RoutingConfig {
        enabled: true,
        rules: vec![RoutingRule {
            name: "fail-fast".into(),
            on: "instance.stored".into(),
            peer: Some("DEAD_PEER".into()),
            max_retries: 1,
            ..RoutingRule::default()
        }],
    };
    let shutdown = CancellationToken::new();
    let handle = spawn_dispatcher_with_backoff(
        Arc::clone(&ingestor),
        routing,
        dimse,
        shutdown.clone(),
        Duration::from_millis(50),
        Duration::from_millis(25),
    );

    ingestor
        .import_file(&phantom_dir.join("IM00001.dcm"))
        .await
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut final_job: Option<RoutingJobRow> = None;
    while tokio::time::Instant::now() < deadline {
        let jobs = ingestor
            .index()
            .list_routing_jobs(None, 10, 0)
            .await
            .unwrap();
        if let Some(job) = jobs.into_iter().find(|j| j.status == "failed") {
            final_job = Some(job);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let job = final_job.expect("routing job should exhaust retries and become failed");
    assert_eq!(job.rule_name, "fail-fast");
    assert_eq!(job.attempts, 2);
    assert_eq!(job.max_attempts, 2);
    assert!(job.last_error.is_some());

    shutdown.cancel();
    handle.await.unwrap();
}
