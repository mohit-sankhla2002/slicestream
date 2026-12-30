//! End-to-end integration tests for the hybrid plugin platform:
//! - deletion hooks (`study.deleted`, `series.deleted`, `instance.deleted`)
//! - synchronous `instance.before_store` filter on `POST /api/instances` & STOW-RS
//! - `route.decide` plugin integration with `routing::spawn_dispatcher_with_plugins`
//! - `GET /api/plugins/{name}/health` and Prometheus plugin metrics
//! - `plugin.toml` directory discovery, SHA-256 verification, and CLI `install`/`enable`/`disable`/`remove`/`new`
//! - managed subprocess `kind = "exec"` lifecycle (when `python3` is installed)
//! - universal WASI P2 `kind = "wasm"` component execution (when compiled `.wasm` artifact is present)

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use http_body_util::BodyExt;
use slicestream_core::SchedulerConfig;
use slicestream_dimse::ScpConfig;
use slicestream_server::config::{Config, DicomwebConfig, Htj2kConfig, HttpConfig};
use slicestream_server::plugin_cli::{
    ScaffoldLang, install_plugin, remove_plugin, scaffold_plugin, set_plugin_enabled,
};
use slicestream_server::plugin_manifest::{discover_plugins, sha256_file};
use slicestream_server::plugins::{
    BeforeStoreDecision, BeforeStoreMeta, BoxFuture, HOOK_HTTP, HOOK_INSTANCE_BEFORE_STORE,
    HOOK_INSTANCE_DELETED, HOOK_ROUTE_DECIDE, HOOK_SERIES_DELETED, HOOK_STUDY_DELETED, Plugin,
    PluginConfig, PluginHealth, PluginKind, PluginRegistry, RouteMeta,
};
use slicestream_server::prod::ProdState;
use slicestream_server::prometheus::MetricsConfig;
use slicestream_server::routing::{
    PLUGIN_ROUTE_RULE_NAME, RoutingConfig, spawn_dispatcher_with_plugins,
};
use slicestream_server::{AppState, SeriesCatalog, app, metrics};
use slicestream_store::{DeletedEvent, Ingestor, StorageConfig};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

#[allow(dead_code)]
#[path = "../../slicestream-core/examples/make_phantom.rs"]
mod phantom;

struct PolicyAndLifecyclePlugin {
    reject_modality: Option<String>,
    routes: Vec<String>,
    deleted: Mutex<Vec<String>>,
}

impl Plugin for PolicyAndLifecyclePlugin {
    fn name(&self) -> &str {
        "policy-guard"
    }

    fn hooks(&self) -> Vec<String> {
        vec![
            HOOK_INSTANCE_BEFORE_STORE.into(),
            HOOK_STUDY_DELETED.into(),
            HOOK_SERIES_DELETED.into(),
            HOOK_INSTANCE_DELETED.into(),
            HOOK_ROUTE_DECIDE.into(),
            HOOK_HTTP.into(),
        ]
    }

    fn on_deleted<'a>(&'a self, event: &'a DeletedEvent) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            self.deleted
                .lock()
                .unwrap()
                .push(format!("{:?}", event.scope));
            Ok(())
        })
    }

    fn on_before_store<'a>(
        &'a self,
        meta: &'a BeforeStoreMeta,
    ) -> BoxFuture<'a, Result<BeforeStoreDecision, String>> {
        Box::pin(async move {
            if let Some(ref block) = self.reject_modality
                && meta.modality.as_deref() == Some(block.as_str())
            {
                return Ok(BeforeStoreDecision::Reject {
                    status: 422,
                    reason: format!("modality {block} blocked"),
                });
            }
            Ok(BeforeStoreDecision::Accept)
        })
    }

    fn on_route_decide<'a>(
        &'a self,
        _meta: &'a RouteMeta,
    ) -> BoxFuture<'a, Result<Vec<String>, String>> {
        Box::pin(async move { Ok(self.routes.clone()) })
    }
}

#[tokio::test]
async fn before_store_reject_and_accept_plus_delete_hooks_health_and_metrics() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    phantom::write_phantom(&src, 1, 16).unwrap();
    let dcm_bytes = std::fs::read(src.join("IM00001.dcm")).unwrap();

    let cfg = Config {
        storage: StorageConfig {
            root: dir.path().join("store"),
            ..StorageConfig::default()
        },
        metrics: MetricsConfig {
            prometheus_enabled: true,
            prometheus_require_auth: false,
        },
        ..Config::default()
    };
    let ingestor = Ingestor::open(cfg.storage.clone()).await.unwrap();
    let prod = ProdState::from_config(&cfg);

    let guard_plugin = Arc::new(PolicyAndLifecyclePlugin {
        reject_modality: Some("CT".into()),
        routes: Vec::new(),
        deleted: Mutex::new(Vec::new()),
    });
    prod.plugins.register(guard_plugin.clone()).unwrap();

    let shutdown = CancellationToken::new();
    let worker = prod
        .plugins
        .spawn_event_worker(Arc::clone(&ingestor), shutdown.clone())
        .expect("event worker");

    let state = Arc::new(AppState {
        catalog: SeriesCatalog::new(Arc::clone(&ingestor)),
        ingestor: Arc::clone(&ingestor),
        scheduler: SchedulerConfig::default(),
        http: HttpConfig::default(),
        dicomweb: DicomwebConfig::default(),
        htj2k: Htj2kConfig::default(),
        metrics: None,
        gauges: Arc::new(metrics::Gauges::default()),
        archives: None,
        prod: Arc::clone(&prod),
    });
    let router = app(state);

    // 1. Pre-store plugin rejects CT phantom on POST /api/instances with 422.
    let res = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/instances")
                .header(header::HOST, "localhost")
                .header(header::CONTENT_TYPE, "application/dicom")
                .body(Body::from(dcm_bytes.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert!(ingestor.index().list_series().await.unwrap().is_empty());

    // 2. Import directly and delete study -> study.deleted hook fires.
    let stored = ingestor
        .import_file(&src.join("IM00001.dcm"))
        .await
        .unwrap();
    ingestor
        .delete_study(&stored.study_instance_uid)
        .await
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while guard_plugin.deleted.lock().unwrap().is_empty() && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(guard_plugin.deleted.lock().unwrap().as_slice(), &["Study"]);

    // 3. Health endpoint returns 200 healthy JSON.
    let res = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/plugins/policy-guard/health")
                .header(header::HOST, "localhost")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let health: PluginHealth =
        serde_json::from_slice(&res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(health.name, "policy-guard");
    assert_eq!(health.status, "healthy");

    // 4. Prometheus /metrics includes plugin families.
    let res = router
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .header(header::HOST, "localhost")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let text =
        String::from_utf8(res.into_body().collect().await.unwrap().to_bytes().to_vec()).unwrap();
    assert!(text.contains("slicestream_plugins_loaded 1"), "{text}");
    assert!(
        text.contains(
            r#"slicestream_plugin_hook_total{plugin="policy-guard",kind="native",hook="deleted"} 1"#
        ),
        "{text}"
    );

    shutdown.cancel();
    let _ = worker.await;
}

#[tokio::test]
async fn route_decide_plugin_enqueues_dynamic_routing_job() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    phantom::write_phantom(&src, 1, 16).unwrap();

    // Stand up a tiny local STOW-RS receiver to accept dynamic plugin routing.
    let received = Arc::new(Mutex::new(0usize));
    let recv_clone = Arc::clone(&received);
    let receiver = axum::Router::new().route(
        "/dicom-web/studies",
        axum::routing::post(move || {
            let r = Arc::clone(&recv_clone);
            async move {
                *r.lock().unwrap() += 1;
                StatusCode::OK
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stow_addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, receiver).await;
    });

    let ingestor = Ingestor::open(StorageConfig {
        root: dir.path().join("store"),
        ..StorageConfig::default()
    })
    .await
    .unwrap();

    let plugins = PluginRegistry::new();
    plugins
        .register(Arc::new(PolicyAndLifecyclePlugin {
            reject_modality: None,
            routes: vec![format!("http://{stow_addr}/dicom-web/studies")],
            deleted: Mutex::new(Vec::new()),
        }))
        .unwrap();

    let shutdown = CancellationToken::new();
    let dispatcher = spawn_dispatcher_with_plugins(
        Arc::clone(&ingestor),
        RoutingConfig {
            enabled: true,
            rules: Vec::new(),
        },
        ScpConfig::default(),
        plugins,
        shutdown.clone(),
    );

    ingestor
        .import_file(&src.join("IM00001.dcm"))
        .await
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while *received.lock().unwrap() == 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(*received.lock().unwrap(), 1);

    let jobs = ingestor
        .index()
        .list_routing_jobs(None, 10, 0)
        .await
        .unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].rule_name, PLUGIN_ROUTE_RULE_NAME);
    assert_eq!(jobs[0].status, "completed");

    shutdown.cancel();
    let _ = dispatcher.await;
    srv.abort();
}

#[tokio::test]
async fn plugin_cli_scaffold_install_toggle_remove_and_checksum() {
    let dir = tempfile::tempdir().unwrap();
    let plugins_dir = dir.path().join("plugins");

    // 1. Scaffold all 4 templates.
    for (name, lang) in [
        ("scaf-wasm", ScaffoldLang::RustWasm),
        ("scaf-exec", ScaffoldLang::RustExec),
        ("scaf-py", ScaffoldLang::Python),
        ("scaf-ts", ScaffoldLang::Typescript),
    ] {
        let out = dir.path().join(name);
        scaffold_plugin(name, lang, &out).unwrap();
        assert!(out.join("plugin.toml").is_file());
    }

    // 2. Install Python scaffold directory into plugins_dir.
    let py_src = dir.path().join("scaf-py");
    let installed = install_plugin(&plugins_dir, py_src.to_str().unwrap(), None, None, false)
        .await
        .unwrap();
    assert_eq!(installed.manifest.name, "scaf-py");
    assert_eq!(discover_plugins(&plugins_dir).unwrap().len(), 1);

    // 3. Disable and re-enable.
    set_plugin_enabled(&plugins_dir, "scaf-py", false).unwrap();
    assert!(!discover_plugins(&plugins_dir).unwrap()[0].manifest.enabled);
    set_plugin_enabled(&plugins_dir, "scaf-py", true).unwrap();
    assert!(discover_plugins(&plugins_dir).unwrap()[0].manifest.enabled);

    // 4. Pack as .tar.gz, compute SHA-256, verify mismatch rejected and match succeeds.
    let tgz_path = dir.path().join("scaf-py.tar.gz");
    {
        let f = std::fs::File::create(&tgz_path).unwrap();
        let enc = flate2::write::GzEncoder::new(f, flate2::Compression::default());
        let mut tar = tar::Builder::new(enc);
        tar.append_dir_all("scaf-py", &py_src).unwrap();
        tar.finish().unwrap();
    }
    let good_sha = sha256_file(&tgz_path).unwrap();
    assert!(
        install_plugin(
            &plugins_dir,
            tgz_path.to_str().unwrap(),
            Some("from-tgz"),
            Some(&"0".repeat(64)),
            true,
        )
        .await
        .is_err()
    );
    let from_tgz = install_plugin(
        &plugins_dir,
        tgz_path.to_str().unwrap(),
        Some("from-tgz"),
        Some(&good_sha),
        true,
    )
    .await
    .unwrap();
    assert_eq!(from_tgz.manifest.name, "from-tgz");
    assert_eq!(discover_plugins(&plugins_dir).unwrap().len(), 2);

    // 5. Remove installed plugins.
    remove_plugin(&plugins_dir, "scaf-py").unwrap();
    remove_plugin(&plugins_dir, "from-tgz").unwrap();
    assert!(discover_plugins(&plugins_dir).unwrap().is_empty());
}

#[tokio::test]
async fn exec_plugin_supervises_python_qa_filter_end_to_end() {
    let py_cmd = ["python3", "python"].into_iter().find(|bin| {
        std::process::Command::new(bin)
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success())
    });
    let Some(py_cmd) = py_cmd else {
        eprintln!("skipping exec python test: python3/python not available");
        return;
    };

    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let plugin_dir = repo_root.join("plugins/examples/qa-filter-python");
    let shutdown = CancellationToken::new();

    let cfg = PluginConfig {
        name: "qa-filter".into(),
        kind: PluginKind::Exec,
        enabled: true,
        command: vec![py_cmd.into(), "plugin.py".into()],
        working_dir: Some(plugin_dir),
        hooks: vec![HOOK_INSTANCE_BEFORE_STORE.into(), HOOK_HTTP.into()],
        timeout_secs: 5,
        fail_open: false,
        config: serde_json::json!({ "blocked_modalities": ["OT"] }),
        headers: BTreeMap::new(),
        ..PluginConfig::default()
    };

    let registry = PluginRegistry::from_config_with_shutdown(
        std::slice::from_ref(&cfg),
        shutdown.clone(),
        Some("http://127.0.0.1:8080".into()),
    );

    // Wait briefly for child handshake and test before_store accept & reject.
    let accept = registry
        .evaluate_before_store(&BeforeStoreMeta {
            sop_instance_uid: Some("1.2.3".into()),
            series_instance_uid: None,
            study_instance_uid: None,
            sop_class_uid: None,
            transfer_syntax_uid: None,
            modality: Some("CT".into()),
            patient_id: Some("P1".into()),
            study_description: None,
            source: Some("stow".into()),
            calling_ae: None,
        })
        .await
        .unwrap();
    assert_eq!(accept, BeforeStoreDecision::Accept);

    let reject = registry
        .evaluate_before_store(&BeforeStoreMeta {
            sop_instance_uid: Some("1.2.4".into()),
            series_instance_uid: None,
            study_instance_uid: None,
            sop_class_uid: None,
            transfer_syntax_uid: None,
            modality: Some("OT".into()),
            patient_id: Some("P1".into()),
            study_description: None,
            source: Some("stow".into()),
            calling_ae: None,
        })
        .await
        .unwrap();
    assert!(matches!(
        reject,
        BeforeStoreDecision::Reject { status: 422, .. }
    ));

    let health = registry.health("qa-filter").await.unwrap();
    assert_eq!(health.kind, "exec");
    assert_eq!(health.status, "healthy");

    // Forwarded HTTP GET /stats works through the supervised loopback port.
    let req = Request::builder()
        .uri("/stats")
        .body(Body::empty())
        .unwrap();
    let resp = registry.handle_http("qa-filter", "stats", req).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value =
        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(body["stats"]["accepted"], 1);
    assert_eq!(body["stats"]["rejected"], 1);

    shutdown.cancel();
    tokio::time::sleep(Duration::from_millis(150)).await;
}

#[cfg(feature = "wasm-plugins")]
#[tokio::test]
async fn wasm_plugin_runs_compiled_modality_router_if_present() {
    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let wasm_path = std::env::var("SLICESTREAM_TEST_WASM_PLUGIN")
        .map(PathBuf::from)
        .unwrap_or_else(|_| {
            repo_root.join(
                "plugins/examples/modality-router-wasm/target/wasm32-wasip2/release/modality_router_wasm.wasm",
            )
        });
    if !wasm_path.is_file() {
        eprintln!(
            "skipping WASM component test: {} not built yet",
            wasm_path.display()
        );
        return;
    }

    let cfg = PluginConfig {
        name: "modality-router".into(),
        kind: PluginKind::Wasm,
        enabled: true,
        wasm_path: Some(wasm_path),
        hooks: vec![
            HOOK_INSTANCE_BEFORE_STORE.into(),
            HOOK_ROUTE_DECIDE.into(),
            HOOK_HTTP.into(),
        ],
        timeout_secs: 5,
        fail_open: false,
        max_memory_mb: 32,
        max_fuel: 25_000_000,
        config: serde_json::json!({
            "routes": { "CT": ["CT_ARCHIVE", "AI_NODE"] },
            "blocked_modalities": ["SC"]
        }),
        ..PluginConfig::default()
    };

    // Verify direct compilation first so any WASI/runtime mismatch prints its exact cause.
    let direct = slicestream_server::plugin_wasm::WasmPlugin::from_config(&cfg)
        .expect("compiled WASM plugin should load cleanly");
    let registry = PluginRegistry::new();
    registry
        .register_with_fail_open(Arc::new(direct), cfg.fail_open)
        .unwrap();
    assert_eq!(registry.len(), 1);

    let dests = registry
        .decide_routes(&RouteMeta {
            study_instance_uid: "1.2.3".into(),
            series_instance_uid: "1.2.3.4".into(),
            sop_instance_uid: "1.2.3.4.5".into(),
            modality: Some("CT".into()),
            patient_id: Some("P1".into()),
            source: Some("stow".into()),
        })
        .await
        .unwrap();
    assert_eq!(dests, vec!["CT_ARCHIVE", "AI_NODE"]);

    let rejected = registry
        .evaluate_before_store(&BeforeStoreMeta {
            sop_instance_uid: Some("1.2.3.4.6".into()),
            series_instance_uid: None,
            study_instance_uid: None,
            sop_class_uid: None,
            transfer_syntax_uid: None,
            modality: Some("SC".into()),
            patient_id: None,
            study_description: None,
            source: Some("stow".into()),
            calling_ae: None,
        })
        .await
        .unwrap();
    assert!(matches!(
        rejected,
        BeforeStoreDecision::Reject { status: 422, .. }
    ));

    let resp = registry
        .handle_http(
            "modality-router",
            "rules",
            Request::builder()
                .uri("/rules")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value =
        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(body["plugin"], "modality-router");
    assert_eq!(
        body["routes"]["CT"],
        serde_json::json!(["CT_ARCHIVE", "AI_NODE"])
    );
}
