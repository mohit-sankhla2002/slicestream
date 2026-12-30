//! Reference HTTP + WebSocket server for slicestream: series streaming,
//! DICOMweb (STOW-RS ingest, QIDO-RS search) and single-instance ingest.
#![forbid(unsafe_code)]
#![recursion_limit = "256"]

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::handler::HandlerWithoutStateExt;
use axum::http::{HeaderName, HeaderValue, Method, StatusCode, header};
use axum::middleware::Next;
use axum::routing::{any, delete, get, post};
use axum::serve::ListenerExt;
use slicestream_core::SchedulerConfig;
use slicestream_dimse::StoreScp;
use slicestream_store::Ingestor;
use tokio_util::sync::CancellationToken;
use tower_http::cors::{AllowOrigin, CorsLayer};
use tower_http::services::ServeDir;

pub mod anonymize;
pub mod archive_download;
pub mod archive_ingest;
pub mod archive_jobs;
pub mod audit;
pub mod auth;
pub mod catalog;
pub mod compression;
pub mod config;
pub mod dicomweb;
pub mod events;
pub mod frame_cache;
pub mod hosts;
pub mod linking;
pub mod metrics;
pub mod openapi;
pub mod plugin_cli;
pub mod plugin_exec;
pub mod plugin_manifest;
#[cfg(feature = "wasm-plugins")]
pub mod plugin_wasm;
pub mod plugins;
pub mod prod;
mod progressive;
pub mod prometheus;
pub mod routes;
pub mod routing;
pub mod sdks;
pub mod stow;
pub mod stream;
pub mod webhooks;

pub use catalog::SeriesCatalog;
use config::{Config, DicomwebConfig, Htj2kConfig, Htj2kMode, HttpConfig, RetentionConfig};

#[cfg(test)]
#[allow(dead_code)]
#[path = "../../slicestream-core/examples/make_phantom.rs"]
mod phantom;

pub struct AppState {
    pub catalog: Arc<SeriesCatalog>,
    pub ingestor: Arc<Ingestor>,
    pub scheduler: SchedulerConfig,
    pub http: HttpConfig,
    pub dicomweb: DicomwebConfig,
    pub htj2k: Htj2kConfig,
    /// `None` when `metrics_enabled = false`; the console routes are then
    /// not mounted.
    pub metrics: Option<Arc<metrics::Metrics>>,
    pub gauges: Arc<metrics::Gauges>,
    /// `None` when `[archives] enabled = false`; the archive routes are
    /// then not mounted.
    pub archives: Option<Arc<archive_jobs::ArchiveJobs>>,
    /// M6 production subsystems (auth, audit, frame cache, Prometheus).
    pub prod: Arc<prod::ProdState>,
}

/// Build the application router.
pub fn app(state: Arc<AppState>) -> Router {
    // Ingest bodies are streamed to disk; size is enforced by multer
    // (`max_request_bytes`) and the spool (`max_instance_bytes`).
    let mut ingest = Router::new()
        .route("/dicom-web/studies", post(stow::stow_all))
        .route("/dicom-web/studies/{study}", post(stow::stow_study))
        .route("/api/instances", post(stow::post_instance));
    if !state.dicomweb.enabled {
        // The DICOMweb GET routes are not mounted. Where STOW-RS or DELETE
        // shares their path, GET answers 404 like any absent route (not 405).
        ingest = ingest
            .route("/dicom-web/studies", get(not_found))
            .route("/dicom-web/studies/{study}", get(not_found))
            .route("/dicom-web/studies/{study}/series/{series}", get(not_found))
            .route(
                "/dicom-web/studies/{study}/series/{series}/instances/{instance}",
                get(not_found),
            );
    }
    let ingest = ingest.layer(DefaultBodyLimit::disable());

    // Copy-on-write study anonymization and tag modification: no CORS, keep
    // Axum's default JSON body limit.
    let study_transforms = Router::new()
        .route(
            "/api/studies/{study}/anonymize",
            post(anonymize::anonymize_study),
        )
        .route("/api/studies/{study}/modify", post(anonymize::modify_study));

    // Mutating deletion endpoints: never get CORS, merged before `read` so
    // shared paths keep read CORS + OPTIONS preflight while DELETE stays
    // strictly same-origin / server-to-server.
    let deletes = Router::new()
        .route("/api/studies/{uid}", delete(routes::delete_study))
        .route("/api/series/{uid}", delete(routes::delete_series))
        .route("/api/instances/{sop}", delete(routes::delete_instance))
        .route(
            "/dicom-web/studies/{study}",
            delete(routes::delete_dicomweb_study),
        )
        .route(
            "/dicom-web/studies/{study}/series/{series}",
            delete(routes::delete_dicomweb_series),
        )
        .route(
            "/dicom-web/studies/{study}/series/{series}/instances/{instance}",
            delete(routes::delete_dicomweb_instance),
        );

    // CORS only for the read API and only for configured origins. Ingest
    // routes and static files never get CORS, so cross-origin pages cannot
    // upload or read through them. (The demo viewer is same-origin.)
    let mut read = Router::new()
        .route("/api/series", get(routes::list_series))
        .route("/api/series/{uid}", get(routes::get_series))
        .route(
            "/api/series/{uid}/archive",
            get(archive_download::download_series_archive),
        )
        .route("/api/series/{uid}/frames/{index}", get(routes::get_frame))
        .route("/api/series/{uid}/stream", get(stream::stream_series))
        .route("/api/studies", get(routes::list_studies))
        .route("/api/studies/{uid}", get(routes::get_study))
        .route(
            "/api/studies/{uid}/archive",
            get(archive_download::download_study_archive),
        )
        .route("/api/events/studies", get(routes::study_events))
        .route("/api/events/ws", get(events::ws_events))
        .route("/api/events/history", get(events::get_events_history))
        .route("/api/sdks", get(sdks::list_sdks))
        .route("/api/sdks/{lang}/{file}", get(sdks::download_sdk_file))
        .route("/openapi.json", get(openapi::get_openapi));
    if state.dicomweb.enabled {
        read = read.merge(dicomweb::routes());
    }
    if let Some(cors) = cors_layer(&state.http.cors_allowed_origins) {
        read = read.layer(cors);
    }

    // Health probes: always mounted, no CORS.
    let health = Router::new()
        .route("/healthz", get(routes::healthz))
        .route("/readyz", get(routes::readyz));

    // Console routes reveal process and storage details: never any CORS.
    let mut console = Router::new();
    if state.metrics.is_some() {
        console = console
            .route("/api/metrics", get(routes::metrics_latest))
            .route("/api/metrics/history", get(routes::metrics_history))
            .route("/api/console/series", get(routes::console_series));
    }
    // Prometheus scrape endpoint: no CORS either.
    if state.prod.prometheus.enabled() {
        console = console.route("/metrics", get(prometheus::get_metrics));
    }

    // Archive uploads and job reports (which reveal patient names): no CORS.
    let mut archives = Router::new();
    if state.archives.is_some() {
        archives = archives
            .route("/api/archives", post(archive_jobs::post_archive))
            .route("/api/archives/{job}", get(archive_jobs::get_archive))
            .layer(DefaultBodyLimit::disable());
    }

    // Plugin listing, health, and HTTP forwarding routes: authenticated under `[auth]`, no CORS.
    let plugins = Router::new()
        .route("/api/plugins", get(plugins::list_plugins))
        .route("/api/plugins/{name}/health", get(plugins::plugin_health))
        .route("/api/plugins/{name}", any(plugins::forward_plugin_root))
        .route(
            "/api/plugins/{name}/{*path}",
            any(plugins::forward_plugin_http),
        );

    // Auto-routing jobs and on-demand DIMSE peer endpoints: no CORS.
    let routing_ops = Router::new()
        .route("/api/routing/jobs", get(routing::list_routing_jobs))
        .route("/api/peers/{ae_title}/echo", post(routing::peer_echo))
        .route("/api/peers/{ae_title}/store", post(routing::peer_store));

    // Every route, including static files, checks Host against DNS rebinding.
    let allowed = Arc::new(hosts::HostAllowList::from_config(&state.http));
    let gauges = Arc::clone(&state.gauges);
    let prom_state = Arc::clone(&state.prod);
    let auth_state = state.prod.auth.clone();
    let audit_log = state.prod.audit.clone();
    Router::new()
        // GET (QIDO-RS, read) and POST (STOW-RS, ingest) share
        // `/dicom-web/studies` and `/dicom-web/studies/{study}`. axum merges
        // them into one method router whose GET and POST keep their own
        // layers, and whose fallback (any other method, so also the CORS
        // preflight `OPTIONS`) comes from the router merged last. Merging
        // `read` last gives preflight the read CORS layer; POST never gets
        // CORS.
        .merge(ingest)
        .merge(study_transforms)
        .merge(deletes)
        .merge(read)
        .merge(health)
        .merge(console)
        .merge(archives)
        .merge(plugins)
        .merge(routing_ops)
        // Static files answer GET/HEAD only; any other method on a path no
        // route claims is 404, so an unmounted API route reads as absent.
        .fallback_service(
            ServeDir::new(state.http.resolved_web_dir())
                .call_fallback_on_method_not_allowed(true)
                .fallback(not_found.into_service()),
        )
        // Bearer auth runs inside audit so audit sees Principal / AuthFailure
        // in response extensions.
        .layer(axum::middleware::from_fn(move |req, next| {
            auth::auth_middleware(auth_state.clone(), req, next)
        }))
        .layer(axum::middleware::from_fn(move |req, next| {
            audit::http_audit(audit_log.clone(), req, next)
        }))
        .layer(axum::middleware::from_fn(move |req, next| {
            hosts::host_guard(Arc::clone(&allowed), req, next)
        }))
        // Prometheus HTTP metrics per matched route (a `Router::layer`, so
        // `MatchedPath` is set); also counts host-rejected requests.
        .layer(axum::middleware::from_fn(move |req, next| {
            prometheus::record_http(Arc::clone(&prom_state), req, next)
        }))
        // Outermost: counts every request until its response is returned.
        .layer(axum::middleware::from_fn(move |req, next: Next| {
            let gauges = Arc::clone(&gauges);
            async move {
                let _guard = metrics::GaugeGuard::enter(&gauges, metrics::Gauge::HttpInFlight);
                next.run(req).await
            }
        }))
        .with_state(state)
}

async fn not_found() -> StatusCode {
    StatusCode::NOT_FOUND
}

/// CORS for exactly `origins`; `None` when the list is empty.
fn cors_layer(origins: &[String]) -> Option<CorsLayer> {
    let origins: Vec<HeaderValue> = origins
        .iter()
        .filter_map(|o| match HeaderValue::from_str(o) {
            Ok(v) => Some(v),
            Err(_) => {
                tracing::warn!(origin = %o, "ignoring invalid cors_allowed_origins entry");
                None
            }
        })
        .collect();
    if origins.is_empty() {
        return None;
    }
    Some(
        CorsLayer::new()
            .allow_origin(AllowOrigin::list(origins))
            .allow_methods([Method::GET, Method::HEAD])
            // `Accept` with quoted parameters is not CORS-safelisted, so
            // DICOMweb clients send a preflight for it; `Range` is only
            // safelisted in its simplest forms, and not by every browser.
            .allow_headers([header::ACCEPT, header::RANGE])
            // `Content-Range` gives the size of a ranged HTJ2K frame.
            .expose_headers([
                HeaderName::from_static("x-slicestream-frame-info"),
                header::WARNING,
                header::CONTENT_RANGE,
                header::ACCEPT_RANGES,
            ]),
    )
}

/// How long open HTTP connections (including WebSocket streams) may run
/// after shutdown starts before they are dropped.
const HTTP_SHUTDOWN_GRACE: Duration = Duration::from_secs(30);

/// A started server. `task` finishes after `shutdown` is cancelled and both
/// listeners have stopped, or as soon as either fails.
pub struct Running {
    pub http_addr: SocketAddr,
    /// `None` when `[dimse] enabled = false`.
    pub dimse_addr: Option<SocketAddr>,
    pub task: tokio::task::JoinHandle<anyhow::Result<()>>,
}

/// Open (and lock) storage, bind HTTP and (if enabled) the DIMSE SCP, run
/// recovery, and serve both until `shutdown` is cancelled.
///
/// The listeners are bound before recovery so that a port conflict fails
/// before anything is deleted; nothing is accepted until recovery is done.
pub async fn start(config: Config, shutdown: CancellationToken) -> anyhow::Result<Running> {
    config.validate()?;
    let listener = tokio::net::TcpListener::bind(config.http.addr)
        .await
        .with_context(|| format!("binding HTTP on {}", config.http.addr))?;
    let http_addr = listener.local_addr()?;
    let api_base_url = if http_addr.ip().is_unspecified() {
        let host = if http_addr.is_ipv6() {
            "[::1]"
        } else {
            "127.0.0.1"
        };
        format!("http://{host}:{}", http_addr.port())
    } else {
        format!("http://{http_addr}")
    };

    // Built before any field of `config` is moved out, with the bound API base URL
    // and shutdown token so managed `exec` plugins terminate cleanly.
    let prod =
        prod::ProdState::from_config_with_shutdown(&config, shutdown.clone(), Some(api_base_url));
    let root = config.storage.root.clone();
    let ingestor = Ingestor::open(config.storage)
        .await
        .with_context(|| format!("opening storage at {}", root.display()))?;

    let dimse_cfg_for_routing = config.dimse.clone();
    let dimse_max = config
        .dimse
        .enabled
        .then_some(config.dimse.max_associations);
    let scp = if config.dimse.enabled {
        let addr = config.dimse.addr;
        let audit_for_dimse = prod.audit.clone();
        Some(
            StoreScp::bind(config.dimse, Arc::clone(&ingestor))
                .await
                .with_context(|| format!("binding DIMSE on {addr}"))?
                .with_audit_hook(Arc::new(move |ev| audit_for_dimse.record_dimse(ev))),
        )
    } else {
        None
    };
    let dimse_addr = scp.as_ref().map(StoreScp::local_addr);
    let dimse_active = scp.as_ref().map(StoreScp::active_associations);

    let report = ingestor.recover().await.context("storage recovery")?;
    tracing::info!(
        root = %root.display(),
        tmp_removed = report.tmp_removed,
        orphans_removed = report.orphans_removed,
        uploads_aborted = report.uploads_aborted,
        "storage ready"
    );

    // Instances stored before scanning existed are scanned in the
    // background; until then they are scanned when a request needs them.
    let backfill = tokio::spawn(backfill_metadata(
        Arc::clone(&ingestor),
        shutdown.clone(),
        BACKFILL_RETRY,
    ));
    // On-demand encodes (DICOMweb frames and the progressive stream) share
    // one limit, as many at once as the copy worker runs.
    ingestor.limit_on_demand_encodes(config.htj2k.worker_count());
    // `background` copies every eligible instance; `on-demand` only those
    // a request asked for; `off` none.
    let scope = match config.htj2k.mode {
        Htj2kMode::Background => Some(CopyScope::All),
        Htj2kMode::OnDemand => Some(CopyScope::Requested),
        Htj2kMode::Off => None,
    };
    let copier = scope.map(|scope| {
        tokio::spawn(copy_worker(
            Arc::clone(&ingestor),
            shutdown.clone(),
            COPY_RETRY,
            COPY_IDLE,
            config.htj2k.worker_count(),
            scope,
        ))
    });
    let stability = config.stability.enabled.then(|| {
        tokio::spawn(study_stability_worker(
            Arc::clone(&ingestor),
            shutdown.clone(),
            Duration::from_secs(config.stability.stable_age_secs),
            Duration::from_secs(config.stability.check_interval_secs),
        ))
    });
    let webhooks = (config.webhooks.enabled && !config.webhooks.endpoints.is_empty()).then(|| {
        webhooks::spawn_dispatcher_with_stats(
            Arc::clone(&ingestor),
            config.webhooks,
            shutdown.clone(),
            prod.prometheus.webhook_stats(),
        )
    });
    let event_bridge = prod
        .events
        .spawn_store_bridge(Arc::clone(&ingestor), shutdown.clone());
    let plugin_worker = prod
        .plugins
        .spawn_event_worker_with_bus(prod.events.clone(), shutdown.clone());
    let compressor = config.compression.enabled.then(|| {
        compression::spawn_worker(
            Arc::clone(&ingestor),
            prod.compression.clone(),
            shutdown.clone(),
        )
    });
    let retention_gc = tokio::spawn(retention_and_gc_worker(
        Arc::clone(&ingestor),
        config.retention,
        shutdown.clone(),
    ));
    let has_route_plugins = prod.plugins.has_hook(plugins::HOOK_ROUTE_DECIDE);
    let routing_worker = (config.routing.enabled
        && (!config.routing.rules.is_empty() || has_route_plugins))
        .then(|| {
            routing::spawn_dispatcher_with_plugins_and_events(
                Arc::clone(&ingestor),
                config.routing,
                dimse_cfg_for_routing,
                prod.plugins.clone(),
                prod.events.clone(),
                shutdown.clone(),
            )
        });
    if config.dicomweb.enabled && !config.auth.enabled && !http_addr.ip().is_loopback() {
        tracing::warn!(
            "DICOMweb read routes are unauthenticated: anyone who can reach {http_addr} can read patient data (see SECURITY.md)"
        );
    }

    let audit = prod.audit.clone();
    audit.application_activity(true);

    let catalog = SeriesCatalog::new(Arc::clone(&ingestor));
    catalog.spawn_invalidator();
    prod.frame_cache.spawn_invalidator(&ingestor);
    let pg_listener = ingestor.index().pg_pool().map(|_| {
        tokio::spawn(pg_event_listener(
            Arc::clone(&ingestor),
            Arc::clone(&catalog),
            prod.frame_cache.clone(),
            shutdown.clone(),
        ))
    });

    // With `addr` port 0, derive the default allowed hosts from the bound port.
    let mut http = config.http;
    http.addr = http_addr;
    let gauges = Arc::new(metrics::Gauges::default());
    let (metrics, sampler) = match http.metrics_enabled.then(|| {
        metrics::spawn_sampler(
            metrics::MetricsSources {
                ingestor: Arc::clone(&ingestor),
                gauges: Arc::clone(&gauges),
                dimse_active,
                dimse_max,
                http_addr,
                dimse_addr,
            },
            shutdown.clone(),
        )
    }) {
        Some((m, h)) => (Some(m), Some(h)),
        None => (None, None),
    };
    let archives = config.archives.enabled.then(|| {
        archive_jobs::ArchiveJobs::new_with_events(
            Arc::clone(&ingestor),
            config.archives.clone(),
            prod.events.clone(),
            shutdown.clone(),
        )
    });
    let jobs = archives.clone();
    let state = Arc::new(AppState {
        catalog,
        ingestor,
        scheduler: SchedulerConfig::default(),
        http,
        dicomweb: config.dicomweb,
        htj2k: config.htj2k,
        metrics,
        gauges,
        archives,
        prod,
    });
    let router = app(state);

    let token = shutdown.clone();
    let mut http = tokio::spawn(async move {
        axum::serve(
            no_delay(listener),
            router.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(token.cancelled_owned())
        .await
    });
    let mut dimse = scp.map(|scp| tokio::spawn(scp.run(shutdown.clone())));

    let task = tokio::spawn(async move {
        let mut http_result = None;
        let mut dimse_result = None;
        // Run until shutdown is requested or either server stops on its own.
        tokio::select! {
            r = &mut http => http_result = Some(joined("HTTP", r)),
            r = async { dimse.as_mut().expect("guarded").await }, if dimse.is_some() => {
                dimse_result = Some(joined("DIMSE", r));
            }
            _ = shutdown.cancelled() => {}
        }
        if !shutdown.is_cancelled() {
            tracing::error!("a server stopped unexpectedly; shutting down");
        }
        shutdown.cancel();

        // HTTP shutdown is graceful, but long-lived streams get a bounded grace.
        let http_result = match http_result {
            Some(r) => r,
            None => match tokio::time::timeout(HTTP_SHUTDOWN_GRACE, &mut http).await {
                Ok(r) => joined("HTTP", r),
                Err(_) => {
                    tracing::warn!("HTTP grace period over; dropping open connections");
                    http.abort();
                    Ok(())
                }
            },
        };
        // The SCP enforces its own grace period for in-flight associations.
        let dimse_result = match (dimse_result, dimse) {
            (Some(r), _) => r,
            (None, Some(t)) => joined("DIMSE", t.await),
            (None, None) => Ok(()),
        };
        // Running archive jobs stop at their next entry; queued ones abort.
        if let Some(jobs) = jobs {
            if !jobs.wait(HTTP_SHUTDOWN_GRACE).await {
                tracing::warn!("archive jobs still running after the grace period");
            }
            drop(jobs);
        }
        // Let the sampler, the backfill, the copy worker, and the stability
        // worker release the storage lock before reporting stopped. The
        // workers stop after their current batch or group; all are joined
        // under one grace.
        if let Some(h) = sampler {
            let _ = h.await;
        }
        let workers = async {
            let (
                backfill,
                copier,
                stability,
                webhooks,
                event_bridge,
                plugin_worker,
                compressor,
                routing_worker,
                pg_listener,
                retention_gc,
            ) = tokio::join!(
                backfill,
                async {
                    match copier {
                        Some(c) => c.await.map(Some),
                        None => Ok(None),
                    }
                },
                async {
                    match stability {
                        Some(s) => s.await.map(Some),
                        None => Ok(None),
                    }
                },
                async {
                    match webhooks {
                        Some(w) => w.await.map(Some),
                        None => Ok(None),
                    }
                },
                event_bridge,
                async {
                    match plugin_worker {
                        Some(p) => p.await.map(Some),
                        None => Ok(None),
                    }
                },
                async {
                    match compressor {
                        Some(c) => c.await.map(Some),
                        None => Ok(None),
                    }
                },
                async {
                    match routing_worker {
                        Some(r) => r.await.map(Some),
                        None => Ok(None),
                    }
                },
                async {
                    match pg_listener {
                        Some(p) => p.await.map(Some),
                        None => Ok(None),
                    }
                },
                retention_gc,
            );
            drop((
                backfill,
                copier,
                stability,
                webhooks,
                event_bridge,
                plugin_worker,
                compressor,
                routing_worker,
                pg_listener,
                retention_gc,
            ));
        };
        if tokio::time::timeout(HTTP_SHUTDOWN_GRACE, workers)
            .await
            .is_err()
        {
            tracing::warn!(
                "metadata backfill, HTJ2K copy, study stability, webhook, or compression worker still running after the grace period"
            );
        }
        audit.application_activity(false);
        if !audit.flush(Duration::from_secs(5)).await {
            tracing::warn!("audit log flush timed out during shutdown");
        }
        http_result.and(dimse_result)
    });

    Ok(Running {
        http_addr,
        dimse_addr,
        task,
    })
}

/// Unsent bytes the kernel queues per socket before a write waits
/// (`TCP_NOTSENT_LOWAT`), so a re-planned stream is not stuck behind a deep
/// socket buffer on a direct connection.
#[cfg(any(target_os = "linux", target_os = "android"))]
const NOTSENT_LOWAT: u32 = 131_072;

/// Set `TCP_NODELAY` on every accepted HTTP connection. Without it, a small
/// write that follows another one (the stream's first `series` message after
/// the 101 response) waits for the client's delayed ACK, about 40 ms on
/// Linux. Where `socket2` offers it (Linux, Android), also set
/// `TCP_NOTSENT_LOWAT`.
fn no_delay(
    listener: tokio::net::TcpListener,
) -> axum::serve::TapIo<tokio::net::TcpListener, fn(&mut tokio::net::TcpStream)> {
    listener.tap_io(|tcp| {
        if let Err(e) = tcp.set_nodelay(true) {
            tracing::debug!("cannot set TCP_NODELAY: {e}");
        }
        #[cfg(any(target_os = "linux", target_os = "android"))]
        if let Err(e) = socket2::SockRef::from(&*tcp).set_tcp_notsent_lowat(NOTSENT_LOWAT) {
            tracing::debug!("cannot set TCP_NOTSENT_LOWAT: {e}");
        }
    })
}

/// Instances scanned per backfill batch.
const BACKFILL_BATCH: i64 = 64;
/// How long the backfill waits after a failed batch before trying again.
const BACKFILL_RETRY: Duration = Duration::from_secs(5);

/// Scan instances stored before scanning existed (or at an older scan
/// version), batch by batch, until none are left or shutdown starts. The
/// next start continues where this one stopped. A failed batch (the index
/// cannot be read, or none of its rows could be recorded) is logged and
/// tried again after `retry`.
async fn backfill_metadata(ingestor: Arc<Ingestor>, shutdown: CancellationToken, retry: Duration) {
    let mut scanned = 0;
    while !shutdown.is_cancelled() {
        match ingestor.backfill_batch(BACKFILL_BATCH).await {
            Ok(0) => {
                tracing::info!(scanned, "metadata backfill done");
                return;
            }
            Ok(n) => {
                scanned += n;
                tracing::info!(scanned, "metadata backfill progress");
            }
            Err(e) => {
                tracing::warn!(
                    scanned,
                    "metadata backfill batch failed: {e}; retrying in {} s",
                    retry.as_secs_f32()
                );
                tokio::select! {
                    _ = tokio::time::sleep(retry) => {}
                    _ = shutdown.cancelled() => {}
                }
            }
        }
    }
    tracing::info!(scanned, "metadata backfill paused for shutdown");
}

/// Instances copied per worker batch.
const COPY_BATCH: i64 = 64;
/// How long the copy worker waits after a failed batch.
const COPY_RETRY: Duration = Duration::from_secs(5);
/// How long the copy worker waits when no instance needs a copy.
const COPY_IDLE: Duration = Duration::from_secs(10);

/// Which instances the copy worker copies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CopyScope {
    /// Every eligible instance, requested ones first.
    All,
    /// Only the instances a request asked for.
    Requested,
}

/// Make HTJ2K copies in batches until shutdown, `parallel` instances at a
/// time. A batch that wrote nothing waits `idle` (new instances may have
/// arrived) or until a request queues an instance; a failed batch waits
/// `retry`. Shutdown ends a batch after the group of instances in flight.
async fn copy_worker(
    ingestor: Arc<Ingestor>,
    shutdown: CancellationToken,
    retry: Duration,
    idle: Duration,
    parallel: usize,
    scope: CopyScope,
) {
    let mut copied = 0;
    while !shutdown.is_cancelled() {
        let stop = || shutdown.is_cancelled();
        let batch = match scope {
            CopyScope::All => ingestor.copy_batch(COPY_BATCH, parallel, stop).await,
            CopyScope::Requested => ingestor.copy_requested(COPY_BATCH, parallel, stop).await,
        };
        let (wait, wake_on_request) = match batch {
            Ok(0) => (idle, true),
            Ok(n) => {
                copied += n;
                // scripts/bench-slowlink.sh waits for this message and its
                // `copied` field; keep them in step with the script.
                tracing::info!(copied, "HTJ2K copy progress");
                continue;
            }
            Err(e) => {
                tracing::warn!(
                    copied,
                    "HTJ2K copy batch failed: {e}; retrying in {} s",
                    retry.as_secs_f32()
                );
                (retry, false)
            }
        };
        tokio::select! {
            _ = tokio::time::sleep(wait) => {}
            _ = ingestor.copy_request_waiting(), if wake_on_request => {}
            _ = shutdown.cancelled() => {}
        }
    }
    tracing::info!(copied, "HTJ2K copy worker stopped for shutdown");
}

/// Periodically sweeps the index for studies whose `updated_at` is at least
/// `stable_age` in the past and marks them stable, broadcasting each
/// transition.
async fn study_stability_worker(
    ingestor: Arc<Ingestor>,
    shutdown: CancellationToken,
    stable_age: Duration,
    check_interval: Duration,
) {
    while !shutdown.is_cancelled() {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = tokio::time::sleep(check_interval) => {}
        }
        loop {
            match ingestor.check_stable_studies(stable_age, 128).await {
                Ok(events) => {
                    if events.len() < 128 || shutdown.is_cancelled() {
                        break;
                    }
                }
                Err(e) => {
                    tracing::warn!(error = %e, "study stability check failed");
                    break;
                }
            }
        }
    }
}

/// Periodically enforces study retention policies (when `[retention] enabled = true`)
/// and garbage-collects expired blob tombstones from `deleted_blobs` (always, so
/// manual DELETE requests also reclaim storage safely after `gc_grace_secs`).
async fn retention_and_gc_worker(
    ingestor: Arc<Ingestor>,
    config: RetentionConfig,
    shutdown: CancellationToken,
) {
    let check_interval = Duration::from_secs(config.check_interval_secs.max(1));
    let grace = Duration::from_secs(config.gc_grace_secs);
    while !shutdown.is_cancelled() {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = tokio::time::sleep(check_interval) => {}
        }
        if shutdown.is_cancelled() {
            break;
        }
        run_retention_and_gc_once(&ingestor, &config, grace, &shutdown).await;
    }
}

async fn run_retention_and_gc_once(
    ingestor: &Ingestor,
    config: &RetentionConfig,
    grace: Duration,
    shutdown: &CancellationToken,
) {
    if config.enabled && (config.max_study_age_days.is_some() || config.max_storage_bytes.is_some())
    {
        let max_age = config
            .max_study_age_days
            .map(|days| Duration::from_secs(days.saturating_mul(86_400)));
        match ingestor
            .find_studies_for_retention(max_age, config.max_storage_bytes, 64)
            .await
        {
            Ok(candidates) => {
                for cand in candidates {
                    if shutdown.is_cancelled() {
                        break;
                    }
                    match ingestor.delete_study(&cand.study_instance_uid).await {
                        Ok(res) if !res.is_empty() => {
                            tracing::info!(
                                study = %cand.study_instance_uid,
                                updated_at = %cand.updated_at,
                                size_bytes = cand.size_bytes,
                                deleted_instances = res.deleted_instances,
                                "retention policy evicted study"
                            );
                        }
                        Ok(_) => {}
                        Err(e) => {
                            tracing::warn!(
                                study = %cand.study_instance_uid,
                                error = %e,
                                "retention policy failed to delete study"
                            );
                        }
                    }
                }
            }
            Err(e) => {
                tracing::warn!(error = %e, "retention candidate query failed");
            }
        }
    }

    // Drain reclaimable tombstones in batches until empty or cancelled.
    loop {
        if shutdown.is_cancelled() {
            break;
        }
        match ingestor.gc_deleted_blobs(grace, 256).await {
            Ok(report) => {
                if report.examined < 256 {
                    break;
                }
            }
            Err(e) => {
                tracing::warn!(error = %e, "deleted blob GC sweep failed");
                break;
            }
        }
    }
}

/// PostgreSQL `LISTEN/NOTIFY` channel shared across replicas.
const PG_EVENTS_CHANNEL: &str = "slicestream_events";

#[derive(Debug, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum PgClusterEvent {
    InstanceStored {
        #[serde(default)]
        origin: Option<String>,
        #[allow(dead_code)]
        study_uid: String,
        series_uid: String,
        sop_uid: String,
    },
    InstanceDeleted {
        #[serde(default)]
        origin: Option<String>,
        #[serde(default)]
        series_uid: Option<String>,
        #[serde(default)]
        sop_uid: Option<String>,
        #[serde(default)]
        series_uids: Vec<String>,
        #[serde(default)]
        sop_uids: Vec<String>,
    },
    SeriesDeleted {
        #[serde(default)]
        origin: Option<String>,
        #[serde(default)]
        series_uid: Option<String>,
        #[serde(default)]
        series_uids: Vec<String>,
        #[serde(default)]
        sop_uids: Vec<String>,
    },
    StudyDeleted {
        #[serde(default)]
        origin: Option<String>,
        #[serde(default)]
        series_uids: Vec<String>,
        #[serde(default)]
        sop_uids: Vec<String>,
    },
    StudyStable {
        #[serde(default)]
        origin: Option<String>,
        study_instance_uid: String,
        patient_id: String,
        #[serde(default)]
        patient_name: Option<String>,
        #[serde(default)]
        study_date: Option<String>,
        #[serde(default)]
        study_description: Option<String>,
        series_count: i64,
        instance_count: i64,
        stable_at: String,
    },
}

/// Listen for cross-replica PostgreSQL `LISTEN/NOTIFY` events until `shutdown`
/// is cancelled, invalidating local caches and forwarding remote study
/// stability events to local SSE listeners (without re-triggering webhooks).
async fn pg_event_listener(
    ingestor: Arc<Ingestor>,
    catalog: Arc<SeriesCatalog>,
    frame_cache: frame_cache::FrameCache,
    shutdown: CancellationToken,
) {
    tokio::select! {
        _ = shutdown.cancelled() => {}
        _ = ingestor.listen_pg_events(PG_EVENTS_CHANNEL, |payload| {
            let ingestor = Arc::clone(&ingestor);
            let catalog = Arc::clone(&catalog);
            let frame_cache = frame_cache.clone();
            async move {
                handle_pg_event(&ingestor, &catalog, &frame_cache, &payload).await;
            }
        }) => {}
    }
    tracing::debug!("PostgreSQL event listener stopped for shutdown");
}

async fn handle_pg_event(
    ingestor: &Ingestor,
    catalog: &SeriesCatalog,
    frame_cache: &frame_cache::FrameCache,
    payload: &str,
) {
    let event: PgClusterEvent = match serde_json::from_str(payload) {
        Ok(ev) => ev,
        Err(e) => {
            tracing::warn!(error = %e, "ignoring malformed pg_notify event");
            return;
        }
    };
    match event {
        PgClusterEvent::InstanceStored {
            origin,
            series_uid,
            sop_uid,
            ..
        } => {
            if origin.as_deref() == Some(ingestor.replica_id()) {
                return;
            }
            catalog.invalidate_series(&series_uid).await;
            frame_cache.invalidate_instance(&sop_uid);
            ingestor.bump_content_version();
            ingestor.broadcast_remote_change(series_uid);
        }
        PgClusterEvent::InstanceDeleted {
            origin,
            series_uid,
            sop_uid,
            mut series_uids,
            mut sop_uids,
        } => {
            if origin.as_deref() == Some(ingestor.replica_id()) {
                return;
            }
            if let Some(se) = series_uid
                && !series_uids.contains(&se)
            {
                series_uids.push(se);
            }
            if let Some(sop) = sop_uid
                && !sop_uids.contains(&sop)
            {
                sop_uids.push(sop);
            }
            invalidate_remote_deleted(ingestor, catalog, frame_cache, series_uids, sop_uids).await;
        }
        PgClusterEvent::SeriesDeleted {
            origin,
            series_uid,
            mut series_uids,
            sop_uids,
        } => {
            if origin.as_deref() == Some(ingestor.replica_id()) {
                return;
            }
            if let Some(se) = series_uid
                && !series_uids.contains(&se)
            {
                series_uids.push(se);
            }
            invalidate_remote_deleted(ingestor, catalog, frame_cache, series_uids, sop_uids).await;
        }
        PgClusterEvent::StudyDeleted {
            origin,
            series_uids,
            sop_uids,
        } => {
            if origin.as_deref() == Some(ingestor.replica_id()) {
                return;
            }
            invalidate_remote_deleted(ingestor, catalog, frame_cache, series_uids, sop_uids).await;
        }
        PgClusterEvent::StudyStable {
            origin,
            study_instance_uid,
            patient_id,
            patient_name,
            study_date,
            study_description,
            series_count,
            instance_count,
            stable_at,
        } => {
            if origin.as_deref() == Some(ingestor.replica_id()) {
                return;
            }
            ingestor.broadcast_remote_stable(slicestream_store::StudyStableEvent {
                study_instance_uid,
                patient_id,
                patient_name,
                study_date,
                study_description,
                series_count,
                instance_count,
                stable_at,
            });
        }
    }
}

async fn invalidate_remote_deleted(
    ingestor: &Ingestor,
    catalog: &SeriesCatalog,
    frame_cache: &frame_cache::FrameCache,
    series_uids: Vec<String>,
    sop_uids: Vec<String>,
) {
    if series_uids.is_empty() {
        catalog.invalidate_all().await;
    } else {
        for se in &series_uids {
            catalog.invalidate_series(se).await;
        }
    }
    for sop in &sop_uids {
        frame_cache.invalidate_instance(sop);
    }
    ingestor.bump_content_version();
    for se in series_uids {
        ingestor.broadcast_remote_change(se);
    }
}

/// Flatten a server task's join result.
fn joined<E>(name: &str, r: Result<Result<(), E>, tokio::task::JoinError>) -> anyhow::Result<()>
where
    E: std::error::Error + Send + Sync + 'static,
{
    match r {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(anyhow::Error::new(e).context(format!("{name} server failed"))),
        Err(e) => Err(anyhow::Error::new(e).context(format!("{name} server task panicked"))),
    }
}

/// Sub-directories and regular files of `dir`. Symlinks to files are
/// followed; symlinks to directories are not, so recursion cannot loop.
/// An unreadable directory or entry is logged and passed to `on_error`
/// (path, reason); the rest of the directory is still listed.
pub(crate) async fn list_dir(
    dir: &Path,
    on_error: &mut dyn FnMut(&Path, String),
) -> (Vec<PathBuf>, Vec<PathBuf>) {
    let (mut dirs, mut files) = (Vec::new(), Vec::new());
    let mut rd = match tokio::fs::read_dir(dir).await {
        Ok(rd) => rd,
        Err(e) => {
            tracing::warn!(dir = %dir.display(), "cannot read directory: {e}");
            on_error(dir, format!("cannot read directory: {e}"));
            return (dirs, files);
        }
    };
    loop {
        let e = match rd.next_entry().await {
            Ok(Some(e)) => e,
            Ok(None) => break,
            Err(e) => {
                // A failed readdir step does not advance; stop rather than spin.
                tracing::warn!(dir = %dir.display(), "cannot list directory: {e}");
                on_error(dir, format!("cannot list directory: {e}"));
                break;
            }
        };
        let path = e.path();
        let ft = match e.file_type().await {
            Ok(ft) => ft,
            Err(err) => {
                tracing::warn!(path = %path.display(), "cannot stat entry: {err}");
                on_error(&path, format!("cannot stat entry: {err}"));
                continue;
            }
        };
        if ft.is_dir() {
            dirs.push(path);
        } else if ft.is_file()
            || (ft.is_symlink() && tokio::fs::metadata(&path).await.is_ok_and(|m| m.is_file()))
        {
            files.push(path);
        }
    }
    (dirs, files)
}

#[cfg(test)]
mod tests {
    use axum::serve::Listener;

    use super::*;

    #[tokio::test]
    async fn accepted_connections_have_tcp_nodelay() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut listener = no_delay(listener);
        let client = tokio::spawn(tokio::net::TcpStream::connect(addr));
        let (io, _) = listener.accept().await;
        assert!(
            io.nodelay().unwrap(),
            "TCP_NODELAY is off on an accepted connection"
        );
        #[cfg(any(target_os = "linux", target_os = "android"))]
        assert_eq!(
            socket2::SockRef::from(&io).tcp_notsent_lowat().unwrap(),
            NOTSENT_LOWAT
        );
        client.await.unwrap().unwrap();
    }

    /// Shutdown mid-batch stops the worker promptly and releases the store.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn worker_stops_mid_batch_and_releases_store() {
        let dir = tempfile::tempdir().unwrap();
        let ingestor = unscanned_store(dir.path(), 8).await;
        ingestor.backfill_batch(10).await.unwrap();
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(copy_worker(
            Arc::clone(&ingestor),
            shutdown.clone(),
            Duration::from_secs(3600),
            Duration::from_secs(3600),
            1,
            CopyScope::All,
        ));
        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("the worker stops promptly")
            .unwrap();
        drop(ingestor);
        Ingestor::open(slicestream_store::StorageConfig {
            root: dir.path().join("store"),
            ..slicestream_store::StorageConfig::default()
        })
        .await
        .expect("the storage lock is released");
    }

    /// The worker copies every eligible phantom instance.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn worker_makes_copies_in_background() {
        let dir = tempfile::tempdir().unwrap();
        let ingestor = unscanned_store(dir.path(), 2).await;
        // Only scanned instances are candidates.
        ingestor.backfill_batch(10).await.unwrap();
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(copy_worker(
            Arc::clone(&ingestor),
            shutdown.clone(),
            Duration::from_millis(50),
            Duration::from_millis(50),
            2,
            CopyScope::All,
        ));
        let uid = ingestor.index().list_series().await.unwrap()[0]
            .series_instance_uid
            .clone();
        let rows = ingestor.index().series_slices(&uid).await.unwrap();
        assert_eq!(rows.len(), 2);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        for r in &rows {
            while ingestor.copy_frames(r.id, &r.blob).await.unwrap().is_none() {
                assert!(tokio::time::Instant::now() < deadline, "no copy in 10 s");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("shutdown stops the worker")
            .unwrap();
    }

    async fn unscanned_store(dir: &Path, n: usize) -> Arc<Ingestor> {
        let src = dir.join("src");
        phantom::write_phantom(&src, n, 16).unwrap();
        let root = dir.join("store");
        let ingestor = Ingestor::open(slicestream_store::StorageConfig {
            root: root.clone(),
            ..slicestream_store::StorageConfig::default()
        })
        .await
        .unwrap();
        for i in 1..=n {
            ingestor
                .import_file(&src.join(format!("IM{i:05}.dcm")))
                .await
                .unwrap();
        }
        let pool = index_pool(&root).await;
        for q in [
            "DELETE FROM instance_data",
            "UPDATE instances SET scan_version = 0",
        ] {
            sqlx::query(q).execute(&pool).await.unwrap();
        }
        ingestor
    }

    async fn index_pool(root: &Path) -> sqlx::SqlitePool {
        sqlx::SqlitePool::connect_with(
            sqlx::sqlite::SqliteConnectOptions::new().filename(root.join("index.sqlite")),
        )
        .await
        .unwrap()
    }

    /// A failing batch is retried after the delay until it succeeds; the
    /// backfill does not give up until the next start.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn backfill_retries_after_failed_batch() {
        let dir = tempfile::tempdir().unwrap();
        let ingestor = unscanned_store(dir.path(), 2).await;
        let pool = index_pool(&dir.path().join("store")).await;
        // Every write to `instances` fails, as with a locked database.
        sqlx::query(
            "CREATE TRIGGER no_writes BEFORE UPDATE ON instances
             BEGIN SELECT RAISE(ABORT, 'injected'); END",
        )
        .execute(&pool)
        .await
        .unwrap();
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(backfill_metadata(
            Arc::clone(&ingestor),
            shutdown.clone(),
            Duration::from_millis(50),
        ));
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!task.is_finished(), "the backfill gave up");
        assert_eq!(ingestor.index().unscanned(10).await.unwrap().len(), 2);

        sqlx::query("DROP TRIGGER no_writes")
            .execute(&pool)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .expect("the backfill finishes once writes work")
            .unwrap();
        assert!(ingestor.index().unscanned(10).await.unwrap().is_empty());
    }

    /// Shutdown stops a backfill that is waiting to retry.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn backfill_retry_stops_on_shutdown() {
        let dir = tempfile::tempdir().unwrap();
        let ingestor = unscanned_store(dir.path(), 1).await;
        let pool = index_pool(&dir.path().join("store")).await;
        sqlx::query(
            "CREATE TRIGGER no_writes BEFORE UPDATE ON instances
             BEGIN SELECT RAISE(ABORT, 'injected'); END",
        )
        .execute(&pool)
        .await
        .unwrap();
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(backfill_metadata(
            Arc::clone(&ingestor),
            shutdown.clone(),
            Duration::from_secs(3600),
        ));
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!task.is_finished(), "the backfill gave up");
        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("shutdown ends the wait")
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn study_stability_worker_marks_and_stops_on_shutdown() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        phantom::write_phantom(&src, 1, 16).unwrap();
        let ingestor = Ingestor::open(slicestream_store::StorageConfig {
            root: dir.path().join("store"),
            ..slicestream_store::StorageConfig::default()
        })
        .await
        .unwrap();
        ingestor
            .import_file(&src.join("IM00001.dcm"))
            .await
            .unwrap();

        let mut rx = ingestor.subscribe_stable();
        let shutdown = CancellationToken::new();
        let worker = tokio::spawn(study_stability_worker(
            Arc::clone(&ingestor),
            shutdown.clone(),
            Duration::from_millis(10),
            Duration::from_millis(20),
        ));

        let ev = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("stability worker emitted event")
            .unwrap();
        let status = ingestor
            .index()
            .study_status(&ev.study_instance_uid)
            .await
            .unwrap()
            .unwrap();
        assert!(status.stable);

        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(5), worker)
            .await
            .expect("stability worker stops on shutdown")
            .unwrap();
    }

    #[tokio::test]
    async fn handle_pg_event_invalidates_caches_and_forwards_remote_stable_without_webhooks() {
        let dir = tempfile::tempdir().unwrap();
        let ingestor = Ingestor::open(slicestream_store::StorageConfig {
            root: dir.path().join("store"),
            ..slicestream_store::StorageConfig::default()
        })
        .await
        .unwrap();
        let catalog = SeriesCatalog::new(Arc::clone(&ingestor));
        let frame_cache = frame_cache::FrameCache::with_max_bytes(1 << 20);

        let key = frame_cache::FrameKey::new([1u8; 32], 0, frame_cache::FrameVariant::Stored);
        assert!(frame_cache.insert(
            key.clone(),
            Some("1.2.3.4.5"),
            axum::body::Bytes::from_static(b"px")
        ));

        let mut remote_changes = ingestor.subscribe_remote_changes();
        let mut sse_stable = ingestor.subscribe_stable();
        let mut webhook_stable = ingestor.subscribe_local_stable();

        // Self-echoed instance_stored is ignored.
        let self_payload = serde_json::json!({
            "kind": "instance_stored",
            "origin": ingestor.replica_id(),
            "study_uid": "1.2.3",
            "series_uid": "1.2.3.4",
            "sop_uid": "1.2.3.4.5",
        })
        .to_string();
        handle_pg_event(&ingestor, &catalog, &frame_cache, &self_payload).await;
        assert!(
            frame_cache.get(&key).is_some(),
            "self-echo must not invalidate"
        );
        assert!(remote_changes.try_recv().is_err());

        // Remote instance_stored invalidates frame_cache and broadcasts remote change.
        let remote_payload = serde_json::json!({
            "kind": "instance_stored",
            "origin": "other-replica",
            "study_uid": "1.2.3",
            "series_uid": "1.2.3.4",
            "sop_uid": "1.2.3.4.5",
        })
        .to_string();
        handle_pg_event(&ingestor, &catalog, &frame_cache, &remote_payload).await;
        assert!(
            frame_cache.get(&key).is_none(),
            "remote event must invalidate frame cache"
        );
        assert_eq!(remote_changes.try_recv().unwrap(), "1.2.3.4");

        // Remote study_stable reaches SSE subscribers, NOT local webhook subscribers.
        let stable_payload = serde_json::json!({
            "kind": "study_stable",
            "origin": "other-replica",
            "study_instance_uid": "1.2.3",
            "patient_id": "P1",
            "patient_name": "Doe^Jane",
            "study_date": "20260101",
            "study_description": "CT",
            "series_count": 1,
            "instance_count": 3,
            "stable_at": "2026-01-01T00:00:00Z",
        })
        .to_string();
        handle_pg_event(&ingestor, &catalog, &frame_cache, &stable_payload).await;
        let ev = sse_stable
            .try_recv()
            .expect("SSE receives remote study_stable");
        assert_eq!(ev.study_instance_uid, "1.2.3");
        assert_eq!(ev.instance_count, 3);
        assert!(
            webhook_stable.try_recv().is_err(),
            "local webhook channel must not receive remote study_stable echoes"
        );

        // Remote study_deleted invalidates frame_cache, bumps content_version,
        // and broadcasts remote series changes.
        let key2 = frame_cache::FrameKey::new([2u8; 32], 0, frame_cache::FrameVariant::Stored);
        assert!(frame_cache.insert(
            key2.clone(),
            Some("1.2.3.4.9"),
            axum::body::Bytes::from_static(b"px2")
        ));
        let v_before = ingestor.content_version();
        let del_payload = serde_json::json!({
            "kind": "study_deleted",
            "origin": "other-replica",
            "study_uid": "1.2.3",
            "series_uids": ["1.2.3.4"],
            "sop_uids": ["1.2.3.4.9"],
        })
        .to_string();
        handle_pg_event(&ingestor, &catalog, &frame_cache, &del_payload).await;
        assert!(frame_cache.get(&key2).is_none());
        assert!(ingestor.content_version() > v_before);
        assert_eq!(remote_changes.try_recv().unwrap(), "1.2.3.4");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn retention_worker_evicts_expired_study_and_reclaims_blobs() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        phantom::write_phantom(&src, 1, 16).unwrap();
        let ingestor = Ingestor::open(slicestream_store::StorageConfig {
            root: dir.path().join("store"),
            ..slicestream_store::StorageConfig::default()
        })
        .await
        .unwrap();
        let stored = ingestor
            .import_file(&src.join("IM00001.dcm"))
            .await
            .unwrap();

        // Backdate study to 2020 so max_study_age_days = 1 evicts it.
        let pool = index_pool(&dir.path().join("store")).await;
        sqlx::query("UPDATE studies SET updated_at = '2020-01-01T00:00:00.000Z'")
            .execute(&pool)
            .await
            .unwrap();

        let cfg = RetentionConfig {
            enabled: true,
            max_study_age_days: Some(1),
            max_storage_bytes: None,
            check_interval_secs: 1,
            gc_grace_secs: 0,
        };
        let shutdown = CancellationToken::new();
        run_retention_and_gc_once(&ingestor, &cfg, Duration::ZERO, &shutdown).await;

        assert!(
            ingestor
                .index()
                .study_status(&stored.study_instance_uid)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            !ingestor
                .blobs()
                .path_of(&stored.blob, slicestream_store::BlobKind::Dicom)
                .exists()
        );
    }
}
