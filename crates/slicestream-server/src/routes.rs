//! Plain HTTP endpoints: series listing, single-frame fetch, study stability,
//! and metrics console routes.

use std::convert::Infallible;
use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use futures_util::{Stream, stream};
use serde::Deserialize;
use slicestream_store::{DeleteResult, Scope};
use tokio::sync::broadcast::error::RecvError;

use crate::AppState;

pub async fn list_series(State(state): State<Arc<AppState>>) -> Response {
    match state.catalog.list().await {
        Ok(list) => Json(list).into_response(),
        Err(e) => internal_error(&e),
    }
}

pub async fn get_series(State(state): State<Arc<AppState>>, Path(uid): Path<String>) -> Response {
    match state.catalog.get(&uid).await {
        Ok(Some(s)) => Json(s.summary()).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => internal_error(&e),
    }
}

fn no_store(mut res: Response) -> Response {
    res.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    res
}

/// `GET /healthz`: liveness probe; returns `200 OK` with `{"status":"ok"}`.
pub async fn healthz() -> impl IntoResponse {
    no_store(Json(serde_json::json!({ "status": "ok" })).into_response())
}

/// `GET /readyz`: readiness probe checking that the SQLite index is queryable.
/// Returns `200 OK` with `{"status":"ready"}` on success or `503 Service Unavailable`
/// with `{"status":"unavailable"}` on error.
pub async fn readyz(State(state): State<Arc<AppState>>) -> Response {
    match state.ingestor.index().list_studies(None, 1, 0).await {
        Ok(_) => no_store(Json(serde_json::json!({ "status": "ready" })).into_response()),
        Err(e) => {
            tracing::warn!("readiness check failed: {e:#}");
            no_store(
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(serde_json::json!({ "status": "unavailable" })),
                )
                    .into_response(),
            )
        }
    }
}

/// `GET /api/metrics`: the latest sample, 503 until the first one exists.
pub async fn metrics_latest(State(state): State<Arc<AppState>>) -> Response {
    let res = match state.metrics.as_ref().and_then(|m| m.latest()) {
        Some(snap) => Json(snap).into_response(),
        None => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    };
    no_store(res)
}

/// `GET /api/metrics/history`: up to 300 samples, oldest first.
pub async fn metrics_history(State(state): State<Arc<AppState>>) -> Response {
    let history = state
        .metrics
        .as_ref()
        .map(|m| m.history())
        .unwrap_or_default();
    no_store(Json(history).into_response())
}

/// `GET /api/console/series`: every series with study and patient context.
pub async fn console_series(State(state): State<Arc<AppState>>) -> Response {
    match state.ingestor.index().console_series().await {
        Ok(rows) => no_store(Json(rows).into_response()),
        Err(e) => internal_error(&anyhow::Error::new(e)),
    }
}

/// Log the cause and return a bare 500 (index errors are not for clients).
pub(crate) fn internal_error(e: &anyhow::Error) -> Response {
    tracing::error!("catalog error: {e:#}");
    StatusCode::INTERNAL_SERVER_ERROR.into_response()
}

/// Fetch one frame over plain HTTP (fallback for clients without WebSocket,
/// and handy for curl). Frame metadata goes in the `x-slicestream-frame-info` header.
pub async fn get_frame(
    State(state): State<Arc<AppState>>,
    Path((uid, index)): Path<(String, usize)>,
) -> Response {
    let series = match state.catalog.get(&uid).await {
        Ok(Some(s)) => s,
        Ok(None) => return StatusCode::NOT_FOUND.into_response(),
        Err(e) => return internal_error(&e),
    };
    let frame = match crate::frame_cache::read_frame_cached(&state, &series, index).await {
        Ok(f) => f,
        Err(slicestream_core::Error::SliceOutOfRange { .. }) => {
            return StatusCode::NOT_FOUND.into_response();
        }
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    };
    let info = serde_json::to_string(&frame.info).unwrap_or_default();
    let mut res = frame.data.into_response();
    let headers = res.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    if let Ok(v) = HeaderValue::from_str(&info) {
        headers.insert("x-slicestream-frame-info", v);
    }
    res
}

/// Query parameters for `GET /api/studies`.
#[derive(Debug, Deserialize)]
pub struct StudiesQuery {
    pub stable: Option<bool>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

/// `GET /api/studies`: list studies with stability status and aggregates.
pub async fn list_studies(
    State(state): State<Arc<AppState>>,
    Query(q): Query<StudiesQuery>,
) -> Response {
    let limit = q.limit.unwrap_or(100).clamp(1, 1000);
    let offset = q.offset.unwrap_or(0).max(0);
    match state
        .ingestor
        .index()
        .list_studies(q.stable, limit, offset)
        .await
    {
        Ok(rows) => Json(rows).into_response(),
        Err(e) => internal_error(&anyhow::Error::new(e)),
    }
}

/// `GET /api/studies/{uid}`: stability status and aggregates for one study.
pub async fn get_study(State(state): State<Arc<AppState>>, Path(uid): Path<String>) -> Response {
    match state.ingestor.index().study_status(&uid).await {
        Ok(Some(row)) => Json(row).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => internal_error(&anyhow::Error::new(e)),
    }
}

async fn finish_delete_response(
    state: &AppState,
    res: Result<DeleteResult, slicestream_store::IngestError>,
) -> Response {
    match res {
        Ok(r) if r.is_empty() => StatusCode::NOT_FOUND.into_response(),
        Ok(r) => {
            for series_uid in &r.series_uids {
                state.catalog.invalidate_series(series_uid).await;
            }
            for sop_uid in &r.sop_uids {
                state.prod.frame_cache.invalidate_instance(sop_uid);
            }
            no_store(Json(r).into_response())
        }
        Err(e) => internal_error(&anyhow::Error::new(e)),
    }
}

/// `DELETE /api/studies/{uid}`: delete a study and enqueue its blobs for GC.
pub async fn delete_study(
    State(state): State<Arc<AppState>>,
    Path(uid): Path<String>,
    headers: HeaderMap,
) -> Response {
    if !crate::stow::authorized(&state.http, &headers) {
        return crate::stow::unauthorized();
    }
    let res = state.ingestor.delete_study(&uid).await;
    finish_delete_response(&state, res).await
}

/// `DELETE /api/series/{uid}`: delete a series and enqueue its blobs for GC.
pub async fn delete_series(
    State(state): State<Arc<AppState>>,
    Path(uid): Path<String>,
    headers: HeaderMap,
) -> Response {
    if !crate::stow::authorized(&state.http, &headers) {
        return crate::stow::unauthorized();
    }
    let res = state.ingestor.delete_series(&uid).await;
    finish_delete_response(&state, res).await
}

/// `DELETE /api/instances/{sop}`: delete an instance and enqueue its blobs for GC.
pub async fn delete_instance(
    State(state): State<Arc<AppState>>,
    Path(sop): Path<String>,
    headers: HeaderMap,
) -> Response {
    if !crate::stow::authorized(&state.http, &headers) {
        return crate::stow::unauthorized();
    }
    let res = state.ingestor.delete_instance(&sop).await;
    finish_delete_response(&state, res).await
}

/// `DELETE /dicom-web/studies/{study}`: delete a study via DICOMweb.
pub async fn delete_dicomweb_study(
    State(state): State<Arc<AppState>>,
    Path(study): Path<String>,
    headers: HeaderMap,
) -> Response {
    if !crate::stow::authorized(&state.http, &headers) {
        return crate::stow::unauthorized();
    }
    let res = state.ingestor.delete_scope(&Scope::Study(study)).await;
    finish_delete_response(&state, res).await
}

/// `DELETE /dicom-web/studies/{study}/series/{series}`: delete a series via DICOMweb.
pub async fn delete_dicomweb_series(
    State(state): State<Arc<AppState>>,
    Path((study, series)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    if !crate::stow::authorized(&state.http, &headers) {
        return crate::stow::unauthorized();
    }
    let res = state
        .ingestor
        .delete_scope(&Scope::Series(study, series))
        .await;
    finish_delete_response(&state, res).await
}

/// `DELETE /dicom-web/studies/{study}/series/{series}/instances/{instance}`: delete an instance via DICOMweb.
pub async fn delete_dicomweb_instance(
    State(state): State<Arc<AppState>>,
    Path((study, series, instance)): Path<(String, String, String)>,
    headers: HeaderMap,
) -> Response {
    if !crate::stow::authorized(&state.http, &headers) {
        return crate::stow::unauthorized();
    }
    let res = state
        .ingestor
        .delete_scope(&Scope::Instance(study, series, instance))
        .await;
    finish_delete_response(&state, res).await
}

/// `GET /api/events/studies`: Server-Sent Events stream of study stability transitions.
pub async fn study_events(
    State(state): State<Arc<AppState>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = state.ingestor.subscribe_stable();
    let stream = stream::unfold(rx, |mut rx| async move {
        loop {
            match rx.recv().await {
                Ok(ev) => match Event::default().event("study_stable").json_data(&ev) {
                    Ok(event) => return Some((Ok(event), rx)),
                    Err(e) => {
                        tracing::warn!(error = %e, "failed to serialize study_stable SSE event");
                        continue;
                    }
                },
                Err(RecvError::Lagged(n)) => {
                    let event = Event::default().comment(format!("lagged {n} events"));
                    return Some((Ok(event), rx));
                }
                Err(RecvError::Closed) => return None,
            }
        }
    });
    Sse::new(stream).keep_alive(KeepAlive::default())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use axum::body::Body;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use slicestream_core::SchedulerConfig;
    use slicestream_store::{Ingestor, StorageConfig};
    use tower::ServiceExt;

    use crate::config::{DicomwebConfig, Htj2kConfig, HttpConfig};
    use crate::{SeriesCatalog, app, metrics, phantom};

    use super::*;

    async fn test_state(dir: &std::path::Path) -> Arc<AppState> {
        let ingestor = Ingestor::open(StorageConfig {
            root: dir.join("store"),
            ..StorageConfig::default()
        })
        .await
        .unwrap();
        let catalog = SeriesCatalog::new(Arc::clone(&ingestor));
        Arc::new(AppState {
            catalog,
            ingestor,
            scheduler: SchedulerConfig::default(),
            http: HttpConfig::default(),
            dicomweb: DicomwebConfig::default(),
            htj2k: Htj2kConfig::default(),
            metrics: None,
            gauges: Arc::new(metrics::Gauges::default()),
            archives: None,
            prod: Default::default(),
        })
    }

    #[tokio::test]
    async fn studies_endpoints_and_sse_events() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        phantom::write_phantom(&src, 1, 16).unwrap();

        let state = test_state(dir.path()).await;
        state
            .ingestor
            .import_file(&src.join("IM00001.dcm"))
            .await
            .unwrap();

        let router = app(Arc::clone(&state));

        // List all studies (1 unstable).
        let res = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/studies")
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = res.into_body().collect().await.unwrap().to_bytes();
        let studies: Vec<serde_json::Value> = serde_json::from_slice(&body).unwrap();
        assert_eq!(studies.len(), 1);
        let study_uid = studies[0]["study_uid"].as_str().unwrap().to_string();
        assert_eq!(studies[0]["stable"], false);

        // Filter stable=true -> empty.
        let res = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/studies?stable=true&limit=10&offset=0")
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = res.into_body().collect().await.unwrap().to_bytes();
        let stable_list: Vec<serde_json::Value> = serde_json::from_slice(&body).unwrap();
        assert!(stable_list.is_empty());

        // Get single study: found vs missing.
        let res = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/api/studies/{study_uid}"))
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = res.into_body().collect().await.unwrap().to_bytes();
        let single: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(single["study_uid"], study_uid);
        assert_eq!(single["stable"], false);

        let missing = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/studies/1.2.3.4.99999")
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);

        // Subscribe to SSE before stabilizing the study.
        let sse_res = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/events/studies")
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(sse_res.status(), StatusCode::OK);

        tokio::time::sleep(Duration::from_millis(20)).await;
        let marked = state
            .ingestor
            .check_stable_studies(Duration::from_millis(1), 10)
            .await
            .unwrap();
        assert_eq!(marked.len(), 1);

        let mut sse_body = sse_res.into_body();
        let frame = tokio::time::timeout(Duration::from_secs(2), sse_body.frame())
            .await
            .expect("SSE event arrived")
            .unwrap()
            .unwrap();
        let text = std::str::from_utf8(frame.data_ref().unwrap()).unwrap();
        assert!(text.contains("event: study_stable"), "{text}");
        assert!(text.contains(&study_uid), "{text}");

        // Verify study now appears under stable=true.
        let res = router
            .oneshot(
                Request::builder()
                    .uri("/api/studies?stable=true")
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = res.into_body().collect().await.unwrap().to_bytes();
        let stable_list: Vec<serde_json::Value> = serde_json::from_slice(&body).unwrap();
        assert_eq!(stable_list.len(), 1);
        assert_eq!(stable_list[0]["study_uid"], study_uid);
        assert_eq!(stable_list[0]["stable"], true);
    }

    #[tokio::test]
    async fn healthz_and_readyz_return_json_200() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state(dir.path()).await;
        let router = app(state);

        let res = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/healthz")
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = res.into_body().collect().await.unwrap().to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json, serde_json::json!({ "status": "ok" }));

        let res = router
            .oneshot(
                Request::builder()
                    .uri("/readyz")
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = res.into_body().collect().await.unwrap().to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json, serde_json::json!({ "status": "ready" }));
    }

    #[tokio::test]
    async fn delete_rest_and_dicomweb_routes_and_stow_token() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        phantom::write_phantom(&src, 3, 16).unwrap();

        let ingestor = Ingestor::open(StorageConfig {
            root: dir.path().join("store"),
            ..StorageConfig::default()
        })
        .await
        .unwrap();
        let mut stored = Vec::new();
        for i in 1..=3 {
            stored.push(
                ingestor
                    .import_file(&src.join(format!("IM{i:05}.dcm")))
                    .await
                    .unwrap(),
            );
        }
        let study_uid = stored[0].study_instance_uid.clone();
        let series_uid = stored[0].series_instance_uid.clone();

        let catalog = SeriesCatalog::new(Arc::clone(&ingestor));
        // Warm catalog cache so we verify synchronous invalidation on DELETE.
        assert!(catalog.get(&series_uid).await.unwrap().is_some());

        let state = Arc::new(AppState {
            catalog,
            ingestor: Arc::clone(&ingestor),
            scheduler: SchedulerConfig::default(),
            http: HttpConfig {
                stow_token: Some("secret-tok".into()),
                ..HttpConfig::default()
            },
            dicomweb: DicomwebConfig::default(),
            htj2k: Htj2kConfig::default(),
            metrics: None,
            gauges: Arc::new(metrics::Gauges::default()),
            archives: None,
            prod: Default::default(),
        });
        let router = app(Arc::clone(&state));

        // Missing stow_token -> 401.
        let unauth = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(axum::http::Method::DELETE)
                    .uri(format!("/api/instances/{}", stored[0].sop_instance_uid))
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

        // DELETE /api/instances/{sop} with token -> 200.
        let del1 = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(axum::http::Method::DELETE)
                    .uri(format!("/api/instances/{}", stored[0].sop_instance_uid))
                    .header(header::HOST, "localhost")
                    .header(header::AUTHORIZATION, "Bearer secret-tok")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(del1.status(), StatusCode::OK);
        let body = del1.into_body().collect().await.unwrap().to_bytes();
        let parsed: slicestream_store::DeleteResult = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed.deleted_instances, 1);
        assert_eq!(parsed.deleted_series, 0);

        // DELETE /dicom-web/studies/{study}/series/{series}/instances/{instance} -> 200.
        let del2 = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(axum::http::Method::DELETE)
                    .uri(format!(
                        "/dicom-web/studies/{study_uid}/series/{series_uid}/instances/{}",
                        stored[1].sop_instance_uid
                    ))
                    .header(header::HOST, "localhost")
                    .header(header::AUTHORIZATION, "Bearer secret-tok")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(del2.status(), StatusCode::OK);

        // DELETE /dicom-web/studies/{study} deletes last instance + prunes series & study.
        let del3 = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(axum::http::Method::DELETE)
                    .uri(format!("/dicom-web/studies/{study_uid}"))
                    .header(header::HOST, "localhost")
                    .header(header::AUTHORIZATION, "Bearer secret-tok")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(del3.status(), StatusCode::OK);
        let body = del3.into_body().collect().await.unwrap().to_bytes();
        let parsed: slicestream_store::DeleteResult = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed.deleted_instances, 1);
        assert_eq!(parsed.deleted_series, 1);
        assert_eq!(parsed.deleted_studies, 1);

        // Catalog cache must be invalidated immediately -> GET /api/series/{uid} returns 404.
        let after = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/api/series/{series_uid}"))
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(after.status(), StatusCode::NOT_FOUND);

        // Deleting an already-deleted study returns 404.
        let missing = router
            .oneshot(
                Request::builder()
                    .method(axum::http::Method::DELETE)
                    .uri(format!("/api/studies/{study_uid}"))
                    .header(header::HOST, "localhost")
                    .header(header::AUTHORIZATION, "Bearer secret-tok")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    }
}
