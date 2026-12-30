//! Copy-on-write DICOM study anonymization and tag modification endpoints:
//!
//! * `POST /api/studies/{study}/anonymize` — DICOM PS3.15 Basic Application
//!   Level Confidentiality Profile de-identification with deterministic per-job
//!   UID remapping.
//! * `POST /api/studies/{study}/modify` — targeted tag replacement and removal
//!   with fresh copy-on-write UIDs.
//!
//! Both endpoints require the `writer` (or `admin`) role under `[auth]`, or the
//! `[http] stow_token` bearer token when `[auth]` is disabled. Original
//! instances are never mutated.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;

use axum::Json;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{Extensions, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use serde_json::json;
use slicestream_core::anonymize::{
    AnonymizeOptions, UidMap, anonymize_dicom_bytes, modify_dicom_bytes, parse_tag_spec,
};
use slicestream_store::{BlobKind, Expectations, IngestSource, Scope};

use crate::AppState;
use crate::stow::{authorized, remote_addr, unauthorized};

/// Request body for `POST /api/studies/{study}/modify`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ModifyRequest {
    /// DICOM tags to set or overwrite (keyword or hex tag -> value).
    pub replace: BTreeMap<String, String>,
    /// DICOM tags to remove (keyword or hex tag).
    pub remove: Vec<String>,
}

/// Response body returned (`201 Created`) by `/anonymize` and `/modify`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StudyTransformResponse {
    pub source_study_uid: String,
    pub study_instance_uid: String,
    pub series_uids: Vec<String>,
    pub instances_created: usize,
    pub failed: usize,
}

enum TransformMode {
    Anonymize(AnonymizeOptions),
    Modify(ModifyRequest),
}

/// `POST /api/studies/{study}/anonymize`: copy-on-write PS3.15 anonymization.
pub async fn anonymize_study(
    State(state): State<Arc<AppState>>,
    Path(study): Path<String>,
    ext: Extensions,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if !authorized(&state.http, &headers) {
        return unauthorized();
    }
    let opts: AnonymizeOptions = if body.iter().all(|b| b.is_ascii_whitespace()) {
        AnonymizeOptions::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(o) => o,
            Err(e) => {
                return error_json(
                    StatusCode::BAD_REQUEST,
                    format!("invalid anonymize options JSON: {e}"),
                );
            }
        }
    };
    if let Err(e) = opts.validate() {
        return error_json(StatusCode::BAD_REQUEST, e.to_string());
    }
    let uids = match UidMap::for_options(&opts) {
        Ok(u) => u,
        Err(e) => return error_json(StatusCode::BAD_REQUEST, e.to_string()),
    };
    run_study_transform(
        &state,
        study,
        remote_addr(&ext),
        TransformMode::Anonymize(opts),
        uids,
    )
    .await
}

/// `POST /api/studies/{study}/modify`: copy-on-write tag modification with fresh UIDs.
pub async fn modify_study(
    State(state): State<Arc<AppState>>,
    Path(study): Path<String>,
    ext: Extensions,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if !authorized(&state.http, &headers) {
        return unauthorized();
    }
    if body.iter().all(|b| b.is_ascii_whitespace()) {
        return error_json(
            StatusCode::BAD_REQUEST,
            "modify request body must be a JSON object with replace and/or remove fields",
        );
    }
    let req: ModifyRequest = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(e) => {
            return error_json(
                StatusCode::BAD_REQUEST,
                format!("invalid modify request JSON: {e}"),
            );
        }
    };
    for spec in req.replace.keys().chain(req.remove.iter()) {
        if let Err(e) = parse_tag_spec(spec) {
            return error_json(StatusCode::BAD_REQUEST, e.to_string());
        }
    }
    run_study_transform(
        &state,
        study,
        remote_addr(&ext),
        TransformMode::Modify(req),
        UidMap::new(),
    )
    .await
}

async fn run_study_transform(
    state: &AppState,
    study: String,
    remote: Option<SocketAddr>,
    mode: TransformMode,
    mut uids: UidMap,
) -> Response {
    let instances = match state
        .ingestor
        .index()
        .find_instances(&Scope::Study(study.clone()))
        .await
    {
        Ok(list) => list,
        Err(e) => {
            tracing::error!(study = %study, error = %e, "index lookup failed during study transform");
            return error_json(StatusCode::INTERNAL_SERVER_ERROR, "index error");
        }
    };
    if instances.is_empty() {
        return error_json(StatusCode::NOT_FOUND, format!("study {study} not found"));
    }

    // Pre-map the study UID so it is deterministic across all instances.
    let fallback_study_uid = uids.map_uid(&study);
    let mut created_study_uid: Option<String> = None;
    let mut series_uids: BTreeSet<String> = BTreeSet::new();
    let mut instances_created: usize = 0;
    let mut failed: usize = 0;

    let mode = Arc::new(mode);
    for inst in instances {
        let raw = match read_blob_bytes(state, &inst.blob).await {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!(
                    study = %study,
                    sop = %inst.sop_uid,
                    error = %e,
                    "failed to read source DICOM blob for study transform"
                );
                failed += 1;
                continue;
            }
        };

        let mode_clone = Arc::clone(&mode);
        let moved_uids = std::mem::take(&mut uids);
        let transform_res = tokio::task::spawn_blocking(move || {
            let mut local_uids = moved_uids;
            let out = match mode_clone.as_ref() {
                TransformMode::Anonymize(opts) => {
                    anonymize_dicom_bytes(&raw, opts, &mut local_uids)
                }
                TransformMode::Modify(req) => {
                    modify_dicom_bytes(&raw, &req.replace, &req.remove, &mut local_uids)
                }
            };
            (out, local_uids)
        })
        .await;

        let transformed_bytes = match transform_res {
            Ok((Ok(bytes), returned_uids)) => {
                uids = returned_uids;
                bytes
            }
            Ok((Err(e), returned_uids)) => {
                uids = returned_uids;
                tracing::warn!(
                    study = %study,
                    sop = %inst.sop_uid,
                    error = %e,
                    "failed to transform DICOM instance"
                );
                failed += 1;
                continue;
            }
            Err(e) => {
                tracing::error!(
                    study = %study,
                    sop = %inst.sop_uid,
                    error = %e,
                    "study transform task panicked"
                );
                failed += 1;
                continue;
            }
        };

        match ingest_bytes(state, &transformed_bytes, remote).await {
            Ok(stored) => {
                created_study_uid = Some(stored.study_instance_uid);
                series_uids.insert(stored.series_instance_uid);
                instances_created += 1;
            }
            Err(e) => {
                tracing::warn!(
                    study = %study,
                    sop = %inst.sop_uid,
                    error = %e,
                    "failed to ingest transformed DICOM instance"
                );
                failed += 1;
            }
        }
    }

    if instances_created == 0 {
        return error_json(
            StatusCode::INTERNAL_SERVER_ERROR,
            "failed to transform any instance in study",
        );
    }

    let event_name = match mode.as_ref() {
        TransformMode::Anonymize(_) => "study.anonymized",
        TransformMode::Modify(_) => "study.modified",
    };
    let response = StudyTransformResponse {
        source_study_uid: study,
        study_instance_uid: created_study_uid.unwrap_or(fallback_study_uid),
        series_uids: series_uids.into_iter().collect(),
        instances_created,
        failed,
    };
    state.prod.events.publish(
        event_name,
        json!({
            "source_study_uid": response.source_study_uid,
            "study_instance_uid": response.study_instance_uid,
            "series_uids": response.series_uids,
            "instances_created": response.instances_created,
            "failed": response.failed,
        }),
    );
    (StatusCode::CREATED, Json(response)).into_response()
}

async fn read_blob_bytes(
    state: &AppState,
    blob: &slicestream_store::BlobHash,
) -> std::io::Result<Vec<u8>> {
    let local = state
        .ingestor
        .blobs()
        .local_file(blob, BlobKind::Dicom)
        .await?;
    let bytes = tokio::fs::read(local.path()).await;
    drop(local);
    bytes
}

async fn ingest_bytes(
    state: &AppState,
    bytes: &[u8],
    remote: Option<SocketAddr>,
) -> Result<slicestream_store::Stored, String> {
    let mut temp = state
        .ingestor
        .create_temp()
        .map_err(|e| format!("create temp spool: {e}"))?;
    temp.write_chunk(bytes)
        .await
        .map_err(|e| format!("write spool: {e}"))?;
    let spooled = temp
        .finish()
        .await
        .map_err(|e| format!("finish spool: {e}"))?;
    state
        .ingestor
        .ingest(
            spooled,
            IngestSource::Http { remote },
            Expectations::default(),
        )
        .await
        .map_err(|e| e.to_string())
}

fn error_json(status: StatusCode, message: impl Into<String>) -> Response {
    (
        status,
        Json(json!({
            "error": message.into(),
            "status": status.as_u16(),
        })),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use axum::body::Body;
    use axum::http::{Method, Request, header};
    use dicom_core::{DataElement, PrimitiveValue, VR};
    use dicom_dictionary_std::{tags, uids};
    use dicom_object::{FileMetaTableBuilder, InMemDicomObject};
    use http_body_util::BodyExt;
    use slicestream_core::SchedulerConfig;
    use slicestream_store::{Ingestor, StorageConfig};
    use tower::ServiceExt;

    use super::*;
    use crate::auth::{AuthConfig, AuthState, StaticToken};
    use crate::config::{DicomwebConfig, Htj2kConfig, HttpConfig};
    use crate::prod::ProdState;
    use crate::{SeriesCatalog, app, metrics, phantom};

    async fn build_state(
        dir: &std::path::Path,
        http: HttpConfig,
        auth: AuthConfig,
    ) -> Arc<AppState> {
        let ingestor = Ingestor::open(StorageConfig {
            root: dir.join("store"),
            ..StorageConfig::default()
        })
        .await
        .unwrap();
        let catalog = SeriesCatalog::new(Arc::clone(&ingestor));
        let prod = Arc::new(ProdState {
            auth: AuthState::from_config(&auth),
            ..ProdState::default()
        });
        Arc::new(AppState {
            catalog,
            ingestor,
            scheduler: SchedulerConfig::default(),
            http,
            dicomweb: DicomwebConfig::default(),
            htj2k: Htj2kConfig::default(),
            metrics: None,
            gauges: Arc::new(metrics::Gauges::default()),
            archives: None,
            prod,
        })
    }

    async fn seed_study(state: &AppState, dir: &std::path::Path, slices: usize) -> String {
        let src = dir.join("phantom");
        phantom::write_phantom(&src, slices, 16).unwrap();
        let mut study_uid = String::new();
        for i in 1..=slices {
            let stored = state
                .ingestor
                .import_file(&src.join(format!("IM{i:05}.dcm")))
                .await
                .unwrap();
            study_uid = stored.study_instance_uid;
        }
        study_uid
    }

    #[tokio::test]
    async fn anonymize_endpoint_creates_new_study_and_preserves_original() {
        let dir = tempfile::tempdir().unwrap();
        let state = build_state(dir.path(), HttpConfig::default(), AuthConfig::default()).await;
        let src_study = seed_study(&state, dir.path(), 3).await;
        let router = app(Arc::clone(&state));

        let res = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/api/studies/{src_study}/anonymize"))
                    .header(header::HOST, "localhost")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::to_vec(&json!({
                            "replaceTags": { "PatientID": "ANON-42" }
                        }))
                        .unwrap(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CREATED);
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        let body: StudyTransformResponse = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body.source_study_uid, src_study);
        assert_ne!(body.study_instance_uid, src_study);
        assert!(body.study_instance_uid.starts_with("2.25."));
        assert_eq!(body.series_uids.len(), 1);
        assert_eq!(body.instances_created, 3);
        assert_eq!(body.failed, 0);

        // Original study is untouched and still has PatientName = PHANTOM^SYNTHETIC.
        let orig_instances = state
            .ingestor
            .index()
            .find_instances(&Scope::Study(src_study.clone()))
            .await
            .unwrap();
        assert_eq!(orig_instances.len(), 3);
        let orig_bytes = read_blob_bytes(&state, &orig_instances[0].blob)
            .await
            .unwrap();
        let orig_dcm = dicom_object::from_reader(Cursor::new(&orig_bytes)).unwrap();
        assert_eq!(
            orig_dcm
                .element(tags::PATIENT_NAME)
                .unwrap()
                .to_str()
                .unwrap()
                .trim(),
            "PHANTOM^SYNTHETIC"
        );

        // Anonymized study has 3 instances, cleared PatientName, replaced PatientID,
        // and PatientIdentityRemoved = YES.
        let anon_instances = state
            .ingestor
            .index()
            .find_instances(&Scope::Study(body.study_instance_uid.clone()))
            .await
            .unwrap();
        assert_eq!(anon_instances.len(), 3);
        let anon_bytes = read_blob_bytes(&state, &anon_instances[0].blob)
            .await
            .unwrap();
        let anon_dcm = dicom_object::from_reader(Cursor::new(&anon_bytes)).unwrap();
        assert_eq!(
            anon_dcm
                .element(tags::PATIENT_NAME)
                .unwrap()
                .to_str()
                .unwrap()
                .trim(),
            ""
        );
        assert_eq!(
            anon_dcm
                .element(tags::PATIENT_ID)
                .unwrap()
                .to_str()
                .unwrap()
                .trim(),
            "ANON-42"
        );
        assert_eq!(
            anon_dcm
                .element(tags::PATIENT_IDENTITY_REMOVED)
                .unwrap()
                .to_str()
                .unwrap()
                .trim(),
            "YES"
        );
    }

    #[tokio::test]
    async fn anonymize_accepts_empty_body_and_404_on_missing_study() {
        let dir = tempfile::tempdir().unwrap();
        let state = build_state(dir.path(), HttpConfig::default(), AuthConfig::default()).await;
        let src_study = seed_study(&state, dir.path(), 1).await;
        let router = app(Arc::clone(&state));

        let res = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/api/studies/{src_study}/anonymize"))
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CREATED);

        let missing = router
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/studies/1.2.3.999999/anonymize")
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn modify_endpoint_replaces_and_removes_tags_copy_on_write() {
        let dir = tempfile::tempdir().unwrap();
        let state = build_state(dir.path(), HttpConfig::default(), AuthConfig::default()).await;

        // Write a DICOM file with InstitutionName so we can verify removal.
        let p = dir.path().join("inst.dcm");
        let obj = InMemDicomObject::from_element_iter([
            DataElement::new(
                tags::SOP_CLASS_UID,
                VR::UI,
                PrimitiveValue::from(uids::CT_IMAGE_STORAGE),
            ),
            DataElement::new(
                tags::SOP_INSTANCE_UID,
                VR::UI,
                PrimitiveValue::from("2.25.555001"),
            ),
            DataElement::new(
                tags::STUDY_INSTANCE_UID,
                VR::UI,
                PrimitiveValue::from("2.25.555000"),
            ),
            DataElement::new(
                tags::SERIES_INSTANCE_UID,
                VR::UI,
                PrimitiveValue::from("2.25.555010"),
            ),
            DataElement::new(tags::MODALITY, VR::CS, PrimitiveValue::from("CT")),
            DataElement::new(
                tags::PATIENT_NAME,
                VR::PN,
                PrimitiveValue::from("ORIG^NAME"),
            ),
            DataElement::new(
                tags::INSTITUTION_NAME,
                VR::LO,
                PrimitiveValue::from("Old Clinic"),
            ),
        ]);
        obj.with_meta(
            FileMetaTableBuilder::new()
                .transfer_syntax(uids::EXPLICIT_VR_LITTLE_ENDIAN)
                .media_storage_sop_class_uid(uids::CT_IMAGE_STORAGE)
                .media_storage_sop_instance_uid("2.25.555001"),
        )
        .unwrap()
        .write_to_file(&p)
        .unwrap();
        state.ingestor.import_file(&p).await.unwrap();

        let router = app(Arc::clone(&state));
        let res = router
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/studies/2.25.555000/modify")
                    .header(header::HOST, "localhost")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::to_vec(&json!({
                            "replace": {
                                "StudyDescription": "Research Cohort A",
                                "PatientName": "COHORT^001"
                            },
                            "remove": ["InstitutionName"]
                        }))
                        .unwrap(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CREATED);
        let body: StudyTransformResponse =
            serde_json::from_slice(&res.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(body.source_study_uid, "2.25.555000");
        assert_ne!(body.study_instance_uid, "2.25.555000");
        assert_eq!(body.instances_created, 1);
        assert_eq!(body.failed, 0);

        let mod_insts = state
            .ingestor
            .index()
            .find_instances(&Scope::Study(body.study_instance_uid.clone()))
            .await
            .unwrap();
        assert_eq!(mod_insts.len(), 1);
        let mod_bytes = read_blob_bytes(&state, &mod_insts[0].blob).await.unwrap();
        let mod_dcm = dicom_object::from_reader(Cursor::new(&mod_bytes)).unwrap();
        assert_eq!(
            mod_dcm
                .element(tags::STUDY_DESCRIPTION)
                .unwrap()
                .to_str()
                .unwrap()
                .trim(),
            "Research Cohort A"
        );
        assert_eq!(
            mod_dcm
                .element(tags::PATIENT_NAME)
                .unwrap()
                .to_str()
                .unwrap()
                .trim(),
            "COHORT^001"
        );
        assert!(
            mod_dcm
                .element_opt(tags::INSTITUTION_NAME)
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn endpoints_enforce_auth_roles_and_stow_token() {
        // 1. With [auth] enabled: reader gets 403, writer gets 201, unauthenticated gets 401.
        let dir1 = tempfile::tempdir().unwrap();
        let auth = AuthConfig {
            enabled: true,
            static_tokens: vec![
                StaticToken {
                    token: "reader-tok".into(),
                    subject: "reader".into(),
                    roles: vec!["reader".into()],
                },
                StaticToken {
                    token: "writer-tok".into(),
                    subject: "writer".into(),
                    roles: vec!["writer".into()],
                },
            ],
            ..AuthConfig::default()
        };
        let state = build_state(dir1.path(), HttpConfig::default(), auth).await;
        let study = seed_study(&state, dir1.path(), 1).await;
        let router = app(Arc::clone(&state));

        let unauth = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/api/studies/{study}/anonymize"))
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

        let reader = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/api/studies/{study}/anonymize"))
                    .header(header::HOST, "localhost")
                    .header(header::AUTHORIZATION, "Bearer reader-tok")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(reader.status(), StatusCode::FORBIDDEN);

        let writer = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/api/studies/{study}/anonymize"))
                    .header(header::HOST, "localhost")
                    .header(header::AUTHORIZATION, "Bearer writer-tok")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(writer.status(), StatusCode::CREATED);

        // 2. With [auth] off and stow_token set: requires stow_token.
        let dir2 = tempfile::tempdir().unwrap();
        let http = HttpConfig {
            stow_token: Some("legacy-secret".into()),
            ..HttpConfig::default()
        };
        let state2 = build_state(dir2.path(), http, AuthConfig::default()).await;
        let study2 = seed_study(&state2, dir2.path(), 1).await;
        let router2 = app(Arc::clone(&state2));

        let no_tok = router2
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/api/studies/{study2}/modify"))
                    .header(header::HOST, "localhost")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"replace":{"StudyDescription":"X"}}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(no_tok.status(), StatusCode::UNAUTHORIZED);

        let ok_tok = router2
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/api/studies/{study2}/modify"))
                    .header(header::HOST, "localhost")
                    .header(header::AUTHORIZATION, "Bearer legacy-secret")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"replace":{"StudyDescription":"X"}}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ok_tok.status(), StatusCode::CREATED);
    }
}
