//! End-to-end integration tests for M10:
//! - `POST /api/studies/{study}/anonymize` (PS3.15 copy-on-write de-identification)
//! - `POST /api/studies/{study}/modify` (copy-on-write tag modification)
//! - Background `[compression]` worker updating Prometheus `/metrics` on both
//!   live ingest and startup scan of pre-existing uncompressed instances.

mod support;

use std::io::Cursor;
use std::time::Duration;

use dicom_core::VR;
use dicom_dictionary_std::tags;
use slicestream_server::anonymize::StudyTransformResponse;
use support::{TestServer, dicom, dicom_with, http_request};

fn metric_value(exposition: &str, name: &str) -> Option<u64> {
    let prefix = format!("{name} ");
    exposition
        .lines()
        .find_map(|l| l.strip_prefix(&prefix))
        .and_then(|v| v.trim().parse::<u64>().ok())
}

#[tokio::test]
async fn anonymize_and_modify_e2e_preserves_originals_and_hierarchy() {
    let srv = TestServer::start(|cfg| {
        cfg.dicomweb.enabled = true;
    })
    .await;

    // Ingest a study with 2 series and 3 instances containing PHI tags.
    let i1 = dicom_with(
        1,
        1,
        1,
        1,
        &[
            (tags::PATIENT_NAME, VR::PN, "DOE^ALICE"),
            (tags::PATIENT_ID, VR::LO, "MRN-777"),
            (tags::INSTITUTION_NAME, VR::LO, "Metro Hospital"),
            (tags::ACCESSION_NUMBER, VR::SH, "ACC-123"),
        ],
    );
    let i2 = dicom_with(
        1,
        1,
        1,
        2,
        &[
            (tags::PATIENT_NAME, VR::PN, "DOE^ALICE"),
            (tags::PATIENT_ID, VR::LO, "MRN-777"),
            (tags::INSTITUTION_NAME, VR::LO, "Metro Hospital"),
        ],
    );
    let i3 = dicom_with(
        1,
        1,
        2,
        1,
        &[
            (tags::PATIENT_NAME, VR::PN, "DOE^ALICE"),
            (tags::PATIENT_ID, VR::LO, "MRN-777"),
            (tags::INSTITUTION_NAME, VR::LO, "Metro Hospital"),
        ],
    );
    srv.stow(&[i1, i2, i3]).await;
    let source_study = "2.25.9101";

    // 1. Anonymize the study.
    let anon_reply = http_request(
        srv.addr(),
        "POST",
        &format!("/api/studies/{source_study}/anonymize"),
        &[("Content-Type", "application/json")],
        br#"{"replaceTags":{"PatientID":"ANON-E2E"}}"#,
    )
    .await;
    assert_eq!(anon_reply.status, 201, "{}", anon_reply.text());
    let anon: StudyTransformResponse = serde_json::from_slice(&anon_reply.body).unwrap();
    assert_eq!(anon.source_study_uid, source_study);
    assert_ne!(anon.study_instance_uid, source_study);
    assert!(anon.study_instance_uid.starts_with("2.25."));
    assert_eq!(anon.series_uids.len(), 2);
    assert_eq!(anon.instances_created, 3);
    assert_eq!(anon.failed, 0);

    // Verify new anonymized study is indexed with 2 series and 3 instances.
    let anon_study_info = srv
        .get(&format!("/api/studies/{}", anon.study_instance_uid), &[])
        .await;
    assert_eq!(anon_study_info.status, 200, "{}", anon_study_info.text());
    let study_json = anon_study_info.json();
    assert_eq!(study_json["series_count"], 2);
    assert_eq!(study_json["instance_count"], 3);
    assert_eq!(study_json["patient_id"], "ANON-E2E");
    assert!(study_json["patient_name"].is_null());

    // Fetch one anonymized instance via WADO-RS and inspect DICOM tags.
    let qido = srv
        .get(
            &format!("/dicom-web/studies/{}/instances", anon.study_instance_uid),
            &[],
        )
        .await;
    assert_eq!(qido.status, 200);
    let qido_arr = qido.json();
    let arr = qido_arr.as_array().unwrap();
    assert_eq!(arr.len(), 3);
    let first_series = arr[0]["0020000E"]["Value"][0].as_str().unwrap();
    let first_sop = arr[0]["00080018"]["Value"][0].as_str().unwrap();

    let wado = srv
        .get(
            &format!(
                "/dicom-web/studies/{}/series/{first_series}/instances/{first_sop}",
                anon.study_instance_uid
            ),
            &[("Accept", "application/dicom")],
        )
        .await;
    assert_eq!(wado.status, 200);
    let parsed = dicom_object::from_reader(Cursor::new(&wado.body)).unwrap();
    assert_eq!(
        parsed
            .element(tags::PATIENT_IDENTITY_REMOVED)
            .unwrap()
            .to_str()
            .unwrap()
            .trim(),
        "YES"
    );
    assert!(
        parsed
            .element_opt(tags::INSTITUTION_NAME)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        parsed
            .element(tags::PATIENT_NAME)
            .unwrap()
            .to_str()
            .unwrap()
            .trim(),
        ""
    );

    // 2. Modify the original study (proving original study is still intact).
    let mod_reply = http_request(
        srv.addr(),
        "POST",
        &format!("/api/studies/{source_study}/modify"),
        &[("Content-Type", "application/json")],
        br#"{"replace":{"StudyDescription":"Modified E2E"},"remove":["InstitutionName"]}"#,
    )
    .await;
    assert_eq!(mod_reply.status, 201, "{}", mod_reply.text());
    let modified: StudyTransformResponse = serde_json::from_slice(&mod_reply.body).unwrap();
    assert_eq!(modified.source_study_uid, source_study);
    assert_ne!(modified.study_instance_uid, source_study);
    assert_ne!(modified.study_instance_uid, anon.study_instance_uid);
    assert_eq!(modified.series_uids.len(), 2);
    assert_eq!(modified.instances_created, 3);
    assert_eq!(modified.failed, 0);

    let mod_study_info = srv
        .get(
            &format!("/api/studies/{}", modified.study_instance_uid),
            &[],
        )
        .await;
    assert_eq!(mod_study_info.status, 200);
    let mod_json = mod_study_info.json();
    assert_eq!(mod_json["study_description"], "Modified E2E");
    assert_eq!(mod_json["patient_id"], "MRN-777");

    // Original study still retains its untouched metadata.
    let orig_info = srv.get(&format!("/api/studies/{source_study}"), &[]).await;
    assert_eq!(orig_info.status, 200);
    assert_eq!(orig_info.json()["patient_name"], "DOE^ALICE");

    srv.stop().await;
}

#[tokio::test]
async fn compression_worker_updates_prometheus_on_live_ingest_and_startup_scan() {
    // Phase 1: Start server with [compression] enabled and ingest 2 native instances.
    let srv = TestServer::start(|cfg| {
        cfg.compression.enabled = true;
        cfg.compression.default_profile = "htj2k_lossless".into();
        cfg.compression
            .modality_profiles
            .insert("CT".into(), "jpegls_lossless".into());
        cfg.metrics.prometheus_enabled = true;
        cfg.metrics.prometheus_require_auth = false;
    })
    .await;

    srv.stow(&[dicom(1, 1, 1, 1), dicom(1, 1, 1, 2)]).await;

    // Wait for background worker to compress both frames and expose metrics on /metrics.
    let expo = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let r = srv.get("/metrics", &[]).await;
            assert_eq!(r.status, 200);
            let text = r.text();
            if metric_value(&text, "slicestream_compression_frames_total") == Some(2) {
                return text;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("live compression worker should update Prometheus counters");

    assert_eq!(
        metric_value(&expo, "slicestream_compression_errors_total"),
        Some(0)
    );
    assert_eq!(
        metric_value(&expo, "slicestream_compression_raw_bytes_total"),
        Some(2 * 32)
    );
    assert!(
        metric_value(&expo, "slicestream_compression_compressed_bytes_total").unwrap_or(0) > 0,
        "expected positive compressed_bytes_total:\n{expo}"
    );

    // Phase 2: Restart on the same storage root; startup scan should compress the 2 existing instances.
    let dir = srv.stop_keep_dir().await;
    let srv2 = TestServer::start_in(dir, |cfg| {
        cfg.compression.enabled = true;
        cfg.compression.default_profile = "htj2k_lossless".into();
        cfg.metrics.prometheus_enabled = true;
        cfg.metrics.prometheus_require_auth = false;
    })
    .await;

    let expo2 = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let r = srv2.get("/metrics", &[]).await;
            assert_eq!(r.status, 200);
            let text = r.text();
            if metric_value(&text, "slicestream_compression_frames_total") == Some(2) {
                return text;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("startup scan should compress pre-existing uncompressed instances");

    assert_eq!(
        metric_value(&expo2, "slicestream_compression_errors_total"),
        Some(0)
    );
    assert_eq!(
        metric_value(&expo2, "slicestream_compression_raw_bytes_total"),
        Some(2 * 32)
    );

    srv2.stop().await;
}
