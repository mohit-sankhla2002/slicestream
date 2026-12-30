//! PostgreSQL multi-writer cluster integration tests.
//!
//! Gated on `SLICESTREAM_TEST_POSTGRES_URL`: when unset, every test prints a
//! skip notice and returns cleanly so `cargo test --all --offline` always
//! passes without an external database.

#[allow(dead_code)]
#[path = "../../slicestream-core/examples/make_phantom.rs"]
mod phantom;

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use dicom_core::{DataElement, PrimitiveValue, VR};
use dicom_dictionary_std::{tags, uids};
use dicom_object::FileMetaTableBuilder;
use object_store::memory::InMemory;
use slicestream_dicomweb::{Include, Key, Level, Matcher, QidoQuery};
use slicestream_store::{
    BlobKind, DuplicatePolicy, IndexBackend, IndexConfig, Ingestor, MetadataState, StorageBackend,
    StorageConfig,
};

fn postgres_url() -> Option<String> {
    std::env::var("SLICESTREAM_TEST_POSTGRES_URL")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn pg_config(root: &Path, url: &str, on_duplicate: DuplicatePolicy) -> StorageConfig {
    StorageConfig {
        root: root.to_path_buf(),
        max_instance_bytes: 2_147_483_648,
        on_duplicate,
        backend: StorageBackend::Memory,
        index: IndexConfig {
            backend: IndexBackend::Postgres,
            url: Some(url.to_string()),
            ..IndexConfig::default()
        },
        ..StorageConfig::default()
    }
}

/// Clone a phantom Part-10 file with custom UIDs, PatientID, and optional
/// StudyDescription so every test run has isolated, deterministic instances.
fn write_custom_dicom(
    template: &Path,
    out: &Path,
    patient_id: &str,
    study_uid: &str,
    series_uid: &str,
    sop_uid: &str,
    study_desc: &str,
) {
    let mut obj = dicom_object::open_file(template).expect("open template phantom");
    obj.put(DataElement::new(
        tags::PATIENT_ID,
        VR::LO,
        PrimitiveValue::from(patient_id),
    ));
    obj.put(DataElement::new(
        tags::STUDY_INSTANCE_UID,
        VR::UI,
        PrimitiveValue::from(study_uid),
    ));
    obj.put(DataElement::new(
        tags::SERIES_INSTANCE_UID,
        VR::UI,
        PrimitiveValue::from(series_uid),
    ));
    obj.put(DataElement::new(
        tags::SOP_INSTANCE_UID,
        VR::UI,
        PrimitiveValue::from(sop_uid),
    ));
    obj.put(DataElement::new(
        tags::STUDY_DESCRIPTION,
        VR::LO,
        PrimitiveValue::from(study_desc),
    ));
    let file = obj
        .into_inner()
        .with_meta(
            FileMetaTableBuilder::new()
                .transfer_syntax(uids::EXPLICIT_VR_LITTLE_ENDIAN)
                .media_storage_sop_class_uid(uids::CT_IMAGE_STORAGE)
                .media_storage_sop_instance_uid(sop_uid),
        )
        .expect("rebuild file meta");
    file.write_to_file(out).expect("write custom DICOM");
}

fn template_phantom(dir: &Path) -> PathBuf {
    phantom::write_phantom(dir, 1, 16).expect("generate phantom");
    dir.join("IM00001.dcm")
}

fn unique_prefix() -> String {
    format!("2.25.{}", rand::random::<u64>())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_multiwriter_ingest_qido_wado_and_duplicates() {
    let Some(url) = postgres_url() else {
        eprintln!(
            "skipping concurrent_multiwriter_ingest_qido_wado_and_duplicates: \
             SLICESTREAM_TEST_POSTGRES_URL is unset"
        );
        return;
    };

    let dir = tempfile::tempdir().unwrap();
    let template = template_phantom(&dir.path().join("tpl"));
    let shared_store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());

    let cfg_a = pg_config(&dir.path().join("replica_a"), &url, DuplicatePolicy::Keep);
    let cfg_b = pg_config(&dir.path().join("replica_b"), &url, DuplicatePolicy::Keep);
    assert!(cfg_a.is_multi_writer());
    assert!(cfg_b.is_multi_writer());

    // Open two concurrent Ingestor instances sharing PostgreSQL + InMemory
    // (no <root>/LOCK conflict).
    let (replica_a, replica_b) = tokio::try_join!(
        Ingestor::open_with_object_store(
            cfg_a,
            Arc::clone(&shared_store),
            "pg-mw-test/".to_owned(),
        ),
        Ingestor::open_with_object_store(
            cfg_b,
            Arc::clone(&shared_store),
            "pg-mw-test/".to_owned(),
        ),
    )
    .expect("two multi-writer ingestors open concurrently");

    let run = unique_prefix();
    let patient_id = format!("PGMW-{run}");
    let study1 = format!("{run}.1");
    let study2 = format!("{run}.2");
    let series1a = format!("{study1}.1");
    let series1b = format!("{study1}.2");
    let series2a = format!("{study2}.1");

    let files_dir = dir.path().join("dcm");
    std::fs::create_dir_all(&files_dir).unwrap();

    let specs = [
        (&study1, &series1a, format!("{series1a}.1"), "CT-A1"),
        (&study1, &series1a, format!("{series1a}.2"), "CT-A2"),
        (&study1, &series1b, format!("{series1b}.1"), "CT-B1"),
        (&study1, &series1b, format!("{series1b}.2"), "CT-B2"),
        (&study2, &series2a, format!("{series2a}.1"), "MR-A1"),
        (&study2, &series2a, format!("{series2a}.2"), "MR-A2"),
    ];

    let mut paths = Vec::with_capacity(specs.len());
    for (idx, (st, sr, sop, desc)) in specs.iter().enumerate() {
        let p = files_dir.join(format!("inst_{idx}.dcm"));
        write_custom_dicom(&template, &p, &patient_id, st, sr, sop, desc);
        paths.push(p);
    }

    // Concurrently ingest overlapping studies/series across Replica A and Replica B.
    let mut handles = Vec::new();
    for (idx, path) in paths.iter().enumerate() {
        let ing = if idx % 2 == 0 {
            Arc::clone(&replica_a)
        } else {
            Arc::clone(&replica_b)
        };
        let path = path.clone();
        handles.push(tokio::spawn(async move { ing.import_file(&path).await }));
    }
    for h in handles {
        let stored = h.await.unwrap().expect("concurrent ingest succeeds");
        assert!(!stored.duplicate);
        assert!(!stored.replaced);
    }

    // Replica-scoped recover() on Replica B must NOT delete shared blobs.
    let rep = replica_b.recover().await.expect("multi-writer recover");
    assert_eq!(rep.orphans_removed, 0);
    assert_eq!(rep.uploads_aborted, 0);

    // Verify QIDO-RS at Study, Series, and Instance levels from Replica B.
    let qido = |level: Level, matches: Vec<(Key, Matcher)>| QidoQuery {
        level,
        study_uid: None,
        series_uid: None,
        matches,
        include: Include::Default,
        limit: None,
        offset: 0,
        fuzzy: false,
        ignored: Vec::new(),
    };
    let study_q = qido(
        Level::Study,
        vec![(Key::PatientId, Matcher::Single(patient_id.clone()))],
    );
    let study_page = replica_b.index().qido(&study_q, 100).await.unwrap();
    assert_eq!(study_page.rows.len(), 2);

    let series_q = qido(
        Level::Series,
        vec![(Key::StudyInstanceUid, Matcher::Single(study1.clone()))],
    );
    let series_page = replica_b.index().qido(&series_q, 100).await.unwrap();
    assert_eq!(series_page.rows.len(), 2);

    let inst_q = qido(
        Level::Instance,
        vec![(Key::PatientId, Matcher::Single(patient_id.clone()))],
    );
    let inst_page = replica_b.index().qido(&inst_q, 100).await.unwrap();
    assert_eq!(inst_page.rows.len(), 6);

    // Verify WADO-RS metadata and frame bytes on Replica B for an instance ingested on Replica A.
    let slices = replica_b.index().series_slices(&series1a).await.unwrap();
    assert_eq!(slices.len(), 2);
    let ids: Vec<i64> = slices.iter().map(|s| s.id).collect();
    let meta = replica_b.index().metadata_batch(&ids).await.unwrap();
    assert_eq!(meta.len(), ids.len());
    for (id, state) in &meta {
        assert!(
            matches!(state, MetadataState::Ready(bytes) if !bytes.is_empty()),
            "expected Ready metadata for instance {id}"
        );
    }
    let first_slice = &slices[0];
    let loc = first_slice
        .frames
        .as_ref()
        .and_then(|t| t.location(0))
        .expect("frame 0 location recorded");
    let frame_bytes = replica_b
        .blobs()
        .read_frame_at(&first_slice.blob, BlobKind::Dicom, &loc)
        .await
        .expect("replica B reads frame written by replica A");
    assert!(!frame_bytes.is_empty());

    // Verify DuplicatePolicy::Keep across replicas.
    let dup = replica_b.import_file(&paths[0]).await.unwrap();
    assert!(dup.duplicate);
    assert!(!dup.replaced);

    // Verify DuplicatePolicy::Overwrite replaces an instance with different bytes.
    let cfg_overwrite = pg_config(
        &dir.path().join("replica_c"),
        &url,
        DuplicatePolicy::Overwrite,
    );
    let replica_c = Ingestor::open_with_object_store(
        cfg_overwrite,
        Arc::clone(&shared_store),
        "pg-mw-test/".to_owned(),
    )
    .await
    .unwrap();
    let replaced_path = files_dir.join("inst_0_replaced.dcm");
    write_custom_dicom(
        &template,
        &replaced_path,
        &patient_id,
        &study1,
        &series1a,
        &specs[0].2,
        "CT-A1-REPLACED",
    );
    let replaced = replica_c.import_file(&replaced_path).await.unwrap();
    assert!(!replaced.duplicate);
    assert!(replaced.replaced);
    assert_ne!(replaced.blob, dup.blob);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pg_listener_receives_instance_stored_across_replicas() {
    let Some(url) = postgres_url() else {
        eprintln!(
            "skipping pg_listener_receives_instance_stored_across_replicas: \
             SLICESTREAM_TEST_POSTGRES_URL is unset"
        );
        return;
    };

    let dir = tempfile::tempdir().unwrap();
    let template = template_phantom(&dir.path().join("tpl"));
    let shared_store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());

    let replica_a = Ingestor::open_with_object_store(
        pg_config(&dir.path().join("a"), &url, DuplicatePolicy::Keep),
        Arc::clone(&shared_store),
        "pg-notify-test/".to_owned(),
    )
    .await
    .unwrap();
    let replica_b = Ingestor::open_with_object_store(
        pg_config(&dir.path().join("b"), &url, DuplicatePolicy::Keep),
        Arc::clone(&shared_store),
        "pg-notify-test/".to_owned(),
    )
    .await
    .unwrap();

    let run = unique_prefix();
    let study_uid = format!("{run}.1");
    let series_uid = format!("{study_uid}.1");
    let sop_uid = format!("{series_uid}.1");
    let dcm_path = dir.path().join("notify.dcm");
    write_custom_dicom(
        &template,
        &dcm_path,
        &format!("NOTIFY-{run}"),
        &study_uid,
        &series_uid,
        &sop_uid,
        "Notify Test",
    );

    let pg_pool = replica_b.index().pg_pool().expect("postgres pool");
    let mut listener = sqlx::postgres::PgListener::connect_with(pg_pool)
        .await
        .expect("connect PgListener on Replica B");
    listener
        .listen("slicestream_events")
        .await
        .expect("LISTEN slicestream_events");

    let stored = replica_a.import_file(&dcm_path).await.unwrap();
    assert!(!stored.duplicate);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut matched = false;
    while tokio::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let notif = tokio::time::timeout(remaining, listener.recv())
            .await
            .expect("timed out waiting for pg_notify")
            .expect("PgListener recv");
        if let Ok(val) = serde_json::from_str::<serde_json::Value>(notif.payload())
            && val["kind"] == "instance_stored"
            && val["sop_uid"] == sop_uid
        {
            assert_eq!(val["study_uid"], study_uid);
            assert_eq!(val["series_uid"], series_uid);
            matched = true;
            break;
        }
    }
    assert!(matched, "Replica B did not receive instance_stored notify");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_stability_sweep_transitions_each_study_exactly_once() {
    let Some(url) = postgres_url() else {
        eprintln!(
            "skipping concurrent_stability_sweep_transitions_each_study_exactly_once: \
             SLICESTREAM_TEST_POSTGRES_URL is unset"
        );
        return;
    };

    let dir = tempfile::tempdir().unwrap();
    let template = template_phantom(&dir.path().join("tpl"));
    let shared_store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());

    let replica_a = Ingestor::open_with_object_store(
        pg_config(&dir.path().join("a"), &url, DuplicatePolicy::Keep),
        Arc::clone(&shared_store),
        "pg-stable-test/".to_owned(),
    )
    .await
    .unwrap();
    let replica_b = Ingestor::open_with_object_store(
        pg_config(&dir.path().join("b"), &url, DuplicatePolicy::Keep),
        Arc::clone(&shared_store),
        "pg-stable-test/".to_owned(),
    )
    .await
    .unwrap();

    let run = unique_prefix();
    let mut expected_studies = HashSet::new();
    for i in 0..8 {
        let study_uid = format!("{run}.{i}");
        let series_uid = format!("{study_uid}.1");
        let sop_uid = format!("{series_uid}.1");
        let p = dir.path().join(format!("stable_{i}.dcm"));
        write_custom_dicom(
            &template,
            &p,
            &format!("STAB-{run}-{i}"),
            &study_uid,
            &series_uid,
            &sop_uid,
            "Stability Test",
        );
        let ing = if i % 2 == 0 { &replica_a } else { &replica_b };
        ing.import_file(&p).await.unwrap();
        expected_studies.insert(study_uid);
    }

    // Wait past the quiet window.
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Race concurrent stability sweeps from both replicas.
    let (ev_a, ev_b, ev_a2, ev_b2) = tokio::try_join!(
        replica_a.check_stable_studies(Duration::from_millis(10), 128),
        replica_b.check_stable_studies(Duration::from_millis(10), 128),
        replica_a.check_stable_studies(Duration::from_millis(10), 128),
        replica_b.check_stable_studies(Duration::from_millis(10), 128),
    )
    .expect("concurrent check_stable_studies succeeds");

    let mut counts: HashMap<String, usize> = HashMap::new();
    for ev in ev_a.into_iter().chain(ev_b).chain(ev_a2).chain(ev_b2) {
        if expected_studies.contains(&ev.study_instance_uid) {
            *counts.entry(ev.study_instance_uid).or_insert(0) += 1;
        }
    }

    for uid in &expected_studies {
        assert_eq!(
            counts.get(uid).copied().unwrap_or(0),
            1,
            "study {uid} must transition to stable exactly once across the cluster"
        );
    }
}
