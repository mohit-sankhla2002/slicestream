//! End-to-end, concurrency, and failure-rate tests for streaming ZIP export:
//! `GET /api/studies/{uid}/archive` and `GET /api/series/{uid}/archive`.

use std::collections::BTreeMap;
use std::io::{Cursor, Read};
use std::net::SocketAddr;
use std::sync::Arc;

use reqwest::Client;
use slicestream_server::auth::{AuthConfig, StaticToken};
use slicestream_server::config::{Config, HttpConfig};
use slicestream_server::start;
use slicestream_store::{Expectations, IngestSource, Ingestor, StorageConfig};
use tokio_util::sync::CancellationToken;

#[allow(dead_code)]
#[path = "../../slicestream-core/examples/make_phantom.rs"]
mod phantom;

const STUDY_UID: &str = "2.25.1000000000000000000000000000002";
const SERIES_UID: &str = "2.25.1000000000000000000000000000001";

async fn seed_phantom(
    root: &std::path::Path,
    slices: usize,
    size: u16,
) -> BTreeMap<String, Vec<u8>> {
    let src = tempfile::tempdir().unwrap();
    phantom::write_phantom(src.path(), slices, size).unwrap();

    let ingestor = Ingestor::open(StorageConfig {
        root: root.to_path_buf(),
        ..StorageConfig::default()
    })
    .await
    .unwrap();

    let mut by_sop = BTreeMap::new();
    for entry in std::fs::read_dir(src.path()).unwrap() {
        let path = entry.unwrap().path();
        let bytes = std::fs::read(&path).unwrap();
        let mut temp = ingestor.create_temp().unwrap();
        temp.write_chunk(&bytes).await.unwrap();
        let spooled = temp.finish().await.unwrap();
        let stored = ingestor
            .ingest(
                spooled,
                IngestSource::Http { remote: None },
                Expectations::default(),
            )
            .await
            .unwrap();
        by_sop.insert(stored.sop_instance_uid, bytes);
    }
    by_sop
}

async fn boot_server(
    root: &std::path::Path,
    auth: AuthConfig,
) -> (
    SocketAddr,
    CancellationToken,
    tokio::task::JoinHandle<anyhow::Result<()>>,
) {
    let mut cfg = Config::default();
    cfg.storage.root = root.to_path_buf();
    cfg.http = HttpConfig {
        addr: "127.0.0.1:0".parse().unwrap(),
        ..HttpConfig::default()
    };
    cfg.dimse.enabled = false;
    cfg.htj2k.mode = slicestream_server::config::Htj2kMode::Off;
    cfg.auth = auth;

    let shutdown = CancellationToken::new();
    let running = start(cfg, shutdown.clone()).await.unwrap();
    (running.http_addr, shutdown, running.task)
}

fn verify_zip_bytes(
    zip_bytes: &[u8],
    expected: &BTreeMap<String, Vec<u8>>,
    expected_method: zip::CompressionMethod,
) {
    let mut archive = zip::ZipArchive::new(Cursor::new(zip_bytes)).expect("valid ZIP archive");
    assert_eq!(archive.len(), expected.len(), "entry count mismatch");
    let mut matched = 0usize;
    for i in 0..archive.len() {
        let mut entry = archive.by_index(i).unwrap();
        assert_eq!(entry.compression(), expected_method);
        let name = entry.name().unwrap().into_owned();
        assert!(
            !name.starts_with('/') && !name.contains(".."),
            "unsafe name {name}"
        );
        let mut buf = Vec::new();
        entry.read_to_end(&mut buf).unwrap();
        let sop = expected
            .keys()
            .find(|sop| name.contains(sop.as_str()))
            .unwrap_or_else(|| panic!("unexpected entry {name}"));
        assert_eq!(&buf, &expected[sop], "byte mismatch for {sop}");
        matched += 1;
    }
    assert_eq!(matched, expected.len());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn study_and_series_zip_export_deflate_store_and_errors() {
    let dir = tempfile::tempdir().unwrap();
    let expected = seed_phantom(dir.path(), 8, 128).await;
    let (addr, shutdown, task) = boot_server(dir.path(), AuthConfig::default()).await;
    let client = Client::builder().no_proxy().build().unwrap();
    let base = format!("http://{addr}");

    // 1. Default (deflate) study ZIP
    let r = client
        .get(format!("{base}/api/studies/{STUDY_UID}/archive"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers().get("content-type").unwrap(), "application/zip");
    assert!(
        r.headers()
            .get("content-disposition")
            .unwrap()
            .to_str()
            .unwrap()
            .contains(".zip")
    );
    let body = r.bytes().await.unwrap();
    verify_zip_bytes(&body, &expected, zip::CompressionMethod::Deflated);

    // 2. Store (uncompressed) series ZIP
    let r = client
        .get(format!(
            "{base}/api/series/{SERIES_UID}/archive?compression=store"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let body = r.bytes().await.unwrap();
    verify_zip_bytes(&body, &expected, zip::CompressionMethod::Stored);

    // 3. Invalid compression -> 400; missing study/series -> 404
    let r = client
        .get(format!(
            "{base}/api/studies/{STUDY_UID}/archive?compression=lz4"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400);

    let r = client
        .get(format!("{base}/api/studies/1.2.999999/archive"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 404);

    let r = client
        .get(format!("{base}/api/series/1.2.999999/archive"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 404);

    shutdown.cancel();
    task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_study_zip_downloads_zero_failure_rate_and_abort_resilience() {
    let dir = tempfile::tempdir().unwrap();
    let expected = Arc::new(seed_phantom(dir.path(), 16, 256).await);
    let (addr, shutdown, task) = boot_server(dir.path(), AuthConfig::default()).await;
    let client = Arc::new(Client::builder().no_proxy().build().unwrap());
    let base = Arc::new(format!("http://{addr}"));

    // Phase A: 24 concurrent downloads (12 deflate + 12 store) must achieve 0% failure rate.
    let mut handles = Vec::new();
    for i in 0..24usize {
        let client = Arc::clone(&client);
        let base = Arc::clone(&base);
        let expected = Arc::clone(&expected);
        handles.push(tokio::spawn(async move {
            let (mode, method) = if i % 2 == 0 {
                ("deflate", zip::CompressionMethod::Deflated)
            } else {
                ("store", zip::CompressionMethod::Stored)
            };
            let url = format!("{base}/api/studies/{STUDY_UID}/archive?compression={mode}");
            let resp = client.get(url).send().await?;
            if resp.status() != 200 {
                anyhow::bail!("unexpected status {}", resp.status());
            }
            let bytes = resp.bytes().await?;
            verify_zip_bytes(&bytes, &expected, method);
            Ok::<(), anyhow::Error>(())
        }));
    }

    let mut failures = 0usize;
    for h in handles {
        if let Err(e) = h.await.unwrap() {
            eprintln!("concurrent download failed: {e:#}");
            failures += 1;
        }
    }
    assert_eq!(
        failures, 0,
        "expected 0% failure rate under 24 concurrent downloads"
    );

    // Phase B: Simulate 8 aborted mid-stream clients, then verify semaphore permits
    // were released cleanly with another 16 concurrent full downloads (0% failure).
    for _ in 0..8 {
        let resp = client
            .get(format!("{base}/api/studies/{STUDY_UID}/archive"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        drop(resp); // immediately cancel stream
    }

    let mut after_handles = Vec::new();
    for _ in 0..16 {
        let client = Arc::clone(&client);
        let base = Arc::clone(&base);
        let expected = Arc::clone(&expected);
        after_handles.push(tokio::spawn(async move {
            let resp = client
                .get(format!("{base}/api/studies/{STUDY_UID}/archive"))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 200);
            let bytes = resp.bytes().await.unwrap();
            verify_zip_bytes(&bytes, &expected, zip::CompressionMethod::Deflated);
        }));
    }
    for h in after_handles {
        h.await.unwrap();
    }

    shutdown.cancel();
    task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn study_zip_export_enforces_reader_rbac() {
    let dir = tempfile::tempdir().unwrap();
    let expected = seed_phantom(dir.path(), 4, 64).await;
    let auth = AuthConfig {
        enabled: true,
        static_tokens: vec![
            StaticToken {
                token: "reader-tok".into(),
                subject: "alice".into(),
                roles: vec!["reader".into()],
            },
            StaticToken {
                token: "writer-only-tok".into(),
                subject: "ingestor".into(),
                roles: vec!["writer".into()],
            },
        ],
        ..AuthConfig::default()
    };
    let (addr, shutdown, task) = boot_server(dir.path(), auth).await;
    let client = Client::builder().no_proxy().build().unwrap();
    let url = format!("http://{addr}/api/studies/{STUDY_UID}/archive");

    // Unauthenticated -> 401
    assert_eq!(client.get(&url).send().await.unwrap().status(), 401);

    // Reader -> 200 + valid ZIP
    let r = client
        .get(&url)
        .bearer_auth("reader-tok")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let body = r.bytes().await.unwrap();
    verify_zip_bytes(&body, &expected, zip::CompressionMethod::Deflated);

    shutdown.cancel();
    task.await.unwrap().unwrap();
}
