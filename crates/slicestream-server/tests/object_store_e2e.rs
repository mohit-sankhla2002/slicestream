//! End-to-end integration tests for `object_store` (`InMemory`) + `TieredCache`
//! across ingest, DICOMweb (QIDO-RS / WADO-RS / bulk / Range), `/api/series`,
//! WebSocket streaming (plain + progressive HTJ2K), `/api/metrics`, and startup
//! `recover()`. Every DICOM instance is synthesized here (no real patient data).
#![forbid(unsafe_code)]

#[allow(dead_code)]
#[path = "../../slicestream-core/examples/make_phantom.rs"]
mod phantom;

mod support;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::serve::ListenerExt;
use dicom_core::{DataElement, PrimitiveValue, Tag, VR};
use dicom_dictionary_std::tags;
use futures_util::{SinkExt, StreamExt, TryStreamExt};
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{Error as ObjectStoreError, ObjectMeta, ObjectStore, PutPayload};
use serde_json::Value;
use slicestream_codec::{HTJ2K_RPCL, decode_full, samples};
use slicestream_core::SchedulerConfig;
use slicestream_core::protocol::decode_frame;
use slicestream_server::config::{DicomwebConfig, Htj2kConfig, Htj2kMode, HttpConfig};
use slicestream_server::metrics::{Gauges, MetricsSources, spawn_sampler};
use slicestream_server::{AppState, SeriesCatalog, app};
use slicestream_store::{
    BULK_BINARY_MIN, BlobHash, BlobKind, Ingestor, ObjectStoreConfig, StorageBackend,
    StorageConfig, TieredCacheConfig,
};
use support::{
    IMAGE_SERIES, IMAGE_STUDY, Reply, dicom_sized, http_get, http_request, image, image_sop,
    part10, parts, stow,
};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use tokio_util::sync::CancellationToken;

const PREFIX: &str = "test-prefix";
const EXPLICIT_LE: &str = "1.2.840.10008.1.2.1";
const PHANTOM_STUDY: &str = "2.25.1000000000000000000000000000002";
const PHANTOM_SERIES: &str = "2.25.1000000000000000000000000000001";
const PRIVATE_BULK_TAG_STR: &str = "00091001";

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

fn phantom_sop(z: usize) -> String {
    format!("2.25.1000000000000000000000000001{z:05}")
}

/// Deterministic 12-bit noise, little-endian 16-bit samples.
fn noise(len: usize) -> Vec<u8> {
    let mut x: u32 = 0x9E37_79B9;
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        out.extend_from_slice(&((x & 0x0FFF) as u16).to_le_bytes());
    }
    out.truncate(len);
    out
}

/// Deterministic bulk payload strictly larger than `BULK_BINARY_MIN`.
fn bulk_payload(len: usize) -> Vec<u8> {
    assert!(len > BULK_BINARY_MIN as usize);
    (0..len).map(|i| ((i * 13 + 7) % 251) as u8).collect()
}

/// Multi-frame 16-bit native image with a private OB bulk element > `BULK_BINARY_MIN`.
fn native_image_with_bulk(
    sop: &str,
    frames: u32,
    size: u16,
    pixels: Vec<u8>,
    bulk: Vec<u8>,
) -> Vec<u8> {
    let mut obj = image(sop, frames, size, size, 16);
    obj.put(DataElement::new(
        Tag(0x0009, 0x0010),
        VR::LO,
        PrimitiveValue::from("SLICESTREAM OBJECT STORE TEST"),
    ));
    obj.put(DataElement::new(
        Tag(0x0009, 0x1001),
        VR::OB,
        PrimitiveValue::from(bulk),
    ));
    obj.put(DataElement::new(
        tags::PIXEL_DATA,
        VR::OW,
        PrimitiveValue::from(pixels),
    ));
    part10(obj, EXPLICIT_LE)
}

fn walk_files(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return out;
    };
    for entry in entries {
        let path = entry.unwrap().path();
        if path.is_dir() {
            out.extend(walk_files(&path));
        } else {
            out.push(path);
        }
    }
    out
}

async fn list_store_keys(store: &InMemory) -> Vec<String> {
    let metas: Vec<ObjectMeta> = store.list(None).try_collect().await.unwrap();
    let mut keys: Vec<String> = metas.into_iter().map(|m| m.location.to_string()).collect();
    keys.sort();
    keys
}

/// Test server backed by `Ingestor::open_with_object_store` over an `InMemory`
/// store, with `axum::serve` on `127.0.0.1:0` and `Metrics::spawn_sampler`.
struct Harness {
    addr: SocketAddr,
    store: Arc<InMemory>,
    ingestor: Arc<Ingestor>,
    storage_cfg: StorageConfig,
    shutdown: CancellationToken,
    server_task: Option<JoinHandle<std::io::Result<()>>>,
    sampler_task: Option<JoinHandle<()>>,
    dir: Option<tempfile::TempDir>,
}

impl Harness {
    async fn start(cache: TieredCacheConfig, htj2k: Htj2kConfig) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(InMemory::new());
        let storage_cfg = StorageConfig {
            root: dir.path().join("store"),
            backend: StorageBackend::Memory,
            object_store: ObjectStoreConfig {
                prefix: PREFIX.to_owned(),
                ..ObjectStoreConfig::default()
            },
            cache,
            ..StorageConfig::default()
        };
        let ingestor = Ingestor::open_with_object_store(
            storage_cfg.clone(),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            PREFIX.to_owned(),
        )
        .await
        .unwrap();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let listener = listener.tap_io(|tcp| {
            let _ = tcp.set_nodelay(true);
        });

        let shutdown = CancellationToken::new();
        let gauges = Arc::new(Gauges::default());
        let (metrics, sampler_task) = spawn_sampler(
            MetricsSources {
                ingestor: Arc::clone(&ingestor),
                gauges: Arc::clone(&gauges),
                dimse_active: None,
                dimse_max: None,
                http_addr: addr,
                dimse_addr: None,
            },
            shutdown.clone(),
        );

        let catalog = SeriesCatalog::new(Arc::clone(&ingestor));
        catalog.spawn_invalidator();
        let state = Arc::new(AppState {
            catalog,
            ingestor: Arc::clone(&ingestor),
            scheduler: SchedulerConfig::default(),
            http: HttpConfig {
                addr,
                web_dir: dir.path().join("web"),
                ..HttpConfig::default()
            },
            dicomweb: DicomwebConfig::default(),
            htj2k,
            metrics: Some(metrics),
            gauges,
            archives: None,
            prod: Default::default(),
        });

        let router = app(state);
        let server_task = tokio::spawn(
            axum::serve(
                listener,
                router.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(shutdown.clone().cancelled_owned())
            .into_future(),
        );

        Harness {
            addr,
            store,
            ingestor,
            storage_cfg,
            shutdown,
            server_task: Some(server_task),
            sampler_task: Some(sampler_task),
            dir: Some(dir),
        }
    }

    fn root(&self) -> &Path {
        &self.storage_cfg.root
    }

    async fn get(&self, path: &str, headers: &[(&str, &str)]) -> Reply {
        http_get(self.addr, path, headers).await
    }

    async fn post_instance(&self, bytes: &[u8]) -> Reply {
        http_request(
            self.addr,
            "POST",
            "/api/instances",
            &[("Content-Type", "application/dicom")],
            bytes,
        )
        .await
    }

    async fn stow(&self, instances: &[Vec<u8>]) -> Reply {
        stow(self.addr, "/dicom-web/studies", instances, &[]).await
    }

    async fn stop(self) {
        let _ = self.stop_keep_state().await;
    }

    /// Stop the server and sampler, drop the `Ingestor` (releasing `<root>/LOCK`),
    /// and hand back the temp dir, in-memory store, and storage config.
    async fn stop_keep_state(mut self) -> (tempfile::TempDir, Arc<InMemory>, StorageConfig) {
        self.shutdown.cancel();
        if let Some(t) = self.server_task.take() {
            tokio::time::timeout(Duration::from_secs(10), t)
                .await
                .expect("server stops promptly")
                .unwrap()
                .unwrap();
        }
        if let Some(t) = self.sampler_task.take() {
            tokio::time::timeout(Duration::from_secs(10), t)
                .await
                .expect("sampler stops promptly")
                .unwrap();
        }
        let dir = self.dir.take().unwrap();
        let store = Arc::clone(&self.store);
        let cfg = self.storage_cfg.clone();
        drop(self);
        (dir, store, cfg)
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

async fn next_ws_msg(ws: &mut Ws) -> Option<Message> {
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(30), ws.next())
            .await
            .expect("websocket message within 30s")?
            .ok()?;
        match msg {
            Message::Ping(_) | Message::Pong(_) => continue,
            other => return Some(other),
        }
    }
}

async fn ws_binary(ws: &mut Ws) -> Vec<u8> {
    match next_ws_msg(ws).await.expect("websocket open") {
        Message::Binary(b) => b.to_vec(),
        other => panic!("expected binary frame, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ingest_stow_and_api_instances_writes_only_to_object_store() {
    let h = Harness::start(TieredCacheConfig::default(), Htj2kConfig::default()).await;

    let phantom_dir = h.dir.as_ref().unwrap().path().join("phantom");
    phantom::write_phantom(&phantom_dir, 3, 32).unwrap();
    let phantom_bytes: Vec<Vec<u8>> = (1..=3)
        .map(|i| std::fs::read(phantom_dir.join(format!("IM{i:05}.dcm"))).unwrap())
        .collect();

    let bulk = bulk_payload(BULK_BINARY_MIN as usize + 1024);
    let bulk_inst = native_image_with_bulk(&image_sop(1), 1, 64, noise(64 * 64 * 2), bulk);

    // STOW-RS multipart upload of two phantom slices.
    let r = h.stow(&phantom_bytes[..2]).await;
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(
        r.json()["00081199"]["Value"].as_array().map(Vec::len),
        Some(2),
        "{}",
        r.text()
    );

    // Single-instance POST /api/instances for the third phantom slice and bulk instance.
    for bytes in [&phantom_bytes[2], &bulk_inst] {
        let r = h.post_instance(bytes).await;
        assert_eq!(r.status, 200, "{}", r.text());
        assert_eq!(r.json()["status"], "stored", "{}", r.text());
    }

    // Verify all 4 objects exist in InMemory object_store under "test-prefix/objects/..."
    // and nothing was written under `<root>/objects/`.
    let keys = list_store_keys(&h.store).await;
    assert_eq!(keys.len(), 4, "expected 4 objects in store, got {keys:?}");
    for k in &keys {
        assert!(
            k.starts_with("test-prefix/objects/") && k.ends_with(".dcm"),
            "unexpected object key: {k}"
        );
    }
    assert!(
        walk_files(&h.root().join("objects")).is_empty(),
        "local <root>/objects/ must remain empty on object_store backend"
    );
    assert_eq!(h.ingestor.blobs().backend_kind(), "memory");

    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_dicomweb_api_ws_and_progressive_htj2k_over_object_store() {
    let h = Harness::start(
        TieredCacheConfig {
            enabled: true,
            dir: None,
            max_bytes: 32 * 1024 * 1024,
        },
        Htj2kConfig {
            mode: Htj2kMode::Background,
            preview_size: 64,
            ..Htj2kConfig::default()
        },
    )
    .await;

    let phantom_dir = h.dir.as_ref().unwrap().path().join("phantom");
    phantom::write_phantom(&phantom_dir, 3, 32).unwrap();
    let phantom_bytes: Vec<Vec<u8>> = (1..=3)
        .map(|i| std::fs::read(phantom_dir.join(format!("IM{i:05}.dcm"))).unwrap())
        .collect();

    const IMG_SIZE: u16 = 256;
    const IMG_FRAMES: u32 = 2;
    let frame_len = IMG_SIZE as usize * IMG_SIZE as usize * 2;
    let img_pixels = noise(IMG_FRAMES as usize * frame_len);
    let img_frame_pixels: Vec<Vec<u8>> = img_pixels.chunks(frame_len).map(<[u8]>::to_vec).collect();
    let bulk_bytes = bulk_payload(BULK_BINARY_MIN as usize + 1976);
    let img_sop = image_sop(1);
    let img_file = native_image_with_bulk(
        &img_sop,
        IMG_FRAMES,
        IMG_SIZE,
        img_pixels,
        bulk_bytes.clone(),
    );

    assert_eq!(h.stow(&phantom_bytes).await.status, 200);
    assert_eq!(h.post_instance(&img_file).await.status, 200);

    // 1. QIDO-RS: studies, series, instances.
    let r = h.get("/dicom-web/studies", &[]).await;
    assert_eq!(r.status, 200, "{}", r.text());
    let studies = r.json();
    assert_eq!(studies.as_array().unwrap().len(), 2);

    let r = h.get("/dicom-web/series", &[]).await;
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(r.json().as_array().unwrap().len(), 2);

    let r = h.get("/dicom-web/instances", &[]).await;
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(r.json().as_array().unwrap().len(), 4);

    // 2. WADO-RS metadata.
    let img_inst_path =
        format!("/dicom-web/studies/{IMAGE_STUDY}/series/{IMAGE_SERIES}/instances/{img_sop}");
    let r = h.get(&format!("{img_inst_path}/metadata"), &[]).await;
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(r.header("content-type"), Some("application/dicom+json"));
    let meta = r.json();
    let bulk_uri = meta[0][PRIVATE_BULK_TAG_STR]["BulkDataURI"]
        .as_str()
        .expect("bulk data URI in metadata");
    assert!(bulk_uri.ends_with(&format!("/bulk/{PRIVATE_BULK_TAG_STR}")));

    let r = h
        .get(&format!("/dicom-web/studies/{PHANTOM_STUDY}/metadata"), &[])
        .await;
    assert_eq!(r.status, 200);
    assert_eq!(r.json().as_array().unwrap().len(), 3);

    // 3. WADO-RS instance retrieve (single-part and multipart).
    let phantom0_path = format!(
        "/dicom-web/studies/{PHANTOM_STUDY}/series/{PHANTOM_SERIES}/instances/{}",
        phantom_sop(0)
    );
    let r = h
        .get(&phantom0_path, &[("Accept", "application/dicom")])
        .await;
    assert_eq!(r.status, 200, "{}", r.text());
    assert!(
        r.header("content-type")
            .unwrap()
            .starts_with("application/dicom")
            && !r.header("content-type").unwrap().contains("multipart")
    );
    // `write_phantom` writes slice z=0 (`phantom_sop(0)`) to `IM00003.dcm` (index 2).
    assert_eq!(r.body, phantom_bytes[2]);

    let r = h
        .get(
            &phantom0_path,
            &[("Accept", "multipart/related; type=\"application/dicom\"")],
        )
        .await;
    assert_eq!(r.status, 200, "{}", r.text());
    let inst_parts = parts(&r);
    assert_eq!(inst_parts.len(), 1);
    assert_eq!(
        inst_parts[0].0,
        format!("application/dicom; transfer-syntax={EXPLICIT_LE}")
    );
    assert_eq!(inst_parts[0].1, phantom_bytes[2]);

    // 4. WADO-RS frames: stored frame, HTJ2K copy, and HTTP Range 206.
    let frame1_path = format!("{img_inst_path}/frames/1");
    let r = h
        .get(
            &frame1_path,
            &[(
                "Accept",
                "multipart/related; type=\"application/octet-stream\"",
            )],
        )
        .await;
    assert_eq!(r.status, 200, "{}", r.text());
    let stored_parts = parts(&r);
    assert_eq!(stored_parts.len(), 1);
    assert_eq!(stored_parts[0].1, img_frame_pixels[0]);

    // Build HTJ2K copies explicitly and verify `.j2cs` blobs appear in object_store.
    let copied = h.ingestor.copy_batch(100, 2, || false).await.unwrap();
    assert_eq!(copied, 4, "all 4 instances should get HTJ2K copies");
    let keys = list_store_keys(&h.store).await;
    assert!(
        keys.iter()
            .any(|k| k.starts_with("test-prefix/objects/") && k.ends_with(".j2cs")),
        "expected .j2cs copy blobs in object_store: {keys:?}"
    );

    let jphc_accept = "multipart/related; type=\"image/jphc\"";
    let whole = h.get(&frame1_path, &[("Accept", jphc_accept)]).await;
    assert_eq!(whole.status, 200, "{}", whole.text());
    assert_eq!(whole.header("accept-ranges"), Some("bytes"));
    let jphc_parts = parts(&whole);
    assert_eq!(jphc_parts.len(), 1);
    assert_eq!(
        jphc_parts[0].0,
        format!("image/jphc; transfer-syntax={HTJ2K_RPCL}")
    );

    let rows = h
        .ingestor
        .index()
        .series_slices(IMAGE_SERIES)
        .await
        .unwrap();
    let img_info = &rows[0].frame_info;
    assert_eq!(
        decode_full(&jphc_parts[0].1).unwrap(),
        samples(&img_frame_pixels[0], img_info).unwrap()
    );

    // Range: bytes=0-255 -> 206 Partial Content (both multipart and bare).
    let ranged = h
        .get(
            &frame1_path,
            &[("Accept", jphc_accept), ("Range", "bytes=0-255")],
        )
        .await;
    assert_eq!(ranged.status, 206, "{}", ranged.text());
    assert_eq!(
        ranged.header("content-range"),
        Some(format!("bytes 0-255/{}", whole.body.len()).as_str())
    );
    assert_eq!(ranged.header("content-length"), Some("256"));
    assert_eq!(ranged.header("accept-ranges"), Some("bytes"));
    assert_eq!(ranged.body, whole.body[..256]);

    let whole_bare = h.get(&frame1_path, &[("Accept", "image/jphc")]).await;
    assert_eq!(whole_bare.status, 200, "{}", whole_bare.text());
    let ranged_bare = h
        .get(
            &frame1_path,
            &[("Accept", "image/jphc"), ("Range", "bytes=0-255")],
        )
        .await;
    assert_eq!(ranged_bare.status, 206, "{}", ranged_bare.text());
    assert_eq!(
        ranged_bare.header("content-range"),
        Some(format!("bytes 0-255/{}", whole_bare.body.len()).as_str())
    );
    assert_eq!(ranged_bare.body, whole_bare.body[..256]);

    // 5. GET /api/series/{uid}/frames/0 (raw frame).
    let r = h
        .get(&format!("/api/series/{PHANTOM_SERIES}/frames/0"), &[])
        .await;
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(r.header("content-type"), Some("application/octet-stream"));
    assert!(r.header("x-slicestream-frame-info").is_some());
    assert_eq!(r.body, phantom::phantom_pixels(0, 3, 32));

    // 6. Plain WebSocket stream (`/api/series/{uid}/stream`).
    let ws_url = format!("ws://{}/api/series/{PHANTOM_SERIES}/stream", h.addr);
    let (mut ws, _) = tokio_tungstenite::connect_async(ws_url).await.unwrap();
    let hello: Value = match next_ws_msg(&mut ws).await.unwrap() {
        Message::Text(t) => serde_json::from_str(&t).unwrap(),
        other => panic!("expected hello text, got {other:?}"),
    };
    assert_eq!(hello["type"], "series");
    assert!(hello.get("progressive").is_none(), "{hello}");
    ws.send(Message::Text(
        r#"{"type":"cursor","index":1,"velocity":0}"#.into(),
    ))
    .await
    .unwrap();
    let mut seen = Vec::new();
    for _ in 0..3 {
        let msg = ws_binary(&mut ws).await;
        let (header, payload) = decode_frame(&msg).expect("valid plain frame");
        assert_eq!(header.part, None);
        assert_eq!(
            payload,
            phantom::phantom_pixels(header.index, 3, 32).as_slice()
        );
        seen.push(header.index);
    }
    assert_eq!(seen[0], 1);
    seen.sort();
    assert_eq!(seen, [0, 1, 2]);
    drop(ws);

    // 7. Progressive HTJ2K WebSocket stream (`/api/series/{uid}/stream?progressive=htj2k`).
    let prog_url = format!(
        "ws://{}/api/series/{IMAGE_SERIES}/stream?progressive=htj2k",
        h.addr
    );
    let (mut pws, _) = tokio_tungstenite::connect_async(prog_url).await.unwrap();
    let phello: Value = match next_ws_msg(&mut pws).await.unwrap() {
        Message::Text(t) => serde_json::from_str(&t).unwrap(),
        other => panic!("expected hello text, got {other:?}"),
    };
    assert_eq!(phello["type"], "series");
    assert_eq!(phello["progressive"], "htj2k");
    pws.send(Message::Text(
        r#"{"type":"cursor","index":0,"velocity":0}"#.into(),
    ))
    .await
    .unwrap();

    let mut partial: BTreeMap<usize, Vec<u8>> = BTreeMap::new();
    let mut completed: BTreeMap<usize, Vec<u8>> = BTreeMap::new();
    let mut received = 0u64;
    let mut part_count = 0usize;
    let mut sample_info = None;
    while completed.len() < IMG_FRAMES as usize {
        let msg = ws_binary(&mut pws).await;
        let (header, payload) = decode_frame(&msg).expect("valid progressive frame");
        let part = header
            .part
            .expect("progressive message carries part metadata");
        assert_eq!(header.info.transfer_syntax, HTJ2K_RPCL);
        sample_info.get_or_insert_with(|| header.info.clone());
        let buf = partial.entry(header.index).or_default();
        assert_eq!(part.offset, buf.len() as u64, "parts arrive in order");
        buf.extend_from_slice(payload);
        if part.offset + payload.len() as u64 == part.total {
            let whole_codestream = partial.remove(&header.index).unwrap();
            completed.insert(header.index, whole_codestream);
        }
        part_count += 1;
        received += payload.len() as u64;
        pws.send(Message::Text(
            serde_json::json!({"type": "ack", "bytes": received})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    }
    assert!(
        part_count >= IMG_FRAMES as usize * 2,
        "expected preview + final parts"
    );
    let sample_info = sample_info.unwrap();
    for (idx, codestream) in &completed {
        assert_eq!(
            decode_full(codestream).unwrap(),
            samples(&img_frame_pixels[*idx], &sample_info).unwrap(),
            "decoded progressive frame {idx} matches original pixels"
        );
    }
    drop(pws);

    // 8. WADO-RS bulk data: indexed (`offsets_valid = 1`) and unscanned fallback
    // (`scan_version = 0` / `offsets_valid = 0` -> materializes `local_file`).
    let bulk_path = format!("{img_inst_path}/bulk/{PRIVATE_BULK_TAG_STR}");
    let octet_accept = "multipart/related; type=\"application/octet-stream\"";
    let r = h.get(&bulk_path, &[("Accept", octet_accept)]).await;
    assert_eq!(r.status, 200, "{}", r.text());
    let bparts = parts(&r);
    assert_eq!(bparts.len(), 1);
    assert_eq!(bparts[0].1, bulk_bytes);

    // Reset scan metadata and remove any cached local copy of the DICOM blob
    // so the unscanned fallback must materialize the file via `local_file`.
    let pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new().filename(h.root().join("index.sqlite")),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE instance_data SET offsets_valid = 0")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE instances SET scan_version = 0, scan_problem = NULL")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    // Notify the in-memory instance metadata cache that SQLite was mutated externally.
    h.ingestor.bump_content_version();

    let img_blob = rows[0].blob;
    let cached_img_path = h.ingestor.blobs().path_of(&img_blob, BlobKind::Dicom);
    if cached_img_path.exists() {
        std::fs::remove_file(&cached_img_path).unwrap();
    }
    assert!(!cached_img_path.exists());

    let r = h.get(&bulk_path, &[("Accept", octet_accept)]).await;
    assert_eq!(r.status, 200, "{}", r.text());
    let fallback_parts = parts(&r);
    assert_eq!(fallback_parts.len(), 1);
    assert_eq!(fallback_parts[0].1, bulk_bytes);
    assert!(
        cached_img_path.is_file(),
        "unscanned fallback must materialize local_file into cache from object_store"
    );

    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiered_cache_eviction_hot_cold_and_metrics() {
    // 4 equal-sized instances so a budget of `2 * len` fits 2 slices and
    // reliably evicts older entries as slices 3 and 4 arrive.
    let instances: Vec<Vec<u8>> = (1..=4)
        .map(|i| dicom_sized(1, 1, 1, 1000 + i, 8192))
        .collect();
    let slice_len = instances[0].len() as u64;
    assert!(instances.iter().all(|b| b.len() as u64 == slice_len));
    let max_bytes = slice_len * 2;

    let h = Harness::start(
        TieredCacheConfig {
            enabled: true,
            dir: None,
            max_bytes,
        },
        Htj2kConfig::default(),
    )
    .await;

    let study = support::study_uid(1, 1);
    let series = support::series_uid(1, 1, 1);
    let instance_path = |i: u32| {
        format!(
            "/dicom-web/studies/{study}/series/{series}/instances/{}",
            support::sop(1, 1, 1, 1000 + i)
        )
    };

    // Ingest slice 1 -> cached.
    let r = h.post_instance(&instances[0]).await;
    assert_eq!(r.status, 200, "{}", r.text());
    let rows = h.ingestor.index().series_slices(&series).await.unwrap();
    let blob0 = rows[0].blob;
    assert!(
        h.ingestor
            .blobs()
            .path_of(&blob0, BlobKind::Dicom)
            .is_file()
    );

    // Hot reads hit the local disk cache.
    for expected_hits in 1..=2 {
        let r = h
            .get(&instance_path(1), &[("Accept", "application/dicom")])
            .await;
        assert_eq!(r.status, 200, "{}", r.text());
        assert_eq!(r.body, instances[0]);
        let stats = h.ingestor.blobs().cache_stats().unwrap();
        assert_eq!(stats.hits, expected_hits);
        assert_eq!(stats.misses, 0);
    }

    // Ingest slices 2, 3, 4 -> triggers LRU eviction of slice 1 (and 2).
    for bytes in &instances[1..] {
        let r = h.post_instance(bytes).await;
        assert_eq!(r.status, 200, "{}", r.text());
    }

    let stats_after_evict = h.ingestor.blobs().cache_stats().unwrap();
    assert!(
        stats_after_evict.evictions >= 2,
        "expected LRU evictions > 0, got {stats_after_evict:?}"
    );
    assert!(
        stats_after_evict.bytes <= max_bytes,
        "cache bytes {} exceeded max_bytes {max_bytes}",
        stats_after_evict.bytes
    );
    assert!(
        !h.ingestor.blobs().path_of(&blob0, BlobKind::Dicom).exists(),
        "oldest slice must have been evicted from cache"
    );

    // Cold read on evicted slice 1 falls back cleanly to InMemory object_store.
    let r = h
        .get(&instance_path(1), &[("Accept", "application/dicom")])
        .await;
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(r.body, instances[0]);
    let stats_after_miss = h.ingestor.blobs().cache_stats().unwrap();
    assert!(
        stats_after_miss.misses > stats_after_evict.misses,
        "expected cache_misses to increase on evicted blob read: {stats_after_miss:?}"
    );

    // Hot read on slice 4 (still in cache) increments hits again.
    let r = h
        .get(&instance_path(4), &[("Accept", "application/dicom")])
        .await;
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(r.body, instances[3]);
    let stats_after_hit = h.ingestor.blobs().cache_stats().unwrap();
    assert!(
        stats_after_hit.hits > stats_after_miss.hits,
        "expected cache_hits to increase on hot read: {stats_after_hit:?}"
    );

    // Wait for Metrics::spawn_sampler's storage refresh (every 5s) so
    // `/api/metrics` reflects the updated cache hits/misses/bytes.
    let mut metrics_json = None;
    for _ in 0..40 {
        let r = h.get("/api/metrics", &[]).await;
        if r.status == 200 {
            let v = r.json();
            let hits = v["storage"]["cache_hits"].as_u64().unwrap_or(0);
            let misses = v["storage"]["cache_misses"].as_u64().unwrap_or(0);
            if hits >= stats_after_hit.hits && misses >= stats_after_hit.misses {
                metrics_json = Some(v);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let metrics = metrics_json.expect("metrics endpoint reported updated cache stats");
    assert_eq!(metrics["storage"]["backend"], "memory");
    assert!(metrics["storage"]["cache_hits"].as_u64().unwrap() >= stats_after_hit.hits);
    assert!(metrics["storage"]["cache_misses"].as_u64().unwrap() >= stats_after_hit.misses);
    assert!(metrics["storage"]["cache_bytes"].as_u64().unwrap() <= max_bytes);
    assert_eq!(metrics["storage"]["instances"], 4);

    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_recover_removes_orphan_and_prunes_stale_cache() {
    let h = Harness::start(
        TieredCacheConfig {
            enabled: true,
            dir: None,
            max_bytes: 1024 * 1024,
        },
        Htj2kConfig::default(),
    )
    .await;

    let d1 = dicom_sized(1, 1, 1, 1, 1024);
    let d2 = dicom_sized(1, 1, 1, 2, 1024);
    assert_eq!(h.stow(&[d1.clone(), d2.clone()]).await.status, 200);

    let indexed_hashes = h.ingestor.index().blob_hashes().await.unwrap();
    assert_eq!(indexed_hashes.len(), 2);

    // Stop server + drop ingestor so `<root>/LOCK` is released, keeping dir and store.
    let (_dir, store, cfg) = h.stop_keep_state().await;

    // 1. Place an unreferenced orphan object directly in `store`.
    let orphan_hash = BlobHash([0u8; 32]);
    let orphan_hex = orphan_hash.to_hex();
    let orphan_loc = ObjectPath::from(format!(
        "{PREFIX}/objects/{}/{}/{orphan_hex}.dcm",
        &orphan_hex[0..2],
        &orphan_hex[2..4]
    ));
    store
        .put(&orphan_loc, PutPayload::from_static(b"orphan-object-data"))
        .await
        .unwrap();

    // 2. Place a stale cached file in `<root>/cache/objects/...`.
    let mut stale_raw = [0u8; 32];
    stale_raw[0] = 0xaa;
    stale_raw[1] = 0xbb;
    let stale_hash = BlobHash(stale_raw);
    let stale_hex = stale_hash.to_hex();
    let stale_cache_path = cfg
        .root
        .join("cache")
        .join("objects")
        .join("aa")
        .join("bb")
        .join(format!("{stale_hex}.dcm"));
    std::fs::create_dir_all(stale_cache_path.parent().unwrap()).unwrap();
    std::fs::write(&stale_cache_path, b"stale-cached-data").unwrap();
    assert!(stale_cache_path.is_file());

    // Reopen on the same root + store (TieredCache::open scans the stale file)
    // and run startup `recover()`.
    let reopened = Ingestor::open_with_object_store(
        cfg,
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        PREFIX.to_owned(),
    )
    .await
    .unwrap();
    assert!(stale_cache_path.is_file());

    let report = reopened.recover().await.unwrap();
    assert!(
        report.orphans_removed >= 1,
        "expected orphans_removed >= 1, got {report:?}"
    );
    assert!(
        matches!(
            store.get(&orphan_loc).await,
            Err(ObjectStoreError::NotFound { .. })
        ),
        "orphan object must be removed from object_store"
    );
    assert!(
        !stale_cache_path.exists(),
        "stale cached file must be pruned by recover()"
    );

    // Every indexed blob must remain intact in `store` and readable.
    for hash in &indexed_hashes {
        let hex = hash.to_hex();
        let loc = ObjectPath::from(format!(
            "{PREFIX}/objects/{}/{}/{hex}.dcm",
            &hex[0..2],
            &hex[2..4]
        ));
        store
            .head(&loc)
            .await
            .expect("indexed blob intact in store");
        let (len, mut stream) = reopened
            .blobs()
            .read_stream(hash, BlobKind::Dicom)
            .await
            .unwrap();
        let mut bytes = Vec::with_capacity(len as usize);
        while let Some(chunk) = stream.next().await {
            bytes.extend_from_slice(&chunk.unwrap());
        }
        assert!(bytes == d1 || bytes == d2);
    }
}
