//! The in-memory frame cache behind WADO-RS frames and the plain frame
//! endpoint, against the router on an ephemeral port. Instances are
//! synthesized (no real patient data).

mod support;

use std::net::SocketAddr;
use std::sync::Arc;

use slicestream_core::SchedulerConfig;
use slicestream_server::config::{Config, HttpConfig};
use slicestream_server::frame_cache::FrameCacheStats;
use slicestream_server::prod::ProdState;
use slicestream_server::{AppState, SeriesCatalog, app};
use slicestream_store::{DuplicatePolicy, Ingestor, StorageConfig};
use support::{IMAGE_SERIES, IMAGE_STUDY, Reply, http_get, image_sop, native_image, parts, stow};
use tokio_util::sync::CancellationToken;

const OCTET: &str = "multipart/related; type=\"application/octet-stream\"";
const FRAMES: u32 = 3;
const SIZE: u16 = 32;

struct Harness {
    addr: SocketAddr,
    state: Arc<AppState>,
    shutdown: CancellationToken,
    _dir: tempfile::TempDir,
}

impl Harness {
    async fn start(configure: impl FnOnce(&mut Config)) -> Harness {
        let dir = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        configure(&mut config);
        let ingestor = Ingestor::open(StorageConfig {
            root: dir.path().join("store"),
            on_duplicate: DuplicatePolicy::Overwrite,
            ..StorageConfig::default()
        })
        .await
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let catalog = SeriesCatalog::new(Arc::clone(&ingestor));
        catalog.spawn_invalidator();
        let prod = ProdState::from_config(&config);
        prod.frame_cache.spawn_invalidator(&ingestor);
        let state = Arc::new(AppState {
            catalog,
            ingestor,
            scheduler: SchedulerConfig::default(),
            http: HttpConfig {
                addr,
                web_dir: dir.path().join("web"),
                ..HttpConfig::default()
            },
            dicomweb: Default::default(),
            htj2k: Default::default(),
            metrics: None,
            gauges: Default::default(),
            archives: None,
            prod,
        });
        let shutdown = CancellationToken::new();
        tokio::spawn(
            axum::serve(listener, app(Arc::clone(&state)))
                .with_graceful_shutdown(shutdown.clone().cancelled_owned())
                .into_future(),
        );
        Harness {
            addr,
            state,
            shutdown,
            _dir: dir,
        }
    }

    fn stats(&self) -> FrameCacheStats {
        self.state.prod.frame_cache.stats()
    }

    async fn stow(&self, file: Vec<u8>) {
        let r = stow(self.addr, "/dicom-web/studies", &[file], &[]).await;
        assert_eq!(r.status, 200, "{}", r.text());
    }

    async fn frame(&self, number: u32) -> Reply {
        let path = format!(
            "/dicom-web/studies/{IMAGE_STUDY}/series/{IMAGE_SERIES}/instances/{}/frames/{number}",
            image_sop(1)
        );
        http_get(self.addr, &path, &[("Accept", OCTET)]).await
    }

    /// The stats, once the background scan has recorded the frame table
    /// (frames of unscanned instances are parsed and never cached).
    async fn wait_scanned(&self) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let rows = self
                .state
                .ingestor
                .index()
                .series_slices(IMAGE_SERIES)
                .await
                .unwrap();
            if !rows.is_empty() && rows.iter().all(|r| r.frames.is_some()) {
                return;
            }
            assert!(std::time::Instant::now() < deadline, "never scanned");
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

fn frame_len() -> usize {
    SIZE as usize * SIZE as usize * 2
}

/// 16-bit pixels; `seed` makes the content (and so the blob) differ.
fn pixels(seed: u8) -> Vec<u8> {
    (0..FRAMES as usize * frame_len())
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
        .collect()
}

fn instance(seed: u8) -> Vec<u8> {
    native_image(&image_sop(1), FRAMES, SIZE, SIZE, 16, pixels(seed))
}

fn single_part(r: &Reply) -> Vec<u8> {
    assert_eq!(r.status, 200, "{}", r.text());
    let p = parts(r);
    assert_eq!(p.len(), 1);
    p.into_iter().next().unwrap().1
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_frame_is_served_from_cache_with_identical_bytes() {
    let h = Harness::start(|_| {}).await;
    h.stow(instance(1)).await;
    h.wait_scanned().await;
    let expected = &pixels(1)[frame_len()..2 * frame_len()];

    assert_eq!(h.stats().misses, 0);
    let first = single_part(&h.frame(2).await);
    assert_eq!(first, expected);
    let s = h.stats();
    assert_eq!(
        (s.misses, s.hits, s.inserts, s.entries),
        (1, 0, 1, 1),
        "{s:?}"
    );

    let second = single_part(&h.frame(2).await);
    assert_eq!(second, first, "a cached frame must not change the bytes");
    let s = h.stats();
    assert_eq!((s.misses, s.hits, s.entries), (1, 1, 1), "{s:?}");
    assert_eq!(s.max_bytes, 256 << 20);
    assert!(s.bytes >= frame_len() as u64);

    // The plain frame endpoint reads the same stored bytes: a hit too.
    let series_index = 1; // frame 2 of the only instance
    let r = http_get(
        h.addr,
        &format!("/api/series/{IMAGE_SERIES}/frames/{series_index}"),
        &[],
    )
    .await;
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(r.body, expected);
    let s = h.stats();
    assert_eq!((s.misses, s.hits), (1, 2), "{s:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overwritten_instance_is_never_served_stale() {
    let h = Harness::start(|_| {}).await;
    h.stow(instance(1)).await;
    h.wait_scanned().await;
    assert_eq!(single_part(&h.frame(1).await), &pixels(1)[..frame_len()]);
    assert_eq!(single_part(&h.frame(1).await), &pixels(1)[..frame_len()]);
    assert_eq!(h.stats().entries, 1);

    // Same SOP Instance UID, new content: the store event releases the
    // old entry, and the new blob is a new key anyway.
    h.stow(instance(2)).await;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while h.stats().entries != 0 {
        assert!(std::time::Instant::now() < deadline, "not invalidated");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    h.wait_scanned().await;
    assert_eq!(single_part(&h.frame(1).await), &pixels(2)[..frame_len()]);
    assert_eq!(single_part(&h.frame(1).await), &pixels(2)[..frame_len()]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disabled_cache_keeps_nothing() {
    let h = Harness::start(|c| c.frame_cache.enabled = false).await;
    h.stow(instance(1)).await;
    h.wait_scanned().await;
    let a = single_part(&h.frame(3).await);
    let b = single_part(&h.frame(3).await);
    assert_eq!(a, b);
    assert_eq!(a, &pixels(1)[2 * frame_len()..]);
    assert_eq!(h.stats(), FrameCacheStats::default());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn frames_over_the_entry_limit_bypass() {
    // An eighth of the budget is less than one frame.
    let h = Harness::start(|c| c.frame_cache.max_bytes = 8 * frame_len() as u64).await;
    h.stow(instance(1)).await;
    h.wait_scanned().await;
    let a = single_part(&h.frame(1).await);
    let b = single_part(&h.frame(1).await);
    assert_eq!(a, b);
    let s = h.stats();
    assert_eq!(
        (s.entries, s.inserts, s.hits, s.misses),
        (0, 0, 0, 2),
        "{s:?}"
    );
}
