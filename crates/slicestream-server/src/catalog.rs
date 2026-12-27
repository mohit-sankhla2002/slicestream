//! Series catalog backed by the storage index.
//!
//! A [`Series`] is built from index rows on first use and cached. Each
//! [`StoredEvent`](slicestream_store::StoredEvent) drops the affected entry, so
//! newly stored slices are streamable at once, and slices scanned after they
//! were stored are read with their new frame table.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use slicestream_core::series::SeriesSummary;
use slicestream_core::{Frame, Series, SliceRef};
use slicestream_store::{BlobHash, BlobKind, Ingestor, SeriesRow};
use tokio::sync::RwLock;
use tokio::sync::broadcast::error::RecvError;

const EXPLICIT_BIG_ENDIAN: &str = "1.2.840.10008.1.2.2";

struct Entry {
    /// Instance count of the index row this entry was built from.
    instance_count: i64,
    /// `None` when the series has no image frames.
    series: Option<Arc<Series>>,
}

pub struct SeriesCatalog {
    ingestor: Arc<Ingestor>,
    cache: RwLock<HashMap<String, Entry>>,
    /// Bumped on every invalidation. A build that started before an
    /// invalidation is not cached, so it cannot resurrect stale slices.
    generation: AtomicU64,
}

impl SeriesCatalog {
    pub fn new(ingestor: Arc<Ingestor>) -> Arc<Self> {
        Arc::new(SeriesCatalog {
            ingestor,
            cache: RwLock::new(HashMap::new()),
            generation: AtomicU64::new(0),
        })
    }

    /// Summaries of every series with at least one image frame, by UID.
    pub async fn list(&self) -> anyhow::Result<Vec<SeriesSummary>> {
        let rows = self.ingestor.index().list_series().await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in &rows {
            if let Some(series) = self.get_row(row).await? {
                out.push(series.summary());
            }
        }
        out.sort_by(|a, b| a.uid.cmp(&b.uid));
        Ok(out)
    }

    /// The series with this UID, or `None` if it is unknown or has no image frames.
    pub async fn get(&self, series_uid: &str) -> anyhow::Result<Option<Arc<Series>>> {
        if let Some(e) = self.cache.read().await.get(series_uid) {
            return Ok(e.series.clone());
        }
        let rows = self.ingestor.index().list_series().await?;
        match rows.iter().find(|r| r.series_instance_uid == series_uid) {
            Some(row) => self.get_row(row).await,
            None => Ok(None),
        }
    }

    /// Cached series for `row`, rebuilt if missing or if the index has a
    /// different instance count (a backstop in case an invalidation was
    /// missed).
    async fn get_row(&self, row: &SeriesRow) -> anyhow::Result<Option<Arc<Series>>> {
        if let Some(e) = self.cache.read().await.get(&row.series_instance_uid)
            && e.instance_count == row.instance_count
        {
            return Ok(e.series.clone());
        }
        let generation = self.generation.load(Ordering::Acquire);
        let series = self.build(row).await?;
        let mut cache = self.cache.write().await;
        if self.generation.load(Ordering::Acquire) == generation {
            cache.insert(
                row.series_instance_uid.clone(),
                Entry {
                    instance_count: row.instance_count,
                    series: series.clone(),
                },
            );
        }
        Ok(series)
    }

    async fn build(&self, row: &SeriesRow) -> anyhow::Result<Option<Arc<Series>>> {
        let rows = self
            .ingestor
            .index()
            .series_slices(&row.series_instance_uid)
            .await?;
        let blobs = self.ingestor.blobs();
        let mut slices = Vec::new();
        for r in rows {
            let path = blobs.path_of(&r.blob, BlobKind::Dicom);
            // With a frame table, frames are read with `pread` instead of a
            // whole-file parse. Big-endian data keeps the parse: it returns
            // native-endian words where `pread` returns stored bytes, and
            // the bytes sent must not change.
            let table = r
                .frames
                .as_ref()
                .filter(|_| r.frame_info.transfer_syntax != EXPLICIT_BIG_ENDIAN);
            for frame in 0..r.number_of_frames {
                let slice = SliceRef::new(
                    path.clone(),
                    frame,
                    r.frame_info.clone(),
                    r.slice_position,
                    r.instance_number,
                )
                .with_instance(r.id)
                .with_blob(r.blob.0);
                slices.push(match table.and_then(|t| t.location(frame)) {
                    Some(loc) => slice.with_location(loc),
                    None => slice,
                });
            }
        }
        if slices.is_empty() {
            return Ok(None);
        }
        Ok(Some(Arc::new(Series::from_slices(
            row.series_instance_uid.clone(),
            row.series_description.clone(),
            row.modality.clone(),
            slices,
        ))))
    }

    /// Drop the cached entry for `series_uid` (e.g. after a cross-replica
    /// PostgreSQL `LISTEN/NOTIFY` notification or deletion).
    pub async fn invalidate_series(&self, series_uid: &str) {
        self.invalidate(Some(series_uid)).await;
    }

    /// Drop every cached series entry.
    pub async fn invalidate_all(&self) {
        self.invalidate(None).await;
    }

    async fn invalidate(&self, series_uid: Option<&str>) {
        let mut cache = self.cache.write().await;
        self.generation.fetch_add(1, Ordering::AcqRel);
        match series_uid {
            Some(uid) => {
                cache.remove(uid);
            }
            None => cache.clear(),
        }
    }

    /// Drop cache entries as instances are stored or deleted. On a lagged
    /// receiver the whole cache is cleared. The task ends when the catalog is
    /// dropped or the ingestor closes its event channels.
    pub fn spawn_invalidator(self: &Arc<Self>) {
        let mut events = self.ingestor.subscribe();
        let mut deleted = self.ingestor.subscribe_deleted();
        let weak: Weak<Self> = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut stored_open = true;
            let mut deleted_open = true;
            while stored_open || deleted_open {
                tokio::select! {
                    event = events.recv(), if stored_open => {
                        let Some(catalog) = weak.upgrade() else { break };
                        match event {
                            Ok(e) => catalog.invalidate(Some(&e.series_instance_uid)).await,
                            Err(RecvError::Lagged(n)) => {
                                tracing::warn!(missed = n, "catalog invalidator lagged; clearing cache");
                                catalog.invalidate(None).await;
                            }
                            Err(RecvError::Closed) => stored_open = false,
                        }
                    }
                    event = deleted.recv(), if deleted_open => {
                        let Some(catalog) = weak.upgrade() else { break };
                        match event {
                            Ok(e) => {
                                if e.series_uids.is_empty() {
                                    catalog.invalidate(None).await;
                                } else {
                                    for uid in &e.series_uids {
                                        catalog.invalidate(Some(uid)).await;
                                    }
                                }
                            }
                            Err(RecvError::Lagged(n)) => {
                                tracing::warn!(missed = n, "catalog delete invalidator lagged; clearing cache");
                                catalog.invalidate(None).await;
                            }
                            Err(RecvError::Closed) => deleted_open = false,
                        }
                    }
                }
            }
        });
    }
}

/// Load one frame of `series` using [`BlobStore`](slicestream_store::BlobStore)
/// asynchronously when the slice has a recorded blob hash, falling back to
/// [`Series::load_frame`] otherwise.
pub async fn load_slice_frame(
    ingestor: &Ingestor,
    series: &Arc<Series>,
    index: usize,
) -> slicestream_core::Result<Frame> {
    let slice = series.slice(index)?;
    if let Some(raw) = slice.blob() {
        let hash = BlobHash(raw);
        if let Some(loc) = slice.location() {
            let data = ingestor
                .blobs()
                .read_frame_at(&hash, BlobKind::Dicom, loc)
                .await?;
            return Ok(Frame {
                index,
                info: slice.info.clone(),
                data,
            });
        }
        let local = ingestor
            .blobs()
            .local_file(&hash, BlobKind::Dicom)
            .await
            .map_err(|source| slicestream_core::Error::Io {
                path: slice.path.clone(),
                source,
            })?;
        let err_path = slice.path.clone();
        let (frame, info) = (slice.frame, slice.info.clone());
        let info_ret = info.clone();
        let data = tokio::task::spawn_blocking(move || {
            let data = slicestream_core::frame::read_frame_bytes(local.path(), frame, &info);
            drop(local);
            data
        })
        .await
        .map_err(|e| slicestream_core::Error::Io {
            path: err_path,
            source: std::io::Error::other(e),
        })??;
        return Ok(Frame {
            index,
            info: info_ret,
            data,
        });
    }
    let series = Arc::clone(series);
    let err_path = slice.path.clone();
    tokio::task::spawn_blocking(move || series.load_frame(index))
        .await
        .map_err(|e| slicestream_core::Error::Io {
            path: err_path,
            source: std::io::Error::other(e),
        })?
}
