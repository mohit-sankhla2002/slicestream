//! Streaming ZIP archive export for studies and series:
//! `GET /api/studies/{uid}/archive` and `GET /api/series/{uid}/archive`.
//!
//! Produces a standard PKZIP / ZIP64 stream with zero temporary files on disk:
//! - Small/normal DICOM instances (`<= STREAM_THRESHOLD_BYTES`) are read and
//!   compressed in a bounded parallel prefetch pipeline (`buffered(4)`), gated
//!   by a global CPU semaphore so high concurrent download counts never thrash
//!   threads or spike memory.
//! - Larger instances stream chunk-by-chunk with PKZIP Data Descriptors so
//!   multi-gigabyte multi-frame blobs stay in O(1) RAM.

use std::collections::HashSet;
use std::io;
use std::sync::{Arc, OnceLock};

use axum::body::{Body, Bytes};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use futures_util::{StreamExt, stream};
use serde::Deserialize;
use slicestream_archive::{PreparedZipEntry, ZipCompression, ZipStreamWriter};
use slicestream_store::{BlobHash, BlobKind, BlobStore, InstanceRef, Scope};
use tokio::sync::Semaphore;

use crate::AppState;
use crate::routes::internal_error;

/// Instances larger than this threshold stream chunk-by-chunk via PKZIP Data
/// Descriptors rather than buffering a single entry in RAM during compression.
const STREAM_THRESHOLD_BYTES: u64 = 8 * 1024 * 1024;

/// Number of entries prefetched/compressed concurrently per active archive stream.
const PER_STREAM_PREFETCH: usize = 4;

/// Global semaphore bounding concurrent ZIP entry read+compress jobs across all
/// active downloads so 16–64 concurrent downloads never oversubscribe CPU or RAM.
fn zip_worker_semaphore() -> &'static Arc<Semaphore> {
    static SEM: OnceLock<Arc<Semaphore>> = OnceLock::new();
    SEM.get_or_init(|| {
        let cores = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);
        let permits = (cores * 2).clamp(4, 32);
        Arc::new(Semaphore::new(permits))
    })
}

/// Query parameters for `GET /api/studies/{uid}/archive` and
/// `GET /api/series/{uid}/archive`.
#[derive(Debug, Default, Deserialize)]
pub struct ArchiveDownloadQuery {
    /// Compression method: `deflate` (default) or `store` (uncompressed).
    pub compression: Option<String>,
}

impl ArchiveDownloadQuery {
    fn resolve_compression(&self) -> Result<ZipCompression, &'static str> {
        match self.compression.as_deref() {
            None => Ok(ZipCompression::Deflate),
            Some(s) => ZipCompression::parse(s)
                .ok_or("unsupported compression parameter; expected 'deflate' or 'store'"),
        }
    }
}

/// `GET /api/studies/{uid}/archive`: stream all DICOM instances of a study as a ZIP archive.
pub async fn download_study_archive(
    State(state): State<Arc<AppState>>,
    Path(uid): Path<String>,
    Query(query): Query<ArchiveDownloadQuery>,
) -> Response {
    let compression = match query.resolve_compression() {
        Ok(c) => c,
        Err(msg) => return (StatusCode::BAD_REQUEST, msg).into_response(),
    };
    let instances = match state
        .ingestor
        .index()
        .find_instances(&Scope::Study(uid.clone()))
        .await
    {
        Ok(v) if v.is_empty() => return StatusCode::NOT_FOUND.into_response(),
        Ok(v) => v,
        Err(e) => return internal_error(&anyhow::Error::new(e)),
    };
    stream_archive(state, &uid, instances, compression).await
}

/// `GET /api/series/{uid}/archive`: stream all DICOM instances of a series as a ZIP archive.
pub async fn download_series_archive(
    State(state): State<Arc<AppState>>,
    Path(uid): Path<String>,
    Query(query): Query<ArchiveDownloadQuery>,
) -> Response {
    let compression = match query.resolve_compression() {
        Ok(c) => c,
        Err(msg) => return (StatusCode::BAD_REQUEST, msg).into_response(),
    };
    let instances = match state.ingestor.index().find_series_instances(&uid).await {
        Ok(v) if v.is_empty() => return StatusCode::NOT_FOUND.into_response(),
        Ok(v) => v,
        Err(e) => return internal_error(&anyhow::Error::new(e)),
    };
    stream_archive(state, &uid, instances, compression).await
}

struct ArchivePlanItem {
    entry_name: String,
    blob: BlobHash,
}

enum ReadyItem {
    Prepared(PreparedZipEntry),
    LargeStream { entry_name: String, blob: BlobHash },
}

fn sanitize_component(raw: &str, fallback: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_') {
                c
            } else {
                '_'
            }
        })
        .collect();
    let trimmed = cleaned.trim_matches('.');
    if trimmed.is_empty() {
        fallback.to_owned()
    } else {
        trimmed.chars().take(96).collect()
    }
}

fn build_plan(instances: Vec<InstanceRef>) -> Vec<ArchivePlanItem> {
    let mut seen = HashSet::with_capacity(instances.len());
    let mut plan = Vec::with_capacity(instances.len());
    for (idx, inst) in instances.into_iter().enumerate() {
        let st = sanitize_component(&inst.study_uid, "study");
        let se = sanitize_component(&inst.series_uid, "series");
        let sop = sanitize_component(&inst.sop_uid, "instance");
        let mut name = format!("{st}/{se}/{:06}_{sop}.dcm", idx + 1);
        if !seen.insert(name.clone()) {
            name = format!("{st}/{se}/{:06}_{sop}_{}.dcm", idx + 1, inst.id);
            seen.insert(name.clone());
        }
        plan.push(ArchivePlanItem {
            entry_name: name,
            blob: inst.blob,
        });
    }
    plan
}

/// Prepare one entry (reading & optionally compressing off-thread under the
/// global worker semaphore), or defer to chunk-streaming for blobs over
/// [`STREAM_THRESHOLD_BYTES`].
async fn prepare_item(
    blobs: BlobStore,
    item: ArchivePlanItem,
    compression: ZipCompression,
) -> io::Result<ReadyItem> {
    let permit = Arc::clone(zip_worker_semaphore())
        .acquire_owned()
        .await
        .map_err(|_| io::Error::other("zip worker semaphore closed"))?;
    let local = blobs.local_file(&item.blob, BlobKind::Dicom).await?;
    let size = tokio::fs::metadata(local.path()).await?.len();
    if size > STREAM_THRESHOLD_BYTES {
        drop(permit);
        drop(local);
        return Ok(ReadyItem::LargeStream {
            entry_name: item.entry_name,
            blob: item.blob,
        });
    }
    let name = item.entry_name;
    let entry = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let raw = std::fs::read(local.path())?;
        drop(local);
        match compression {
            ZipCompression::Store => Ok(PreparedZipEntry::from_owned_store(name, raw)),
            ZipCompression::Deflate => PreparedZipEntry::from_raw(name, &raw, compression),
        }
    })
    .await
    .map_err(|e| io::Error::other(format!("zip worker join error: {e}")))??;
    Ok(ReadyItem::Prepared(entry))
}

async fn stream_archive(
    state: Arc<AppState>,
    label_uid: &str,
    instances: Vec<InstanceRef>,
    compression: ZipCompression,
) -> Response {
    let blobs = state.ingestor.blobs().clone();
    let mut plan = build_plan(instances).into_iter();
    let Some(first_item) = plan.next() else {
        return StatusCode::NOT_FOUND.into_response();
    };

    // Pre-flight the first entry before emitting HTTP 200 headers so missing or
    // unreadable blobs map to 500 rather than a truncated 200 ZIP stream.
    let first_ready = match prepare_item(blobs.clone(), first_item, compression).await {
        Ok(item) => item,
        Err(e) => {
            tracing::error!(error = %e, "archive export preflight failed");
            return internal_error(&anyhow::Error::new(e));
        }
    };

    let remaining: Vec<ArchivePlanItem> = plan.collect();
    let blobs_for_stream = blobs.clone();
    let (tx, rx) = tokio::sync::mpsc::channel::<io::Result<Bytes>>(8);

    tokio::spawn(async move {
        let mut writer = ZipStreamWriter::new();

        if emit_ready(
            &tx,
            &mut writer,
            &blobs_for_stream,
            first_ready,
            compression,
        )
        .await
        .is_err()
        {
            return;
        }

        let mut prefetched = stream::iter(remaining)
            .map(|item| {
                let blobs = blobs_for_stream.clone();
                async move { prepare_item(blobs, item, compression).await }
            })
            .buffered(PER_STREAM_PREFETCH);

        while let Some(res) = prefetched.next().await {
            match res {
                Ok(ready) => {
                    if emit_ready(&tx, &mut writer, &blobs_for_stream, ready, compression)
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
                Err(e) => {
                    tracing::error!(error = %e, "archive export entry failed mid-stream");
                    let _ = tx.send(Err(e)).await;
                    return;
                }
            }
        }

        let trailer = writer.finish();
        let _ = tx.send(Ok(Bytes::from(trailer))).await;
    });

    let body_stream = stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });

    let filename = format!("{}.zip", sanitize_component(label_uid, "archive"));
    let mut res = Response::new(Body::from_stream(body_stream));
    let headers = res.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/zip"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    if let Ok(cd) = HeaderValue::from_str(&format!("attachment; filename=\"{filename}\"")) {
        headers.insert(header::CONTENT_DISPOSITION, cd);
    }
    res
}

async fn emit_ready(
    tx: &tokio::sync::mpsc::Sender<io::Result<Bytes>>,
    writer: &mut ZipStreamWriter,
    blobs: &BlobStore,
    ready: ReadyItem,
    compression: ZipCompression,
) -> Result<(), ()> {
    match ready {
        ReadyItem::Prepared(entry) => {
            let chunk = writer.write_prepared(entry);
            tx.send(Ok(Bytes::from(chunk))).await.map_err(|_| ())
        }
        ReadyItem::LargeStream { entry_name, blob } => {
            let (_len, mut blob_stream) = match blobs.read_stream(&blob, BlobKind::Dicom).await {
                Ok(s) => s,
                Err(e) => {
                    let _ = tx.send(Err(e)).await;
                    return Err(());
                }
            };
            let (hdr, mut st) = writer.begin_streaming(entry_name, compression);
            tx.send(Ok(Bytes::from(hdr))).await.map_err(|_| ())?;
            while let Some(res) = blob_stream.next().await {
                match res {
                    Ok(chunk) => match writer.write_streaming_chunk(&mut st, &chunk) {
                        Ok(out) if !out.is_empty() => {
                            tx.send(Ok(Bytes::from(out))).await.map_err(|_| ())?;
                        }
                        Ok(_) => {}
                        Err(e) => {
                            let _ = tx.send(Err(e)).await;
                            return Err(());
                        }
                    },
                    Err(e) => {
                        let _ = tx.send(Err(e)).await;
                        return Err(());
                    }
                }
            }
            match writer.finish_streaming(st) {
                Ok(tail) => tx.send(Ok(Bytes::from(tail))).await.map_err(|_| ()),
                Err(e) => {
                    let _ = tx.send(Err(e)).await;
                    Err(())
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_component_strips_traversal_and_unsafe_chars() {
        assert_eq!(sanitize_component("1.2.840.10008", "x"), "1.2.840.10008");
        assert_eq!(sanitize_component("../etc/passwd", "x"), "_etc_passwd");
        assert_eq!(sanitize_component("...", "fallback"), "fallback");
    }

    #[test]
    fn compression_query_parses_defaults_and_rejects_unknown() {
        assert_eq!(
            ArchiveDownloadQuery::default().resolve_compression(),
            Ok(ZipCompression::Deflate)
        );
        assert_eq!(
            ArchiveDownloadQuery {
                compression: Some("store".into())
            }
            .resolve_compression(),
            Ok(ZipCompression::Store)
        );
        assert!(
            ArchiveDownloadQuery {
                compression: Some("brotli".into())
            }
            .resolve_compression()
            .is_err()
        );
    }
}
