//! Unified content-addressed blob store backed by either the local filesystem
//! or an [`object_store::ObjectStore`] with an optional local [`TieredCache`].

use std::collections::HashSet;
use std::fs;
use std::io;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use futures_util::stream::{self, BoxStream};
use futures_util::{StreamExt, TryStreamExt};
use object_store::aws::AmazonS3Builder;
use object_store::azure::MicrosoftAzureBuilder;
use object_store::gcp::GoogleCloudStorageBuilder;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ClientOptions, ObjectStore, PutPayload};
use slicestream_core::FrameLocation;
use slicestream_core::frame::{extract_bits, read_frame_at as core_read_frame_at};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tracing::warn;

use crate::blob::{BlobHash, BlobKind, FsBlobStore, SpoolError, SpooledBlob, TempBlob};
use crate::cache::{CacheStats, TieredCache};
use crate::config::{ObjectStoreConfig, StorageBackend, StorageConfig};

/// Blobs larger than 8 MiB are uploaded via multipart upload.
const MULTIPART_THRESHOLD: u64 = 8 * 1024 * 1024;
/// Part size for multipart uploads (8 MiB).
const MULTIPART_CHUNK: usize = 8 * 1024 * 1024;
/// Chunk size used when streaming blobs and byte ranges (1 MiB).
const STREAM_CHUNK: usize = 1 << 20;

/// Handle to a blob materialized on the local filesystem.
///
/// When `temp` is `true`, the file is removed when this handle is dropped.
#[derive(Debug)]
pub struct LocalBlob {
    path: PathBuf,
    temp: bool,
}

impl LocalBlob {
    /// Path to the local file.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for LocalBlob {
    fn drop(&mut self) {
        if self.temp {
            let _ = fs::remove_file(&self.path);
        }
    }
}

/// Unified content-addressed blob store.
///
/// Cheap to clone and share across tasks (state is behind an `Arc`).
#[derive(Clone, Debug)]
pub struct BlobStore {
    inner: Arc<BlobStoreInner>,
}

#[derive(Debug)]
struct BlobStoreInner {
    spool: FsBlobStore,
    backend: Backend,
}

enum Backend {
    Filesystem(FsBlobStore),
    Object {
        store: Arc<dyn ObjectStore>,
        prefix: String,
        kind: &'static str,
        cache: Option<Arc<TieredCache>>,
    },
}

impl std::fmt::Debug for Backend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Filesystem(fs) => f.debug_tuple("Filesystem").field(fs).finish(),
            Self::Object {
                store,
                prefix,
                kind,
                cache,
            } => f
                .debug_struct("Object")
                .field("store", store)
                .field("prefix", prefix)
                .field("kind", kind)
                .field("has_cache", &cache.is_some())
                .finish(),
        }
    }
}

impl BlobStore {
    /// Open a [`BlobStore`] from [`StorageConfig`].
    pub fn open(cfg: &StorageConfig) -> io::Result<Self> {
        let strict_sync = cfg.durability == crate::StorageDurability::Strict;
        let spool = FsBlobStore::open_with_sync(&cfg.root, strict_sync)?;
        let backend = match cfg.backend {
            StorageBackend::Filesystem => Backend::Filesystem(spool.clone()),
            StorageBackend::S3 => {
                let store = build_s3(&cfg.object_store)?;
                let cache = build_cache(cfg)?;
                Backend::Object {
                    store,
                    prefix: cfg.object_store.prefix.clone(),
                    kind: "s3",
                    cache,
                }
            }
            StorageBackend::Gcs => {
                let store = build_gcs(&cfg.object_store)?;
                let cache = build_cache(cfg)?;
                Backend::Object {
                    store,
                    prefix: cfg.object_store.prefix.clone(),
                    kind: "gcs",
                    cache,
                }
            }
            StorageBackend::Azure => {
                let store = build_azure(&cfg.object_store)?;
                let cache = build_cache(cfg)?;
                Backend::Object {
                    store,
                    prefix: cfg.object_store.prefix.clone(),
                    kind: "azure",
                    cache,
                }
            }
            StorageBackend::Memory => {
                let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
                let cache = build_cache(cfg)?;
                Backend::Object {
                    store,
                    prefix: cfg.object_store.prefix.clone(),
                    kind: "memory",
                    cache,
                }
            }
        };
        Ok(Self {
            inner: Arc::new(BlobStoreInner { spool, backend }),
        })
    }

    /// Construct a [`BlobStore`] wrapping an arbitrary [`ObjectStore`] instance.
    pub fn from_object_store(
        root: &Path,
        store: Arc<dyn ObjectStore>,
        prefix: String,
        kind: &'static str,
        cache: Option<Arc<TieredCache>>,
    ) -> io::Result<Self> {
        let spool = FsBlobStore::open(root)?;
        Ok(Self {
            inner: Arc::new(BlobStoreInner {
                spool,
                backend: Backend::Object {
                    store,
                    prefix,
                    kind,
                    cache,
                },
            }),
        })
    }

    /// Create a new async temp spool file capped at `limit` bytes.
    pub fn create_temp(&self, limit: u64) -> io::Result<TempBlob> {
        self.inner.spool.create_temp(limit)
    }

    /// Synchronously copy `reader` into a temp spool file, hashing as it goes.
    pub fn spool_sync(
        &self,
        reader: &mut dyn io::Read,
        limit: u64,
    ) -> Result<SpooledBlob, SpoolError> {
        self.inner.spool.spool_sync(reader, limit)
    }

    /// Remove every file in the spool `tmp/` directory.
    pub fn sweep_tmp(&self) -> io::Result<usize> {
        self.inner.spool.sweep_tmp()
    }

    /// Short identifier of the active storage backend (e.g. `"filesystem"`, `"s3"`, `"memory"`).
    pub fn backend_kind(&self) -> &'static str {
        match &self.inner.backend {
            Backend::Filesystem(_) => "filesystem",
            Backend::Object { kind, .. } => kind,
        }
    }

    /// Return cache statistics when an object backend has a [`TieredCache`] enabled.
    pub fn cache_stats(&self) -> Option<CacheStats> {
        match &self.inner.backend {
            Backend::Filesystem(_) => None,
            Backend::Object { cache, .. } => cache.as_ref().map(|c| c.stats()),
        }
    }

    /// Local path where `(hash, kind)` lives (or would live in the cache / spool).
    pub fn path_of(&self, hash: &BlobHash, kind: BlobKind) -> PathBuf {
        match &self.inner.backend {
            Backend::Filesystem(fs) => fs.path_of(hash, kind),
            Backend::Object { cache: Some(c), .. } => c.path_of(hash, kind),
            Backend::Object { cache: None, .. } => self.inner.spool.path_of(hash, kind),
        }
    }

    /// Evict cached blobs whose hashes are not in `referenced`.
    pub fn prune_cache(&self, referenced: &HashSet<BlobHash>) -> io::Result<usize> {
        match &self.inner.backend {
            Backend::Filesystem(_) | Backend::Object { cache: None, .. } => Ok(0),
            Backend::Object { cache: Some(c), .. } => c.prune_unreferenced(referenced),
        }
    }

    /// Commit a spooled blob under `kind`, returning its content hash.
    pub async fn commit(&self, spooled: SpooledBlob, kind: BlobKind) -> io::Result<BlobHash> {
        match &self.inner.backend {
            Backend::Filesystem(fs) => {
                let fs = fs.clone();
                tokio::task::spawn_blocking(move || fs.commit(spooled, kind))
                    .await
                    .map_err(io::Error::other)?
            }
            Backend::Object {
                store,
                prefix,
                cache,
                ..
            } => {
                let hash = spooled.hash;
                let len = spooled.len;
                let loc = object_path(prefix, &hash, kind);

                if len <= MULTIPART_THRESHOLD {
                    let bytes = tokio::fs::read(spooled.path()).await?;
                    store
                        .put(&loc, PutPayload::from(bytes))
                        .await
                        .map_err(map_err)?;
                } else {
                    upload_multipart(store.as_ref(), &loc, spooled.path()).await?;
                }

                if let Some(c) = cache
                    && len <= c.max_bytes()
                {
                    let c = Arc::clone(c);
                    let path = spooled.into_path();
                    let join = tokio::task::spawn_blocking(move || {
                        let res = c.insert_from_file(hash, kind, &path, len);
                        match &res {
                            Ok(Some(_)) => {}
                            Ok(None) => {
                                warn!(
                                    hash = %hash.to_hex(),
                                    "tiered cache declined blob after upload; removing spool file"
                                );
                                let _ = fs::remove_file(&path);
                            }
                            Err(e) => {
                                warn!(
                                    hash = %hash.to_hex(),
                                    error = %e,
                                    "failed to insert blob into tiered cache; removing spool file"
                                );
                                let _ = fs::remove_file(&path);
                            }
                        }
                    })
                    .await;
                    if let Err(e) = join {
                        warn!(hash = %hash.to_hex(), error = %e, "cache insert task panicked");
                    }
                }

                Ok(hash)
            }
        }
    }

    /// Delete `(hash, kind)` from the backend (and local cache, if any).
    /// Missing objects are ignored.
    pub async fn delete(&self, hash: &BlobHash, kind: BlobKind) -> io::Result<()> {
        match &self.inner.backend {
            Backend::Filesystem(fs) => {
                let fs = fs.clone();
                let hash = *hash;
                tokio::task::spawn_blocking(move || fs.delete(&hash, kind))
                    .await
                    .map_err(io::Error::other)?
            }
            Backend::Object {
                store,
                prefix,
                cache,
                ..
            } => {
                let loc = object_path(prefix, hash, kind);
                match store.delete(&loc).await {
                    Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                    Err(e) => return Err(map_err(e)),
                }
                if let Some(c) = cache {
                    let c = Arc::clone(c);
                    let hash = *hash;
                    tokio::task::spawn_blocking(move || c.remove(&hash, kind))
                        .await
                        .map_err(io::Error::other)??;
                }
                Ok(())
            }
        }
    }

    /// List every committed `(BlobHash, BlobKind)` under this store's namespace.
    pub async fn list(&self) -> io::Result<Vec<(BlobHash, BlobKind)>> {
        match &self.inner.backend {
            Backend::Filesystem(fs) => {
                let fs = fs.clone();
                tokio::task::spawn_blocking(move || fs.list())
                    .await
                    .map_err(io::Error::other)?
            }
            Backend::Object { store, prefix, .. } => {
                let pfx = objects_prefix(prefix);
                let mut stream = store.list(Some(&pfx));
                let mut out = Vec::new();
                while let Some(item) = stream.next().await {
                    let meta = item.map_err(map_err)?;
                    if let Some(parsed) =
                        meta.location.filename().and_then(BlobKind::parse_file_name)
                    {
                        out.push(parsed);
                    }
                }
                Ok(out)
            }
        }
    }

    /// Return the total size in bytes of `(hash, kind)`.
    pub async fn head_size(&self, hash: &BlobHash, kind: BlobKind) -> io::Result<u64> {
        match &self.inner.backend {
            Backend::Filesystem(fs) => {
                let path = fs.path_of(hash, kind);
                let meta = tokio::fs::metadata(&path).await?;
                Ok(meta.len())
            }
            Backend::Object {
                store,
                prefix,
                cache,
                ..
            } => {
                if let Some(c) = cache
                    && let Some(path) = c.get_path(hash, kind)
                {
                    match tokio::fs::metadata(&path).await {
                        Ok(meta) => return Ok(meta.len()),
                        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                        Err(e) => return Err(e),
                    }
                }
                let loc = object_path(prefix, hash, kind);
                let meta = store.head(&loc).await.map_err(map_err)?;
                Ok(meta.size)
            }
        }
    }

    /// Read `len` bytes starting at `offset` from `(hash, kind)`.
    pub async fn read_range(
        &self,
        hash: &BlobHash,
        kind: BlobKind,
        offset: u64,
        len: u64,
    ) -> io::Result<Bytes> {
        if len == 0 {
            let size = self.head_size(hash, kind).await?;
            if offset > size {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    format!("range offset {offset} exceeds blob size {size}"),
                ));
            }
            return Ok(Bytes::new());
        }

        match &self.inner.backend {
            Backend::Filesystem(fs) => {
                let path = fs.path_of(hash, kind);
                tokio::task::spawn_blocking(move || pread_exact_sync(&path, offset, len))
                    .await
                    .map_err(io::Error::other)?
            }
            Backend::Object {
                store,
                prefix,
                cache,
                ..
            } => {
                if let Some(c) = cache
                    && let Some(path) = c.get_path(hash, kind)
                {
                    let res =
                        tokio::task::spawn_blocking(move || pread_exact_sync(&path, offset, len))
                            .await
                            .map_err(io::Error::other)?;
                    match res {
                        Ok(bytes) => return Ok(bytes),
                        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                        Err(e) => return Err(e),
                    }
                }
                let loc = object_path(prefix, hash, kind);
                read_object_range(store.as_ref(), &loc, offset, len).await
            }
        }
    }

    /// Read one frame at `loc` from `(hash, kind)`.
    pub async fn read_frame_at(
        &self,
        hash: &BlobHash,
        kind: BlobKind,
        loc: &FrameLocation,
    ) -> Result<Bytes, slicestream_core::Error> {
        match &self.inner.backend {
            Backend::Filesystem(fs) => {
                let path = fs.path_of(hash, kind);
                let loc = loc.clone();
                let err_path = path.clone();
                tokio::task::spawn_blocking(move || core_read_frame_at(&path, &loc))
                    .await
                    .map_err(|e| slicestream_core::Error::Io {
                        path: err_path,
                        source: io::Error::other(e),
                    })?
            }
            Backend::Object {
                store,
                prefix,
                cache,
                ..
            } => {
                if let Some(c) = cache
                    && let Some(path) = c.get_path(hash, kind)
                {
                    let loc_c = loc.clone();
                    let err_path = path.clone();
                    let res =
                        tokio::task::spawn_blocking(move || core_read_frame_at(&path, &loc_c))
                            .await
                            .map_err(|e| slicestream_core::Error::Io {
                                path: err_path,
                                source: io::Error::other(e),
                            })?;
                    match res {
                        Ok(bytes) => return Ok(bytes),
                        Err(slicestream_core::Error::Io { source, .. })
                            if source.kind() == io::ErrorKind::NotFound => {}
                        Err(e) => return Err(e),
                    }
                }

                let obj_loc = object_path(prefix, hash, kind);
                let core_io = |source: io::Error| slicestream_core::Error::Io {
                    path: PathBuf::from(obj_loc.as_ref()),
                    source,
                };

                match loc {
                    FrameLocation::Bytes { offset, len } => {
                        read_object_range(store.as_ref(), &obj_loc, *offset, *len)
                            .await
                            .map_err(core_io)
                    }
                    FrameLocation::Bits {
                        offset,
                        bit_start,
                        bit_len,
                    } => {
                        let first = bit_start / 8;
                        let bit_end = bit_start.checked_add(*bit_len).ok_or_else(|| {
                            slicestream_core::Error::Unsupported("frame bit range overflow".into())
                        })?;
                        let last = bit_end.div_ceil(8);
                        let byte_offset = offset.checked_add(first).ok_or_else(|| {
                            slicestream_core::Error::Unsupported("frame offset overflow".into())
                        })?;
                        let byte_len = last - first;
                        let src =
                            read_object_range(store.as_ref(), &obj_loc, byte_offset, byte_len)
                                .await
                                .map_err(core_io)?;
                        Ok(Bytes::from(extract_bits(&src, bit_start % 8, *bit_len)))
                    }
                    FrameLocation::Fragments(frags) => {
                        let total = frags
                            .iter()
                            .try_fold(0u64, |acc, (_, len)| acc.checked_add(*len))
                            .ok_or_else(|| {
                                slicestream_core::Error::Unsupported("frame too large".into())
                            })?;
                        let total_usize = usize::try_from(total).map_err(|_| {
                            slicestream_core::Error::Unsupported("frame too large".into())
                        })?;
                        if frags.is_empty() {
                            return Ok(Bytes::new());
                        }

                        let mut non_empty: Vec<(usize, Range<u64>, u64)> =
                            Vec::with_capacity(frags.len());
                        let mut max_zero_offset: Option<u64> = None;
                        for (idx, &(offset, len)) in frags.iter().enumerate() {
                            let end = offset.checked_add(len).ok_or_else(|| {
                                slicestream_core::Error::Unsupported(
                                    "fragment range overflow".into(),
                                )
                            })?;
                            if len == 0 {
                                max_zero_offset =
                                    Some(max_zero_offset.map_or(offset, |m| m.max(offset)));
                            } else {
                                non_empty.push((idx, offset..end, len));
                            }
                        }

                        if let Some(max_off) = max_zero_offset {
                            let meta = store
                                .head(&obj_loc)
                                .await
                                .map_err(map_err)
                                .map_err(core_io)?;
                            if max_off > meta.size {
                                return Err(core_io(io::Error::new(
                                    io::ErrorKind::UnexpectedEof,
                                    format!(
                                        "fragment offset {max_off} exceeds blob size {}",
                                        meta.size
                                    ),
                                )));
                            }
                        }

                        if non_empty.is_empty() {
                            return Ok(Bytes::new());
                        }

                        let ranges: Vec<Range<u64>> =
                            non_empty.iter().map(|(_, r, _)| r.clone()).collect();
                        let chunks = store
                            .get_ranges(&obj_loc, &ranges)
                            .await
                            .map_err(map_err)
                            .map_err(core_io)?;
                        if chunks.len() != non_empty.len() {
                            return Err(core_io(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                format!(
                                    "fragment count mismatch: expected {}, got {}",
                                    non_empty.len(),
                                    chunks.len()
                                ),
                            )));
                        }

                        let mut out = Vec::with_capacity(total_usize);
                        for ((_, _, expected_len), chunk) in non_empty.into_iter().zip(chunks) {
                            if chunk.len() as u64 != expected_len {
                                return Err(core_io(io::Error::new(
                                    io::ErrorKind::UnexpectedEof,
                                    format!(
                                        "short fragment read: expected {expected_len} bytes, got {}",
                                        chunk.len()
                                    ),
                                )));
                            }
                            out.extend_from_slice(&chunk);
                        }
                        Ok(Bytes::from(out))
                    }
                }
            }
        }
    }

    /// Open a streaming reader over the full contents of `(hash, kind)`,
    /// returning `(total_size, byte_stream)`.
    pub async fn read_stream(
        &self,
        hash: &BlobHash,
        kind: BlobKind,
    ) -> io::Result<(u64, BoxStream<'static, io::Result<Bytes>>)> {
        match &self.inner.backend {
            Backend::Filesystem(fs) => open_file_stream(&fs.path_of(hash, kind)).await,
            Backend::Object {
                store,
                prefix,
                cache,
                ..
            } => {
                if let Some(c) = cache
                    && let Some(path) = c.get_path(hash, kind)
                {
                    match open_file_stream(&path).await {
                        Ok(res) => return Ok(res),
                        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                        Err(e) => return Err(e),
                    }
                }
                let loc = object_path(prefix, hash, kind);
                let res = store.get(&loc).await.map_err(map_err)?;
                let size = res.meta.size;
                let stream = res.into_stream().map_err(map_err).boxed();
                Ok((size, stream))
            }
        }
    }

    /// Stream `len` bytes starting at `offset` in 1 MiB chunks.
    ///
    /// Bounds (`offset + len <= size`) are validated before returning the stream.
    pub async fn read_range_stream(
        &self,
        hash: &BlobHash,
        kind: BlobKind,
        offset: u64,
        len: u64,
    ) -> io::Result<BoxStream<'static, io::Result<Bytes>>> {
        let size = self.head_size(hash, kind).await?;
        let Some(end) = offset.checked_add(len) else {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "range offset + length overflows u64",
            ));
        };
        if end > size {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!("range {offset}..{end} exceeds blob size {size}"),
            ));
        }
        if len == 0 {
            return Ok(stream::empty().boxed());
        }

        match &self.inner.backend {
            Backend::Filesystem(fs) => {
                let path = fs.path_of(hash, kind);
                let s = stream::unfold((path, offset, len), |(path, cur, rem)| async move {
                    if rem == 0 {
                        return None;
                    }
                    let take = rem.min(STREAM_CHUNK as u64);
                    let path_c = path.clone();
                    let res =
                        tokio::task::spawn_blocking(move || pread_exact_sync(&path_c, cur, take))
                            .await
                            .map_err(io::Error::other)
                            .and_then(|r| r);
                    match res {
                        Ok(bytes) => Some((Ok(bytes), (path, cur + take, rem - take))),
                        Err(e) => Some((Err(e), (path, cur, 0))),
                    }
                })
                .boxed();
                Ok(s)
            }
            Backend::Object {
                store,
                prefix,
                cache,
                ..
            } => {
                let cached_path = cache.as_ref().and_then(|c| c.get_path(hash, kind));
                let store = Arc::clone(store);
                let loc = object_path(prefix, hash, kind);
                let s = stream::unfold(
                    (store, loc, cached_path, offset, len),
                    |(store, loc, mut cached_path, cur, rem)| async move {
                        if rem == 0 {
                            return None;
                        }
                        let take = rem.min(STREAM_CHUNK as u64);
                        if let Some(cp) = cached_path.clone() {
                            let res = tokio::task::spawn_blocking(move || {
                                pread_exact_sync(&cp, cur, take)
                            })
                            .await
                            .map_err(io::Error::other)
                            .and_then(|r| r);
                            match res {
                                Ok(bytes) => {
                                    return Some((
                                        Ok(bytes),
                                        (store, loc, cached_path, cur + take, rem - take),
                                    ));
                                }
                                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                                    cached_path = None;
                                }
                                Err(e) => {
                                    return Some((Err(e), (store, loc, None, cur, 0)));
                                }
                            }
                        }
                        match read_object_range(store.as_ref(), &loc, cur, take).await {
                            Ok(bytes) => {
                                Some((Ok(bytes), (store, loc, cached_path, cur + take, rem - take)))
                            }
                            Err(e) => Some((Err(e), (store, loc, None, cur, 0))),
                        }
                    },
                )
                .boxed();
                Ok(s)
            }
        }
    }

    /// Materialize `(hash, kind)` as a local file path.
    ///
    /// On `Filesystem` or cache hit, returns a persistent path (`temp: false`).
    /// On an object-store cache miss, streams the blob to disk, promotes it
    /// into [`TieredCache`] if it fits, or returns a self-cleaning temp handle.
    pub async fn local_file(&self, hash: &BlobHash, kind: BlobKind) -> io::Result<LocalBlob> {
        match &self.inner.backend {
            Backend::Filesystem(fs) => {
                let path = fs.path_of(hash, kind);
                match tokio::fs::metadata(&path).await {
                    Ok(meta) if meta.is_file() => Ok(LocalBlob { path, temp: false }),
                    Ok(_) => Err(io::Error::new(
                        io::ErrorKind::NotFound,
                        format!("blob path is not a file: {}", path.display()),
                    )),
                    Err(e) => Err(e),
                }
            }
            Backend::Object {
                store,
                prefix,
                cache,
                ..
            } => {
                if let Some(c) = cache
                    && let Some(path) = c.get_path(hash, kind)
                {
                    match tokio::fs::metadata(&path).await {
                        Ok(meta) if meta.is_file() => return Ok(LocalBlob { path, temp: false }),
                        Ok(_) => {}
                        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                        Err(e) => return Err(e),
                    }
                }

                let loc = object_path(prefix, hash, kind);
                let res = store.get(&loc).await.map_err(map_err)?;
                let size = res.meta.size;
                let mut stream = res.into_stream();

                if let Some(c) = cache {
                    let tmp_path = c.create_temp_path();
                    let mut file = tokio::fs::OpenOptions::new()
                        .write(true)
                        .create_new(true)
                        .open(&tmp_path)
                        .await?;
                    let mut guard = LocalBlob {
                        path: tmp_path.clone(),
                        temp: true,
                    };

                    let mut written = 0u64;
                    while let Some(chunk) = stream.next().await {
                        let chunk = chunk.map_err(map_err)?;
                        file.write_all(&chunk).await?;
                        written = written.saturating_add(chunk.len() as u64);
                    }
                    file.flush().await?;
                    drop(file);

                    if written != size {
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            format!("short object stream: expected {size} bytes, got {written}"),
                        ));
                    }

                    if size <= c.max_bytes() {
                        let c = Arc::clone(c);
                        let hash = *hash;
                        let src_path = tmp_path;
                        let inserted = tokio::task::spawn_blocking(move || {
                            c.insert_from_file(hash, kind, &src_path, size)
                        })
                        .await
                        .map_err(io::Error::other)??;
                        if let Some(cached_path) = inserted {
                            guard.temp = false;
                            return Ok(LocalBlob {
                                path: cached_path,
                                temp: false,
                            });
                        }
                    }

                    Ok(guard)
                } else {
                    let mut temp = self.inner.spool.create_temp(u64::MAX)?;
                    while let Some(chunk) = stream.next().await {
                        let chunk = chunk.map_err(map_err)?;
                        temp.write_chunk(&chunk).await.map_err(spool_to_io)?;
                    }
                    if temp.len() != size {
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            format!(
                                "short object stream: expected {size} bytes, got {}",
                                temp.len()
                            ),
                        ));
                    }
                    let spooled = temp.finish().await.map_err(spool_to_io)?;
                    let path = spooled.into_path();
                    Ok(LocalBlob { path, temp: true })
                }
            }
        }
    }
}

/// Build the object key for `(hash, kind)` under `prefix`.
fn object_path(prefix: &str, hash: &BlobHash, kind: BlobKind) -> ObjectPath {
    let hex = hash.to_hex();
    let trimmed = prefix.trim_matches('/');
    let rel = format!("objects/{}/{}/{hex}.{}", &hex[0..2], &hex[2..4], kind.ext());
    if trimmed.is_empty() {
        ObjectPath::from(rel)
    } else {
        ObjectPath::from(format!("{trimmed}/{rel}"))
    }
}

/// Build the listing prefix covering all objects under `prefix`.
fn objects_prefix(prefix: &str) -> ObjectPath {
    let trimmed = prefix.trim_matches('/');
    if trimmed.is_empty() {
        ObjectPath::from("objects")
    } else {
        ObjectPath::from(format!("{trimmed}/objects"))
    }
}

/// Map an `object_store::Error` to an `std::io::Error`.
fn map_err(e: object_store::Error) -> io::Error {
    match &e {
        object_store::Error::NotFound { .. } => io::Error::new(io::ErrorKind::NotFound, e),
        _ => io::Error::other(e),
    }
}

fn spool_to_io(e: SpoolError) -> io::Error {
    match e {
        SpoolError::Io(io_err) => io_err,
        SpoolError::TooLarge { .. } => io::Error::other(e),
    }
}

fn build_cache(cfg: &StorageConfig) -> io::Result<Option<Arc<TieredCache>>> {
    if !cfg.cache.enabled {
        return Ok(None);
    }
    let dir = cfg
        .cache
        .dir
        .clone()
        .unwrap_or_else(|| cfg.root.join("cache"));
    let cache = TieredCache::open(&dir, cfg.cache.max_bytes)?;
    Ok(Some(Arc::new(cache)))
}

fn build_s3(oc: &ObjectStoreConfig) -> io::Result<Arc<dyn ObjectStore>> {
    let mut b = AmazonS3Builder::from_env()
        .with_allow_http(oc.allow_http)
        .with_virtual_hosted_style_request(!oc.path_style);
    if !oc.bucket.is_empty() {
        b = b.with_bucket_name(&oc.bucket);
    }
    if let Some(region) = &oc.region {
        b = b.with_region(region);
    }
    if let Some(endpoint) = &oc.endpoint {
        b = b.with_endpoint(endpoint);
    }
    if let Some(key) = &oc.access_key_id {
        b = b.with_access_key_id(key);
    }
    if let Some(secret) = &oc.secret_access_key {
        b = b.with_secret_access_key(secret);
    }
    if let Some(token) = &oc.session_token {
        b = b.with_token(token);
    }
    let store = b.build().map_err(map_err)?;
    Ok(Arc::new(store))
}

fn build_gcs(oc: &ObjectStoreConfig) -> io::Result<Arc<dyn ObjectStore>> {
    let mut b = GoogleCloudStorageBuilder::from_env();
    if !oc.bucket.is_empty() {
        b = b.with_bucket_name(&oc.bucket);
    }
    if let Some(endpoint) = &oc.endpoint {
        b = b.with_url(endpoint);
    }
    if let Some(path) = &oc.service_account_path {
        b = b.with_service_account_path(path.to_string_lossy());
    }
    if oc.allow_http {
        b = b.with_client_options(ClientOptions::new().with_allow_http(oc.allow_http));
    }
    let store = b.build().map_err(map_err)?;
    Ok(Arc::new(store))
}

fn build_azure(oc: &ObjectStoreConfig) -> io::Result<Arc<dyn ObjectStore>> {
    let mut b = MicrosoftAzureBuilder::from_env().with_allow_http(oc.allow_http);
    if !oc.bucket.is_empty() {
        b = b.with_container_name(&oc.bucket);
    }
    if let Some(account) = &oc.account {
        b = b.with_account(account);
    }
    if let Some(endpoint) = &oc.endpoint {
        b = b.with_endpoint(endpoint.clone());
    }
    if let Some(key) = oc.secret_access_key.as_ref().or(oc.access_key_id.as_ref()) {
        b = b.with_access_key(key);
    }
    let store = b.build().map_err(map_err)?;
    Ok(Arc::new(store))
}

async fn upload_multipart(
    store: &dyn ObjectStore,
    loc: &ObjectPath,
    path: &Path,
) -> io::Result<()> {
    let mut file = tokio::fs::File::open(path).await?;
    let mut upload = store.put_multipart(loc).await.map_err(map_err)?;

    let res: io::Result<()> = async {
        loop {
            let mut buf = vec![0u8; MULTIPART_CHUNK];
            let mut filled = 0;
            while filled < buf.len() {
                let n = file.read(&mut buf[filled..]).await?;
                if n == 0 {
                    break;
                }
                filled += n;
            }
            if filled == 0 {
                break;
            }
            buf.truncate(filled);
            upload
                .put_part(PutPayload::from(Bytes::from(buf)))
                .await
                .map_err(map_err)?;
        }
        upload.complete().await.map_err(map_err)?;
        Ok(())
    }
    .await;

    if let Err(err) = res {
        let _ = upload.abort().await;
        return Err(err);
    }
    Ok(())
}

async fn read_object_range(
    store: &dyn ObjectStore,
    loc: &ObjectPath,
    offset: u64,
    len: u64,
) -> io::Result<Bytes> {
    if len == 0 {
        let meta = store.head(loc).await.map_err(map_err)?;
        if offset > meta.size {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!("range offset {offset} exceeds blob size {}", meta.size),
            ));
        }
        return Ok(Bytes::new());
    }
    let end = offset
        .checked_add(len)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range offset overflow"))?;
    let bytes = store.get_range(loc, offset..end).await.map_err(map_err)?;
    if bytes.len() as u64 != len {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!(
                "short range read: expected {len} bytes, got {}",
                bytes.len()
            ),
        ));
    }
    Ok(bytes)
}

async fn open_file_stream(path: &Path) -> io::Result<(u64, BoxStream<'static, io::Result<Bytes>>)> {
    let file = tokio::fs::File::open(path).await?;
    let len = file.metadata().await?.len();
    let stream = stream::unfold(Some(file), |state| async move {
        let mut file = state?;
        let mut buf = vec![0u8; STREAM_CHUNK];
        loop {
            match file.read(&mut buf).await {
                Ok(0) => return None,
                Ok(n) => {
                    buf.truncate(n);
                    return Some((Ok(Bytes::from(buf)), Some(file)));
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Some((Err(e), None)),
            }
        }
    })
    .boxed();
    Ok((len, stream))
}

#[cfg(unix)]
fn pread_exact_sync(path: &Path, offset: u64, len: u64) -> io::Result<Bytes> {
    use std::os::unix::fs::FileExt;
    let len_usize = usize::try_from(len)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "range length overflows usize"))?;
    let file = fs::File::open(path)?;
    let mut buf = vec![0u8; len_usize];
    file.read_exact_at(&mut buf, offset)?;
    Ok(Bytes::from(buf))
}

#[cfg(windows)]
fn pread_exact_sync(path: &Path, mut offset: u64, len: u64) -> io::Result<Bytes> {
    use std::os::windows::fs::FileExt;
    let len_usize = usize::try_from(len)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "range length overflows usize"))?;
    let file = fs::File::open(path)?;
    let mut buf = vec![0u8; len_usize];
    let mut rem = buf.as_mut_slice();
    while !rem.is_empty() {
        match file.seek_read(rem, offset) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "failed to fill whole buffer",
                ));
            }
            Ok(n) => {
                rem = &mut rem[n..];
                offset += n as u64;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(Bytes::from(buf))
}

#[cfg(not(any(unix, windows)))]
fn pread_exact_sync(path: &Path, offset: u64, len: u64) -> io::Result<Bytes> {
    use std::io::{Read, Seek, SeekFrom};
    let len_usize = usize::try_from(len)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "range length overflows usize"))?;
    let mut file = fs::File::open(path)?;
    file.seek(SeekFrom::Start(offset))?;
    let mut buf = vec![0u8; len_usize];
    file.read_exact(&mut buf)?;
    Ok(Bytes::from(buf))
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    async fn spool_bytes(store: &BlobStore, data: &[u8]) -> SpooledBlob {
        let mut temp = store.create_temp(u64::MAX).unwrap();
        for chunk in data.chunks(64 * 1024) {
            temp.write_chunk(chunk).await.unwrap();
        }
        temp.finish().await.unwrap()
    }

    async fn collect_stream(mut stream: BoxStream<'static, io::Result<Bytes>>) -> Vec<u8> {
        let mut out = Vec::new();
        while let Some(item) = stream.next().await {
            out.extend_from_slice(&item.unwrap());
        }
        out
    }

    fn fs_config(root: &Path) -> StorageConfig {
        StorageConfig {
            root: root.to_path_buf(),
            backend: StorageBackend::Filesystem,
            ..Default::default()
        }
    }

    fn memory_config(
        root: &Path,
        cache_enabled: bool,
        max_bytes: u64,
        prefix: &str,
    ) -> StorageConfig {
        let mut cfg = StorageConfig {
            root: root.to_path_buf(),
            backend: StorageBackend::Memory,
            ..Default::default()
        };
        cfg.object_store.prefix = prefix.to_string();
        cfg.cache.enabled = cache_enabled;
        cfg.cache.max_bytes = max_bytes;
        cfg
    }

    #[test]
    fn object_path_trims_slashes() {
        let hash = BlobHash([0xab; 32]);
        let hex = hash.to_hex();
        let expected_tail = format!("objects/ab/ab/{hex}.dcm");

        assert_eq!(
            object_path("", &hash, BlobKind::Dicom).as_ref(),
            expected_tail
        );
        assert_eq!(
            object_path("///", &hash, BlobKind::Dicom).as_ref(),
            expected_tail
        );
        assert_eq!(
            object_path("/tenant/one/", &hash, BlobKind::Dicom).as_ref(),
            format!("tenant/one/{expected_tail}")
        );
        assert_eq!(objects_prefix("").as_ref(), "objects");
        assert_eq!(objects_prefix("/").as_ref(), "objects");
        assert_eq!(
            objects_prefix("/tenant/one/").as_ref(),
            "tenant/one/objects"
        );
    }

    #[tokio::test]
    async fn filesystem_backend_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlobStore::open(&fs_config(dir.path())).unwrap();
        assert_eq!(store.backend_kind(), "filesystem");
        assert!(store.cache_stats().is_none());
        assert_eq!(store.prune_cache(&HashSet::new()).unwrap(), 0);

        let payload: Vec<u8> = (0..4096u32).map(|i| (i % 251) as u8).collect();
        let spooled = spool_bytes(&store, &payload).await;
        let hash = store.commit(spooled, BlobKind::Dicom).await.unwrap();

        assert_eq!(store.list().await.unwrap(), vec![(hash, BlobKind::Dicom)]);
        assert_eq!(store.head_size(&hash, BlobKind::Dicom).await.unwrap(), 4096);
        assert!(store.path_of(&hash, BlobKind::Dicom).is_file());

        // read_range & zero-length checks
        assert_eq!(
            store
                .read_range(&hash, BlobKind::Dicom, 100, 50)
                .await
                .unwrap(),
            &payload[100..150]
        );
        assert_eq!(
            store
                .read_range(&hash, BlobKind::Dicom, 4096, 0)
                .await
                .unwrap(),
            Bytes::new()
        );
        let err = store
            .read_range(&hash, BlobKind::Dicom, 4097, 0)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        let err = store
            .read_range(&hash, BlobKind::Dicom, 4000, 200)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);

        // read_stream & read_range_stream
        let (len, stream) = store.read_stream(&hash, BlobKind::Dicom).await.unwrap();
        assert_eq!(len, 4096);
        assert_eq!(collect_stream(stream).await, payload);

        let rstream = store
            .read_range_stream(&hash, BlobKind::Dicom, 500, 300)
            .await
            .unwrap();
        assert_eq!(collect_stream(rstream).await, &payload[500..800]);

        // local_file returns persistent file
        let local = store.local_file(&hash, BlobKind::Dicom).await.unwrap();
        assert_eq!(local.path(), store.path_of(&hash, BlobKind::Dicom));
        let local_path = local.path().to_path_buf();
        drop(local);
        assert!(local_path.is_file());

        // delete is idempotent
        store.delete(&hash, BlobKind::Dicom).await.unwrap();
        store.delete(&hash, BlobKind::Dicom).await.unwrap();
        assert!(store.list().await.unwrap().is_empty());
        let missing = store.local_file(&hash, BlobKind::Dicom).await.unwrap_err();
        assert_eq!(missing.kind(), io::ErrorKind::NotFound);
    }

    #[tokio::test]
    async fn memory_with_cache_hot_eviction_and_repopulation() {
        let dir = tempfile::tempdir().unwrap();
        // Max cache size 1500 bytes: holds one 1024-byte blob, evicts it when a second arrives.
        let store = BlobStore::open(&memory_config(dir.path(), true, 1500, "p1")).unwrap();
        assert_eq!(store.backend_kind(), "memory");
        assert!(store.cache_stats().is_some());

        let data_a = vec![0x11u8; 1024];
        let data_b = vec![0x22u8; 1024];

        let hash_a = store
            .commit(spool_bytes(&store, &data_a).await, BlobKind::Dicom)
            .await
            .unwrap();
        let cache_path_a = store.path_of(&hash_a, BlobKind::Dicom);
        assert!(cache_path_a.is_file(), "commit must populate cache");

        // Hot hit for range, stream, and local_file
        assert_eq!(
            store
                .read_range(&hash_a, BlobKind::Dicom, 10, 32)
                .await
                .unwrap(),
            &data_a[10..42]
        );
        let (_, stream_a) = store.read_stream(&hash_a, BlobKind::Dicom).await.unwrap();
        assert_eq!(collect_stream(stream_a).await, data_a);
        let local_a = store.local_file(&hash_a, BlobKind::Dicom).await.unwrap();
        assert_eq!(local_a.path(), cache_path_a);
        drop(local_a);

        // Commit blob B -> evicts A from cache
        let hash_b = store
            .commit(spool_bytes(&store, &data_b).await, BlobKind::Dicom)
            .await
            .unwrap();
        let cache_path_b = store.path_of(&hash_b, BlobKind::Dicom);
        assert!(cache_path_b.is_file());
        assert!(!cache_path_a.exists(), "blob A should have been evicted");

        // Cold reads on A still work via object store
        assert_eq!(
            store
                .read_range(&hash_a, BlobKind::Dicom, 500, 64)
                .await
                .unwrap(),
            &data_a[500..564]
        );
        let (len_a, cold_stream_a) = store.read_stream(&hash_a, BlobKind::Dicom).await.unwrap();
        assert_eq!(len_a, 1024);
        assert_eq!(collect_stream(cold_stream_a).await, data_a);

        // local_file repopulates the cache for A (which evicts B)
        let repop_a = store.local_file(&hash_a, BlobKind::Dicom).await.unwrap();
        assert_eq!(repop_a.path(), cache_path_a);
        assert!(cache_path_a.is_file());
        drop(repop_a);

        // prune_cache removes unreferenced blobs from cache
        let mut keep = HashSet::new();
        keep.insert(hash_b);
        let _ = store.prune_cache(&keep).unwrap();
        assert!(!cache_path_a.exists());

        // delete removes from both object store and cache
        store.delete(&hash_b, BlobKind::Dicom).await.unwrap();
        assert!(!cache_path_b.exists());
        assert_eq!(
            store
                .head_size(&hash_b, BlobKind::Dicom)
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotFound
        );
    }

    #[tokio::test]
    async fn memory_without_cache_uses_self_cleaning_local_file() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlobStore::open(&memory_config(dir.path(), false, 0, "")).unwrap();
        assert!(store.cache_stats().is_none());

        let payload: Vec<u8> = (0..5000u32).map(|i| (i % 199) as u8).collect();
        let hash = store
            .commit(spool_bytes(&store, &payload).await, BlobKind::Nifti)
            .await
            .unwrap();

        assert_eq!(store.head_size(&hash, BlobKind::Nifti).await.unwrap(), 5000);
        assert_eq!(
            store
                .read_range(&hash, BlobKind::Nifti, 200, 100)
                .await
                .unwrap(),
            &payload[200..300]
        );
        assert_eq!(
            store
                .read_range(&hash, BlobKind::Nifti, 5000, 0)
                .await
                .unwrap(),
            Bytes::new()
        );
        assert_eq!(
            store
                .read_range(&hash, BlobKind::Nifti, 5001, 0)
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::UnexpectedEof
        );

        let local = store.local_file(&hash, BlobKind::Nifti).await.unwrap();
        let tmp_path = local.path().to_path_buf();
        assert!(tmp_path.is_file());
        assert_eq!(std::fs::read(&tmp_path).unwrap(), payload);
        drop(local);
        assert!(
            !tmp_path.exists(),
            "temp local_file must be deleted on drop"
        );

        store.delete(&hash, BlobKind::Nifti).await.unwrap();
        assert_eq!(
            store
                .read_range(&hash, BlobKind::Nifti, 0, 10)
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotFound
        );
    }

    #[tokio::test]
    async fn large_multipart_upload_over_8mib() {
        let dir = tempfile::tempdir().unwrap();
        // Enable a 1 MiB cache to also verify blobs > cache.max_bytes skip caching cleanly.
        let store = BlobStore::open(&memory_config(dir.path(), true, 1024 * 1024, "big")).unwrap();

        let size = 9 * 1024 * 1024 + 321;
        let payload: Vec<u8> = (0..size).map(|i| ((i * 31) % 256) as u8).collect();
        let expected_hash: [u8; 32] = Sha256::digest(&payload).into();

        let hash = store
            .commit(spool_bytes(&store, &payload).await, BlobKind::Dicom)
            .await
            .unwrap();
        assert_eq!(hash.0, expected_hash);
        assert_eq!(
            store.head_size(&hash, BlobKind::Dicom).await.unwrap(),
            size as u64
        );
        assert!(!store.path_of(&hash, BlobKind::Dicom).exists());

        // Range spanning the 8 MiB multipart boundary
        let boundary = 8 * 1024 * 1024;
        let slice = store
            .read_range(&hash, BlobKind::Dicom, (boundary - 32) as u64, 64)
            .await
            .unwrap();
        assert_eq!(&slice[..], &payload[boundary - 32..boundary + 32]);

        let (stream_len, stream) = store.read_stream(&hash, BlobKind::Dicom).await.unwrap();
        assert_eq!(stream_len, size as u64);
        let got = collect_stream(stream).await;
        assert_eq!(got.len(), payload.len());
        assert_eq!(Sha256::digest(&got).as_slice(), &expected_hash);

        // local_file on oversized blob returns self-cleaning temp file
        let local = store.local_file(&hash, BlobKind::Dicom).await.unwrap();
        let tmp_path = local.path().to_path_buf();
        assert!(tmp_path.is_file());
        assert_eq!(std::fs::metadata(&tmp_path).unwrap().len(), size as u64);
        drop(local);
        assert!(!tmp_path.exists());
    }

    #[tokio::test]
    async fn read_frame_at_bytes_bits_and_fragments() {
        let dir_fs = tempfile::tempdir().unwrap();
        let dir_mem = tempfile::tempdir().unwrap();
        let fs_store = BlobStore::open(&fs_config(dir_fs.path())).unwrap();
        let mem_store = BlobStore::open(&memory_config(dir_mem.path(), false, 0, "")).unwrap();

        let mut data = vec![0u8; 256];
        for (i, b) in data.iter_mut().enumerate() {
            *b = (i as u8).wrapping_mul(7).wrapping_add(3);
        }

        for store in [&fs_store, &mem_store] {
            let hash = store
                .commit(spool_bytes(store, &data).await, BlobKind::Dicom)
                .await
                .unwrap();

            // Bytes
            let bytes_loc = FrameLocation::Bytes {
                offset: 20,
                len: 35,
            };
            let got = store
                .read_frame_at(&hash, BlobKind::Dicom, &bytes_loc)
                .await
                .unwrap();
            assert_eq!(&got[..], &data[20..55]);

            // Bits (unaligned)
            let bits_loc = FrameLocation::Bits {
                offset: 10,
                bit_start: 11,
                bit_len: 13,
            };
            let got_bits = store
                .read_frame_at(&hash, BlobKind::Dicom, &bits_loc)
                .await
                .unwrap();
            assert_eq!(&got_bits[..], &extract_bits(&data[10..], 11, 13)[..]);

            // Fragments
            let frags_loc = FrameLocation::Fragments(vec![(5, 12), (40, 8), (100, 15)]);
            let got_frags = store
                .read_frame_at(&hash, BlobKind::Dicom, &frags_loc)
                .await
                .unwrap();
            let mut want_frags = Vec::new();
            want_frags.extend_from_slice(&data[5..17]);
            want_frags.extend_from_slice(&data[40..48]);
            want_frags.extend_from_slice(&data[100..115]);
            assert_eq!(&got_frags[..], &want_frags[..]);

            // Out-of-bounds / short fragment must error, not silently truncate
            let bad_frags = FrameLocation::Fragments(vec![(5, 12), (250, 10)]);
            assert!(
                store
                    .read_frame_at(&hash, BlobKind::Dicom, &bad_frags)
                    .await
                    .is_err()
            );
        }
    }

    #[tokio::test]
    async fn read_range_stream_bounds_and_multichunk() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlobStore::open(&memory_config(dir.path(), false, 0, "")).unwrap();

        let size = 2 * 1024 * 1024 + 512 * 1024 + 77;
        let payload: Vec<u8> = (0..size).map(|i| (i % 241) as u8).collect();
        let hash = store
            .commit(spool_bytes(&store, &payload).await, BlobKind::Dicom)
            .await
            .unwrap();

        // Out-of-bounds checks fail before returning a stream
        assert_eq!(
            store
                .read_range_stream(&hash, BlobKind::Dicom, size as u64 - 10, 11)
                .await
                .err()
                .unwrap()
                .kind(),
            io::ErrorKind::UnexpectedEof
        );
        assert_eq!(
            store
                .read_range_stream(&hash, BlobKind::Dicom, u64::MAX, 1)
                .await
                .err()
                .unwrap()
                .kind(),
            io::ErrorKind::UnexpectedEof
        );
        assert_eq!(
            store
                .read_range_stream(&hash, BlobKind::Dicom, size as u64 + 1, 0)
                .await
                .err()
                .unwrap()
                .kind(),
            io::ErrorKind::UnexpectedEof
        );

        // Valid zero-length at EOF
        let empty = store
            .read_range_stream(&hash, BlobKind::Dicom, size as u64, 0)
            .await
            .unwrap();
        assert!(collect_stream(empty).await.is_empty());

        // Multi-chunk range stream (> 1 MiB)
        let offset = 100usize;
        let len = size - 250;
        let rstream = store
            .read_range_stream(&hash, BlobKind::Dicom, offset as u64, len as u64)
            .await
            .unwrap();
        assert_eq!(
            collect_stream(rstream).await,
            &payload[offset..offset + len]
        );
    }

    #[tokio::test]
    async fn prefix_isolation_on_shared_object_store() {
        let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let dir_root = tempfile::tempdir().unwrap();

        let store_a = BlobStore::from_object_store(
            dir_a.path(),
            Arc::clone(&shared),
            "tenant-a".into(),
            "memory",
            None,
        )
        .unwrap();
        let store_b = BlobStore::from_object_store(
            dir_b.path(),
            Arc::clone(&shared),
            "/tenant-b/".into(),
            "memory",
            None,
        )
        .unwrap();
        let store_root = BlobStore::from_object_store(
            dir_root.path(),
            Arc::clone(&shared),
            String::new(),
            "memory",
            None,
        )
        .unwrap();

        let h_a = store_a
            .commit(spool_bytes(&store_a, b"alpha").await, BlobKind::Dicom)
            .await
            .unwrap();
        let h_b = store_b
            .commit(spool_bytes(&store_b, b"beta").await, BlobKind::Nifti)
            .await
            .unwrap();
        let h_shared_a = store_a
            .commit(spool_bytes(&store_a, b"shared").await, BlobKind::Dicom)
            .await
            .unwrap();
        let h_shared_b = store_b
            .commit(spool_bytes(&store_b, b"shared").await, BlobKind::Dicom)
            .await
            .unwrap();
        assert_eq!(h_shared_a, h_shared_b);

        let mut list_a = store_a.list().await.unwrap();
        list_a.sort_by_key(|(h, _)| h.to_hex());
        let mut want_a = vec![(h_a, BlobKind::Dicom), (h_shared_a, BlobKind::Dicom)];
        want_a.sort_by_key(|(h, _)| h.to_hex());
        assert_eq!(list_a, want_a);

        let mut list_b = store_b.list().await.unwrap();
        list_b.sort_by_key(|(h, _)| h.to_hex());
        let mut want_b = vec![(h_b, BlobKind::Nifti), (h_shared_b, BlobKind::Dicom)];
        want_b.sort_by_key(|(h, _)| h.to_hex());
        assert_eq!(list_b, want_b);

        assert!(store_root.list().await.unwrap().is_empty());
        assert_eq!(
            store_b
                .head_size(&h_a, BlobKind::Dicom)
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotFound
        );

        // Deleting shared blob in tenant A must not delete it from tenant B
        store_a.delete(&h_shared_a, BlobKind::Dicom).await.unwrap();
        assert_eq!(
            store_b
                .read_range(&h_shared_b, BlobKind::Dicom, 0, 6)
                .await
                .unwrap(),
            &b"shared"[..]
        );
    }
}
