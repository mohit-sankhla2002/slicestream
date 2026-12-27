//! Bounded in-memory LRU cache of frame bytes, shared by the WADO-RS
//! frames / rendered paths and the WebSocket streams.
//!
//! Entries are keyed by [`FrameKey`]: the content hash of the stored blob
//! the bytes were read from, the 0-based frame index, and a
//! [`FrameVariant`] telling the as-stored bytes apart from derived copies
//! (byte-swapped, HTJ2K, transcoded). The blob hash is the SHA-256 of the
//! stored file (which holds the SOP Instance UID), so a key names exactly
//! one sequence of bytes forever: an instance overwritten with new content
//! gets a new blob and therefore new keys, and a cached value can never be
//! stale. Entries may also record the SOP Instance UID they belong to, so
//! [`FrameCache::invalidate_instance`] can release their memory early when
//! the instance is stored again.
//!
//! The budget is strict: the sum of value lengths plus
//! [`ENTRY_OVERHEAD`] per entry never exceeds `max_bytes`. A value whose
//! cost is over `max_bytes / 8` is not cached at all, so one huge frame
//! cannot flush everything else. Lookup, insert and eviction are O(1)
//! (hash map + slab-indexed doubly linked list), under one short-lived
//! mutex.

use std::collections::{HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use axum::body::Bytes;
use serde::{Deserialize, Serialize};
use slicestream_core::{Frame, Series};
use slicestream_store::{Ingestor, InstanceRef, StoredData};
use tokio::sync::broadcast::error::RecvError;

/// Number of hash-partitioned LRU shards used when `max_bytes >= SHARD_MIN_BYTES`.
const NUM_SHARDS: usize = 16;
/// Minimum total budget required to shard the cache (keeps small unit-test
/// budgets on a single exact global LRU).
const SHARD_MIN_BYTES: u64 = 1 << 20;

/// Bookkeeping bytes charged per entry on top of the value length.
pub const ENTRY_OVERHEAD: u64 = 160;

/// Default budget when `[frame_cache]` is enabled: 256 MiB.
pub const DEFAULT_MAX_BYTES: u64 = 256 << 20;

/// `[frame_cache]`: the in-memory LRU cache of frame bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FrameCacheConfig {
    /// Cache frame bytes in memory.
    pub enabled: bool,
    /// Most bytes the cache holds (values plus per-entry overhead). Values
    /// over an eighth of this are never cached.
    pub max_bytes: u64,
}

impl Default for FrameCacheConfig {
    fn default() -> Self {
        FrameCacheConfig {
            enabled: true,
            max_bytes: DEFAULT_MAX_BYTES,
        }
    }
}

/// Which representation of a frame the cached bytes are.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum FrameVariant {
    /// The frame's bytes exactly as stored, read at its frame-table offset.
    Stored,
    /// The stored bytes with each word swapped to little-endian.
    LittleEndian,
    /// An HTJ2K codestream (from the copy file, or encoded on demand).
    Htj2k,
    /// Transcoded on demand to `transfer_syntax`; `swapped`: the source
    /// bytes were swapped to little-endian first.
    Transcoded {
        transfer_syntax: &'static str,
        swapped: bool,
    },
    /// Rendered JPEG/PNG image produced by `/rendered` or `/thumbnail`.
    Rendered {
        /// `0` = JPEG, `1` = PNG.
        format: u8,
        quality: u8,
        /// Optional explicit VOI window `(center.to_bits(), width.to_bits())`.
        window: Option<(u64, u64)>,
        /// Optional viewport `(vw, vh, preserve_aspect, crop_bits)`.
        #[allow(clippy::type_complexity)]
        viewport: Option<(u32, u32, bool, Option<(u64, u64, u64, u64)>)>,
    },
}

/// Cache key: one representation of one frame of one stored blob.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct FrameKey {
    /// SHA-256 of the blob the bytes come from (the DICOM file, or the
    /// HTJ2K copy file for [`FrameVariant::Htj2k`] copies).
    pub blob: [u8; 32],
    /// 0-based frame index within the instance.
    pub frame: u32,
    pub variant: FrameVariant,
}

impl FrameKey {
    pub fn new(blob: [u8; 32], frame: u32, variant: FrameVariant) -> Self {
        FrameKey {
            blob,
            frame,
            variant,
        }
    }
}

/// Snapshot of cache counters, for `/metrics`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct FrameCacheStats {
    pub entries: u64,
    /// Bytes charged against the budget (values plus overhead).
    pub bytes: u64,
    /// The budget; 0 when the cache is disabled.
    pub max_bytes: u64,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub inserts: u64,
}

const NIL: usize = usize::MAX;

struct Node {
    key: FrameKey,
    value: Bytes,
    owner: Option<Arc<str>>,
    /// Towards the most recently used end.
    prev: usize,
    /// Towards the least recently used end.
    next: usize,
}

impl Node {
    fn cost(&self) -> u64 {
        self.value.len() as u64 + ENTRY_OVERHEAD
    }
}

/// The LRU proper; not thread-safe on its own.
struct Lru {
    max_bytes: u64,
    bytes: u64,
    map: HashMap<FrameKey, usize>,
    slab: Vec<Option<Node>>,
    free: Vec<usize>,
    /// Most recently used.
    head: usize,
    /// Least recently used.
    tail: usize,
    /// Slots of the entries recorded under each SOP Instance UID.
    owners: HashMap<Arc<str>, HashSet<usize>>,
}

impl Lru {
    fn new(max_bytes: u64) -> Self {
        Lru {
            max_bytes,
            bytes: 0,
            map: HashMap::new(),
            slab: Vec::new(),
            free: Vec::new(),
            head: NIL,
            tail: NIL,
            owners: HashMap::new(),
        }
    }

    fn node(&self, slot: usize) -> &Node {
        self.slab[slot].as_ref().expect("linked slot is occupied")
    }

    fn node_mut(&mut self, slot: usize) -> &mut Node {
        self.slab[slot].as_mut().expect("linked slot is occupied")
    }

    fn unlink(&mut self, slot: usize) {
        let (prev, next) = {
            let n = self.node(slot);
            (n.prev, n.next)
        };
        if prev == NIL {
            self.head = next;
        } else {
            self.node_mut(prev).next = next;
        }
        if next == NIL {
            self.tail = prev;
        } else {
            self.node_mut(next).prev = prev;
        }
    }

    fn push_front(&mut self, slot: usize) {
        let old = self.head;
        {
            let n = self.node_mut(slot);
            n.prev = NIL;
            n.next = old;
        }
        if old == NIL {
            self.tail = slot;
        } else {
            self.node_mut(old).prev = slot;
        }
        self.head = slot;
    }

    fn get(&mut self, key: &FrameKey) -> Option<Bytes> {
        let slot = *self.map.get(key)?;
        if self.head != slot {
            self.unlink(slot);
            self.push_front(slot);
        }
        Some(self.node(slot).value.clone())
    }

    /// Remove the entry in `slot` entirely.
    fn remove_slot(&mut self, slot: usize) -> Node {
        self.unlink(slot);
        let node = self.slab[slot].take().expect("linked slot is occupied");
        self.free.push(slot);
        self.map.remove(&node.key);
        self.bytes -= node.cost();
        if let Some(owner) = &node.owner
            && let Some(set) = self.owners.get_mut(owner)
        {
            set.remove(&slot);
            if set.is_empty() {
                self.owners.remove(owner);
            }
        }
        node
    }

    fn set_owner(&mut self, slot: usize, owner: Arc<str>) {
        self.owners
            .entry(Arc::clone(&owner))
            .or_default()
            .insert(slot);
        self.node_mut(slot).owner = Some(owner);
    }

    /// Insert or replace; returns how many entries were evicted, or `None`
    /// when the value is too large to cache.
    fn insert(
        &mut self,
        key: FrameKey,
        owner: Option<&str>,
        value: Bytes,
        max_entry_bytes: u64,
    ) -> Option<u64> {
        let cost = value.len() as u64 + ENTRY_OVERHEAD;
        if cost > max_entry_bytes {
            return None;
        }
        if let Some(&slot) = self.map.get(&key) {
            // Same key, same bytes (keys are content-addressed); refresh
            // recency and adopt an owner if there was none.
            if self.head != slot {
                self.unlink(slot);
                self.push_front(slot);
            }
            if self.node(slot).owner.is_none()
                && let Some(o) = owner
            {
                self.set_owner(slot, Arc::from(o));
            }
            return Some(0);
        }
        let mut evicted = 0;
        while self.bytes + cost > self.max_bytes && self.tail != NIL {
            self.remove_slot(self.tail);
            evicted += 1;
        }
        let node = Node {
            key: key.clone(),
            value,
            owner: None,
            prev: NIL,
            next: NIL,
        };
        let slot = match self.free.pop() {
            Some(s) => {
                self.slab[s] = Some(node);
                s
            }
            None => {
                self.slab.push(Some(node));
                self.slab.len() - 1
            }
        };
        self.push_front(slot);
        self.map.insert(key, slot);
        self.bytes += cost;
        if let Some(o) = owner {
            self.set_owner(slot, Arc::from(o));
        }
        Some(evicted)
    }

    fn invalidate_owner(&mut self, owner: &str) -> usize {
        let Some(slots) = self.owners.remove(owner) else {
            return 0;
        };
        let n = slots.len();
        for slot in slots {
            // The owner set is already gone; clear the back-reference so
            // `remove_slot` does not look it up again.
            self.node_mut(slot).owner = None;
            self.remove_slot(slot);
        }
        n
    }

    fn clear(&mut self) {
        let max = self.max_bytes;
        *self = Lru::new(max);
    }
}

struct Inner {
    shards: Box<[Mutex<Lru>]>,
    max_bytes: u64,
    max_entry_bytes: u64,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
    inserts: AtomicU64,
}

impl Inner {
    fn shard_for(&self, key: &FrameKey) -> &Mutex<Lru> {
        if self.shards.len() == 1 {
            return &self.shards[0];
        }
        // Mix blob bytes + frame index for fast, well-distributed sharding.
        let mut h = DefaultHasher::new();
        key.blob.hash(&mut h);
        key.frame.hash(&mut h);
        &self.shards[(h.finish() as usize) % self.shards.len()]
    }

    fn lock_shard<'a>(&self, shard: &'a Mutex<Lru>) -> MutexGuard<'a, Lru> {
        // A panic while holding the lock cannot leave the list torn in a
        // way that matters more than losing the cache; keep serving.
        shard.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Thread-safe, cheaply clonable handle to the frame cache. The default
/// is disabled: every lookup misses without counting and nothing is kept.
#[derive(Clone, Default)]
pub struct FrameCache {
    inner: Option<Arc<Inner>>,
}

impl std::fmt::Debug for FrameCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FrameCache")
            .field("stats", &self.stats())
            .finish()
    }
}

impl FrameCache {
    /// A cache configured by `[frame_cache]`; disabled when `enabled` is
    /// false or `max_bytes` is 0.
    pub fn new(config: &FrameCacheConfig) -> Self {
        if config.enabled {
            FrameCache::with_max_bytes(config.max_bytes)
        } else {
            FrameCache::disabled()
        }
    }

    /// An enabled cache holding at most `max_bytes` (disabled when 0).
    pub fn with_max_bytes(max_bytes: u64) -> Self {
        if max_bytes == 0 {
            return FrameCache::disabled();
        }
        let n_shards = if max_bytes >= SHARD_MIN_BYTES {
            NUM_SHARDS
        } else {
            1
        };
        let per_shard = max_bytes / n_shards as u64;
        let rem = max_bytes % n_shards as u64;
        let shards: Box<[Mutex<Lru>]> = (0..n_shards)
            .map(|i| {
                let budget = per_shard + u64::from((i as u64) < rem);
                Mutex::new(Lru::new(budget))
            })
            .collect();
        let max_entry_bytes = (max_bytes / 8).min(per_shard);
        FrameCache {
            inner: Some(Arc::new(Inner {
                shards,
                max_bytes,
                max_entry_bytes,
                hits: AtomicU64::new(0),
                misses: AtomicU64::new(0),
                evictions: AtomicU64::new(0),
                inserts: AtomicU64::new(0),
            })),
        }
    }

    /// A cache that keeps nothing.
    pub fn disabled() -> Self {
        FrameCache { inner: None }
    }

    pub fn is_enabled(&self) -> bool {
        self.inner.is_some()
    }

    /// The cached bytes for `key`, marking them most recently used.
    pub fn get(&self, key: &FrameKey) -> Option<Bytes> {
        let inner = self.inner.as_ref()?;
        let found = inner.lock_shard(inner.shard_for(key)).get(key);
        let counter = if found.is_some() {
            &inner.hits
        } else {
            &inner.misses
        };
        counter.fetch_add(1, Ordering::Relaxed);
        found
    }

    /// Cache `value` under `key`, evicting least recently used entries to
    /// stay in budget. `owner`: the SOP Instance UID, for
    /// [`invalidate_instance`](Self::invalidate_instance). Returns false
    /// when nothing was cached (disabled, or the value is too large).
    pub fn insert(&self, key: FrameKey, owner: Option<&str>, value: Bytes) -> bool {
        let Some(inner) = &self.inner else {
            return false;
        };
        let shard = inner.shard_for(&key);
        let res = inner
            .lock_shard(shard)
            .insert(key, owner, value, inner.max_entry_bytes);
        match res {
            Some(evicted) => {
                inner.inserts.fetch_add(1, Ordering::Relaxed);
                if evicted > 0 {
                    inner.evictions.fetch_add(evicted, Ordering::Relaxed);
                }
                true
            }
            None => false,
        }
    }

    /// Drop every entry recorded under `sop_uid`; returns how many.
    pub fn invalidate_instance(&self, sop_uid: &str) -> usize {
        match &self.inner {
            Some(inner) => inner
                .shards
                .iter()
                .map(|s| inner.lock_shard(s).invalidate_owner(sop_uid))
                .sum(),
            None => 0,
        }
    }

    /// Drop every entry (counters are kept).
    pub fn clear(&self) {
        if let Some(inner) = &self.inner {
            for s in inner.shards.iter() {
                inner.lock_shard(s).clear();
            }
        }
    }

    /// Current counters.
    pub fn stats(&self) -> FrameCacheStats {
        let Some(inner) = &self.inner else {
            return FrameCacheStats::default();
        };
        let mut entries = 0u64;
        let mut bytes = 0u64;
        for s in inner.shards.iter() {
            let lru = inner.lock_shard(s);
            entries += lru.map.len() as u64;
            bytes += lru.bytes;
        }
        FrameCacheStats {
            entries,
            bytes,
            max_bytes: inner.max_bytes,
            hits: inner.hits.load(Ordering::Relaxed),
            misses: inner.misses.load(Ordering::Relaxed),
            evictions: inner.evictions.load(Ordering::Relaxed),
            inserts: inner.inserts.load(Ordering::Relaxed),
        }
    }

    /// Release the entries of each instance as it is stored again or deleted.
    /// Keys are content-addressed, so this only frees memory early; correctness
    /// never depends on it. On a lagged receiver the whole cache is cleared.
    /// The task ends when the cache or the ingestor's event channels go away.
    /// Needs a Tokio runtime.
    pub fn spawn_invalidator(&self, ingestor: &Ingestor) {
        let Some(inner) = &self.inner else { return };
        let weak: Weak<Inner> = Arc::downgrade(inner);
        let mut events = ingestor.subscribe();
        let mut deleted = ingestor.subscribe_deleted();
        tokio::spawn(async move {
            let mut stored_open = true;
            let mut deleted_open = true;
            while stored_open || deleted_open {
                tokio::select! {
                    event = events.recv(), if stored_open => {
                        let Some(inner) = weak.upgrade() else { break };
                        let cache = FrameCache { inner: Some(inner) };
                        match event {
                            Ok(e) => {
                                cache.invalidate_instance(&e.sop_instance_uid);
                            }
                            Err(RecvError::Lagged(n)) => {
                                tracing::warn!(missed = n, "frame cache invalidator lagged; clearing");
                                cache.clear();
                            }
                            Err(RecvError::Closed) => stored_open = false,
                        }
                    }
                    event = deleted.recv(), if deleted_open => {
                        let Some(inner) = weak.upgrade() else { break };
                        let cache = FrameCache { inner: Some(inner) };
                        match event {
                            Ok(e) => {
                                for sop in &e.sop_uids {
                                    cache.invalidate_instance(sop);
                                }
                            }
                            Err(RecvError::Lagged(n)) => {
                                tracing::warn!(missed = n, "frame cache delete invalidator lagged; clearing");
                                cache.clear();
                            }
                            Err(RecvError::Closed) => deleted_open = false,
                        }
                    }
                }
            }
        });
    }
}

/// Bounded, sharded in-memory cache of `(study, series, sop) -> (InstanceRef, Option<StoredData>)`
/// used by hot WADO-RS frame/rendered/bulk lookups to avoid per-request database
/// round-trips. Entries are stamped with [`Ingestor::content_version`] so any
/// overwrite, background scan completion, or cross-replica PostgreSQL event
/// automatically invalidates stale entries without a race window.
#[derive(Clone)]
pub struct InstanceLookupCache {
    shards: Arc<[Mutex<InstanceShard>]>,
}

const INSTANCE_CACHE_SHARDS: usize = 16;
const INSTANCE_CACHE_PER_SHARD_CAP: usize = 256;

#[derive(Default)]
struct InstanceShard {
    version: u64,
    entries: HashMap<u64, InstanceEntry>,
}

struct InstanceEntry {
    study: String,
    series: String,
    sop: String,
    value: Arc<(InstanceRef, Option<StoredData>)>,
}

impl Default for InstanceLookupCache {
    fn default() -> Self {
        Self::new()
    }
}

impl InstanceLookupCache {
    pub fn new() -> Self {
        let shards = (0..INSTANCE_CACHE_SHARDS)
            .map(|_| Mutex::new(InstanceShard::default()))
            .collect();
        Self { shards }
    }

    fn key_hash(study: &str, series: &str, sop: &str) -> u64 {
        let mut h = DefaultHasher::new();
        study.hash(&mut h);
        0xffu8.hash(&mut h);
        series.hash(&mut h);
        0xffu8.hash(&mut h);
        sop.hash(&mut h);
        h.finish()
    }

    pub fn get(
        &self,
        study: &str,
        series: &str,
        sop: &str,
        version: u64,
    ) -> Option<Arc<(InstanceRef, Option<StoredData>)>> {
        let hash = Self::key_hash(study, series, sop);
        let shard = self.shards[(hash as usize) % self.shards.len()]
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if shard.version != version {
            return None;
        }
        shard.entries.get(&hash).and_then(|e| {
            (e.study == study && e.series == series && e.sop == sop).then(|| Arc::clone(&e.value))
        })
    }

    pub fn insert(
        &self,
        study: String,
        series: String,
        sop: String,
        version: u64,
        value: (InstanceRef, Option<StoredData>),
    ) {
        let hash = Self::key_hash(&study, &series, &sop);
        let mut shard = self.shards[(hash as usize) % self.shards.len()]
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if shard.version != version {
            shard.entries.clear();
            shard.version = version;
        } else if shard.entries.len() >= INSTANCE_CACHE_PER_SHARD_CAP {
            shard.entries.clear();
        }
        shard.entries.insert(
            hash,
            InstanceEntry {
                study,
                series,
                sop,
                value: Arc::new(value),
            },
        );
    }
}

/// [`crate::catalog::load_slice_frame`] through `cache`: frames read at a
/// recorded frame-table offset are cached as [`FrameVariant::Stored`]
/// (shared with WADO-RS reads of the same frame); other reads go straight
/// through.
pub async fn load_slice_frame_cached(
    cache: &FrameCache,
    ingestor: &Ingestor,
    series: &Arc<Series>,
    index: usize,
) -> slicestream_core::Result<Frame> {
    let slice = series.slice(index)?;
    let key = match (slice.blob(), slice.location()) {
        (Some(blob), Some(_)) if cache.is_enabled() => {
            Some(FrameKey::new(blob, slice.frame, FrameVariant::Stored))
        }
        _ => None,
    };
    if let Some(key) = &key
        && let Some(data) = cache.get(key)
    {
        return Ok(Frame {
            index,
            info: slice.info.clone(),
            data,
        });
    }
    let frame = crate::catalog::load_slice_frame(ingestor, series, index).await?;
    if let Some(key) = key {
        cache.insert(key, None, frame.data.clone());
    }
    Ok(frame)
}

/// [`load_slice_frame_cached`] with the cache and ingestor of `state`.
pub async fn read_frame_cached(
    state: &crate::AppState,
    series: &Arc<Series>,
    index: usize,
) -> slicestream_core::Result<Frame> {
    load_slice_frame_cached(&state.prod.frame_cache, &state.ingestor, series, index).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(n: u32) -> FrameKey {
        FrameKey::new([n as u8; 32], n, FrameVariant::Stored)
    }

    fn val(len: usize, fill: u8) -> Bytes {
        Bytes::from(vec![fill; len])
    }

    /// Budget for exactly `n` entries of `len` bytes.
    fn budget(n: u64, len: u64) -> u64 {
        n * (len + ENTRY_OVERHEAD)
    }

    #[test]
    fn default_is_disabled_and_config_default_is_enabled() {
        let c = FrameCache::default();
        assert!(!c.is_enabled());
        assert!(!c.insert(key(1), None, val(10, 1)));
        assert_eq!(c.get(&key(1)), None);
        assert_eq!(c.stats(), FrameCacheStats::default());
        assert_eq!(c.invalidate_instance("x"), 0);

        let cfg = FrameCacheConfig::default();
        assert!(cfg.enabled);
        assert_eq!(cfg.max_bytes, DEFAULT_MAX_BYTES);
        assert!(FrameCache::new(&cfg).is_enabled());
        assert_eq!(FrameCache::new(&cfg).stats().max_bytes, DEFAULT_MAX_BYTES);
        assert!(
            !FrameCache::new(&FrameCacheConfig {
                enabled: false,
                ..cfg.clone()
            })
            .is_enabled()
        );
        assert!(
            !FrameCache::new(&FrameCacheConfig {
                enabled: true,
                max_bytes: 0
            })
            .is_enabled()
        );
    }

    #[test]
    fn config_parses_from_toml() {
        let c: FrameCacheConfig = toml::from_str("enabled = false\nmax_bytes = 1024").unwrap();
        assert_eq!(
            c,
            FrameCacheConfig {
                enabled: false,
                max_bytes: 1024
            }
        );
        let d: FrameCacheConfig = toml::from_str("").unwrap();
        assert_eq!(d, FrameCacheConfig::default());
        assert!(toml::from_str::<FrameCacheConfig>("max_byte = 1").is_err());
    }

    #[test]
    fn evicts_least_recently_used_within_budget() {
        // 8 slots so values stay under the max_bytes/8 entry limit.
        let len = 100;
        let c = FrameCache::with_max_bytes(budget(8, len));
        for n in 0..8 {
            assert!(c.insert(key(n), None, val(len as usize, n as u8)));
        }
        let s = c.stats();
        assert_eq!((s.entries, s.bytes, s.evictions), (8, budget(8, len), 0));
        c.insert(key(8), None, val(len as usize, 8));
        assert_eq!(c.get(&key(0)), None, "oldest evicted first");
        for n in 1..=8 {
            assert!(c.get(&key(n)).is_some(), "{n}");
        }
        let s = c.stats();
        assert_eq!((s.entries, s.evictions, s.inserts), (8, 1, 9));
        assert!(s.bytes <= s.max_bytes);
    }

    #[test]
    fn get_refreshes_recency() {
        let len = 50;
        let c = FrameCache::with_max_bytes(budget(8, len));
        for n in 0..8 {
            c.insert(key(n), None, val(len as usize, n as u8));
        }
        // Touch 0 and 1: 2 is now the least recently used.
        assert_eq!(c.get(&key(0)).unwrap()[0], 0);
        assert_eq!(c.get(&key(1)).unwrap()[0], 1);
        c.insert(key(100), None, val(len as usize, 9));
        c.insert(key(101), None, val(len as usize, 9));
        assert!(c.get(&key(0)).is_some());
        assert!(c.get(&key(1)).is_some());
        assert_eq!(c.get(&key(2)), None);
        assert_eq!(c.get(&key(3)), None);
        assert!(c.get(&key(4)).is_some());
    }

    #[test]
    fn a_large_insert_evicts_several() {
        // 10 entries of cost 480 + 160 = 640 fill the 6400-byte budget exactly.
        let c = FrameCache::with_max_bytes(6400);
        for n in 0..10 {
            assert!(c.insert(key(n), None, val(480, 0)));
        }
        let before = c.stats();
        assert_eq!(before.bytes, 6400);
        assert_eq!(before.evictions, 0);
        // 800 - overhead fits under 6400/8 = 800, and needs 2 small entries evicted (2 * 640 = 1280).
        assert!(c.insert(key(50), None, val((800 - ENTRY_OVERHEAD) as usize, 1)));
        let after = c.stats();
        assert!(after.bytes <= 6400);
        assert!(after.evictions >= before.evictions + 2, "{after:?}");
        assert!(c.get(&key(50)).is_some());
    }

    #[test]
    fn oversized_values_bypass() {
        let c = FrameCache::with_max_bytes(8000);
        let limit = (8000 / 8 - ENTRY_OVERHEAD) as usize;
        assert!(c.insert(key(1), None, val(limit, 1)));
        assert!(!c.insert(key(2), None, val(limit + 1, 2)));
        assert!(!c.insert(key(3), None, val(100_000, 3)));
        assert_eq!(c.get(&key(2)), None);
        let s = c.stats();
        assert_eq!((s.entries, s.inserts, s.evictions), (1, 1, 0));
    }

    #[test]
    fn variants_and_frames_are_distinct_keys() {
        let c = FrameCache::with_max_bytes(1 << 20);
        let blob = [7u8; 32];
        let variants = [
            FrameVariant::Stored,
            FrameVariant::LittleEndian,
            FrameVariant::Htj2k,
            FrameVariant::Transcoded {
                transfer_syntax: "1.2.840.10008.1.2.5",
                swapped: false,
            },
            FrameVariant::Transcoded {
                transfer_syntax: "1.2.840.10008.1.2.5",
                swapped: true,
            },
            FrameVariant::Transcoded {
                transfer_syntax: "1.2.840.10008.1.2.4.50",
                swapped: false,
            },
        ];
        for (i, v) in variants.iter().enumerate() {
            c.insert(FrameKey::new(blob, 0, v.clone()), None, val(4, i as u8));
            c.insert(
                FrameKey::new(blob, 1, v.clone()),
                None,
                val(4, 100 + i as u8),
            );
        }
        for (i, v) in variants.iter().enumerate() {
            assert_eq!(
                c.get(&FrameKey::new(blob, 0, v.clone())).unwrap()[0],
                i as u8
            );
            assert_eq!(
                c.get(&FrameKey::new(blob, 1, v.clone())).unwrap()[0],
                100 + i as u8
            );
        }
        assert_eq!(c.stats().entries, 12);
    }

    #[test]
    fn reinsert_same_key_keeps_one_entry_and_refreshes() {
        let len = 10;
        let c = FrameCache::with_max_bytes(budget(8, len));
        for n in 0..8 {
            c.insert(key(n), None, val(len as usize, 0));
        }
        c.insert(key(0), None, val(len as usize, 0));
        assert_eq!(c.stats().entries, 8);
        assert_eq!(c.stats().bytes, budget(8, len));
        c.insert(key(9), None, val(len as usize, 0));
        assert!(c.get(&key(0)).is_some(), "re-insert made 0 most recent");
        assert_eq!(c.get(&key(1)), None);
    }

    #[test]
    fn invalidate_instance_drops_only_its_entries() {
        let c = FrameCache::with_max_bytes(1 << 20);
        for n in 0..4 {
            c.insert(key(n), Some("1.2.3"), val(10, 0));
        }
        c.insert(key(10), Some("1.2.4"), val(10, 0));
        c.insert(key(11), None, val(10, 0));
        // An owner adopted on re-insert of an unowned key.
        c.insert(key(11), Some("1.2.4"), val(10, 0));
        assert_eq!(c.invalidate_instance("1.2.3"), 4);
        assert_eq!(c.invalidate_instance("1.2.3"), 0);
        for n in 0..4 {
            assert_eq!(c.get(&key(n)), None);
        }
        assert!(c.get(&key(10)).is_some());
        let s = c.stats();
        assert_eq!((s.entries, s.bytes), (2, 2 * (10 + ENTRY_OVERHEAD)));
        assert_eq!(c.invalidate_instance("1.2.4"), 2);
        assert_eq!(c.stats().entries, 0);
        assert_eq!(c.stats().bytes, 0);
        // Slots are reused after removal.
        c.insert(key(20), Some("1.2.5"), val(10, 0));
        assert_eq!(c.stats().entries, 1);
    }

    #[test]
    fn eviction_cleans_owner_index() {
        let len = 10;
        let c = FrameCache::with_max_bytes(budget(8, len));
        c.insert(key(0), Some("a"), val(len as usize, 0));
        for n in 1..=8 {
            c.insert(key(n), Some("b"), val(len as usize, 0));
        }
        assert_eq!(c.get(&key(0)), None);
        assert_eq!(c.invalidate_instance("a"), 0);
        assert_eq!(c.invalidate_instance("b"), 8);
        assert_eq!(c.stats().bytes, 0);
    }

    #[test]
    fn hit_and_miss_counters() {
        let c = FrameCache::with_max_bytes(1 << 20);
        assert_eq!(c.get(&key(1)), None);
        c.insert(key(1), None, val(3, 1));
        assert_eq!(c.get(&key(1)).as_deref(), Some(&[1u8, 1, 1][..]));
        assert_eq!(c.get(&key(1)).as_deref(), Some(&[1u8, 1, 1][..]));
        let s = c.stats();
        assert_eq!((s.hits, s.misses, s.inserts), (2, 1, 1));
        c.clear();
        let s = c.stats();
        assert_eq!((s.entries, s.bytes, s.hits), (0, 0, 2));
        assert_eq!(c.get(&key(1)), None);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_stress_stays_in_budget() {
        // 200 distinct keys average ~324 bytes each (~64.7 KiB total), so a
        // 32 KiB budget forces constant eviction while still allowing hits.
        let max = 32 * 1024;
        let c = FrameCache::with_max_bytes(max);
        let mut tasks = Vec::new();
        for t in 0..16u32 {
            let c = c.clone();
            tasks.push(tokio::spawn(async move {
                for i in 0..2000u32 {
                    let n = (i * 31 + t * 7) % 200;
                    let k = FrameKey::new([(n % 256) as u8; 32], n, FrameVariant::Stored);
                    match c.get(&k) {
                        Some(v) => {
                            // Values are a pure function of the key.
                            assert_eq!(v.len(), 64 + n as usize % 512);
                            assert!(v.iter().all(|&b| b == n as u8));
                        }
                        None => {
                            c.insert(
                                k,
                                Some(if n % 2 == 0 { "even" } else { "odd" }),
                                val(64 + n as usize % 512, n as u8),
                            );
                        }
                    }
                    if i % 500 == 0 && t == 0 {
                        c.invalidate_instance("odd");
                    }
                    if i % 64 == 0 {
                        tokio::task::yield_now().await;
                    }
                }
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        let s = c.stats();
        assert!(s.bytes <= max, "{s:?}");
        assert_eq!(s.hits + s.misses, 16 * 2000);
        assert!(s.hits > 0 && s.evictions > 0, "{s:?}");
        // The list, map and owner index agree across all shards.
        let inner = c.inner.as_ref().unwrap();
        for shard in inner.shards.iter() {
            let lru = inner.lock_shard(shard);
            let mut walked = 0;
            let mut bytes = 0;
            let mut slot = lru.head;
            while slot != NIL {
                let n = lru.node(slot);
                assert_eq!(lru.map.get(&n.key), Some(&slot));
                bytes += n.cost();
                walked += 1;
                slot = n.next;
            }
            assert_eq!(walked, lru.map.len());
            assert_eq!(bytes, lru.bytes);
            let owned: usize = lru.owners.values().map(HashSet::len).sum();
            assert_eq!(owned, walked);
        }
    }
}
