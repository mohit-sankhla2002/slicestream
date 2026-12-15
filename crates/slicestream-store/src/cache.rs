//! Local tiered disk cache for content-addressed blobs fetched from remote
//! object stores.
//!
//! Layout under `dir`:
//! - `tmp/<random>.part` for staging in-flight downloads
//! - `objects/<aa>/<bb>/<sha256-hex>.<ext>` for cached blobs
//!
//! Eviction is strictly LRU by last cache hit/insert sequence, bounded by
//! `max_bytes`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::SystemTime;

use crate::blob::{BlobHash, BlobKind};

/// Snapshot of [`TieredCache`] hit/miss/eviction counters and occupancy.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct CacheStats {
    /// Number of cache hits served by [`TieredCache::get_path`].
    pub hits: u64,
    /// Number of cache misses (including entries whose file vanished on disk).
    pub misses: u64,
    /// Number of entries evicted due to the byte budget.
    pub evictions: u64,
    /// Current number of cached blobs.
    pub entries: usize,
    /// Total bytes currently tracked in the cache.
    pub bytes: u64,
    /// Configured maximum byte budget (`0` disables caching).
    pub max_bytes: u64,
}

#[derive(Debug)]
struct Entry {
    size: u64,
    seq: u64,
}

#[derive(Debug, Default)]
struct CacheState {
    entries: HashMap<(BlobHash, BlobKind), Entry>,
    lru: BTreeMap<u64, (BlobHash, BlobKind)>,
    next_seq: u64,
    total_bytes: u64,
    hits: u64,
    misses: u64,
    evictions: u64,
}

impl CacheState {
    fn alloc_seq(&mut self) -> u64 {
        let seq = self.next_seq;
        self.next_seq += 1;
        seq
    }

    fn touch(&mut self, key: &(BlobHash, BlobKind)) {
        let new_seq = self.alloc_seq();
        if let Some(entry) = self.entries.get_mut(key) {
            let old_seq = entry.seq;
            entry.seq = new_seq;
            self.lru.remove(&old_seq);
            self.lru.insert(new_seq, *key);
        }
    }

    fn insert_entry(&mut self, key: (BlobHash, BlobKind), size: u64) {
        if let Some(prev) = self.entries.remove(&key) {
            self.lru.remove(&prev.seq);
            self.total_bytes = self.total_bytes.saturating_sub(prev.size);
        }
        let seq = self.alloc_seq();
        self.entries.insert(key, Entry { size, seq });
        self.lru.insert(seq, key);
        self.total_bytes = self.total_bytes.saturating_add(size);
    }

    fn remove_entry(&mut self, key: &(BlobHash, BlobKind)) -> Option<u64> {
        let entry = self.entries.remove(key)?;
        self.lru.remove(&entry.seq);
        self.total_bytes = self.total_bytes.saturating_sub(entry.size);
        Some(entry.size)
    }
}

/// Thread-safe local LRU disk cache for content-addressed blobs.
#[derive(Debug)]
pub struct TieredCache {
    dir: PathBuf,
    max_bytes: u64,
    state: Mutex<CacheState>,
}

impl TieredCache {
    /// Open (or initialize) a tiered disk cache at `dir` with byte budget `max_bytes`.
    ///
    /// Creates `tmp/` and `objects/`, sweeps leftover files in `tmp/`, scans
    /// existing `objects/` files sorted by `mtime` ascending (oldest first),
    /// populates LRU state, and evicts oldest entries until `total_bytes <= max_bytes`.
    pub fn open(dir: &Path, max_bytes: u64) -> io::Result<Self> {
        let tmp_dir = dir.join("tmp");
        let objects_dir = dir.join("objects");
        fs::create_dir_all(&tmp_dir)?;
        fs::create_dir_all(&objects_dir)?;

        sweep_dir(&tmp_dir)?;

        let existing = scan_objects(&objects_dir)?;
        let mut state = CacheState::default();
        for (_mtime, hash, kind, size) in existing {
            state.insert_entry((hash, kind), size);
        }

        evict_to_budget(dir, max_bytes, &mut state, None)?;

        Ok(Self {
            dir: dir.to_path_buf(),
            max_bytes,
            state: Mutex::new(state),
        })
    }

    /// Configured maximum byte budget (`0` disables caching).
    pub fn max_bytes(&self) -> u64 {
        self.max_bytes
    }

    /// Expected cache path for `(hash, kind)` under `objects/<aa>/<bb>/<hex>.<ext>`.
    pub fn path_of(&self, hash: &BlobHash, kind: BlobKind) -> PathBuf {
        blob_path(&self.dir, hash, kind)
    }

    /// Generate a unique staging file path `<u128:032x>.part` under `dir/tmp/`.
    pub fn create_temp_path(&self) -> PathBuf {
        let id: u128 = rand::random();
        self.dir.join("tmp").join(format!("{id:032x}.part"))
    }

    /// Look up `(hash, kind)` in the cache and verify its file still exists on disk.
    ///
    /// On hit, bumps the entry's LRU position, increments `hits`, and returns `Some(path)`.
    /// On miss (or if the file vanished), removes any stale entry, increments `misses`,
    /// and returns `None`.
    pub fn get_path(&self, hash: &BlobHash, kind: BlobKind) -> Option<PathBuf> {
        let key = (*hash, kind);
        let mut state = self.state.lock().expect("cache mutex poisoned");
        if state.entries.contains_key(&key) {
            let path = self.path_of(hash, kind);
            if path.is_file() {
                state.touch(&key);
                state.hits += 1;
                return Some(path);
            }
            state.remove_entry(&key);
        }
        state.misses += 1;
        None
    }

    /// Admit `src_path` (with byte length `size`) into the cache as `(hash, kind)`.
    ///
    /// Returns `Ok(None)` when `max_bytes == 0` or `size > max_bytes`.
    /// Otherwise moves `src_path` into `objects/` (falling back across filesystems
    /// via a sibling temp file), refreshes LRU state, and evicts oldest entries
    /// until `total_bytes <= max_bytes`.
    pub fn insert_from_file(
        &self,
        hash: BlobHash,
        kind: BlobKind,
        src_path: &Path,
        size: u64,
    ) -> io::Result<Option<PathBuf>> {
        if self.max_bytes == 0 || size > self.max_bytes {
            return Ok(None);
        }

        let key = (hash, kind);
        let target = self.path_of(&hash, kind);
        let parent = target.parent().expect("target has parent");
        fs::create_dir_all(parent)?;

        if target.is_file() {
            remove_if_exists(src_path)?;
        } else {
            move_file(src_path, &target)?;
        }

        let mut state = self.state.lock().expect("cache mutex poisoned");
        state.insert_entry(key, size);
        evict_to_budget(&self.dir, self.max_bytes, &mut state, Some(&key))?;

        Ok(Some(target))
    }

    /// Remove `(hash, kind)` from disk (ignoring `NotFound`) and from LRU tracking.
    pub fn remove(&self, hash: &BlobHash, kind: BlobKind) -> io::Result<()> {
        let mut state = self.state.lock().expect("cache mutex poisoned");
        let path = self.path_of(hash, kind);
        remove_if_exists(&path)?;
        state.remove_entry(&(*hash, kind));
        Ok(())
    }

    /// Delete every cached blob whose [`BlobHash`] is not present in `referenced`,
    /// returning the number of removed entries.
    pub fn prune_unreferenced(&self, referenced: &HashSet<BlobHash>) -> io::Result<usize> {
        let mut state = self.state.lock().expect("cache mutex poisoned");
        let stale: Vec<(BlobHash, BlobKind)> = state
            .entries
            .keys()
            .copied()
            .filter(|(hash, _)| !referenced.contains(hash))
            .collect();

        let mut removed = 0usize;
        for key in stale {
            let path = self.path_of(&key.0, key.1);
            remove_if_exists(&path)?;
            if state.remove_entry(&key).is_some() {
                removed += 1;
            }
        }
        Ok(removed)
    }

    /// Return a consistent snapshot of cache statistics.
    pub fn stats(&self) -> CacheStats {
        let state = self.state.lock().expect("cache mutex poisoned");
        CacheStats {
            hits: state.hits,
            misses: state.misses,
            evictions: state.evictions,
            entries: state.entries.len(),
            bytes: state.total_bytes,
            max_bytes: self.max_bytes,
        }
    }
}

fn blob_path(dir: &Path, hash: &BlobHash, kind: BlobKind) -> PathBuf {
    let hex = hash.to_hex();
    dir.join("objects")
        .join(&hex[0..2])
        .join(&hex[2..4])
        .join(format!("{hex}.{}", kind.ext()))
}

fn evict_to_budget(
    dir: &Path,
    max_bytes: u64,
    state: &mut CacheState,
    skip: Option<&(BlobHash, BlobKind)>,
) -> io::Result<()> {
    while state.total_bytes > max_bytes || (max_bytes == 0 && !state.entries.is_empty()) {
        let Some((seq, key)) = state
            .lru
            .iter()
            .find(|(_, k)| Some(*k) != skip)
            .map(|(&seq, &k)| (seq, k))
        else {
            break;
        };
        state.lru.remove(&seq);
        if let Some(entry) = state.entries.remove(&key) {
            state.total_bytes = state.total_bytes.saturating_sub(entry.size);
        }
        state.evictions += 1;
        let path = blob_path(dir, &key.0, key.1);
        remove_if_exists(&path)?;
    }
    Ok(())
}

fn remove_if_exists(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

fn is_cross_device(err: &io::Error) -> bool {
    if err.kind() == io::ErrorKind::CrossesDevices {
        return true;
    }
    #[cfg(unix)]
    if err.raw_os_error() == Some(18) {
        return true;
    }
    false
}

fn move_file(src: &Path, dst: &Path) -> io::Result<()> {
    match fs::rename(src, dst) {
        Ok(()) => Ok(()),
        Err(e) if is_cross_device(&e) => copy_and_replace(src, dst),
        Err(e) => Err(e),
    }
}

fn copy_and_replace(src: &Path, dst: &Path) -> io::Result<()> {
    let parent = dst.parent().expect("dst has parent");
    let sibling_tmp = parent.join(format!(".{:032x}.part", rand::random::<u128>()));
    let copy_res = (|| -> io::Result<()> {
        let mut reader = fs::File::open(src)?;
        let mut writer = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&sibling_tmp)?;
        io::copy(&mut reader, &mut writer)?;
        writer.sync_all()?;
        drop(writer);
        fs::rename(&sibling_tmp, dst)?;
        Ok(())
    })();
    if copy_res.is_err() {
        let _ = fs::remove_file(&sibling_tmp);
        return copy_res;
    }
    remove_if_exists(src)?;
    Ok(())
}

fn sweep_dir(dir: &Path) -> io::Result<usize> {
    let mut removed = 0usize;
    for entry in fs::read_dir(dir)? {
        let entry = match entry {
            Ok(e) => e,
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        let is_file = match entry.file_type() {
            Ok(ft) => ft.is_file(),
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        if is_file {
            match fs::remove_file(entry.path()) {
                Ok(()) => removed += 1,
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
        }
    }
    Ok(removed)
}

fn read_dirs(dir: &Path) -> io::Result<Vec<PathBuf>> {
    let mut dirs = Vec::new();
    let entries = match fs::read_dir(dir) {
        Ok(e) => e,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(dirs),
        Err(e) => return Err(e),
    };
    for entry in entries {
        let entry = match entry {
            Ok(e) => e,
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        let is_dir = match entry.file_type() {
            Ok(ft) => ft.is_dir(),
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        if is_dir {
            dirs.push(entry.path());
        }
    }
    Ok(dirs)
}

fn scan_objects(objects_dir: &Path) -> io::Result<Vec<(SystemTime, BlobHash, BlobKind, u64)>> {
    let mut found = Vec::new();
    for a in read_dirs(objects_dir)? {
        for b in read_dirs(&a)? {
            let entries = match fs::read_dir(&b) {
                Ok(e) => e,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            for entry in entries {
                let entry = match entry {
                    Ok(e) => e,
                    Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                    Err(e) => return Err(e),
                };
                let Some((hash, kind)) = entry
                    .file_name()
                    .to_str()
                    .and_then(BlobKind::parse_file_name)
                else {
                    continue;
                };
                let meta = match entry.metadata() {
                    Ok(m) => m,
                    Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                    Err(e) => return Err(e),
                };
                if !meta.is_file() {
                    continue;
                }
                let mtime = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
                found.push((mtime, hash, kind, meta.len()));
            }
        }
    }
    found.sort_by(|a, b| {
        a.0.cmp(&b.0)
            .then_with(|| a.1.0.cmp(&b.1.0))
            .then_with(|| a.2.ext().cmp(b.2.ext()))
    });
    Ok(found)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use sha2::{Digest, Sha256};

    use super::*;

    fn hash_of(data: &[u8]) -> BlobHash {
        BlobHash(Sha256::digest(data).into())
    }

    fn stage_bytes(cache: &TieredCache, data: &[u8]) -> (BlobHash, PathBuf) {
        let tmp = cache.create_temp_path();
        fs::write(&tmp, data).unwrap();
        (hash_of(data), tmp)
    }

    #[test]
    fn hit_miss_and_vanished_file_counters() {
        let dir = tempfile::tempdir().unwrap();
        let cache = TieredCache::open(dir.path(), 1024).unwrap();
        assert_eq!(cache.max_bytes(), 1024);

        let missing = hash_of(b"never-inserted");
        assert_eq!(cache.get_path(&missing, BlobKind::Dicom), None);

        let (h, tmp) = stage_bytes(&cache, b"hello-dicom");
        let cached = cache
            .insert_from_file(h, BlobKind::Dicom, &tmp, 11)
            .unwrap()
            .unwrap();
        assert!(!tmp.exists());
        assert_eq!(cached, cache.path_of(&h, BlobKind::Dicom));
        assert_eq!(cache.get_path(&h, BlobKind::Dicom), Some(cached.clone()));
        assert_eq!(cache.get_path(&h, BlobKind::Dicom), Some(cached.clone()));

        // Different kind is a miss.
        assert_eq!(cache.get_path(&h, BlobKind::Nifti), None);

        // Simulate external deletion of the cached file.
        fs::remove_file(&cached).unwrap();
        assert_eq!(cache.get_path(&h, BlobKind::Dicom), None);

        let stats = cache.stats();
        assert_eq!(stats.hits, 2);
        assert_eq!(stats.misses, 3);
        assert_eq!(stats.evictions, 0);
        assert_eq!(stats.entries, 0);
        assert_eq!(stats.bytes, 0);
        assert_eq!(stats.max_bytes, 1024);
    }

    #[test]
    fn lru_eviction_order_respects_touch() {
        let dir = tempfile::tempdir().unwrap();
        let cache = TieredCache::open(dir.path(), 20).unwrap();

        let (ha, ta) = stage_bytes(&cache, b"aaaaaaaaaa"); // 10 bytes
        let (hb, tb) = stage_bytes(&cache, b"bbbbbbbbbb"); // 10 bytes
        let (hc, tc) = stage_bytes(&cache, b"cccccccccc"); // 10 bytes

        cache
            .insert_from_file(ha, BlobKind::Dicom, &ta, 10)
            .unwrap()
            .unwrap();
        cache
            .insert_from_file(hb, BlobKind::Dicom, &tb, 10)
            .unwrap()
            .unwrap();

        // Touch A so B becomes the least-recently-used entry.
        assert!(cache.get_path(&ha, BlobKind::Dicom).is_some());

        // Inserting C (10 bytes) forces total 30 -> 20, evicting B.
        cache
            .insert_from_file(hc, BlobKind::Dicom, &tc, 10)
            .unwrap()
            .unwrap();

        assert!(cache.get_path(&ha, BlobKind::Dicom).is_some());
        assert!(cache.get_path(&hc, BlobKind::Dicom).is_some());
        assert_eq!(cache.get_path(&hb, BlobKind::Dicom), None);
        assert!(!cache.path_of(&hb, BlobKind::Dicom).exists());

        let stats = cache.stats();
        assert_eq!(stats.evictions, 1);
        assert_eq!(stats.entries, 2);
        assert_eq!(stats.bytes, 20);
    }

    #[test]
    fn oversize_blob_is_not_cached() {
        let dir = tempfile::tempdir().unwrap();
        let cache = TieredCache::open(dir.path(), 10).unwrap();

        let (h, tmp) = stage_bytes(&cache, b"0123456789!"); // 11 bytes > 10
        let res = cache
            .insert_from_file(h, BlobKind::Dicom, &tmp, 11)
            .unwrap();
        assert_eq!(res, None);
        assert!(tmp.exists());
        assert_eq!(cache.get_path(&h, BlobKind::Dicom), None);

        let stats = cache.stats();
        assert_eq!(stats.entries, 0);
        assert_eq!(stats.bytes, 0);
        assert_eq!(stats.evictions, 0);
    }

    #[test]
    fn zero_max_bytes_disables_caching() {
        let dir = tempfile::tempdir().unwrap();
        let cache = TieredCache::open(dir.path(), 0).unwrap();

        let (h, tmp) = stage_bytes(&cache, b"hello");
        let res = cache
            .insert_from_file(h, BlobKind::Dicom, &tmp, 5)
            .unwrap();
        assert_eq!(res, None);
        assert_eq!(cache.get_path(&h, BlobKind::Dicom), None);

        let stats = cache.stats();
        assert_eq!(stats.max_bytes, 0);
        assert_eq!(stats.entries, 0);
        assert_eq!(stats.bytes, 0);
    }

    #[test]
    fn restart_persistence_sweeps_tmp_and_downsizes_by_mtime() {
        let dir = tempfile::tempdir().unwrap();
        let (ha, hb, hc);
        {
            let cache = TieredCache::open(dir.path(), 100).unwrap();
            let (h1, t1) = stage_bytes(&cache, b"1111111111");
            let (h2, t2) = stage_bytes(&cache, b"2222222222");
            let (h3, t3) = stage_bytes(&cache, b"3333333333");
            ha = h1;
            hb = h2;
            hc = h3;

            let p1 = cache
                .insert_from_file(ha, BlobKind::Dicom, &t1, 10)
                .unwrap()
                .unwrap();
            let p2 = cache
                .insert_from_file(hb, BlobKind::Nifti, &t2, 10)
                .unwrap()
                .unwrap();
            let p3 = cache
                .insert_from_file(hc, BlobKind::NiftiGz, &t3, 10)
                .unwrap()
                .unwrap();

            // Assign deterministic mtimes: ha oldest, hb middle, hc newest.
            let base = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
            fs::OpenOptions::new()
                .write(true)
                .open(&p1)
                .unwrap()
                .set_modified(base)
                .unwrap();
            fs::OpenOptions::new()
                .write(true)
                .open(&p2)
                .unwrap()
                .set_modified(base + Duration::from_secs(10))
                .unwrap();
            fs::OpenOptions::new()
                .write(true)
                .open(&p3)
                .unwrap()
                .set_modified(base + Duration::from_secs(20))
                .unwrap();

            // Leave a stray file in tmp/ to verify startup sweep.
            let stray = cache.create_temp_path();
            fs::write(&stray, b"incomplete").unwrap();
        }

        // Reopen with smaller budget: 20 bytes -> oldest (ha) evicted.
        let reopened = TieredCache::open(dir.path(), 20).unwrap();
        assert_eq!(fs::read_dir(dir.path().join("tmp")).unwrap().count(), 0);
        assert_eq!(reopened.get_path(&ha, BlobKind::Dicom), None);
        assert!(!reopened.path_of(&ha, BlobKind::Dicom).exists());
        assert!(reopened.get_path(&hb, BlobKind::Nifti).is_some());
        assert!(reopened.get_path(&hc, BlobKind::NiftiGz).is_some());

        let stats = reopened.stats();
        assert_eq!(stats.entries, 2);
        assert_eq!(stats.bytes, 20);
        assert_eq!(stats.evictions, 1);
    }

    #[test]
    fn remove_deletes_only_specified_kind_and_is_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let cache = TieredCache::open(dir.path(), 1024).unwrap();

        let data = b"same-payload";
        let (h, t1) = stage_bytes(&cache, data);
        let (_, t2) = stage_bytes(&cache, data);
        let len = data.len() as u64;

        cache
            .insert_from_file(h, BlobKind::Dicom, &t1, len)
            .unwrap()
            .unwrap();
        cache
            .insert_from_file(h, BlobKind::Nifti, &t2, len)
            .unwrap()
            .unwrap();

        cache.remove(&h, BlobKind::Dicom).unwrap();
        cache.remove(&h, BlobKind::Dicom).unwrap();

        assert_eq!(cache.get_path(&h, BlobKind::Dicom), None);
        assert!(!cache.path_of(&h, BlobKind::Dicom).exists());
        assert!(cache.get_path(&h, BlobKind::Nifti).is_some());

        let stats = cache.stats();
        assert_eq!(stats.entries, 1);
        assert_eq!(stats.bytes, len);
    }

    #[test]
    fn prune_unreferenced_removes_unlisted_hashes() {
        let dir = tempfile::tempdir().unwrap();
        let cache = TieredCache::open(dir.path(), 1024).unwrap();

        let (ha, ta) = stage_bytes(&cache, b"alpha");
        let (hb, tb) = stage_bytes(&cache, b"beta-blob");
        let (hc, tc) = stage_bytes(&cache, b"gamma");

        cache
            .insert_from_file(ha, BlobKind::Dicom, &ta, 5)
            .unwrap()
            .unwrap();
        cache
            .insert_from_file(hb, BlobKind::Htj2k, &tb, 9)
            .unwrap()
            .unwrap();
        cache
            .insert_from_file(hc, BlobKind::Nifti, &tc, 5)
            .unwrap()
            .unwrap();

        let referenced: HashSet<BlobHash> = [ha, hc].into_iter().collect();
        let removed = cache.prune_unreferenced(&referenced).unwrap();
        assert_eq!(removed, 1);
        assert_eq!(cache.get_path(&hb, BlobKind::Htj2k), None);
        assert!(!cache.path_of(&hb, BlobKind::Htj2k).exists());
        assert!(cache.get_path(&ha, BlobKind::Dicom).is_some());
        assert!(cache.get_path(&hc, BlobKind::Nifti).is_some());

        let stats = cache.stats();
        assert_eq!(stats.entries, 2);
        assert_eq!(stats.bytes, 10);
    }

    #[test]
    fn insert_existing_target_cleans_source_and_refreshes_lru() {
        let dir = tempfile::tempdir().unwrap();
        let cache = TieredCache::open(dir.path(), 20).unwrap();

        let (ha, ta1) = stage_bytes(&cache, b"aaaaaaaaaa"); // 10
        let (hb, tb) = stage_bytes(&cache, b"bbbbbbbbbb"); // 10
        let (hc, tc) = stage_bytes(&cache, b"cccccccccc"); // 10

        cache
            .insert_from_file(ha, BlobKind::Dicom, &ta1, 10)
            .unwrap()
            .unwrap();
        cache
            .insert_from_file(hb, BlobKind::Dicom, &tb, 10)
            .unwrap()
            .unwrap();

        // Re-insert A from a new temp file: must clean temp file and bump A past B.
        let (_, ta2) = stage_bytes(&cache, b"aaaaaaaaaa");
        let p = cache
            .insert_from_file(ha, BlobKind::Dicom, &ta2, 10)
            .unwrap()
            .unwrap();
        assert!(!ta2.exists());
        assert!(p.is_file());

        // Inserting C should now evict B, keeping A and C.
        cache
            .insert_from_file(hc, BlobKind::Dicom, &tc, 10)
            .unwrap()
            .unwrap();

        assert!(cache.get_path(&ha, BlobKind::Dicom).is_some());
        assert!(cache.get_path(&hc, BlobKind::Dicom).is_some());
        assert_eq!(cache.get_path(&hb, BlobKind::Dicom), None);
    }

    #[test]
    fn send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<TieredCache>();
        assert_send_sync::<CacheStats>();
    }
}
