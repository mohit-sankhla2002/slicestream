//! Recursive, streaming walk over an uploaded file: ZIP, tar, gzip, 7z and
//! RAR (feature `rar`) containers (nested to `max_depth`), DICOM and NIfTI
//! leaves.
//!
//! Input is untrusted. Entry names are only reported, never used as paths;
//! nested containers are spooled to `NamedTempFile`s in `tmp_dir` that are
//! deleted on drop; nothing is held whole in memory.

use std::fmt;
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;

use flate2::read::MultiGzDecoder;
use tempfile::NamedTempFile;

use crate::count::{Budget, Counted};
use crate::sevenz::{self, Problem};
use crate::{Kind, SNIFF_LEN, detect};

/// Safety limits for one walk (`[archives]` config).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Limits {
    /// Nesting levels allowed below the uploaded file.
    pub max_depth: u32,
    /// File entries seen across the whole upload.
    pub max_entries: u64,
    /// Bytes read out of decoders and entry streams (plus nested spools).
    pub max_expanded_bytes: u64,
    /// Abort when free space in `tmp_dir` falls below this.
    pub min_free_bytes: u64,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            max_depth: 4,
            max_entries: 200_000,
            max_expanded_bytes: 64 * 1024 * 1024 * 1024,
            min_free_bytes: 2 * 1024 * 1024 * 1024,
        }
    }
}

/// A DICOM or NIfTI item found by the walk.
pub struct Leaf<'a> {
    /// `<parent>!/<entry name>`; the top level is the display name.
    pub path: &'a str,
    /// `Kind::Dicom` or `Kind::Nifti`.
    pub kind: Kind,
    /// NIfTI stored gzip-compressed (`.nii.gz`); `reader` yields the gz bytes.
    pub compressed: bool,
    /// First ≤ `SNIFF_LEN` decompressed bytes.
    pub head: &'a [u8],
    /// Raw bytes to store: the gz stream for a compressed NIfTI, else the
    /// plain content. Reads are counted against the limits.
    pub reader: &'a mut dyn Read,
}

#[derive(Debug)]
pub enum Event<'a> {
    /// A container could not be read; its siblings are still walked.
    ContainerFailed { path: &'a str, reason: String },
    /// One entry could not be read (bad local header, CRC mismatch,
    /// unsupported method, encrypted) and the rest of the container is still
    /// walked: ZIP entries, non-solid RAR entries, and the entries of one 7z
    /// block (a broken solid block fails all its remaining entries).
    EntryFailed { path: &'a str, reason: String },
    /// An entry that is neither a container, DICOM nor NIfTI (or a DICOMDIR,
    /// or a GNU sparse tar entry).
    Skipped { path: &'a str },
}

pub trait Sink {
    /// Called for DICOM and NIfTI leaves only. An `Err` that is not caused by
    /// the leaf reader stops the walk with `WalkError::Io`.
    ///
    /// If `leaf.reader` returns an error (broken input or a limit abort), the
    /// sink must discard whatever it wrote for this leaf: the bytes are
    /// incomplete. The walker reports the failure itself.
    fn leaf(&mut self, leaf: Leaf<'_>) -> io::Result<()>;
    fn event(&mut self, ev: Event<'_>);
    /// Running totals, called each time a file entry is counted (before it
    /// is read, so `bytes_expanded` lags by up to one entry). Cheap; the
    /// default does nothing.
    fn progress(&mut self, entries_seen: u64, bytes_expanded: u64) {
        let _ = (entries_seen, bytes_expanded);
    }
}

#[derive(Debug)]
pub enum WalkError {
    /// A whole-upload limit was crossed; the reason is user-facing.
    Aborted(String),
    /// Local I/O failure (opening the input, spooling, or the sink).
    Io(io::Error),
}

impl fmt::Display for WalkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WalkError::Aborted(r) => f.write_str(r),
            WalkError::Io(e) => write!(f, "i/o error: {e}"),
        }
    }
}

impl std::error::Error for WalkError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            WalkError::Io(e) => Some(e),
            WalkError::Aborted(_) => None,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WalkStats {
    pub entries_seen: u64,
    pub bytes_expanded: u64,
}

/// Walk `path` (any Kind), reporting leaves and events to `sink`. Returns
/// the totals counted so far even when the walk fails or aborts.
pub fn walk_file(
    path: &Path,
    display_name: &str,
    tmp_dir: &Path,
    limits: &Limits,
    sink: &mut dyn Sink,
) -> (WalkStats, Result<(), WalkError>) {
    walk_file_continue(
        path,
        display_name,
        tmp_dir,
        limits,
        WalkStats::default(),
        sink,
    )
}

/// [`walk_file`] for one of several files that share one budget: `spent`
/// is what earlier walks used (counted against `limits`, included in the
/// returned and reported totals). A local file that cannot be opened or
/// read fails with `WalkError::Io` before any entry is counted, so the
/// returned totals equal `spent`.
pub fn walk_file_continue(
    path: &Path,
    display_name: &str,
    tmp_dir: &Path,
    limits: &Limits,
    spent: WalkStats,
    sink: &mut dyn Sink,
) -> (WalkStats, Result<(), WalkError>) {
    let budget = Budget::new(
        limits,
        tmp_dir.to_path_buf(),
        spent.entries_seen,
        spent.bytes_expanded,
    );
    let mut w = Walker {
        budget: &budget,
        tmp_dir,
        sink,
    };
    let display_name = capped(display_name, MAX_PATH_BYTES);
    let res = w.top(path, &display_name);
    let stats = WalkStats {
        entries_seen: budget.entries(),
        bytes_expanded: budget.bytes(),
    };
    let res = match res {
        Ok(()) => Ok(()),
        Err(Fail::Abort(r)) => Err(WalkError::Aborted(r)),
        Err(Fail::Io(e)) => Err(WalkError::Io(e)),
        // `container` turns these into events; only reachable if that
        // invariant breaks, so report rather than panic.
        Err(Fail::Container(r)) => Err(WalkError::Io(io::Error::other(r))),
    };
    (stats, res)
}

/// Internal failure, by blast radius.
enum Fail {
    /// Stop the whole walk (limit crossed).
    Abort(String),
    /// Stop the whole walk (our own I/O or the sink failed).
    Io(io::Error),
    /// The current container is unreadable: report it and continue with its
    /// siblings. The string is the full user-facing reason.
    Container(String),
}

fn cannot_read(e: impl fmt::Display) -> String {
    format!("cannot read archive: {e}")
}

struct Walker<'b> {
    budget: &'b Budget,
    tmp_dir: &'b Path,
    sink: &'b mut dyn Sink,
}

impl Walker<'_> {
    fn top(&mut self, path: &Path, name: &str) -> Result<(), Fail> {
        let mut file = File::open(path).map_err(Fail::Io)?;
        let head = read_head(&mut file).map_err(Fail::Io)?;
        file.seek(SeekFrom::Start(0)).map_err(Fail::Io)?;
        match detect(&head) {
            kind @ (Kind::Dicom | Kind::Nifti | Kind::Other) => {
                self.count_entry()?;
                if kind == Kind::Other || is_dicomdir(&head) {
                    self.sink.event(Event::Skipped { path: name });
                    return Ok(());
                }
                let mut src = Counted::new(file, self.budget, true);
                self.leaf(name, kind, false, &head, &[], &mut src)
            }
            kind => self.container(file, path, kind, name, 0),
        }
    }

    fn count_entry(&mut self) -> Result<(), Fail> {
        let res = self.budget.add_entry().map_err(Fail::Abort);
        self.sink
            .progress(self.budget.entries(), self.budget.bytes());
        res
    }

    /// Classify an error from reading untrusted input.
    fn read_fail(&self, e: io::Error) -> Fail {
        match self.budget.aborted() {
            Some(r) => Fail::Abort(r),
            None => Fail::Container(cannot_read(e)),
        }
    }

    /// Classify the outcome of an operation that both reads untrusted input
    /// (`read_error` set by its `Counted`) and writes locally.
    fn settle(&self, res: io::Result<()>, read_error: Option<String>) -> Result<(), Fail> {
        if let Some(r) = self.budget.aborted() {
            return Err(Fail::Abort(r));
        }
        if let Some(m) = read_error {
            return Err(Fail::Container(cannot_read(m)));
        }
        res.map_err(Fail::Io)
    }

    /// Hand a leaf to the sink. `prefix` (already-read head bytes) is
    /// replayed before the rest of `src`.
    fn leaf<R: Read>(
        &mut self,
        path: &str,
        kind: Kind,
        compressed: bool,
        head: &[u8],
        prefix: &[u8],
        src: &mut Counted<'_, R>,
    ) -> Result<(), Fail> {
        let res = {
            let mut reader = prefix.chain(&mut *src);
            self.sink.leaf(Leaf {
                path,
                kind,
                compressed,
                head,
                reader: &mut reader,
            })
        };
        let read_error = src.take_error();
        self.settle(res, read_error)
    }

    /// Walk a container held in the local file `disk` (`file` is open on
    /// it). Failures of this container become a `ContainerFailed` event;
    /// aborts and I/O errors propagate.
    fn container(
        &mut self,
        file: File,
        disk: &Path,
        kind: Kind,
        path: &str,
        depth: u32,
    ) -> Result<(), Fail> {
        let res = match kind {
            Kind::Zip => self.zip(file, path, depth),
            Kind::Tar => self.tar(BufReader::new(file), path, depth, true),
            Kind::Gzip => self.gzip(file, path, depth),
            Kind::SevenZ => self.seven_z(file, path, depth),
            #[cfg(all(feature = "rar", unix))]
            Kind::Rar => self.rar(disk, path, depth),
            #[cfg(not(all(feature = "rar", unix)))]
            Kind::Rar => {
                let _ = disk;
                Err(Fail::Container("RAR support not built in".into()))
            }
            Kind::Dicom | Kind::Nifti | Kind::Other => Ok(()),
        };
        match res {
            Err(Fail::Container(reason)) => {
                self.sink.event(Event::ContainerFailed { path, reason });
                Ok(())
            }
            other => other,
        }
    }

    /// One file entry of a container: classify from its first bytes, then
    /// skip it, hand it to the sink, or spool and walk it as a nested container.
    fn entry<R: Read>(
        &mut self,
        src: &mut Counted<'_, R>,
        path: &str,
        depth: u32,
    ) -> Result<(), Fail> {
        self.count_entry()?;
        let head = read_head(src).map_err(|e| self.read_fail(e))?;
        match detect(&head) {
            Kind::Other => {
                self.sink.event(Event::Skipped { path });
                Ok(())
            }
            Kind::Dicom if is_dicomdir(&head) => {
                self.sink.event(Event::Skipped { path });
                Ok(())
            }
            kind @ (Kind::Dicom | Kind::Nifti) => self.leaf(path, kind, false, &head, &head, src),
            kind => self.nested(kind, &head, src, path, depth),
        }
    }

    /// A container read from a stream (`head` already read from `src`):
    /// check depth, spool to a temp file in `tmp_dir`, walk it at depth+1.
    fn nested<R: Read>(
        &mut self,
        kind: Kind,
        head: &[u8],
        src: &mut Counted<'_, R>,
        path: &str,
        depth: u32,
    ) -> Result<(), Fail> {
        let Some(depth) = self.deeper(path, depth) else {
            return Ok(());
        };
        let spool = self.spool(head, src)?;
        self.container(reopen(&spool)?, spool.path(), kind, path, depth)
        // `spool` is dropped (and deleted) here.
    }

    /// The depth for a container nested at `depth`, or `None` (reported)
    /// when that is too deep.
    fn deeper(&mut self, path: &str, depth: u32) -> Option<u32> {
        let max = self.budget.limits().max_depth;
        let depth = depth.saturating_add(1);
        if depth > max {
            self.sink.event(Event::ContainerFailed {
                path,
                reason: format!("too deeply nested (limit {max})"),
            });
            return None;
        }
        Some(depth)
    }

    /// Read everything left in `src` (counted) and drop it.
    fn drain<R: Read>(&self, src: &mut Counted<'_, R>) -> Result<(), Fail> {
        let res = io::copy(src, &mut io::sink()).map(drop);
        let read_error = src.take_error();
        self.settle(res, read_error)
    }

    /// Copy `head` + the rest of `src` to a temp file in `tmp_dir`. The bytes
    /// are counted by `src` as they are read.
    fn spool<R: Read>(&self, head: &[u8], src: &mut Counted<'_, R>) -> Result<NamedTempFile, Fail> {
        let tmp = NamedTempFile::new_in(self.tmp_dir).map_err(Fail::Io)?;
        let res = (|| {
            let mut w = BufWriter::with_capacity(64 * 1024, tmp.as_file());
            w.write_all(head)?;
            io::copy(src, &mut w)?;
            w.flush()
        })();
        let read_error = src.take_error();
        self.settle(res, read_error)?;
        Ok(tmp)
    }

    fn zip(&mut self, file: File, path: &str, depth: u32) -> Result<(), Fail> {
        // The zip crate keeps metadata for every central-directory record in
        // memory: refuse an archive whose directory is too big, or that
        // declares more entries than the budget has left, before it parses.
        let cd = zip_central_directory(&file).map_err(Fail::Io)?;
        if cd.bytes > MAX_ZIP_CENTRAL_DIRECTORY {
            return Err(Fail::Container(cannot_read("central directory too large")));
        }
        let limits = self.budget.limits();
        if cd.entries > limits.max_entries.saturating_sub(self.budget.entries()) {
            return Err(Fail::Abort(self.budget.abort_entries()));
        }
        let mut ar = zip::ZipArchive::new(BufReader::new(file))
            .map_err(|e| Fail::Container(cannot_read(e)))?;
        // Every file encrypted: the archive is. Some encrypted: those entries.
        let mut files = 0usize;
        let mut encrypted = 0usize;
        for i in 0..ar.len() {
            let meta = ar
                .by_index_data(i)
                .map_err(|e| Fail::Container(cannot_read(e)))?;
            if !(meta.is_dir() || meta.is_symlink()) {
                files += 1;
                encrypted += usize::from(meta.encrypted());
            }
        }
        if files > 0 && encrypted == files {
            return Err(Fail::Container("encrypted archive".into()));
        }
        for i in 0..ar.len() {
            let (name, is_encrypted) = {
                let meta = ar
                    .by_index_data(i)
                    .map_err(|e| Fail::Container(cannot_read(e)))?;
                if meta.is_dir() || meta.is_symlink() {
                    continue;
                }
                let name = meta
                    .name()
                    .map(|n| n.into_owned())
                    .unwrap_or_else(|_| String::from_utf8_lossy(meta.name_raw()).into_owned());
                (name, meta.encrypted())
            };
            let entry_path = entry_path(path, &name);
            let res = if is_encrypted {
                self.count_entry()?;
                Err(Fail::Container("encrypted archive".into()))
            } else {
                match ar.by_index(i) {
                    Ok(zf) => {
                        let mut src = Counted::new(zf, self.budget, true);
                        self.entry(&mut src, &entry_path, depth)
                    }
                    Err(e) => {
                        self.count_entry()?;
                        Err(Fail::Container(cannot_read(e)))
                    }
                }
            };
            // Random access: one bad entry fails only itself.
            match res {
                Err(Fail::Container(reason)) => self.sink.event(Event::EntryFailed {
                    path: &entry_path,
                    reason,
                }),
                other => other?,
            }
        }
        Ok(())
    }

    /// Walk a tar stream. `count_entries`: charge entry reads to the budget
    /// (false when `r` is already a counted decoder, to avoid double counting).
    ///
    /// Iterates raw headers so that GNU long-name/long-link and pax headers,
    /// which the tar crate would read whole into memory, are size-capped here.
    fn tar<R: Read>(
        &mut self,
        r: R,
        path: &str,
        depth: u32,
        count_entries: bool,
    ) -> Result<(), Fail> {
        let mut ar = tar::Archive::new(r);
        let entries = ar.entries().map_err(|e| self.read_fail(e))?.raw(true);
        let mut long_name: Option<Vec<u8>> = None;
        let mut pax_path: Option<Vec<u8>> = None;
        let mut pax_size: Option<u64> = None;
        for item in entries {
            let mut entry = item.map_err(|e| self.read_fail(e))?;
            let et = entry.header().entry_type();
            // Raw size as stored (the tar crate skips data by this); `size()`
            // would report a sparse file's expanded size instead.
            let size = entry.header().entry_size().map_err(|e| self.read_fail(e))?;
            if et.is_gnu_longname()
                || et.is_gnu_longlink()
                || et.is_pax_local_extensions()
                || et.is_pax_global_extensions()
            {
                if size > MAX_TAR_META {
                    return Err(Fail::Container(cannot_read(
                        "oversized tar metadata header",
                    )));
                }
                let mut data = Vec::new();
                (&mut entry)
                    .take(size)
                    .read_to_end(&mut data)
                    .map_err(|e| self.read_fail(e))?;
                if et.is_gnu_longname() {
                    while data.last() == Some(&0) {
                        data.pop();
                    }
                    long_name = Some(data);
                } else if et.is_pax_local_extensions() {
                    for ext in tar::PaxExtensions::new(&data) {
                        let ext = ext.map_err(|e| self.read_fail(e))?;
                        match ext.key_bytes() {
                            b"path" => pax_path = Some(ext.value_bytes().to_vec()),
                            b"size" => {
                                let v = ext
                                    .value()
                                    .ok()
                                    .and_then(|v| v.parse::<u64>().ok())
                                    .ok_or_else(|| Fail::Container(cannot_read("bad pax size")))?;
                                pax_size = Some(v);
                            }
                            _ => {}
                        }
                    }
                }
                continue;
            }
            // Raw iteration skips entry data by the header size; a pax size
            // override would desynchronise the stream, so refuse it.
            if let Some(ps) = pax_size.take()
                && ps != size
            {
                return Err(Fail::Container(cannot_read(
                    "unsupported pax size override",
                )));
            }
            let pax = pax_path.take();
            let long = long_name.take();
            let name_bytes = match pax.or(long) {
                Some(n) => n,
                None => entry.path_bytes().into_owned(),
            };
            // Decode only what can be reported (a pax path may be 1 MiB),
            // but fingerprint the whole name so long names stay distinct.
            let shown = if name_bytes.len() > MAX_NAME_BYTES + MARKER_LEN {
                let head = String::from_utf8_lossy(&name_bytes[..MAX_NAME_BYTES]);
                format!("{head}{}", marker(&name_bytes)).into()
            } else {
                String::from_utf8_lossy(&name_bytes)
            };
            let entry_path = entry_path(path, &shown);
            if et.is_gnu_sparse() {
                // Raw iteration does not consume extended sparse header
                // blocks; skipping by entry size would desynchronise.
                if entry.header().as_gnu().is_some_and(|g| g.is_extended()) {
                    return Err(Fail::Container(cannot_read(
                        "unsupported extended sparse tar entry",
                    )));
                }
                self.count_entry()?;
                self.sink.event(Event::Skipped { path: &entry_path });
                continue;
            }
            // Only plain files; links, devices and directories are ignored.
            if !(et.is_file() || et.is_contiguous()) {
                continue;
            }
            // The tar crate reads entry data through `io::Take`, which ends
            // quietly at a truncated archive's EOF: insist on `size` bytes.
            let exact = Exact {
                inner: entry,
                remaining: size,
            };
            let mut src = Counted::new(exact, self.budget, count_entries);
            self.entry(&mut src, &entry_path, depth)?;
        }
        Ok(())
    }

    /// 7z through `sevenz-rust2`, after `sevenz::check` has vetted the
    /// header. Blocks are decoded one at a time; every byte decoded (also for
    /// entries that are skipped, which a solid block must decode to reach
    /// later ones) is read through a `Counted`. A block that fails fails its
    /// remaining entries; other blocks are still walked.
    fn seven_z(&mut self, file: File, path: &str, depth: u32) -> Result<(), Fail> {
        use sevenz_rust2::{Archive, ArchiveEntry, BlockDecoder, Password};

        let remaining = self
            .budget
            .limits()
            .max_entries
            .saturating_sub(self.budget.entries());
        match sevenz::check(&file, remaining, self.budget) {
            Ok(c) if c.empty => return Ok(()),
            Ok(_) => {}
            Err(Problem::TooManyEntries) => return Err(Fail::Abort(self.budget.abort_entries())),
            Err(Problem::Encrypted) => return Err(Fail::Container("encrypted archive".into())),
            Err(Problem::Bad(m)) => return Err(Fail::Container(cannot_read(m))),
            Err(Problem::Abort(r)) => return Err(Fail::Abort(r)),
            Err(Problem::Io(e)) if e.kind() == io::ErrorKind::UnexpectedEof => {
                return Err(Fail::Container(cannot_read("truncated")));
            }
            Err(Problem::Io(e)) => return Err(Fail::Io(e)),
        }
        let password = Password::empty();
        let mut src = BufReader::new(file);
        let archive = catch_unwind(AssertUnwindSafe(|| Archive::read(&mut src, &password)))
            .map_err(|_| Fail::Container(cannot_read(INTERNAL)))?
            .map_err(|e| Fail::Container(cannot_read(e)))?;

        // Directories, anti-items and symlinks are not entries (as in ZIP).
        let is_entry = |f: &ArchiveEntry| !(f.is_directory || f.is_anti_item || is_symlink_7z(f));
        let encrypted: Vec<bool> = archive
            .blocks
            .iter()
            .map(|b| {
                b.coders
                    .iter()
                    .any(|c| c.encoder_method_id() == sevenz::ID_AES)
            })
            .collect();
        // Every file with data encrypted: the archive is.
        let (mut files, mut locked) = (0usize, 0usize);
        for (i, f) in archive.files.iter().enumerate() {
            if f.has_stream && is_entry(f) {
                files += 1;
                let block = archive
                    .stream_map
                    .file_block_index
                    .get(i)
                    .copied()
                    .flatten();
                locked += usize::from(block.is_some_and(|b| encrypted.get(b) == Some(&true)));
            }
        }
        if files > 0 && locked == files {
            return Err(Fail::Container("encrypted archive".into()));
        }

        let budget = self.budget;
        for (b, &is_encrypted) in encrypted.iter().enumerate() {
            let first = archive.stream_map.block_first_file_index.get(b).copied();
            let count = BlockDecoder::new(1, b, &archive, &password, &mut src).entry_count();
            let members = first
                .and_then(|f| archive.files.get(f..f.checked_add(count)?))
                .ok_or_else(|| Fail::Container(cannot_read("bad block layout")))?;
            // sevenz-rust2 hands out a block's entries as this contiguous
            // run of the file list; a file without data inside it would
            // displace a later one (which would then never be read).
            if !members.iter().all(|f| f.has_stream) {
                return Err(Fail::Container(cannot_read("unsupported entry order")));
            }
            if is_encrypted {
                for f in members.iter().filter(|f| is_entry(f)) {
                    self.count_entry()?;
                    self.sink.event(Event::EntryFailed {
                        path: &entry_path(path, &f.name),
                        reason: "encrypted archive".into(),
                    });
                }
                continue;
            }
            // Index (in `members`) of the entry being handed out, if its
            // callback has not finished; and how many callbacks started.
            let mut current: Option<usize> = None;
            let mut started = 0usize;
            let mut fatal: Option<Fail> = None;
            let mut broken: Option<String> = None;
            let mut ours: Option<Box<dyn std::any::Any + Send>> = None;
            let res = catch_unwind(AssertUnwindSafe(|| {
                let dec = BlockDecoder::new(1, b, &archive, &password, &mut src);
                dec.for_each_entries(&mut |entry, r| {
                    current = Some(started);
                    started += 1;
                    let entry_path = entry_path(path, &entry.name);
                    let mut s = Counted::new(PanicGuard(r), budget, true);
                    // Decoder panics are turned into read errors by
                    // `PanicGuard`; a panic caught here comes from the sink
                    // or our own walk and is re-raised below, not reported
                    // as a broken archive.
                    let res = catch_unwind(AssertUnwindSafe(|| {
                        let res = if is_entry(entry) {
                            self.entry(&mut s, &entry_path, depth)
                        } else {
                            Ok(())
                        };
                        // Whatever was not read must still be decoded (and
                        // counted) before the next entry of the block.
                        res.and_then(|()| self.drain(&mut s))
                    }));
                    let res = match res {
                        Ok(res) => res,
                        Err(payload) => {
                            ours = Some(payload);
                            return Ok(false);
                        }
                    };
                    match res {
                        Ok(()) => {
                            current = None;
                            Ok(true)
                        }
                        Err(Fail::Container(reason)) => {
                            broken = Some(reason);
                            Ok(false)
                        }
                        Err(f) => {
                            fatal = Some(f);
                            Ok(false)
                        }
                    }
                })
            }));
            if let Some(payload) = ours {
                std::panic::resume_unwind(payload);
            }
            if let Some(f) = fatal {
                return Err(f);
            }
            let reason = match res {
                Err(_) => Some(cannot_read(INTERNAL)),
                Ok(Err(e)) => Some(cannot_read(e)),
                Ok(Ok(_)) => broken,
            };
            let Some(reason) = reason else { continue };
            // The entry in progress (already counted, if an entry) and every
            // later one in the block fail.
            for (k, f) in members.iter().enumerate().skip(current.unwrap_or(started)) {
                if !is_entry(f) {
                    continue;
                }
                if Some(k) != current {
                    self.count_entry()?;
                }
                self.sink.event(Event::EntryFailed {
                    path: &entry_path(path, &f.name),
                    reason: reason.clone(),
                });
            }
        }
        // Files without data (none of them inside a block, checked above).
        for f in &archive.files {
            if !f.has_stream && is_entry(f) {
                let mut s = Counted::new(io::empty(), budget, true);
                self.entry(&mut s, &entry_path(path, &f.name), depth)?;
            }
        }
        Ok(())
    }

    /// RAR through UnRAR: one listing pass (entry count, encryption,
    /// dictionary sizes, volumes), then one pass that tests each entry,
    /// streaming its data into a spool in `tmp_dir`. UnRAR itself never
    /// writes a file. Non-solid archives fail per entry; in a solid archive
    /// a failed entry fails the rest of the archive.
    #[cfg(all(feature = "rar", unix))]
    fn rar(&mut self, disk: &Path, path: &str, depth: u32) -> Result<(), Fail> {
        use crate::rar::{Mode, Op, Rar};

        let reason = |e: crate::rar::Error| {
            if e.encrypted() {
                "encrypted archive".to_string()
            } else {
                cannot_read(e)
            }
        };
        let fail = |e| Fail::Container(reason(e));
        let budget = self.budget;
        let remaining = budget.limits().max_entries.saturating_sub(budget.entries());

        let mut list = Rar::open(disk, Mode::List).map_err(fail)?;
        if list.encrypted_headers() {
            return Err(Fail::Container("encrypted archive".into()));
        }
        if list.is_volume() {
            return Err(Fail::Container(cannot_read("multi-volume archive")));
        }
        let (mut declared, mut files, mut locked) = (0u64, 0u64, 0u64);
        while let Some(h) = list.read_header().map_err(fail)? {
            declared += 1;
            if declared > remaining {
                return Err(Fail::Abort(budget.abort_entries()));
            }
            if h.dictionary() > sevenz::MAX_DICT {
                return Err(Fail::Container(cannot_read(format!(
                    "dictionary too large (limit {} MiB)",
                    sevenz::MAX_DICT >> 20
                ))));
            }
            if h.is_file() {
                files += 1;
                locked += u64::from(h.encrypted());
            }
            list.process(Op::Skip, &mut |_| true).map_err(fail)?;
        }
        drop(list);
        if files > 0 && locked == files {
            return Err(Fail::Container("encrypted archive".into()));
        }

        let mut ar = Rar::open(disk, Mode::Extract).map_err(fail)?;
        let solid = ar.is_solid();
        // Count decoded bytes that are thrown away.
        let mut count_only = |d: &[u8]| budget.add_bytes(d.len() as u64).is_ok();
        while let Some(h) = ar.read_header().map_err(fail)? {
            let entry_path = entry_path(path, &h.name);
            if !h.is_file() || h.encrypted() {
                if h.is_file() {
                    self.count_entry()?;
                    if solid {
                        return Err(Fail::Container("encrypted archive".into()));
                    }
                    self.sink.event(Event::EntryFailed {
                        path: &entry_path,
                        reason: "encrypted archive".into(),
                    });
                }
                // A solid archive decodes skipped data too: count it.
                let op = if solid { Op::Test } else { Op::Skip };
                let res = ar.process(op, &mut count_only);
                if let Some(r) = budget.aborted() {
                    return Err(Fail::Abort(r));
                }
                res.map_err(fail)?;
                continue;
            }
            let spool = NamedTempFile::new_in(self.tmp_dir).map_err(Fail::Io)?;
            let mut write_error = None;
            let res = {
                let mut w = BufWriter::with_capacity(64 * 1024, spool.as_file());
                let res = ar.process(Op::Test, &mut |d| {
                    if budget.add_bytes(d.len() as u64).is_err() {
                        return false;
                    }
                    if let Err(e) = w.write_all(d) {
                        write_error = Some(e);
                        return false;
                    }
                    true
                });
                if let Err(e) = w.flush()
                    && write_error.is_none()
                {
                    write_error = Some(e);
                }
                res
            };
            if let Some(r) = budget.aborted() {
                return Err(Fail::Abort(r));
            }
            if let Some(e) = write_error {
                return Err(Fail::Io(e));
            }
            match res {
                Ok(()) => self.entry_file(&spool, &entry_path, depth)?,
                Err(e) => {
                    self.count_entry()?;
                    let reason = reason(e);
                    if solid {
                        // Later entries depend on this one's data.
                        return Err(Fail::Container(reason));
                    }
                    self.sink.event(Event::EntryFailed {
                        path: &entry_path,
                        reason,
                    });
                }
            }
        }
        Ok(())
    }

    /// One entry already decoded into `spool`: classify it, then skip it,
    /// hand it to the sink, or walk it in place as a nested container.
    #[cfg(all(feature = "rar", unix))]
    fn entry_file(&mut self, spool: &NamedTempFile, path: &str, depth: u32) -> Result<(), Fail> {
        self.count_entry()?;
        let mut file = reopen(spool)?;
        let head = read_head(&mut file).map_err(Fail::Io)?;
        file.seek(SeekFrom::Start(0)).map_err(Fail::Io)?;
        match detect(&head) {
            Kind::Other => {
                self.sink.event(Event::Skipped { path });
                Ok(())
            }
            Kind::Dicom if is_dicomdir(&head) => {
                self.sink.event(Event::Skipped { path });
                Ok(())
            }
            kind @ (Kind::Dicom | Kind::Nifti) => {
                // Already counted while UnRAR decoded it into the spool.
                let mut src = Counted::new(file, self.budget, false);
                self.leaf(path, kind, false, &head, &[], &mut src)
            }
            kind => match self.deeper(path, depth) {
                Some(depth) => self.container(file, spool.path(), kind, path, depth),
                None => Ok(()),
            },
        }
    }

    /// gzip: peek the decompressed head and classify the inner stream. The
    /// decompressed layer keeps the gzip's path: `x.zip.gz!/IM1`.
    fn gzip(&mut self, file: File, path: &str, depth: u32) -> Result<(), Fail> {
        let budget = self.budget;
        let mut dec = Counted::new(MultiGzDecoder::new(BufReader::new(&file)), budget, true);
        let head = read_head(&mut dec).map_err(|e| self.read_fail(e))?;
        match detect(&head) {
            Kind::Tar => {
                let r = (&head[..]).chain(&mut dec);
                self.tar(r, path, depth, false)
            }
            Kind::Nifti => {
                drop(dec);
                let mut raw = &file;
                raw.seek(SeekFrom::Start(0)).map_err(Fail::Io)?;
                let mut src = Counted::new(raw, budget, true);
                self.leaf(path, Kind::Nifti, true, &head, &[], &mut src)
            }
            Kind::Dicom if !is_dicomdir(&head) => {
                self.leaf(path, Kind::Dicom, false, &head, &head, &mut dec)
            }
            kind @ (Kind::Zip | Kind::SevenZ | Kind::Rar | Kind::Gzip) => {
                self.nested(kind, &head, &mut dec, path, depth)
            }
            Kind::Dicom | Kind::Other => {
                self.sink.event(Event::Skipped { path });
                Ok(())
            }
        }
    }
}

/// Longest entry name reported (bytes, before the `…` marker).
pub const MAX_NAME_BYTES: usize = 1024;
/// Longest reported path, including the marker.
pub const MAX_PATH_BYTES: usize = 4096;
const ELLIPSIS: &str = "…";
/// Bytes of the `…#<16 hex>` marker [`capped`] appends.
const MARKER_LEN: usize = 3 + 1 + 16;

/// `s` if it fits in `max` bytes, else its longest prefix (on a char
/// boundary) that leaves room for the marker, followed by `…#<16 hex>`: a
/// fingerprint of the whole of `s`, so two long names that share a prefix
/// stay distinct (they are compared when linking NIfTI to patients).
fn capped(s: &str, max: usize) -> std::borrow::Cow<'_, str> {
    if s.len() <= max {
        return s.into();
    }
    let marker = marker(s.as_bytes());
    let mut end = max.saturating_sub(marker.len());
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{marker}", &s[..end]).into()
}

/// `…#<16 hex>`: the truncation marker with a fingerprint of all of `bytes`.
fn marker(bytes: &[u8]) -> String {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    std::hash::Hasher::write(&mut h, bytes);
    format!("{ELLIPSIS}#{:016x}", std::hash::Hasher::finish(&h))
}

/// The reported path of entry `name` inside `parent`: `<parent>!/<name>`,
/// with the name capped at [`MAX_NAME_BYTES`] and the whole at
/// [`MAX_PATH_BYTES`] (entry names are untrusted and may be huge).
fn entry_path(parent: &str, name: &str) -> String {
    let name = capped(name, MAX_NAME_BYTES + MARKER_LEN);
    capped(&format!("{parent}!/{name}"), MAX_PATH_BYTES).into_owned()
}

/// Reason detail when a decoder library panicked (caught).
const INTERNAL: &str = "internal decoder error";

/// A fresh handle on a spooled file, at its start.
fn reopen(spool: &NamedTempFile) -> Result<File, Fail> {
    let mut file = spool.as_file().try_clone().map_err(Fail::Io)?;
    file.seek(SeekFrom::Start(0)).map_err(Fail::Io)?;
    Ok(file)
}

/// Turns a panic inside a decoder's `read` into an error, so it never
/// unwinds through the sink.
struct PanicGuard<R>(R);

impl<R: Read> Read for PanicGuard<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        catch_unwind(AssertUnwindSafe(|| self.0.read(buf)))
            .unwrap_or_else(|_| Err(io::Error::other(INTERNAL)))
    }
}

/// Yields exactly `remaining` bytes of `inner`, failing with
/// `UnexpectedEof` if `inner` ends first.
struct Exact<R> {
    inner: R,
    remaining: u64,
}

impl<R: Read> Read for Exact<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.remaining == 0 || buf.is_empty() {
            return Ok(0);
        }
        let max = usize::try_from(self.remaining).map_or(buf.len(), |r| r.min(buf.len()));
        let n = self.inner.read(&mut buf[..max])?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated tar entry",
            ));
        }
        self.remaining -= n as u64;
        Ok(n)
    }
}

/// A 7z symlink: Unix mode (high 16 bits, flagged by 0x8000) S_IFLNK.
fn is_symlink_7z(f: &sevenz_rust2::ArchiveEntry) -> bool {
    let a = f.windows_attributes;
    f.has_windows_attributes && a & 0x8000 != 0 && (a >> 16) & 0o170000 == 0o120000
}

/// Cap on a ZIP central directory (the zip crate holds it all in memory).
const MAX_ZIP_CENTRAL_DIRECTORY: u64 = 256 * 1024 * 1024;
/// Cap on a tar GNU long-name/long-link or pax header's data.
const MAX_TAR_META: u64 = 1024 * 1024;

#[derive(Debug, Default, PartialEq, Eq)]
struct CentralDirectory {
    /// Largest declared entry count.
    entries: u64,
    /// Largest of the declared directory sizes and the real span from the
    /// declared directory offset to its end record.
    bytes: u64,
}

/// Look at every end-of-central-directory record (ZIP64 included) in the
/// last 64 KiB + 22 bytes, so a decoy record cannot hide a bigger one, and
/// report the worst case. All zeros if there is none.
fn zip_central_directory(mut file: &File) -> io::Result<CentralDirectory> {
    const EOCD: &[u8] = b"PK\x05\x06";
    const LOC64: &[u8] = b"PK\x06\x07";
    const EOCD64: &[u8] = b"PK\x06\x06";
    let len = file.seek(SeekFrom::End(0))?;
    let start = len.saturating_sub(22 + 65_535);
    file.seek(SeekFrom::Start(start))?;
    let mut tail = Vec::new();
    file.take(len - start).read_to_end(&mut tail)?;
    let le = |b: &[u8], o: usize, n: usize| -> u64 {
        b.get(o..o + n)
            .map(|x| x.iter().rev().fold(0u64, |a, &v| (a << 8) | u64::from(v)))
            .unwrap_or(0)
    };
    let mut cd = CentralDirectory::default();
    for i in 0..tail.len().saturating_sub(21) {
        if tail.get(i..i + 4) != Some(EOCD) {
            continue;
        }
        let pos = start + i as u64;
        let entries32 = le(&tail, i + 10, 2);
        let size32 = le(&tail, i + 12, 4);
        let offset32 = le(&tail, i + 16, 4);
        // ZIP64: a locator right before the EOCD points at the ZIP64 record,
        // whose values replace 32-bit fields holding the 0xFFFF.. sentinel.
        let mut zip64 = None;
        if let Some(loc_pos) = pos.checked_sub(20) {
            let mut loc = [0u8; 20];
            file.seek(SeekFrom::Start(loc_pos))?;
            file.read_exact(&mut loc)?;
            let off = le(&loc, 8, 8);
            if loc.get(0..4) == Some(LOC64) && off.saturating_add(56) <= len {
                let mut rec = [0u8; 56];
                file.seek(SeekFrom::Start(off))?;
                file.read_exact(&mut rec)?;
                if rec.get(0..4) == Some(EOCD64) {
                    zip64 = Some((off, rec));
                }
            }
        }
        let real = |v: u64, sentinel: u64| !(zip64.is_some() && v == sentinel);
        if real(entries32, 0xFFFF) {
            cd.entries = cd.entries.max(entries32);
        }
        if real(size32, 0xFFFF_FFFF) {
            cd.bytes = cd.bytes.max(size32);
        }
        if real(offset32, 0xFFFF_FFFF) {
            cd.bytes = cd.bytes.max(pos.saturating_sub(offset32));
        }
        if let Some((off, rec)) = zip64 {
            cd.entries = cd.entries.max(le(&rec, 32, 8));
            let size = le(&rec, 40, 8);
            let offset = le(&rec, 48, 8);
            cd.bytes = cd.bytes.max(size).max(off.saturating_sub(offset));
        }
    }
    file.seek(SeekFrom::Start(0))?;
    Ok(cd)
}

/// Read up to `SNIFF_LEN` bytes (fewer only at end of stream).
fn read_head<R: Read + ?Sized>(r: &mut R) -> io::Result<Vec<u8>> {
    let mut buf = vec![0u8; SNIFF_LEN];
    let mut n = 0;
    while n < buf.len() {
        match r.read(&mut buf[n..]) {
            Ok(0) => break,
            Ok(k) => n += k,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    buf.truncate(n);
    Ok(buf)
}

/// A DICOMDIR: Part-10 whose Media Storage SOP Class is
/// 1.2.840.10008.1.3.10 (Media Storage Directory Storage).
fn is_dicomdir(head: &[u8]) -> bool {
    const UID: &[u8] = b"1.2.840.10008.1.3.10";
    let meta = head.get(132..).unwrap_or_default();
    meta.windows(UID.len()).enumerate().any(|(i, w)| {
        w == UID && !matches!(meta.get(i + UID.len()), Some(c) if c.is_ascii_digit() || *c == b'.')
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn small_zip() -> Vec<u8> {
        use std::io::Write;
        let mut w = zip::ZipWriter::new(io::Cursor::new(Vec::new()));
        w.start_file("a", zip::write::SimpleFileOptions::default())
            .unwrap();
        w.write_all(b"hello").unwrap();
        w.finish().unwrap().into_inner()
    }

    fn cd_of(bytes: &[u8]) -> CentralDirectory {
        let mut f = tempfile::tempfile().unwrap();
        f.write_all(bytes).unwrap();
        zip_central_directory(&f).unwrap()
    }

    #[test]
    fn central_directory_bounds() {
        let z = small_zip();
        let eocd = z.windows(4).rposition(|w| w == b"PK\x05\x06").unwrap();
        let declared = u32::from_le_bytes(z[eocd + 12..eocd + 16].try_into().unwrap());
        let cd = cd_of(&z);
        assert_eq!(cd.entries, 1);
        assert_eq!(cd.bytes, u64::from(declared));

        // under-declared size: the real span from the offset still counts
        let mut z2 = z.clone();
        z2[eocd + 12..eocd + 16].copy_from_slice(&0u32.to_le_bytes());
        z2[eocd + 16..eocd + 20].copy_from_slice(&0u32.to_le_bytes());
        assert_eq!(cd_of(&z2).bytes, eocd as u64);

        // a decoy record at the end cannot hide a bigger one before it
        let mut z3 = z.clone();
        let mut decoy = z[eocd..eocd + 22].to_vec();
        decoy[10..12].copy_from_slice(&0u16.to_le_bytes());
        decoy[12..16].copy_from_slice(&0u32.to_le_bytes());
        z3.extend_from_slice(&decoy);
        assert_eq!(cd_of(&z3).entries, 1);

        assert_eq!(cd_of(b"not a zip"), CentralDirectory::default());
    }

    #[test]
    fn entry_paths_capped() {
        assert_eq!(entry_path("a.zip", "x/y"), "a.zip!/x/y");
        let long = "é".repeat(5000);
        let p = entry_path("a.zip", &long);
        assert!(p.contains(ELLIPSIS));
        assert!(p.len() <= "a.zip!/".len() + MAX_NAME_BYTES + MARKER_LEN);
        let parent = "p".repeat(MAX_PATH_BYTES);
        let p = entry_path(&parent, &long);
        assert!(p.len() <= MAX_PATH_BYTES && p.contains(ELLIPSIS));
        assert_eq!(capped("abc", 3), "abc");
        let hundred = "a".repeat(100);
        let c = capped(&hundred, 30);
        assert!(c.len() <= 30 && c.starts_with("aaaaaaaaaa") && c.contains("…#"));
    }

    #[test]
    fn capped_names_sharing_a_prefix_stay_distinct() {
        let base = "d".repeat(2000);
        let a = entry_path("a.zip", &format!("{base}X/in1.zip"));
        let b = entry_path("a.zip", &format!("{base}Y/in2.zip"));
        assert_ne!(a, b);
        // Deterministic: the same name always maps to the same path.
        assert_eq!(a, entry_path("a.zip", &format!("{base}X/in1.zip")));
        // The fingerprint holds no '/', so it cannot invent a directory.
        assert!(!a[a.find(ELLIPSIS).unwrap()..].contains('/'));
    }

    #[test]
    fn dicomdir_uid_must_end() {
        let mut h = vec![0u8; 132];
        h.extend_from_slice(b"xx1.2.840.10008.1.3.10\0");
        assert!(is_dicomdir(&h));
        let mut h = vec![0u8; 132];
        h.extend_from_slice(b"1.2.840.10008.1.3.101");
        assert!(!is_dicomdir(&h));
        assert!(!is_dicomdir(b"short"));
    }
}
