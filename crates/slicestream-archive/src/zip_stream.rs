//! Zero-temp-file, PKZIP / ZIP64 streaming archive writer.
//!
//! Supports both `Store` (method 0, zero compression CPU) and `Deflate` (method 8,
//! raw DEFLATE via `flate2` / `zlib-rs`) with hardware-accelerated `crc32fast`
//! checksums. Entries can either be prepared ahead of time (allowing parallel
//! per-entry compression across worker threads) or streamed chunk-by-chunk with
//! PKZIP Data Descriptors (flag bit 3) so arbitrarily large instances never
//! buffer whole in memory.

use std::io::{self, Write};

use crc32fast::Hasher as Crc32Hasher;
use flate2::Compression;
use flate2::write::DeflateEncoder;

const LOCAL_FILE_HEADER_SIG: u32 = 0x0403_4b50;
const DATA_DESCRIPTOR_SIG: u32 = 0x0807_4b50;
const CENTRAL_DIR_HEADER_SIG: u32 = 0x0201_4b50;
const ZIP64_EOCD_SIG: u32 = 0x0606_4b50;
const ZIP64_EOCD_LOCATOR_SIG: u32 = 0x0706_4b50;
const EOCD_SIG: u32 = 0x0605_4b50;

const ZIP64_EXTRA_ID: u16 = 0x0001;
const FLAG_DATA_DESCRIPTOR: u16 = 0x0008;
const FLAG_UTF8: u16 = 0x0800;

const VERSION_DEFAULT: u16 = 20; // 2.0 (DEFLATE / Store)
const VERSION_ZIP64: u16 = 45; // 4.5 (ZIP64)

/// Compression method for ZIP entries.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ZipCompression {
    /// Method 0: stored uncompressed (zero compression CPU, fastest for already-compressed DICOM).
    Store,
    /// Method 8: raw DEFLATE (`Compression::fast()` via `zlib-rs`).
    #[default]
    Deflate,
}

impl ZipCompression {
    pub fn method_id(self) -> u16 {
        match self {
            Self::Store => 0,
            Self::Deflate => 8,
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "store" | "none" | "uncompressed" => Some(Self::Store),
            "deflate" | "zip" | "fast" => Some(Self::Deflate),
            _ => None,
        }
    }
}

/// A ZIP entry whose payload, CRC-32, and sizes are already computed (e.g. on a
/// worker thread in a parallel prefetch pipeline).
#[derive(Debug, Clone)]
pub struct PreparedZipEntry {
    pub name: String,
    pub compression: ZipCompression,
    pub crc32: u32,
    pub uncompressed_size: u64,
    pub data: Vec<u8>,
}

impl PreparedZipEntry {
    /// Compute CRC-32 and optionally DEFLATE-compress `raw` into a ready entry.
    pub fn from_raw(
        name: String,
        raw: &[u8],
        compression: ZipCompression,
    ) -> io::Result<PreparedZipEntry> {
        let crc32 = crc32fast::hash(raw);
        let uncompressed_size = raw.len() as u64;
        let data = match compression {
            ZipCompression::Store => raw.to_vec(),
            ZipCompression::Deflate => {
                let mut enc = DeflateEncoder::new(
                    Vec::with_capacity((raw.len() / 2).max(256)),
                    Compression::fast(),
                );
                enc.write_all(raw)?;
                enc.finish()?
            }
        };
        Ok(PreparedZipEntry {
            name,
            compression,
            crc32,
            uncompressed_size,
            data,
        })
    }

    /// Build a `Store` entry taking ownership of `raw` without copying.
    pub fn from_owned_store(name: String, raw: Vec<u8>) -> PreparedZipEntry {
        let crc32 = crc32fast::hash(&raw);
        let uncompressed_size = raw.len() as u64;
        PreparedZipEntry {
            name,
            compression: ZipCompression::Store,
            crc32,
            uncompressed_size,
            data: raw,
        }
    }
}

struct CentralDirRecord {
    name: Vec<u8>,
    flags: u16,
    method: u16,
    crc32: u32,
    compressed_size: u64,
    uncompressed_size: u64,
    local_header_offset: u64,
}

/// Incremental, memory-bounded PKZIP / ZIP64 writer that emits raw byte chunks
/// ready to stream over HTTP without creating temporary files on disk.
#[derive(Default)]
pub struct ZipStreamWriter {
    offset: u64,
    records: Vec<CentralDirRecord>,
}

/// Active state for one entry being streamed chunk-by-chunk (using Data Descriptors).
pub struct StreamingZipEntry {
    name: Vec<u8>,
    compression: ZipCompression,
    local_header_offset: u64,
    crc: Crc32Hasher,
    uncompressed_size: u64,
    compressed_size: u64,
    deflater: Option<DeflateEncoder<Vec<u8>>>,
}

impl ZipStreamWriter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Encode a prepared entry's local header + payload in one contiguous buffer.
    pub fn write_prepared(&mut self, entry: PreparedZipEntry) -> Vec<u8> {
        let name_bytes = entry.name.into_bytes();
        let compressed_size = entry.data.len() as u64;
        let uncompressed_size = entry.uncompressed_size;
        let need_zip64 =
            compressed_size >= u64::from(u32::MAX) || uncompressed_size >= u64::from(u32::MAX);
        let version = if need_zip64 {
            VERSION_ZIP64
        } else {
            VERSION_DEFAULT
        };
        let flags = FLAG_UTF8;
        let method = entry.compression.method_id();
        let local_header_offset = self.offset;

        let extra_len: u16 = if need_zip64 { 20 } else { 0 };
        let mut out =
            Vec::with_capacity(30 + name_bytes.len() + usize::from(extra_len) + entry.data.len());
        out.extend_from_slice(&LOCAL_FILE_HEADER_SIG.to_le_bytes());
        out.extend_from_slice(&version.to_le_bytes());
        out.extend_from_slice(&flags.to_le_bytes());
        out.extend_from_slice(&method.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes()); // mod time
        out.extend_from_slice(&0x0021u16.to_le_bytes()); // mod date (1980-01-01)
        out.extend_from_slice(&entry.crc32.to_le_bytes());
        if need_zip64 {
            out.extend_from_slice(&u32::MAX.to_le_bytes());
            out.extend_from_slice(&u32::MAX.to_le_bytes());
        } else {
            out.extend_from_slice(&(compressed_size as u32).to_le_bytes());
            out.extend_from_slice(&(uncompressed_size as u32).to_le_bytes());
        }
        out.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
        out.extend_from_slice(&extra_len.to_le_bytes());
        out.extend_from_slice(&name_bytes);
        if need_zip64 {
            out.extend_from_slice(&ZIP64_EXTRA_ID.to_le_bytes());
            out.extend_from_slice(&16u16.to_le_bytes());
            out.extend_from_slice(&uncompressed_size.to_le_bytes());
            out.extend_from_slice(&compressed_size.to_le_bytes());
        }
        out.extend_from_slice(&entry.data);

        self.offset += out.len() as u64;
        self.records.push(CentralDirRecord {
            name: name_bytes,
            flags,
            method,
            crc32: entry.crc32,
            compressed_size,
            uncompressed_size,
            local_header_offset,
        });
        out
    }

    /// Start a chunk-streamed entry (for large blobs), returning the local file
    /// header bytes and a [`StreamingZipEntry`] handle. Uses ZIP64 + Data
    /// Descriptor (bit 3) so arbitrary sizes stream in O(1) RAM.
    pub fn begin_streaming(
        &mut self,
        name: String,
        compression: ZipCompression,
    ) -> (Vec<u8>, StreamingZipEntry) {
        let name_bytes = name.into_bytes();
        let local_header_offset = self.offset;
        let flags = FLAG_UTF8 | FLAG_DATA_DESCRIPTOR;
        let method = compression.method_id();

        let mut hdr = Vec::with_capacity(30 + name_bytes.len());
        hdr.extend_from_slice(&LOCAL_FILE_HEADER_SIG.to_le_bytes());
        hdr.extend_from_slice(&VERSION_ZIP64.to_le_bytes());
        hdr.extend_from_slice(&flags.to_le_bytes());
        hdr.extend_from_slice(&method.to_le_bytes());
        hdr.extend_from_slice(&0u16.to_le_bytes());
        hdr.extend_from_slice(&0x0021u16.to_le_bytes());
        hdr.extend_from_slice(&0u32.to_le_bytes()); // crc32 in data descriptor
        hdr.extend_from_slice(&0u32.to_le_bytes()); // compressed size in data descriptor
        hdr.extend_from_slice(&0u32.to_le_bytes()); // uncompressed size in data descriptor
        hdr.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
        hdr.extend_from_slice(&0u16.to_le_bytes()); // extra len
        hdr.extend_from_slice(&name_bytes);

        self.offset += hdr.len() as u64;
        let deflater = match compression {
            ZipCompression::Store => None,
            ZipCompression::Deflate => Some(DeflateEncoder::new(Vec::new(), Compression::fast())),
        };
        let state = StreamingZipEntry {
            name: name_bytes,
            compression,
            local_header_offset,
            crc: Crc32Hasher::new(),
            uncompressed_size: 0,
            compressed_size: 0,
            deflater,
        };
        (hdr, state)
    }

    /// Feed a raw input chunk into an active streaming entry, returning encoded
    /// bytes ready to emit immediately.
    pub fn write_streaming_chunk(
        &mut self,
        entry: &mut StreamingZipEntry,
        chunk: &[u8],
    ) -> io::Result<Vec<u8>> {
        if chunk.is_empty() {
            return Ok(Vec::new());
        }
        entry.crc.update(chunk);
        entry.uncompressed_size += chunk.len() as u64;
        let out = match entry.deflater.as_mut() {
            None => chunk.to_vec(),
            Some(enc) => {
                enc.write_all(chunk)?;
                std::mem::take(enc.get_mut())
            }
        };
        entry.compressed_size += out.len() as u64;
        self.offset += out.len() as u64;
        Ok(out)
    }

    /// Finalize a streaming entry, flushing any remaining DEFLATE bytes and
    /// emitting the PKZIP Data Descriptor (64-bit ZIP64 descriptor).
    pub fn finish_streaming(&mut self, mut entry: StreamingZipEntry) -> io::Result<Vec<u8>> {
        let mut out = match entry.deflater.take() {
            None => Vec::with_capacity(24),
            Some(enc) => {
                let tail = enc.finish()?;
                entry.compressed_size += tail.len() as u64;
                tail
            }
        };
        let crc32 = entry.crc.finalize();
        // Always emit 64-bit Data Descriptor (matching VERSION_ZIP64 in local header).
        out.extend_from_slice(&DATA_DESCRIPTOR_SIG.to_le_bytes());
        out.extend_from_slice(&crc32.to_le_bytes());
        out.extend_from_slice(&entry.compressed_size.to_le_bytes());
        out.extend_from_slice(&entry.uncompressed_size.to_le_bytes());

        self.offset += out.len() as u64;
        self.records.push(CentralDirRecord {
            name: entry.name,
            flags: FLAG_UTF8 | FLAG_DATA_DESCRIPTOR,
            method: entry.compression.method_id(),
            crc32,
            compressed_size: entry.compressed_size,
            uncompressed_size: entry.uncompressed_size,
            local_header_offset: entry.local_header_offset,
        });
        Ok(out)
    }

    /// Emit the Central Directory, optional ZIP64 EOCD + Locator, and standard EOCD.
    pub fn finish(self) -> Vec<u8> {
        let cd_offset = self.offset;
        let mut out = Vec::with_capacity(self.records.len() * 96 + 128);

        for rec in &self.records {
            let need_uncomp64 = rec.uncompressed_size >= u64::from(u32::MAX);
            let need_comp64 = rec.compressed_size >= u64::from(u32::MAX);
            let need_off64 = rec.local_header_offset >= u64::from(u32::MAX);
            let need_zip64 = need_uncomp64 || need_comp64 || need_off64;
            let version = if need_zip64 || (rec.flags & FLAG_DATA_DESCRIPTOR) != 0 {
                VERSION_ZIP64
            } else {
                VERSION_DEFAULT
            };

            let mut extra = Vec::new();
            if need_zip64 {
                let mut payload = Vec::with_capacity(24);
                if need_uncomp64 {
                    payload.extend_from_slice(&rec.uncompressed_size.to_le_bytes());
                }
                if need_comp64 {
                    payload.extend_from_slice(&rec.compressed_size.to_le_bytes());
                }
                if need_off64 {
                    payload.extend_from_slice(&rec.local_header_offset.to_le_bytes());
                }
                extra.extend_from_slice(&ZIP64_EXTRA_ID.to_le_bytes());
                extra.extend_from_slice(&(payload.len() as u16).to_le_bytes());
                extra.extend_from_slice(&payload);
            }

            out.extend_from_slice(&CENTRAL_DIR_HEADER_SIG.to_le_bytes());
            out.extend_from_slice(&((3u16 << 8) | version).to_le_bytes()); // Unix + version
            out.extend_from_slice(&version.to_le_bytes());
            out.extend_from_slice(&rec.flags.to_le_bytes());
            out.extend_from_slice(&rec.method.to_le_bytes());
            out.extend_from_slice(&0u16.to_le_bytes());
            out.extend_from_slice(&0x0021u16.to_le_bytes());
            out.extend_from_slice(&rec.crc32.to_le_bytes());
            out.extend_from_slice(
                &(if need_comp64 {
                    u32::MAX
                } else {
                    rec.compressed_size as u32
                })
                .to_le_bytes(),
            );
            out.extend_from_slice(
                &(if need_uncomp64 {
                    u32::MAX
                } else {
                    rec.uncompressed_size as u32
                })
                .to_le_bytes(),
            );
            out.extend_from_slice(&(rec.name.len() as u16).to_le_bytes());
            out.extend_from_slice(&(extra.len() as u16).to_le_bytes());
            out.extend_from_slice(&0u16.to_le_bytes()); // comment len
            out.extend_from_slice(&0u16.to_le_bytes()); // disk number start
            out.extend_from_slice(&0u16.to_le_bytes()); // internal attrs
            out.extend_from_slice(&(0o100644u32 << 16).to_le_bytes()); // external attrs (-rw-r--r--)
            out.extend_from_slice(
                &(if need_off64 {
                    u32::MAX
                } else {
                    rec.local_header_offset as u32
                })
                .to_le_bytes(),
            );
            out.extend_from_slice(&rec.name);
            out.extend_from_slice(&extra);
        }

        let cd_size = out.len() as u64;
        let entry_count = self.records.len() as u64;
        let need_zip64_eocd = entry_count >= u64::from(u16::MAX)
            || cd_size >= u64::from(u32::MAX)
            || cd_offset >= u64::from(u32::MAX);

        if need_zip64_eocd {
            let zip64_eocd_offset = cd_offset + cd_size;
            // ZIP64 End of Central Directory Record (56 bytes)
            out.extend_from_slice(&ZIP64_EOCD_SIG.to_le_bytes());
            out.extend_from_slice(&44u64.to_le_bytes());
            out.extend_from_slice(&((3u16 << 8) | VERSION_ZIP64).to_le_bytes());
            out.extend_from_slice(&VERSION_ZIP64.to_le_bytes());
            out.extend_from_slice(&0u32.to_le_bytes()); // disk number
            out.extend_from_slice(&0u32.to_le_bytes()); // disk with cd start
            out.extend_from_slice(&entry_count.to_le_bytes());
            out.extend_from_slice(&entry_count.to_le_bytes());
            out.extend_from_slice(&cd_size.to_le_bytes());
            out.extend_from_slice(&cd_offset.to_le_bytes());

            // ZIP64 End of Central Directory Locator (20 bytes)
            out.extend_from_slice(&ZIP64_EOCD_LOCATOR_SIG.to_le_bytes());
            out.extend_from_slice(&0u32.to_le_bytes()); // disk with zip64 eocd
            out.extend_from_slice(&zip64_eocd_offset.to_le_bytes());
            out.extend_from_slice(&1u32.to_le_bytes()); // total disks
        }

        // Standard End of Central Directory Record (22 bytes)
        let eocd_entries = entry_count.min(u64::from(u16::MAX)) as u16;
        let eocd_cd_size = cd_size.min(u64::from(u32::MAX)) as u32;
        let eocd_cd_offset = cd_offset.min(u64::from(u32::MAX)) as u32;
        out.extend_from_slice(&EOCD_SIG.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(&eocd_entries.to_le_bytes());
        out.extend_from_slice(&eocd_entries.to_le_bytes());
        out.extend_from_slice(&eocd_cd_size.to_le_bytes());
        out.extend_from_slice(&eocd_cd_offset.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes()); // comment len

        out
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Cursor, Read};

    use super::*;

    #[test]
    fn prepared_store_and_deflate_roundtrip_with_zip_crate() {
        for mode in [ZipCompression::Store, ZipCompression::Deflate] {
            let mut w = ZipStreamWriter::new();
            let mut archive = Vec::new();
            let p1 = vec![0x42u8; 4096];
            let p2: Vec<u8> = (0..10_000).map(|i| (i * 31 % 251) as u8).collect();
            let e1 =
                PreparedZipEntry::from_raw("study/series/000001.dcm".into(), &p1, mode).unwrap();
            let e2 =
                PreparedZipEntry::from_raw("study/series/000002.dcm".into(), &p2, mode).unwrap();
            archive.extend_from_slice(&w.write_prepared(e1));
            archive.extend_from_slice(&w.write_prepared(e2));
            archive.extend_from_slice(&w.finish());

            let mut reader = zip::ZipArchive::new(Cursor::new(archive)).unwrap();
            assert_eq!(reader.len(), 2);
            let mut got1 = Vec::new();
            reader
                .by_name("study/series/000001.dcm")
                .unwrap()
                .read_to_end(&mut got1)
                .unwrap();
            assert_eq!(got1, p1);
            let mut got2 = Vec::new();
            reader
                .by_name("study/series/000002.dcm")
                .unwrap()
                .read_to_end(&mut got2)
                .unwrap();
            assert_eq!(got2, p2);
        }
    }

    #[test]
    fn streaming_data_descriptor_roundtrip_store_and_deflate() {
        for mode in [ZipCompression::Store, ZipCompression::Deflate] {
            let mut w = ZipStreamWriter::new();
            let mut archive = Vec::new();
            let payload: Vec<u8> = (0..131_072)
                .map(|i| ((i * 17 + i / 3) % 256) as u8)
                .collect();
            let (hdr, mut st) = w.begin_streaming("big/IM000001.dcm".into(), mode);
            archive.extend_from_slice(&hdr);
            for chunk in payload.chunks(4096) {
                archive.extend_from_slice(&w.write_streaming_chunk(&mut st, chunk).unwrap());
            }
            archive.extend_from_slice(&w.finish_streaming(st).unwrap());
            archive.extend_from_slice(&w.finish());

            let mut reader = zip::ZipArchive::new(Cursor::new(archive)).unwrap();
            assert_eq!(reader.len(), 1);
            let mut got = Vec::new();
            reader
                .by_name("big/IM000001.dcm")
                .unwrap()
                .read_to_end(&mut got)
                .unwrap();
            assert_eq!(got, payload);
        }
    }
}
