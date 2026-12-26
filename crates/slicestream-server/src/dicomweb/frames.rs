//! WADO-RS frames (PS3.18 10.4): chosen frames of one instance, one part per
//! frame in request order, as stored (big-endian pixels may be
//! byte-swapped) or, when negotiated, as their HTJ2K copy. Frames in the
//! instance's frame table are read with positioned reads. Instances that are
//! not scanned yet are parsed whole instead. HTJ2K frames come from the copy
//! file, or are encoded now when the copy is not made yet. Each frame is
//! read when its part is sent, so a request holds one frame in memory at a
//! time. A single HTJ2K frame honours one HTTP `Range`, over the
//! codestream of a bare answer or over the whole multipart body, whose
//! boundary is fixed per frame so that ranges from separate requests fit
//! together.

use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::Response;
use futures_util::{Stream, stream};
use slicestream_codec::{
    CodecError, DEFLATED_EXPLICIT_VR_LE, EXPLICIT_VR_LE, HTJ2K_LOSSY, J2K_LOSSLESS, J2K_LOSSY,
    JPEG_BASELINE, JPEG_LOSSLESS_P14, JPEG_LOSSLESS_SV1, JPEGLS_LOSSLESS, JPEGLS_NEAR_LOSSLESS,
    RLE_LOSSLESS, can_transcode, eligibility, transcode_frame,
};
use slicestream_core::frame::{read_frame_bytes, swap_to_little_endian};
use slicestream_core::{Error as FrameError, FrameInfo};
use slicestream_dicomweb::{
    ByteRange, FrameSource, Multipart, negotiate_frames, parse_range, resolve,
};
use slicestream_store::{
    BlobHash, BlobKind, BlobStore, CopyFrames, CopyState, FrameTable, IngestError, Ingestor,
    InstanceRef, StoredData,
};

use super::{accept_ranges, find_instance_data, plain};
use crate::AppState;
use crate::config::Htj2kMode;
use crate::frame_cache::{FrameCache, FrameKey, FrameVariant};

/// Most frame numbers one request may list.
pub(super) const MAX_LISTED: usize = 4096;

pub(crate) const EXPLICIT_LE: &str = "1.2.840.10008.1.2.1";
pub(crate) const EXPLICIT_BE: &str = "1.2.840.10008.1.2.2";
const IMPLICIT_LE: &str = "1.2.840.10008.1.2";

pub async fn frames(
    State(state): State<Arc<AppState>>,
    Path((study, series, sop, list)): Path<(String, String, String, String)>,
    headers: HeaderMap,
) -> Response {
    let numbers = match parse_list(&list) {
        Some(n) => n,
        None => {
            return plain(
                StatusCode::BAD_REQUEST,
                format!(
                    "the frame list must be 1 to {MAX_LISTED} comma-separated decimal frame numbers"
                ),
            );
        }
    };
    let (inst, data) = match find_instance_data(&state, study, series, sop).await {
        Ok(found) => found,
        Err(r) => return *r,
    };
    respond(&state, &inst, data, Wanted::List(numbers), &headers).await
}

/// `{list}`: comma-separated decimal numbers (digits only), at most
/// [`MAX_LISTED`]. `None` when malformed. Range is checked later.
pub(super) fn parse_list(list: &str) -> Option<Vec<u32>> {
    let mut out = Vec::new();
    for item in list.split(',') {
        if out.len() == MAX_LISTED || item.is_empty() || !item.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        out.push(item.parse().ok()?);
    }
    Some(out)
}

/// The frames a response holds.
pub(super) enum Wanted {
    /// 1-based frame numbers, in response order.
    List(Vec<u32>),
    /// Every frame, in order (Pixel Data bulk data).
    All,
}

/// Where the frames of an instance are read from.
pub(super) enum Source {
    /// Positioned reads at the offsets the scan recorded.
    Table(FrameTable),
    /// A whole-file parse per frame.
    Parse,
    /// Positioned reads of the HTJ2K copy file.
    Copy(CopyFrames),
    /// HTJ2K encoded now, from the instance's current blob, which must
    /// stay `blob`.
    Transient {
        ingestor: Arc<Ingestor>,
        id: i64,
        blob: BlobHash,
    },
}

/// Why a frame could not be read.
#[derive(Debug)]
pub(super) enum ReadError {
    Frame(FrameError),
    /// The HTJ2K encode failed.
    Encode(IngestError),
    /// The instance's blob changed during the encode.
    Replaced,
    /// On-demand frame transcoding failed.
    Transcode(CodecError),
}

impl std::fmt::Display for ReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReadError::Frame(e) => e.fmt(f),
            ReadError::Encode(e) => write!(f, "HTJ2K encode failed: {e}"),
            ReadError::Replaced => f.write_str("the instance was replaced during the encode"),
            ReadError::Transcode(e) => write!(f, "frame transcode failed: {e}"),
        }
    }
}

/// Serve the `wanted` frames of `inst`, negotiated against `headers`.
/// `data` is what the scan stored for `inst.blob` (`None`: not scanned).
pub(super) async fn respond(
    state: &Arc<AppState>,
    inst: &InstanceRef,
    data: Option<StoredData>,
    wanted: Wanted,
    headers: &HeaderMap,
) -> Response {
    let Some(info) = &inst.frame_info else {
        return plain(StatusCode::NOT_FOUND, "the instance is not an image".into());
    };
    let total = inst.number_of_frames;
    let listed = matches!(wanted, Wanted::List(_));
    // A copy needs a frame table: none when the scan recorded no offsets.
    let table_possible = data.as_ref().is_none_or(|d| d.offsets_valid);
    let (numbers, count): (Box<dyn Iterator<Item = u32> + Send>, usize) = match wanted {
        Wanted::List(list) => {
            if let Some(n) = list.iter().find(|&&n| n == 0 || n > total) {
                return plain(
                    StatusCode::NOT_FOUND,
                    format!("there is no frame {n}: the instance has {total} frames"),
                );
            }
            let count = list.len();
            (Box::new(list.into_iter()), count)
        }
        Wanted::All => (Box::new(1..=total), total as usize),
    };
    let stored = match frame_source(data) {
        Ok(s) => s,
        Err(r) => return *r,
    };
    let (transfer_syntax, encapsulated) = served_syntax(&inst.transfer_syntax);
    let mut src = FrameSource {
        transfer_syntax,
        encapsulated,
        bits_allocated: info.bits_allocated,
        // Copies are for the frames resource, not Pixel Data bulk data.
        copy_possible: listed
            && table_possible
            && state.htj2k.mode != Htj2kMode::Off
            && eligibility(info).is_ok(),
        prefer_copy_for_wildcard: state.htj2k.prefer_for_wildcard,
        can_transcode_rle: listed && can_transcode(info, RLE_LOSSLESS),
        can_transcode_jpeg: listed && can_transcode(info, JPEG_BASELINE),
        can_transcode_htj2k_lossy: listed && can_transcode(info, HTJ2K_LOSSY),
        can_transcode_jpegls_lossless: listed && can_transcode(info, JPEGLS_LOSSLESS),
        can_transcode_jpegls_near_lossless: listed && can_transcode(info, JPEGLS_NEAR_LOSSLESS),
        can_transcode_j2k_lossless: listed && can_transcode(info, J2K_LOSSLESS),
        can_transcode_j2k_lossy: listed && can_transcode(info, J2K_LOSSY),
        can_transcode_jpeg_lossless_p14: listed && can_transcode(info, JPEG_LOSSLESS_P14),
        can_transcode_jpeg_lossless_sv1: listed && can_transcode(info, JPEG_LOSSLESS_SV1),
        can_decode_to_native: listed && encapsulated && can_transcode(info, EXPLICIT_VR_LE),
    };
    let accept = accept_ranges(headers);
    let mut plan = match negotiate_frames(&accept, &src, count) {
        Ok(p) => p,
        Err(e) => return plain(StatusCode::NOT_ACCEPTABLE, e.0),
    };
    let mut numbers = numbers.peekable();
    let Some(&first_number) = numbers.peek() else {
        return plain(StatusCode::NOT_FOUND, "the instance has no frames".into());
    };

    // Read the first frame now, so a failure is a status code rather than
    // a broken body.
    let mut copied = None;
    if plan.use_copy {
        match copy_first_frame(state, inst, info, first_number).await {
            Ok(found) => copied = Some(found),
            Err(CopyFailure::Response(r)) => return *r,
            Err(CopyFailure::Unavailable(reason)) => {
                // Answer as if no copy could exist: a wildcard gets the
                // stored frames, an HTJ2K-only request a 406.
                src.copy_possible = false;
                plan = match negotiate_frames(&accept, &src, count) {
                    Ok(p) => p,
                    Err(_) => {
                        return plain(
                            StatusCode::NOT_ACCEPTABLE,
                            format!("the frames cannot be served as HTJ2K: {reason}"),
                        );
                    }
                };
            }
        }
    }
    let (reader, first) = match copied {
        Some(found) => found,
        None => {
            let reader = Arc::new(FrameReader {
                blobs: state.ingestor.blobs().clone(),
                blob: inst.blob,
                source: stored,
                info: info.clone(),
                big_endian: inst.transfer_syntax == EXPLICIT_BE,
                swap: plan.byte_swap,
                transcode_to: plan.transcode_to,
                // Pixel Data bulk data reads every frame once: caching it
                // would only flush the frames viewers ask for again.
                cache: if listed {
                    ReaderCache::for_instance(state, inst)
                } else {
                    None
                },
            });
            match reader.read(first_number).await {
                Ok(f) => (reader, f),
                Err(e) => return read_error(&reader, e),
            }
        }
    };

    if plan.single_part {
        // `Range` over the codestream (HTJ2K only).
        let range = if plan.use_copy {
            single_range(headers)
        } else {
            None
        };
        return whole_or_range(first, &plan.part_content_type, plan.use_copy, range);
    }
    if count == 1 {
        // Single-frame multipart: emit an exact Content-Length response
        // instead of chunked streaming. For HTJ2K copies, the boundary is
        // deterministic per frame so HTTP `Range` can select from it.
        let multipart = if plan.use_copy {
            Multipart::with_boundary(frame_boundary(&inst.blob, first_number))
        } else {
            Multipart::new()
        };
        let content_type = multipart.content_type(essence(&plan.part_content_type));
        let head = multipart.part_header(&plan.part_content_type);
        let close = multipart.close();
        let mut body = Vec::with_capacity(head.len() + first.len() + close.len());
        body.extend_from_slice(&head);
        body.extend_from_slice(&first);
        body.extend_from_slice(&close);
        return whole_or_range(
            Bytes::from(body),
            &content_type,
            plan.use_copy,
            if plan.use_copy {
                single_range(headers)
            } else {
                None
            },
        );
    }

    let multipart = Multipart::new();
    let content_type = multipart.content_type(essence(&plan.part_content_type));
    let body = Body::from_stream(part_stream(Parts {
        reader,
        multipart,
        part_type: plan.part_content_type,
        numbers: Box::new(numbers),
        first: Some(first),
        body: None,
    }));
    let mut res = Response::new(body);
    if let Ok(v) = HeaderValue::from_str(&content_type) {
        res.headers_mut().insert(header::CONTENT_TYPE, v);
    }
    if plan.use_copy {
        res.headers_mut()
            .insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    }
    res
}

/// The multipart boundary of frame `number` of the instance stored as
/// `blob`: the same on every request, different per frame, and derived by
/// a hash so it reveals nothing of the stored file's hash.
fn frame_boundary(blob: &BlobHash, number: u32) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(blob.0);
    h.update(number.to_be_bytes());
    h.finalize()[..16]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Why the HTJ2K copy of a frame cannot be served.
enum CopyFailure {
    /// No copy can be had: the recorded state says so, or the encode
    /// found the frames unfit. The text is safe to send.
    Unavailable(String),
    /// Something else failed; this is the answer.
    Response(Box<Response>),
}

/// The reader of `inst`'s HTJ2K frames and frame `number` read with it:
/// from the copy made from `inst.blob`, else encoded now when no copy is
/// recorded or the copy file cannot be read.
async fn copy_first_frame(
    state: &Arc<AppState>,
    inst: &InstanceRef,
    info: &FrameInfo,
    number: u32,
) -> Result<(Arc<FrameReader>, Bytes), CopyFailure> {
    let htj2k_reader = |blob, source| {
        Arc::new(FrameReader {
            blobs: state.ingestor.blobs().clone(),
            blob,
            source,
            info: info.clone(),
            big_endian: false,
            swap: false,
            transcode_to: None,
            cache: ReaderCache::for_instance(state, inst),
        })
    };
    // The copy made from the blob being served, never another one.
    let copy = state.ingestor.index().copy_for(inst.id, &inst.blob).await;
    match copy.map_err(|e| CopyFailure::Response(Box::new(encode_failed(IngestError::Index(e)))))? {
        Some(CopyState::Ready { blob, frames }) => {
            let reader = htj2k_reader(blob, Source::Copy(frames));
            match reader.read(number).await {
                Ok(f) => return Ok((reader, f)),
                Err(e) => tracing::warn!(
                    blob = %reader.blob.to_hex(),
                    "HTJ2K copy unreadable, encoding the frames now: {e}"
                ),
            }
        }
        Some(CopyState::NotEligible(reason)) => return Err(CopyFailure::Unavailable(reason)),
        Some(CopyState::Failed(reason)) => {
            // The reason may name paths: log it, do not send it.
            tracing::debug!(id = inst.id, "the HTJ2K copy failed: {reason}");
            return Err(CopyFailure::Unavailable(ENCODE_FAILED.into()));
        }
        None => {}
    }
    let reader = htj2k_reader(
        inst.blob,
        Source::Transient {
            ingestor: Arc::clone(&state.ingestor),
            id: inst.id,
            blob: inst.blob,
        },
    );
    match reader.read(number).await {
        Ok(f) => Ok((reader, f)),
        Err(ReadError::Encode(IngestError::Unparseable(reason))) => {
            tracing::debug!(id = inst.id, "no HTJ2K encode: {reason}");
            Err(CopyFailure::Unavailable(ENCODE_FAILED.into()))
        }
        Err(e) => Err(CopyFailure::Response(Box::new(read_error(&reader, e)))),
    }
}

/// The 406 reason when encoding, rather than eligibility, ruled HTJ2K out.
const ENCODE_FAILED: &str = "the frames could not be encoded";

/// The response for a first frame that could not be read.
pub(super) fn read_error(reader: &FrameReader, e: ReadError) -> Response {
    match e {
        ReadError::Frame(e) => read_failed(reader, &e),
        ReadError::Encode(e) => encode_failed(e),
        ReadError::Replaced => replaced(),
        ReadError::Transcode(CodecError::BadFrame(msg) | CodecError::NotEligible(msg)) => {
            plain(StatusCode::UNSUPPORTED_MEDIA_TYPE, msg)
        }
        ReadError::Transcode(e) => {
            tracing::error!(blob = %reader.blob.to_hex(), "frame transcode failed: {e}");
            plain(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the frame could not be transcoded".into(),
            )
        }
    }
}

/// `body` in full (200), or the part `range` selects (206; 416 when it
/// selects nothing). `Accept-Ranges: bytes` when `ranges`.
fn whole_or_range(
    body: Bytes,
    content_type: &str,
    ranges: bool,
    range: Option<ByteRange>,
) -> Response {
    let total = body.len() as u64;
    let (body, content_range) = match range.map(|r| resolve(&r, total)) {
        None => (body, None),
        Some(None) => return unsatisfiable(total),
        Some(Some((start, end))) => (
            body.slice(start as usize..end as usize),
            Some(format!("bytes {start}-{}/{total}", end - 1)),
        ),
    };
    let len = body.len();
    let mut res = Response::new(Body::from(body));
    let h = res.headers_mut();
    if let Ok(v) = HeaderValue::from_str(content_type) {
        h.insert(header::CONTENT_TYPE, v);
    }
    h.insert(header::CONTENT_LENGTH, len.into());
    if ranges {
        h.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    }
    if let Some(v) = content_range.and_then(|v| HeaderValue::from_str(&v).ok()) {
        h.insert(header::CONTENT_RANGE, v);
        *res.status_mut() = StatusCode::PARTIAL_CONTENT;
    }
    res
}

/// The one byte range of the request's `Range`; `None` when there is no
/// `Range`, more than one, it is malformed, or the request has `If-Range`
/// (no validators are sent, so none can match: RFC 9110 13.1.5).
fn single_range(headers: &HeaderMap) -> Option<ByteRange> {
    if headers.contains_key(header::IF_RANGE) {
        return None;
    }
    let mut values = headers.get_all(header::RANGE).iter();
    let value = values.next()?;
    if values.next().is_some() {
        return None;
    }
    match parse_range(value.to_str().ok()?)?.as_slice() {
        [r] => Some(*r),
        _ => None,
    }
}

/// 416 for a range outside a representation of `len` bytes.
fn unsatisfiable(len: u64) -> Response {
    let mut res = plain(
        StatusCode::RANGE_NOT_SATISFIABLE,
        format!("the range is outside the {len} bytes of the answer"),
    );
    if let Ok(v) = HeaderValue::from_str(&format!("bytes */{len}")) {
        res.headers_mut().insert(header::CONTENT_RANGE, v);
    }
    res.headers_mut()
        .insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    res
}

/// The response for an HTJ2K copy that could not be looked up or encoded
/// before the body started.
fn encode_failed(e: IngestError) -> Response {
    match e {
        IngestError::NotFound(_) => plain(
            StatusCode::NOT_FOUND,
            "the instance no longer exists".into(),
        ),
        e => {
            // Messages may name paths: log them, do not send them.
            tracing::error!("HTJ2K frame unavailable: {e}");
            plain(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the frame could not be served as HTJ2K".into(),
            )
        }
    }
}

/// The response when the instance changed while a frame was encoded.
fn replaced() -> Response {
    plain(
        StatusCode::SERVICE_UNAVAILABLE,
        "the instance was replaced while it was being read; try again".into(),
    )
}

/// The frame table when the scan recorded one; a whole-file parse when it
/// recorded no file offsets or has not run yet.
pub(super) fn frame_source(data: Option<StoredData>) -> Result<Source, Box<Response>> {
    match data {
        Some(data) if data.offsets_valid => match (data.frames, data.problem) {
            (Some(table), _) => Ok(Source::Table(table)),
            (None, Some(problem)) => {
                Err(Box::new(plain(StatusCode::INTERNAL_SERVER_ERROR, problem)))
            }
            (None, None) => Err(Box::new(plain(
                StatusCode::NOT_FOUND,
                "no pixel data".into(),
            ))),
        },
        _ => Ok(Source::Parse),
    }
}

/// The transfer syntax frames are served in, and whether they are
/// encapsulated.
fn served_syntax(stored: &str) -> (&str, bool) {
    match stored {
        IMPLICIT_LE | EXPLICIT_LE | EXPLICIT_BE => (stored, false),
        DEFLATED_EXPLICIT_VR_LE => (EXPLICIT_LE, false),
        _ => (stored, true),
    }
}

/// `type/subtype` of a media type with parameters.
fn essence(media_type: &str) -> &str {
    media_type.split(';').next().unwrap_or(media_type).trim()
}

/// The response for a frame that could not be read before the body started.
fn read_failed(reader: &FrameReader, e: &FrameError) -> Response {
    match e {
        FrameError::MissingAttribute(_) => plain(StatusCode::NOT_FOUND, "no pixel data".into()),
        FrameError::Unsupported(reason) => plain(StatusCode::INTERNAL_SERVER_ERROR, reason.clone()),
        _ => {
            // I/O and parse errors may name paths: log the blob hash, do not send them.
            tracing::error!(blob = %reader.blob.to_hex(), "frame unreadable: {e}");
            plain(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the stored file could not be read".into(),
            )
        }
    }
}

/// The error for a frame read whose task failed (panicked). The panic
/// message may name paths: it is logged, and the response says only that
/// the read failed.
pub(super) fn join_failed(e: tokio::task::JoinError) -> FrameError {
    tracing::error!("frame read task failed: {e}");
    FrameError::Unsupported("frame read failed".into())
}

/// Reads the frames of one instance in the byte order (and optional target
/// transfer syntax) the plan asks for.
pub(super) struct FrameReader {
    pub(super) blobs: BlobStore,
    pub(super) blob: BlobHash,
    pub(super) source: Source,
    pub(super) info: FrameInfo,
    /// Stored as Explicit VR Big Endian.
    pub(super) big_endian: bool,
    /// Swap each word to little-endian (from the plan).
    pub(super) swap: bool,
    /// Optional target transfer syntax for on-demand transcoding.
    pub(super) transcode_to: Option<&'static str>,
    /// Where frames read are cached; `None`: read straight through.
    pub(super) cache: Option<ReaderCache>,
}

/// The frame cache a [`FrameReader`] uses, and the SOP Instance UID its
/// entries are recorded under.
pub(super) struct ReaderCache {
    pub(super) cache: FrameCache,
    pub(super) sop: String,
}

impl ReaderCache {
    /// For `inst`; `None` when the cache is disabled.
    pub(super) fn for_instance(state: &AppState, inst: &InstanceRef) -> Option<ReaderCache> {
        let cache = &state.prod.frame_cache;
        cache.is_enabled().then(|| ReaderCache {
            cache: cache.clone(),
            sop: inst.sop_uid.clone(),
        })
    }
}

impl FrameReader {
    /// The cache key of frame `number` (1-based), or `None` when such reads
    /// are not cached: whole-file parses of unscanned instances, whose
    /// source changes once the scan is recorded.
    fn cache_key(&self, number: u32) -> Option<FrameKey> {
        let frame = number.checked_sub(1)?;
        let variant = match (&self.source, self.transcode_to) {
            (Source::Parse, _) => return None,
            (Source::Copy(_) | Source::Transient { .. }, None) => FrameVariant::Htj2k,
            (Source::Copy(_) | Source::Transient { .. }, Some(_)) => return None,
            (Source::Table(_), Some(ts)) => FrameVariant::Transcoded {
                transfer_syntax: ts,
                swapped: self.swap,
            },
            (Source::Table(_), None) if self.swap => FrameVariant::LittleEndian,
            (Source::Table(_), None) => FrameVariant::Stored,
        };
        Some(FrameKey::new(self.blob.0, frame, variant))
    }

    /// Frame `number` (1-based), from the frame cache when it holds it,
    /// else read (and then cached).
    pub(super) async fn read(self: &Arc<Self>, number: u32) -> Result<Bytes, ReadError> {
        let cached = self
            .cache
            .as_ref()
            .and_then(|c| Some((c, self.cache_key(number)?)));
        if let Some((c, key)) = &cached
            && let Some(data) = c.cache.get(key)
        {
            return Ok(data);
        }
        let data = self.read_uncached(number).await?;
        if let Some((c, key)) = cached {
            c.cache.insert(key, Some(&c.sop), data.clone());
        }
        Ok(data)
    }
}

impl FrameReader {
    /// Frame `number` (1-based): encoded now, or read from the blob store (and
    /// optionally transcoded).
    async fn read_uncached(self: &Arc<Self>, number: u32) -> Result<Bytes, ReadError> {
        if let Source::Transient { ingestor, id, blob } = &self.source {
            return encode_now(ingestor, *id, blob, number).await;
        }
        let frame = number - 1;
        let (data, parsed) = match &self.source {
            Source::Table(table) => {
                let loc = table.location(frame).ok_or_else(|| {
                    ReadError::Frame(FrameError::Unsupported(format!(
                        "frame {number} is not in the frame table"
                    )))
                })?;
                let data = self
                    .blobs
                    .read_frame_at(&self.blob, BlobKind::Dicom, &loc)
                    .await
                    .map_err(ReadError::Frame)?;
                (data, false)
            }
            Source::Parse => {
                let local = self
                    .blobs
                    .local_file(&self.blob, BlobKind::Dicom)
                    .await
                    .map_err(|source| {
                        ReadError::Frame(FrameError::Io {
                            path: self.blobs.path_of(&self.blob, BlobKind::Dicom),
                            source,
                        })
                    })?;
                let info = self.info.clone();
                let data = tokio::task::spawn_blocking(move || {
                    let res = read_frame_bytes(local.path(), frame, &info);
                    drop(local);
                    res
                })
                .await
                .unwrap_or_else(|e| Err(join_failed(e)))
                .map_err(ReadError::Frame)?;
                (data, true)
            }
            Source::Copy(frames) => {
                let f = frames.0.get(frame as usize).ok_or_else(|| {
                    ReadError::Frame(FrameError::Unsupported(format!(
                        "frame {number} is not in the HTJ2K copy"
                    )))
                })?;
                let data = self
                    .blobs
                    .read_range(&self.blob, BlobKind::Htj2k, f.offset, f.len)
                    .await
                    .map_err(|source| {
                        ReadError::Frame(FrameError::Io {
                            path: self.blobs.path_of(&self.blob, BlobKind::Htj2k),
                            source,
                        })
                    })?;
                (data, false)
            }
            Source::Transient { .. } => unreachable!("handled above"),
        };
        // The parse decodes big-endian OW pixel data into native-endian
        // words. Put them back in stored order, which the plan starts from.
        let restore = parsed
            && self.big_endian
            && self.info.bits_allocated > 8
            && cfg!(target_endian = "little");
        let raw = if !restore && !self.swap {
            data
        } else {
            let mut buf = Vec::from(data);
            if restore {
                swap_to_little_endian(&mut buf, 16);
            }
            if self.swap {
                swap_to_little_endian(&mut buf, self.info.bits_allocated);
            }
            Bytes::from(buf)
        };
        if let Some(target_ts) = self.transcode_to {
            let info_cloned = self.info.clone();
            let transcoded = tokio::task::spawn_blocking(move || {
                transcode_frame(&raw, &info_cloned, target_ts, 90)
            })
            .await
            .map_err(|e| ReadError::Frame(join_failed(e)))?
            .map_err(ReadError::Transcode)?;
            return Ok(Bytes::from(transcoded));
        }
        Ok(raw)
    }
}

/// Frame `number` of instance `id` encoded as HTJ2K now, when the
/// instance still holds `blob` afterwards.
async fn encode_now(
    ingestor: &Ingestor,
    id: i64,
    blob: &BlobHash,
    number: u32,
) -> Result<Bytes, ReadError> {
    let mut encoded = ingestor
        .encode_transient(id, &[number])
        .await
        .map_err(ReadError::Encode)?;
    match ingestor.index().instance_blob(id).await {
        Ok(Some((_, current))) if current == *blob => {}
        Ok(_) => return Err(ReadError::Replaced),
        Err(e) => return Err(ReadError::Encode(IngestError::Index(e))),
    }
    match encoded.pop() {
        Some(e) if encoded.is_empty() => Ok(Bytes::from(e.codestream)),
        _ => Err(ReadError::Frame(FrameError::Unsupported(
            "the encoder returned the wrong number of frames".into(),
        ))),
    }
}

struct Parts {
    reader: Arc<FrameReader>,
    multipart: Multipart,
    part_type: String,
    numbers: Box<dyn Iterator<Item = u32> + Send>,
    /// The first frame, read before the response started.
    first: Option<Bytes>,
    /// A frame whose part header was just sent.
    body: Option<Bytes>,
}

/// For each frame: read it, then send its part header and the frame. A
/// frame that cannot be read ends the stream with an error (the client sees
/// a broken body), never with a clean close.
fn part_stream(parts: Parts) -> impl Stream<Item = std::io::Result<Bytes>> {
    stream::unfold(Some(parts), |state| async move {
        let mut p = state?;
        if let Some(body) = p.body.take() {
            return Some((Ok(body), Some(p)));
        }
        let Some(number) = p.numbers.next() else {
            return Some((Ok(p.multipart.close()), None));
        };
        let frame = match p.first.take() {
            Some(f) => Ok(f),
            None => p.reader.read(number).await,
        };
        match frame {
            Ok(f) => {
                p.body = Some(f);
                let head = p.multipart.part_header(&p.part_type);
                Some((Ok(head), Some(p)))
            }
            Err(e) => {
                tracing::error!(
                    blob = %p.reader.blob.to_hex(),
                    frame = number,
                    "frame unreadable mid-stream: {e}"
                );
                Some((Err(std::io::Error::other(e.to_string())), None))
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_lists() {
        assert_eq!(parse_list("1"), Some(vec![1]));
        assert_eq!(parse_list("3,1,3"), Some(vec![3, 1, 3]));
        assert_eq!(parse_list("007"), Some(vec![7]));
        assert_eq!(parse_list("4294967295"), Some(vec![u32::MAX]));
        for bad in [
            "",
            ",",
            "1,,2",
            "1,",
            ",1",
            "abc",
            "-1",
            "+1",
            " 1",
            "1 ",
            "4294967296",
        ] {
            assert_eq!(parse_list(bad), None, "{bad:?}");
        }
        let max = vec!["1"; MAX_LISTED].join(",");
        assert_eq!(parse_list(&max).map(|v| v.len()), Some(MAX_LISTED));
        let over = vec!["1"; MAX_LISTED + 1].join(",");
        assert_eq!(parse_list(&over), None);
    }

    /// A panicking read answers 500 with a fixed text; the panic message
    /// (which may name paths) is only logged.
    #[tokio::test]
    async fn failed_read_task_text_is_generic() {
        let dir = tempfile::tempdir().unwrap();
        let blobs = BlobStore::open(&slicestream_store::StorageConfig {
            root: dir.path().to_path_buf(),
            ..Default::default()
        })
        .unwrap();
        let e = tokio::task::spawn_blocking(|| panic!("secret /srv/objects/ab/cd"))
            .await
            .unwrap_err();
        let reader = FrameReader {
            blobs,
            blob: BlobHash([0u8; 32]),
            source: Source::Parse,
            info: FrameInfo {
                rows: 1,
                columns: 1,
                bits_allocated: 8,
                bits_stored: 8,
                samples_per_pixel: 1,
                pixel_representation: 0,
                photometric_interpretation: "MONOCHROME2".into(),
                transfer_syntax: EXPLICIT_LE.into(),
                rescale_slope: 1.0,
                rescale_intercept: 0.0,
                window_center: None,
                window_width: None,
            },
            big_endian: false,
            swap: false,
            transcode_to: None,
            cache: None,
        };
        let res = read_failed(&reader, &join_failed(e));
        assert_eq!(res.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = axum::body::to_bytes(res.into_body(), 1024).await.unwrap();
        assert_eq!(String::from_utf8_lossy(&body), "frame read failed");
    }

    #[test]
    fn served_syntaxes() {
        assert_eq!(served_syntax(IMPLICIT_LE), (IMPLICIT_LE, false));
        assert_eq!(served_syntax(EXPLICIT_BE), (EXPLICIT_BE, false));
        assert_eq!(served_syntax(DEFLATED_EXPLICIT_VR_LE), (EXPLICIT_LE, false));
        assert_eq!(
            served_syntax("1.2.840.10008.1.2.4.50"),
            ("1.2.840.10008.1.2.4.50", true)
        );
        assert_eq!(essence("image/jpeg; transfer-syntax=1"), "image/jpeg");
        assert_eq!(
            essence("application/octet-stream"),
            "application/octet-stream"
        );
    }
}
