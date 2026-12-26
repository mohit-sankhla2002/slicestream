//! WADO-RS rendered images and thumbnails (PS3.18 10.4): `/rendered` and
//! `/thumbnail` at study, series, instance, and frame granularity. Multi-frame
//! `/rendered` streams one rendered frame at a time as `multipart/related`.

use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::extract::{Path, RawQuery, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::Response;
use futures_util::{Stream, stream};
use slicestream_codec::{
    CodecError, DEFLATED_EXPLICIT_VR_LE, EXPLICIT_VR_LE, J2K_LOSSLESS, J2K_LOSSY,
    JPEG_LOSSLESS_P14, JPEG_LOSSLESS_SV1, RenderOptions, RenderedFormat, ViewportSpec,
    WindowOverride, render_frame, transcode_frame,
};
use slicestream_dicomweb::{
    Multipart, RenderQuery, RenderedFormat as WebRenderedFormat, negotiate_rendered,
    parse_render_query,
};
use slicestream_store::{InstanceRef, Scope, StoredData, StoredDataState};

use super::frames::{
    EXPLICIT_BE, FrameReader, MAX_LISTED, ReadError, ReaderCache, frame_source, join_failed,
    parse_list, read_error,
};
use super::{accept_ranges, find, find_instance_data, plain};
use crate::AppState;
use crate::frame_cache::{FrameKey, FrameVariant};

const THUMBNAIL_DIM: u32 = 128;

/// `GET /dicom-web/studies/{study}/rendered`
pub async fn study_rendered(
    State(state): State<Arc<AppState>>,
    Path(study): Path<String>,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
) -> Response {
    respond_scope(
        &state,
        Scope::Study(study),
        raw_query.as_deref(),
        &headers,
        false,
    )
    .await
}

/// `GET /dicom-web/studies/{study}/thumbnail`
pub async fn study_thumbnail(
    State(state): State<Arc<AppState>>,
    Path(study): Path<String>,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
) -> Response {
    respond_scope(
        &state,
        Scope::Study(study),
        raw_query.as_deref(),
        &headers,
        true,
    )
    .await
}

/// `GET /dicom-web/studies/{study}/series/{series}/rendered`
pub async fn series_rendered(
    State(state): State<Arc<AppState>>,
    Path((study, series)): Path<(String, String)>,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
) -> Response {
    respond_scope(
        &state,
        Scope::Series(study, series),
        raw_query.as_deref(),
        &headers,
        false,
    )
    .await
}

/// `GET /dicom-web/studies/{study}/series/{series}/thumbnail`
pub async fn series_thumbnail(
    State(state): State<Arc<AppState>>,
    Path((study, series)): Path<(String, String)>,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
) -> Response {
    respond_scope(
        &state,
        Scope::Series(study, series),
        raw_query.as_deref(),
        &headers,
        true,
    )
    .await
}

/// `GET /dicom-web/studies/{study}/series/{series}/instances/{instance}/rendered`
pub async fn instance_rendered(
    State(state): State<Arc<AppState>>,
    Path((study, series, sop)): Path<(String, String, String)>,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
) -> Response {
    respond_instance(
        &state,
        study,
        series,
        sop,
        raw_query.as_deref(),
        &headers,
        false,
    )
    .await
}

/// `GET /dicom-web/studies/{study}/series/{series}/instances/{instance}/thumbnail`
pub async fn instance_thumbnail(
    State(state): State<Arc<AppState>>,
    Path((study, series, sop)): Path<(String, String, String)>,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
) -> Response {
    respond_instance(
        &state,
        study,
        series,
        sop,
        raw_query.as_deref(),
        &headers,
        true,
    )
    .await
}

/// `GET /dicom-web/studies/{study}/series/{series}/instances/{instance}/frames/{list}/rendered`
pub async fn frames_rendered(
    State(state): State<Arc<AppState>>,
    Path((study, series, sop, list)): Path<(String, String, String, String)>,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
) -> Response {
    let Some(numbers) = parse_list(&list) else {
        return plain(
            StatusCode::BAD_REQUEST,
            format!(
                "the frame list must be 1 to {MAX_LISTED} comma-separated decimal frame numbers"
            ),
        );
    };
    if numbers.contains(&0) {
        return plain(StatusCode::BAD_REQUEST, "frame numbers must be >= 1".into());
    }
    let query = match parse_query(raw_query.as_deref()) {
        Ok(q) => q,
        Err(r) => return *r,
    };
    let (inst, data) = match find_instance_data(&state, study, series, sop).await {
        Ok(found) => found,
        Err(r) => return *r,
    };
    respond_frames(&state, &inst, data, numbers, query, &headers, false).await
}

/// `GET /dicom-web/studies/{study}/series/{series}/instances/{instance}/frames/{frame}/thumbnail`
pub async fn frame_thumbnail(
    State(state): State<Arc<AppState>>,
    Path((study, series, sop, frame)): Path<(String, String, String, String)>,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
) -> Response {
    let Some(number) = parse_single_frame(&frame) else {
        return plain(
            StatusCode::BAD_REQUEST,
            "the frame parameter must be a single decimal frame number >= 1".into(),
        );
    };
    let query = match parse_query(raw_query.as_deref()) {
        Ok(q) => q,
        Err(r) => return *r,
    };
    let (inst, data) = match find_instance_data(&state, study, series, sop).await {
        Ok(found) => found,
        Err(r) => return *r,
    };
    respond_frames(&state, &inst, data, vec![number], query, &headers, true).await
}

fn parse_single_frame(s: &str) -> Option<u32> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let n: u32 = s.parse().ok()?;
    (n >= 1).then_some(n)
}

fn parse_query(raw_query: Option<&str>) -> Result<RenderQuery, Box<Response>> {
    parse_render_query(raw_query)
        .map_err(|e| Box::new(plain(StatusCode::BAD_REQUEST, e.to_string())))
}

/// Representative 1-based frame index in `1..=total`.
fn representative_frame(total: u32) -> u32 {
    (total - 1) / 2 + 1
}

async fn find_representative_instance(
    state: &AppState,
    scope: Scope,
) -> Result<(InstanceRef, Option<StoredData>), Box<Response>> {
    let instances = find(state, &scope).await?;
    let mut image_instances: Vec<InstanceRef> = instances
        .into_iter()
        .filter(|i| i.frame_info.is_some() && i.number_of_frames > 0)
        .collect();
    if image_instances.is_empty() {
        return Err(Box::new(plain(
            StatusCode::NOT_FOUND,
            "the scope has no renderable image instances".into(),
        )));
    }
    let mid = image_instances.len() / 2;
    let inst = image_instances.swap_remove(mid);
    match state
        .ingestor
        .index()
        .stored_data_for(inst.id, &inst.blob)
        .await
    {
        Ok(StoredDataState::Ready(data)) => Ok((inst, Some(data))),
        Ok(StoredDataState::Unscanned) => Ok((inst, None)),
        Ok(StoredDataState::Replaced) => {
            find_instance_data(state, inst.study_uid, inst.series_uid, inst.sop_uid).await
        }
        Err(e) => Err(Box::new(crate::routes::internal_error(
            &anyhow::Error::new(e),
        ))),
    }
}

async fn respond_scope(
    state: &Arc<AppState>,
    scope: Scope,
    raw_query: Option<&str>,
    headers: &HeaderMap,
    is_thumbnail: bool,
) -> Response {
    let query = match parse_query(raw_query) {
        Ok(q) => q,
        Err(r) => return *r,
    };
    let (inst, data) = match find_representative_instance(state, scope).await {
        Ok(found) => found,
        Err(r) => return *r,
    };
    let rep = representative_frame(inst.number_of_frames);
    respond_frames(state, &inst, data, vec![rep], query, headers, is_thumbnail).await
}

async fn respond_instance(
    state: &Arc<AppState>,
    study: String,
    series: String,
    sop: String,
    raw_query: Option<&str>,
    headers: &HeaderMap,
    is_thumbnail: bool,
) -> Response {
    let query = match parse_query(raw_query) {
        Ok(q) => q,
        Err(r) => return *r,
    };
    let (inst, data) = match find_instance_data(state, study, series, sop).await {
        Ok(found) => found,
        Err(r) => return *r,
    };
    if inst.frame_info.is_none() {
        return plain(StatusCode::NOT_FOUND, "the instance is not an image".into());
    }
    if inst.number_of_frames == 0 {
        return plain(StatusCode::NOT_FOUND, "the instance has no frames".into());
    }
    let rep = representative_frame(inst.number_of_frames);
    respond_frames(state, &inst, data, vec![rep], query, headers, is_thumbnail).await
}

async fn respond_frames(
    state: &Arc<AppState>,
    inst: &InstanceRef,
    data: Option<StoredData>,
    numbers: Vec<u32>,
    query: RenderQuery,
    headers: &HeaderMap,
    is_thumbnail: bool,
) -> Response {
    let Some(info) = &inst.frame_info else {
        return plain(StatusCode::NOT_FOUND, "the instance is not an image".into());
    };
    let total = inst.number_of_frames;
    if total == 0 {
        return plain(StatusCode::NOT_FOUND, "the instance has no frames".into());
    }
    if numbers.contains(&0) {
        return plain(StatusCode::BAD_REQUEST, "frame numbers must be >= 1".into());
    }
    if let Some(&n) = numbers.iter().find(|&&n| n > total) {
        return plain(
            StatusCode::NOT_FOUND,
            format!("there is no frame {n}: the instance has {total} frames"),
        );
    }

    let plan = match negotiate_rendered(&accept_ranges(headers), numbers.len()) {
        Ok(p) => p,
        Err(e) => return plain(StatusCode::NOT_ACCEPTABLE, e.0),
    };

    let format = match plan.format {
        WebRenderedFormat::Jpeg => RenderedFormat::Jpeg,
        WebRenderedFormat::Png => RenderedFormat::Png,
    };
    let window = query.window.map(|w| WindowOverride {
        center: w.center,
        width: w.width,
    });
    let viewport = query
        .viewport
        .map(|vp| ViewportSpec {
            vw: vp.vw,
            vh: vp.vh,
            crop: vp.crop,
        })
        .or_else(|| {
            is_thumbnail.then_some(ViewportSpec {
                vw: THUMBNAIL_DIM,
                vh: THUMBNAIL_DIM,
                crop: None,
            })
        });
    let opts = RenderOptions {
        format,
        quality: query.quality,
        window,
        viewport,
        preserve_aspect: true,
        ..RenderOptions::default()
    };

    let stored = match frame_source(data) {
        Ok(s) => s,
        Err(r) => return *r,
    };
    let reader = Arc::new(FrameReader {
        blobs: state.ingestor.blobs().clone(),
        blob: inst.blob,
        source: stored,
        info: info.clone(),
        big_endian: inst.transfer_syntax == EXPLICIT_BE,
        swap: false,
        transcode_to: None,
        cache: ReaderCache::for_instance(state, inst),
    });

    let mut iter = numbers.into_iter();
    let Some(first_number) = iter.next() else {
        return plain(StatusCode::NOT_FOUND, "the instance has no frames".into());
    };

    // Render the first frame before sending headers so failures map to HTTP status codes.
    let first = match render_one(&reader, first_number, opts.clone()).await {
        Ok(bytes) => bytes,
        Err(RenderError::Read(e)) => return read_error(&reader, e),
        Err(RenderError::Codec(e)) => return codec_error(e),
    };

    let mime = plan.format.mime_type();
    if plan.single_part {
        let len = first.len();
        let mut res = Response::new(Body::from(first));
        if let Ok(v) = HeaderValue::from_str(mime) {
            res.headers_mut().insert(header::CONTENT_TYPE, v);
        }
        res.headers_mut().insert(header::CONTENT_LENGTH, len.into());
        return res;
    }

    let multipart = Multipart::new();
    let content_type = multipart.content_type(mime);
    let body = Body::from_stream(part_stream(RenderedParts {
        reader,
        opts,
        multipart,
        part_type: mime,
        numbers: iter,
        first: Some(first),
        body: None,
    }));
    let mut res = Response::new(body);
    if let Ok(v) = HeaderValue::from_str(&content_type) {
        res.headers_mut().insert(header::CONTENT_TYPE, v);
    }
    res
}

enum RenderError {
    Read(ReadError),
    Codec(CodecError),
}

impl std::fmt::Display for RenderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Read(e) => e.fmt(f),
            Self::Codec(e) => e.fmt(f),
        }
    }
}

fn norm_f64_bits(v: f64) -> u64 {
    if v == 0.0 {
        0.0f64.to_bits()
    } else {
        v.to_bits()
    }
}

fn rendered_cache_key(reader: &FrameReader, number: u32, opts: &RenderOptions) -> Option<FrameKey> {
    if opts.palette.is_some() || opts.planar_configuration != 0 {
        return None;
    }
    if matches!(reader.source, super::frames::Source::Parse) {
        return None;
    }
    let frame = number.checked_sub(1)?;
    let format = match opts.format {
        RenderedFormat::Jpeg => 0u8,
        RenderedFormat::Png => 1u8,
    };
    let window = opts
        .window
        .map(|w| (norm_f64_bits(w.center), norm_f64_bits(w.width)));
    let viewport = opts.viewport.map(|vp| {
        let crop = vp.crop.map(|(x, y, w, h)| {
            (
                norm_f64_bits(x),
                norm_f64_bits(y),
                norm_f64_bits(w),
                norm_f64_bits(h),
            )
        });
        (vp.vw, vp.vh, opts.preserve_aspect, crop)
    });
    Some(FrameKey::new(
        reader.blob.0,
        frame,
        FrameVariant::Rendered {
            format,
            quality: opts.quality,
            window,
            viewport,
        },
    ))
}

async fn render_one(
    reader: &Arc<FrameReader>,
    number: u32,
    opts: RenderOptions,
) -> Result<Bytes, RenderError> {
    let cached = reader
        .cache
        .as_ref()
        .and_then(|c| Some((c, rendered_cache_key(reader, number, &opts)?)));
    if let Some((c, key)) = &cached
        && let Some(hit) = c.cache.get(key)
    {
        return Ok(hit);
    }
    let raw = reader.read(number).await.map_err(RenderError::Read)?;
    let info_cloned = reader.info.clone();
    let rendered =
        tokio::task::spawn_blocking(move || match info_cloned.transfer_syntax.as_str() {
            J2K_LOSSLESS | J2K_LOSSY | JPEG_LOSSLESS_P14 | JPEG_LOSSLESS_SV1 => {
                let decoded = transcode_frame(&raw, &info_cloned, EXPLICIT_VR_LE, 90)?;
                let mut le_info = info_cloned;
                le_info.transfer_syntax = EXPLICIT_VR_LE.to_string();
                render_frame(&decoded, &le_info, &opts)
            }
            DEFLATED_EXPLICIT_VR_LE => {
                let mut le_info = info_cloned;
                le_info.transfer_syntax = EXPLICIT_VR_LE.to_string();
                render_frame(&raw, &le_info, &opts)
            }
            _ => render_frame(&raw, &info_cloned, &opts),
        })
        .await
        .map_err(|e| RenderError::Read(ReadError::Frame(join_failed(e))))?
        .map_err(RenderError::Codec)?;
    let bytes = Bytes::from(rendered);
    if let Some((c, key)) = cached {
        c.cache.insert(key, Some(&c.sop), bytes.clone());
    }
    Ok(bytes)
}

fn codec_error(e: CodecError) -> Response {
    match e {
        CodecError::BadFrame(ref msg)
            if msg.contains("zero-sized crop") || msg.contains("non-finite crop") =>
        {
            plain(StatusCode::BAD_REQUEST, msg.clone())
        }
        CodecError::BadFrame(msg) | CodecError::NotEligible(msg) => {
            plain(StatusCode::UNSUPPORTED_MEDIA_TYPE, msg)
        }
        CodecError::Encode(msg) => {
            tracing::error!("frame render encode failed: {msg}");
            plain(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the frame could not be rendered".into(),
            )
        }
        CodecError::Mismatch { .. } => plain(
            StatusCode::INTERNAL_SERVER_ERROR,
            "the frame could not be rendered".into(),
        ),
    }
}

struct RenderedParts {
    reader: Arc<FrameReader>,
    opts: RenderOptions,
    multipart: Multipart,
    part_type: &'static str,
    numbers: std::vec::IntoIter<u32>,
    first: Option<Bytes>,
    body: Option<Bytes>,
}

fn part_stream(parts: RenderedParts) -> impl Stream<Item = std::io::Result<Bytes>> {
    stream::unfold(Some(parts), |state| async move {
        let mut p = state?;
        if let Some(body) = p.body.take() {
            return Some((Ok(body), Some(p)));
        }
        let rendered = if let Some(f) = p.first.take() {
            f
        } else {
            let Some(number) = p.numbers.next() else {
                return Some((Ok(p.multipart.close()), None));
            };
            match render_one(&p.reader, number, p.opts.clone()).await {
                Ok(f) => f,
                Err(e) => {
                    tracing::error!(
                        blob = %p.reader.blob.to_hex(),
                        frame = number,
                        "frame render failed mid-stream: {e}"
                    );
                    return Some((Err(std::io::Error::other("frame render failed")), None));
                }
            }
        };
        p.body = Some(rendered);
        let head = p.multipart.part_header(p.part_type);
        Some((Ok(head), Some(p)))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn single_frame_parsing() {
        assert_eq!(parse_single_frame("1"), Some(1));
        assert_eq!(parse_single_frame("42"), Some(42));
        for bad in ["", "0", "00", "1,2", "1,", ",1", "abc", "-1", "+1", " 1"] {
            assert_eq!(parse_single_frame(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn representative_frame_picks_middle() {
        assert_eq!(representative_frame(1), 1);
        assert_eq!(representative_frame(2), 1);
        assert_eq!(representative_frame(3), 2);
        assert_eq!(representative_frame(9), 5);
        assert_eq!(representative_frame(10), 5);
    }
}
