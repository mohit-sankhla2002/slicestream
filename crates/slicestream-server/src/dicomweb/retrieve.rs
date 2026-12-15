//! WADO-RS instance retrieve (PS3.18 10.4): the stored Part 10 files of a
//! study, series or instance, sent as stored (no transcoding). Files are
//! streamed in 1 MiB reads, so memory does not grow with the response.

use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::Response;
use futures_util::{Stream, StreamExt, stream};
use slicestream_dicomweb::{Multipart, instance_part_type, negotiate_instances};
use slicestream_store::{BlobHash, BlobKind, BlobStore, Scope};

use super::{accept_ranges, find, plain};
use crate::AppState;

pub async fn study(
    State(state): State<Arc<AppState>>,
    Path(study): Path<String>,
    headers: HeaderMap,
) -> Response {
    respond(&state, Scope::Study(study), &headers).await
}

pub async fn series(
    State(state): State<Arc<AppState>>,
    Path((study, series)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    respond(&state, Scope::Series(study, series), &headers).await
}

pub async fn instance(
    State(state): State<Arc<AppState>>,
    Path((study, series, sop)): Path<(String, String, String)>,
    headers: HeaderMap,
) -> Response {
    respond(&state, Scope::Instance(study, series, sop), &headers).await
}

async fn respond(state: &Arc<AppState>, scope: Scope, headers: &HeaderMap) -> Response {
    let instances = match find(state, &scope).await {
        Ok(i) => i,
        Err(r) => return *r,
    };
    let stored: Vec<&str> = instances
        .iter()
        .map(|i| i.transfer_syntax.as_str())
        .collect();
    let plan = match negotiate_instances(&accept_ranges(headers), &stored, instances.len()) {
        Ok(p) => p,
        Err(e) => return plain(StatusCode::NOT_ACCEPTABLE, e.0),
    };
    let items: Vec<(BlobHash, String)> = instances
        .iter()
        .map(|i| (i.blob, instance_part_type(&i.transfer_syntax)))
        .collect();

    let blobs = state.ingestor.blobs();
    if plan.single_part {
        let (hash, part_type) = items.into_iter().next().expect("one instance");
        let (len, stream) = match blobs.read_stream(&hash, BlobKind::Dicom).await {
            Ok(s) => s,
            Err(e) => {
                tracing::error!(blob = %hash.to_hex(), "blob unreadable: {e}");
                return plain(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "the stored file could not be read".into(),
                );
            }
        };
        let mut res = Response::new(Body::from_stream(stream));
        if let Ok(v) = HeaderValue::from_str(&part_type) {
            res.headers_mut().insert(header::CONTENT_TYPE, v);
        }
        res.headers_mut().insert(header::CONTENT_LENGTH, len.into());
        return res;
    }

    let multipart = Arc::new(Multipart::new());
    let content_type = multipart.content_type("application/dicom");
    let body = Body::from_stream(multipart_stream(multipart, blobs.clone(), items));
    let mut res = Response::new(body);
    if let Ok(v) = HeaderValue::from_str(&content_type) {
        res.headers_mut().insert(header::CONTENT_TYPE, v);
    }
    res
}

/// Each part's header then its file; a blob that cannot be opened or read
/// ends the stream with an error (the client sees a broken body).
fn multipart_stream(
    multipart: Arc<Multipart>,
    blobs: BlobStore,
    items: Vec<(BlobHash, String)>,
) -> impl Stream<Item = std::io::Result<Bytes>> {
    let closing = Arc::clone(&multipart);
    stream::iter(items)
        .map(move |(hash, part_type)| {
            let header = multipart.part_header(&part_type);
            let blobs = blobs.clone();
            stream::once(async move {
                match blobs.read_stream(&hash, BlobKind::Dicom).await {
                    Ok((_, body)) => stream::once(std::future::ready(Ok(header)))
                        .chain(body)
                        .left_stream(),
                    Err(e) => {
                        tracing::error!(blob = %hash.to_hex(), "blob unreadable mid-stream: {e}");
                        stream::once(std::future::ready(Err(e))).right_stream()
                    }
                }
            })
            .flatten()
        })
        .flatten()
        .chain(stream::once(std::future::ready(Ok(closing.close()))))
}
