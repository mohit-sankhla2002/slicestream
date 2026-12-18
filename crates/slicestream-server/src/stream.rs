//! WebSocket streaming: push frames in the order the scheduler picks, and
//! re-plan instantly whenever the client reports a new cursor position.
//! With `?progressive=htj2k`, frames go out in parts paced by the client's
//! acks (see [`crate::progressive`]).
//!
//! With `?flow=credit`, the plain stream is paced the same way: at most one
//! [`FlowWindow`] of whole-frame payload bytes is unacknowledged. While the
//! server waits for credit it keeps applying cursor messages, so the frame
//! sent once credit arrives is the scheduler's current best, not one queued
//! before the jump.

use std::sync::Arc;
use std::time::Instant;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use futures_util::stream::SplitStream;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use slicestream_core::protocol::{self, ClientMessage};
use slicestream_core::{FlowWindow, Frame, PrefetchScheduler, Series};
use slicestream_store::Ingestor;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TryRecvError;

use crate::AppState;
use crate::config::Htj2kMode;

#[derive(Debug, Deserialize)]
pub struct StreamParams {
    /// `htj2k` opts in to the progressive stream.
    progressive: Option<String>,
    /// `credit` opts the plain stream in to ack-paced flow control.
    flow: Option<String>,
}

pub async fn stream_series(
    ws: WebSocketUpgrade,
    Path(uid): Path<String>,
    Query(params): Query<StreamParams>,
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if !crate::hosts::websocket_origin_allowed(&state.http, &headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let credit = match params.flow.as_deref() {
        None => false,
        Some("credit") if params.progressive.is_some() => {
            return (
                StatusCode::BAD_REQUEST,
                "flow=credit applies to the plain stream only; progressive=htj2k is always ack-paced",
            )
                .into_response();
        }
        Some("credit") => true,
        Some(_) => {
            return (
                StatusCode::BAD_REQUEST,
                "unknown flow value; the only one is \"credit\"",
            )
                .into_response();
        }
    };
    let progressive = match params.progressive.as_deref() {
        None => false,
        Some("htj2k") if state.htj2k.mode == Htj2kMode::Off => {
            return (
                StatusCode::BAD_REQUEST,
                "progressive=htj2k is not available: [htj2k] mode = \"off\"",
            )
                .into_response();
        }
        Some("htj2k") => true,
        Some(_) => {
            return (
                StatusCode::BAD_REQUEST,
                "unknown progressive value; the only one is \"htj2k\"",
            )
                .into_response();
        }
    };
    let series = match state.catalog.get(&uid).await {
        Ok(Some(s)) => s,
        Ok(None) => return StatusCode::NOT_FOUND.into_response(),
        Err(e) => return crate::routes::internal_error(&e),
    };
    let gauges = Arc::clone(&state.gauges);
    ws.on_upgrade(move |socket| async move {
        let _guard = crate::metrics::GaugeGuard::enter(&gauges, crate::metrics::Gauge::WsStreams);
        let result = if progressive {
            crate::progressive::run_progressive(socket, series, state).await
        } else {
            let scheduler = PrefetchScheduler::new(series.len(), state.scheduler);
            let ingestor = Arc::clone(&state.ingestor);
            let frame_cache = state.prod.frame_cache.clone();
            run(socket, series, scheduler, ingestor, frame_cache, credit).await
        };
        if let Err(e) = result {
            tracing::debug!("stream closed: {e}");
        }
    })
}

/// Credit state of a `?flow=credit` connection: the same ack window as the
/// progressive stream, measured from the connection start.
struct Credit {
    window: FlowWindow,
    started: Instant,
}

impl Credit {
    fn new() -> Credit {
        Credit {
            window: FlowWindow::new(),
            started: Instant::now(),
        }
    }
}

async fn run(
    socket: WebSocket,
    series: Arc<Series>,
    mut sched: PrefetchScheduler,
    ingestor: Arc<Ingestor>,
    frame_cache: crate::frame_cache::FrameCache,
    credit: bool,
) -> anyhow::Result<()> {
    let (mut tx, rx) = socket.split();

    let hello = if credit {
        serde_json::json!({ "type": "series", "series": series.summary(), "flow": "credit" })
    } else {
        serde_json::json!({ "type": "series", "series": series.summary() })
    };
    tx.send(Message::Text(hello.to_string().into())).await?;

    let (mut ctl_rx, reader) = spawn_reader(rx);
    let mut credit = credit.then(Credit::new);

    // Give the client a moment to report where it is looking, so the first
    // frame on the wire is the one it will actually display.
    if let Ok(Some(m)) =
        tokio::time::timeout(std::time::Duration::from_millis(100), ctl_rx.recv()).await
    {
        apply(&mut sched, credit.as_mut(), m);
    }

    let result = async {
        // Credit mode only: a frame popped and loaded but not yet admitted
        // by the window, and a frame handed back to the scheduler by a
        // re-plan (reused if the scheduler picks it again, saving a read).
        let mut pending: Option<Frame> = None;
        let mut spare: Option<Frame> = None;
        loop {
            // Apply every pending control message; the latest cursor wins.
            let mut replan = false;
            loop {
                match ctl_rx.try_recv() {
                    Ok(m) => replan |= apply(&mut sched, credit.as_mut(), m),
                    Err(TryRecvError::Empty) => break,
                    Err(TryRecvError::Disconnected) => return Ok(()),
                }
            }
            if replan && let Some(f) = pending.take() {
                sched.mark_unsent(f.index);
                spare = Some(f);
            }

            let frame = match pending.take() {
                Some(f) => f,
                None => {
                    let Some(index) = sched.pop_next() else {
                        spare = None;
                        // Everything delivered; sleep until the client says something.
                        match ctl_rx.recv().await {
                            Some(m) => {
                                apply(&mut sched, credit.as_mut(), m);
                                continue;
                            }
                            None => return Ok(()),
                        }
                    };
                    match spare.take() {
                        Some(f) if f.index == index => f,
                        _ => {
                            match crate::frame_cache::load_slice_frame_cached(
                                &frame_cache,
                                &ingestor,
                                &series,
                                index,
                            )
                            .await
                            {
                                Ok(f) => f,
                                Err(e) => {
                                    tracing::warn!(index, "failed to load frame: {e}");
                                    continue;
                                }
                            }
                        }
                    }
                }
            };

            let len = frame.data.len() as u64;
            if let Some(c) = &credit
                && !c.window.can_send(len)
            {
                // Wait for an ack; a cursor or eviction meanwhile hands this
                // frame back so the next one sent is the current best.
                let index = frame.index;
                pending = Some(frame);
                match ctl_rx.recv().await {
                    Some(m) => {
                        if apply(&mut sched, credit.as_mut(), m) {
                            sched.mark_unsent(index);
                            spare = pending.take();
                        }
                        continue;
                    }
                    None => return Ok(()),
                }
            }
            tx.send(Message::Binary(protocol::encode_frame(&frame)))
                .await?;
            if let Some(c) = credit.as_mut() {
                let now = c.started.elapsed();
                c.window.on_sent(len, now);
            }
        }
    }
    .await;

    reader.abort();
    result
}

/// Reader task: forward control messages so the writer never blocks on
/// input. The channel closes when the client closes the socket.
pub(crate) fn spawn_reader(
    mut rx: SplitStream<WebSocket>,
) -> (
    mpsc::UnboundedReceiver<ClientMessage>,
    tokio::task::JoinHandle<()>,
) {
    let (ctl_tx, ctl_rx) = mpsc::unbounded_channel::<ClientMessage>();
    let reader = tokio::spawn(async move {
        while let Some(Ok(msg)) = rx.next().await {
            match msg {
                Message::Text(text) => match serde_json::from_str(&text) {
                    Ok(m) => {
                        if ctl_tx.send(m).is_err() {
                            break;
                        }
                    }
                    Err(e) => tracing::debug!("ignoring bad client message: {e}"),
                },
                Message::Close(_) => break,
                _ => {}
            }
        }
    });
    (ctl_rx, reader)
}

/// Apply a control message; `true` when it changes priorities. Acks feed
/// the credit window, and are ignored without one.
fn apply(sched: &mut PrefetchScheduler, credit: Option<&mut Credit>, msg: ClientMessage) -> bool {
    match msg {
        ClientMessage::Cursor { index, velocity } => sched.update(index, velocity),
        ClientMessage::Evicted { indices } => {
            indices.into_iter().for_each(|i| sched.mark_unsent(i))
        }
        ClientMessage::Ack { bytes } => {
            if let Some(c) = credit {
                let now = c.started.elapsed();
                c.window.on_ack(bytes, now);
            }
            return false;
        }
    }
    true
}
