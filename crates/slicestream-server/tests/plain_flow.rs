//! `GET /api/series/{uid}/stream?flow=credit`: whole frames on the plain
//! stream, paced by the client's acknowledgements. Without the parameter the
//! stream sends everything unpaced. Frames are 128 x 128 x 16 bit, so each
//! payload is 32 KiB and the initial 256 KiB window admits exactly eight.

mod support;

use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use slicestream_core::protocol::decode_frame;
use support::{IMAGE_SERIES, TestServer, image_sop, native_image, pixel_bytes};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

const FRAMES: u32 = 20;
const SIZE: u16 = 128;
const FRAME_LEN: u64 = SIZE as u64 * SIZE as u64 * 2;
/// Initial flow window (`slicestream_core::flow::INITIAL`).
const WINDOW: u64 = 262_144;
/// Frames that fit the initial window.
const IN_WINDOW: usize = (WINDOW / FRAME_LEN) as usize;
/// How long "nothing more arrives" is observed.
const QUIET: Duration = Duration::from_millis(400);

/// A server holding one `FRAMES`-frame instance in [`IMAGE_SERIES`].
async fn server() -> TestServer {
    let srv = TestServer::start(|_| {}).await;
    let pixels = pixel_bytes(FRAMES as usize * FRAME_LEN as usize);
    let file = native_image(&image_sop(1), FRAMES, SIZE, SIZE, 16, pixels);
    srv.stow(&[file]).await;
    srv
}

async fn connect(srv: &TestServer, query: &str) -> (Ws, Value) {
    let url = format!(
        "ws://{}/api/series/{IMAGE_SERIES}/stream{query}",
        srv.addr()
    );
    let (mut ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();
    let hello = match next(&mut ws).await.expect("hello") {
        Message::Text(t) => serde_json::from_str(&t).unwrap(),
        other => panic!("expected hello, got {other:?}"),
    };
    (ws, hello)
}

/// The HTTP status of a refused WebSocket handshake, and its body.
async fn refused(srv: &TestServer, query: &str) -> (u16, String) {
    let url = format!(
        "ws://{}/api/series/{IMAGE_SERIES}/stream{query}",
        srv.addr()
    );
    match tokio_tungstenite::connect_async(url).await {
        Err(tokio_tungstenite::tungstenite::Error::Http(r)) => (
            r.status().as_u16(),
            String::from_utf8_lossy(r.body().as_deref().unwrap_or_default()).into_owned(),
        ),
        Err(e) => panic!("unexpected error {e}"),
        Ok(_) => panic!("handshake succeeded"),
    }
}

/// Next message, skipping pings; `None` once the socket closes. Panics after
/// 30 s (a hang, not a threshold).
async fn next(ws: &mut Ws) -> Option<Message> {
    loop {
        let m = tokio::time::timeout(Duration::from_secs(30), ws.next())
            .await
            .expect("message within 30 s")?
            .ok()?;
        match m {
            Message::Ping(_) | Message::Pong(_) => continue,
            m => return Some(m),
        }
    }
}

/// Index and payload length of the next frame within `wait`, or `None`.
async fn frame_within(ws: &mut Ws, wait: Duration) -> Option<(usize, u64)> {
    match tokio::time::timeout(wait, next(ws)).await {
        Ok(Some(Message::Binary(b))) => {
            let (header, payload) = decode_frame(&b).expect("SLS1 frame");
            assert!(header.part.is_none(), "plain frames are whole");
            Some((header.index, payload.len() as u64))
        }
        Ok(Some(other)) => panic!("unexpected message {other:?}"),
        Ok(None) | Err(_) => None,
    }
}

async fn frame(ws: &mut Ws) -> (usize, u64) {
    frame_within(ws, Duration::from_secs(30))
        .await
        .expect("a frame")
}

async fn send(ws: &mut Ws, json: Value) {
    ws.send(Message::Text(json.to_string().into()))
        .await
        .unwrap();
}

async fn cursor(ws: &mut Ws, index: usize) {
    send(
        ws,
        serde_json::json!({"type": "cursor", "index": index, "velocity": 0}),
    )
    .await;
}

async fn ack(ws: &mut Ws, bytes: u64) {
    send(ws, serde_json::json!({"type": "ack", "bytes": bytes})).await;
}

/// Receive the first window of frames without acking; asserts the server
/// then stops. Returns the indices in arrival order.
async fn fill_window(ws: &mut Ws) -> Vec<usize> {
    let mut got = Vec::new();
    for _ in 0..IN_WINDOW {
        let (index, len) = frame(ws).await;
        assert_eq!(len, FRAME_LEN);
        got.push(index);
    }
    assert_eq!(
        frame_within(ws, QUIET).await,
        None,
        "no frame beyond the window without acks"
    );
    got
}

#[tokio::test]
async fn credit_stream_stops_at_the_window_without_acks() {
    let srv = server().await;
    let (mut ws, hello) = connect(&srv, "?flow=credit").await;
    assert_eq!(hello["type"], "series");
    assert_eq!(hello["flow"], "credit");
    assert_eq!(hello["series"]["sliceCount"], FRAMES);
    cursor(&mut ws, 0).await;
    let got = fill_window(&mut ws).await;
    assert_eq!(got, (0..IN_WINDOW).collect::<Vec<_>>());
    drop(ws);
    srv.stop().await;
}

#[tokio::test]
async fn credit_stream_resumes_after_acks_and_delivers_everything() {
    let srv = server().await;
    let (mut ws, _) = connect(&srv, "?flow=credit").await;
    cursor(&mut ws, 0).await;
    let mut got = fill_window(&mut ws).await;
    let mut received = got.len() as u64 * FRAME_LEN;
    // Acking two frames' worth opens room for (at least) two more.
    ack(&mut ws, 2 * FRAME_LEN).await;
    for _ in 0..2 {
        let (index, len) = frame(&mut ws).await;
        received += len;
        got.push(index);
    }
    // Now ack every frame as a client in credit mode does; the rest flows.
    ack(&mut ws, received).await;
    while got.len() < FRAMES as usize {
        let (index, len) = frame(&mut ws).await;
        received += len;
        got.push(index);
        ack(&mut ws, received).await;
    }
    assert_eq!(got, (0..FRAMES as usize).collect::<Vec<_>>());
    assert_eq!(frame_within(&mut ws, QUIET).await, None, "each slice once");
    drop(ws);
    srv.stop().await;
}

#[tokio::test]
async fn cursor_jump_while_blocked_sends_the_new_cursor_frame_next() {
    let srv = server().await;
    let (mut ws, _) = connect(&srv, "?flow=credit").await;
    cursor(&mut ws, 0).await;
    let got = fill_window(&mut ws).await;
    assert_eq!(got, (0..IN_WINDOW).collect::<Vec<_>>());
    // The server holds frame IN_WINDOW, waiting for credit. Jump far away.
    let target = FRAMES as usize - 3;
    cursor(&mut ws, target).await;
    assert_eq!(frame_within(&mut ws, QUIET).await, None, "still no credit");
    ack(&mut ws, IN_WINDOW as u64 * FRAME_LEN).await;
    let (first, _) = frame(&mut ws).await;
    assert_eq!(first, target, "the jump preempts the frame held for credit");
    // Idle order expands around the new cursor.
    let (second, _) = frame(&mut ws).await;
    assert!(
        second == target - 1 || second == target + 1,
        "{second} next to {target}"
    );
    drop(ws);
    srv.stop().await;
}

#[tokio::test]
async fn eviction_while_blocked_resends_the_slice() {
    let srv = server().await;
    let (mut ws, _) = connect(&srv, "?flow=credit").await;
    cursor(&mut ws, 0).await;
    fill_window(&mut ws).await;
    // Evict slice 0 (the cursor slice): it is the best again.
    send(
        &mut ws,
        serde_json::json!({"type": "evicted", "indices": [0]}),
    )
    .await;
    ack(&mut ws, IN_WINDOW as u64 * FRAME_LEN).await;
    assert_eq!(frame(&mut ws).await, (0, FRAME_LEN));
    drop(ws);
    srv.stop().await;
}

#[tokio::test]
async fn plain_stream_without_flow_needs_no_acks() {
    let srv = server().await;
    let (mut ws, hello) = connect(&srv, "").await;
    assert!(hello.get("flow").is_none(), "{hello}");
    cursor(&mut ws, 0).await;
    let mut got = Vec::new();
    while got.len() < FRAMES as usize {
        let (index, len) = frame(&mut ws).await;
        assert_eq!(len, FRAME_LEN);
        got.push(index);
    }
    assert_eq!(got, (0..FRAMES as usize).collect::<Vec<_>>());
    // Acks are ignored on the unpaced stream.
    ack(&mut ws, 1).await;
    assert_eq!(frame_within(&mut ws, QUIET).await, None);
    drop(ws);
    srv.stop().await;
}

#[tokio::test]
async fn bad_flow_parameters_are_refused() {
    let srv = server().await;
    let (status, body) = refused(&srv, "?flow=window").await;
    assert_eq!(status, 400);
    assert!(body.contains("credit"), "{body}");
    let (status, body) = refused(&srv, "?flow=credit&progressive=htj2k").await;
    assert_eq!(status, 400);
    assert!(body.contains("plain stream only"), "{body}");
    srv.stop().await;
}
