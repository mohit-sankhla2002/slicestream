//! End-to-end integration tests for study stability detection:
//! background `study_stability_worker`, `/api/studies`, `/api/studies/{uid}`,
//! `/api/events/studies` SSE stream, duplicate/overwrite policies, and clean
//! shutdown.

mod support;

use std::net::SocketAddr;
use std::time::Duration;

use serde_json::Value;
use slicestream_server::config::{Config, Htj2kMode, StabilityConfig};
use slicestream_server::{Running, start};
use slicestream_store::{DuplicatePolicy, Expectations, IngestSource, Ingestor, StorageConfig};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;

use support::{Reply, dicom, dicom_sized, http_get, http_request, study_uid};

/// Parsed Server-Sent Event frame.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SseEvent {
    event: Option<String>,
    data: String,
}

impl SseEvent {
    fn json(&self) -> Value {
        serde_json::from_str(&self.data).expect("valid JSON in SSE data")
    }
}

/// Incremental HTTP/1.1 SSE client supporting chunked transfer encoding.
struct SseClient {
    reader: BufReader<TcpStream>,
    chunked: bool,
    buf: Vec<u8>,
}

impl SseClient {
    async fn connect(addr: SocketAddr, path: &str) -> Self {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let req = format!(
            "GET {path} HTTP/1.1\r\nHost: {addr}\r\nAccept: text/event-stream\r\n\r\n"
        );
        stream.write_all(req.as_bytes()).await.unwrap();

        let mut reader = BufReader::new(stream);
        let mut status = String::new();
        reader.read_line(&mut status).await.unwrap();
        assert!(
            status.starts_with("HTTP/1.1 200") || status.starts_with("HTTP/1.0 200"),
            "unexpected SSE status: {status:?}"
        );

        let mut chunked = false;
        let mut is_sse = false;
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            let trimmed = line.trim_end_matches(['\r', '\n']);
            if trimmed.is_empty() {
                break;
            }
            if let Some((name, val)) = trimmed.split_once(':') {
                let name = name.trim();
                let val = val.trim().to_ascii_lowercase();
                if name.eq_ignore_ascii_case("transfer-encoding") && val.contains("chunked") {
                    chunked = true;
                }
                if name.eq_ignore_ascii_case("content-type") && val.contains("text/event-stream") {
                    is_sse = true;
                }
            }
        }
        assert!(is_sse, "expected text/event-stream response");

        Self {
            reader,
            chunked,
            buf: Vec::new(),
        }
    }

    async fn read_more(&mut self) -> std::io::Result<bool> {
        if self.chunked {
            let mut size_line = String::new();
            let n = self.reader.read_line(&mut size_line).await?;
            if n == 0 {
                return Ok(false);
            }
            let hex = size_line.trim().split(';').next().unwrap_or("");
            let size = usize::from_str_radix(hex, 16).map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("invalid HTTP chunk size {size_line:?}: {e}"),
                )
            })?;
            if size == 0 {
                return Ok(false);
            }
            let mut chunk = vec![0u8; size];
            self.reader.read_exact(&mut chunk).await?;
            let mut crlf = [0u8; 2];
            self.reader.read_exact(&mut crlf).await?;
            if &crlf != b"\r\n" {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "missing CRLF after chunk payload",
                ));
            }
            self.buf.extend_from_slice(&chunk);
            Ok(true)
        } else {
            let mut tmp = [0u8; 4096];
            let n = self.reader.read(&mut tmp).await?;
            if n == 0 {
                return Ok(false);
            }
            self.buf.extend_from_slice(&tmp[..n]);
            Ok(true)
        }
    }

    fn take_block(&mut self) -> Option<String> {
        let (pos, delim_len) = find_block_delim(&self.buf)?;
        let raw: Vec<u8> = self.buf.drain(..pos).collect();
        self.buf.drain(..delim_len);
        Some(String::from_utf8(raw).expect("SSE block is valid UTF-8"))
    }

    fn try_pop_event(&mut self) -> Option<SseEvent> {
        while let Some(block) = self.take_block() {
            let mut event = None;
            let mut data_lines = Vec::new();
            for line in block.lines() {
                if line.is_empty() || line.starts_with(':') {
                    continue;
                }
                if let Some(rest) = line.strip_prefix("event:") {
                    event = Some(rest.strip_prefix(' ').unwrap_or(rest).to_owned());
                } else if let Some(rest) = line.strip_prefix("data:") {
                    data_lines.push(rest.strip_prefix(' ').unwrap_or(rest).to_owned());
                }
            }
            if event.is_some() || !data_lines.is_empty() {
                return Some(SseEvent {
                    event,
                    data: data_lines.join("\n"),
                });
            }
        }
        None
    }

    async fn next_event_raw(&mut self) -> Option<SseEvent> {
        loop {
            if let Some(ev) = self.try_pop_event() {
                return Some(ev);
            }
            if !self.read_more().await.unwrap() {
                return None;
            }
        }
    }

    async fn next_event(&mut self, timeout: Duration) -> SseEvent {
        tokio::time::timeout(timeout, self.next_event_raw())
            .await
            .expect("timed out waiting for SSE event")
            .expect("SSE stream closed before expected event")
    }

    async fn assert_no_event(&mut self, window: Duration) {
        if let Ok(ev) = tokio::time::timeout(window, self.next_event_raw()).await {
            panic!("expected no SSE event within {window:?}, got {ev:?}");
        }
    }
}

fn find_block_delim(buf: &[u8]) -> Option<(usize, usize)> {
    let lf = buf.windows(2).position(|w| w == b"\n\n").map(|p| (p, 2));
    let crlf = buf
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|p| (p, 4));
    match (lf, crlf) {
        (Some(a), Some(b)) => Some(if a.0 <= b.0 { a } else { b }),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

async fn post_dicom(addr: SocketAddr, bytes: &[u8]) -> Reply {
    http_request(
        addr,
        "POST",
        "/api/instances",
        &[("Content-Type", "application/dicom")],
        bytes,
    )
    .await
}

async fn start_stability_server(
    on_duplicate: DuplicatePolicy,
) -> (Running, CancellationToken, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = Config {
        storage: StorageConfig {
            root: dir.path().join("store"),
            on_duplicate,
            ..Default::default()
        },
        stability: StabilityConfig {
            enabled: true,
            stable_age_secs: 1,
            check_interval_secs: 1,
        },
        ..Default::default()
    };
    cfg.http.addr = "127.0.0.1:0".parse().unwrap();
    cfg.http.web_dir = dir.path().join("web");
    cfg.dimse.enabled = false;
    cfg.htj2k.mode = Htj2kMode::Off;
    let shutdown = CancellationToken::new();
    let running = start(cfg, shutdown.clone()).await.unwrap();
    (running, shutdown, dir)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn study_stability_full_lifecycle_sse_and_clean_shutdown() {
    let (running, shutdown, dir) = start_stability_server(DuplicatePolicy::Keep).await;
    let addr = running.http_addr;
    let uid = study_uid(1, 1);

    // Connect SSE stream before ingesting anything.
    let mut sse = SseClient::connect(addr, "/api/events/studies").await;

    // 1. Ingest slice 1 -> immediately unstable.
    let r = post_dicom(addr, &dicom(1, 1, 1, 1)).await;
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(r.json()["status"], "stored");
    assert_eq!(r.json()["studyInstanceUid"], uid);

    let r = http_get(addr, &format!("/api/studies/{uid}"), &[]).await;
    assert_eq!(r.status, 200, "{}", r.text());
    let single = r.json();
    assert_eq!(single["study_uid"], uid);
    assert_eq!(single["stable"], false);
    assert!(single["stable_at"].is_null(), "{single}");
    assert_eq!(single["instance_count"], 1);
    assert_eq!(single["series_count"], 1);

    let all = http_get(addr, "/api/studies", &[]).await;
    assert_eq!(all.status, 200);
    assert_eq!(all.json().as_array().unwrap().len(), 1);
    assert_eq!(all.json()[0]["study_uid"], uid);

    let unstable = http_get(addr, "/api/studies?stable=false", &[]).await;
    assert_eq!(unstable.status, 200);
    assert_eq!(unstable.json().as_array().unwrap().len(), 1);
    assert_eq!(unstable.json()[0]["study_uid"], uid);

    let stable = http_get(addr, "/api/studies?stable=true", &[]).await;
    assert_eq!(stable.status, 200);
    assert!(stable.json().as_array().unwrap().is_empty());

    // 2. Background worker marks study stable and broadcasts SSE event.
    let ev1 = sse.next_event(Duration::from_secs(8)).await;
    assert_eq!(ev1.event.as_deref(), Some("study_stable"));
    let ev1_json = ev1.json();
    assert_eq!(ev1_json["study_instance_uid"], uid);
    assert_eq!(ev1_json["instance_count"], 1);
    assert_eq!(ev1_json["series_count"], 1);
    let stable_at_1 = ev1_json["stable_at"]
        .as_str()
        .expect("non-empty stable_at")
        .to_owned();
    assert!(!stable_at_1.is_empty());

    let r = http_get(addr, &format!("/api/studies/{uid}"), &[]).await;
    assert_eq!(r.status, 200);
    let single = r.json();
    assert_eq!(single["stable"], true);
    assert_eq!(single["stable_at"], stable_at_1);

    let stable = http_get(addr, "/api/studies?stable=true", &[]).await;
    assert_eq!(stable.status, 200);
    assert_eq!(stable.json().as_array().unwrap().len(), 1);
    assert_eq!(stable.json()[0]["study_uid"], uid);

    let unstable = http_get(addr, "/api/studies?stable=false", &[]).await;
    assert_eq!(unstable.status, 200);
    assert!(unstable.json().as_array().unwrap().is_empty());

    // 3. Re-ingesting exact duplicate does NOT reset stability or emit SSE.
    let dup = post_dicom(addr, &dicom(1, 1, 1, 1)).await;
    assert_eq!(dup.status, 200, "{}", dup.text());
    assert_eq!(dup.json()["status"], "duplicate");

    sse.assert_no_event(Duration::from_millis(1500)).await;

    let r = http_get(addr, &format!("/api/studies/{uid}"), &[]).await;
    assert_eq!(r.status, 200);
    let single = r.json();
    assert_eq!(single["stable"], true);
    assert_eq!(single["stable_at"], stable_at_1);
    assert_eq!(single["instance_count"], 1);

    // 4. New instance in same study resets stability and re-stabilizes.
    let r2 = post_dicom(addr, &dicom(1, 1, 1, 2)).await;
    assert_eq!(r2.status, 200, "{}", r2.text());
    assert_eq!(r2.json()["status"], "stored");

    let r = http_get(addr, &format!("/api/studies/{uid}"), &[]).await;
    assert_eq!(r.status, 200);
    let single = r.json();
    assert_eq!(single["stable"], false);
    assert!(single["stable_at"].is_null(), "{single}");
    assert_eq!(single["instance_count"], 2);
    assert_eq!(single["series_count"], 1);

    let ev2 = sse.next_event(Duration::from_secs(8)).await;
    assert_eq!(ev2.event.as_deref(), Some("study_stable"));
    let ev2_json = ev2.json();
    assert_eq!(ev2_json["study_instance_uid"], uid);
    assert_eq!(ev2_json["instance_count"], 2);
    let stable_at_2 = ev2_json["stable_at"]
        .as_str()
        .expect("non-empty second stable_at")
        .to_owned();
    assert!(!stable_at_2.is_empty());
    assert_ne!(stable_at_2, stable_at_1);

    let r = http_get(addr, &format!("/api/studies/{uid}"), &[]).await;
    assert_eq!(r.status, 200);
    let single = r.json();
    assert_eq!(single["stable"], true);
    assert_eq!(single["stable_at"], stable_at_2);
    assert_eq!(single["instance_count"], 2);

    // 5. Close SSE client and verify clean shutdown + storage lock release.
    drop(sse);
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(5), running.task)
        .await
        .expect("server stops cleanly within 5s")
        .unwrap()
        .unwrap();

    let reopened = Ingestor::open(StorageConfig {
        root: dir.path().join("store"),
        ..Default::default()
    })
    .await
    .expect("storage lock released on shutdown");
    let status = reopened.index().study_status(&uid).await.unwrap().unwrap();
    assert!(status.stable);
    assert_eq!(status.instance_count, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overwrite_policy_resets_stability_via_http_and_sse() {
    let (running, shutdown, _dir) = start_stability_server(DuplicatePolicy::Overwrite).await;
    let addr = running.http_addr;
    let uid = study_uid(1, 1);

    let mut sse = SseClient::connect(addr, "/api/events/studies").await;

    let r1 = post_dicom(addr, &dicom(1, 1, 1, 1)).await;
    assert_eq!(r1.status, 200, "{}", r1.text());
    assert_eq!(r1.json()["status"], "stored");

    let ev1 = sse.next_event(Duration::from_secs(8)).await;
    assert_eq!(ev1.event.as_deref(), Some("study_stable"));
    let stable_at_1 = ev1.json()["stable_at"].as_str().unwrap().to_owned();

    let r = http_get(addr, &format!("/api/studies/{uid}"), &[]).await;
    assert_eq!(r.status, 200);
    assert_eq!(r.json()["stable"], true);
    assert_eq!(r.json()["stable_at"], stable_at_1);

    // Re-ingest same SOPInstanceUID with different pixel bytes -> replaced.
    let r2 = post_dicom(addr, &dicom_sized(1, 1, 1, 1, 64)).await;
    assert_eq!(r2.status, 200, "{}", r2.text());
    assert_eq!(r2.json()["status"], "replaced");

    let r = http_get(addr, &format!("/api/studies/{uid}"), &[]).await;
    assert_eq!(r.status, 200);
    let reset = r.json();
    assert_eq!(reset["stable"], false);
    assert!(reset["stable_at"].is_null(), "{reset}");
    assert_eq!(reset["instance_count"], 1);

    let ev2 = sse.next_event(Duration::from_secs(8)).await;
    assert_eq!(ev2.event.as_deref(), Some("study_stable"));
    let ev2_json = ev2.json();
    assert_eq!(ev2_json["study_instance_uid"], uid);
    assert_eq!(ev2_json["instance_count"], 1);
    let stable_at_2 = ev2_json["stable_at"].as_str().unwrap().to_owned();
    assert_ne!(stable_at_2, stable_at_1);

    let r = http_get(addr, &format!("/api/studies/{uid}"), &[]).await;
    assert_eq!(r.status, 200);
    assert_eq!(r.json()["stable"], true);
    assert_eq!(r.json()["stable_at"], stable_at_2);

    drop(sse);
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(5), running.task)
        .await
        .expect("server stops cleanly within 5s")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn overwrite_policy_resets_stability_with_ingestor() {
    let dir = tempfile::tempdir().unwrap();
    let ingestor = Ingestor::open(StorageConfig {
        root: dir.path().join("store"),
        on_duplicate: DuplicatePolicy::Overwrite,
        ..Default::default()
    })
    .await
    .unwrap();
    let uid = study_uid(1, 1);

    async fn ingest_bytes(ingestor: &Ingestor, bytes: &[u8]) -> slicestream_store::Stored {
        let mut tmp = ingestor.create_temp().unwrap();
        tmp.write_chunk(bytes).await.unwrap();
        let spooled = tmp.finish().await.unwrap();
        ingestor
            .ingest(
                spooled,
                IngestSource::Http { remote: None },
                Expectations::default(),
            )
            .await
            .unwrap()
    }

    let first = ingest_bytes(&ingestor, &dicom(1, 1, 1, 1)).await;
    assert!(!first.duplicate);
    assert!(!first.replaced);

    tokio::time::sleep(Duration::from_millis(20)).await;
    let events = ingestor
        .check_stable_studies(Duration::from_millis(1), 10)
        .await
        .unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].study_instance_uid, uid);

    let status = ingestor.index().study_status(&uid).await.unwrap().unwrap();
    assert!(status.stable);
    let first_stable_at = status.stable_at.expect("stable_at set");

    let replaced = ingest_bytes(&ingestor, &dicom_sized(1, 1, 1, 1, 64)).await;
    assert!(!replaced.duplicate);
    assert!(replaced.replaced);

    let status = ingestor.index().study_status(&uid).await.unwrap().unwrap();
    assert!(!status.stable);
    assert!(status.stable_at.is_none());
    assert_eq!(status.instance_count, 1);

    tokio::time::sleep(Duration::from_millis(20)).await;
    let events = ingestor
        .check_stable_studies(Duration::from_millis(1), 10)
        .await
        .unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].study_instance_uid, uid);

    let status = ingestor.index().study_status(&uid).await.unwrap().unwrap();
    assert!(status.stable);
    assert_ne!(status.stable_at.as_deref(), Some(first_stable_at.as_str()));
}
