//! End-to-end integration tests for `[audit]` (ATNA XML and JSONL file sinks,
//! covering ApplicationActivity, UserAuthentication, DICOMInstancesTransferred,
//! Query, and DICOMInstancesAccessed).

mod support;

use std::time::Duration;

use serde_json::Value;
use slicestream_server::audit::{AuditFormat, AuditSinkKind};
use slicestream_server::auth::StaticToken;
use support::{STOW_BOUNDARY, TestServer, dicom, series_uid, sop, stow_body, study_uid};

fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap()
}

fn stow_ct() -> String {
    format!("multipart/related; type=\"application/dicom\"; boundary={STOW_BOUNDARY}")
}

#[tokio::test]
async fn atna_xml_audit_trail_records_auth_stow_qido_wado_and_lifecycle() {
    let audit_dir = tempfile::tempdir().unwrap();
    let audit_path = audit_dir.path().join("audit.xml");
    let writer_subject = "pacs-writer";
    let writer_token = "audit-writer-secret";

    let path_for_cfg = audit_path.clone();
    let server = TestServer::start(|cfg| {
        cfg.audit.enabled = true;
        cfg.audit.format = AuditFormat::AtnaXml;
        cfg.audit.sink = AuditSinkKind::File;
        cfg.audit.path = path_for_cfg;
        cfg.auth.enabled = true;
        cfg.auth.static_tokens = vec![StaticToken {
            token: writer_token.to_owned(),
            subject: writer_subject.to_owned(),
            roles: vec!["writer".to_owned()],
        }];
    })
    .await;

    let client = http_client();
    let base = format!("http://{}", server.addr());
    let study = study_uid(1, 1);
    let series = series_uid(1, 1, 1);
    let instance = sop(1, 1, 1, 1);

    // 1. Unauthenticated request -> 401 -> UserAuthentication failure (110114, outcome 4).
    let resp = client
        .get(format!("{base}/dicom-web/studies"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);

    // 2. STOW-RS upload -> DICOMInstancesTransferred (110104) with Study UID.
    let resp = client
        .post(format!("{base}/dicom-web/studies/{study}"))
        .bearer_auth(writer_token)
        .header(reqwest::header::CONTENT_TYPE, stow_ct())
        .body(stow_body(&[dicom(1, 1, 1, 1)]))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // 3. QIDO-RS query -> Query (110112).
    let resp = client
        .get(format!("{base}/dicom-web/studies?PatientID=P1"))
        .bearer_auth(writer_token)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // 4. WADO-RS metadata read -> DICOMInstancesAccessed (110103) with Study + SOP UID.
    let resp = client
        .get(format!(
            "{base}/dicom-web/studies/{study}/series/{series}/instances/{instance}/metadata"
        ))
        .bearer_auth(writer_token)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // 5. WADO-RS frame read -> DICOMInstancesAccessed (110103) with Study + SOP UID.
    let resp = client
        .get(format!(
            "{base}/dicom-web/studies/{study}/series/{series}/instances/{instance}/frames/1"
        ))
        .bearer_auth(writer_token)
        .header(
            reqwest::header::ACCEPT,
            "multipart/related; type=\"application/octet-stream\"",
        )
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // Graceful shutdown flushes ApplicationActivity stop (110100 / 110121).
    server.stop().await;

    let raw = std::fs::read_to_string(&audit_path).expect("audit file exists");
    let lines: Vec<&str> = raw.lines().filter(|l| !l.trim().is_empty()).collect();
    assert!(!lines.is_empty(), "audit log should not be empty");
    for line in &lines {
        assert!(
            line.starts_with("<AuditMessage>") && line.ends_with("</AuditMessage>"),
            "unexpected audit XML line: {line}"
        );
    }

    // ApplicationActivity Start (110100 + 110120) and Stop (110100 + 110121).
    assert!(
        lines.iter().any(|l| l.contains("csd-code=\"110100\"")
            && l.contains("csd-code=\"110120\"")
            && l.contains("EventOutcomeIndicator=\"0\"")),
        "missing ApplicationActivity Start:\n{raw}"
    );
    assert!(
        lines.iter().any(|l| l.contains("csd-code=\"110100\"")
            && l.contains("csd-code=\"110121\"")
            && l.contains("EventOutcomeIndicator=\"0\"")),
        "missing ApplicationActivity Stop:\n{raw}"
    );

    // UserAuthentication failure on 401 (110114, outcome 4).
    assert!(
        lines.iter().any(|l| l.contains("csd-code=\"110114\"")
            && l.contains("EventOutcomeIndicator=\"4\"")),
        "missing failed UserAuthentication (110114):\n{raw}"
    );

    // UserAuthentication success for writer subject (110114, outcome 0).
    assert!(
        lines.iter().any(|l| l.contains("csd-code=\"110114\"")
            && l.contains("EventOutcomeIndicator=\"0\"")
            && l.contains(&format!("UserID=\"{writer_subject}\""))),
        "missing successful UserAuthentication for {writer_subject}:\n{raw}"
    );

    // DICOMInstancesTransferred (110104) with subject and Study UID.
    assert!(
        lines.iter().any(|l| l.contains("csd-code=\"110104\"")
            && l.contains("EventOutcomeIndicator=\"0\"")
            && l.contains(&format!("UserID=\"{writer_subject}\""))
            && l.contains(&format!("ParticipantObjectID=\"{study}\""))),
        "missing DICOMInstancesTransferred (110104):\n{raw}"
    );

    // Query (110112) with subject.
    assert!(
        lines.iter().any(|l| l.contains("csd-code=\"110112\"")
            && l.contains("EventOutcomeIndicator=\"0\"")
            && l.contains(&format!("UserID=\"{writer_subject}\""))),
        "missing Query (110112):\n{raw}"
    );

    // DICOMInstancesAccessed (110103) with subject, Study UID, and SOP Instance UID.
    assert!(
        lines.iter().any(|l| l.contains("csd-code=\"110103\"")
            && l.contains("EventOutcomeIndicator=\"0\"")
            && l.contains(&format!("UserID=\"{writer_subject}\""))
            && l.contains(&format!("ParticipantObjectID=\"{study}\""))
            && l.contains(&format!("<Instance UID=\"{instance}\"/>"))),
        "missing DICOMInstancesAccessed (110103) with Study + SOP UID:\n{raw}"
    );
}

#[tokio::test]
async fn jsonl_audit_format_writes_valid_json_lines() {
    let audit_dir = tempfile::tempdir().unwrap();
    let audit_path = audit_dir.path().join("audit.jsonl");

    let path_for_cfg = audit_path.clone();
    let server = TestServer::start(|cfg| {
        cfg.audit.enabled = true;
        cfg.audit.format = AuditFormat::Jsonl;
        cfg.audit.sink = AuditSinkKind::File;
        cfg.audit.path = path_for_cfg;
    })
    .await;

    let client = http_client();
    let base = format!("http://{}", server.addr());
    let resp = client
        .get(format!("{base}/dicom-web/studies"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    server.stop().await;

    let raw = std::fs::read_to_string(&audit_path).expect("jsonl audit file exists");
    let events: Vec<Value> = raw
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str::<Value>(l).expect("valid JSON line"))
        .collect();
    assert!(
        events.len() >= 3,
        "expected start, query, and stop events; got {}",
        events.len()
    );

    assert!(
        events
            .iter()
            .any(|e| e["event_id"]["code"] == "110100" && e["event_types"][0]["code"] == "110120"),
        "missing ApplicationActivity start JSON event"
    );
    assert!(
        events.iter().any(|e| e["event_id"]["code"] == "110112"),
        "missing Query JSON event"
    );
    assert!(
        events
            .iter()
            .any(|e| e["event_id"]["code"] == "110100" && e["event_types"][0]["code"] == "110121"),
        "missing ApplicationActivity stop JSON event"
    );
}
