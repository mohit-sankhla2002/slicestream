//! ATNA audit log (DICOM PS3.15 Annex A.5 / RFC 3881).
//!
//! An HTTP middleware classifies each request by method and path and builds
//! [`AuditEvent`]s (Query, DICOM Instances Accessed, DICOM Instances
//! Transferred, User Authentication); [`crate::start`] adds Application
//! Activity start/stop. Events go through a bounded queue to one background
//! writer that renders ATNA XML or JSON lines and appends them to a file,
//! stdout, or a syslog collector (RFC 5424 over UDP, or TCP with octet
//! counting). A full queue drops the event and counts it; requests never
//! wait for the audit sink.
//!
//! The default [`AuditLog`] is disabled: emitting is a no-op and the
//! middleware passes requests straight through.

use std::fmt::Write as _;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::extract::{ConnectInfo, Request};
use axum::http::Method;
use axum::middleware::Next;
use axum::response::Response;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncWrite, AsyncWriteExt, BufWriter};
use tokio::sync::{mpsc, oneshot};

use crate::prod::{AuthFailure, Principal};

/// `[audit]`: the ATNA audit trail. Every field has a default, so `[audit]`
/// may be empty; auditing is off unless `enabled = true`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AuditConfig {
    /// Record audit events.
    pub enabled: bool,
    /// Message encoding.
    pub format: AuditFormat,
    /// Where messages go.
    pub sink: AuditSinkKind,
    /// File for `sink = "file"`. Empty: `<storage root>/audit.log`.
    pub path: PathBuf,
    /// `host:port` of the syslog collector for the syslog sinks.
    pub syslog_addr: String,
    /// Events queued for the writer before new ones are dropped (at least 1).
    pub queue_capacity: usize,
    /// `AuditSourceID` and syslog APP-NAME.
    pub source_id: String,
}

impl Default for AuditConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            format: AuditFormat::AtnaXml,
            sink: AuditSinkKind::File,
            path: PathBuf::new(),
            syslog_addr: "127.0.0.1:514".to_owned(),
            queue_capacity: 4096,
            source_id: "SLICESTREAM".to_owned(),
        }
    }
}

impl AuditConfig {
    /// Check values that parse but make no sense.
    pub fn validate(&self) -> Result<(), String> {
        if !self.enabled {
            return Ok(());
        }
        if self.queue_capacity == 0 {
            return Err("[audit] queue_capacity must be at least 1".to_owned());
        }
        if self.source_id.trim().is_empty() {
            return Err("[audit] source_id must not be empty".to_owned());
        }
        if matches!(
            self.sink,
            AuditSinkKind::SyslogUdp | AuditSinkKind::SyslogTcp
        ) && self.syslog_addr.trim().is_empty()
        {
            return Err("[audit] syslog_addr is required for syslog sinks".to_owned());
        }
        Ok(())
    }

    /// The audit file: `path`, or `<storage_root>/audit.log` when empty.
    pub fn resolved_path(&self, storage_root: &Path) -> PathBuf {
        if self.path.as_os_str().is_empty() {
            storage_root.join("audit.log")
        } else {
            self.path.clone()
        }
    }
}

/// Audit message encoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuditFormat {
    /// One DICOM PS3.15 `<AuditMessage>` per line.
    AtnaXml,
    /// One JSON object per line.
    Jsonl,
}

/// Audit message destination.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuditSinkKind {
    /// Append to `path`.
    File,
    /// Write to standard output.
    Stdout,
    /// RFC 5424 datagrams to `syslog_addr`.
    SyslogUdp,
    /// RFC 5424 over TCP with octet-counting framing (RFC 6587).
    SyslogTcp,
}

/// A coded value (`csd-code`, `codeSystemName`, `originalText`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Code {
    pub code: &'static str,
    pub system: &'static str,
    pub display: &'static str,
}

const fn dcm(code: &'static str, display: &'static str) -> Code {
    Code {
        code,
        system: "DCM",
        display,
    }
}

/// Event and participant codes (DICOM PS3.16 DCM).
pub mod codes {
    use super::{Code, dcm};

    pub const APPLICATION_ACTIVITY: Code = dcm("110100", "Application Activity");
    pub const APPLICATION_START: Code = dcm("110120", "Application Start");
    pub const APPLICATION_STOP: Code = dcm("110121", "Application Stop");
    pub const USER_AUTHENTICATION: Code = dcm("110114", "User Authentication");
    pub const LOGIN: Code = dcm("110122", "Login");
    pub const QUERY: Code = dcm("110112", "Query");
    pub const INSTANCES_ACCESSED: Code = dcm("110103", "DICOM Instances Accessed");
    pub const INSTANCES_TRANSFERRED: Code = dcm("110104", "DICOM Instances Transferred");
    pub const ROLE_APPLICATION: Code = dcm("110150", "Application");
    pub const ROLE_DESTINATION: Code = dcm("110152", "Destination Role ID");
    pub const ROLE_SOURCE: Code = dcm("110153", "Source Role ID");
    pub const STUDY_INSTANCE_UID: Code = dcm("110180", "Study Instance UID");
    pub const SOP_CLASS_UID: Code = dcm("110181", "SOP Class UID");
    pub const SERIES_INSTANCE_UID: Code = dcm("112002", "Series Instance UID");
}

/// Study Root Query/Retrieve Information Model - FIND, the SOP class a
/// QIDO-RS query stands for.
const STUDY_ROOT_FIND: &str = "1.2.840.10008.5.1.4.1.2.2.1";

/// `EventActionCode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventAction {
    Create,
    Read,
    Update,
    Delete,
    Execute,
}

impl EventAction {
    /// The one-letter code (`C`, `R`, `U`, `D`, `E`).
    pub fn code(self) -> &'static str {
        match self {
            EventAction::Create => "C",
            EventAction::Read => "R",
            EventAction::Update => "U",
            EventAction::Delete => "D",
            EventAction::Execute => "E",
        }
    }
}

/// `EventOutcomeIndicator`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Success = 0,
    MinorFailure = 4,
    SeriousFailure = 8,
    MajorFailure = 12,
}

impl Outcome {
    /// Below 400 is success, 4xx a minor failure, 5xx (and anything
    /// else) a serious failure.
    pub fn from_status(status: u16) -> Outcome {
        match status {
            0..=399 => Outcome::Success,
            400..=499 => Outcome::MinorFailure,
            _ => Outcome::SeriousFailure,
        }
    }

    /// The numeric indicator.
    pub fn code(self) -> u8 {
        self as u8
    }
}

/// `ActiveParticipant`: a user or process taking part in the event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Participant {
    pub user_id: String,
    pub alt_user_id: Option<String>,
    pub is_requestor: bool,
    /// IP address (`NetworkAccessPointTypeCode` 2).
    pub network_access_point: Option<String>,
    pub role: Option<Code>,
}

/// `ParticipantObjectIdentification`: a study, series, or query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParticipantObject {
    pub id: String,
    /// `ParticipantObjectTypeCode` (2 = system object).
    pub type_code: u8,
    /// `ParticipantObjectTypeCodeRole` (3 = report, 24 = query).
    pub type_role: u8,
    pub id_type: Code,
    /// Raw query, written base64-encoded as `ParticipantObjectQuery`.
    pub query: Option<String>,
    /// SOP Instance UIDs, written as `<SOPClass><Instance UID=…/></SOPClass>`
    /// (the SOP class is not known from the URL, so `UID` is omitted).
    pub instances: Vec<String>,
}

/// One audit message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditEvent {
    pub event_id: Code,
    pub event_types: Vec<Code>,
    pub action: EventAction,
    pub outcome: Outcome,
    pub outcome_description: Option<String>,
    pub time: SystemTime,
    pub participants: Vec<Participant>,
    pub objects: Vec<ParticipantObject>,
}

impl AuditEvent {
    /// Application Activity: this server (`source_id`) started or stopped.
    pub fn application_activity(start: bool, source_id: &str) -> AuditEvent {
        AuditEvent {
            event_id: codes::APPLICATION_ACTIVITY,
            event_types: vec![if start {
                codes::APPLICATION_START
            } else {
                codes::APPLICATION_STOP
            }],
            action: EventAction::Execute,
            outcome: Outcome::Success,
            outcome_description: None,
            time: SystemTime::now(),
            participants: vec![application_participant(
                source_id,
                Some(codes::ROLE_APPLICATION),
            )],
            objects: Vec::new(),
        }
    }

    /// One-line ATNA XML `<AuditMessage>`. Every value is XML-escaped.
    pub fn to_xml(&self, source_id: &str) -> String {
        let mut x = String::with_capacity(1024);
        x.push_str("<AuditMessage>");
        let _ = write!(
            x,
            "<EventIdentification EventActionCode=\"{}\" EventDateTime=\"{}\" EventOutcomeIndicator=\"{}\">",
            self.action.code(),
            rfc3339(self.time),
            self.outcome.code()
        );
        code_el(&mut x, "EventID", &self.event_id);
        for t in &self.event_types {
            code_el(&mut x, "EventTypeCode", t);
        }
        if let Some(d) = &self.outcome_description {
            let _ = write!(
                x,
                "<EventOutcomeDescription>{}</EventOutcomeDescription>",
                esc(d)
            );
        }
        x.push_str("</EventIdentification>");
        for p in &self.participants {
            let _ = write!(x, "<ActiveParticipant UserID=\"{}\"", esc(&p.user_id));
            if let Some(alt) = &p.alt_user_id {
                let _ = write!(x, " AlternativeUserID=\"{}\"", esc(alt));
            }
            let _ = write!(x, " UserIsRequestor=\"{}\"", p.is_requestor);
            if let Some(nap) = &p.network_access_point {
                let _ = write!(
                    x,
                    " NetworkAccessPointID=\"{}\" NetworkAccessPointTypeCode=\"2\"",
                    esc(nap)
                );
            }
            match &p.role {
                Some(role) => {
                    x.push('>');
                    code_el(&mut x, "RoleIDCode", role);
                    x.push_str("</ActiveParticipant>");
                }
                None => x.push_str("/>"),
            }
        }
        let _ = write!(
            x,
            "<AuditSourceIdentification AuditSourceID=\"{}\"><AuditSourceTypeCode csd-code=\"4\" codeSystemName=\"RFC-3881\" originalText=\"Application Server\"/></AuditSourceIdentification>",
            esc(source_id)
        );
        for o in &self.objects {
            let _ = write!(
                x,
                "<ParticipantObjectIdentification ParticipantObjectID=\"{}\" ParticipantObjectTypeCode=\"{}\" ParticipantObjectTypeCodeRole=\"{}\">",
                esc(&o.id),
                o.type_code,
                o.type_role
            );
            code_el(&mut x, "ParticipantObjectIDTypeCode", &o.id_type);
            if let Some(q) = &o.query {
                let _ = write!(
                    x,
                    "<ParticipantObjectQuery>{}</ParticipantObjectQuery>",
                    base64(q.as_bytes())
                );
            }
            if !o.instances.is_empty() {
                let _ = write!(x, "<SOPClass NumberOfInstances=\"{}\">", o.instances.len());
                for i in &o.instances {
                    let _ = write!(x, "<Instance UID=\"{}\"/>", esc(i));
                }
                x.push_str("</SOPClass>");
            }
            x.push_str("</ParticipantObjectIdentification>");
        }
        x.push_str("</AuditMessage>");
        x
    }

    /// One-line JSON object with the same content as [`AuditEvent::to_xml`].
    pub fn to_json(&self, source_id: &str) -> String {
        let participants: Vec<_> = self
            .participants
            .iter()
            .map(|p| {
                serde_json::json!({
                    "user_id": p.user_id,
                    "alt_user_id": p.alt_user_id,
                    "user_is_requestor": p.is_requestor,
                    "network_access_point_id": p.network_access_point,
                    "role": p.role,
                })
            })
            .collect();
        let objects: Vec<_> = self
            .objects
            .iter()
            .map(|o| {
                serde_json::json!({
                    "id": o.id,
                    "type_code": o.type_code,
                    "type_code_role": o.type_role,
                    "id_type": o.id_type,
                    "query": o.query.as_deref().map(|q| base64(q.as_bytes())),
                    "sop_instance_uids": o.instances,
                })
            })
            .collect();
        serde_json::json!({
            "event_id": self.event_id,
            "event_types": self.event_types,
            "action": self.action.code(),
            "outcome": self.outcome.code(),
            "outcome_description": self.outcome_description,
            "time": rfc3339(self.time),
            "participants": participants,
            "source": { "id": source_id, "type_code": "4" },
            "objects": objects,
        })
        .to_string()
    }
}

fn application_participant(source_id: &str, role: Option<Code>) -> Participant {
    Participant {
        user_id: source_id.to_owned(),
        alt_user_id: Some(std::process::id().to_string()),
        is_requestor: false,
        network_access_point: None,
        role,
    }
}

fn code_el(x: &mut String, tag: &str, c: &Code) {
    let _ = write!(
        x,
        "<{tag} csd-code=\"{}\" codeSystemName=\"{}\" originalText=\"{}\"/>",
        esc(c.code),
        esc(c.system),
        esc(c.display)
    );
}

/// Escape for XML text and attribute values. Line breaks and tabs become
/// character references (one message per line); other control characters,
/// which XML 1.0 cannot carry, become `?`.
fn esc(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            '\n' => out.push_str("&#10;"),
            '\r' => out.push_str("&#13;"),
            '\t' => out.push_str("&#9;"),
            c if (c as u32) < 0x20 || c == '\u{fffe}' || c == '\u{ffff}' => out.push('?'),
            c => out.push(c),
        }
    }
    out
}

/// Standard base64 with padding.
fn base64(data: &[u8]) -> String {
    const T: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b1 = chunk.get(1).copied().unwrap_or(0);
        let b2 = chunk.get(2).copied().unwrap_or(0);
        let n = (u32::from(chunk[0]) << 16) | (u32::from(b1) << 8) | u32::from(b2);
        out.push(T[(n >> 18 & 63) as usize] as char);
        out.push(T[(n >> 12 & 63) as usize] as char);
        out.push(if chunk.len() > 1 {
            T[(n >> 6 & 63) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            T[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}

/// UTC RFC 3339 timestamp with milliseconds (`2026-01-02T03:04:05.678Z`).
fn rfc3339(t: SystemTime) -> String {
    let d = t.duration_since(UNIX_EPOCH).unwrap_or_default();
    let secs = d.as_secs();
    let rem = secs % 86_400;
    let (y, m, day) = civil_from_days((secs / 86_400) as i64);
    format!(
        "{y:04}-{m:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60,
        d.subsec_millis()
    )
}

/// Days since 1970-01-01 to (year, month, day), proleptic Gregorian
/// (Howard Hinnant's `civil_from_days`).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    (y, m as u32, d as u32)
}

// ---------------------------------------------------------------------------
// Request classification
// ---------------------------------------------------------------------------

/// Which audit event an HTTP request stands for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestClass {
    /// QIDO-RS or a list endpoint (110112).
    Query,
    /// WADO-RS, `/api/series/*`, `/api/studies/{uid}`, stream open (110103).
    InstancesAccessed,
    /// STOW-RS, `POST /api/instances`, `POST /api/archives` (110104).
    InstancesTransferred,
}

/// A classified request and the UIDs found in its path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Classified {
    pub class: RequestClass,
    pub action: EventAction,
    pub study: Option<String>,
    pub series: Option<String>,
    pub instance: Option<String>,
}

impl Classified {
    fn new(class: RequestClass, action: EventAction) -> Self {
        Classified {
            class,
            action,
            study: None,
            series: None,
            instance: None,
        }
    }

    fn uids(mut self, study: Option<&str>, series: Option<&str>, instance: Option<&str>) -> Self {
        self.study = study.map(str::to_owned);
        self.series = series.map(str::to_owned);
        self.instance = instance.map(str::to_owned);
        self
    }
}

/// Classify a request by method and path; `None` for requests that are not
/// audited (static files, metrics, events, OpenAPI, CORS preflight, …).
pub fn classify(method: &Method, path: &str) -> Option<Classified> {
    use EventAction::{Create, Delete, Execute, Read};
    use RequestClass::{InstancesAccessed, InstancesTransferred, Query};

    let read = method == Method::GET || method == Method::HEAD;
    let post = method == Method::POST;
    let delete = method == Method::DELETE;
    let mut segs: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    if segs.len() > 1 && segs.last() == Some(&"") {
        segs.pop();
    }
    match segs.as_slice() {
        ["dicom-web", rest @ ..] => match rest {
            ["studies"] if read => Some(Classified::new(Query, Execute)),
            ["studies"] if post => Some(Classified::new(InstancesTransferred, Create)),
            ["series"] | ["instances"] if read => Some(Classified::new(Query, Execute)),
            ["studies", study] if post => {
                Some(Classified::new(InstancesTransferred, Create).uids(Some(study), None, None))
            }
            ["studies", study, "series"] | ["studies", study, "instances"] if read => {
                Some(Classified::new(Query, Execute).uids(Some(study), None, None))
            }
            ["studies", study, "series", series, "instances"] if read => {
                Some(Classified::new(Query, Execute).uids(Some(study), Some(series), None))
            }
            ["studies", study, tail @ ..] if read || delete => {
                let series = match tail {
                    ["series", s, ..] => Some(*s),
                    _ => None,
                };
                let instance = match tail {
                    ["series", _, "instances", i, ..] => Some(*i),
                    _ => None,
                };
                let action = if delete { Delete } else { Read };
                Some(Classified::new(InstancesAccessed, action).uids(Some(study), series, instance))
            }
            _ => None,
        },
        ["api", "series"] | ["api", "studies"] if read => Some(Classified::new(Query, Execute)),
        ["api", "series", series, ..] if read || delete => {
            let action = if delete { Delete } else { Read };
            Some(Classified::new(InstancesAccessed, action).uids(None, Some(series), None))
        }
        ["api", "studies", study] if read || delete => {
            let action = if delete { Delete } else { Read };
            Some(Classified::new(InstancesAccessed, action).uids(Some(study), None, None))
        }
        ["api", "studies", study, "archive"] if read => {
            Some(Classified::new(InstancesAccessed, Read).uids(Some(study), None, None))
        }
        ["api", "instances", instance] if delete => {
            Some(Classified::new(InstancesAccessed, Delete).uids(None, None, Some(instance)))
        }
        ["api", "studies", study, "anonymize"] | ["api", "studies", study, "modify"] if post => {
            Some(Classified::new(InstancesTransferred, Create).uids(Some(study), None, None))
        }
        ["ws", "series", series, ..] if read => {
            Some(Classified::new(InstancesAccessed, Read).uids(None, Some(series), None))
        }
        ["api", "instances"] | ["api", "archives"] if post => {
            Some(Classified::new(InstancesTransferred, Create))
        }
        _ => None,
    }
}

/// What the middleware saw of one request.
#[derive(Debug, Clone)]
pub struct HttpAuditInfo<'a> {
    pub method: &'a Method,
    pub path: &'a str,
    pub query: Option<&'a str>,
    pub client: Option<IpAddr>,
    pub status: u16,
    pub principal: Option<&'a Principal>,
    pub auth_failure: Option<&'a AuthFailure>,
}

/// The audit events for one finished request.
///
/// - An [`AuthFailure`] gives a failed User Authentication (outcome 4); on
///   401 nothing else is logged, on 403 the classified event follows with
///   its failure outcome.
/// - A non-anonymous [`Principal`] gives a successful User Authentication.
/// - A classified request gives its Query / Accessed / Transferred event.
pub fn http_events(info: &HttpAuditInfo<'_>, source_id: &str) -> Vec<AuditEvent> {
    let now = SystemTime::now();
    let mut events = Vec::new();
    let user_id = info
        .principal
        .map(|p| p.subject.clone())
        .or_else(|| info.auth_failure.and_then(|f| f.subject.clone()))
        .unwrap_or_else(|| "anonymous".to_owned());
    let user = |role: Option<Code>| Participant {
        user_id: user_id.clone(),
        alt_user_id: None,
        is_requestor: true,
        network_access_point: info.client.map(|ip| ip.to_string()),
        role,
    };

    if let Some(failure) = info.auth_failure {
        events.push(AuditEvent {
            event_id: codes::USER_AUTHENTICATION,
            event_types: vec![codes::LOGIN],
            action: EventAction::Execute,
            outcome: Outcome::MinorFailure,
            outcome_description: Some(failure.reason.clone()),
            time: now,
            participants: vec![user(None), application_participant(source_id, None)],
            objects: Vec::new(),
        });
        if info.status == 401 {
            return events;
        }
    } else if let Some(p) = info.principal
        && p.method != "anonymous"
    {
        events.push(AuditEvent {
            event_id: codes::USER_AUTHENTICATION,
            event_types: vec![codes::LOGIN],
            action: EventAction::Execute,
            outcome: Outcome::Success,
            outcome_description: None,
            time: now,
            participants: vec![user(None), application_participant(source_id, None)],
            objects: Vec::new(),
        });
    }

    let Some(class) = classify(info.method, info.path) else {
        return events;
    };
    let outcome = Outcome::from_status(info.status);
    let (event_id, user_role, app_role) = match class.class {
        RequestClass::Query => (
            codes::QUERY,
            Some(codes::ROLE_SOURCE),
            Some(codes::ROLE_DESTINATION),
        ),
        RequestClass::InstancesAccessed => (codes::INSTANCES_ACCESSED, None, None),
        RequestClass::InstancesTransferred => (
            codes::INSTANCES_TRANSFERRED,
            Some(codes::ROLE_SOURCE),
            Some(codes::ROLE_DESTINATION),
        ),
    };
    let mut objects = Vec::new();
    if class.class == RequestClass::Query {
        let target = match info.query {
            Some(q) => format!("{}?{q}", info.path),
            None => info.path.to_owned(),
        };
        objects.push(ParticipantObject {
            id: STUDY_ROOT_FIND.to_owned(),
            type_code: 2,
            type_role: 24,
            id_type: codes::SOP_CLASS_UID,
            query: Some(target),
            instances: Vec::new(),
        });
    }
    if let Some(study) = &class.study {
        objects.push(ParticipantObject {
            id: study.clone(),
            type_code: 2,
            type_role: 3,
            id_type: codes::STUDY_INSTANCE_UID,
            query: None,
            instances: class.instance.iter().cloned().collect(),
        });
    }
    if let Some(series) = &class.series {
        objects.push(ParticipantObject {
            id: series.clone(),
            type_code: 2,
            type_role: 3,
            id_type: codes::SERIES_INSTANCE_UID,
            query: None,
            // Without a study object the instance goes on the series.
            instances: if class.study.is_none() {
                class.instance.iter().cloned().collect()
            } else {
                Vec::new()
            },
        });
    }
    if class.study.is_none()
        && class.series.is_none()
        && let Some(instance) = &class.instance
    {
        objects.push(ParticipantObject {
            id: instance.clone(),
            type_code: 2,
            type_role: 3,
            id_type: codes::STUDY_INSTANCE_UID,
            query: None,
            instances: vec![instance.clone()],
        });
    }
    events.push(AuditEvent {
        event_id,
        event_types: Vec::new(),
        action: class.action,
        outcome,
        outcome_description: (outcome != Outcome::Success).then(|| format!("HTTP {}", info.status)),
        time: now,
        participants: vec![
            user(user_role),
            application_participant(source_id, app_role),
        ],
        objects,
    });
    events
}

/// Map a [`slicestream_dimse::DimseAuditEvent`] into an ATNA [`AuditEvent`].
pub fn dimse_event(event: slicestream_dimse::DimseAuditEvent, source_id: &str) -> AuditEvent {
    let now = SystemTime::now();
    match event {
        slicestream_dimse::DimseAuditEvent::Store {
            calling_ae,
            peer_addr,
            study_uid,
            sop_uid,
            status,
            success,
        } => {
            let outcome = if success {
                Outcome::Success
            } else if (0xA700..=0xA7FF).contains(&status) {
                Outcome::SeriousFailure
            } else {
                Outcome::MinorFailure
            };
            let mut objects = Vec::new();
            if let Some(study) = study_uid {
                objects.push(ParticipantObject {
                    id: study,
                    type_code: 2,
                    type_role: 3,
                    id_type: codes::STUDY_INSTANCE_UID,
                    query: None,
                    instances: sop_uid.into_iter().collect(),
                });
            } else if let Some(sop) = sop_uid {
                objects.push(ParticipantObject {
                    id: sop.clone(),
                    type_code: 2,
                    type_role: 3,
                    id_type: codes::STUDY_INSTANCE_UID,
                    query: None,
                    instances: vec![sop],
                });
            }
            AuditEvent {
                event_id: codes::INSTANCES_TRANSFERRED,
                event_types: Vec::new(),
                action: EventAction::Create,
                outcome,
                outcome_description: (!success).then(|| format!("DIMSE 0x{status:04X}")),
                time: now,
                participants: vec![
                    Participant {
                        user_id: calling_ae,
                        alt_user_id: None,
                        is_requestor: true,
                        network_access_point: peer_addr.map(|a| a.ip().to_string()),
                        role: Some(codes::ROLE_SOURCE),
                    },
                    application_participant(source_id, Some(codes::ROLE_DESTINATION)),
                ],
                objects,
            }
        }
        slicestream_dimse::DimseAuditEvent::Find {
            calling_ae,
            peer_addr,
            query_level,
            matches,
            success,
        } => {
            let outcome = if success {
                Outcome::Success
            } else {
                Outcome::MinorFailure
            };
            AuditEvent {
                event_id: codes::QUERY,
                event_types: Vec::new(),
                action: EventAction::Execute,
                outcome,
                outcome_description: (!success).then(|| "DIMSE C-FIND failed".to_owned()),
                time: now,
                participants: vec![
                    Participant {
                        user_id: calling_ae,
                        alt_user_id: None,
                        is_requestor: true,
                        network_access_point: peer_addr.map(|a| a.ip().to_string()),
                        role: Some(codes::ROLE_SOURCE),
                    },
                    application_participant(source_id, Some(codes::ROLE_DESTINATION)),
                ],
                objects: vec![ParticipantObject {
                    id: STUDY_ROOT_FIND.to_owned(),
                    type_code: 2,
                    type_role: 24,
                    id_type: codes::SOP_CLASS_UID,
                    query: Some(format!(
                        "QueryRetrieveLevel={query_level};matches={matches}"
                    )),
                    instances: Vec::new(),
                }],
            }
        }
        slicestream_dimse::DimseAuditEvent::Get {
            calling_ae,
            peer_addr,
            study_uid,
            completed,
            failed,
            success,
        } => {
            let outcome = if success {
                Outcome::Success
            } else if completed == 0 && failed > 0 {
                Outcome::SeriousFailure
            } else {
                Outcome::MinorFailure
            };
            let objects = study_uid
                .map(|study| {
                    vec![ParticipantObject {
                        id: study,
                        type_code: 2,
                        type_role: 3,
                        id_type: codes::STUDY_INSTANCE_UID,
                        query: None,
                        instances: Vec::new(),
                    }]
                })
                .unwrap_or_default();
            AuditEvent {
                event_id: codes::INSTANCES_ACCESSED,
                event_types: Vec::new(),
                action: EventAction::Read,
                outcome,
                outcome_description: (!success)
                    .then(|| format!("DIMSE C-GET completed={completed} failed={failed}")),
                time: now,
                participants: vec![
                    Participant {
                        user_id: calling_ae,
                        alt_user_id: None,
                        is_requestor: true,
                        network_access_point: peer_addr.map(|a| a.ip().to_string()),
                        role: Some(codes::ROLE_DESTINATION),
                    },
                    application_participant(source_id, Some(codes::ROLE_SOURCE)),
                ],
                objects,
            }
        }
        slicestream_dimse::DimseAuditEvent::Move {
            calling_ae,
            peer_addr,
            destination_ae,
            study_uid,
            completed,
            failed,
            success,
        } => {
            let outcome = if success {
                Outcome::Success
            } else if completed == 0 && failed > 0 {
                Outcome::SeriousFailure
            } else {
                Outcome::MinorFailure
            };
            let mut participants = vec![
                Participant {
                    user_id: calling_ae,
                    alt_user_id: None,
                    is_requestor: true,
                    network_access_point: peer_addr.map(|a| a.ip().to_string()),
                    role: None,
                },
                application_participant(source_id, Some(codes::ROLE_SOURCE)),
            ];
            if !destination_ae.is_empty() {
                participants.push(Participant {
                    user_id: destination_ae,
                    alt_user_id: None,
                    is_requestor: false,
                    network_access_point: None,
                    role: Some(codes::ROLE_DESTINATION),
                });
            }
            let objects = study_uid
                .map(|study| {
                    vec![ParticipantObject {
                        id: study,
                        type_code: 2,
                        type_role: 3,
                        id_type: codes::STUDY_INSTANCE_UID,
                        query: None,
                        instances: Vec::new(),
                    }]
                })
                .unwrap_or_default();
            AuditEvent {
                event_id: codes::INSTANCES_ACCESSED,
                event_types: Vec::new(),
                action: EventAction::Read,
                outcome,
                outcome_description: (!success)
                    .then(|| format!("DIMSE C-MOVE completed={completed} failed={failed}")),
                time: now,
                participants,
                objects,
            }
        }
    }
}

/// Axum middleware: run the request, then audit it from the method, path,
/// client address, status, and the [`Principal`] / [`AuthFailure`] the auth
/// layer left in the response extensions. A no-op when `audit` is disabled.
pub async fn http_audit(audit: AuditLog, req: Request, next: Next) -> Response {
    let Some(inner) = audit.inner.as_ref() else {
        return next.run(req).await;
    };
    let method = req.method().clone();
    let path = req.uri().path().to_owned();
    let query = req.uri().query().map(str::to_owned);
    let client = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|c| c.0.ip());
    let res = next.run(req).await;
    let info = HttpAuditInfo {
        method: &method,
        path: &path,
        query: query.as_deref(),
        client,
        status: res.status().as_u16(),
        principal: res.extensions().get::<Principal>(),
        auth_failure: res.extensions().get::<AuthFailure>(),
    };
    for ev in http_events(&info, &inner.source_id) {
        audit.emit(ev);
    }
    res
}

// ---------------------------------------------------------------------------
// Queue and writer
// ---------------------------------------------------------------------------

/// Audit counters for `/metrics`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AuditStats {
    /// Messages delivered to the sink.
    pub written: u64,
    /// Messages lost: queue full, writer gone, or sink write failed.
    pub dropped: u64,
}

#[derive(Default)]
struct Counters {
    written: AtomicU64,
    dropped: AtomicU64,
}

enum Msg {
    Event(Box<AuditEvent>),
    Flush(oneshot::Sender<()>),
}

struct Inner {
    tx: mpsc::Sender<Msg>,
    counters: Arc<Counters>,
    source_id: String,
}

/// Handle to the audit queue. Cheap to clone; `Default` is disabled.
#[derive(Clone, Default)]
pub struct AuditLog {
    inner: Option<Arc<Inner>>,
}

impl std::fmt::Debug for AuditLog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuditLog")
            .field("enabled", &self.is_enabled())
            .field("stats", &self.stats())
            .finish()
    }
}

impl AuditLog {
    /// Start the writer for `config`; the file sink defaults to
    /// `<storage_root>/audit.log`. Disabled when `config.enabled` is false,
    /// or (with a warning) when no Tokio runtime is running.
    pub fn new(config: &AuditConfig, storage_root: &Path) -> AuditLog {
        if !config.enabled {
            return AuditLog::default();
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            tracing::warn!("[audit] enabled but no Tokio runtime is running; audit log disabled");
            return AuditLog::default();
        };
        let (log, rx) = AuditLog::channel(config.queue_capacity, &config.source_id);
        let sink = match config.sink {
            AuditSinkKind::File => Sink::File {
                path: config.resolved_path(storage_root),
                file: None,
            },
            AuditSinkKind::Stdout => Sink::Stdout(tokio::io::stdout()),
            AuditSinkKind::SyslogUdp => Sink::Udp {
                addr: config.syslog_addr.clone(),
                socket: None,
            },
            AuditSinkKind::SyslogTcp => Sink::Tcp {
                addr: config.syslog_addr.clone(),
                stream: None,
            },
        };
        let writer = Writer {
            sink,
            format: config.format,
            source_id: config.source_id.clone(),
            app_name: syslog_token(&config.source_id, 48),
            hostname: syslog_token(&hostname(), 255),
            counters: Arc::clone(&log.inner.as_ref().expect("enabled").counters),
            failing: false,
        };
        handle.spawn(writer.run(rx));
        log
    }

    /// A log whose queue nobody drains yet (the caller owns the receiver).
    fn channel(capacity: usize, source_id: &str) -> (AuditLog, mpsc::Receiver<Msg>) {
        let (tx, rx) = mpsc::channel(capacity.max(1));
        let log = AuditLog {
            inner: Some(Arc::new(Inner {
                tx,
                counters: Arc::default(),
                source_id: source_id.to_owned(),
            })),
        };
        (log, rx)
    }

    /// Whether events are recorded.
    pub fn is_enabled(&self) -> bool {
        self.inner.is_some()
    }

    /// `AuditSourceID`, or `None` when disabled.
    pub fn source_id(&self) -> Option<&str> {
        self.inner.as_deref().map(|i| i.source_id.as_str())
    }

    /// Queue `event` without waiting; a full queue drops it and counts it.
    pub fn emit(&self, event: AuditEvent) {
        let Some(inner) = &self.inner else { return };
        if inner.tx.try_send(Msg::Event(Box::new(event))).is_err() {
            inner.counters.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Queue an Application Activity start (`true`) or stop event.
    pub fn application_activity(&self, start: bool) {
        if let Some(inner) = &self.inner {
            self.emit(AuditEvent::application_activity(start, &inner.source_id));
        }
    }

    /// Record a DIMSE SCP operation (C-STORE, C-FIND, C-GET, C-MOVE) as an
    /// ATNA audit event. No-op when auditing is disabled.
    pub fn record_dimse(&self, event: slicestream_dimse::DimseAuditEvent) {
        let Some(inner) = &self.inner else { return };
        self.emit(dimse_event(event, &inner.source_id));
    }

    /// Wait until everything queued before this call is written and the
    /// sink flushed, for at most `timeout`. `true` when done (or disabled).
    pub async fn flush(&self, timeout: Duration) -> bool {
        let Some(inner) = &self.inner else {
            return true;
        };
        let (ack, done) = oneshot::channel();
        let wait = async { inner.tx.send(Msg::Flush(ack)).await.is_ok() && done.await.is_ok() };
        tokio::time::timeout(timeout, wait).await.unwrap_or(false)
    }

    /// Written and dropped message counts (zero when disabled).
    pub fn stats(&self) -> AuditStats {
        match &self.inner {
            Some(i) => AuditStats {
                written: i.counters.written.load(Ordering::Relaxed),
                dropped: i.counters.dropped.load(Ordering::Relaxed),
            },
            None => AuditStats::default(),
        }
    }
}

/// The machine's host name, or `-`.
fn hostname() -> String {
    std::env::var("HOSTNAME")
        .ok()
        .filter(|h| !h.trim().is_empty())
        .or_else(|| {
            std::fs::read_to_string("/proc/sys/kernel/hostname")
                .ok()
                .map(|h| h.trim().to_owned())
                .filter(|h| !h.is_empty())
        })
        .unwrap_or_else(|| "-".to_owned())
}

/// An RFC 5424 header token: printable US-ASCII without spaces, at most
/// `max` characters, `-` when empty.
fn syslog_token(s: &str, max: usize) -> String {
    let t: String = s
        .chars()
        .filter(|c| c.is_ascii_graphic())
        .take(max)
        .collect();
    if t.is_empty() { "-".to_owned() } else { t }
}

enum Sink {
    File {
        path: PathBuf,
        file: Option<BufWriter<tokio::fs::File>>,
    },
    Stdout(tokio::io::Stdout),
    Udp {
        addr: String,
        socket: Option<tokio::net::UdpSocket>,
    },
    Tcp {
        addr: String,
        stream: Option<BufWriter<tokio::net::TcpStream>>,
    },
}

/// Write `bytes` plus a newline.
async fn write_line<W: AsyncWrite + Unpin>(w: &mut W, bytes: &[u8]) -> io::Result<()> {
    w.write_all(bytes).await?;
    w.write_all(b"\n").await
}

impl Sink {
    fn is_syslog(&self) -> bool {
        matches!(self, Sink::Udp { .. } | Sink::Tcp { .. })
    }

    async fn write(&mut self, msg: &str) -> io::Result<()> {
        match self {
            Sink::File { path, file } => {
                if file.is_none() {
                    if let Some(dir) = path.parent()
                        && !dir.as_os_str().is_empty()
                    {
                        tokio::fs::create_dir_all(dir).await?;
                    }
                    let f = tokio::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(&*path)
                        .await?;
                    *file = Some(BufWriter::new(f));
                }
                let w = file.as_mut().expect("opened");
                let r = write_line(w, msg.as_bytes()).await;
                if r.is_err() {
                    *file = None;
                }
                r
            }
            Sink::Stdout(out) => write_line(out, msg.as_bytes()).await,
            Sink::Udp { addr, socket } => {
                if socket.is_none() {
                    let target = tokio::net::lookup_host(addr.as_str())
                        .await?
                        .next()
                        .ok_or_else(|| io::Error::other(format!("cannot resolve {addr}")))?;
                    let local: SocketAddr = if target.is_ipv4() {
                        SocketAddr::from(([0, 0, 0, 0], 0))
                    } else {
                        SocketAddr::from(([0u16; 8], 0))
                    };
                    let s = tokio::net::UdpSocket::bind(local).await?;
                    s.connect(target).await?;
                    *socket = Some(s);
                }
                socket
                    .as_ref()
                    .expect("bound")
                    .send(msg.as_bytes())
                    .await
                    .map(drop)
            }
            Sink::Tcp { addr, stream } => {
                // RFC 6587 octet counting: "<length> <message>".
                let framed = format!("{} {msg}", msg.len());
                // One reconnect: the collector may have closed an idle link.
                for attempt in 0..2 {
                    if stream.is_none() {
                        *stream = Some(BufWriter::new(
                            tokio::net::TcpStream::connect(addr.as_str()).await?,
                        ));
                    }
                    let s = stream.as_mut().expect("connected");
                    match s.write_all(framed.as_bytes()).await {
                        Ok(()) => return Ok(()),
                        Err(e) => {
                            *stream = None;
                            if attempt == 1 {
                                return Err(e);
                            }
                        }
                    }
                }
                Ok(())
            }
        }
    }

    async fn flush(&mut self) -> io::Result<()> {
        match self {
            Sink::File { file, .. } => match file {
                Some(f) => {
                    let r = f.flush().await;
                    if r.is_err() {
                        *file = None;
                    }
                    r
                }
                None => Ok(()),
            },
            Sink::Stdout(out) => out.flush().await,
            Sink::Udp { .. } => Ok(()),
            Sink::Tcp { stream, .. } => match stream {
                Some(s) => {
                    let r = s.flush().await;
                    if r.is_err() {
                        *stream = None;
                    }
                    r
                }
                None => Ok(()),
            },
        }
    }
}

/// Messages written between sink flushes at most.
const WRITE_BATCH: usize = 256;

struct Writer {
    sink: Sink,
    format: AuditFormat,
    source_id: String,
    app_name: String,
    hostname: String,
    counters: Arc<Counters>,
    /// Whether the last write failed (failures are logged once per run).
    failing: bool,
}

impl Writer {
    /// Drain the queue until every [`AuditLog`] handle is gone.
    async fn run(mut self, mut rx: mpsc::Receiver<Msg>) {
        let mut acks = Vec::new();
        while let Some(first) = rx.recv().await {
            let mut next = Some(first);
            let mut n = 0;
            while let Some(msg) = next.take() {
                match msg {
                    Msg::Event(ev) => self.write(&ev).await,
                    Msg::Flush(ack) => acks.push(ack),
                }
                n += 1;
                if n < WRITE_BATCH {
                    next = rx.try_recv().ok();
                }
            }
            if let Err(e) = self.sink.flush().await {
                self.failed(&e);
            }
            for ack in acks.drain(..) {
                let _ = ack.send(());
            }
        }
        let _ = self.sink.flush().await;
    }

    async fn write(&mut self, ev: &AuditEvent) {
        let body = match self.format {
            AuditFormat::AtnaXml => ev.to_xml(&self.source_id),
            AuditFormat::Jsonl => ev.to_json(&self.source_id),
        };
        let msg = if self.sink.is_syslog() {
            syslog_frame(ev, &body, &self.hostname, &self.app_name)
        } else {
            body
        };
        match self.sink.write(&msg).await {
            Ok(()) => {
                self.counters.written.fetch_add(1, Ordering::Relaxed);
                if self.failing {
                    self.failing = false;
                    tracing::info!("audit sink writable again");
                }
            }
            Err(e) => {
                self.counters.dropped.fetch_add(1, Ordering::Relaxed);
                self.failed(&e);
            }
        }
    }

    fn failed(&mut self, e: &io::Error) {
        if !self.failing {
            self.failing = true;
            tracing::warn!(
                "audit sink write failed: {e}; dropping audit messages until it recovers"
            );
        }
    }
}

/// RFC 5424 message: facility 10 (security/authorization), severity notice
/// (5) for success and warning (4) otherwise; MSGID `IHE+RFC-3881`.
fn syslog_frame(ev: &AuditEvent, body: &str, hostname: &str, app_name: &str) -> String {
    let severity = if ev.outcome == Outcome::Success { 5 } else { 4 };
    format!(
        "<{}>1 {} {hostname} {app_name} {} IHE+RFC-3881 - {body}",
        10 * 8 + severity,
        rfc3339(ev.time),
        std::process::id()
    )
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::body::Body;
    use axum::http::{Request as HttpRequest, StatusCode};
    use axum::routing::get;
    use tokio::io::AsyncReadExt;
    use tower::ServiceExt;

    use super::*;

    fn principal(subject: &str, method: &'static str) -> Principal {
        Principal {
            subject: subject.to_owned(),
            roles: vec!["reader".to_owned()],
            method,
        }
    }

    fn info<'a>(method: &'a Method, path: &'a str, status: u16) -> HttpAuditInfo<'a> {
        HttpAuditInfo {
            method,
            path,
            query: None,
            client: Some(IpAddr::from([10, 0, 0, 7])),
            status,
            principal: None,
            auth_failure: None,
        }
    }

    fn drain(rx: &mut mpsc::Receiver<Msg>) -> Vec<AuditEvent> {
        let mut out = Vec::new();
        while let Ok(m) = rx.try_recv() {
            if let Msg::Event(e) = m {
                out.push(*e);
            }
        }
        out
    }

    #[test]
    fn xml_has_atna_structure() {
        let x = AuditEvent::application_activity(true, "SLICESTREAM").to_xml("SLICESTREAM");
        assert!(x.starts_with("<AuditMessage><EventIdentification EventActionCode=\"E\""));
        assert!(x.ends_with("</AuditMessage>"));
        assert!(!x.contains('\n'));
        assert!(x.contains("EventOutcomeIndicator=\"0\""));
        assert!(x.contains(
            "<EventID csd-code=\"110100\" codeSystemName=\"DCM\" originalText=\"Application Activity\"/>"
        ));
        assert!(x.contains("<EventTypeCode csd-code=\"110120\""));
        assert!(x.contains("<ActiveParticipant UserID=\"SLICESTREAM\""));
        assert!(x.contains("UserIsRequestor=\"false\""));
        assert!(x.contains("<RoleIDCode csd-code=\"110150\""));
        assert!(x.contains("<AuditSourceIdentification AuditSourceID=\"SLICESTREAM\">"));
        // Element order of the DICOM schema.
        let pos = |s: &str| x.find(s).unwrap();
        assert!(pos("<EventIdentification") < pos("<ActiveParticipant"));
        assert!(pos("<ActiveParticipant") < pos("<AuditSourceIdentification"));

        let stop = AuditEvent::application_activity(false, "S").to_xml("S");
        assert!(stop.contains("csd-code=\"110121\""));
    }

    #[test]
    fn xml_participant_object_structure() {
        let m = Method::GET;
        let p = "/dicom-web/studies/1.2/series/1.2.3/instances/1.2.3.4/frames/1";
        let evs = http_events(&info(&m, p, 200), "SRC");
        assert_eq!(evs.len(), 1);
        let x = evs[0].to_xml("SRC");
        assert!(x.contains("<EventID csd-code=\"110103\""));
        assert!(x.contains("EventActionCode=\"R\""));
        assert!(x.contains(
            "<ParticipantObjectIdentification ParticipantObjectID=\"1.2\" ParticipantObjectTypeCode=\"2\" ParticipantObjectTypeCodeRole=\"3\"><ParticipantObjectIDTypeCode csd-code=\"110180\""
        ));
        assert!(
            x.contains("<SOPClass NumberOfInstances=\"1\"><Instance UID=\"1.2.3.4\"/></SOPClass>")
        );
        assert!(x.contains("ParticipantObjectID=\"1.2.3\""));
        assert!(x.contains("csd-code=\"112002\""));
        assert!(x.contains(
            "UserID=\"anonymous\" UserIsRequestor=\"true\" NetworkAccessPointID=\"10.0.0.7\" NetworkAccessPointTypeCode=\"2\""
        ));
    }

    #[test]
    fn xml_escapes_values() {
        let mut ev = AuditEvent::application_activity(true, "a");
        ev.participants[0].user_id = "<&\"'>\nx\u{1}".to_owned();
        ev.outcome_description = Some("</EventIdentification>".to_owned());
        let x = ev.to_xml("S<&\"'");
        assert!(x.contains("UserID=\"&lt;&amp;&quot;&apos;&gt;&#10;x?\""));
        assert!(x.contains("AuditSourceID=\"S&lt;&amp;&quot;&apos;\""));
        assert!(x.contains(
            "<EventOutcomeDescription>&lt;/EventIdentification&gt;</EventOutcomeDescription>"
        ));
        assert!(!x.contains('\n'));
        assert_eq!(x.matches("</EventIdentification>").count(), 1);
        assert_eq!(esc("plain 1.2.3"), "plain 1.2.3");
    }

    #[test]
    fn jsonl_parses() {
        let m = Method::GET;
        let mut i = info(&m, "/dicom-web/studies", 200);
        i.query = Some("PatientID=P1&limit=5");
        let p = principal("alice", "jwt");
        i.principal = Some(&p);
        let evs = http_events(&i, "SRC");
        assert_eq!(evs.len(), 2, "login + query");
        let line = evs[1].to_json("SRC");
        assert!(!line.contains('\n'));
        let v: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(v["event_id"]["code"], "110112");
        assert_eq!(v["event_id"]["system"], "DCM");
        assert_eq!(v["action"], "E");
        assert_eq!(v["outcome"], 0);
        assert_eq!(v["source"]["id"], "SRC");
        assert_eq!(v["participants"][0]["user_id"], "alice");
        assert_eq!(v["participants"][0]["user_is_requestor"], true);
        assert_eq!(v["participants"][0]["network_access_point_id"], "10.0.0.7");
        assert_eq!(v["participants"][0]["role"]["code"], "110153");
        assert_eq!(v["participants"][1]["role"]["code"], "110152");
        assert_eq!(v["objects"][0]["id"], STUDY_ROOT_FIND);
        assert_eq!(v["objects"][0]["type_code_role"], 24);
        assert_eq!(
            v["objects"][0]["query"],
            base64(b"/dicom-web/studies?PatientID=P1&limit=5")
        );
        assert!(v["time"].as_str().unwrap().ends_with('Z'));

        let login: serde_json::Value = serde_json::from_str(&evs[0].to_json("SRC")).unwrap();
        assert_eq!(login["event_id"]["code"], "110114");
        assert_eq!(login["event_types"][0]["code"], "110122");
        assert_eq!(login["outcome"], 0);
    }

    #[test]
    fn query_xml_has_base64_query() {
        let m = Method::GET;
        let mut i = info(&m, "/dicom-web/studies/1.2/series", 200);
        i.query = Some("Modality=CT");
        let x = http_events(&i, "S")[0].to_xml("S");
        assert!(x.contains(&format!(
            "<ParticipantObjectQuery>{}</ParticipantObjectQuery>",
            base64(b"/dicom-web/studies/1.2/series?Modality=CT")
        )));
        assert!(x.contains("ParticipantObjectID=\"1.2\""));
        assert!(x.contains("csd-code=\"110180\""));
    }

    #[test]
    fn outcome_mapping() {
        for (status, want) in [
            (101, 0),
            (200, 0),
            (202, 0),
            (204, 0),
            (304, 0),
            (400, 4),
            (401, 4),
            (404, 4),
            (409, 4),
            (500, 8),
            (503, 8),
        ] {
            assert_eq!(Outcome::from_status(status).code(), want, "status {status}");
        }
        let m = Method::GET;
        let ev = &http_events(&info(&m, "/dicom-web/studies/1/metadata", 404), "S")[0];
        assert_eq!(ev.outcome, Outcome::MinorFailure);
        assert_eq!(ev.outcome_description.as_deref(), Some("HTTP 404"));
        let ev = &http_events(&info(&m, "/dicom-web/studies/1/metadata", 500), "S")[0];
        assert_eq!(ev.outcome, Outcome::SeriousFailure);
    }

    #[test]
    fn classification_table() {
        use RequestClass::*;
        let g = Method::GET;
        let p = Method::POST;
        type Expected<'a> = (
            RequestClass,
            &'a str,
            Option<&'a str>,
            Option<&'a str>,
            Option<&'a str>,
        );
        let cases: &[(&Method, &str, Option<Expected<'_>>)] = &[
            (
                &g,
                "/dicom-web/studies",
                Some((Query, "E", None, None, None)),
            ),
            (
                &g,
                "/dicom-web/series",
                Some((Query, "E", None, None, None)),
            ),
            (
                &g,
                "/dicom-web/instances",
                Some((Query, "E", None, None, None)),
            ),
            (
                &g,
                "/dicom-web/studies/1/series",
                Some((Query, "E", Some("1"), None, None)),
            ),
            (
                &g,
                "/dicom-web/studies/1/instances",
                Some((Query, "E", Some("1"), None, None)),
            ),
            (
                &g,
                "/dicom-web/studies/1/series/2/instances",
                Some((Query, "E", Some("1"), Some("2"), None)),
            ),
            (
                &g,
                "/dicom-web/studies/1",
                Some((InstancesAccessed, "R", Some("1"), None, None)),
            ),
            (
                &g,
                "/dicom-web/studies/1/metadata",
                Some((InstancesAccessed, "R", Some("1"), None, None)),
            ),
            (
                &g,
                "/dicom-web/studies/1/rendered",
                Some((InstancesAccessed, "R", Some("1"), None, None)),
            ),
            (
                &g,
                "/dicom-web/studies/1/thumbnail",
                Some((InstancesAccessed, "R", Some("1"), None, None)),
            ),
            (
                &g,
                "/dicom-web/studies/1/series/2",
                Some((InstancesAccessed, "R", Some("1"), Some("2"), None)),
            ),
            (
                &g,
                "/dicom-web/studies/1/series/2/metadata",
                Some((InstancesAccessed, "R", Some("1"), Some("2"), None)),
            ),
            (
                &g,
                "/dicom-web/studies/1/series/2/instances/3",
                Some((InstancesAccessed, "R", Some("1"), Some("2"), Some("3"))),
            ),
            (
                &g,
                "/dicom-web/studies/1/series/2/instances/3/metadata",
                Some((InstancesAccessed, "R", Some("1"), Some("2"), Some("3"))),
            ),
            (
                &g,
                "/dicom-web/studies/1/series/2/instances/3/frames/1,2",
                Some((InstancesAccessed, "R", Some("1"), Some("2"), Some("3"))),
            ),
            (
                &g,
                "/dicom-web/studies/1/series/2/instances/3/frames/1/rendered",
                Some((InstancesAccessed, "R", Some("1"), Some("2"), Some("3"))),
            ),
            (
                &g,
                "/dicom-web/studies/1/series/2/instances/3/bulk/x/y",
                Some((InstancesAccessed, "R", Some("1"), Some("2"), Some("3"))),
            ),
            (
                &Method::HEAD,
                "/dicom-web/studies/1/metadata",
                Some((InstancesAccessed, "R", Some("1"), None, None)),
            ),
            (
                &Method::DELETE,
                "/dicom-web/studies/1",
                Some((InstancesAccessed, "D", Some("1"), None, None)),
            ),
            (
                &p,
                "/dicom-web/studies",
                Some((InstancesTransferred, "C", None, None, None)),
            ),
            (
                &p,
                "/dicom-web/studies/1",
                Some((InstancesTransferred, "C", Some("1"), None, None)),
            ),
            (
                &p,
                "/api/instances",
                Some((InstancesTransferred, "C", None, None, None)),
            ),
            (
                &p,
                "/api/archives",
                Some((InstancesTransferred, "C", None, None, None)),
            ),
            (&g, "/api/series", Some((Query, "E", None, None, None))),
            (&g, "/api/studies", Some((Query, "E", None, None, None))),
            (
                &g,
                "/api/series/9",
                Some((InstancesAccessed, "R", None, Some("9"), None)),
            ),
            (
                &g,
                "/api/series/9/frames/0",
                Some((InstancesAccessed, "R", None, Some("9"), None)),
            ),
            (
                &g,
                "/api/series/9/stream",
                Some((InstancesAccessed, "R", None, Some("9"), None)),
            ),
            (
                &g,
                "/ws/series/9",
                Some((InstancesAccessed, "R", None, Some("9"), None)),
            ),
            (
                &g,
                "/api/studies/8",
                Some((InstancesAccessed, "R", Some("8"), None, None)),
            ),
            (
                &g,
                "/dicom-web/studies/",
                Some((Query, "E", None, None, None)),
            ),
            (&g, "/", None),
            (&g, "/index.html", None),
            (&g, "/api/metrics", None),
            (&g, "/metrics", None),
            (&g, "/healthz", None),
            (&g, "/openapi.json", None),
            (&g, "/api/events/studies", None),
            (&g, "/api/archives/job1", None),
            (&p, "/api/series", None),
            (&Method::OPTIONS, "/dicom-web/studies", None),
            (&Method::PUT, "/dicom-web/studies/1", None),
            (&g, "/dicom-web/unknown", None),
        ];
        for (method, path, want) in cases {
            let got = classify(method, path)
                .map(|c| (c.class, c.action.code(), c.study, c.series, c.instance));
            let want = want.map(|(c, a, s, se, i)| {
                (
                    c,
                    a,
                    s.map(str::to_owned),
                    se.map(str::to_owned),
                    i.map(str::to_owned),
                )
            });
            assert_eq!(got, want, "{method} {path}");
        }
    }

    #[test]
    fn transferred_event_roles() {
        let m = Method::POST;
        let evs = http_events(&info(&m, "/dicom-web/studies/1.2", 200), "S");
        assert_eq!(evs.len(), 1);
        let ev = &evs[0];
        assert_eq!(ev.event_id, codes::INSTANCES_TRANSFERRED);
        assert_eq!(ev.action, EventAction::Create);
        assert_eq!(ev.participants[0].role, Some(codes::ROLE_SOURCE));
        assert_eq!(ev.participants[1].role, Some(codes::ROLE_DESTINATION));
        assert!(!ev.participants[1].is_requestor);
        assert_eq!(ev.objects[0].id, "1.2");
    }

    #[test]
    fn auth_events() {
        let m = Method::GET;
        let failure = AuthFailure {
            subject: Some("mallory".to_owned()),
            reason: "invalid token".to_owned(),
        };
        // 401: only the failed login.
        let mut i = info(&m, "/dicom-web/studies", 401);
        i.auth_failure = Some(&failure);
        let evs = http_events(&i, "S");
        assert_eq!(evs.len(), 1);
        assert_eq!(evs[0].event_id, codes::USER_AUTHENTICATION);
        assert_eq!(evs[0].event_types, vec![codes::LOGIN]);
        assert_eq!(evs[0].outcome.code(), 4);
        assert_eq!(evs[0].participants[0].user_id, "mallory");
        assert_eq!(evs[0].outcome_description.as_deref(), Some("invalid token"));
        // 403: failed login plus the denied access.
        i.status = 403;
        let evs = http_events(&i, "S");
        assert_eq!(evs.len(), 2);
        assert_eq!(evs[1].event_id, codes::QUERY);
        assert_eq!(evs[1].outcome.code(), 4);
        // Anonymous principal: no login event.
        let anon = principal("anonymous", "anonymous");
        let mut i = info(&m, "/dicom-web/studies", 200);
        i.principal = Some(&anon);
        let evs = http_events(&i, "S");
        assert_eq!(evs.len(), 1);
        assert_eq!(evs[0].participants[0].user_id, "anonymous");
        // Unclassified path, static-token principal: login only.
        let tok = principal("svc", "static");
        let mut i = info(&m, "/api/metrics", 200);
        i.principal = Some(&tok);
        let evs = http_events(&i, "S");
        assert_eq!(evs.len(), 1);
        assert_eq!(evs[0].outcome, Outcome::Success);
        // Nothing to audit.
        assert!(http_events(&info(&m, "/index.html", 200), "S").is_empty());
    }

    #[test]
    fn base64_vectors() {
        for (input, want) in [
            ("", ""),
            ("f", "Zg=="),
            ("fo", "Zm8="),
            ("foo", "Zm9v"),
            ("foob", "Zm9vYg=="),
            ("fooba", "Zm9vYmE="),
            ("foobar", "Zm9vYmFy"),
        ] {
            assert_eq!(base64(input.as_bytes()), want);
        }
        assert_eq!(base64(&[0xff, 0xfe, 0xfd]), "//79");
    }

    #[test]
    fn timestamps() {
        assert_eq!(rfc3339(UNIX_EPOCH), "1970-01-01T00:00:00.000Z");
        let t = UNIX_EPOCH + Duration::from_millis(951_782_400_123);
        assert_eq!(rfc3339(t), "2000-02-29T00:00:00.123Z");
        let t = UNIX_EPOCH + Duration::from_secs(1_798_761_599);
        assert_eq!(rfc3339(t), "2026-12-31T23:59:59.000Z");
        let t = UNIX_EPOCH + Duration::from_secs(4_107_542_400);
        assert_eq!(rfc3339(t), "2100-03-01T00:00:00.000Z");
    }

    #[test]
    fn config_defaults_and_toml() {
        let c = AuditConfig::default();
        assert!(!c.enabled);
        assert_eq!(c.format, AuditFormat::AtnaXml);
        assert_eq!(c.sink, AuditSinkKind::File);
        assert_eq!(c.queue_capacity, 4096);
        assert_eq!(c.source_id, "SLICESTREAM");
        assert_eq!(
            c.resolved_path(Path::new("/data")),
            PathBuf::from("/data/audit.log")
        );
        let c: AuditConfig = toml::from_str(
            "enabled = true\nformat = \"jsonl\"\nsink = \"syslog_tcp\"\nsyslog_addr = \"log:6514\"\npath = \"/var/a.log\"",
        )
        .unwrap();
        assert_eq!(c.format, AuditFormat::Jsonl);
        assert_eq!(c.sink, AuditSinkKind::SyslogTcp);
        assert_eq!(
            c.resolved_path(Path::new("/data")),
            PathBuf::from("/var/a.log")
        );
        assert!(c.validate().is_ok());
        assert!(toml::from_str::<AuditConfig>("sink = \"carrier_pigeon\"").is_err());
        assert!(toml::from_str::<AuditConfig>("typo = 1").is_err());
        let bad = AuditConfig {
            enabled: true,
            queue_capacity: 0,
            ..AuditConfig::default()
        };
        assert!(bad.validate().is_err());
    }

    #[test]
    fn disabled_log_is_noop() {
        let log = AuditLog::default();
        assert!(!log.is_enabled());
        log.emit(AuditEvent::application_activity(true, "x"));
        log.application_activity(false);
        assert_eq!(log.stats(), AuditStats::default());
        assert!(log.source_id().is_none());
        // Disabled config gives a disabled log even inside no runtime.
        assert!(!AuditLog::new(&AuditConfig::default(), Path::new("/")).is_enabled());
        // Enabled config outside a runtime disables itself.
        let on = AuditConfig {
            enabled: true,
            ..AuditConfig::default()
        };
        assert!(!AuditLog::new(&on, Path::new("/")).is_enabled());
    }

    #[test]
    fn queue_full_drops_and_counts() {
        let (log, mut rx) = AuditLog::channel(2, "S");
        for _ in 0..5 {
            log.application_activity(true);
        }
        assert_eq!(
            log.stats(),
            AuditStats {
                written: 0,
                dropped: 3
            }
        );
        assert_eq!(drain(&mut rx).len(), 2);
        // Space again after draining.
        log.application_activity(true);
        assert_eq!(log.stats().dropped, 3);
        // Writer gone: every emit is dropped.
        drop(rx);
        log.application_activity(true);
        assert_eq!(log.stats().dropped, 4);
    }

    #[tokio::test]
    async fn file_sink_appends_lines() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("nested");
        let cfg = AuditConfig {
            enabled: true,
            format: AuditFormat::Jsonl,
            ..AuditConfig::default()
        };
        let log = AuditLog::new(&cfg, &root);
        assert!(log.is_enabled());
        log.application_activity(true);
        log.application_activity(false);
        assert!(log.flush(Duration::from_secs(5)).await);
        let text = std::fs::read_to_string(root.join("audit.log")).unwrap();
        let lines: Vec<_> = text.lines().collect();
        assert_eq!(lines.len(), 2);
        for l in &lines {
            serde_json::from_str::<serde_json::Value>(l).unwrap();
        }
        assert!(lines[0].contains("110120"));
        assert!(lines[1].contains("110121"));
        assert_eq!(
            log.stats(),
            AuditStats {
                written: 2,
                dropped: 0
            }
        );

        // A second log on the same file appends.
        let log2 = AuditLog::new(&cfg, &root);
        log2.application_activity(true);
        assert!(log2.flush(Duration::from_secs(5)).await);
        let text = std::fs::read_to_string(root.join("audit.log")).unwrap();
        assert_eq!(text.lines().count(), 3);
    }

    #[tokio::test]
    async fn file_sink_failure_counts_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = AuditConfig {
            enabled: true,
            // A directory cannot be opened for appending.
            path: dir.path().to_path_buf(),
            ..AuditConfig::default()
        };
        let log = AuditLog::new(&cfg, dir.path());
        log.application_activity(true);
        assert!(log.flush(Duration::from_secs(5)).await);
        assert_eq!(
            log.stats(),
            AuditStats {
                written: 0,
                dropped: 1
            }
        );
    }

    #[tokio::test]
    async fn syslog_udp_loopback() {
        let rx = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let cfg = AuditConfig {
            enabled: true,
            sink: AuditSinkKind::SyslogUdp,
            syslog_addr: rx.local_addr().unwrap().to_string(),
            source_id: "SS TEST".to_owned(),
            ..AuditConfig::default()
        };
        let log = AuditLog::new(&cfg, Path::new("/nonexistent"));
        log.application_activity(true);
        assert!(log.flush(Duration::from_secs(5)).await);
        let mut buf = vec![0u8; 65_536];
        let n = tokio::time::timeout(Duration::from_secs(5), rx.recv(&mut buf))
            .await
            .unwrap()
            .unwrap();
        let msg = std::str::from_utf8(&buf[..n]).unwrap();
        assert!(msg.starts_with("<85>1 "), "{msg}");
        let fields: Vec<&str> = msg.splitn(8, ' ').collect();
        assert!(fields[1].ends_with('Z'));
        assert_eq!(fields[3], "SSTEST", "APP-NAME without spaces");
        assert_eq!(fields[5], "IHE+RFC-3881");
        assert_eq!(fields[6], "-");
        assert!(fields[7].starts_with("<AuditMessage>"));
        assert!(fields[7].contains("AuditSourceID=\"SS TEST\""));
        assert_eq!(log.stats().written, 1);
    }

    #[tokio::test]
    async fn syslog_tcp_octet_counting() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cfg = AuditConfig {
            enabled: true,
            format: AuditFormat::Jsonl,
            sink: AuditSinkKind::SyslogTcp,
            syslog_addr: listener.local_addr().unwrap().to_string(),
            ..AuditConfig::default()
        };
        let log = AuditLog::new(&cfg, Path::new("/nonexistent"));
        log.application_activity(true);
        let mut failed = AuditEvent::application_activity(false, "SLICESTREAM");
        failed.outcome = Outcome::MinorFailure;
        log.emit(failed);
        assert!(log.flush(Duration::from_secs(5)).await);
        let (mut sock, _) = listener.accept().await.unwrap();
        drop(log);
        let mut data = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), sock.read_to_end(&mut data))
            .await
            .unwrap()
            .unwrap();
        let mut rest = &data[..];
        let mut msgs = Vec::new();
        while !rest.is_empty() {
            let sp = rest.iter().position(|&b| b == b' ').unwrap();
            let len: usize = std::str::from_utf8(&rest[..sp]).unwrap().parse().unwrap();
            msgs.push(
                std::str::from_utf8(&rest[sp + 1..sp + 1 + len])
                    .unwrap()
                    .to_owned(),
            );
            rest = &rest[sp + 1 + len..];
        }
        assert_eq!(msgs.len(), 2);
        assert!(msgs[0].starts_with("<85>1 "));
        assert!(
            msgs[1].starts_with("<84>1 "),
            "failure has warning severity"
        );
        let json = msgs[0].splitn(8, ' ').nth(7).unwrap();
        let v: serde_json::Value = serde_json::from_str(json).unwrap();
        assert_eq!(v["event_types"][0]["code"], "110120");
    }

    #[tokio::test]
    async fn flush_times_out_when_nobody_drains() {
        let (log, _rx) = AuditLog::channel(1, "S");
        log.application_activity(true);
        assert!(!log.flush(Duration::from_millis(50)).await);
        assert!(AuditLog::default().flush(Duration::from_millis(1)).await);
    }

    async fn ok() -> &'static str {
        "ok"
    }

    async fn denied() -> Response {
        let mut res = Response::new(Body::empty());
        *res.status_mut() = StatusCode::UNAUTHORIZED;
        res.extensions_mut().insert(AuthFailure {
            subject: None,
            reason: "missing bearer token".to_owned(),
        });
        res
    }

    async fn as_alice() -> Response {
        let mut res = Response::new(Body::from("[]"));
        res.extensions_mut().insert(principal("alice", "jwt"));
        res
    }

    fn router(log: AuditLog) -> Router {
        Router::new()
            .route("/dicom-web/studies", get(as_alice))
            .route("/dicom-web/studies/{study}/metadata", get(denied))
            .route("/index.html", get(ok))
            .layer(axum::middleware::from_fn(move |req, next| {
                http_audit(log.clone(), req, next)
            }))
    }

    #[tokio::test]
    async fn middleware_audits_from_response_extensions() {
        let (log, mut rx) = AuditLog::channel(64, "SRC");
        let app = router(log.clone());

        let mut req = HttpRequest::get("/dicom-web/studies?PatientID=x")
            .body(Body::empty())
            .unwrap();
        req.extensions_mut()
            .insert(ConnectInfo(SocketAddr::from(([192, 168, 1, 9], 5555))));
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let evs = drain(&mut rx);
        assert_eq!(evs.len(), 2);
        assert_eq!(evs[0].event_id, codes::USER_AUTHENTICATION);
        assert_eq!(evs[1].event_id, codes::QUERY);
        assert_eq!(evs[1].participants[0].user_id, "alice");
        assert_eq!(
            evs[1].participants[0].network_access_point.as_deref(),
            Some("192.168.1.9")
        );
        assert_eq!(
            evs[1].objects[0].query.as_deref(),
            Some("/dicom-web/studies?PatientID=x")
        );

        let req = HttpRequest::get("/dicom-web/studies/1.2/metadata")
            .body(Body::empty())
            .unwrap();
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
        let evs = drain(&mut rx);
        assert_eq!(evs.len(), 1);
        assert_eq!(evs[0].event_id, codes::USER_AUTHENTICATION);
        assert_eq!(evs[0].outcome, Outcome::MinorFailure);
        assert_eq!(evs[0].participants[0].user_id, "anonymous");
        assert_eq!(evs[0].participants[0].network_access_point, None);

        let req = HttpRequest::get("/index.html").body(Body::empty()).unwrap();
        app.clone().oneshot(req).await.unwrap();
        // Unrouted classified path: 404 is still audited.
        let req = HttpRequest::get("/api/series/7")
            .body(Body::empty())
            .unwrap();
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
        let evs = drain(&mut rx);
        assert_eq!(evs.len(), 1);
        assert_eq!(evs[0].event_id, codes::INSTANCES_ACCESSED);
        assert_eq!(evs[0].outcome, Outcome::MinorFailure);
        assert_eq!(log.stats().dropped, 0);
    }

    #[tokio::test]
    async fn disabled_middleware_passes_through() {
        let app = router(AuditLog::default());
        let req = HttpRequest::get("/dicom-web/studies")
            .body(Body::empty())
            .unwrap();
        let res = app.oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }

    #[test]
    fn record_dimse_disabled_is_noop() {
        let log = AuditLog::default();
        log.record_dimse(slicestream_dimse::DimseAuditEvent::Find {
            calling_ae: "SCU".to_owned(),
            peer_addr: None,
            query_level: "STUDY".to_owned(),
            matches: 0,
            success: true,
        });
        assert_eq!(log.stats(), AuditStats::default());
    }

    #[test]
    fn record_dimse_store_find_get_move_xml_and_jsonl() {
        use slicestream_dimse::DimseAuditEvent;

        let (log, mut rx) = AuditLog::channel(16, "PACS_SRC");
        let peer: SocketAddr = "10.20.30.40:51234".parse().unwrap();

        // 1. C-STORE success
        log.record_dimse(DimseAuditEvent::Store {
            calling_ae: "CT_SCANNER".to_owned(),
            peer_addr: Some(peer),
            study_uid: Some("1.2.840.100".to_owned()),
            sop_uid: Some("1.2.840.100.1.1".to_owned()),
            status: 0x0000,
            success: true,
        });
        // 2. C-STORE failure (out of resources -> SeriousFailure = 8)
        log.record_dimse(DimseAuditEvent::Store {
            calling_ae: "CT_SCANNER".to_owned(),
            peer_addr: Some(peer),
            study_uid: None,
            sop_uid: Some("1.2.840.100.1.2".to_owned()),
            status: 0xA700,
            success: false,
        });
        // 3. C-FIND
        log.record_dimse(DimseAuditEvent::Find {
            calling_ae: "WORKSTATION".to_owned(),
            peer_addr: Some(peer),
            query_level: "STUDY".to_owned(),
            matches: 3,
            success: true,
        });
        // 4. C-GET
        log.record_dimse(DimseAuditEvent::Get {
            calling_ae: "VIEWER_AE".to_owned(),
            peer_addr: Some(peer),
            study_uid: Some("1.2.840.200".to_owned()),
            completed: 5,
            failed: 0,
            success: true,
        });
        // 5. C-MOVE
        log.record_dimse(DimseAuditEvent::Move {
            calling_ae: "ROUTER_AE".to_owned(),
            peer_addr: Some(peer),
            destination_ae: "ARCHIVE_AE".to_owned(),
            study_uid: Some("1.2.840.300".to_owned()),
            completed: 4,
            failed: 1,
            success: false,
        });

        let evs = drain(&mut rx);
        assert_eq!(evs.len(), 5);

        // Verify Store success (XML + JSONL)
        let store_xml = evs[0].to_xml("PACS_SRC");
        assert!(store_xml.contains("EventActionCode=\"C\""));
        assert!(store_xml.contains("EventOutcomeIndicator=\"0\""));
        assert!(store_xml.contains("csd-code=\"110104\""));
        assert!(store_xml.contains("UserID=\"CT_SCANNER\""));
        assert!(store_xml.contains("NetworkAccessPointID=\"10.20.30.40\""));
        assert!(store_xml.contains("ParticipantObjectID=\"1.2.840.100\""));
        assert!(store_xml.contains("<Instance UID=\"1.2.840.100.1.1\"/>"));
        let store_json: serde_json::Value =
            serde_json::from_str(&evs[0].to_json("PACS_SRC")).unwrap();
        assert_eq!(store_json["event_id"]["code"], "110104");
        assert_eq!(store_json["action"], "C");
        assert_eq!(store_json["outcome"], 0);
        assert_eq!(store_json["participants"][0]["user_id"], "CT_SCANNER");
        assert_eq!(
            store_json["participants"][0]["network_access_point_id"],
            "10.20.30.40"
        );
        assert_eq!(store_json["objects"][0]["id"], "1.2.840.100");
        assert_eq!(
            store_json["objects"][0]["sop_instance_uids"][0],
            "1.2.840.100.1.1"
        );

        // Verify Store failure
        let fail_xml = evs[1].to_xml("PACS_SRC");
        assert!(fail_xml.contains("EventOutcomeIndicator=\"8\""));
        assert!(fail_xml.contains("DIMSE 0xA700"));
        assert!(fail_xml.contains("<Instance UID=\"1.2.840.100.1.2\"/>"));

        // Verify Find (XML + JSONL)
        let find_xml = evs[2].to_xml("PACS_SRC");
        assert!(find_xml.contains("EventActionCode=\"E\""));
        assert!(find_xml.contains("EventOutcomeIndicator=\"0\""));
        assert!(find_xml.contains("csd-code=\"110112\""));
        assert!(find_xml.contains("UserID=\"WORKSTATION\""));
        assert!(find_xml.contains("NetworkAccessPointID=\"10.20.30.40\""));
        let find_json: serde_json::Value =
            serde_json::from_str(&evs[2].to_json("PACS_SRC")).unwrap();
        assert_eq!(find_json["event_id"]["code"], "110112");
        assert_eq!(find_json["action"], "E");
        assert_eq!(find_json["participants"][0]["user_id"], "WORKSTATION");

        // Verify Get (XML + JSONL)
        let get_xml = evs[3].to_xml("PACS_SRC");
        assert!(get_xml.contains("EventActionCode=\"R\""));
        assert!(get_xml.contains("EventOutcomeIndicator=\"0\""));
        assert!(get_xml.contains("csd-code=\"110103\""));
        assert!(get_xml.contains("UserID=\"VIEWER_AE\""));
        assert!(get_xml.contains("NetworkAccessPointID=\"10.20.30.40\""));
        assert!(get_xml.contains("ParticipantObjectID=\"1.2.840.200\""));
        let get_json: serde_json::Value =
            serde_json::from_str(&evs[3].to_json("PACS_SRC")).unwrap();
        assert_eq!(get_json["event_id"]["code"], "110103");
        assert_eq!(get_json["action"], "R");
        assert_eq!(get_json["objects"][0]["id"], "1.2.840.200");

        // Verify Move (XML + JSONL, including destination_ae)
        let move_xml = evs[4].to_xml("PACS_SRC");
        assert!(move_xml.contains("EventActionCode=\"R\""));
        assert!(move_xml.contains("EventOutcomeIndicator=\"4\""));
        assert!(move_xml.contains("csd-code=\"110103\""));
        assert!(move_xml.contains("UserID=\"ROUTER_AE\""));
        assert!(move_xml.contains("UserID=\"ARCHIVE_AE\""));
        assert!(move_xml.contains("ParticipantObjectID=\"1.2.840.300\""));
        let move_json: serde_json::Value =
            serde_json::from_str(&evs[4].to_json("PACS_SRC")).unwrap();
        assert_eq!(move_json["event_id"]["code"], "110103");
        assert_eq!(move_json["action"], "R");
        assert_eq!(move_json["outcome"], 4);
        assert_eq!(move_json["participants"][0]["user_id"], "ROUTER_AE");
        assert_eq!(move_json["participants"][2]["user_id"], "ARCHIVE_AE");
        assert_eq!(move_json["objects"][0]["id"], "1.2.840.300");
    }

    #[test]
    fn http_delete_routes_emit_atna_delete_action() {
        for (path, expected_id) in [
            ("/api/studies/1.2.3", "1.2.3"),
            ("/api/series/1.2.3.4", "1.2.3.4"),
            ("/api/instances/1.2.3.4.5", "1.2.3.4.5"),
            ("/dicom-web/studies/1.2.3", "1.2.3"),
            ("/dicom-web/studies/1.2.3/series/1.2.3.4", "1.2.3"),
            (
                "/dicom-web/studies/1.2.3/series/1.2.3.4/instances/1.2.3.4.5",
                "1.2.3",
            ),
        ] {
            let class = classify(&Method::DELETE, path)
                .unwrap_or_else(|| panic!("expected DELETE {path} to be classified"));
            assert_eq!(class.action, EventAction::Delete, "{path}");
            assert_eq!(class.class, RequestClass::InstancesAccessed, "{path}");

            let events = http_events(
                &HttpAuditInfo {
                    method: &Method::DELETE,
                    path,
                    query: None,
                    client: None,
                    status: 200,
                    principal: None,
                    auth_failure: None,
                },
                "PACS",
            );
            assert_eq!(events.len(), 1, "{path}");
            let xml = events[0].to_xml("PACS");
            assert!(xml.contains("EventActionCode=\"D\""), "{path}: {xml}");
            assert!(
                xml.contains(&format!("ParticipantObjectID=\"{expected_id}\"")),
                "{path}: {xml}"
            );
        }
    }
}
