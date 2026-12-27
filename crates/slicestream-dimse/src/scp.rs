//! C-STORE / C-ECHO / C-FIND / C-MOVE / C-GET service class provider.
//!
//! One tokio task per association. Command PDVs are reassembled by
//! [`PdvAssembler`]; incoming C-STORE data PDVs stream straight into a
//! [`TempBlob`] behind a Part-10 prefix, and outbound C-MOVE/C-GET datasets
//! stream from [`BlobStore`] in PDV chunks without buffering whole instances.

use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use dicom_dictionary_std::uids;
use dicom_object::InMemDicomObject;
use dicom_transfer_syntax_registry::entries::{
    EXPLICIT_VR_LITTLE_ENDIAN, IMPLICIT_VR_LITTLE_ENDIAN,
};
use dicom_transfer_syntax_registry::{TransferSyntaxIndex, TransferSyntaxRegistry};
use dicom_ul::Pdu;
use dicom_ul::association::server::{AccessControl, Negotiation};
use dicom_ul::association::{
    Association, AsyncAssociation, AsyncServerAssociation, ClientAssociationOptions,
    ServerAssociationOptions,
};
use dicom_ul::pdu::{
    AssociationRJServiceUserReason, PDataValue, PDataValueType, PresentationContextNegotiated,
    PresentationContextResultReason, RequestorRoles, UserIdentity,
};
use slicestream_store::{Expectations, IngestSource, Ingestor, TempBlob, write_part10_prefix};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, field, info, info_span, warn};

use crate::audit::{DimseAuditEvent, DimseAuditHook};
use crate::scu::{read_store_rsp, send_store_sub_op};
use crate::tls::{build_client_config, build_server_config, server_name_from_addr};
use crate::transfer::{
    failed_sop_dataset, max_pdv_payload, parse_retrieve_identifier, pdv_chunks,
    select_presentation_context,
};
use crate::{
    DimseRequest, PdvAssembler, PdvEvent, ScpConfig, SubOpCounts, echo_rsp, failure_rsp, find,
    find_rsp, get_rsp, move_rsp, parse_command, parse_store_rsp_status, store_rq, store_rsp,
};

/// How long in-flight associations may run after shutdown is requested.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(30);
/// Largest command set we reassemble.
const MAX_COMMAND_BYTES: usize = 64 * 1024;
/// Largest Q/R identifier dataset we reassemble.
const MAX_IDENTIFIER_BYTES: usize = 1024 * 1024;
/// Back-off after a failed `accept` (e.g. out of file descriptors).
const ACCEPT_BACKOFF: Duration = Duration::from_millis(100);

const STATUS_SUCCESS: u16 = 0x0000;
const STATUS_PENDING: u16 = 0xFF00;
const STATUS_CANCEL: u16 = 0xFE00;
const STATUS_SUBOPS_WARNING: u16 = 0xB000;
const STATUS_OUT_OF_RESOURCES: u16 = 0xA700;
const STATUS_UNABLE_TO_PERFORM_SUBOPS: u16 = 0xA702;
const STATUS_MOVE_DESTINATION_UNKNOWN: u16 = 0xA801;
const STATUS_CANNOT_UNDERSTAND: u16 = 0xC000;
const STATUS_UNRECOGNIZED_OPERATION: u16 = 0x0211;

type Options = ServerAssociationOptions<'static, PeerAllowList, QrNegotiation>;

/// Accept SCU/SCP role selection requested by peers (needed for C-GET sub-stores).
#[derive(Debug, Clone, Copy, Default)]
struct QrNegotiation;

impl Negotiation for QrNegotiation {
    fn negotiate_roles(
        &self,
        _sop_class_uid: &str,
        scu_role: bool,
        scp_role: bool,
    ) -> Option<RequestorRoles> {
        Some(RequestorRoles {
            scu: scu_role,
            scp: scp_role,
        })
    }
}

/// AE title checks: Called AE Title (optional) and a Calling AE allow-list.
#[derive(Debug, Clone)]
pub struct PeerAllowList {
    require_called_ae_title: bool,
    allowed_peers: Vec<String>,
}

impl AccessControl for PeerAllowList {
    fn check_access(
        &self,
        this_ae_title: &str,
        calling_ae_title: &str,
        called_ae_title: &str,
        _user_identity: Option<&UserIdentity>,
    ) -> Result<(), AssociationRJServiceUserReason> {
        if self.require_called_ae_title && called_ae_title.trim() != this_ae_title.trim() {
            return Err(AssociationRJServiceUserReason::CalledAETitleNotRecognized);
        }
        if !self.allowed_peers.is_empty()
            && !self
                .allowed_peers
                .iter()
                .any(|p| p.trim() == calling_ae_title.trim())
        {
            return Err(AssociationRJServiceUserReason::CallingAETitleNotRecognized);
        }
        Ok(())
    }
}

/// A bound, not yet running, storage SCP.
pub struct StoreScp {
    cfg: ScpConfig,
    ingestor: Arc<Ingestor>,
    listener: TcpListener,
    local_addr: SocketAddr,
    active: Arc<AtomicUsize>,
    audit_hook: Option<DimseAuditHook>,
    tls_server_config: Option<Arc<rustls::ServerConfig>>,
}

impl StoreScp {
    pub async fn bind(cfg: ScpConfig, ingestor: Arc<Ingestor>) -> io::Result<StoreScp> {
        cfg.validate()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        let tls_server_config = if cfg.tls.enabled {
            Some(
                build_server_config(&cfg.tls)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?,
            )
        } else {
            None
        };
        let listener = TcpListener::bind(cfg.addr).await?;
        let local_addr = listener.local_addr()?;
        Ok(StoreScp {
            cfg,
            ingestor,
            listener,
            local_addr,
            active: Arc::new(AtomicUsize::new(0)),
            audit_hook: None,
            tls_server_config,
        })
    }

    /// Attach a callback invoked with a [`DimseAuditEvent`] for every
    /// completed C-STORE, C-FIND, C-GET, and C-MOVE request.
    pub fn with_audit_hook(mut self, hook: DimseAuditHook) -> Self {
        self.audit_hook = Some(hook);
        self
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Live count of open associations. Clone the handle before [`run`](Self::run)
    /// consumes the SCP.
    pub fn active_associations(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.active)
    }

    /// Accept associations until `shutdown` is cancelled, then let in-flight
    /// associations finish for up to 30 s before aborting them.
    pub async fn run(self, shutdown: CancellationToken) -> io::Result<()> {
        let cfg = Arc::new(self.cfg);
        let tls_enabled = self.tls_server_config.is_some();
        let options = Arc::new(build_options(&cfg, self.tls_server_config));
        let timeouts = Timeouts {
            handshake: Duration::from_secs(cfg.handshake_timeout_secs),
            idle: Duration::from_secs(cfg.idle_timeout_secs),
        };
        let permits = Arc::new(Semaphore::new(cfg.max_associations));
        let mut tasks = JoinSet::new();
        info!(
            addr = %self.local_addr,
            ae_title = %cfg.ae_title,
            tls = tls_enabled,
            "DIMSE SCP listening"
        );

        loop {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => break,
                Some(res) = tasks.join_next(), if !tasks.is_empty() => log_join(res),
                accepted = self.listener.accept() => match accepted {
                    Ok((stream, peer)) => {
                        let Ok(permit) = Arc::clone(&permits).try_acquire_owned() else {
                            warn!(%peer, max = cfg.max_associations,
                                "association limit reached; dropping connection");
                            drop(stream);
                            continue;
                        };
                        tasks.spawn(serve(
                            stream,
                            peer,
                            tls_enabled,
                            Arc::clone(&cfg),
                            Arc::clone(&options),
                            timeouts,
                            Arc::clone(&self.ingestor),
                            self.audit_hook.clone(),
                            (ActiveGuard::new(&self.active), permit),
                        ));
                    }
                    Err(e) => {
                        warn!(error = %e, "accept failed");
                        tokio::time::sleep(ACCEPT_BACKOFF).await;
                    }
                },
            }
        }

        drop(self.listener);
        if !tasks.is_empty() {
            info!(in_flight = tasks.len(), "DIMSE SCP draining associations");
        }
        let drain = async {
            while let Some(res) = tasks.join_next().await {
                log_join(res);
            }
        };
        if tokio::time::timeout(SHUTDOWN_GRACE, drain).await.is_err() {
            warn!(
                remaining = tasks.len(),
                "shutdown grace expired; aborting associations"
            );
            tasks.abort_all();
            while tasks.join_next().await.is_some() {}
        }
        info!("DIMSE SCP stopped");
        Ok(())
    }
}

fn log_join(res: Result<(), tokio::task::JoinError>) {
    if let Err(e) = res
        && e.is_panic()
    {
        warn!(error = %e, "association task panicked");
    }
}

fn build_options(cfg: &ScpConfig, tls: Option<Arc<rustls::ServerConfig>>) -> Options {
    let mut opts = ServerAssociationOptions::new()
        .ae_title(cfg.ae_title.clone())
        .ae_access_control(PeerAllowList {
            require_called_ae_title: cfg.require_called_ae_title,
            allowed_peers: cfg.allowed_peers.clone(),
        })
        .with_negotiation(QrNegotiation)
        .promiscuous(true)
        .with_abstract_syntax(uids::VERIFICATION)
        .with_abstract_syntax(uids::PATIENT_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND)
        .with_abstract_syntax(uids::PATIENT_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_MOVE)
        .with_abstract_syntax(uids::PATIENT_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_GET)
        .with_abstract_syntax(uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND)
        .with_abstract_syntax(uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_MOVE)
        .with_abstract_syntax(uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_GET)
        .max_pdu_length(cfg.max_pdu_length)
        .read_timeout(Duration::from_secs(cfg.read_timeout_secs))
        .write_timeout(Duration::from_secs(cfg.write_timeout_secs));
    if let Some(tls_cfg) = tls {
        opts = opts.tls_config(tls_cfg);
    }
    for ts in TransferSyntaxRegistry.iter() {
        opts = opts.with_transfer_syntax(ts.uid());
    }
    opts
}

/// Association-level timeouts (see [`ScpConfig`]).
#[derive(Debug, Clone, Copy)]
struct Timeouts {
    handshake: Duration,
    idle: Duration,
}

/// Counts one open association; decrements on drop, so aborts and panics
/// are covered too.
struct ActiveGuard(Arc<AtomicUsize>);

impl ActiveGuard {
    fn new(counter: &Arc<AtomicUsize>) -> Self {
        counter.fetch_add(1, Ordering::SeqCst);
        ActiveGuard(Arc::clone(counter))
    }
}

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[allow(clippy::too_many_arguments)]
async fn serve(
    stream: TcpStream,
    peer: SocketAddr,
    tls_enabled: bool,
    cfg: Arc<ScpConfig>,
    options: Arc<Options>,
    timeouts: Timeouts,
    ingestor: Arc<Ingestor>,
    audit_hook: Option<DimseAuditHook>,
    _guards: (ActiveGuard, OwnedSemaphorePermit),
) {
    let span = info_span!(
        "association",
        %peer,
        calling_ae = field::Empty,
        called_ae = field::Empty
    );
    async move {
        // The permit is already held, so bound the whole handshake: a silent
        // connection must not keep its slot for longer than this.
        if tls_enabled {
            let assoc =
                match tokio::time::timeout(timeouts.handshake, options.establish_tls_async(stream))
                    .await
                {
                    Ok(Ok(a)) => a,
                    Ok(Err(e)) => {
                        info!(error = %e, "TLS association not established");
                        return;
                    }
                    Err(_) => {
                        info!("TLS handshake timed out; dropping connection");
                        return;
                    }
                };
            run_established(assoc, peer, cfg, timeouts, ingestor, audit_hook).await;
        } else {
            let assoc =
                match tokio::time::timeout(timeouts.handshake, options.establish_async(stream))
                    .await
                {
                    Ok(Ok(a)) => a,
                    Ok(Err(e)) => {
                        info!(error = %e, "association not established");
                        return;
                    }
                    Err(_) => {
                        info!("handshake timed out; dropping connection");
                        return;
                    }
                };
            run_established(assoc, peer, cfg, timeouts, ingestor, audit_hook).await;
        }
    }
    .instrument(span)
    .await
}

async fn run_established<S>(
    assoc: AsyncServerAssociation<S>,
    peer: SocketAddr,
    cfg: Arc<ScpConfig>,
    timeouts: Timeouts,
    ingestor: Arc<Ingestor>,
    audit_hook: Option<DimseAuditHook>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let calling_ae = assoc.peer_ae_title().trim().to_owned();
    let called_ae = assoc.called_ae_title().trim().to_owned();
    let peer_max_pdu = assoc.requestor_max_pdu_length();
    let span = tracing::Span::current();
    span.record("calling_ae", calling_ae.as_str());
    span.record("called_ae", called_ae.as_str());
    info!("association established");
    let session = Session {
        cfg,
        ingestor,
        contexts: assoc.presentation_contexts().to_vec(),
        peer,
        peer_max_pdu,
        calling_ae,
        called_ae,
        audit_hook,
        assembler: PdvAssembler::new(MAX_COMMAND_BYTES),
        state: State::Idle,
        idle_timeout: timeouts.idle,
        commands: 0,
    };
    session.run(assoc).await;
}

enum QrOp {
    Find {
        message_id: u16,
        sop_class_uid: String,
    },
    Move {
        message_id: u16,
        sop_class_uid: String,
        move_destination: String,
    },
    Get {
        message_id: u16,
        sop_class_uid: String,
    },
}

enum PdAction {
    None,
    Send(u8, Vec<u8>),
    RunQr { pc_id: u8, op: QrOp, ident: Vec<u8> },
}

/// Per-association DIMSE state.
enum State {
    Idle,
    /// Spooling the data set of a C-STORE.
    Receiving {
        pc_id: u8,
        temp: Box<TempBlob>,
        req: StoreRequest,
    },
    /// Collecting the identifier dataset of a C-FIND, C-MOVE, or C-GET.
    ReceivingIdentifier {
        pc_id: u8,
        buf: Vec<u8>,
        op: QrOp,
    },
    /// Reading and dropping a data set; `response` goes out after the last PDV.
    Discarding {
        pc_id: u8,
        response: Vec<u8>,
    },
}

struct StoreRequest {
    message_id: u16,
    sop_class_uid: String,
    sop_instance_uid: String,
}

impl StoreRequest {
    fn response(&self, status: u16) -> Vec<u8> {
        store_rsp(
            self.message_id,
            &self.sop_class_uid,
            &self.sop_instance_uid,
            status,
        )
    }
}

/// The peer broke the DIMSE protocol; the association is aborted.
struct Violation(&'static str);

struct Session {
    cfg: Arc<ScpConfig>,
    ingestor: Arc<Ingestor>,
    contexts: Vec<PresentationContextNegotiated>,
    peer: SocketAddr,
    peer_max_pdu: u32,
    calling_ae: String,
    called_ae: String,
    audit_hook: Option<DimseAuditHook>,
    assembler: PdvAssembler,
    state: State,
    /// Abort when no DIMSE command arrives for this long while idle.
    idle_timeout: Duration,
    /// Complete command sets received so far.
    commands: u64,
}

enum SessionErr {
    Io(String),
    Violation(&'static str),
}

impl Session {
    fn emit_audit(&self, event: DimseAuditEvent) {
        if let Some(hook) = &self.audit_hook {
            hook(event);
        }
    }

    async fn run<S>(mut self, mut assoc: AsyncServerAssociation<S>)
    where
        S: AsyncRead + AsyncWrite + Unpin + Send,
    {
        // The idle clock runs only between operations (state `Idle`, which
        // includes a partially received command). While a data set is being
        // received, the per-PDU read timeout applies instead.
        let mut idle_deadline = Instant::now() + self.idle_timeout;
        loop {
            let received = if matches!(self.state, State::Idle) {
                match tokio::time::timeout_at(idle_deadline, assoc.receive()).await {
                    Ok(r) => r,
                    Err(_) => {
                        warn!(
                            idle_timeout_secs = self.idle_timeout.as_secs(),
                            "no DIMSE command within the idle timeout; aborting association"
                        );
                        let _ = assoc.abort().await;
                        return;
                    }
                }
            } else {
                assoc.receive().await
            };
            let pdu = match received {
                Ok(pdu) => pdu,
                Err(e) => {
                    // Peer disconnect or timeout; any TempBlob is dropped.
                    info!(error = %e, "association ended");
                    return;
                }
            };
            let commands_before = self.commands;
            let was_idle = matches!(self.state, State::Idle);
            match pdu {
                Pdu::PData { data } => {
                    for pdv in data {
                        match self.on_pdv(pdv).await {
                            Ok(PdAction::None) => {}
                            Ok(PdAction::Send(pc_id, bytes)) => {
                                if let Err(e) = assoc.send(&command_pdu(pc_id, bytes)).await {
                                    info!(error = %e, "failed to send response");
                                    return;
                                }
                            }
                            Ok(PdAction::RunQr { pc_id, op, ident }) => {
                                match self.run_qr(&mut assoc, pc_id, op, &ident).await {
                                    Ok(()) => {}
                                    Err(SessionErr::Violation(reason)) => {
                                        warn!(reason, "protocol violation; aborting association");
                                        let _ = assoc.abort().await;
                                        return;
                                    }
                                    Err(SessionErr::Io(e)) => {
                                        info!(error = %e, "Q/R operation ended");
                                        return;
                                    }
                                }
                            }
                            Err(Violation(reason)) => {
                                warn!(reason, "protocol violation; aborting association");
                                let _ = assoc.abort().await;
                                return;
                            }
                        }
                    }
                    // Restart the idle clock after any DIMSE activity: a
                    // complete command, or a PDU of an operation in progress
                    // (including the one that finished it).
                    if !was_idle
                        || self.commands != commands_before
                        || !matches!(self.state, State::Idle)
                    {
                        idle_deadline = Instant::now() + self.idle_timeout;
                    }
                }
                Pdu::ReleaseRQ => {
                    if !matches!(self.state, State::Idle) {
                        warn!("release requested mid-instance; discarding it");
                    }
                    let _ = assoc.send(&Pdu::ReleaseRP).await;
                    info!("association released");
                    return;
                }
                Pdu::AbortRQ { source } => {
                    info!(?source, "association aborted by peer");
                    return;
                }
                other => {
                    warn!(pdu = ?pdu_kind(&other), "unexpected PDU; aborting association");
                    let _ = assoc.abort().await;
                    return;
                }
            }
        }
    }

    /// Handle one PDV; returns an action to perform.
    async fn on_pdv(&mut self, pdv: PDataValue) -> Result<PdAction, Violation> {
        let idle = matches!(self.state, State::Idle);
        match pdv.value_type {
            PDataValueType::Command if !idle => {
                return Err(Violation("command PDV while a data set is pending"));
            }
            // Covers data before any command and data while a command is
            // still being reassembled (the assembler passes data through).
            PDataValueType::Data if idle => {
                return Err(Violation("data PDV without a preceding command"));
            }
            _ => {}
        }
        let event = match self.assembler.push(pdv) {
            Ok(Some(ev)) => ev,
            Ok(None) => return Ok(PdAction::None),
            Err(e) => {
                warn!(error = %e, "bad command PDV");
                return Err(Violation("malformed command fragments"));
            }
        };
        match event {
            PdvEvent::Command { pc_id, bytes } => {
                self.commands += 1;
                self.on_command(pc_id, &bytes).await
            }
            PdvEvent::Data { pc_id, chunk, last } => self.on_data(pc_id, &chunk, last).await,
        }
    }

    async fn on_command(&mut self, pc_id: u8, bytes: &[u8]) -> Result<PdAction, Violation> {
        let ts = self.accepted_ts(pc_id).ok_or(Violation(
            "command on a presentation context that was not accepted",
        ))?;
        let req = parse_command(bytes).map_err(|e| {
            warn!(error = %e, "unparseable command set");
            Violation("unparseable command set")
        })?;
        match req {
            DimseRequest::Echo {
                message_id,
                sop_class_uid,
            } => {
                debug!(message_id, "C-ECHO");
                Ok(PdAction::Send(pc_id, echo_rsp(message_id, &sop_class_uid)))
            }
            DimseRequest::Store {
                message_id,
                sop_class_uid,
                sop_instance_uid,
                has_dataset,
            } => {
                let req = StoreRequest {
                    message_id,
                    sop_class_uid,
                    sop_instance_uid,
                };
                debug!(message_id, sop_instance_uid = %req.sop_instance_uid, "C-STORE");
                if !has_dataset {
                    self.emit_audit(DimseAuditEvent::Store {
                        calling_ae: self.calling_ae.clone(),
                        peer_addr: Some(self.peer),
                        study_uid: None,
                        sop_uid: Some(req.sop_instance_uid.clone()),
                        status: STATUS_CANNOT_UNDERSTAND,
                        success: false,
                    });
                    return Ok(PdAction::Send(
                        pc_id,
                        req.response(STATUS_CANNOT_UNDERSTAND),
                    ));
                }
                let ts = ts.to_owned();
                self.state = match self.start_spool(&req, &ts).await {
                    Ok(temp) => State::Receiving {
                        pc_id,
                        temp: Box::new(temp),
                        req,
                    },
                    Err(status) => {
                        self.emit_audit(DimseAuditEvent::Store {
                            calling_ae: self.calling_ae.clone(),
                            peer_addr: Some(self.peer),
                            study_uid: None,
                            sop_uid: Some(req.sop_instance_uid.clone()),
                            status,
                            success: false,
                        });
                        State::Discarding {
                            pc_id,
                            response: req.response(status),
                        }
                    }
                };
                Ok(PdAction::None)
            }
            DimseRequest::Find {
                message_id,
                sop_class_uid,
                has_dataset,
            } => {
                debug!(message_id, sop_class_uid = %sop_class_uid, "C-FIND");
                if !self.cfg.query_retrieve_enabled {
                    self.emit_audit(DimseAuditEvent::Find {
                        calling_ae: self.calling_ae.clone(),
                        peer_addr: Some(self.peer),
                        query_level: "UNKNOWN".to_owned(),
                        matches: 0,
                        success: false,
                    });
                    let rsp = failure_rsp(
                        0x0020,
                        message_id,
                        Some(&sop_class_uid),
                        STATUS_UNRECOGNIZED_OPERATION,
                    );
                    return self.finish_or_discard(pc_id, has_dataset, rsp);
                }
                if !has_dataset {
                    self.emit_audit(DimseAuditEvent::Find {
                        calling_ae: self.calling_ae.clone(),
                        peer_addr: Some(self.peer),
                        query_level: "UNKNOWN".to_owned(),
                        matches: 0,
                        success: false,
                    });
                    return Ok(PdAction::Send(
                        pc_id,
                        find_rsp(message_id, &sop_class_uid, STATUS_CANNOT_UNDERSTAND, false),
                    ));
                }
                self.state = State::ReceivingIdentifier {
                    pc_id,
                    buf: Vec::new(),
                    op: QrOp::Find {
                        message_id,
                        sop_class_uid,
                    },
                };
                Ok(PdAction::None)
            }
            DimseRequest::Move {
                message_id,
                sop_class_uid,
                move_destination,
                has_dataset,
            } => {
                debug!(
                    message_id,
                    sop_class_uid = %sop_class_uid,
                    move_destination = %move_destination,
                    "C-MOVE"
                );
                if !self.cfg.query_retrieve_enabled {
                    self.emit_audit(DimseAuditEvent::Move {
                        calling_ae: self.calling_ae.clone(),
                        peer_addr: Some(self.peer),
                        destination_ae: move_destination,
                        study_uid: None,
                        completed: 0,
                        failed: 0,
                        success: false,
                    });
                    let rsp = failure_rsp(
                        0x0021,
                        message_id,
                        Some(&sop_class_uid),
                        STATUS_UNRECOGNIZED_OPERATION,
                    );
                    return self.finish_or_discard(pc_id, has_dataset, rsp);
                }
                if !has_dataset {
                    self.emit_audit(DimseAuditEvent::Move {
                        calling_ae: self.calling_ae.clone(),
                        peer_addr: Some(self.peer),
                        destination_ae: move_destination,
                        study_uid: None,
                        completed: 0,
                        failed: 0,
                        success: false,
                    });
                    return Ok(PdAction::Send(
                        pc_id,
                        move_rsp(
                            message_id,
                            &sop_class_uid,
                            STATUS_CANNOT_UNDERSTAND,
                            None,
                            false,
                        ),
                    ));
                }
                self.state = State::ReceivingIdentifier {
                    pc_id,
                    buf: Vec::new(),
                    op: QrOp::Move {
                        message_id,
                        sop_class_uid,
                        move_destination,
                    },
                };
                Ok(PdAction::None)
            }
            DimseRequest::Get {
                message_id,
                sop_class_uid,
                has_dataset,
            } => {
                debug!(message_id, sop_class_uid = %sop_class_uid, "C-GET");
                if !self.cfg.query_retrieve_enabled {
                    self.emit_audit(DimseAuditEvent::Get {
                        calling_ae: self.calling_ae.clone(),
                        peer_addr: Some(self.peer),
                        study_uid: None,
                        completed: 0,
                        failed: 0,
                        success: false,
                    });
                    let rsp = failure_rsp(
                        0x0010,
                        message_id,
                        Some(&sop_class_uid),
                        STATUS_UNRECOGNIZED_OPERATION,
                    );
                    return self.finish_or_discard(pc_id, has_dataset, rsp);
                }
                if !has_dataset {
                    self.emit_audit(DimseAuditEvent::Get {
                        calling_ae: self.calling_ae.clone(),
                        peer_addr: Some(self.peer),
                        study_uid: None,
                        completed: 0,
                        failed: 0,
                        success: false,
                    });
                    return Ok(PdAction::Send(
                        pc_id,
                        get_rsp(
                            message_id,
                            &sop_class_uid,
                            STATUS_CANNOT_UNDERSTAND,
                            None,
                            false,
                        ),
                    ));
                }
                self.state = State::ReceivingIdentifier {
                    pc_id,
                    buf: Vec::new(),
                    op: QrOp::Get {
                        message_id,
                        sop_class_uid,
                    },
                };
                Ok(PdAction::None)
            }
            DimseRequest::Cancel {
                message_id_being_responded_to,
            } => {
                debug!(message_id_being_responded_to, "ignoring idle C-CANCEL-RQ");
                Ok(PdAction::None)
            }
            DimseRequest::Other {
                command_field,
                message_id,
                sop_class_uid,
                has_dataset,
            } => {
                info!(command_field, message_id, "unsupported DIMSE command");
                let response = failure_rsp(
                    command_field,
                    message_id,
                    sop_class_uid.as_deref(),
                    STATUS_UNRECOGNIZED_OPERATION,
                );
                self.finish_or_discard(pc_id, has_dataset, response)
            }
        }
    }

    fn finish_or_discard(
        &mut self,
        pc_id: u8,
        has_dataset: bool,
        response: Vec<u8>,
    ) -> Result<PdAction, Violation> {
        if has_dataset {
            self.state = State::Discarding { pc_id, response };
            Ok(PdAction::None)
        } else {
            Ok(PdAction::Send(pc_id, response))
        }
    }

    /// Open a spool file and write the Part-10 prefix. On error returns the
    /// C-STORE status to answer with once the data set has been drained.
    async fn start_spool(&self, req: &StoreRequest, ts: &str) -> Result<TempBlob, u16> {
        let mut temp = self.ingestor.create_temp().map_err(|e| {
            warn!(error = %e, "cannot create spool file");
            STATUS_OUT_OF_RESOURCES
        })?;
        write_part10_prefix(
            &mut temp,
            &req.sop_class_uid,
            &req.sop_instance_uid,
            ts,
            Some(&self.calling_ae),
        )
        .await
        .map_err(|e| {
            warn!(error = %e, "cannot write Part-10 prefix");
            STATUS_OUT_OF_RESOURCES
        })?;
        Ok(temp)
    }

    async fn on_data(
        &mut self,
        pc_id: u8,
        chunk: &[u8],
        last: bool,
    ) -> Result<PdAction, Violation> {
        let expected = match &self.state {
            State::Receiving { pc_id, .. }
            | State::ReceivingIdentifier { pc_id, .. }
            | State::Discarding { pc_id, .. } => *pc_id,
            State::Idle => unreachable!("checked in on_pdv"),
        };
        if pc_id != expected {
            return Err(Violation("data PDV on a different presentation context"));
        }

        let mut audit_event = None;
        match &mut self.state {
            State::Receiving { temp, req, .. } => {
                if let Err(e) = temp.write_chunk(chunk).await {
                    warn!(error = %e, sop_instance_uid = %req.sop_instance_uid, "spooling failed; discarding instance");
                    audit_event = Some(DimseAuditEvent::Store {
                        calling_ae: self.calling_ae.clone(),
                        peer_addr: Some(self.peer),
                        study_uid: None,
                        sop_uid: Some(req.sop_instance_uid.clone()),
                        status: STATUS_OUT_OF_RESOURCES,
                        success: false,
                    });
                    let response = req.response(STATUS_OUT_OF_RESOURCES);
                    // Dropping the TempBlob removes its file.
                    self.state = State::Discarding { pc_id, response };
                }
            }
            State::ReceivingIdentifier { buf, op, .. } => {
                if buf.len().saturating_add(chunk.len()) > MAX_IDENTIFIER_BYTES {
                    warn!("Q/R identifier exceeds maximum size; discarding");
                    let (response, ev) = match op {
                        QrOp::Find {
                            message_id,
                            sop_class_uid,
                        } => (
                            find_rsp(*message_id, sop_class_uid, STATUS_OUT_OF_RESOURCES, false),
                            DimseAuditEvent::Find {
                                calling_ae: self.calling_ae.clone(),
                                peer_addr: Some(self.peer),
                                query_level: "UNKNOWN".to_owned(),
                                matches: 0,
                                success: false,
                            },
                        ),
                        QrOp::Move {
                            message_id,
                            sop_class_uid,
                            move_destination,
                        } => (
                            move_rsp(
                                *message_id,
                                sop_class_uid,
                                STATUS_OUT_OF_RESOURCES,
                                None,
                                false,
                            ),
                            DimseAuditEvent::Move {
                                calling_ae: self.calling_ae.clone(),
                                peer_addr: Some(self.peer),
                                destination_ae: move_destination.clone(),
                                study_uid: None,
                                completed: 0,
                                failed: 0,
                                success: false,
                            },
                        ),
                        QrOp::Get {
                            message_id,
                            sop_class_uid,
                        } => (
                            get_rsp(
                                *message_id,
                                sop_class_uid,
                                STATUS_OUT_OF_RESOURCES,
                                None,
                                false,
                            ),
                            DimseAuditEvent::Get {
                                calling_ae: self.calling_ae.clone(),
                                peer_addr: Some(self.peer),
                                study_uid: None,
                                completed: 0,
                                failed: 0,
                                success: false,
                            },
                        ),
                    };
                    audit_event = Some(ev);
                    self.state = State::Discarding { pc_id, response };
                } else {
                    buf.extend_from_slice(chunk);
                }
            }
            State::Discarding { .. } => {}
            State::Idle => unreachable!("checked above"),
        }
        if let Some(ev) = audit_event {
            self.emit_audit(ev);
        }

        if !last {
            return Ok(PdAction::None);
        }
        match std::mem::replace(&mut self.state, State::Idle) {
            State::Receiving { temp, req, .. } => {
                let status = self.finish_store(*temp, &req).await;
                Ok(PdAction::Send(pc_id, req.response(status)))
            }
            State::ReceivingIdentifier { buf, op, .. } => Ok(PdAction::RunQr {
                pc_id,
                op,
                ident: buf,
            }),
            State::Discarding { response, .. } => Ok(PdAction::Send(pc_id, response)),
            State::Idle => unreachable!("state was not idle above"),
        }
    }

    async fn run_qr<S>(
        &mut self,
        assoc: &mut AsyncServerAssociation<S>,
        pc_id: u8,
        op: QrOp,
        ident_bytes: &[u8],
    ) -> Result<(), SessionErr>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send,
    {
        match op {
            QrOp::Find {
                message_id,
                sop_class_uid,
            } => {
                self.handle_find(assoc, pc_id, message_id, &sop_class_uid, ident_bytes)
                    .await
            }
            QrOp::Move {
                message_id,
                sop_class_uid,
                move_destination,
            } => {
                self.handle_move(
                    assoc,
                    pc_id,
                    message_id,
                    &sop_class_uid,
                    &move_destination,
                    ident_bytes,
                )
                .await
            }
            QrOp::Get {
                message_id,
                sop_class_uid,
            } => {
                self.handle_get(assoc, pc_id, message_id, &sop_class_uid, ident_bytes)
                    .await
            }
        }
    }

    fn decode_dataset(&self, pc_id: u8, bytes: &[u8]) -> Result<InMemDicomObject, u16> {
        let ts_uid = self.accepted_ts(pc_id).ok_or(STATUS_CANNOT_UNDERSTAND)?;
        let ts = TransferSyntaxRegistry
            .get(ts_uid)
            .ok_or(STATUS_CANNOT_UNDERSTAND)?;
        InMemDicomObject::read_dataset_with_ts(bytes, ts).map_err(|_| STATUS_CANNOT_UNDERSTAND)
    }

    fn encode_dataset(&self, pc_id: u8, obj: &InMemDicomObject) -> Result<Vec<u8>, SessionErr> {
        let ts_uid = self
            .accepted_ts(pc_id)
            .ok_or(SessionErr::Violation("unaccepted presentation context"))?;
        let ts = TransferSyntaxRegistry
            .get(ts_uid)
            .ok_or_else(|| SessionErr::Io(format!("unknown transfer syntax {ts_uid}")))?;
        let mut buf = Vec::new();
        obj.write_dataset_with_ts(&mut buf, ts)
            .map_err(|e| SessionErr::Io(format!("encode response dataset: {e}")))?;
        Ok(buf)
    }

    async fn handle_find<S>(
        &mut self,
        assoc: &mut AsyncServerAssociation<S>,
        pc_id: u8,
        message_id: u16,
        sop_class_uid: &str,
        ident_bytes: &[u8],
    ) -> Result<(), SessionErr>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send,
    {
        let ident = match self.decode_dataset(pc_id, ident_bytes) {
            Ok(obj) => obj,
            Err(status) => {
                self.emit_audit(DimseAuditEvent::Find {
                    calling_ae: self.calling_ae.clone(),
                    peer_addr: Some(self.peer),
                    query_level: "UNKNOWN".to_owned(),
                    matches: 0,
                    success: false,
                });
                return send_cmd(
                    assoc,
                    pc_id,
                    find_rsp(message_id, sop_class_uid, status, false),
                )
                .await;
            }
        };
        let plan = match find::parse_find_identifier(sop_class_uid, &ident) {
            Ok(p) => p,
            Err(status) => {
                self.emit_audit(DimseAuditEvent::Find {
                    calling_ae: self.calling_ae.clone(),
                    peer_addr: Some(self.peer),
                    query_level: "UNKNOWN".to_owned(),
                    matches: 0,
                    success: false,
                });
                return send_cmd(
                    assoc,
                    pc_id,
                    find_rsp(message_id, sop_class_uid, status, false),
                )
                .await;
            }
        };
        let query_level = match &plan {
            find::FindPlan::Patient { .. } => "PATIENT",
            find::FindPlan::Qido { level_str, .. } => level_str,
        };
        let index = self.ingestor.index();
        let retrieve_ae = &self.cfg.ae_title;
        let matches: Vec<InMemDicomObject> = match plan {
            find::FindPlan::Patient {
                patient_id,
                patient_name,
                requested,
            } => match index
                .find_patients(
                    patient_id.as_ref(),
                    patient_name.as_ref(),
                    self.cfg.max_find_results,
                )
                .await
            {
                Ok(rows) => rows
                    .iter()
                    .map(|r| find::build_patient_match(r, &requested, retrieve_ae))
                    .collect(),
                Err(e) => {
                    warn!(error = %e, "C-FIND patient query failed");
                    self.emit_audit(DimseAuditEvent::Find {
                        calling_ae: self.calling_ae.clone(),
                        peer_addr: Some(self.peer),
                        query_level: query_level.to_owned(),
                        matches: 0,
                        success: false,
                    });
                    return send_cmd(
                        assoc,
                        pc_id,
                        find_rsp(message_id, sop_class_uid, STATUS_OUT_OF_RESOURCES, false),
                    )
                    .await;
                }
            },
            find::FindPlan::Qido {
                query,
                level_str,
                requested,
            } => match index.qido(&query, self.cfg.max_find_results).await {
                Ok(page) => page
                    .rows
                    .iter()
                    .map(|r| find::build_qido_match(r, level_str, &requested, retrieve_ae))
                    .collect(),
                Err(e) => {
                    warn!(error = %e, "C-FIND query failed");
                    self.emit_audit(DimseAuditEvent::Find {
                        calling_ae: self.calling_ae.clone(),
                        peer_addr: Some(self.peer),
                        query_level: query_level.to_owned(),
                        matches: 0,
                        success: false,
                    });
                    return send_cmd(
                        assoc,
                        pc_id,
                        find_rsp(message_id, sop_class_uid, STATUS_OUT_OF_RESOURCES, false),
                    )
                    .await;
                }
            },
        };

        let max_payload = max_pdv_payload(self.peer_max_pdu);
        let mut sent = 0usize;
        for obj in &matches {
            if self.poll_cancel(assoc, message_id).await? {
                self.emit_audit(DimseAuditEvent::Find {
                    calling_ae: self.calling_ae.clone(),
                    peer_addr: Some(self.peer),
                    query_level: query_level.to_owned(),
                    matches: sent,
                    success: false,
                });
                return send_cmd(
                    assoc,
                    pc_id,
                    find_rsp(message_id, sop_class_uid, STATUS_CANCEL, false),
                )
                .await;
            }
            let payload = self.encode_dataset(pc_id, obj)?;
            send_cmd(
                assoc,
                pc_id,
                find_rsp(message_id, sop_class_uid, STATUS_PENDING, true),
            )
            .await?;
            send_pdv_chunks(assoc, pc_id, PDataValueType::Data, &payload, max_payload).await?;
            sent += 1;
        }
        self.emit_audit(DimseAuditEvent::Find {
            calling_ae: self.calling_ae.clone(),
            peer_addr: Some(self.peer),
            query_level: query_level.to_owned(),
            matches: sent,
            success: true,
        });
        send_cmd(
            assoc,
            pc_id,
            find_rsp(message_id, sop_class_uid, STATUS_SUCCESS, false),
        )
        .await
    }

    async fn handle_move<S>(
        &mut self,
        assoc: &mut AsyncServerAssociation<S>,
        pc_id: u8,
        message_id: u16,
        sop_class_uid: &str,
        move_destination: &str,
        ident_bytes: &[u8],
    ) -> Result<(), SessionErr>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send,
    {
        let Some(dest) = self.cfg.move_destination(move_destination).cloned() else {
            warn!(move_destination, "unknown C-MOVE destination");
            self.emit_audit(DimseAuditEvent::Move {
                calling_ae: self.calling_ae.clone(),
                peer_addr: Some(self.peer),
                destination_ae: move_destination.to_owned(),
                study_uid: None,
                completed: 0,
                failed: 0,
                success: false,
            });
            return send_cmd(
                assoc,
                pc_id,
                move_rsp(
                    message_id,
                    sop_class_uid,
                    STATUS_MOVE_DESTINATION_UNKNOWN,
                    None,
                    false,
                ),
            )
            .await;
        };
        let ident = match self.decode_dataset(pc_id, ident_bytes) {
            Ok(obj) => obj,
            Err(status) => {
                self.emit_audit(DimseAuditEvent::Move {
                    calling_ae: self.calling_ae.clone(),
                    peer_addr: Some(self.peer),
                    destination_ae: dest.ae_title.clone(),
                    study_uid: None,
                    completed: 0,
                    failed: 0,
                    success: false,
                });
                return send_cmd(
                    assoc,
                    pc_id,
                    move_rsp(message_id, sop_class_uid, status, None, false),
                )
                .await;
            }
        };
        let filter = match parse_retrieve_identifier(sop_class_uid, &ident) {
            Ok(f) => f,
            Err(status) => {
                self.emit_audit(DimseAuditEvent::Move {
                    calling_ae: self.calling_ae.clone(),
                    peer_addr: Some(self.peer),
                    destination_ae: dest.ae_title.clone(),
                    study_uid: None,
                    completed: 0,
                    failed: 0,
                    success: false,
                });
                return send_cmd(
                    assoc,
                    pc_id,
                    move_rsp(message_id, sop_class_uid, status, None, false),
                )
                .await;
            }
        };
        let study_uid = filter.study_uids.first().cloned();
        let instances = match self.ingestor.index().retrieve_instances(&filter).await {
            Ok(list) => list,
            Err(e) => {
                warn!(error = %e, "C-MOVE retrieve query failed");
                self.emit_audit(DimseAuditEvent::Move {
                    calling_ae: self.calling_ae.clone(),
                    peer_addr: Some(self.peer),
                    destination_ae: dest.ae_title.clone(),
                    study_uid,
                    completed: 0,
                    failed: 0,
                    success: false,
                });
                return send_cmd(
                    assoc,
                    pc_id,
                    move_rsp(
                        message_id,
                        sop_class_uid,
                        STATUS_OUT_OF_RESOURCES,
                        None,
                        false,
                    ),
                )
                .await;
            }
        };
        if instances.is_empty() {
            self.emit_audit(DimseAuditEvent::Move {
                calling_ae: self.calling_ae.clone(),
                peer_addr: Some(self.peer),
                destination_ae: dest.ae_title.clone(),
                study_uid,
                completed: 0,
                failed: 0,
                success: true,
            });
            return send_cmd(
                assoc,
                pc_id,
                move_rsp(
                    message_id,
                    sop_class_uid,
                    STATUS_SUCCESS,
                    Some(SubOpCounts::default()),
                    false,
                ),
            )
            .await;
        }

        let mut by_sop: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for inst in &instances {
            let list = by_sop.entry(inst.sop_class_uid.clone()).or_default();
            if !list.iter().any(|t| t == &inst.transfer_syntax) {
                list.push(inst.transfer_syntax.clone());
            }
        }
        let mut client_opts = ClientAssociationOptions::new()
            .calling_ae_title(self.cfg.ae_title.clone())
            .called_ae_title(dest.ae_title.clone())
            .max_pdu_length(self.cfg.max_pdu_length)
            .read_timeout(Duration::from_secs(self.cfg.read_timeout_secs))
            .write_timeout(Duration::from_secs(self.cfg.write_timeout_secs))
            .connection_timeout(Duration::from_secs(self.cfg.connect_timeout_secs));
        for (sop_class, mut tss) in by_sop {
            for fallback in [
                EXPLICIT_VR_LITTLE_ENDIAN.uid(),
                IMPLICIT_VR_LITTLE_ENDIAN.uid(),
            ] {
                if !tss.iter().any(|t| t == fallback) {
                    tss.push(fallback.to_owned());
                }
            }
            client_opts = client_opts.with_presentation_context(sop_class, tss);
        }

        let total = u16::try_from(instances.len()).unwrap_or(u16::MAX);
        let (counts, failed_uids, cancelled) = if dest.tls {
            let tls_setup = build_client_config(&self.cfg.tls)
                .and_then(|tls_cfg| Ok((tls_cfg, server_name_from_addr(&dest.addr)?)));
            let mut dest_assoc = match tls_setup {
                Ok((tls_cfg, server_name)) => match client_opts
                    .tls_config(tls_cfg)
                    .server_name(&server_name)
                    .establish_tls_async(dest.addr.as_str())
                    .await
                {
                    Ok(a) => a,
                    Err(e) => {
                        return self
                            .fail_move_connect(
                                assoc,
                                pc_id,
                                message_id,
                                sop_class_uid,
                                &dest,
                                study_uid,
                                total,
                                e.to_string(),
                            )
                            .await;
                    }
                },
                Err(e) => {
                    return self
                        .fail_move_connect(
                            assoc,
                            pc_id,
                            message_id,
                            sop_class_uid,
                            &dest,
                            study_uid,
                            total,
                            e.to_string(),
                        )
                        .await;
                }
            };
            let res = self
                .run_move_sub_ops(
                    assoc,
                    &mut dest_assoc,
                    pc_id,
                    message_id,
                    sop_class_uid,
                    &instances,
                    total,
                )
                .await;
            let _ = dest_assoc.release().await;
            res?
        } else {
            let mut dest_assoc = match client_opts.establish_async(dest.addr.as_str()).await {
                Ok(a) => a,
                Err(e) => {
                    return self
                        .fail_move_connect(
                            assoc,
                            pc_id,
                            message_id,
                            sop_class_uid,
                            &dest,
                            study_uid,
                            total,
                            e.to_string(),
                        )
                        .await;
                }
            };
            let res = self
                .run_move_sub_ops(
                    assoc,
                    &mut dest_assoc,
                    pc_id,
                    message_id,
                    sop_class_uid,
                    &instances,
                    total,
                )
                .await;
            let _ = dest_assoc.release().await;
            res?
        };

        let final_status = if cancelled {
            STATUS_CANCEL
        } else if counts.failed == 0 && counts.warning == 0 {
            STATUS_SUCCESS
        } else {
            STATUS_SUBOPS_WARNING
        };
        self.emit_audit(DimseAuditEvent::Move {
            calling_ae: self.calling_ae.clone(),
            peer_addr: Some(self.peer),
            destination_ae: dest.ae_title,
            study_uid,
            completed: counts.completed,
            failed: counts.failed,
            success: final_status == STATUS_SUCCESS,
        });
        let has_failed_ds = !failed_uids.is_empty();
        send_cmd(
            assoc,
            pc_id,
            move_rsp(
                message_id,
                sop_class_uid,
                final_status,
                Some(counts),
                has_failed_ds,
            ),
        )
        .await?;
        if has_failed_ds {
            let ds = failed_sop_dataset(&failed_uids);
            let payload = self.encode_dataset(pc_id, &ds)?;
            send_pdv_chunks(
                assoc,
                pc_id,
                PDataValueType::Data,
                &payload,
                max_pdv_payload(self.peer_max_pdu),
            )
            .await?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn fail_move_connect<S>(
        &self,
        assoc: &mut AsyncServerAssociation<S>,
        pc_id: u8,
        message_id: u16,
        sop_class_uid: &str,
        dest: &crate::MoveDestination,
        study_uid: Option<String>,
        total: u16,
        error: String,
    ) -> Result<(), SessionErr>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send,
    {
        warn!(
            move_destination = %dest.ae_title,
            addr = %dest.addr,
            error = %error,
            "cannot associate with C-MOVE destination"
        );
        let counts = SubOpCounts {
            remaining: 0,
            completed: 0,
            failed: total,
            warning: 0,
        };
        self.emit_audit(DimseAuditEvent::Move {
            calling_ae: self.calling_ae.clone(),
            peer_addr: Some(self.peer),
            destination_ae: dest.ae_title.clone(),
            study_uid,
            completed: 0,
            failed: total,
            success: false,
        });
        send_cmd(
            assoc,
            pc_id,
            move_rsp(
                message_id,
                sop_class_uid,
                STATUS_UNABLE_TO_PERFORM_SUBOPS,
                Some(counts),
                false,
            ),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_move_sub_ops<S, DS, DA>(
        &mut self,
        assoc: &mut AsyncServerAssociation<S>,
        dest_assoc: &mut DA,
        pc_id: u8,
        message_id: u16,
        sop_class_uid: &str,
        instances: &[slicestream_store::InstanceRef],
        total: u16,
    ) -> Result<(SubOpCounts, Vec<String>, bool), SessionErr>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send,
        DS: AsyncRead + AsyncWrite + Unpin + Send,
        DA: AsyncAssociation<DS> + Send,
    {
        let dest_contexts = dest_assoc.presentation_contexts().to_vec();
        let dest_max_payload = max_pdv_payload(dest_assoc.acceptor_max_pdu_length());
        let mut counts = SubOpCounts {
            remaining: total,
            completed: 0,
            failed: 0,
            warning: 0,
        };
        let mut failed_uids = Vec::new();
        let mut cancelled = false;
        let mut sub_msg_id: u16 = 1;

        for inst in instances {
            if self.poll_cancel(assoc, message_id).await? {
                cancelled = true;
                break;
            }

            let ok = match select_presentation_context(
                &dest_contexts,
                &inst.sop_class_uid,
                &inst.transfer_syntax,
            ) {
                Some((dest_pc_id, mode)) => {
                    let msg_id = sub_msg_id;
                    sub_msg_id = sub_msg_id.wrapping_add(1).max(1);
                    let rq = store_rq(
                        msg_id,
                        &inst.sop_class_uid,
                        &inst.sop_uid,
                        Some((&self.calling_ae, message_id)),
                    );
                    match send_store_sub_op(
                        dest_assoc,
                        self.ingestor.blobs(),
                        dest_pc_id,
                        &rq,
                        inst,
                        mode,
                        dest_max_payload,
                    )
                    .await
                    {
                        Ok(()) => match read_store_rsp(dest_assoc).await {
                            Ok(status) => Ok(status),
                            Err(e) => {
                                warn!(error = %e, sop_uid = %inst.sop_uid, "C-MOVE sub-store response failed");
                                Err(())
                            }
                        },
                        Err(e) => {
                            warn!(error = %e, sop_uid = %inst.sop_uid, "C-MOVE sub-store send failed");
                            Err(())
                        }
                    }
                }
                None => {
                    warn!(
                        sop_uid = %inst.sop_uid,
                        sop_class = %inst.sop_class_uid,
                        ts = %inst.transfer_syntax,
                        "no accepted presentation context on C-MOVE destination"
                    );
                    Err(())
                }
            };

            counts.remaining = counts.remaining.saturating_sub(1);
            match ok {
                Ok(0x0000) => counts.completed = counts.completed.saturating_add(1),
                Ok(s) if (0xB000..=0xBFFF).contains(&s) => {
                    counts.warning = counts.warning.saturating_add(1);
                }
                _ => {
                    counts.failed = counts.failed.saturating_add(1);
                    failed_uids.push(inst.sop_uid.clone());
                }
            }

            if counts.remaining > 0 {
                send_cmd(
                    assoc,
                    pc_id,
                    move_rsp(
                        message_id,
                        sop_class_uid,
                        STATUS_PENDING,
                        Some(counts),
                        false,
                    ),
                )
                .await?;
            }
        }

        Ok((counts, failed_uids, cancelled))
    }

    async fn handle_get<S>(
        &mut self,
        assoc: &mut AsyncServerAssociation<S>,
        pc_id: u8,
        message_id: u16,
        sop_class_uid: &str,
        ident_bytes: &[u8],
    ) -> Result<(), SessionErr>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send,
    {
        let ident = match self.decode_dataset(pc_id, ident_bytes) {
            Ok(obj) => obj,
            Err(status) => {
                self.emit_audit(DimseAuditEvent::Get {
                    calling_ae: self.calling_ae.clone(),
                    peer_addr: Some(self.peer),
                    study_uid: None,
                    completed: 0,
                    failed: 0,
                    success: false,
                });
                return send_cmd(
                    assoc,
                    pc_id,
                    get_rsp(message_id, sop_class_uid, status, None, false),
                )
                .await;
            }
        };
        let filter = match parse_retrieve_identifier(sop_class_uid, &ident) {
            Ok(f) => f,
            Err(status) => {
                self.emit_audit(DimseAuditEvent::Get {
                    calling_ae: self.calling_ae.clone(),
                    peer_addr: Some(self.peer),
                    study_uid: None,
                    completed: 0,
                    failed: 0,
                    success: false,
                });
                return send_cmd(
                    assoc,
                    pc_id,
                    get_rsp(message_id, sop_class_uid, status, None, false),
                )
                .await;
            }
        };
        let study_uid = filter.study_uids.first().cloned();
        let instances = match self.ingestor.index().retrieve_instances(&filter).await {
            Ok(list) => list,
            Err(e) => {
                warn!(error = %e, "C-GET retrieve query failed");
                self.emit_audit(DimseAuditEvent::Get {
                    calling_ae: self.calling_ae.clone(),
                    peer_addr: Some(self.peer),
                    study_uid,
                    completed: 0,
                    failed: 0,
                    success: false,
                });
                return send_cmd(
                    assoc,
                    pc_id,
                    get_rsp(
                        message_id,
                        sop_class_uid,
                        STATUS_OUT_OF_RESOURCES,
                        None,
                        false,
                    ),
                )
                .await;
            }
        };
        if instances.is_empty() {
            self.emit_audit(DimseAuditEvent::Get {
                calling_ae: self.calling_ae.clone(),
                peer_addr: Some(self.peer),
                study_uid,
                completed: 0,
                failed: 0,
                success: true,
            });
            return send_cmd(
                assoc,
                pc_id,
                get_rsp(
                    message_id,
                    sop_class_uid,
                    STATUS_SUCCESS,
                    Some(SubOpCounts::default()),
                    false,
                ),
            )
            .await;
        }

        let total = u16::try_from(instances.len()).unwrap_or(u16::MAX);
        let max_payload = max_pdv_payload(self.peer_max_pdu);
        let mut counts = SubOpCounts {
            remaining: total,
            completed: 0,
            failed: 0,
            warning: 0,
        };
        let mut failed_uids = Vec::new();
        let mut cancelled = false;
        let mut sub_msg_id: u16 = 1;

        for inst in &instances {
            if self.poll_cancel(assoc, message_id).await? {
                cancelled = true;
                break;
            }
            let Some((store_pc_id, mode)) = select_presentation_context(
                &self.contexts,
                &inst.sop_class_uid,
                &inst.transfer_syntax,
            ) else {
                warn!(
                    sop_uid = %inst.sop_uid,
                    sop_class = %inst.sop_class_uid,
                    ts = %inst.transfer_syntax,
                    "no accepted presentation context for C-GET sub-store"
                );
                counts.remaining = counts.remaining.saturating_sub(1);
                counts.failed = counts.failed.saturating_add(1);
                failed_uids.push(inst.sop_uid.clone());
                if counts.remaining > 0 {
                    send_cmd(
                        assoc,
                        pc_id,
                        get_rsp(
                            message_id,
                            sop_class_uid,
                            STATUS_PENDING,
                            Some(counts),
                            false,
                        ),
                    )
                    .await?;
                }
                continue;
            };

            let msg_id = sub_msg_id;
            sub_msg_id = sub_msg_id.wrapping_add(1).max(1);
            let rq = store_rq(msg_id, &inst.sop_class_uid, &inst.sop_uid, None);
            if let Err(e) = send_store_sub_op(
                assoc,
                self.ingestor.blobs(),
                store_pc_id,
                &rq,
                inst,
                mode,
                max_payload,
            )
            .await
            {
                warn!(error = %e, sop_uid = %inst.sop_uid, "C-GET sub-store send failed");
                counts.remaining = counts.remaining.saturating_sub(1);
                counts.failed = counts.failed.saturating_add(1);
                failed_uids.push(inst.sop_uid.clone());
            } else {
                let (status, got_cancel) = self.wait_get_store_rsp(assoc, message_id).await?;
                if got_cancel {
                    cancelled = true;
                }
                counts.remaining = counts.remaining.saturating_sub(1);
                if status == 0x0000 {
                    counts.completed = counts.completed.saturating_add(1);
                } else if (0xB000..=0xBFFF).contains(&status) {
                    counts.warning = counts.warning.saturating_add(1);
                } else {
                    counts.failed = counts.failed.saturating_add(1);
                    failed_uids.push(inst.sop_uid.clone());
                }
            }

            if cancelled {
                break;
            }
            if counts.remaining > 0 {
                send_cmd(
                    assoc,
                    pc_id,
                    get_rsp(
                        message_id,
                        sop_class_uid,
                        STATUS_PENDING,
                        Some(counts),
                        false,
                    ),
                )
                .await?;
            }
        }

        let final_status = if cancelled {
            STATUS_CANCEL
        } else if counts.failed == 0 && counts.warning == 0 {
            STATUS_SUCCESS
        } else {
            STATUS_SUBOPS_WARNING
        };
        self.emit_audit(DimseAuditEvent::Get {
            calling_ae: self.calling_ae.clone(),
            peer_addr: Some(self.peer),
            study_uid,
            completed: counts.completed,
            failed: counts.failed,
            success: final_status == STATUS_SUCCESS,
        });
        let has_failed_ds = !failed_uids.is_empty();
        send_cmd(
            assoc,
            pc_id,
            get_rsp(
                message_id,
                sop_class_uid,
                final_status,
                Some(counts),
                has_failed_ds,
            ),
        )
        .await?;
        if has_failed_ds {
            let ds = failed_sop_dataset(&failed_uids);
            let payload = self.encode_dataset(pc_id, &ds)?;
            send_pdv_chunks(assoc, pc_id, PDataValueType::Data, &payload, max_payload).await?;
        }
        Ok(())
    }

    /// Non-blockingly poll `assoc` for a `C-CANCEL-RQ` matching `op_message_id`.
    async fn poll_cancel<S>(
        &mut self,
        assoc: &mut AsyncServerAssociation<S>,
        op_message_id: u16,
    ) -> Result<bool, SessionErr>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send,
    {
        loop {
            match tokio::time::timeout(Duration::from_millis(1), assoc.receive()).await {
                Err(_) => return Ok(false),
                Ok(Err(e)) => return Err(SessionErr::Io(e.to_string())),
                Ok(Ok(Pdu::PData { data })) => {
                    for pdv in data {
                        if pdv.value_type != PDataValueType::Command {
                            return Err(SessionErr::Violation(
                                "unexpected data PDV during Q/R operation",
                            ));
                        }
                        if let Some(PdvEvent::Command { bytes, .. }) = self
                            .assembler
                            .push(pdv)
                            .map_err(|_| SessionErr::Violation("malformed command fragments"))?
                            && let Ok(DimseRequest::Cancel {
                                message_id_being_responded_to,
                            }) = parse_command(&bytes)
                            && message_id_being_responded_to == op_message_id
                        {
                            return Ok(true);
                        }
                    }
                }
                Ok(Ok(Pdu::ReleaseRQ)) => {
                    let _ = assoc.send(&Pdu::ReleaseRP).await;
                    return Err(SessionErr::Io("peer released association".into()));
                }
                Ok(Ok(Pdu::AbortRQ { .. })) => {
                    return Err(SessionErr::Io("peer aborted association".into()));
                }
                Ok(Ok(_)) => return Err(SessionErr::Violation("unexpected PDU during Q/R")),
            }
        }
    }

    /// Wait for the `C-STORE-RSP` to an outbound C-GET sub-store, recording any
    /// interleaved `C-CANCEL-RQ` for `op_message_id`.
    async fn wait_get_store_rsp<S>(
        &mut self,
        assoc: &mut AsyncServerAssociation<S>,
        op_message_id: u16,
    ) -> Result<(u16, bool), SessionErr>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send,
    {
        let mut cancelled = false;
        loop {
            match assoc.receive().await {
                Err(e) => return Err(SessionErr::Io(e.to_string())),
                Ok(Pdu::PData { data }) => {
                    for pdv in data {
                        if pdv.value_type != PDataValueType::Command {
                            return Err(SessionErr::Violation(
                                "unexpected data PDV while waiting for C-STORE-RSP",
                            ));
                        }
                        if let Some(PdvEvent::Command { bytes, .. }) = self
                            .assembler
                            .push(pdv)
                            .map_err(|_| SessionErr::Violation("malformed command fragments"))?
                        {
                            match parse_command(&bytes) {
                                Ok(DimseRequest::Cancel {
                                    message_id_being_responded_to,
                                }) if message_id_being_responded_to == op_message_id => {
                                    cancelled = true;
                                }
                                _ => {
                                    let (_, status) =
                                        parse_store_rsp_status(&bytes).map_err(|_| {
                                            SessionErr::Violation("expected C-STORE-RSP")
                                        })?;
                                    return Ok((status, cancelled));
                                }
                            }
                        }
                    }
                }
                Ok(Pdu::ReleaseRQ) => {
                    let _ = assoc.send(&Pdu::ReleaseRP).await;
                    return Err(SessionErr::Io("peer released association".into()));
                }
                Ok(Pdu::AbortRQ { .. }) => {
                    return Err(SessionErr::Io("peer aborted association".into()));
                }
                Ok(_) => return Err(SessionErr::Violation("unexpected PDU during C-GET")),
            }
        }
    }

    async fn finish_store(&self, temp: TempBlob, req: &StoreRequest) -> u16 {
        let spooled = match temp.finish().await {
            Ok(s) => s,
            Err(e) => {
                warn!(error = %e, "finishing spool file failed");
                self.emit_audit(DimseAuditEvent::Store {
                    calling_ae: self.calling_ae.clone(),
                    peer_addr: Some(self.peer),
                    study_uid: None,
                    sop_uid: Some(req.sop_instance_uid.clone()),
                    status: STATUS_OUT_OF_RESOURCES,
                    success: false,
                });
                return STATUS_OUT_OF_RESOURCES;
            }
        };
        let source = IngestSource::Dimse {
            calling_ae: self.calling_ae.clone(),
            called_ae: self.called_ae.clone(),
        };
        let expect = Expectations {
            sop_class_uid: Some(req.sop_class_uid.clone()),
            sop_instance_uid: Some(req.sop_instance_uid.clone()),
            ..Expectations::default()
        };
        match self.ingestor.ingest(spooled, source, expect).await {
            Ok(stored) => {
                info!(
                    sop_instance_uid = %stored.sop_instance_uid,
                    duplicate = stored.duplicate,
                    "instance stored"
                );
                self.emit_audit(DimseAuditEvent::Store {
                    calling_ae: self.calling_ae.clone(),
                    peer_addr: Some(self.peer),
                    study_uid: Some(stored.study_instance_uid),
                    sop_uid: Some(stored.sop_instance_uid),
                    status: STATUS_SUCCESS,
                    success: true,
                });
                STATUS_SUCCESS
            }
            Err(e) => {
                warn!(error = %e, sop_instance_uid = %req.sop_instance_uid, "instance rejected");
                let status = e.status();
                self.emit_audit(DimseAuditEvent::Store {
                    calling_ae: self.calling_ae.clone(),
                    peer_addr: Some(self.peer),
                    study_uid: None,
                    sop_uid: Some(req.sop_instance_uid.clone()),
                    status,
                    success: false,
                });
                status
            }
        }
    }

    /// Transfer syntax UID of an accepted presentation context.
    fn accepted_ts(&self, pc_id: u8) -> Option<&str> {
        self.contexts
            .iter()
            .find(|pc| pc.id == pc_id && pc.reason == PresentationContextResultReason::Acceptance)
            .map(|pc| pc.transfer_syntax.trim_end_matches(['\0', ' ']))
    }
}

async fn send_cmd<S>(
    assoc: &mut AsyncServerAssociation<S>,
    pc_id: u8,
    bytes: Vec<u8>,
) -> Result<(), SessionErr>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    assoc
        .send(&command_pdu(pc_id, bytes))
        .await
        .map_err(|e| SessionErr::Io(e.to_string()))
}

async fn send_pdv_chunks<S, A>(
    assoc: &mut A,
    pc_id: u8,
    value_type: PDataValueType,
    bytes: &[u8],
    max_payload: usize,
) -> Result<(), SessionErr>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
    A: AsyncAssociation<S> + Send,
{
    for pdu in pdv_chunks(pc_id, value_type, bytes, max_payload) {
        AsyncAssociation::send(assoc, &pdu)
            .await
            .map_err(|e| SessionErr::Io(e.to_string()))?;
    }
    Ok(())
}

fn command_pdu(pc_id: u8, data: Vec<u8>) -> Pdu {
    Pdu::PData {
        data: vec![PDataValue {
            presentation_context_id: pc_id,
            value_type: PDataValueType::Command,
            is_last: true,
            data,
        }],
    }
}

fn pdu_kind(pdu: &Pdu) -> &'static str {
    match pdu {
        Pdu::AssociationRQ(_) => "A-ASSOCIATE-RQ",
        Pdu::AssociationAC(_) => "A-ASSOCIATE-AC",
        Pdu::AssociationRJ(_) => "A-ASSOCIATE-RJ",
        Pdu::PData { .. } => "P-DATA-TF",
        Pdu::ReleaseRQ => "A-RELEASE-RQ",
        Pdu::ReleaseRP => "A-RELEASE-RP",
        Pdu::AbortRQ { .. } => "A-ABORT",
        _ => "unknown",
    }
}
