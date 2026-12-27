//! Standalone DIMSE C-ECHO and C-STORE Service Class User (SCU) helpers with
//! optional DICOM-over-TLS and automatic compressed-to-uncompressed transcoding
//! fallback when the destination peer only accepts uncompressed transfer syntaxes.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use dicom_dictionary_std::uids;
use dicom_transfer_syntax_registry::entries::{
    EXPLICIT_VR_LITTLE_ENDIAN, IMPLICIT_VR_LITTLE_ENDIAN,
};
use dicom_ul::Pdu;
use dicom_ul::association::{AsyncAssociation, ClientAssociationOptions};
use dicom_ul::pdu::{PDataValue, PDataValueType, PresentationContextResultReason};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use slicestream_store::{BlobStore, InstanceRef};
use tokio::io::{AsyncRead, AsyncWrite};
use tracing::warn;

use crate::command::{echo_rq, parse_echo_rsp_status, parse_store_rsp_status, store_rq};
use crate::tls::server_name_from_addr;
use crate::transfer::{
    TransferMode, max_pdv_payload, pdv_chunks, read_instance_dataset_stream,
    select_presentation_context,
};
use crate::{PdvAssembler, PdvEvent};

const MAX_COMMAND_BYTES: usize = 64 * 1024;
const DEFAULT_MAX_PDU_LENGTH: u32 = 116_794;

/// Summary returned by [`store_instances`] and [`store_instances_tls`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoreReport {
    pub completed: u16,
    pub failed: u16,
    pub warning: u16,
    pub failed_uids: Vec<String>,
}

/// Errors produced by standalone DIMSE SCU operations.
#[derive(Debug, thiserror::Error)]
pub enum ScuError {
    #[error("TLS configuration error: {0}")]
    Tls(String),
    #[error("association failed: {0}")]
    Association(String),
    #[error("protocol error: {0}")]
    Protocol(String),
    #[error("DIMSE failure status 0x{0:04X}")]
    DimseStatus(u16),
    #[error("I/O error: {0}")]
    Io(String),
}

/// Perform a DICOM C-ECHO (Verification SOP Class) against `addr` over plain TCP.
pub async fn echo_peer(
    calling_ae: &str,
    dest_ae: &str,
    addr: &str,
    timeout: Duration,
) -> Result<(), ScuError> {
    echo_peer_tls(calling_ae, dest_ae, addr, timeout, None).await
}

/// Perform a DICOM C-ECHO against `addr`, optionally wrapped in TLS when
/// `tls_config` is `Some`.
pub async fn echo_peer_tls(
    calling_ae: &str,
    dest_ae: &str,
    addr: &str,
    timeout: Duration,
    tls_config: Option<Arc<rustls::ClientConfig>>,
) -> Result<(), ScuError> {
    let opts = ClientAssociationOptions::new()
        .calling_ae_title(calling_ae.to_owned())
        .called_ae_title(dest_ae.to_owned())
        .with_presentation_context(
            uids::VERIFICATION,
            vec![
                IMPLICIT_VR_LITTLE_ENDIAN.uid(),
                EXPLICIT_VR_LITTLE_ENDIAN.uid(),
            ],
        )
        .max_pdu_length(DEFAULT_MAX_PDU_LENGTH)
        .connection_timeout(timeout)
        .read_timeout(timeout)
        .write_timeout(timeout);

    if let Some(tls) = tls_config {
        let server_name = server_name_from_addr(addr).map_err(|e| ScuError::Tls(e.to_string()))?;
        let mut assoc = opts
            .tls_config(tls)
            .server_name(&server_name)
            .establish_tls_async(addr)
            .await
            .map_err(|e| ScuError::Association(e.to_string()))?;
        let res = run_echo(&mut assoc).await;
        let _ = assoc.release().await;
        res
    } else {
        let mut assoc = opts
            .establish_async(addr)
            .await
            .map_err(|e| ScuError::Association(e.to_string()))?;
        let res = run_echo(&mut assoc).await;
        let _ = assoc.release().await;
        res
    }
}

async fn run_echo<S, A>(assoc: &mut A) -> Result<(), ScuError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
    A: AsyncAssociation<S> + Send,
{
    let pc_id = assoc
        .presentation_contexts()
        .iter()
        .find(|pc| {
            pc.reason == PresentationContextResultReason::Acceptance
                && pc.abstract_syntax.trim_end_matches(['\0', ' ']) == uids::VERIFICATION
        })
        .map(|pc| pc.id)
        .ok_or_else(|| {
            ScuError::Protocol("peer rejected Verification SOP Class presentation context".into())
        })?;

    let rq = echo_rq(1);
    AsyncAssociation::send(
        assoc,
        &Pdu::PData {
            data: vec![PDataValue {
                presentation_context_id: pc_id,
                value_type: PDataValueType::Command,
                is_last: true,
                data: rq,
            }],
        },
    )
    .await
    .map_err(|e| ScuError::Io(e.to_string()))?;

    let mut assembler = PdvAssembler::new(MAX_COMMAND_BYTES);
    loop {
        let pdu = AsyncAssociation::receive(assoc)
            .await
            .map_err(|e| ScuError::Io(e.to_string()))?;
        match pdu {
            Pdu::PData { data } => {
                for pdv in data {
                    if pdv.value_type != PDataValueType::Command {
                        return Err(ScuError::Protocol(
                            "unexpected data PDV in C-ECHO-RSP".into(),
                        ));
                    }
                    if let Some(PdvEvent::Command { bytes, .. }) = assembler
                        .push(pdv)
                        .map_err(|e| ScuError::Protocol(e.to_string()))?
                    {
                        let (_, status) = parse_echo_rsp_status(&bytes)
                            .map_err(|e| ScuError::Protocol(e.to_string()))?;
                        return if status == 0x0000 {
                            Ok(())
                        } else {
                            Err(ScuError::DimseStatus(status))
                        };
                    }
                }
            }
            Pdu::AbortRQ { .. } => {
                return Err(ScuError::Protocol("peer aborted association".into()));
            }
            Pdu::ReleaseRQ => {
                return Err(ScuError::Protocol(
                    "peer released association unexpectedly".into(),
                ));
            }
            _ => {
                return Err(ScuError::Protocol("unexpected PDU during C-ECHO".into()));
            }
        }
    }
}

/// Push `instances` from `blobs` to a remote DICOM SCP over plain TCP C-STORE.
pub async fn store_instances(
    calling_ae: &str,
    dest_ae: &str,
    addr: &str,
    timeout: Duration,
    blobs: &BlobStore,
    instances: &[InstanceRef],
) -> Result<StoreReport, ScuError> {
    store_instances_tls(calling_ae, dest_ae, addr, timeout, blobs, instances, None).await
}

/// Push `instances` from `blobs` to a remote DICOM SCP over C-STORE, optionally
/// wrapped in TLS when `tls_config` is `Some`.
pub async fn store_instances_tls(
    calling_ae: &str,
    dest_ae: &str,
    addr: &str,
    timeout: Duration,
    blobs: &BlobStore,
    instances: &[InstanceRef],
    tls_config: Option<Arc<rustls::ClientConfig>>,
) -> Result<StoreReport, ScuError> {
    if instances.is_empty() {
        return Ok(StoreReport::default());
    }

    let mut by_sop: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for inst in instances {
        let list = by_sop.entry(inst.sop_class_uid.clone()).or_default();
        if !list.iter().any(|t| t == &inst.transfer_syntax) {
            list.push(inst.transfer_syntax.clone());
        }
    }

    let mut opts = ClientAssociationOptions::new()
        .calling_ae_title(calling_ae.to_owned())
        .called_ae_title(dest_ae.to_owned())
        .max_pdu_length(DEFAULT_MAX_PDU_LENGTH)
        .connection_timeout(timeout)
        .read_timeout(timeout)
        .write_timeout(timeout);

    for (sop_class, mut tss) in by_sop {
        for fallback in [
            EXPLICIT_VR_LITTLE_ENDIAN.uid(),
            IMPLICIT_VR_LITTLE_ENDIAN.uid(),
        ] {
            if !tss.iter().any(|t| t == fallback) {
                tss.push(fallback.to_owned());
            }
        }
        opts = opts.with_presentation_context(sop_class, tss);
    }

    if let Some(tls) = tls_config {
        let server_name = server_name_from_addr(addr).map_err(|e| ScuError::Tls(e.to_string()))?;
        let mut assoc = opts
            .tls_config(tls)
            .server_name(&server_name)
            .establish_tls_async(addr)
            .await
            .map_err(|e| ScuError::Association(e.to_string()))?;
        let report = run_store_batch(&mut assoc, blobs, instances).await;
        let _ = assoc.release().await;
        Ok(report)
    } else {
        let mut assoc = opts
            .establish_async(addr)
            .await
            .map_err(|e| ScuError::Association(e.to_string()))?;
        let report = run_store_batch(&mut assoc, blobs, instances).await;
        let _ = assoc.release().await;
        Ok(report)
    }
}

async fn run_store_batch<S, A>(
    assoc: &mut A,
    blobs: &BlobStore,
    instances: &[InstanceRef],
) -> StoreReport
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
    A: AsyncAssociation<S> + Send,
{
    let contexts = assoc.presentation_contexts().to_vec();
    let max_payload = max_pdv_payload(assoc.acceptor_max_pdu_length());
    let mut report = StoreReport::default();
    let mut msg_id: u16 = 1;

    for inst in instances {
        let ok = match select_presentation_context(
            &contexts,
            &inst.sop_class_uid,
            &inst.transfer_syntax,
        ) {
            Some((pc_id, mode)) => {
                let id = msg_id;
                msg_id = msg_id.wrapping_add(1).max(1);
                let rq = store_rq(id, &inst.sop_class_uid, &inst.sop_uid, None);
                match send_store_sub_op(assoc, blobs, pc_id, &rq, inst, mode, max_payload).await {
                    Ok(()) => match read_store_rsp(assoc).await {
                        Ok(status) => Ok(status),
                        Err(e) => {
                            warn!(error = %e, sop_uid = %inst.sop_uid, "C-STORE SCU response failed");
                            Err(())
                        }
                    },
                    Err(e) => {
                        warn!(error = %e, sop_uid = %inst.sop_uid, "C-STORE SCU send failed");
                        Err(())
                    }
                }
            }
            None => {
                warn!(
                    sop_uid = %inst.sop_uid,
                    sop_class = %inst.sop_class_uid,
                    ts = %inst.transfer_syntax,
                    "no accepted presentation context on destination peer"
                );
                Err(())
            }
        };

        match ok {
            Ok(0x0000) => report.completed = report.completed.saturating_add(1),
            Ok(s) if (0xB000..=0xBFFF).contains(&s) => {
                report.warning = report.warning.saturating_add(1);
            }
            _ => {
                report.failed = report.failed.saturating_add(1);
                report.failed_uids.push(inst.sop_uid.clone());
            }
        }
    }

    report
}

/// Stream a single C-STORE command and dataset over any [`AsyncAssociation`].
pub(crate) async fn send_store_sub_op<S, A>(
    assoc: &mut A,
    blobs: &BlobStore,
    pc_id: u8,
    cmd_bytes: &[u8],
    inst: &InstanceRef,
    mode: TransferMode,
    max_payload: usize,
) -> Result<(), String>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
    A: AsyncAssociation<S> + Send,
{
    for pdu in pdv_chunks(pc_id, PDataValueType::Command, cmd_bytes, max_payload) {
        AsyncAssociation::send(assoc, &pdu)
            .await
            .map_err(|e| format!("send C-STORE-RQ command PDV: {e}"))?;
    }

    let mut stream = read_instance_dataset_stream(blobs, inst, mode)
        .await
        .map_err(|e| format!("reading instance {}: {e}", inst.sop_uid))?;

    let mut pending: Option<bytes::Bytes> = None;
    while let Some(item) = stream.next().await {
        let chunk = item.map_err(|e| format!("streaming instance {}: {e}", inst.sop_uid))?;
        if chunk.is_empty() {
            continue;
        }
        if let Some(prev) = pending.replace(chunk) {
            send_data_slice_chunks(assoc, pc_id, &prev, max_payload, false).await?;
        }
    }
    match pending {
        Some(last) => send_data_slice_chunks(assoc, pc_id, &last, max_payload, true).await?,
        None => {
            AsyncAssociation::send(
                assoc,
                &Pdu::PData {
                    data: vec![PDataValue {
                        presentation_context_id: pc_id,
                        value_type: PDataValueType::Data,
                        is_last: true,
                        data: Vec::new(),
                    }],
                },
            )
            .await
            .map_err(|e| format!("send empty dataset PDV: {e}"))?;
        }
    }
    Ok(())
}

pub(crate) async fn send_data_slice_chunks<S, A>(
    assoc: &mut A,
    pc_id: u8,
    bytes: &[u8],
    max_payload: usize,
    is_final_chunk: bool,
) -> Result<(), String>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
    A: AsyncAssociation<S> + Send,
{
    let total = bytes.len();
    let mut offset = 0;
    while offset < total {
        let end = (offset + max_payload).min(total);
        let is_last = is_final_chunk && end == total;
        AsyncAssociation::send(
            assoc,
            &Pdu::PData {
                data: vec![PDataValue {
                    presentation_context_id: pc_id,
                    value_type: PDataValueType::Data,
                    is_last,
                    data: bytes[offset..end].to_vec(),
                }],
            },
        )
        .await
        .map_err(|e| format!("send dataset PDV: {e}"))?;
        offset = end;
    }
    Ok(())
}

/// Read a single C-STORE-RSP command from `assoc` and return its DIMSE status.
pub(crate) async fn read_store_rsp<S, A>(assoc: &mut A) -> Result<u16, String>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
    A: AsyncAssociation<S> + Send,
{
    let mut assembler = PdvAssembler::new(MAX_COMMAND_BYTES);
    loop {
        let pdu = AsyncAssociation::receive(assoc)
            .await
            .map_err(|e| e.to_string())?;
        match pdu {
            Pdu::PData { data } => {
                for pdv in data {
                    if pdv.value_type != PDataValueType::Command {
                        return Err("unexpected data PDV in C-STORE-RSP".into());
                    }
                    if let Some(PdvEvent::Command { bytes, .. }) =
                        assembler.push(pdv).map_err(|e| e.to_string())?
                    {
                        let (_, status) =
                            parse_store_rsp_status(&bytes).map_err(|e| e.to_string())?;
                        return Ok(status);
                    }
                }
            }
            Pdu::AbortRQ { .. } => return Err("destination aborted association".into()),
            Pdu::ReleaseRQ => return Err("destination released association unexpectedly".into()),
            _ => return Err("unexpected PDU from destination".into()),
        }
    }
}
