//! Audit event model for DIMSE SCP operations.
//!
//! Keeps `slicestream-dimse` independent of the server's ATNA writer: callers
//! register a [`DimseAuditHook`] on [`crate::StoreScp`] via
//! [`crate::StoreScp::with_audit_hook`] and translate [`DimseAuditEvent`]s into
//! their own audit sink.

use std::net::SocketAddr;
use std::sync::Arc;

/// Audit event emitted by [`crate::StoreScp`] upon completing a DIMSE
/// C-STORE, C-FIND, C-GET, or C-MOVE operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DimseAuditEvent {
    /// A C-STORE request completed (stored or rejected).
    Store {
        calling_ae: String,
        peer_addr: Option<SocketAddr>,
        study_uid: Option<String>,
        sop_uid: Option<String>,
        status: u16,
        success: bool,
    },
    /// A C-FIND query completed.
    Find {
        calling_ae: String,
        peer_addr: Option<SocketAddr>,
        query_level: String,
        matches: usize,
        success: bool,
    },
    /// A C-GET retrieval completed.
    Get {
        calling_ae: String,
        peer_addr: Option<SocketAddr>,
        study_uid: Option<String>,
        completed: u16,
        failed: u16,
        success: bool,
    },
    /// A C-MOVE retrieval completed.
    Move {
        calling_ae: String,
        peer_addr: Option<SocketAddr>,
        destination_ae: String,
        study_uid: Option<String>,
        completed: u16,
        failed: u16,
        success: bool,
    },
}

/// Callback invoked for each completed DIMSE operation when registered on
/// [`crate::StoreScp`].
pub type DimseAuditHook = Arc<dyn Fn(DimseAuditEvent) + Send + Sync>;
