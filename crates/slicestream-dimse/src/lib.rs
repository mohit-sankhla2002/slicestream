#![forbid(unsafe_code)]
//! DIMSE SCP & SCU: PDV assembly, command codec, C-STORE/C-ECHO, Query/Retrieve
//! (C-FIND/C-MOVE/C-GET), compressed transcoding fallback, and DICOM-over-TLS.

pub mod assembler;
pub mod audit;
pub mod command;
pub mod config;
pub mod find;
pub mod scp;
pub mod scu;
pub mod tls;
pub mod transfer;

pub use assembler::{AssemblerError, PdvAssembler, PdvEvent};
pub use audit::{DimseAuditEvent, DimseAuditHook};
pub use command::{
    CommandError, DimseRequest, SubOpCounts, echo_rq, echo_rsp, failure_rsp, find_rsp, get_rsp,
    move_rsp, parse_command, parse_echo_rsp_status, parse_store_rsp_status, store_rq, store_rsp,
};
pub use config::{MoveDestination, ScpConfig, TlsConfig};
pub use scp::{PeerAllowList, StoreScp};
pub use scu::{
    ScuError, StoreReport, echo_peer, echo_peer_tls, store_instances, store_instances_tls,
};
pub use tls::{TlsError, build_client_config, build_server_config, server_name_from_addr};
