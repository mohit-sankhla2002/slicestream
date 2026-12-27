//! Durable spooling, content-addressed blob storage and the SQLite index.
#![forbid(unsafe_code)]

mod blob;
mod blob_store;
mod cache;
mod config;
mod deletion;
mod derived;
mod frames;
mod header;
mod index;
mod ingest;
mod json;
mod part10;
mod qido;
mod qr;
mod routing;
mod scan;
mod stability;
mod stats;

#[cfg(test)]
#[allow(dead_code)]
#[path = "../../slicestream-core/examples/make_phantom.rs"]
mod phantom;

pub use blob::{BlobHash, BlobKind, FsBlobStore, SpoolError, SpooledBlob, TempBlob};
pub use blob_store::{BlobStore, LocalBlob};
pub use cache::{CacheStats, TieredCache};
pub use config::{
    IndexBackend, IndexConfig, ObjectStoreConfig, StorageBackend, StorageConfig, StorageDurability,
    TieredCacheConfig,
};
pub use deletion::{
    DeleteResult, DeleteScope, DeletedEvent, GcReport, ReclaimableBlob, RetentionCandidate,
};
pub use derived::{CopyFrame, CopyFrames, CopyState};
pub use frames::FrameTable;
pub use header::{HeaderError, InstanceHeader, MAX_DEFLATED_DATASET_BYTES, read_header};
pub use index::{
    CONSOLE_SERIES_LIMIT, ConsoleSeriesRow, DuplicatePolicy, Index, InstanceRecord, InstanceRef,
    InstanceSummary, MetadataState, MetadataStateKind, NiftiMeta, NiftiRow, Scope, SeriesRow,
    SliceRow, StorageCounts, StoredData, StoredDataState, StudyInfo, UploadCounts, UploadRow,
    UpsertOutcome, fold_name,
};
pub use ingest::{
    Expectations, IngestError, IngestFailure, IngestSource, Ingestor, RecoveryReport, Stored,
    StoredEvent, StoredNifti, is_storage_sop_class,
};
pub use part10::{IMPLEMENTATION_CLASS_UID, IMPLEMENTATION_VERSION_NAME, write_part10_prefix};
pub use qido::{InstanceFields, QidoPage, QidoRow, SeriesFields, StudyFields};
pub use qr::{PatientFields, RetrieveFilter};
pub use routing::{RoutingJobRow, RoutingMatchContext};
pub use scan::{
    BULK_BINARY_MIN, BulkValue, InstanceData, InstanceScan, MAX_FRAGMENTS, MAX_METADATA_BYTES,
    SCAN_VERSION, ScanLimits, ScanTrace, scan_instance, scan_instance_traced, scan_instance_with,
};
pub use stability::{StudyStableEvent, StudyStatusRow};
pub use stats::IngestStats;
