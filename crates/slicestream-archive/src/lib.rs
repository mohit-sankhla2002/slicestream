//! Content detection, NIfTI header parsing and the archive walker for
//! archive ingest.

mod count;
mod detect;
mod nifti;

// The UnRAR wrapper declares its C structs for Unix (UTF-32 wchar_t,
// 64-bit layout asserts). On non-Unix targets (e.g. Windows), the `rar`
// feature compiles cleanly as a no-op and RAR inputs report "not built in".
#[cfg(all(feature = "rar", unix))]
mod rar;
mod sevenz;
mod walk;
pub mod zip_stream;

pub use detect::{Kind, SNIFF_LEN, detect};
pub use nifti::{NiftiError, NiftiHeader, parse_nifti_header};
pub use walk::{
    Event, Leaf, Limits, MAX_NAME_BYTES, MAX_PATH_BYTES, Sink, WalkError, WalkStats, walk_file,
    walk_file_continue,
};
pub use zip_stream::{PreparedZipEntry, StreamingZipEntry, ZipCompression, ZipStreamWriter};
