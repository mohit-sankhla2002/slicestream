//! Lossless progressive HTJ2K copies of stored grayscale frames.
//!
//! A copy is a single-tile, single-tile-part HTJ2K codestream in RPCL order
//! with a TLM marker, so each resolution is a contiguous prefix that can be
//! streamed on its own. [`encode_verified`] only returns a copy after an exact
//! sample-by-sample round trip.
#![forbid(unsafe_code)]

mod conformance;
mod encode;
pub mod jpeg;
pub mod jpegls;
mod levels;
pub mod render;
pub mod rle;
mod samples;
pub mod transcode;

pub use conformance::check_conformance;
pub use encode::{
    DecodedPlane, Encoded, HTJ2K_LOSSY, decode_full, decode_resolution, encode, encode_lossy,
    encode_verified, encode_verified_with,
};
pub use jpeg::{DecodedJpeg, JPEG_BASELINE, decode_jpeg, encode_jpeg_8bit};
pub use jpegls::{
    DecodedJpegLs, JPEGLS_LOSSLESS, JPEGLS_NEAR_LOSSLESS, decode_jpegls, encode_jpegls,
};
pub use levels::{decomposition_levels, preview_level};
pub use render::{
    RenderOptions, RenderedFormat, ViewportSpec, WindowOverride, encode_png, render_frame,
};
pub use rle::{RLE_LOSSLESS, decode_rle, encode_rle};
pub use samples::{MAX_PIXELS, NotEligible, eligibility, samples};
pub use transcode::{EXPLICIT_VR_LE, can_transcode, transcode_frame};

/// Transfer syntax of the copies: HTJ2K Lossless, RPCL progression.
pub const HTJ2K_RPCL: &str = "1.2.840.10008.1.2.4.202";
/// Bumped whenever the encoder settings change, so old copies can be rebuilt.
pub const CODEC_VERSION: i64 = 1;

#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    #[error("not eligible: {0}")]
    NotEligible(String),
    #[error("bad frame: {0}")]
    BadFrame(String),
    #[error("encode failed: {0}")]
    Encode(String),
    #[error("round trip mismatch at sample {at}")]
    Mismatch { at: usize },
}
