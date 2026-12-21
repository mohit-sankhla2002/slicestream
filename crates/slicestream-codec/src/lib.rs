//! Lossless progressive HTJ2K copies of stored grayscale frames.
//!
//! A copy is a single-tile, single-tile-part HTJ2K codestream in RPCL order
//! with a TLM marker, so each resolution is a contiguous prefix that can be
//! streamed on its own. [`encode_verified`] only returns a copy after an exact
//! sample-by-sample round trip.
#![forbid(unsafe_code)]

pub mod color;
pub mod compression;
mod conformance;
mod encode;
pub mod j2k;
pub mod jpeg;
pub mod jpeg_lossless;
pub mod jpegls;
mod levels;
pub mod render;
pub mod rle;
mod samples;
pub mod transcode;

pub use color::{
    PaletteLut, PaletteLutDescriptor, palette_to_rgb8, rgb_planar_to_interleaved, rgb8_to_ybr_full,
    ybr_full_422_to_rgb8, ybr_full_to_rgb8, ybr_ict_to_rgb8, ybr_rct_to_rgb8,
};
pub use compression::{
    CompressionProfile, CompressionReport, LosslessCodec, LossyCodec, LossyDicomTags,
    compress_frame_verified,
};
pub use conformance::check_conformance;
pub use encode::{
    DecodedPlane, Encoded, HTJ2K_LOSSY, decode_full, decode_resolution, encode, encode_lossy,
    encode_verified, encode_verified_with,
};
pub use j2k::{
    DecodedJ2k, J2K_LOSSLESS, J2K_LOSSY, J2kLossyOptions, decode_j2k, encode_j2k_lossless,
    encode_j2k_lossy,
};
pub use jpeg::{DecodedJpeg, JPEG_BASELINE, decode_jpeg, encode_jpeg_8bit};
pub use jpeg_lossless::{
    DecodedJpegLossless, JPEG_LOSSLESS_P14, JPEG_LOSSLESS_SV1, decode_jpeg_lossless,
    encode_jpeg_lossless, encode_jpeg_lossless_sv1,
};
pub use jpegls::{
    DecodedJpegLs, JPEGLS_LOSSLESS, JPEGLS_NEAR_LOSSLESS, decode_jpegls, encode_jpegls,
};
pub use levels::{decomposition_levels, preview_level};
pub use render::{
    RenderOptions, RenderedFormat, ViewportSpec, WindowOverride, encode_png, render_frame,
};
pub use rle::{RLE_LOSSLESS, decode_rle, encode_rle};
pub use samples::{MAX_PIXELS, NotEligible, eligibility, samples};
pub use transcode::{DEFLATED_EXPLICIT_VR_LE, EXPLICIT_VR_LE, can_transcode, transcode_frame};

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
