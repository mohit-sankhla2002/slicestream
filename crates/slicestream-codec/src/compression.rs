//! Verified DICOM frame compression profiles with round-trip integrity and PSNR guardrails.
//!
//! Supports:
//! - Bit-exact lossless compression across HTJ2K RPCL (`.202`), JPEG-LS (`.80`),
//!   JPEG 2000 Part 1 (`.90`), JPEG Lossless SV1 (`.70`), and DICOM RLE (`.5`).
//! - Bounded-error near-lossless JPEG-LS (`.81`) verified against `max_abs_error <= near`.
//! - Adaptive PSNR-guarded lossy compression for HTJ2K (`.203`) and JPEG 2000 Part 1 (`.91`),
//!   with optional automatic fallback to bit-exact lossless compression.

use slicestream_core::FrameInfo;

use crate::encode::{HTJ2K_LOSSY, decode_full, encode, encode_lossy};
use crate::j2k::{
    J2K_LOSSLESS, J2K_LOSSY, J2kLossyOptions, decode_j2k, encode_j2k_lossless, encode_j2k_lossy,
};
use crate::jpeg_lossless::{JPEG_LOSSLESS_SV1, decode_jpeg_lossless, encode_jpeg_lossless_sv1};
use crate::jpegls::{JPEGLS_LOSSLESS, JPEGLS_NEAR_LOSSLESS, decode_jpegls, encode_jpegls};
use crate::rle::{RLE_LOSSLESS, decode_rle, encode_rle};
use crate::samples::{MAX_PIXELS, samples};
use crate::{CodecError, HTJ2K_RPCL};

const BIG_ENDIAN_TS: &str = "1.2.840.10008.1.2.2";

/// Lossless DICOM compression codecs supported by [`compress_frame_verified`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LosslessCodec {
    /// HTJ2K Lossless RPCL (`1.2.840.10008.1.2.4.202`).
    Htj2kRpcl,
    /// JPEG-LS Lossless (`1.2.840.10008.1.2.4.80`).
    JpegLs,
    /// JPEG 2000 Part 1 Lossless (`1.2.840.10008.1.2.4.90`).
    J2kPart1,
    /// JPEG Lossless Process 14 Selection Value 1 (`1.2.840.10008.1.2.4.70`).
    JpegLosslessSv1,
    /// DICOM RLE Lossless (`1.2.840.10008.1.2.5`).
    Rle,
}

/// Lossy DICOM compression codecs supported by [`CompressionProfile::LossyPsnrGuarded`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LossyCodec {
    /// HTJ2K Lossy (`1.2.840.10008.1.2.4.203`).
    Htj2kLossy,
    /// JPEG 2000 Part 1 Irreversible (`1.2.840.10008.1.2.4.91`).
    J2kPart1Lossy,
}

/// Verified compression policy for [`compress_frame_verified`].
#[derive(Debug, Clone, PartialEq)]
pub enum CompressionProfile {
    /// Bit-exact lossless compression verified by round-trip decode.
    Lossless { codec: LosslessCodec },
    /// Near-lossless JPEG-LS with verified `max_abs_error <= near` (`near >= 1`).
    NearLosslessJpegLs { near: u8 },
    /// Adaptive PSNR-guarded lossy compression that halves `qstep` down to `min_qstep`
    /// until `psnr_db >= min_psnr_db`, optionally falling back to lossless.
    LossyPsnrGuarded {
        codec: LossyCodec,
        min_psnr_db: f64,
        initial_qstep: f32,
        min_qstep: f32,
        max_attempts: u8,
        fallback_to_lossless: bool,
    },
}

/// DICOM lossy compression metadata tags:
/// `(0028,2110)` Lossy Image Compression,
/// `(0028,2112)` Lossy Image Compression Ratio,
/// `(0028,2114)` Lossy Image Compression Method.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LossyDicomTags {
    /// Value for `(0028,2110)` Lossy Image Compression (always `"01"` when lossy).
    pub lossy_image_compression: &'static str,
    /// Value for `(0028,2112)` Lossy Image Compression Ratio (formatted decimal string).
    pub lossy_image_compression_ratio: String,
    /// Value for `(0028,2114)` Lossy Image Compression Method (e.g. `"ISO_15444_1"`).
    pub lossy_image_compression_method: &'static str,
}

/// Result and verification telemetry produced by [`compress_frame_verified`].
#[derive(Debug, Clone)]
pub struct CompressionReport {
    /// Target DICOM transfer syntax UID of `bytes`.
    pub transfer_syntax: &'static str,
    /// Verified compressed frame payload.
    pub bytes: Vec<u8>,
    /// Uncompressed input byte length.
    pub raw_bytes: usize,
    /// Compressed output byte length.
    pub compressed_bytes: usize,
    /// Compression ratio (`raw_bytes / compressed_bytes`).
    pub ratio: f64,
    /// Maximum absolute per-sample reconstruction error (`0` for lossless).
    pub max_abs_error: i32,
    /// Peak signal-to-noise ratio in dB (`None` for bit-exact lossless profiles).
    pub psnr_db: Option<f64>,
    /// Whether the produced payload is lossy or near-lossless.
    pub lossy: bool,
    /// DICOM Lossy Image Compression Method defined term when `lossy` is `true`.
    pub lossy_method: Option<&'static str>,
    /// Number of encode/verify attempts executed.
    pub attempts: u8,
}

impl CompressionReport {
    /// Build DICOM lossy compression tags (`(0028,2110)`, `(0028,2112)`, `(0028,2114)`)
    /// when `self.lossy` is `true`.
    #[must_use]
    pub fn dicom_lossy_tags(&self) -> Option<LossyDicomTags> {
        if !self.lossy {
            return None;
        }
        let method = self.lossy_method?;
        Some(LossyDicomTags {
            lossy_image_compression: "01",
            lossy_image_compression_ratio: format!("{:.2}", self.ratio),
            lossy_image_compression_method: method,
        })
    }
}

/// Unpack interleaved native pixel bytes into signed/unsigned `i32` samples.
fn unpack_interleaved_samples(
    info: &FrameInfo,
    raw_pixels: &[u8],
    force_unsigned: bool,
    force_le: bool,
) -> Result<Vec<i32>, CodecError> {
    if info.rows == 0 || info.columns == 0 {
        return Err(CodecError::BadFrame("empty frame".into()));
    }
    let npix = u64::from(info.rows) * u64::from(info.columns);
    if npix > MAX_PIXELS {
        return Err(CodecError::BadFrame(format!(
            "{}x{} exceeds MAX_PIXELS ({MAX_PIXELS})",
            info.columns, info.rows
        )));
    }
    if !matches!(info.samples_per_pixel, 1 | 3) {
        return Err(CodecError::BadFrame(format!(
            "unsupported samples_per_pixel {}",
            info.samples_per_pixel
        )));
    }
    if !matches!(info.bits_allocated, 8 | 16)
        || info.bits_stored == 0
        || info.bits_stored > info.bits_allocated
    {
        return Err(CodecError::BadFrame(format!(
            "unsupported bit depth {}/{}",
            info.bits_allocated, info.bits_stored
        )));
    }

    let spp = usize::from(info.samples_per_pixel);
    let bps = usize::from(info.bits_allocated / 8);
    let expected = npix * spp as u64 * bps as u64;
    if raw_pixels.len() as u64 != expected {
        return Err(CodecError::BadFrame(format!(
            "raw pixel length {} does not match expected {expected}",
            raw_pixels.len()
        )));
    }

    let big = !force_le && info.transfer_syntax == BIG_ENDIAN_TS;
    let mask = (1u32 << info.bits_stored) - 1;
    let sign_bit = 1u32 << (info.bits_stored - 1);
    let signed = !force_unsigned && info.pixel_representation == 1;

    let mut out = Vec::with_capacity(npix as usize * spp);
    if bps == 1 {
        for &b in raw_pixels {
            let word = u32::from(b) & mask;
            out.push(if signed && (word & sign_bit) != 0 {
                word as i32 - (1i32 << info.bits_stored)
            } else {
                word as i32
            });
        }
    } else {
        for chunk in raw_pixels.as_chunks::<2>().0 {
            let raw_u16 = if big {
                u16::from_be_bytes(*chunk)
            } else {
                u16::from_le_bytes(*chunk)
            };
            let word = u32::from(raw_u16) & mask;
            out.push(if signed && (word & sign_bit) != 0 {
                word as i32 - (1i32 << info.bits_stored)
            } else {
                word as i32
            });
        }
    }
    Ok(out)
}

/// Unpack little-endian decoded bytes from codecs whose byte width depends on `precision`.
fn unpack_decoded_le_bytes(
    decoded_bytes: &[u8],
    precision: u8,
    info: &FrameInfo,
    force_unsigned: bool,
) -> Result<Vec<i32>, CodecError> {
    let bps = if precision <= 8 { 1usize } else { 2usize };
    let expected_samples =
        usize::from(info.rows) * usize::from(info.columns) * usize::from(info.samples_per_pixel);
    let expected_len = expected_samples * bps;
    if decoded_bytes.len() != expected_len {
        return Err(CodecError::BadFrame(format!(
            "decoded byte length {} does not match expected {expected_len}",
            decoded_bytes.len()
        )));
    }

    let mask = (1u32 << info.bits_stored) - 1;
    let sign_bit = 1u32 << (info.bits_stored - 1);
    let signed = !force_unsigned && info.pixel_representation == 1;

    let mut out = Vec::with_capacity(expected_samples);
    if bps == 1 {
        for &b in decoded_bytes {
            let word = u32::from(b) & mask;
            out.push(if signed && (word & sign_bit) != 0 {
                word as i32 - (1i32 << info.bits_stored)
            } else {
                word as i32
            });
        }
    } else {
        for chunk in decoded_bytes.as_chunks::<2>().0 {
            let word = u32::from(u16::from_le_bytes(*chunk)) & mask;
            out.push(if signed && (word & sign_bit) != 0 {
                word as i32 - (1i32 << info.bits_stored)
            } else {
                word as i32
            });
        }
    }
    Ok(out)
}

fn verify_exact_samples(orig: &[i32], recon: &[i32]) -> Result<(), CodecError> {
    if orig.len() != recon.len() {
        return Err(CodecError::Encode(format!(
            "round-trip decoded {} samples, expected {}",
            recon.len(),
            orig.len()
        )));
    }
    for (idx, (&a, &b)) in orig.iter().zip(recon.iter()).enumerate() {
        if a != b {
            return Err(CodecError::Mismatch { at: idx });
        }
    }
    Ok(())
}

fn compute_error_metrics(
    orig: &[i32],
    recon: &[i32],
    bits_stored: u16,
) -> Result<(i32, f64), CodecError> {
    if orig.len() != recon.len() || orig.is_empty() {
        return Err(CodecError::Encode(format!(
            "round-trip sample count mismatch: decoded {}, expected {}",
            recon.len(),
            orig.len()
        )));
    }

    let mut max_err: i64 = 0;
    let mut sum_sq: f64 = 0.0;
    for (&a, &b) in orig.iter().zip(recon.iter()) {
        let diff = (i64::from(a) - i64::from(b)).abs();
        if diff > max_err {
            max_err = diff;
        }
        let d = diff as f64;
        sum_sq += d * d;
    }

    let mse = sum_sq / (orig.len() as f64);
    let psnr = if mse == 0.0 {
        f64::INFINITY
    } else {
        let peak = ((1u64 << bits_stored) - 1) as f64;
        20.0 * (peak / mse.sqrt()).log10()
    };
    let max_abs_error = max_err.min(i64::from(i32::MAX)) as i32;
    Ok((max_abs_error, psnr))
}

fn compression_ratio(raw_bytes: usize, compressed_bytes: usize) -> f64 {
    if compressed_bytes == 0 {
        0.0
    } else {
        raw_bytes as f64 / compressed_bytes as f64
    }
}

fn compress_lossless_verified(
    info: &FrameInfo,
    raw_pixels: &[u8],
    codec: LosslessCodec,
    attempts: u8,
) -> Result<CompressionReport, CodecError> {
    let raw_bytes = raw_pixels.len();

    let (transfer_syntax, bytes) = match codec {
        LosslessCodec::Htj2kRpcl => {
            if info.samples_per_pixel != 1 {
                return Err(CodecError::NotEligible(format!(
                    "HTJ2K RPCL requires 1 sample per pixel, got {}",
                    info.samples_per_pixel
                )));
            }
            let orig = samples(raw_pixels, info)?;
            let encoded = encode(&orig, info)?;
            let recon = decode_full(&encoded.codestream)?;
            verify_exact_samples(&orig, &recon)?;
            (HTJ2K_RPCL, encoded.codestream)
        }
        LosslessCodec::JpegLs => {
            let orig = unpack_interleaved_samples(info, raw_pixels, false, false)?;
            let encoded = encode_jpegls(raw_pixels, info, 0)?;
            let decoded = decode_jpegls(&encoded)?;
            if decoded.width != info.columns
                || decoded.height != info.rows
                || decoded.samples_per_pixel != info.samples_per_pixel
            {
                return Err(CodecError::Encode(
                    "JPEG-LS round-trip geometry mismatch".into(),
                ));
            }
            let recon = unpack_decoded_le_bytes(&decoded.pixels, decoded.precision, info, false)?;
            verify_exact_samples(&orig, &recon)?;
            (JPEGLS_LOSSLESS, encoded)
        }
        LosslessCodec::J2kPart1 => {
            let orig = unpack_interleaved_samples(info, raw_pixels, false, false)?;
            let encoded = encode_j2k_lossless(info, raw_pixels)?;
            let decoded = decode_j2k(&encoded)?;
            if decoded.width != u32::from(info.columns)
                || decoded.height != u32::from(info.rows)
                || decoded.components != info.samples_per_pixel
            {
                return Err(CodecError::Encode(
                    "J2K Part 1 round-trip geometry mismatch".into(),
                ));
            }
            verify_exact_samples(&orig, &decoded.samples)?;
            (J2K_LOSSLESS, encoded)
        }
        LosslessCodec::JpegLosslessSv1 => {
            let orig = unpack_interleaved_samples(info, raw_pixels, false, false)?;
            let encoded = encode_jpeg_lossless_sv1(info, raw_pixels)?;
            let decoded = decode_jpeg_lossless(&encoded)?;
            if decoded.width != info.columns
                || decoded.height != info.rows
                || decoded.samples_per_pixel != info.samples_per_pixel
            {
                return Err(CodecError::Encode(
                    "JPEG Lossless SV1 round-trip geometry mismatch".into(),
                ));
            }
            let recon = unpack_decoded_le_bytes(&decoded.pixels, decoded.precision, info, false)?;
            verify_exact_samples(&orig, &recon)?;
            (JPEG_LOSSLESS_SV1, encoded)
        }
        LosslessCodec::Rle => {
            let orig = unpack_interleaved_samples(info, raw_pixels, false, false)?;
            let encoded = encode_rle(raw_pixels, info)?;
            let decoded_le = decode_rle(&encoded, info)?;
            let recon = unpack_interleaved_samples(info, &decoded_le, false, true)?;
            verify_exact_samples(&orig, &recon)?;
            (RLE_LOSSLESS, encoded)
        }
    };

    let compressed_bytes = bytes.len();
    Ok(CompressionReport {
        transfer_syntax,
        bytes,
        raw_bytes,
        compressed_bytes,
        ratio: compression_ratio(raw_bytes, compressed_bytes),
        max_abs_error: 0,
        psnr_db: None,
        lossy: false,
        lossy_method: None,
        attempts,
    })
}

/// Compress a native DICOM frame according to `profile`, performing round-trip
/// decode verification (bit-exact for lossless, bounded error for near-lossless,
/// and PSNR-guarded adaptive quantization for lossy).
pub fn compress_frame_verified(
    info: &FrameInfo,
    raw_pixels: &[u8],
    profile: &CompressionProfile,
) -> Result<CompressionReport, CodecError> {
    match *profile {
        CompressionProfile::Lossless { codec } => {
            compress_lossless_verified(info, raw_pixels, codec, 1)
        }
        CompressionProfile::NearLosslessJpegLs { near } => {
            if near < 1 {
                return Err(CodecError::BadFrame(
                    "NearLosslessJpegLs requires near >= 1".into(),
                ));
            }
            let orig = unpack_interleaved_samples(info, raw_pixels, true, false)?;
            let encoded = encode_jpegls(raw_pixels, info, u16::from(near))?;
            let decoded = decode_jpegls(&encoded)?;
            if decoded.width != info.columns
                || decoded.height != info.rows
                || decoded.samples_per_pixel != info.samples_per_pixel
            {
                return Err(CodecError::Encode(
                    "JPEG-LS near-lossless round-trip geometry mismatch".into(),
                ));
            }
            let recon = unpack_decoded_le_bytes(&decoded.pixels, decoded.precision, info, true)?;
            let (max_abs_error, psnr) = compute_error_metrics(&orig, &recon, info.bits_stored)?;
            if max_abs_error > i32::from(near) {
                return Err(CodecError::Encode(format!(
                    "JPEG-LS near-lossless max error {max_abs_error} exceeds NEAR={near}"
                )));
            }
            let raw_bytes = raw_pixels.len();
            let compressed_bytes = encoded.len();
            Ok(CompressionReport {
                transfer_syntax: JPEGLS_NEAR_LOSSLESS,
                bytes: encoded,
                raw_bytes,
                compressed_bytes,
                ratio: compression_ratio(raw_bytes, compressed_bytes),
                max_abs_error,
                psnr_db: Some(psnr),
                lossy: true,
                lossy_method: Some("ISO_14495_1"),
                attempts: 1,
            })
        }
        CompressionProfile::LossyPsnrGuarded {
            codec,
            min_psnr_db,
            initial_qstep,
            min_qstep,
            max_attempts,
            fallback_to_lossless,
        } => {
            if !min_psnr_db.is_finite() {
                return Err(CodecError::BadFrame(format!(
                    "invalid min_psnr_db: {min_psnr_db}"
                )));
            }
            if !initial_qstep.is_finite() || initial_qstep <= 0.0 {
                return Err(CodecError::BadFrame(format!(
                    "invalid initial_qstep: {initial_qstep}"
                )));
            }
            if !min_qstep.is_finite() || min_qstep <= 0.0 {
                return Err(CodecError::BadFrame(format!(
                    "invalid min_qstep: {min_qstep}"
                )));
            }

            let orig = match codec {
                LossyCodec::Htj2kLossy => {
                    if info.samples_per_pixel != 1 {
                        return Err(CodecError::NotEligible(format!(
                            "HTJ2K Lossy requires 1 sample per pixel, got {}",
                            info.samples_per_pixel
                        )));
                    }
                    samples(raw_pixels, info)?
                }
                LossyCodec::J2kPart1Lossy => {
                    unpack_interleaved_samples(info, raw_pixels, false, false)?
                }
            };

            let total_attempts = max_attempts.max(1);
            let mut qstep = initial_qstep.max(min_qstep);
            let mut last_psnr = f64::NEG_INFINITY;

            for attempt in 1..=total_attempts {
                let (transfer_syntax, lossy_method, encoded, recon) = match codec {
                    LossyCodec::Htj2kLossy => {
                        let quality = (101.0 - (qstep * 1000.0)).round().clamp(1.0, 100.0) as u8;
                        let enc = encode_lossy(&orig, info, quality)?;
                        let dec = decode_full(&enc.codestream)?;
                        (HTJ2K_LOSSY, "ISO_15444_15", enc.codestream, dec)
                    }
                    LossyCodec::J2kPart1Lossy => {
                        let enc = encode_j2k_lossy(info, raw_pixels, J2kLossyOptions { qstep })?;
                        let dec = decode_j2k(&enc)?;
                        if dec.width != u32::from(info.columns)
                            || dec.height != u32::from(info.rows)
                            || dec.components != info.samples_per_pixel
                        {
                            return Err(CodecError::Encode(
                                "J2K Part 1 lossy round-trip geometry mismatch".into(),
                            ));
                        }
                        (J2K_LOSSY, "ISO_15444_1", enc, dec.samples)
                    }
                };

                let (max_abs_error, psnr) = compute_error_metrics(&orig, &recon, info.bits_stored)?;
                last_psnr = psnr;

                if psnr >= min_psnr_db {
                    let raw_bytes = raw_pixels.len();
                    let compressed_bytes = encoded.len();
                    return Ok(CompressionReport {
                        transfer_syntax,
                        bytes: encoded,
                        raw_bytes,
                        compressed_bytes,
                        ratio: compression_ratio(raw_bytes, compressed_bytes),
                        max_abs_error,
                        psnr_db: Some(psnr),
                        lossy: true,
                        lossy_method: Some(lossy_method),
                        attempts: attempt,
                    });
                }

                qstep = (qstep * 0.5).max(min_qstep);
            }

            if fallback_to_lossless {
                let fallback_codec = match codec {
                    LossyCodec::Htj2kLossy => LosslessCodec::Htj2kRpcl,
                    LossyCodec::J2kPart1Lossy => LosslessCodec::J2kPart1,
                };
                compress_lossless_verified(
                    info,
                    raw_pixels,
                    fallback_codec,
                    total_attempts.saturating_add(1),
                )
            } else {
                Err(CodecError::Encode(format!(
                    "lossy compression failed to reach {min_psnr_db:.2} dB after {total_attempts} attempts (last PSNR {last_psnr:.2} dB)"
                )))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::EXPLICIT_VR_LE;

    fn make_ct_12bit(rows: u16, cols: u16) -> (FrameInfo, Vec<u8>) {
        let info = FrameInfo {
            rows,
            columns: cols,
            bits_allocated: 16,
            bits_stored: 12,
            samples_per_pixel: 1,
            pixel_representation: 0,
            photometric_interpretation: "MONOCHROME2".into(),
            transfer_syntax: EXPLICIT_VR_LE.into(),
            rescale_slope: 1.0,
            rescale_intercept: -1024.0,
            window_center: Some(40.0),
            window_width: Some(400.0),
        };
        let mut raw = Vec::with_capacity(usize::from(rows) * usize::from(cols) * 2);
        for y in 0..usize::from(rows) {
            for x in 0..usize::from(cols) {
                // Smooth anatomical-like gradient plus fine detail so lossy quantization is measurable.
                let base = ((x * 37 + y * 29) % 3000) as u16;
                let detail = (((x ^ y) * 17) % 1000) as u16;
                let val = (base + detail).min(4095);
                raw.extend_from_slice(&val.to_le_bytes());
            }
        }
        (info, raw)
    }

    #[test]
    fn all_five_lossless_codecs_verified() {
        let (info, raw) = make_ct_12bit(32, 32);
        let cases = [
            (LosslessCodec::Htj2kRpcl, HTJ2K_RPCL),
            (LosslessCodec::JpegLs, JPEGLS_LOSSLESS),
            (LosslessCodec::J2kPart1, J2K_LOSSLESS),
            (LosslessCodec::JpegLosslessSv1, JPEG_LOSSLESS_SV1),
            (LosslessCodec::Rle, RLE_LOSSLESS),
        ];

        for (codec, expected_ts) in cases {
            let report =
                compress_frame_verified(&info, &raw, &CompressionProfile::Lossless { codec })
                    .unwrap_or_else(|e| panic!("codec {codec:?} failed: {e}"));
            assert_eq!(report.transfer_syntax, expected_ts);
            assert_eq!(report.raw_bytes, raw.len());
            assert_eq!(report.compressed_bytes, report.bytes.len());
            assert!(report.compressed_bytes > 0);
            assert!(report.ratio > 0.0);
            assert_eq!(report.max_abs_error, 0);
            assert_eq!(report.psnr_db, None);
            assert!(!report.lossy);
            assert_eq!(report.lossy_method, None);
            assert_eq!(report.attempts, 1);
            assert_eq!(report.dicom_lossy_tags(), None);
        }
    }

    #[test]
    fn near_lossless_jpegls_bounded_error_and_tags() {
        let (info, raw) = make_ct_12bit(32, 32);

        // near == 0 is rejected for NearLosslessJpegLs.
        assert!(matches!(
            compress_frame_verified(
                &info,
                &raw,
                &CompressionProfile::NearLosslessJpegLs { near: 0 }
            ),
            Err(CodecError::BadFrame(_))
        ));

        let report = compress_frame_verified(
            &info,
            &raw,
            &CompressionProfile::NearLosslessJpegLs { near: 3 },
        )
        .unwrap();
        assert_eq!(report.transfer_syntax, JPEGLS_NEAR_LOSSLESS);
        assert!(report.max_abs_error <= 3);
        assert!(report.psnr_db.is_some());
        assert!(report.lossy);
        assert_eq!(report.lossy_method, Some("ISO_14495_1"));
        assert_eq!(report.attempts, 1);

        let tags = report.dicom_lossy_tags().expect("lossy tags present");
        assert_eq!(tags.lossy_image_compression, "01");
        assert_eq!(tags.lossy_image_compression_method, "ISO_14495_1");
        assert_eq!(
            tags.lossy_image_compression_ratio,
            format!("{:.2}", report.ratio)
        );
    }

    #[test]
    fn lossy_psnr_guarded_adaptive_retry_j2k_and_htj2k() {
        let (info, raw) = make_ct_12bit(64, 64);

        // Start with a coarse qstep so attempt 1 falls below min_psnr_db and retries succeed.
        let j2k_profile = CompressionProfile::LossyPsnrGuarded {
            codec: LossyCodec::J2kPart1Lossy,
            min_psnr_db: 45.0,
            initial_qstep: 0.25,
            min_qstep: 0.001,
            max_attempts: 8,
            fallback_to_lossless: false,
        };
        let j2k_report = compress_frame_verified(&info, &raw, &j2k_profile).unwrap();
        assert_eq!(j2k_report.transfer_syntax, J2K_LOSSY);
        assert!(j2k_report.lossy);
        assert!(
            j2k_report.attempts > 1,
            "expected adaptive retry (attempts > 1), got {}",
            j2k_report.attempts
        );
        assert!(j2k_report.psnr_db.unwrap() >= 45.0);
        let j2k_tags = j2k_report.dicom_lossy_tags().unwrap();
        assert_eq!(j2k_tags.lossy_image_compression, "01");
        assert_eq!(j2k_tags.lossy_image_compression_method, "ISO_15444_1");

        // HTJ2K lossy adaptive retry as well.
        let htj_profile = CompressionProfile::LossyPsnrGuarded {
            codec: LossyCodec::Htj2kLossy,
            min_psnr_db: 45.0,
            initial_qstep: 0.10,
            min_qstep: 0.001,
            max_attempts: 8,
            fallback_to_lossless: false,
        };
        let htj_report = compress_frame_verified(&info, &raw, &htj_profile).unwrap();
        assert_eq!(htj_report.transfer_syntax, HTJ2K_LOSSY);
        assert!(htj_report.lossy);
        assert!(
            htj_report.attempts > 1,
            "expected adaptive retry for HTJ2K (attempts > 1), got {}",
            htj_report.attempts
        );
        assert!(htj_report.psnr_db.unwrap() >= 45.0);
        let htj_tags = htj_report.dicom_lossy_tags().unwrap();
        assert_eq!(htj_tags.lossy_image_compression, "01");
        assert_eq!(htj_tags.lossy_image_compression_method, "ISO_15444_15");
    }

    #[test]
    fn lossy_psnr_guarded_fallback_and_error() {
        let (info, raw) = make_ct_12bit(32, 32);

        // Impossible PSNR target with fallback_to_lossless = true -> falls back to bit-exact lossless.
        let fallback_j2k = CompressionProfile::LossyPsnrGuarded {
            codec: LossyCodec::J2kPart1Lossy,
            min_psnr_db: 200.0,
            initial_qstep: 0.10,
            min_qstep: 0.05,
            max_attempts: 2,
            fallback_to_lossless: true,
        };
        let report = compress_frame_verified(&info, &raw, &fallback_j2k).unwrap();
        assert_eq!(report.transfer_syntax, J2K_LOSSLESS);
        assert!(!report.lossy);
        assert_eq!(report.max_abs_error, 0);
        assert_eq!(report.dicom_lossy_tags(), None);
        assert_eq!(report.attempts, 3);

        // Same for HTJ2K -> falls back to HTJ2K_RPCL.
        let fallback_htj = CompressionProfile::LossyPsnrGuarded {
            codec: LossyCodec::Htj2kLossy,
            min_psnr_db: 200.0,
            initial_qstep: 0.10,
            min_qstep: 0.05,
            max_attempts: 2,
            fallback_to_lossless: true,
        };
        let report_htj = compress_frame_verified(&info, &raw, &fallback_htj).unwrap();
        assert_eq!(report_htj.transfer_syntax, HTJ2K_RPCL);
        assert!(!report_htj.lossy);
        assert_eq!(report_htj.max_abs_error, 0);
        assert_eq!(report_htj.dicom_lossy_tags(), None);

        // Impossible PSNR target with fallback_to_lossless = false -> returns CodecError::Encode.
        let fail_profile = CompressionProfile::LossyPsnrGuarded {
            codec: LossyCodec::J2kPart1Lossy,
            min_psnr_db: 200.0,
            initial_qstep: 0.10,
            min_qstep: 0.05,
            max_attempts: 2,
            fallback_to_lossless: false,
        };
        assert!(matches!(
            compress_frame_verified(&info, &raw, &fail_profile),
            Err(CodecError::Encode(_))
        ));
    }
}
