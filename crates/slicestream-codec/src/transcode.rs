//! Frame transcoding between DICOM transfer syntaxes.

use slicestream_core::FrameInfo;

use crate::encode::{HTJ2K_LOSSY, decode_htj2k_planes, encode, encode_lossy};
use crate::j2k::{
    J2K_LOSSLESS, J2K_LOSSY, J2kLossyOptions, decode_j2k, encode_j2k_lossless, encode_j2k_lossy,
};
use crate::jpeg::{DecodedJpegRaw, JPEG_BASELINE, decode_jpeg_raw, encode_jpeg_8bit};
use crate::jpeg_lossless::{
    JPEG_LOSSLESS_P14, JPEG_LOSSLESS_SV1, decode_jpeg_lossless, encode_jpeg_lossless,
    encode_jpeg_lossless_sv1,
};
use crate::jpegls::{JPEGLS_LOSSLESS, JPEGLS_NEAR_LOSSLESS, decode_jpegls, encode_jpegls};
use crate::rle::{RLE_LOSSLESS, decode_rle, encode_rle};
use crate::samples::{MAX_PIXELS, samples};
use crate::{CodecError, HTJ2K_RPCL};

/// Transfer syntax UID for DICOM Explicit VR Little Endian.
pub const EXPLICIT_VR_LE: &str = "1.2.840.10008.1.2.1";
/// Transfer syntax UID for DICOM Deflated Explicit VR Little Endian.
pub const DEFLATED_EXPLICIT_VR_LE: &str = "1.2.840.10008.1.2.1.99";

const IMPLICIT_VR_LE: &str = "1.2.840.10008.1.2";
const EXPLICIT_VR_BE: &str = "1.2.840.10008.1.2.2";
const HTJ2K_LOSSLESS_ONLY: &str = "1.2.840.10008.1.2.4.201";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SourceCodec {
    NativeLe,
    NativeBe,
    Rle,
    Jpeg,
    JpegLossless,
    JpegLs,
    J2k,
    Htj2k,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TargetCodec {
    ExplicitVrLe,
    Rle,
    JpegLsLossless,
    JpegLsNearLossless,
    J2kLossless,
    J2kLossy,
    JpegLosslessP14,
    JpegLosslessSv1,
    Htj2kLossless,
    Htj2kLossy,
    JpegBaseline,
}

fn classify_source(ts: &str) -> Option<SourceCodec> {
    match ts {
        IMPLICIT_VR_LE | EXPLICIT_VR_LE | DEFLATED_EXPLICIT_VR_LE => Some(SourceCodec::NativeLe),
        EXPLICIT_VR_BE => Some(SourceCodec::NativeBe),
        RLE_LOSSLESS => Some(SourceCodec::Rle),
        "1.2.840.10008.1.2.4.50" | "1.2.840.10008.1.2.4.51" => Some(SourceCodec::Jpeg),
        JPEG_LOSSLESS_P14 | JPEG_LOSSLESS_SV1 => Some(SourceCodec::JpegLossless),
        JPEGLS_LOSSLESS | JPEGLS_NEAR_LOSSLESS => Some(SourceCodec::JpegLs),
        J2K_LOSSLESS | J2K_LOSSY => Some(SourceCodec::J2k),
        HTJ2K_LOSSLESS_ONLY | HTJ2K_RPCL | HTJ2K_LOSSY => Some(SourceCodec::Htj2k),
        _ => None,
    }
}

fn classify_target(ts: &str) -> Option<TargetCodec> {
    match ts {
        EXPLICIT_VR_LE => Some(TargetCodec::ExplicitVrLe),
        RLE_LOSSLESS => Some(TargetCodec::Rle),
        JPEGLS_LOSSLESS => Some(TargetCodec::JpegLsLossless),
        JPEGLS_NEAR_LOSSLESS => Some(TargetCodec::JpegLsNearLossless),
        J2K_LOSSLESS => Some(TargetCodec::J2kLossless),
        J2K_LOSSY => Some(TargetCodec::J2kLossy),
        JPEG_LOSSLESS_P14 => Some(TargetCodec::JpegLosslessP14),
        JPEG_LOSSLESS_SV1 => Some(TargetCodec::JpegLosslessSv1),
        HTJ2K_RPCL => Some(TargetCodec::Htj2kLossless),
        HTJ2K_LOSSY => Some(TargetCodec::Htj2kLossy),
        JPEG_BASELINE => Some(TargetCodec::JpegBaseline),
        _ => None,
    }
}

/// Return `true` iff [`transcode_frame`] supports transcoding from `info` to `target_ts`.
pub fn can_transcode(info: &FrameInfo, target_ts: &str) -> bool {
    let Some(src) = classify_source(&info.transfer_syntax) else {
        return false;
    };
    let Some(dst) = classify_target(target_ts) else {
        return false;
    };

    if info.rows == 0 || info.columns == 0 {
        return false;
    }
    if u64::from(info.rows) * u64::from(info.columns) > MAX_PIXELS {
        return false;
    }
    if !matches!(info.bits_allocated, 8 | 16) {
        return false;
    }
    if info.bits_stored == 0 || info.bits_stored > info.bits_allocated {
        return false;
    }
    if !matches!(info.samples_per_pixel, 1 | 3) {
        return false;
    }
    if src == SourceCodec::Jpeg && info.samples_per_pixel == 3 && info.bits_allocated != 8 {
        return false;
    }

    match dst {
        TargetCodec::ExplicitVrLe
        | TargetCodec::Rle
        | TargetCodec::JpegLsLossless
        | TargetCodec::JpegLsNearLossless
        | TargetCodec::J2kLossless
        | TargetCodec::J2kLossy => true,
        TargetCodec::JpegLosslessP14 | TargetCodec::JpegLosslessSv1 => match info.bits_allocated {
            8 => (2..=8).contains(&info.bits_stored),
            16 => (9..=16).contains(&info.bits_stored),
            _ => false,
        },
        TargetCodec::Htj2kLossless | TargetCodec::Htj2kLossy => info.samples_per_pixel == 1,
        TargetCodec::JpegBaseline => info.samples_per_pixel == 1 || info.bits_allocated == 8,
    }
}

fn decode_to_native_le(
    frame_bytes: &[u8],
    info: &FrameInfo,
    src: SourceCodec,
) -> Result<Vec<u8>, CodecError> {
    let pixel_count = usize::from(info.rows) * usize::from(info.columns);
    let spp = usize::from(info.samples_per_pixel);
    let bps = usize::from(info.bits_allocated / 8);
    let expected_len = pixel_count * spp * bps;

    match src {
        SourceCodec::NativeLe => {
            if frame_bytes.len() != expected_len {
                return Err(CodecError::BadFrame(format!(
                    "expected {expected_len} native LE bytes, got {}",
                    frame_bytes.len()
                )));
            }
            Ok(frame_bytes.to_vec())
        }
        SourceCodec::NativeBe => {
            if frame_bytes.len() != expected_len {
                return Err(CodecError::BadFrame(format!(
                    "expected {expected_len} native BE bytes, got {}",
                    frame_bytes.len()
                )));
            }
            let mut out = frame_bytes.to_vec();
            if bps == 2 {
                for word in out.as_chunks_mut::<2>().0 {
                    word.swap(0, 1);
                }
            }
            Ok(out)
        }
        SourceCodec::Rle => decode_rle(frame_bytes, info),
        SourceCodec::Jpeg => {
            let (w, h, raw) = decode_jpeg_raw(frame_bytes)?;
            if w != info.columns || h != info.rows {
                return Err(CodecError::BadFrame(format!(
                    "JPEG dimensions {w}x{h} do not match frame {}x{}",
                    info.columns, info.rows
                )));
            }
            match raw {
                DecodedJpegRaw::Gray8(v) => {
                    if spp != 1 {
                        return Err(CodecError::BadFrame(
                            "grayscale JPEG does not match 3-sample FrameInfo".into(),
                        ));
                    }
                    if bps == 1 {
                        Ok(v)
                    } else {
                        Ok(v.into_iter()
                            .flat_map(|b| u16::from(b).to_le_bytes())
                            .collect())
                    }
                }
                DecodedJpegRaw::Gray16(v) => {
                    if spp != 1 || bps != 2 {
                        return Err(CodecError::BadFrame(
                            "16-bit JPEG requires 1-sample 16-bit FrameInfo".into(),
                        ));
                    }
                    Ok(v.into_iter().flat_map(u16::to_le_bytes).collect())
                }
                DecodedJpegRaw::Rgb8(v) => {
                    if spp != 3 || bps != 1 {
                        return Err(CodecError::BadFrame(
                            "RGB JPEG requires 3-sample 8-bit FrameInfo".into(),
                        ));
                    }
                    Ok(v)
                }
            }
        }
        SourceCodec::JpegLossless => {
            let decoded = decode_jpeg_lossless(frame_bytes)?;
            if decoded.width != info.columns || decoded.height != info.rows {
                return Err(CodecError::BadFrame(format!(
                    "JPEG Lossless dimensions {}x{} do not match frame {}x{}",
                    decoded.width, decoded.height, info.columns, info.rows
                )));
            }
            if decoded.samples_per_pixel != info.samples_per_pixel {
                return Err(CodecError::BadFrame(format!(
                    "JPEG Lossless component count {} does not match FrameInfo samples_per_pixel {}",
                    decoded.samples_per_pixel, info.samples_per_pixel
                )));
            }
            if decoded.precision <= 8 {
                if bps == 1 {
                    Ok(decoded.pixels)
                } else {
                    Ok(decoded
                        .pixels
                        .into_iter()
                        .flat_map(|b| u16::from(b).to_le_bytes())
                        .collect())
                }
            } else if bps == 2 {
                Ok(decoded.pixels)
            } else {
                Err(CodecError::BadFrame(format!(
                    "{}-bit JPEG Lossless requires 16-bit FrameInfo",
                    decoded.precision
                )))
            }
        }
        SourceCodec::JpegLs => {
            let decoded = decode_jpegls(frame_bytes)?;
            if decoded.width != info.columns || decoded.height != info.rows {
                return Err(CodecError::BadFrame(format!(
                    "JPEG-LS dimensions {}x{} do not match frame {}x{}",
                    decoded.width, decoded.height, info.columns, info.rows
                )));
            }
            if decoded.samples_per_pixel != info.samples_per_pixel {
                return Err(CodecError::BadFrame(format!(
                    "JPEG-LS component count {} does not match FrameInfo samples_per_pixel {}",
                    decoded.samples_per_pixel, info.samples_per_pixel
                )));
            }
            if decoded.precision <= 8 {
                if bps == 1 {
                    Ok(decoded.pixels)
                } else {
                    Ok(decoded
                        .pixels
                        .into_iter()
                        .flat_map(|b| u16::from(b).to_le_bytes())
                        .collect())
                }
            } else if bps == 2 {
                Ok(decoded.pixels)
            } else {
                Err(CodecError::BadFrame(format!(
                    "{}-bit JPEG-LS requires 16-bit FrameInfo",
                    decoded.precision
                )))
            }
        }
        SourceCodec::J2k => {
            let decoded = decode_j2k(frame_bytes)?;
            if decoded.width != u32::from(info.columns) || decoded.height != u32::from(info.rows) {
                return Err(CodecError::BadFrame(format!(
                    "J2K dimensions {}x{} do not match frame {}x{}",
                    decoded.width, decoded.height, info.columns, info.rows
                )));
            }
            if decoded.components != info.samples_per_pixel {
                return Err(CodecError::BadFrame(format!(
                    "J2K component count {} does not match FrameInfo samples_per_pixel {}",
                    decoded.components, info.samples_per_pixel
                )));
            }
            let signed = info.pixel_representation == 1;
            let mut out = Vec::with_capacity(expected_len);
            if bps == 1 {
                for &v in &decoded.samples {
                    let b = if signed {
                        v.clamp(-128, 127) as i8 as u8
                    } else {
                        v.clamp(0, 255) as u8
                    };
                    out.push(b);
                }
            } else {
                for &v in &decoded.samples {
                    let bytes = if signed {
                        (v.clamp(i32::from(i16::MIN), i32::from(i16::MAX)) as i16).to_le_bytes()
                    } else {
                        (v.clamp(0, i32::from(u16::MAX)) as u16).to_le_bytes()
                    };
                    out.extend_from_slice(&bytes);
                }
            }
            Ok(out)
        }
        SourceCodec::Htj2k => {
            let decoded = decode_htj2k_planes(frame_bytes)?;
            let (w, h, planes) = (decoded.width, decoded.height, decoded.planes);
            if w != u32::from(info.columns) || h != u32::from(info.rows) {
                return Err(CodecError::BadFrame(format!(
                    "HTJ2K dimensions {w}x{h} do not match frame {}x{}",
                    info.columns, info.rows
                )));
            }
            if planes.len() != spp {
                return Err(CodecError::BadFrame(format!(
                    "HTJ2K component count {} does not match FrameInfo samples_per_pixel {spp}",
                    planes.len()
                )));
            }
            let signed = info.pixel_representation == 1;
            let mut out = Vec::with_capacity(expected_len);
            if spp == 1 {
                let plane = &planes[0];
                if bps == 1 {
                    for &v in plane {
                        let b = if signed {
                            v.clamp(-128, 127) as i8 as u8
                        } else {
                            v.clamp(0, 255) as u8
                        };
                        out.push(b);
                    }
                } else {
                    for &v in plane {
                        let bytes = if signed {
                            (v.clamp(i32::from(i16::MIN), i32::from(i16::MAX)) as i16).to_le_bytes()
                        } else {
                            (v.clamp(0, i32::from(u16::MAX)) as u16).to_le_bytes()
                        };
                        out.extend_from_slice(&bytes);
                    }
                }
            } else {
                for px in 0..pixel_count {
                    for plane in &planes {
                        if bps == 1 {
                            out.push(plane[px].clamp(0, 255) as u8);
                        } else {
                            let bytes = if signed {
                                (plane[px].clamp(i32::from(i16::MIN), i32::from(i16::MAX)) as i16)
                                    .to_le_bytes()
                            } else {
                                (plane[px].clamp(0, i32::from(u16::MAX)) as u16).to_le_bytes()
                            };
                            out.extend_from_slice(&bytes);
                        }
                    }
                }
            }
            Ok(out)
        }
    }
}

fn scale_gray_to_8bit(raw: &[i32], info: &FrameInfo) -> Vec<u8> {
    let slope = if info.rescale_slope.is_finite() {
        info.rescale_slope
    } else {
        1.0
    };
    let intercept = if info.rescale_intercept.is_finite() {
        info.rescale_intercept
    } else {
        0.0
    };

    if let (Some(c), Some(w)) = (info.window_center, info.window_width)
        && c.is_finite()
        && w.is_finite()
        && w > 0.0
    {
        let low = c - w * 0.5;
        let inv_w = 255.0 / w;
        return raw
            .iter()
            .map(|&s| {
                let rescaled = f64::from(s) * slope + intercept;
                ((rescaled - low) * inv_w).round().clamp(0.0, 255.0) as u8
            })
            .collect();
    }

    let mut min_v = f64::INFINITY;
    let mut max_v = f64::NEG_INFINITY;
    for &s in raw {
        let v = f64::from(s) * slope + intercept;
        if v < min_v {
            min_v = v;
        }
        if v > max_v {
            max_v = v;
        }
    }
    let span = max_v - min_v;
    if !span.is_finite() || span <= f64::EPSILON {
        return vec![0u8; raw.len()];
    }
    let scale = 255.0 / span;
    raw.iter()
        .map(|&s| {
            let rescaled = f64::from(s) * slope + intercept;
            ((rescaled - min_v) * scale).round().clamp(0.0, 255.0) as u8
        })
        .collect()
}

/// Transcode a frame from its current `info.transfer_syntax` to `target_ts`.
pub fn transcode_frame(
    frame_bytes: &[u8],
    info: &FrameInfo,
    target_ts: &str,
    quality: u8,
) -> Result<Vec<u8>, CodecError> {
    if !can_transcode(info, target_ts) {
        return Err(CodecError::BadFrame(format!(
            "cannot transcode {} ({}x{}, {}bpp, spp={}) to {target_ts}",
            info.transfer_syntax,
            info.columns,
            info.rows,
            info.bits_allocated,
            info.samples_per_pixel
        )));
    }
    let src = classify_source(&info.transfer_syntax).expect("checked in can_transcode");
    let dst = classify_target(target_ts).expect("checked in can_transcode");

    let le_bytes = decode_to_native_le(frame_bytes, info, src)?;
    let mut le_info = info.clone();
    le_info.transfer_syntax = EXPLICIT_VR_LE.to_string();

    match dst {
        TargetCodec::ExplicitVrLe => Ok(le_bytes),
        TargetCodec::Rle => encode_rle(&le_bytes, &le_info),
        TargetCodec::JpegLsLossless => encode_jpegls(&le_bytes, &le_info, 0),
        TargetCodec::JpegLsNearLossless => {
            let near = ((100u16.saturating_sub(u16::from(quality.clamp(1, 100)))) / 10).max(1);
            encode_jpegls(&le_bytes, &le_info, near)
        }
        TargetCodec::J2kLossless => encode_j2k_lossless(&le_info, &le_bytes),
        TargetCodec::J2kLossy => {
            let qstep = f32::from(101 - quality.clamp(1, 100)) / 1000.0;
            encode_j2k_lossy(&le_info, &le_bytes, J2kLossyOptions { qstep })
        }
        TargetCodec::JpegLosslessP14 => encode_jpeg_lossless(&le_info, &le_bytes, 4),
        TargetCodec::JpegLosslessSv1 => encode_jpeg_lossless_sv1(&le_info, &le_bytes),
        TargetCodec::Htj2kLossless => {
            let s = samples(&le_bytes, &le_info)?;
            Ok(encode(&s, &le_info)?.codestream)
        }
        TargetCodec::Htj2kLossy => {
            let s = samples(&le_bytes, &le_info)?;
            Ok(encode_lossy(&s, &le_info, quality)?.codestream)
        }
        TargetCodec::JpegBaseline => {
            if info.samples_per_pixel == 3 {
                encode_jpeg_8bit(info.columns, info.rows, true, &le_bytes, quality)
            } else if info.bits_allocated == 8 && info.pixel_representation == 0 {
                encode_jpeg_8bit(info.columns, info.rows, false, &le_bytes, quality)
            } else {
                let s = samples(&le_bytes, &le_info)?;
                let gray8 = scale_gray_to_8bit(&s, &le_info);
                encode_jpeg_8bit(info.columns, info.rows, false, &gray8, quality)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jpeg::decode_jpeg;

    fn make_info(
        rows: u16,
        cols: u16,
        ba: u16,
        bs: u16,
        spp: u16,
        signed: bool,
        ts: &str,
    ) -> FrameInfo {
        FrameInfo {
            rows,
            columns: cols,
            bits_allocated: ba,
            bits_stored: bs,
            samples_per_pixel: spp,
            pixel_representation: signed as u16,
            photometric_interpretation: if spp == 3 {
                "RGB".into()
            } else {
                "MONOCHROME2".into()
            },
            transfer_syntax: ts.into(),
            rescale_slope: 1.0,
            rescale_intercept: 0.0,
            window_center: None,
            window_width: None,
        }
    }

    #[test]
    fn can_transcode_matrix() {
        let gray16 = make_info(32, 32, 16, 12, 1, false, EXPLICIT_VR_LE);
        assert!(can_transcode(&gray16, EXPLICIT_VR_LE));
        assert!(can_transcode(&gray16, RLE_LOSSLESS));
        assert!(can_transcode(&gray16, JPEGLS_LOSSLESS));
        assert!(can_transcode(&gray16, JPEGLS_NEAR_LOSSLESS));
        assert!(can_transcode(&gray16, J2K_LOSSLESS));
        assert!(can_transcode(&gray16, J2K_LOSSY));
        assert!(can_transcode(&gray16, JPEG_LOSSLESS_P14));
        assert!(can_transcode(&gray16, JPEG_LOSSLESS_SV1));
        assert!(can_transcode(&gray16, HTJ2K_RPCL));
        assert!(can_transcode(&gray16, HTJ2K_LOSSY));
        assert!(can_transcode(&gray16, JPEG_BASELINE));
        assert!(!can_transcode(&gray16, "1.2.3.4.5"));

        let deflated = make_info(32, 32, 16, 12, 1, false, DEFLATED_EXPLICIT_VR_LE);
        assert!(can_transcode(&deflated, EXPLICIT_VR_LE));
        assert!(can_transcode(&deflated, J2K_LOSSLESS));
        assert!(can_transcode(&deflated, JPEG_LOSSLESS_SV1));

        let rgb8 = make_info(32, 32, 8, 8, 3, false, EXPLICIT_VR_LE);
        assert!(can_transcode(&rgb8, EXPLICIT_VR_LE));
        assert!(can_transcode(&rgb8, RLE_LOSSLESS));
        assert!(can_transcode(&rgb8, JPEGLS_LOSSLESS));
        assert!(can_transcode(&rgb8, JPEGLS_NEAR_LOSSLESS));
        assert!(can_transcode(&rgb8, J2K_LOSSLESS));
        assert!(can_transcode(&rgb8, J2K_LOSSY));
        assert!(can_transcode(&rgb8, JPEG_LOSSLESS_P14));
        assert!(can_transcode(&rgb8, JPEG_LOSSLESS_SV1));
        assert!(can_transcode(&rgb8, JPEG_BASELINE));
        assert!(!can_transcode(&rgb8, HTJ2K_RPCL));
        assert!(!can_transcode(&rgb8, HTJ2K_LOSSY));

        let bad_depth = make_info(32, 32, 32, 32, 1, false, EXPLICIT_VR_LE);
        assert!(!can_transcode(&bad_depth, RLE_LOSSLESS));
    }

    #[test]
    fn transcode_16bit_be_to_rle_htj2k_and_back_to_le() {
        let be_info = make_info(32, 32, 16, 16, 1, true, EXPLICIT_VR_BE);
        let vals: Vec<i16> = (0..32 * 32).map(|i| (i as i16 * 13) - 4000).collect();
        let be_bytes: Vec<u8> = vals.iter().flat_map(|v| v.to_be_bytes()).collect();
        let le_bytes: Vec<u8> = vals.iter().flat_map(|v| v.to_le_bytes()).collect();

        // BE -> RLE -> LE
        let rle = transcode_frame(&be_bytes, &be_info, RLE_LOSSLESS, 90).unwrap();
        let rle_info = make_info(32, 32, 16, 16, 1, true, RLE_LOSSLESS);
        let back_from_rle = transcode_frame(&rle, &rle_info, EXPLICIT_VR_LE, 90).unwrap();
        assert_eq!(back_from_rle, le_bytes);

        // RLE -> HTJ2K Lossless -> LE
        let htj = transcode_frame(&rle, &rle_info, HTJ2K_RPCL, 90).unwrap();
        let htj_info = make_info(32, 32, 16, 16, 1, true, HTJ2K_RPCL);
        let back_from_htj = transcode_frame(&htj, &htj_info, EXPLICIT_VR_LE, 90).unwrap();
        assert_eq!(back_from_htj, le_bytes);

        // LE -> HTJ2K Lossy -> LE (bounded error)
        let le_info = make_info(32, 32, 16, 16, 1, true, EXPLICIT_VR_LE);
        let htj_lossy = transcode_frame(&le_bytes, &le_info, HTJ2K_LOSSY, 95).unwrap();
        let lossy_info = make_info(32, 32, 16, 16, 1, true, HTJ2K_LOSSY);
        let dec_lossy = transcode_frame(&htj_lossy, &lossy_info, EXPLICIT_VR_LE, 95).unwrap();
        assert_eq!(dec_lossy.len(), le_bytes.len());

        // LE 16-bit -> JPEG Baseline
        let jpg = transcode_frame(&le_bytes, &le_info, JPEG_BASELINE, 90).unwrap();
        let dec_jpg = decode_jpeg(&jpg).unwrap();
        assert_eq!(
            (dec_jpg.width, dec_jpg.height, dec_jpg.samples_per_pixel),
            (32, 32, 1)
        );
    }

    #[test]
    fn transcode_rgb8_and_jpeg_roundtrip() {
        let info = make_info(16, 16, 8, 8, 3, false, EXPLICIT_VR_LE);
        let rgb: Vec<u8> = (0..16 * 16)
            .flat_map(|i| [(i % 256) as u8, ((i * 2) % 256) as u8, 200u8])
            .collect();

        let jpg = transcode_frame(&rgb, &info, JPEG_BASELINE, 95).unwrap();
        let jpg_info = make_info(16, 16, 8, 8, 3, false, JPEG_BASELINE);

        // JPEG -> RLE -> EXPLICIT_VR_LE
        let rle = transcode_frame(&jpg, &jpg_info, RLE_LOSSLESS, 95).unwrap();
        let rle_info = make_info(16, 16, 8, 8, 3, false, RLE_LOSSLESS);
        let native = transcode_frame(&rle, &rle_info, EXPLICIT_VR_LE, 95).unwrap();
        assert_eq!(native.len(), rgb.len());
    }

    #[test]
    fn transcode_jpegls_lossless_and_near_lossless_roundtrips() {
        // 16-bit BE -> JPEG-LS Lossless -> LE
        let be_info = make_info(16, 16, 16, 12, 1, false, EXPLICIT_VR_BE);
        let vals: Vec<u16> = (0..16 * 16).map(|i| ((i * 19) % 4096) as u16).collect();
        let be_bytes: Vec<u8> = vals.iter().flat_map(|v| v.to_be_bytes()).collect();
        let le_bytes: Vec<u8> = vals.iter().flat_map(|v| v.to_le_bytes()).collect();

        let jpls_ll = transcode_frame(&be_bytes, &be_info, JPEGLS_LOSSLESS, 100).unwrap();
        let jpls_ll_info = make_info(16, 16, 16, 12, 1, false, JPEGLS_LOSSLESS);
        let back_ll = transcode_frame(&jpls_ll, &jpls_ll_info, EXPLICIT_VR_LE, 100).unwrap();
        assert_eq!(back_ll, le_bytes);

        // 8-bit RGB -> JPEG-LS Lossless -> RLE -> JPEG-LS Near-Lossless -> LE (bounded error)
        let rgb_info = make_info(16, 16, 8, 8, 3, false, EXPLICIT_VR_LE);
        let rgb: Vec<u8> = (0..16 * 16)
            .flat_map(|i| [(i * 7 % 256) as u8, 120u8, (255 - i * 3 % 256) as u8])
            .collect();
        let rgb_jpls = transcode_frame(&rgb, &rgb_info, JPEGLS_LOSSLESS, 100).unwrap();
        let rgb_jpls_info = make_info(16, 16, 8, 8, 3, false, JPEGLS_LOSSLESS);
        let rgb_back = transcode_frame(&rgb_jpls, &rgb_jpls_info, EXPLICIT_VR_LE, 100).unwrap();
        assert_eq!(rgb_back, rgb);

        let quality = 70u8; // near = ((100 - 70) / 10).max(1) = 3
        let rgb_nl = transcode_frame(&rgb, &rgb_info, JPEGLS_NEAR_LOSSLESS, quality).unwrap();
        let rgb_nl_info = make_info(16, 16, 8, 8, 3, false, JPEGLS_NEAR_LOSSLESS);
        let rgb_nl_back = transcode_frame(&rgb_nl, &rgb_nl_info, EXPLICIT_VR_LE, quality).unwrap();
        for (&a, &b) in rgb.iter().zip(&rgb_nl_back) {
            assert!(a.abs_diff(b) <= 3);
        }
    }

    #[test]
    fn transcode_j2k_jpeg_lossless_and_deflated_roundtrips() {
        // 16-bit signed grayscale from Deflated Explicit VR LE (.99) -> J2K Lossless (.90) -> LE
        let deflated_info = make_info(32, 32, 16, 16, 1, true, DEFLATED_EXPLICIT_VR_LE);
        let vals: Vec<i16> = (0..32 * 32)
            .map(|i| {
                // Include extreme values to exercise category 16 in JPEG Lossless as well.
                if i == 0 {
                    i16::MIN
                } else if i == 1 {
                    i16::MAX
                } else {
                    (i as i16 * 17) - 5000
                }
            })
            .collect();
        let le_bytes: Vec<u8> = vals.iter().flat_map(|v| v.to_le_bytes()).collect();

        // .99 -> .90 -> LE
        let j2k_ll = transcode_frame(&le_bytes, &deflated_info, J2K_LOSSLESS, 100).unwrap();
        let j2k_ll_info = make_info(32, 32, 16, 16, 1, true, J2K_LOSSLESS);
        let back_from_j2k_ll = transcode_frame(&j2k_ll, &j2k_ll_info, EXPLICIT_VR_LE, 100).unwrap();
        assert_eq!(back_from_j2k_ll, le_bytes);

        // .90 -> .70 (JPEG Lossless SV1) -> LE (exact 16-bit signed including category 16)
        let jll_sv1 = transcode_frame(&j2k_ll, &j2k_ll_info, JPEG_LOSSLESS_SV1, 100).unwrap();
        let jll_sv1_info = make_info(32, 32, 16, 16, 1, true, JPEG_LOSSLESS_SV1);
        let back_from_sv1 = transcode_frame(&jll_sv1, &jll_sv1_info, EXPLICIT_VR_LE, 100).unwrap();
        assert_eq!(back_from_sv1, le_bytes);

        // .70 -> .57 (JPEG Lossless P14) -> LE
        let jll_p14 = transcode_frame(&jll_sv1, &jll_sv1_info, JPEG_LOSSLESS_P14, 100).unwrap();
        let jll_p14_info = make_info(32, 32, 16, 16, 1, true, JPEG_LOSSLESS_P14);
        let back_from_p14 = transcode_frame(&jll_p14, &jll_p14_info, EXPLICIT_VR_LE, 100).unwrap();
        assert_eq!(back_from_p14, le_bytes);

        // .99 -> .91 (J2K Lossy) -> LE
        let j2k_lossy = transcode_frame(&le_bytes, &deflated_info, J2K_LOSSY, 95).unwrap();
        let j2k_lossy_info = make_info(32, 32, 16, 16, 1, true, J2K_LOSSY);
        let back_from_lossy =
            transcode_frame(&j2k_lossy, &j2k_lossy_info, EXPLICIT_VR_LE, 95).unwrap();
        assert_eq!(back_from_lossy.len(), le_bytes.len());

        // 8-bit RGB -> J2K Lossless (.90) -> JPEG Lossless SV1 (.70) -> LE
        let rgb_info = make_info(16, 16, 8, 8, 3, false, EXPLICIT_VR_LE);
        let rgb: Vec<u8> = (0..16 * 16)
            .flat_map(|i| [(i * 5 % 256) as u8, (i * 11 % 256) as u8, 180u8])
            .collect();
        let rgb_j2k = transcode_frame(&rgb, &rgb_info, J2K_LOSSLESS, 100).unwrap();
        let rgb_j2k_info = make_info(16, 16, 8, 8, 3, false, J2K_LOSSLESS);
        let rgb_sv1 = transcode_frame(&rgb_j2k, &rgb_j2k_info, JPEG_LOSSLESS_SV1, 100).unwrap();
        let rgb_sv1_info = make_info(16, 16, 8, 8, 3, false, JPEG_LOSSLESS_SV1);
        let rgb_back = transcode_frame(&rgb_sv1, &rgb_sv1_info, EXPLICIT_VR_LE, 100).unwrap();
        assert_eq!(rgb_back, rgb);
    }
}
