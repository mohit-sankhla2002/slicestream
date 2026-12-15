use openjph_core::codestream::Codestream;
use openjph_core::file::{MemInfile, MemOutfile};
use openjph_core::types::{Point, Size};
use slicestream_core::FrameInfo;

use crate::CodecError;
use crate::levels::decomposition_levels;
use crate::samples::{MAX_PIXELS, eligibility, samples};

/// Transfer syntax UID for HTJ2K Lossy (RPCL progressive).
pub const HTJ2K_LOSSY: &str = "1.2.840.10008.1.2.4.203";

/// A finished copy and where each resolution ends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Encoded {
    pub codestream: Vec<u8>,
    /// Byte length of the prefix that holds resolutions `0..=r`, one entry per
    /// resolution (lowest first). `ends.len() == levels + 1`; the last entry is
    /// `codestream.len()`.
    pub ends: Vec<u32>,
}

/// Decoded single-component pixel plane at a chosen resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedPlane {
    pub width: u32,
    pub height: u32,
    pub samples: Vec<i32>,
}

fn enc_err(e: impl std::fmt::Display) -> CodecError {
    CodecError::Encode(e.to_string())
}

fn encode_with_mode(
    samples: &[i32],
    info: &FrameInfo,
    reversible: bool,
    qstep: Option<f32>,
) -> Result<Encoded, CodecError> {
    let (w, h) = (info.columns as u32, info.rows as u32);
    if w == 0 || h == 0 {
        return Err(CodecError::Encode("empty frame".into()));
    }
    let total_pixels = u64::from(w) * u64::from(h);
    if total_pixels > MAX_PIXELS {
        return Err(CodecError::Encode(format!(
            "{w} x {h} is more than {MAX_PIXELS} pixels"
        )));
    }
    if samples.len() as u64 != total_pixels {
        return Err(CodecError::Encode(format!(
            "{} samples for {w}x{h}",
            samples.len()
        )));
    }
    if info.bits_stored == 0 || info.bits_stored > 38 {
        return Err(CodecError::Encode(format!(
            "invalid bits_stored {}",
            info.bits_stored
        )));
    }
    let levels = decomposition_levels(info.rows, info.columns);
    let mut cs = Codestream::new();
    let siz = cs.access_siz_mut();
    siz.set_image_extent(Point::new(w, h));
    siz.set_num_components(1);
    siz.set_comp_info(
        0,
        Point::new(1, 1),
        info.bits_stored as u32,
        info.pixel_representation == 1,
    );
    siz.set_tile_size(Size::new(w, h));
    let cod = cs.access_cod_mut();
    cod.set_num_decomposition(levels);
    cod.set_block_dims(64, 64);
    cod.set_reversible(reversible);
    cod.set_color_transform(false);
    cod.set_progression_order("RPCL").map_err(enc_err)?;
    if let Some(delta) = qstep {
        cs.access_qcd_mut().set_delta(delta);
    }
    cs.set_planar(0);
    cs.set_tilepart_divisions(0);
    cs.request_tlm_marker(true);

    let mut out = MemOutfile::new();
    cs.write_headers(&mut out, &[]).map_err(enc_err)?;
    for row in samples.chunks_exact(w as usize) {
        cs.exchange(row, 0).map_err(enc_err)?;
    }
    cs.flush(&mut out).map_err(enc_err)?;
    let codestream = out.get_data().to_vec();
    let ends = cs
        .resolution_ends()
        .ok_or_else(|| CodecError::Encode("no resolution ends reported".into()))?;
    if ends.len() != levels as usize + 1 || ends.last() != Some(&codestream.len()) {
        return Err(CodecError::Encode(format!(
            "resolution ends {ends:?} do not match {levels} levels / {} bytes",
            codestream.len()
        )));
    }
    let ends = ends
        .into_iter()
        .map(|e| u32::try_from(e).map_err(enc_err))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Encoded { codestream, ends })
}

/// Encode samples as lossless HTJ2K, RPCL, one tile, TLM marker.
pub fn encode(samples: &[i32], info: &FrameInfo) -> Result<Encoded, CodecError> {
    encode_with_mode(samples, info, true, None)
}

/// Encode samples as lossy HTJ2K (9/7 irreversible wavelet), RPCL, one tile, TLM marker.
pub fn encode_lossy(samples: &[i32], info: &FrameInfo, quality: u8) -> Result<Encoded, CodecError> {
    let qstep = f32::from(101 - quality.clamp(1, 100)) / 1000.0;
    encode_with_mode(samples, info, false, Some(qstep))
}

/// Decode a codestream at full resolution, one `i32` per pixel.
pub fn decode_full(codestream: &[u8]) -> Result<Vec<i32>, CodecError> {
    let mut cs = Codestream::new();
    let mut input = MemInfile::new(codestream);
    cs.read_headers(&mut input).map_err(enc_err)?;
    let extent = cs.access_siz().get_image_extent();
    let pixels = u64::from(extent.x) * u64::from(extent.y);
    if pixels > MAX_PIXELS {
        return Err(CodecError::Encode(format!(
            "{} x {} is more than {MAX_PIXELS} pixels",
            extent.x, extent.y
        )));
    }
    cs.create(&mut input).map_err(enc_err)?;
    // At most MAX_PIXELS, which fits a 32-bit usize.
    let mut out = Vec::with_capacity(pixels as usize);
    for _ in 0..extent.y {
        let line = cs
            .pull(0)
            .ok_or_else(|| CodecError::Encode("decoder ran out of lines".into()))?;
        out.extend_from_slice(&line);
    }
    Ok(out)
}

/// Downsample a full-resolution decoded plane by `2^skip` using block averaging.
fn downsample_plane(
    src: &[i32],
    src_w: u32,
    src_h: u32,
    skip: u32,
) -> Result<DecodedPlane, CodecError> {
    let step = 1usize
        .checked_shl(skip)
        .ok_or_else(|| CodecError::Encode("skip resolution shift overflow".into()))?;
    let dst_w = src_w.div_ceil(step as u32);
    let dst_h = src_h.div_ceil(step as u32);
    let sw = src_w as usize;
    let sh = src_h as usize;
    let mut out = Vec::with_capacity(dst_w as usize * dst_h as usize);

    for dy in 0..dst_h as usize {
        let y0 = dy * step;
        let y1 = (y0 + step).min(sh);
        for dx in 0..dst_w as usize {
            let x0 = dx * step;
            let x1 = (x0 + step).min(sw);
            let mut sum = 0i64;
            let mut count = 0i64;
            for y in y0..y1 {
                let row_off = y * sw;
                for &v in &src[row_off + x0..row_off + x1] {
                    sum += i64::from(v);
                    count += 1;
                }
            }
            let avg = if sum >= 0 {
                (sum + count / 2) / count
            } else {
                (sum - count / 2) / count
            };
            out.push(avg as i32);
        }
    }

    Ok(DecodedPlane {
        width: dst_w,
        height: dst_h,
        samples: out,
    })
}

/// Decode component 0 of an HTJ2K codestream (full or truncated RPCL prefix),
/// skipping `skip_res` highest decomposition levels.
pub fn decode_resolution(codestream: &[u8], skip_res: u32) -> Result<DecodedPlane, CodecError> {
    let mut cs = Codestream::new();
    let mut input = MemInfile::new(codestream);
    cs.read_headers(&mut input).map_err(enc_err)?;

    let extent = cs.access_siz().get_image_extent();
    let full_pixels = u64::from(extent.x) * u64::from(extent.y);
    if full_pixels == 0 || full_pixels > MAX_PIXELS {
        return Err(CodecError::Encode(format!(
            "{} x {} is invalid or exceeds {MAX_PIXELS} pixels",
            extent.x, extent.y
        )));
    }

    let levels = u32::from(cs.access_cod().get_num_decompositions());
    let skip = skip_res.min(levels);
    cs.restrict_input_resolution(skip, skip);
    let target_w = cs.access_siz().get_recon_width(0);
    let target_h = cs.access_siz().get_recon_height(0);

    cs.create(&mut input).map_err(enc_err)?;

    let mut width: Option<u32> = None;
    let mut height: u32 = 0;
    let mut samples = Vec::new();
    while let Some(row) = cs.pull(0) {
        let row_w = u32::try_from(row.len()).map_err(enc_err)?;
        if let Some(w) = width {
            if row_w != w {
                return Err(CodecError::Encode(format!(
                    "inconsistent decoded row width {row_w}, expected {w}"
                )));
            }
        } else {
            width = Some(row_w);
        }
        height = height
            .checked_add(1)
            .ok_or_else(|| CodecError::Encode("decoded height overflow".into()))?;
        let pixels = u64::from(row_w) * u64::from(height);
        if pixels > MAX_PIXELS {
            return Err(CodecError::Encode(format!(
                "{row_w} x {height} is more than {MAX_PIXELS} pixels"
            )));
        }
        samples.extend_from_slice(&row);
    }

    let pulled_w = width.ok_or_else(|| CodecError::Encode("decoder returned no lines".into()))?;
    if skip > 0 && (pulled_w != target_w || height != target_h) {
        return downsample_plane(&samples, pulled_w, height, skip);
    }

    Ok(DecodedPlane {
        width: pulled_w,
        height,
        samples,
    })
}

pub(crate) struct DecodedHtj2kPlanes {
    pub width: u32,
    pub height: u32,
    pub bit_depth: u32,
    pub planes: Vec<Vec<i32>>,
}

/// Decode all components of an HTJ2K codestream at full resolution.
pub(crate) fn decode_htj2k_planes(codestream: &[u8]) -> Result<DecodedHtj2kPlanes, CodecError> {
    let mut cs = Codestream::new();
    let mut input = MemInfile::new(codestream);
    cs.read_headers(&mut input).map_err(enc_err)?;
    let num_comps = cs.access_siz().get_num_components() as u32;
    if !matches!(num_comps, 1 | 3) {
        return Err(CodecError::BadFrame(format!(
            "unsupported HTJ2K component count {num_comps}"
        )));
    }
    let width = cs.access_siz().get_width(0);
    let height = cs.access_siz().get_height(0);
    let bit_depth = cs.access_siz().get_bit_depth(0);
    let pixels = u64::from(width) * u64::from(height);
    if pixels == 0 || pixels > MAX_PIXELS {
        return Err(CodecError::BadFrame(format!(
            "{width} x {height} is invalid or exceeds {MAX_PIXELS} pixels"
        )));
    }
    cs.create(&mut input).map_err(enc_err)?;
    let mut planes = vec![Vec::with_capacity(pixels as usize); num_comps as usize];
    for _ in 0..height {
        for (c, plane) in planes.iter_mut().enumerate() {
            let line = cs
                .pull(c as u32)
                .ok_or_else(|| CodecError::BadFrame("HTJ2K decoder ran out of lines".into()))?;
            plane.extend_from_slice(&line);
        }
    }
    Ok(DecodedHtj2kPlanes {
        width,
        height,
        bit_depth,
        planes,
    })
}

/// Encode a stored frame and prove the copy decodes to the same samples.
pub fn encode_verified(frame: &[u8], info: &FrameInfo) -> Result<Encoded, CodecError> {
    encode_verified_with(frame, info, |_| {})
}

/// [`encode_verified`] with `tamper` applied to the codestream before the
/// check. Tests only.
#[doc(hidden)]
pub fn encode_verified_with(
    frame: &[u8],
    info: &FrameInfo,
    tamper: impl FnOnce(&mut Vec<u8>),
) -> Result<Encoded, CodecError> {
    eligibility(info).map_err(|e| CodecError::NotEligible(e.0))?;
    let original = samples(frame, info)?;
    let mut encoded = encode(&original, info)?;
    tamper(&mut encoded.codestream);
    let decoded = decode_full(&encoded.codestream)?;
    if decoded.len() != original.len() {
        return Err(CodecError::Mismatch {
            at: decoded.len().min(original.len()),
        });
    }
    if let Some(at) = decoded.iter().zip(&original).position(|(a, b)| a != b) {
        return Err(CodecError::Mismatch { at });
    }
    Ok(encoded)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::check_conformance;

    fn info(rows: u16, cols: u16, signed: bool) -> FrameInfo {
        FrameInfo {
            rows,
            columns: cols,
            bits_allocated: 16,
            bits_stored: 16,
            samples_per_pixel: 1,
            pixel_representation: signed as u16,
            photometric_interpretation: "MONOCHROME2".into(),
            transfer_syntax: "1.2.840.10008.1.2.1".into(),
            rescale_slope: 1.0,
            rescale_intercept: 0.0,
            window_center: None,
            window_width: None,
        }
    }

    /// Deterministic noise-ish 16-bit frame (xorshift).
    fn noisy_frame(n: usize) -> Vec<u8> {
        let mut x = 0x9E3779B9u32;
        (0..n * 2)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 17;
                x ^= x << 5;
                (x >> 8) as u8
            })
            .collect()
    }

    #[test]
    fn tiny_frame_has_one_resolution() {
        let i = info(32, 32, false);
        let e = encode_verified(&noisy_frame(32 * 32), &i).unwrap();
        assert_eq!(e.ends, vec![e.codestream.len() as u32]);
    }

    #[test]
    fn round_trip_signed_16() {
        let i = info(512, 512, true);
        let frame = noisy_frame(512 * 512);
        let e = encode_verified(&frame, &i).unwrap();
        assert_eq!(e.ends.len(), 4);
    }

    #[test]
    fn round_trip_unsigned_16_full_range() {
        let i = info(256, 256, false);
        let e = encode_verified(&noisy_frame(256 * 256), &i).unwrap();
        assert_eq!(e.ends.len(), 3);
    }

    #[test]
    fn conformance_of_output() {
        let i = info(128, 200, false);
        let s = samples(&noisy_frame(128 * 200), &i).unwrap();
        assert_eq!(
            check_conformance(&encode(&s, &i).unwrap().codestream),
            Ok(())
        );
    }

    #[test]
    fn conformance_rejects_missing_tlm() {
        let i = info(128, 128, false);
        let s = samples(&noisy_frame(128 * 128), &i).unwrap();
        let cs = encode(&s, &i).unwrap().codestream;
        let mut pos = 2;
        while u16::from_be_bytes([cs[pos], cs[pos + 1]]) != 0xFF55 {
            pos += 2 + u16::from_be_bytes([cs[pos + 2], cs[pos + 3]]) as usize;
        }
        let len = 2 + u16::from_be_bytes([cs[pos + 2], cs[pos + 3]]) as usize;
        let mut stripped = cs[..pos].to_vec();
        stripped.extend_from_slice(&cs[pos + len..]);
        let err = check_conformance(&stripped).unwrap_err();
        assert!(err.contains("TLM"), "{err}");
    }

    #[test]
    fn verify_rejects_mismatch() {
        let i = info(128, 128, false);
        let r = encode_verified_with(&noisy_frame(128 * 128), &i, |cs| {
            let mid = cs.len() / 2;
            cs[mid] ^= 0xFF;
        });
        assert!(
            matches!(r, Err(CodecError::Mismatch { .. } | CodecError::Encode(_))),
            "{r:?}"
        );
    }

    #[test]
    fn ineligible_frame_is_rejected() {
        let mut i = info(8, 8, false);
        i.samples_per_pixel = 3;
        assert!(matches!(
            encode_verified(&[0; 8 * 8 * 2], &i),
            Err(CodecError::NotEligible(_))
        ));
    }

    #[test]
    fn encode_lossy_roundtrip_bounded_error() {
        let mut i = info(128, 128, false);
        i.bits_allocated = 8;
        i.bits_stored = 8;
        let orig: Vec<i32> = (0..128)
            .flat_map(|y| (0..128).map(move |x| (x * 2 + y * 2) % 256))
            .collect();

        let high_q = encode_lossy(&orig, &i, 95).unwrap();
        let low_q = encode_lossy(&orig, &i, 40).unwrap();
        assert!(low_q.codestream.len() <= high_q.codestream.len());

        let decoded = decode_full(&high_q.codestream).unwrap();
        assert_eq!(decoded.len(), orig.len());
        let mae: f64 = decoded
            .iter()
            .zip(&orig)
            .map(|(&a, &b)| f64::from((a - b).abs()))
            .sum::<f64>()
            / orig.len() as f64;
        assert!(mae < 5.0, "lossy MAE too large: {mae}");
    }

    #[test]
    fn decode_resolution_full_and_truncated_prefixes() {
        let mut i = info(256, 256, false);
        i.bits_stored = 12;
        let orig: Vec<i32> = (0..256)
            .flat_map(|y| (0..256).map(move |x| (x + y) * 8))
            .collect();
        let encoded = encode(&orig, &i).unwrap();
        assert_eq!(encoded.ends.len(), 3);

        let full = decode_resolution(&encoded.codestream, 0).unwrap();
        assert_eq!((full.width, full.height), (256, 256));
        assert_eq!(full.samples, orig);

        let half = decode_resolution(&encoded.codestream, 1).unwrap();
        assert_eq!((half.width, half.height), (128, 128));
        assert_eq!(half.samples.len(), 128 * 128);

        let quarter = decode_resolution(&encoded.codestream, 99).unwrap();
        assert_eq!((quarter.width, quarter.height), (64, 64));
        assert_eq!(quarter.samples.len(), 64 * 64);

        // Truncated RPCL prefixes: resolution 0 only -> 64x64, resolutions 0..=1 -> 128x128.
        let prefix0 = &encoded.codestream[..encoded.ends[0] as usize];
        let p0 = decode_resolution(prefix0, 2).unwrap();
        assert_eq!((p0.width, p0.height), (64, 64));
        assert_eq!(p0.samples.len(), 64 * 64);
        // Top-left vs bottom-right monotonicity preserved on gradient.
        assert!(p0.samples[0] < p0.samples[p0.samples.len() - 1]);

        let prefix1 = &encoded.codestream[..encoded.ends[1] as usize];
        let p1 = decode_resolution(prefix1, 1).unwrap();
        assert_eq!((p1.width, p1.height), (128, 128));
        assert_eq!(p1.samples.len(), 128 * 128);
        assert!(p1.samples[0] < p1.samples[p1.samples.len() - 1]);
    }
}
