//! DICOM RLE Lossless compression and decompression (PS3.5 Annex G).

use slicestream_core::FrameInfo;

use crate::CodecError;
use crate::samples::MAX_PIXELS;

/// Transfer syntax UID for DICOM RLE Lossless.
pub const RLE_LOSSLESS: &str = "1.2.840.10008.1.2.5";

const BIG_ENDIAN_TS: &str = "1.2.840.10008.1.2.2";
const HEADER_LEN: usize = 64;
const MAX_SEGMENTS: usize = 15;

fn validate_frame_params(info: &FrameInfo) -> Result<(usize, usize, usize), CodecError> {
    if !matches!(info.bits_allocated, 8 | 16) {
        return Err(CodecError::BadFrame(format!(
            "RLE requires 8 or 16 bits allocated, got {}",
            info.bits_allocated
        )));
    }
    if !matches!(info.samples_per_pixel, 1 | 3) {
        return Err(CodecError::BadFrame(format!(
            "RLE requires 1 or 3 samples per pixel, got {}",
            info.samples_per_pixel
        )));
    }
    if info.rows == 0 || info.columns == 0 {
        return Err(CodecError::BadFrame("empty frame".into()));
    }
    let pixel_count = u64::from(info.rows) * u64::from(info.columns);
    if pixel_count > MAX_PIXELS {
        return Err(CodecError::BadFrame(format!(
            "{} x {} exceeds {MAX_PIXELS} pixels",
            info.columns, info.rows
        )));
    }
    let bytes_per_sample = (info.bits_allocated / 8) as usize;
    let spp = info.samples_per_pixel as usize;
    Ok((pixel_count as usize, spp, bytes_per_sample))
}

/// PackBits-encode one byte plane and pad to an even length with `0x00`.
fn packbits_encode_segment(plane: &[u8], out: &mut Vec<u8>) {
    let start_len = out.len();
    let mut pos = 0;
    let len = plane.len();

    while pos < len {
        // Count identical consecutive bytes starting at `pos` (up to 128).
        let first = plane[pos];
        let mut run = 1usize;
        while pos + run < len && run < 128 && plane[pos + run] == first {
            run += 1;
        }
        if run >= 2 {
            out.push((257 - run) as u8);
            out.push(first);
            pos += run;
            continue;
        }

        // Literal run: stop before a run of 3+ identical bytes (or at 128 bytes).
        let lit_start = pos;
        pos += 1;
        while pos < len && (pos - lit_start) < 128 {
            if pos + 2 < len && plane[pos] == plane[pos + 1] && plane[pos] == plane[pos + 2] {
                break;
            }
            pos += 1;
        }
        let lit_len = pos - lit_start;
        out.push((lit_len - 1) as u8);
        out.extend_from_slice(&plane[lit_start..pos]);
    }

    if !(out.len() - start_len).is_multiple_of(2) {
        out.push(0x00);
    }
}

/// Decode one PackBits-compressed segment into `expected_len` bytes.
fn packbits_decode_segment(segment: &[u8], expected_len: usize) -> Result<Vec<u8>, CodecError> {
    let mut out = Vec::with_capacity(expected_len);
    let mut pos = 0usize;

    while out.len() < expected_len {
        let ctrl = *segment
            .get(pos)
            .ok_or_else(|| CodecError::BadFrame("truncated RLE segment".into()))?;
        pos += 1;
        let n = ctrl as i8;

        if n >= 0 {
            let count = n as usize + 1;
            if out.len() + count > expected_len {
                return Err(CodecError::BadFrame(
                    "RLE literal run exceeds segment length".into(),
                ));
            }
            let end = pos
                .checked_add(count)
                .filter(|&e| e <= segment.len())
                .ok_or_else(|| CodecError::BadFrame("RLE literal run past segment end".into()))?;
            out.extend_from_slice(&segment[pos..end]);
            pos = end;
        } else if n == -128 {
            // 0x80 is a no-op in PackBits.
            continue;
        } else {
            let count = (-isize::from(n) + 1) as usize;
            if out.len() + count > expected_len {
                return Err(CodecError::BadFrame(
                    "RLE repeat run exceeds segment length".into(),
                ));
            }
            let val = *segment
                .get(pos)
                .ok_or_else(|| CodecError::BadFrame("truncated RLE repeat run".into()))?;
            pos += 1;
            out.resize(out.len() + count, val);
        }
    }

    Ok(out)
}

/// Encode uncompressed pixels into a DICOM RLE Lossless byte stream (PS3.5 Annex G).
///
/// For 16-bit samples, `native_bytes` is interpreted as big-endian when
/// `info.transfer_syntax == "1.2.840.10008.1.2.2"`, and little-endian otherwise.
pub fn encode_rle(native_bytes: &[u8], info: &FrameInfo) -> Result<Vec<u8>, CodecError> {
    let (pixel_count, spp, bytes_per_sample) = validate_frame_params(info)?;
    let expected_bytes = pixel_count * spp * bytes_per_sample;
    if native_bytes.len() != expected_bytes {
        return Err(CodecError::BadFrame(format!(
            "expected {expected_bytes} native bytes, got {}",
            native_bytes.len()
        )));
    }

    let num_segments = spp * bytes_per_sample;
    debug_assert!(num_segments <= MAX_SEGMENTS);

    let big_endian = info.transfer_syntax == BIG_ENDIAN_TS;
    let stride = spp * bytes_per_sample;

    let mut out = vec![0u8; HEADER_LEN];
    let mut offsets = [0u32; MAX_SEGMENTS];
    let mut plane = Vec::with_capacity(pixel_count);

    for (seg_idx, slot) in offsets.iter_mut().enumerate().take(num_segments) {
        let offset = u32::try_from(out.len())
            .map_err(|_| CodecError::Encode("RLE frame exceeds 4 GiB".into()))?;
        *slot = offset;

        plane.clear();
        let sample_idx = seg_idx / bytes_per_sample;
        let byte_in_sample = if bytes_per_sample == 1 {
            0
        } else {
            // Segment order is MSB plane first, then LSB plane.
            let is_msb = seg_idx.is_multiple_of(2);
            match (big_endian, is_msb) {
                (true, true) | (false, false) => 0,
                (true, false) | (false, true) => 1,
            }
        };
        let byte_offset = sample_idx * bytes_per_sample + byte_in_sample;
        for pixel in native_bytes.chunks_exact(stride) {
            plane.push(pixel[byte_offset]);
        }

        packbits_encode_segment(&plane, &mut out);
    }

    out[0..4].copy_from_slice(&(num_segments as u32).to_le_bytes());
    for (i, &off) in offsets.iter().enumerate() {
        let start = 4 + i * 4;
        out[start..start + 4].copy_from_slice(&off.to_le_bytes());
    }

    Ok(out)
}

/// Decode a DICOM RLE Lossless byte stream into native little-endian bytes.
pub fn decode_rle(rle_bytes: &[u8], info: &FrameInfo) -> Result<Vec<u8>, CodecError> {
    let (pixel_count, spp, bytes_per_sample) = validate_frame_params(info)?;
    if rle_bytes.len() < HEADER_LEN {
        return Err(CodecError::BadFrame(
            "RLE payload shorter than 64-byte header".into(),
        ));
    }

    let expected_segments = spp * bytes_per_sample;
    let num_segments =
        u32::from_le_bytes([rle_bytes[0], rle_bytes[1], rle_bytes[2], rle_bytes[3]]) as usize;
    if num_segments != expected_segments || num_segments > MAX_SEGMENTS {
        return Err(CodecError::BadFrame(format!(
            "RLE segment count {num_segments} does not match expected {expected_segments}"
        )));
    }

    let mut offsets = [0usize; MAX_SEGMENTS];
    for i in 0..num_segments {
        let base = 4 + i * 4;
        let off = u32::from_le_bytes([
            rle_bytes[base],
            rle_bytes[base + 1],
            rle_bytes[base + 2],
            rle_bytes[base + 3],
        ]) as usize;
        if off < HEADER_LEN || off > rle_bytes.len() {
            return Err(CodecError::BadFrame(format!(
                "RLE segment {i} offset {off} out of bounds (len={})",
                rle_bytes.len()
            )));
        }
        if i > 0 && off < offsets[i - 1] {
            return Err(CodecError::BadFrame(format!(
                "RLE segment {i} offset {off} precedes previous offset {}",
                offsets[i - 1]
            )));
        }
        offsets[i] = off;
    }

    let mut segments = Vec::with_capacity(num_segments);
    for i in 0..num_segments {
        let start = offsets[i];
        let end = if i + 1 < num_segments {
            offsets[i + 1]
        } else {
            rle_bytes.len()
        };
        segments.push(packbits_decode_segment(
            &rle_bytes[start..end],
            pixel_count,
        )?);
    }

    let stride = spp * bytes_per_sample;
    let mut out = vec![0u8; pixel_count * stride];

    if bytes_per_sample == 1 {
        for (px, dst) in out.chunks_exact_mut(stride).enumerate() {
            for (s, seg) in segments.iter().enumerate() {
                dst[s] = seg[px];
            }
        }
    } else {
        // Output native little-endian bytes: [LSB, MSB] for each sample.
        for (px, dst) in out.chunks_exact_mut(stride).enumerate() {
            for s in 0..spp {
                let msb = segments[2 * s][px];
                let lsb = segments[2 * s + 1][px];
                dst[2 * s] = lsb;
                dst[2 * s + 1] = msb;
            }
        }
    }

    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_info(rows: u16, cols: u16, ba: u16, spp: u16, ts: &str) -> FrameInfo {
        FrameInfo {
            rows,
            columns: cols,
            bits_allocated: ba,
            bits_stored: ba,
            samples_per_pixel: spp,
            pixel_representation: 0,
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
    fn roundtrip_8bit_grayscale() {
        let info = make_info(8, 16, 8, 1, "1.2.840.10008.1.2.1");
        let pixels: Vec<u8> = (0..(8 * 16)).map(|i| ((i * 17) % 256) as u8).collect();
        let encoded = encode_rle(&pixels, &info).unwrap();
        assert_eq!(u32::from_le_bytes(encoded[0..4].try_into().unwrap()), 1);
        assert_eq!(u32::from_le_bytes(encoded[4..8].try_into().unwrap()), 64);
        assert_eq!(encoded.len() % 2, 0);

        let decoded = decode_rle(&encoded, &info).unwrap();
        assert_eq!(decoded, pixels);
    }

    #[test]
    fn roundtrip_16bit_le_and_be_grayscale() {
        let le_info = make_info(8, 8, 16, 1, "1.2.840.10008.1.2.1");
        let be_info = make_info(8, 8, 16, 1, BIG_ENDIAN_TS);

        let values: Vec<u16> = (0..64).map(|i| 0x1200 + i * 37).collect();
        let le_bytes: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
        let be_bytes: Vec<u8> = values.iter().flat_map(|v| v.to_be_bytes()).collect();

        let enc_le = encode_rle(&le_bytes, &le_info).unwrap();
        let enc_be = encode_rle(&be_bytes, &be_info).unwrap();
        assert_eq!(enc_le, enc_be);
        assert_eq!(u32::from_le_bytes(enc_le[0..4].try_into().unwrap()), 2);

        assert_eq!(decode_rle(&enc_le, &le_info).unwrap(), le_bytes);
        assert_eq!(decode_rle(&enc_be, &be_info).unwrap(), le_bytes);
    }

    #[test]
    fn roundtrip_8bit_rgb() {
        let info = make_info(4, 6, 8, 3, "1.2.840.10008.1.2.1");
        let mut pixels = Vec::with_capacity(4 * 6 * 3);
        for i in 0..(4 * 6) {
            pixels.push((i * 5) as u8);
            pixels.push(128);
            pixels.push((255 - i * 3) as u8);
        }
        let encoded = encode_rle(&pixels, &info).unwrap();
        assert_eq!(u32::from_le_bytes(encoded[0..4].try_into().unwrap()), 3);
        let decoded = decode_rle(&encoded, &info).unwrap();
        assert_eq!(decoded, pixels);
    }

    #[test]
    fn repeat_and_literal_runs_over_128_bytes() {
        let info = make_info(1, 300, 8, 1, "1.2.840.10008.1.2.1");
        // 200 identical bytes + 100 distinct bytes.
        let mut pixels = vec![42u8; 200];
        pixels.extend((0..100).map(|i| i as u8));
        let encoded = encode_rle(&pixels, &info).unwrap();
        // Should compress well below 300 + 64 bytes.
        assert!(encoded.len() < 200, "len={}", encoded.len());
        let decoded = decode_rle(&encoded, &info).unwrap();
        assert_eq!(decoded, pixels);
    }

    #[test]
    fn decode_handles_noop_control_byte() {
        let info = make_info(1, 4, 8, 1, "1.2.840.10008.1.2.1");
        let mut rle = vec![0u8; 64];
        rle[0..4].copy_from_slice(&1u32.to_le_bytes());
        rle[4..8].copy_from_slice(&64u32.to_le_bytes());
        // 0x80 (no-op), literal 2 bytes [10, 20], 0x80 (no-op), repeat 2x 30.
        rle.extend_from_slice(&[0x80, 0x01, 10, 20, 0x80, 0xFF, 30, 0x00]);
        assert_eq!(decode_rle(&rle, &info).unwrap(), vec![10, 20, 30, 30]);
    }

    #[test]
    fn malformed_headers_and_lengths_return_bad_frame() {
        let info = make_info(2, 2, 8, 1, "1.2.840.10008.1.2.1");

        // Header too short
        assert!(matches!(
            decode_rle(&[0u8; 10], &info),
            Err(CodecError::BadFrame(_))
        ));

        // Segment count mismatch
        let mut bad_segs = vec![0u8; 64];
        bad_segs[0..4].copy_from_slice(&2u32.to_le_bytes());
        bad_segs[4..8].copy_from_slice(&64u32.to_le_bytes());
        assert!(matches!(
            decode_rle(&bad_segs, &info),
            Err(CodecError::BadFrame(_))
        ));

        // Offset < 64
        let mut bad_off_low = vec![0u8; 68];
        bad_off_low[0..4].copy_from_slice(&1u32.to_le_bytes());
        bad_off_low[4..8].copy_from_slice(&16u32.to_le_bytes());
        assert!(matches!(
            decode_rle(&bad_off_low, &info),
            Err(CodecError::BadFrame(_))
        ));

        // Offset past EOF
        let mut bad_off_high = vec![0u8; 68];
        bad_off_high[0..4].copy_from_slice(&1u32.to_le_bytes());
        bad_off_high[4..8].copy_from_slice(&999u32.to_le_bytes());
        assert!(matches!(
            decode_rle(&bad_off_high, &info),
            Err(CodecError::BadFrame(_))
        ));

        // Segment tries to decode more than pixel_count bytes (OOM / overflow guard)
        let mut overflow_seg = vec![0u8; 64];
        overflow_seg[0..4].copy_from_slice(&1u32.to_le_bytes());
        overflow_seg[4..8].copy_from_slice(&64u32.to_le_bytes());
        overflow_seg.extend_from_slice(&[0x81, 0xAA]); // repeat 128 times into 4-pixel frame
        assert!(matches!(
            decode_rle(&overflow_seg, &info),
            Err(CodecError::BadFrame(_))
        ));

        // Truncated literal
        let mut trunc_lit = vec![0u8; 64];
        trunc_lit[0..4].copy_from_slice(&1u32.to_le_bytes());
        trunc_lit[4..8].copy_from_slice(&64u32.to_le_bytes());
        trunc_lit.extend_from_slice(&[0x03, 1, 2]); // claims 4 bytes, only 2 present
        assert!(matches!(
            decode_rle(&trunc_lit, &info),
            Err(CodecError::BadFrame(_))
        ));

        // Wrong native buffer length on encode
        assert!(matches!(
            encode_rle(&[0u8; 3], &info),
            Err(CodecError::BadFrame(_))
        ));
    }
}
