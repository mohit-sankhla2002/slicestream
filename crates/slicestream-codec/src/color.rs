//! DICOM photometric interpretation conversions (`PALETTE COLOR`, `YBR_*`, planar `RGB`).

use crate::CodecError;

/// Descriptor for one channel of a DICOM Palette Color Lookup Table
/// (tags `(0028,1101)`–`(0028,1103)`).
///
/// Per DICOM PS3.3 C.7.6.3.1.5, an `entries` value of `0` represents `65536`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PaletteLutDescriptor {
    /// Number of entries in the LUT (`0` means `65536`).
    pub entries: usize,
    /// First input pixel value mapped to LUT entry `0`.
    pub first_mapped: i32,
    /// Number of bits per LUT entry (typically `8` or `16`).
    pub bits: u16,
}

impl PaletteLutDescriptor {
    /// Effective number of entries in the LUT (`0` maps to `65536`).
    #[must_use]
    pub const fn effective_entries(&self) -> usize {
        if self.entries == 0 {
            65_536
        } else {
            self.entries
        }
    }
}

/// RGB Palette Color Lookup Table for `PALETTE COLOR` photometric interpretation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaletteLut {
    pub red: (PaletteLutDescriptor, Vec<u16>),
    pub green: (PaletteLutDescriptor, Vec<u16>),
    pub blue: (PaletteLutDescriptor, Vec<u16>),
}

impl PaletteLut {
    /// Look up a pixel sample `index` across the red, green, and blue LUTs,
    /// clamping out-of-range indices to the first/last entry and scaling
    /// 16-bit LUT entries down to 8-bit (`v >> 8`).
    #[must_use]
    pub fn lookup(&self, index: i32) -> [u8; 3] {
        [
            lookup_channel(&self.red.0, &self.red.1, index),
            lookup_channel(&self.green.0, &self.green.1, index),
            lookup_channel(&self.blue.0, &self.blue.1, index),
        ]
    }
}

fn lookup_channel(desc: &PaletteLutDescriptor, data: &[u16], index: i32) -> u8 {
    if data.is_empty() {
        return 0;
    }
    let count = desc.effective_entries().min(data.len());
    let offset = if index <= desc.first_mapped {
        0
    } else {
        let diff = i64::from(index) - i64::from(desc.first_mapped);
        let max_idx = (count - 1) as i64;
        diff.min(max_idx) as usize
    };
    let val = data[offset];
    if desc.bits > 8 {
        let shift = desc.bits.min(16) - 8;
        (val >> shift) as u8
    } else {
        val.min(255) as u8
    }
}

/// Map indexed `PALETTE COLOR` pixel samples to interleaved 8-bit RGB.
#[must_use]
pub fn palette_to_rgb8(samples: &[i32], lut: &PaletteLut) -> Vec<u8> {
    let mut out = Vec::with_capacity(samples.len() * 3);
    for &s in samples {
        out.extend_from_slice(&lut.lookup(s));
    }
    out
}

fn checked_3ch_len(width: usize, height: usize) -> Result<(usize, usize), CodecError> {
    let pixel_count = width
        .checked_mul(height)
        .ok_or_else(|| CodecError::BadFrame(format!("dimensions {width}x{height} overflow")))?;
    let expected = pixel_count.checked_mul(3).ok_or_else(|| {
        CodecError::BadFrame(format!("3-channel size for {width}x{height} overflows"))
    })?;
    Ok((pixel_count, expected))
}

#[inline]
fn ybr_full_pixel(y: u8, cb: u8, cr: u8) -> [u8; 3] {
    let y = f64::from(y);
    let cb = f64::from(cb) - 128.0;
    let cr = f64::from(cr) - 128.0;
    let r = (y + 1.402 * cr).round().clamp(0.0, 255.0) as u8;
    let g = (y - 0.344136 * cb - 0.714136 * cr)
        .round()
        .clamp(0.0, 255.0) as u8;
    let b = (y + 1.772 * cb).round().clamp(0.0, 255.0) as u8;
    [r, g, b]
}

/// Convert `YBR_FULL` (interleaved or planar) to interleaved 8-bit RGB using
/// DICOM PS3.3 C.7.6.3.1.2 (ITU-R BT.601) equations.
pub fn ybr_full_to_rgb8(
    ybr: &[u8],
    width: usize,
    height: usize,
    planar: bool,
) -> Result<Vec<u8>, CodecError> {
    let (pixel_count, expected) = checked_3ch_len(width, height)?;
    if ybr.len() != expected {
        return Err(CodecError::BadFrame(format!(
            "YBR_FULL expected {expected} bytes for {width}x{height}, got {}",
            ybr.len()
        )));
    }
    let mut out = Vec::with_capacity(expected);
    if planar {
        let y_plane = &ybr[..pixel_count];
        let cb_plane = &ybr[pixel_count..2 * pixel_count];
        let cr_plane = &ybr[2 * pixel_count..];
        for i in 0..pixel_count {
            out.extend_from_slice(&ybr_full_pixel(y_plane[i], cb_plane[i], cr_plane[i]));
        }
    } else {
        for px in ybr.as_chunks::<3>().0 {
            out.extend_from_slice(&ybr_full_pixel(px[0], px[1], px[2]));
        }
    }
    Ok(out)
}

/// Convert `YBR_FULL_422` (`[Y1, Y2, Cb, Cr]` pixel pairs) to interleaved 8-bit RGB.
///
/// Handles both even widths and odd widths (supporting both row-padded
/// `height * ceil(width / 2) * 4` and packed `ceil(width * height / 2) * 4` layouts).
pub fn ybr_full_422_to_rgb8(
    ybr422: &[u8],
    width: usize,
    height: usize,
) -> Result<Vec<u8>, CodecError> {
    let (pixel_count, out_len) = checked_3ch_len(width, height)?;
    let row_pairs = width.div_ceil(2);
    let row_bytes = row_pairs
        .checked_mul(4)
        .ok_or_else(|| CodecError::BadFrame("YBR_FULL_422 row size overflow".into()))?;
    let row_padded_len = height
        .checked_mul(row_bytes)
        .ok_or_else(|| CodecError::BadFrame("YBR_FULL_422 frame size overflow".into()))?;
    let packed_len = pixel_count
        .div_ceil(2)
        .checked_mul(4)
        .ok_or_else(|| CodecError::BadFrame("YBR_FULL_422 packed size overflow".into()))?;

    let mut out = Vec::with_capacity(out_len);
    if ybr422.len() == row_padded_len {
        for row in ybr422.chunks_exact(row_bytes) {
            let mut x = 0;
            for pair in row.as_chunks::<4>().0 {
                let (y1, y2, cb, cr) = (pair[0], pair[1], pair[2], pair[3]);
                out.extend_from_slice(&ybr_full_pixel(y1, cb, cr));
                x += 1;
                if x < width {
                    out.extend_from_slice(&ybr_full_pixel(y2, cb, cr));
                    x += 1;
                }
            }
        }
        Ok(out)
    } else if ybr422.len() == packed_len {
        let mut emitted = 0;
        for pair in ybr422.as_chunks::<4>().0 {
            let (y1, y2, cb, cr) = (pair[0], pair[1], pair[2], pair[3]);
            if emitted < pixel_count {
                out.extend_from_slice(&ybr_full_pixel(y1, cb, cr));
                emitted += 1;
            }
            if emitted < pixel_count {
                out.extend_from_slice(&ybr_full_pixel(y2, cb, cr));
                emitted += 1;
            }
        }
        Ok(out)
    } else {
        Err(CodecError::BadFrame(format!(
            "YBR_FULL_422 expected {row_padded_len} (or {packed_len}) bytes for {width}x{height}, got {}",
            ybr422.len()
        )))
    }
}

#[inline]
fn ybr_ict_pixel(y: u8, cb: u8, cr: u8) -> [u8; 3] {
    let y = f64::from(y);
    let cb = f64::from(cb) - 128.0;
    let cr = f64::from(cr) - 128.0;
    let r = (y + 1.402 * cr).round().clamp(0.0, 255.0) as u8;
    let g = (y - 0.34413 * cb - 0.71414 * cr).round().clamp(0.0, 255.0) as u8;
    let b = (y + 1.772 * cb).round().clamp(0.0, 255.0) as u8;
    [r, g, b]
}

/// Convert `YBR_ICT` (JPEG 2000 Irreversible Color Transform, interleaved or planar)
/// with level-shifted `Cb`/`Cr` (`0..=255` centered at `128`) to interleaved 8-bit RGB.
pub fn ybr_ict_to_rgb8(
    ybr: &[u8],
    width: usize,
    height: usize,
    planar: bool,
) -> Result<Vec<u8>, CodecError> {
    let (pixel_count, expected) = checked_3ch_len(width, height)?;
    if ybr.len() != expected {
        return Err(CodecError::BadFrame(format!(
            "YBR_ICT expected {expected} bytes for {width}x{height}, got {}",
            ybr.len()
        )));
    }
    let mut out = Vec::with_capacity(expected);
    if planar {
        let y_plane = &ybr[..pixel_count];
        let cb_plane = &ybr[pixel_count..2 * pixel_count];
        let cr_plane = &ybr[2 * pixel_count..];
        for i in 0..pixel_count {
            out.extend_from_slice(&ybr_ict_pixel(y_plane[i], cb_plane[i], cr_plane[i]));
        }
    } else {
        for px in ybr.as_chunks::<3>().0 {
            out.extend_from_slice(&ybr_ict_pixel(px[0], px[1], px[2]));
        }
    }
    Ok(out)
}

#[inline]
fn ybr_rct_pixel(y: u8, cb: u8, cr: u8) -> [u8; 3] {
    let y = i32::from(y);
    let cb = i32::from(cb) - 128;
    let cr = i32::from(cr) - 128;
    let g = y - (cr + cb).div_euclid(4);
    let r = cr + g;
    let b = cb + g;
    [
        r.clamp(0, 255) as u8,
        g.clamp(0, 255) as u8,
        b.clamp(0, 255) as u8,
    ]
}

/// Convert `YBR_RCT` (JPEG 2000 Reversible Color Transform, interleaved or planar)
/// with level-shifted `Cb`/`Cr` (`0..=255` centered at `128`) to interleaved 8-bit RGB.
pub fn ybr_rct_to_rgb8(
    ybr: &[u8],
    width: usize,
    height: usize,
    planar: bool,
) -> Result<Vec<u8>, CodecError> {
    let (pixel_count, expected) = checked_3ch_len(width, height)?;
    if ybr.len() != expected {
        return Err(CodecError::BadFrame(format!(
            "YBR_RCT expected {expected} bytes for {width}x{height}, got {}",
            ybr.len()
        )));
    }
    let mut out = Vec::with_capacity(expected);
    if planar {
        let y_plane = &ybr[..pixel_count];
        let cb_plane = &ybr[pixel_count..2 * pixel_count];
        let cr_plane = &ybr[2 * pixel_count..];
        for i in 0..pixel_count {
            out.extend_from_slice(&ybr_rct_pixel(y_plane[i], cb_plane[i], cr_plane[i]));
        }
    } else {
        for px in ybr.as_chunks::<3>().0 {
            out.extend_from_slice(&ybr_rct_pixel(px[0], px[1], px[2]));
        }
    }
    Ok(out)
}

/// Convert planar RGB (`RRR...GGG...BBB...`) to interleaved RGB (`RGBRGB...`).
pub fn rgb_planar_to_interleaved(
    planar: &[u8],
    pixel_count: usize,
    bytes_per_sample: usize,
) -> Result<Vec<u8>, CodecError> {
    if bytes_per_sample == 0 {
        return Err(CodecError::BadFrame(
            "bytes_per_sample must be non-zero".into(),
        ));
    }
    let plane_bytes = pixel_count
        .checked_mul(bytes_per_sample)
        .ok_or_else(|| CodecError::BadFrame("planar RGB plane size overflow".into()))?;
    let expected = plane_bytes
        .checked_mul(3)
        .ok_or_else(|| CodecError::BadFrame("planar RGB total size overflow".into()))?;
    if planar.len() != expected {
        return Err(CodecError::BadFrame(format!(
            "planar RGB expected {expected} bytes, got {}",
            planar.len()
        )));
    }
    let r_plane = &planar[..plane_bytes];
    let g_plane = &planar[plane_bytes..2 * plane_bytes];
    let b_plane = &planar[2 * plane_bytes..];

    let mut out = Vec::with_capacity(expected);
    if bytes_per_sample == 1 {
        for i in 0..pixel_count {
            out.push(r_plane[i]);
            out.push(g_plane[i]);
            out.push(b_plane[i]);
        }
    } else {
        for i in 0..pixel_count {
            let start = i * bytes_per_sample;
            let end = start + bytes_per_sample;
            out.extend_from_slice(&r_plane[start..end]);
            out.extend_from_slice(&g_plane[start..end]);
            out.extend_from_slice(&b_plane[start..end]);
        }
    }
    Ok(out)
}

/// Convert interleaved 8-bit RGB to interleaved `YBR_FULL` using DICOM PS3.3 C.7.6.3.1.2
/// forward ITU-R BT.601 equations.
#[must_use]
pub fn rgb8_to_ybr_full(rgb: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(rgb.len());
    for px in rgb.as_chunks::<3>().0 {
        let r = f64::from(px[0]);
        let g = f64::from(px[1]);
        let b = f64::from(px[2]);
        let y = (0.2990 * r + 0.5870 * g + 0.1140 * b)
            .round()
            .clamp(0.0, 255.0) as u8;
        let cb = (-0.168736 * r - 0.331264 * g + 0.500000 * b + 128.0)
            .round()
            .clamp(0.0, 255.0) as u8;
        let cr = (0.500000 * r - 0.418688 * g - 0.081312 * b + 128.0)
            .round()
            .clamp(0.0, 255.0) as u8;
        out.push(y);
        out.push(cb);
        out.push(cr);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn palette_lut_8bit_and_clamping() {
        let desc = PaletteLutDescriptor {
            entries: 4,
            first_mapped: 10,
            bits: 8,
        };
        let lut = PaletteLut {
            red: (desc, vec![10, 50, 100, 200]),
            green: (desc, vec![20, 60, 110, 210]),
            blue: (desc, vec![30, 70, 120, 220]),
        };

        // Clamped below first_mapped
        assert_eq!(lut.lookup(-5), [10, 20, 30]);
        assert_eq!(lut.lookup(10), [10, 20, 30]);
        // In-range
        assert_eq!(lut.lookup(11), [50, 60, 70]);
        assert_eq!(lut.lookup(13), [200, 210, 220]);
        // Clamped above last entry
        assert_eq!(lut.lookup(14), [200, 210, 220]);
        assert_eq!(lut.lookup(1000), [200, 210, 220]);

        let rgb = palette_to_rgb8(&[0, 11, 12, 99], &lut);
        assert_eq!(
            rgb,
            vec![10, 20, 30, 50, 60, 70, 100, 110, 120, 200, 210, 220]
        );
    }

    #[test]
    fn palette_lut_16bit_scaling_and_zero_entries_65536() {
        let desc = PaletteLutDescriptor {
            entries: 0, // DICOM convention: 0 means 65536 entries
            first_mapped: 0,
            bits: 16,
        };
        assert_eq!(desc.effective_entries(), 65_536);

        let r: Vec<u16> = (0u32..65_536).map(|i| i as u16).collect();
        let g: Vec<u16> = (0u32..65_536).map(|i| (65_535 - i) as u16).collect();
        let b: Vec<u16> = vec![0x80FF; 65_536];
        let lut = PaletteLut {
            red: (desc, r),
            green: (desc, g),
            blue: (desc, b),
        };

        assert_eq!(lut.lookup(0), [0x00, 0xFF, 0x80]);
        assert_eq!(lut.lookup(0x1234), [0x12, 0xED, 0x80]);
        assert_eq!(lut.lookup(65_535), [0xFF, 0x00, 0x80]);
        assert_eq!(lut.lookup(70_000), [0xFF, 0x00, 0x80]);
    }

    #[test]
    fn ybr_full_interleaved_and_planar_round_trip() {
        let rgb = vec![
            0, 0, 0, // black
            255, 255, 255, // white
            255, 0, 0, // red
            0, 255, 0, // green
            0, 0, 255, // blue
            120, 180, 60, // arbitrary color
        ];
        let ybr = rgb8_to_ybr_full(&rgb);

        // Interleaved
        let back_interleaved = ybr_full_to_rgb8(&ybr, 3, 2, false).unwrap();
        for (a, b) in rgb.iter().zip(back_interleaved.iter()) {
            assert!(
                a.abs_diff(*b) <= 1,
                "interleaved round-trip diff > 1: expected {a}, got {b}"
            );
        }

        // Planar
        let n = 6;
        let mut planar = Vec::with_capacity(n * 3);
        for ch in 0..3 {
            for i in 0..n {
                planar.push(ybr[i * 3 + ch]);
            }
        }
        let back_planar = ybr_full_to_rgb8(&planar, 3, 2, true).unwrap();
        assert_eq!(back_planar, back_interleaved);

        // Wrong length rejected
        assert!(matches!(
            ybr_full_to_rgb8(&ybr[..5], 3, 2, false),
            Err(CodecError::BadFrame(_))
        ));
    }

    #[test]
    fn ybr_full_422_even_and_odd_widths() {
        // 4x1 neutral gray: [Y1, Y2, 128, 128]
        let ybr422_even = vec![10, 50, 128, 128, 150, 240, 128, 128];
        let rgb_even = ybr_full_422_to_rgb8(&ybr422_even, 4, 1).unwrap();
        assert_eq!(
            rgb_even,
            vec![10, 10, 10, 50, 50, 50, 150, 150, 150, 240, 240, 240]
        );

        // 3x2 odd width, row-padded (2 pairs per row = 16 bytes; 4th Y in each row ignored)
        let ybr422_odd_padded = vec![
            10, 20, 128, 128, 30, 255, 128, 128, // row 0: pixels 10, 20, 30
            40, 50, 128, 128, 60, 255, 128, 128, // row 1: pixels 40, 50, 60
        ];
        let rgb_odd_padded = ybr_full_422_to_rgb8(&ybr422_odd_padded, 3, 2).unwrap();
        assert_eq!(
            rgb_odd_padded,
            vec![
                10, 10, 10, 20, 20, 20, 30, 30, 30, 40, 40, 40, 50, 50, 50, 60, 60, 60
            ]
        );

        // 3x2 odd width, packed (3 pairs total = 12 bytes)
        let ybr422_odd_packed = vec![10, 20, 128, 128, 30, 40, 128, 128, 50, 60, 128, 128];
        let rgb_odd_packed = ybr_full_422_to_rgb8(&ybr422_odd_packed, 3, 2).unwrap();
        assert_eq!(rgb_odd_packed, rgb_odd_padded);

        // Invalid length
        assert!(matches!(
            ybr_full_422_to_rgb8(&[0u8; 5], 3, 2),
            Err(CodecError::BadFrame(_))
        ));
    }

    #[test]
    fn ybr_ict_interleaved_and_planar() {
        let rgb = vec![100, 150, 200, 50, 50, 50];
        let ybr = rgb8_to_ybr_full(&rgb);
        let back = ybr_ict_to_rgb8(&ybr, 2, 1, false).unwrap();
        for (a, b) in rgb.iter().zip(back.iter()) {
            assert!(a.abs_diff(*b) <= 1, "ICT diff > 1: {a} vs {b}");
        }

        let planar = vec![ybr[0], ybr[3], ybr[1], ybr[4], ybr[2], ybr[5]];
        let back_planar = ybr_ict_to_rgb8(&planar, 2, 1, true).unwrap();
        assert_eq!(back_planar, back);
    }

    #[test]
    fn ybr_rct_exact_inverse_interleaved_and_planar() {
        // Test RGB -> Forward RCT (level shifted +128) -> ybr_rct_to_rgb8 exact round-trip
        // Pixel 0: R=140, G=100, B=80 -> Y=(140+200+80)/4=105, Cb=-20+128=108, Cr=40+128=168
        // Pixel 1: R=60, G=90, B=130 -> Y=(60+180+130)/4=92, Cb=40+128=168, Cr=-30+128=98
        // Pixel 2: Gray 128,128,128 -> Y=128, Cb=128, Cr=128
        let ybr_interleaved = vec![105, 108, 168, 92, 168, 98, 128, 128, 128];
        let expected = vec![140, 100, 80, 60, 90, 130, 128, 128, 128];

        let rgb = ybr_rct_to_rgb8(&ybr_interleaved, 3, 1, false).unwrap();
        assert_eq!(rgb, expected);

        let ybr_planar = vec![105, 92, 128, 108, 168, 128, 168, 98, 128];
        let rgb_planar = ybr_rct_to_rgb8(&ybr_planar, 3, 1, true).unwrap();
        assert_eq!(rgb_planar, expected);

        assert!(matches!(
            ybr_rct_to_rgb8(&[0u8; 4], 3, 1, false),
            Err(CodecError::BadFrame(_))
        ));
    }

    #[test]
    fn rgb_planar_to_interleaved_8bit_and_16bit() {
        // 8-bit, 3 pixels
        let planar8 = vec![1, 2, 3, 10, 20, 30, 100, 200, 250];
        let inter8 = rgb_planar_to_interleaved(&planar8, 3, 1).unwrap();
        assert_eq!(inter8, vec![1, 10, 100, 2, 20, 200, 3, 30, 250]);

        // 16-bit, 2 pixels
        let planar16 = vec![
            1, 0, 2, 0, // R0, R1
            3, 0, 4, 0, // G0, G1
            5, 0, 6, 0, // B0, B1
        ];
        let inter16 = rgb_planar_to_interleaved(&planar16, 2, 2).unwrap();
        assert_eq!(inter16, vec![1, 0, 3, 0, 5, 0, 2, 0, 4, 0, 6, 0]);

        // Bad length and zero bytes_per_sample
        assert!(matches!(
            rgb_planar_to_interleaved(&planar8[..8], 3, 1),
            Err(CodecError::BadFrame(_))
        ));
        assert!(matches!(
            rgb_planar_to_interleaved(&[], 0, 0),
            Err(CodecError::BadFrame(_))
        ));
    }
}
