//! Pure-Rust ITU-T T.800 (ISO/IEC 15444-1) JPEG 2000 Part 1 codec.
//!
//! Supports:
//! - Lossless (`1.2.840.10008.1.2.4.90`): 5/3 reversible integer lifting DWT,
//!   Reversible Component Transform (RCT) for 3-component RGB, no-quantization `QCD`.
//! - Lossy (`1.2.840.10008.1.2.4.91`): 9/7 irreversible CDF floating-point lifting DWT,
//!   Irreversible Component Transform (ICT) for 3-component RGB, dead-zone scalar
//!   expounded quantization (`Sqcd = 2`).
//! - 8-bit and 12/16-bit (signed and unsigned), 1-component grayscale and 3-component RGB.

use slicestream_core::FrameInfo;

use crate::CodecError;
use crate::samples::MAX_PIXELS;

/// Transfer syntax UID for DICOM JPEG 2000 Image Compression (Lossless Only).
pub const J2K_LOSSLESS: &str = "1.2.840.10008.1.2.4.90";
/// Transfer syntax UID for DICOM JPEG 2000 Image Compression (Lossy / Irreversible).
pub const J2K_LOSSY: &str = "1.2.840.10008.1.2.4.91";

const BIG_ENDIAN_TS: &str = "1.2.840.10008.1.2.2";

// Standard ITU-T T.800 markers (second byte after 0xFF).
const MARKER_SOC: u8 = 0x4F;
const MARKER_SIZ: u8 = 0x51;
const MARKER_COD: u8 = 0x52;
const MARKER_COC: u8 = 0x53;
const MARKER_TLM: u8 = 0x55;
const MARKER_PLM: u8 = 0x57;
const MARKER_PLT: u8 = 0x58;
const MARKER_QCD: u8 = 0x5C;
const MARKER_QCC: u8 = 0x5D;
const MARKER_RGN: u8 = 0x5E;
const MARKER_POC: u8 = 0x5F;
const MARKER_PPM: u8 = 0x60;
const MARKER_PPT: u8 = 0x61;
const MARKER_CRG: u8 = 0x63;
const MARKER_COM: u8 = 0x64;
const MARKER_SOT: u8 = 0x90;
const MARKER_SOP: u8 = 0x91;
const MARKER_EPH: u8 = 0x92;
const MARKER_SOD: u8 = 0x93;
const MARKER_EOC: u8 = 0xD9;

/// Default codeblock dimension (64x64).
const CB_EXP: u8 = 6;
const CB_DIM: usize = 1 << CB_EXP;

/// Options controlling lossy JPEG 2000 Part 1 encoding.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct J2kLossyOptions {
    /// Relative quantization step size (smaller = higher quality, larger = heavier compression).
    /// Defaults to `0.02`.
    pub qstep: f32,
}

impl Default for J2kLossyOptions {
    fn default() -> Self {
        Self { qstep: 0.02 }
    }
}

/// Decoded JPEG 2000 Part 1 image frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedJ2k {
    /// Image width in pixels.
    pub width: u32,
    /// Image height in pixels.
    pub height: u32,
    /// Number of components (`1` for grayscale, `3` for RGB).
    pub components: u16,
    /// Bit depth stored per component (`1..=16`).
    pub bits_stored: u16,
    /// Whether sample values are signed (`true`) or unsigned (`false`).
    pub signed: bool,
    /// Interleaved sample values in row-major order:
    /// `samples[(y * width + x) * components + c]`.
    pub samples: Vec<i32>,
}

// ============================================================================
// Public entry points
// ============================================================================

/// Encode a native DICOM frame into an ITU-T T.800 lossless JPEG 2000 codestream (`.90`).
pub fn encode_j2k_lossless(info: &FrameInfo, raw_pixels: &[u8]) -> Result<Vec<u8>, CodecError> {
    encode_j2k_internal(info, raw_pixels, true, 0.0)
}

/// Encode a native DICOM frame into an ITU-T T.800 lossy JPEG 2000 codestream (`.91`).
pub fn encode_j2k_lossy(
    info: &FrameInfo,
    raw_pixels: &[u8],
    opts: J2kLossyOptions,
) -> Result<Vec<u8>, CodecError> {
    if !opts.qstep.is_finite() || opts.qstep <= 0.0 {
        return Err(CodecError::BadFrame(format!(
            "invalid J2K lossy qstep: {}",
            opts.qstep
        )));
    }
    encode_j2k_internal(info, raw_pixels, false, f64::from(opts.qstep))
}

/// Decode an ITU-T T.800 JPEG 2000 Part 1 codestream (lossless `.90` or lossy `.91`).
pub fn decode_j2k(codestream: &[u8]) -> Result<DecodedJ2k, CodecError> {
    let parsed = parse_codestream(codestream)?;
    let w = parsed.width as usize;
    let h = parsed.height as usize;
    let comps = parsed.components as usize;
    let nl = parsed.num_levels;

    let mut planes: Vec<Vec<f64>> = Vec::with_capacity(comps);
    let mut planes_i32: Vec<Vec<i32>> = Vec::with_capacity(comps);

    if parsed.reversible {
        for c in 0..comps {
            let mut sb_coeffs = Vec::with_capacity(parsed.subbands_per_comp(c).len());
            for sb_data in parsed.subbands_per_comp(c) {
                sb_coeffs.push(decode_subband_i32(sb_data)?);
            }
            let plane = idwt_2d_53(w, h, nl, &sb_coeffs)?;
            planes_i32.push(plane);
        }

        if parsed.mct && comps == 3 {
            inverse_rct(&mut planes_i32);
        }

        let bits = parsed.bits_stored;
        let signed = parsed.signed;
        let dc_shift = if signed { 0i32 } else { 1i32 << (bits - 1) };
        let (min_val, max_val) = sample_bounds(bits, signed);

        let mut interleaved = vec![0i32; w * h * comps];
        for i in 0..(w * h) {
            for (c, plane) in planes_i32.iter().enumerate() {
                let v = (plane[i] + dc_shift).clamp(min_val, max_val);
                interleaved[i * comps + c] = v;
            }
        }

        Ok(DecodedJ2k {
            width: parsed.width,
            height: parsed.height,
            components: parsed.components,
            bits_stored: parsed.bits_stored,
            signed: parsed.signed,
            samples: interleaved,
        })
    } else {
        for c in 0..comps {
            let mut sb_coeffs = Vec::with_capacity(parsed.subbands_per_comp(c).len());
            for sb_data in parsed.subbands_per_comp(c) {
                sb_coeffs.push(decode_subband_f64(sb_data, parsed.bits_stored)?);
            }
            let plane = idwt_2d_97(w, h, nl, &sb_coeffs)?;
            planes.push(plane);
        }

        if parsed.mct && comps == 3 {
            inverse_ict(&mut planes);
        }

        let bits = parsed.bits_stored;
        let signed = parsed.signed;
        let dc_shift = if signed {
            0.0_f64
        } else {
            f64::from(1i32 << (bits - 1))
        };
        let (min_val, max_val) = sample_bounds(bits, signed);

        let mut interleaved = vec![0i32; w * h * comps];
        for i in 0..(w * h) {
            for (c, plane) in planes.iter().enumerate() {
                let v = (plane[i] + dc_shift).round() as i32;
                interleaved[i * comps + c] = v.clamp(min_val, max_val);
            }
        }

        Ok(DecodedJ2k {
            width: parsed.width,
            height: parsed.height,
            components: parsed.components,
            bits_stored: parsed.bits_stored,
            signed: parsed.signed,
            samples: interleaved,
        })
    }
}

fn sample_bounds(bits_stored: u16, signed: bool) -> (i32, i32) {
    if signed {
        let half = 1i32 << (bits_stored - 1);
        (-half, half - 1)
    } else {
        (0, (1i32 << bits_stored) - 1)
    }
}

// ============================================================================
// Input validation & unpacking
// ============================================================================

fn unpack_pixels(info: &FrameInfo, raw_pixels: &[u8]) -> Result<Vec<Vec<i32>>, CodecError> {
    if info.rows == 0 || info.columns == 0 {
        return Err(CodecError::BadFrame("empty frame".into()));
    }
    let w = info.columns as usize;
    let h = info.rows as usize;
    let npix = u64::from(info.columns) * u64::from(info.rows);
    if npix > MAX_PIXELS {
        return Err(CodecError::BadFrame(format!(
            "{w}x{h} exceeds MAX_PIXELS ({MAX_PIXELS})"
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

    let comps = info.samples_per_pixel as usize;
    let bpp = (info.bits_allocated / 8) as usize;
    let expected = npix * comps as u64 * bpp as u64;
    if raw_pixels.len() as u64 != expected {
        return Err(CodecError::BadFrame(format!(
            "raw pixel length {} does not match expected {expected}",
            raw_pixels.len()
        )));
    }

    let big = info.transfer_syntax == BIG_ENDIAN_TS;
    let mask = (1u32 << info.bits_stored) - 1;
    let sign_bit = 1u32 << (info.bits_stored - 1);
    let signed = info.pixel_representation == 1;
    let count = w * h;

    let mut planes = vec![vec![0i32; count]; comps];
    let mut offset = 0usize;
    for i in 0..count {
        for plane in &mut planes {
            let word = match (bpp, big) {
                (1, _) => u32::from(raw_pixels[offset]),
                (_, false) => u32::from(u16::from_le_bytes([
                    raw_pixels[offset],
                    raw_pixels[offset + 1],
                ])),
                (_, true) => u32::from(u16::from_be_bytes([
                    raw_pixels[offset],
                    raw_pixels[offset + 1],
                ])),
            } & mask;
            offset += bpp;
            plane[i] = if signed && (word & sign_bit) != 0 {
                word as i32 - (1i32 << info.bits_stored)
            } else {
                word as i32
            };
        }
    }

    Ok(planes)
}

// ============================================================================
// Component transforms (Annex G)
// ============================================================================

fn forward_rct(planes: &mut [Vec<i32>]) {
    let n = planes[0].len();
    for i in 0..n {
        let r = planes[0][i];
        let g = planes[1][i];
        let b = planes[2][i];
        planes[0][i] = (r + 2 * g + b) >> 2;
        planes[1][i] = b - g;
        planes[2][i] = r - g;
    }
}

fn inverse_rct(planes: &mut [Vec<i32>]) {
    let n = planes[0].len();
    for i in 0..n {
        let y = planes[0][i];
        let cb = planes[1][i];
        let cr = planes[2][i];
        let g = y - ((cb + cr) >> 2);
        let r = cr + g;
        let b = cb + g;
        planes[0][i] = r;
        planes[1][i] = g;
        planes[2][i] = b;
    }
}

fn forward_ict(planes: &mut [Vec<f64>]) {
    let n = planes[0].len();
    for i in 0..n {
        let r = planes[0][i];
        let g = planes[1][i];
        let b = planes[2][i];
        planes[0][i] = 0.299 * r + 0.587 * g + 0.114 * b;
        planes[1][i] = -0.16875 * r - 0.33126 * g + 0.5 * b;
        planes[2][i] = 0.5 * r - 0.41869 * g - 0.08131 * b;
    }
}

fn inverse_ict(planes: &mut [Vec<f64>]) {
    let n = planes[0].len();
    for i in 0..n {
        let y = planes[0][i];
        let cb = planes[1][i];
        let cr = planes[2][i];
        planes[0][i] = y + 1.402 * cr;
        planes[1][i] = y - 0.34413 * cb - 0.71414 * cr;
        planes[2][i] = y + 1.772 * cb;
    }
}

// ============================================================================
// Subband geometry & decomposition levels
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SubbandOrient {
    Ll,
    Hl,
    Lh,
    Hh,
}

impl SubbandOrient {
    fn log2_gain(self) -> u8 {
        match self {
            Self::Ll => 0,
            Self::Hl | Self::Lh => 1,
            Self::Hh => 2,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct SubbandGeom {
    orient: SubbandOrient,
    level: u8,
    width: usize,
    height: usize,
}

fn choose_levels(w: usize, h: usize) -> u8 {
    let min_dim = w.min(h);
    let mut nl = 0u8;
    while nl < 5 && (min_dim >> nl) >= 4 {
        nl += 1;
    }
    nl
}

/// Compute subband geometries in standard T.800 order:
/// `LL_{N_L}`, then for `r = 1..=N_L` (`lev = N_L - r + 1`): `HL_lev`, `LH_lev`, `HH_lev`.
fn subband_geometries(w: usize, h: usize, nl: u8) -> Vec<SubbandGeom> {
    let mut dims = Vec::with_capacity(nl as usize + 1);
    let (mut cw, mut ch) = (w, h);
    dims.push((cw, ch));
    for _ in 0..nl {
        cw = cw.div_ceil(2);
        ch = ch.div_ceil(2);
        dims.push((cw, ch));
    }

    let mut geoms = Vec::with_capacity(1 + 3 * nl as usize);
    let (ll_w, ll_h) = dims[nl as usize];
    geoms.push(SubbandGeom {
        orient: SubbandOrient::Ll,
        level: nl,
        width: ll_w,
        height: ll_h,
    });

    for lev in (1..=nl).rev() {
        let (pw, ph) = dims[(lev - 1) as usize];
        let lw = pw.div_ceil(2);
        let hw = pw / 2;
        let lh = ph.div_ceil(2);
        let hh = ph / 2;
        geoms.push(SubbandGeom {
            orient: SubbandOrient::Hl,
            level: lev,
            width: hw,
            height: lh,
        });
        geoms.push(SubbandGeom {
            orient: SubbandOrient::Lh,
            level: lev,
            width: lw,
            height: hh,
        });
        geoms.push(SubbandGeom {
            orient: SubbandOrient::Hh,
            level: lev,
            width: hw,
            height: hh,
        });
    }

    geoms
}

// ============================================================================
// 5/3 Reversible Lifting DWT (Annex F.3.8.1)
// ============================================================================

fn fdwt_1d_53(src: &[i32], s: &mut [i32], d: &mut [i32]) {
    let n = src.len();
    if n == 0 {
        return;
    }
    if n == 1 {
        s[0] = src[0];
        return;
    }
    let sn = n.div_ceil(2);
    let dn = n / 2;
    for k in 0..sn {
        s[k] = src[2 * k];
    }
    for k in 0..dn {
        d[k] = src[2 * k + 1];
    }
    // Predict
    for k in 0..dn {
        let s_right = if k + 1 < sn { s[k + 1] } else { s[sn - 1] };
        d[k] -= (s[k] + s_right) >> 1;
    }
    // Update
    for k in 0..sn {
        let d_left = if k > 0 { d[k - 1] } else { d[0] };
        let d_right = if k < dn { d[k] } else { d[dn - 1] };
        s[k] += (d_left + d_right + 2) >> 2;
    }
}

fn idwt_1d_53(s: &mut [i32], d: &mut [i32], dst: &mut [i32]) {
    let n = dst.len();
    if n == 0 {
        return;
    }
    if n == 1 {
        dst[0] = s[0];
        return;
    }
    let sn = n.div_ceil(2);
    let dn = n / 2;
    // Undo update
    for k in 0..sn {
        let d_left = if k > 0 { d[k - 1] } else { d[0] };
        let d_right = if k < dn { d[k] } else { d[dn - 1] };
        s[k] -= (d_left + d_right + 2) >> 2;
    }
    // Undo predict
    for k in 0..dn {
        let s_right = if k + 1 < sn { s[k + 1] } else { s[sn - 1] };
        d[k] += (s[k] + s_right) >> 1;
    }
    for k in 0..sn {
        dst[2 * k] = s[k];
    }
    for k in 0..dn {
        dst[2 * k + 1] = d[k];
    }
}

fn fdwt_2d_53(plane: &[i32], w: usize, h: usize, nl: u8) -> Vec<Vec<i32>> {
    let mut cur = plane.to_vec();
    let (mut cw, mut ch) = (w, h);
    let mut detail_levels: Vec<(Vec<i32>, Vec<i32>, Vec<i32>)> = Vec::with_capacity(nl as usize);

    let max_len = w.max(h);
    let mut s_buf = vec![0i32; max_len.div_ceil(2)];
    let mut d_buf = vec![0i32; max_len / 2];
    let mut line_buf = vec![0i32; max_len];

    for _ in 0..nl {
        let lw = cw.div_ceil(2);
        let hw = cw / 2;
        let lh = ch.div_ceil(2);
        let hh = ch / 2;

        // T.800 Annex F: decoder 2D_SR applies HOR_SR then VER_SR, so forward
        // 2D_SD must apply VER_SD first, then HOR_SD.
        let mut vert = vec![0i32; cw * ch];
        for x in 0..cw {
            for y in 0..ch {
                line_buf[y] = cur[y * cw + x];
            }
            fdwt_1d_53(&line_buf[..ch], &mut s_buf[..lh], &mut d_buf[..hh]);
            for y in 0..lh {
                vert[y * cw + x] = s_buf[y];
            }
            for y in 0..hh {
                vert[(lh + y) * cw + x] = d_buf[y];
            }
        }

        // Horizontal pass
        let mut ll = vec![0i32; lw * lh];
        let mut hl = vec![0i32; hw * lh];
        let mut lh_sb = vec![0i32; lw * hh];
        let mut hh_sb = vec![0i32; hw * hh];

        for y in 0..ch {
            let row = &vert[y * cw..(y + 1) * cw];
            fdwt_1d_53(row, &mut s_buf[..lw], &mut d_buf[..hw]);
            if y < lh {
                ll[y * lw..(y + 1) * lw].copy_from_slice(&s_buf[..lw]);
                hl[y * hw..(y + 1) * hw].copy_from_slice(&d_buf[..hw]);
            } else {
                let hy = y - lh;
                lh_sb[hy * lw..(hy + 1) * lw].copy_from_slice(&s_buf[..lw]);
                hh_sb[hy * hw..(hy + 1) * hw].copy_from_slice(&d_buf[..hw]);
            }
        }

        detail_levels.push((hl, lh_sb, hh_sb));
        cur = ll;
        cw = lw;
        ch = lh;
    }

    let mut subbands = Vec::with_capacity(1 + 3 * nl as usize);
    subbands.push(cur);
    for (hl, lh_sb, hh_sb) in detail_levels.into_iter().rev() {
        subbands.push(hl);
        subbands.push(lh_sb);
        subbands.push(hh_sb);
    }
    subbands
}

fn idwt_2d_53(w: usize, h: usize, nl: u8, subbands: &[Vec<i32>]) -> Result<Vec<i32>, CodecError> {
    if subbands.len() != 1 + 3 * nl as usize {
        return Err(CodecError::BadFrame("subband count mismatch".into()));
    }
    let mut dims = Vec::with_capacity(nl as usize + 1);
    let (mut cw, mut ch) = (w, h);
    dims.push((cw, ch));
    for _ in 0..nl {
        cw = cw.div_ceil(2);
        ch = ch.div_ceil(2);
        dims.push((cw, ch));
    }

    let mut cur = subbands[0].clone();
    let max_len = w.max(h);
    let mut s_buf = vec![0i32; max_len.div_ceil(2)];
    let mut d_buf = vec![0i32; max_len / 2];
    let mut line_buf = vec![0i32; max_len];

    for step in 0..nl as usize {
        let lev = nl as usize - step;
        let (pw, ph) = dims[lev - 1];
        let lw = pw.div_ceil(2);
        let hw = pw / 2;
        let lh = ph.div_ceil(2);
        let hh = ph / 2;

        let hl = &subbands[1 + 3 * step];
        let lh_sb = &subbands[2 + 3 * step];
        let hh_sb = &subbands[3 + 3 * step];

        // T.800 Figure F.3: HOR_SR first
        let mut vert = vec![0i32; pw * ph];
        for y in 0..ph {
            if y < lh {
                s_buf[..lw].copy_from_slice(&cur[y * lw..(y + 1) * lw]);
                d_buf[..hw].copy_from_slice(&hl[y * hw..(y + 1) * hw]);
            } else {
                let hy = y - lh;
                s_buf[..lw].copy_from_slice(&lh_sb[hy * lw..(hy + 1) * lw]);
                d_buf[..hw].copy_from_slice(&hh_sb[hy * hw..(hy + 1) * hw]);
            }
            idwt_1d_53(
                &mut s_buf[..lw],
                &mut d_buf[..hw],
                &mut vert[y * pw..(y + 1) * pw],
            );
        }

        // T.800 Figure F.3: VER_SR second
        let mut out = vec![0i32; pw * ph];
        for x in 0..pw {
            for y in 0..lh {
                s_buf[y] = vert[y * pw + x];
            }
            for y in 0..hh {
                d_buf[y] = vert[(lh + y) * pw + x];
            }
            idwt_1d_53(&mut s_buf[..lh], &mut d_buf[..hh], &mut line_buf[..ph]);
            for y in 0..ph {
                out[y * pw + x] = line_buf[y];
            }
        }
        cur = out;
    }

    Ok(cur)
}

// ============================================================================
// 9/7 Irreversible CDF Lifting DWT (Annex F.3.8.2, Table F.4)
// ============================================================================

const CDF97_ALPHA: f64 = -1.586_134_342_059_924;
const CDF97_BETA: f64 = -0.052_980_118_572_961;
const CDF97_GAMMA: f64 = 0.882_911_075_530_934;
const CDF97_DELTA: f64 = 0.443_506_852_043_971;
const CDF97_K: f64 = 1.230_174_104_914_001;
const CDF97_INV_K: f64 = 1.0 / CDF97_K;

fn fdwt_1d_97(src: &[f64], s: &mut [f64], d: &mut [f64]) {
    let n = src.len();
    if n == 0 {
        return;
    }
    if n == 1 {
        s[0] = src[0];
        return;
    }
    let sn = n.div_ceil(2);
    let dn = n / 2;
    for k in 0..sn {
        s[k] = src[2 * k];
    }
    for k in 0..dn {
        d[k] = src[2 * k + 1];
    }
    // Step 1
    for k in 0..dn {
        let s_right = if k + 1 < sn { s[k + 1] } else { s[sn - 1] };
        d[k] += CDF97_ALPHA * (s[k] + s_right);
    }
    // Step 2
    for k in 0..sn {
        let d_left = if k > 0 { d[k - 1] } else { d[0] };
        let d_right = if k < dn { d[k] } else { d[dn - 1] };
        s[k] += CDF97_BETA * (d_left + d_right);
    }
    // Step 3
    for k in 0..dn {
        let s_right = if k + 1 < sn { s[k + 1] } else { s[sn - 1] };
        d[k] += CDF97_GAMMA * (s[k] + s_right);
    }
    // Step 4
    for k in 0..sn {
        let d_left = if k > 0 { d[k - 1] } else { d[0] };
        let d_right = if k < dn { d[k] } else { d[dn - 1] };
        s[k] += CDF97_DELTA * (d_left + d_right);
    }
    // Step 5 (scaling)
    for v in &mut s[..sn] {
        *v *= CDF97_INV_K;
    }
    for v in &mut d[..dn] {
        *v *= CDF97_K;
    }
}

fn idwt_1d_97(s: &mut [f64], d: &mut [f64], dst: &mut [f64]) {
    let n = dst.len();
    if n == 0 {
        return;
    }
    if n == 1 {
        dst[0] = s[0];
        return;
    }
    let sn = n.div_ceil(2);
    let dn = n / 2;
    // Undo scaling
    for v in &mut s[..sn] {
        *v *= CDF97_K;
    }
    for v in &mut d[..dn] {
        *v *= CDF97_INV_K;
    }
    // Undo Step 4
    for k in 0..sn {
        let d_left = if k > 0 { d[k - 1] } else { d[0] };
        let d_right = if k < dn { d[k] } else { d[dn - 1] };
        s[k] -= CDF97_DELTA * (d_left + d_right);
    }
    // Undo Step 3
    for k in 0..dn {
        let s_right = if k + 1 < sn { s[k + 1] } else { s[sn - 1] };
        d[k] -= CDF97_GAMMA * (s[k] + s_right);
    }
    // Undo Step 2
    for k in 0..sn {
        let d_left = if k > 0 { d[k - 1] } else { d[0] };
        let d_right = if k < dn { d[k] } else { d[dn - 1] };
        s[k] -= CDF97_BETA * (d_left + d_right);
    }
    // Undo Step 1
    for k in 0..dn {
        let s_right = if k + 1 < sn { s[k + 1] } else { s[sn - 1] };
        d[k] -= CDF97_ALPHA * (s[k] + s_right);
    }
    for k in 0..sn {
        dst[2 * k] = s[k];
    }
    for k in 0..dn {
        dst[2 * k + 1] = d[k];
    }
}

fn fdwt_2d_97(plane: &[f64], w: usize, h: usize, nl: u8) -> Vec<Vec<f64>> {
    let mut cur = plane.to_vec();
    let (mut cw, mut ch) = (w, h);
    let mut detail_levels: Vec<(Vec<f64>, Vec<f64>, Vec<f64>)> = Vec::with_capacity(nl as usize);

    let max_len = w.max(h);
    let mut s_buf = vec![0.0_f64; max_len.div_ceil(2)];
    let mut d_buf = vec![0.0_f64; max_len / 2];
    let mut line_buf = vec![0.0_f64; max_len];

    for _ in 0..nl {
        let lw = cw.div_ceil(2);
        let hw = cw / 2;
        let lh = ch.div_ceil(2);
        let hh = ch / 2;

        // Horizontal pass
        let mut horz = vec![0.0_f64; cw * ch];
        for y in 0..ch {
            let row = &cur[y * cw..(y + 1) * cw];
            fdwt_1d_97(row, &mut s_buf[..lw], &mut d_buf[..hw]);
            horz[y * cw..y * cw + lw].copy_from_slice(&s_buf[..lw]);
            horz[y * cw + lw..y * cw + cw].copy_from_slice(&d_buf[..hw]);
        }

        // Vertical pass
        let mut ll = vec![0.0_f64; lw * lh];
        let mut hl = vec![0.0_f64; hw * lh];
        let mut lh_sb = vec![0.0_f64; lw * hh];
        let mut hh_sb = vec![0.0_f64; hw * hh];

        for x in 0..cw {
            for y in 0..ch {
                line_buf[y] = horz[y * cw + x];
            }
            fdwt_1d_97(&line_buf[..ch], &mut s_buf[..lh], &mut d_buf[..hh]);
            if x < lw {
                for y in 0..lh {
                    ll[y * lw + x] = s_buf[y];
                }
                for y in 0..hh {
                    lh_sb[y * lw + x] = d_buf[y];
                }
            } else {
                let hx = x - lw;
                for y in 0..lh {
                    hl[y * hw + hx] = s_buf[y];
                }
                for y in 0..hh {
                    hh_sb[y * hw + hx] = d_buf[y];
                }
            }
        }

        detail_levels.push((hl, lh_sb, hh_sb));
        cur = ll;
        cw = lw;
        ch = lh;
    }

    let mut subbands = Vec::with_capacity(1 + 3 * nl as usize);
    subbands.push(cur);
    for (hl, lh_sb, hh_sb) in detail_levels.into_iter().rev() {
        subbands.push(hl);
        subbands.push(lh_sb);
        subbands.push(hh_sb);
    }
    subbands
}

fn idwt_2d_97(w: usize, h: usize, nl: u8, subbands: &[Vec<f64>]) -> Result<Vec<f64>, CodecError> {
    if subbands.len() != 1 + 3 * nl as usize {
        return Err(CodecError::BadFrame("subband count mismatch".into()));
    }
    let mut dims = Vec::with_capacity(nl as usize + 1);
    let (mut cw, mut ch) = (w, h);
    dims.push((cw, ch));
    for _ in 0..nl {
        cw = cw.div_ceil(2);
        ch = ch.div_ceil(2);
        dims.push((cw, ch));
    }

    let mut cur = subbands[0].clone();
    let max_len = w.max(h);
    let mut s_buf = vec![0.0_f64; max_len.div_ceil(2)];
    let mut d_buf = vec![0.0_f64; max_len / 2];
    let mut line_buf = vec![0.0_f64; max_len];

    for step in 0..nl as usize {
        let lev = nl as usize - step;
        let (pw, ph) = dims[lev - 1];
        let lw = pw.div_ceil(2);
        let hw = pw / 2;
        let lh = ph.div_ceil(2);
        let hh = ph / 2;

        let hl = &subbands[1 + 3 * step];
        let lh_sb = &subbands[2 + 3 * step];
        let hh_sb = &subbands[3 + 3 * step];

        let mut horz = vec![0.0_f64; pw * ph];
        for x in 0..pw {
            if x < lw {
                for y in 0..lh {
                    s_buf[y] = cur[y * lw + x];
                }
                for y in 0..hh {
                    d_buf[y] = lh_sb[y * lw + x];
                }
            } else {
                let hx = x - lw;
                for y in 0..lh {
                    s_buf[y] = hl[y * hw + hx];
                }
                for y in 0..hh {
                    d_buf[y] = hh_sb[y * hw + hx];
                }
            }
            idwt_1d_97(&mut s_buf[..lh], &mut d_buf[..hh], &mut line_buf[..ph]);
            for y in 0..ph {
                horz[y * pw + x] = line_buf[y];
            }
        }

        let mut out = vec![0.0_f64; pw * ph];
        for y in 0..ph {
            s_buf[..lw].copy_from_slice(&horz[y * pw..y * pw + lw]);
            d_buf[..hw].copy_from_slice(&horz[y * pw + lw..y * pw + pw]);
            idwt_1d_97(
                &mut s_buf[..lw],
                &mut d_buf[..hw],
                &mut out[y * pw..(y + 1) * pw],
            );
        }
        cur = out;
    }

    Ok(cur)
}

// ============================================================================
// Quantization helpers (Annex E)
// ============================================================================

#[derive(Debug, Clone, Copy)]
struct SubbandQuant {
    epsilon: u8,
    mu: u16,
    guard_bits: u8,
}

impl SubbandQuant {
    fn num_bitplanes(self) -> u32 {
        u32::from(self.guard_bits) + u32::from(self.epsilon) - 1
    }

    fn step_size(self, bits_stored: u16, orient: SubbandOrient) -> f64 {
        let r_b = i32::from(bits_stored) + i32::from(orient.log2_gain());
        let exp = r_b - i32::from(self.epsilon);
        2.0_f64.powi(exp) * (1.0 + f64::from(self.mu) / 2048.0)
    }
}

fn synthesis_norm_2d(geom: SubbandGeom) -> f64 {
    match geom.orient {
        SubbandOrient::Ll => f64::from(1u32 << geom.level),
        SubbandOrient::Hl | SubbandOrient::Lh => {
            f64::from(1u32 << geom.level.saturating_sub(1)) * std::f64::consts::SQRT_2
        }
        SubbandOrient::Hh => f64::from(1u32 << geom.level.saturating_sub(1)),
    }
}

fn compute_lossy_quant(geom: SubbandGeom, bits_stored: u16, qstep: f64) -> (u8, u16, f64) {
    let r_b = i32::from(bits_stored) + i32::from(geom.orient.log2_gain());
    let base = qstep * f64::from(1u32 << bits_stored);
    let target_delta = (base / synthesis_norm_2d(geom)).max(1e-6);

    let p = target_delta.log2().floor() as i32;
    let eps = (r_b - p).clamp(0, 31) as u8;
    let scale = 2.0_f64.powi(r_b - i32::from(eps));
    let ratio = target_delta / scale;
    let mu = ((ratio - 1.0) * 2048.0).round().clamp(0.0, 2047.0) as u16;
    let exact_delta = scale * (1.0 + f64::from(mu) / 2048.0);
    (eps, mu, exact_delta)
}

// ============================================================================
// MQ Arithmetic Coder (ITU-T T.800 Annex C)
// ============================================================================

#[derive(Clone, Copy)]
struct MqState {
    qe: u16,
    nmps: u8,
    nlps: u8,
    switch: bool,
}

/// Exact ITU-T T.800 Table C.2 47-state MQ probability estimation table.
const MQ_TABLE: [MqState; 47] = [
    MqState {
        qe: 0x5601,
        nmps: 1,
        nlps: 1,
        switch: true,
    },
    MqState {
        qe: 0x3401,
        nmps: 2,
        nlps: 6,
        switch: false,
    },
    MqState {
        qe: 0x1801,
        nmps: 3,
        nlps: 9,
        switch: false,
    },
    MqState {
        qe: 0x0AC1,
        nmps: 4,
        nlps: 12,
        switch: false,
    },
    MqState {
        qe: 0x0521,
        nmps: 5,
        nlps: 29,
        switch: false,
    },
    MqState {
        qe: 0x0221,
        nmps: 38,
        nlps: 33,
        switch: false,
    },
    MqState {
        qe: 0x5601,
        nmps: 7,
        nlps: 6,
        switch: true,
    },
    MqState {
        qe: 0x5401,
        nmps: 8,
        nlps: 14,
        switch: false,
    },
    MqState {
        qe: 0x4801,
        nmps: 9,
        nlps: 14,
        switch: false,
    },
    MqState {
        qe: 0x3801,
        nmps: 10,
        nlps: 14,
        switch: false,
    },
    MqState {
        qe: 0x3001,
        nmps: 11,
        nlps: 17,
        switch: false,
    },
    MqState {
        qe: 0x2401,
        nmps: 12,
        nlps: 18,
        switch: false,
    },
    MqState {
        qe: 0x1C01,
        nmps: 13,
        nlps: 20,
        switch: false,
    },
    MqState {
        qe: 0x1601,
        nmps: 29,
        nlps: 21,
        switch: false,
    },
    MqState {
        qe: 0x5601,
        nmps: 15,
        nlps: 14,
        switch: true,
    },
    MqState {
        qe: 0x5401,
        nmps: 16,
        nlps: 14,
        switch: false,
    },
    MqState {
        qe: 0x5101,
        nmps: 17,
        nlps: 15,
        switch: false,
    },
    MqState {
        qe: 0x4801,
        nmps: 18,
        nlps: 16,
        switch: false,
    },
    MqState {
        qe: 0x3801,
        nmps: 19,
        nlps: 17,
        switch: false,
    },
    MqState {
        qe: 0x3401,
        nmps: 20,
        nlps: 18,
        switch: false,
    },
    MqState {
        qe: 0x3001,
        nmps: 21,
        nlps: 19,
        switch: false,
    },
    MqState {
        qe: 0x2801,
        nmps: 22,
        nlps: 19,
        switch: false,
    },
    MqState {
        qe: 0x2401,
        nmps: 23,
        nlps: 20,
        switch: false,
    },
    MqState {
        qe: 0x2201,
        nmps: 24,
        nlps: 21,
        switch: false,
    },
    MqState {
        qe: 0x1C01,
        nmps: 25,
        nlps: 22,
        switch: false,
    },
    MqState {
        qe: 0x1801,
        nmps: 26,
        nlps: 23,
        switch: false,
    },
    MqState {
        qe: 0x1601,
        nmps: 27,
        nlps: 24,
        switch: false,
    },
    MqState {
        qe: 0x1401,
        nmps: 28,
        nlps: 25,
        switch: false,
    },
    MqState {
        qe: 0x1201,
        nmps: 29,
        nlps: 26,
        switch: false,
    },
    MqState {
        qe: 0x1101,
        nmps: 30,
        nlps: 27,
        switch: false,
    },
    MqState {
        qe: 0x0AC1,
        nmps: 31,
        nlps: 28,
        switch: false,
    },
    MqState {
        qe: 0x09C1,
        nmps: 32,
        nlps: 29,
        switch: false,
    },
    MqState {
        qe: 0x08A1,
        nmps: 33,
        nlps: 30,
        switch: false,
    },
    MqState {
        qe: 0x0521,
        nmps: 34,
        nlps: 31,
        switch: false,
    },
    MqState {
        qe: 0x0441,
        nmps: 35,
        nlps: 32,
        switch: false,
    },
    MqState {
        qe: 0x02A1,
        nmps: 36,
        nlps: 33,
        switch: false,
    },
    MqState {
        qe: 0x0221,
        nmps: 37,
        nlps: 34,
        switch: false,
    },
    MqState {
        qe: 0x0141,
        nmps: 38,
        nlps: 35,
        switch: false,
    },
    MqState {
        qe: 0x0111,
        nmps: 39,
        nlps: 36,
        switch: false,
    },
    MqState {
        qe: 0x0085,
        nmps: 40,
        nlps: 37,
        switch: false,
    },
    MqState {
        qe: 0x0049,
        nmps: 41,
        nlps: 38,
        switch: false,
    },
    MqState {
        qe: 0x0025,
        nmps: 42,
        nlps: 39,
        switch: false,
    },
    MqState {
        qe: 0x0015,
        nmps: 43,
        nlps: 40,
        switch: false,
    },
    MqState {
        qe: 0x0009,
        nmps: 44,
        nlps: 41,
        switch: false,
    },
    MqState {
        qe: 0x0005,
        nmps: 45,
        nlps: 42,
        switch: false,
    },
    MqState {
        qe: 0x0001,
        nmps: 45,
        nlps: 43,
        switch: false,
    },
    MqState {
        qe: 0x5601,
        nmps: 46,
        nlps: 46,
        switch: false,
    },
];

const NUM_MQ_CTX: usize = 19;
const CTX_RLC: usize = 17;
const CTX_UNI: usize = 18;

fn init_mq_contexts() -> ([u8; NUM_MQ_CTX], [u8; NUM_MQ_CTX]) {
    let mut states = [0u8; NUM_MQ_CTX];
    states[0] = 4;
    states[CTX_RLC] = 3;
    states[CTX_UNI] = 46;
    let mps = [0u8; NUM_MQ_CTX];
    (states, mps)
}

struct MqEncoder {
    a: u32,
    c: u32,
    ct: u32,
    buf: Vec<u8>,
    ctx_state: [u8; NUM_MQ_CTX],
    ctx_mps: [u8; NUM_MQ_CTX],
}

impl MqEncoder {
    fn new() -> Self {
        let (ctx_state, ctx_mps) = init_mq_contexts();
        Self {
            a: 0x8000,
            c: 0,
            ct: 12,
            // Leading dummy byte acts as BP = BPST - 1 so carry propagation matches Annex C.
            buf: vec![0u8],
            ctx_state,
            ctx_mps,
        }
    }

    fn encode(&mut self, cx: usize, d: u8) {
        let state = self.ctx_state[cx] as usize;
        let mps = self.ctx_mps[cx];
        let qe = u32::from(MQ_TABLE[state].qe);
        self.a -= qe;
        if d == mps {
            if (self.a & 0x8000) == 0 {
                if self.a < qe {
                    self.a = qe;
                } else {
                    self.c += qe;
                }
                self.ctx_state[cx] = MQ_TABLE[state].nmps;
                self.renorme();
            } else {
                self.c += qe;
            }
        } else {
            if self.a < qe {
                self.c += qe;
            } else {
                self.a = qe;
            }
            if MQ_TABLE[state].switch {
                self.ctx_mps[cx] = 1 - mps;
            }
            self.ctx_state[cx] = MQ_TABLE[state].nlps;
            self.renorme();
        }
    }

    fn renorme(&mut self) {
        while self.a < 0x8000 {
            self.a <<= 1;
            self.c <<= 1;
            self.ct -= 1;
            if self.ct == 0 {
                self.byte_out();
            }
        }
    }

    fn byte_out(&mut self) {
        let bp = self.buf.len() - 1;
        if self.buf[bp] == 0xFF {
            self.buf.push((self.c >> 20) as u8);
            self.c &= 0x000F_FFFF;
            self.ct = 7;
        } else if (self.c & 0x0800_0000) == 0 {
            self.buf.push((self.c >> 19) as u8);
            self.c &= 0x0007_FFFF;
            self.ct = 8;
        } else {
            self.buf[bp] = self.buf[bp].wrapping_add(1);
            if self.buf[bp] == 0xFF {
                self.c &= 0x07FF_FFFF;
                self.buf.push((self.c >> 20) as u8);
                self.c &= 0x000F_FFFF;
                self.ct = 7;
            } else {
                self.buf.push((self.c >> 19) as u8);
                self.c &= 0x0007_FFFF;
                self.ct = 8;
            }
        }
    }

    fn finish(mut self) -> Vec<u8> {
        let temp_c = self.c + self.a;
        self.c |= 0x0000_FFFF;
        if self.c >= temp_c {
            self.c -= 0x8000;
        }
        self.c <<= self.ct;
        self.byte_out();
        self.c <<= self.ct;
        self.byte_out();
        if self.buf.len() > 1 && *self.buf.last().unwrap() == 0xFF {
            self.buf.pop();
        }
        self.buf.split_off(1)
    }
}

struct MqDecoder<'a> {
    data: &'a [u8],
    pos: usize,
    a: u32,
    c: u32,
    ct: u32,
    ctx_state: [u8; NUM_MQ_CTX],
    ctx_mps: [u8; NUM_MQ_CTX],
}

impl<'a> MqDecoder<'a> {
    fn new(data: &'a [u8]) -> Self {
        let (ctx_state, ctx_mps) = init_mq_contexts();
        let b = data.first().copied().unwrap_or(0xFF);
        let mut dec = Self {
            data,
            pos: 0,
            a: 0x8000,
            c: u32::from(b) << 16,
            ct: 0,
            ctx_state,
            ctx_mps,
        };
        dec.byte_in();
        dec.c <<= 7;
        dec.ct -= 7;
        dec
    }

    fn byte_in(&mut self) {
        let b = self.data.get(self.pos).copied().unwrap_or(0xFF);
        if b == 0xFF {
            let b1 = self.data.get(self.pos + 1).copied().unwrap_or(0xFF);
            if b1 > 0x8F {
                self.c += 0xFF00;
                self.ct = 8;
            } else {
                self.pos += 1;
                self.c += u32::from(b1) << 9;
                self.ct = 7;
            }
        } else {
            self.pos += 1;
            let b_next = self.data.get(self.pos).copied().unwrap_or(0xFF);
            self.c += u32::from(b_next) << 8;
            self.ct = 8;
        }
    }

    fn renormd(&mut self) {
        while self.a < 0x8000 {
            if self.ct == 0 {
                self.byte_in();
            }
            self.a <<= 1;
            self.c <<= 1;
            self.ct -= 1;
        }
    }

    fn decode(&mut self, cx: usize) -> u8 {
        let state = self.ctx_state[cx] as usize;
        let mps = self.ctx_mps[cx];
        let qe = u32::from(MQ_TABLE[state].qe);
        self.a -= qe;
        let c_high = self.c >> 16;
        if c_high < qe {
            let bit = if self.a < qe {
                self.a = qe;
                self.ctx_state[cx] = MQ_TABLE[state].nmps;
                mps
            } else {
                self.a = qe;
                if MQ_TABLE[state].switch {
                    self.ctx_mps[cx] = 1 - mps;
                }
                self.ctx_state[cx] = MQ_TABLE[state].nlps;
                1 - mps
            };
            self.renormd();
            bit
        } else {
            self.c -= qe << 16;
            if (self.a & 0x8000) == 0 {
                let bit = if self.a < qe {
                    if MQ_TABLE[state].switch {
                        self.ctx_mps[cx] = 1 - mps;
                    }
                    self.ctx_state[cx] = MQ_TABLE[state].nlps;
                    1 - mps
                } else {
                    self.ctx_state[cx] = MQ_TABLE[state].nmps;
                    mps
                };
                self.renormd();
                bit
            } else {
                mps
            }
        }
    }
}

// ============================================================================
// EBCOT Tier-1 Bitplane Coder (ITU-T T.800 Annex D)
// ============================================================================

const FLAG_SIG: u8 = 1 << 0;
const FLAG_VISIT: u8 = 1 << 1;
const FLAG_REFINE: u8 = 1 << 2;
const FLAG_SIGN: u8 = 1 << 3;

#[derive(Clone, Copy)]
struct NeighborInfo {
    h_sum: u8,
    v_sum: u8,
    d_sum: u8,
}

#[inline]
fn neighbor_sig(flags: &[u8], stride: usize, px: usize, py: usize) -> NeighborInfo {
    let row_up = (py - 1) * stride;
    let row_mid = py * stride;
    let row_dn = (py + 1) * stride;

    let h_sum = (flags[row_mid + px - 1] & FLAG_SIG) + (flags[row_mid + px + 1] & FLAG_SIG);
    let v_sum = (flags[row_up + px] & FLAG_SIG) + (flags[row_dn + px] & FLAG_SIG);
    let d_sum = (flags[row_up + px - 1] & FLAG_SIG)
        + (flags[row_up + px + 1] & FLAG_SIG)
        + (flags[row_dn + px - 1] & FLAG_SIG)
        + (flags[row_dn + px + 1] & FLAG_SIG);

    NeighborInfo {
        h_sum,
        v_sum,
        d_sum,
    }
}

#[inline]
fn zc_context(orient: SubbandOrient, n: NeighborInfo) -> usize {
    match orient {
        SubbandOrient::Ll | SubbandOrient::Lh => zc_ll_lh(n.h_sum, n.v_sum, n.d_sum),
        SubbandOrient::Hl => zc_ll_lh(n.v_sum, n.h_sum, n.d_sum),
        SubbandOrient::Hh => {
            let hv = n.h_sum + n.v_sum;
            match n.d_sum {
                0 => match hv {
                    0 => 0,
                    1 => 1,
                    _ => 2,
                },
                1 => match hv {
                    0 => 3,
                    1 => 4,
                    _ => 5,
                },
                2 => {
                    if hv == 0 {
                        6
                    } else {
                        7
                    }
                }
                _ => 8,
            }
        }
    }
}

#[inline]
fn zc_ll_lh(h: u8, v: u8, d: u8) -> usize {
    match h {
        2 => 8,
        1 => {
            if v >= 1 {
                7
            } else if d >= 1 {
                6
            } else {
                5
            }
        }
        _ => match v {
            2 => 4,
            1 => 3,
            _ => match d {
                0 => 0,
                1 => 1,
                _ => 2,
            },
        },
    }
}

#[inline]
fn sc_context(flags: &[u8], stride: usize, px: usize, py: usize) -> (usize, u8) {
    let contrib = |f: u8| -> i8 {
        if (f & FLAG_SIG) == 0 {
            0
        } else if (f & FLAG_SIGN) != 0 {
            -1
        } else {
            1
        }
    };
    let h =
        (contrib(flags[py * stride + px - 1]) + contrib(flags[py * stride + px + 1])).clamp(-1, 1);
    let v = (contrib(flags[(py - 1) * stride + px]) + contrib(flags[(py + 1) * stride + px]))
        .clamp(-1, 1);

    match (h, v) {
        (1, 1) => (13, 0),
        (1, 0) => (12, 0),
        (1, -1) => (11, 0),
        (0, 1) => (10, 0),
        (0, 0) => (9, 0),
        (0, -1) => (10, 1),
        (-1, 1) => (11, 1),
        (-1, 0) => (12, 1),
        (-1, -1) => (13, 1),
        _ => unreachable!(),
    }
}

struct EncodedCodeblock {
    data: Vec<u8>,
    num_passes: u32,
    zero_bitplanes: u32,
}

fn encode_codeblock(
    coeffs: &[i32],
    cb_w: usize,
    cb_h: usize,
    orient: SubbandOrient,
    m_b: u32,
) -> EncodedCodeblock {
    let mut max_mag = 0u32;
    for &v in coeffs {
        let m = v.unsigned_abs();
        if m > max_mag {
            max_mag = m;
        }
    }
    if max_mag == 0 {
        return EncodedCodeblock {
            data: Vec::new(),
            num_passes: 0,
            zero_bitplanes: m_b,
        };
    }

    let num_mag_bits = 32 - max_mag.leading_zeros();
    let zero_bitplanes = m_b.saturating_sub(num_mag_bits);
    let top_bp = num_mag_bits - 1;
    let num_passes = 3 * num_mag_bits - 2;

    let stride = cb_w + 2;
    let mut flags = vec![0u8; stride * (cb_h + 2)];
    let mut mq = MqEncoder::new();

    for bp in (0..=top_bp).rev() {
        let mask = 1u32 << bp;

        // Pass 1 & 2 only on bitplanes below top_bp
        if bp < top_bp {
            // Pass 1: Significance Propagation
            for stripe_y in (0..cb_h).step_by(4) {
                let stripe_h = (cb_h - stripe_y).min(4);
                for x in 0..cb_w {
                    let px = x + 1;
                    for dy in 0..stripe_h {
                        let y = stripe_y + dy;
                        let py = y + 1;
                        let f_idx = py * stride + px;
                        if (flags[f_idx] & FLAG_SIG) != 0 {
                            continue;
                        }
                        let nb = neighbor_sig(&flags, stride, px, py);
                        if nb.h_sum + nb.v_sum + nb.d_sum == 0 {
                            continue;
                        }
                        let val = coeffs[y * cb_w + x];
                        let bit = u8::from((val.unsigned_abs() & mask) != 0);
                        mq.encode(zc_context(orient, nb), bit);
                        if bit != 0 {
                            let sign = u8::from(val < 0);
                            let (sc_cx, xor_bit) = sc_context(&flags, stride, px, py);
                            mq.encode(sc_cx, sign ^ xor_bit);
                            flags[f_idx] |= FLAG_SIG | if sign != 0 { FLAG_SIGN } else { 0 };
                        }
                        flags[f_idx] |= FLAG_VISIT;
                    }
                }
            }

            // Pass 2: Magnitude Refinement
            for stripe_y in (0..cb_h).step_by(4) {
                let stripe_h = (cb_h - stripe_y).min(4);
                for x in 0..cb_w {
                    let px = x + 1;
                    for dy in 0..stripe_h {
                        let y = stripe_y + dy;
                        let py = y + 1;
                        let f_idx = py * stride + px;
                        let f = flags[f_idx];
                        if (f & FLAG_SIG) != 0 && (f & FLAG_VISIT) == 0 {
                            let mr_cx = if (f & FLAG_REFINE) != 0 {
                                16
                            } else {
                                let nb = neighbor_sig(&flags, stride, px, py);
                                if nb.h_sum + nb.v_sum + nb.d_sum > 0 {
                                    15
                                } else {
                                    14
                                }
                            };
                            let bit = u8::from((coeffs[y * cb_w + x].unsigned_abs() & mask) != 0);
                            mq.encode(mr_cx, bit);
                            flags[f_idx] |= FLAG_REFINE;
                        }
                    }
                }
            }
        }

        // Pass 3: Cleanup
        for stripe_y in (0..cb_h).step_by(4) {
            let stripe_h = (cb_h - stripe_y).min(4);
            for x in 0..cb_w {
                let px = x + 1;
                let mut rlc_ok = stripe_h == 4;
                if rlc_ok {
                    for dy in 0..4 {
                        let py = stripe_y + dy + 1;
                        let f = flags[py * stride + px];
                        if (f & (FLAG_SIG | FLAG_VISIT)) != 0 {
                            rlc_ok = false;
                            break;
                        }
                        let nb = neighbor_sig(&flags, stride, px, py);
                        if nb.h_sum + nb.v_sum + nb.d_sum != 0 {
                            rlc_ok = false;
                            break;
                        }
                    }
                }

                let start_dy = if rlc_ok {
                    let mut first_sig = None;
                    for dy in 0..4 {
                        let y = stripe_y + dy;
                        if (coeffs[y * cb_w + x].unsigned_abs() & mask) != 0 {
                            first_sig = Some(dy);
                            break;
                        }
                    }
                    if let Some(first) = first_sig {
                        mq.encode(CTX_RLC, 1);
                        mq.encode(CTX_UNI, ((first >> 1) & 1) as u8);
                        mq.encode(CTX_UNI, (first & 1) as u8);
                        let y = stripe_y + first;
                        let py = y + 1;
                        let val = coeffs[y * cb_w + x];
                        let sign = u8::from(val < 0);
                        let (sc_cx, xor_bit) = sc_context(&flags, stride, px, py);
                        mq.encode(sc_cx, sign ^ xor_bit);
                        flags[py * stride + px] |= FLAG_SIG | if sign != 0 { FLAG_SIGN } else { 0 };
                        first + 1
                    } else {
                        mq.encode(CTX_RLC, 0);
                        4
                    }
                } else {
                    0
                };

                for dy in start_dy..stripe_h {
                    let y = stripe_y + dy;
                    let py = y + 1;
                    let f_idx = py * stride + px;
                    let f = flags[f_idx];
                    if (f & (FLAG_SIG | FLAG_VISIT)) == 0 {
                        let nb = neighbor_sig(&flags, stride, px, py);
                        let val = coeffs[y * cb_w + x];
                        let bit = u8::from((val.unsigned_abs() & mask) != 0);
                        mq.encode(zc_context(orient, nb), bit);
                        if bit != 0 {
                            let sign = u8::from(val < 0);
                            let (sc_cx, xor_bit) = sc_context(&flags, stride, px, py);
                            mq.encode(sc_cx, sign ^ xor_bit);
                            flags[f_idx] |= FLAG_SIG | if sign != 0 { FLAG_SIGN } else { 0 };
                        }
                    }
                    flags[f_idx] &= !FLAG_VISIT;
                }
            }
        }
    }

    EncodedCodeblock {
        data: mq.finish(),
        num_passes,
        zero_bitplanes,
    }
}

fn decode_codeblock(
    data: &[u8],
    cb_w: usize,
    cb_h: usize,
    orient: SubbandOrient,
    m_b: u32,
    zero_bitplanes: u32,
    num_passes: u32,
) -> Result<Vec<i32>, CodecError> {
    let count = cb_w * cb_h;
    if num_passes == 0 || data.is_empty() {
        return Ok(vec![0i32; count]);
    }
    if zero_bitplanes >= m_b {
        return Err(CodecError::BadFrame(format!(
            "codeblock zero_bitplanes ({zero_bitplanes}) >= M_b ({m_b})"
        )));
    }

    let stride = cb_w + 2;
    let mut flags = vec![0u8; stride * (cb_h + 2)];
    let mut mag = vec![0u32; count];
    let mut mq = MqDecoder::new(data);

    let mut bp = (m_b - 1 - zero_bitplanes) as i32;
    let mut pass_type = 2u8; // 0 = SPP, 1 = MRP, 2 = CUP (first pass is always CUP)
    let mut passes_done = 0u32;

    while passes_done < num_passes && bp >= 0 {
        let mask = 1u32 << (bp as u32);
        match pass_type {
            0 => {
                // Significance Propagation
                for stripe_y in (0..cb_h).step_by(4) {
                    let stripe_h = (cb_h - stripe_y).min(4);
                    for x in 0..cb_w {
                        let px = x + 1;
                        for dy in 0..stripe_h {
                            let y = stripe_y + dy;
                            let py = y + 1;
                            let f_idx = py * stride + px;
                            if (flags[f_idx] & FLAG_SIG) != 0 {
                                continue;
                            }
                            let nb = neighbor_sig(&flags, stride, px, py);
                            if nb.h_sum + nb.v_sum + nb.d_sum == 0 {
                                continue;
                            }
                            let bit = mq.decode(zc_context(orient, nb));
                            if bit != 0 {
                                mag[y * cb_w + x] |= mask;
                                let (sc_cx, xor_bit) = sc_context(&flags, stride, px, py);
                                let sign = mq.decode(sc_cx) ^ xor_bit;
                                flags[f_idx] |= FLAG_SIG | if sign != 0 { FLAG_SIGN } else { 0 };
                            }
                            flags[f_idx] |= FLAG_VISIT;
                        }
                    }
                }
                pass_type = 1;
            }
            1 => {
                // Magnitude Refinement
                for stripe_y in (0..cb_h).step_by(4) {
                    let stripe_h = (cb_h - stripe_y).min(4);
                    for x in 0..cb_w {
                        let px = x + 1;
                        for dy in 0..stripe_h {
                            let y = stripe_y + dy;
                            let py = y + 1;
                            let f_idx = py * stride + px;
                            let f = flags[f_idx];
                            if (f & FLAG_SIG) != 0 && (f & FLAG_VISIT) == 0 {
                                let mr_cx = if (f & FLAG_REFINE) != 0 {
                                    16
                                } else {
                                    let nb = neighbor_sig(&flags, stride, px, py);
                                    if nb.h_sum + nb.v_sum + nb.d_sum > 0 {
                                        15
                                    } else {
                                        14
                                    }
                                };
                                let bit = mq.decode(mr_cx);
                                if bit != 0 {
                                    mag[y * cb_w + x] |= mask;
                                }
                                flags[f_idx] |= FLAG_REFINE;
                            }
                        }
                    }
                }
                pass_type = 2;
            }
            _ => {
                // Cleanup
                for stripe_y in (0..cb_h).step_by(4) {
                    let stripe_h = (cb_h - stripe_y).min(4);
                    for x in 0..cb_w {
                        let px = x + 1;
                        let mut rlc_ok = stripe_h == 4;
                        if rlc_ok {
                            for dy in 0..4 {
                                let py = stripe_y + dy + 1;
                                let f = flags[py * stride + px];
                                if (f & (FLAG_SIG | FLAG_VISIT)) != 0 {
                                    rlc_ok = false;
                                    break;
                                }
                                let nb = neighbor_sig(&flags, stride, px, py);
                                if nb.h_sum + nb.v_sum + nb.d_sum != 0 {
                                    rlc_ok = false;
                                    break;
                                }
                            }
                        }

                        let start_dy = if rlc_ok {
                            if mq.decode(CTX_RLC) == 0 {
                                4
                            } else {
                                let b1 = mq.decode(CTX_UNI) as usize;
                                let b0 = mq.decode(CTX_UNI) as usize;
                                let first = (b1 << 1) | b0;
                                let y = stripe_y + first;
                                let py = y + 1;
                                mag[y * cb_w + x] |= mask;
                                let (sc_cx, xor_bit) = sc_context(&flags, stride, px, py);
                                let sign = mq.decode(sc_cx) ^ xor_bit;
                                flags[py * stride + px] |=
                                    FLAG_SIG | if sign != 0 { FLAG_SIGN } else { 0 };
                                first + 1
                            }
                        } else {
                            0
                        };

                        for dy in start_dy..stripe_h {
                            let y = stripe_y + dy;
                            let py = y + 1;
                            let f_idx = py * stride + px;
                            let f = flags[f_idx];
                            if (f & (FLAG_SIG | FLAG_VISIT)) == 0 {
                                let nb = neighbor_sig(&flags, stride, px, py);
                                let bit = mq.decode(zc_context(orient, nb));
                                if bit != 0 {
                                    mag[y * cb_w + x] |= mask;
                                    let (sc_cx, xor_bit) = sc_context(&flags, stride, px, py);
                                    let sign = mq.decode(sc_cx) ^ xor_bit;
                                    flags[f_idx] |=
                                        FLAG_SIG | if sign != 0 { FLAG_SIGN } else { 0 };
                                }
                            }
                            flags[f_idx] &= !FLAG_VISIT;
                        }
                    }
                }
                pass_type = 0;
                bp -= 1;
            }
        }
        passes_done += 1;
    }

    let mut out = vec![0i32; count];
    for y in 0..cb_h {
        for x in 0..cb_w {
            let idx = y * cb_w + x;
            let m = mag[idx];
            if m != 0 {
                let neg = (flags[(y + 1) * stride + (x + 1)] & FLAG_SIGN) != 0;
                out[idx] = if neg { -(m as i32) } else { m as i32 };
            }
        }
    }
    Ok(out)
}

// ============================================================================
// Tier-2: Packet Header Bit I/O & Tag Trees (ITU-T T.800 Annex B.10)
// ============================================================================

struct PacketBitWriter {
    out: Vec<u8>,
    byte: u8,
    bits_left: u8,
}

impl PacketBitWriter {
    fn new() -> Self {
        Self {
            out: Vec::new(),
            byte: 0,
            bits_left: 8,
        }
    }

    fn write_bit(&mut self, bit: u8) {
        self.bits_left -= 1;
        self.byte |= (bit & 1) << self.bits_left;
        if self.bits_left == 0 {
            let b = self.byte;
            self.out.push(b);
            self.byte = 0;
            self.bits_left = if b == 0xFF { 7 } else { 8 };
        }
    }

    fn write_bits(&mut self, val: u32, count: u32) {
        for shift in (0..count).rev() {
            self.write_bit(((val >> shift) & 1) as u8);
        }
    }

    fn finish(mut self) -> Vec<u8> {
        if self.bits_left < 8 {
            self.out.push(self.byte);
        }
        self.out
    }
}

struct PacketBitReader<'a> {
    data: &'a [u8],
    pos: usize,
    byte: u8,
    bits_left: u8,
    next_bits: u8,
}

impl<'a> PacketBitReader<'a> {
    fn new(data: &'a [u8], pos: usize) -> Self {
        Self {
            data,
            pos,
            byte: 0,
            bits_left: 0,
            next_bits: 8,
        }
    }

    fn read_byte(&mut self) -> Result<u8, CodecError> {
        if self.pos >= self.data.len() {
            return Err(CodecError::BadFrame(
                "unexpected EOF in packet header".into(),
            ));
        }
        let b = self.data[self.pos];
        self.pos += 1;
        Ok(b)
    }

    fn read_bit(&mut self) -> Result<u8, CodecError> {
        if self.bits_left == 0 {
            let b = self.read_byte()?;
            self.byte = b;
            self.bits_left = self.next_bits;
            self.next_bits = if b == 0xFF { 7 } else { 8 };
        }
        self.bits_left -= 1;
        Ok((self.byte >> self.bits_left) & 1)
    }

    fn read_bits(&mut self, count: u32) -> Result<u32, CodecError> {
        let mut v = 0u32;
        for _ in 0..count {
            v = (v << 1) | u32::from(self.read_bit()?);
        }
        Ok(v)
    }

    fn align_to_byte(&mut self) -> Result<(), CodecError> {
        if self.bits_left == 0 && self.next_bits == 7 {
            let _ = self.read_byte()?;
            self.next_bits = 8;
        }
        self.bits_left = 0;
        self.next_bits = 8;
        Ok(())
    }

    fn position(&self) -> usize {
        self.pos
    }
}

#[derive(Clone)]
struct TagTreeNode {
    value: u32,
    low: u32,
    known: bool,
}

#[derive(Clone)]
struct TagTree {
    levels: Vec<(usize, usize, Vec<TagTreeNode>)>,
}

impl TagTree {
    fn new(w: usize, h: usize) -> Self {
        let mut levels = Vec::new();
        if w == 0 || h == 0 {
            return Self { levels };
        }
        let (mut cw, mut ch) = (w, h);
        loop {
            let nodes = vec![
                TagTreeNode {
                    value: u32::MAX,
                    low: 0,
                    known: false,
                };
                cw * ch
            ];
            levels.push((cw, ch, nodes));
            if cw == 1 && ch == 1 {
                break;
            }
            cw = cw.div_ceil(2);
            ch = ch.div_ceil(2);
        }
        Self { levels }
    }

    fn set_leaf_values(&mut self, values: &[u32]) {
        if self.levels.is_empty() {
            return;
        }
        for (node, &v) in self.levels[0].2.iter_mut().zip(values.iter()) {
            node.value = v;
        }
        for lvl in 1..self.levels.len() {
            let (pw, ph) = (self.levels[lvl - 1].0, self.levels[lvl - 1].1);
            let (cw, ch) = (self.levels[lvl].0, self.levels[lvl].1);
            for y in 0..ch {
                for x in 0..cw {
                    let mut min_v = u32::MAX;
                    for dy in 0..2 {
                        let py = y * 2 + dy;
                        if py >= ph {
                            continue;
                        }
                        for dx in 0..2 {
                            let px = x * 2 + dx;
                            if px >= pw {
                                continue;
                            }
                            let v = self.levels[lvl - 1].2[py * pw + px].value;
                            if v < min_v {
                                min_v = v;
                            }
                        }
                    }
                    self.levels[lvl].2[y * cw + x].value = min_v;
                }
            }
        }
    }

    fn encode(&mut self, x: usize, y: usize, threshold: u32, writer: &mut PacketBitWriter) {
        let num_lvls = self.levels.len();
        let mut coords = Vec::with_capacity(num_lvls);
        let (mut cx, mut cy) = (x, y);
        for lvl in 0..num_lvls {
            coords.push((lvl, cx, cy));
            cx >>= 1;
            cy >>= 1;
        }

        let mut parent_low = 0u32;
        for &(lvl, nx, ny) in coords.iter().rev() {
            let (lw, _, ref mut nodes) = self.levels[lvl];
            let node = &mut nodes[ny * lw + nx];
            if node.low < parent_low {
                node.low = parent_low;
            }
            while !node.known && node.low < threshold {
                if node.low < node.value {
                    writer.write_bit(0);
                    node.low += 1;
                } else {
                    writer.write_bit(1);
                    node.known = true;
                }
            }
            parent_low = node.low;
        }
    }

    fn decode(
        &mut self,
        x: usize,
        y: usize,
        threshold: u32,
        reader: &mut PacketBitReader<'_>,
    ) -> Result<u32, CodecError> {
        let num_lvls = self.levels.len();
        let mut coords = Vec::with_capacity(num_lvls);
        let (mut cx, mut cy) = (x, y);
        for lvl in 0..num_lvls {
            coords.push((lvl, cx, cy));
            cx >>= 1;
            cy >>= 1;
        }

        let mut parent_low = 0u32;
        for &(lvl, nx, ny) in coords.iter().rev() {
            let (lw, _, ref mut nodes) = self.levels[lvl];
            let node = &mut nodes[ny * lw + nx];
            if node.low < parent_low {
                node.low = parent_low;
            }
            while !node.known && node.low < threshold {
                if reader.read_bit()? == 1 {
                    node.known = true;
                } else {
                    node.low += 1;
                }
            }
            parent_low = node.low;
        }
        Ok(parent_low)
    }
}

fn write_num_passes(writer: &mut PacketBitWriter, n: u32) {
    match n {
        1 => writer.write_bit(0),
        2 => writer.write_bits(0b10, 2),
        3..=5 => {
            writer.write_bits(0b11, 2);
            writer.write_bits(n - 3, 2);
        }
        6..=36 => {
            writer.write_bits(0b1111, 4);
            writer.write_bits(n - 6, 5);
        }
        37..=164 => {
            writer.write_bits(0b1_1111_1111, 9);
            writer.write_bits(n - 37, 7);
        }
        _ => unreachable!("coding pass count {n} out of T.800 range 1..=164"),
    }
}

fn read_num_passes(reader: &mut PacketBitReader<'_>) -> Result<u32, CodecError> {
    if reader.read_bit()? == 0 {
        return Ok(1);
    }
    if reader.read_bit()? == 0 {
        return Ok(2);
    }
    let v = reader.read_bits(2)?;
    if v < 3 {
        return Ok(3 + v);
    }
    let v = reader.read_bits(5)?;
    if v < 31 {
        return Ok(6 + v);
    }
    let v = reader.read_bits(7)?;
    Ok(37 + v)
}

// ============================================================================
// Encoder pipeline
// ============================================================================

struct EncodedSubband {
    cb_nx: usize,
    cb_ny: usize,
    codeblocks: Vec<EncodedCodeblock>,
}

fn encode_j2k_internal(
    info: &FrameInfo,
    raw_pixels: &[u8],
    reversible: bool,
    qstep: f64,
) -> Result<Vec<u8>, CodecError> {
    let mut planes_i32 = unpack_pixels(info, raw_pixels)?;
    let w = info.columns as usize;
    let h = info.rows as usize;
    let comps = info.samples_per_pixel as usize;
    let bits = info.bits_stored;
    let signed = info.pixel_representation == 1;
    let mct = comps == 3;
    let nl = choose_levels(w, h);
    let geoms = subband_geometries(w, h, nl);
    let num_sb = geoms.len();

    // DC level shift for unsigned data
    if !signed {
        let shift = 1i32 << (bits - 1);
        for plane in &mut planes_i32 {
            for v in plane.iter_mut() {
                *v -= shift;
            }
        }
    }

    // Forward MCT + DWT + Quantization -> integer subband coefficients per component
    let mut quant_eps = vec![0u8; num_sb];
    let mut quant_mu = vec![0u16; num_sb];
    let mut comp_subbands_i32: Vec<Vec<Vec<i32>>> = Vec::with_capacity(comps);

    if reversible {
        if mct {
            forward_rct(&mut planes_i32);
        }
        for (sb_idx, geom) in geoms.iter().enumerate() {
            quant_eps[sb_idx] = (bits as u8 + geom.orient.log2_gain()).min(31);
        }
        for plane in &planes_i32 {
            comp_subbands_i32.push(fdwt_2d_53(plane, w, h, nl));
        }
    } else {
        let mut planes_f64: Vec<Vec<f64>> = planes_i32
            .iter()
            .map(|p| p.iter().map(|&v| f64::from(v)).collect())
            .collect();
        if mct {
            forward_ict(&mut planes_f64);
        }
        let mut deltas = vec![1.0_f64; num_sb];
        for (sb_idx, &geom) in geoms.iter().enumerate() {
            let (eps, mu, delta) = compute_lossy_quant(geom, bits, qstep);
            quant_eps[sb_idx] = eps;
            quant_mu[sb_idx] = mu;
            deltas[sb_idx] = delta;
        }
        for plane in &planes_f64 {
            let sbs_f64 = fdwt_2d_97(plane, w, h, nl);
            let mut sbs_q = Vec::with_capacity(num_sb);
            for (sb_idx, sb) in sbs_f64.into_iter().enumerate() {
                let inv_delta = 1.0 / deltas[sb_idx];
                let q: Vec<i32> = sb
                    .into_iter()
                    .map(|v| (v * inv_delta).trunc() as i32)
                    .collect();
                sbs_q.push(q);
            }
            comp_subbands_i32.push(sbs_q);
        }
    }

    // Ensure guard bits G (2..=7) are sufficient so M_b = G + epsilon_b - 1 >= max_mag_bits
    let mut guard_bits = 2u8;
    for comp_sbs in &comp_subbands_i32 {
        for (sb_idx, sb) in comp_sbs.iter().enumerate() {
            let max_mag = sb.iter().map(|&v| v.unsigned_abs()).max().unwrap_or(0);
            if max_mag > 0 {
                let needed_bits = 32 - max_mag.leading_zeros();
                let eps = u32::from(quant_eps[sb_idx]);
                if needed_bits + 1 > u32::from(guard_bits) + eps {
                    let req_g = (needed_bits + 1 - eps).min(7) as u8;
                    guard_bits = guard_bits.max(req_g);
                }
            }
        }
    }

    // Tier-1: encode all codeblocks
    let mut encoded_comps: Vec<Vec<EncodedSubband>> = Vec::with_capacity(comps);
    for comp_sbs in &comp_subbands_i32 {
        let mut encoded_sbs = Vec::with_capacity(num_sb);
        for (sb_idx, sb) in comp_sbs.iter().enumerate() {
            let geom = geoms[sb_idx];
            let m_b = u32::from(guard_bits) + u32::from(quant_eps[sb_idx]) - 1;
            let cb_nx = geom.width.div_ceil(CB_DIM);
            let cb_ny = geom.height.div_ceil(CB_DIM);
            let mut codeblocks = Vec::with_capacity(cb_nx * cb_ny);

            for cby in 0..cb_ny {
                let y0 = cby * CB_DIM;
                let y1 = (y0 + CB_DIM).min(geom.height);
                let cb_h = y1 - y0;
                for cbx in 0..cb_nx {
                    let x0 = cbx * CB_DIM;
                    let x1 = (x0 + CB_DIM).min(geom.width);
                    let cb_w = x1 - x0;
                    let mut block = Vec::with_capacity(cb_w * cb_h);
                    for y in y0..y1 {
                        block.extend_from_slice(&sb[y * geom.width + x0..y * geom.width + x1]);
                    }
                    codeblocks.push(encode_codeblock(&block, cb_w, cb_h, geom.orient, m_b));
                }
            }
            encoded_sbs.push(EncodedSubband {
                cb_nx,
                cb_ny,
                codeblocks,
            });
        }
        encoded_comps.push(encoded_sbs);
    }

    // Tier-2: assemble packets in LRCP order (1 layer, r = 0..=nl, c = 0..comps)
    let mut tile_data = Vec::new();
    for r in 0..=nl as usize {
        let sb_range = if r == 0 {
            0..1
        } else {
            (1 + 3 * (r - 1))..(1 + 3 * r)
        };
        for comp_sbs in &encoded_comps {
            let mut any_non_empty = false;
            for sb_idx in sb_range.clone() {
                if comp_sbs[sb_idx]
                    .codeblocks
                    .iter()
                    .any(|cb| cb.num_passes > 0)
                {
                    any_non_empty = true;
                    break;
                }
            }

            let mut hdr = PacketBitWriter::new();
            if !any_non_empty {
                hdr.write_bit(0);
                tile_data.extend_from_slice(&hdr.finish());
                continue;
            }

            hdr.write_bit(1);
            let mut body = Vec::new();

            for sb_idx in sb_range.clone() {
                let sb = &comp_sbs[sb_idx];
                if sb.codeblocks.is_empty() {
                    continue;
                }
                let mut incl_tree = TagTree::new(sb.cb_nx, sb.cb_ny);
                let incl_vals: Vec<u32> = sb
                    .codeblocks
                    .iter()
                    .map(|cb| if cb.num_passes > 0 { 0 } else { 1 })
                    .collect();
                incl_tree.set_leaf_values(&incl_vals);

                let mut zbp_tree = TagTree::new(sb.cb_nx, sb.cb_ny);
                let zbp_vals: Vec<u32> = sb.codeblocks.iter().map(|cb| cb.zero_bitplanes).collect();
                zbp_tree.set_leaf_values(&zbp_vals);

                for cby in 0..sb.cb_ny {
                    for cbx in 0..sb.cb_nx {
                        let cb = &sb.codeblocks[cby * sb.cb_nx + cbx];
                        incl_tree.encode(cbx, cby, 1, &mut hdr);
                        if cb.num_passes == 0 {
                            continue;
                        }
                        zbp_tree.encode(cbx, cby, u32::MAX, &mut hdr);
                        write_num_passes(&mut hdr, cb.num_passes);

                        let len = cb.data.len() as u32;
                        let extra = 31 - cb.num_passes.leading_zeros();
                        let len_bits = if len == 0 {
                            0
                        } else {
                            32 - len.leading_zeros()
                        };
                        let mut lblock = 3u32;
                        while lblock + extra < len_bits {
                            hdr.write_bit(1);
                            lblock += 1;
                        }
                        hdr.write_bit(0);
                        hdr.write_bits(len, lblock + extra);
                        body.extend_from_slice(&cb.data);
                    }
                }
            }

            tile_data.extend_from_slice(&hdr.finish());
            tile_data.extend_from_slice(&body);
        }
    }

    // Write codestream markers
    let mut cs = Vec::with_capacity(128 + tile_data.len());
    // SOC
    cs.extend_from_slice(&[0xFF, MARKER_SOC]);

    // SIZ
    let lsiz = (38 + 3 * comps) as u16;
    cs.extend_from_slice(&[0xFF, MARKER_SIZ]);
    cs.extend_from_slice(&lsiz.to_be_bytes());
    cs.extend_from_slice(&0u16.to_be_bytes()); // Rsiz
    cs.extend_from_slice(&(w as u32).to_be_bytes()); // Xsiz
    cs.extend_from_slice(&(h as u32).to_be_bytes()); // Ysiz
    cs.extend_from_slice(&0u32.to_be_bytes()); // XOsiz
    cs.extend_from_slice(&0u32.to_be_bytes()); // YOsiz
    cs.extend_from_slice(&(w as u32).to_be_bytes()); // XTsiz
    cs.extend_from_slice(&(h as u32).to_be_bytes()); // YTsiz
    cs.extend_from_slice(&0u32.to_be_bytes()); // XTOsiz
    cs.extend_from_slice(&0u32.to_be_bytes()); // YTOsiz
    cs.extend_from_slice(&(comps as u16).to_be_bytes()); // Csiz
    let ssiz = ((bits - 1) as u8) | if signed { 0x80 } else { 0 };
    for _ in 0..comps {
        cs.push(ssiz);
        cs.push(1); // XRsiz
        cs.push(1); // YRsiz
    }

    // COD
    cs.extend_from_slice(&[0xFF, MARKER_COD]);
    cs.extend_from_slice(&12u16.to_be_bytes()); // Lcod
    cs.push(0x00); // Scod (default precincts, no SOP, no EPH)
    cs.push(0x00); // Progression order: LRCP
    cs.extend_from_slice(&1u16.to_be_bytes()); // Number of layers
    cs.push(u8::from(mct)); // Multiple component transform
    cs.push(nl); // Decomposition levels
    cs.push(CB_EXP - 2); // xcb - 2
    cs.push(CB_EXP - 2); // ycb - 2
    cs.push(0x00); // Codeblock style
    cs.push(u8::from(reversible)); // 1 = 5/3 reversible, 0 = 9/7 irreversible

    // QCD
    cs.extend_from_slice(&[0xFF, MARKER_QCD]);
    if reversible {
        let lqcd = (3 + num_sb) as u16;
        cs.extend_from_slice(&lqcd.to_be_bytes());
        cs.push(guard_bits << 5); // Sqcd: style 0 (no quantization)
        for &eps in &quant_eps {
            cs.push(eps << 3);
        }
    } else {
        let lqcd = (3 + 2 * num_sb) as u16;
        cs.extend_from_slice(&lqcd.to_be_bytes());
        cs.push((guard_bits << 5) | 2); // Sqcd: style 2 (scalar expounded)
        for i in 0..num_sb {
            let val = (u16::from(quant_eps[i]) << 11) | (quant_mu[i] & 0x07FF);
            cs.extend_from_slice(&val.to_be_bytes());
        }
    }

    // SOT
    let psot = (12 + 2 + tile_data.len()) as u32;
    cs.extend_from_slice(&[0xFF, MARKER_SOT]);
    cs.extend_from_slice(&10u16.to_be_bytes()); // Lsot
    cs.extend_from_slice(&0u16.to_be_bytes()); // Isot
    cs.extend_from_slice(&psot.to_be_bytes()); // Psot
    cs.push(0); // TPsot
    cs.push(1); // TNsot

    // SOD + tile data + EOC
    cs.extend_from_slice(&[0xFF, MARKER_SOD]);
    cs.extend_from_slice(&tile_data);
    cs.extend_from_slice(&[0xFF, MARKER_EOC]);

    Ok(cs)
}

// ============================================================================
// Codestream parser & decoder pipeline
// ============================================================================

struct DecodedCodeblockData {
    cb_w: usize,
    cb_h: usize,
    x0: usize,
    y0: usize,
    data: Vec<u8>,
    num_passes: u32,
    zero_bitplanes: u32,
    lblock: u32,
    included: bool,
}

struct DecodedSubbandData {
    geom: SubbandGeom,
    quant: SubbandQuant,
    cb_nx: usize,
    cb_ny: usize,
    incl_tree: TagTree,
    zbp_tree: TagTree,
    codeblocks: Vec<DecodedCodeblockData>,
}

struct ParsedCodestream {
    width: u32,
    height: u32,
    components: u16,
    bits_stored: u16,
    signed: bool,
    num_levels: u8,
    reversible: bool,
    mct: bool,
    subbands: Vec<Vec<DecodedSubbandData>>,
}

impl ParsedCodestream {
    fn subbands_per_comp(&self, c: usize) -> &[DecodedSubbandData] {
        &self.subbands[c]
    }
}

fn read_u16_be(data: &[u8], pos: usize) -> Result<u16, CodecError> {
    if pos + 2 > data.len() {
        return Err(CodecError::BadFrame("unexpected EOF reading u16".into()));
    }
    Ok(u16::from_be_bytes([data[pos], data[pos + 1]]))
}

fn read_u32_be(data: &[u8], pos: usize) -> Result<u32, CodecError> {
    if pos + 4 > data.len() {
        return Err(CodecError::BadFrame("unexpected EOF reading u32".into()));
    }
    Ok(u32::from_be_bytes([
        data[pos],
        data[pos + 1],
        data[pos + 2],
        data[pos + 3],
    ]))
}

fn parse_quant_segment(seg: &[u8], nl: u8) -> Result<Vec<SubbandQuant>, CodecError> {
    if seg.is_empty() {
        return Err(CodecError::BadFrame("empty QCD/QCC segment".into()));
    }
    let sqcd = seg[0];
    let guard_bits = sqcd >> 5;
    let style = sqcd & 0x1F;
    let num_sb = 1 + 3 * nl as usize;
    let mut out = Vec::with_capacity(num_sb);

    match style {
        0 => {
            // No quantization (reversible)
            if seg.len() < 1 + num_sb {
                return Err(CodecError::BadFrame("truncated QCD reversible".into()));
            }
            for i in 0..num_sb {
                out.push(SubbandQuant {
                    epsilon: seg[1 + i] >> 3,
                    mu: 0,
                    guard_bits,
                });
            }
        }
        1 => {
            // Scalar derived
            if seg.len() < 3 {
                return Err(CodecError::BadFrame("truncated QCD derived".into()));
            }
            let val = u16::from_be_bytes([seg[1], seg[2]]);
            let eps0 = (val >> 11) as u8;
            let mu0 = val & 0x07FF;
            out.push(SubbandQuant {
                epsilon: eps0,
                mu: mu0,
                guard_bits,
            });
            for r in 1..=nl {
                let lev = nl - r + 1;
                let eps = eps0.saturating_sub(nl).saturating_add(lev);
                for _ in 0..3 {
                    out.push(SubbandQuant {
                        epsilon: eps,
                        mu: mu0,
                        guard_bits,
                    });
                }
            }
        }
        2 => {
            // Scalar expounded
            if seg.len() < 1 + 2 * num_sb {
                return Err(CodecError::BadFrame("truncated QCD expounded".into()));
            }
            for i in 0..num_sb {
                let val = u16::from_be_bytes([seg[1 + 2 * i], seg[2 + 2 * i]]);
                out.push(SubbandQuant {
                    epsilon: (val >> 11) as u8,
                    mu: val & 0x07FF,
                    guard_bits,
                });
            }
        }
        _ => {
            return Err(CodecError::BadFrame(format!(
                "unsupported QCD quantization style {style}"
            )));
        }
    }
    Ok(out)
}

fn parse_codestream(cs: &[u8]) -> Result<ParsedCodestream, CodecError> {
    if cs.len() < 2 || cs[0] != 0xFF || cs[1] != MARKER_SOC {
        return Err(CodecError::BadFrame("missing J2K SOC marker".into()));
    }
    let mut pos = 2usize;

    let mut width = 0u32;
    let mut height = 0u32;
    let mut components = 0u16;
    let mut bits_stored = 0u16;
    let mut signed = false;
    let mut have_siz = false;

    let mut prog_order = 0u8;
    let mut num_layers = 1u16;
    let mut mct = false;
    let mut nl = 0u8;
    let mut cb_w_nom = CB_DIM;
    let mut cb_h_nom = CB_DIM;
    let mut reversible = true;
    let mut has_sop = false;
    let mut has_eph = false;
    let mut have_cod = false;

    let mut default_quant: Option<Vec<SubbandQuant>> = None;
    let mut comp_quant: Vec<Option<Vec<SubbandQuant>>> = Vec::new();
    let mut tile_bitstream: Vec<u8> = Vec::new();

    while pos + 1 < cs.len() {
        if cs[pos] != 0xFF {
            return Err(CodecError::BadFrame(format!(
                "expected marker 0xFF at offset {pos}, got {:#04x}",
                cs[pos]
            )));
        }
        let marker = cs[pos + 1];
        pos += 2;

        if marker == MARKER_EOC {
            break;
        }
        if marker == MARKER_SOD {
            return Err(CodecError::BadFrame("unexpected SOD outside SOT".into()));
        }

        let seg_len = read_u16_be(cs, pos)? as usize;
        if seg_len < 2 || pos + seg_len > cs.len() {
            return Err(CodecError::BadFrame(format!(
                "invalid marker {marker:#04x} segment length {seg_len}"
            )));
        }
        let seg = &cs[pos + 2..pos + seg_len];
        pos += seg_len;

        match marker {
            MARKER_SIZ => {
                if seg.len() < 36 {
                    return Err(CodecError::BadFrame("truncated SIZ marker".into()));
                }
                let xsiz = read_u32_be(seg, 2)?;
                let ysiz = read_u32_be(seg, 6)?;
                let xosiz = read_u32_be(seg, 10)?;
                let yosiz = read_u32_be(seg, 14)?;
                let xtsiz = read_u32_be(seg, 18)?;
                let ytsiz = read_u32_be(seg, 22)?;
                let xtosiz = read_u32_be(seg, 26)?;
                let ytosiz = read_u32_be(seg, 30)?;
                let csiz = read_u16_be(seg, 34)?;

                if xosiz != 0 || yosiz != 0 || xtosiz != 0 || ytosiz != 0 {
                    return Err(CodecError::BadFrame(
                        "non-zero image/tile origin not supported".into(),
                    ));
                }
                if xtsiz < xsiz || ytsiz < ysiz {
                    return Err(CodecError::BadFrame(
                        "multi-tile codestreams not supported".into(),
                    ));
                }
                if xsiz == 0 || ysiz == 0 || u64::from(xsiz) * u64::from(ysiz) > MAX_PIXELS {
                    return Err(CodecError::BadFrame(format!(
                        "invalid J2K dimensions {xsiz}x{ysiz}"
                    )));
                }
                if !matches!(csiz, 1 | 3) {
                    return Err(CodecError::BadFrame(format!(
                        "unsupported J2K component count {csiz}"
                    )));
                }
                if seg.len() < 36 + 3 * csiz as usize {
                    return Err(CodecError::BadFrame("truncated SIZ component table".into()));
                }
                let ssiz0 = seg[36];
                signed = (ssiz0 & 0x80) != 0;
                bits_stored = u16::from((ssiz0 & 0x7F) + 1);
                if bits_stored == 0 || bits_stored > 16 {
                    return Err(CodecError::BadFrame(format!(
                        "unsupported J2K bit depth {bits_stored}"
                    )));
                }
                for c in 0..csiz as usize {
                    let xrsiz = seg[36 + 3 * c + 1];
                    let yrsiz = seg[36 + 3 * c + 2];
                    if xrsiz != 1 || yrsiz != 1 {
                        return Err(CodecError::BadFrame(
                            "subsampled components not supported".into(),
                        ));
                    }
                }
                width = xsiz;
                height = ysiz;
                components = csiz;
                comp_quant = vec![None; csiz as usize];
                have_siz = true;
            }
            MARKER_COD => {
                if seg.len() < 10 {
                    return Err(CodecError::BadFrame("truncated COD marker".into()));
                }
                let scod = seg[0];
                has_sop = (scod & 0x02) != 0;
                has_eph = (scod & 0x04) != 0;
                prog_order = seg[1];
                num_layers = read_u16_be(seg, 2)?;
                mct = seg[4] != 0;
                nl = seg[5];
                let xcb = (seg[6] & 0x0F) + 2;
                let ycb = (seg[7] & 0x0F) + 2;
                let cb_style = seg[8];
                if cb_style != 0 {
                    return Err(CodecError::BadFrame(format!(
                        "unsupported codeblock style {cb_style:#04x}"
                    )));
                }
                if xcb > 10 || ycb > 10 || xcb + ycb > 12 {
                    return Err(CodecError::BadFrame("invalid codeblock dimensions".into()));
                }
                cb_w_nom = 1usize << xcb;
                cb_h_nom = 1usize << ycb;
                reversible = seg[9] == 1;
                have_cod = true;
            }
            MARKER_QCD => {
                if !have_cod {
                    return Err(CodecError::BadFrame("QCD before COD".into()));
                }
                default_quant = Some(parse_quant_segment(seg, nl)?);
            }
            MARKER_QCC => {
                if !have_cod || !have_siz {
                    return Err(CodecError::BadFrame("QCC before SIZ/COD".into()));
                }
                let (comp_idx, q_offset) = if components < 257 {
                    (seg[0] as usize, 1usize)
                } else {
                    (read_u16_be(seg, 0)? as usize, 2usize)
                };
                if comp_idx < comp_quant.len() {
                    comp_quant[comp_idx] = Some(parse_quant_segment(&seg[q_offset..], nl)?);
                }
            }
            MARKER_SOT => {
                if seg.len() < 8 {
                    return Err(CodecError::BadFrame("truncated SOT marker".into()));
                }
                let sot_start = pos - seg_len - 2;
                let psot = read_u32_be(seg, 2)? as usize;

                // Skip any tile-part header markers until SOD
                while pos + 1 < cs.len() {
                    if cs[pos] != 0xFF {
                        return Err(CodecError::BadFrame(
                            "expected marker in tile-part header".into(),
                        ));
                    }
                    let tm = cs[pos + 1];
                    pos += 2;
                    if tm == MARKER_SOD {
                        break;
                    }
                    let tlen = read_u16_be(cs, pos)? as usize;
                    if tlen < 2 || pos + tlen > cs.len() {
                        return Err(CodecError::BadFrame(
                            "invalid tile-part header marker".into(),
                        ));
                    }
                    pos += tlen;
                }

                let tile_end = if psot == 0 {
                    // Extends until EOC (or end of buffer)
                    if cs.len() >= 2 && cs[cs.len() - 2] == 0xFF && cs[cs.len() - 1] == MARKER_EOC {
                        cs.len() - 2
                    } else {
                        cs.len()
                    }
                } else {
                    (sot_start + psot).min(cs.len())
                };
                if pos > tile_end {
                    return Err(CodecError::BadFrame("invalid Psot in SOT".into()));
                }
                tile_bitstream.extend_from_slice(&cs[pos..tile_end]);
                pos = tile_end;
            }
            MARKER_COM | MARKER_TLM | MARKER_PLM | MARKER_PLT | MARKER_CRG | MARKER_COC
            | MARKER_RGN | MARKER_POC | MARKER_PPM | MARKER_PPT => {
                // Informational or optional markers skipped
            }
            _ => {
                return Err(CodecError::BadFrame(format!(
                    "unsupported J2K marker 0xFF{marker:02X}"
                )));
            }
        }
    }

    if !have_siz || !have_cod {
        return Err(CodecError::BadFrame(
            "missing required SIZ or COD marker".into(),
        ));
    }
    let default_q =
        default_quant.ok_or_else(|| CodecError::BadFrame("missing required QCD marker".into()))?;

    let geoms = subband_geometries(width as usize, height as usize, nl);
    let mut subbands: Vec<Vec<DecodedSubbandData>> = Vec::with_capacity(components as usize);
    for cq in comp_quant.iter().take(components as usize) {
        let q_vec = cq.as_ref().unwrap_or(&default_q);
        let mut comp_sbs = Vec::with_capacity(geoms.len());
        for (sb_idx, &geom) in geoms.iter().enumerate() {
            let cb_nx = geom.width.div_ceil(cb_w_nom);
            let cb_ny = geom.height.div_ceil(cb_h_nom);
            let mut cbs = Vec::with_capacity(cb_nx * cb_ny);
            for cby in 0..cb_ny {
                let y0 = cby * cb_h_nom;
                let y1 = (y0 + cb_h_nom).min(geom.height);
                for cbx in 0..cb_nx {
                    let x0 = cbx * cb_w_nom;
                    let x1 = (x0 + cb_w_nom).min(geom.width);
                    cbs.push(DecodedCodeblockData {
                        cb_w: x1 - x0,
                        cb_h: y1 - y0,
                        x0,
                        y0,
                        data: Vec::new(),
                        num_passes: 0,
                        zero_bitplanes: 0,
                        lblock: 3,
                        included: false,
                    });
                }
            }
            comp_sbs.push(DecodedSubbandData {
                geom,
                quant: q_vec[sb_idx],
                cb_nx,
                cb_ny,
                incl_tree: TagTree::new(cb_nx, cb_ny),
                zbp_tree: TagTree::new(cb_nx, cb_ny),
                codeblocks: cbs,
            });
        }
        subbands.push(comp_sbs);
    }

    // Parse packets according to progression order (LRCP = 0, RLCP = 1, RPCL = 2, PCRL = 3, CPRL = 4)
    let mut pkt_pos = 0usize;
    let mut decode_packet =
        |layer: u32, r: usize, c: usize, pos: &mut usize| -> Result<(), CodecError> {
            if *pos >= tile_bitstream.len() {
                return Ok(());
            }
            // Skip optional SOP marker (FF 91 00 04 Nsop_hi Nsop_lo)
            if has_sop
                && *pos + 6 <= tile_bitstream.len()
                && tile_bitstream[*pos] == 0xFF
                && tile_bitstream[*pos + 1] == MARKER_SOP
            {
                *pos += 6;
            }
            let mut reader = PacketBitReader::new(&tile_bitstream, *pos);
            let non_empty = reader.read_bit()?;
            if non_empty == 0 {
                reader.align_to_byte()?;
                *pos = reader.position();
                if has_eph
                    && *pos + 2 <= tile_bitstream.len()
                    && tile_bitstream[*pos] == 0xFF
                    && tile_bitstream[*pos + 1] == MARKER_EPH
                {
                    *pos += 2;
                }
                return Ok(());
            }

            let sb_range = if r == 0 {
                0..1
            } else {
                (1 + 3 * (r - 1))..(1 + 3 * r)
            };
            let mut pending: Vec<(usize, usize, usize)> = Vec::new();

            for sb_idx in sb_range {
                let sb = &mut subbands[c][sb_idx];
                if sb.codeblocks.is_empty() {
                    continue;
                }
                for cby in 0..sb.cb_ny {
                    for cbx in 0..sb.cb_nx {
                        let cb_idx = cby * sb.cb_nx + cbx;
                        let is_included = if !sb.codeblocks[cb_idx].included {
                            let val = sb.incl_tree.decode(cbx, cby, layer + 1, &mut reader)?;
                            val <= layer
                        } else {
                            reader.read_bit()? == 1
                        };
                        if !is_included {
                            continue;
                        }
                        if !sb.codeblocks[cb_idx].included {
                            let zbp = sb.zbp_tree.decode(cbx, cby, u32::MAX, &mut reader)?;
                            sb.codeblocks[cb_idx].zero_bitplanes = zbp;
                            sb.codeblocks[cb_idx].included = true;
                        }
                        let npasses = read_num_passes(&mut reader)?;
                        sb.codeblocks[cb_idx].num_passes += npasses;

                        while reader.read_bit()? == 1 {
                            sb.codeblocks[cb_idx].lblock += 1;
                        }
                        let extra = 31 - npasses.leading_zeros();
                        let seg_bytes =
                            reader.read_bits(sb.codeblocks[cb_idx].lblock + extra)? as usize;
                        pending.push((sb_idx, cb_idx, seg_bytes));
                    }
                }
            }

            reader.align_to_byte()?;
            *pos = reader.position();
            if has_eph
                && *pos + 2 <= tile_bitstream.len()
                && tile_bitstream[*pos] == 0xFF
                && tile_bitstream[*pos + 1] == MARKER_EPH
            {
                *pos += 2;
            }

            for (sb_idx, cb_idx, seg_bytes) in pending {
                if *pos + seg_bytes > tile_bitstream.len() {
                    return Err(CodecError::BadFrame(
                        "codeblock data truncated in packet body".into(),
                    ));
                }
                subbands[c][sb_idx].codeblocks[cb_idx]
                    .data
                    .extend_from_slice(&tile_bitstream[*pos..*pos + seg_bytes]);
                *pos += seg_bytes;
            }
            Ok(())
        };

    match prog_order {
        0 => {
            // LRCP
            for l in 0..u32::from(num_layers) {
                for r in 0..=nl as usize {
                    for c in 0..components as usize {
                        decode_packet(l, r, c, &mut pkt_pos)?;
                    }
                }
            }
        }
        1 | 2 => {
            // RLCP / RPCL (identical for single precinct per resolution)
            for r in 0..=nl as usize {
                for l in 0..u32::from(num_layers) {
                    for c in 0..components as usize {
                        decode_packet(l, r, c, &mut pkt_pos)?;
                    }
                }
            }
        }
        3 | 4 => {
            // PCRL / CPRL (single precinct)
            for c in 0..components as usize {
                for r in 0..=nl as usize {
                    for l in 0..u32::from(num_layers) {
                        decode_packet(l, r, c, &mut pkt_pos)?;
                    }
                }
            }
        }
        _ => {
            return Err(CodecError::BadFrame(format!(
                "unsupported progression order {prog_order}"
            )));
        }
    }

    Ok(ParsedCodestream {
        width,
        height,
        components,
        bits_stored,
        signed,
        num_levels: nl,
        reversible,
        mct,
        subbands,
    })
}

fn decode_subband_i32(sb: &DecodedSubbandData) -> Result<Vec<i32>, CodecError> {
    let mut out = vec![0i32; sb.geom.width * sb.geom.height];
    let m_b = sb.quant.num_bitplanes();
    for cb in &sb.codeblocks {
        if cb.num_passes == 0 {
            continue;
        }
        let coeffs = decode_codeblock(
            &cb.data,
            cb.cb_w,
            cb.cb_h,
            sb.geom.orient,
            m_b,
            cb.zero_bitplanes,
            cb.num_passes,
        )?;
        for y in 0..cb.cb_h {
            let dst_row = (cb.y0 + y) * sb.geom.width + cb.x0;
            let src_row = y * cb.cb_w;
            out[dst_row..dst_row + cb.cb_w].copy_from_slice(&coeffs[src_row..src_row + cb.cb_w]);
        }
    }
    Ok(out)
}

fn decode_subband_f64(sb: &DecodedSubbandData, bits_stored: u16) -> Result<Vec<f64>, CodecError> {
    let mut out = vec![0.0_f64; sb.geom.width * sb.geom.height];
    let m_b = sb.quant.num_bitplanes();
    let delta = sb.quant.step_size(bits_stored, sb.geom.orient);

    for cb in &sb.codeblocks {
        if cb.num_passes == 0 {
            continue;
        }
        let coeffs = decode_codeblock(
            &cb.data,
            cb.cb_w,
            cb.cb_h,
            sb.geom.orient,
            m_b,
            cb.zero_bitplanes,
            cb.num_passes,
        )?;
        for y in 0..cb.cb_h {
            let dst_row = (cb.y0 + y) * sb.geom.width + cb.x0;
            let src_row = y * cb.cb_w;
            for x in 0..cb.cb_w {
                let q = coeffs[src_row + x];
                out[dst_row + x] = if q > 0 {
                    (f64::from(q) + 0.5) * delta
                } else if q < 0 {
                    (f64::from(q) - 0.5) * delta
                } else {
                    0.0
                };
            }
        }
    }
    Ok(out)
}

// ============================================================================
// Unit tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    fn make_info(
        rows: u16,
        cols: u16,
        bits_allocated: u16,
        bits_stored: u16,
        spp: u16,
        signed: bool,
    ) -> FrameInfo {
        FrameInfo {
            rows,
            columns: cols,
            bits_allocated,
            bits_stored,
            samples_per_pixel: spp,
            pixel_representation: u16::from(signed),
            photometric_interpretation: if spp == 3 {
                "RGB".into()
            } else {
                "MONOCHROME2".into()
            },
            transfer_syntax: "1.2.840.10008.1.2.1".into(),
            rescale_slope: 1.0,
            rescale_intercept: 0.0,
            window_center: None,
            window_width: None,
        }
    }

    #[test]
    fn mq_coder_round_trip() {
        let mut enc = MqEncoder::new();
        let mut syms = Vec::new();
        let mut seed = 0x1234_5678u32;
        for i in 0..2000 {
            seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            let cx = i % NUM_MQ_CTX;
            let bit = ((seed >> 24) & 1) as u8;
            syms.push((cx, bit));
            enc.encode(cx, bit);
        }
        let bytes = enc.finish();
        let mut dec = MqDecoder::new(&bytes);
        for (idx, &(cx, expected)) in syms.iter().enumerate() {
            let got = dec.decode(cx);
            assert_eq!(got, expected, "MQ mismatch at symbol {idx}");
        }
    }

    #[test]
    fn mq_coder_all_ones_triggers_ff_stuffing() {
        let mut enc = MqEncoder::new();
        for _ in 0..512 {
            enc.encode(CTX_UNI, 1);
            enc.encode(0, 1);
        }
        let bytes = enc.finish();
        assert_ne!(bytes.last().copied(), Some(0xFF));
        let mut dec = MqDecoder::new(&bytes);
        for i in 0..512 {
            assert_eq!(dec.decode(CTX_UNI), 1, "mismatch at {i}");
            assert_eq!(dec.decode(0), 1, "mismatch at {i}");
        }
    }

    #[test]
    fn tag_tree_round_trip() {
        let vals = vec![3, 1, 4, 1, 5, 9, 2, 6, 5, 3, 5, 8];
        let mut enc_tt = TagTree::new(4, 3);
        enc_tt.set_leaf_values(&vals);
        let mut w = PacketBitWriter::new();
        for y in 0..3 {
            for x in 0..4 {
                enc_tt.encode(x, y, u32::MAX, &mut w);
            }
        }
        let bytes = w.finish();

        let mut dec_tt = TagTree::new(4, 3);
        let mut r = PacketBitReader::new(&bytes, 0);
        for y in 0..3 {
            for x in 0..4 {
                let got = dec_tt.decode(x, y, u32::MAX, &mut r).unwrap();
                assert_eq!(got, vals[y * 4 + x]);
            }
        }
    }

    #[test]
    fn packet_bit_writer_ff_stuffing_round_trip() {
        let mut w = PacketBitWriter::new();
        for _ in 0..16 {
            w.write_bit(1);
        }
        w.write_bits(0b10101, 5);
        let bytes = w.finish();
        assert_eq!(bytes[0], 0xFF);
        assert_eq!(bytes[1] & 0x80, 0, "MSB after 0xFF must be stuffed 0");

        let mut r = PacketBitReader::new(&bytes, 0);
        for _ in 0..16 {
            assert_eq!(r.read_bit().unwrap(), 1);
        }
        assert_eq!(r.read_bits(5).unwrap(), 0b10101);
        r.align_to_byte().unwrap();
        assert_eq!(r.position(), bytes.len());
    }

    #[test]
    fn dwt_53_2d_exact_odd_and_even() {
        for &(w, h) in &[(1, 1), (2, 2), (7, 5), (13, 17), (64, 64)] {
            let nl = choose_levels(w, h);
            let orig: Vec<i32> = (0..(w * h))
                .map(|i| ((i as i32 * 37) % 256) - 128)
                .collect();
            let sbs = fdwt_2d_53(&orig, w, h, nl);
            let rec = idwt_2d_53(w, h, nl, &sbs).unwrap();
            assert_eq!(orig, rec, "5/3 DWT mismatch for {w}x{h} (nl={nl})");
        }
    }

    #[test]
    fn dwt_97_2d_near_exact_odd_and_even() {
        for &(w, h) in &[(1, 1), (2, 2), (7, 5), (13, 17), (64, 64)] {
            let nl = choose_levels(w, h);
            let orig: Vec<f64> = (0..(w * h))
                .map(|i| f64::from(((i as i32 * 37) % 256) - 128))
                .collect();
            let sbs = fdwt_2d_97(&orig, w, h, nl);
            let rec = idwt_2d_97(w, h, nl, &sbs).unwrap();
            for (i, (&a, &b)) in orig.iter().zip(rec.iter()).enumerate() {
                assert!(
                    (a - b).abs() < 1e-6,
                    "9/7 DWT mismatch at {i} for {w}x{h}: {a} vs {b}"
                );
            }
        }
    }

    #[test]
    fn rct_round_trip_exact() {
        let r: Vec<i32> = (-128..128).collect();
        let g: Vec<i32> = (0..256).map(|i| ((i * 5) % 256) - 128).collect();
        let b: Vec<i32> = (0..256).map(|i| ((i * 11) % 256) - 128).collect();
        let mut planes = vec![r.clone(), g.clone(), b.clone()];
        forward_rct(&mut planes);
        inverse_rct(&mut planes);
        assert_eq!(planes[0], r);
        assert_eq!(planes[1], g);
        assert_eq!(planes[2], b);
    }

    #[test]
    fn codeblock_round_trip() {
        for orient in [
            SubbandOrient::Ll,
            SubbandOrient::Hl,
            SubbandOrient::Lh,
            SubbandOrient::Hh,
        ] {
            let coeffs: Vec<i32> = (0..64 * 64)
                .map(|i| {
                    if i % 3 == 0 {
                        0
                    } else {
                        ((i * 53) % 511) - 255
                    }
                })
                .collect();
            let enc = encode_codeblock(&coeffs, 64, 64, orient, 12);
            let dec = decode_codeblock(
                &enc.data,
                64,
                64,
                orient,
                12,
                enc.zero_bitplanes,
                enc.num_passes,
            )
            .unwrap();
            assert_eq!(coeffs, dec, "codeblock mismatch for {orient:?}");
        }
    }

    #[test]
    fn lossless_1x1_and_7x5_round_trip() {
        let info1 = make_info(1, 1, 8, 8, 1, false);
        let cs1 = encode_j2k_lossless(&info1, &[42]).unwrap();
        let dec1 = decode_j2k(&cs1).unwrap();
        assert_eq!(dec1.samples, vec![42]);

        let info75 = make_info(5, 7, 8, 8, 1, false);
        let px75: Vec<u8> = (0..35).map(|i| (i * 7) as u8).collect();
        let cs75 = encode_j2k_lossless(&info75, &px75).unwrap();
        let dec75 = decode_j2k(&cs75).unwrap();
        assert_eq!(
            dec75.samples,
            px75.iter().map(|&v| i32::from(v)).collect::<Vec<_>>()
        );
    }
}
