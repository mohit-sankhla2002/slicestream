//! Frame rendering to PNG and JPEG with Modality/VOI windowing and viewport resizing.

use std::io::Write;

use crc32fast::Hasher;
use flate2::Compression;
use flate2::write::ZlibEncoder;
use slicestream_core::FrameInfo;

use crate::CodecError;
use crate::color::{
    PaletteLut, palette_to_rgb8, rgb_planar_to_interleaved, ybr_full_422_to_rgb8, ybr_full_to_rgb8,
    ybr_ict_to_rgb8, ybr_rct_to_rgb8,
};
use crate::encode::decode_htj2k_planes;
use crate::jpeg::{DecodedJpegRaw, decode_jpeg_raw, encode_jpeg_8bit};
use crate::jpegls::{JPEGLS_LOSSLESS, JPEGLS_NEAR_LOSSLESS, decode_jpegls};
use crate::rle::{RLE_LOSSLESS, decode_rle};
use crate::samples::{MAX_PIXELS, samples};

const PNG_SIGNATURE: &[u8; 8] = b"\x89PNG\r\n\x1a\n";
const MAX_VIEWPORT_DIM: u32 = 8192;

/// Output image format for [`render_frame`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RenderedFormat {
    Jpeg,
    Png,
}

/// Explicit VOI window center and width override.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct WindowOverride {
    pub center: f64,
    pub width: f64,
}

/// Target viewport dimensions and optional source-space crop `(sx, sy, sw, sh)`.
///
/// Negative `sw` or `sh` flips horizontally or vertically respectively.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ViewportSpec {
    pub vw: u32,
    pub vh: u32,
    pub crop: Option<(f64, f64, f64, f64)>,
}

/// Rendering options for [`render_frame`].
#[derive(Debug, Clone, PartialEq)]
pub struct RenderOptions {
    pub format: RenderedFormat,
    pub quality: u8,
    pub window: Option<WindowOverride>,
    pub viewport: Option<ViewportSpec>,
    pub preserve_aspect: bool,
    /// Palette Color Lookup Table used when rendering `PALETTE COLOR` frames.
    pub palette: Option<PaletteLut>,
    /// DICOM Planar Configuration (`0` = color-by-pixel, `1` = color-by-plane).
    pub planar_configuration: u16,
}

impl Default for RenderOptions {
    fn default() -> Self {
        Self {
            format: RenderedFormat::Png,
            quality: 90,
            window: None,
            viewport: None,
            preserve_aspect: true,
            palette: None,
            planar_configuration: 0,
        }
    }
}

enum DecodedPixels {
    Gray {
        width: u32,
        height: u32,
        samples: Vec<i32>,
    },
    Rgb {
        width: u32,
        height: u32,
        pixels: Vec<u8>,
    },
}

fn write_png_chunk(out: &mut Vec<u8>, chunk_type: &[u8; 4], data: &[u8]) -> Result<(), CodecError> {
    let len = u32::try_from(data.len())
        .map_err(|_| CodecError::Encode("PNG chunk exceeds 4 GiB".into()))?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(chunk_type);
    out.extend_from_slice(data);

    let mut hasher = Hasher::new();
    hasher.update(chunk_type);
    hasher.update(data);
    out.extend_from_slice(&hasher.finalize().to_be_bytes());
    Ok(())
}

/// Encode 8-bit grayscale (`rgb = false`) or RGB (`rgb = true`) pixels as a PNG image.
pub fn encode_png(
    width: u32,
    height: u32,
    rgb: bool,
    pixels: &[u8],
) -> Result<Vec<u8>, CodecError> {
    if width == 0 || height == 0 {
        return Err(CodecError::Encode("empty PNG dimensions".into()));
    }
    let pixel_count = u64::from(width) * u64::from(height);
    if pixel_count > MAX_PIXELS {
        return Err(CodecError::Encode(format!(
            "{width} x {height} exceeds {MAX_PIXELS} pixels"
        )));
    }
    let channels = if rgb { 3 } else { 1 };
    let expected = pixel_count as usize * channels;
    if pixels.len() != expected {
        return Err(CodecError::BadFrame(format!(
            "expected {expected} pixel bytes for {width}x{height} (rgb={rgb}), got {}",
            pixels.len()
        )));
    }

    let row_bytes = width as usize * channels;
    let mut zlib = ZlibEncoder::new(Vec::new(), Compression::fast());
    for row in pixels.chunks_exact(row_bytes) {
        zlib.write_all(&[0u8])
            .map_err(|e| CodecError::Encode(format!("png zlib write: {e}")))?;
        zlib.write_all(row)
            .map_err(|e| CodecError::Encode(format!("png zlib write: {e}")))?;
    }
    let idat = zlib
        .finish()
        .map_err(|e| CodecError::Encode(format!("png zlib finish: {e}")))?;

    let mut ihdr = [0u8; 13];
    ihdr[0..4].copy_from_slice(&width.to_be_bytes());
    ihdr[4..8].copy_from_slice(&height.to_be_bytes());
    ihdr[8] = 8; // bit depth
    ihdr[9] = if rgb { 2 } else { 0 }; // color type: RGB or Grayscale
    ihdr[10] = 0; // compression method
    ihdr[11] = 0; // filter method
    ihdr[12] = 0; // interlace method

    let mut out = Vec::with_capacity(PNG_SIGNATURE.len() + 25 + idat.len() + 24);
    out.extend_from_slice(PNG_SIGNATURE);
    write_png_chunk(&mut out, b"IHDR", &ihdr)?;
    write_png_chunk(&mut out, b"IDAT", &idat)?;
    write_png_chunk(&mut out, b"IEND", &[])?;
    Ok(out)
}

fn effective_gray_info(info: &FrameInfo, transfer_syntax: &str) -> FrameInfo {
    let mut out = info.clone();
    out.transfer_syntax = transfer_syntax.to_string();
    if out.bits_stored == 0 && matches!(out.bits_allocated, 8 | 16) {
        out.bits_stored = out.bits_allocated;
    }
    out
}

fn decode_native_pixels(
    frame_bytes: &[u8],
    info: &FrameInfo,
    planar: bool,
) -> Result<DecodedPixels, CodecError> {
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
    let (width, height) = (u32::from(info.columns), u32::from(info.rows));
    match info.samples_per_pixel {
        1 => {
            let eff = effective_gray_info(info, &info.transfer_syntax);
            let s = samples(frame_bytes, &eff)?;
            Ok(DecodedPixels::Gray {
                width,
                height,
                samples: s,
            })
        }
        3 => {
            if info.bits_allocated != 8 {
                return Err(CodecError::BadFrame(format!(
                    "3-sample native rendering requires 8 bits allocated, got {}",
                    info.bits_allocated
                )));
            }
            let (w, h) = (width as usize, height as usize);
            let pixels = match info.photometric_interpretation.trim() {
                "YBR_FULL_422" => ybr_full_422_to_rgb8(frame_bytes, w, h)?,
                "YBR_FULL" => ybr_full_to_rgb8(frame_bytes, w, h, planar)?,
                "YBR_ICT" => ybr_ict_to_rgb8(frame_bytes, w, h, planar)?,
                "YBR_RCT" => ybr_rct_to_rgb8(frame_bytes, w, h, planar)?,
                _ => {
                    if planar {
                        rgb_planar_to_interleaved(frame_bytes, pixel_count as usize, 1)?
                    } else {
                        let expected = pixel_count as usize * 3;
                        if frame_bytes.len() != expected {
                            return Err(CodecError::BadFrame(format!(
                                "expected {expected} RGB bytes, got {}",
                                frame_bytes.len()
                            )));
                        }
                        frame_bytes.to_vec()
                    }
                }
            };
            Ok(DecodedPixels::Rgb {
                width,
                height,
                pixels,
            })
        }
        other => Err(CodecError::BadFrame(format!(
            "unsupported samples_per_pixel {other}"
        ))),
    }
}

fn decode_frame_pixels(
    frame_bytes: &[u8],
    info: &FrameInfo,
    planar: bool,
) -> Result<DecodedPixels, CodecError> {
    match info.transfer_syntax.as_str() {
        "1.2.840.10008.1.2" | "1.2.840.10008.1.2.1" | "1.2.840.10008.1.2.2" => {
            decode_native_pixels(frame_bytes, info, planar)
        }
        RLE_LOSSLESS => {
            let native_le = decode_rle(frame_bytes, info)?;
            let le_info = effective_gray_info(info, "1.2.840.10008.1.2.1");
            decode_native_pixels(&native_le, &le_info, planar)
        }
        JPEGLS_LOSSLESS | JPEGLS_NEAR_LOSSLESS => {
            let decoded = decode_jpegls(frame_bytes)?;
            let mut le_info = info.clone();
            le_info.transfer_syntax = "1.2.840.10008.1.2.1".to_string();
            le_info.rows = decoded.height;
            le_info.columns = decoded.width;
            le_info.samples_per_pixel = decoded.samples_per_pixel;
            le_info.bits_allocated = if decoded.precision > 8 { 16 } else { 8 };
            le_info.bits_stored = u16::from(decoded.precision);
            decode_native_pixels(&decoded.pixels, &le_info, planar)
        }
        "1.2.840.10008.1.2.4.50"
        | "1.2.840.10008.1.2.4.51"
        | "1.2.840.10008.1.2.4.57"
        | "1.2.840.10008.1.2.4.70" => {
            let (w, h, raw) = decode_jpeg_raw(frame_bytes)?;
            let (width, height) = (u32::from(w), u32::from(h));
            match raw {
                DecodedJpegRaw::Gray8(v) => Ok(DecodedPixels::Gray {
                    width,
                    height,
                    samples: v.into_iter().map(i32::from).collect(),
                }),
                DecodedJpegRaw::Gray16(v) => {
                    let signed = info.pixel_representation == 1;
                    let bits = if info.bits_stored > 0 && info.bits_stored <= 16 {
                        info.bits_stored
                    } else {
                        16
                    };
                    let mask = (1u32 << bits) - 1;
                    let sign_bit = 1u32 << (bits - 1);
                    let samples = v
                        .into_iter()
                        .map(|raw_u16| {
                            let word = u32::from(raw_u16) & mask;
                            if signed && word & sign_bit != 0 {
                                word as i32 - (1i32 << bits)
                            } else {
                                word as i32
                            }
                        })
                        .collect();
                    Ok(DecodedPixels::Gray {
                        width,
                        height,
                        samples,
                    })
                }
                DecodedJpegRaw::Rgb8(pixels) => Ok(DecodedPixels::Rgb {
                    width,
                    height,
                    pixels,
                }),
            }
        }
        "1.2.840.10008.1.2.4.201" | "1.2.840.10008.1.2.4.202" | "1.2.840.10008.1.2.4.203" => {
            let decoded = decode_htj2k_planes(frame_bytes)?;
            let (width, height, bit_depth, mut planes) = (
                decoded.width,
                decoded.height,
                decoded.bit_depth,
                decoded.planes,
            );
            if planes.len() == 1 {
                Ok(DecodedPixels::Gray {
                    width,
                    height,
                    samples: planes.pop().unwrap_or_default(),
                })
            } else {
                let n = width as usize * height as usize;
                let shift = bit_depth.saturating_sub(8);
                let mut pixels = Vec::with_capacity(n * 3);
                for i in 0..n {
                    for plane in &planes {
                        pixels.push((plane[i] >> shift).clamp(0, 255) as u8);
                    }
                }
                Ok(DecodedPixels::Rgb {
                    width,
                    height,
                    pixels,
                })
            }
        }
        other => Err(CodecError::BadFrame(format!(
            "unsupported transfer syntax for rendering: {other}"
        ))),
    }
}

fn apply_grayscale_lut(
    raw: &[i32],
    info: &FrameInfo,
    window_override: Option<WindowOverride>,
) -> Vec<u8> {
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

    let explicit = window_override
        .filter(|w| w.center.is_finite() && w.width.is_finite() && w.width > 0.0)
        .map(|w| (w.center, w.width))
        .or_else(|| match (info.window_center, info.window_width) {
            (Some(c), Some(w)) if c.is_finite() && w.is_finite() && w > 0.0 => Some((c, w)),
            _ => None,
        });

    let invert = info.photometric_interpretation == "MONOCHROME1";
    let mut out = Vec::with_capacity(raw.len());

    if let Some((center, width)) = explicit {
        let low = center - width * 0.5;
        for &s in raw {
            let rescaled = f64::from(s) * slope + intercept;
            let mapped = (((rescaled - low) * 255.0) / width)
                .round()
                .clamp(0.0, 255.0) as u8;
            out.push(if invert { 255 - mapped } else { mapped });
        }
    } else {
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
            let val = if invert { 255 } else { 0 };
            out.resize(raw.len(), val);
        } else {
            for &s in raw {
                let rescaled = f64::from(s) * slope + intercept;
                let mapped = (((rescaled - min_v) * 255.0) / span)
                    .round()
                    .clamp(0.0, 255.0) as u8;
                out.push(if invert { 255 - mapped } else { mapped });
            }
        }
    }

    out
}

fn axis_endpoints(origin: f64, span: f64) -> (f64, f64) {
    if span >= 0.0 || origin + span >= 0.0 {
        (origin, origin + span)
    } else {
        (origin - span, origin)
    }
}

fn apply_viewport(
    pixels: Vec<u8>,
    src_w: u32,
    src_h: u32,
    channels: usize,
    vp: ViewportSpec,
    preserve_aspect: bool,
) -> Result<(u32, u32, Vec<u8>), CodecError> {
    let (sx, sy, sw, sh) = match vp.crop {
        Some((sx, sy, sw, sh)) => {
            if !sx.is_finite() || !sy.is_finite() || !sw.is_finite() || !sh.is_finite() {
                return Err(CodecError::BadFrame("non-finite crop coordinates".into()));
            }
            if sw.abs() <= f64::EPSILON || sh.abs() <= f64::EPSILON {
                return Err(CodecError::BadFrame("zero-sized crop region".into()));
            }
            (sx, sy, sw, sh)
        }
        None => (0.0, 0.0, f64::from(src_w), f64::from(src_h)),
    };

    let max_w = vp.vw.clamp(1, MAX_VIEWPORT_DIM);
    let max_h = vp.vh.clamp(1, MAX_VIEWPORT_DIM);
    let reg_w = sw.abs();
    let reg_h = sh.abs();

    let (out_w, out_h) = if preserve_aspect {
        let scale = (f64::from(max_w) / reg_w).min(f64::from(max_h) / reg_h);
        let w = (reg_w * scale).round().clamp(1.0, f64::from(max_w)) as u32;
        let h = (reg_h * scale).round().clamp(1.0, f64::from(max_h)) as u32;
        (w, h)
    } else {
        (max_w, max_h)
    };

    if vp.crop.is_none() && out_w == src_w && out_h == src_h {
        return Ok((src_w, src_h, pixels));
    }

    let (x0, x1) = axis_endpoints(sx, sw);
    let (y0, y1) = axis_endpoints(sy, sh);
    let sw_usize = src_w as usize;
    let max_x = (src_w - 1) as f64;
    let max_y = (src_h - 1) as f64;

    let mut out = Vec::with_capacity(out_w as usize * out_h as usize * channels);
    for oy in 0..out_h {
        let v = (f64::from(oy) + 0.5) / f64::from(out_h);
        let fy = (y0 + v * (y1 - y0) - 0.5).clamp(0.0, max_y);
        let y_lo = fy.floor() as usize;
        let y_hi = (y_lo + 1).min(src_h as usize - 1);
        let ty = fy - y_lo as f64;
        let row0 = y_lo * sw_usize * channels;
        let row1 = y_hi * sw_usize * channels;

        for ox in 0..out_w {
            let u = (f64::from(ox) + 0.5) / f64::from(out_w);
            let fx = (x0 + u * (x1 - x0) - 0.5).clamp(0.0, max_x);
            let x_lo = fx.floor() as usize;
            let x_hi = (x_lo + 1).min(src_w as usize - 1);
            let tx = fx - x_lo as f64;

            let i00 = row0 + x_lo * channels;
            let i10 = row0 + x_hi * channels;
            let i01 = row1 + x_lo * channels;
            let i11 = row1 + x_hi * channels;

            for c in 0..channels {
                let p00 = f64::from(pixels[i00 + c]);
                let p10 = f64::from(pixels[i10 + c]);
                let p01 = f64::from(pixels[i01 + c]);
                let p11 = f64::from(pixels[i11 + c]);
                let top = p00 + (p10 - p00) * tx;
                let bot = p01 + (p11 - p01) * tx;
                let val = (top + (bot - top) * ty).round().clamp(0.0, 255.0) as u8;
                out.push(val);
            }
        }
    }

    Ok((out_w, out_h, out))
}

/// Direct 8-bit or 16-bit native monochrome windowing via a precomputed LUT,
/// avoiding the intermediate `Vec<i32>` allocation and per-pixel `f64` math.
/// Returns `Ok(Some((w, h, pixels)))` when the fast path applies, or `Ok(None)`
/// to fall back to the general decoder.
fn try_render_native_monochrome_lut(
    frame_bytes: &[u8],
    info: &FrameInfo,
    window_override: Option<WindowOverride>,
) -> Result<Option<(u32, u32, Vec<u8>)>, CodecError> {
    if info.samples_per_pixel != 1 || info.photometric_interpretation.trim() == "PALETTE COLOR" {
        return Ok(None);
    }
    let big_endian = match info.transfer_syntax.as_str() {
        "1.2.840.10008.1.2" | "1.2.840.10008.1.2.1" => false,
        "1.2.840.10008.1.2.2" => true,
        _ => return Ok(None),
    };
    if !matches!(info.bits_allocated, 8 | 16) {
        return Ok(None);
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
    let bps = usize::from(info.bits_allocated / 8);
    let expected = pixel_count as usize * bps;
    if frame_bytes.len() != expected {
        return Err(CodecError::BadFrame(format!(
            "expected {expected} pixel bytes, got {}",
            frame_bytes.len()
        )));
    }

    let bits = if info.bits_stored > 0 && info.bits_stored <= info.bits_allocated {
        info.bits_stored
    } else {
        info.bits_allocated
    };
    let signed = info.pixel_representation == 1;
    let mask = ((1u32 << bits) - 1) as usize;
    let sign_bit = 1usize << (bits - 1);
    let sign_sub = 1i32 << bits;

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
    let explicit = window_override
        .filter(|w| w.center.is_finite() && w.width.is_finite() && w.width > 0.0)
        .map(|w| (w.center, w.width))
        .or_else(|| match (info.window_center, info.window_width) {
            (Some(c), Some(w)) if c.is_finite() && w.is_finite() && w > 0.0 => Some((c, w)),
            _ => None,
        });
    let invert = info.photometric_interpretation == "MONOCHROME1";

    let decode_idx = |idx: usize| -> i32 {
        if signed && (idx & sign_bit) != 0 {
            idx as i32 - sign_sub
        } else {
            idx as i32
        }
    };

    // Determine (low, span) in rescaled space, matching `apply_grayscale_lut`.
    let (low, span) = if let Some((center, width)) = explicit {
        (center - width * 0.5, width)
    } else {
        let (min_s, max_s) = if bps == 1 {
            let mut mn = i32::MAX;
            let mut mx = i32::MIN;
            for &b in frame_bytes {
                let s = decode_idx(usize::from(b) & mask);
                if s < mn {
                    mn = s;
                }
                if s > mx {
                    mx = s;
                }
            }
            (mn, mx)
        } else {
            let mut mn = i32::MAX;
            let mut mx = i32::MIN;
            for chunk in frame_bytes.chunks_exact(2) {
                let word = if big_endian {
                    u16::from_be_bytes([chunk[0], chunk[1]])
                } else {
                    u16::from_le_bytes([chunk[0], chunk[1]])
                };
                let s = decode_idx(usize::from(word) & mask);
                if s < mn {
                    mn = s;
                }
                if s > mx {
                    mx = s;
                }
            }
            (mn, mx)
        };
        let a = f64::from(min_s) * slope + intercept;
        let b = f64::from(max_s) * slope + intercept;
        let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
        (lo, hi - lo)
    };

    let (width, height) = (u32::from(info.columns), u32::from(info.rows));
    if !span.is_finite() || span <= f64::EPSILON {
        let val = if invert { 255u8 } else { 0u8 };
        return Ok(Some((width, height, vec![val; pixel_count as usize])));
    }

    let lut_len = 1usize << bits;
    let mut lut = vec![0u8; lut_len];
    for (idx, slot) in lut.iter_mut().enumerate() {
        let rescaled = f64::from(decode_idx(idx)) * slope + intercept;
        let mapped = (((rescaled - low) * 255.0) / span)
            .round()
            .clamp(0.0, 255.0) as u8;
        *slot = if invert { 255 - mapped } else { mapped };
    }

    let mut out = Vec::with_capacity(pixel_count as usize);
    if bps == 1 {
        for &b in frame_bytes {
            out.push(lut[usize::from(b) & mask]);
        }
    } else if big_endian {
        for chunk in frame_bytes.chunks_exact(2) {
            let word = u16::from_be_bytes([chunk[0], chunk[1]]);
            out.push(lut[usize::from(word) & mask]);
        }
    } else {
        for chunk in frame_bytes.chunks_exact(2) {
            let word = u16::from_le_bytes([chunk[0], chunk[1]]);
            out.push(lut[usize::from(word) & mask]);
        }
    }

    Ok(Some((width, height, out)))
}

/// Render a DICOM frame (native, RLE, JPEG, JPEG-LS, or HTJ2K) to PNG or JPEG.
pub fn render_frame(
    frame_bytes: &[u8],
    info: &FrameInfo,
    opts: &RenderOptions,
) -> Result<Vec<u8>, CodecError> {
    let (src_w, src_h, is_rgb, pixels_8bit) = if let Some((w, h, windowed)) =
        try_render_native_monochrome_lut(frame_bytes, info, opts.window)?
    {
        (w, h, false, windowed)
    } else {
        let planar = opts.planar_configuration == 1;
        let decoded = decode_frame_pixels(frame_bytes, info, planar)?;
        match decoded {
            DecodedPixels::Gray {
                width,
                height,
                samples,
            } => {
                if info.photometric_interpretation.trim() == "PALETTE COLOR" {
                    let lut = opts.palette.as_ref().ok_or_else(|| {
                        CodecError::BadFrame(
                            "PALETTE COLOR frame requires RenderOptions::palette".into(),
                        )
                    })?;
                    let rgb = palette_to_rgb8(&samples, lut);
                    (width, height, true, rgb)
                } else {
                    let windowed = apply_grayscale_lut(&samples, info, opts.window);
                    (width, height, false, windowed)
                }
            }
            DecodedPixels::Rgb {
                width,
                height,
                pixels,
            } => (width, height, true, pixels),
        }
    };

    let channels = if is_rgb { 3 } else { 1 };
    let (out_w, out_h, final_pixels) = if let Some(vp) = opts.viewport {
        apply_viewport(
            pixels_8bit,
            src_w,
            src_h,
            channels,
            vp,
            opts.preserve_aspect,
        )?
    } else {
        (src_w, src_h, pixels_8bit)
    };

    match opts.format {
        RenderedFormat::Png => encode_png(out_w, out_h, is_rgb, &final_pixels),
        RenderedFormat::Jpeg => {
            let w = u16::try_from(out_w)
                .map_err(|_| CodecError::Encode(format!("JPEG width {out_w} exceeds u16::MAX")))?;
            let h = u16::try_from(out_h)
                .map_err(|_| CodecError::Encode(format!("JPEG height {out_h} exceeds u16::MAX")))?;
            encode_jpeg_8bit(w, h, is_rgb, &final_pixels, opts.quality)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use flate2::read::ZlibDecoder;

    use super::*;
    use crate::encode::encode;
    use crate::jpeg::decode_jpeg;
    use crate::rle::encode_rle;

    fn gray_info(rows: u16, cols: u16, ba: u16, ts: &str) -> FrameInfo {
        FrameInfo {
            rows,
            columns: cols,
            bits_allocated: ba,
            bits_stored: ba,
            samples_per_pixel: 1,
            pixel_representation: 0,
            photometric_interpretation: "MONOCHROME2".into(),
            transfer_syntax: ts.into(),
            rescale_slope: 1.0,
            rescale_intercept: 0.0,
            window_center: None,
            window_width: None,
        }
    }

    fn decode_test_png(png: &[u8]) -> (u32, u32, u8, Vec<u8>) {
        assert_eq!(&png[..8], PNG_SIGNATURE);
        let mut pos = 8usize;
        let mut width = 0u32;
        let mut height = 0u32;
        let mut color_type = 0u8;
        let mut idat = Vec::new();
        let mut saw_iend = false;

        while pos < png.len() {
            let len = u32::from_be_bytes(png[pos..pos + 4].try_into().unwrap()) as usize;
            let ctype = &png[pos + 4..pos + 8];
            let data = &png[pos + 8..pos + 8 + len];
            let crc = u32::from_be_bytes(png[pos + 8 + len..pos + 12 + len].try_into().unwrap());
            let mut hasher = Hasher::new();
            hasher.update(ctype);
            hasher.update(data);
            assert_eq!(crc, hasher.finalize(), "CRC mismatch for {ctype:?}");

            match ctype {
                b"IHDR" => {
                    width = u32::from_be_bytes(data[0..4].try_into().unwrap());
                    height = u32::from_be_bytes(data[4..8].try_into().unwrap());
                    assert_eq!(data[8], 8);
                    color_type = data[9];
                }
                b"IDAT" => idat.extend_from_slice(data),
                b"IEND" => saw_iend = true,
                _ => {}
            }
            pos += 12 + len;
        }
        assert!(saw_iend);
        let mut dec = ZlibDecoder::new(&idat[..]);
        let mut raw = Vec::new();
        dec.read_to_end(&mut raw).unwrap();
        let channels = if color_type == 2 { 3 } else { 1 };
        let stride = 1 + width as usize * channels;
        assert_eq!(raw.len(), height as usize * stride);
        let mut pixels = Vec::with_capacity(width as usize * height as usize * channels);
        for row in raw.chunks_exact(stride) {
            assert_eq!(row[0], 0);
            pixels.extend_from_slice(&row[1..]);
        }
        (width, height, color_type, pixels)
    }

    #[test]
    fn png_signature_chunks_and_pixels() {
        let pixels = vec![10u8, 20, 30, 40, 50, 60];
        let png = encode_png(3, 2, false, &pixels).unwrap();
        let (w, h, ct, dec) = decode_test_png(&png);
        assert_eq!((w, h, ct), (3, 2, 0));
        assert_eq!(dec, pixels);

        let rgb = vec![1u8, 2, 3, 4, 5, 6];
        let png_rgb = encode_png(2, 1, true, &rgb).unwrap();
        let (w, h, ct, dec_rgb) = decode_test_png(&png_rgb);
        assert_eq!((w, h, ct), (2, 1, 2));
        assert_eq!(dec_rgb, rgb);
    }

    #[test]
    fn render_monochrome1_and_monochrome2_windowing() {
        let mut info = gray_info(1, 3, 16, "1.2.840.10008.1.2.1");
        info.rescale_slope = 2.0;
        info.rescale_intercept = -1000.0;
        // Raw: [500, 600, 700] -> Rescaled: [0, 200, 400]
        let raw: Vec<u8> = [500u16, 600, 700]
            .into_iter()
            .flat_map(u16::to_le_bytes)
            .collect();

        let opts = RenderOptions {
            format: RenderedFormat::Png,
            quality: 90,
            window: Some(WindowOverride {
                center: 200.0,
                width: 400.0,
            }),
            viewport: None,
            preserve_aspect: true,
            ..RenderOptions::default()
        };
        let (_, _, _, p2) = decode_test_png(&render_frame(&raw, &info, &opts).unwrap());
        assert_eq!(p2, vec![0, 128, 255]);

        info.photometric_interpretation = "MONOCHROME1".into();
        let (_, _, _, p1) = decode_test_png(&render_frame(&raw, &info, &opts).unwrap());
        assert_eq!(p1, vec![255, 127, 0]);
    }

    #[test]
    fn render_viewport_aspect_preserving_and_flip() {
        let info = gray_info(4, 8, 8, "1.2.840.10008.1.2.1");
        let mut pixels = Vec::new();
        for y in 0..4u8 {
            for x in 0..8u8 {
                pixels.push(x * 32 + y);
            }
        }

        // Fit 8x4 into 16x16 preserving aspect -> 16x8
        let opts_aspect = RenderOptions {
            format: RenderedFormat::Png,
            quality: 90,
            window: Some(WindowOverride {
                center: 127.5,
                width: 255.0,
            }),
            viewport: Some(ViewportSpec {
                vw: 16,
                vh: 16,
                crop: None,
            }),
            preserve_aspect: true,
            ..RenderOptions::default()
        };
        let (w, h, _, _) = decode_test_png(&render_frame(&pixels, &info, &opts_aspect).unwrap());
        assert_eq!((w, h), (16, 8));

        // Flip horizontally via negative sw
        let opts_flip = RenderOptions {
            format: RenderedFormat::Png,
            quality: 90,
            window: Some(WindowOverride {
                center: 127.5,
                width: 255.0,
            }),
            viewport: Some(ViewportSpec {
                vw: 8,
                vh: 4,
                crop: Some((0.0, 0.0, -8.0, 4.0)),
            }),
            preserve_aspect: false,
            ..RenderOptions::default()
        };
        let (_, _, _, flipped) =
            decode_test_png(&render_frame(&pixels, &info, &opts_flip).unwrap());
        assert!(flipped[0] > flipped[7]);
    }

    #[test]
    fn render_from_rle_jpeg_and_htj2k_sources() {
        // RLE -> JPEG
        let native_info = gray_info(16, 16, 8, "1.2.840.10008.1.2.1");
        let pixels: Vec<u8> = (0..256).map(|i| i as u8).collect();
        let rle = encode_rle(&pixels, &native_info).unwrap();
        let rle_info = gray_info(16, 16, 8, RLE_LOSSLESS);
        let jpeg_opts = RenderOptions {
            format: RenderedFormat::Jpeg,
            quality: 95,
            window: None,
            viewport: None,
            preserve_aspect: true,
            ..RenderOptions::default()
        };
        let rendered_jpg = render_frame(&rle, &rle_info, &jpeg_opts).unwrap();
        let dec_jpg = decode_jpeg(&rendered_jpg).unwrap();
        assert_eq!(
            (dec_jpg.width, dec_jpg.height, dec_jpg.samples_per_pixel),
            (16, 16, 1)
        );

        // JPEG -> PNG
        let jpg_info = gray_info(16, 16, 8, crate::jpeg::JPEG_BASELINE);
        let rendered_png = render_frame(
            &rendered_jpg,
            &jpg_info,
            &RenderOptions {
                format: RenderedFormat::Png,
                ..jpeg_opts.clone()
            },
        )
        .unwrap();
        let (pw, ph, _, _) = decode_test_png(&rendered_png);
        assert_eq!((pw, ph), (16, 16));

        // HTJ2K -> PNG
        let samples_i32: Vec<i32> = pixels.iter().map(|&b| i32::from(b)).collect();
        let htj = encode(&samples_i32, &native_info).unwrap();
        let htj_info = gray_info(16, 16, 8, crate::HTJ2K_RPCL);
        let htj_png = render_frame(
            &htj.codestream,
            &htj_info,
            &RenderOptions {
                format: RenderedFormat::Png,
                window: Some(WindowOverride {
                    center: 127.5,
                    width: 255.0,
                }),
                ..jpeg_opts.clone()
            },
        )
        .unwrap();
        let (hw, hh, _, hpix) = decode_test_png(&htj_png);
        assert_eq!((hw, hh), (16, 16));
        assert_eq!(hpix, pixels);

        // JPEG-LS Lossless -> PNG
        let jpls = crate::jpegls::encode_jpegls(&pixels, &native_info, 0).unwrap();
        let jpls_info = gray_info(16, 16, 8, JPEGLS_LOSSLESS);
        let jpls_png = render_frame(
            &jpls,
            &jpls_info,
            &RenderOptions {
                format: RenderedFormat::Png,
                window: Some(WindowOverride {
                    center: 127.5,
                    width: 255.0,
                }),
                ..jpeg_opts
            },
        )
        .unwrap();
        let (jw, jh, _, jpix) = decode_test_png(&jpls_png);
        assert_eq!((jw, jh), (16, 16));
        assert_eq!(jpix, pixels);
    }

    fn color_info(rows: u16, cols: u16, photometric: &str) -> FrameInfo {
        FrameInfo {
            rows,
            columns: cols,
            bits_allocated: 8,
            bits_stored: 8,
            samples_per_pixel: 3,
            pixel_representation: 0,
            photometric_interpretation: photometric.into(),
            transfer_syntax: "1.2.840.10008.1.2.1".into(),
            rescale_slope: 1.0,
            rescale_intercept: 0.0,
            window_center: None,
            window_width: None,
        }
    }

    fn assert_valid_png_and_jpeg(
        frame: &[u8],
        info: &FrameInfo,
        base_opts: &RenderOptions,
        expected_rgb: &[u8],
        tolerance: u8,
    ) {
        let png = render_frame(
            frame,
            info,
            &RenderOptions {
                format: RenderedFormat::Png,
                ..base_opts.clone()
            },
        )
        .unwrap();
        let (pw, ph, ct, dec_png) = decode_test_png(&png);
        assert_eq!(
            (pw, ph, ct),
            (u32::from(info.columns), u32::from(info.rows), 2)
        );
        assert_eq!(dec_png.len(), expected_rgb.len());
        for (a, b) in dec_png.iter().zip(expected_rgb.iter()) {
            assert!(
                a.abs_diff(*b) <= tolerance,
                "PNG pixel mismatch for {}: got {a}, expected {b}",
                info.photometric_interpretation
            );
        }

        let jpg = render_frame(
            frame,
            info,
            &RenderOptions {
                format: RenderedFormat::Jpeg,
                quality: 95,
                ..base_opts.clone()
            },
        )
        .unwrap();
        let dec_jpg = decode_jpeg(&jpg).unwrap();
        assert_eq!(
            (dec_jpg.width, dec_jpg.height, dec_jpg.samples_per_pixel),
            (info.columns, info.rows, 3)
        );
    }

    #[test]
    fn render_palette_color_png_jpeg_viewport_and_missing_lut_error() {
        let mut info = gray_info(2, 2, 8, "1.2.840.10008.1.2.1");
        info.photometric_interpretation = "PALETTE COLOR".into();
        let indices = vec![0u8, 1, 2, 3];

        // Missing palette must return BadFrame
        assert!(matches!(
            render_frame(&indices, &info, &RenderOptions::default()),
            Err(CodecError::BadFrame(_))
        ));

        let desc = crate::color::PaletteLutDescriptor {
            entries: 4,
            first_mapped: 0,
            bits: 8,
        };
        let lut = PaletteLut {
            red: (desc, vec![255, 0, 0, 128]),
            green: (desc, vec![0, 255, 0, 128]),
            blue: (desc, vec![0, 0, 255, 128]),
        };
        let expected_rgb = vec![255, 0, 0, 0, 255, 0, 0, 0, 255, 128, 128, 128];
        let opts = RenderOptions {
            palette: Some(lut),
            ..RenderOptions::default()
        };
        assert_valid_png_and_jpeg(&indices, &info, &opts, &expected_rgb, 0);

        // Viewport scaling on PALETTE COLOR
        let scaled_png = render_frame(
            &indices,
            &info,
            &RenderOptions {
                viewport: Some(ViewportSpec {
                    vw: 4,
                    vh: 4,
                    crop: None,
                }),
                ..opts
            },
        )
        .unwrap();
        let (sw, sh, ct, _) = decode_test_png(&scaled_png);
        assert_eq!((sw, sh, ct), (4, 4, 2));
    }

    #[test]
    fn render_ybr_full_ybr_422_ybr_ict_ybr_rct_and_planar_rgb() {
        let rgb = vec![
            255, 0, 0, // red
            0, 255, 0, // green
            0, 0, 255, // blue
            120, 180, 60, // arbitrary
        ];
        let ybr = crate::color::rgb8_to_ybr_full(&rgb);

        // YBR_FULL interleaved
        let ybr_info = color_info(2, 2, "YBR_FULL");
        assert_valid_png_and_jpeg(&ybr, &ybr_info, &RenderOptions::default(), &rgb, 1);

        // YBR_FULL planar
        let ybr_planar = vec![
            ybr[0], ybr[3], ybr[6], ybr[9], // Y
            ybr[1], ybr[4], ybr[7], ybr[10], // Cb
            ybr[2], ybr[5], ybr[8], ybr[11], // Cr
        ];
        assert_valid_png_and_jpeg(
            &ybr_planar,
            &ybr_info,
            &RenderOptions {
                planar_configuration: 1,
                ..RenderOptions::default()
            },
            &rgb,
            1,
        );

        // YBR_FULL_422 (2x2 neutral gray pairs)
        let ybr422_info = color_info(2, 2, "YBR_FULL_422");
        let ybr422 = vec![40, 80, 128, 128, 160, 220, 128, 128];
        let expected_422 = vec![40, 40, 40, 80, 80, 80, 160, 160, 160, 220, 220, 220];
        assert_valid_png_and_jpeg(
            &ybr422,
            &ybr422_info,
            &RenderOptions::default(),
            &expected_422,
            0,
        );

        // YBR_ICT interleaved
        let ict_info = color_info(2, 2, "YBR_ICT");
        assert_valid_png_and_jpeg(&ybr, &ict_info, &RenderOptions::default(), &rgb, 1);

        // YBR_RCT interleaved
        let rct_info = color_info(1, 2, "YBR_RCT");
        let rct = vec![105, 108, 168, 92, 168, 98];
        let expected_rct = vec![140, 100, 80, 60, 90, 130];
        assert_valid_png_and_jpeg(&rct, &rct_info, &RenderOptions::default(), &expected_rct, 0);

        // RGB planar (planar_configuration == 1) + viewport scaling
        let rgb_info = color_info(2, 2, "RGB");
        let rgb_planar = vec![
            255, 0, 0, 120, // R
            0, 255, 0, 180, // G
            0, 0, 255, 60, // B
        ];
        let planar_opts = RenderOptions {
            planar_configuration: 1,
            ..RenderOptions::default()
        };
        assert_valid_png_and_jpeg(&rgb_planar, &rgb_info, &planar_opts, &rgb, 0);

        let scaled = render_frame(
            &rgb_planar,
            &rgb_info,
            &RenderOptions {
                viewport: Some(ViewportSpec {
                    vw: 6,
                    vh: 6,
                    crop: None,
                }),
                ..planar_opts
            },
        )
        .unwrap();
        let (sw, sh, ct, _) = decode_test_png(&scaled);
        assert_eq!((sw, sh, ct), (6, 6, 2));
    }
}
