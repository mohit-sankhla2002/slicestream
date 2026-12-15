//! Standalone WebAssembly HTJ2K decoder and DICOM grayscale windowing kernel.
//!
//! Exposes both a safe, panic-free Rust API ([`decode_htj2k`], [`window_to_rgba`],
//! [`decode_htj2k_rgba`]) and a minimal C ABI for `wasm32-unknown-unknown` without
//! `wasm-bindgen`.

use std::cell::RefCell;

use openjph_core::codestream::Codestream;
use openjph_core::file::MemInfile;

/// Maximum decoded image size accepted by [`decode_htj2k`] (8192 × 8192 pixels).
const MAX_PIXELS: u64 = 67_108_864;

/// Fallback VOI window center when input parameters are missing/invalid and samples are constant.
const DEFAULT_WINDOW_CENTER: f64 = 40.0;
/// Fallback VOI window width when input parameters are missing/invalid and samples are constant.
const DEFAULT_WINDOW_WIDTH: f64 = 400.0;

thread_local! {
    static LAST_ERROR: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

fn set_last_error(msg: &str) {
    LAST_ERROR.with(|cell| {
        let mut buf = cell.borrow_mut();
        buf.clear();
        buf.extend_from_slice(msg.as_bytes());
    });
}

fn clear_last_error() {
    LAST_ERROR.with(|cell| {
        cell.borrow_mut().clear();
    });
}

/// Decode a single-component HTJ2K codestream (or RPCL prefix) into row-major `i32` samples.
///
/// `skip_res` is clamped to the codestream's DWT decomposition levels (`levels`). When
/// `skip > 0`, resolution reduction is requested via [`Codestream::restrict_input_resolution`];
/// if the underlying decoder still emits full-resolution lines, the returned buffer is
/// subsampled to the reconstructed resolution dimensions `(recon_w, recon_h)`.
///
/// Returns `(width, height, samples)` on success, or an error description on invalid/empty
/// input, inconsistent row lengths, or images exceeding [`MAX_PIXELS`].
pub fn decode_htj2k(codestream: &[u8], skip_res: u32) -> Result<(u32, u32, Vec<i32>), String> {
    if codestream.is_empty() {
        return Err("empty HTJ2K codestream".into());
    }

    let mut cs = Codestream::new();
    let mut input = MemInfile::new(codestream);
    cs.read_headers(&mut input).map_err(|e| e.to_string())?;

    if cs.access_siz().get_num_components() == 0 {
        return Err("codestream has zero components".into());
    }

    let levels = cs.access_cod().get_num_decompositions();
    let skip = skip_res.min(u32::from(levels));
    if skip > 0 {
        cs.restrict_input_resolution(skip, skip);
    }

    let recon_w = cs.access_siz().get_recon_width(0);
    let recon_h = cs.access_siz().get_recon_height(0);
    if recon_w == 0 || recon_h == 0 {
        return Err("reconstructed image has zero dimensions".into());
    }
    if u64::from(recon_w) * u64::from(recon_h) > MAX_PIXELS {
        return Err(format!(
            "reconstructed dimensions {recon_w}x{recon_h} exceed {MAX_PIXELS} pixels"
        ));
    }

    cs.create(&mut input).map_err(|e| e.to_string())?;

    let mut pulled_w: Option<u32> = None;
    let mut pulled_h: u32 = 0;
    let mut samples = Vec::new();

    while let Some(row) = cs.pull(0) {
        let row_w =
            u32::try_from(row.len()).map_err(|_| "decoded row width overflows u32".to_string())?;
        if row_w == 0 {
            return Err("decoded row has zero width".into());
        }
        match pulled_w {
            None => {
                pulled_w = Some(row_w);
                // Reserve up to expected reconstructed size when reasonable; full frames
                // still stay bounded by `MAX_PIXELS` below.
                let est = u64::from(row_w).saturating_mul(u64::from(recon_h));
                if est <= MAX_PIXELS {
                    samples.reserve(est as usize);
                }
            }
            Some(expected) if expected != row_w => {
                return Err(format!(
                    "inconsistent decoded row width: expected {expected}, got {row_w}"
                ));
            }
            Some(_) => {}
        }

        pulled_h = pulled_h
            .checked_add(1)
            .ok_or_else(|| "decoded image height overflows u32".to_string())?;
        let total_pixels = u64::from(row_w) * u64::from(pulled_h);
        if total_pixels > MAX_PIXELS {
            return Err(format!("decoded image exceeds {MAX_PIXELS} pixels"));
        }
        samples.extend_from_slice(&row);
    }

    let Some(width) = pulled_w else {
        return Err("decoder produced no image rows".into());
    };

    if skip > 0 && (width != recon_w || pulled_h != recon_h) {
        let reduced = downsample_strided(&samples, width, pulled_h, recon_w, recon_h, skip)?;
        return Ok((recon_w, recon_h, reduced));
    }

    Ok((width, pulled_h, samples))
}

fn downsample_strided(
    samples: &[i32],
    src_w: u32,
    src_h: u32,
    dst_w: u32,
    dst_h: u32,
    skip: u32,
) -> Result<Vec<i32>, String> {
    let step = 1usize.checked_shl(skip).unwrap_or(usize::MAX);
    let sw = src_w as usize;
    let sh = src_h as usize;
    let dw = dst_w as usize;
    let dh = dst_h as usize;
    let out_len = dw
        .checked_mul(dh)
        .ok_or_else(|| "reduced dimensions overflow usize".to_string())?;
    let mut out = Vec::with_capacity(out_len);
    for y in 0..dh {
        let sy = y.saturating_mul(step).min(sh - 1);
        let row_start = sy * sw;
        for x in 0..dw {
            let sx = x.saturating_mul(step).min(sw - 1);
            out.push(samples[row_start + sx]);
        }
    }
    Ok(out)
}

/// Apply DICOM modality LUT (`slope`, `intercept`) and VOI linear windowing (`center`, `width`)
/// to grayscale `samples`, returning packed 8-bit RGBA pixels (`4 * samples.len()` bytes).
///
/// Matches `web/lib/viewer-core.js` (`renderGray`): when `!width.is_finite() || width <= 0.0`
/// (or `!center.is_finite()`), falls back to the min/max range of the rescaled samples, or
/// `(center = 40, width = 400)` if all samples are constant. When `invert` is true
/// (`MONOCHROME1`), output intensities are inverted (`255 - v`).
pub fn window_to_rgba(
    samples: &[i32],
    slope: f64,
    intercept: f64,
    center: f64,
    width: f64,
    invert: bool,
) -> Vec<u8> {
    if samples.is_empty() {
        return Vec::new();
    }

    let slope = if slope.is_finite() { slope } else { 1.0 };
    let intercept = if intercept.is_finite() {
        intercept
    } else {
        0.0
    };

    let (c, w) = if width.is_finite() && width > 0.0 && center.is_finite() {
        (center, width)
    } else {
        let mut min_v = f64::INFINITY;
        let mut max_v = f64::NEG_INFINITY;
        for &s in samples {
            let val = f64::from(s) * slope + intercept;
            if val < min_v {
                min_v = val;
            }
            if val > max_v {
                max_v = val;
            }
        }
        let span = max_v - min_v;
        if span.is_finite() && span > 0.0 {
            (min_v + span * 0.5, span)
        } else {
            (DEFAULT_WINDOW_CENTER, DEFAULT_WINDOW_WIDTH)
        }
    };

    // v = (px * slope + intercept - (c - w / 2)) * 255 / w, folded into one multiply-add.
    let k = (slope * 255.0) / w;
    let b = ((intercept - (c - w * 0.5)) * 255.0) / w;

    let mut rgba = vec![0u8; samples.len().saturating_mul(4)];
    for (i, &s) in samples.iter().enumerate() {
        let mut v = (f64::from(s) * k + b).clamp(0.0, 255.0).round() as u8;
        if invert {
            v = 255 - v;
        }
        let j = i * 4;
        rgba[j] = v;
        rgba[j + 1] = v;
        rgba[j + 2] = v;
        rgba[j + 3] = 255;
    }
    rgba
}

/// Decode an HTJ2K codestream at `skip_res` and render it to packed RGBA pixels.
///
/// Returns `(width, height, rgba_bytes)`.
pub fn decode_htj2k_rgba(
    codestream: &[u8],
    skip_res: u32,
    slope: f64,
    intercept: f64,
    center: f64,
    width: f64,
    invert: bool,
) -> Result<(u32, u32, Vec<u8>), String> {
    let (w, h, samples) = decode_htj2k(codestream, skip_res)?;
    let rgba = window_to_rgba(&samples, slope, intercept, center, width, invert);
    Ok((w, h, rgba))
}

/// Allocate `len` zero-initialized bytes in WASM linear memory, owned as a leaked `Box<[u8]>`.
///
/// Returns null if `len == 0`. Caller must release non-null pointers via [`wasm_free`] with
/// the same `len`.
#[unsafe(no_mangle)]
pub extern "C" fn wasm_alloc(len: u32) -> *mut u8 {
    if len == 0 {
        return core::ptr::null_mut();
    }
    let boxed: Box<[u8]> = vec![0u8; len as usize].into_boxed_slice();
    Box::into_raw(boxed) as *mut u8
}

/// Free a buffer previously allocated by [`wasm_alloc`] or [`wasm_decode_htj2k_rgba`].
///
/// # Safety
///
/// `ptr` must be null or have been returned by [`wasm_alloc`] or [`wasm_decode_htj2k_rgba`]
/// with exact byte length `len`, and must not have been freed already.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wasm_free(ptr: *mut u8, len: u32) {
    if ptr.is_null() || len == 0 {
        return;
    }
    let slice_ptr = core::ptr::slice_from_raw_parts_mut(ptr, len as usize);
    // SAFETY: Caller guarantees `ptr` and `len` match an outstanding `Box<[u8]>`
    // produced by `Box::into_raw`.
    unsafe {
        drop(Box::from_raw(slice_ptr));
    }
}

/// Decode an HTJ2K codestream at `in_ptr[0..in_len]` into packed RGBA pixels.
///
/// On success, writes `[width, height, rgba_byte_len]` to `out_meta_ptr[0..3]` and returns
/// an owned buffer pointer that must be freed with [`wasm_free`] using `rgba_byte_len`.
/// On failure, records a UTF-8 error message retrievable via [`wasm_last_error_ptr`] /
/// [`wasm_last_error_len`] and returns null.
///
/// # Safety
///
/// - `in_ptr` must be valid for reads of `in_len` bytes.
/// - `out_meta_ptr` must be non-null, 4-byte aligned, and valid for writes of 3 `u32` values.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wasm_decode_htj2k_rgba(
    in_ptr: *const u8,
    in_len: u32,
    skip_res: u32,
    slope: f64,
    intercept: f64,
    center: f64,
    width: f64,
    invert: u32,
    out_meta_ptr: *mut u32,
) -> *mut u8 {
    if out_meta_ptr.is_null() || !out_meta_ptr.is_aligned() {
        set_last_error("out_meta_ptr is null or unaligned");
        return core::ptr::null_mut();
    }
    if in_ptr.is_null() || in_len == 0 {
        set_last_error("empty or null input codestream");
        return core::ptr::null_mut();
    }

    clear_last_error();

    // SAFETY: Caller guarantees `in_ptr` is valid for reads of `in_len` bytes.
    let codestream = unsafe { core::slice::from_raw_parts(in_ptr, in_len as usize) };

    match decode_htj2k_rgba(
        codestream,
        skip_res,
        slope,
        intercept,
        center,
        width,
        invert != 0,
    ) {
        Ok((w, h, rgba)) => {
            let Ok(byte_len) = u32::try_from(rgba.len()) else {
                set_last_error("RGBA buffer exceeds u32::MAX bytes");
                return core::ptr::null_mut();
            };
            // SAFETY: `out_meta_ptr` was checked non-null and aligned; caller guarantees space for 3 `u32`s.
            unsafe {
                let meta = core::slice::from_raw_parts_mut(out_meta_ptr, 3);
                meta[0] = w;
                meta[1] = h;
                meta[2] = byte_len;
            }
            let boxed: Box<[u8]> = rgba.into_boxed_slice();
            Box::into_raw(boxed) as *mut u8
        }
        Err(err) => {
            set_last_error(&err);
            core::ptr::null_mut()
        }
    }
}

/// Pointer to the UTF-8 error message from the most recent failed FFI call (or null if none).
#[unsafe(no_mangle)]
pub extern "C" fn wasm_last_error_ptr() -> *const u8 {
    LAST_ERROR.with(|cell| {
        let buf = cell.borrow();
        if buf.is_empty() {
            core::ptr::null()
        } else {
            buf.as_ptr()
        }
    })
}

/// Byte length of the UTF-8 error message from the most recent failed FFI call.
#[unsafe(no_mangle)]
pub extern "C" fn wasm_last_error_len() -> u32 {
    LAST_ERROR.with(|cell| u32::try_from(cell.borrow().len()).unwrap_or(u32::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;
    use openjph_core::file::MemOutfile;
    use openjph_core::types::{Point, Size};

    /// Encode a synthetic `w x h` 16-bit unsigned grayscale tile in RPCL lossless HTJ2K.
    fn encode_synthetic_u16_tile(w: u32, h: u32, levels: u32) -> (Vec<i32>, Vec<u8>, Vec<usize>) {
        let mut samples = Vec::with_capacity((w * h) as usize);
        for y in 0..h {
            for x in 0..w {
                let val = ((x * 97 + y * 193) ^ ((x + 1) * (y + 3) * 11)) & 0xFFFF;
                samples.push(val as i32);
            }
        }

        let mut cs = Codestream::new();
        {
            let siz = cs.access_siz_mut();
            siz.set_image_extent(Point::new(w, h));
            siz.set_num_components(1);
            siz.set_comp_info(0, Point::new(1, 1), 16, false);
            siz.set_tile_size(Size::new(w, h));
        }
        {
            let cod = cs.access_cod_mut();
            cod.set_num_decomposition(levels);
            cod.set_block_dims(64, 64);
            cod.set_reversible(true);
            cod.set_color_transform(false);
            cod.set_progression_order("RPCL").unwrap();
        }
        cs.set_planar(0);
        cs.set_tilepart_divisions(0);
        cs.request_tlm_marker(true);

        let mut out = MemOutfile::new();
        cs.write_headers(&mut out, &[]).unwrap();
        for row in samples.chunks_exact(w as usize) {
            cs.exchange(row, 0).unwrap();
        }
        cs.flush(&mut out).unwrap();

        let codestream = out.get_data().to_vec();
        let ends = cs.resolution_ends().unwrap();
        (samples, codestream, ends)
    }

    #[test]
    fn decode_full_32x32_exact() {
        let (expected, cs, _) = encode_synthetic_u16_tile(32, 32, 2);
        let (w, h, actual) = decode_htj2k(&cs, 0).unwrap();
        assert_eq!((w, h), (32, 32));
        assert_eq!(actual, expected);
    }

    #[test]
    fn decode_reduced_resolution_16x16() {
        let (_, cs, _) = encode_synthetic_u16_tile(32, 32, 2);
        let (w, h, reduced) = decode_htj2k(&cs, 1).unwrap();
        assert_eq!((w, h), (16, 16));
        assert_eq!(reduced.len(), 16 * 16);
    }

    #[test]
    fn decode_truncated_rpcl_prefix_at_preview_resolution() {
        let (_, cs, ends) = encode_synthetic_u16_tile(32, 32, 2);
        assert_eq!(ends.len(), 3);

        // Resolution 1 prefix covers 16x16 preview (skip_res = 1).
        let prefix_r1 = &cs[..ends[1]];
        let (w1, h1, s1) = decode_htj2k(prefix_r1, 1).unwrap();
        assert_eq!((w1, h1), (16, 16));
        assert_eq!(s1.len(), 16 * 16);

        // Resolution 0 prefix covers 8x8 thumbnail (skip_res = 2).
        let prefix_r0 = &cs[..ends[0]];
        let (w0, h0, s0) = decode_htj2k(prefix_r0, 2).unwrap();
        assert_eq!((w0, h0), (8, 8));
        assert_eq!(s0.len(), 8 * 8);
    }

    #[test]
    fn decode_rgba_produces_valid_rgba() {
        let (_, cs, _) = encode_synthetic_u16_tile(32, 32, 2);
        let (w, h, rgba) = decode_htj2k_rgba(&cs, 0, 1.0, 0.0, 32768.0, 65535.0, false).unwrap();
        assert_eq!((w, h), (32, 32));
        assert_eq!(rgba.len(), 32 * 32 * 4);
        for px in rgba.as_chunks::<4>().0 {
            assert_eq!(px[0], px[1]);
            assert_eq!(px[1], px[2]);
            assert_eq!(px[3], 255);
        }
    }

    #[test]
    fn window_to_rgba_math_and_fallbacks() {
        // Explicit window: center=40, width=400 => [-160, 240] maps to [0, 255].
        // With slope=1, intercept=-1024: sample=864 -> -160 -> 0; sample=1264 -> 240 -> 255; sample=1064 -> 40 -> 128.
        let rgba = window_to_rgba(&[864, 1064, 1264], 1.0, -1024.0, 40.0, 400.0, false);
        assert_eq!(rgba, vec![0, 0, 0, 255, 128, 128, 128, 255, 255, 255, 255, 255]);

        // Inverted (MONOCHROME1).
        let inv = window_to_rgba(&[864, 1264], 1.0, -1024.0, 40.0, 400.0, true);
        assert_eq!(inv, vec![255, 255, 255, 255, 0, 0, 0, 255]);

        // Auto min/max fallback when width <= 0 or NaN.
        let auto = window_to_rgba(&[10, 20, 30], 1.0, 0.0, 0.0, 0.0, false);
        assert_eq!(auto, vec![0, 0, 0, 255, 128, 128, 128, 255, 255, 255, 255, 255]);

        // Constant samples with invalid width fall back to default (center=40, width=400).
        // Sample 40 -> (40 - (40 - 200)) * 255 / 400 = 127.5 -> 128.
        let constant = window_to_rgba(&[40, 40], 1.0, 0.0, f64::NAN, -1.0, false);
        assert_eq!(constant, vec![128, 128, 128, 255, 128, 128, 128, 255]);

        assert!(window_to_rgba(&[], 1.0, 0.0, 40.0, 400.0, false).is_empty());
    }

    #[test]
    fn decode_rejects_empty_and_corrupt_input() {
        assert!(decode_htj2k(&[], 0).is_err());
        assert!(decode_htj2k(&[0x12, 0x34, 0x56], 0).is_err());
    }

    #[test]
    fn ffi_roundtrip_and_error_reporting() {
        let (_, cs, _) = encode_synthetic_u16_tile(32, 32, 2);
        let in_len = cs.len() as u32;
        let in_ptr = wasm_alloc(in_len);
        assert!(!in_ptr.is_null());

        // SAFETY: `in_ptr` was allocated with `in_len` bytes via `wasm_alloc`.
        unsafe {
            core::ptr::copy_nonoverlapping(cs.as_ptr(), in_ptr, cs.len());
        }

        let mut meta = [0u32; 3];
        // SAFETY: `in_ptr` holds `in_len` valid bytes and `meta` holds 3 aligned `u32`s.
        let out_ptr = unsafe {
            wasm_decode_htj2k_rgba(
                in_ptr,
                in_len,
                1,
                1.0,
                0.0,
                32768.0,
                65535.0,
                0,
                meta.as_mut_ptr(),
            )
        };
        assert!(!out_ptr.is_null());
        assert_eq!(meta, [16, 16, 16 * 16 * 4]);
        assert_eq!(wasm_last_error_len(), 0);
        assert!(wasm_last_error_ptr().is_null());

        // SAFETY: Both pointers match their respective allocations.
        unsafe {
            wasm_free(out_ptr, meta[2]);
            wasm_free(in_ptr, in_len);
        }

        // Trigger an error and verify last_error is populated.
        let bad = [0xDEu8, 0xAD, 0xBE, 0xEF];
        // SAFETY: `bad` has 4 valid bytes and `meta` has 3 aligned `u32`s.
        let err_out = unsafe {
            wasm_decode_htj2k_rgba(
                bad.as_ptr(),
                bad.len() as u32,
                0,
                1.0,
                0.0,
                40.0,
                400.0,
                0,
                meta.as_mut_ptr(),
            )
        };
        assert!(err_out.is_null());
        let err_len = wasm_last_error_len() as usize;
        assert!(err_len > 0);
        let err_ptr = wasm_last_error_ptr();
        assert!(!err_ptr.is_null());
        // SAFETY: `err_ptr` points to `err_len` UTF-8 bytes inside `LAST_ERROR`.
        let err_msg = unsafe {
            core::str::from_utf8(core::slice::from_raw_parts(err_ptr, err_len)).unwrap()
        };
        assert!(!err_msg.is_empty());
    }
}
