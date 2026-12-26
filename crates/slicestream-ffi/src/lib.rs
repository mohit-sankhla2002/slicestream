//! C ABI bindings for `slicestream-core` and `slicestream-codec`.
//!
//! Exposes an opaque [`SlicestreamSeries`] handle along with functions to open
//! a DICOM series directory, inspect metadata as JSON, read raw/compressed
//! frame payloads, render frames to JPEG/PNG, and transcode frames between
//! DICOM transfer syntaxes.

use std::cell::RefCell;
use std::ffi::CString;
use std::path::Path;
use std::ptr;

use core::ffi::{CStr, c_char, c_int};
use slicestream_codec::{
    RenderOptions, RenderedFormat, ViewportSpec, WindowOverride, render_frame, transcode_frame,
};
use slicestream_core::Series;

const SLICESTREAM_OK: c_int = 0;
const SLICESTREAM_ERR: c_int = -1;

const FORMAT_JPEG: u32 = 0;
const FORMAT_PNG: u32 = 1;

static NUL_VERSION: &CStr = c"0.1.0";
static EMPTY_ERROR: &CStr = c"";

thread_local! {
    static LAST_ERROR: RefCell<Option<CString>> = const { RefCell::new(None) };
}

/// Opaque handle to an opened DICOM [`Series`].
pub struct SlicestreamSeries {
    inner: Series,
}

fn set_last_error(msg: &str) {
    let sanitized;
    let slice = if msg.as_bytes().contains(&0) {
        sanitized = msg.replace('\0', " ");
        sanitized.as_str()
    } else {
        msg
    };
    if let Ok(cstr) = CString::new(slice) {
        LAST_ERROR.with(|cell| {
            if let Ok(mut slot) = cell.try_borrow_mut() {
                *slot = Some(cstr);
            }
        });
    }
}

fn clear_last_error() {
    LAST_ERROR.with(|cell| {
        if let Ok(mut slot) = cell.try_borrow_mut() {
            *slot = None;
        }
    });
}

fn panic_message(payload: Box<dyn core::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        format!("panic in slicestream FFI: {s}")
    } else if let Some(s) = payload.downcast_ref::<String>() {
        format!("panic in slicestream FFI: {s}")
    } else {
        "panic in slicestream FFI".to_string()
    }
}

fn ffi_catch<T>(fallback: T, f: impl FnOnce() -> T) -> T {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
        Ok(val) => val,
        Err(payload) => {
            set_last_error(&panic_message(payload));
            fallback
        }
    }
}

fn alloc_bytes_out(bytes: Vec<u8>) -> (*mut u8, usize) {
    let len = bytes.len();
    let ptr = Box::into_raw(bytes.into_boxed_slice()) as *mut u8;
    (ptr, len)
}

fn to_c_string(s: String) -> Result<CString, String> {
    CString::new(s).map_err(|e| format!("string contains interior NUL byte: {e}"))
}

/// # Safety
/// `ptr` must be either null or a valid, NUL-terminated C string readable for its entire length.
unsafe fn cstr_to_str<'a>(ptr: *const c_char, name: &str) -> Result<&'a str, String> {
    if ptr.is_null() {
        return Err(format!("{name} pointer is null"));
    }
    // SAFETY: Caller guarantees `ptr` is non-null and points to a valid NUL-terminated C string.
    let cstr = unsafe { CStr::from_ptr(ptr) };
    cstr.to_str()
        .map_err(|e| format!("{name} is not valid UTF-8: {e}"))
}

/// # Safety
/// `series` must be null or a valid pointer to an initialized [`SlicestreamSeries`].
unsafe fn series_ref<'a>(series: *const SlicestreamSeries) -> Result<&'a Series, String> {
    if series.is_null() {
        return Err("series pointer is null".to_string());
    }
    // SAFETY: Caller guarantees `series` points to a live `SlicestreamSeries` not mutably aliased.
    Ok(&unsafe { &*series }.inner)
}

/// Return the static NUL-terminated version string of `slicestream-ffi`.
///
/// The returned pointer is statically allocated and must NOT be freed.
#[unsafe(no_mangle)]
pub extern "C" fn slicestream_version() -> *const c_char {
    ffi_catch(NUL_VERSION.as_ptr(), || NUL_VERSION.as_ptr())
}

/// Return the last error message on the calling thread as a NUL-terminated C string.
///
/// Returns an empty string `""` if the last FFI call succeeded. The returned
/// pointer remains valid until the next `slicestream_*` FFI call on the same
/// thread and must NOT be freed by the caller.
#[unsafe(no_mangle)]
pub extern "C" fn slicestream_last_error() -> *const c_char {
    ffi_catch(EMPTY_ERROR.as_ptr(), || {
        LAST_ERROR.with(|cell| {
            cell.try_borrow()
                .ok()
                .and_then(|slot| slot.as_ref().map(|c| c.as_ptr()))
                .unwrap_or(EMPTY_ERROR.as_ptr())
        })
    })
}

/// Free a NUL-terminated string allocated by `slicestream_*`.
///
/// Passing `NULL` is a safe no-op.
///
/// # Safety
/// `ptr` must be `NULL` or a pointer previously returned by a `slicestream_*`
/// function documented as returning an owned C string, and must not have been
/// freed already.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn slicestream_string_free(ptr: *mut c_char) {
    ffi_catch((), || {
        if ptr.is_null() {
            return;
        }
        // SAFETY: Caller guarantees `ptr` was allocated via `CString::into_raw` and not yet freed.
        unsafe {
            drop(CString::from_raw(ptr));
        }
    });
}

/// Free a byte buffer allocated by `slicestream_*`.
///
/// Passing `NULL` or `len == 0` is a safe no-op.
///
/// # Safety
/// `ptr` and `len` must either have `ptr == NULL` / `len == 0`, or be the exact
/// `(out_data, out_len)` pair produced by a `slicestream_*` function and not
/// yet freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn slicestream_bytes_free(ptr: *mut u8, len: usize) {
    ffi_catch((), || {
        if ptr.is_null() || len == 0 {
            return;
        }
        // SAFETY: Caller guarantees `(ptr, len)` came from `Box::into_raw(vec.into_boxed_slice())`
        // with `len > 0` and has not been freed already.
        unsafe {
            let slice_ptr = core::ptr::slice_from_raw_parts_mut(ptr, len);
            drop(Box::from_raw(slice_ptr));
        }
    });
}

/// Open the first DICOM series found in `dir_path` (non-recursive).
///
/// Returns `NULL` on failure and sets the thread-local error message.
///
/// # Safety
/// `dir_path` must be a valid, NUL-terminated UTF-8 C string (or `NULL`, which
/// returns an error). The returned handle must eventually be freed with
/// [`slicestream_series_free`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn slicestream_series_open(
    dir_path: *const c_char,
) -> *mut SlicestreamSeries {
    ffi_catch(ptr::null_mut(), || {
        // SAFETY: Caller guarantees `dir_path` is null or a valid NUL-terminated C string.
        let path_str = match unsafe { cstr_to_str(dir_path, "dir_path") } {
            Ok(s) => s,
            Err(e) => {
                set_last_error(&e);
                return ptr::null_mut();
            }
        };
        let series_list = match Series::scan_dir(Path::new(path_str)) {
            Ok(list) => list,
            Err(e) => {
                set_last_error(&e.to_string());
                return ptr::null_mut();
            }
        };
        let Some(series) = series_list.into_iter().next() else {
            set_last_error("series directory contained no readable DICOM series");
            return ptr::null_mut();
        };
        clear_last_error();
        Box::into_raw(Box::new(SlicestreamSeries { inner: series }))
    })
}

/// Free a [`SlicestreamSeries`] handle created by [`slicestream_series_open`].
///
/// Passing `NULL` is a safe no-op.
///
/// # Safety
/// `series` must be `NULL` or a valid pointer previously returned by
/// [`slicestream_series_open`] and not yet freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn slicestream_series_free(series: *mut SlicestreamSeries) {
    ffi_catch((), || {
        if series.is_null() {
            return;
        }
        // SAFETY: Caller guarantees `series` was created by `Box::into_raw` in
        // `slicestream_series_open` and has not been freed yet.
        unsafe {
            drop(Box::from_raw(series));
        }
    });
}

/// Return the number of slices in `series`.
///
/// Returns `0` and sets the thread-local error message if `series` is `NULL`.
///
/// # Safety
/// `series` must be `NULL` or a valid pointer returned by
/// [`slicestream_series_open`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn slicestream_series_slice_count(series: *const SlicestreamSeries) -> usize {
    ffi_catch(0, || {
        // SAFETY: Caller guarantees `series` is null or a valid `SlicestreamSeries` pointer.
        let s = match unsafe { series_ref(series) } {
            Ok(s) => s,
            Err(e) => {
                set_last_error(&e);
                return 0;
            }
        };
        clear_last_error();
        s.len()
    })
}

/// Serialize the series summary (`SeriesSummary`) to a newly allocated JSON C string.
///
/// Returns `NULL` on error and sets the thread-local error message. The
/// returned string must be freed with [`slicestream_string_free`].
///
/// # Safety
/// `series` must be `NULL` or a valid pointer returned by
/// [`slicestream_series_open`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn slicestream_series_summary_json(
    series: *const SlicestreamSeries,
) -> *mut c_char {
    ffi_catch(ptr::null_mut(), || {
        // SAFETY: Caller guarantees `series` is null or a valid `SlicestreamSeries` pointer.
        let s = match unsafe { series_ref(series) } {
            Ok(s) => s,
            Err(e) => {
                set_last_error(&e);
                return ptr::null_mut();
            }
        };
        if s.is_empty() {
            set_last_error("series contains no slices");
            return ptr::null_mut();
        }
        let json = match serde_json::to_string(&s.summary()) {
            Ok(j) => j,
            Err(e) => {
                set_last_error(&format!("failed to serialize series summary: {e}"));
                return ptr::null_mut();
            }
        };
        let cstr = match to_c_string(json) {
            Ok(c) => c,
            Err(e) => {
                set_last_error(&e);
                return ptr::null_mut();
            }
        };
        clear_last_error();
        cstr.into_raw()
    })
}

/// Read raw frame bytes (and optionally `FrameInfo` JSON) for slice `index`.
///
/// Returns `0` on success or `-1` on error (setting the thread-local error).
/// `out_info_json` may be `NULL` if the caller does not need frame metadata;
/// otherwise `*out_info_json` receives a string that must be freed with
/// [`slicestream_string_free`]. `*out_data` must be freed with
/// [`slicestream_bytes_free`].
///
/// # Safety
/// `series`, `out_data`, and `out_len` must be valid non-null pointers.
/// `out_info_json` must be either `NULL` or a valid writable pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn slicestream_series_read_frame(
    series: *const SlicestreamSeries,
    index: usize,
    out_info_json: *mut *mut c_char,
    out_data: *mut *mut u8,
    out_len: *mut usize,
) -> c_int {
    ffi_catch(SLICESTREAM_ERR, || {
        if !out_info_json.is_null() {
            // SAFETY: Caller guarantees `out_info_json` is writable when non-null.
            unsafe { *out_info_json = ptr::null_mut() };
        }
        if out_data.is_null() || out_len.is_null() {
            set_last_error("out_data or out_len pointer is null");
            return SLICESTREAM_ERR;
        }
        // SAFETY: Checked `out_data` and `out_len` are non-null and caller guarantees writability.
        unsafe {
            *out_data = ptr::null_mut();
            *out_len = 0;
        }

        // SAFETY: Caller guarantees `series` is null or a valid `SlicestreamSeries` pointer.
        let s = match unsafe { series_ref(series) } {
            Ok(s) => s,
            Err(e) => {
                set_last_error(&e);
                return SLICESTREAM_ERR;
            }
        };

        let frame = match s.load_frame(index) {
            Ok(f) => f,
            Err(e) => {
                set_last_error(&e.to_string());
                return SLICESTREAM_ERR;
            }
        };

        let info_cstr = if !out_info_json.is_null() {
            let json = match serde_json::to_string(&frame.info) {
                Ok(j) => j,
                Err(e) => {
                    set_last_error(&format!("failed to serialize frame info: {e}"));
                    return SLICESTREAM_ERR;
                }
            };
            match to_c_string(json) {
                Ok(c) => Some(c),
                Err(e) => {
                    set_last_error(&e);
                    return SLICESTREAM_ERR;
                }
            }
        } else {
            None
        };

        let (ptr, len) = alloc_bytes_out(frame.data.to_vec());
        // SAFETY: Output pointers were validated non-null and caller guarantees writability.
        unsafe {
            if let Some(c) = info_cstr {
                *out_info_json = c.into_raw();
            }
            *out_data = ptr;
            *out_len = len;
        }
        clear_last_error();
        SLICESTREAM_OK
    })
}

/// Decode and render slice `index` to JPEG (`format = 0`) or PNG (`format = 1`).
///
/// If `window_width > 0.0` and both `window_center` and `window_width` are
/// finite, an explicit VOI window override is applied; otherwise the frame's
/// DICOM window or min/max auto-windowing is used. If `max_dim > 0`, the image
/// is fitted inside `max_dim x max_dim` while preserving aspect ratio.
///
/// Returns `0` on success or `-1` on error. `*out_data` must be freed with
/// [`slicestream_bytes_free`].
///
/// # Safety
/// `series`, `out_data`, and `out_len` must be valid non-null pointers.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn slicestream_render_frame(
    series: *const SlicestreamSeries,
    index: usize,
    format: u32,
    quality: u8,
    window_center: f64,
    window_width: f64,
    max_dim: u32,
    out_data: *mut *mut u8,
    out_len: *mut usize,
) -> c_int {
    ffi_catch(SLICESTREAM_ERR, || {
        if out_data.is_null() || out_len.is_null() {
            set_last_error("out_data or out_len pointer is null");
            return SLICESTREAM_ERR;
        }
        // SAFETY: Checked `out_data` and `out_len` are non-null and caller guarantees writability.
        unsafe {
            *out_data = ptr::null_mut();
            *out_len = 0;
        }

        // SAFETY: Caller guarantees `series` is null or a valid `SlicestreamSeries` pointer.
        let s = match unsafe { series_ref(series) } {
            Ok(s) => s,
            Err(e) => {
                set_last_error(&e);
                return SLICESTREAM_ERR;
            }
        };

        let rendered_format = match format {
            FORMAT_JPEG => RenderedFormat::Jpeg,
            FORMAT_PNG => RenderedFormat::Png,
            other => {
                set_last_error(&format!("unsupported render format: {other}"));
                return SLICESTREAM_ERR;
            }
        };

        let window = if window_width > 0.0 && window_center.is_finite() && window_width.is_finite()
        {
            Some(WindowOverride {
                center: window_center,
                width: window_width,
            })
        } else {
            None
        };

        let viewport = if max_dim > 0 {
            Some(ViewportSpec {
                vw: max_dim,
                vh: max_dim,
                crop: None,
            })
        } else {
            None
        };

        let opts = RenderOptions {
            format: rendered_format,
            quality,
            window,
            viewport,
            preserve_aspect: true,
            ..RenderOptions::default()
        };

        let frame = match s.load_frame(index) {
            Ok(f) => f,
            Err(e) => {
                set_last_error(&e.to_string());
                return SLICESTREAM_ERR;
            }
        };

        let rendered = match render_frame(&frame.data, &frame.info, &opts) {
            Ok(bytes) => bytes,
            Err(e) => {
                set_last_error(&e.to_string());
                return SLICESTREAM_ERR;
            }
        };

        let (ptr, len) = alloc_bytes_out(rendered);
        // SAFETY: Output pointers were validated non-null and caller guarantees writability.
        unsafe {
            *out_data = ptr;
            *out_len = len;
        }
        clear_last_error();
        SLICESTREAM_OK
    })
}

/// Transcode slice `index` to the DICOM transfer syntax UID `target_ts`.
///
/// Returns `0` on success or `-1` on error. `*out_data` must be freed with
/// [`slicestream_bytes_free`].
///
/// # Safety
/// `series`, `target_ts`, `out_data`, and `out_len` must be valid non-null
/// pointers, and `target_ts` must point to a NUL-terminated UTF-8 C string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn slicestream_transcode_frame(
    series: *const SlicestreamSeries,
    index: usize,
    target_ts: *const c_char,
    quality: u8,
    out_data: *mut *mut u8,
    out_len: *mut usize,
) -> c_int {
    ffi_catch(SLICESTREAM_ERR, || {
        if out_data.is_null() || out_len.is_null() {
            set_last_error("out_data or out_len pointer is null");
            return SLICESTREAM_ERR;
        }
        // SAFETY: Checked `out_data` and `out_len` are non-null and caller guarantees writability.
        unsafe {
            *out_data = ptr::null_mut();
            *out_len = 0;
        }

        // SAFETY: Caller guarantees `series` is null or a valid `SlicestreamSeries` pointer.
        let s = match unsafe { series_ref(series) } {
            Ok(s) => s,
            Err(e) => {
                set_last_error(&e);
                return SLICESTREAM_ERR;
            }
        };

        // SAFETY: Caller guarantees `target_ts` is null or a valid NUL-terminated C string.
        let ts_str = match unsafe { cstr_to_str(target_ts, "target_ts") } {
            Ok(ts) => ts,
            Err(e) => {
                set_last_error(&e);
                return SLICESTREAM_ERR;
            }
        };

        let frame = match s.load_frame(index) {
            Ok(f) => f,
            Err(e) => {
                set_last_error(&e.to_string());
                return SLICESTREAM_ERR;
            }
        };

        let transcoded = match transcode_frame(&frame.data, &frame.info, ts_str, quality) {
            Ok(bytes) => bytes,
            Err(e) => {
                set_last_error(&e.to_string());
                return SLICESTREAM_ERR;
            }
        };

        let (ptr, len) = alloc_bytes_out(transcoded);
        // SAFETY: Output pointers were validated non-null and caller guarantees writability.
        unsafe {
            *out_data = ptr;
            *out_len = len;
        }
        clear_last_error();
        SLICESTREAM_OK
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use dicom_core::{DataElement, PrimitiveValue, VR};
    use dicom_dictionary_std::{tags, uids};
    use dicom_object::{FileMetaTableBuilder, InMemDicomObject};
    use tempfile::TempDir;

    fn read_last_error_str() -> String {
        let ptr = slicestream_last_error();
        assert!(!ptr.is_null());
        // SAFETY: `slicestream_last_error` always returns a valid static or thread-local C string.
        unsafe { CStr::from_ptr(ptr) }
            .to_str()
            .expect("error string must be UTF-8")
            .to_owned()
    }

    fn write_synthetic_series(slices: usize, size: u16) -> TempDir {
        let dir = tempfile::tempdir().expect("create tempdir");
        let series_uid = "2.25.9900000000000000000000000000001";
        let study_uid = "2.25.9900000000000000000000000000002";

        for z in 0..slices {
            let mut pixels = Vec::with_capacity(usize::from(size) * usize::from(size) * 2);
            for y in 0..size {
                for x in 0..size {
                    let val = ((u32::from(x) + u32::from(y) + z as u32 * 50) % 4096) as u16;
                    pixels.extend_from_slice(&val.to_le_bytes());
                }
            }
            let sop_uid = format!("2.25.9900000000000000000000000001{z:05}");
            let obj = InMemDicomObject::from_element_iter([
                DataElement::new(
                    tags::SOP_CLASS_UID,
                    VR::UI,
                    PrimitiveValue::from(uids::CT_IMAGE_STORAGE),
                ),
                DataElement::new(
                    tags::SOP_INSTANCE_UID,
                    VR::UI,
                    PrimitiveValue::from(sop_uid.as_str()),
                ),
                DataElement::new(tags::MODALITY, VR::CS, PrimitiveValue::from("CT")),
                DataElement::new(
                    tags::SERIES_DESCRIPTION,
                    VR::LO,
                    PrimitiveValue::from("FFI Test Phantom"),
                ),
                DataElement::new(
                    tags::STUDY_INSTANCE_UID,
                    VR::UI,
                    PrimitiveValue::from(study_uid),
                ),
                DataElement::new(
                    tags::SERIES_INSTANCE_UID,
                    VR::UI,
                    PrimitiveValue::from(series_uid),
                ),
                DataElement::new(
                    tags::INSTANCE_NUMBER,
                    VR::IS,
                    PrimitiveValue::from(format!("{}", z + 1)),
                ),
                DataElement::new(
                    tags::IMAGE_POSITION_PATIENT,
                    VR::DS,
                    PrimitiveValue::from(format!("0\\0\\{}", z as f64 * 1.5)),
                ),
                DataElement::new(
                    tags::IMAGE_ORIENTATION_PATIENT,
                    VR::DS,
                    PrimitiveValue::from("1\\0\\0\\0\\1\\0"),
                ),
                DataElement::new(tags::SAMPLES_PER_PIXEL, VR::US, PrimitiveValue::from(1_u16)),
                DataElement::new(
                    tags::PHOTOMETRIC_INTERPRETATION,
                    VR::CS,
                    PrimitiveValue::from("MONOCHROME2"),
                ),
                DataElement::new(tags::ROWS, VR::US, PrimitiveValue::from(size)),
                DataElement::new(tags::COLUMNS, VR::US, PrimitiveValue::from(size)),
                DataElement::new(tags::BITS_ALLOCATED, VR::US, PrimitiveValue::from(16_u16)),
                DataElement::new(tags::BITS_STORED, VR::US, PrimitiveValue::from(12_u16)),
                DataElement::new(tags::HIGH_BIT, VR::US, PrimitiveValue::from(11_u16)),
                DataElement::new(
                    tags::PIXEL_REPRESENTATION,
                    VR::US,
                    PrimitiveValue::from(0_u16),
                ),
                DataElement::new(
                    tags::RESCALE_INTERCEPT,
                    VR::DS,
                    PrimitiveValue::from("-1024"),
                ),
                DataElement::new(tags::RESCALE_SLOPE, VR::DS, PrimitiveValue::from("1")),
                DataElement::new(tags::WINDOW_CENTER, VR::DS, PrimitiveValue::from("40")),
                DataElement::new(tags::WINDOW_WIDTH, VR::DS, PrimitiveValue::from("400")),
                DataElement::new(tags::PIXEL_DATA, VR::OW, PrimitiveValue::from(pixels)),
            ]);
            let file = obj
                .with_meta(
                    FileMetaTableBuilder::new()
                        .transfer_syntax(uids::EXPLICIT_VR_LITTLE_ENDIAN)
                        .media_storage_sop_class_uid(uids::CT_IMAGE_STORAGE),
                )
                .expect("build DICOM file meta");
            file.write_to_file(dir.path().join(format!("IM{:04}.dcm", slices - z)))
                .expect("write DICOM file");
        }
        dir
    }

    #[test]
    fn version_and_null_handling() {
        let ver_ptr = slicestream_version();
        assert!(!ver_ptr.is_null());
        // SAFETY: `slicestream_version` returns a static NUL-terminated string.
        let ver = unsafe { CStr::from_ptr(ver_ptr) }.to_str().unwrap();
        assert_eq!(ver, "0.1.0");

        clear_last_error();
        assert_eq!(read_last_error_str(), "");

        // SAFETY: Passing NULL to free helpers is explicitly documented as a safe no-op.
        unsafe {
            slicestream_string_free(ptr::null_mut());
            slicestream_bytes_free(ptr::null_mut(), 0);
            slicestream_bytes_free(ptr::null_mut(), 64);
            slicestream_series_free(ptr::null_mut());
        }

        // SAFETY: Testing NULL argument validation on FFI entry points.
        unsafe {
            assert!(slicestream_series_open(ptr::null()).is_null());
            assert!(!read_last_error_str().is_empty());

            assert_eq!(slicestream_series_slice_count(ptr::null()), 0);
            assert!(!read_last_error_str().is_empty());

            assert!(slicestream_series_summary_json(ptr::null()).is_null());
            assert!(!read_last_error_str().is_empty());

            let mut data: *mut u8 = ptr::null_mut();
            let mut len: usize = 123;
            assert_eq!(
                slicestream_series_read_frame(ptr::null(), 0, ptr::null_mut(), &mut data, &mut len),
                SLICESTREAM_ERR
            );
            assert!(data.is_null());
            assert_eq!(len, 0);
            assert!(!read_last_error_str().is_empty());

            assert_eq!(
                slicestream_render_frame(
                    ptr::null(),
                    0,
                    FORMAT_PNG,
                    90,
                    0.0,
                    0.0,
                    0,
                    &mut data,
                    &mut len
                ),
                SLICESTREAM_ERR
            );
            assert!(!read_last_error_str().is_empty());

            let ts = c"1.2.840.10008.1.2.4.80";
            assert_eq!(
                slicestream_transcode_frame(ptr::null(), 0, ts.as_ptr(), 100, &mut data, &mut len),
                SLICESTREAM_ERR
            );
            assert!(!read_last_error_str().is_empty());
        }
    }

    #[test]
    fn open_empty_or_missing_dir_sets_error() {
        let empty = tempfile::tempdir().expect("tempdir");
        let empty_c = CString::new(empty.path().to_str().unwrap()).unwrap();
        // SAFETY: `empty_c` is a valid NUL-terminated C string.
        let handle = unsafe { slicestream_series_open(empty_c.as_ptr()) };
        assert!(handle.is_null());
        assert!(!read_last_error_str().is_empty());

        let missing = CString::new("/nonexistent/slicestream/path/does/not/exist").unwrap();
        // SAFETY: `missing` is a valid NUL-terminated C string.
        let handle2 = unsafe { slicestream_series_open(missing.as_ptr()) };
        assert!(handle2.is_null());
        assert!(!read_last_error_str().is_empty());
    }

    #[test]
    fn zero_len_bytes_free_is_safe() {
        let (ptr, len) = alloc_bytes_out(Vec::new());
        assert_eq!(len, 0);
        // SAFETY: `(ptr, len)` came from `alloc_bytes_out` and `len == 0` is a safe no-op.
        unsafe { slicestream_bytes_free(ptr, len) };
    }

    #[test]
    fn end_to_end_series_read_render_and_transcode() {
        let dir = write_synthetic_series(3, 32);
        let dir_c = CString::new(dir.path().to_str().unwrap()).unwrap();

        // SAFETY: `dir_c` is a valid NUL-terminated C string.
        let series = unsafe { slicestream_series_open(dir_c.as_ptr()) };
        assert!(!series.is_null(), "open failed: {}", read_last_error_str());
        assert_eq!(read_last_error_str(), "");

        // SAFETY: `series` is a valid handle returned by `slicestream_series_open`.
        unsafe {
            assert_eq!(slicestream_series_slice_count(series), 3);
            assert_eq!(read_last_error_str(), "");

            let summary_ptr = slicestream_series_summary_json(series);
            assert!(!summary_ptr.is_null(), "{}", read_last_error_str());
            let summary_str = CStr::from_ptr(summary_ptr).to_str().unwrap();
            let summary_val: serde_json::Value = serde_json::from_str(summary_str).unwrap();
            assert_eq!(summary_val["sliceCount"], 3);
            assert_eq!(summary_val["modality"], "CT");
            slicestream_string_free(summary_ptr);

            // Read frame 0 with metadata JSON.
            let mut info_ptr: *mut c_char = ptr::null_mut();
            let mut raw_ptr: *mut u8 = ptr::null_mut();
            let mut raw_len: usize = 0;
            assert_eq!(
                slicestream_series_read_frame(series, 0, &mut info_ptr, &mut raw_ptr, &mut raw_len),
                SLICESTREAM_OK,
                "{}",
                read_last_error_str()
            );
            assert!(!info_ptr.is_null());
            assert!(!raw_ptr.is_null());
            assert_eq!(raw_len, 32 * 32 * 2);
            let info_val: serde_json::Value =
                serde_json::from_str(CStr::from_ptr(info_ptr).to_str().unwrap()).unwrap();
            assert_eq!(info_val["rows"], 32);
            assert_eq!(info_val["columns"], 32);
            assert_eq!(info_val["transferSyntax"], "1.2.840.10008.1.2.1");
            slicestream_string_free(info_ptr);
            slicestream_bytes_free(raw_ptr, raw_len);

            // Read frame 1 without metadata JSON (`out_info_json == NULL`).
            raw_ptr = ptr::null_mut();
            raw_len = 0;
            assert_eq!(
                slicestream_series_read_frame(
                    series,
                    1,
                    ptr::null_mut(),
                    &mut raw_ptr,
                    &mut raw_len
                ),
                SLICESTREAM_OK
            );
            assert_eq!(raw_len, 32 * 32 * 2);
            slicestream_bytes_free(raw_ptr, raw_len);

            // Render PNG with explicit window + max_dim resize.
            let mut png_ptr: *mut u8 = ptr::null_mut();
            let mut png_len: usize = 0;
            assert_eq!(
                slicestream_render_frame(
                    series,
                    0,
                    FORMAT_PNG,
                    90,
                    40.0,
                    400.0,
                    16,
                    &mut png_ptr,
                    &mut png_len
                ),
                SLICESTREAM_OK,
                "{}",
                read_last_error_str()
            );
            let png = core::slice::from_raw_parts(png_ptr, png_len);
            assert!(png.starts_with(b"\x89PNG\r\n\x1a\n"));
            slicestream_bytes_free(png_ptr, png_len);

            // Render JPEG with auto window + native size.
            let mut jpg_ptr: *mut u8 = ptr::null_mut();
            let mut jpg_len: usize = 0;
            assert_eq!(
                slicestream_render_frame(
                    series,
                    0,
                    FORMAT_JPEG,
                    85,
                    0.0,
                    0.0,
                    0,
                    &mut jpg_ptr,
                    &mut jpg_len
                ),
                SLICESTREAM_OK,
                "{}",
                read_last_error_str()
            );
            let jpg = core::slice::from_raw_parts(jpg_ptr, jpg_len);
            assert!(jpg.starts_with(b"\xFF\xD8"));
            slicestream_bytes_free(jpg_ptr, jpg_len);

            // Invalid render format.
            let mut bad_ptr: *mut u8 = ptr::null_mut();
            let mut bad_len: usize = 0;
            assert_eq!(
                slicestream_render_frame(
                    series,
                    0,
                    99,
                    85,
                    0.0,
                    0.0,
                    0,
                    &mut bad_ptr,
                    &mut bad_len
                ),
                SLICESTREAM_ERR
            );
            assert!(bad_ptr.is_null());
            assert_eq!(bad_len, 0);
            assert!(!read_last_error_str().is_empty());

            // Transcode to JPEG-LS Lossless.
            let mut jpls_ptr: *mut u8 = ptr::null_mut();
            let mut jpls_len: usize = 0;
            let ts_jpls = c"1.2.840.10008.1.2.4.80";
            assert_eq!(
                slicestream_transcode_frame(
                    series,
                    0,
                    ts_jpls.as_ptr(),
                    100,
                    &mut jpls_ptr,
                    &mut jpls_len
                ),
                SLICESTREAM_OK,
                "{}",
                read_last_error_str()
            );
            let jpls = core::slice::from_raw_parts(jpls_ptr, jpls_len);
            assert!(jpls.starts_with(b"\xFF\xD8"));
            slicestream_bytes_free(jpls_ptr, jpls_len);

            // Transcode to HTJ2K Lossless RPCL.
            let mut htj_ptr: *mut u8 = ptr::null_mut();
            let mut htj_len: usize = 0;
            let ts_htj = c"1.2.840.10008.1.2.4.202";
            assert_eq!(
                slicestream_transcode_frame(
                    series,
                    0,
                    ts_htj.as_ptr(),
                    100,
                    &mut htj_ptr,
                    &mut htj_len
                ),
                SLICESTREAM_OK,
                "{}",
                read_last_error_str()
            );
            assert!(htj_len > 0);
            slicestream_bytes_free(htj_ptr, htj_len);

            // Out-of-range slice index sets error and returns -1.
            assert_eq!(
                slicestream_series_read_frame(
                    series,
                    99,
                    ptr::null_mut(),
                    &mut bad_ptr,
                    &mut bad_len
                ),
                SLICESTREAM_ERR
            );
            assert!(!read_last_error_str().is_empty());

            // Unsupported target transfer syntax sets error and returns -1.
            let ts_bad = c"1.2.3.4.5";
            assert_eq!(
                slicestream_transcode_frame(
                    series,
                    0,
                    ts_bad.as_ptr(),
                    90,
                    &mut bad_ptr,
                    &mut bad_len
                ),
                SLICESTREAM_ERR
            );
            assert!(!read_last_error_str().is_empty());

            // Transcode to M7 transfer syntaxes (JPEG Lossless P14/SV1, J2K Lossless/Lossy).
            for ts in [
                c"1.2.840.10008.1.2.4.57",
                c"1.2.840.10008.1.2.4.70",
                c"1.2.840.10008.1.2.4.90",
                c"1.2.840.10008.1.2.4.91",
            ] {
                let mut out_ptr: *mut u8 = ptr::null_mut();
                let mut out_len: usize = 0;
                assert_eq!(
                    slicestream_transcode_frame(
                        series,
                        0,
                        ts.as_ptr(),
                        90,
                        &mut out_ptr,
                        &mut out_len
                    ),
                    SLICESTREAM_OK,
                    "transcode to {:?} failed: {}",
                    ts,
                    read_last_error_str()
                );
                assert!(out_len > 0);
                slicestream_bytes_free(out_ptr, out_len);
            }

            slicestream_series_free(series);
        }
    }

    #[test]
    fn header_defines_all_m7_transfer_syntax_constants() {
        let header = include_str!("../include/slicestream.h");
        for (macro_name, uid) in [
            (
                "SLICESTREAM_TS_DEFLATED_EXPLICIT_VR_LE",
                "1.2.840.10008.1.2.1.99",
            ),
            ("SLICESTREAM_TS_JPEG_LOSSLESS_P14", "1.2.840.10008.1.2.4.57"),
            ("SLICESTREAM_TS_JPEG_LOSSLESS_SV1", "1.2.840.10008.1.2.4.70"),
            ("SLICESTREAM_TS_J2K_LOSSLESS", "1.2.840.10008.1.2.4.90"),
            ("SLICESTREAM_TS_J2K_LOSSY", "1.2.840.10008.1.2.4.91"),
        ] {
            assert!(
                header.contains(macro_name) && header.contains(uid),
                "slicestream.h missing {macro_name} ({uid})"
            );
        }
    }
}
