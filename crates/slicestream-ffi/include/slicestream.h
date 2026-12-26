#ifndef SLICESTREAM_H
#define SLICESTREAM_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Return status codes for integer-returning FFI functions. */
#define SLICESTREAM_OK 0
#define SLICESTREAM_ERR (-1)

/* Output formats for slicestream_render_frame(). */
#define SLICESTREAM_FORMAT_JPEG 0u
#define SLICESTREAM_FORMAT_PNG  1u

/* Common DICOM transfer syntax UIDs supported by slicestream_transcode_frame(). */
#define SLICESTREAM_TS_EXPLICIT_VR_LE          "1.2.840.10008.1.2.1"
#define SLICESTREAM_TS_DEFLATED_EXPLICIT_VR_LE "1.2.840.10008.1.2.1.99"
#define SLICESTREAM_TS_RLE_LOSSLESS            "1.2.840.10008.1.2.5"
#define SLICESTREAM_TS_JPEG_BASELINE           "1.2.840.10008.1.2.4.50"
#define SLICESTREAM_TS_JPEG_LOSSLESS_P14       "1.2.840.10008.1.2.4.57"
#define SLICESTREAM_TS_JPEG_LOSSLESS_SV1       "1.2.840.10008.1.2.4.70"
#define SLICESTREAM_TS_JPEGLS_LOSSLESS         "1.2.840.10008.1.2.4.80"
#define SLICESTREAM_TS_JPEGLS_NEAR_LOSSLESS    "1.2.840.10008.1.2.4.81"
#define SLICESTREAM_TS_J2K_LOSSLESS            "1.2.840.10008.1.2.4.90"
#define SLICESTREAM_TS_J2K_LOSSY               "1.2.840.10008.1.2.4.91"
#define SLICESTREAM_TS_HTJ2K_RPCL              "1.2.840.10008.1.2.4.202"
#define SLICESTREAM_TS_HTJ2K_LOSSY             "1.2.840.10008.1.2.4.203"

/**
 * Opaque handle to an ordered DICOM series opened by slicestream_series_open().
 */
typedef struct SlicestreamSeries SlicestreamSeries;

/**
 * Returns the static NUL-terminated library version string (e.g. "0.1.0").
 * The returned pointer is statically allocated and must NOT be freed.
 */
const char *slicestream_version(void);

/**
 * Returns the thread-local error message from the most recent FFI call on
 * the calling thread, or "" if the last call succeeded.
 *
 * The returned pointer remains valid until the next slicestream_* FFI call
 * on the same thread and must NOT be freed by the caller.
 */
const char *slicestream_last_error(void);

/**
 * Frees a NUL-terminated string allocated by slicestream_* (such as
 * slicestream_series_summary_json() or out_info_json from
 * slicestream_series_read_frame()). Passing NULL is a safe no-op.
 */
void slicestream_string_free(char *ptr);

/**
 * Frees a byte buffer allocated by slicestream_* (such as out_data from
 * slicestream_series_read_frame(), slicestream_render_frame(), or
 * slicestream_transcode_frame()). Passing NULL or len == 0 is a safe no-op.
 */
void slicestream_bytes_free(uint8_t *ptr, size_t len);

/**
 * Scans `dir_path` (non-recursively) and opens the first readable DICOM series.
 *
 * Returns NULL on failure and sets the thread-local error message.
 * The returned handle must be freed with slicestream_series_free().
 */
SlicestreamSeries *slicestream_series_open(const char *dir_path);

/**
 * Frees a series handle returned by slicestream_series_open().
 * Passing NULL is a safe no-op.
 */
void slicestream_series_free(SlicestreamSeries *series);

/**
 * Returns the number of slices in `series`.
 * Returns 0 and sets the thread-local error message if `series` is NULL.
 */
size_t slicestream_series_slice_count(const SlicestreamSeries *series);

/**
 * Serializes the series summary metadata as a newly allocated JSON C string.
 *
 * Returns NULL on failure and sets the thread-local error message.
 * The caller must free the returned string with slicestream_string_free().
 */
char *slicestream_series_summary_json(const SlicestreamSeries *series);

/**
 * Reads the raw (native or encapsulated) payload of slice `index`.
 *
 * If `out_info_json` is non-NULL, receives a newly allocated JSON C string
 * describing FrameInfo (free with slicestream_string_free()). `out_info_json`
 * may be NULL if only the raw payload bytes are needed.
 * `*out_data` receives the payload buffer (free with slicestream_bytes_free()).
 *
 * Returns SLICESTREAM_OK (0) on success or SLICESTREAM_ERR (-1) on failure.
 */
int slicestream_series_read_frame(
    const SlicestreamSeries *series,
    size_t index,
    char **out_info_json,
    uint8_t **out_data,
    size_t *out_len
);

/**
 * Decodes and renders slice `index` to JPEG (SLICESTREAM_FORMAT_JPEG = 0) or
 * PNG (SLICESTREAM_FORMAT_PNG = 1).
 *
 * If `window_width > 0.0` and both `window_center` and `window_width` are
 * finite, that explicit VOI window is applied; otherwise the frame's DICOM
 * window or min/max auto-windowing is used.
 * If `max_dim > 0`, the image is scaled to fit within `max_dim x max_dim`
 * while preserving aspect ratio.
 *
 * `*out_data` must be freed with slicestream_bytes_free().
 * Returns SLICESTREAM_OK (0) on success or SLICESTREAM_ERR (-1) on failure.
 */
int slicestream_render_frame(
    const SlicestreamSeries *series,
    size_t index,
    uint32_t format,
    uint8_t quality,
    double window_center,
    double window_width,
    uint32_t max_dim,
    uint8_t **out_data,
    size_t *out_len
);

/**
 * Transcodes slice `index` to the DICOM transfer syntax UID `target_ts`.
 *
 * `quality` (1..=100) controls lossy/near-lossless targets (e.g. JPEG Baseline,
 * JPEG-LS Near-Lossless, HTJ2K Lossy) and is ignored for lossless targets.
 *
 * `*out_data` must be freed with slicestream_bytes_free().
 * Returns SLICESTREAM_OK (0) on success or SLICESTREAM_ERR (-1) on failure.
 */
int slicestream_transcode_frame(
    const SlicestreamSeries *series,
    size_t index,
    const char *target_ts,
    uint8_t quality,
    uint8_t **out_data,
    size_t *out_len
);

#ifdef __cplusplus
}
#endif

#endif /* SLICESTREAM_H */
