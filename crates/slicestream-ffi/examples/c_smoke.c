#include "slicestream.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

int main(int argc, char **argv) {
    if (argc < 2) {
        fprintf(stderr, "usage: %s <dicom-series-dir>\n", argc > 0 ? argv[0] : "c_smoke");
        return 1;
    }

    const char *ver = slicestream_version();
    if (ver == NULL || ver[0] == '\0') {
        fprintf(stderr, "slicestream_version() returned empty string\n");
        return 1;
    }
    printf("slicestream version: %s\n", ver);

    SlicestreamSeries *series = slicestream_series_open(argv[1]);
    if (series == NULL) {
        fprintf(stderr, "slicestream_series_open failed: %s\n", slicestream_last_error());
        return 1;
    }

    size_t count = slicestream_series_slice_count(series);
    if (count == 0) {
        fprintf(stderr, "expected slice count > 0 (err: %s)\n", slicestream_last_error());
        slicestream_series_free(series);
        return 1;
    }
    printf("slice count: %zu\n", count);

    char *summary = slicestream_series_summary_json(series);
    if (summary == NULL || summary[0] == '\0') {
        fprintf(stderr, "slicestream_series_summary_json failed: %s\n", slicestream_last_error());
        slicestream_string_free(summary);
        slicestream_series_free(series);
        return 1;
    }
    printf("summary: %s\n", summary);
    slicestream_string_free(summary);

    char *info_json = NULL;
    uint8_t *raw_data = NULL;
    size_t raw_len = 0;
    if (slicestream_series_read_frame(series, 0, &info_json, &raw_data, &raw_len) != SLICESTREAM_OK) {
        fprintf(stderr, "slicestream_series_read_frame failed: %s\n", slicestream_last_error());
        slicestream_string_free(info_json);
        slicestream_bytes_free(raw_data, raw_len);
        slicestream_series_free(series);
        return 1;
    }
    if (info_json == NULL || info_json[0] == '\0' || raw_data == NULL || raw_len == 0) {
        fprintf(stderr, "frame 0 returned invalid metadata or payload\n");
        slicestream_string_free(info_json);
        slicestream_bytes_free(raw_data, raw_len);
        slicestream_series_free(series);
        return 1;
    }
    printf("frame 0: %zu raw bytes, info=%s\n", raw_len, info_json);
    slicestream_string_free(info_json);
    slicestream_bytes_free(raw_data, raw_len);

    uint8_t *png_data = NULL;
    size_t png_len = 0;
    if (slicestream_render_frame(
            series, 0, SLICESTREAM_FORMAT_PNG, 90, 0.0, 0.0, 256, &png_data, &png_len) !=
        SLICESTREAM_OK) {
        fprintf(stderr, "PNG render failed: %s\n", slicestream_last_error());
        slicestream_bytes_free(png_data, png_len);
        slicestream_series_free(series);
        return 1;
    }
    if (png_data == NULL || png_len < 4 || png_data[0] != 0x89 || png_data[1] != 'P' ||
        png_data[2] != 'N' || png_data[3] != 'G') {
        fprintf(stderr, "rendered PNG missing signature\n");
        slicestream_bytes_free(png_data, png_len);
        slicestream_series_free(series);
        return 1;
    }
    printf("rendered PNG: %zu bytes\n", png_len);
    slicestream_bytes_free(png_data, png_len);

    uint8_t *jpg_data = NULL;
    size_t jpg_len = 0;
    if (slicestream_render_frame(
            series, 0, SLICESTREAM_FORMAT_JPEG, 85, 0.0, 0.0, 0, &jpg_data, &jpg_len) !=
        SLICESTREAM_OK) {
        fprintf(stderr, "JPEG render failed: %s\n", slicestream_last_error());
        slicestream_bytes_free(jpg_data, jpg_len);
        slicestream_series_free(series);
        return 1;
    }
    if (jpg_data == NULL || jpg_len < 2 || jpg_data[0] != 0xFF || jpg_data[1] != 0xD8) {
        fprintf(stderr, "rendered JPEG missing SOI marker\n");
        slicestream_bytes_free(jpg_data, jpg_len);
        slicestream_series_free(series);
        return 1;
    }
    printf("rendered JPEG: %zu bytes\n", jpg_len);
    slicestream_bytes_free(jpg_data, jpg_len);

    uint8_t *jpls_data = NULL;
    size_t jpls_len = 0;
    if (slicestream_transcode_frame(
            series, 0, "1.2.840.10008.1.2.4.80", 100, &jpls_data, &jpls_len) != SLICESTREAM_OK) {
        fprintf(stderr, "JPEG-LS transcode failed: %s\n", slicestream_last_error());
        slicestream_bytes_free(jpls_data, jpls_len);
        slicestream_series_free(series);
        return 1;
    }
    if (jpls_data == NULL || jpls_len < 2) {
        fprintf(stderr, "transcoded JPEG-LS payload is empty\n");
        slicestream_bytes_free(jpls_data, jpls_len);
        slicestream_series_free(series);
        return 1;
    }
    printf("transcoded JPEG-LS Lossless: %zu bytes\n", jpls_len);
    slicestream_bytes_free(jpls_data, jpls_len);

    uint8_t *oob_data = NULL;
    size_t oob_len = 0;
    int rc = slicestream_series_read_frame(series, count, NULL, &oob_data, &oob_len);
    if (rc != SLICESTREAM_ERR) {
        fprintf(stderr, "expected out-of-range read to return -1, got %d\n", rc);
        slicestream_bytes_free(oob_data, oob_len);
        slicestream_series_free(series);
        return 1;
    }
    const char *err = slicestream_last_error();
    if (err == NULL || err[0] == '\0') {
        fprintf(stderr, "expected non-empty slicestream_last_error() on out-of-range read\n");
        slicestream_series_free(series);
        return 1;
    }
    printf("out-of-range error verified: %s\n", err);

    slicestream_series_free(series);
    return 0;
}
