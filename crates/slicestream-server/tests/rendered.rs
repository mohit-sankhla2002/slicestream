//! End-to-end tests for PS3.18 WADO-RS `/rendered`, `/thumbnail`, and
//! on-demand `/frames/{list}` transcoding against the full server.

mod support;

use std::io::Read;

use dicom_core::value::PixelFragmentSequence;
use dicom_core::{DataElement, PrimitiveValue, VR};
use dicom_dictionary_std::{tags, uids};
use dicom_object::InMemDicomObject;
use flate2::read::ZlibDecoder;
use slicestream_codec::{
    EXPLICIT_VR_LE, HTJ2K_LOSSY, HTJ2K_RPCL, J2K_LOSSLESS, JPEG_BASELINE, JPEG_LOSSLESS_SV1,
    JPEGLS_LOSSLESS, JPEGLS_NEAR_LOSSLESS, RLE_LOSSLESS, decode_jpeg, decode_jpegls,
    decode_resolution, decode_rle, encode, encode_j2k_lossless, encode_jpeg_8bit,
    encode_jpeg_lossless_sv1, encode_jpegls, encode_rle,
};
use slicestream_core::FrameInfo;
use support::*;

const EXPLICIT_LE: &str = EXPLICIT_VR_LE;
const EXPLICIT_BE: &str = "1.2.840.10008.1.2.2";
const JPEG_XL: &str = "1.2.840.10008.1.2.4.110";

fn study_rendered_path(study: &str) -> String {
    format!("/dicom-web/studies/{study}/rendered")
}

fn study_thumbnail_path(study: &str) -> String {
    format!("/dicom-web/studies/{study}/thumbnail")
}

fn series_rendered_path(study: &str, series: &str) -> String {
    format!("/dicom-web/studies/{study}/series/{series}/rendered")
}

fn series_thumbnail_path(study: &str, series: &str) -> String {
    format!("/dicom-web/studies/{study}/series/{series}/thumbnail")
}

fn instance_rendered_path(study: &str, series: &str, sop: &str) -> String {
    format!("/dicom-web/studies/{study}/series/{series}/instances/{sop}/rendered")
}

fn instance_thumbnail_path(study: &str, series: &str, sop: &str) -> String {
    format!("/dicom-web/studies/{study}/series/{series}/instances/{sop}/thumbnail")
}

fn frames_rendered_path(study: &str, series: &str, sop: &str, list: &str) -> String {
    format!("/dicom-web/studies/{study}/series/{series}/instances/{sop}/frames/{list}/rendered")
}

fn frame_thumbnail_path(study: &str, series: &str, sop: &str, frame: &str) -> String {
    format!("/dicom-web/studies/{study}/series/{series}/instances/{sop}/frames/{frame}/thumbnail")
}

fn frames_path(study: &str, series: &str, sop: &str, list: &str) -> String {
    format!("/dicom-web/studies/{study}/series/{series}/instances/{sop}/frames/{list}")
}

fn assert_is_jpeg(bytes: &[u8]) {
    assert!(bytes.len() > 4, "JPEG too short: {}", bytes.len());
    assert_eq!(&bytes[..2], b"\xFF\xD8", "expected JPEG SOI marker");
}

fn decode_png_ihdr_and_pixels(png: &[u8]) -> (u32, u32, u8, Vec<u8>) {
    assert!(png.len() > 8, "PNG too short");
    assert_eq!(&png[..8], b"\x89PNG\r\n\x1a\n", "expected PNG signature");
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
    assert!(saw_iend, "PNG missing IEND");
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

fn build_gray_obj(
    sop: &str,
    instance_number: u32,
    frames: u32,
    rows: u16,
    cols: u16,
    bits: u16,
) -> InMemDicomObject {
    let us = |tag, v: u16| DataElement::new(tag, VR::US, PrimitiveValue::from(v));
    let s = |v: &str| PrimitiveValue::from(v);
    InMemDicomObject::from_element_iter([
        DataElement::new(
            tags::SOP_CLASS_UID,
            VR::UI,
            s(uids::MULTI_FRAME_GRAYSCALE_WORD_SECONDARY_CAPTURE_IMAGE_STORAGE),
        ),
        DataElement::new(tags::SOP_INSTANCE_UID, VR::UI, s(sop)),
        DataElement::new(tags::MODALITY, VR::CS, s("CT")),
        DataElement::new(tags::PATIENT_ID, VR::LO, s("RENDER_TEST")),
        DataElement::new(tags::STUDY_INSTANCE_UID, VR::UI, s(IMAGE_STUDY)),
        DataElement::new(tags::SERIES_INSTANCE_UID, VR::UI, s(IMAGE_SERIES)),
        DataElement::new(
            tags::INSTANCE_NUMBER,
            VR::IS,
            s(&instance_number.to_string()),
        ),
        us(tags::SAMPLES_PER_PIXEL, 1),
        DataElement::new(tags::PHOTOMETRIC_INTERPRETATION, VR::CS, s("MONOCHROME2")),
        DataElement::new(tags::NUMBER_OF_FRAMES, VR::IS, s(&frames.to_string())),
        us(tags::ROWS, rows),
        us(tags::COLUMNS, cols),
        us(tags::BITS_ALLOCATED, bits),
        us(tags::BITS_STORED, bits),
        us(tags::HIGH_BIT, bits - 1),
        us(tags::PIXEL_REPRESENTATION, 0),
    ])
}

fn frame_info_gray(rows: u16, cols: u16, bits: u16, ts: &str) -> FrameInfo {
    FrameInfo {
        rows,
        columns: cols,
        bits_allocated: bits,
        bits_stored: bits,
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

fn encapsulated_part10(mut obj: InMemDicomObject, codestreams: Vec<Vec<u8>>, ts: &str) -> Vec<u8> {
    let mut table = Vec::new();
    let mut at = 0u32;
    for c in &codestreams {
        table.push(at);
        at += 8 + c.len() as u32;
    }
    obj.put(DataElement::new(
        tags::PIXEL_DATA,
        VR::OB,
        PixelFragmentSequence::new(table, codestreams),
    ));
    part10(obj, ts)
}

fn ramp_u16_le(rows: u16, cols: u16, offset: u16) -> Vec<u8> {
    let mut out = Vec::with_capacity(rows as usize * cols as usize * 2);
    for y in 0..rows {
        for x in 0..cols {
            let val = offset.wrapping_add(x * 8 + y * 4);
            out.extend_from_slice(&val.to_le_bytes());
        }
    }
    out
}

fn ramp_u8(rows: u16, cols: u16, offset: u8) -> Vec<u8> {
    let mut out = Vec::with_capacity(rows as usize * cols as usize);
    for y in 0..rows {
        for x in 0..cols {
            out.push(offset.wrapping_add(((x * 3 + y * 5) % 200) as u8));
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rendered_and_thumbnail_all_levels_and_formats() {
    let srv = TestServer::start(|_| {}).await;

    // 3 instances in IMAGE_SERIES; middle instance (#2) is 256x128 with 3 frames.
    // Frames 1, 2, 3 have distinct uniform values so representative frame (2) is distinguishable.
    let mut insts = Vec::new();
    for (idx, val) in [(1u32, 100u16), (2, 1000), (3, 3000)] {
        let mut obj = build_gray_obj(&image_sop(idx), idx, 3, 128, 256, 16);
        let mut pixels = Vec::new();
        for f in 0..3u16 {
            let frame_val = val + f * 500;
            for _ in 0..(128 * 256) {
                pixels.extend_from_slice(&frame_val.to_le_bytes());
            }
        }
        obj.put(DataElement::new(
            tags::PIXEL_DATA,
            VR::OW,
            PrimitiveValue::from(pixels),
        ));
        insts.push(part10(obj, EXPLICIT_LE));
    }
    srv.stow(&insts).await;

    // Study, series, instance, and single-frame /rendered as default JPEG and explicit PNG.
    for path in [
        study_rendered_path(IMAGE_STUDY),
        series_rendered_path(IMAGE_STUDY, IMAGE_SERIES),
        instance_rendered_path(IMAGE_STUDY, IMAGE_SERIES, &image_sop(2)),
        frames_rendered_path(IMAGE_STUDY, IMAGE_SERIES, &image_sop(2), "2"),
    ] {
        let r = srv.get(&path, &[]).await;
        assert_eq!(r.status, 200, "{path}: {}", r.text());
        assert_eq!(r.header("content-type"), Some("image/jpeg"));
        assert_is_jpeg(&r.body);
        let jpg = decode_jpeg(&r.body).unwrap();
        assert_eq!(
            (jpg.width, jpg.height, jpg.samples_per_pixel),
            (256, 128, 1)
        );

        let r_png = srv.get(&path, &[("Accept", "image/png")]).await;
        assert_eq!(r_png.status, 200, "{path} png: {}", r_png.text());
        assert_eq!(r_png.header("content-type"), Some("image/png"));
        let (w, h, ct, _) = decode_png_ihdr_and_pixels(&r_png.body);
        assert_eq!((w, h, ct), (256, 128, 0));
    }

    // Multi-frame /rendered -> multipart/related with image/jpeg and image/png.
    let mf_path = frames_rendered_path(IMAGE_STUDY, IMAGE_SERIES, &image_sop(2), "1,3");
    let r_mf_jpg = srv.get(&mf_path, &[("Accept", "*/*")]).await;
    assert_eq!(r_mf_jpg.status, 200, "{}", r_mf_jpg.text());
    let ct = r_mf_jpg.header("content-type").unwrap();
    assert!(
        ct.starts_with("multipart/related; type=\"image/jpeg\""),
        "{ct}"
    );
    let jpg_parts = parts(&r_mf_jpg);
    assert_eq!(jpg_parts.len(), 2);
    for (pt, body) in &jpg_parts {
        assert_eq!(pt, "image/jpeg");
        assert_is_jpeg(body);
        let dec = decode_jpeg(body).unwrap();
        assert_eq!((dec.width, dec.height), (256, 128));
    }

    let r_mf_png = srv
        .get(
            &mf_path,
            &[("Accept", "multipart/related; type=\"image/png\"")],
        )
        .await;
    assert_eq!(r_mf_png.status, 200, "{}", r_mf_png.text());
    let ct = r_mf_png.header("content-type").unwrap();
    assert!(
        ct.starts_with("multipart/related; type=\"image/png\""),
        "{ct}"
    );
    let png_parts = parts(&r_mf_png);
    assert_eq!(png_parts.len(), 2);
    for (pt, body) in &png_parts {
        assert_eq!(pt, "image/png");
        let (w, h, _, _) = decode_png_ihdr_and_pixels(body);
        assert_eq!((w, h), (256, 128));
    }

    // Single frame with explicit multipart/related Accept returns 1-part multipart.
    let sf_path = frames_rendered_path(IMAGE_STUDY, IMAGE_SERIES, &image_sop(2), "1");
    let r_sf_mp = srv
        .get(
            &sf_path,
            &[("Accept", "multipart/related; type=\"image/png\"")],
        )
        .await;
    assert_eq!(r_sf_mp.status, 200);
    let sf_parts = parts(&r_sf_mp);
    assert_eq!(sf_parts.len(), 1);
    assert_eq!(sf_parts[0].0, "image/png");

    // Study, series, instance, and frame /thumbnail: resized <= 128x128 preserving 2:1 aspect -> 128x64.
    for path in [
        study_thumbnail_path(IMAGE_STUDY),
        series_thumbnail_path(IMAGE_STUDY, IMAGE_SERIES),
        instance_thumbnail_path(IMAGE_STUDY, IMAGE_SERIES, &image_sop(2)),
        frame_thumbnail_path(IMAGE_STUDY, IMAGE_SERIES, &image_sop(2), "1"),
    ] {
        let r = srv.get(&path, &[]).await;
        assert_eq!(r.status, 200, "{path}: {}", r.text());
        assert_eq!(r.header("content-type"), Some("image/jpeg"));
        let jpg = decode_jpeg(&r.body).unwrap();
        assert_eq!((jpg.width, jpg.height), (128, 64));
        assert!(jpg.width <= 128 && jpg.height <= 128);

        let r_png = srv.get(&path, &[("Accept", "image/png")]).await;
        assert_eq!(r_png.status, 200);
        let (w, h, _, _) = decode_png_ihdr_and_pixels(&r_png.body);
        assert_eq!((w, h), (128, 64));
    }

    // Thumbnail with explicit viewport overrides the default 128x128.
    let r_thumb_vp = srv
        .get(
            &format!(
                "{}?viewport=64,64",
                frame_thumbnail_path(IMAGE_STUDY, IMAGE_SERIES, &image_sop(2), "1")
            ),
            &[("Accept", "image/png")],
        )
        .await;
    assert_eq!(r_thumb_vp.status, 200);
    let (w, h, _, _) = decode_png_ihdr_and_pixels(&r_thumb_vp.body);
    assert_eq!((w, h), (64, 32));

    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rendered_query_params_and_error_status_codes() {
    let srv = TestServer::start(|_| {}).await;

    // 64x32 16-bit gradient image.
    let sop = image_sop(1);
    let mut obj = build_gray_obj(&sop, 1, 2, 32, 64, 16);
    let mut pixels = ramp_u16_le(32, 64, 100);
    pixels.extend_from_slice(&ramp_u16_le(32, 64, 800));
    obj.put(DataElement::new(
        tags::PIXEL_DATA,
        VR::OW,
        PrimitiveValue::from(pixels),
    ));

    // Also store a non-image SR instance in another study to test 404 on non-image.
    let non_image_study = "2.25.99990001";
    let non_image_series = "2.25.99990001.1";
    let non_image_sop = "2.25.99990001.1.1";
    let sr = InMemDicomObject::from_element_iter([
        DataElement::new(
            tags::SOP_CLASS_UID,
            VR::UI,
            PrimitiveValue::from(uids::BASIC_TEXT_SR_STORAGE),
        ),
        DataElement::new(
            tags::SOP_INSTANCE_UID,
            VR::UI,
            PrimitiveValue::from(non_image_sop),
        ),
        DataElement::new(
            tags::STUDY_INSTANCE_UID,
            VR::UI,
            PrimitiveValue::from(non_image_study),
        ),
        DataElement::new(
            tags::SERIES_INSTANCE_UID,
            VR::UI,
            PrimitiveValue::from(non_image_series),
        ),
        DataElement::new(tags::MODALITY, VR::CS, PrimitiveValue::from("SR")),
    ]);

    // Also store an instance with unsupported transfer syntax (JPEG XL).
    let unsup_sop = image_sop(2);
    let unsup_dcm = encapsulated_image(
        &unsup_sop,
        &[vec![vec![0xFF, 0x0A, 0x00, 0x00]]],
        true,
        JPEG_XL,
    );

    srv.stow(&[part10(obj, EXPLICIT_LE), part10(sr, EXPLICIT_LE), unsup_dcm])
        .await;

    let inst_url = instance_rendered_path(IMAGE_STUDY, IMAGE_SERIES, &sop);
    let f1_url = frames_rendered_path(IMAGE_STUDY, IMAGE_SERIES, &sop, "1");

    // window= shifts brightness cleanly.
    let low_win = srv
        .get(
            &format!("{f1_url}?window=200,200"),
            &[("Accept", "image/png")],
        )
        .await;
    let high_win = srv
        .get(
            &format!("{f1_url}?window=1000,200,LINEAR_EXACT"),
            &[("Accept", "image/png")],
        )
        .await;
    assert_eq!(low_win.status, 200);
    assert_eq!(high_win.status, 200);
    let (_, _, _, p_low) = decode_png_ihdr_and_pixels(&low_win.body);
    let (_, _, _, p_high) = decode_png_ihdr_and_pixels(&high_win.body);
    let sum_low: u64 = p_low.iter().map(|&b| u64::from(b)).sum();
    let sum_high: u64 = p_high.iter().map(|&b| u64::from(b)).sum();
    assert!(
        sum_low > sum_high,
        "low window should be brighter than high window"
    );

    // viewport= resize and crop.
    let r_resize = srv
        .get(
            &format!("{f1_url}?viewport=32,32"),
            &[("Accept", "image/png")],
        )
        .await;
    assert_eq!(r_resize.status, 200);
    let (rw, rh, _, _) = decode_png_ihdr_and_pixels(&r_resize.body);
    assert_eq!((rw, rh), (32, 16));

    let r_crop = srv
        .get(
            &format!("{f1_url}?viewport=20,20,8,4,16,16"),
            &[("Accept", "image/png")],
        )
        .await;
    assert_eq!(r_crop.status, 200);
    let (cw, ch, _, _) = decode_png_ihdr_and_pixels(&r_crop.body);
    assert_eq!((cw, ch), (20, 20));

    // quality= affects JPEG byte size.
    let q_low = srv
        .get(
            &format!("{inst_url}?quality=5"),
            &[("Accept", "image/jpeg")],
        )
        .await;
    let q_high = srv
        .get(
            &format!("{inst_url}?quality=98"),
            &[("Accept", "image/jpeg")],
        )
        .await;
    assert_eq!(q_low.status, 200);
    assert_eq!(q_high.status, 200);
    assert!(q_low.body.len() <= q_high.body.len());

    // 400 Bad Request on invalid query params & malformed frame parameters.
    for bad_url in [
        format!("{inst_url}?window=40"),
        format!("{inst_url}?window=40,0"),
        format!("{inst_url}?window=40,400,SIGMOID"),
        format!("{inst_url}?viewport=0,100"),
        format!("{inst_url}?viewport=9000,100"),
        format!("{inst_url}?viewport=100,100,0,0,0,10"),
        format!("{inst_url}?quality=0"),
        format!("{inst_url}?quality=101"),
        format!("{inst_url}?quality=best"),
        frames_rendered_path(IMAGE_STUDY, IMAGE_SERIES, &sop, "abc"),
        frames_rendered_path(IMAGE_STUDY, IMAGE_SERIES, &sop, "0"),
        frames_rendered_path(IMAGE_STUDY, IMAGE_SERIES, &sop, "1,0"),
        frame_thumbnail_path(IMAGE_STUDY, IMAGE_SERIES, &sop, "0"),
        frame_thumbnail_path(IMAGE_STUDY, IMAGE_SERIES, &sop, "1,2"),
        frame_thumbnail_path(IMAGE_STUDY, IMAGE_SERIES, &sop, "xyz"),
    ] {
        let r = srv.get(&bad_url, &[]).await;
        assert_eq!(
            r.status,
            400,
            "expected 400 for {bad_url}, got {} ({})",
            r.status,
            r.text()
        );
    }

    // 404 Not Found on missing UIDs, out-of-range frames, and non-image instances.
    for missing_url in [
        study_rendered_path("2.25.0.404"),
        study_thumbnail_path("2.25.0.404"),
        series_rendered_path(IMAGE_STUDY, "2.25.0.404"),
        instance_rendered_path(IMAGE_STUDY, IMAGE_SERIES, "2.25.0.404"),
        frames_rendered_path(IMAGE_STUDY, IMAGE_SERIES, &sop, "3"),
        frames_rendered_path(IMAGE_STUDY, IMAGE_SERIES, &sop, "1,99"),
        frame_thumbnail_path(IMAGE_STUDY, IMAGE_SERIES, &sop, "3"),
        study_rendered_path(non_image_study),
        series_rendered_path(non_image_study, non_image_series),
        instance_rendered_path(non_image_study, non_image_series, non_image_sop),
    ] {
        let r = srv.get(&missing_url, &[]).await;
        assert_eq!(
            r.status,
            404,
            "expected 404 for {missing_url}, got {} ({})",
            r.status,
            r.text()
        );
    }

    // 406 Not Acceptable on unsupported Accept headers and single-image Accept on multi-frame.
    assert_eq!(
        srv.get(&inst_url, &[("Accept", "text/plain")]).await.status,
        406
    );
    assert_eq!(
        srv.get(&inst_url, &[("Accept", "application/dicom+json")])
            .await
            .status,
        406
    );
    let mf_url = frames_rendered_path(IMAGE_STUDY, IMAGE_SERIES, &sop, "1,2");
    assert_eq!(
        srv.get(&mf_url, &[("Accept", "image/png")]).await.status,
        406
    );
    assert_eq!(
        srv.get(&mf_url, &[("Accept", "image/jpeg")]).await.status,
        406
    );

    // 415 Unsupported Media Type on unsupported transfer syntax.
    let unsup_url = instance_rendered_path(IMAGE_STUDY, IMAGE_SERIES, &unsup_sop);
    assert_eq!(srv.get(&unsup_url, &[]).await.status, 415);

    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rendered_from_native_be_rle_jpeg_and_htj2k_sources() {
    let srv = TestServer::start(|_| {}).await;

    let (rows, cols) = (16u16, 16u16);
    let gray16_le = ramp_u16_le(rows, cols, 200);
    let gray16_be: Vec<u8> = gray16_le
        .as_chunks::<2>()
        .0
        .iter()
        .flat_map(|c| [c[1], c[0]])
        .collect();
    let gray8 = ramp_u8(rows, cols, 20);

    // 1. Native 16-bit Big Endian
    let sop_be = image_sop(1);
    let mut obj_be = build_gray_obj(&sop_be, 1, 1, rows, cols, 16);
    obj_be.put(DataElement::new(
        tags::PIXEL_DATA,
        VR::OW,
        PrimitiveValue::U16(
            gray16_le
                .as_chunks::<2>()
                .0
                .iter()
                .map(|c| u16::from_le_bytes([c[0], c[1]]))
                .collect(),
        ),
    ));

    // 2. RLE Lossless 16-bit
    let sop_rle = image_sop(2);
    let rle_info = frame_info_gray(rows, cols, 16, EXPLICIT_VR_LE);
    let rle_bytes = encode_rle(&gray16_le, &rle_info).unwrap();
    let obj_rle = build_gray_obj(&sop_rle, 2, 1, rows, cols, 16);

    // 3. JPEG Baseline 8-bit
    let sop_jpg = image_sop(3);
    let jpg_bytes = encode_jpeg_8bit(cols, rows, false, &gray8, 95).unwrap();
    let obj_jpg = build_gray_obj(&sop_jpg, 3, 1, rows, cols, 8);

    // 4. HTJ2K Lossless RPCL 16-bit
    let sop_htj = image_sop(4);
    let samples_i32: Vec<i32> = gray16_le
        .as_chunks::<2>()
        .0
        .iter()
        .map(|c| i32::from(u16::from_le_bytes([c[0], c[1]])))
        .collect();
    let htj_encoded = encode(&samples_i32, &rle_info).unwrap();
    let obj_htj = build_gray_obj(&sop_htj, 4, 1, rows, cols, 16);

    // 5. JPEG-LS Lossless (.80) 16-bit
    let sop_jpls_ll = image_sop(5);
    let jpls_ll_bytes = encode_jpegls(&gray16_le, &rle_info, 0).unwrap();
    let obj_jpls_ll = build_gray_obj(&sop_jpls_ll, 5, 1, rows, cols, 16);

    // 6. JPEG-LS Near-Lossless (.81) 16-bit
    let sop_jpls_nl = image_sop(6);
    let jpls_nl_bytes = encode_jpegls(&gray16_le, &rle_info, 2).unwrap();
    let obj_jpls_nl = build_gray_obj(&sop_jpls_nl, 6, 1, rows, cols, 16);

    srv.stow(&[
        part10(obj_be, EXPLICIT_BE),
        encapsulated_part10(obj_rle, vec![rle_bytes], RLE_LOSSLESS),
        encapsulated_part10(obj_jpg, vec![jpg_bytes], JPEG_BASELINE),
        encapsulated_part10(obj_htj, vec![htj_encoded.codestream], HTJ2K_RPCL),
        encapsulated_part10(obj_jpls_ll, vec![jpls_ll_bytes], JPEGLS_LOSSLESS),
        encapsulated_part10(obj_jpls_nl, vec![jpls_nl_bytes], JPEGLS_NEAR_LOSSLESS),
    ])
    .await;

    for sop in [
        &sop_be,
        &sop_rle,
        &sop_jpg,
        &sop_htj,
        &sop_jpls_ll,
        &sop_jpls_nl,
    ] {
        let url = instance_rendered_path(IMAGE_STUDY, IMAGE_SERIES, sop);
        let r_jpg = srv.get(&url, &[("Accept", "image/jpeg")]).await;
        assert_eq!(r_jpg.status, 200, "{sop} jpeg: {}", r_jpg.text());
        assert_is_jpeg(&r_jpg.body);
        let dec = decode_jpeg(&r_jpg.body).unwrap();
        assert_eq!((dec.width, dec.height), (cols, rows));

        let r_png = srv.get(&url, &[("Accept", "image/png")]).await;
        assert_eq!(r_png.status, 200, "{sop} png: {}", r_png.text());
        let (pw, ph, _, _) = decode_png_ihdr_and_pixels(&r_png.body);
        assert_eq!((pw, ph), (u32::from(cols), u32::from(rows)));
    }

    // Verify /thumbnail for JPEG-LS Lossless and Near-Lossless instances.
    for sop in [&sop_jpls_ll, &sop_jpls_nl] {
        let thumb_url = instance_thumbnail_path(IMAGE_STUDY, IMAGE_SERIES, sop);
        let t_jpg = srv.get(&thumb_url, &[]).await;
        assert_eq!(t_jpg.status, 200, "{sop} thumb jpeg: {}", t_jpg.text());
        assert_eq!(t_jpg.header("content-type"), Some("image/jpeg"));
        assert_is_jpeg(&t_jpg.body);
        let dec = decode_jpeg(&t_jpg.body).unwrap();
        assert_eq!((dec.width, dec.height), (128, 128));

        let t_png = srv.get(&thumb_url, &[("Accept", "image/png")]).await;
        assert_eq!(t_png.status, 200, "{sop} thumb png: {}", t_png.text());
        let (pw, ph, _, _) = decode_png_ihdr_and_pixels(&t_png.body);
        assert_eq!((pw, ph), (128, 128));
    }

    // Verify BE and JPEG-LS Lossless bytes were decoded identically to LE before rendering.
    assert_ne!(gray16_be, gray16_le);
    let png_be = srv
        .get(
            &format!(
                "{}?window=300,300",
                instance_rendered_path(IMAGE_STUDY, IMAGE_SERIES, &sop_be)
            ),
            &[("Accept", "image/png")],
        )
        .await;
    let png_rle = srv
        .get(
            &format!(
                "{}?window=300,300",
                instance_rendered_path(IMAGE_STUDY, IMAGE_SERIES, &sop_rle)
            ),
            &[("Accept", "image/png")],
        )
        .await;
    let png_jpls_ll = srv
        .get(
            &format!(
                "{}?window=300,300",
                instance_rendered_path(IMAGE_STUDY, IMAGE_SERIES, &sop_jpls_ll)
            ),
            &[("Accept", "image/png")],
        )
        .await;
    assert_eq!(png_be.body, png_rle.body);
    assert_eq!(png_be.body, png_jpls_ll.body);

    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn frames_on_demand_transcoding_rle_htj2k_jpeg_and_native() {
    let srv = TestServer::start(|_| {}).await;

    let (rows, cols) = (16u16, 16u16);
    let frame1 = ramp_u16_le(rows, cols, 100);
    let frame2 = ramp_u16_le(rows, cols, 500);
    let info16 = frame_info_gray(rows, cols, 16, EXPLICIT_VR_LE);

    // 1. Native 16-bit LE 2-frame instance
    let sop_native = image_sop(1);
    let mut native_pixels = frame1.clone();
    native_pixels.extend_from_slice(&frame2);
    let mut obj_native = build_gray_obj(&sop_native, 1, 2, rows, cols, 16);
    obj_native.put(DataElement::new(
        tags::PIXEL_DATA,
        VR::OW,
        PrimitiveValue::from(native_pixels),
    ));

    // 2. Stored RLE Lossless 16-bit instance
    let sop_rle = image_sop(2);
    let rle_frame = encode_rle(&frame1, &info16).unwrap();
    let obj_rle = build_gray_obj(&sop_rle, 2, 1, rows, cols, 16);

    // 3. Stored HTJ2K Lossless RPCL 16-bit instance
    let sop_htj = image_sop(3);
    let samples1: Vec<i32> = frame1
        .as_chunks::<2>()
        .0
        .iter()
        .map(|c| i32::from(u16::from_le_bytes([c[0], c[1]])))
        .collect();
    let htj_frame = encode(&samples1, &info16).unwrap().codestream;
    let obj_htj = build_gray_obj(&sop_htj, 3, 1, rows, cols, 16);

    // 4. Stored JPEG-LS Lossless 16-bit instance
    let sop_jpls_ll = image_sop(4);
    let jpls_ll_frame = encode_jpegls(&frame1, &info16, 0).unwrap();
    let obj_jpls_ll = build_gray_obj(&sop_jpls_ll, 4, 1, rows, cols, 16);

    srv.stow(&[
        part10(obj_native, EXPLICIT_LE),
        encapsulated_part10(obj_rle, vec![rle_frame], RLE_LOSSLESS),
        encapsulated_part10(obj_htj, vec![htj_frame], HTJ2K_RPCL),
        encapsulated_part10(obj_jpls_ll, vec![jpls_ll_frame], JPEGLS_LOSSLESS),
    ])
    .await;

    let native_f1 = frames_path(IMAGE_STUDY, IMAGE_SERIES, &sop_native, "1");
    let native_f12 = frames_path(IMAGE_STUDY, IMAGE_SERIES, &sop_native, "1,2");

    // Native -> image/dicom-rle (single frame)
    let r = srv.get(&native_f1, &[("Accept", "image/dicom-rle")]).await;
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(
        r.header("content-type"),
        Some("image/dicom-rle; transfer-syntax=1.2.840.10008.1.2.5")
    );
    let decoded = decode_rle(&r.body, &info16).unwrap();
    assert_eq!(decoded, frame1);

    // Native -> multipart RLE (2 frames)
    let r_mf = srv
        .get(
            &native_f12,
            &[("Accept", "multipart/related; type=\"image/dicom-rle\"")],
        )
        .await;
    assert_eq!(r_mf.status, 200, "{}", r_mf.text());
    let mf_parts = parts(&r_mf);
    assert_eq!(mf_parts.len(), 2);
    assert_eq!(
        mf_parts[0].0,
        "image/dicom-rle; transfer-syntax=1.2.840.10008.1.2.5"
    );
    assert_eq!(decode_rle(&mf_parts[0].1, &info16).unwrap(), frame1);
    assert_eq!(decode_rle(&mf_parts[1].1, &info16).unwrap(), frame2);

    // Native -> HTJ2K Lossy (image/jphc; transfer-syntax=1.2.840.10008.1.2.4.203)
    let r_jphc = srv
        .get(
            &native_f1,
            &[(
                "Accept",
                "image/jphc; transfer-syntax=1.2.840.10008.1.2.4.203",
            )],
        )
        .await;
    assert_eq!(r_jphc.status, 200, "{}", r_jphc.text());
    assert_eq!(
        r_jphc.header("content-type"),
        Some("image/jphc; transfer-syntax=1.2.840.10008.1.2.4.203")
    );
    let dec_plane = decode_resolution(&r_jphc.body, 0).unwrap();
    assert_eq!(
        (dec_plane.width, dec_plane.height),
        (u32::from(cols), u32::from(rows))
    );
    assert_eq!(dec_plane.samples.len(), samples1.len());

    // Native -> JPEG Baseline (image/jpeg)
    let r_jpg = srv.get(&native_f1, &[("Accept", "image/jpeg")]).await;
    assert_eq!(r_jpg.status, 200, "{}", r_jpg.text());
    assert_eq!(
        r_jpg.header("content-type"),
        Some("image/jpeg; transfer-syntax=1.2.840.10008.1.2.4.50")
    );
    assert_is_jpeg(&r_jpg.body);
    let dec_jpg = decode_jpeg(&r_jpg.body).unwrap();
    assert_eq!(
        (dec_jpg.width, dec_jpg.height, dec_jpg.samples_per_pixel),
        (cols, rows, 1)
    );

    // Stored RLE -> application/octet-stream (decoded back to native LE)
    let rle_f1 = frames_path(IMAGE_STUDY, IMAGE_SERIES, &sop_rle, "1");
    let r_rle_to_le = srv
        .get(&rle_f1, &[("Accept", "application/octet-stream")])
        .await;
    assert_eq!(r_rle_to_le.status, 200, "{}", r_rle_to_le.text());
    assert_eq!(
        r_rle_to_le.header("content-type"),
        Some("application/octet-stream; transfer-syntax=1.2.840.10008.1.2.1")
    );
    assert_eq!(r_rle_to_le.body, frame1);

    // Stored HTJ2K -> application/octet-stream (decoded back to native LE)
    let htj_f1 = frames_path(IMAGE_STUDY, IMAGE_SERIES, &sop_htj, "1");
    let r_htj_to_le = srv
        .get(&htj_f1, &[("Accept", "application/octet-stream")])
        .await;
    assert_eq!(r_htj_to_le.status, 200, "{}", r_htj_to_le.text());
    assert_eq!(
        r_htj_to_le.header("content-type"),
        Some("application/octet-stream; transfer-syntax=1.2.840.10008.1.2.1")
    );
    assert_eq!(r_htj_to_le.body, frame1);

    // Stored RLE -> JPEG Baseline
    let r_rle_to_jpg = srv.get(&rle_f1, &[("Accept", "image/jpeg")]).await;
    assert_eq!(r_rle_to_jpg.status, 200, "{}", r_rle_to_jpg.text());
    assert_eq!(
        r_rle_to_jpg.header("content-type"),
        Some("image/jpeg; transfer-syntax=1.2.840.10008.1.2.4.50")
    );
    assert_is_jpeg(&r_rle_to_jpg.body);

    // Native 16-bit -> image/jls (JPEG-LS Lossless .80)
    let r_jls_ll = srv.get(&native_f1, &[("Accept", "image/jls")]).await;
    assert_eq!(r_jls_ll.status, 200, "{}", r_jls_ll.text());
    assert_eq!(
        r_jls_ll.header("content-type"),
        Some("image/jls; transfer-syntax=1.2.840.10008.1.2.4.80")
    );
    let dec_jls_ll = decode_jpegls(&r_jls_ll.body).unwrap();
    assert_eq!(
        (
            dec_jls_ll.width,
            dec_jls_ll.height,
            dec_jls_ll.samples_per_pixel,
            dec_jls_ll.precision
        ),
        (cols, rows, 1, 16)
    );
    assert_eq!(dec_jls_ll.pixels, frame1);

    // Native 16-bit -> image/jls; transfer-syntax=1.2.840.10008.1.2.4.81 (Near-Lossless)
    let r_jls_nl = srv
        .get(
            &native_f1,
            &[(
                "Accept",
                "image/jls; transfer-syntax=1.2.840.10008.1.2.4.81",
            )],
        )
        .await;
    assert_eq!(r_jls_nl.status, 200, "{}", r_jls_nl.text());
    assert_eq!(
        r_jls_nl.header("content-type"),
        Some("image/jls; transfer-syntax=1.2.840.10008.1.2.4.81")
    );
    let dec_jls_nl = decode_jpegls(&r_jls_nl.body).unwrap();
    assert_eq!(
        (
            dec_jls_nl.width,
            dec_jls_nl.height,
            dec_jls_nl.samples_per_pixel,
            dec_jls_nl.precision
        ),
        (cols, rows, 1, 16)
    );
    assert_eq!(dec_jls_nl.pixels.len(), frame1.len());
    for (orig_c, dec_c) in frame1
        .as_chunks::<2>()
        .0
        .iter()
        .zip(dec_jls_nl.pixels.as_chunks::<2>().0.iter())
    {
        let orig = u16::from_le_bytes(*orig_c);
        let dec = u16::from_le_bytes(*dec_c);
        assert!(
            orig.abs_diff(dec) <= 1,
            "near-lossless error too large: orig={orig}, dec={dec}"
        );
    }

    // Stored JPEG-LS Lossless -> application/octet-stream (decoded back to native LE)
    let jpls_f1 = frames_path(IMAGE_STUDY, IMAGE_SERIES, &sop_jpls_ll, "1");
    let r_jpls_to_le = srv
        .get(&jpls_f1, &[("Accept", "application/octet-stream")])
        .await;
    assert_eq!(r_jpls_to_le.status, 200, "{}", r_jpls_to_le.text());
    assert_eq!(
        r_jpls_to_le.header("content-type"),
        Some("application/octet-stream; transfer-syntax=1.2.840.10008.1.2.1")
    );
    assert_eq!(r_jpls_to_le.body, frame1);

    // Unused helper sanity: verify constants match slicestream_codec.
    assert_eq!(HTJ2K_LOSSY, "1.2.840.10008.1.2.4.203");
    assert_eq!(JPEG_BASELINE, "1.2.840.10008.1.2.4.50");

    srv.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rendered_from_j2k_part1_and_jpeg_lossless_sv1() {
    let srv = TestServer::start(|_| {}).await;
    let (rows, cols) = (16u16, 16u16);
    let gray16_le = ramp_u16_le(rows, cols, 250);
    let info16 = frame_info_gray(rows, cols, 16, EXPLICIT_VR_LE);

    // 1. JPEG 2000 Part 1 Lossless (.90)
    let sop_j2k = image_sop(1);
    let j2k_bytes = encode_j2k_lossless(&info16, &gray16_le).unwrap();
    let obj_j2k = build_gray_obj(&sop_j2k, 1, 1, rows, cols, 16);

    // 2. JPEG Lossless SV1 (.70)
    let sop_sv1 = image_sop(2);
    let sv1_bytes = encode_jpeg_lossless_sv1(&info16, &gray16_le).unwrap();
    let obj_sv1 = build_gray_obj(&sop_sv1, 2, 1, rows, cols, 16);

    srv.stow(&[
        encapsulated_part10(obj_j2k, vec![j2k_bytes], J2K_LOSSLESS),
        encapsulated_part10(obj_sv1, vec![sv1_bytes], JPEG_LOSSLESS_SV1),
    ])
    .await;

    for sop in [&sop_j2k, &sop_sv1] {
        let url = instance_rendered_path(IMAGE_STUDY, IMAGE_SERIES, sop);
        let r_png = srv.get(&url, &[("Accept", "image/png")]).await;
        assert_eq!(r_png.status, 200, "{sop} png: {}", r_png.text());
        assert_eq!(r_png.header("content-type"), Some("image/png"));
        let (pw, ph, _, _) = decode_png_ihdr_and_pixels(&r_png.body);
        assert_eq!((pw, ph), (u32::from(cols), u32::from(rows)));

        let r_jpg = srv.get(&url, &[("Accept", "image/jpeg")]).await;
        assert_eq!(r_jpg.status, 200, "{sop} jpeg: {}", r_jpg.text());
        assert_eq!(r_jpg.header("content-type"), Some("image/jpeg"));
        assert_is_jpeg(&r_jpg.body);
        let dec = decode_jpeg(&r_jpg.body).unwrap();
        assert_eq!((dec.width, dec.height), (cols, rows));
    }

    // Both lossless encodings render to the exact same PNG.
    let png_j2k = srv
        .get(
            &format!(
                "{}?window=300,300",
                instance_rendered_path(IMAGE_STUDY, IMAGE_SERIES, &sop_j2k)
            ),
            &[("Accept", "image/png")],
        )
        .await;
    let png_sv1 = srv
        .get(
            &format!(
                "{}?window=300,300",
                instance_rendered_path(IMAGE_STUDY, IMAGE_SERIES, &sop_sv1)
            ),
            &[("Accept", "image/png")],
        )
        .await;
    assert_eq!(png_j2k.body, png_sv1.body);

    srv.stop().await;
}
