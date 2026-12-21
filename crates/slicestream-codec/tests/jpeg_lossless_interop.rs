//! Bidirectional interoperability tests between `slicestream_codec::jpeg_lossless`
//! and DCMTK (`dcmcjpeg` / `dcmdjpeg`) for JPEG Lossless Process 14 (`.57`) and
//! Selection Value 1 (`.70`).
#![forbid(unsafe_code)]

use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use dicom_core::value::PixelFragmentSequence;
use dicom_core::{DataElement, PrimitiveValue, VR};
use dicom_dictionary_std::{tags, uids};
use dicom_object::{FileMetaTableBuilder, InMemDicomObject};
use slicestream_codec::EXPLICIT_VR_LE;
use slicestream_codec::jpeg_lossless::{
    JPEG_LOSSLESS_P14, JPEG_LOSSLESS_SV1, decode_jpeg_lossless, encode_jpeg_lossless,
    encode_jpeg_lossless_sv1,
};
use slicestream_core::FrameInfo;

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(1);
static UID_COUNTER: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let id = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "slicestream-jll-interop-{}-{id}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).expect("create temp directory");
        Self(dir)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn next_uid() -> String {
    let n = UID_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("2.25.990002.1.{n}")
}

fn tool_available(tool: &str) -> bool {
    match Command::new(tool).arg("--version").output() {
        Ok(out) => {
            assert!(
                out.status.success(),
                "{tool} --version failed ({}):\nstdout: {}\nstderr: {}",
                out.status,
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
            true
        }
        Err(e) if e.kind() == ErrorKind::NotFound => false,
        Err(e) => panic!("failed to spawn {tool} --version: {e}"),
    }
}

fn require_tools(tools: &[&str]) -> bool {
    for &tool in tools {
        if !tool_available(tool) {
            eprintln!("skipping test: {tool} is not installed");
            return false;
        }
    }
    true
}

fn run_dcmtk(tool: &str, args: &[&str], input: &Path, output: &Path) {
    let out = Command::new(tool)
        .args(args)
        .arg(input)
        .arg(output)
        .output()
        .unwrap_or_else(|e| panic!("failed to run {tool}: {e}"));
    assert!(
        out.status.success(),
        "{tool} {:?} {} {} failed ({}):\nstdout: {}\nstderr: {}",
        args,
        input.display(),
        output.display(),
        out.status,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

fn make_frame_info(
    rows: u16,
    cols: u16,
    bits_allocated: u16,
    bits_stored: u16,
    samples_per_pixel: u16,
    pixel_representation: u16,
    transfer_syntax: &str,
) -> FrameInfo {
    FrameInfo {
        rows,
        columns: cols,
        bits_allocated,
        bits_stored,
        samples_per_pixel,
        pixel_representation,
        photometric_interpretation: if samples_per_pixel == 3 {
            "RGB".into()
        } else {
            "MONOCHROME2".into()
        },
        transfer_syntax: transfer_syntax.into(),
        rescale_slope: 1.0,
        rescale_intercept: 0.0,
        window_center: None,
        window_width: None,
    }
}

fn build_base_obj(info: &FrameInfo) -> InMemDicomObject {
    let us = |tag, v: u16| DataElement::new(tag, VR::US, PrimitiveValue::from(v));
    let s = |v: &str| PrimitiveValue::from(v);

    let mut obj = InMemDicomObject::from_element_iter([
        DataElement::new(
            tags::SOP_CLASS_UID,
            VR::UI,
            s(uids::SECONDARY_CAPTURE_IMAGE_STORAGE),
        ),
        DataElement::new(tags::SOP_INSTANCE_UID, VR::UI, s(&next_uid())),
        DataElement::new(tags::STUDY_INSTANCE_UID, VR::UI, s("2.25.990002")),
        DataElement::new(tags::SERIES_INSTANCE_UID, VR::UI, s("2.25.990002.1")),
        DataElement::new(tags::MODALITY, VR::CS, s("OT")),
        DataElement::new(tags::INSTANCE_NUMBER, VR::IS, s("1")),
        us(tags::SAMPLES_PER_PIXEL, info.samples_per_pixel),
        DataElement::new(
            tags::PHOTOMETRIC_INTERPRETATION,
            VR::CS,
            s(&info.photometric_interpretation),
        ),
        us(tags::ROWS, info.rows),
        us(tags::COLUMNS, info.columns),
        us(tags::BITS_ALLOCATED, info.bits_allocated),
        us(tags::BITS_STORED, info.bits_stored),
        us(tags::HIGH_BIT, info.bits_stored - 1),
        us(tags::PIXEL_REPRESENTATION, info.pixel_representation),
    ]);
    if info.samples_per_pixel == 3 {
        obj.put(us(tags::PLANAR_CONFIGURATION, 0));
    }
    obj
}

fn write_part10(obj: InMemDicomObject, ts: &str, path: &Path) {
    let file = obj
        .with_meta(FileMetaTableBuilder::new().transfer_syntax(ts))
        .expect("build DICOM file meta");
    let mut buf = Vec::new();
    file.write_all(&mut buf).expect("serialize DICOM Part-10");
    fs::write(path, buf).expect("write DICOM Part-10 file");
}

fn write_native_part10(path: &Path, info: &FrameInfo, pixels_le: &[u8]) {
    let mut obj = build_base_obj(info);
    let pixel_el = if info.bits_allocated == 16 {
        let words: Vec<u16> = pixels_le
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| u16::from_le_bytes(*c))
            .collect();
        DataElement::new(tags::PIXEL_DATA, VR::OW, PrimitiveValue::U16(words.into()))
    } else {
        DataElement::new(
            tags::PIXEL_DATA,
            VR::OB,
            PrimitiveValue::from(pixels_le.to_vec()),
        )
    };
    obj.put(pixel_el);
    write_part10(obj, EXPLICIT_VR_LE, path);
}

fn write_encapsulated_part10(path: &Path, info: &FrameInfo, ts: &str, mut compressed: Vec<u8>) {
    if !compressed.len().is_multiple_of(2) {
        compressed.push(0x00);
    }
    let mut obj = build_base_obj(info);
    obj.put(DataElement::new(
        tags::PIXEL_DATA,
        VR::OB,
        PixelFragmentSequence::new(vec![], vec![compressed]),
    ));
    write_part10(obj, ts, path);
}

fn read_native_pixels(path: &Path) -> Vec<u8> {
    let obj = dicom_object::open_file(path).expect("open decoded native DICOM");
    let pixel = obj.element(tags::PIXEL_DATA).expect("missing PixelData");
    pixel
        .value()
        .to_bytes()
        .expect("extract native PixelData bytes")
        .into_owned()
}

fn read_encapsulated_fragment(path: &Path) -> Vec<u8> {
    let obj = dicom_object::open_file(path).expect("open encapsulated DICOM");
    let pixel = obj.element(tags::PIXEL_DATA).expect("missing PixelData");
    pixel
        .value()
        .fragments()
        .expect("expected encapsulated PixelData fragments")
        .concat()
}

fn gray8_phantom(rows: u16, cols: u16) -> Vec<u8> {
    let mut out = Vec::with_capacity(usize::from(rows) * usize::from(cols));
    let cy = f64::from(rows) / 2.0;
    let cx = f64::from(cols) / 2.0;
    for y in 0..rows {
        for x in 0..cols {
            let dy = f64::from(y) - cy;
            let dx = f64::from(x) - cx;
            let dist = (dx * dx + dy * dy).sqrt();
            let v =
                (128.0 + 96.0 * (dist * 0.14).cos() + f64::from(x) * 0.25).clamp(0.0, 255.0) as u8;
            out.push(v);
        }
    }
    out
}

fn gray16_phantom(rows: u16, cols: u16, bits_stored: u16) -> Vec<u8> {
    let max_val = f64::from((1u32 << bits_stored) - 1);
    let mut out = Vec::with_capacity(usize::from(rows) * usize::from(cols) * 2);
    let cy = f64::from(rows) / 2.0;
    let cx = f64::from(cols) / 2.0;
    for y in 0..rows {
        for x in 0..cols {
            let dy = f64::from(y) - cy;
            let dx = f64::from(x) - cx;
            let dist = (dx * dx + dy * dy).sqrt();
            let norm = 0.5 + 0.4 * (dist * 0.12).cos() + 0.05 * (f64::from(x) / f64::from(cols));
            let v = (norm * max_val).clamp(0.0, max_val) as u16;
            out.extend_from_slice(&v.to_le_bytes());
        }
    }
    out
}

fn gray16_signed_with_extremes(rows: u16, cols: u16) -> Vec<u8> {
    let pattern: [i16; 8] = [0, -32768, 0, 32767, -1, -32768, 32767, -32768];
    let mut out = Vec::with_capacity(usize::from(rows) * usize::from(cols) * 2);
    for y in 0..rows {
        for x in 0..cols {
            let v: i16 = if y < 4 {
                pattern[usize::from(x) % pattern.len()]
            } else {
                (i32::from(x) * 80 - 2000 + i32::from(y) * 50) as i16
            };
            out.extend_from_slice(&v.to_le_bytes());
        }
    }
    out
}

fn rgb8_phantom(rows: u16, cols: u16) -> Vec<u8> {
    let mut out = Vec::with_capacity(usize::from(rows) * usize::from(cols) * 3);
    for y in 0..rows {
        for x in 0..cols {
            let r = ((u32::from(x) * 255) / u32::from(cols.max(1))) as u8;
            let g = ((u32::from(y) * 255) / u32::from(rows.max(1))) as u8;
            let b = (((u32::from(x) + u32::from(y)) * 3) % 256) as u8;
            out.extend_from_slice(&[r, g, b]);
        }
    }
    out
}

#[test]
fn jpeg_lossless_ours_to_dcmtk_sv1_70_all_formats() {
    if !require_tools(&["/usr/bin/dcmdjpeg"]) {
        return;
    }
    let dir = TempDir::new();

    let cases: Vec<(&str, FrameInfo, Vec<u8>)> = vec![
        (
            "gray8",
            make_frame_info(64, 64, 8, 8, 1, 0, EXPLICIT_VR_LE),
            gray8_phantom(64, 64),
        ),
        (
            "gray12_ct",
            make_frame_info(64, 64, 16, 12, 1, 0, EXPLICIT_VR_LE),
            gray16_phantom(64, 64, 12),
        ),
        (
            "gray16_unsigned",
            make_frame_info(64, 64, 16, 16, 1, 0, EXPLICIT_VR_LE),
            gray16_phantom(64, 64, 16),
        ),
        (
            "gray16_signed_cat16",
            make_frame_info(64, 64, 16, 16, 1, 1, EXPLICIT_VR_LE),
            gray16_signed_with_extremes(64, 64),
        ),
        (
            "rgb8",
            make_frame_info(64, 64, 8, 8, 3, 0, EXPLICIT_VR_LE),
            rgb8_phantom(64, 64),
        ),
    ];

    for (name, info, pixels) in cases {
        let encoded = encode_jpeg_lossless_sv1(&info, &pixels).expect("SV1 encode");
        let ratio = encoded.len() as f64 / pixels.len() as f64;
        eprintln!(
            "[ours->dcmdjpeg SV1 .70] {name}: raw={}B encoded={}B ratio={ratio:.4}",
            pixels.len(),
            encoded.len()
        );
        assert!(
            ratio < 1.0,
            "{name}: expected compression ratio < 1.0, got {ratio:.4}"
        );

        let enc_path = dir.path(&format!("{name}_sv1.dcm"));
        let dec_path = dir.path(&format!("{name}_sv1_dec.dcm"));
        write_encapsulated_part10(&enc_path, &info, JPEG_LOSSLESS_SV1, encoded);
        run_dcmtk("/usr/bin/dcmdjpeg", &[], &enc_path, &dec_path);

        let decoded = read_native_pixels(&dec_path);
        assert_eq!(
            decoded, pixels,
            "dcmdjpeg decoded pixels mismatch for SV1 {name}"
        );
    }
}

#[test]
fn jpeg_lossless_ours_to_dcmtk_p14_57_all_predictors() {
    if !require_tools(&["/usr/bin/dcmdjpeg"]) {
        return;
    }
    let dir = TempDir::new();

    let cases: Vec<(&str, FrameInfo, Vec<u8>)> = vec![
        (
            "gray8",
            make_frame_info(48, 48, 8, 8, 1, 0, EXPLICIT_VR_LE),
            gray8_phantom(48, 48),
        ),
        (
            "gray12",
            make_frame_info(48, 48, 16, 12, 1, 0, EXPLICIT_VR_LE),
            gray16_phantom(48, 48, 12),
        ),
        (
            "gray16_signed",
            make_frame_info(48, 48, 16, 16, 1, 1, EXPLICIT_VR_LE),
            gray16_signed_with_extremes(48, 48),
        ),
        (
            "rgb8",
            make_frame_info(48, 48, 8, 8, 3, 0, EXPLICIT_VR_LE),
            rgb8_phantom(48, 48),
        ),
    ];

    for (name, info, pixels) in cases {
        for predictor in 1..=7 {
            let encoded = encode_jpeg_lossless(&info, &pixels, predictor).expect("P14 encode");
            let ratio = encoded.len() as f64 / pixels.len() as f64;
            eprintln!(
                "[ours->dcmdjpeg P14 .57 sv={predictor}] {name}: raw={}B encoded={}B ratio={ratio:.4}",
                pixels.len(),
                encoded.len()
            );

            let enc_path = dir.path(&format!("{name}_p14_sv{predictor}.dcm"));
            let dec_path = dir.path(&format!("{name}_p14_sv{predictor}_dec.dcm"));
            write_encapsulated_part10(&enc_path, &info, JPEG_LOSSLESS_P14, encoded);
            run_dcmtk("/usr/bin/dcmdjpeg", &[], &enc_path, &dec_path);

            let decoded = read_native_pixels(&dec_path);
            assert_eq!(
                decoded, pixels,
                "dcmdjpeg decoded pixels mismatch for P14 {name} predictor={predictor}"
            );
        }
    }
}

#[test]
fn jpeg_lossless_dcmtk_to_ours_sv1_and_p14_all_formats() {
    if !require_tools(&["/usr/bin/dcmcjpeg"]) {
        return;
    }
    let dir = TempDir::new();

    let cases: Vec<(&str, FrameInfo, Vec<u8>)> = vec![
        (
            "gray8",
            make_frame_info(64, 64, 8, 8, 1, 0, EXPLICIT_VR_LE),
            gray8_phantom(64, 64),
        ),
        (
            "gray12_ct",
            make_frame_info(64, 64, 16, 12, 1, 0, EXPLICIT_VR_LE),
            gray16_phantom(64, 64, 12),
        ),
        (
            "gray16_unsigned",
            make_frame_info(64, 64, 16, 16, 1, 0, EXPLICIT_VR_LE),
            gray16_phantom(64, 64, 16),
        ),
        (
            "gray16_signed_cat16",
            make_frame_info(64, 64, 16, 16, 1, 1, EXPLICIT_VR_LE),
            gray16_signed_with_extremes(64, 64),
        ),
        (
            "rgb8",
            make_frame_info(64, 64, 8, 8, 3, 0, EXPLICIT_VR_LE),
            rgb8_phantom(64, 64),
        ),
    ];

    for (name, info, pixels) in cases {
        let native_path = dir.path(&format!("{name}_native.dcm"));
        write_native_part10(&native_path, &info, &pixels);

        for (flag, label) in [("+e1", "sv1_70"), ("+el", "p14_57")] {
            let dcmtk_enc_path = dir.path(&format!("{name}_dcmtk_{label}.dcm"));
            run_dcmtk("/usr/bin/dcmcjpeg", &[flag], &native_path, &dcmtk_enc_path);

            let fragment = read_encapsulated_fragment(&dcmtk_enc_path);
            let decoded =
                decode_jpeg_lossless(&fragment).expect("decode dcmcjpeg lossless fragment");
            eprintln!(
                "[dcmcjpeg {flag}->ours] {name}: raw={}B dcmtk_enc={}B precision={}",
                pixels.len(),
                fragment.len(),
                decoded.precision
            );

            assert_eq!(decoded.width, info.columns);
            assert_eq!(decoded.height, info.rows);
            assert_eq!(decoded.samples_per_pixel, info.samples_per_pixel);
            assert_eq!(
                decoded.pixels, pixels,
                "our decoder mismatch on dcmcjpeg {flag} output for {name}"
            );
        }
    }
}
