//! Bidirectional interoperability tests between `slicestream-codec` and DCMTK
//! (`dcmcjpls`/`dcmdjpls`, `dcmcrle`/`dcmdrle`, `dcmcjpeg`/`dcmdjpeg`).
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
use slicestream_codec::{
    EXPLICIT_VR_LE, JPEG_BASELINE, JPEGLS_LOSSLESS, JPEGLS_NEAR_LOSSLESS, RLE_LOSSLESS,
    decode_jpeg, decode_jpegls, decode_rle, encode_jpeg_8bit, encode_jpegls, encode_rle,
};
use slicestream_core::FrameInfo;

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(1);
static UID_COUNTER: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let id = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "slicestream-dcmtk-interop-{}-{id}",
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
    format!("2.25.990001.1.{n}")
}

/// Check whether `tool` is installed via `--version`.
///
/// Returns `false` only when the binary is absent (`NotFound`). If the binary
/// exists and `--version` exits non-zero, panics loudly.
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
    transfer_syntax: &str,
) -> FrameInfo {
    FrameInfo {
        rows,
        columns: cols,
        bits_allocated,
        bits_stored,
        samples_per_pixel,
        pixel_representation: 0,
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

fn build_base_obj(
    info: &FrameInfo,
    photometric_override: Option<&str>,
) -> InMemDicomObject {
    let us = |tag, v: u16| DataElement::new(tag, VR::US, PrimitiveValue::from(v));
    let s = |v: &str| PrimitiveValue::from(v);
    let photometric = photometric_override.unwrap_or(&info.photometric_interpretation);

    let mut obj = InMemDicomObject::from_element_iter([
        DataElement::new(
            tags::SOP_CLASS_UID,
            VR::UI,
            s(uids::SECONDARY_CAPTURE_IMAGE_STORAGE),
        ),
        DataElement::new(tags::SOP_INSTANCE_UID, VR::UI, s(&next_uid())),
        DataElement::new(tags::STUDY_INSTANCE_UID, VR::UI, s("2.25.990001")),
        DataElement::new(tags::SERIES_INSTANCE_UID, VR::UI, s("2.25.990001.1")),
        DataElement::new(tags::MODALITY, VR::CS, s("OT")),
        DataElement::new(tags::INSTANCE_NUMBER, VR::IS, s("1")),
        us(tags::SAMPLES_PER_PIXEL, info.samples_per_pixel),
        DataElement::new(tags::PHOTOMETRIC_INTERPRETATION, VR::CS, s(photometric)),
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
    let mut obj = build_base_obj(info, None);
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

fn write_encapsulated_part10(
    path: &Path,
    info: &FrameInfo,
    ts: &str,
    photometric_override: Option<&str>,
    mut compressed: Vec<u8>,
) {
    // DICOM PS3.5 requires even-length encapsulated fragment items.
    // For JPEG-LS, standard padding extends EOI (0xFF 0xD9 -> 0xFF 0xFF 0xD9).
    if !compressed.len().is_multiple_of(2) {
        if (ts == JPEGLS_LOSSLESS || ts == JPEGLS_NEAR_LOSSLESS) && compressed.ends_with(&[0xFF, 0xD9]) {
            compressed.pop();
            compressed.push(0xFF);
            compressed.push(0xD9);
        } else {
            compressed.push(0x00);
        }
    }
    let mut obj = build_base_obj(info, photometric_override);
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

fn gray8_gradient(rows: u16, cols: u16) -> Vec<u8> {
    let mut out = Vec::with_capacity(usize::from(rows) * usize::from(cols));
    for y in 0..rows {
        for x in 0..cols {
            out.push(((u32::from(x) * 7 + u32::from(y) * 5) % 256) as u8);
        }
    }
    out
}

fn gray16_gradient(rows: u16, cols: u16, bits_stored: u16) -> Vec<u8> {
    let modulus = (1u32 << bits_stored).min(65536);
    let mut out = Vec::with_capacity(usize::from(rows) * usize::from(cols) * 2);
    for y in 0..rows {
        for x in 0..cols {
            let val = ((u32::from(x) * 97 + u32::from(y) * 131) % modulus) as u16;
            out.extend_from_slice(&val.to_le_bytes());
        }
    }
    out
}

fn rgb8_gradient(rows: u16, cols: u16) -> Vec<u8> {
    let mut out = Vec::with_capacity(usize::from(rows) * usize::from(cols) * 3);
    for y in 0..rows {
        for x in 0..cols {
            out.push(((x * 8) % 256) as u8);
            out.push(((y * 8) % 256) as u8);
            out.push((((x + y) * 4) % 256) as u8);
        }
    }
    out
}

fn assert_near_lossless_equal(orig: &[u8], dec: &[u8], bits_allocated: u16, max_diff: u16, label: &str) {
    assert_eq!(dec.len(), orig.len(), "{label}: length mismatch");
    if bits_allocated == 8 {
        for (idx, (&a, &b)) in orig.iter().zip(dec).enumerate() {
            let diff = u16::from(a.abs_diff(b));
            assert!(
                diff <= max_diff,
                "{label}: sample {idx} diff {diff} > {max_diff} (orig={a}, dec={b})"
            );
        }
    } else {
        for (idx, (ac, bc)) in orig
            .as_chunks::<2>()
            .0
            .iter()
            .zip(dec.as_chunks::<2>().0.iter())
            .enumerate()
        {
            let a = u16::from_le_bytes(*ac);
            let b = u16::from_le_bytes(*bc);
            let diff = a.abs_diff(b);
            assert!(
                diff <= max_diff,
                "{label}: sample {idx} diff {diff} > {max_diff} (orig={a}, dec={b})"
            );
        }
    }
}

fn mean_abs_error(a: &[u8], b: &[u8]) -> f64 {
    assert_eq!(a.len(), b.len());
    let sum: f64 = a
        .iter()
        .zip(b)
        .map(|(&x, &y)| f64::from(x.abs_diff(y)))
        .sum();
    sum / a.len() as f64
}

#[test]
fn jpegls_lossless_bidirectional_dcmtk() {
    if !require_tools(&["dcmcjpls", "dcmdjpls"]) {
        return;
    }

    let tmp = TempDir::new();
    let (rows, cols) = (32u16, 32u16);
    let cases = [
        (
            "gray8",
            make_frame_info(rows, cols, 8, 8, 1, EXPLICIT_VR_LE),
            gray8_gradient(rows, cols),
        ),
        (
            "gray12",
            make_frame_info(rows, cols, 16, 12, 1, EXPLICIT_VR_LE),
            gray16_gradient(rows, cols, 12),
        ),
        (
            "gray16",
            make_frame_info(rows, cols, 16, 16, 1, EXPLICIT_VR_LE),
            gray16_gradient(rows, cols, 16),
        ),
        (
            "rgb8",
            make_frame_info(rows, cols, 8, 8, 3, EXPLICIT_VR_LE),
            rgb8_gradient(rows, cols),
        ),
    ];

    for (name, info, pixels) in cases {
        // Rust encode -> Part-10 -> dcmdjpls -> native LE
        let rust_enc = encode_jpegls(&pixels, &info, 0).expect("rust encode_jpegls lossless");
        let enc_in = tmp.path(&format!("{name}_rust_jls.dcm"));
        let dec_out = tmp.path(&format!("{name}_dcmtk_dec.dcm"));
        write_encapsulated_part10(&enc_in, &info, JPEGLS_LOSSLESS, None, rust_enc);
        run_dcmtk("dcmdjpls", &["+te"], &enc_in, &dec_out);
        let dcmtk_decoded = read_native_pixels(&dec_out);
        assert_eq!(
            dcmtk_decoded, pixels,
            "Rust->dcmdjpls lossless mismatch for {name}"
        );

        // Native Part-10 -> dcmcjpls -> fragment -> Rust decode_jpegls
        let native_in = tmp.path(&format!("{name}_native.dcm"));
        let dcmtk_enc = tmp.path(&format!("{name}_dcmtk_jls.dcm"));
        write_native_part10(&native_in, &info, &pixels);
        run_dcmtk("dcmcjpls", &["+el"], &native_in, &dcmtk_enc);
        let frag = read_encapsulated_fragment(&dcmtk_enc);
        let rust_dec = decode_jpegls(&frag).expect("rust decode_jpegls lossless");
        assert_eq!(rust_dec.width, cols, "{name} width");
        assert_eq!(rust_dec.height, rows, "{name} height");
        assert_eq!(
            rust_dec.samples_per_pixel, info.samples_per_pixel,
            "{name} samples_per_pixel"
        );
        assert_eq!(
            rust_dec.pixels, pixels,
            "dcmcjpls->Rust lossless mismatch for {name}"
        );
    }
}

#[test]
fn jpegls_near_lossless_bidirectional_dcmtk() {
    if !require_tools(&["dcmcjpls", "dcmdjpls"]) {
        return;
    }

    let tmp = TempDir::new();
    let (rows, cols) = (32u16, 32u16);
    let near = 2u16;
    let cases = [
        (
            "gray8",
            make_frame_info(rows, cols, 8, 8, 1, EXPLICIT_VR_LE),
            gray8_gradient(rows, cols),
        ),
        (
            "gray16",
            make_frame_info(rows, cols, 16, 16, 1, EXPLICIT_VR_LE),
            gray16_gradient(rows, cols, 16),
        ),
    ];

    for (name, info, pixels) in cases {
        // Rust near-lossless encode -> Part-10 -> dcmdjpls -> bounded error
        let rust_enc = encode_jpegls(&pixels, &info, near).expect("rust encode_jpegls near");
        let enc_in = tmp.path(&format!("{name}_rust_jls_nl.dcm"));
        let dec_out = tmp.path(&format!("{name}_dcmtk_dec_nl.dcm"));
        write_encapsulated_part10(&enc_in, &info, JPEGLS_NEAR_LOSSLESS, None, rust_enc);
        run_dcmtk("dcmdjpls", &["+te"], &enc_in, &dec_out);
        let dcmtk_decoded = read_native_pixels(&dec_out);
        assert_near_lossless_equal(
            &pixels,
            &dcmtk_decoded,
            info.bits_allocated,
            near,
            &format!("Rust->dcmdjpls near-lossless ({name})"),
        );

        // Native Part-10 -> dcmcjpls +en +md 2 -> fragment -> Rust decode_jpegls
        let native_in = tmp.path(&format!("{name}_native_nl.dcm"));
        let dcmtk_enc = tmp.path(&format!("{name}_dcmtk_jls_nl.dcm"));
        write_native_part10(&native_in, &info, &pixels);
        run_dcmtk("dcmcjpls", &["+en", "+md", "2"], &native_in, &dcmtk_enc);
        let frag = read_encapsulated_fragment(&dcmtk_enc);
        let rust_dec = decode_jpegls(&frag).expect("rust decode_jpegls near");
        assert_eq!(rust_dec.width, cols, "{name} width");
        assert_eq!(rust_dec.height, rows, "{name} height");
        assert_eq!(rust_dec.samples_per_pixel, 1, "{name} samples_per_pixel");
        assert_near_lossless_equal(
            &pixels,
            &rust_dec.pixels,
            info.bits_allocated,
            near,
            &format!("dcmcjpls->Rust near-lossless ({name})"),
        );
    }
}

#[test]
fn rle_lossless_bidirectional_dcmtk() {
    if !require_tools(&["dcmcrle", "dcmdrle"]) {
        return;
    }

    let tmp = TempDir::new();
    let (rows, cols) = (32u16, 32u16);
    let cases = [
        (
            "gray8",
            make_frame_info(rows, cols, 8, 8, 1, EXPLICIT_VR_LE),
            gray8_gradient(rows, cols),
        ),
        (
            "gray16",
            make_frame_info(rows, cols, 16, 16, 1, EXPLICIT_VR_LE),
            gray16_gradient(rows, cols, 16),
        ),
    ];

    for (name, info, pixels) in cases {
        // Rust encode_rle -> Part-10 -> dcmdrle -> bit-for-bit exact
        let rust_rle = encode_rle(&pixels, &info).expect("rust encode_rle");
        let enc_in = tmp.path(&format!("{name}_rust_rle.dcm"));
        let dec_out = tmp.path(&format!("{name}_dcmtk_rle_dec.dcm"));
        write_encapsulated_part10(&enc_in, &info, RLE_LOSSLESS, None, rust_rle);
        run_dcmtk("dcmdrle", &["+te"], &enc_in, &dec_out);
        let dcmtk_decoded = read_native_pixels(&dec_out);
        assert_eq!(
            dcmtk_decoded, pixels,
            "Rust->dcmdrle mismatch for {name}"
        );

        // Native Part-10 -> dcmcrle -> fragment -> Rust decode_rle
        let native_in = tmp.path(&format!("{name}_native_rle.dcm"));
        let dcmtk_enc = tmp.path(&format!("{name}_dcmtk_rle.dcm"));
        write_native_part10(&native_in, &info, &pixels);
        run_dcmtk("dcmcrle", &[], &native_in, &dcmtk_enc);
        let frag = read_encapsulated_fragment(&dcmtk_enc);
        let rle_info = make_frame_info(
            rows,
            cols,
            info.bits_allocated,
            info.bits_stored,
            info.samples_per_pixel,
            RLE_LOSSLESS,
        );
        let rust_decoded = decode_rle(&frag, &rle_info).expect("rust decode_rle");
        assert_eq!(
            rust_decoded, pixels,
            "dcmcrle->Rust mismatch for {name}"
        );
    }
}

#[test]
fn jpeg_baseline_bidirectional_dcmtk() {
    if !require_tools(&["dcmcjpeg", "dcmdjpeg"]) {
        return;
    }

    let tmp = TempDir::new();
    let (rows, cols) = (32u16, 32u16);
    let cases = [
        (
            "gray8",
            make_frame_info(rows, cols, 8, 8, 1, EXPLICIT_VR_LE),
            gray8_gradient(rows, cols),
            None,
        ),
        (
            "rgb8",
            make_frame_info(rows, cols, 8, 8, 3, EXPLICIT_VR_LE),
            rgb8_gradient(rows, cols),
            Some("YBR_FULL_422"),
        ),
    ];

    for (name, info, pixels, enc_photometric) in cases {
        let is_rgb = info.samples_per_pixel == 3;

        // Rust encode_jpeg_8bit -> Part-10 -> dcmdjpeg -> bounded MAE
        let rust_jpg =
            encode_jpeg_8bit(cols, rows, is_rgb, &pixels, 95).expect("rust encode_jpeg_8bit");
        let enc_in = tmp.path(&format!("{name}_rust_jpg.dcm"));
        let dec_out = tmp.path(&format!("{name}_dcmtk_jpg_dec.dcm"));
        write_encapsulated_part10(&enc_in, &info, JPEG_BASELINE, enc_photometric, rust_jpg);
        run_dcmtk("dcmdjpeg", &["+te"], &enc_in, &dec_out);
        let dcmtk_decoded = read_native_pixels(&dec_out);
        let mae_a = mean_abs_error(&dcmtk_decoded, &pixels);
        assert!(
            mae_a < 5.0,
            "Rust->dcmdjpeg MAE too large for {name}: {mae_a}"
        );

        // Native Part-10 -> dcmcjpeg +eb +q 95 -> fragment -> Rust decode_jpeg
        let native_in = tmp.path(&format!("{name}_native_jpg.dcm"));
        let dcmtk_enc = tmp.path(&format!("{name}_dcmtk_jpg.dcm"));
        write_native_part10(&native_in, &info, &pixels);
        run_dcmtk("dcmcjpeg", &["+eb", "+q", "95"], &native_in, &dcmtk_enc);
        let frag = read_encapsulated_fragment(&dcmtk_enc);
        let rust_dec = decode_jpeg(&frag).expect("rust decode_jpeg");
        assert_eq!(rust_dec.width, cols, "{name} width");
        assert_eq!(rust_dec.height, rows, "{name} height");
        assert_eq!(
            rust_dec.samples_per_pixel, info.samples_per_pixel,
            "{name} samples_per_pixel"
        );
        let mae_b = mean_abs_error(&rust_dec.pixels, &pixels);
        assert!(
            mae_b < 5.0,
            "dcmcjpeg->Rust MAE too large for {name}: {mae_b}"
        );
    }
}
