//! Integration and OpenJPEG interoperability tests for ITU-T T.800 JPEG 2000 Part 1.

use std::io::Write;
use std::process::{Command, Stdio};

use slicestream_codec::j2k::{
    J2K_LOSSLESS, J2K_LOSSY, J2kLossyOptions, decode_j2k, encode_j2k_lossless, encode_j2k_lossy,
};
use slicestream_core::FrameInfo;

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

fn samples_to_le_bytes(samples: &[i32], bits_allocated: u16) -> Vec<u8> {
    if bits_allocated == 8 {
        samples.iter().map(|&v| v as u8).collect()
    } else {
        let mut out = Vec::with_capacity(samples.len() * 2);
        for &v in samples {
            out.extend_from_slice(&(v as i16).to_le_bytes());
        }
        out
    }
}

fn smooth_ct_phantom(w: usize, h: usize, max_val: i32) -> Vec<i32> {
    let cx = w as f64 / 2.0;
    let cy = h as f64 / 2.0;
    let r_outer = (w.min(h) as f64) * 0.42;
    let r_inner = (w.min(h) as f64) * 0.18;
    let mut out = Vec::with_capacity(w * h);
    for y in 0..h {
        for x in 0..w {
            let dx = x as f64 - cx;
            let dy = y as f64 - cy;
            let dist = (dx * dx + dy * dy).sqrt();
            let v = if dist > r_outer {
                // Air background
                0.0
            } else if dist > r_inner {
                // Smooth soft tissue gradient
                let t = 1.0 - (dist - r_inner) / (r_outer - r_inner);
                (0.25 + 0.35 * t + 0.05 * ((x as f64 * 0.05).sin() * (y as f64 * 0.05).cos()))
                    * max_val as f64
            } else {
                // Dense bone core
                let t = 1.0 - dist / r_inner;
                (0.70 + 0.25 * t) * max_val as f64
            };
            out.push((v.round() as i32).clamp(0, max_val));
        }
    }
    out
}

fn compute_psnr(orig: &[i32], rec: &[i32], peak: f64) -> f64 {
    assert_eq!(orig.len(), rec.len());
    let mse: f64 = orig
        .iter()
        .zip(rec.iter())
        .map(|(&a, &b)| {
            let d = f64::from(a - b);
            d * d
        })
        .sum::<f64>()
        / orig.len() as f64;
    if mse == 0.0 {
        f64::INFINITY
    } else {
        10.0 * (peak * peak / mse).log10()
    }
}

#[test]
fn transfer_syntax_uids_match_dicom() {
    assert_eq!(J2K_LOSSLESS, "1.2.840.10008.1.2.4.90");
    assert_eq!(J2K_LOSSY, "1.2.840.10008.1.2.4.91");
}

#[test]
fn lossless_round_trip_various_dimensions_and_depths() {
    // 1x1 8-bit unsigned
    {
        let info = make_info(1, 1, 8, 8, 1, false);
        let orig = vec![173i32];
        let raw = samples_to_le_bytes(&orig, 8);
        let cs = encode_j2k_lossless(&info, &raw).unwrap();
        let dec = decode_j2k(&cs).unwrap();
        assert_eq!(
            (
                dec.width,
                dec.height,
                dec.components,
                dec.bits_stored,
                dec.signed
            ),
            (1, 1, 1, 8, false)
        );
        assert_eq!(dec.samples, orig);
    }

    // 7x5 odd dimensions 8-bit unsigned
    {
        let info = make_info(5, 7, 8, 8, 1, false);
        let orig: Vec<i32> = (0..35).map(|i| (i * 19 + 3) % 256).collect();
        let raw = samples_to_le_bytes(&orig, 8);
        let cs = encode_j2k_lossless(&info, &raw).unwrap();
        let dec = decode_j2k(&cs).unwrap();
        assert_eq!(dec.samples, orig);
    }

    // 64x64 8-bit unsigned
    {
        let info = make_info(64, 64, 8, 8, 1, false);
        let orig = smooth_ct_phantom(64, 64, 255);
        let raw = samples_to_le_bytes(&orig, 8);
        let cs = encode_j2k_lossless(&info, &raw).unwrap();
        let dec = decode_j2k(&cs).unwrap();
        assert_eq!(dec.samples, orig);
    }

    // 256x256 8-bit grayscale
    {
        let info = make_info(256, 256, 8, 8, 1, false);
        let orig = smooth_ct_phantom(256, 256, 255);
        let raw = samples_to_le_bytes(&orig, 8);
        let cs = encode_j2k_lossless(&info, &raw).unwrap();
        let dec = decode_j2k(&cs).unwrap();
        assert_eq!(dec.samples, orig);
        assert!(
            cs.len() < raw.len(),
            "lossless should compress smooth 8-bit phantom"
        );
    }

    // 256x256 12-bit unsigned CT
    {
        let info = make_info(256, 256, 16, 12, 1, false);
        let orig = smooth_ct_phantom(256, 256, 4095);
        let raw = samples_to_le_bytes(&orig, 16);
        let cs = encode_j2k_lossless(&info, &raw).unwrap();
        let dec = decode_j2k(&cs).unwrap();
        assert_eq!(dec.bits_stored, 12);
        assert!(!dec.signed);
        assert_eq!(dec.samples, orig);
    }

    // 128x128 16-bit signed (full range including negative values)
    {
        let info = make_info(128, 128, 16, 16, 1, true);
        let orig: Vec<i32> = (0..(128 * 128))
            .map(|i| {
                let x = i % 128;
                let y = i / 128;
                ((x - 64) * 400 + (y - 64) * 100).clamp(-32768, 32767)
            })
            .collect();
        let raw = samples_to_le_bytes(&orig, 16);
        let cs = encode_j2k_lossless(&info, &raw).unwrap();
        let dec = decode_j2k(&cs).unwrap();
        assert_eq!(dec.bits_stored, 16);
        assert!(dec.signed);
        assert_eq!(dec.samples, orig);
    }

    // 128x128 16-bit unsigned (full 0..=65535 range)
    {
        let info = make_info(128, 128, 16, 16, 1, false);
        let orig = smooth_ct_phantom(128, 128, 65535);
        let mut raw = Vec::with_capacity(orig.len() * 2);
        for &v in &orig {
            raw.extend_from_slice(&(v as u16).to_le_bytes());
        }
        let cs = encode_j2k_lossless(&info, &raw).unwrap();
        let dec = decode_j2k(&cs).unwrap();
        assert_eq!(dec.bits_stored, 16);
        assert!(!dec.signed);
        assert_eq!(dec.samples, orig);
    }

    // 128x128 8-bit 3-component RGB (exercises RCT)
    {
        let info = make_info(128, 128, 8, 8, 3, false);
        let mut orig = Vec::with_capacity(128 * 128 * 3);
        for y in 0..128i32 {
            for x in 0..128i32 {
                orig.push((x * 2).min(255));
                orig.push((y * 2).min(255));
                orig.push(((x + y) % 256).abs());
            }
        }
        let raw = samples_to_le_bytes(&orig, 8);
        let cs = encode_j2k_lossless(&info, &raw).unwrap();
        let dec = decode_j2k(&cs).unwrap();
        assert_eq!(dec.components, 3);
        assert_eq!(dec.samples, orig);
    }
}

#[test]
fn lossy_compression_ratio_and_psnr_on_ct_phantom() {
    let info = make_info(256, 256, 16, 12, 1, false);
    let orig = smooth_ct_phantom(256, 256, 4095);
    let raw = samples_to_le_bytes(&orig, 16);

    let cs_hi = encode_j2k_lossy(&info, &raw, J2kLossyOptions { qstep: 0.01 }).unwrap();
    let dec_hi = decode_j2k(&cs_hi).unwrap();
    let psnr_hi = compute_psnr(&orig, &dec_hi.samples, 4095.0);
    let ratio_hi = raw.len() as f64 / cs_hi.len() as f64;

    let cs_mid = encode_j2k_lossy(&info, &raw, J2kLossyOptions::default()).unwrap();
    let dec_mid = decode_j2k(&cs_mid).unwrap();
    let psnr_mid = compute_psnr(&orig, &dec_mid.samples, 4095.0);
    let ratio_mid = raw.len() as f64 / cs_mid.len() as f64;

    eprintln!(
        "J2K lossy 12-bit 256x256 CT phantom: qstep=0.01 -> ratio={ratio_hi:.2}:1 PSNR={psnr_hi:.2} dB; \
         qstep=0.02 -> ratio={ratio_mid:.2}:1 PSNR={psnr_mid:.2} dB"
    );

    assert!(
        ratio_mid >= 10.0,
        "expected >= 10:1 compression ratio at default qstep=0.02, got {ratio_mid:.2}:1 ({} bytes vs {} raw)",
        cs_mid.len(),
        raw.len()
    );
    assert!(
        psnr_mid >= 38.0,
        "expected PSNR >= 38 dB at default qstep=0.02, got {psnr_mid:.2} dB"
    );
    assert!(
        psnr_hi > psnr_mid && cs_hi.len() > cs_mid.len(),
        "smaller qstep should yield higher PSNR and larger codestream"
    );
}

#[test]
fn lossy_rgb_round_trip_quality() {
    let info = make_info(128, 128, 8, 8, 3, false);
    let mut orig = Vec::with_capacity(128 * 128 * 3);
    for y in 0..128 {
        for x in 0..128 {
            let r = (128.0 + 100.0 * (x as f64 * 0.06).sin()).round() as i32;
            let g = (128.0 + 100.0 * (y as f64 * 0.06).cos()).round() as i32;
            let b = (128.0 + 80.0 * ((x + y) as f64 * 0.04).sin()).round() as i32;
            orig.push(r.clamp(0, 255));
            orig.push(g.clamp(0, 255));
            orig.push(b.clamp(0, 255));
        }
    }
    let raw = samples_to_le_bytes(&orig, 8);
    let cs = encode_j2k_lossy(&info, &raw, J2kLossyOptions::default()).unwrap();
    let dec = decode_j2k(&cs).unwrap();
    let psnr = compute_psnr(&orig, &dec.samples, 255.0);
    let ratio = raw.len() as f64 / cs.len() as f64;
    eprintln!("J2K lossy 8-bit 128x128 RGB: ratio={ratio:.2}:1 PSNR={psnr:.2} dB");
    assert!(psnr >= 35.0, "expected RGB PSNR >= 35 dB, got {psnr:.2} dB");
    assert!(ratio >= 5.0, "expected RGB ratio >= 5:1, got {ratio:.2}:1");
}

fn pillow_openjpeg_available() -> bool {
    Command::new("python3")
        .args([
            "-c",
            "import PIL.features, sys; sys.exit(0 if PIL.features.check('jpg_2000') else 1)",
        ])
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

fn decode_with_pillow(codestream: &[u8]) -> (u32, u32, String, Vec<u8>) {
    let script = r#"
import io, sys, struct
from PIL import Image
data = sys.stdin.buffer.read()
img = Image.open(io.BytesIO(data))
img.load()
raw = img.tobytes()
mode_bytes = img.mode.encode('ascii')
sys.stdout.buffer.write(struct.pack('<III', img.width, img.height, len(mode_bytes)))
sys.stdout.buffer.write(mode_bytes)
sys.stdout.buffer.write(raw)
"#;
    let mut child = Command::new("python3")
        .args(["-c", script])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn python3");
    child
        .stdin
        .as_mut()
        .unwrap()
        .write_all(codestream)
        .expect("write codestream to python3");
    let output = child.wait_with_output().expect("wait python3");
    assert!(
        output.status.success(),
        "Pillow/OpenJPEG failed to decode codestream: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let out = output.stdout;
    let w = u32::from_le_bytes(out[0..4].try_into().unwrap());
    let h = u32::from_le_bytes(out[4..8].try_into().unwrap());
    let mode_len = u32::from_le_bytes(out[8..12].try_into().unwrap()) as usize;
    let mode = String::from_utf8(out[12..12 + mode_len].to_vec()).unwrap();
    let pixels = out[12 + mode_len..].to_vec();
    (w, h, mode, pixels)
}

fn encode_with_pillow_lossless(w: u32, h: u32, mode: &str, raw_pixels: &[u8]) -> Vec<u8> {
    let script = format!(
        r#"
import io, sys
from PIL import Image
raw = sys.stdin.buffer.read()
img = Image.frombytes({mode:?}, ({w}, {h}), raw)
buf = io.BytesIO()
img.save(buf, format='JPEG2000', irreversible=False, quality_mode='rates', quality_layers=[1])
# Extract raw J2K codestream if wrapped in JP2 box
data = buf.getvalue()
idx = data.find(b'\xff\x4f\xff\x51')
assert idx >= 0, 'no SOC+SIZ found'
sys.stdout.buffer.write(data[idx:])
"#
    );
    let mut child = Command::new("python3")
        .args(["-c", &script])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn python3");
    child
        .stdin
        .as_mut()
        .unwrap()
        .write_all(raw_pixels)
        .expect("write raw pixels");
    let output = child.wait_with_output().expect("wait python3");
    assert!(
        output.status.success(),
        "Pillow/OpenJPEG failed to encode: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

#[test]
fn openjpeg_pillow_interop_lossless_and_lossy() {
    if !pillow_openjpeg_available() {
        eprintln!("Pillow OpenJPEG not available; skipping external interop test");
        return;
    }

    // 1. Our lossless .90 (8-bit 7x5 odd) -> Pillow/OpenJPEG
    {
        let info = make_info(5, 7, 8, 8, 1, false);
        let raw: Vec<u8> = (0..35).map(|i| ((i * 23 + 11) % 256) as u8).collect();
        let cs = encode_j2k_lossless(&info, &raw).unwrap();
        let (w, h, mode, px) = decode_with_pillow(&cs);
        assert_eq!((w, h, mode.as_str()), (7, 5, "L"));
        assert_eq!(px, raw, "OpenJPEG mismatch on 7x5 lossless 8-bit");
    }

    // 2. Our lossless .90 (8-bit 256x256 grayscale, multi-codeblock tag trees) -> Pillow/OpenJPEG
    {
        let info = make_info(256, 256, 8, 8, 1, false);
        let orig = smooth_ct_phantom(256, 256, 255);
        let raw = samples_to_le_bytes(&orig, 8);
        let cs = encode_j2k_lossless(&info, &raw).unwrap();
        let (w, h, mode, px) = decode_with_pillow(&cs);
        assert_eq!((w, h, mode.as_str()), (256, 256, "L"));
        assert_eq!(px, raw, "OpenJPEG mismatch on 256x256 lossless 8-bit");
    }

    // 3. Our lossless .90 (16-bit unsigned 64x64 grayscale) -> Pillow/OpenJPEG
    {
        let info = make_info(64, 64, 16, 16, 1, false);
        let orig = smooth_ct_phantom(64, 64, 65535);
        let mut raw = Vec::with_capacity(orig.len() * 2);
        for &v in &orig {
            raw.extend_from_slice(&(v as u16).to_le_bytes());
        }
        let cs = encode_j2k_lossless(&info, &raw).unwrap();
        let (w, h, mode, px) = decode_with_pillow(&cs);
        assert_eq!((w, h, mode.as_str()), (64, 64, "I;16"));
        assert_eq!(px, raw, "OpenJPEG mismatch on 64x64 lossless 16-bit");
    }

    // 4. Our lossless .90 (8-bit 64x64 RGB with RCT) -> Pillow/OpenJPEG
    {
        let info = make_info(64, 64, 8, 8, 3, false);
        let mut raw = Vec::with_capacity(64 * 64 * 3);
        for y in 0..64u8 {
            for x in 0..64u8 {
                raw.push(x.wrapping_mul(4));
                raw.push(y.wrapping_mul(4));
                raw.push(x.wrapping_add(y).wrapping_mul(2));
            }
        }
        let cs = encode_j2k_lossless(&info, &raw).unwrap();
        let (w, h, mode, px) = decode_with_pillow(&cs);
        assert_eq!((w, h, mode.as_str()), (64, 64, "RGB"));
        assert_eq!(px, raw, "OpenJPEG mismatch on 64x64 lossless RGB");
    }

    // 5. Our lossy .91 (8-bit 128x128 grayscale) -> Pillow/OpenJPEG
    {
        let info = make_info(128, 128, 8, 8, 1, false);
        let orig = smooth_ct_phantom(128, 128, 255);
        let raw = samples_to_le_bytes(&orig, 8);
        let cs = encode_j2k_lossy(&info, &raw, J2kLossyOptions::default()).unwrap();
        let our_dec = decode_j2k(&cs).unwrap();
        let (w, h, mode, px) = decode_with_pillow(&cs);
        assert_eq!((w, h, mode.as_str()), (128, 128, "L"));
        let opj_samples: Vec<i32> = px.iter().map(|&v| i32::from(v)).collect();
        let psnr_vs_orig = compute_psnr(&orig, &opj_samples, 255.0);
        let max_diff_vs_ours = our_dec
            .samples
            .iter()
            .zip(opj_samples.iter())
            .map(|(a, b)| (a - b).abs())
            .max()
            .unwrap();
        eprintln!(
            "OpenJPEG decode of our lossy .91 grayscale: PSNR={psnr_vs_orig:.2} dB, max_diff_vs_our_decoder={max_diff_vs_ours}"
        );
        assert!(
            psnr_vs_orig >= 36.0,
            "OpenJPEG lossy PSNR too low: {psnr_vs_orig:.2}"
        );
        assert!(
            max_diff_vs_ours <= 2,
            "our decoder and OpenJPEG diverged on lossy .91 by {max_diff_vs_ours}"
        );
    }

    // 6. Our lossy .91 (8-bit 64x64 RGB with ICT) -> Pillow/OpenJPEG
    {
        let info = make_info(64, 64, 8, 8, 3, false);
        let mut raw = Vec::with_capacity(64 * 64 * 3);
        for y in 0..64 {
            for x in 0..64 {
                raw.push(((x * 4) % 256) as u8);
                raw.push(((y * 4) % 256) as u8);
                raw.push((((x + y) * 2) % 256) as u8);
            }
        }
        let orig: Vec<i32> = raw.iter().map(|&v| i32::from(v)).collect();
        let cs = encode_j2k_lossy(&info, &raw, J2kLossyOptions::default()).unwrap();
        let our_dec = decode_j2k(&cs).unwrap();
        let (w, h, mode, px) = decode_with_pillow(&cs);
        assert_eq!((w, h, mode.as_str()), (64, 64, "RGB"));
        let opj_samples: Vec<i32> = px.iter().map(|&v| i32::from(v)).collect();
        let psnr_vs_orig = compute_psnr(&orig, &opj_samples, 255.0);
        let max_diff_vs_ours = our_dec
            .samples
            .iter()
            .zip(opj_samples.iter())
            .map(|(a, b)| (a - b).abs())
            .max()
            .unwrap();
        eprintln!(
            "OpenJPEG decode of our lossy .91 RGB: PSNR={psnr_vs_orig:.2} dB, max_diff_vs_our_decoder={max_diff_vs_ours}"
        );
        assert!(
            psnr_vs_orig >= 34.0,
            "OpenJPEG lossy RGB PSNR too low: {psnr_vs_orig:.2}"
        );
        assert!(
            max_diff_vs_ours <= 2,
            "our decoder and OpenJPEG diverged on lossy .91 RGB by {max_diff_vs_ours}"
        );
    }

    // 7. Reverse direction: Pillow/OpenJPEG lossless -> our decode_j2k
    {
        let orig = smooth_ct_phantom(64, 64, 255);
        let raw = samples_to_le_bytes(&orig, 8);
        let opj_cs = encode_with_pillow_lossless(64, 64, "L", &raw);
        let dec = decode_j2k(&opj_cs).unwrap();
        assert_eq!((dec.width, dec.height, dec.components), (64, 64, 1));
        assert_eq!(
            dec.samples, orig,
            "our decoder mismatch on OpenJPEG lossless codestream"
        );
    }
}
