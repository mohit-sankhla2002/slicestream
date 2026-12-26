//! JPEG Baseline 8-bit encoding and JPEG decoding (via `jpeg-encoder` / `jpeg-decoder`).

use jpeg_decoder::{Decoder, PixelFormat};
use jpeg_encoder::{ColorType, Encoder};

use crate::CodecError;
use crate::samples::MAX_PIXELS;

/// Transfer syntax UID for JPEG Baseline (Process 1).
pub const JPEG_BASELINE: &str = "1.2.840.10008.1.2.4.50";

/// Decoded 8-bit JPEG image.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedJpeg {
    pub width: u16,
    pub height: u16,
    pub samples_per_pixel: u16,
    pub pixels: Vec<u8>,
}

/// Internal decoded JPEG representation preserving 16-bit lossless/extended luminance.
pub(crate) enum DecodedJpegRaw {
    Gray8(Vec<u8>),
    Gray16(Vec<u16>),
    Rgb8(Vec<u8>),
}

/// Encode 8-bit grayscale (`rgb = false`) or RGB (`rgb = true`) pixels as JPEG Baseline.
pub fn encode_jpeg_8bit(
    width: u16,
    height: u16,
    rgb: bool,
    pixels: &[u8],
    quality: u8,
) -> Result<Vec<u8>, CodecError> {
    if width == 0 || height == 0 {
        return Err(CodecError::Encode("empty JPEG dimensions".into()));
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

    let mut buf = Vec::with_capacity((expected / 8).max(4096));
    let encoder = Encoder::new(&mut buf, quality.clamp(1, 100));
    let color = if rgb { ColorType::Rgb } else { ColorType::Luma };
    encoder
        .encode(pixels, width, height, color)
        .map_err(|e| CodecError::Encode(format!("jpeg encode: {e}")))?;
    Ok(buf)
}

/// Decode a JPEG codestream (8-bit grayscale or 24-bit RGB).
pub fn decode_jpeg(bytes: &[u8]) -> Result<DecodedJpeg, CodecError> {
    let (width, height, raw) = decode_jpeg_raw(bytes)?;
    match raw {
        DecodedJpegRaw::Gray8(pixels) => Ok(DecodedJpeg {
            width,
            height,
            samples_per_pixel: 1,
            pixels,
        }),
        DecodedJpegRaw::Rgb8(pixels) => Ok(DecodedJpeg {
            width,
            height,
            samples_per_pixel: 3,
            pixels,
        }),
        DecodedJpegRaw::Gray16(_) => Err(CodecError::BadFrame(
            "16-bit JPEG cannot be returned as 8-bit DecodedJpeg".into(),
        )),
    }
}

/// Decode a JPEG codestream into 8-bit gray, 16-bit gray, or 8-bit RGB.
pub(crate) fn decode_jpeg_raw(bytes: &[u8]) -> Result<(u16, u16, DecodedJpegRaw), CodecError> {
    if bytes.is_empty() {
        return Err(CodecError::BadFrame("empty JPEG payload".into()));
    }
    let mut decoder = Decoder::new(bytes);
    decoder.set_max_decoding_buffer_size((MAX_PIXELS as usize).saturating_mul(4));
    let pixels = decoder
        .decode()
        .map_err(|e| CodecError::BadFrame(format!("jpeg decode: {e}")))?;
    let info = decoder
        .info()
        .ok_or_else(|| CodecError::BadFrame("missing JPEG frame info".into()))?;
    if info.width == 0 || info.height == 0 {
        return Err(CodecError::BadFrame("empty JPEG dimensions".into()));
    }
    let pixel_count = usize::from(info.width) * usize::from(info.height);

    match info.pixel_format {
        PixelFormat::L8 => {
            if pixels.len() != pixel_count {
                return Err(CodecError::BadFrame(
                    "unexpected L8 JPEG buffer size".into(),
                ));
            }
            Ok((info.width, info.height, DecodedJpegRaw::Gray8(pixels)))
        }
        PixelFormat::RGB24 => {
            if pixels.len() != pixel_count * 3 {
                return Err(CodecError::BadFrame(
                    "unexpected RGB24 JPEG buffer size".into(),
                ));
            }
            Ok((info.width, info.height, DecodedJpegRaw::Rgb8(pixels)))
        }
        PixelFormat::L16 => {
            if pixels.len() != pixel_count * 2 {
                return Err(CodecError::BadFrame(
                    "unexpected L16 JPEG buffer size".into(),
                ));
            }
            let samples = pixels
                .as_chunks::<2>()
                .0
                .iter()
                .map(|c| u16::from_ne_bytes([c[0], c[1]]))
                .collect();
            Ok((info.width, info.height, DecodedJpegRaw::Gray16(samples)))
        }
        PixelFormat::CMYK32 => Err(CodecError::BadFrame(
            "CMYK32 JPEG pixel format is not supported".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_grayscale_jpeg() {
        let (w, h) = (32u16, 24u16);
        let pixels: Vec<u8> = (0..usize::from(w) * usize::from(h))
            .map(|i| ((i * 7) % 256) as u8)
            .collect();
        let encoded = encode_jpeg_8bit(w, h, false, &pixels, 95).unwrap();
        assert!(encoded.starts_with(&[0xFF, 0xD8]));

        let decoded = decode_jpeg(&encoded).unwrap();
        assert_eq!(decoded.width, w);
        assert_eq!(decoded.height, h);
        assert_eq!(decoded.samples_per_pixel, 1);
        assert_eq!(decoded.pixels.len(), pixels.len());

        let mae: f64 = decoded
            .pixels
            .iter()
            .zip(&pixels)
            .map(|(&a, &b)| (f64::from(a) - f64::from(b)).abs())
            .sum::<f64>()
            / pixels.len() as f64;
        assert!(mae < 5.0, "grayscale MAE too large: {mae}");
    }

    #[test]
    fn roundtrip_rgb_jpeg() {
        let (w, h) = (32u16, 32u16);
        let mut pixels = Vec::with_capacity(usize::from(w) * usize::from(h) * 3);
        for y in 0..h {
            for x in 0..w {
                pixels.push((x * 8) as u8);
                pixels.push((y * 8) as u8);
                pixels.push((((x + y) * 4) % 256) as u8);
            }
        }
        let encoded = encode_jpeg_8bit(w, h, true, &pixels, 92).unwrap();
        let decoded = decode_jpeg(&encoded).unwrap();
        assert_eq!(decoded.width, w);
        assert_eq!(decoded.height, h);
        assert_eq!(decoded.samples_per_pixel, 3);
        assert_eq!(decoded.pixels.len(), pixels.len());

        let mae: f64 = decoded
            .pixels
            .iter()
            .zip(&pixels)
            .map(|(&a, &b)| (f64::from(a) - f64::from(b)).abs())
            .sum::<f64>()
            / pixels.len() as f64;
        assert!(mae < 5.0, "RGB MAE too large: {mae}");
    }

    #[test]
    fn invalid_inputs_return_errors() {
        assert!(matches!(
            encode_jpeg_8bit(0, 8, false, &[], 85),
            Err(CodecError::Encode(_))
        ));
        assert!(matches!(
            encode_jpeg_8bit(4, 4, true, &[0u8; 16], 85),
            Err(CodecError::BadFrame(_))
        ));
        assert!(matches!(
            decode_jpeg(&[0x00, 0x01, 0x02]),
            Err(CodecError::BadFrame(_))
        ));
    }
}
