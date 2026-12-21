//! Pure-Rust ITU-T T.81 JPEG Lossless (Process 14 & Selection Value 1) encoder and decoder.

use slicestream_core::FrameInfo;

use crate::CodecError;
use crate::samples::MAX_PIXELS;

/// Transfer syntax UID for DICOM JPEG Lossless, Non-Hierarchical (Process 14).
pub const JPEG_LOSSLESS_P14: &str = "1.2.840.10008.1.2.4.57";
/// Transfer syntax UID for DICOM JPEG Lossless, Non-Hierarchical, First-Order
/// Prediction (Process 14, Selection Value 1).
pub const JPEG_LOSSLESS_SV1: &str = "1.2.840.10008.1.2.4.70";

const BIG_ENDIAN_TS: &str = "1.2.840.10008.1.2.2";

const MARKER_SOI: u8 = 0xD8;
const MARKER_EOI: u8 = 0xD9;
const MARKER_SOF3: u8 = 0xC3;
const MARKER_DHT: u8 = 0xC4;
const MARKER_SOS: u8 = 0xDA;
const MARKER_DRI: u8 = 0xDD;
const MARKER_RST0: u8 = 0xD0;
const MARKER_RST7: u8 = 0xD7;

/// Maximum number of lossless difference categories (`0..=16`).
const NUM_CATEGORIES: usize = 17;

/// Decoded JPEG Lossless frame with native little-endian interleaved pixel bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedJpegLossless {
    pub width: u16,
    pub height: u16,
    pub precision: u8,
    pub samples_per_pixel: u16,
    /// Interleaved pixel bytes: 1 byte/sample when `precision <= 8`,
    /// or 2 bytes/sample (little-endian) when `precision >= 9`.
    pub pixels: Vec<u8>,
}

/// Encode raw uncompressed pixel data as an ITU-T T.81 JPEG Lossless
/// (Process 14, Selection Value 1) codestream.
pub fn encode_jpeg_lossless_sv1(
    info: &FrameInfo,
    raw_pixels: &[u8],
) -> Result<Vec<u8>, CodecError> {
    encode_jpeg_lossless(info, raw_pixels, 1)
}

/// Encode raw uncompressed pixel data as an ITU-T T.81 JPEG Lossless
/// (Process 14) codestream using the specified `predictor` (`1..=7`).
///
/// Predictors (ITU-T T.81 Table H.1):
/// - `1`: `Ra` (SV1 default)
/// - `2`: `Rb`
/// - `3`: `Rc`
/// - `4`: `Ra + Rb - Rc`
/// - `5`: `Ra + ((Rb - Rc) >> 1)`
/// - `6`: `Rb + ((Ra - Rc) >> 1)`
/// - `7`: `(Ra + Rb) >> 1`
pub fn encode_jpeg_lossless(
    info: &FrameInfo,
    raw_pixels: &[u8],
    predictor: u8,
) -> Result<Vec<u8>, CodecError> {
    if !(1..=7).contains(&predictor) {
        return Err(CodecError::Encode(format!(
            "unsupported JPEG Lossless predictor {predictor} (expected 1..=7)"
        )));
    }

    let width = info.columns;
    let height = info.rows;
    if width == 0 || height == 0 {
        return Err(CodecError::Encode("empty JPEG Lossless dimensions".into()));
    }
    let pixel_count = u64::from(width) * u64::from(height);
    if pixel_count > MAX_PIXELS {
        return Err(CodecError::Encode(format!(
            "{width} x {height} exceeds {MAX_PIXELS} pixels"
        )));
    }

    let spp = info.samples_per_pixel;
    if spp != 1 && spp != 3 {
        return Err(CodecError::NotEligible(format!(
            "JPEG Lossless supports 1 or 3 samples per pixel, got {spp}"
        )));
    }

    if info.pixel_representation > 1 {
        return Err(CodecError::BadFrame(format!(
            "invalid pixel_representation {}",
            info.pixel_representation
        )));
    }

    let precision = resolve_precision(info)?;
    let expected_len = info.native_frame_len();
    if raw_pixels.len() != expected_len {
        return Err(CodecError::BadFrame(format!(
            "expected {expected_len} raw pixel bytes for {width}x{height} spp={spp} ba={}, got {}",
            info.bits_allocated,
            raw_pixels.len()
        )));
    }

    let samples = unpack_samples(info, raw_pixels, precision);
    let nc = usize::from(spp);
    let w = usize::from(width);
    let h = usize::from(height);
    let init_pred = 1i32 << (precision - 1);

    // Pass 1: gather per-component category frequencies.
    let mut freqs = vec![[0u64; NUM_CATEGORIES]; nc];
    for y in 0..h {
        let row_off = y * w * nc;
        let prev_row_off = y.saturating_sub(1) * w * nc;
        for x in 0..w {
            for (c, comp_freqs) in freqs.iter_mut().enumerate() {
                let sample = samples[row_off + x * nc + c];
                let px = compute_predictor(
                    &samples,
                    row_off,
                    prev_row_off,
                    x,
                    y,
                    c,
                    nc,
                    predictor,
                    init_pred,
                );
                let diff = i32::from((i32::from(sample) - px) as i16);
                let (ssss, _, _) = encode_diff(diff);
                comp_freqs[usize::from(ssss)] += 1;
            }
        }
    }

    // Build canonical length-limited Huffman tables (one per component).
    let tables: Vec<HuffmanTable> = freqs.iter().map(HuffmanTable::from_frequencies).collect();

    // Estimate output size and emit ITU-T T.81 markers.
    let mut out = Vec::with_capacity(raw_pixels.len() / 2 + 128);
    write_marker(&mut out, MARKER_SOI);
    write_sof3(&mut out, precision, height, width, spp as u8);
    write_dht(&mut out, &tables);
    write_sos(&mut out, spp as u8, predictor);

    // Pass 2: entropy-code the scan.
    let mut writer = BitWriter::new(&mut out);
    for y in 0..h {
        let row_off = y * w * nc;
        let prev_row_off = y.saturating_sub(1) * w * nc;
        for x in 0..w {
            for (c, table) in tables.iter().enumerate() {
                let sample = samples[row_off + x * nc + c];
                let px = compute_predictor(
                    &samples,
                    row_off,
                    prev_row_off,
                    x,
                    y,
                    c,
                    nc,
                    predictor,
                    init_pred,
                );
                let diff = i32::from((i32::from(sample) - px) as i16);
                let (ssss, extra_bits, extra_len) = encode_diff(diff);
                let (code, code_len) = table.codes[usize::from(ssss)];
                writer.write_bits(code, code_len);
                if extra_len > 0 {
                    writer.write_bits(extra_bits, extra_len);
                }
            }
        }
    }
    writer.flush();
    write_marker(&mut out, MARKER_EOI);

    Ok(out)
}

/// Decode an ITU-T T.81 JPEG Lossless (Process 14 / SOF3) codestream into native
/// little-endian interleaved pixel bytes.
pub fn decode_jpeg_lossless(codestream: &[u8]) -> Result<DecodedJpegLossless, CodecError> {
    if codestream.len() < 4 || codestream[0] != 0xFF || codestream[1] != MARKER_SOI {
        return Err(CodecError::BadFrame(
            "missing SOI marker in JPEG Lossless codestream".into(),
        ));
    }

    let mut pos = 2usize;
    let mut frame: Option<Sof3Frame> = None;
    let mut huff_tables: [Option<HuffmanDecoder>; 4] = [None, None, None, None];
    let mut restart_interval: u16 = 0;
    let mut planes: Vec<Vec<u16>> = Vec::new();
    let mut decoded_components: Vec<bool> = Vec::new();

    while pos < codestream.len() {
        let marker = match next_marker(codestream, &mut pos)? {
            Some(m) => m,
            None => break,
        };

        match marker {
            MARKER_EOI => break,
            MARKER_SOI => {
                return Err(CodecError::BadFrame(
                    "unexpected duplicate SOI marker".into(),
                ));
            }
            MARKER_SOF3 => {
                let payload = read_segment_payload(codestream, &mut pos)?;
                let sof = parse_sof3(payload)?;
                let pixel_count = usize::from(sof.width) * usize::from(sof.height);
                planes = vec![vec![0u16; pixel_count]; sof.components.len()];
                decoded_components = vec![false; sof.components.len()];
                frame = Some(sof);
            }
            MARKER_DHT => {
                let payload = read_segment_payload(codestream, &mut pos)?;
                parse_dht(payload, &mut huff_tables)?;
            }
            MARKER_DRI => {
                let payload = read_segment_payload(codestream, &mut pos)?;
                if payload.len() != 2 {
                    return Err(CodecError::BadFrame("invalid DRI segment length".into()));
                }
                restart_interval = u16::from_be_bytes([payload[0], payload[1]]);
            }
            MARKER_SOS => {
                let sof = frame.as_ref().ok_or_else(|| {
                    CodecError::BadFrame("SOS marker before SOF3 in JPEG Lossless".into())
                })?;
                let payload = read_segment_payload(codestream, &mut pos)?;
                let sos = parse_sos(payload, sof)?;
                pos = decode_scan(
                    codestream,
                    pos,
                    sof,
                    &sos,
                    &huff_tables,
                    restart_interval,
                    &mut planes,
                )?;
                for &(comp_idx, _) in &sos.selectors {
                    decoded_components[comp_idx] = true;
                }
            }
            // Standalone markers with no payload length.
            0x01 | MARKER_RST0..=MARKER_RST7 => {}
            // Other SOF markers are not lossless Process 14.
            0xC0..=0xC2 | 0xC5..=0xC7 | 0xC9..=0xCB | 0xCD..=0xCF => {
                return Err(CodecError::BadFrame(format!(
                    "unsupported non-lossless JPEG SOF marker 0xFF{marker:02X}"
                )));
            }
            // Skip APPn, COM, DQT, and other length-prefixed markers.
            _ => {
                let _ = read_segment_payload(codestream, &mut pos)?;
            }
        }
    }

    let sof = frame.ok_or_else(|| CodecError::BadFrame("missing SOF3 marker".into()))?;
    if !decoded_components.iter().all(|&d| d) {
        return Err(CodecError::BadFrame(
            "incomplete JPEG Lossless scan data".into(),
        ));
    }

    let nc = sof.components.len();
    let pixel_count = usize::from(sof.width) * usize::from(sof.height);
    let bytes_per_sample = if sof.precision <= 8 { 1 } else { 2 };
    let mut pixels = Vec::with_capacity(pixel_count * nc * bytes_per_sample);

    if bytes_per_sample == 1 {
        for i in 0..pixel_count {
            for plane in &planes {
                pixels.push(plane[i] as u8);
            }
        }
    } else {
        for i in 0..pixel_count {
            for plane in &planes {
                pixels.extend_from_slice(&plane[i].to_le_bytes());
            }
        }
    }

    Ok(DecodedJpegLossless {
        width: sof.width,
        height: sof.height,
        precision: sof.precision,
        samples_per_pixel: nc as u16,
        pixels,
    })
}

fn resolve_precision(info: &FrameInfo) -> Result<u8, CodecError> {
    let raw = if info.bits_stored == 0 {
        info.bits_allocated
    } else {
        info.bits_stored
    };
    match info.bits_allocated {
        8 => {
            if !(2..=8).contains(&raw) {
                return Err(CodecError::BadFrame(format!(
                    "invalid bits_stored {raw} for bits_allocated=8 (expected 2..=8)"
                )));
            }
            Ok(raw as u8)
        }
        16 => {
            if !(9..=16).contains(&raw) {
                return Err(CodecError::BadFrame(format!(
                    "invalid bits_stored {raw} for bits_allocated=16 (expected 9..=16)"
                )));
            }
            Ok(raw as u8)
        }
        other => Err(CodecError::NotEligible(format!(
            "JPEG Lossless supports bits_allocated 8 or 16, got {other}"
        ))),
    }
}

fn unpack_samples(info: &FrameInfo, raw_pixels: &[u8], precision: u8) -> Vec<u16> {
    let mask: u16 = if precision == 16 {
        0xFFFF
    } else {
        (1u16 << precision) - 1
    };

    if info.bits_allocated == 8 {
        raw_pixels.iter().map(|&b| u16::from(b) & mask).collect()
    } else {
        let big_endian = info.transfer_syntax == BIG_ENDIAN_TS;
        raw_pixels
            .as_chunks::<2>()
            .0
            .iter()
            .map(|&chunk| {
                let v = if big_endian {
                    u16::from_be_bytes(chunk)
                } else {
                    u16::from_le_bytes(chunk)
                };
                v & mask
            })
            .collect()
    }
}

/// Compute ITU-T T.81 Table H.1 predictor for an interleaved sample buffer.
#[allow(clippy::too_many_arguments)]
#[inline]
fn compute_predictor(
    samples: &[u16],
    row_off: usize,
    prev_row_off: usize,
    x: usize,
    y: usize,
    c: usize,
    nc: usize,
    predictor: u8,
    init_pred: i32,
) -> i32 {
    if y == 0 {
        if x == 0 {
            init_pred
        } else {
            i32::from(samples[row_off + (x - 1) * nc + c])
        }
    } else if x == 0 {
        i32::from(samples[prev_row_off + c])
    } else {
        let ra = i32::from(samples[row_off + (x - 1) * nc + c]);
        let rb = i32::from(samples[prev_row_off + x * nc + c]);
        let rc = i32::from(samples[prev_row_off + (x - 1) * nc + c]);
        predict_interior(predictor, ra, rb, rc)
    }
}

#[inline]
fn predict_interior(predictor: u8, ra: i32, rb: i32, rc: i32) -> i32 {
    match predictor {
        0 => 0,
        1 => ra,
        2 => rb,
        3 => rc,
        4 => ra + rb - rc,
        5 => ra + ((rb - rc) >> 1),
        6 => rb + ((ra - rc) >> 1),
        7 => (ra + rb) >> 1,
        _ => ra,
    }
}

/// Encode a 16-bit signed difference (`-32768..=32767`) into `(SSSS, extra_bits, extra_len)`.
///
/// Per ITU-T T.81 Table H.2, category `16` represents `-32768` (or `+32768` mod 65536)
/// with `0` additional bits.
#[inline]
fn encode_diff(diff: i32) -> (u8, u32, u8) {
    if diff == 0 {
        return (0, 0, 0);
    }
    if diff == -32768 || diff == 32768 {
        return (16, 0, 0);
    }
    if diff > 0 {
        let mag = diff as u16;
        let ssss = (16 - mag.leading_zeros()) as u8;
        (ssss, u32::from(mag), ssss)
    } else {
        let mag = (-diff) as u16;
        let ssss = (16 - mag.leading_zeros()) as u8;
        let bits = (diff + (1i32 << ssss) - 1) as u32;
        (ssss, bits, ssss)
    }
}

/// Canonical length-limited Huffman table for symbols `0..=16` (ITU-T T.81 Annex K.2).
struct HuffmanTable {
    /// Number of codes of length `1..=16` (`bits[0]` = length 1, `bits[15]` = length 16).
    bits: [u8; 16],
    /// Symbols ordered by increasing code length, then ascending symbol value.
    huffval: Vec<u8>,
    /// Lookup `(code, bit_len)` indexed by symbol `0..=16`.
    codes: [(u32, u8); NUM_CATEGORIES],
}

impl HuffmanTable {
    fn from_frequencies(freqs: &[u64; NUM_CATEGORIES]) -> Self {
        // Reserve symbol `NUM_CATEGORIES` (17) as a dummy code point with frequency 1.
        // Removing it after length-limiting guarantees no real symbol gets an all-1s code.
        const DUMMY: usize = NUM_CATEGORIES;
        let mut active: Vec<(u64, Vec<usize>)> = Vec::with_capacity(NUM_CATEGORIES + 1);
        for (sym, &f) in freqs.iter().enumerate() {
            if f > 0 {
                active.push((f, vec![sym]));
            }
        }
        // Fallback if image is somehow empty (unreachable due to dimension checks).
        if active.is_empty() {
            active.push((1, vec![0]));
        }
        active.push((1, vec![DUMMY]));

        let mut code_size = [0usize; NUM_CATEGORIES + 1];
        while active.len() > 1 {
            // Find two nodes with smallest frequencies.
            let (i1, i2) = two_smallest(&active);
            let (hi, lo) = if i1 > i2 { (i1, i2) } else { (i2, i1) };
            let (f_hi, syms_hi) = active.swap_remove(hi);
            let (f_lo, mut syms_lo) = active.swap_remove(lo);
            syms_lo.extend_from_slice(&syms_hi);
            for &s in &syms_lo {
                code_size[s] += 1;
            }
            active.push((f_lo.saturating_add(f_hi), syms_lo));
        }

        // Count codes per length (up to 32).
        let mut bits = [0i32; 33];
        for &len in &code_size {
            if len > 0 {
                bits[len.min(32)] += 1;
            }
        }

        // ITU-T T.81 Figure K.3: limit maximum code length to 16 while preserving Kraft sum = 1.
        let mut i = 32usize;
        while i > 16 {
            while bits[i] > 0 {
                let mut j = i - 2;
                while bits[j] == 0 {
                    j -= 1;
                }
                bits[i] -= 2;
                bits[i - 1] += 1;
                bits[j + 1] += 2;
                bits[j] -= 1;
            }
            i -= 1;
        }

        // Remove the dummy code point from the longest length so Kraft sum < 1 (no all-1s code).
        while i > 0 && bits[i] == 0 {
            i -= 1;
        }
        bits[i] -= 1;

        let mut out_bits = [0u8; 16];
        for len in 1..=16 {
            out_bits[len - 1] = bits[len] as u8;
        }

        // Sort real symbols by descending frequency (ties broken by ascending symbol).
        let mut real_syms: Vec<u8> = (0..NUM_CATEGORIES)
            .filter(|&s| freqs[s] > 0)
            .map(|s| s as u8)
            .collect();
        if real_syms.is_empty() {
            real_syms.push(0);
        }
        real_syms.sort_by(|&a, &b| {
            freqs[usize::from(b)]
                .cmp(&freqs[usize::from(a)])
                .then(a.cmp(&b))
        });

        // Assign symbols to length buckets and sort ascending within each length.
        let mut huffval = Vec::with_capacity(real_syms.len());
        let mut offset = 0usize;
        for &count in &out_bits {
            let count = usize::from(count);
            if count > 0 {
                let slice = &mut real_syms[offset..offset + count];
                slice.sort_unstable();
                huffval.extend_from_slice(slice);
                offset += count;
            }
        }

        // Generate canonical codes (ITU-T T.81 Figure C.2).
        let mut codes = [(0u32, 0u8); NUM_CATEGORIES];
        let mut code = 0u32;
        let mut idx = 0usize;
        for (len_idx, &count) in out_bits.iter().enumerate() {
            let len = (len_idx + 1) as u8;
            for _ in 0..count {
                let sym = usize::from(huffval[idx]);
                codes[sym] = (code, len);
                code += 1;
                idx += 1;
            }
            code <<= 1;
        }

        Self {
            bits: out_bits,
            huffval,
            codes,
        }
    }
}

fn two_smallest(nodes: &[(u64, Vec<usize>)]) -> (usize, usize) {
    let mut min1 = 0usize;
    let mut min2 = 1usize;
    if nodes[min2].0 < nodes[min1].0 {
        std::mem::swap(&mut min1, &mut min2);
    }
    for (i, node) in nodes.iter().enumerate().skip(2) {
        if node.0 < nodes[min1].0 {
            min2 = min1;
            min1 = i;
        } else if node.0 < nodes[min2].0 {
            min2 = i;
        }
    }
    (min1, min2)
}

/// MSB-first bit writer with ITU-T T.81 `0xFF -> 0xFF 0x00` byte stuffing.
struct BitWriter<'a> {
    out: &'a mut Vec<u8>,
    bit_buf: u64,
    bit_count: u8,
}

impl<'a> BitWriter<'a> {
    fn new(out: &'a mut Vec<u8>) -> Self {
        Self {
            out,
            bit_buf: 0,
            bit_count: 0,
        }
    }

    #[inline]
    fn write_bits(&mut self, value: u32, len: u8) {
        if len == 0 {
            return;
        }
        let mask = (1u64 << len) - 1;
        self.bit_buf = (self.bit_buf << len) | (u64::from(value) & mask);
        self.bit_count += len;
        while self.bit_count >= 8 {
            self.bit_count -= 8;
            let byte = ((self.bit_buf >> self.bit_count) & 0xFF) as u8;
            self.emit_stuffed(byte);
        }
    }

    #[inline]
    fn emit_stuffed(&mut self, byte: u8) {
        self.out.push(byte);
        if byte == 0xFF {
            self.out.push(0x00);
        }
    }

    /// Pad any remaining partial byte with `1`-bits per ITU-T T.81 Section F.1.2.3.
    fn flush(mut self) {
        if self.bit_count > 0 {
            let pad = 8 - self.bit_count;
            let byte = (((self.bit_buf << pad) | ((1u64 << pad) - 1)) & 0xFF) as u8;
            self.emit_stuffed(byte);
        }
    }
}

fn write_marker(out: &mut Vec<u8>, marker: u8) {
    out.push(0xFF);
    out.push(marker);
}

fn write_sof3(out: &mut Vec<u8>, precision: u8, height: u16, width: u16, nf: u8) {
    write_marker(out, MARKER_SOF3);
    let len = 8u16 + 3 * u16::from(nf);
    out.extend_from_slice(&len.to_be_bytes());
    out.push(precision);
    out.extend_from_slice(&height.to_be_bytes());
    out.extend_from_slice(&width.to_be_bytes());
    out.push(nf);
    for i in 0..nf {
        out.push(i + 1); // Component ID (1-based)
        out.push(0x11); // H=1, V=1
        out.push(0); // Tq=0 (unused in lossless)
    }
}

fn write_dht(out: &mut Vec<u8>, tables: &[HuffmanTable]) {
    write_marker(out, MARKER_DHT);
    let payload_len: usize = tables.iter().map(|t| 1 + 16 + t.huffval.len()).sum();
    let len = (2 + payload_len) as u16;
    out.extend_from_slice(&len.to_be_bytes());
    for (idx, table) in tables.iter().enumerate() {
        out.push(idx as u8); // Tc=0 (DC/lossless), Th=idx
        out.extend_from_slice(&table.bits);
        out.extend_from_slice(&table.huffval);
    }
}

fn write_sos(out: &mut Vec<u8>, ns: u8, predictor: u8) {
    write_marker(out, MARKER_SOS);
    let len = 6u16 + 2 * u16::from(ns);
    out.extend_from_slice(&len.to_be_bytes());
    out.push(ns);
    for i in 0..ns {
        out.push(i + 1); // Component selector matching SOF3 Ci
        out.push(i << 4); // Td=i, Ta=0
    }
    out.push(predictor); // Ss = predictor selection value (1..=7)
    out.push(0); // Se = 0
    out.push(0); // Ah=0, Al=0 (point transform = 0)
}

// ============================================================================
// Decoder implementation (ITU-T T.81 Annex H / F)
// ============================================================================

struct Sof3Component {
    id: u8,
}

struct Sof3Frame {
    precision: u8,
    width: u16,
    height: u16,
    components: Vec<Sof3Component>,
}

struct SosHeader {
    /// `(frame_component_index, huffman_table_id)`
    selectors: Vec<(usize, usize)>,
    predictor: u8,
    point_transform: u8,
}

/// Canonical Huffman decoder (ITU-T T.81 Figure F.16) with an 8-bit fast lookup table.
struct HuffmanDecoder {
    /// Fast lookup for codes `<= 8` bits: `Some((symbol, code_len))`.
    fast_lut: [Option<(u8, u8)>; 256],
    /// `maxcode[len]` is the largest canonical code of length `len` (1..=16), or `-1`.
    maxcode: [i32; 17],
    /// `valoffset[len] = valptr[len] - mincode[len]` for direct indexing into `huffval`.
    valoffset: [i32; 17],
    huffval: Vec<u8>,
}

impl HuffmanDecoder {
    fn from_dht(bits: &[u8; 16], huffval: Vec<u8>) -> Result<Self, CodecError> {
        let mut fast_lut = [None; 256];
        let mut maxcode = [-1i32; 17];
        let mut valoffset = [0i32; 17];

        let mut code = 0i32;
        let mut idx = 0usize;
        for len in 1..=16usize {
            let count = usize::from(bits[len - 1]);
            if count > 0 {
                valoffset[len] = (idx as i32) - code;
                if len <= 8 {
                    let shift = 8 - len;
                    for k in 0..count {
                        let sym = huffval[idx + k];
                        let base = ((code + k as i32) as usize) << shift;
                        for entry in &mut fast_lut[base..base + (1 << shift)] {
                            *entry = Some((sym, len as u8));
                        }
                    }
                }
                code += count as i32;
                maxcode[len] = code - 1;
                idx += count;
            }
            if code > (1 << len) {
                return Err(CodecError::BadFrame(
                    "invalid Huffman table in JPEG Lossless DHT (Kraft overflow)".into(),
                ));
            }
            code <<= 1;
        }

        if idx != huffval.len() {
            return Err(CodecError::BadFrame(
                "Huffman table symbol count mismatch".into(),
            ));
        }

        Ok(Self {
            fast_lut,
            maxcode,
            valoffset,
            huffval,
        })
    }

    #[inline]
    fn decode(&self, reader: &mut BitReader<'_>) -> Result<u8, CodecError> {
        reader.refill();
        if reader.bit_count >= 8 {
            let top8 = ((reader.bit_buf >> (reader.bit_count - 8)) & 0xFF) as usize;
            if let Some((sym, len)) = self.fast_lut[top8] {
                reader.bit_count -= len;
                return Ok(sym);
            }
        }

        let mut code = 0i32;
        for len in 1..=16usize {
            let bit = reader.read_bit()?;
            code = (code << 1) | (bit as i32);
            if code <= self.maxcode[len] {
                let idx = (code + self.valoffset[len]) as usize;
                return self.huffval.get(idx).copied().ok_or_else(|| {
                    CodecError::BadFrame("Huffman symbol index out of range".into())
                });
            }
        }
        Err(CodecError::BadFrame(
            "invalid Huffman code in JPEG Lossless scan".into(),
        ))
    }
}

/// MSB-first bit reader with ITU-T T.81 `0xFF 0x00` byte unstuffing.
struct BitReader<'a> {
    data: &'a [u8],
    pos: usize,
    bit_buf: u64,
    bit_count: u8,
    hit_marker: Option<u8>,
}

impl<'a> BitReader<'a> {
    fn new(data: &'a [u8], pos: usize) -> Self {
        Self {
            data,
            pos,
            bit_buf: 0,
            bit_count: 0,
            hit_marker: None,
        }
    }

    #[inline]
    fn refill(&mut self) {
        while self.bit_count <= 56 && self.hit_marker.is_none() && self.pos < self.data.len() {
            let b = self.data[self.pos];
            if b != 0xFF {
                self.pos += 1;
                self.bit_buf = (self.bit_buf << 8) | u64::from(b);
                self.bit_count += 8;
            } else {
                // Peek past 0xFF: 0x00 is a stuffed literal 0xFF; anything else is a marker.
                if self.pos + 1 >= self.data.len() {
                    self.hit_marker = Some(0);
                    break;
                }
                let next = self.data[self.pos + 1];
                if next == 0x00 {
                    self.pos += 2;
                    self.bit_buf = (self.bit_buf << 8) | 0xFF;
                    self.bit_count += 8;
                } else {
                    // Stop right at the 0xFF of the marker; do not consume it.
                    self.hit_marker = Some(next);
                    break;
                }
            }
        }
    }

    #[inline]
    fn read_bit(&mut self) -> Result<u32, CodecError> {
        if self.bit_count == 0 {
            self.refill();
            if self.bit_count == 0 {
                return Err(CodecError::BadFrame(
                    "truncated JPEG Lossless entropy stream".into(),
                ));
            }
        }
        self.bit_count -= 1;
        Ok(((self.bit_buf >> self.bit_count) & 1) as u32)
    }

    #[inline]
    fn read_bits(&mut self, len: u8) -> Result<u32, CodecError> {
        if len == 0 {
            return Ok(0);
        }
        if self.bit_count < len {
            self.refill();
            if self.bit_count < len {
                return Err(CodecError::BadFrame(
                    "truncated JPEG Lossless entropy stream".into(),
                ));
            }
        }
        self.bit_count -= len;
        let mask = (1u64 << len) - 1;
        Ok(((self.bit_buf >> self.bit_count) & mask) as u32)
    }

    /// Consume an expected restart marker `RST0..=RST7` and reset bit buffer.
    fn consume_restart_marker(&mut self, expected_rst: u8) -> Result<(), CodecError> {
        self.bit_buf = 0;
        self.bit_count = 0;
        self.hit_marker = None;

        // Skip any 0xFF fill bytes before the restart marker.
        while self.pos < self.data.len() && self.data[self.pos] == 0xFF {
            self.pos += 1;
            if self.pos >= self.data.len() {
                return Err(CodecError::BadFrame(
                    "truncated restart marker in JPEG Lossless scan".into(),
                ));
            }
            let m = self.data[self.pos];
            if m == 0xFF {
                continue;
            }
            self.pos += 1;
            if m != expected_rst {
                return Err(CodecError::BadFrame(format!(
                    "expected restart marker 0xFF{expected_rst:02X}, got 0xFF{m:02X}"
                )));
            }
            return Ok(());
        }
        Err(CodecError::BadFrame(
            "missing restart marker in JPEG Lossless scan".into(),
        ))
    }

    /// Return the stream position aligned to the next marker after the scan.
    fn finish_position(&self) -> usize {
        // Any unread whole bytes that were buffered without unstuffing?
        // In JPEG, at the end of a scan, remaining bits (< 8) are pad bits.
        // If refill stopped early (before a marker), we might have buffered
        // up to 7 bytes ahead of the actual scan end. However, we only stop
        // decoding once all MCUs are read, so any unread full bytes in bit_buf
        // would only exist if the stream had trailing bytes before the marker.
        // Since we want the marker scanner to find the next 0xFF marker,
        // `self.pos` is already at or before EOI/next marker (except if trailing
        // non-marker bytes exist, which `next_marker` skips if needed).
        self.pos
    }
}

fn next_marker(data: &[u8], pos: &mut usize) -> Result<Option<u8>, CodecError> {
    while *pos < data.len() {
        if data[*pos] != 0xFF {
            *pos += 1;
            continue;
        }
        while *pos < data.len() && data[*pos] == 0xFF {
            *pos += 1;
        }
        if *pos >= data.len() {
            return Ok(None);
        }
        let marker = data[*pos];
        *pos += 1;
        if marker == 0x00 {
            continue;
        }
        return Ok(Some(marker));
    }
    Ok(None)
}

fn read_segment_payload<'a>(data: &'a [u8], pos: &mut usize) -> Result<&'a [u8], CodecError> {
    if *pos + 2 > data.len() {
        return Err(CodecError::BadFrame(
            "truncated JPEG marker segment length".into(),
        ));
    }
    let len = usize::from(u16::from_be_bytes([data[*pos], data[*pos + 1]]));
    if len < 2 || *pos + len > data.len() {
        return Err(CodecError::BadFrame(
            "invalid or truncated JPEG marker segment".into(),
        ));
    }
    let payload = &data[*pos + 2..*pos + len];
    *pos += len;
    Ok(payload)
}

fn parse_sof3(payload: &[u8]) -> Result<Sof3Frame, CodecError> {
    if payload.len() < 6 {
        return Err(CodecError::BadFrame("SOF3 segment too short".into()));
    }
    let precision = payload[0];
    if !(2..=16).contains(&precision) {
        return Err(CodecError::BadFrame(format!(
            "unsupported JPEG Lossless precision {precision}"
        )));
    }
    let height = u16::from_be_bytes([payload[1], payload[2]]);
    let width = u16::from_be_bytes([payload[3], payload[4]]);
    let nf = usize::from(payload[5]);

    if width == 0 || height == 0 {
        return Err(CodecError::BadFrame(
            "empty JPEG Lossless SOF3 dimensions".into(),
        ));
    }
    if u64::from(width) * u64::from(height) > MAX_PIXELS {
        return Err(CodecError::BadFrame(format!(
            "JPEG Lossless {width}x{height} exceeds {MAX_PIXELS} pixels"
        )));
    }
    if nf != 1 && nf != 3 {
        return Err(CodecError::BadFrame(format!(
            "unsupported JPEG Lossless component count {nf}"
        )));
    }
    if payload.len() != 6 + 3 * nf {
        return Err(CodecError::BadFrame(
            "SOF3 component length mismatch".into(),
        ));
    }

    let mut components = Vec::with_capacity(nf);
    for i in 0..nf {
        let base = 6 + 3 * i;
        let id = payload[base];
        let hv = payload[base + 1];
        if hv != 0x11 {
            return Err(CodecError::BadFrame(format!(
                "unsupported subsampling 0x{hv:02X} in JPEG Lossless SOF3"
            )));
        }
        components.push(Sof3Component { id });
    }

    Ok(Sof3Frame {
        precision,
        width,
        height,
        components,
    })
}

fn parse_dht(payload: &[u8], tables: &mut [Option<HuffmanDecoder>; 4]) -> Result<(), CodecError> {
    let mut off = 0usize;
    while off < payload.len() {
        if off + 17 > payload.len() {
            return Err(CodecError::BadFrame("truncated DHT table header".into()));
        }
        let tc_th = payload[off];
        let tc = tc_th >> 4;
        let th = usize::from(tc_th & 0x0F);
        off += 1;

        if tc != 0 || th >= 4 {
            return Err(CodecError::BadFrame(format!(
                "invalid JPEG Lossless DHT class/id Tc={tc} Th={th}"
            )));
        }

        let mut bits = [0u8; 16];
        bits.copy_from_slice(&payload[off..off + 16]);
        off += 16;

        let total: usize = bits.iter().map(|&b| usize::from(b)).sum();
        if off + total > payload.len() {
            return Err(CodecError::BadFrame("truncated DHT symbol list".into()));
        }
        let huffval = payload[off..off + total].to_vec();
        off += total;

        tables[th] = Some(HuffmanDecoder::from_dht(&bits, huffval)?);
    }
    Ok(())
}

fn parse_sos(payload: &[u8], sof: &Sof3Frame) -> Result<SosHeader, CodecError> {
    if payload.is_empty() {
        return Err(CodecError::BadFrame("empty SOS segment".into()));
    }
    let ns = usize::from(payload[0]);
    if ns == 0 || ns > sof.components.len() || payload.len() != 1 + 2 * ns + 3 {
        return Err(CodecError::BadFrame("invalid SOS segment length".into()));
    }

    let mut selectors = Vec::with_capacity(ns);
    for i in 0..ns {
        let cs = payload[1 + 2 * i];
        let td_ta = payload[2 + 2 * i];
        let td = usize::from(td_ta >> 4);
        if td >= 4 {
            return Err(CodecError::BadFrame(format!(
                "invalid Huffman table selector Td={td} in SOS"
            )));
        }
        let comp_idx = sof
            .components
            .iter()
            .position(|c| c.id == cs)
            .ok_or_else(|| CodecError::BadFrame(format!("unknown SOS component id {cs}")))?;
        selectors.push((comp_idx, td));
    }

    let ss = payload[1 + 2 * ns];
    let al = payload[3 + 2 * ns] & 0x0F;
    if ss > 7 {
        return Err(CodecError::BadFrame(format!(
            "invalid JPEG Lossless predictor Ss={ss}"
        )));
    }
    if al >= sof.precision {
        return Err(CodecError::BadFrame(format!(
            "invalid JPEG Lossless point transform Al={al} for precision {}",
            sof.precision
        )));
    }

    Ok(SosHeader {
        selectors,
        predictor: ss,
        point_transform: al,
    })
}

fn decode_scan(
    codestream: &[u8],
    start_pos: usize,
    sof: &Sof3Frame,
    sos: &SosHeader,
    tables: &[Option<HuffmanDecoder>; 4],
    restart_interval: u16,
    planes: &mut [Vec<u16>],
) -> Result<usize, CodecError> {
    let w = usize::from(sof.width);
    let h = usize::from(sof.height);
    let pt = sos.point_transform;
    let init_pred = 1i32 << (sof.precision - pt - 1);
    let pred_sel = sos.predictor;

    let mut comp_tables = Vec::with_capacity(sos.selectors.len());
    for &(comp_idx, td) in &sos.selectors {
        let table = tables[td].as_ref().ok_or_else(|| {
            CodecError::BadFrame(format!("missing Huffman table Td={td} for SOS"))
        })?;
        comp_tables.push((comp_idx, table));
    }

    let mut reader = BitReader::new(codestream, start_pos);
    let ri = usize::from(restart_interval);
    let mut mcu_in_interval = 0usize;
    let mut next_rst = 0u8;
    let mut restart_y = 0usize;
    let mut restart_x = 0usize;

    for y in 0..h {
        let row_off = y * w;
        let prev_row_off = y.saturating_sub(1) * w;
        for x in 0..w {
            if ri > 0 && mcu_in_interval == ri {
                reader.consume_restart_marker(MARKER_RST0 + next_rst)?;
                next_rst = (next_rst + 1) & 7;
                mcu_in_interval = 0;
                restart_y = y;
                restart_x = x;
            }

            let is_first_in_interval = y == restart_y && x == restart_x;
            let is_first_row_of_interval = y == restart_y;

            for &(comp_idx, table) in &comp_tables {
                let plane = &mut planes[comp_idx];
                let px = if is_first_in_interval {
                    init_pred
                } else if is_first_row_of_interval {
                    i32::from(plane[row_off + x - 1])
                } else if x == 0 {
                    i32::from(plane[prev_row_off])
                } else {
                    let ra = i32::from(plane[row_off + x - 1]);
                    let rb = i32::from(plane[prev_row_off + x]);
                    let rc = i32::from(plane[prev_row_off + x - 1]);
                    predict_interior(pred_sel, ra, rb, rc)
                };

                let ssss = table.decode(&mut reader)?;
                let diff = decode_diff(ssss, &mut reader)?;
                let recon = ((px + diff) & 0xFFFF) as u16;
                plane[row_off + x] = recon;
            }

            mcu_in_interval += 1;
        }
    }

    if pt > 0 {
        for &(comp_idx, _) in &comp_tables {
            for v in &mut planes[comp_idx] {
                *v = v.wrapping_shl(u32::from(pt));
            }
        }
    }

    Ok(reader.finish_position())
}

#[inline]
fn decode_diff(ssss: u8, reader: &mut BitReader<'_>) -> Result<i32, CodecError> {
    match ssss {
        0 => Ok(0),
        16 => Ok(32768),
        1..=15 => {
            let raw = reader.read_bits(ssss)? as i32;
            let half = 1i32 << (ssss - 1);
            if raw < half {
                Ok(raw - (1i32 << ssss) + 1)
            } else {
                Ok(raw)
            }
        }
        _ => Err(CodecError::BadFrame(format!(
            "invalid JPEG Lossless difference category {ssss}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_info(
        rows: u16,
        cols: u16,
        bits_allocated: u16,
        bits_stored: u16,
        samples_per_pixel: u16,
        pixel_representation: u16,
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
            transfer_syntax: "1.2.840.10008.1.2.1".into(),
            rescale_slope: 1.0,
            rescale_intercept: 0.0,
            window_center: None,
            window_width: None,
        }
    }

    fn smooth_gray8(rows: u16, cols: u16) -> Vec<u8> {
        let mut out = Vec::with_capacity(usize::from(rows) * usize::from(cols));
        let cy = f64::from(rows) / 2.0;
        let cx = f64::from(cols) / 2.0;
        for y in 0..rows {
            for x in 0..cols {
                let dy = f64::from(y) - cy;
                let dx = f64::from(x) - cx;
                let dist = (dx * dx + dy * dy).sqrt();
                let v = (128.0 + 100.0 * (dist * 0.12).cos() + f64::from(x) * 0.3).clamp(0.0, 255.0)
                    as u8;
                out.push(v);
            }
        }
        out
    }

    fn smooth_gray16(rows: u16, cols: u16, bits_stored: u16) -> Vec<u8> {
        let max_val = f64::from((1u32 << bits_stored) - 1);
        let mut out = Vec::with_capacity(usize::from(rows) * usize::from(cols) * 2);
        let cy = f64::from(rows) / 2.0;
        let cx = f64::from(cols) / 2.0;
        for y in 0..rows {
            for x in 0..cols {
                let dy = f64::from(y) - cy;
                let dx = f64::from(x) - cx;
                let dist = (dx * dx + dy * dy).sqrt();
                let norm = 0.5 + 0.4 * (dist * 0.1).cos() + 0.05 * (f64::from(x) / f64::from(cols));
                let v = (norm * max_val).clamp(0.0, max_val) as u16;
                out.extend_from_slice(&v.to_le_bytes());
            }
        }
        out
    }

    fn smooth_rgb8(rows: u16, cols: u16) -> Vec<u8> {
        let mut out = Vec::with_capacity(usize::from(rows) * usize::from(cols) * 3);
        for y in 0..rows {
            for x in 0..cols {
                let r = ((u32::from(x) * 255) / u32::from(cols.max(1))) as u8;
                let g = ((u32::from(y) * 255) / u32::from(rows.max(1))) as u8;
                let b = ((u32::from(x) + u32::from(y)) * 2 % 256) as u8;
                out.extend_from_slice(&[r, g, b]);
            }
        }
        out
    }

    #[test]
    fn roundtrip_8bit_grayscale_all_predictors() {
        let (rows, cols) = (64, 64);
        let info = make_info(rows, cols, 8, 8, 1, 0);
        let pixels = smooth_gray8(rows, cols);

        for predictor in 1..=7 {
            let encoded = encode_jpeg_lossless(&info, &pixels, predictor).unwrap();
            assert!(encoded.starts_with(&[0xFF, 0xD8]));
            assert!(encoded.ends_with(&[0xFF, 0xD9]));

            let ratio = encoded.len() as f64 / pixels.len() as f64;
            assert!(
                ratio < 1.0,
                "8-bit gray predictor {predictor} did not compress: ratio={ratio:.3}"
            );

            let decoded = decode_jpeg_lossless(&encoded).unwrap();
            assert_eq!(decoded.width, cols);
            assert_eq!(decoded.height, rows);
            assert_eq!(decoded.precision, 8);
            assert_eq!(decoded.samples_per_pixel, 1);
            assert_eq!(
                decoded.pixels, pixels,
                "8-bit gray mismatch for predictor {predictor}"
            );
        }
    }

    #[test]
    fn roundtrip_12bit_ct_grayscale_all_predictors() {
        let (rows, cols) = (64, 64);
        let info = make_info(rows, cols, 16, 12, 1, 0);
        let pixels = smooth_gray16(rows, cols, 12);

        for predictor in 1..=7 {
            let encoded = encode_jpeg_lossless(&info, &pixels, predictor).unwrap();
            let ratio = encoded.len() as f64 / pixels.len() as f64;
            assert!(
                ratio < 1.0,
                "12-bit CT predictor {predictor} did not compress: ratio={ratio:.3}"
            );

            let decoded = decode_jpeg_lossless(&encoded).unwrap();
            assert_eq!(decoded.width, cols);
            assert_eq!(decoded.height, rows);
            assert_eq!(decoded.precision, 12);
            assert_eq!(decoded.samples_per_pixel, 1);
            assert_eq!(
                decoded.pixels, pixels,
                "12-bit CT mismatch for predictor {predictor}"
            );
        }
    }

    #[test]
    fn roundtrip_16bit_unsigned_all_predictors() {
        let (rows, cols) = (64, 64);
        let info = make_info(rows, cols, 16, 16, 1, 0);
        let pixels = smooth_gray16(rows, cols, 16);

        for predictor in 1..=7 {
            let encoded = encode_jpeg_lossless(&info, &pixels, predictor).unwrap();
            let ratio = encoded.len() as f64 / pixels.len() as f64;
            assert!(
                ratio < 1.0,
                "16-bit unsigned predictor {predictor} did not compress: ratio={ratio:.3}"
            );

            let decoded = decode_jpeg_lossless(&encoded).unwrap();
            assert_eq!(decoded.precision, 16);
            assert_eq!(
                decoded.pixels, pixels,
                "16-bit unsigned mismatch for predictor {predictor}"
            );
        }
    }

    #[test]
    fn roundtrip_16bit_signed_and_category_16_extremes() {
        let (rows, cols) = (32, 32);
        let info = make_info(rows, cols, 16, 16, 1, 1);

        // Mix extreme signed values (-32768, 0, 32767) and adjacent pairs with diff = -32768
        // (category 16 with 0 extra bits).
        let pattern: [i16; 8] = [0, -32768, 0, 32767, -1, -32768, 32767, -32768];
        let mut pixels = Vec::with_capacity(usize::from(rows) * usize::from(cols) * 2);
        for y in 0..rows {
            for x in 0..cols {
                let sample: i16 = if y < 4 {
                    pattern[usize::from(x) % pattern.len()]
                } else {
                    // Smooth signed ramp in [-4000, 4000]
                    (i32::from(x) * 120 - 1800 + i32::from(y) * 40) as i16
                };
                pixels.extend_from_slice(&sample.to_le_bytes());
            }
        }

        for predictor in 1..=7 {
            let encoded = encode_jpeg_lossless(&info, &pixels, predictor).unwrap();
            let decoded = decode_jpeg_lossless(&encoded).unwrap();
            assert_eq!(decoded.precision, 16);
            assert_eq!(
                decoded.pixels, pixels,
                "16-bit signed extremes mismatch for predictor {predictor}"
            );
        }
    }

    #[test]
    fn roundtrip_pure_category_16_alternating() {
        // Every adjacent difference is exactly +/-32768 (category 16).
        let (rows, cols) = (8, 8);
        let info = make_info(rows, cols, 16, 16, 1, 0);
        let mut pixels = Vec::with_capacity(usize::from(rows) * usize::from(cols) * 2);
        for y in 0..rows {
            for x in 0..cols {
                let v: u16 = if (x + y) % 2 == 0 { 0x0000 } else { 0x8000 };
                pixels.extend_from_slice(&v.to_le_bytes());
            }
        }

        let encoded = encode_jpeg_lossless_sv1(&info, &pixels).unwrap();
        let decoded = decode_jpeg_lossless(&encoded).unwrap();
        assert_eq!(decoded.pixels, pixels);
    }

    #[test]
    fn roundtrip_rgb8_all_predictors() {
        let (rows, cols) = (64, 64);
        let info = make_info(rows, cols, 8, 8, 3, 0);
        let pixels = smooth_rgb8(rows, cols);

        for predictor in 1..=7 {
            let encoded = encode_jpeg_lossless(&info, &pixels, predictor).unwrap();
            let ratio = encoded.len() as f64 / pixels.len() as f64;
            assert!(
                ratio < 1.0,
                "RGB8 predictor {predictor} did not compress: ratio={ratio:.3}"
            );

            let decoded = decode_jpeg_lossless(&encoded).unwrap();
            assert_eq!(decoded.width, cols);
            assert_eq!(decoded.height, rows);
            assert_eq!(decoded.precision, 8);
            assert_eq!(decoded.samples_per_pixel, 3);
            assert_eq!(
                decoded.pixels, pixels,
                "RGB8 mismatch for predictor {predictor}"
            );
        }
    }

    #[test]
    fn edge_cases_1x1_constant_and_byte_stuffing() {
        // 1x1 image
        let info_1x1 = make_info(1, 1, 8, 8, 1, 0);
        let enc = encode_jpeg_lossless_sv1(&info_1x1, &[42]).unwrap();
        let dec = decode_jpeg_lossless(&enc).unwrap();
        assert_eq!(dec.pixels, vec![42]);

        // Constant image (all diffs = 0 after first pixel -> single/two Huffman symbols)
        let info_const = make_info(16, 16, 16, 12, 1, 0);
        let mut const_pixels = Vec::with_capacity(16 * 16 * 2);
        for _ in 0..256 {
            const_pixels.extend_from_slice(&2048u16.to_le_bytes());
        }
        let enc_const = encode_jpeg_lossless_sv1(&info_const, &const_pixels).unwrap();
        assert!(enc_const.len() < 100);
        let dec_const = decode_jpeg_lossless(&enc_const).unwrap();
        assert_eq!(dec_const.pixels, const_pixels);

        // High-entropy 16-bit data to stress 0xFF byte stuffing and deep Huffman trees
        let info_noise = make_info(32, 32, 16, 16, 1, 0);
        let mut state = 0x1234_5678_9ABC_DEF0u64;
        let mut noise = Vec::with_capacity(32 * 32 * 2);
        for _ in 0..(32 * 32) {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let sample = (state >> 48) as u16;
            noise.extend_from_slice(&sample.to_le_bytes());
        }
        let enc_noise = encode_jpeg_lossless_sv1(&info_noise, &noise).unwrap();
        let dec_noise = decode_jpeg_lossless(&enc_noise).unwrap();
        assert_eq!(dec_noise.pixels, noise);
    }

    #[test]
    fn huffman_table_never_emits_all_ones_code() {
        // Fibonacci-like frequencies that would exceed 16 bits without length limiting.
        let mut freqs = [0u64; NUM_CATEGORIES];
        let mut a = 1u64;
        let mut b = 1u64;
        for f in &mut freqs {
            *f = a;
            let next = a + b;
            a = b;
            b = next;
        }
        let table = HuffmanTable::from_frequencies(&freqs);
        for (sym, &(code, len)) in table.codes.iter().enumerate() {
            assert!((1..=16).contains(&len), "sym {sym} invalid len {len}");
            let all_ones = (1u32 << len) - 1;
            assert_ne!(
                code, all_ones,
                "sym {sym} produced forbidden all-1s code of length {len}"
            );
        }
    }

    #[test]
    fn invalid_inputs_return_errors() {
        let info = make_info(8, 8, 8, 8, 1, 0);
        assert!(matches!(
            encode_jpeg_lossless(&info, &[0u8; 64], 0),
            Err(CodecError::Encode(_))
        ));
        assert!(matches!(
            encode_jpeg_lossless(&info, &[0u8; 64], 8),
            Err(CodecError::Encode(_))
        ));
        assert!(matches!(
            encode_jpeg_lossless(&info, &[0u8; 10], 1),
            Err(CodecError::BadFrame(_))
        ));
        let empty = make_info(0, 8, 8, 8, 1, 0);
        assert!(matches!(
            encode_jpeg_lossless_sv1(&empty, &[]),
            Err(CodecError::Encode(_))
        ));
        assert!(matches!(
            decode_jpeg_lossless(&[0x00, 0x01]),
            Err(CodecError::BadFrame(_))
        ));
    }
}
