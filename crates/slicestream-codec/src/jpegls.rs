//! Pure-Rust ISO/IEC 14495-1 (ITU-T T.87) JPEG-LS lossless and near-lossless codec.

use slicestream_core::FrameInfo;

use crate::CodecError;
use crate::samples::MAX_PIXELS;

/// Transfer syntax UID for DICOM JPEG-LS Lossless.
pub const JPEGLS_LOSSLESS: &str = "1.2.840.10008.1.2.4.80";
/// Transfer syntax UID for DICOM JPEG-LS Lossless / Near-Lossless.
pub const JPEGLS_NEAR_LOSSLESS: &str = "1.2.840.10008.1.2.4.81";

const BIG_ENDIAN_TS: &str = "1.2.840.10008.1.2.2";

const MARKER_SOI: u8 = 0xD8;
const MARKER_EOI: u8 = 0xD9;
const MARKER_SOF55: u8 = 0xF7;
const MARKER_LSE: u8 = 0xF8;
const MARKER_SOS: u8 = 0xDA;
const MARKER_DRI: u8 = 0xDD;
const MARKER_COM: u8 = 0xFE;

const DEFAULT_RESET: i32 = 64;
const CONTEXT_COUNT: usize = 365;
const TOTAL_CONTEXTS: usize = 367;

/// Run-length step table `J[0..32]` from ITU-T T.87 Table A.2.
const J_TABLE: [u32; 32] = [
    0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 9, 10, 11, 12, 13,
    14, 15,
];

/// Decoded JPEG-LS frame with native little-endian interleaved pixel bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedJpegLs {
    pub width: u16,
    pub height: u16,
    pub precision: u8,
    pub samples_per_pixel: u16,
    pub pixels: Vec<u8>,
}

#[derive(Debug, Clone, Copy)]
struct CodingParams {
    maxval: i32,
    near: i32,
    range: i32,
    qbpp: u32,
    limit: u32,
    t1: i32,
    t2: i32,
    t3: i32,
    reset: i32,
}

impl CodingParams {
    fn new(
        maxval: i32,
        near: i32,
        t1_opt: Option<i32>,
        t2_opt: Option<i32>,
        t3_opt: Option<i32>,
        reset_opt: Option<i32>,
    ) -> Result<Self, CodecError> {
        if !(1..=65535).contains(&maxval) {
            return Err(CodecError::BadFrame(format!(
                "invalid JPEG-LS MAXVAL {maxval}"
            )));
        }
        let max_near = (maxval / 2).min(255);
        if near < 0 || near > max_near {
            return Err(CodecError::BadFrame(format!(
                "JPEG-LS NEAR {near} out of range 0..={max_near} for MAXVAL={maxval}"
            )));
        }

        let range = (maxval + 2 * near) / (2 * near + 1) + 1;
        let qbpp = ceil_log2(range as u32);
        let bpp = ceil_log2((maxval + 1) as u32).max(2);
        let limit = 2 * (bpp + bpp.max(8));

        let (def_t1, def_t2, def_t3) = default_thresholds(maxval, near);
        let t1 = t1_opt.unwrap_or(def_t1);
        let t2 = t2_opt.unwrap_or(def_t2);
        let t3 = t3_opt.unwrap_or(def_t3);
        let reset = reset_opt.unwrap_or(DEFAULT_RESET);

        if !(1 <= t1 && t1 <= t2 && t2 <= t3 && t3 <= maxval) {
            return Err(CodecError::BadFrame(format!(
                "invalid JPEG-LS thresholds T1={t1}, T2={t2}, T3={t3} for MAXVAL={maxval}"
            )));
        }
        if reset < 3 {
            return Err(CodecError::BadFrame(format!(
                "invalid JPEG-LS RESET {reset} (must be >= 3)"
            )));
        }

        Ok(Self {
            maxval,
            near,
            range,
            qbpp,
            limit,
            t1,
            t2,
            t3,
            reset,
        })
    }
}

fn ceil_log2(v: u32) -> u32 {
    if v <= 1 {
        0
    } else {
        32 - (v - 1).leading_zeros()
    }
}

fn clamp_t(val: i32, lo: i32, maxval: i32) -> i32 {
    if val > maxval || val < lo { lo } else { val }
}

/// Compute ITU-T T.87 Section C.2.4.1.1.1 default thresholds `(T1, T2, T3)`.
fn default_thresholds(maxval: i32, near: i32) -> (i32, i32, i32) {
    const BASIC_T1: i32 = 3;
    const BASIC_T2: i32 = 7;
    const BASIC_T3: i32 = 21;

    if maxval >= 128 {
        let factor = (maxval.min(4095) + 128) / 256;
        let t1 = clamp_t(
            factor * (BASIC_T1 - 2) + 2 + 3 * near,
            near + 1,
            maxval,
        );
        let t2 = clamp_t(factor * (BASIC_T2 - 3) + 3 + 5 * near, t1, maxval);
        let t3 = clamp_t(factor * (BASIC_T3 - 4) + 4 + 7 * near, t2, maxval);
        (t1, t2, t3)
    } else {
        let factor = 256 / (maxval + 1);
        let t1 = clamp_t(BASIC_T1 / factor + 3 * near, near + 1, maxval);
        let t2 = clamp_t(BASIC_T2 / factor + 5 * near, t1, maxval);
        let t3 = clamp_t(BASIC_T3 / factor + 7 * near, t2, maxval);
        (t1, t2, t3)
    }
}

struct JpegLsState {
    a: [i64; TOTAL_CONTEXTS],
    b: [i64; CONTEXT_COUNT],
    c: [i32; CONTEXT_COUNT],
    n: [i32; TOTAL_CONTEXTS],
    nn: [i32; 2],
    run_index: [usize; 4],
}

impl JpegLsState {
    fn new(range: i32) -> Self {
        let a_init = i64::from(((range + 32) / 64).max(2));
        Self {
            a: [a_init; TOTAL_CONTEXTS],
            b: [0; CONTEXT_COUNT],
            c: [0; CONTEXT_COUNT],
            n: [1; TOTAL_CONTEXTS],
            nn: [0; 2],
            run_index: [0; 4],
        }
    }
}

/// MSB-first bit writer implementing ITU-T T.87 Section 9.1 JPEG-LS bit stuffing.
///
/// Whenever `0xFF` is emitted, the next byte only accepts 7 data bits (its MSB is a stuffed `0`).
struct BitWriter<'a> {
    out: &'a mut Vec<u8>,
    cur: u8,
    free: u8,
}

impl<'a> BitWriter<'a> {
    fn new(out: &'a mut Vec<u8>) -> Self {
        Self {
            out,
            cur: 0,
            free: 8,
        }
    }

    fn write_bits(&mut self, val: u32, mut n: u32) {
        while n > 0 {
            let take = n.min(u32::from(self.free));
            let shift = n - take;
            let mask = (1u32 << take) - 1;
            let chunk = ((val >> shift) & mask) as u8;
            self.cur |= chunk << (self.free - take as u8);
            self.free -= take as u8;
            n -= take;

            if self.free == 0 {
                self.out.push(self.cur);
                self.free = if self.cur == 0xFF { 7 } else { 8 };
                self.cur = 0;
            }
        }
    }

    fn write_bit(&mut self, bit: u32) {
        self.write_bits(bit & 1, 1);
    }

    fn write_zeros(&mut self, mut count: u32) {
        while count > 0 {
            let chunk = count.min(24);
            self.write_bits(0, chunk);
            count -= chunk;
        }
    }

    fn flush(self) {
        if self.free < 8 {
            self.out.push(self.cur);
        }
    }
}

/// MSB-first bit reader implementing ITU-T T.87 Section 9.1 JPEG-LS bit unstuffing.
struct BitReader<'a> {
    data: &'a [u8],
    pos: usize,
    cur: u8,
    rem: u8,
    prev_was_ff: bool,
}

impl<'a> BitReader<'a> {
    fn new(data: &'a [u8], start: usize) -> Self {
        Self {
            data,
            pos: start,
            cur: 0,
            rem: 0,
            prev_was_ff: false,
        }
    }

    fn fill_byte(&mut self) -> Result<(), CodecError> {
        let b = *self
            .data
            .get(self.pos)
            .ok_or_else(|| CodecError::BadFrame("truncated JPEG-LS entropy stream".into()))?;
        self.pos += 1;

        if self.prev_was_ff {
            if b >= 0x80 {
                return Err(CodecError::BadFrame(format!(
                    "unexpected JPEG-LS marker 0xFF{b:02X} inside scan"
                )));
            }
            self.cur = b;
            self.rem = 7;
            self.prev_was_ff = false;
        } else {
            self.cur = b;
            self.rem = 8;
            self.prev_was_ff = b == 0xFF;
        }
        Ok(())
    }

    fn read_bit(&mut self) -> Result<u32, CodecError> {
        if self.rem == 0 {
            self.fill_byte()?;
        }
        self.rem -= 1;
        Ok(u32::from((self.cur >> self.rem) & 1))
    }

    fn read_bits(&mut self, mut n: u32) -> Result<u32, CodecError> {
        let mut val = 0u32;
        while n > 0 {
            if self.rem == 0 {
                self.fill_byte()?;
            }
            let take = n.min(u32::from(self.rem));
            let shift = self.rem - take as u8;
            let mask = ((1u16 << take) - 1) as u8;
            let bits = (self.cur >> shift) & mask;
            val = (val << take) | u32::from(bits);
            self.rem -= take as u8;
            n -= take;
        }
        Ok(val)
    }

    fn read_unary_zeros(&mut self, max_zeros: u32) -> Result<u32, CodecError> {
        let mut zeros = 0u32;
        loop {
            if self.rem == 0 {
                self.fill_byte()?;
            }
            let aligned = self.cur << (8 - self.rem);
            let lz = aligned.leading_zeros();
            if lz < u32::from(self.rem) {
                zeros += lz;
                if zeros > max_zeros {
                    return Err(CodecError::BadFrame(
                        "JPEG-LS Golomb unary prefix exceeds limit".into(),
                    ));
                }
                self.rem -= (lz as u8) + 1;
                return Ok(zeros);
            }
            zeros += u32::from(self.rem);
            if zeros > max_zeros {
                return Err(CodecError::BadFrame(
                    "JPEG-LS Golomb unary prefix exceeds limit".into(),
                ));
            }
            self.rem = 0;
        }
    }

    /// Position of the next unread byte after finishing the scan.
    fn next_marker_pos(&self) -> usize {
        if self.prev_was_ff && self.data.get(self.pos) == Some(&0x00) {
            self.pos + 1
        } else {
            self.pos
        }
    }
}

#[inline]
fn quantize_grad(d: i32, near: i32, t1: i32, t2: i32, t3: i32) -> i32 {
    if d <= -t3 {
        -4
    } else if d <= -t2 {
        -3
    } else if d <= -t1 {
        -2
    } else if d < -near {
        -1
    } else if d <= near {
        0
    } else if d < t1 {
        1
    } else if d < t2 {
        2
    } else if d < t3 {
        3
    } else {
        4
    }
}

#[inline]
fn med_predict(a: i32, b: i32, c: i32) -> i32 {
    if c >= a.max(b) {
        a.min(b)
    } else if c <= a.min(b) {
        a.max(b)
    } else {
        a + b - c
    }
}

#[inline]
fn quantize_error(errval: i32, near: i32) -> i32 {
    if near == 0 {
        errval
    } else if errval > 0 {
        (errval + near) / (2 * near + 1)
    } else {
        -(near - errval) / (2 * near + 1)
    }
}

#[inline]
fn mod_range(mut errval: i32, range: i32) -> i32 {
    if errval < 0 {
        errval += range;
    }
    if errval >= (range + 1) / 2 {
        errval -= range;
    }
    errval
}

#[inline]
fn reconstruct_sample(px: i32, sign: i32, errval: i32, params: &CodingParams) -> i32 {
    let mut rx = px + sign * errval * (2 * params.near + 1);
    let mod_step = params.range * (2 * params.near + 1);
    if rx < -params.near {
        rx += mod_step;
    } else if rx > params.maxval + params.near {
        rx -= mod_step;
    }
    rx.clamp(0, params.maxval)
}

#[inline]
fn write_golomb(writer: &mut BitWriter<'_>, k: u32, merrval: u32, glimit: u32, qbpp: u32) {
    let limit_q = glimit - qbpp - 1;
    let q_part = merrval >> k;
    if q_part < limit_q {
        writer.write_zeros(q_part);
        writer.write_bit(1);
        if k > 0 {
            writer.write_bits(merrval & ((1u32 << k) - 1), k);
        }
    } else {
        writer.write_zeros(limit_q);
        writer.write_bit(1);
        writer.write_bits(merrval - 1, qbpp);
    }
}

#[inline]
fn read_golomb(
    reader: &mut BitReader<'_>,
    k: u32,
    glimit: u32,
    qbpp: u32,
) -> Result<u32, CodecError> {
    let limit_q = glimit - qbpp - 1;
    let q_part = reader.read_unary_zeros(limit_q)?;
    if q_part < limit_q {
        let rem = if k > 0 { reader.read_bits(k)? } else { 0 };
        Ok((q_part << k) | rem)
    } else {
        let val = reader.read_bits(qbpp)?;
        Ok(val + 1)
    }
}

fn encode_regular(
    writer: &mut BitWriter<'_>,
    state: &mut JpegLsState,
    params: &CodingParams,
    ix: i32,
    (a, b, c): (i32, i32, i32),
    (mut q1, mut q2, mut q3): (i32, i32, i32),
) -> i32 {
    let sign = if q1 < 0 || (q1 == 0 && (q2 < 0 || (q2 == 0 && q3 < 0))) {
        q1 = -q1;
        q2 = -q2;
        q3 = -q3;
        -1
    } else {
        1
    };
    let q = ((q1 * 9 + q2) * 9 + q3) as usize;

    let px = (med_predict(a, b, c) + sign * state.c[q]).clamp(0, params.maxval);
    let mut errval = ix - px;
    if sign < 0 {
        errval = -errval;
    }
    errval = quantize_error(errval, params.near);
    errval = mod_range(errval, params.range);
    let rx = reconstruct_sample(px, sign, errval, params);

    let mut k = 0u32;
    while (i64::from(state.n[q]) << k) < state.a[q] {
        k += 1;
    }

    let merrval = if params.near == 0 && k == 0 && (2 * state.b[q] <= -i64::from(state.n[q])) {
        if errval >= 0 {
            2 * errval + 1
        } else {
            -2 * (errval + 1)
        }
    } else if errval >= 0 {
        2 * errval
    } else {
        -2 * errval - 1
    };

    write_golomb(writer, k, merrval as u32, params.limit, params.qbpp);
    update_regular_context(state, params, q, errval);
    rx
}

fn decode_regular(
    reader: &mut BitReader<'_>,
    state: &mut JpegLsState,
    params: &CodingParams,
    (a, b, c): (i32, i32, i32),
    (mut q1, mut q2, mut q3): (i32, i32, i32),
) -> Result<i32, CodecError> {
    let sign = if q1 < 0 || (q1 == 0 && (q2 < 0 || (q2 == 0 && q3 < 0))) {
        q1 = -q1;
        q2 = -q2;
        q3 = -q3;
        -1
    } else {
        1
    };
    let q = ((q1 * 9 + q2) * 9 + q3) as usize;

    let px = (med_predict(a, b, c) + sign * state.c[q]).clamp(0, params.maxval);

    let mut k = 0u32;
    while (i64::from(state.n[q]) << k) < state.a[q] {
        k += 1;
    }

    let merrval = read_golomb(reader, k, params.limit, params.qbpp)? as i32;
    let errval = if params.near == 0 && k == 0 && (2 * state.b[q] <= -i64::from(state.n[q])) {
        if (merrval & 1) == 1 {
            (merrval - 1) >> 1
        } else {
            -(merrval >> 1) - 1
        }
    } else if (merrval & 1) == 0 {
        merrval >> 1
    } else {
        -((merrval + 1) >> 1)
    };

    let rx = reconstruct_sample(px, sign, errval, params);
    update_regular_context(state, params, q, errval);
    Ok(rx)
}

#[inline]
fn update_regular_context(
    state: &mut JpegLsState,
    params: &CodingParams,
    q: usize,
    errval: i32,
) {
    state.b[q] += i64::from(errval) * i64::from(2 * params.near + 1);
    state.a[q] += i64::from(errval.abs());
    if state.n[q] == params.reset {
        state.a[q] >>= 1;
        state.b[q] = if state.b[q] >= 0 {
            state.b[q] >> 1
        } else {
            -((1 - state.b[q]) >> 1)
        };
        state.n[q] >>= 1;
    }
    state.n[q] += 1;

    let n_q = i64::from(state.n[q]);
    if state.b[q] <= -n_q {
        state.b[q] += n_q;
        if state.c[q] > -128 {
            state.c[q] -= 1;
        }
        if state.b[q] <= -n_q {
            state.b[q] = -n_q + 1;
        }
    } else if state.b[q] > 0 {
        state.b[q] -= n_q;
        if state.c[q] < 127 {
            state.c[q] += 1;
        }
        if state.b[q] > 0 {
            state.b[q] = 0;
        }
    }
}

fn encode_run_interruption(
    writer: &mut BitWriter<'_>,
    state: &mut JpegLsState,
    params: &CodingParams,
    ix: i32,
    ra: i32,
    rb: i32,
    j_rk: u32,
) -> i32 {
    let ri_type = usize::from((ra - rb).abs() <= params.near);
    let q_ri = 365 + ri_type;
    let px = if ri_type == 1 { ra } else { rb };
    let sign = if ri_type == 0 && ra > rb { -1 } else { 1 };

    let mut errval = ix - px;
    if sign < 0 {
        errval = -errval;
    }
    errval = quantize_error(errval, params.near);
    errval = mod_range(errval, params.range);
    let rx = reconstruct_sample(px, sign, errval, params);

    let temp = if ri_type == 0 {
        state.a[365]
    } else {
        state.a[366] + i64::from(state.n[366] >> 1)
    };
    let mut k = 0u32;
    while (i64::from(state.n[q_ri]) << k) < temp {
        k += 1;
    }

    let cond = k == 0 && (2 * state.nn[ri_type] < state.n[q_ri]);
    let map = i32::from((errval > 0 && cond) || (errval < 0 && !cond));
    let emerrval = 2 * errval.abs() - (ri_type as i32) - map;
    let glimit = params.limit - j_rk - 1;

    write_golomb(writer, k, emerrval as u32, glimit, params.qbpp);
    update_run_interruption_context(state, params, ri_type, q_ri, errval, emerrval);
    rx
}

fn decode_run_interruption(
    reader: &mut BitReader<'_>,
    state: &mut JpegLsState,
    params: &CodingParams,
    ra: i32,
    rb: i32,
    j_rk: u32,
) -> Result<i32, CodecError> {
    let ri_type = usize::from((ra - rb).abs() <= params.near);
    let q_ri = 365 + ri_type;
    let px = if ri_type == 1 { ra } else { rb };
    let sign = if ri_type == 0 && ra > rb { -1 } else { 1 };

    let temp = if ri_type == 0 {
        state.a[365]
    } else {
        state.a[366] + i64::from(state.n[366] >> 1)
    };
    let mut k = 0u32;
    while (i64::from(state.n[q_ri]) << k) < temp {
        k += 1;
    }

    let glimit = params.limit - j_rk - 1;
    let emerrval = read_golomb(reader, k, glimit, params.qbpp)? as i32;
    let t = emerrval + (ri_type as i32);
    let abs_err = (t + 1) >> 1;
    let cond = k == 0 && (2 * state.nn[ri_type] < state.n[q_ri]);
    let map_is_1 = (t & 1) == 1;

    let errval = if abs_err == 0 {
        0
    } else if map_is_1 == cond {
        abs_err
    } else {
        -abs_err
    };

    let rx = reconstruct_sample(px, sign, errval, params);
    update_run_interruption_context(state, params, ri_type, q_ri, errval, emerrval);
    Ok(rx)
}

#[inline]
fn update_run_interruption_context(
    state: &mut JpegLsState,
    params: &CodingParams,
    ri_type: usize,
    q_ri: usize,
    errval: i32,
    emerrval: i32,
) {
    if errval < 0 {
        state.nn[ri_type] += 1;
    }
    state.a[q_ri] += i64::from((emerrval + 1 - (ri_type as i32)) >> 1);
    if state.n[q_ri] == params.reset {
        state.a[q_ri] >>= 1;
        state.n[q_ri] >>= 1;
        state.nn[ri_type] >>= 1;
    }
    state.n[q_ri] += 1;
}

fn encode_line(
    writer: &mut BitWriter<'_>,
    state: &mut JpegLsState,
    params: &CodingParams,
    comp_slot: usize,
    raw_line: &[i32],
    (prev_line, prev_0): (&[i32], i32),
    cur_recon: &mut [i32],
) {
    let width = raw_line.len();
    let mut x = 0usize;

    while x < width {
        let a = if x == 0 { prev_line[0] } else { cur_recon[x - 1] };
        let b = prev_line[x];
        let c = if x == 0 { prev_0 } else { prev_line[x - 1] };
        let d = if x + 1 < width {
            prev_line[x + 1]
        } else {
            prev_line[width - 1]
        };

        let q1 = quantize_grad(d - b, params.near, params.t1, params.t2, params.t3);
        let q2 = quantize_grad(b - c, params.near, params.t1, params.t2, params.t3);
        let q3 = quantize_grad(c - a, params.near, params.t1, params.t2, params.t3);

        if q1 == 0 && q2 == 0 && q3 == 0 {
            let run_val = a;
            let mut run_cnt = 0usize;
            while x + run_cnt < width && (raw_line[x + run_cnt] - run_val).abs() <= params.near {
                cur_recon[x + run_cnt] = run_val;
                run_cnt += 1;
            }
            x += run_cnt;

            while run_cnt >= (1usize << J_TABLE[state.run_index[comp_slot]]) {
                writer.write_bit(1);
                run_cnt -= 1usize << J_TABLE[state.run_index[comp_slot]];
                if state.run_index[comp_slot] < 31 {
                    state.run_index[comp_slot] += 1;
                }
            }

            if x == width {
                if run_cnt > 0 {
                    writer.write_bit(1);
                }
                break;
            }

            writer.write_bit(0);
            let j_bits = J_TABLE[state.run_index[comp_slot]];
            if j_bits > 0 {
                writer.write_bits(run_cnt as u32, j_bits);
            }
            state.run_index[comp_slot] = state.run_index[comp_slot].saturating_sub(1);

            let rx = encode_run_interruption(
                writer,
                state,
                params,
                raw_line[x],
                run_val,
                prev_line[x],
                j_bits,
            );
            cur_recon[x] = rx;
            x += 1;
        } else {
            let rx = encode_regular(writer, state, params, raw_line[x], (a, b, c), (q1, q2, q3));
            cur_recon[x] = rx;
            x += 1;
        }
    }
}

fn decode_line(
    reader: &mut BitReader<'_>,
    state: &mut JpegLsState,
    params: &CodingParams,
    comp_slot: usize,
    prev_line: &[i32],
    prev_0: i32,
    cur_recon: &mut [i32],
) -> Result<(), CodecError> {
    let width = cur_recon.len();
    let mut x = 0usize;

    while x < width {
        let a = if x == 0 { prev_line[0] } else { cur_recon[x - 1] };
        let b = prev_line[x];
        let c = if x == 0 { prev_0 } else { prev_line[x - 1] };
        let d = if x + 1 < width {
            prev_line[x + 1]
        } else {
            prev_line[width - 1]
        };

        let q1 = quantize_grad(d - b, params.near, params.t1, params.t2, params.t3);
        let q2 = quantize_grad(b - c, params.near, params.t1, params.t2, params.t3);
        let q3 = quantize_grad(c - a, params.near, params.t1, params.t2, params.t3);

        if q1 == 0 && q2 == 0 && q3 == 0 {
            let run_val = a;
            let mut j_rk = 0u32;
            let mut interrupted = false;

            loop {
                if reader.read_bit()? == 1 {
                    let count = 1usize << J_TABLE[state.run_index[comp_slot]];
                    if x + count > width {
                        cur_recon[x..width].fill(run_val);
                        x = width;
                        break;
                    }
                    cur_recon[x..x + count].fill(run_val);
                    x += count;
                    if state.run_index[comp_slot] < 31 {
                        state.run_index[comp_slot] += 1;
                    }
                    if x == width {
                        break;
                    }
                } else {
                    let j_bits = J_TABLE[state.run_index[comp_slot]];
                    let count = if j_bits > 0 {
                        reader.read_bits(j_bits)? as usize
                    } else {
                        0
                    };
                    if x + count >= width {
                        return Err(CodecError::BadFrame(
                            "JPEG-LS run interruption extends past end of line".into(),
                        ));
                    }
                    cur_recon[x..x + count].fill(run_val);
                    x += count;
                    state.run_index[comp_slot] = state.run_index[comp_slot].saturating_sub(1);
                    j_rk = j_bits;
                    interrupted = true;
                    break;
                }
            }

            if interrupted {
                let rx = decode_run_interruption(
                    reader,
                    state,
                    params,
                    run_val,
                    prev_line[x],
                    j_rk,
                )?;
                cur_recon[x] = rx;
                x += 1;
            }
        } else {
            let rx = decode_regular(reader, state, params, (a, b, c), (q1, q2, q3))?;
            cur_recon[x] = rx;
            x += 1;
        }
    }
    Ok(())
}

/// Decode a sample-interleaved (`ILV = 2`) scan line across all `ns` components simultaneously.
fn decode_line_sample_interleaved(
    reader: &mut BitReader<'_>,
    state: &mut JpegLsState,
    params: &CodingParams,
    prev_lines: &[Vec<i32>],
    prev_0s: &[i32],
    cur_recons: &mut [Vec<i32>],
) -> Result<(), CodecError> {
    let ns = cur_recons.len();
    let width = cur_recons[0].len();
    let mut x = 0usize;

    while x < width {
        let mut all_zero = true;
        let mut qs = [(0i32, 0i32, 0i32); 4];
        let mut nbrs = [(0i32, 0i32, 0i32); 4];

        for comp in 0..ns {
            let prev = &prev_lines[comp];
            let a = if x == 0 {
                prev[0]
            } else {
                cur_recons[comp][x - 1]
            };
            let b = prev[x];
            let c = if x == 0 { prev_0s[comp] } else { prev[x - 1] };
            let d = if x + 1 < width {
                prev[x + 1]
            } else {
                prev[width - 1]
            };

            let q1 = quantize_grad(d - b, params.near, params.t1, params.t2, params.t3);
            let q2 = quantize_grad(b - c, params.near, params.t1, params.t2, params.t3);
            let q3 = quantize_grad(c - a, params.near, params.t1, params.t2, params.t3);
            if q1 != 0 || q2 != 0 || q3 != 0 {
                all_zero = false;
            }
            qs[comp] = (q1, q2, q3);
            nbrs[comp] = (a, b, c);
        }

        if all_zero {
            let mut run_vals = [0i32; 4];
            for comp in 0..ns {
                run_vals[comp] = nbrs[comp].0;
            }
            let mut j_rk = 0u32;
            let mut interrupted = false;

            loop {
                if reader.read_bit()? == 1 {
                    let count = 1usize << J_TABLE[state.run_index[0]];
                    if x + count > width {
                        for comp in 0..ns {
                            cur_recons[comp][x..width].fill(run_vals[comp]);
                        }
                        x = width;
                        break;
                    }
                    for comp in 0..ns {
                        cur_recons[comp][x..x + count].fill(run_vals[comp]);
                    }
                    x += count;
                    if state.run_index[0] < 31 {
                        state.run_index[0] += 1;
                    }
                    if x == width {
                        break;
                    }
                } else {
                    let j_bits = J_TABLE[state.run_index[0]];
                    let count = if j_bits > 0 {
                        reader.read_bits(j_bits)? as usize
                    } else {
                        0
                    };
                    if x + count >= width {
                        return Err(CodecError::BadFrame(
                            "JPEG-LS run interruption extends past end of line".into(),
                        ));
                    }
                    for comp in 0..ns {
                        cur_recons[comp][x..x + count].fill(run_vals[comp]);
                    }
                    x += count;
                    state.run_index[0] = state.run_index[0].saturating_sub(1);
                    j_rk = j_bits;
                    interrupted = true;
                    break;
                }
            }

            if interrupted {
                for comp in 0..ns {
                    let rx = decode_run_interruption(
                        reader,
                        state,
                        params,
                        run_vals[comp],
                        prev_lines[comp][x],
                        j_rk,
                    )?;
                    cur_recons[comp][x] = rx;
                }
                x += 1;
            }
        } else {
            for comp in 0..ns {
                let rx = decode_regular(reader, state, params, nbrs[comp], qs[comp])?;
                cur_recons[comp][x] = rx;
            }
            x += 1;
        }
    }
    Ok(())
}

/// Encode native uncompressed pixels into an ITU-T T.87 JPEG-LS codestream.
///
/// Uses `near == 0` for Lossless (`1.2.840.10008.1.2.4.80`) or `near > 0` for Near-Lossless
/// (`1.2.840.10008.1.2.4.81`). When `info.transfer_syntax == "1.2.840.10008.1.2.2"`, 16-bit
/// samples in `native_bytes` are read as big-endian; otherwise little-endian.
pub fn encode_jpegls(
    native_bytes: &[u8],
    info: &FrameInfo,
    near: u16,
) -> Result<Vec<u8>, CodecError> {
    if info.rows == 0 || info.columns == 0 {
        return Err(CodecError::BadFrame("empty frame".into()));
    }
    let pixel_count = u64::from(info.rows) * u64::from(info.columns);
    if pixel_count > MAX_PIXELS {
        return Err(CodecError::BadFrame(format!(
            "{} x {} exceeds {MAX_PIXELS} pixels",
            info.columns, info.rows
        )));
    }
    if !matches!(info.bits_allocated, 8 | 16) {
        return Err(CodecError::BadFrame(format!(
            "JPEG-LS requires 8 or 16 bits allocated, got {}",
            info.bits_allocated
        )));
    }
    if !matches!(info.samples_per_pixel, 1 | 3) {
        return Err(CodecError::BadFrame(format!(
            "JPEG-LS requires 1 or 3 samples per pixel, got {}",
            info.samples_per_pixel
        )));
    }

    let precision = if (2..=16).contains(&info.bits_stored) {
        info.bits_stored as u8
    } else {
        info.bits_allocated as u8
    };
    if u16::from(precision) > info.bits_allocated {
        return Err(CodecError::BadFrame(format!(
            "JPEG-LS precision {precision} exceeds bits_allocated {}",
            info.bits_allocated
        )));
    }

    let spp = usize::from(info.samples_per_pixel);
    let bps = usize::from(info.bits_allocated / 8);
    let expected_len = pixel_count as usize * spp * bps;
    if native_bytes.len() != expected_len {
        return Err(CodecError::BadFrame(format!(
            "expected {expected_len} native bytes, got {}",
            native_bytes.len()
        )));
    }

    let maxval = (1i32 << precision) - 1;
    let params = CodingParams::new(maxval, i32::from(near), None, None, None, None)?;

    let width = usize::from(info.columns);
    let big_endian = info.transfer_syntax == BIG_ENDIAN_TS;
    let ilv: u8 = if spp == 1 { 0 } else { 1 };

    let mut out = Vec::with_capacity(expected_len / 2 + 64);

    // SOI
    out.extend_from_slice(&[0xFF, MARKER_SOI]);

    // SOF55
    let lf = 8 + 3 * spp as u16;
    out.extend_from_slice(&[0xFF, MARKER_SOF55]);
    out.extend_from_slice(&lf.to_be_bytes());
    out.push(precision);
    out.extend_from_slice(&info.rows.to_be_bytes());
    out.extend_from_slice(&info.columns.to_be_bytes());
    out.push(spp as u8);
    for comp_id in 1..=(spp as u8) {
        out.push(comp_id);
        out.push(0x11);
        out.push(0x00);
    }

    // LSE type 1 when near > 0 or maxval < 128 so thresholds are explicit.
    if params.near > 0 || params.maxval < 128 {
        out.extend_from_slice(&[0xFF, MARKER_LSE]);
        out.extend_from_slice(&13u16.to_be_bytes());
        out.push(1);
        out.extend_from_slice(&(params.maxval as u16).to_be_bytes());
        out.extend_from_slice(&(params.t1 as u16).to_be_bytes());
        out.extend_from_slice(&(params.t2 as u16).to_be_bytes());
        out.extend_from_slice(&(params.t3 as u16).to_be_bytes());
        out.extend_from_slice(&(params.reset as u16).to_be_bytes());
    }

    // SOS
    let ls = 6 + 2 * spp as u16;
    out.extend_from_slice(&[0xFF, MARKER_SOS]);
    out.extend_from_slice(&ls.to_be_bytes());
    out.push(spp as u8);
    for comp_id in 1..=(spp as u8) {
        out.push(comp_id);
        out.push(0x00);
    }
    out.push(params.near as u8);
    out.push(ilv);
    out.push(0x00);

    let mut state = JpegLsState::new(params.range);
    let mut prev_lines = vec![vec![0i32; width]; spp];
    let mut prev_0s = vec![0i32; spp];
    let mut cur_recons = vec![vec![0i32; width]; spp];
    let mut raw_lines = vec![vec![0i32; width]; spp];

    let row_bytes = width * spp * bps;
    let mask = params.maxval as u32;
    let mut writer = BitWriter::new(&mut out);

    for row in native_bytes.chunks_exact(row_bytes) {
        for (x, px) in row.chunks_exact(spp * bps).enumerate() {
            for (comp, raw_line) in raw_lines.iter_mut().enumerate() {
                let sample = if bps == 1 {
                    u32::from(px[comp])
                } else {
                    let off = comp * 2;
                    if big_endian {
                        u32::from(u16::from_be_bytes([px[off], px[off + 1]]))
                    } else {
                        u32::from(u16::from_le_bytes([px[off], px[off + 1]]))
                    }
                };
                raw_line[x] = (sample & mask) as i32;
            }
        }

        for comp in 0..spp {
            encode_line(
                &mut writer,
                &mut state,
                &params,
                comp,
                &raw_lines[comp],
                (&prev_lines[comp], prev_0s[comp]),
                &mut cur_recons[comp],
            );
            prev_0s[comp] = prev_lines[comp][0];
            std::mem::swap(&mut prev_lines[comp], &mut cur_recons[comp]);
        }
    }

    writer.flush();
    out.extend_from_slice(&[0xFF, MARKER_EOI]);
    Ok(out)
}

#[derive(Debug, Clone, Copy, Default)]
struct LsePreset {
    maxval: Option<i32>,
    t1: Option<i32>,
    t2: Option<i32>,
    t3: Option<i32>,
    reset: Option<i32>,
}

struct SofHeader {
    precision: u8,
    height: u16,
    width: u16,
    comp_ids: Vec<u8>,
}

fn read_u16_be(bytes: &[u8], pos: usize) -> Result<u16, CodecError> {
    let pair: [u8; 2] = bytes
        .get(pos..pos + 2)
        .ok_or_else(|| CodecError::BadFrame("truncated JPEG-LS marker segment".into()))?
        .try_into()
        .map_err(|_| CodecError::BadFrame("truncated JPEG-LS marker segment".into()))?;
    Ok(u16::from_be_bytes(pair))
}

fn read_marker(bytes: &[u8], pos: &mut usize) -> Result<u8, CodecError> {
    if bytes.get(*pos) != Some(&0xFF) {
        return Err(CodecError::BadFrame("expected JPEG-LS marker".into()));
    }
    while *pos < bytes.len() && bytes[*pos] == 0xFF {
        *pos += 1;
    }
    let marker = *bytes
        .get(*pos)
        .ok_or_else(|| CodecError::BadFrame("truncated JPEG-LS marker".into()))?;
    *pos += 1;
    Ok(marker)
}

/// Decode an ITU-T T.87 JPEG-LS codestream into native little-endian pixel bytes.
pub fn decode_jpegls(bytes: &[u8]) -> Result<DecodedJpegLs, CodecError> {
    if bytes.len() < 4 || bytes[0] != 0xFF || bytes[1] != MARKER_SOI {
        return Err(CodecError::BadFrame("missing JPEG-LS SOI marker".into()));
    }

    let mut pos = 2usize;
    let mut sof: Option<SofHeader> = None;
    let mut lse = LsePreset::default();
    let mut planes: Vec<Vec<i32>> = Vec::new();
    let mut decoded_comps: Vec<bool> = Vec::new();
    let mut saw_eoi = false;

    while pos < bytes.len() {
        let marker = read_marker(bytes, &mut pos)?;
        match marker {
            MARKER_EOI => {
                saw_eoi = true;
                break;
            }
            MARKER_SOF55 => {
                if sof.is_some() {
                    return Err(CodecError::BadFrame("duplicate JPEG-LS SOF55 marker".into()));
                }
                let lf = usize::from(read_u16_be(bytes, pos)?);
                let seg = bytes
                    .get(pos..pos + lf)
                    .ok_or_else(|| CodecError::BadFrame("truncated SOF55 marker".into()))?;
                if lf < 8 {
                    return Err(CodecError::BadFrame("invalid SOF55 segment length".into()));
                }
                let precision = seg[2];
                if !(2..=16).contains(&precision) {
                    return Err(CodecError::BadFrame(format!(
                        "unsupported JPEG-LS precision {precision}"
                    )));
                }
                let height = u16::from_be_bytes([seg[3], seg[4]]);
                let width = u16::from_be_bytes([seg[5], seg[6]]);
                if width == 0 || height == 0 {
                    return Err(CodecError::BadFrame("empty JPEG-LS dimensions".into()));
                }
                let pixel_count = u64::from(width) * u64::from(height);
                if pixel_count > MAX_PIXELS {
                    return Err(CodecError::BadFrame(format!(
                        "{width} x {height} exceeds {MAX_PIXELS} pixels"
                    )));
                }
                let nf = usize::from(seg[7]);
                if !matches!(nf, 1 | 3) {
                    return Err(CodecError::BadFrame(format!(
                        "unsupported JPEG-LS component count {nf}"
                    )));
                }
                if lf != 8 + 3 * nf {
                    return Err(CodecError::BadFrame(format!(
                        "SOF55 length {lf} does not match Nf={nf}"
                    )));
                }
                let mut comp_ids = Vec::with_capacity(nf);
                for i in 0..nf {
                    let cid = seg[8 + 3 * i];
                    let hivi = seg[8 + 3 * i + 1];
                    if hivi != 0x11 {
                        return Err(CodecError::BadFrame(format!(
                            "subsampled JPEG-LS component (HV=0x{hivi:02X}) is not supported"
                        )));
                    }
                    if comp_ids.contains(&cid) {
                        return Err(CodecError::BadFrame(
                            "duplicate component ID in SOF55".into(),
                        ));
                    }
                    comp_ids.push(cid);
                }

                planes = vec![vec![0i32; pixel_count as usize]; nf];
                decoded_comps = vec![false; nf];
                sof = Some(SofHeader {
                    precision,
                    height,
                    width,
                    comp_ids,
                });
                pos += lf;
            }
            MARKER_LSE => {
                let len = usize::from(read_u16_be(bytes, pos)?);
                let seg = bytes
                    .get(pos..pos + len)
                    .ok_or_else(|| CodecError::BadFrame("truncated LSE marker".into()))?;
                if len < 3 {
                    return Err(CodecError::BadFrame("invalid LSE segment length".into()));
                }
                let id = seg[2];
                if id != 1 {
                    return Err(CodecError::BadFrame(format!(
                        "unsupported JPEG-LS LSE parameter id {id}"
                    )));
                }
                if len != 13 {
                    return Err(CodecError::BadFrame(format!(
                        "invalid LSE id=1 length {len} (expected 13)"
                    )));
                }
                let nz = |hi: u8, lo: u8| -> Option<i32> {
                    let v = u16::from_be_bytes([hi, lo]);
                    if v == 0 { None } else { Some(i32::from(v)) }
                };
                lse = LsePreset {
                    maxval: nz(seg[3], seg[4]),
                    t1: nz(seg[5], seg[6]),
                    t2: nz(seg[7], seg[8]),
                    t3: nz(seg[9], seg[10]),
                    reset: nz(seg[11], seg[12]),
                };
                pos += len;
            }
            MARKER_DRI => {
                let len = usize::from(read_u16_be(bytes, pos)?);
                let seg = bytes
                    .get(pos..pos + len)
                    .ok_or_else(|| CodecError::BadFrame("truncated DRI marker".into()))?;
                if len != 4 {
                    return Err(CodecError::BadFrame("invalid DRI segment length".into()));
                }
                let ri = u16::from_be_bytes([seg[2], seg[3]]);
                if ri != 0 {
                    return Err(CodecError::BadFrame(
                        "JPEG-LS restart intervals are not supported".into(),
                    ));
                }
                pos += len;
            }
            MARKER_SOS => {
                let hdr = sof
                    .as_ref()
                    .ok_or_else(|| CodecError::BadFrame("SOS before SOF55".into()))?;
                let ls = usize::from(read_u16_be(bytes, pos)?);
                let seg = bytes
                    .get(pos..pos + ls)
                    .ok_or_else(|| CodecError::BadFrame("truncated SOS marker".into()))?;
                if ls < 6 {
                    return Err(CodecError::BadFrame("invalid SOS segment length".into()));
                }
                let ns = usize::from(seg[2]);
                if ns == 0 || ls != 6 + 2 * ns {
                    return Err(CodecError::BadFrame(format!(
                        "SOS length {ls} does not match Ns={ns}"
                    )));
                }

                let mut scan_comps = Vec::with_capacity(ns);
                for i in 0..ns {
                    let cid = seg[3 + 2 * i];
                    let comp_idx = hdr
                        .comp_ids
                        .iter()
                        .position(|&c| c == cid)
                        .ok_or_else(|| {
                            CodecError::BadFrame(format!("unknown SOS component id {cid}"))
                        })?;
                    if scan_comps.contains(&comp_idx) || decoded_comps[comp_idx] {
                        return Err(CodecError::BadFrame(format!(
                            "duplicate scan for component id {cid}"
                        )));
                    }
                    scan_comps.push(comp_idx);
                }

                let near = i32::from(seg[3 + 2 * ns]);
                let ilv = seg[3 + 2 * ns + 1];
                let al_ah = seg[3 + 2 * ns + 2];
                if (al_ah & 0x0F) != 0 {
                    return Err(CodecError::BadFrame(
                        "JPEG-LS point transform is not supported".into(),
                    ));
                }

                match ilv {
                    0 if ns != 1 => {
                        return Err(CodecError::BadFrame(
                            "ILV=0 non-interleaved scan requires Ns=1".into(),
                        ));
                    }
                    1 | 2 if ns != hdr.comp_ids.len() => {
                        return Err(CodecError::BadFrame(format!(
                            "ILV={ilv} interleaved scan requires Ns={} components",
                            hdr.comp_ids.len()
                        )));
                    }
                    0..=2 => {}
                    other => {
                        return Err(CodecError::BadFrame(format!(
                            "unsupported JPEG-LS ILV={other}"
                        )));
                    }
                }

                let default_maxval = (1i32 << hdr.precision) - 1;
                let maxval = lse.maxval.unwrap_or(default_maxval);
                let params = CodingParams::new(
                    maxval,
                    near,
                    lse.t1,
                    lse.t2,
                    lse.t3,
                    lse.reset,
                )?;

                let width = usize::from(hdr.width);
                let height = usize::from(hdr.height);
                let mut state = JpegLsState::new(params.range);
                let mut reader = BitReader::new(bytes, pos + ls);

                let mut prev_lines = vec![vec![0i32; width]; ns];
                let mut prev_0s = vec![0i32; ns];
                let mut cur_recons = vec![vec![0i32; width]; ns];

                for y in 0..height {
                    if ilv == 2 {
                        decode_line_sample_interleaved(
                            &mut reader,
                            &mut state,
                            &params,
                            &prev_lines,
                            &prev_0s,
                            &mut cur_recons,
                        )?;
                        for (s_idx, &comp_idx) in scan_comps.iter().enumerate() {
                            let row_start = y * width;
                            planes[comp_idx][row_start..row_start + width]
                                .copy_from_slice(&cur_recons[s_idx]);
                            prev_0s[s_idx] = prev_lines[s_idx][0];
                            std::mem::swap(&mut prev_lines[s_idx], &mut cur_recons[s_idx]);
                        }
                    } else {
                        for (s_idx, &comp_idx) in scan_comps.iter().enumerate() {
                            decode_line(
                                &mut reader,
                                &mut state,
                                &params,
                                s_idx,
                                &prev_lines[s_idx],
                                prev_0s[s_idx],
                                &mut cur_recons[s_idx],
                            )?;
                            let row_start = y * width;
                            planes[comp_idx][row_start..row_start + width]
                                .copy_from_slice(&cur_recons[s_idx]);
                            prev_0s[s_idx] = prev_lines[s_idx][0];
                            std::mem::swap(&mut prev_lines[s_idx], &mut cur_recons[s_idx]);
                        }
                    }
                }

                for &comp_idx in &scan_comps {
                    decoded_comps[comp_idx] = true;
                }
                pos = reader.next_marker_pos();
            }
            MARKER_COM | 0xE0..=0xEF => {
                let len = usize::from(read_u16_be(bytes, pos)?);
                if pos + len > bytes.len() || len < 2 {
                    return Err(CodecError::BadFrame("truncated JPEG-LS segment".into()));
                }
                pos += len;
            }
            0x00 => {
                return Err(CodecError::BadFrame(
                    "unexpected stuffed zero outside scan".into(),
                ));
            }
            other => {
                return Err(CodecError::BadFrame(format!(
                    "unsupported JPEG-LS marker 0xFF{other:02X}"
                )));
            }
        }
    }

    if !saw_eoi {
        return Err(CodecError::BadFrame("missing JPEG-LS EOI marker".into()));
    }
    let hdr = sof.ok_or_else(|| CodecError::BadFrame("missing JPEG-LS SOF55 marker".into()))?;
    if decoded_comps.iter().any(|&done| !done) {
        return Err(CodecError::BadFrame(
            "JPEG-LS stream is missing component scan data".into(),
        ));
    }

    let nf = hdr.comp_ids.len();
    let pixel_count = usize::from(hdr.width) * usize::from(hdr.height);
    let bps = if hdr.precision > 8 { 2 } else { 1 };
    let mut pixels = Vec::with_capacity(pixel_count * nf * bps);

    if nf == 1 {
        if bps == 1 {
            for &v in &planes[0] {
                pixels.push(v as u8);
            }
        } else {
            for &v in &planes[0] {
                pixels.extend_from_slice(&(v as u16).to_le_bytes());
            }
        }
    } else {
        for i in 0..pixel_count {
            for plane in &planes {
                if bps == 1 {
                    pixels.push(plane[i] as u8);
                } else {
                    pixels.extend_from_slice(&(plane[i] as u16).to_le_bytes());
                }
            }
        }
    }

    Ok(DecodedJpegLs {
        width: hdr.width,
        height: hdr.height,
        precision: hdr.precision,
        samples_per_pixel: nf as u16,
        pixels,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_info(
        rows: u16,
        cols: u16,
        ba: u16,
        bs: u16,
        spp: u16,
        ts: &str,
    ) -> FrameInfo {
        FrameInfo {
            rows,
            columns: cols,
            bits_allocated: ba,
            bits_stored: bs,
            samples_per_pixel: spp,
            pixel_representation: 0,
            photometric_interpretation: if spp == 3 {
                "RGB".into()
            } else {
                "MONOCHROME2".into()
            },
            transfer_syntax: ts.into(),
            rescale_slope: 1.0,
            rescale_intercept: 0.0,
            window_center: None,
            window_width: None,
        }
    }

    fn lcg_bytes(len: usize, seed: u64) -> Vec<u8> {
        let mut s = seed;
        (0..len)
            .map(|_| {
                s = s.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                (s >> 24) as u8
            })
            .collect()
    }

    #[test]
    fn roundtrip_8bit_grayscale_gradient_and_noise() {
        let info = make_info(32, 48, 8, 8, 1, "1.2.840.10008.1.2.1");
        let mut grad = Vec::with_capacity(32 * 48);
        for y in 0..32u16 {
            for x in 0..48u16 {
                grad.push(((x * 5 + y * 3) % 256) as u8);
            }
        }
        let enc_grad = encode_jpegls(&grad, &info, 0).unwrap();
        assert!(enc_grad.starts_with(&[0xFF, 0xD8, 0xFF, 0xF7]));
        assert!(enc_grad.ends_with(&[0xFF, 0xD9]));
        let dec_grad = decode_jpegls(&enc_grad).unwrap();
        assert_eq!(dec_grad.width, 48);
        assert_eq!(dec_grad.height, 32);
        assert_eq!(dec_grad.precision, 8);
        assert_eq!(dec_grad.samples_per_pixel, 1);
        assert_eq!(dec_grad.pixels, grad);

        // Noisy pseudorandom data forces Golomb escapes and flipped Rice codes.
        let noise = lcg_bytes(32 * 48, 0x1234_5678);
        let enc_noise = encode_jpegls(&noise, &info, 0).unwrap();
        let dec_noise = decode_jpegls(&enc_noise).unwrap();
        assert_eq!(dec_noise.pixels, noise);
    }

    #[test]
    fn roundtrip_16bit_and_12bit_le_and_be() {
        // 12-bit stored inside 16-bit allocated, tested with both LE and BE input.
        let le_info = make_info(24, 32, 16, 12, 1, "1.2.840.10008.1.2.1");
        let be_info = make_info(24, 32, 16, 12, 1, BIG_ENDIAN_TS);
        let values: Vec<u16> = (0..24 * 32)
            .map(|i| (((i * 73) ^ (i / 11 * 211)) % 4096) as u16)
            .collect();
        let le_bytes: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
        let be_bytes: Vec<u8> = values.iter().flat_map(|v| v.to_be_bytes()).collect();

        let enc_le = encode_jpegls(&le_bytes, &le_info, 0).unwrap();
        let enc_be = encode_jpegls(&be_bytes, &be_info, 0).unwrap();
        assert_eq!(enc_le, enc_be);

        let dec = decode_jpegls(&enc_le).unwrap();
        assert_eq!(dec.precision, 12);
        assert_eq!(dec.pixels, le_bytes);

        // Full 16-bit dynamic range (0..=65535) with noisy data.
        let info16 = make_info(20, 25, 16, 16, 1, "1.2.840.10008.1.2.1");
        let vals16: Vec<u16> = (0..20 * 25)
            .map(|i| ((i as u32 * 43997 + 13) & 0xFFFF) as u16)
            .collect();
        let bytes16: Vec<u8> = vals16.iter().flat_map(|v| v.to_le_bytes()).collect();
        let enc16 = encode_jpegls(&bytes16, &info16, 0).unwrap();
        let dec16 = decode_jpegls(&enc16).unwrap();
        assert_eq!(dec16.precision, 16);
        assert_eq!(dec16.pixels, bytes16);
    }

    #[test]
    fn roundtrip_8bit_rgb_line_interleaved() {
        let info = make_info(16, 20, 8, 8, 3, "1.2.840.10008.1.2.1");
        let mut rgb = Vec::with_capacity(16 * 20 * 3);
        for y in 0..16u8 {
            for x in 0..20u8 {
                rgb.push(x.wrapping_mul(11));
                rgb.push(128); // constant green triggers long run mode
                rgb.push(255u8.wrapping_sub(y.wrapping_mul(13)));
            }
        }
        let enc = encode_jpegls(&rgb, &info, 0).unwrap();
        let dec = decode_jpegls(&enc).unwrap();
        assert_eq!(dec.samples_per_pixel, 3);
        assert_eq!(dec.pixels, rgb);
    }

    #[test]
    fn solid_runs_and_single_pixel_edge_dimensions() {
        // Long solid run across multiple lines (tests EOL run handling and RUNindex persistence).
        let info = make_info(8, 128, 8, 8, 1, "1.2.840.10008.1.2.1");
        let mut pixels = vec![77u8; 8 * 128];
        pixels[3 * 128 + 40] = 200; // single interruption
        pixels[6 * 128 + 127] = 10; // interruption at last column
        let enc = encode_jpegls(&pixels, &info, 0).unwrap();
        assert!(enc.len() < 120, "solid run did not compress: len={}", enc.len());
        assert_eq!(decode_jpegls(&enc).unwrap().pixels, pixels);

        // 1x1 frame
        let info1 = make_info(1, 1, 8, 8, 1, "1.2.840.10008.1.2.1");
        let enc1 = encode_jpegls(&[213], &info1, 0).unwrap();
        assert_eq!(decode_jpegls(&enc1).unwrap().pixels, vec![213]);
    }

    #[test]
    fn near_lossless_respects_max_error_bound() {
        for near in [1u16, 3, 7] {
            let info8 = make_info(24, 32, 8, 8, 1, "1.2.840.10008.1.2.1");
            let orig8 = lcg_bytes(24 * 32, 99 + u64::from(near));
            let enc8 = encode_jpegls(&orig8, &info8, near).unwrap();
            let dec8 = decode_jpegls(&enc8).unwrap();
            for (&a, &b) in orig8.iter().zip(&dec8.pixels) {
                let diff = i32::from(a).abs_diff(i32::from(b));
                assert!(diff <= u32::from(near), "8-bit diff {diff} > {near}");
            }

            let info12 = make_info(16, 24, 16, 12, 1, "1.2.840.10008.1.2.1");
            let vals12: Vec<u16> = (0..16 * 24).map(|i| ((i * 257) % 4096) as u16).collect();
            let orig12: Vec<u8> = vals12.iter().flat_map(|v| v.to_le_bytes()).collect();
            let enc12 = encode_jpegls(&orig12, &info12, near).unwrap();
            let dec12 = decode_jpegls(&enc12).unwrap();
            for (a_chunk, b_chunk) in orig12
                .as_chunks::<2>()
                .0
                .iter()
                .zip(dec12.pixels.as_chunks::<2>().0.iter())
            {
                let a = u16::from_le_bytes([a_chunk[0], a_chunk[1]]);
                let b = u16::from_le_bytes([b_chunk[0], b_chunk[1]]);
                assert!(a.abs_diff(b) <= near, "12-bit diff {} > {near}", a.abs_diff(b));
            }
        }
    }

    #[test]
    fn bit_stuffing_around_ff_bytes_roundtrips_cleanly() {
        // Test the BitWriter/BitReader directly across arbitrary 0xFF sequences, including
        // ending immediately after emitting 0xFF.
        let mut buf = Vec::new();
        {
            let mut w = BitWriter::new(&mut buf);
            w.write_bits(0xFF, 8); // triggers stuffed 0
            w.write_bits(0b111_1111, 7); // fills remaining 7 bits -> 0x7F
            w.write_bits(0xFF, 8); // emits 0xFF right at the end before flush
            w.flush();
        }
        assert_eq!(buf, vec![0xFF, 0x7F, 0xFF, 0x00]);
        let mut r = BitReader::new(&buf, 0);
        assert_eq!(r.read_bits(8).unwrap(), 0xFF);
        assert_eq!(r.read_bits(7).unwrap(), 0b111_1111);
        assert_eq!(r.read_bits(8).unwrap(), 0xFF);
    }

    #[test]
    fn decode_custom_lse_thresholds_and_sample_interleaved_stream() {
        // Encode a lossless 8-bit frame, then inject an LSE (Id=1) with custom T1/T2/T3/RESET
        // by encoding with custom CodingParams directly and verifying decode_jpegls parses LSE.
        let info = make_info(8, 8, 8, 8, 1, "1.2.840.10008.1.2.1");
        let pixels = lcg_bytes(64, 777);
        let params = CodingParams::new(255, 0, Some(5), Some(12), Some(30), Some(32)).unwrap();

        let mut codestream = Vec::new();
        codestream.extend_from_slice(&[0xFF, MARKER_SOI]);
        codestream.extend_from_slice(&[0xFF, MARKER_SOF55, 0x00, 11, 8, 0, 8, 0, 8, 1, 1, 0x11, 0]);
        codestream.extend_from_slice(&[
            0xFF, MARKER_LSE, 0x00, 13, 1, 0, 255, 0, 5, 0, 12, 0, 30, 0, 32,
        ]);
        codestream.extend_from_slice(&[0xFF, MARKER_SOS, 0x00, 8, 1, 1, 0, 0, 0, 0]);

        let mut state = JpegLsState::new(params.range);
        let mut prev = vec![0i32; 8];
        let mut cur = vec![0i32; 8];
        let mut prev_0 = 0i32;
        let mut writer = BitWriter::new(&mut codestream);
        for row in pixels.as_chunks::<8>().0 {
            let raw: Vec<i32> = row.iter().map(|&b| i32::from(b)).collect();
            encode_line(
                &mut writer,
                &mut state,
                &params,
                0,
                &raw,
                (&prev, prev_0),
                &mut cur,
            );
            prev_0 = prev[0];
            std::mem::swap(&mut prev, &mut cur);
        }
        writer.flush();
        codestream.extend_from_slice(&[0xFF, MARKER_EOI]);

        let dec = decode_jpegls(&codestream).unwrap();
        assert_eq!(dec.pixels, pixels);
        // Ensure standard encode also handles the same frame.
        assert_eq!(decode_jpegls(&encode_jpegls(&pixels, &info, 0).unwrap()).unwrap().pixels, pixels);
    }

    #[test]
    fn malformed_streams_and_bad_params_return_bad_frame() {
        assert!(matches!(decode_jpegls(&[]), Err(CodecError::BadFrame(_))));
        assert!(matches!(
            decode_jpegls(&[0x00, 0x00, 0xFF, 0xD9]),
            Err(CodecError::BadFrame(_))
        ));
        // Missing EOI
        assert!(matches!(
            decode_jpegls(&[0xFF, 0xD8, 0xFF, 0xF7, 0x00, 11, 8, 0, 2, 0, 2, 1, 1, 0x11, 0]),
            Err(CodecError::BadFrame(_))
        ));
        // Truncated scan after valid header
        let info = make_info(8, 8, 8, 8, 1, "1.2.840.10008.1.2.1");
        let valid = encode_jpegls(&[42u8; 64], &info, 0).unwrap();
        assert!(matches!(
            decode_jpegls(&valid[..valid.len() - 4]),
            Err(CodecError::BadFrame(_))
        ));
        // NEAR out of range on encode
        assert!(matches!(
            encode_jpegls(&[0u8; 64], &info, 200),
            Err(CodecError::BadFrame(_))
        ));
        // Wrong input buffer length on encode
        assert!(matches!(
            encode_jpegls(&[0u8; 10], &info, 0),
            Err(CodecError::BadFrame(_))
        ));
    }
}
