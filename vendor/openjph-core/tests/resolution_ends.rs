//! `Codestream::resolution_ends` reports where each resolution's packets end.

use openjph_core::codestream::Codestream;
use openjph_core::file::{MemInfile, MemOutfile};
use openjph_core::types::{Point, Size};

const SOT: u16 = 0xFF90;
const EOC: u16 = 0xFFD9;

fn configure(cs: &mut Codestream, w: u32, h: u32, levels: u32, reversible: bool, tlm: bool) {
    let siz = cs.access_siz_mut();
    siz.set_image_extent(Point::new(w, h));
    siz.set_num_components(1);
    siz.set_comp_info(0, Point::new(1, 1), 12, false);
    siz.set_tile_size(Size::new(w, h));
    let cod = cs.access_cod_mut();
    cod.set_num_decomposition(levels);
    cod.set_block_dims(64, 64);
    cod.set_reversible(reversible);
    cod.set_color_transform(false);
    let _ = cod.set_progression_order("RPCL");
    if !reversible {
        cs.access_qcd_mut().set_delta(1.0 / 4096.0);
    }
    cs.set_planar(0);
    cs.request_tlm_marker(tlm);
}

/// Encode a 12-bit gradient with a little texture; return the codestream and
/// what `resolution_ends` said after `flush`.
fn encode_gradient(w: u32, h: u32, levels: u32, tlm: bool) -> (Vec<u8>, Option<Vec<usize>>) {
    encode_gradient_mode(w, h, levels, true, tlm)
}

fn encode_gradient_mode(
    w: u32,
    h: u32,
    levels: u32,
    reversible: bool,
    tlm: bool,
) -> (Vec<u8>, Option<Vec<usize>>) {
    let mut cs = Codestream::new();
    configure(&mut cs, w, h, levels, reversible, tlm);
    let mut out = MemOutfile::new();
    cs.write_headers(&mut out, &[]).unwrap();
    for y in 0..h {
        let line: Vec<i32> = (0..w)
            .map(|x| (((x * 3 + y * 5) % 4096) as i32 ^ ((x * y) % 7) as i32) & 0xFFF)
            .collect();
        cs.exchange(&line, 0).unwrap();
    }
    cs.flush(&mut out).unwrap();
    let ends = cs.resolution_ends();
    (out.get_data().to_vec(), ends)
}

fn decode_with_skip(bytes: &[u8], skip: u32, restrict_before_headers: bool) -> (u32, u32, Vec<Vec<i32>>) {
    let mut cs = Codestream::new();
    if restrict_before_headers && skip > 0 {
        cs.restrict_input_resolution(skip, skip);
    }
    let mut inp = MemInfile::new(bytes);
    cs.read_headers(&mut inp).unwrap();
    if !restrict_before_headers && skip > 0 {
        cs.restrict_input_resolution(skip, skip);
    }
    let recon_w = cs.access_siz().get_recon_width(0);
    let recon_h = cs.access_siz().get_recon_height(0);
    cs.create(&mut inp).unwrap();

    let mut rows = Vec::new();
    while let Some(row) = cs.pull(0) {
        rows.push(row);
    }
    (recon_w, recon_h, rows)
}

/// Offset of the SOT marker: walk the main header's marker segments.
fn main_header_len(bytes: &[u8]) -> usize {
    let mut pos = 2; // SOC
    loop {
        let marker = u16::from_be_bytes([bytes[pos], bytes[pos + 1]]);
        if marker == SOT {
            return pos;
        }
        let len = u16::from_be_bytes([bytes[pos + 2], bytes[pos + 3]]) as usize;
        pos += 2 + len;
    }
}

#[test]
fn ends_cover_every_resolution() {
    for tlm in [true, false] {
        let (bytes, ends) = encode_gradient(512, 512, 3, tlm);
        let ends = ends.expect("ends after flush");
        assert_eq!(ends.len(), 4);
        assert!(ends.windows(2).all(|w| w[0] < w[1]), "{ends:?}");
        assert_eq!(*ends.last().unwrap(), bytes.len());
        assert_eq!(&bytes[bytes.len() - 2..], &EOC.to_be_bytes());
        // the first resolution ends after the main header, SOT and SOD
        assert!(ends[0] > main_header_len(&bytes) + 12 + 2, "tlm={tlm}");
    }
}

#[test]
fn ends_none_before_flush() {
    assert_eq!(Codestream::new().resolution_ends(), None);
}

#[test]
fn zero_levels_has_one_end() {
    let (bytes, ends) = encode_gradient(32, 32, 0, true);
    assert_eq!(ends, Some(vec![bytes.len()]));
}

#[test]
fn restrict_input_resolution_full_codestream_reversible_and_irreversible() {
    for reversible in [true, false] {
        for (w, h, levels) in [(64, 64, 3), (37, 29, 3), (32, 32, 0)] {
            let (bytes, _) = encode_gradient_mode(w, h, levels, reversible, true);
            for skip in 0..=levels {
                let expected_w = w.div_ceil(1 << skip);
                let expected_h = h.div_ceil(1 << skip);

                let (rw_after, rh_after, rows_after) = decode_with_skip(&bytes, skip, false);
                assert_eq!((rw_after, rh_after), (expected_w, expected_h));
                assert_eq!(rows_after.len(), expected_h as usize);
                for row in &rows_after {
                    assert_eq!(row.len(), expected_w as usize);
                }

                // Calling restrict_input_resolution before read_headers produces identical rows.
                let (rw_before, rh_before, rows_before) = decode_with_skip(&bytes, skip, true);
                assert_eq!((rw_before, rh_before), (expected_w, expected_h));
                assert_eq!(rows_before, rows_after);
            }
        }
    }
}

#[test]
fn restrict_input_resolution_truncated_rpcl_prefixes() {
    for reversible in [true, false] {
        for (w, h, levels) in [(128, 96, 3), (37, 29, 3)] {
            let (bytes, ends) = encode_gradient_mode(w, h, levels, reversible, true);
            let ends = ends.expect("ends after flush");
            assert_eq!(ends.len(), (levels + 1) as usize);

            for (r, &end) in ends.iter().enumerate() {
                let skip = levels - r as u32;
                let expected_w = w.div_ceil(1 << skip);
                let expected_h = h.div_ceil(1 << skip);

                let (rw_full, rh_full, rows_full) = decode_with_skip(&bytes, skip, false);
                assert_eq!((rw_full, rh_full), (expected_w, expected_h));

                let prefix = &bytes[..end];
                let (rw_prefix, rh_prefix, rows_prefix) = decode_with_skip(prefix, skip, false);
                assert_eq!((rw_prefix, rh_prefix), (expected_w, expected_h));
                assert_eq!(rows_prefix.len(), expected_h as usize);
                for row in &rows_prefix {
                    assert_eq!(row.len(), expected_w as usize);
                }
                assert_eq!(
                    rows_prefix, rows_full,
                    "reversible={reversible} w={w} h={h} r={r} skip={skip}"
                );

                // Even if a prefix has trailing partial bytes from the next resolution,
                // decoding with `skip` stops cleanly at `r >= target_res`.
                if end + 5 < bytes.len() {
                    let partial = &bytes[..end + 5];
                    let (_, _, rows_partial) = decode_with_skip(partial, skip, false);
                    assert_eq!(rows_partial, rows_full);
                }
            }
        }
    }
}
