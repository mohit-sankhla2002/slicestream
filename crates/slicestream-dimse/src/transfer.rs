//! DIMSE C-MOVE / C-GET / C-STORE SCU retrieve identifier parsing, presentation-context
//! selection, compressed-to-uncompressed transcoding fallback, PDV framing, and
//! streaming dataset reads from [`BlobStore`].

use std::io::{self, BufReader, Cursor, Read, Seek, SeekFrom};

use bytes::Bytes;
use dicom_core::{DataElement, DicomValue, PrimitiveValue, Tag, VR};
use dicom_dictionary_std::{tags, uids};
use dicom_object::{FileMetaTable, InMemDicomObject};
use dicom_transfer_syntax_registry::{TransferSyntaxIndex, TransferSyntaxRegistry};
use dicom_ul::Pdu;
use dicom_ul::pdu::{
    PDataValue, PDataValueType, PresentationContextNegotiated, PresentationContextResultReason,
};
use futures_util::StreamExt;
use futures_util::stream::BoxStream;
use slicestream_codec::{EXPLICIT_VR_LE, transcode_frame};
use slicestream_core::FrameInfo;
use slicestream_store::{BlobHash, BlobKind, BlobStore, InstanceRef, RetrieveFilter};

const STATUS_INVALID_SOP_CLASS: u16 = 0x0122;
const STATUS_IDENTIFIER_DOES_NOT_MATCH: u16 = 0xA900;

/// Fast-path prefix size for parsing a Part-10 file meta group from a range read.
const META_PREFIX_BYTES: u64 = 65_536;
/// Default maximum PDV payload when peer max PDU is 0 (unlimited).
const UNLIMITED_PDV_PAYLOAD: usize = 65_536;
/// Minimum clamped PDV payload size.
const MIN_PDV_PAYLOAD: usize = 1024;
/// P-DATA-TF header (6) + PDV length (4) + context id (1) + message control header (1).
const PDATA_OVERHEAD_BYTES: usize = 12;

/// How an instance dataset is transferred over an accepted presentation context.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransferMode {
    /// Stream stored dataset bytes directly without decoding/re-encoding.
    Passthrough,
    /// Re-encode an uncompressed dataset to the negotiated target transfer syntax UID.
    Reencode(&'static str),
    /// Decode compressed pixel data to uncompressed native LE via
    /// [`slicestream_codec::transcode_frame`] and write the dataset in the
    /// negotiated uncompressed transfer syntax UID.
    Transcode(&'static str),
}

/// Parse a C-MOVE or C-GET SOP Class UID and identifier dataset into a [`RetrieveFilter`].
///
/// Returns `0x0122` for unsupported SOP classes and `0xA900` if `QueryRetrieveLevel`
/// is invalid/disallowed or if the level's unique key list is empty.
pub fn parse_retrieve_identifier(
    sop_class_uid: &str,
    ident: &InMemDicomObject,
) -> Result<RetrieveFilter, u16> {
    let uid = trim_uid(sop_class_uid);
    let is_patient_root = match uid {
        uids::PATIENT_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_MOVE
        | uids::PATIENT_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_GET => true,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_MOVE
        | uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_GET => false,
        _ => return Err(STATUS_INVALID_SOP_CLASS),
    };

    let level = ident
        .element(tags::QUERY_RETRIEVE_LEVEL)
        .ok()
        .and_then(|e| e.to_str().ok())
        .map(|s| trim_dicom(&s).to_ascii_uppercase())
        .ok_or(STATUS_IDENTIFIER_DOES_NOT_MATCH)?;

    match level.as_str() {
        "PATIENT" if is_patient_root => {}
        "STUDY" | "SERIES" | "IMAGE" => {}
        _ => return Err(STATUS_IDENTIFIER_DOES_NOT_MATCH),
    }

    let filter = RetrieveFilter {
        patient_ids: extract_multi_values(ident, tags::PATIENT_ID),
        study_uids: extract_multi_values(ident, tags::STUDY_INSTANCE_UID),
        series_uids: extract_multi_values(ident, tags::SERIES_INSTANCE_UID),
        sop_uids: extract_multi_values(ident, tags::SOP_INSTANCE_UID),
    };

    let valid = match level.as_str() {
        "PATIENT" => !filter.patient_ids.is_empty(),
        "STUDY" => !filter.study_uids.is_empty(),
        "SERIES" => !filter.series_uids.is_empty(),
        "IMAGE" => !filter.sop_uids.is_empty(),
        _ => false,
    };
    if !valid {
        return Err(STATUS_IDENTIFIER_DOES_NOT_MATCH);
    }

    Ok(filter)
}

/// Select an accepted presentation context and [`TransferMode`] for `sop_class_uid`
/// given the instance's `stored_ts`.
///
/// Prefers an exact transfer-syntax match (`Passthrough`). If `stored_ts` is
/// uncompressed, falls back to Explicit VR Little Endian, then Implicit VR Little
/// Endian (`Reencode`). If `stored_ts` is a supported compressed transfer syntax
/// (HTJ2K, JPEG-LS, JPEG 2000, JPEG, JPEG Lossless, RLE), falls back to Explicit
/// VR Little Endian, then Implicit VR Little Endian (`Transcode`).
pub fn select_presentation_context(
    contexts: &[PresentationContextNegotiated],
    sop_class_uid: &str,
    stored_ts: &str,
) -> Option<(u8, TransferMode)> {
    let target_sop = trim_uid(sop_class_uid);
    let stored_ts = trim_uid(stored_ts);

    let accepted = |pc: &&PresentationContextNegotiated| {
        pc.reason == PresentationContextResultReason::Acceptance
            && trim_uid(&pc.abstract_syntax) == target_sop
    };

    if let Some(pc) = contexts
        .iter()
        .filter(accepted)
        .find(|pc| trim_uid(&pc.transfer_syntax) == stored_ts)
    {
        return Some((pc.id, TransferMode::Passthrough));
    }

    let make_mode: fn(&'static str) -> TransferMode = if is_uncompressed_ts(stored_ts) {
        TransferMode::Reencode
    } else if is_transcodable_compressed_ts(stored_ts) {
        TransferMode::Transcode
    } else {
        return None;
    };

    if let Some(pc) = contexts
        .iter()
        .filter(accepted)
        .find(|pc| trim_uid(&pc.transfer_syntax) == uids::EXPLICIT_VR_LITTLE_ENDIAN)
    {
        return Some((pc.id, make_mode(uids::EXPLICIT_VR_LITTLE_ENDIAN)));
    }

    if let Some(pc) = contexts
        .iter()
        .filter(accepted)
        .find(|pc| trim_uid(&pc.transfer_syntax) == uids::IMPLICIT_VR_LITTLE_ENDIAN)
    {
        return Some((pc.id, make_mode(uids::IMPLICIT_VR_LITTLE_ENDIAN)));
    }

    None
}

/// Compute the maximum PDV data payload size for a peer's negotiated `max_pdu_length`.
pub fn max_pdv_payload(peer_max_pdu: u32) -> usize {
    if peer_max_pdu == 0 {
        UNLIMITED_PDV_PAYLOAD
    } else {
        (peer_max_pdu as usize)
            .saturating_sub(PDATA_OVERHEAD_BYTES)
            .max(MIN_PDV_PAYLOAD)
    }
}

/// Split `bytes` into `Pdu::PData` PDUs of at most `max_payload` bytes.
///
/// Only the final PDV has `is_last = true`. Empty `bytes` produces a single
/// `Pdu::PData` containing an empty PDV with `is_last = true`.
pub fn pdv_chunks(
    pc_id: u8,
    value_type: PDataValueType,
    bytes: &[u8],
    max_payload: usize,
) -> Vec<Pdu> {
    if bytes.is_empty() {
        return vec![Pdu::PData {
            data: vec![PDataValue {
                presentation_context_id: pc_id,
                value_type,
                is_last: true,
                data: Vec::new(),
            }],
        }];
    }

    let step = max_payload.max(1);
    let total_chunks = bytes.len().div_ceil(step);
    bytes
        .chunks(step)
        .enumerate()
        .map(|(idx, chunk)| Pdu::PData {
            data: vec![PDataValue {
                presentation_context_id: pc_id,
                value_type: value_type.clone(),
                is_last: idx + 1 == total_chunks,
                data: chunk.to_vec(),
            }],
        })
        .collect()
}

/// Determine the `(dataset_offset, total_size)` of a Part-10 DICOM blob in `blobs`.
///
/// Reads up to 64 KiB via `read_range` and parses [`FileMetaTable`] in memory; if
/// the meta header exceeds 64 KiB, falls back to [`BlobStore::local_file`] and
/// parses via a `BufReader<File>` on a blocking task.
pub async fn part10_dataset_offset(blobs: &BlobStore, hash: &BlobHash) -> io::Result<(u64, u64)> {
    let total = blobs.head_size(hash, BlobKind::Dicom).await?;
    let prefix_len = total.min(META_PREFIX_BYTES);
    let prefix = blobs
        .read_range(hash, BlobKind::Dicom, 0, prefix_len)
        .await?;

    if let Some(pos) = parse_meta_prefix_offset(&prefix) {
        return Ok((pos, total));
    }

    let local = blobs.local_file(hash, BlobKind::Dicom).await?;
    let pos = tokio::task::spawn_blocking(move || -> io::Result<u64> {
        let mut file = std::fs::File::open(local.path())?;
        let mut head = [0u8; 132];
        let n = file.read(&mut head)?;
        file.seek(SeekFrom::Start(0))?;
        let mut reader = BufReader::new(file);
        if n >= 132 && &head[128..132] == b"DICM" {
            reader.seek(SeekFrom::Start(128))?;
            FileMetaTable::from_reader(&mut reader).map_err(io::Error::other)?;
        } else if n >= 4 && &head[0..4] == b"DICM" {
            FileMetaTable::from_reader(&mut reader).map_err(io::Error::other)?;
        } else {
            let mut prefixed = Cursor::new(b"DICM").chain(&mut reader);
            FileMetaTable::from_reader(&mut prefixed).map_err(io::Error::other)?;
        }
        let pos = reader.stream_position()?;
        drop(local);
        Ok(pos)
    })
    .await
    .map_err(io::Error::other)??;

    Ok((pos, total))
}

fn parse_meta_prefix_offset(prefix: &[u8]) -> Option<u64> {
    let mut cursor = Cursor::new(prefix);
    if prefix.len() >= 132 && &prefix[128..132] == b"DICM" {
        cursor.set_position(128);
        FileMetaTable::from_reader(&mut cursor).ok()?;
    } else if prefix.len() >= 4 && &prefix[0..4] == b"DICM" {
        FileMetaTable::from_reader(&mut cursor).ok()?;
    } else {
        let mut prefixed = Cursor::new(b"DICM").chain(&mut cursor);
        FileMetaTable::from_reader(&mut prefixed).ok()?;
    }
    Some(cursor.position())
}

/// Stream an instance's dataset bytes (without the Part-10 preamble or meta header)
/// according to `mode`.
pub async fn read_instance_dataset_stream(
    blobs: &BlobStore,
    inst: &InstanceRef,
    mode: TransferMode,
) -> io::Result<BoxStream<'static, io::Result<Bytes>>> {
    match mode {
        TransferMode::Passthrough => {
            let (offset, total) = part10_dataset_offset(blobs, &inst.blob).await?;
            blobs
                .read_range_stream(&inst.blob, BlobKind::Dicom, offset, total - offset)
                .await
        }
        TransferMode::Reencode(target_ts) => {
            let local = blobs.local_file(&inst.blob, BlobKind::Dicom).await?;
            let buf = tokio::task::spawn_blocking(move || -> io::Result<Vec<u8>> {
                let obj = dicom_object::open_file(local.path()).map_err(io::Error::other)?;
                let ts = TransferSyntaxRegistry.get(target_ts).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("unknown transfer syntax {target_ts}"),
                    )
                })?;
                let mut buf = Vec::new();
                obj.write_dataset_with_ts(&mut buf, ts)
                    .map_err(io::Error::other)?;
                drop(local);
                Ok(buf)
            })
            .await
            .map_err(io::Error::other)??;
            Ok(futures_util::stream::once(std::future::ready(Ok(Bytes::from(buf)))).boxed())
        }
        TransferMode::Transcode(target_ts) => {
            let local = blobs.local_file(&inst.blob, BlobKind::Dicom).await?;
            let stored_ts = inst.transfer_syntax.clone();
            let frame_info = inst.frame_info.clone();
            let number_of_frames = inst.number_of_frames.max(1);
            let buf = tokio::task::spawn_blocking(move || -> io::Result<Vec<u8>> {
                let mut obj = dicom_object::open_file(local.path()).map_err(io::Error::other)?;
                transcode_object_to_uncompressed(
                    &mut obj,
                    &stored_ts,
                    frame_info.as_ref(),
                    number_of_frames,
                )?;
                let ts = TransferSyntaxRegistry.get(target_ts).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("unknown transfer syntax {target_ts}"),
                    )
                })?;
                let mut buf = Vec::new();
                obj.write_dataset_with_ts(&mut buf, ts)
                    .map_err(io::Error::other)?;
                drop(local);
                Ok(buf)
            })
            .await
            .map_err(io::Error::other)??;
            Ok(futures_util::stream::once(std::future::ready(Ok(Bytes::from(buf)))).boxed())
        }
    }
}

/// Decode encapsulated compressed pixel data in `obj` to native little-endian
/// pixel data in place so `obj` can be serialized in Explicit/Implicit VR LE.
fn transcode_object_to_uncompressed(
    obj: &mut InMemDicomObject,
    stored_ts: &str,
    indexed_info: Option<&FrameInfo>,
    number_of_frames: u32,
) -> io::Result<()> {
    let Ok(pixel_elem) = obj.element(tags::PIXEL_DATA) else {
        // Non-image object with no PixelData: nothing to decode.
        return Ok(());
    };

    let frames_encoded: Vec<Vec<u8>> = match pixel_elem.value() {
        DicomValue::PixelSequence(seq) => extract_encapsulated_frames(
            seq.offset_table(),
            seq.fragments(),
            number_of_frames as usize,
        )?,
        DicomValue::Primitive(_) => {
            // Already native pixel data.
            return Ok(());
        }
        DicomValue::Sequence(_) => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unexpected DICOM sequence value in PixelData",
            ));
        }
    };

    let mut info = match indexed_info {
        Some(fi) => fi.clone(),
        None => frame_info_from_object(obj, stored_ts)?,
    };
    info.transfer_syntax = trim_uid(stored_ts).to_owned();

    let mut native_pixels = Vec::new();
    for (idx, frame) in frames_encoded.iter().enumerate() {
        let decoded = transcode_frame(frame, &info, EXPLICIT_VR_LE, 100).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("transcode frame {idx} from {stored_ts} failed: {e}"),
            )
        })?;
        native_pixels.extend_from_slice(&decoded);
    }

    if info.bits_allocated > 8 {
        if native_pixels.len() % 2 != 0 {
            native_pixels.push(0);
        }
        let words: Vec<u16> = native_pixels
            .as_chunks::<2>()
            .0
            .iter()
            .map(|&c| u16::from_le_bytes(c))
            .collect();
        obj.put(DataElement::new(
            tags::PIXEL_DATA,
            VR::OW,
            PrimitiveValue::U16(words.into()),
        ));
    } else {
        if native_pixels.len() % 2 != 0 {
            native_pixels.push(0);
        }
        obj.put(DataElement::new(
            tags::PIXEL_DATA,
            VR::OB,
            PrimitiveValue::U8(native_pixels.into()),
        ));
    }

    // Decoded JPEG/J2K/HTJ2K RGB output is interleaved RGB.
    if info.samples_per_pixel == 3 {
        let pi = info.photometric_interpretation.trim();
        if pi.starts_with("YBR_") {
            obj.put(DataElement::new(
                tags::PHOTOMETRIC_INTERPRETATION,
                VR::CS,
                PrimitiveValue::from("RGB"),
            ));
        }
        obj.put(DataElement::new(
            tags::PLANAR_CONFIGURATION,
            VR::US,
            PrimitiveValue::from(0u16),
        ));
    }

    let _ = obj.remove_element(tags::EXTENDED_OFFSET_TABLE);
    let _ = obj.remove_element(tags::EXTENDED_OFFSET_TABLE_LENGTHS);
    Ok(())
}

fn extract_encapsulated_frames(
    offset_table: &[u32],
    fragments: &[Vec<u8>],
    n_frames: usize,
) -> io::Result<Vec<Vec<u8>>> {
    if fragments.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "encapsulated PixelData contains no fragments",
        ));
    }
    let n_frames = n_frames.max(1);
    if n_frames == 1 {
        let mut combined = Vec::new();
        for frag in fragments {
            combined.extend_from_slice(frag);
        }
        return Ok(vec![combined]);
    }
    if offset_table.len() == n_frames {
        // Compute byte offset of each fragment item from the start of fragment 0.
        // Each item has an 8-byte header (4-byte item tag + 4-byte length).
        let mut frag_offsets = Vec::with_capacity(fragments.len());
        let mut cursor = 0u64;
        for frag in fragments {
            frag_offsets.push(cursor);
            cursor = cursor.saturating_add(8).saturating_add(frag.len() as u64);
        }
        let mut starts = Vec::with_capacity(n_frames);
        let mut valid = true;
        for &off in offset_table {
            if let Ok(idx) = frag_offsets.binary_search(&u64::from(off)) {
                starts.push(idx);
            } else {
                valid = false;
                break;
            }
        }
        if valid && starts.first() == Some(&0) && !starts.windows(2).any(|w| w[0] >= w[1]) {
            let mut out = Vec::with_capacity(n_frames);
            for (k, &start) in starts.iter().enumerate() {
                let end = starts.get(k + 1).copied().unwrap_or(fragments.len());
                let mut frame = Vec::new();
                for frag in &fragments[start..end] {
                    frame.extend_from_slice(frag);
                }
                out.push(frame);
            }
            return Ok(out);
        }
    }
    if fragments.len() == n_frames {
        return Ok(fragments.to_vec());
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        format!(
            "cannot map {} encapsulated fragments into {} frames without a valid offset table",
            fragments.len(),
            n_frames
        ),
    ))
}

fn frame_info_from_object(obj: &InMemDicomObject, stored_ts: &str) -> io::Result<FrameInfo> {
    let get_u16 = |tag: Tag, name: &str| -> io::Result<u16> {
        obj.element(tag)
            .ok()
            .and_then(|e| e.to_int::<u16>().ok())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("missing or invalid {name} for transcoding"),
                )
            })
    };
    let rows = get_u16(tags::ROWS, "Rows")?;
    let columns = get_u16(tags::COLUMNS, "Columns")?;
    let bits_allocated = get_u16(tags::BITS_ALLOCATED, "BitsAllocated")?;
    let bits_stored = get_u16(tags::BITS_STORED, "BitsStored").unwrap_or(bits_allocated);
    let samples_per_pixel = get_u16(tags::SAMPLES_PER_PIXEL, "SamplesPerPixel").unwrap_or(1);
    let pixel_representation =
        get_u16(tags::PIXEL_REPRESENTATION, "PixelRepresentation").unwrap_or(0);
    let photometric_interpretation = obj
        .element(tags::PHOTOMETRIC_INTERPRETATION)
        .ok()
        .and_then(|e| e.to_str().ok())
        .map(|s| trim_dicom(&s).to_owned())
        .unwrap_or_else(|| "MONOCHROME2".to_owned());

    Ok(FrameInfo {
        rows,
        columns,
        bits_allocated,
        bits_stored,
        samples_per_pixel,
        pixel_representation,
        photometric_interpretation,
        transfer_syntax: trim_uid(stored_ts).to_owned(),
        rescale_slope: 1.0,
        rescale_intercept: 0.0,
        window_center: None,
        window_width: None,
    })
}

/// Build the C-MOVE / C-GET final response dataset carrying `(0008,0058)`
/// `FailedSOPInstanceUIDList`.
pub fn failed_sop_dataset(failed_uids: &[String]) -> InMemDicomObject {
    let elem = if failed_uids.is_empty() {
        DataElement::empty(tags::FAILED_SOP_INSTANCE_UID_LIST, VR::UI)
    } else {
        DataElement::new(
            tags::FAILED_SOP_INSTANCE_UID_LIST,
            VR::UI,
            PrimitiveValue::Strs(failed_uids.iter().cloned().collect()),
        )
    };
    InMemDicomObject::from_element_iter([elem])
}

fn is_uncompressed_ts(ts: &str) -> bool {
    matches!(
        ts,
        uids::IMPLICIT_VR_LITTLE_ENDIAN
            | uids::EXPLICIT_VR_LITTLE_ENDIAN
            | uids::DEFLATED_EXPLICIT_VR_LITTLE_ENDIAN
            | "1.2.840.10008.1.2.2"
    )
}

fn is_transcodable_compressed_ts(ts: &str) -> bool {
    matches!(
        ts,
        uids::RLE_LOSSLESS
            | "1.2.840.10008.1.2.4.50"
            | "1.2.840.10008.1.2.4.51"
            | "1.2.840.10008.1.2.4.57"
            | "1.2.840.10008.1.2.4.70"
            | "1.2.840.10008.1.2.4.80"
            | "1.2.840.10008.1.2.4.81"
            | "1.2.840.10008.1.2.4.90"
            | "1.2.840.10008.1.2.4.91"
            | "1.2.840.10008.1.2.4.201"
            | "1.2.840.10008.1.2.4.202"
            | "1.2.840.10008.1.2.4.203"
    )
}

fn extract_multi_values(ident: &InMemDicomObject, tag: Tag) -> Vec<String> {
    let Ok(elem) = ident.element(tag) else {
        return Vec::new();
    };
    if let Ok(strs) = elem.strings() {
        return strs
            .iter()
            .flat_map(|s| s.split('\\'))
            .map(trim_dicom)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
    }
    let Ok(raw) = elem.to_str() else {
        return Vec::new();
    };
    raw.split('\\')
        .map(trim_dicom)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

fn trim_uid(uid: &str) -> &str {
    uid.trim_end_matches(['\0', ' '])
}

fn trim_dicom(s: &str) -> &str {
    s.trim_matches(|c: char| c == '\0' || c.is_whitespace())
}

#[cfg(test)]
mod tests {
    use super::*;
    use dicom_core::value::PixelFragmentSequence;
    use dicom_object::FileMetaTableBuilder;
    use dicom_transfer_syntax_registry::entries::{
        EXPLICIT_VR_LITTLE_ENDIAN, IMPLICIT_VR_LITTLE_ENDIAN,
    };
    use slicestream_store::{BlobHash, BlobKind, StorageConfig};

    fn str_elem(tag: Tag, vr: VR, val: &str) -> DataElement<InMemDicomObject> {
        DataElement::new(tag, vr, PrimitiveValue::from(val))
    }

    #[test]
    fn parse_retrieve_identifier_patient_and_study_root() {
        let patient_req = InMemDicomObject::from_element_iter([
            str_elem(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "PATIENT"),
            str_elem(tags::PATIENT_ID, VR::LO, "P1\\P2"),
        ]);
        let filter = parse_retrieve_identifier(
            uids::PATIENT_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_MOVE,
            &patient_req,
        )
        .unwrap();
        assert_eq!(filter.patient_ids, vec!["P1", "P2"]);

        // PATIENT level disallowed on Study Root.
        assert_eq!(
            parse_retrieve_identifier(
                uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_GET,
                &patient_req,
            )
            .unwrap_err(),
            0xA900
        );

        let study_req = InMemDicomObject::from_element_iter([
            str_elem(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "STUDY"),
            str_elem(tags::STUDY_INSTANCE_UID, VR::UI, "1.2.3\\1.2.4\0"),
        ]);
        let filter = parse_retrieve_identifier(
            uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_MOVE,
            &study_req,
        )
        .unwrap();
        assert_eq!(filter.study_uids, vec!["1.2.3", "1.2.4"]);

        let series_req = InMemDicomObject::from_element_iter([
            str_elem(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "SERIES"),
            str_elem(tags::STUDY_INSTANCE_UID, VR::UI, "1.2.3"),
            str_elem(tags::SERIES_INSTANCE_UID, VR::UI, "1.2.3.4"),
        ]);
        let filter = parse_retrieve_identifier(
            uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_GET,
            &series_req,
        )
        .unwrap();
        assert_eq!(filter.series_uids, vec!["1.2.3.4"]);

        let image_req = InMemDicomObject::from_element_iter([
            str_elem(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "IMAGE"),
            DataElement::new(
                tags::SOP_INSTANCE_UID,
                VR::UI,
                PrimitiveValue::Strs(
                    ["1.2.3.4.5".into(), "1.2.3.4.6".into()]
                        .into_iter()
                        .collect(),
                ),
            ),
        ]);
        let filter = parse_retrieve_identifier(
            uids::PATIENT_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_GET,
            &image_req,
        )
        .unwrap();
        assert_eq!(filter.sop_uids, vec!["1.2.3.4.5", "1.2.3.4.6"]);
    }

    #[test]
    fn parse_retrieve_identifier_rejects_invalid_cases() {
        let valid_study = InMemDicomObject::from_element_iter([
            str_elem(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "STUDY"),
            str_elem(tags::STUDY_INSTANCE_UID, VR::UI, "1.2.3"),
        ]);
        assert_eq!(
            parse_retrieve_identifier(uids::VERIFICATION, &valid_study).unwrap_err(),
            0x0122
        );

        let missing_uid = InMemDicomObject::from_element_iter([str_elem(
            tags::QUERY_RETRIEVE_LEVEL,
            VR::CS,
            "SERIES",
        )]);
        assert_eq!(
            parse_retrieve_identifier(
                uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_MOVE,
                &missing_uid,
            )
            .unwrap_err(),
            0xA900
        );

        let bad_level = InMemDicomObject::from_element_iter([
            str_elem(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "UNKNOWN"),
            str_elem(tags::STUDY_INSTANCE_UID, VR::UI, "1.2.3"),
        ]);
        assert_eq!(
            parse_retrieve_identifier(
                uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_MOVE,
                &bad_level,
            )
            .unwrap_err(),
            0xA900
        );
    }

    #[test]
    fn select_presentation_context_prefers_passthrough_reencode_and_transcode_fallback() {
        let contexts = vec![
            PresentationContextNegotiated {
                id: 1,
                reason: PresentationContextResultReason::AbstractSyntaxNotSupported,
                abstract_syntax: uids::CT_IMAGE_STORAGE.into(),
                transfer_syntax: uids::EXPLICIT_VR_LITTLE_ENDIAN.into(),
            },
            PresentationContextNegotiated {
                id: 3,
                reason: PresentationContextResultReason::Acceptance,
                abstract_syntax: uids::CT_IMAGE_STORAGE.into(),
                transfer_syntax: uids::IMPLICIT_VR_LITTLE_ENDIAN.into(),
            },
            PresentationContextNegotiated {
                id: 5,
                reason: PresentationContextResultReason::Acceptance,
                abstract_syntax: format!("{}\0", uids::CT_IMAGE_STORAGE),
                transfer_syntax: format!("{} ", uids::EXPLICIT_VR_LITTLE_ENDIAN),
            },
        ];

        assert_eq!(
            select_presentation_context(
                &contexts,
                uids::CT_IMAGE_STORAGE,
                uids::EXPLICIT_VR_LITTLE_ENDIAN
            ),
            Some((5, TransferMode::Passthrough))
        );
        assert_eq!(
            select_presentation_context(
                &contexts,
                uids::CT_IMAGE_STORAGE,
                uids::IMPLICIT_VR_LITTLE_ENDIAN
            ),
            Some((3, TransferMode::Passthrough))
        );
        // Uncompressed Explicit VR BE falls back to Explicit VR LE (pc 5) first.
        assert_eq!(
            select_presentation_context(&contexts, uids::CT_IMAGE_STORAGE, "1.2.840.10008.1.2.2"),
            Some((5, TransferMode::Reencode(uids::EXPLICIT_VR_LITTLE_ENDIAN)))
        );
        // Supported compressed transfer syntaxes fall back to Transcode -> Explicit VR LE.
        for compressed in [
            uids::RLE_LOSSLESS,
            slicestream_codec::HTJ2K_RPCL,
            slicestream_codec::JPEGLS_LOSSLESS,
            slicestream_codec::J2K_LOSSLESS,
            slicestream_codec::JPEG_BASELINE,
        ] {
            assert_eq!(
                select_presentation_context(&contexts, uids::CT_IMAGE_STORAGE, compressed),
                Some((5, TransferMode::Transcode(uids::EXPLICIT_VR_LITTLE_ENDIAN)))
            );
        }
        // Unsupported compressed TS (e.g. MPEG2) still returns None.
        assert_eq!(
            select_presentation_context(
                &contexts,
                uids::CT_IMAGE_STORAGE,
                "1.2.840.10008.1.2.4.100"
            ),
            None
        );

        // Only Implicit VR LE accepted -> falls back to Implicit VR LE for both Reencode and Transcode.
        let implicit_only = vec![contexts[1].clone()];
        assert_eq!(
            select_presentation_context(
                &implicit_only,
                uids::CT_IMAGE_STORAGE,
                uids::EXPLICIT_VR_LITTLE_ENDIAN
            ),
            Some((3, TransferMode::Reencode(uids::IMPLICIT_VR_LITTLE_ENDIAN)))
        );
        assert_eq!(
            select_presentation_context(&implicit_only, uids::CT_IMAGE_STORAGE, uids::RLE_LOSSLESS),
            Some((3, TransferMode::Transcode(uids::IMPLICIT_VR_LITTLE_ENDIAN)))
        );
    }

    #[test]
    fn pdv_payload_and_chunking() {
        assert_eq!(max_pdv_payload(0), 65_536);
        assert_eq!(max_pdv_payload(100), 1024);
        assert_eq!(max_pdv_payload(16_384), 16_372);

        let empty_pdus = pdv_chunks(3, PDataValueType::Data, &[], 1024);
        assert_eq!(empty_pdus.len(), 1);
        match &empty_pdus[0] {
            Pdu::PData { data } => {
                assert_eq!(data.len(), 1);
                assert_eq!(data[0].presentation_context_id, 3);
                assert!(data[0].is_last);
                assert!(data[0].data.is_empty());
            }
            other => panic!("unexpected {other:?}"),
        }

        let payload = b"abcdefghij";
        let pdus = pdv_chunks(5, PDataValueType::Data, payload, 4);
        assert_eq!(pdus.len(), 3);
        let mut reassembled = Vec::new();
        for (i, pdu) in pdus.iter().enumerate() {
            match pdu {
                Pdu::PData { data } => {
                    assert_eq!(data.len(), 1);
                    assert_eq!(data[0].presentation_context_id, 5);
                    assert_eq!(data[0].is_last, i == 2);
                    reassembled.extend_from_slice(&data[0].data);
                }
                other => panic!("unexpected {other:?}"),
            }
        }
        assert_eq!(reassembled, payload);
    }

    async fn commit_bytes(blobs: &BlobStore, bytes: &[u8]) -> BlobHash {
        let mut temp = blobs.create_temp(1 << 20).unwrap();
        temp.write_chunk(bytes).await.unwrap();
        let spooled = temp.finish().await.unwrap();
        blobs.commit(spooled, BlobKind::Dicom).await.unwrap()
    }

    #[tokio::test]
    async fn read_instance_dataset_stream_transcodes_compressed_rle_and_htj2k() {
        let dir = tempfile::tempdir().unwrap();
        let blobs = BlobStore::open(&StorageConfig {
            root: dir.path().join("store"),
            ..StorageConfig::default()
        })
        .unwrap();

        let rows = 16u16;
        let cols = 16u16;
        let pixels_u16: Vec<u16> = (0..usize::from(rows) * usize::from(cols))
            .map(|i| (i * 17) as u16)
            .collect();
        let raw_le: Vec<u8> = pixels_u16.iter().flat_map(|v| v.to_le_bytes()).collect();
        let raw_info = FrameInfo {
            rows,
            columns: cols,
            bits_allocated: 16,
            bits_stored: 16,
            samples_per_pixel: 1,
            pixel_representation: 0,
            photometric_interpretation: "MONOCHROME2".into(),
            transfer_syntax: EXPLICIT_VR_LE.into(),
            rescale_slope: 1.0,
            rescale_intercept: 0.0,
            window_center: None,
            window_width: None,
        };

        for target_compressed_ts in [
            slicestream_codec::RLE_LOSSLESS,
            slicestream_codec::HTJ2K_RPCL,
        ] {
            let compressed =
                transcode_frame(&raw_le, &raw_info, target_compressed_ts, 100).unwrap();
            let mut obj = InMemDicomObject::from_element_iter([
                str_elem(tags::SOP_CLASS_UID, VR::UI, uids::CT_IMAGE_STORAGE),
                str_elem(tags::SOP_INSTANCE_UID, VR::UI, "1.2.3.4.99"),
                DataElement::new(tags::ROWS, VR::US, PrimitiveValue::from(rows)),
                DataElement::new(tags::COLUMNS, VR::US, PrimitiveValue::from(cols)),
                DataElement::new(tags::BITS_ALLOCATED, VR::US, PrimitiveValue::from(16u16)),
                DataElement::new(tags::BITS_STORED, VR::US, PrimitiveValue::from(16u16)),
                DataElement::new(tags::HIGH_BIT, VR::US, PrimitiveValue::from(15u16)),
                DataElement::new(tags::SAMPLES_PER_PIXEL, VR::US, PrimitiveValue::from(1u16)),
                DataElement::new(
                    tags::PIXEL_REPRESENTATION,
                    VR::US,
                    PrimitiveValue::from(0u16),
                ),
                str_elem(tags::PHOTOMETRIC_INTERPRETATION, VR::CS, "MONOCHROME2"),
            ]);
            obj.put(DataElement::new(
                tags::PIXEL_DATA,
                VR::OB,
                DicomValue::PixelSequence(PixelFragmentSequence::new(vec![], vec![compressed])),
            ));

            let meta = FileMetaTableBuilder::new()
                .media_storage_sop_class_uid(uids::CT_IMAGE_STORAGE)
                .media_storage_sop_instance_uid("1.2.3.4.99")
                .transfer_syntax(target_compressed_ts)
                .build()
                .unwrap();
            let file_obj = obj.with_exact_meta(meta);
            let mut part10 = Vec::new();
            file_obj.write_all(&mut part10).unwrap();

            let hash = commit_bytes(&blobs, &part10).await;
            let inst = InstanceRef {
                id: 1,
                study_uid: "1.2.3".into(),
                series_uid: "1.2.3.4".into(),
                sop_uid: "1.2.3.4.99".into(),
                sop_class_uid: uids::CT_IMAGE_STORAGE.into(),
                blob: hash,
                transfer_syntax: target_compressed_ts.into(),
                number_of_frames: 1,
                frame_info: Some(FrameInfo {
                    transfer_syntax: target_compressed_ts.into(),
                    ..raw_info.clone()
                }),
                scanned: true,
            };

            let mut stream = read_instance_dataset_stream(
                &blobs,
                &inst,
                TransferMode::Transcode(uids::EXPLICIT_VR_LITTLE_ENDIAN),
            )
            .await
            .unwrap();
            let mut out = Vec::new();
            while let Some(chunk) = stream.next().await {
                out.extend_from_slice(&chunk.unwrap());
            }

            let decoded_obj = InMemDicomObject::read_dataset_with_ts(
                &out[..],
                &EXPLICIT_VR_LITTLE_ENDIAN.erased(),
            )
            .unwrap();
            let decoded_pixels = decoded_obj
                .element(tags::PIXEL_DATA)
                .unwrap()
                .to_bytes()
                .unwrap();
            assert_eq!(decoded_pixels.as_ref(), raw_le.as_slice());
        }
    }

    #[tokio::test]
    async fn part10_dataset_offset_standard_no_preamble_and_large_meta() {
        let dir = tempfile::tempdir().unwrap();
        let blobs = BlobStore::open(&StorageConfig {
            root: dir.path().join("store"),
            ..StorageConfig::default()
        })
        .unwrap();

        let ds = InMemDicomObject::from_element_iter([
            str_elem(tags::SOP_CLASS_UID, VR::UI, uids::CT_IMAGE_STORAGE),
            str_elem(tags::SOP_INSTANCE_UID, VR::UI, "1.2.3.4"),
        ]);
        let mut ds_bytes = Vec::new();
        ds.write_dataset_with_ts(&mut ds_bytes, &EXPLICIT_VR_LITTLE_ENDIAN.erased())
            .unwrap();

        // 1. Standard Part-10 with 128-byte preamble + DICM.
        let meta = FileMetaTableBuilder::new()
            .media_storage_sop_class_uid(uids::CT_IMAGE_STORAGE)
            .media_storage_sop_instance_uid("1.2.3.4")
            .transfer_syntax(uids::EXPLICIT_VR_LITTLE_ENDIAN)
            .build()
            .unwrap();
        let mut part10 = Vec::new();
        part10.extend_from_slice(&[0u8; 128]);
        part10.extend_from_slice(b"DICM");
        meta.write(&mut part10).unwrap();
        let expected_offset = part10.len() as u64;
        part10.extend_from_slice(&ds_bytes);

        let hash1 = commit_bytes(&blobs, &part10).await;
        let (offset1, total1) = part10_dataset_offset(&blobs, &hash1).await.unwrap();
        assert_eq!(offset1, expected_offset);
        assert_eq!(total1, part10.len() as u64);
        assert_eq!(&part10[offset1 as usize..], ds_bytes.as_slice());

        // 2. Meta table without 128-byte preamble.
        let mut no_preamble = Vec::new();
        meta.write(&mut no_preamble).unwrap();
        let expected_no_pre = no_preamble.len() as u64;
        no_preamble.extend_from_slice(&ds_bytes);

        let hash2 = commit_bytes(&blobs, &no_preamble).await;
        let (offset2, total2) = part10_dataset_offset(&blobs, &hash2).await.unwrap();
        assert_eq!(offset2, expected_no_pre);
        assert_eq!(total2, no_preamble.len() as u64);
        assert_eq!(&no_preamble[offset2 as usize..], ds_bytes.as_slice());

        // 3. Large meta header (> 64 KiB) exercising the local_file fallback.
        let big_private = vec![0xAAu8; 70_000];
        let large_meta = FileMetaTableBuilder::new()
            .media_storage_sop_class_uid(uids::CT_IMAGE_STORAGE)
            .media_storage_sop_instance_uid("1.2.3.4")
            .transfer_syntax(uids::EXPLICIT_VR_LITTLE_ENDIAN)
            .private_information_creator_uid("1.2.3.99")
            .private_information(big_private)
            .build()
            .unwrap();
        let mut large_part10 = Vec::new();
        large_part10.extend_from_slice(&[0u8; 128]);
        large_part10.extend_from_slice(b"DICM");
        large_meta.write(&mut large_part10).unwrap();
        let expected_large = large_part10.len() as u64;
        assert!(expected_large > META_PREFIX_BYTES);
        large_part10.extend_from_slice(&ds_bytes);

        let hash3 = commit_bytes(&blobs, &large_part10).await;
        let (offset3, total3) = part10_dataset_offset(&blobs, &hash3).await.unwrap();
        assert_eq!(offset3, expected_large);
        assert_eq!(total3, large_part10.len() as u64);
        assert_eq!(&large_part10[offset3 as usize..], ds_bytes.as_slice());
    }

    #[test]
    fn failed_sop_dataset_roundtrip() {
        let empty = failed_sop_dataset(&[]);
        assert_eq!(
            empty
                .element(tags::FAILED_SOP_INSTANCE_UID_LIST)
                .unwrap()
                .value()
                .primitive(),
            Some(&PrimitiveValue::Empty)
        );

        let uids_list = vec!["1.2.3.1".to_string(), "1.2.3.2".to_string()];
        let obj = failed_sop_dataset(&uids_list);
        let mut encoded = Vec::new();
        obj.write_dataset_with_ts(&mut encoded, &IMPLICIT_VR_LITTLE_ENDIAN.erased())
            .unwrap();
        let decoded = InMemDicomObject::read_dataset_with_ts(
            &encoded[..],
            &IMPLICIT_VR_LITTLE_ENDIAN.erased(),
        )
        .unwrap();
        let elem = decoded.element(tags::FAILED_SOP_INSTANCE_UID_LIST).unwrap();
        let trimmed: Vec<&str> = elem
            .strings()
            .unwrap()
            .iter()
            .map(|s| s.trim_end_matches('\0'))
            .collect();
        assert_eq!(trimmed, &["1.2.3.1", "1.2.3.2"]);
    }
}
