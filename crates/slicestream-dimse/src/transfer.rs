//! DIMSE C-MOVE / C-GET retrieve identifier parsing, presentation-context
//! selection, PDV framing, and streaming dataset reads from [`BlobStore`].

use std::io::{self, BufReader, Cursor, Read, Seek, SeekFrom};

use bytes::Bytes;
use dicom_core::{DataElement, PrimitiveValue, Tag, VR};
use dicom_dictionary_std::{tags, uids};
use dicom_object::{FileMetaTable, InMemDicomObject};
use dicom_transfer_syntax_registry::{TransferSyntaxIndex, TransferSyntaxRegistry};
use dicom_ul::Pdu;
use dicom_ul::pdu::{
    PDataValue, PDataValueType, PresentationContextNegotiated, PresentationContextResultReason,
};
use futures_util::StreamExt;
use futures_util::stream::BoxStream;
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
/// Endian (`Reencode`).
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

    if !is_uncompressed_ts(stored_ts) {
        return None;
    }

    if let Some(pc) = contexts
        .iter()
        .filter(accepted)
        .find(|pc| trim_uid(&pc.transfer_syntax) == uids::EXPLICIT_VR_LITTLE_ENDIAN)
    {
        return Some((
            pc.id,
            TransferMode::Reencode(uids::EXPLICIT_VR_LITTLE_ENDIAN),
        ));
    }

    if let Some(pc) = contexts
        .iter()
        .filter(accepted)
        .find(|pc| trim_uid(&pc.transfer_syntax) == uids::IMPLICIT_VR_LITTLE_ENDIAN)
    {
        return Some((
            pc.id,
            TransferMode::Reencode(uids::IMPLICIT_VR_LITTLE_ENDIAN),
        ));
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
    }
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
    fn select_presentation_context_prefers_passthrough_and_uncompressed_fallback() {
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
        // Compressed TS does not fall back to Reencode when not negotiated.
        assert_eq!(
            select_presentation_context(&contexts, uids::CT_IMAGE_STORAGE, uids::RLE_LOSSLESS),
            None
        );

        // Only Implicit VR LE accepted -> falls back to Implicit VR LE.
        let implicit_only = vec![contexts[1].clone()];
        assert_eq!(
            select_presentation_context(
                &implicit_only,
                uids::CT_IMAGE_STORAGE,
                uids::EXPLICIT_VR_LITTLE_ENDIAN
            ),
            Some((3, TransferMode::Reencode(uids::IMPLICIT_VR_LITTLE_ENDIAN)))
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
