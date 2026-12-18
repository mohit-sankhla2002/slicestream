//! DIMSE C-FIND identifier parsing and response dataset construction.
//!
//! Maps Patient Root and Study Root C-FIND identifier datasets into either a
//! patient-level query plan or a [`QidoQuery`] for [`Index::qido`], and formats
//! matching rows back into DIMSE C-FIND response datasets.

use dicom_core::dictionary::{DataDictionary, DataDictionaryEntry};
use dicom_core::header::Header;
use dicom_core::{DataElement, PrimitiveValue, Tag, VR};
use dicom_dictionary_std::{StandardDataDictionary, tags, uids};
use dicom_object::InMemDicomObject;
use slicestream_dicomweb::{Include, Key, Level, Matcher, QidoQuery};
use slicestream_store::{PatientFields, QidoRow};

const STATUS_INVALID_SOP_CLASS: u16 = 0x0122;
const STATUS_IDENTIFIER_DOES_NOT_MATCH: u16 = 0xA900;

/// Returns `true` if `uid` is the Study Root Query/Retrieve Information Model - FIND SOP Class.
pub fn is_study_root_find(uid: &str) -> bool {
    trim_uid(uid) == uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND
}

/// Returns `true` if `uid` is the Patient Root Query/Retrieve Information Model - FIND SOP Class.
pub fn is_patient_root_find(uid: &str) -> bool {
    trim_uid(uid) == uids::PATIENT_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND
}

/// Parsed C-FIND query plan derived from an incoming identifier dataset.
#[derive(Debug, Clone)]
pub enum FindPlan {
    /// Patient-level query (Patient Root only).
    Patient {
        patient_id: Option<Matcher>,
        patient_name: Option<Matcher>,
        requested: Vec<Tag>,
    },
    /// Study, Series, or Instance-level query backed by QIDO-RS SQL matching.
    Qido {
        query: QidoQuery,
        level_str: &'static str,
        requested: Vec<Tag>,
    },
}

/// Parse a C-FIND SOP Class UID and identifier dataset into a [`FindPlan`].
///
/// Returns DIMSE status `0x0122` for an unsupported SOP class, or `0xA900` if
/// `QueryRetrieveLevel` is missing, invalid, or `"PATIENT"` on Study Root.
pub fn parse_find_identifier(
    sop_class_uid: &str,
    ident: &InMemDicomObject,
) -> Result<FindPlan, u16> {
    let patient_root = is_patient_root_find(sop_class_uid);
    let study_root = is_study_root_find(sop_class_uid);
    if !patient_root && !study_root {
        return Err(STATUS_INVALID_SOP_CLASS);
    }

    let level_raw = ident
        .element(tags::QUERY_RETRIEVE_LEVEL)
        .ok()
        .and_then(|e| e.to_str().ok())
        .map(|s| trim_dicom(&s).to_ascii_uppercase())
        .ok_or(STATUS_IDENTIFIER_DOES_NOT_MATCH)?;

    let requested: Vec<Tag> = ident.tags().collect();

    if level_raw == "PATIENT" {
        if !patient_root {
            return Err(STATUS_IDENTIFIER_DOES_NOT_MATCH);
        }
        let mut patient_id = None;
        let mut patient_name = None;
        for elem in ident.iter() {
            match elem.tag() {
                tags::PATIENT_ID => patient_id = element_to_matcher(elem, Key::PatientId),
                tags::PATIENT_NAME => patient_name = element_to_matcher(elem, Key::PatientName),
                _ => {}
            }
        }
        return Ok(FindPlan::Patient {
            patient_id,
            patient_name,
            requested,
        });
    }

    let (level, level_str) = match level_raw.as_str() {
        "STUDY" => (Level::Study, "STUDY"),
        "SERIES" => (Level::Series, "SERIES"),
        "IMAGE" => (Level::Instance, "IMAGE"),
        _ => return Err(STATUS_IDENTIFIER_DOES_NOT_MATCH),
    };

    let mut matches = Vec::new();
    for elem in ident.iter() {
        let Some(key) = tag_to_key(elem.tag()) else {
            continue;
        };
        if let Some(matcher) = element_to_matcher(elem, key) {
            matches.push((key, matcher));
        }
    }

    Ok(FindPlan::Qido {
        query: QidoQuery {
            level,
            study_uid: None,
            series_uid: None,
            matches,
            include: Include::Default,
            limit: None,
            offset: 0,
            fuzzy: false,
            ignored: Vec::new(),
        },
        level_str,
        requested,
    })
}

/// Build a C-FIND response identifier dataset for a patient-level match.
pub fn build_patient_match(
    row: &PatientFields,
    requested: &[Tag],
    retrieve_ae: &str,
) -> InMemDicomObject {
    let mut obj = base_response("PATIENT", retrieve_ae);
    put_opt_str(&mut obj, tags::PATIENT_ID, VR::LO, Some(&row.patient_id));

    for &tag in requested {
        if obj.element(tag).is_ok() {
            continue;
        }
        match tag {
            tags::PATIENT_NAME => {
                put_opt_str(&mut obj, tag, VR::PN, row.patient_name.as_deref());
            }
            tags::PATIENT_BIRTH_DATE => {
                put_opt_str(&mut obj, tag, VR::DA, row.patient_birth_date.as_deref());
            }
            tags::PATIENT_SEX => {
                put_opt_str(&mut obj, tag, VR::CS, row.patient_sex.as_deref());
            }
            tags::NUMBER_OF_PATIENT_RELATED_STUDIES => {
                put_str(&mut obj, tag, VR::IS, &row.study_count.to_string());
            }
            tags::NUMBER_OF_PATIENT_RELATED_SERIES => {
                put_str(&mut obj, tag, VR::IS, &row.series_count.to_string());
            }
            tags::NUMBER_OF_PATIENT_RELATED_INSTANCES => {
                put_str(&mut obj, tag, VR::IS, &row.instance_count.to_string());
            }
            _ => {
                obj.put(DataElement::empty(tag, lookup_vr(tag)));
            }
        }
    }

    obj
}

/// Build a C-FIND response identifier dataset for a Study, Series, or Image match.
pub fn build_qido_match(
    row: &QidoRow,
    level_str: &str,
    requested: &[Tag],
    retrieve_ae: &str,
) -> InMemDicomObject {
    let mut obj = base_response(level_str, retrieve_ae);

    // Always include the level's unique key(s).
    put_opt_str(
        &mut obj,
        tags::STUDY_INSTANCE_UID,
        VR::UI,
        Some(&row.study.study_uid),
    );
    if matches!(level_str, "SERIES" | "IMAGE") {
        put_opt_str(
            &mut obj,
            tags::SERIES_INSTANCE_UID,
            VR::UI,
            row.series.as_ref().map(|s| s.series_uid.as_str()),
        );
    }
    if level_str == "IMAGE" {
        put_opt_str(
            &mut obj,
            tags::SOP_INSTANCE_UID,
            VR::UI,
            row.instance.as_ref().map(|i| i.sop_uid.as_str()),
        );
    }

    for &tag in requested {
        if obj.element(tag).is_ok() {
            continue;
        }
        populate_qido_tag(&mut obj, row, tag);
    }

    obj
}

fn base_response(level_str: &str, retrieve_ae: &str) -> InMemDicomObject {
    let mut obj = InMemDicomObject::new_empty();
    put_str(&mut obj, tags::SPECIFIC_CHARACTER_SET, VR::CS, "ISO_IR 192");
    put_str(&mut obj, tags::QUERY_RETRIEVE_LEVEL, VR::CS, level_str);
    put_opt_str(&mut obj, tags::RETRIEVE_AE_TITLE, VR::AE, Some(retrieve_ae));
    put_str(&mut obj, tags::INSTANCE_AVAILABILITY, VR::CS, "ONLINE");
    obj
}

fn populate_qido_tag(obj: &mut InMemDicomObject, row: &QidoRow, tag: Tag) {
    match tag {
        tags::PATIENT_ID => put_opt_str(obj, tag, VR::LO, Some(&row.study.patient_id)),
        tags::PATIENT_NAME => put_opt_str(obj, tag, VR::PN, row.study.patient_name.as_deref()),
        tags::PATIENT_BIRTH_DATE => {
            put_opt_str(obj, tag, VR::DA, row.study.patient_birth_date.as_deref());
        }
        tags::PATIENT_SEX => put_opt_str(obj, tag, VR::CS, row.study.patient_sex.as_deref()),
        tags::STUDY_INSTANCE_UID => put_opt_str(obj, tag, VR::UI, Some(&row.study.study_uid)),
        tags::STUDY_DATE => put_opt_str(obj, tag, VR::DA, row.study.study_date.as_deref()),
        tags::STUDY_TIME => put_opt_str(obj, tag, VR::TM, row.study.study_time.as_deref()),
        tags::ACCESSION_NUMBER => {
            put_opt_str(obj, tag, VR::SH, row.study.accession_number.as_deref());
        }
        tags::STUDY_ID => put_opt_str(obj, tag, VR::SH, row.study.study_id.as_deref()),
        tags::STUDY_DESCRIPTION => {
            put_opt_str(obj, tag, VR::LO, row.study.study_description.as_deref());
        }
        tags::REFERRING_PHYSICIAN_NAME => {
            put_opt_str(
                obj,
                tag,
                VR::PN,
                row.study.referring_physician_name.as_deref(),
            );
        }
        tags::MODALITIES_IN_STUDY => {
            if row.study.modalities.is_empty() {
                obj.put(DataElement::empty(tag, VR::CS));
            } else {
                let joined = row.study.modalities.join("\\");
                put_str(obj, tag, VR::CS, &joined);
            }
        }
        tags::NUMBER_OF_STUDY_RELATED_SERIES => {
            put_str(obj, tag, VR::IS, &row.study.series_count.to_string());
        }
        tags::NUMBER_OF_STUDY_RELATED_INSTANCES => {
            put_str(obj, tag, VR::IS, &row.study.instance_count.to_string());
        }
        tags::SERIES_INSTANCE_UID => {
            put_opt_str(
                obj,
                tag,
                VR::UI,
                row.series.as_ref().map(|s| s.series_uid.as_str()),
            );
        }
        tags::MODALITY => {
            put_opt_str(
                obj,
                tag,
                VR::CS,
                row.series.as_ref().and_then(|s| s.modality.as_deref()),
            );
        }
        tags::SERIES_NUMBER => {
            let v = row
                .series
                .as_ref()
                .and_then(|s| s.series_number)
                .map(|n| n.to_string());
            put_opt_str(obj, tag, VR::IS, v.as_deref());
        }
        tags::SERIES_DESCRIPTION => {
            put_opt_str(
                obj,
                tag,
                VR::LO,
                row.series
                    .as_ref()
                    .and_then(|s| s.series_description.as_deref()),
            );
        }
        tags::PERFORMED_PROCEDURE_STEP_START_DATE => {
            put_opt_str(
                obj,
                tag,
                VR::DA,
                row.series
                    .as_ref()
                    .and_then(|s| s.pps_start_date.as_deref()),
            );
        }
        tags::PERFORMED_PROCEDURE_STEP_START_TIME => {
            put_opt_str(
                obj,
                tag,
                VR::TM,
                row.series
                    .as_ref()
                    .and_then(|s| s.pps_start_time.as_deref()),
            );
        }
        tags::NUMBER_OF_SERIES_RELATED_INSTANCES => {
            let v = row.series.as_ref().map(|s| s.instance_count.to_string());
            put_opt_str(obj, tag, VR::IS, v.as_deref());
        }
        tags::SOP_INSTANCE_UID => {
            put_opt_str(
                obj,
                tag,
                VR::UI,
                row.instance.as_ref().map(|i| i.sop_uid.as_str()),
            );
        }
        tags::SOP_CLASS_UID => {
            put_opt_str(
                obj,
                tag,
                VR::UI,
                row.instance.as_ref().map(|i| i.sop_class_uid.as_str()),
            );
        }
        tags::INSTANCE_NUMBER => {
            let v = row
                .instance
                .as_ref()
                .and_then(|i| i.instance_number)
                .map(|n| n.to_string());
            put_opt_str(obj, tag, VR::IS, v.as_deref());
        }
        tags::NUMBER_OF_FRAMES => {
            let v = row
                .instance
                .as_ref()
                .map(|i| i.number_of_frames.to_string());
            put_opt_str(obj, tag, VR::IS, v.as_deref());
        }
        tags::ROWS => {
            if let Some(fi) = row.instance.as_ref().and_then(|i| i.frame_info.as_ref()) {
                obj.put(DataElement::new(tag, VR::US, PrimitiveValue::from(fi.rows)));
            } else {
                obj.put(DataElement::empty(tag, VR::US));
            }
        }
        tags::COLUMNS => {
            if let Some(fi) = row.instance.as_ref().and_then(|i| i.frame_info.as_ref()) {
                obj.put(DataElement::new(
                    tag,
                    VR::US,
                    PrimitiveValue::from(fi.columns),
                ));
            } else {
                obj.put(DataElement::empty(tag, VR::US));
            }
        }
        tags::BITS_ALLOCATED => {
            if let Some(fi) = row.instance.as_ref().and_then(|i| i.frame_info.as_ref()) {
                obj.put(DataElement::new(
                    tag,
                    VR::US,
                    PrimitiveValue::from(fi.bits_allocated),
                ));
            } else {
                obj.put(DataElement::empty(tag, VR::US));
            }
        }
        _ => {
            obj.put(DataElement::empty(tag, lookup_vr(tag)));
        }
    }
}

fn tag_to_key(tag: Tag) -> Option<Key> {
    match tag {
        tags::PATIENT_ID => Some(Key::PatientId),
        tags::PATIENT_NAME => Some(Key::PatientName),
        tags::STUDY_INSTANCE_UID => Some(Key::StudyInstanceUid),
        tags::STUDY_DATE => Some(Key::StudyDate),
        tags::STUDY_TIME => Some(Key::StudyTime),
        tags::ACCESSION_NUMBER => Some(Key::AccessionNumber),
        tags::STUDY_ID => Some(Key::StudyId),
        tags::STUDY_DESCRIPTION => Some(Key::StudyDescription),
        tags::REFERRING_PHYSICIAN_NAME => Some(Key::ReferringPhysicianName),
        tags::MODALITIES_IN_STUDY => Some(Key::ModalitiesInStudy),
        tags::SERIES_INSTANCE_UID => Some(Key::SeriesInstanceUid),
        tags::MODALITY => Some(Key::Modality),
        tags::SERIES_NUMBER => Some(Key::SeriesNumber),
        tags::SERIES_DESCRIPTION => Some(Key::SeriesDescription),
        tags::PERFORMED_PROCEDURE_STEP_START_DATE => Some(Key::PpsStartDate),
        tags::PERFORMED_PROCEDURE_STEP_START_TIME => Some(Key::PpsStartTime),
        tags::SOP_INSTANCE_UID => Some(Key::SopInstanceUid),
        tags::SOP_CLASS_UID => Some(Key::SopClassUid),
        tags::INSTANCE_NUMBER => Some(Key::InstanceNumber),
        _ => None,
    }
}

fn element_to_matcher(elem: &DataElement<InMemDicomObject>, key: Key) -> Option<Matcher> {
    if elem.value().multiplicity() == 0
        || matches!(elem.value().primitive(), Some(PrimitiveValue::Empty) | None)
    {
        return Some(Matcher::Universal);
    }

    if let Ok(strs) = elem.strings()
        && strs.len() > 1
    {
        let parts: Vec<String> = strs
            .iter()
            .flat_map(|s| s.split('\\'))
            .map(trim_dicom)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
        return Some(if parts.is_empty() {
            Matcher::Universal
        } else {
            Matcher::List(parts)
        });
    }

    let raw = elem.to_str().ok()?;
    let val = trim_dicom(&raw);
    if val.is_empty() {
        return Some(Matcher::Universal);
    }

    if val.contains('\\') {
        let parts: Vec<String> = val
            .split('\\')
            .map(trim_dicom)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
        return Some(if parts.is_empty() {
            Matcher::Universal
        } else {
            Matcher::List(parts)
        });
    }

    if matches!(
        key,
        Key::StudyDate | Key::PpsStartDate | Key::StudyTime | Key::PpsStartTime
    ) && let Some((from_s, to_s)) = val.split_once('-')
    {
        let from = non_empty_trimmed(from_s);
        let to = non_empty_trimmed(to_s);
        return Some(Matcher::Range { from, to });
    }

    if val.contains('*') || val.contains('?') {
        return Some(Matcher::Wildcard(val.to_string()));
    }

    Some(Matcher::Single(val.to_string()))
}

fn trim_uid(uid: &str) -> &str {
    uid.trim_end_matches(['\0', ' '])
}

fn trim_dicom(s: &str) -> &str {
    s.trim_matches(|c: char| c == '\0' || c.is_whitespace())
}

fn non_empty_trimmed(s: &str) -> Option<String> {
    let t = trim_dicom(s);
    (!t.is_empty()).then(|| t.to_string())
}

fn lookup_vr(tag: Tag) -> VR {
    StandardDataDictionary
        .by_tag(tag)
        .map(|entry| entry.vr().relaxed())
        .unwrap_or(VR::LO)
}

fn put_str(obj: &mut InMemDicomObject, tag: Tag, vr: VR, value: &str) {
    obj.put(DataElement::new(tag, vr, PrimitiveValue::from(value)));
}

fn put_opt_str(obj: &mut InMemDicomObject, tag: Tag, vr: VR, value: Option<&str>) {
    match value {
        Some(v) if !v.is_empty() => put_str(obj, tag, vr, v),
        _ => {
            obj.put(DataElement::empty(tag, vr));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use slicestream_store::{InstanceFields, SeriesFields, StudyFields};

    fn elem(tag: Tag, vr: VR, val: &str) -> DataElement<InMemDicomObject> {
        if val.is_empty() {
            DataElement::empty(tag, vr)
        } else {
            DataElement::new(tag, vr, PrimitiveValue::from(val))
        }
    }

    fn matcher_for(query: &QidoQuery, key: Key) -> Option<&Matcher> {
        query
            .matches
            .iter()
            .find(|(k, _)| *k == key)
            .map(|(_, m)| m)
    }

    #[test]
    fn sop_class_helpers() {
        assert!(is_study_root_find(
            uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND
        ));
        assert!(is_study_root_find("1.2.840.10008.5.1.4.1.2.2.1\0 "));
        assert!(!is_study_root_find(
            uids::PATIENT_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND
        ));

        assert!(is_patient_root_find(
            uids::PATIENT_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND
        ));
        assert!(!is_patient_root_find(
            uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND
        ));
    }

    #[test]
    fn parse_rejects_unsupported_sop_class_and_bad_levels() {
        let ident = InMemDicomObject::from_element_iter([elem(
            tags::QUERY_RETRIEVE_LEVEL,
            VR::CS,
            "STUDY",
        )]);
        assert_eq!(
            parse_find_identifier(uids::VERIFICATION, &ident).unwrap_err(),
            0x0122
        );

        // Missing QueryRetrieveLevel -> 0xA900
        let empty = InMemDicomObject::new_empty();
        assert_eq!(
            parse_find_identifier(
                uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
                &empty
            )
            .unwrap_err(),
            0xA900
        );

        // Invalid QueryRetrieveLevel -> 0xA900
        let bogus = InMemDicomObject::from_element_iter([elem(
            tags::QUERY_RETRIEVE_LEVEL,
            VR::CS,
            "FRAME",
        )]);
        assert_eq!(
            parse_find_identifier(
                uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
                &bogus
            )
            .unwrap_err(),
            0xA900
        );

        // PATIENT level on Study Root -> 0xA900
        let patient_level = InMemDicomObject::from_element_iter([elem(
            tags::QUERY_RETRIEVE_LEVEL,
            VR::CS,
            "PATIENT",
        )]);
        assert_eq!(
            parse_find_identifier(
                uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
                &patient_level
            )
            .unwrap_err(),
            0xA900
        );
    }

    #[test]
    fn parse_patient_root_patient_level() {
        let ident = InMemDicomObject::from_element_iter([
            elem(tags::QUERY_RETRIEVE_LEVEL, VR::CS, " patient "),
            elem(tags::PATIENT_ID, VR::LO, "P123"),
            elem(tags::PATIENT_NAME, VR::PN, "Doe^*"),
            DataElement::empty(tags::PATIENT_BIRTH_DATE, VR::DA),
        ]);
        let plan = parse_find_identifier(
            uids::PATIENT_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
            &ident,
        )
        .unwrap();
        match plan {
            FindPlan::Patient {
                patient_id,
                patient_name,
                requested,
            } => {
                assert_eq!(patient_id, Some(Matcher::Single("P123".into())));
                assert_eq!(patient_name, Some(Matcher::Wildcard("Doe^*".into())));
                assert!(requested.contains(&tags::PATIENT_ID));
                assert!(requested.contains(&tags::PATIENT_BIRTH_DATE));
            }
            other => panic!("expected Patient plan, got {other:?}"),
        }
    }

    #[test]
    fn parse_study_and_series_matchers() {
        let multi_uid = DataElement::new(
            tags::STUDY_INSTANCE_UID,
            VR::UI,
            PrimitiveValue::Strs(["1.2.3".into(), "1.2.4".into()].into_iter().collect()),
        );
        let ident = InMemDicomObject::from_element_iter([
            elem(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "STUDY"),
            multi_uid,
            elem(tags::STUDY_DATE, VR::DA, "20250101-20251231"),
            elem(tags::STUDY_TIME, VR::TM, "-120000"),
            elem(tags::MODALITIES_IN_STUDY, VR::CS, "CT\\MR"),
            elem(tags::PATIENT_NAME, VR::PN, "Sm?th*"),
            DataElement::empty(tags::ACCESSION_NUMBER, VR::SH),
            DataElement::empty(tags::STUDY_DESCRIPTION, VR::LO),
        ]);

        let plan = parse_find_identifier(
            uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
            &ident,
        )
        .unwrap();
        match plan {
            FindPlan::Qido {
                query,
                level_str,
                requested,
            } => {
                assert_eq!(query.level, Level::Study);
                assert_eq!(level_str, "STUDY");
                assert_eq!(
                    matcher_for(&query, Key::StudyInstanceUid),
                    Some(&Matcher::List(vec!["1.2.3".into(), "1.2.4".into()]))
                );
                assert_eq!(
                    matcher_for(&query, Key::StudyDate),
                    Some(&Matcher::Range {
                        from: Some("20250101".into()),
                        to: Some("20251231".into())
                    })
                );
                assert_eq!(
                    matcher_for(&query, Key::StudyTime),
                    Some(&Matcher::Range {
                        from: None,
                        to: Some("120000".into())
                    })
                );
                assert_eq!(
                    matcher_for(&query, Key::ModalitiesInStudy),
                    Some(&Matcher::List(vec!["CT".into(), "MR".into()]))
                );
                assert_eq!(
                    matcher_for(&query, Key::PatientName),
                    Some(&Matcher::Wildcard("Sm?th*".into()))
                );
                assert_eq!(
                    matcher_for(&query, Key::AccessionNumber),
                    Some(&Matcher::Universal)
                );
                assert_eq!(
                    matcher_for(&query, Key::StudyDescription),
                    Some(&Matcher::Universal)
                );
                assert!(requested.contains(&tags::STUDY_DATE));
                assert!(requested.contains(&tags::ACCESSION_NUMBER));
            }
            other => panic!("expected Qido plan, got {other:?}"),
        }
    }

    #[test]
    fn parse_series_and_image_levels() {
        let series_ident = InMemDicomObject::from_element_iter([
            elem(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "SERIES"),
            elem(tags::SERIES_NUMBER, VR::IS, "3"),
            elem(
                tags::PERFORMED_PROCEDURE_STEP_START_DATE,
                VR::DA,
                "20260101-",
            ),
            elem(tags::PERFORMED_PROCEDURE_STEP_START_TIME, VR::TM, "0830"),
        ]);
        match parse_find_identifier(
            uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
            &series_ident,
        )
        .unwrap()
        {
            FindPlan::Qido {
                query, level_str, ..
            } => {
                assert_eq!(query.level, Level::Series);
                assert_eq!(level_str, "SERIES");
                assert_eq!(
                    matcher_for(&query, Key::SeriesNumber),
                    Some(&Matcher::Single("3".into()))
                );
                assert_eq!(
                    matcher_for(&query, Key::PpsStartDate),
                    Some(&Matcher::Range {
                        from: Some("20260101".into()),
                        to: None
                    })
                );
                assert_eq!(
                    matcher_for(&query, Key::PpsStartTime),
                    Some(&Matcher::Single("0830".into()))
                );
            }
            other => panic!("unexpected {other:?}"),
        }

        let image_ident = InMemDicomObject::from_element_iter([
            elem(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "IMAGE"),
            elem(tags::SOP_CLASS_UID, VR::UI, uids::CT_IMAGE_STORAGE),
            elem(tags::INSTANCE_NUMBER, VR::IS, "10"),
        ]);
        match parse_find_identifier(
            uids::PATIENT_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
            &image_ident,
        )
        .unwrap()
        {
            FindPlan::Qido {
                query, level_str, ..
            } => {
                assert_eq!(query.level, Level::Instance);
                assert_eq!(level_str, "IMAGE");
                assert_eq!(
                    matcher_for(&query, Key::SopClassUid),
                    Some(&Matcher::Single(uids::CT_IMAGE_STORAGE.into()))
                );
                assert_eq!(
                    matcher_for(&query, Key::InstanceNumber),
                    Some(&Matcher::Single("10".into()))
                );
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn build_patient_match_populates_required_and_empty_keys() {
        let row = PatientFields {
            patient_id: "PAT01".into(),
            patient_name: Some("Smith^Jane".into()),
            patient_birth_date: None,
            patient_sex: Some("F".into()),
            study_count: 2,
            series_count: 5,
            instance_count: 120,
        };
        let requested = vec![
            tags::QUERY_RETRIEVE_LEVEL,
            tags::PATIENT_ID,
            tags::PATIENT_NAME,
            tags::PATIENT_BIRTH_DATE,
            tags::PATIENT_SEX,
            tags::NUMBER_OF_PATIENT_RELATED_STUDIES,
            tags::NUMBER_OF_PATIENT_RELATED_SERIES,
            tags::NUMBER_OF_PATIENT_RELATED_INSTANCES,
            Tag(0x0010, 0x4000), // PatientComments (not indexed -> empty)
            Tag(0x9999, 0x9999), // Unknown tag -> empty VR::LO
        ];
        let obj = build_patient_match(&row, &requested, "SLICESTREAM");
        assert_eq!(
            obj.element(tags::SPECIFIC_CHARACTER_SET)
                .unwrap()
                .to_str()
                .unwrap(),
            "ISO_IR 192"
        );
        assert_eq!(
            obj.element(tags::QUERY_RETRIEVE_LEVEL)
                .unwrap()
                .to_str()
                .unwrap(),
            "PATIENT"
        );
        assert_eq!(
            obj.element(tags::RETRIEVE_AE_TITLE)
                .unwrap()
                .to_str()
                .unwrap(),
            "SLICESTREAM"
        );
        assert_eq!(
            obj.element(tags::INSTANCE_AVAILABILITY)
                .unwrap()
                .to_str()
                .unwrap(),
            "ONLINE"
        );
        assert_eq!(
            obj.element(tags::PATIENT_ID).unwrap().to_str().unwrap(),
            "PAT01"
        );
        assert_eq!(
            obj.element(tags::PATIENT_NAME).unwrap().to_str().unwrap(),
            "Smith^Jane"
        );
        assert_eq!(
            obj.element(tags::PATIENT_BIRTH_DATE)
                .unwrap()
                .value()
                .primitive(),
            Some(&PrimitiveValue::Empty)
        );
        assert_eq!(obj.element(tags::PATIENT_BIRTH_DATE).unwrap().vr(), VR::DA);
        assert_eq!(
            obj.element(tags::PATIENT_SEX).unwrap().to_str().unwrap(),
            "F"
        );
        assert_eq!(
            obj.element(tags::NUMBER_OF_PATIENT_RELATED_STUDIES)
                .unwrap()
                .to_str()
                .unwrap(),
            "2"
        );
        assert_eq!(
            obj.element(tags::NUMBER_OF_PATIENT_RELATED_SERIES)
                .unwrap()
                .to_str()
                .unwrap(),
            "5"
        );
        assert_eq!(
            obj.element(tags::NUMBER_OF_PATIENT_RELATED_INSTANCES)
                .unwrap()
                .to_str()
                .unwrap(),
            "120"
        );
        assert_eq!(obj.element(Tag(0x0010, 0x4000)).unwrap().vr(), VR::LT);
        assert_eq!(
            obj.element(Tag(0x0010, 0x4000))
                .unwrap()
                .value()
                .primitive(),
            Some(&PrimitiveValue::Empty)
        );
        assert_eq!(obj.element(Tag(0x9999, 0x9999)).unwrap().vr(), VR::LO);
        assert_eq!(
            obj.element(Tag(0x9999, 0x9999))
                .unwrap()
                .value()
                .primitive(),
            Some(&PrimitiveValue::Empty)
        );
    }

    #[test]
    fn build_qido_match_at_study_series_and_image_levels() {
        let row = QidoRow {
            study: StudyFields {
                study_uid: "1.2.3".into(),
                study_date: Some("20260115".into()),
                study_time: Some("093000".into()),
                accession_number: Some("ACC1".into()),
                referring_physician_name: Some("Dr^House".into()),
                patient_name: Some("Doe^John".into()),
                patient_id: "P1".into(),
                patient_birth_date: Some("19800101".into()),
                patient_sex: Some("M".into()),
                study_id: Some("ST1".into()),
                study_description: Some("Chest CT".into()),
                modalities: vec!["CT".into(), "SR".into()],
                series_count: 2,
                instance_count: 40,
            },
            series: Some(SeriesFields {
                series_uid: "1.2.3.4".into(),
                modality: Some("CT".into()),
                series_number: Some(7),
                series_description: Some("Thin".into()),
                pps_start_date: Some("20260115".into()),
                pps_start_time: Some("093100".into()),
                instance_count: 39,
            }),
            instance: Some(InstanceFields {
                sop_uid: "1.2.3.4.5".into(),
                sop_class_uid: uids::CT_IMAGE_STORAGE.into(),
                instance_number: Some(12),
                number_of_frames: 1,
                frame_info: None,
            }),
            representative: 1,
        };

        let study_req = vec![
            tags::MODALITIES_IN_STUDY,
            tags::NUMBER_OF_STUDY_RELATED_SERIES,
            tags::NUMBER_OF_STUDY_RELATED_INSTANCES,
            tags::STUDY_DATE,
            tags::ACCESSION_NUMBER,
            tags::REFERRING_PHYSICIAN_NAME,
            tags::STUDY_DESCRIPTION,
            tags::STUDY_ID,
        ];
        let study_obj = build_qido_match(&row, "STUDY", &study_req, "AE1");
        assert_eq!(
            study_obj
                .element(tags::STUDY_INSTANCE_UID)
                .unwrap()
                .to_str()
                .unwrap(),
            "1.2.3"
        );
        assert!(study_obj.element(tags::SERIES_INSTANCE_UID).is_err());
        assert_eq!(
            study_obj
                .element(tags::MODALITIES_IN_STUDY)
                .unwrap()
                .to_str()
                .unwrap(),
            "CT\\SR"
        );
        assert_eq!(
            study_obj
                .element(tags::NUMBER_OF_STUDY_RELATED_SERIES)
                .unwrap()
                .to_str()
                .unwrap(),
            "2"
        );

        let image_req = vec![
            tags::MODALITY,
            tags::SERIES_NUMBER,
            tags::SERIES_DESCRIPTION,
            tags::NUMBER_OF_SERIES_RELATED_INSTANCES,
            tags::SOP_CLASS_UID,
            tags::INSTANCE_NUMBER,
            tags::NUMBER_OF_FRAMES,
            tags::ROWS,
        ];
        let image_obj = build_qido_match(&row, "IMAGE", &image_req, "AE1");
        assert_eq!(
            image_obj
                .element(tags::STUDY_INSTANCE_UID)
                .unwrap()
                .to_str()
                .unwrap(),
            "1.2.3"
        );
        assert_eq!(
            image_obj
                .element(tags::SERIES_INSTANCE_UID)
                .unwrap()
                .to_str()
                .unwrap(),
            "1.2.3.4"
        );
        assert_eq!(
            image_obj
                .element(tags::SOP_INSTANCE_UID)
                .unwrap()
                .to_str()
                .unwrap(),
            "1.2.3.4.5"
        );
        assert_eq!(
            image_obj.element(tags::MODALITY).unwrap().to_str().unwrap(),
            "CT"
        );
        assert_eq!(
            image_obj
                .element(tags::SERIES_NUMBER)
                .unwrap()
                .to_str()
                .unwrap(),
            "7"
        );
        assert_eq!(
            image_obj
                .element(tags::INSTANCE_NUMBER)
                .unwrap()
                .to_str()
                .unwrap(),
            "12"
        );
        assert_eq!(
            image_obj
                .element(tags::NUMBER_OF_FRAMES)
                .unwrap()
                .to_str()
                .unwrap(),
            "1"
        );
        assert_eq!(
            image_obj.element(tags::ROWS).unwrap().value().primitive(),
            Some(&PrimitiveValue::Empty)
        );
        assert_eq!(image_obj.element(tags::ROWS).unwrap().vr(), VR::US);
    }
}
