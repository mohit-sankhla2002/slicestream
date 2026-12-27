//! DIMSE command set parsing and response construction (Implicit VR LE).

use dicom_core::{DataElement, VR, dicom_value};
use dicom_dictionary_std::tags;
use dicom_object::InMemDicomObject;
use dicom_transfer_syntax_registry::entries::IMPLICIT_VR_LITTLE_ENDIAN;

/// Parsed DIMSE-C request command set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DimseRequest {
    Echo {
        message_id: u16,
        sop_class_uid: String,
    },
    Store {
        message_id: u16,
        sop_class_uid: String,
        sop_instance_uid: String,
        has_dataset: bool,
    },
    Find {
        message_id: u16,
        sop_class_uid: String,
        has_dataset: bool,
    },
    Move {
        message_id: u16,
        sop_class_uid: String,
        move_destination: String,
        has_dataset: bool,
    },
    Get {
        message_id: u16,
        sop_class_uid: String,
        has_dataset: bool,
    },
    Cancel {
        message_id_being_responded_to: u16,
    },
    Other {
        command_field: u16,
        message_id: u16,
        sop_class_uid: Option<String>,
        /// A data set follows (Command Data Set Type present and != 0x0101).
        has_dataset: bool,
    },
}

/// Sub-operation counts carried on C-MOVE-RSP and C-GET-RSP.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SubOpCounts {
    pub remaining: u16,
    pub completed: u16,
    pub failed: u16,
    pub warning: u16,
}

#[derive(Debug, thiserror::Error)]
pub enum CommandError {
    #[error("malformed command set: {0}")]
    Parse(String),
    #[error("missing or invalid command element {0}")]
    Missing(&'static str),
}

fn uid_of(obj: &InMemDicomObject, tag: dicom_core::Tag) -> Option<String> {
    let s = obj.element(tag).ok()?.to_str().ok()?;
    Some(s.trim_end_matches(['\0', ' ']).to_string())
}

fn ae_of(obj: &InMemDicomObject, tag: dicom_core::Tag) -> Option<String> {
    let s = obj.element(tag).ok()?.to_str().ok()?;
    let trimmed = s.trim_matches(['\0', ' ']).trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_owned())
    }
}

fn u16_of(
    obj: &InMemDicomObject,
    tag: dicom_core::Tag,
    name: &'static str,
) -> Result<u16, CommandError> {
    obj.element(tag)
        .map_err(|_| CommandError::Missing(name))?
        .to_int::<u16>()
        .map_err(|_| CommandError::Missing(name))
}

/// Parse an Implicit VR Little Endian DIMSE command set into a [`DimseRequest`].
pub fn parse_command(bytes: &[u8]) -> Result<DimseRequest, CommandError> {
    let obj = InMemDicomObject::read_dataset_with_ts(bytes, &IMPLICIT_VR_LITTLE_ENDIAN.erased())
        .map_err(|e| CommandError::Parse(e.to_string()))?;
    let command_field = u16_of(&obj, tags::COMMAND_FIELD, "CommandField")?;
    // C-CANCEL-RQ carries MessageIDBeingRespondedTo (0000,0120) instead of MessageID.
    if command_field == 0x0FFF {
        let message_id_being_responded_to = u16_of(
            &obj,
            tags::MESSAGE_ID_BEING_RESPONDED_TO,
            "MessageIDBeingRespondedTo",
        )?;
        return Ok(DimseRequest::Cancel {
            message_id_being_responded_to,
        });
    }
    let message_id = u16_of(&obj, tags::MESSAGE_ID, "MessageID")?;
    let sop_class_uid = uid_of(&obj, tags::AFFECTED_SOP_CLASS_UID);
    match command_field {
        0x0030 => Ok(DimseRequest::Echo {
            message_id,
            sop_class_uid: sop_class_uid.ok_or(CommandError::Missing("AffectedSOPClassUID"))?,
        }),
        0x0001 => {
            let ds = u16_of(&obj, tags::COMMAND_DATA_SET_TYPE, "CommandDataSetType")?;
            Ok(DimseRequest::Store {
                message_id,
                sop_class_uid: sop_class_uid.ok_or(CommandError::Missing("AffectedSOPClassUID"))?,
                sop_instance_uid: uid_of(&obj, tags::AFFECTED_SOP_INSTANCE_UID)
                    .ok_or(CommandError::Missing("AffectedSOPInstanceUID"))?,
                has_dataset: ds != 0x0101,
            })
        }
        0x0020 => {
            let ds = u16_of(&obj, tags::COMMAND_DATA_SET_TYPE, "CommandDataSetType")?;
            Ok(DimseRequest::Find {
                message_id,
                sop_class_uid: sop_class_uid.ok_or(CommandError::Missing("AffectedSOPClassUID"))?,
                has_dataset: ds != 0x0101,
            })
        }
        0x0021 => {
            let ds = u16_of(&obj, tags::COMMAND_DATA_SET_TYPE, "CommandDataSetType")?;
            let move_destination = ae_of(&obj, tags::MOVE_DESTINATION)
                .ok_or(CommandError::Missing("MoveDestination"))?;
            Ok(DimseRequest::Move {
                message_id,
                sop_class_uid: sop_class_uid.ok_or(CommandError::Missing("AffectedSOPClassUID"))?,
                move_destination,
                has_dataset: ds != 0x0101,
            })
        }
        0x0010 => {
            let ds = u16_of(&obj, tags::COMMAND_DATA_SET_TYPE, "CommandDataSetType")?;
            Ok(DimseRequest::Get {
                message_id,
                sop_class_uid: sop_class_uid.ok_or(CommandError::Missing("AffectedSOPClassUID"))?,
                has_dataset: ds != 0x0101,
            })
        }
        _ => Ok(DimseRequest::Other {
            command_field,
            message_id,
            sop_class_uid,
            has_dataset: u16_of(&obj, tags::COMMAND_DATA_SET_TYPE, "CommandDataSetType")
                .is_ok_and(|ds| ds != 0x0101),
        }),
    }
}

fn serialize(obj: InMemDicomObject) -> Vec<u8> {
    let mut buf = Vec::new();
    obj.write_dataset_with_ts(&mut buf, &IMPLICIT_VR_LITTLE_ENDIAN.erased())
        .expect("writing to a Vec cannot fail");
    buf
}

fn us(tag: dicom_core::Tag, v: u16) -> DataElement<InMemDicomObject> {
    DataElement::new(tag, VR::US, dicom_value!(U16, [v]))
}

fn ui(tag: dicom_core::Tag, v: &str) -> DataElement<InMemDicomObject> {
    DataElement::new(tag, VR::UI, dicom_value!(Str, v))
}

fn ae(tag: dicom_core::Tag, v: &str) -> DataElement<InMemDicomObject> {
    DataElement::new(tag, VR::AE, dicom_value!(Str, v))
}

pub fn echo_rq(message_id: u16) -> Vec<u8> {
    serialize(InMemDicomObject::command_from_element_iter([
        ui(tags::AFFECTED_SOP_CLASS_UID, "1.2.840.10008.1.1"),
        us(tags::COMMAND_FIELD, 0x0030),
        us(tags::MESSAGE_ID, message_id),
        us(tags::COMMAND_DATA_SET_TYPE, 0x0101),
    ]))
}

/// Parse a C-ECHO-RSP command set and return `(message_id_being_responded_to, status)`.
pub fn parse_echo_rsp_status(bytes: &[u8]) -> Result<(u16, u16), CommandError> {
    let obj = InMemDicomObject::read_dataset_with_ts(bytes, &IMPLICIT_VR_LITTLE_ENDIAN.erased())
        .map_err(|e| CommandError::Parse(e.to_string()))?;
    let command_field = u16_of(&obj, tags::COMMAND_FIELD, "CommandField")?;
    if command_field != 0x8030 {
        return Err(CommandError::Parse(format!(
            "expected C-ECHO-RSP command field 0x8030, got 0x{command_field:04X}"
        )));
    }
    let message_id_being_responded_to = u16_of(
        &obj,
        tags::MESSAGE_ID_BEING_RESPONDED_TO,
        "MessageIDBeingRespondedTo",
    )?;
    let status = u16_of(&obj, tags::STATUS, "Status")?;
    Ok((message_id_being_responded_to, status))
}

pub fn echo_rsp(message_id: u16, sop_class_uid: &str) -> Vec<u8> {
    failure_rsp(0x0030, message_id, Some(sop_class_uid), 0x0000)
}

pub fn store_rsp(
    message_id: u16,
    sop_class_uid: &str,
    sop_instance_uid: &str,
    status: u16,
) -> Vec<u8> {
    serialize(InMemDicomObject::command_from_element_iter([
        ui(tags::AFFECTED_SOP_CLASS_UID, sop_class_uid),
        us(tags::COMMAND_FIELD, 0x8001),
        us(tags::MESSAGE_ID_BEING_RESPONDED_TO, message_id),
        us(tags::COMMAND_DATA_SET_TYPE, 0x0101),
        us(tags::STATUS, status),
        ui(tags::AFFECTED_SOP_INSTANCE_UID, sop_instance_uid),
    ]))
}

fn qr_rsp(
    command_field: u16,
    message_id: u16,
    sop_class_uid: &str,
    status: u16,
    counts: Option<SubOpCounts>,
    has_dataset: bool,
) -> Vec<u8> {
    let ds_type = if has_dataset { 0x0000 } else { 0x0101 };
    let mut elems = vec![
        ui(tags::AFFECTED_SOP_CLASS_UID, sop_class_uid),
        us(tags::COMMAND_FIELD, command_field),
        us(tags::MESSAGE_ID_BEING_RESPONDED_TO, message_id),
        us(tags::COMMAND_DATA_SET_TYPE, ds_type),
        us(tags::STATUS, status),
    ];
    if let Some(c) = counts {
        if status == 0xFF00 || c.remaining > 0 {
            elems.push(us(tags::NUMBER_OF_REMAINING_SUBOPERATIONS, c.remaining));
        }
        elems.push(us(tags::NUMBER_OF_COMPLETED_SUBOPERATIONS, c.completed));
        elems.push(us(tags::NUMBER_OF_FAILED_SUBOPERATIONS, c.failed));
        elems.push(us(tags::NUMBER_OF_WARNING_SUBOPERATIONS, c.warning));
    }
    serialize(InMemDicomObject::command_from_element_iter(elems))
}

/// Build an Implicit VR LE C-FIND-RSP command set.
pub fn find_rsp(message_id: u16, sop_class_uid: &str, status: u16, has_dataset: bool) -> Vec<u8> {
    qr_rsp(0x8020, message_id, sop_class_uid, status, None, has_dataset)
}

/// Build an Implicit VR LE C-MOVE-RSP command set.
pub fn move_rsp(
    message_id: u16,
    sop_class_uid: &str,
    status: u16,
    counts: Option<SubOpCounts>,
    has_dataset: bool,
) -> Vec<u8> {
    qr_rsp(
        0x8021,
        message_id,
        sop_class_uid,
        status,
        counts,
        has_dataset,
    )
}

/// Build an Implicit VR LE C-GET-RSP command set.
pub fn get_rsp(
    message_id: u16,
    sop_class_uid: &str,
    status: u16,
    counts: Option<SubOpCounts>,
    has_dataset: bool,
) -> Vec<u8> {
    qr_rsp(
        0x8010,
        message_id,
        sop_class_uid,
        status,
        counts,
        has_dataset,
    )
}

/// Build an Implicit VR LE C-STORE-RQ command set (for outbound C-MOVE/C-GET sub-operations).
pub fn store_rq(
    message_id: u16,
    sop_class_uid: &str,
    sop_instance_uid: &str,
    move_originator: Option<(&str, u16)>,
) -> Vec<u8> {
    let mut elems = vec![
        ui(tags::AFFECTED_SOP_CLASS_UID, sop_class_uid),
        us(tags::COMMAND_FIELD, 0x0001),
        us(tags::MESSAGE_ID, message_id),
        us(tags::PRIORITY, 0),
        us(tags::COMMAND_DATA_SET_TYPE, 0x0000),
        ui(tags::AFFECTED_SOP_INSTANCE_UID, sop_instance_uid),
    ];
    if let Some((orig_ae, orig_msg_id)) = move_originator {
        elems.push(ae(tags::MOVE_ORIGINATOR_APPLICATION_ENTITY_TITLE, orig_ae));
        elems.push(us(tags::MOVE_ORIGINATOR_MESSAGE_ID, orig_msg_id));
    }
    serialize(InMemDicomObject::command_from_element_iter(elems))
}

/// Parse a C-STORE-RSP command set and return `(message_id_being_responded_to, status)`.
pub fn parse_store_rsp_status(bytes: &[u8]) -> Result<(u16, u16), CommandError> {
    let obj = InMemDicomObject::read_dataset_with_ts(bytes, &IMPLICIT_VR_LITTLE_ENDIAN.erased())
        .map_err(|e| CommandError::Parse(e.to_string()))?;
    let command_field = u16_of(&obj, tags::COMMAND_FIELD, "CommandField")?;
    if command_field != 0x8001 {
        return Err(CommandError::Parse(format!(
            "expected C-STORE-RSP command field 0x8001, got 0x{command_field:04X}"
        )));
    }
    let message_id_being_responded_to = u16_of(
        &obj,
        tags::MESSAGE_ID_BEING_RESPONDED_TO,
        "MessageIDBeingRespondedTo",
    )?;
    let status = u16_of(&obj, tags::STATUS, "Status")?;
    Ok((message_id_being_responded_to, status))
}

pub fn failure_rsp(
    command_field: u16,
    message_id: u16,
    sop_class_uid: Option<&str>,
    status: u16,
) -> Vec<u8> {
    let mut elems = Vec::new();
    if let Some(uid) = sop_class_uid {
        elems.push(ui(tags::AFFECTED_SOP_CLASS_UID, uid));
    }
    elems.push(us(tags::COMMAND_FIELD, command_field | 0x8000));
    elems.push(us(tags::MESSAGE_ID_BEING_RESPONDED_TO, message_id));
    elems.push(us(tags::COMMAND_DATA_SET_TYPE, 0x0101));
    elems.push(us(tags::STATUS, status));
    serialize(InMemDicomObject::command_from_element_iter(elems))
}

#[cfg(test)]
pub(crate) fn test_store_rq(message_id: u16) -> Vec<u8> {
    serialize(InMemDicomObject::command_from_element_iter([
        ui(tags::AFFECTED_SOP_CLASS_UID, "1.2.840.10008.5.1.4.1.1.4"),
        us(tags::COMMAND_FIELD, 0x0001),
        us(tags::MESSAGE_ID, message_id),
        us(tags::PRIORITY, 0),
        us(tags::COMMAND_DATA_SET_TYPE, 0x0102),
        ui(tags::AFFECTED_SOP_INSTANCE_UID, "1.2.3.4"),
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(bytes: &[u8]) -> InMemDicomObject {
        InMemDicomObject::read_dataset_with_ts(bytes, &IMPLICIT_VR_LITTLE_ENDIAN.erased()).unwrap()
    }

    fn get(o: &InMemDicomObject, t: dicom_core::Tag) -> u16 {
        o.element(t).unwrap().to_int::<u16>().unwrap()
    }

    #[test]
    fn echo_rsp_parses_back() {
        let o = read(&echo_rsp(5, "1.2.840.10008.1.1"));
        assert_eq!(get(&o, tags::COMMAND_FIELD), 0x8030);
        assert_eq!(get(&o, tags::STATUS), 0);
        assert_eq!(get(&o, tags::MESSAGE_ID_BEING_RESPONDED_TO), 5);
    }

    #[test]
    fn failure_rsp_sets_response_bit() {
        let o = read(&failure_rsp(0x0020, 3, None, 0x0211));
        assert_eq!(get(&o, tags::COMMAND_FIELD), 0x8020);
        assert_eq!(get(&o, tags::STATUS), 0x0211);
    }

    #[test]
    fn store_request_parses() {
        match parse_command(&test_store_rq(9)).unwrap() {
            DimseRequest::Store {
                sop_instance_uid,
                sop_class_uid,
                ..
            } => {
                assert_eq!(sop_instance_uid, "1.2.3.4");
                assert_eq!(sop_class_uid, "1.2.840.10008.5.1.4.1.1.4");
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn find_request_parses() {
        let bytes = serialize(InMemDicomObject::command_from_element_iter([
            ui(tags::AFFECTED_SOP_CLASS_UID, "1.2.840.10008.5.1.4.1.2.2.1"),
            us(tags::COMMAND_FIELD, 0x0020),
            us(tags::MESSAGE_ID, 42),
            us(tags::PRIORITY, 0),
            us(tags::COMMAND_DATA_SET_TYPE, 0x0000),
        ]));
        assert_eq!(
            parse_command(&bytes).unwrap(),
            DimseRequest::Find {
                message_id: 42,
                sop_class_uid: "1.2.840.10008.5.1.4.1.2.2.1".to_owned(),
                has_dataset: true,
            }
        );
    }

    #[test]
    fn move_request_parses_and_requires_move_destination() {
        let bytes = serialize(InMemDicomObject::command_from_element_iter([
            ui(tags::AFFECTED_SOP_CLASS_UID, "1.2.840.10008.5.1.4.1.2.2.2"),
            us(tags::COMMAND_FIELD, 0x0021),
            us(tags::MESSAGE_ID, 17),
            us(tags::PRIORITY, 0),
            us(tags::COMMAND_DATA_SET_TYPE, 0x0000),
            ae(tags::MOVE_DESTINATION, "  DEST_AE  "),
        ]));
        assert_eq!(
            parse_command(&bytes).unwrap(),
            DimseRequest::Move {
                message_id: 17,
                sop_class_uid: "1.2.840.10008.5.1.4.1.2.2.2".to_owned(),
                move_destination: "DEST_AE".to_owned(),
                has_dataset: true,
            }
        );

        let missing_dest = serialize(InMemDicomObject::command_from_element_iter([
            ui(tags::AFFECTED_SOP_CLASS_UID, "1.2.840.10008.5.1.4.1.2.2.2"),
            us(tags::COMMAND_FIELD, 0x0021),
            us(tags::MESSAGE_ID, 17),
            us(tags::COMMAND_DATA_SET_TYPE, 0x0000),
        ]));
        assert!(matches!(
            parse_command(&missing_dest),
            Err(CommandError::Missing("MoveDestination"))
        ));

        let blank_dest = serialize(InMemDicomObject::command_from_element_iter([
            ui(tags::AFFECTED_SOP_CLASS_UID, "1.2.840.10008.5.1.4.1.2.2.2"),
            us(tags::COMMAND_FIELD, 0x0021),
            us(tags::MESSAGE_ID, 17),
            us(tags::COMMAND_DATA_SET_TYPE, 0x0000),
            ae(tags::MOVE_DESTINATION, "   "),
        ]));
        assert!(matches!(
            parse_command(&blank_dest),
            Err(CommandError::Missing("MoveDestination"))
        ));
    }

    #[test]
    fn get_request_parses() {
        let bytes = serialize(InMemDicomObject::command_from_element_iter([
            ui(tags::AFFECTED_SOP_CLASS_UID, "1.2.840.10008.5.1.4.1.2.2.3"),
            us(tags::COMMAND_FIELD, 0x0010),
            us(tags::MESSAGE_ID, 88),
            us(tags::PRIORITY, 0),
            us(tags::COMMAND_DATA_SET_TYPE, 0x0101),
        ]));
        assert_eq!(
            parse_command(&bytes).unwrap(),
            DimseRequest::Get {
                message_id: 88,
                sop_class_uid: "1.2.840.10008.5.1.4.1.2.2.3".to_owned(),
                has_dataset: false,
            }
        );
    }

    #[test]
    fn cancel_request_parses_without_message_id() {
        let bytes = serialize(InMemDicomObject::command_from_element_iter([
            us(tags::COMMAND_FIELD, 0x0FFF),
            us(tags::MESSAGE_ID_BEING_RESPONDED_TO, 42),
            us(tags::COMMAND_DATA_SET_TYPE, 0x0101),
        ]));
        assert_eq!(
            parse_command(&bytes).unwrap(),
            DimseRequest::Cancel {
                message_id_being_responded_to: 42,
            }
        );
    }

    #[test]
    fn find_rsp_roundtrips() {
        let pending = read(&find_rsp(11, "1.2.840.10008.5.1.4.1.2.2.1", 0xFF00, true));
        assert_eq!(get(&pending, tags::COMMAND_FIELD), 0x8020);
        assert_eq!(get(&pending, tags::MESSAGE_ID_BEING_RESPONDED_TO), 11);
        assert_eq!(get(&pending, tags::COMMAND_DATA_SET_TYPE), 0x0000);
        assert_eq!(get(&pending, tags::STATUS), 0xFF00);
        assert_eq!(
            uid_of(&pending, tags::AFFECTED_SOP_CLASS_UID).as_deref(),
            Some("1.2.840.10008.5.1.4.1.2.2.1")
        );

        let done = read(&find_rsp(11, "1.2.840.10008.5.1.4.1.2.2.1", 0x0000, false));
        assert_eq!(get(&done, tags::COMMAND_DATA_SET_TYPE), 0x0101);
        assert_eq!(get(&done, tags::STATUS), 0x0000);
    }

    #[test]
    fn move_rsp_and_get_rsp_handle_subop_counts() {
        let pending = read(&move_rsp(
            5,
            "1.2.840.10008.5.1.4.1.2.2.2",
            0xFF00,
            Some(SubOpCounts {
                remaining: 0,
                completed: 1,
                failed: 0,
                warning: 0,
            }),
            false,
        ));
        assert_eq!(get(&pending, tags::COMMAND_FIELD), 0x8021);
        assert_eq!(get(&pending, tags::MESSAGE_ID_BEING_RESPONDED_TO), 5);
        assert_eq!(get(&pending, tags::STATUS), 0xFF00);
        assert_eq!(get(&pending, tags::NUMBER_OF_REMAINING_SUBOPERATIONS), 0);
        assert_eq!(get(&pending, tags::NUMBER_OF_COMPLETED_SUBOPERATIONS), 1);
        assert_eq!(get(&pending, tags::NUMBER_OF_FAILED_SUBOPERATIONS), 0);
        assert_eq!(get(&pending, tags::NUMBER_OF_WARNING_SUBOPERATIONS), 0);

        let final_zero = read(&get_rsp(
            6,
            "1.2.840.10008.5.1.4.1.2.2.3",
            0x0000,
            Some(SubOpCounts {
                remaining: 0,
                completed: 3,
                failed: 1,
                warning: 2,
            }),
            false,
        ));
        assert_eq!(get(&final_zero, tags::COMMAND_FIELD), 0x8010);
        assert_eq!(get(&final_zero, tags::STATUS), 0x0000);
        assert!(
            final_zero
                .element(tags::NUMBER_OF_REMAINING_SUBOPERATIONS)
                .is_err()
        );
        assert_eq!(get(&final_zero, tags::NUMBER_OF_COMPLETED_SUBOPERATIONS), 3);
        assert_eq!(get(&final_zero, tags::NUMBER_OF_FAILED_SUBOPERATIONS), 1);
        assert_eq!(get(&final_zero, tags::NUMBER_OF_WARNING_SUBOPERATIONS), 2);

        let no_counts = read(&move_rsp(
            7,
            "1.2.840.10008.5.1.4.1.2.2.2",
            0xA702,
            None,
            true,
        ));
        assert_eq!(get(&no_counts, tags::COMMAND_DATA_SET_TYPE), 0x0000);
        assert!(
            no_counts
                .element(tags::NUMBER_OF_COMPLETED_SUBOPERATIONS)
                .is_err()
        );
    }

    #[test]
    fn store_rq_and_parse_store_rsp_status() {
        let without_orig = store_rq(3, "1.2.840.10008.5.1.4.1.1.2", "1.2.3.4", None);
        let parsed = parse_command(&without_orig).unwrap();
        assert_eq!(
            parsed,
            DimseRequest::Store {
                message_id: 3,
                sop_class_uid: "1.2.840.10008.5.1.4.1.1.2".to_owned(),
                sop_instance_uid: "1.2.3.4".to_owned(),
                has_dataset: true,
            }
        );
        let obj_no_orig = read(&without_orig);
        assert!(
            obj_no_orig
                .element(tags::MOVE_ORIGINATOR_APPLICATION_ENTITY_TITLE)
                .is_err()
        );
        assert!(
            obj_no_orig
                .element(tags::MOVE_ORIGINATOR_MESSAGE_ID)
                .is_err()
        );

        let with_orig = store_rq(
            4,
            "1.2.840.10008.5.1.4.1.1.2",
            "1.2.3.5",
            Some(("CALLING_AE", 99)),
        );
        let obj_orig = read(&with_orig);
        assert_eq!(
            ae_of(&obj_orig, tags::MOVE_ORIGINATOR_APPLICATION_ENTITY_TITLE).as_deref(),
            Some("CALLING_AE")
        );
        assert_eq!(get(&obj_orig, tags::MOVE_ORIGINATOR_MESSAGE_ID), 99);

        let rsp = store_rsp(4, "1.2.840.10008.5.1.4.1.1.2", "1.2.3.5", 0xB000);
        assert_eq!(parse_store_rsp_status(&rsp).unwrap(), (4, 0xB000));

        let wrong_rsp = echo_rsp(4, "1.2.840.10008.1.1");
        assert!(matches!(
            parse_store_rsp_status(&wrong_rsp),
            Err(CommandError::Parse(_))
        ));
    }
}
