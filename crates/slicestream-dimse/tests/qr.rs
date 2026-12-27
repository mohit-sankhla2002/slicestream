#![forbid(unsafe_code)]
//! End-to-end integration tests for DIMSE Query/Retrieve (C-FIND, C-MOVE, C-GET).

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use dicom_core::{DataElement, PrimitiveValue, VR, dicom_value};
use dicom_dictionary_std::{tags, uids};
use dicom_object::{FileMetaTableBuilder, InMemDicomObject};
use dicom_transfer_syntax_registry::TransferSyntaxIndex;
use dicom_transfer_syntax_registry::entries::{
    EXPLICIT_VR_LITTLE_ENDIAN, IMPLICIT_VR_LITTLE_ENDIAN,
};
use dicom_ul::association::client::AsyncClientAssociation;
use dicom_ul::association::server::ServerAssociationOptions;
use dicom_ul::pdu::{
    PDataValue, PDataValueType, PresentationContextResultReason, RequestorRoles, UserVariableItem,
};
use dicom_ul::{ClientAssociationOptions, Pdu};
use futures_util::TryStreamExt;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use slicestream_dimse::{
    DimseAuditEvent, DimseRequest, MoveDestination, PdvAssembler, PdvEvent, ScpConfig, StoreScp,
    SubOpCounts, parse_command, store_rq, store_rsp,
};
use slicestream_store::{
    Expectations, IngestSource, Ingestor, StorageBackend, StorageConfig, TieredCacheConfig,
};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

type Scu = AsyncClientAssociation<TcpStream>;

struct Harness {
    addr: SocketAddr,
    ingestor: Arc<Ingestor>,
    shutdown: CancellationToken,
    server: JoinHandle<std::io::Result<()>>,
    _dir: tempfile::TempDir,
}

impl Harness {
    async fn start(
        cfg: impl FnOnce(&mut ScpConfig),
        storage: impl FnOnce(&mut StorageConfig),
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("store");
        let mut scfg = StorageConfig {
            root,
            ..StorageConfig::default()
        };
        storage(&mut scfg);
        let ingestor = Ingestor::open(scfg).await.unwrap();
        Self::start_with_ingestor(dir, ingestor, cfg).await
    }

    async fn start_in_memory(cfg: impl FnOnce(&mut ScpConfig)) -> (Self, Arc<InMemory>) {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("store");
        let scfg = StorageConfig {
            root,
            backend: StorageBackend::Memory,
            cache: TieredCacheConfig {
                enabled: false,
                ..TieredCacheConfig::default()
            },
            ..StorageConfig::default()
        };
        let mem = Arc::new(InMemory::new());
        let store: Arc<dyn ObjectStore> = Arc::clone(&mem) as Arc<dyn ObjectStore>;
        let ingestor = Ingestor::open_with_object_store(scfg, store, "qr-test/".to_owned())
            .await
            .unwrap();
        let harness = Self::start_with_ingestor(dir, ingestor, cfg).await;
        (harness, mem)
    }

    async fn start_with_ingestor(
        dir: tempfile::TempDir,
        ingestor: Arc<Ingestor>,
        cfg: impl FnOnce(&mut ScpConfig),
    ) -> Self {
        let mut c = ScpConfig {
            addr: "127.0.0.1:0".parse().unwrap(),
            ..ScpConfig::default()
        };
        cfg(&mut c);
        let scp = StoreScp::bind(c, Arc::clone(&ingestor)).await.unwrap();
        let addr = scp.local_addr();
        let shutdown = CancellationToken::new();
        let server = tokio::spawn(scp.run(shutdown.clone()));
        Harness {
            addr,
            ingestor,
            shutdown,
            server,
            _dir: dir,
        }
    }

    async fn stop(self) {
        self.shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(40), self.server)
            .await
            .expect("server stops")
            .unwrap()
            .unwrap();
    }
}

fn qr_client_options(calling: &str, called: &str) -> ClientAssociationOptions<'static> {
    ClientAssociationOptions::new()
        .calling_ae_title(calling.to_string())
        .called_ae_title(called.to_string())
        .with_presentation_context(uids::VERIFICATION, vec![IMPLICIT_VR_LITTLE_ENDIAN.uid()])
        .with_presentation_context(
            uids::PATIENT_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
            vec![
                EXPLICIT_VR_LITTLE_ENDIAN.uid(),
                IMPLICIT_VR_LITTLE_ENDIAN.uid(),
            ],
        )
        .with_presentation_context(
            uids::PATIENT_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_MOVE,
            vec![
                EXPLICIT_VR_LITTLE_ENDIAN.uid(),
                IMPLICIT_VR_LITTLE_ENDIAN.uid(),
            ],
        )
        .with_presentation_context(
            uids::PATIENT_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_GET,
            vec![
                EXPLICIT_VR_LITTLE_ENDIAN.uid(),
                IMPLICIT_VR_LITTLE_ENDIAN.uid(),
            ],
        )
        .with_presentation_context(
            uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
            vec![
                EXPLICIT_VR_LITTLE_ENDIAN.uid(),
                IMPLICIT_VR_LITTLE_ENDIAN.uid(),
            ],
        )
        .with_presentation_context(
            uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_MOVE,
            vec![
                EXPLICIT_VR_LITTLE_ENDIAN.uid(),
                IMPLICIT_VR_LITTLE_ENDIAN.uid(),
            ],
        )
        .with_presentation_context(
            uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_GET,
            vec![
                EXPLICIT_VR_LITTLE_ENDIAN.uid(),
                IMPLICIT_VR_LITTLE_ENDIAN.uid(),
            ],
        )
        .read_timeout(Duration::from_secs(10))
        .connection_timeout(Duration::from_secs(10))
}

async fn connect_qr(addr: SocketAddr) -> Scu {
    qr_client_options("TESTSCU", "SLICESTREAM")
        .establish_async(addr)
        .await
        .expect("association accepted")
}

fn find_pc(scu: &Scu, abstract_syntax: &str) -> Option<(u8, String)> {
    scu.presentation_contexts().iter().find_map(|pc| {
        if pc.reason == PresentationContextResultReason::Acceptance
            && pc.abstract_syntax.trim_end_matches(['\0', ' ']) == abstract_syntax
        {
            Some((
                pc.id,
                pc.transfer_syntax.trim_end_matches(['\0', ' ']).to_owned(),
            ))
        } else {
            None
        }
    })
}

fn pc_for(scu: &Scu, abstract_syntax: &str) -> (u8, String) {
    find_pc(scu, abstract_syntax).expect("presentation context accepted")
}

fn command_bytes(elems: Vec<DataElement<InMemDicomObject>>) -> Vec<u8> {
    let mut buf = Vec::new();
    InMemDicomObject::command_from_element_iter(elems)
        .write_dataset_with_ts(&mut buf, &IMPLICIT_VR_LITTLE_ENDIAN.erased())
        .unwrap();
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

fn elem_str(tag: dicom_core::Tag, vr: VR, v: &str) -> DataElement<InMemDicomObject> {
    if v.is_empty() {
        DataElement::empty(tag, vr)
    } else {
        DataElement::new(tag, vr, PrimitiveValue::from(v))
    }
}

fn echo_rq(message_id: u16) -> Vec<u8> {
    command_bytes(vec![
        ui(tags::AFFECTED_SOP_CLASS_UID, uids::VERIFICATION),
        us(tags::COMMAND_FIELD, 0x0030),
        us(tags::MESSAGE_ID, message_id),
        us(tags::COMMAND_DATA_SET_TYPE, 0x0101),
    ])
}

fn find_rq(message_id: u16, sop_class: &str) -> Vec<u8> {
    command_bytes(vec![
        ui(tags::AFFECTED_SOP_CLASS_UID, sop_class),
        us(tags::COMMAND_FIELD, 0x0020),
        us(tags::MESSAGE_ID, message_id),
        us(tags::PRIORITY, 0),
        us(tags::COMMAND_DATA_SET_TYPE, 0x0000),
    ])
}

fn move_rq(message_id: u16, sop_class: &str, move_destination: &str) -> Vec<u8> {
    command_bytes(vec![
        ui(tags::AFFECTED_SOP_CLASS_UID, sop_class),
        us(tags::COMMAND_FIELD, 0x0021),
        us(tags::MESSAGE_ID, message_id),
        us(tags::PRIORITY, 0),
        us(tags::COMMAND_DATA_SET_TYPE, 0x0000),
        ae(tags::MOVE_DESTINATION, move_destination),
    ])
}

fn get_rq(message_id: u16, sop_class: &str) -> Vec<u8> {
    command_bytes(vec![
        ui(tags::AFFECTED_SOP_CLASS_UID, sop_class),
        us(tags::COMMAND_FIELD, 0x0010),
        us(tags::MESSAGE_ID, message_id),
        us(tags::PRIORITY, 0),
        us(tags::COMMAND_DATA_SET_TYPE, 0x0000),
    ])
}

fn cancel_rq(message_id_being_responded_to: u16) -> Vec<u8> {
    command_bytes(vec![
        us(tags::COMMAND_FIELD, 0x0FFF),
        us(
            tags::MESSAGE_ID_BEING_RESPONDED_TO,
            message_id_being_responded_to,
        ),
        us(tags::COMMAND_DATA_SET_TYPE, 0x0101),
    ])
}

fn pdv(pc_id: u8, value_type: PDataValueType, is_last: bool, data: Vec<u8>) -> Pdu {
    Pdu::PData {
        data: vec![PDataValue {
            presentation_context_id: pc_id,
            value_type,
            is_last,
            data,
        }],
    }
}

fn encode_dataset(obj: &InMemDicomObject, ts_uid: &str) -> Vec<u8> {
    let ts = dicom_transfer_syntax_registry::TransferSyntaxRegistry
        .get(ts_uid)
        .expect("known transfer syntax");
    let mut buf = Vec::new();
    obj.write_dataset_with_ts(&mut buf, ts).unwrap();
    buf
}

fn decode_dataset(bytes: &[u8], ts_uid: &str) -> InMemDicomObject {
    let ts = dicom_transfer_syntax_registry::TransferSyntaxRegistry
        .get(ts_uid)
        .expect("known transfer syntax");
    InMemDicomObject::read_dataset_with_ts(bytes, ts).unwrap()
}

async fn send_pdvs(scu: &mut Scu, pc_id: u8, value_type: PDataValueType, payload: &[u8]) {
    let max_pdu = scu.acceptor_max_pdu_length();
    let max = if max_pdu == 0 {
        16_384
    } else {
        (max_pdu as usize).saturating_sub(6).clamp(64, 16_384)
    };
    if payload.is_empty() {
        scu.send(&pdv(pc_id, value_type, true, Vec::new()))
            .await
            .unwrap();
        return;
    }
    let chunks: Vec<&[u8]> = payload.chunks(max).collect();
    let n = chunks.len();
    for (i, chunk) in chunks.into_iter().enumerate() {
        scu.send(&pdv(pc_id, value_type.clone(), i + 1 == n, chunk.to_vec()))
            .await
            .unwrap();
    }
}

struct DimseMessage {
    pc_id: u8,
    cmd: InMemDicomObject,
    dataset: Option<Vec<u8>>,
}

struct PdvReader {
    queued: VecDeque<PDataValue>,
}

impl PdvReader {
    fn new() -> Self {
        Self {
            queued: VecDeque::new(),
        }
    }

    async fn next_pdv(&mut self, scu: &mut Scu) -> PDataValue {
        loop {
            if let Some(v) = self.queued.pop_front() {
                return v;
            }
            match scu.receive().await.unwrap() {
                Pdu::PData { data } => self.queued.extend(data),
                other => panic!("unexpected PDU {other:?}"),
            }
        }
    }

    async fn read_message(&mut self, scu: &mut Scu) -> DimseMessage {
        let mut cmd_buf = Vec::new();
        let mut cmd_pc_id = None;
        loop {
            let v = self.next_pdv(scu).await;
            assert_eq!(v.value_type, PDataValueType::Command);
            match cmd_pc_id {
                None => cmd_pc_id = Some(v.presentation_context_id),
                Some(id) => assert_eq!(id, v.presentation_context_id),
            }
            cmd_buf.extend_from_slice(&v.data);
            if v.is_last {
                break;
            }
        }
        let pc_id = cmd_pc_id.expect("at least one command PDV");
        let cmd = InMemDicomObject::read_dataset_with_ts(
            &cmd_buf[..],
            &IMPLICIT_VR_LITTLE_ENDIAN.erased(),
        )
        .unwrap();
        let ds_type = cmd
            .element(tags::COMMAND_DATA_SET_TYPE)
            .unwrap()
            .to_int::<u16>()
            .unwrap();
        let dataset = if ds_type != 0x0101 {
            let mut ds_buf = Vec::new();
            loop {
                let v = self.next_pdv(scu).await;
                assert_eq!(v.value_type, PDataValueType::Data);
                assert_eq!(v.presentation_context_id, pc_id);
                ds_buf.extend_from_slice(&v.data);
                if v.is_last {
                    break;
                }
            }
            Some(ds_buf)
        } else {
            None
        };
        DimseMessage {
            pc_id,
            cmd,
            dataset,
        }
    }
}

fn cmd_u16(cmd: &InMemDicomObject, tag: dicom_core::Tag) -> u16 {
    cmd.element(tag).unwrap().to_int::<u16>().unwrap()
}

fn cmd_counts(cmd: &InMemDicomObject) -> SubOpCounts {
    let opt = |tag| {
        cmd.element(tag)
            .ok()
            .and_then(|e| e.to_int::<u16>().ok())
            .unwrap_or(0)
    };
    SubOpCounts {
        remaining: opt(tags::NUMBER_OF_REMAINING_SUBOPERATIONS),
        completed: opt(tags::NUMBER_OF_COMPLETED_SUBOPERATIONS),
        failed: opt(tags::NUMBER_OF_FAILED_SUBOPERATIONS),
        warning: opt(tags::NUMBER_OF_WARNING_SUBOPERATIONS),
    }
}

fn str_val(obj: &InMemDicomObject, tag: dicom_core::Tag) -> Option<String> {
    let s = obj.element(tag).ok()?.to_str().ok()?;
    let trimmed = s.trim_matches(['\0', ' ']);
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_owned())
    }
}

async fn run_find(
    scu: &mut Scu,
    reader: &mut PdvReader,
    msg_id: u16,
    sop_class: &str,
    ident: &InMemDicomObject,
) -> (Vec<InMemDicomObject>, u16) {
    let (pc_id, ts_uid) = pc_for(scu, sop_class);
    send_pdvs(
        scu,
        pc_id,
        PDataValueType::Command,
        &find_rq(msg_id, sop_class),
    )
    .await;
    let ident_bytes = encode_dataset(ident, &ts_uid);
    send_pdvs(scu, pc_id, PDataValueType::Data, &ident_bytes).await;

    let mut matches = Vec::new();
    loop {
        let msg = reader.read_message(scu).await;
        assert_eq!(cmd_u16(&msg.cmd, tags::COMMAND_FIELD), 0x8020);
        assert_eq!(
            cmd_u16(&msg.cmd, tags::MESSAGE_ID_BEING_RESPONDED_TO),
            msg_id
        );
        let status = cmd_u16(&msg.cmd, tags::STATUS);
        if matches!(status, 0xFF00 | 0xFF01) {
            let ds = msg.dataset.expect("pending C-FIND-RSP must carry dataset");
            matches.push(decode_dataset(&ds, &ts_uid));
        } else {
            assert!(
                msg.dataset.is_none(),
                "final C-FIND-RSP should not carry dataset"
            );
            return (matches, status);
        }
    }
}

struct MoveOutcome {
    pending_counts: Vec<SubOpCounts>,
    final_status: u16,
    final_counts: SubOpCounts,
    failed_sop_uids: Vec<String>,
}

async fn run_move(
    scu: &mut Scu,
    reader: &mut PdvReader,
    msg_id: u16,
    sop_class: &str,
    move_dest: &str,
    ident: &InMemDicomObject,
) -> MoveOutcome {
    let (pc_id, ts_uid) = pc_for(scu, sop_class);
    send_pdvs(
        scu,
        pc_id,
        PDataValueType::Command,
        &move_rq(msg_id, sop_class, move_dest),
    )
    .await;
    let ident_bytes = encode_dataset(ident, &ts_uid);
    send_pdvs(scu, pc_id, PDataValueType::Data, &ident_bytes).await;

    let mut pending_counts = Vec::new();
    loop {
        let msg = reader.read_message(scu).await;
        assert_eq!(cmd_u16(&msg.cmd, tags::COMMAND_FIELD), 0x8021);
        assert_eq!(
            cmd_u16(&msg.cmd, tags::MESSAGE_ID_BEING_RESPONDED_TO),
            msg_id
        );
        let status = cmd_u16(&msg.cmd, tags::STATUS);
        if status == 0xFF00 {
            pending_counts.push(cmd_counts(&msg.cmd));
        } else {
            let failed_sop_uids = if let Some(ds_bytes) = msg.dataset {
                extract_failed_uids(&decode_dataset(&ds_bytes, &ts_uid))
            } else {
                Vec::new()
            };
            return MoveOutcome {
                pending_counts,
                final_status: status,
                final_counts: cmd_counts(&msg.cmd),
                failed_sop_uids,
            };
        }
    }
}

fn extract_failed_uids(obj: &InMemDicomObject) -> Vec<String> {
    let Ok(elem) = obj.element(tags::FAILED_SOP_INSTANCE_UID_LIST) else {
        return Vec::new();
    };
    elem.strings()
        .unwrap()
        .iter()
        .map(|s| s.trim_matches(['\0', ' ']).to_owned())
        .filter(|s| !s.is_empty())
        .collect()
}

struct FixtureSpec<'a> {
    patient_id: &'a str,
    patient_name: &'a str,
    patient_birth_date: Option<&'a str>,
    patient_sex: Option<&'a str>,
    study_uid: &'a str,
    study_date: &'a str,
    accession_number: Option<&'a str>,
    study_description: Option<&'a str>,
    series_uid: &'a str,
    modality: &'a str,
    series_number: i32,
    series_description: Option<&'a str>,
    sop_uid: &'a str,
    sop_class_uid: &'a str,
    instance_number: i32,
}

fn build_fixture_part10(spec: &FixtureSpec<'_>) -> Vec<u8> {
    let rows: u16 = 8;
    let cols: u16 = 8;
    let pixel_len = rows as usize * cols as usize * 2;
    let pixels: Vec<u8> = (0..pixel_len)
        .map(|i| ((i + spec.instance_number as usize) & 0xFF) as u8)
        .collect();

    let mut elems = vec![
        elem_str(tags::SOP_CLASS_UID, VR::UI, spec.sop_class_uid),
        elem_str(tags::SOP_INSTANCE_UID, VR::UI, spec.sop_uid),
        elem_str(tags::STUDY_DATE, VR::DA, spec.study_date),
        elem_str(tags::MODALITY, VR::CS, spec.modality),
        elem_str(tags::PATIENT_NAME, VR::PN, spec.patient_name),
        elem_str(tags::PATIENT_ID, VR::LO, spec.patient_id),
        elem_str(tags::STUDY_INSTANCE_UID, VR::UI, spec.study_uid),
        elem_str(tags::SERIES_INSTANCE_UID, VR::UI, spec.series_uid),
        elem_str(tags::SERIES_NUMBER, VR::IS, &spec.series_number.to_string()),
        elem_str(
            tags::INSTANCE_NUMBER,
            VR::IS,
            &spec.instance_number.to_string(),
        ),
        DataElement::new(tags::SAMPLES_PER_PIXEL, VR::US, PrimitiveValue::from(1_u16)),
        elem_str(tags::PHOTOMETRIC_INTERPRETATION, VR::CS, "MONOCHROME2"),
        DataElement::new(tags::ROWS, VR::US, PrimitiveValue::from(rows)),
        DataElement::new(tags::COLUMNS, VR::US, PrimitiveValue::from(cols)),
        DataElement::new(tags::BITS_ALLOCATED, VR::US, PrimitiveValue::from(16_u16)),
        DataElement::new(tags::BITS_STORED, VR::US, PrimitiveValue::from(12_u16)),
        DataElement::new(tags::HIGH_BIT, VR::US, PrimitiveValue::from(11_u16)),
        DataElement::new(
            tags::PIXEL_REPRESENTATION,
            VR::US,
            PrimitiveValue::from(0_u16),
        ),
        DataElement::new(tags::PIXEL_DATA, VR::OW, PrimitiveValue::from(pixels)),
    ];
    if let Some(v) = spec.patient_birth_date {
        elems.push(elem_str(tags::PATIENT_BIRTH_DATE, VR::DA, v));
    }
    if let Some(v) = spec.patient_sex {
        elems.push(elem_str(tags::PATIENT_SEX, VR::CS, v));
    }
    if let Some(v) = spec.accession_number {
        elems.push(elem_str(tags::ACCESSION_NUMBER, VR::SH, v));
    }
    if let Some(v) = spec.study_description {
        elems.push(elem_str(tags::STUDY_DESCRIPTION, VR::LO, v));
    }
    if let Some(v) = spec.series_description {
        elems.push(elem_str(tags::SERIES_DESCRIPTION, VR::LO, v));
    }

    let obj = InMemDicomObject::from_element_iter(elems);
    let file = obj
        .with_meta(
            FileMetaTableBuilder::new()
                .transfer_syntax(uids::EXPLICIT_VR_LITTLE_ENDIAN)
                .media_storage_sop_class_uid(spec.sop_class_uid)
                .media_storage_sop_instance_uid(spec.sop_uid),
        )
        .unwrap();
    let mut buf = Vec::new();
    file.write_all(&mut buf).unwrap();
    buf
}

async fn ingest_fixture(ingestor: &Ingestor, spec: &FixtureSpec<'_>) {
    let bytes = build_fixture_part10(spec);
    let mut temp = ingestor.create_temp().unwrap();
    temp.write_chunk(&bytes).await.unwrap();
    let spooled = temp.finish().await.unwrap();
    ingestor
        .ingest(
            spooled,
            IngestSource::Dimse {
                calling_ae: "SEED".to_owned(),
                called_ae: "SLICESTREAM".to_owned(),
            },
            Expectations::default(),
        )
        .await
        .unwrap();
}

async fn seed_catalog(ingestor: &Ingestor) {
    let specs = [
        // Patient 1, Study 1A (CT, 2 series, 3 instances)
        FixtureSpec {
            patient_id: "PAT001",
            patient_name: "Doe^Jane",
            patient_birth_date: Some("19800515"),
            patient_sex: Some("F"),
            study_uid: "2.25.100.1",
            study_date: "20240110",
            accession_number: Some("ACC101"),
            study_description: Some("Chest CT"),
            series_uid: "2.25.100.1.1",
            modality: "CT",
            series_number: 1,
            series_description: Some("Lung"),
            sop_uid: "2.25.100.1.1.1",
            sop_class_uid: uids::CT_IMAGE_STORAGE,
            instance_number: 1,
        },
        FixtureSpec {
            patient_id: "PAT001",
            patient_name: "Doe^Jane",
            patient_birth_date: Some("19800515"),
            patient_sex: Some("F"),
            study_uid: "2.25.100.1",
            study_date: "20240110",
            accession_number: Some("ACC101"),
            study_description: Some("Chest CT"),
            series_uid: "2.25.100.1.1",
            modality: "CT",
            series_number: 1,
            series_description: Some("Lung"),
            sop_uid: "2.25.100.1.1.2",
            sop_class_uid: uids::CT_IMAGE_STORAGE,
            instance_number: 2,
        },
        FixtureSpec {
            patient_id: "PAT001",
            patient_name: "Doe^Jane",
            patient_birth_date: Some("19800515"),
            patient_sex: Some("F"),
            study_uid: "2.25.100.1",
            study_date: "20240110",
            accession_number: Some("ACC101"),
            study_description: Some("Chest CT"),
            series_uid: "2.25.100.1.2",
            modality: "CT",
            series_number: 2,
            series_description: Some("Mediastinum"),
            sop_uid: "2.25.100.1.2.1",
            sop_class_uid: uids::CT_IMAGE_STORAGE,
            instance_number: 1,
        },
        // Patient 1, Study 1B (MR, 1 series, 1 instance)
        FixtureSpec {
            patient_id: "PAT001",
            patient_name: "Doe^Jane",
            patient_birth_date: Some("19800515"),
            patient_sex: Some("F"),
            study_uid: "2.25.100.2",
            study_date: "20250320",
            accession_number: Some("ACC102"),
            study_description: Some("Brain MR"),
            series_uid: "2.25.100.2.1",
            modality: "MR",
            series_number: 1,
            series_description: Some("T1"),
            sop_uid: "2.25.100.2.1.1",
            sop_class_uid: uids::MR_IMAGE_STORAGE,
            instance_number: 1,
        },
        // Patient 2, Study 2A (CT, 1 series, 2 instances)
        FixtureSpec {
            patient_id: "PAT002",
            patient_name: "Smith^John",
            patient_birth_date: Some("19751102"),
            patient_sex: Some("M"),
            study_uid: "2.25.200.1",
            study_date: "20250615",
            accession_number: Some("ACC201"),
            study_description: Some("Abdomen CT"),
            series_uid: "2.25.200.1.1",
            modality: "CT",
            series_number: 1,
            series_description: Some("Portal"),
            sop_uid: "2.25.200.1.1.1",
            sop_class_uid: uids::CT_IMAGE_STORAGE,
            instance_number: 1,
        },
        FixtureSpec {
            patient_id: "PAT002",
            patient_name: "Smith^John",
            patient_birth_date: Some("19751102"),
            patient_sex: Some("M"),
            study_uid: "2.25.200.1",
            study_date: "20250615",
            accession_number: Some("ACC201"),
            study_description: Some("Abdomen CT"),
            series_uid: "2.25.200.1.1",
            modality: "CT",
            series_number: 1,
            series_description: Some("Portal"),
            sop_uid: "2.25.200.1.1.2",
            sop_class_uid: uids::CT_IMAGE_STORAGE,
            instance_number: 2,
        },
        // Patient 3, Study 3A (CT, 1 series, 1 instance)
        FixtureSpec {
            patient_id: "PAT003",
            patient_name: "Smyth^Alice",
            patient_birth_date: Some("19900101"),
            patient_sex: Some("F"),
            study_uid: "2.25.300.1",
            study_date: "20260105",
            accession_number: Some("ACC301"),
            study_description: Some("Spine CT"),
            series_uid: "2.25.300.1.1",
            modality: "CT",
            series_number: 1,
            series_description: Some("Lumbar"),
            sop_uid: "2.25.300.1.1.1",
            sop_class_uid: uids::CT_IMAGE_STORAGE,
            instance_number: 1,
        },
    ];

    for spec in &specs {
        ingest_fixture(ingestor, spec).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c_find_study_root_and_patient_root_levels() {
    let h = Harness::start(|_| {}, |_| {}).await;
    seed_catalog(&h.ingestor).await;

    let mut scu = connect_qr(h.addr).await;
    let mut reader = PdvReader::new();

    // Patient Root - PATIENT level (all 3 patients)
    let patient_ident = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "PATIENT"),
        DataElement::empty(tags::PATIENT_ID, VR::LO),
        DataElement::empty(tags::PATIENT_NAME, VR::PN),
        DataElement::empty(tags::PATIENT_BIRTH_DATE, VR::DA),
        DataElement::empty(tags::PATIENT_SEX, VR::CS),
        DataElement::empty(tags::NUMBER_OF_PATIENT_RELATED_STUDIES, VR::IS),
        DataElement::empty(tags::NUMBER_OF_PATIENT_RELATED_SERIES, VR::IS),
        DataElement::empty(tags::NUMBER_OF_PATIENT_RELATED_INSTANCES, VR::IS),
    ]);
    let (matches, status) = run_find(
        &mut scu,
        &mut reader,
        1,
        uids::PATIENT_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
        &patient_ident,
    )
    .await;
    assert_eq!(status, 0x0000);
    assert_eq!(matches.len(), 3);
    let pat1 = matches
        .iter()
        .find(|m| str_val(m, tags::PATIENT_ID).as_deref() == Some("PAT001"))
        .expect("PAT001 returned");
    assert_eq!(
        str_val(pat1, tags::PATIENT_NAME).as_deref(),
        Some("Doe^Jane")
    );
    assert_eq!(
        str_val(pat1, tags::PATIENT_BIRTH_DATE).as_deref(),
        Some("19800515")
    );
    assert_eq!(str_val(pat1, tags::PATIENT_SEX).as_deref(), Some("F"));
    assert_eq!(
        str_val(pat1, tags::NUMBER_OF_PATIENT_RELATED_STUDIES).as_deref(),
        Some("2")
    );
    assert_eq!(
        str_val(pat1, tags::NUMBER_OF_PATIENT_RELATED_SERIES).as_deref(),
        Some("3")
    );
    assert_eq!(
        str_val(pat1, tags::NUMBER_OF_PATIENT_RELATED_INSTANCES).as_deref(),
        Some("4")
    );
    assert_eq!(
        str_val(pat1, tags::RETRIEVE_AE_TITLE).as_deref(),
        Some("SLICESTREAM")
    );
    assert_eq!(
        str_val(pat1, tags::INSTANCE_AVAILABILITY).as_deref(),
        Some("ONLINE")
    );

    // Patient Root - STUDY level for PAT001
    let pr_study_ident = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "STUDY"),
        elem_str(tags::PATIENT_ID, VR::LO, "PAT001"),
        DataElement::empty(tags::STUDY_INSTANCE_UID, VR::UI),
        DataElement::empty(tags::STUDY_DESCRIPTION, VR::LO),
        DataElement::empty(tags::NUMBER_OF_STUDY_RELATED_SERIES, VR::IS),
        DataElement::empty(tags::NUMBER_OF_STUDY_RELATED_INSTANCES, VR::IS),
    ]);
    let (matches, status) = run_find(
        &mut scu,
        &mut reader,
        2,
        uids::PATIENT_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
        &pr_study_ident,
    )
    .await;
    assert_eq!(status, 0x0000);
    let mut study_uids: Vec<String> = matches
        .iter()
        .filter_map(|m| str_val(m, tags::STUDY_INSTANCE_UID))
        .collect();
    study_uids.sort();
    assert_eq!(study_uids, vec!["2.25.100.1", "2.25.100.2"]);

    // Patient Root - SERIES level for 2.25.100.1
    let pr_series_ident = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "SERIES"),
        elem_str(tags::STUDY_INSTANCE_UID, VR::UI, "2.25.100.1"),
        DataElement::empty(tags::SERIES_INSTANCE_UID, VR::UI),
        DataElement::empty(tags::SERIES_NUMBER, VR::IS),
        DataElement::empty(tags::NUMBER_OF_SERIES_RELATED_INSTANCES, VR::IS),
    ]);
    let (matches, status) = run_find(
        &mut scu,
        &mut reader,
        3,
        uids::PATIENT_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
        &pr_series_ident,
    )
    .await;
    assert_eq!(status, 0x0000);
    assert_eq!(matches.len(), 2);

    // Patient Root - IMAGE level for 2.25.100.1.1
    let pr_image_ident = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "IMAGE"),
        elem_str(tags::SERIES_INSTANCE_UID, VR::UI, "2.25.100.1.1"),
        DataElement::empty(tags::SOP_INSTANCE_UID, VR::UI),
        DataElement::empty(tags::INSTANCE_NUMBER, VR::IS),
    ]);
    let (matches, status) = run_find(
        &mut scu,
        &mut reader,
        4,
        uids::PATIENT_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
        &pr_image_ident,
    )
    .await;
    assert_eq!(status, 0x0000);
    let mut sop_uids: Vec<String> = matches
        .iter()
        .filter_map(|m| str_val(m, tags::SOP_INSTANCE_UID))
        .collect();
    sop_uids.sort();
    assert_eq!(sop_uids, vec!["2.25.100.1.1.1", "2.25.100.1.1.2"]);

    // Study Root - STUDY level (all 4 studies)
    let sr_study_ident = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "STUDY"),
        DataElement::empty(tags::STUDY_INSTANCE_UID, VR::UI),
        DataElement::empty(tags::MODALITIES_IN_STUDY, VR::CS),
    ]);
    let (matches, status) = run_find(
        &mut scu,
        &mut reader,
        5,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
        &sr_study_ident,
    )
    .await;
    assert_eq!(status, 0x0000);
    assert_eq!(matches.len(), 4);

    // Study Root - SERIES level for 2.25.100.2
    let sr_series_ident = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "SERIES"),
        elem_str(tags::STUDY_INSTANCE_UID, VR::UI, "2.25.100.2"),
        DataElement::empty(tags::SERIES_INSTANCE_UID, VR::UI),
        DataElement::empty(tags::MODALITY, VR::CS),
        DataElement::empty(tags::SERIES_DESCRIPTION, VR::LO),
        DataElement::empty(tags::NUMBER_OF_SERIES_RELATED_INSTANCES, VR::IS),
    ]);
    let (matches, status) = run_find(
        &mut scu,
        &mut reader,
        6,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
        &sr_series_ident,
    )
    .await;
    assert_eq!(status, 0x0000);
    assert_eq!(matches.len(), 1);
    assert_eq!(str_val(&matches[0], tags::MODALITY).as_deref(), Some("MR"));
    assert_eq!(
        str_val(&matches[0], tags::SERIES_DESCRIPTION).as_deref(),
        Some("T1")
    );
    assert_eq!(
        str_val(&matches[0], tags::NUMBER_OF_SERIES_RELATED_INSTANCES).as_deref(),
        Some("1")
    );

    // Study Root - IMAGE level for 2.25.200.1 / 2.25.200.1.1
    let sr_image_ident = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "IMAGE"),
        elem_str(tags::STUDY_INSTANCE_UID, VR::UI, "2.25.200.1"),
        elem_str(tags::SERIES_INSTANCE_UID, VR::UI, "2.25.200.1.1"),
        DataElement::empty(tags::SOP_INSTANCE_UID, VR::UI),
        DataElement::empty(tags::SOP_CLASS_UID, VR::UI),
        DataElement::empty(tags::INSTANCE_NUMBER, VR::IS),
        DataElement::empty(tags::ROWS, VR::US),
        DataElement::empty(tags::COLUMNS, VR::US),
        DataElement::empty(tags::BITS_ALLOCATED, VR::US),
    ]);
    let (matches, status) = run_find(
        &mut scu,
        &mut reader,
        7,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
        &sr_image_ident,
    )
    .await;
    assert_eq!(status, 0x0000);
    assert_eq!(matches.len(), 2);
    for m in &matches {
        assert_eq!(
            str_val(m, tags::SOP_CLASS_UID).as_deref(),
            Some(uids::CT_IMAGE_STORAGE)
        );
        assert_eq!(m.element(tags::ROWS).unwrap().to_int::<u16>().unwrap(), 8);
        assert_eq!(
            m.element(tags::COLUMNS).unwrap().to_int::<u16>().unwrap(),
            8
        );
        assert_eq!(
            m.element(tags::BITS_ALLOCATED)
                .unwrap()
                .to_int::<u16>()
                .unwrap(),
            16
        );
    }

    scu.release().await.unwrap();
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c_find_wildcards_date_ranges_uid_lists_and_case_insensitive_patient_name() {
    let h = Harness::start(|_| {}, |_| {}).await;
    seed_catalog(&h.ingestor).await;

    let mut scu = connect_qr(h.addr).await;
    let mut reader = PdvReader::new();

    // Wildcard (* and ?) + case-insensitive PatientName at STUDY level
    let wild_study = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "STUDY"),
        elem_str(tags::PATIENT_NAME, VR::PN, "sm?th*"),
        DataElement::empty(tags::STUDY_INSTANCE_UID, VR::UI),
    ]);
    let (matches, status) = run_find(
        &mut scu,
        &mut reader,
        1,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
        &wild_study,
    )
    .await;
    assert_eq!(status, 0x0000);
    let mut uids_matched: Vec<String> = matches
        .iter()
        .filter_map(|m| str_val(m, tags::STUDY_INSTANCE_UID))
        .collect();
    uids_matched.sort();
    assert_eq!(uids_matched, vec!["2.25.200.1", "2.25.300.1"]);

    // Case-insensitive exact PatientName at PATIENT level
    let exact_pn_patient = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "PATIENT"),
        elem_str(tags::PATIENT_NAME, VR::PN, "DOE^jane"),
        DataElement::empty(tags::PATIENT_ID, VR::LO),
    ]);
    let (matches, status) = run_find(
        &mut scu,
        &mut reader,
        2,
        uids::PATIENT_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
        &exact_pn_patient,
    )
    .await;
    assert_eq!(status, 0x0000);
    assert_eq!(matches.len(), 1);
    assert_eq!(
        str_val(&matches[0], tags::PATIENT_ID).as_deref(),
        Some("PAT001")
    );

    // Wildcard StudyDescription
    let wild_desc = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "STUDY"),
        elem_str(tags::STUDY_DESCRIPTION, VR::LO, "*CT"),
        DataElement::empty(tags::STUDY_INSTANCE_UID, VR::UI),
    ]);
    let (matches, status) = run_find(
        &mut scu,
        &mut reader,
        3,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
        &wild_desc,
    )
    .await;
    assert_eq!(status, 0x0000);
    assert_eq!(matches.len(), 3);

    // Closed StudyDate range: 20250101-20251231 -> 2.25.100.2 and 2.25.200.1
    let closed_range = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "STUDY"),
        elem_str(tags::STUDY_DATE, VR::DA, "20250101-20251231"),
        DataElement::empty(tags::STUDY_INSTANCE_UID, VR::UI),
    ]);
    let (matches, status) = run_find(
        &mut scu,
        &mut reader,
        4,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
        &closed_range,
    )
    .await;
    assert_eq!(status, 0x0000);
    let mut uids_matched: Vec<String> = matches
        .iter()
        .filter_map(|m| str_val(m, tags::STUDY_INSTANCE_UID))
        .collect();
    uids_matched.sort();
    assert_eq!(uids_matched, vec!["2.25.100.2", "2.25.200.1"]);

    // Open-ended lower StudyDate range: 20250601- -> 2.25.200.1 and 2.25.300.1
    let open_lower = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "STUDY"),
        elem_str(tags::STUDY_DATE, VR::DA, "20250601-"),
        DataElement::empty(tags::STUDY_INSTANCE_UID, VR::UI),
    ]);
    let (matches, status) = run_find(
        &mut scu,
        &mut reader,
        5,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
        &open_lower,
    )
    .await;
    assert_eq!(status, 0x0000);
    let mut uids_matched: Vec<String> = matches
        .iter()
        .filter_map(|m| str_val(m, tags::STUDY_INSTANCE_UID))
        .collect();
    uids_matched.sort();
    assert_eq!(uids_matched, vec!["2.25.200.1", "2.25.300.1"]);

    // Open-ended upper StudyDate range: -20250320 -> 2.25.100.1 and 2.25.100.2
    let open_upper = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "STUDY"),
        elem_str(tags::STUDY_DATE, VR::DA, "-20250320"),
        DataElement::empty(tags::STUDY_INSTANCE_UID, VR::UI),
    ]);
    let (matches, status) = run_find(
        &mut scu,
        &mut reader,
        6,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
        &open_upper,
    )
    .await;
    assert_eq!(status, 0x0000);
    let mut uids_matched: Vec<String> = matches
        .iter()
        .filter_map(|m| str_val(m, tags::STUDY_INSTANCE_UID))
        .collect();
    uids_matched.sort();
    assert_eq!(uids_matched, vec!["2.25.100.1", "2.25.100.2"]);

    // UID list matching (`\`-separated) at STUDY and IMAGE levels
    let uid_list_study = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "STUDY"),
        elem_str(tags::STUDY_INSTANCE_UID, VR::UI, "2.25.100.1\\2.25.300.1"),
    ]);
    let (matches, status) = run_find(
        &mut scu,
        &mut reader,
        7,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
        &uid_list_study,
    )
    .await;
    assert_eq!(status, 0x0000);
    let mut uids_matched: Vec<String> = matches
        .iter()
        .filter_map(|m| str_val(m, tags::STUDY_INSTANCE_UID))
        .collect();
    uids_matched.sort();
    assert_eq!(uids_matched, vec!["2.25.100.1", "2.25.300.1"]);

    let uid_list_image = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "IMAGE"),
        elem_str(
            tags::SOP_INSTANCE_UID,
            VR::UI,
            "2.25.100.1.1.1\\2.25.200.1.1.2",
        ),
    ]);
    let (matches, status) = run_find(
        &mut scu,
        &mut reader,
        8,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
        &uid_list_image,
    )
    .await;
    assert_eq!(status, 0x0000);
    let mut sop_matched: Vec<String> = matches
        .iter()
        .filter_map(|m| str_val(m, tags::SOP_INSTANCE_UID))
        .collect();
    sop_matched.sort();
    assert_eq!(sop_matched, vec!["2.25.100.1.1.1", "2.25.200.1.1.2"]);

    scu.release().await.unwrap();
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c_find_max_find_results_caps_matches() {
    let h = Harness::start(|c| c.max_find_results = 2, |_| {}).await;
    seed_catalog(&h.ingestor).await;

    let mut scu = connect_qr(h.addr).await;
    let mut reader = PdvReader::new();

    // 4 studies exist in catalog, capped to 2 pending matches + 0x0000.
    let study_ident = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "STUDY"),
        DataElement::empty(tags::STUDY_INSTANCE_UID, VR::UI),
    ]);
    let (matches, status) = run_find(
        &mut scu,
        &mut reader,
        1,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
        &study_ident,
    )
    .await;
    assert_eq!(status, 0x0000);
    assert_eq!(matches.len(), 2);

    // 3 patients exist in catalog, capped to 2 pending matches + 0x0000.
    let patient_ident = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "PATIENT"),
        DataElement::empty(tags::PATIENT_ID, VR::LO),
    ]);
    let (matches, status) = run_find(
        &mut scu,
        &mut reader,
        2,
        uids::PATIENT_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
        &patient_ident,
    )
    .await;
    assert_eq!(status, 0x0000);
    assert_eq!(matches.len(), 2);

    scu.release().await.unwrap();
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c_find_invalid_or_missing_level_returns_a900() {
    let h = Harness::start(|_| {}, |_| {}).await;
    let mut scu = connect_qr(h.addr).await;
    let mut reader = PdvReader::new();

    // Missing QueryRetrieveLevel -> 0xA900
    let missing =
        InMemDicomObject::from_element_iter([DataElement::empty(tags::STUDY_INSTANCE_UID, VR::UI)]);
    let (matches, status) = run_find(
        &mut scu,
        &mut reader,
        1,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
        &missing,
    )
    .await;
    assert!(matches.is_empty());
    assert_eq!(status, 0xA900);

    // Invalid QueryRetrieveLevel -> 0xA900
    let invalid = InMemDicomObject::from_element_iter([elem_str(
        tags::QUERY_RETRIEVE_LEVEL,
        VR::CS,
        "FRAME",
    )]);
    let (matches, status) = run_find(
        &mut scu,
        &mut reader,
        2,
        uids::PATIENT_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
        &invalid,
    )
    .await;
    assert!(matches.is_empty());
    assert_eq!(status, 0xA900);

    // PATIENT level on Study Root -> 0xA900
    let patient_on_study_root = InMemDicomObject::from_element_iter([elem_str(
        tags::QUERY_RETRIEVE_LEVEL,
        VR::CS,
        "PATIENT",
    )]);
    let (matches, status) = run_find(
        &mut scu,
        &mut reader,
        3,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
        &patient_on_study_root,
    )
    .await;
    assert!(matches.is_empty());
    assert_eq!(status, 0xA900);

    scu.release().await.unwrap();
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_retrieve_disabled_rejects_qr() {
    let h = Harness::start(
        |c| {
            c.query_retrieve_enabled = false;
            c.move_destinations = vec![MoveDestination {
                ae_title: "DEST_SCP".to_owned(),
                addr: "127.0.0.1:11199".to_owned(),
                tls: false,
            }];
        },
        |_| {},
    )
    .await;

    let mut scu = connect_qr(h.addr).await;
    let mut reader = PdvReader::new();

    // C-ECHO still works when Q/R is disabled.
    let (echo_pc, _) = pc_for(&scu, uids::VERIFICATION);
    send_pdvs(&mut scu, echo_pc, PDataValueType::Command, &echo_rq(1)).await;
    let echo_msg = reader.read_message(&mut scu).await;
    assert_eq!(cmd_u16(&echo_msg.cmd, tags::STATUS), 0x0000);

    // Either the Q/R presentation context was rejected at negotiation or the
    // SCP returns 0x0211 (Unrecognized Operation) when a Q/R command is sent.
    if let Some((find_pc_id, ts_uid)) =
        find_pc(&scu, uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND)
    {
        send_pdvs(
            &mut scu,
            find_pc_id,
            PDataValueType::Command,
            &find_rq(2, uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND),
        )
        .await;
        let ident = InMemDicomObject::from_element_iter([elem_str(
            tags::QUERY_RETRIEVE_LEVEL,
            VR::CS,
            "STUDY",
        )]);
        send_pdvs(
            &mut scu,
            find_pc_id,
            PDataValueType::Data,
            &encode_dataset(&ident, &ts_uid),
        )
        .await;
        let msg = reader.read_message(&mut scu).await;
        assert_eq!(cmd_u16(&msg.cmd, tags::STATUS), 0x0211);
    }

    if let Some((move_pc_id, ts_uid)) =
        find_pc(&scu, uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_MOVE)
    {
        send_pdvs(
            &mut scu,
            move_pc_id,
            PDataValueType::Command,
            &move_rq(
                3,
                uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_MOVE,
                "DEST_SCP",
            ),
        )
        .await;
        let ident = InMemDicomObject::from_element_iter([
            elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "STUDY"),
            elem_str(tags::STUDY_INSTANCE_UID, VR::UI, "2.25.100.1"),
        ]);
        send_pdvs(
            &mut scu,
            move_pc_id,
            PDataValueType::Data,
            &encode_dataset(&ident, &ts_uid),
        )
        .await;
        let msg = reader.read_message(&mut scu).await;
        assert_eq!(cmd_u16(&msg.cmd, tags::STATUS), 0x0211);
    }

    if let Some((get_pc_id, ts_uid)) =
        find_pc(&scu, uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_GET)
    {
        send_pdvs(
            &mut scu,
            get_pc_id,
            PDataValueType::Command,
            &get_rq(4, uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_GET),
        )
        .await;
        let ident = InMemDicomObject::from_element_iter([
            elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "STUDY"),
            elem_str(tags::STUDY_INSTANCE_UID, VR::UI, "2.25.100.1"),
        ]);
        send_pdvs(
            &mut scu,
            get_pc_id,
            PDataValueType::Data,
            &encode_dataset(&ident, &ts_uid),
        )
        .await;
        let msg = reader.read_message(&mut scu).await;
        assert_eq!(cmd_u16(&msg.cmd, tags::STATUS), 0x0211);
    }

    scu.release().await.unwrap();
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c_move_study_series_instance_and_multi_uid_to_second_scp() {
    let dest = Harness::start(|c| c.ae_title = "DEST_SCP".to_owned(), |_| {}).await;
    let src = Harness::start(
        |c| {
            c.move_destinations = vec![MoveDestination {
                ae_title: "DEST_SCP".to_owned(),
                addr: dest.addr.to_string(),
                tls: false,
            }];
        },
        |_| {},
    )
    .await;
    seed_catalog(&src.ingestor).await;

    let mut scu = connect_qr(src.addr).await;
    let mut reader = PdvReader::new();

    // 1. IMAGE level (single instance)
    let img_ident = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "IMAGE"),
        elem_str(tags::SOP_INSTANCE_UID, VR::UI, "2.25.100.1.1.1"),
    ]);
    let out = run_move(
        &mut scu,
        &mut reader,
        1,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_MOVE,
        "DEST_SCP",
        &img_ident,
    )
    .await;
    assert_eq!(out.final_status, 0x0000);
    assert!(out.failed_sop_uids.is_empty());
    assert_eq!(
        out.final_counts,
        SubOpCounts {
            remaining: 0,
            completed: 1,
            failed: 0,
            warning: 0,
        }
    );
    let row = dest
        .ingestor
        .index()
        .instance("2.25.100.1.1.1")
        .await
        .unwrap()
        .expect("instance arrived at destination SCP");
    assert_eq!(row.source, "dimse");
    assert_eq!(row.calling_ae.as_deref(), Some("SLICESTREAM"));
    assert!(
        dest.ingestor
            .index()
            .instance("2.25.100.1.1.2")
            .await
            .unwrap()
            .is_none()
    );

    // 2. SERIES level (2 instances in 2.25.100.1.1)
    let series_ident = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "SERIES"),
        elem_str(tags::STUDY_INSTANCE_UID, VR::UI, "2.25.100.1"),
        elem_str(tags::SERIES_INSTANCE_UID, VR::UI, "2.25.100.1.1"),
    ]);
    let out = run_move(
        &mut scu,
        &mut reader,
        2,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_MOVE,
        "DEST_SCP",
        &series_ident,
    )
    .await;
    assert_eq!(out.final_status, 0x0000);
    assert_eq!(out.pending_counts.len(), 1);
    assert_eq!(
        out.pending_counts[0],
        SubOpCounts {
            remaining: 1,
            completed: 1,
            failed: 0,
            warning: 0,
        }
    );
    assert_eq!(out.final_counts.completed, 2);
    assert!(
        dest.ingestor
            .index()
            .instance("2.25.100.1.1.2")
            .await
            .unwrap()
            .is_some()
    );

    // 3. STUDY level (3 instances across 2 series of 2.25.100.1)
    let study_ident = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "STUDY"),
        elem_str(tags::STUDY_INSTANCE_UID, VR::UI, "2.25.100.1"),
    ]);
    let out = run_move(
        &mut scu,
        &mut reader,
        3,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_MOVE,
        "DEST_SCP",
        &study_ident,
    )
    .await;
    assert_eq!(out.final_status, 0x0000);
    assert_eq!(out.pending_counts.len(), 2);
    assert_eq!(out.final_counts.completed, 3);
    assert!(
        dest.ingestor
            .index()
            .instance("2.25.100.1.2.1")
            .await
            .unwrap()
            .is_some()
    );

    // 4. Multi-UID (`\`) STUDY retrieval (2.25.100.2 + 2.25.200.1 = 3 instances)
    let multi_ident = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "STUDY"),
        elem_str(tags::STUDY_INSTANCE_UID, VR::UI, "2.25.100.2\\2.25.200.1"),
    ]);
    let out = run_move(
        &mut scu,
        &mut reader,
        4,
        uids::PATIENT_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_MOVE,
        "DEST_SCP",
        &multi_ident,
    )
    .await;
    assert_eq!(out.final_status, 0x0000);
    assert_eq!(out.final_counts.completed, 3);
    for uid in ["2.25.100.2.1.1", "2.25.200.1.1.1", "2.25.200.1.1.2"] {
        assert!(
            dest.ingestor.index().instance(uid).await.unwrap().is_some(),
            "missing moved instance {uid}"
        );
    }

    // 5. Empty match completes immediately with 0x0000 and zero counts
    let empty_ident = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "STUDY"),
        elem_str(tags::STUDY_INSTANCE_UID, VR::UI, "2.25.999999"),
    ]);
    let out = run_move(
        &mut scu,
        &mut reader,
        5,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_MOVE,
        "DEST_SCP",
        &empty_ident,
    )
    .await;
    assert_eq!(out.final_status, 0x0000);
    assert_eq!(out.final_counts, SubOpCounts::default());

    scu.release().await.unwrap();
    src.stop().await;
    dest.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c_move_implicit_vr_le_fallback_reencodes_explicit_vr_le() {
    // Minimal custom DICOM receiver that strictly negotiates ONLY Implicit VR LE.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dest_addr = listener.local_addr().unwrap();

    let receiver_task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let opts = ServerAssociationOptions::new()
            .ae_title("IMPL_DEST")
            .promiscuous(false)
            .with_abstract_syntax(uids::CT_IMAGE_STORAGE)
            .with_transfer_syntax(IMPLICIT_VR_LITTLE_ENDIAN.uid())
            .read_timeout(Duration::from_secs(10))
            .write_timeout(Duration::from_secs(10));
        let mut assoc = opts.establish_async(stream).await.unwrap();

        let ct_pc = assoc
            .presentation_contexts()
            .iter()
            .find(|pc| {
                pc.reason == PresentationContextResultReason::Acceptance
                    && pc.abstract_syntax.trim_end_matches(['\0', ' ']) == uids::CT_IMAGE_STORAGE
            })
            .expect("CT Image Storage context accepted");
        assert_eq!(
            ct_pc.transfer_syntax.trim_end_matches(['\0', ' ']),
            IMPLICIT_VR_LITTLE_ENDIAN.uid(),
            "destination only accepted Implicit VR LE"
        );

        let mut assembler = PdvAssembler::new(64 * 1024);
        let mut received_ds = Vec::new();
        let mut store_info = None;
        loop {
            match assoc.receive().await.unwrap() {
                Pdu::PData { data } => {
                    for item in data {
                        if let Some(ev) = assembler.push(item).unwrap() {
                            match ev {
                                PdvEvent::Command { pc_id, bytes } => {
                                    let req = parse_command(&bytes).unwrap();
                                    match req {
                                        DimseRequest::Store {
                                            message_id,
                                            sop_class_uid,
                                            sop_instance_uid,
                                            ..
                                        } => {
                                            let cmd_obj = InMemDicomObject::read_dataset_with_ts(
                                                &bytes[..],
                                                &IMPLICIT_VR_LITTLE_ENDIAN.erased(),
                                            )
                                            .unwrap();
                                            assert_eq!(
                                                str_val(
                                                    &cmd_obj,
                                                    tags::MOVE_ORIGINATOR_APPLICATION_ENTITY_TITLE
                                                )
                                                .as_deref(),
                                                Some("TESTSCU")
                                            );
                                            assert_eq!(
                                                cmd_u16(&cmd_obj, tags::MOVE_ORIGINATOR_MESSAGE_ID),
                                                9
                                            );
                                            store_info = Some((
                                                pc_id,
                                                message_id,
                                                sop_class_uid,
                                                sop_instance_uid,
                                            ));
                                        }
                                        other => panic!("unexpected command {other:?}"),
                                    }
                                }
                                PdvEvent::Data { chunk, last, .. } => {
                                    received_ds.extend_from_slice(&chunk);
                                    if last {
                                        let (pc_id, msg_id, sop_class, sop_inst) =
                                            store_info.take().unwrap();
                                        let rsp = store_rsp(msg_id, &sop_class, &sop_inst, 0x0000);
                                        assoc
                                            .send(&pdv(pc_id, PDataValueType::Command, true, rsp))
                                            .await
                                            .unwrap();
                                    }
                                }
                            }
                        }
                    }
                }
                Pdu::ReleaseRQ => {
                    assoc.send(&Pdu::ReleaseRP).await.unwrap();
                    break;
                }
                other => panic!("unexpected PDU {other:?}"),
            }
        }
        received_ds
    });

    let src = Harness::start(
        |c| {
            c.move_destinations = vec![MoveDestination {
                ae_title: "IMPL_DEST".to_owned(),
                addr: dest_addr.to_string(),
                tls: false,
            }];
        },
        |_| {},
    )
    .await;

    // Ingest an Explicit VR LE instance.
    let spec = FixtureSpec {
        patient_id: "PAT_EXP",
        patient_name: "Explicit^Blob",
        patient_birth_date: None,
        patient_sex: None,
        study_uid: "2.25.400.1",
        study_date: "20250401",
        accession_number: None,
        study_description: Some("Implicit Fallback"),
        series_uid: "2.25.400.1.1",
        modality: "CT",
        series_number: 1,
        series_description: None,
        sop_uid: "2.25.400.1.1.1",
        sop_class_uid: uids::CT_IMAGE_STORAGE,
        instance_number: 1,
    };
    ingest_fixture(&src.ingestor, &spec).await;

    let mut scu = connect_qr(src.addr).await;
    let mut reader = PdvReader::new();
    let ident = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "IMAGE"),
        elem_str(tags::SOP_INSTANCE_UID, VR::UI, spec.sop_uid),
    ]);
    let out = run_move(
        &mut scu,
        &mut reader,
        9,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_MOVE,
        "IMPL_DEST",
        &ident,
    )
    .await;
    assert_eq!(out.final_status, 0x0000);
    assert_eq!(out.final_counts.completed, 1);
    assert_eq!(out.final_counts.failed, 0);

    let received_ds = receiver_task.await.unwrap();
    // First element (0008,0016) SOPClassUID must carry a 4-byte Implicit VR LE length
    // rather than Explicit VR "UI" bytes, and decode cleanly as Implicit VR LE.
    assert_eq!(
        &received_ds[0..8],
        &[0x08, 0x00, 0x16, 0x00, 0x1A, 0x00, 0x00, 0x00],
        "expected Implicit VR LE header for (0008,0016) SOPClassUID"
    );
    let obj = decode_dataset(&received_ds, uids::IMPLICIT_VR_LITTLE_ENDIAN);
    assert_eq!(
        str_val(&obj, tags::SOP_INSTANCE_UID).as_deref(),
        Some(spec.sop_uid)
    );
    assert_eq!(
        str_val(&obj, tags::PATIENT_NAME).as_deref(),
        Some("Explicit^Blob")
    );
    assert_eq!(
        obj.element(tags::PIXEL_DATA)
            .unwrap()
            .to_bytes()
            .unwrap()
            .len(),
        128
    );

    scu.release().await.unwrap();
    src.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c_move_unknown_and_unreachable_destinations() {
    // Bind and immediately drop a TCP listener to obtain an unused local port.
    let dead_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = dead_listener.local_addr().unwrap();
    drop(dead_listener);

    let h = Harness::start(
        |c| {
            c.connect_timeout_secs = 2;
            c.move_destinations = vec![MoveDestination {
                ae_title: "DEAD_AE".to_owned(),
                addr: dead_addr.to_string(),
                tls: false,
            }];
        },
        |_| {},
    )
    .await;

    for idx in 1..=2 {
        ingest_fixture(
            &h.ingestor,
            &FixtureSpec {
                patient_id: "PAT_ERR",
                patient_name: "Error^Case",
                patient_birth_date: None,
                patient_sex: None,
                study_uid: "2.25.450.1",
                study_date: "20250501",
                accession_number: None,
                study_description: None,
                series_uid: "2.25.450.1.1",
                modality: "CT",
                series_number: 1,
                series_description: None,
                sop_uid: &format!("2.25.450.1.1.{idx}"),
                sop_class_uid: uids::CT_IMAGE_STORAGE,
                instance_number: idx,
            },
        )
        .await;
    }

    let mut scu = connect_qr(h.addr).await;
    let mut reader = PdvReader::new();
    let ident = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "STUDY"),
        elem_str(tags::STUDY_INSTANCE_UID, VR::UI, "2.25.450.1"),
    ]);

    // Unknown move destination AE -> 0xA801
    let unknown = run_move(
        &mut scu,
        &mut reader,
        1,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_MOVE,
        "UNKNOWN_AE",
        &ident,
    )
    .await;
    assert_eq!(unknown.final_status, 0xA801);

    // Unreachable move destination -> 0xA702 with failed = 2
    let unreachable = run_move(
        &mut scu,
        &mut reader,
        2,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_MOVE,
        "DEAD_AE",
        &ident,
    )
    .await;
    assert_eq!(unreachable.final_status, 0xA702);
    assert_eq!(unreachable.final_counts.failed, 2);

    scu.release().await.unwrap();
    h.stop().await;
}

struct GetOutcome {
    received_sops: Vec<(String, InMemDicomObject, Vec<u8>)>,
    pending_counts: Vec<SubOpCounts>,
    final_status: u16,
    final_counts: SubOpCounts,
    failed_sop_uids: Vec<String>,
}

async fn run_get(
    scu: &mut Scu,
    reader: &mut PdvReader,
    msg_id: u16,
    sop_class: &str,
    ident: &InMemDicomObject,
    mut on_sub_store: impl FnMut(&str) -> (u16, bool),
) -> GetOutcome {
    let (get_pc_id, get_ts_uid) = pc_for(scu, sop_class);
    send_pdvs(
        scu,
        get_pc_id,
        PDataValueType::Command,
        &get_rq(msg_id, sop_class),
    )
    .await;
    let ident_bytes = encode_dataset(ident, &get_ts_uid);
    send_pdvs(scu, get_pc_id, PDataValueType::Data, &ident_bytes).await;

    let mut received_sops = Vec::new();
    let mut pending_counts = Vec::new();
    loop {
        let msg = reader.read_message(scu).await;
        let cmd_field = cmd_u16(&msg.cmd, tags::COMMAND_FIELD);
        match cmd_field {
            0x0001 => {
                // SCP-originated C-STORE-RQ on the same association.
                let sub_msg_id = cmd_u16(&msg.cmd, tags::MESSAGE_ID);
                let sop_class_uid = str_val(&msg.cmd, tags::AFFECTED_SOP_CLASS_UID).unwrap();
                let sop_inst_uid = str_val(&msg.cmd, tags::AFFECTED_SOP_INSTANCE_UID).unwrap();
                let neg_ts = scu
                    .presentation_contexts()
                    .iter()
                    .find(|pc| pc.id == msg.pc_id)
                    .map(|pc| pc.transfer_syntax.trim_end_matches(['\0', ' ']).to_owned())
                    .expect("accepted sub-store presentation context");
                let raw_ds = msg.dataset.expect("C-STORE-RQ must carry dataset");
                let obj = decode_dataset(&raw_ds, &neg_ts);
                let (reply_status, send_cancel) = on_sub_store(&sop_inst_uid);
                if send_cancel {
                    // Send C-CANCEL-RQ before C-STORE-RSP so wait_get_store_rsp
                    // deterministically records the cancellation before the next instance.
                    let cancel_pdu =
                        pdv(get_pc_id, PDataValueType::Command, true, cancel_rq(msg_id));
                    scu.send(&cancel_pdu).await.unwrap();
                }
                let rsp = store_rsp(sub_msg_id, &sop_class_uid, &sop_inst_uid, reply_status);
                send_pdvs(scu, msg.pc_id, PDataValueType::Command, &rsp).await;
                received_sops.push((sop_inst_uid, obj, raw_ds));
            }
            0x8010 => {
                assert_eq!(
                    cmd_u16(&msg.cmd, tags::MESSAGE_ID_BEING_RESPONDED_TO),
                    msg_id
                );
                let status = cmd_u16(&msg.cmd, tags::STATUS);
                if status == 0xFF00 {
                    pending_counts.push(cmd_counts(&msg.cmd));
                } else {
                    let failed_sop_uids = if let Some(ds_bytes) = msg.dataset {
                        extract_failed_uids(&decode_dataset(&ds_bytes, &get_ts_uid))
                    } else {
                        Vec::new()
                    };
                    return GetOutcome {
                        received_sops,
                        pending_counts,
                        final_status: status,
                        final_counts: cmd_counts(&msg.cmd),
                        failed_sop_uids,
                    };
                }
            }
            other => panic!("unexpected DIMSE command field 0x{other:04X} during C-GET"),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c_get_explicit_and_implicit_fallback_with_role_selection() {
    let h = Harness::start(|_| {}, |_| {}).await;
    for idx in 1..=2 {
        ingest_fixture(
            &h.ingestor,
            &FixtureSpec {
                patient_id: "PAT_GET",
                patient_name: "Get^Patient",
                patient_birth_date: None,
                patient_sex: None,
                study_uid: "2.25.500.1",
                study_date: "20250701",
                accession_number: None,
                study_description: Some("C-GET Study"),
                series_uid: "2.25.500.1.1",
                modality: "CT",
                series_number: 1,
                series_description: None,
                sop_uid: &format!("2.25.500.1.1.{idx}"),
                sop_class_uid: uids::CT_IMAGE_STORAGE,
                instance_number: idx,
            },
        )
        .await;
    }

    let series_ident = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "SERIES"),
        elem_str(tags::STUDY_INSTANCE_UID, VR::UI, "2.25.500.1"),
        elem_str(tags::SERIES_INSTANCE_UID, VR::UI, "2.25.500.1.1"),
    ]);

    // 1. Explicit VR LE passthrough with SCU/SCP role selection.
    let mut scu_exp = qr_client_options("GETSCU", "SLICESTREAM")
        .with_presentation_context(
            uids::CT_IMAGE_STORAGE,
            vec![EXPLICIT_VR_LITTLE_ENDIAN.uid()],
        )
        .with_role_selection(uids::CT_IMAGE_STORAGE, true, true)
        .establish_async(h.addr)
        .await
        .unwrap();

    // Verify role selection negotiation was accepted by StoreScp.
    let role_ok = scu_exp.user_variables().iter().any(|uv| {
        matches!(
            uv,
            UserVariableItem::ScuScpRoleSelectionSubItem(
                uid,
                RequestorRoles {
                    scu: true,
                    scp: true
                }
            ) if uid.trim_end_matches('\0') == uids::CT_IMAGE_STORAGE
        )
    });
    assert!(role_ok, "expected CT Image Storage SCU/SCP role selection");
    let (_, ct_ts) = pc_for(&scu_exp, uids::CT_IMAGE_STORAGE);
    assert_eq!(ct_ts, EXPLICIT_VR_LITTLE_ENDIAN.uid());

    let mut reader = PdvReader::new();
    let out = run_get(
        &mut scu_exp,
        &mut reader,
        1,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_GET,
        &series_ident,
        |_| (0x0000, false),
    )
    .await;
    assert_eq!(out.final_status, 0x0000);
    assert_eq!(out.final_counts.completed, 2);
    assert_eq!(out.final_counts.failed, 0);
    assert_eq!(out.received_sops.len(), 2);
    for (uid, obj, _) in &out.received_sops {
        assert_eq!(
            str_val(obj, tags::SOP_INSTANCE_UID).as_deref(),
            Some(uid.as_str())
        );
        assert_eq!(
            obj.element(tags::PIXEL_DATA)
                .unwrap()
                .to_bytes()
                .unwrap()
                .len(),
            128
        );
    }
    scu_exp.release().await.unwrap();

    // 2. Implicit VR LE fallback (SCU proposes ONLY Implicit VR LE for CT Image Storage).
    let mut scu_imp = qr_client_options("GETSCU_IMP", "SLICESTREAM")
        .with_presentation_context(
            uids::CT_IMAGE_STORAGE,
            vec![IMPLICIT_VR_LITTLE_ENDIAN.uid()],
        )
        .with_role_selection(uids::CT_IMAGE_STORAGE, true, true)
        .establish_async(h.addr)
        .await
        .unwrap();
    let (_, ct_ts_imp) = pc_for(&scu_imp, uids::CT_IMAGE_STORAGE);
    assert_eq!(ct_ts_imp, IMPLICIT_VR_LITTLE_ENDIAN.uid());

    let mut reader_imp = PdvReader::new();
    let out_imp = run_get(
        &mut scu_imp,
        &mut reader_imp,
        2,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_GET,
        &series_ident,
        |_| (0x0000, false),
    )
    .await;
    assert_eq!(out_imp.final_status, 0x0000);
    assert_eq!(out_imp.final_counts.completed, 2);
    assert_eq!(out_imp.received_sops.len(), 2);
    for (_, obj, raw_ds) in &out_imp.received_sops {
        assert_eq!(
            &raw_ds[0..8],
            &[0x08, 0x00, 0x16, 0x00, 0x1A, 0x00, 0x00, 0x00],
            "Implicit VR LE fallback dataset should use 4-byte implicit lengths"
        );
        assert_eq!(
            obj.element(tags::PIXEL_DATA)
                .unwrap()
                .to_bytes()
                .unwrap()
                .len(),
            128
        );
    }
    scu_imp.release().await.unwrap();

    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c_get_partial_failure_returns_b000_and_failed_sop_list() {
    let h = Harness::start(|_| {}, |_| {}).await;
    for idx in 1..=3 {
        ingest_fixture(
            &h.ingestor,
            &FixtureSpec {
                patient_id: "PAT_FAIL",
                patient_name: "Partial^Fail",
                patient_birth_date: None,
                patient_sex: None,
                study_uid: "2.25.600.1",
                study_date: "20250801",
                accession_number: None,
                study_description: None,
                series_uid: "2.25.600.1.1",
                modality: "CT",
                series_number: 1,
                series_description: None,
                sop_uid: &format!("2.25.600.1.1.{idx}"),
                sop_class_uid: uids::CT_IMAGE_STORAGE,
                instance_number: idx,
            },
        )
        .await;
    }

    let mut scu = qr_client_options("GETFAIL", "SLICESTREAM")
        .with_presentation_context(
            uids::CT_IMAGE_STORAGE,
            vec![EXPLICIT_VR_LITTLE_ENDIAN.uid()],
        )
        .with_role_selection(uids::CT_IMAGE_STORAGE, true, true)
        .establish_async(h.addr)
        .await
        .unwrap();

    let ident = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "STUDY"),
        elem_str(tags::STUDY_INSTANCE_UID, VR::UI, "2.25.600.1"),
    ]);

    let mut reader = PdvReader::new();
    let mut sub_index = 0usize;
    let mut rejected_uid = String::new();
    let out = run_get(
        &mut scu,
        &mut reader,
        10,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_GET,
        &ident,
        |sop_uid| {
            sub_index += 1;
            if sub_index == 2 {
                rejected_uid = sop_uid.to_owned();
                (0xC000, false)
            } else {
                (0x0000, false)
            }
        },
    )
    .await;

    assert_eq!(out.final_status, 0xB000);
    assert_eq!(out.pending_counts.len(), 2);
    assert_eq!(
        out.final_counts,
        SubOpCounts {
            remaining: 0,
            completed: 2,
            failed: 1,
            warning: 0,
        }
    );
    assert_eq!(out.failed_sop_uids, vec![rejected_uid]);

    scu.release().await.unwrap();
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c_get_cancel_stops_remaining_sub_operations_with_fe00() {
    let h = Harness::start(|_| {}, |_| {}).await;
    for idx in 1..=3 {
        ingest_fixture(
            &h.ingestor,
            &FixtureSpec {
                patient_id: "PAT_CAN",
                patient_name: "Cancel^Test",
                patient_birth_date: None,
                patient_sex: None,
                study_uid: "2.25.700.1",
                study_date: "20250901",
                accession_number: None,
                study_description: None,
                series_uid: "2.25.700.1.1",
                modality: "CT",
                series_number: 1,
                series_description: None,
                sop_uid: &format!("2.25.700.1.1.{idx}"),
                sop_class_uid: uids::CT_IMAGE_STORAGE,
                instance_number: idx,
            },
        )
        .await;
    }

    let mut scu = qr_client_options("GETCANCEL", "SLICESTREAM")
        .with_presentation_context(
            uids::CT_IMAGE_STORAGE,
            vec![EXPLICIT_VR_LITTLE_ENDIAN.uid()],
        )
        .with_role_selection(uids::CT_IMAGE_STORAGE, true, true)
        .establish_async(h.addr)
        .await
        .unwrap();

    let ident = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "STUDY"),
        elem_str(tags::STUDY_INSTANCE_UID, VR::UI, "2.25.700.1"),
    ]);

    let mut reader = PdvReader::new();
    let out = run_get(
        &mut scu,
        &mut reader,
        77,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_GET,
        &ident,
        |_| (0x0000, true),
    )
    .await;

    assert_eq!(out.final_status, 0xFE00);
    assert_eq!(out.received_sops.len(), 1);
    assert_eq!(
        out.final_counts,
        SubOpCounts {
            remaining: 2,
            completed: 1,
            failed: 0,
            warning: 0,
        }
    );

    scu.release().await.unwrap();
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn qr_over_in_memory_object_store() {
    let (dest, dest_mem) = Harness::start_in_memory(|c| c.ae_title = "MEM_DEST".to_owned()).await;
    let (src, src_mem) = Harness::start_in_memory(|c| {
        c.move_destinations = vec![MoveDestination {
            ae_title: "MEM_DEST".to_owned(),
            addr: dest.addr.to_string(),
            tls: false,
        }];
    })
    .await;

    assert_eq!(src.ingestor.blobs().backend_kind(), "memory");
    assert!(src.ingestor.blobs().cache_stats().is_none());

    for idx in 1..=2 {
        ingest_fixture(
            &src.ingestor,
            &FixtureSpec {
                patient_id: "PAT_MEM",
                patient_name: "Memory^Store",
                patient_birth_date: None,
                patient_sex: None,
                study_uid: "2.25.800.1",
                study_date: "20251015",
                accession_number: Some("ACCMEM"),
                study_description: Some("InMemory Study"),
                series_uid: "2.25.800.1.1",
                modality: "CT",
                series_number: 1,
                series_description: None,
                sop_uid: &format!("2.25.800.1.1.{idx}"),
                sop_class_uid: uids::CT_IMAGE_STORAGE,
                instance_number: idx,
            },
        )
        .await;
    }

    let src_objects: Vec<_> = src_mem.list(None).try_collect().await.unwrap();
    assert_eq!(src_objects.len(), 2);

    let mut scu = qr_client_options("MEMSCU", "SLICESTREAM")
        .with_presentation_context(
            uids::CT_IMAGE_STORAGE,
            vec![EXPLICIT_VR_LITTLE_ENDIAN.uid()],
        )
        .with_role_selection(uids::CT_IMAGE_STORAGE, true, true)
        .establish_async(src.addr)
        .await
        .unwrap();
    let mut reader = PdvReader::new();

    // 1. C-FIND over InMemory store
    let find_ident = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "STUDY"),
        elem_str(tags::ACCESSION_NUMBER, VR::SH, "ACCMEM"),
        DataElement::empty(tags::STUDY_INSTANCE_UID, VR::UI),
        DataElement::empty(tags::NUMBER_OF_STUDY_RELATED_INSTANCES, VR::IS),
    ]);
    let (matches, status) = run_find(
        &mut scu,
        &mut reader,
        1,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
        &find_ident,
    )
    .await;
    assert_eq!(status, 0x0000);
    assert_eq!(matches.len(), 1);
    assert_eq!(
        str_val(&matches[0], tags::STUDY_INSTANCE_UID).as_deref(),
        Some("2.25.800.1")
    );
    assert_eq!(
        str_val(&matches[0], tags::NUMBER_OF_STUDY_RELATED_INSTANCES).as_deref(),
        Some("2")
    );

    // 2. C-GET over InMemory store
    let retrieve_ident = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "STUDY"),
        elem_str(tags::STUDY_INSTANCE_UID, VR::UI, "2.25.800.1"),
    ]);
    let get_out = run_get(
        &mut scu,
        &mut reader,
        2,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_GET,
        &retrieve_ident,
        |_| (0x0000, false),
    )
    .await;
    assert_eq!(get_out.final_status, 0x0000);
    assert_eq!(get_out.final_counts.completed, 2);
    assert_eq!(get_out.received_sops.len(), 2);

    // 3. C-MOVE over InMemory store to an InMemory destination SCP
    let move_out = run_move(
        &mut scu,
        &mut reader,
        3,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_MOVE,
        "MEM_DEST",
        &retrieve_ident,
    )
    .await;
    assert_eq!(move_out.final_status, 0x0000);
    assert_eq!(move_out.final_counts.completed, 2);

    let dest_objects: Vec<_> = dest_mem.list(None).try_collect().await.unwrap();
    assert_eq!(dest_objects.len(), 2);
    let dest_series = dest.ingestor.index().list_series().await.unwrap();
    assert_eq!(dest_series.len(), 1);
    assert_eq!(dest_series[0].instance_count, 2);

    scu.release().await.unwrap();
    src.stop().await;
    dest.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn audit_hook_receives_store_find_get_and_move_events() {
    let dest = Harness::start(|c| c.ae_title = "AUDIT_DEST".to_owned(), |_| {}).await;

    let events: Arc<std::sync::Mutex<Vec<DimseAuditEvent>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));
    let events_for_hook = Arc::clone(&events);

    let dir = tempfile::tempdir().unwrap();
    let scfg = StorageConfig {
        root: dir.path().join("store"),
        ..StorageConfig::default()
    };
    let ingestor = Ingestor::open(scfg).await.unwrap();
    let scp_cfg = ScpConfig {
        addr: "127.0.0.1:0".parse().unwrap(),
        move_destinations: vec![MoveDestination {
            ae_title: "AUDIT_DEST".to_owned(),
            addr: dest.addr.to_string(),
            tls: false,
        }],
        ..ScpConfig::default()
    };
    let scp = StoreScp::bind(scp_cfg, Arc::clone(&ingestor))
        .await
        .unwrap()
        .with_audit_hook(Arc::new(move |ev| {
            events_for_hook.lock().unwrap().push(ev);
        }));
    let addr = scp.local_addr();
    let shutdown = CancellationToken::new();
    let server = tokio::spawn(scp.run(shutdown.clone()));

    let mut scu = qr_client_options("AUDIT_SCU", "SLICESTREAM")
        .with_presentation_context(
            uids::CT_IMAGE_STORAGE,
            vec![EXPLICIT_VR_LITTLE_ENDIAN.uid()],
        )
        .with_role_selection(uids::CT_IMAGE_STORAGE, true, true)
        .establish_async(addr)
        .await
        .unwrap();
    let mut reader = PdvReader::new();

    // 1. C-STORE
    let study_uid = "2.25.9001.1";
    let series_uid = "2.25.9001.1.1";
    let sop_uid = "2.25.9001.1.1.1";
    let ds_obj = InMemDicomObject::from_element_iter([
        elem_str(tags::PATIENT_ID, VR::LO, "PAT_AUDIT"),
        elem_str(tags::PATIENT_NAME, VR::PN, "Audit^Test"),
        elem_str(tags::STUDY_INSTANCE_UID, VR::UI, study_uid),
        elem_str(tags::SERIES_INSTANCE_UID, VR::UI, series_uid),
        elem_str(tags::SOP_CLASS_UID, VR::UI, uids::CT_IMAGE_STORAGE),
        elem_str(tags::SOP_INSTANCE_UID, VR::UI, sop_uid),
        elem_str(tags::MODALITY, VR::CS, "CT"),
    ]);
    let (store_pc, store_ts) = pc_for(&scu, uids::CT_IMAGE_STORAGE);
    let rq = store_rq(1, uids::CT_IMAGE_STORAGE, sop_uid, None);
    send_pdvs(&mut scu, store_pc, PDataValueType::Command, &rq).await;
    let ds_bytes = encode_dataset(&ds_obj, &store_ts);
    send_pdvs(&mut scu, store_pc, PDataValueType::Data, &ds_bytes).await;
    let rsp = reader.read_message(&mut scu).await;
    assert_eq!(cmd_u16(&rsp.cmd, tags::STATUS), 0x0000);

    // 2. C-FIND
    let find_ident = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "STUDY"),
        elem_str(tags::PATIENT_ID, VR::LO, "PAT_AUDIT"),
        DataElement::empty(tags::STUDY_INSTANCE_UID, VR::UI),
    ]);
    let (matches, status) = run_find(
        &mut scu,
        &mut reader,
        2,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_FIND,
        &find_ident,
    )
    .await;
    assert_eq!(status, 0x0000);
    assert_eq!(matches.len(), 1);

    // 3. C-GET
    let retrieve_ident = InMemDicomObject::from_element_iter([
        elem_str(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "STUDY"),
        elem_str(tags::STUDY_INSTANCE_UID, VR::UI, study_uid),
    ]);
    let get_out = run_get(
        &mut scu,
        &mut reader,
        3,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_GET,
        &retrieve_ident,
        |_| (0x0000, false),
    )
    .await;
    assert_eq!(get_out.final_status, 0x0000);
    assert_eq!(get_out.final_counts.completed, 1);

    // 4. C-MOVE
    let move_out = run_move(
        &mut scu,
        &mut reader,
        4,
        uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_MOVE,
        "AUDIT_DEST",
        &retrieve_ident,
    )
    .await;
    assert_eq!(move_out.final_status, 0x0000);
    assert_eq!(move_out.final_counts.completed, 1);

    scu.release().await.unwrap();
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(40), server)
        .await
        .expect("server stops")
        .unwrap()
        .unwrap();
    dest.stop().await;

    let captured = events.lock().unwrap().clone();
    assert_eq!(captured.len(), 4, "expected Store, Find, Get, Move events");

    match &captured[0] {
        DimseAuditEvent::Store {
            calling_ae,
            peer_addr,
            study_uid: got_study,
            sop_uid: got_sop,
            status,
            success,
        } => {
            assert_eq!(calling_ae, "AUDIT_SCU");
            assert!(peer_addr.is_some());
            assert_eq!(got_study.as_deref(), Some(study_uid));
            assert_eq!(got_sop.as_deref(), Some(sop_uid));
            assert_eq!(*status, 0x0000);
            assert!(*success);
        }
        other => panic!("expected Store event, got {other:?}"),
    }

    match &captured[1] {
        DimseAuditEvent::Find {
            calling_ae,
            peer_addr,
            query_level,
            matches,
            success,
        } => {
            assert_eq!(calling_ae, "AUDIT_SCU");
            assert!(peer_addr.is_some());
            assert_eq!(query_level, "STUDY");
            assert_eq!(*matches, 1);
            assert!(*success);
        }
        other => panic!("expected Find event, got {other:?}"),
    }

    match &captured[2] {
        DimseAuditEvent::Get {
            calling_ae,
            peer_addr,
            study_uid: got_study,
            completed,
            failed,
            success,
        } => {
            assert_eq!(calling_ae, "AUDIT_SCU");
            assert!(peer_addr.is_some());
            assert_eq!(got_study.as_deref(), Some(study_uid));
            assert_eq!(*completed, 1);
            assert_eq!(*failed, 0);
            assert!(*success);
        }
        other => panic!("expected Get event, got {other:?}"),
    }

    match &captured[3] {
        DimseAuditEvent::Move {
            calling_ae,
            peer_addr,
            destination_ae,
            study_uid: got_study,
            completed,
            failed,
            success,
        } => {
            assert_eq!(calling_ae, "AUDIT_SCU");
            assert!(peer_addr.is_some());
            assert_eq!(destination_ae, "AUDIT_DEST");
            assert_eq!(got_study.as_deref(), Some(study_uid));
            assert_eq!(*completed, 1);
            assert_eq!(*failed, 0);
            assert!(*success);
        }
        other => panic!("expected Move event, got {other:?}"),
    }
}
