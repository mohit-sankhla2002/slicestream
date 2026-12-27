#![forbid(unsafe_code)]
//! End-to-end integration tests for standalone C-ECHO/C-STORE SCU, compressed
//! C-MOVE/C-GET/C-STORE transcoding fallback, and DICOM-over-TLS / mTLS.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use dicom_core::value::PixelFragmentSequence;
use dicom_core::{DataElement, DicomValue, PrimitiveValue, VR, dicom_value};
use dicom_dictionary_std::{tags, uids};
use dicom_object::{FileMetaTableBuilder, InMemDicomObject};
use dicom_transfer_syntax_registry::entries::{
    EXPLICIT_VR_LITTLE_ENDIAN, IMPLICIT_VR_LITTLE_ENDIAN,
};
use dicom_ul::association::server::ServerAssociationOptions;
use dicom_ul::pdu::{PDataValue, PDataValueType, PresentationContextResultReason};
use dicom_ul::{ClientAssociationOptions, Pdu};
use slicestream_codec::{EXPLICIT_VR_LE, HTJ2K_RPCL, RLE_LOSSLESS, transcode_frame};
use slicestream_core::FrameInfo;
use slicestream_dimse::{
    DimseRequest, MoveDestination, PdvAssembler, PdvEvent, ScpConfig, StoreScp, TlsConfig,
    build_client_config, echo_peer, echo_peer_tls, parse_command, store_instances,
    store_instances_tls, store_rsp,
};
use slicestream_store::{Expectations, IngestSource, Ingestor, RetrieveFilter, StorageConfig};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

const TEST_CA_CERT: &str = "\
-----BEGIN CERTIFICATE-----
MIIBcDCCARagAwIBAgICEAAwCgYIKoZIzj0EAwIwHjEcMBoGA1UEAwwTU2xpY2Vz
dHJlYW0gVGVzdCBDQTAgFw0yMDAxMDEwMDAwMDBaGA8yMDk5MTIzMTIzNTk1OVow
HjEcMBoGA1UEAwwTU2xpY2VzdHJlYW0gVGVzdCBDQTBZMBMGByqGSM49AgEGCCqG
SM49AwEHA0IABJuzFr0kFhq9gZeBdDJ2Rr5XD50FoP+ggSrGzOXpl91D3tX9qKQ5
jZAgYoFfcqaAhCB/Uf+dwnu972UeawMxSzejQjBAMA8GA1UdEwEB/wQFMAMBAf8w
DgYDVR0PAQH/BAQDAgEGMB0GA1UdDgQWBBT0T/Gbw7A4DD/s7GMMiR3u1jM/uTAK
BggqhkjOPQQDAgNIADBFAiB8L87+vEup7M1a6KuSQN/I8msvvD2psbQ/MwK/26c+
+wIhAOWGGOITjjOUuTLNIQBULTMMWbPB3wGTwafINTDhFhCo
-----END CERTIFICATE-----
";

const TEST_SERVER_CERT: &str = "\
-----BEGIN CERTIFICATE-----
MIIBsDCCAVegAwIBAgICEAEwCgYIKoZIzj0EAwIwHjEcMBoGA1UEAwwTU2xpY2Vz
dHJlYW0gVGVzdCBDQTAgFw0yMDAxMDEwMDAwMDBaGA8yMDk5MTIzMTIzNTk1OVow
FDESMBAGA1UEAwwJbG9jYWxob3N0MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAE
46dePinhpcenF5t97sxoqgi784tDNISu2EZIT5Fc45nfeHnmDfQRq8bZOC9FfNct
88jBFFQ55wGWyuLIpUNiq6OBjDCBiTAJBgNVHRMEAjAAMAsGA1UdDwQEAwIFoDAT
BgNVHSUEDDAKBggrBgEFBQcDATAaBgNVHREEEzARgglsb2NhbGhvc3SHBH8AAAEw
HQYDVR0OBBYEFMjJEp5O2O8DlfM4rYr9Pj7gnRw6MB8GA1UdIwQYMBaAFPRP8ZvD
sDgMP+zsYwyJHe7WMz+5MAoGCCqGSM49BAMCA0cAMEQCIFihWdm6WiBLUmMT98wq
rJEs7mTr/70aGZDXqvkAZeEwAiAxj4Fv5kAf/++VH3rreAkI2J/FrzmK3ovZkHy+
+hEzEQ==
-----END CERTIFICATE-----
";

const TEST_SERVER_KEY: &str = "\
-----BEGIN EC PRIVATE KEY-----
MHcCAQEEIBITV0hJiSHFoPejxhtEKzObgwUiYNSzG7SXaBD8svxNoAoGCCqGSM49
AwEHoUQDQgAE46dePinhpcenF5t97sxoqgi784tDNISu2EZIT5Fc45nfeHnmDfQR
q8bZOC9FfNct88jBFFQ55wGWyuLIpUNiqw==
-----END EC PRIVATE KEY-----
";

const TEST_CLIENT_CERT: &str = "\
-----BEGIN CERTIFICATE-----
MIIBkTCCATigAwIBAgICEAIwCgYIKoZIzj0EAwIwHjEcMBoGA1UEAwwTU2xpY2Vz
dHJlYW0gVGVzdCBDQTAgFw0yMDAxMDEwMDAwMDBaGA8yMDk5MTIzMTIzNTk1OVow
EzERMA8GA1UEAwwIdGVzdC1zY3UwWTATBgcqhkjOPQIBBggqhkjOPQMBBwNCAARL
gl0VMxyzJoBmY+w7pOjeMMYSBISFrWCDLI26JpDATaAPYPZpuHIHODC3Hb59xNhB
TuHug6e7GQI8oj7NxsKOo28wbTAJBgNVHRMEAjAAMAsGA1UdDwQEAwIHgDATBgNV
HSUEDDAKBggrBgEFBQcDAjAdBgNVHQ4EFgQU0+H0YRh0azCxPaUQPZFMvWwfNdww
HwYDVR0jBBgwFoAU9E/xm8OwOAw/7OxjDIkd7tYzP7kwCgYIKoZIzj0EAwIDRwAw
RAIgM/BogXSOTsOUo/Aa7DxM7GAiAvOLTPdIzZgDhv3kgdwCIF/UUySRE7tUpjcr
JdivtpcSiweuuaa2HRL3E49kApbO
-----END CERTIFICATE-----
";

const TEST_CLIENT_KEY: &str = "\
-----BEGIN EC PRIVATE KEY-----
MHcCAQEEIGPsNwnfRPHch9M74IHW4jyFT2QHHb/B3tQJIht9n1iqoAoGCCqGSM49
AwEHoUQDQgAES4JdFTMcsyaAZmPsO6To3jDGEgSEha1ggyyNuiaQwE2gD2D2abhy
Bzgwtx2+fcTYQU7h7oOnuxkCPKI+zcbCjg==
-----END EC PRIVATE KEY-----
";

struct ScpHarness {
    addr: SocketAddr,
    ingestor: Arc<Ingestor>,
    shutdown: CancellationToken,
    server: JoinHandle<std::io::Result<()>>,
    _dir: tempfile::TempDir,
}

impl ScpHarness {
    async fn start(cfg_fn: impl FnOnce(&mut ScpConfig)) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let ingestor = Ingestor::open(StorageConfig {
            root: dir.path().join("store"),
            ..StorageConfig::default()
        })
        .await
        .unwrap();
        let mut cfg = ScpConfig {
            addr: "127.0.0.1:0".parse().unwrap(),
            ..ScpConfig::default()
        };
        cfg_fn(&mut cfg);
        let scp = StoreScp::bind(cfg, Arc::clone(&ingestor)).await.unwrap();
        let addr = scp.local_addr();
        let shutdown = CancellationToken::new();
        let server = tokio::spawn(scp.run(shutdown.clone()));
        Self {
            addr,
            ingestor,
            shutdown,
            server,
            _dir: dir,
        }
    }

    async fn stop(self) {
        self.shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(10), self.server)
            .await
            .expect("SCP stops")
            .unwrap()
            .unwrap();
    }
}

fn str_elem(tag: dicom_core::Tag, vr: VR, v: &str) -> DataElement<InMemDicomObject> {
    DataElement::new(tag, vr, PrimitiveValue::from(v))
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

fn build_uncompressed_ct(
    study_uid: &str,
    series_uid: &str,
    sop_uid: &str,
    pixels: &[u16],
) -> Vec<u8> {
    let mut obj = InMemDicomObject::from_element_iter([
        str_elem(tags::SOP_CLASS_UID, VR::UI, uids::CT_IMAGE_STORAGE),
        str_elem(tags::SOP_INSTANCE_UID, VR::UI, sop_uid),
        str_elem(tags::STUDY_INSTANCE_UID, VR::UI, study_uid),
        str_elem(tags::SERIES_INSTANCE_UID, VR::UI, series_uid),
        str_elem(tags::PATIENT_ID, VR::LO, "PAT_SCU"),
        str_elem(tags::PATIENT_NAME, VR::PN, "SCU^Test"),
        str_elem(tags::MODALITY, VR::CS, "CT"),
        us(tags::ROWS, 16),
        us(tags::COLUMNS, 16),
        us(tags::BITS_ALLOCATED, 16),
        us(tags::BITS_STORED, 16),
        us(tags::HIGH_BIT, 15),
        us(tags::SAMPLES_PER_PIXEL, 1),
        us(tags::PIXEL_REPRESENTATION, 0),
        str_elem(tags::PHOTOMETRIC_INTERPRETATION, VR::CS, "MONOCHROME2"),
    ]);
    obj.put(DataElement::new(
        tags::PIXEL_DATA,
        VR::OW,
        PrimitiveValue::U16(pixels.to_vec().into()),
    ));
    let meta = FileMetaTableBuilder::new()
        .media_storage_sop_class_uid(uids::CT_IMAGE_STORAGE)
        .media_storage_sop_instance_uid(sop_uid)
        .transfer_syntax(uids::EXPLICIT_VR_LITTLE_ENDIAN)
        .build()
        .unwrap();
    let mut buf = Vec::new();
    obj.with_exact_meta(meta).write_all(&mut buf).unwrap();
    buf
}

fn build_compressed_ct(
    study_uid: &str,
    series_uid: &str,
    sop_uid: &str,
    target_ts: &str,
    pixels: &[u16],
) -> Vec<u8> {
    let raw_le: Vec<u8> = pixels.iter().flat_map(|v| v.to_le_bytes()).collect();
    let info = FrameInfo {
        rows: 16,
        columns: 16,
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
    let encoded = transcode_frame(&raw_le, &info, target_ts, 100).unwrap();

    let mut obj = InMemDicomObject::from_element_iter([
        str_elem(tags::SOP_CLASS_UID, VR::UI, uids::CT_IMAGE_STORAGE),
        str_elem(tags::SOP_INSTANCE_UID, VR::UI, sop_uid),
        str_elem(tags::STUDY_INSTANCE_UID, VR::UI, study_uid),
        str_elem(tags::SERIES_INSTANCE_UID, VR::UI, series_uid),
        str_elem(tags::PATIENT_ID, VR::LO, "PAT_COMP"),
        str_elem(tags::PATIENT_NAME, VR::PN, "Compressed^Fallback"),
        str_elem(tags::MODALITY, VR::CS, "CT"),
        us(tags::ROWS, 16),
        us(tags::COLUMNS, 16),
        us(tags::BITS_ALLOCATED, 16),
        us(tags::BITS_STORED, 16),
        us(tags::HIGH_BIT, 15),
        us(tags::SAMPLES_PER_PIXEL, 1),
        us(tags::PIXEL_REPRESENTATION, 0),
        str_elem(tags::PHOTOMETRIC_INTERPRETATION, VR::CS, "MONOCHROME2"),
    ]);
    obj.put(DataElement::new(
        tags::PIXEL_DATA,
        VR::OB,
        DicomValue::PixelSequence(PixelFragmentSequence::new(vec![], vec![encoded])),
    ));
    let meta = FileMetaTableBuilder::new()
        .media_storage_sop_class_uid(uids::CT_IMAGE_STORAGE)
        .media_storage_sop_instance_uid(sop_uid)
        .transfer_syntax(target_ts)
        .build()
        .unwrap();
    let mut buf = Vec::new();
    obj.with_exact_meta(meta).write_all(&mut buf).unwrap();
    buf
}

async fn ingest_bytes(ingestor: &Ingestor, bytes: &[u8]) {
    let mut temp = ingestor.create_temp().unwrap();
    temp.write_chunk(bytes).await.unwrap();
    let spooled = temp.finish().await.unwrap();
    ingestor
        .ingest(
            spooled,
            IngestSource::Http { remote: None },
            Expectations::default(),
        )
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scu_echo_and_store_roundtrip() {
    let dest = ScpHarness::start(|c| c.ae_title = "DEST_SCP".into()).await;
    let src_dir = tempfile::tempdir().unwrap();
    let src_ingestor = Ingestor::open(StorageConfig {
        root: src_dir.path().join("src"),
        ..StorageConfig::default()
    })
    .await
    .unwrap();

    // 1. Standalone C-ECHO SCU succeeds against DEST_SCP.
    echo_peer(
        "TEST_SCU",
        "DEST_SCP",
        &dest.addr.to_string(),
        Duration::from_secs(5),
    )
    .await
    .expect("C-ECHO succeeds");

    // 2. Standalone C-STORE SCU pushes 2 instances.
    let pixels: Vec<u16> = (0..256).map(|i| (i * 11) as u16).collect();
    for idx in 1..=2 {
        let bytes = build_uncompressed_ct(
            "2.25.1100.1",
            "2.25.1100.1.1",
            &format!("2.25.1100.1.1.{idx}"),
            &pixels,
        );
        ingest_bytes(&src_ingestor, &bytes).await;
    }

    let instances = src_ingestor
        .index()
        .retrieve_instances(&RetrieveFilter {
            study_uids: vec!["2.25.1100.1".into()],
            ..RetrieveFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(instances.len(), 2);

    let report = store_instances(
        "TEST_SCU",
        "DEST_SCP",
        &dest.addr.to_string(),
        Duration::from_secs(10),
        src_ingestor.blobs(),
        &instances,
    )
    .await
    .expect("C-STORE SCU succeeds");
    assert_eq!(report.completed, 2);
    assert_eq!(report.failed, 0);
    assert_eq!(report.warning, 0);
    assert!(report.failed_uids.is_empty());

    let dest_series = dest.ingestor.index().list_series().await.unwrap();
    assert_eq!(dest_series.len(), 1);
    assert_eq!(dest_series[0].instance_count, 2);

    dest.stop().await;
}

/// Start a minimal SCP that ONLY accepts `accepted_ts` (e.g. Explicit VR LE or
/// Implicit VR LE) and returns all received `(sop_uid, dataset_bytes)` once released.
async fn spawn_single_ts_receiver(
    ae_title: &'static str,
    accepted_ts: &'static str,
    expected_count: usize,
) -> (SocketAddr, JoinHandle<Vec<(String, Vec<u8>)>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut assoc = ServerAssociationOptions::new()
            .ae_title(ae_title)
            .with_abstract_syntax(uids::CT_IMAGE_STORAGE)
            .with_transfer_syntax(accepted_ts)
            .establish_async(stream)
            .await
            .unwrap();

        let mut received = Vec::new();
        let mut assembler = PdvAssembler::new(64 * 1024);
        let mut current: Option<(u8, u16, String, String, Vec<u8>)> = None;

        while received.len() < expected_count {
            match assoc.receive().await.unwrap() {
                Pdu::PData { data } => {
                    for pdv in data {
                        match assembler.push(pdv).unwrap() {
                            Some(PdvEvent::Command { pc_id, bytes }) => {
                                if let DimseRequest::Store {
                                    message_id,
                                    sop_class_uid,
                                    sop_instance_uid,
                                    ..
                                } = parse_command(&bytes).unwrap()
                                {
                                    current = Some((
                                        pc_id,
                                        message_id,
                                        sop_class_uid,
                                        sop_instance_uid,
                                        Vec::new(),
                                    ));
                                }
                            }
                            Some(PdvEvent::Data { chunk, last, .. }) => {
                                if let Some((_, _, _, _, ref mut buf)) = current {
                                    buf.extend_from_slice(&chunk);
                                }
                                if last {
                                    let (pc_id, msg_id, cls, uid, buf) = current.take().unwrap();
                                    received.push((uid.clone(), buf));
                                    let rsp = store_rsp(msg_id, &cls, &uid, 0x0000);
                                    assoc
                                        .send(&Pdu::PData {
                                            data: vec![PDataValue {
                                                presentation_context_id: pc_id,
                                                value_type: PDataValueType::Command,
                                                is_last: true,
                                                data: rsp,
                                            }],
                                        })
                                        .await
                                        .unwrap();
                                }
                            }
                            None => {}
                        }
                    }
                }
                Pdu::ReleaseRQ => {
                    let _ = assoc.send(&Pdu::ReleaseRP).await;
                    break;
                }
                _ => break,
            }
        }
        // Finish release handshake cleanly.
        if let Ok(Pdu::ReleaseRQ) = assoc.receive().await {
            let _ = assoc.send(&Pdu::ReleaseRP).await;
        }
        received
    });
    (addr, handle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c_move_c_get_and_c_store_compressed_transcoding_fallback() {
    let pixels: Vec<u16> = (0..256).map(|i| (i * 29 + 7) as u16).collect();
    let expected_le: Vec<u8> = pixels.iter().flat_map(|v| v.to_le_bytes()).collect();

    // Receiver 1: for C-MOVE (accepts ONLY Explicit VR LE, rejects RLE & HTJ2K).
    let (move_dest_addr, move_receiver) =
        spawn_single_ts_receiver("UNCOMP_DEST", uids::EXPLICIT_VR_LITTLE_ENDIAN, 2).await;

    let src = ScpHarness::start(|c| {
        c.move_destinations = vec![MoveDestination {
            ae_title: "UNCOMP_DEST".into(),
            addr: move_dest_addr.to_string(),
            tls: false,
        }];
    })
    .await;

    let rle_dcm = build_compressed_ct(
        "2.25.1200.1",
        "2.25.1200.1.1",
        "2.25.1200.1.1.1",
        RLE_LOSSLESS,
        &pixels,
    );
    let htj2k_dcm = build_compressed_ct(
        "2.25.1200.1",
        "2.25.1200.1.1",
        "2.25.1200.1.1.2",
        HTJ2K_RPCL,
        &pixels,
    );
    ingest_bytes(&src.ingestor, &rle_dcm).await;
    ingest_bytes(&src.ingestor, &htj2k_dcm).await;

    // 1. Test C-MOVE compressed -> Explicit VR LE transcoding fallback!
    let mut scu = ClientAssociationOptions::new()
        .calling_ae_title("MOVESCU")
        .called_ae_title("SLICESTREAM")
        .with_presentation_context(
            uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_MOVE,
            vec![EXPLICIT_VR_LITTLE_ENDIAN.uid()],
        )
        .with_presentation_context(
            uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_GET,
            vec![EXPLICIT_VR_LITTLE_ENDIAN.uid()],
        )
        // For C-GET, ONLY offer Implicit VR LE for CT Storage (forces transcode to Implicit VR LE!).
        .with_presentation_context(
            uids::CT_IMAGE_STORAGE,
            vec![IMPLICIT_VR_LITTLE_ENDIAN.uid()],
        )
        .with_role_selection(uids::CT_IMAGE_STORAGE, true, true)
        .read_timeout(Duration::from_secs(10))
        .establish_async(src.addr)
        .await
        .unwrap();

    let move_pc = scu
        .presentation_contexts()
        .iter()
        .find(|pc| {
            pc.reason == PresentationContextResultReason::Acceptance
                && pc.abstract_syntax.trim_end_matches(['\0', ' '])
                    == uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_MOVE
        })
        .unwrap()
        .id;

    let mut move_cmd = Vec::new();
    InMemDicomObject::command_from_element_iter([
        ui(
            tags::AFFECTED_SOP_CLASS_UID,
            uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_MOVE,
        ),
        us(tags::COMMAND_FIELD, 0x0021),
        us(tags::MESSAGE_ID, 1),
        us(tags::PRIORITY, 0),
        us(tags::COMMAND_DATA_SET_TYPE, 0x0000),
        ae(tags::MOVE_DESTINATION, "UNCOMP_DEST"),
    ])
    .write_dataset_with_ts(&mut move_cmd, &IMPLICIT_VR_LITTLE_ENDIAN.erased())
    .unwrap();

    let mut ident_bytes = Vec::new();
    InMemDicomObject::from_element_iter([
        str_elem(tags::QUERY_RETRIEVE_LEVEL, VR::CS, "STUDY"),
        str_elem(tags::STUDY_INSTANCE_UID, VR::UI, "2.25.1200.1"),
    ])
    .write_dataset_with_ts(&mut ident_bytes, &EXPLICIT_VR_LITTLE_ENDIAN.erased())
    .unwrap();

    scu.send(&Pdu::PData {
        data: vec![PDataValue {
            presentation_context_id: move_pc,
            value_type: PDataValueType::Command,
            is_last: true,
            data: move_cmd,
        }],
    })
    .await
    .unwrap();
    scu.send(&Pdu::PData {
        data: vec![PDataValue {
            presentation_context_id: move_pc,
            value_type: PDataValueType::Data,
            is_last: true,
            data: ident_bytes.clone(),
        }],
    })
    .await
    .unwrap();

    let mut asm = PdvAssembler::new(64 * 1024);
    let mut final_move_status = 0xFFFFu16;
    loop {
        if let Pdu::PData { data } = scu.receive().await.unwrap() {
            for pdv in data {
                if let Some(PdvEvent::Command { bytes, .. }) = asm.push(pdv).unwrap() {
                    let obj = InMemDicomObject::read_dataset_with_ts(
                        &bytes[..],
                        &IMPLICIT_VR_LITTLE_ENDIAN.erased(),
                    )
                    .unwrap();
                    let status = obj.element(tags::STATUS).unwrap().to_int::<u16>().unwrap();
                    if status != 0xFF00 {
                        final_move_status = status;
                        break;
                    }
                }
            }
            if final_move_status != 0xFFFF {
                break;
            }
        }
    }
    assert_eq!(final_move_status, 0x0000);

    let moved = move_receiver.await.unwrap();
    assert_eq!(moved.len(), 2);
    for (_, ds_bytes) in &moved {
        let obj = InMemDicomObject::read_dataset_with_ts(
            &ds_bytes[..],
            &EXPLICIT_VR_LITTLE_ENDIAN.erased(),
        )
        .unwrap();
        let px = obj.element(tags::PIXEL_DATA).unwrap().to_bytes().unwrap();
        assert_eq!(px.as_ref(), expected_le.as_slice());
    }

    // 2. Test C-GET compressed -> Implicit VR LE transcoding fallback!
    let get_pc = scu
        .presentation_contexts()
        .iter()
        .find(|pc| {
            pc.reason == PresentationContextResultReason::Acceptance
                && pc.abstract_syntax.trim_end_matches(['\0', ' '])
                    == uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_GET
        })
        .unwrap()
        .id;

    let mut get_cmd = Vec::new();
    InMemDicomObject::command_from_element_iter([
        ui(
            tags::AFFECTED_SOP_CLASS_UID,
            uids::STUDY_ROOT_QUERY_RETRIEVE_INFORMATION_MODEL_GET,
        ),
        us(tags::COMMAND_FIELD, 0x0010),
        us(tags::MESSAGE_ID, 2),
        us(tags::PRIORITY, 0),
        us(tags::COMMAND_DATA_SET_TYPE, 0x0000),
    ])
    .write_dataset_with_ts(&mut get_cmd, &IMPLICIT_VR_LITTLE_ENDIAN.erased())
    .unwrap();

    scu.send(&Pdu::PData {
        data: vec![PDataValue {
            presentation_context_id: get_pc,
            value_type: PDataValueType::Command,
            is_last: true,
            data: get_cmd,
        }],
    })
    .await
    .unwrap();
    scu.send(&Pdu::PData {
        data: vec![PDataValue {
            presentation_context_id: get_pc,
            value_type: PDataValueType::Data,
            is_last: true,
            data: ident_bytes,
        }],
    })
    .await
    .unwrap();

    let mut get_received = Vec::new();
    let mut cur_store: Option<(u8, u16, String, String, Vec<u8>)> = None;
    let mut final_get_status = 0xFFFFu16;
    loop {
        if let Pdu::PData { data } = scu.receive().await.unwrap() {
            for pdv in data {
                match asm.push(pdv).unwrap() {
                    Some(PdvEvent::Command { pc_id, bytes }) => {
                        let obj = InMemDicomObject::read_dataset_with_ts(
                            &bytes[..],
                            &IMPLICIT_VR_LITTLE_ENDIAN.erased(),
                        )
                        .unwrap();
                        let cf = obj
                            .element(tags::COMMAND_FIELD)
                            .unwrap()
                            .to_int::<u16>()
                            .unwrap();
                        if cf == 0x0001 {
                            if let DimseRequest::Store {
                                message_id,
                                sop_class_uid,
                                sop_instance_uid,
                                ..
                            } = parse_command(&bytes).unwrap()
                            {
                                cur_store = Some((
                                    pc_id,
                                    message_id,
                                    sop_class_uid,
                                    sop_instance_uid,
                                    Vec::new(),
                                ));
                            }
                        } else if cf == 0x8010 {
                            let status =
                                obj.element(tags::STATUS).unwrap().to_int::<u16>().unwrap();
                            if status != 0xFF00 {
                                final_get_status = status;
                            }
                        }
                    }
                    Some(PdvEvent::Data { chunk, last, .. }) => {
                        if let Some((_, _, _, _, ref mut buf)) = cur_store {
                            buf.extend_from_slice(&chunk);
                        }
                        if last {
                            let (pc_id, msg_id, cls, uid, buf) = cur_store.take().unwrap();
                            get_received.push((uid.clone(), buf));
                            let rsp = store_rsp(msg_id, &cls, &uid, 0x0000);
                            scu.send(&Pdu::PData {
                                data: vec![PDataValue {
                                    presentation_context_id: pc_id,
                                    value_type: PDataValueType::Command,
                                    is_last: true,
                                    data: rsp,
                                }],
                            })
                            .await
                            .unwrap();
                        }
                    }
                    None => {}
                }
            }
            if final_get_status != 0xFFFF {
                break;
            }
        }
    }
    assert_eq!(final_get_status, 0x0000);
    assert_eq!(get_received.len(), 2);
    for (_, ds_bytes) in &get_received {
        let obj = InMemDicomObject::read_dataset_with_ts(
            &ds_bytes[..],
            &IMPLICIT_VR_LITTLE_ENDIAN.erased(),
        )
        .unwrap();
        let px = obj.element(tags::PIXEL_DATA).unwrap().to_bytes().unwrap();
        assert_eq!(px.as_ref(), expected_le.as_slice());
    }
    scu.release().await.unwrap();

    // 3. Test standalone C-STORE SCU compressed -> Explicit VR LE transcoding fallback!
    let (scu_dest_addr, scu_receiver) =
        spawn_single_ts_receiver("SCU_UNCOMP", uids::EXPLICIT_VR_LITTLE_ENDIAN, 2).await;
    let instances = src
        .ingestor
        .index()
        .retrieve_instances(&RetrieveFilter {
            study_uids: vec!["2.25.1200.1".into()],
            ..RetrieveFilter::default()
        })
        .await
        .unwrap();
    let report = store_instances(
        "TEST_SCU",
        "SCU_UNCOMP",
        &scu_dest_addr.to_string(),
        Duration::from_secs(10),
        src.ingestor.blobs(),
        &instances,
    )
    .await
    .unwrap();
    assert_eq!(report.completed, 2);
    assert_eq!(report.failed, 0);
    let scu_received = scu_receiver.await.unwrap();
    assert_eq!(scu_received.len(), 2);
    for (_, ds_bytes) in &scu_received {
        let obj = InMemDicomObject::read_dataset_with_ts(
            &ds_bytes[..],
            &EXPLICIT_VR_LITTLE_ENDIAN.erased(),
        )
        .unwrap();
        let px = obj.element(tags::PIXEL_DATA).unwrap().to_bytes().unwrap();
        assert_eq!(px.as_ref(), expected_le.as_slice());
    }

    src.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dimse_over_tls_and_mtls_roundtrip() {
    let cert_dir = tempfile::tempdir().unwrap();
    let ca_path = cert_dir.path().join("ca.crt");
    let srv_cert = cert_dir.path().join("server.crt");
    let srv_key = cert_dir.path().join("server.key");
    let cli_cert = cert_dir.path().join("client.crt");
    let cli_key = cert_dir.path().join("client.key");

    std::fs::write(&ca_path, TEST_CA_CERT).unwrap();
    std::fs::write(&srv_cert, TEST_SERVER_CERT).unwrap();
    std::fs::write(&srv_key, TEST_SERVER_KEY).unwrap();
    std::fs::write(&cli_cert, TEST_CLIENT_CERT).unwrap();
    std::fs::write(&cli_key, TEST_CLIENT_KEY).unwrap();

    // 1. Server-auth TLS SCP (no client cert required).
    let tls_scp = ScpHarness::start(|c| {
        c.ae_title = "TLS_SCP".into();
        c.tls = TlsConfig {
            enabled: true,
            cert_path: Some(srv_cert.clone()),
            key_path: Some(srv_key.clone()),
            ca_cert_path: None,
            require_client_cert: false,
        };
    })
    .await;

    // Plain TCP SCU fails against TLS SCP.
    assert!(
        echo_peer(
            "PLAIN_SCU",
            "TLS_SCP",
            &tls_scp.addr.to_string(),
            Duration::from_secs(2)
        )
        .await
        .is_err()
    );

    // TLS SCU with CA succeeds for C-ECHO and C-STORE.
    let client_tls = build_client_config(&TlsConfig {
        ca_cert_path: Some(ca_path.clone()),
        ..TlsConfig::default()
    })
    .unwrap();
    echo_peer_tls(
        "TLS_SCU",
        "TLS_SCP",
        &tls_scp.addr.to_string(),
        Duration::from_secs(5),
        Some(Arc::clone(&client_tls)),
    )
    .await
    .expect("TLS C-ECHO succeeds");

    let src_dir = tempfile::tempdir().unwrap();
    let src_ingestor = Ingestor::open(StorageConfig {
        root: src_dir.path().join("src"),
        ..StorageConfig::default()
    })
    .await
    .unwrap();
    let pixels: Vec<u16> = (0..256).map(|i| i as u16).collect();
    let dcm = build_uncompressed_ct("2.25.1300.1", "2.25.1300.1.1", "2.25.1300.1.1.1", &pixels);
    ingest_bytes(&src_ingestor, &dcm).await;
    let instances = src_ingestor
        .index()
        .retrieve_instances(&RetrieveFilter {
            study_uids: vec!["2.25.1300.1".into()],
            ..RetrieveFilter::default()
        })
        .await
        .unwrap();

    let report = store_instances_tls(
        "TLS_SCU",
        "TLS_SCP",
        &tls_scp.addr.to_string(),
        Duration::from_secs(5),
        src_ingestor.blobs(),
        &instances,
        Some(Arc::clone(&client_tls)),
    )
    .await
    .expect("TLS C-STORE succeeds");
    assert_eq!(report.completed, 1);
    assert_eq!(report.failed, 0);
    assert_eq!(
        tls_scp.ingestor.index().list_series().await.unwrap().len(),
        1
    );
    tls_scp.stop().await;

    // 2. Mutual TLS (mTLS) SCP: requires client cert signed by CA.
    let mtls_scp = ScpHarness::start(|c| {
        c.ae_title = "MTLS_SCP".into();
        c.tls = TlsConfig {
            enabled: true,
            cert_path: Some(srv_cert),
            key_path: Some(srv_key),
            ca_cert_path: Some(ca_path.clone()),
            require_client_cert: true,
        };
    })
    .await;

    // Client without client cert is rejected.
    assert!(
        echo_peer_tls(
            "NO_CERT_SCU",
            "MTLS_SCP",
            &mtls_scp.addr.to_string(),
            Duration::from_secs(3),
            Some(Arc::clone(&client_tls)),
        )
        .await
        .is_err()
    );

    // Client with valid client cert + key succeeds.
    let mtls_client = build_client_config(&TlsConfig {
        cert_path: Some(cli_cert),
        key_path: Some(cli_key),
        ca_cert_path: Some(ca_path),
        ..TlsConfig::default()
    })
    .unwrap();
    echo_peer_tls(
        "MTLS_SCU",
        "MTLS_SCP",
        &mtls_scp.addr.to_string(),
        Duration::from_secs(5),
        Some(Arc::clone(&mtls_client)),
    )
    .await
    .expect("mTLS C-ECHO succeeds");

    let mtls_report = store_instances_tls(
        "MTLS_SCU",
        "MTLS_SCP",
        &mtls_scp.addr.to_string(),
        Duration::from_secs(5),
        src_ingestor.blobs(),
        &instances,
        Some(mtls_client),
    )
    .await
    .expect("mTLS C-STORE succeeds");
    assert_eq!(mtls_report.completed, 1);
    assert_eq!(mtls_report.failed, 0);

    mtls_scp.stop().await;
}
