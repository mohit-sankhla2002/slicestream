//! DIMSE Query/Retrieve (C-FIND patient root and C-GET / C-MOVE instance
//! resolution) queries against [`Index`].

use slicestream_dicomweb::Matcher;
use sqlx::postgres::{PgRow, Postgres};
use sqlx::sqlite::{Sqlite, SqliteRow};
use sqlx::{QueryBuilder, Row};

use crate::index::DbPool;
use crate::{BlobHash, Index, InstanceRef, SCAN_VERSION, fold_name};

/// Patient-level attributes and aggregate counts returned by
/// [`Index::find_patients`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PatientFields {
    pub patient_id: String,
    pub patient_name: Option<String>,
    pub patient_birth_date: Option<String>,
    pub patient_sex: Option<String>,
    pub study_count: i64,
    pub series_count: i64,
    pub instance_count: i64,
}

/// Hierarchical UID / Patient ID filter for [`Index::retrieve_instances`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RetrieveFilter {
    pub patient_ids: Vec<String>,
    pub study_uids: Vec<String>,
    pub series_uids: Vec<String>,
    pub sop_uids: Vec<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Dialect {
    Sqlite,
    Postgres,
}

const PATIENT_SELECT: &str = "SELECT p.patient_id,
    COALESCE(p.patient_name, (SELECT st.patient_name FROM studies st
        WHERE st.patient_fk = p.id AND st.patient_name IS NOT NULL ORDER BY st.id LIMIT 1)),
    (SELECT st.patient_birth_date FROM studies st
        WHERE st.patient_fk = p.id AND st.patient_birth_date IS NOT NULL ORDER BY st.id LIMIT 1),
    (SELECT st.patient_sex FROM studies st
        WHERE st.patient_fk = p.id AND st.patient_sex IS NOT NULL ORDER BY st.id LIMIT 1),
    (SELECT COUNT(*) FROM studies st WHERE st.patient_fk = p.id),
    (SELECT COUNT(*) FROM series s JOIN studies st ON st.id = s.study_fk
        WHERE st.patient_fk = p.id),
    (SELECT COUNT(*) FROM instances i JOIN series s ON s.id = i.series_fk
        JOIN studies st ON st.id = s.study_fk WHERE st.patient_fk = p.id)
    FROM patients p";

const PATIENT_NAME_FOLDED: &str = "COALESCE(
    (SELECT st.patient_name_folded FROM studies st
        WHERE st.patient_fk = p.id AND st.patient_name_folded IS NOT NULL ORDER BY st.id LIMIT 1),
    LOWER(COALESCE(p.patient_name, '')))";

const RETRIEVE_SELECT: &str = "SELECT i.id, st.study_instance_uid, s.series_instance_uid,
    i.sop_instance_uid, i.sop_class_uid, i.blob_sha256, i.transfer_syntax,
    i.number_of_frames, i.frame_info, i.scan_version
    FROM instances i
    JOIN series s ON s.id = i.series_fk
    JOIN studies st ON st.id = s.study_fk
    JOIN patients p ON p.id = st.patient_fk";

fn decode_err(msg: String) -> sqlx::Error {
    sqlx::Error::Decode(msg.into())
}

fn parse_hash(s: &str) -> Result<BlobHash, sqlx::Error> {
    BlobHash::from_hex(s).ok_or_else(|| decode_err(format!("invalid blob_sha256 {s:?}")))
}

/// Escape `[` and `]` so SQLite `GLOB` treats them as literal characters,
/// keeping `*` and `?` as DICOM wildcards.
fn glob_escape(pattern: &str) -> String {
    let mut out = String::with_capacity(pattern.len());
    for c in pattern.chars() {
        match c {
            '[' => out.push_str("[[]"),
            ']' => out.push_str("[]]"),
            c => out.push(c),
        }
    }
    out
}

/// Convert a DICOM wildcard pattern (`*`, `?`) into a PostgreSQL `LIKE ... ESCAPE '\'`
/// pattern, escaping literal `\`, `%`, and `_`.
fn like_escape(pattern: &str) -> String {
    let mut out = String::with_capacity(pattern.len());
    for c in pattern.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '%' => out.push_str("\\%"),
            '_' => out.push_str("\\_"),
            '*' => out.push('%'),
            '?' => out.push('_'),
            c => out.push(c),
        }
    }
    out
}

/// Non-empty entries of a list matcher.
fn non_empty(values: &[String]) -> Vec<&str> {
    values
        .iter()
        .map(String::as_str)
        .filter(|v| !v.is_empty())
        .collect()
}

fn push_false<DB: sqlx::Database>(qb: &mut QueryBuilder<'_, DB>, dialect: Dialect) {
    match dialect {
        Dialect::Sqlite => {
            qb.push(" AND 0");
        }
        Dialect::Postgres => {
            qb.push(" AND FALSE");
        }
    }
}

fn push_match<'a, DB>(
    qb: &mut QueryBuilder<'a, DB>,
    expr: &str,
    matcher: &Matcher,
    fold: bool,
    dialect: Dialect,
) where
    DB: sqlx::Database,
    String: sqlx::Encode<'a, DB> + sqlx::Type<DB>,
{
    let normalize = |s: &str| {
        if fold { fold_name(s) } else { s.to_string() }
    };
    match matcher {
        Matcher::Universal => {}
        Matcher::Single(v) => {
            qb.push(" AND ")
                .push(expr)
                .push(" = ")
                .push_bind(normalize(v));
        }
        Matcher::List(values) => {
            if values.is_empty() {
                return;
            }
            let filtered = non_empty(values);
            if filtered.is_empty() {
                push_false(qb, dialect);
                return;
            }
            qb.push(" AND ").push(expr).push(" IN (");
            let mut sep = qb.separated(", ");
            for v in filtered {
                sep.push_bind(normalize(v));
            }
            qb.push(")");
        }
        Matcher::Wildcard(p) => match dialect {
            Dialect::Sqlite => {
                let pattern = glob_escape(&normalize(p));
                qb.push(" AND ")
                    .push(expr)
                    .push(" GLOB ")
                    .push_bind(pattern);
            }
            Dialect::Postgres => {
                let pattern = like_escape(&normalize(p));
                qb.push(" AND ")
                    .push(expr)
                    .push(" LIKE ")
                    .push_bind(pattern)
                    .push(" ESCAPE '\\'");
            }
        },
        Matcher::Range { .. } => {
            push_false(qb, dialect);
        }
    }
}

fn push_in<'a, DB>(qb: &mut QueryBuilder<'a, DB>, col: &str, values: &'a [String])
where
    DB: sqlx::Database,
    &'a str: sqlx::Encode<'a, DB> + sqlx::Type<DB>,
{
    if values.is_empty() {
        return;
    }
    qb.push(" AND ").push(col).push(" IN (");
    let mut sep = qb.separated(", ");
    for v in values {
        sep.push_bind(v.as_str());
    }
    qb.push(")");
}

fn build_find_patients<'a, DB>(
    patient_id: Option<&Matcher>,
    patient_name: Option<&Matcher>,
    max_results: u32,
    dialect: Dialect,
) -> QueryBuilder<'a, DB>
where
    DB: sqlx::Database,
    String: sqlx::Encode<'a, DB> + sqlx::Type<DB>,
    i64: sqlx::Encode<'a, DB> + sqlx::Type<DB>,
{
    let mut qb: QueryBuilder<'a, DB> = QueryBuilder::new(PATIENT_SELECT);
    qb.push(match dialect {
        Dialect::Sqlite => " WHERE 1",
        Dialect::Postgres => " WHERE TRUE",
    });
    if let Some(m) = patient_id {
        push_match(&mut qb, "p.patient_id", m, false, dialect);
    }
    if let Some(m) = patient_name {
        push_match(&mut qb, PATIENT_NAME_FOLDED, m, true, dialect);
    }
    qb.push(" ORDER BY p.id LIMIT ")
        .push_bind(i64::from(max_results));
    qb
}

fn build_retrieve_instances<'a, DB>(
    filter: &'a RetrieveFilter,
    dialect: Dialect,
) -> QueryBuilder<'a, DB>
where
    DB: sqlx::Database,
    &'a str: sqlx::Encode<'a, DB> + sqlx::Type<DB>,
{
    let mut qb: QueryBuilder<'a, DB> = QueryBuilder::new(RETRIEVE_SELECT);
    qb.push(match dialect {
        Dialect::Sqlite => " WHERE 1",
        Dialect::Postgres => " WHERE TRUE",
    });
    push_in(&mut qb, "p.patient_id", &filter.patient_ids);
    push_in(&mut qb, "st.study_instance_uid", &filter.study_uids);
    push_in(&mut qb, "s.series_instance_uid", &filter.series_uids);
    push_in(&mut qb, "i.sop_instance_uid", &filter.sop_uids);
    qb.push(match dialect {
        Dialect::Sqlite => " ORDER BY st.id, s.id, i.slice_position, i.instance_number, i.id",
        Dialect::Postgres => {
            " ORDER BY st.id, s.id, i.slice_position ASC NULLS FIRST, i.instance_number ASC NULLS FIRST, i.id"
        }
    });
    qb
}

impl Index {
    /// Query patients matching `patient_id` and `patient_name`, ordered by
    /// internal patient id and capped at `max_results`.
    pub async fn find_patients(
        &self,
        patient_id: Option<&Matcher>,
        patient_name: Option<&Matcher>,
        max_results: u32,
    ) -> Result<Vec<PatientFields>, sqlx::Error> {
        match &self.pool {
            DbPool::Sqlite(pool) => {
                let mut qb = build_find_patients::<Sqlite>(
                    patient_id,
                    patient_name,
                    max_results,
                    Dialect::Sqlite,
                );
                let rows = qb.build().fetch_all(pool).await?;
                rows.iter().map(decode_patient_sqlite).collect()
            }
            DbPool::Postgres(pool) => {
                let mut qb = build_find_patients::<Postgres>(
                    patient_id,
                    patient_name,
                    max_results,
                    Dialect::Postgres,
                );
                let rows = qb.build().fetch_all(pool).await?;
                rows.iter().map(decode_patient_pg).collect()
            }
        }
    }

    /// Resolve stored instances matching all non-empty UID / Patient ID lists in
    /// `filter`, ordered by study, series, slice position, instance number and
    /// instance id. Returns empty immediately if every list in `filter` is empty.
    pub async fn retrieve_instances(
        &self,
        filter: &RetrieveFilter,
    ) -> Result<Vec<InstanceRef>, sqlx::Error> {
        if filter.patient_ids.is_empty()
            && filter.study_uids.is_empty()
            && filter.series_uids.is_empty()
            && filter.sop_uids.is_empty()
        {
            return Ok(Vec::new());
        }

        match &self.pool {
            DbPool::Sqlite(pool) => {
                let mut qb = build_retrieve_instances::<Sqlite>(filter, Dialect::Sqlite);
                let rows = qb.build().fetch_all(pool).await?;
                rows.iter().map(decode_instance_ref_sqlite).collect()
            }
            DbPool::Postgres(pool) => {
                let mut qb = build_retrieve_instances::<Postgres>(filter, Dialect::Postgres);
                let rows = qb.build().fetch_all(pool).await?;
                rows.iter().map(decode_instance_ref_pg).collect()
            }
        }
    }
}

macro_rules! decode_patient {
    ($r:expr) => {{
        let r = $r;
        Ok(PatientFields {
            patient_id: r.try_get(0)?,
            patient_name: r.try_get(1)?,
            patient_birth_date: r.try_get(2)?,
            patient_sex: r.try_get(3)?,
            study_count: r.try_get(4)?,
            series_count: r.try_get(5)?,
            instance_count: r.try_get(6)?,
        })
    }};
}

macro_rules! decode_instance_ref {
    ($r:expr) => {{
        let r = $r;
        let frames: i64 = r.try_get(7)?;
        let info: Option<&str> = r.try_get(8)?;
        let version: i64 = r.try_get(9)?;
        Ok(InstanceRef {
            id: r.try_get(0)?,
            study_uid: r.try_get(1)?,
            series_uid: r.try_get(2)?,
            sop_uid: r.try_get(3)?,
            sop_class_uid: r.try_get(4)?,
            blob: parse_hash(r.try_get(5)?)?,
            transfer_syntax: r.try_get(6)?,
            number_of_frames: u32::try_from(frames)
                .map_err(|_| decode_err(format!("invalid number_of_frames {frames}")))?,
            frame_info: info
                .map(serde_json::from_str)
                .transpose()
                .map_err(|e| decode_err(format!("invalid frame_info JSON: {e}")))?,
            scanned: version >= SCAN_VERSION,
        })
    }};
}

fn decode_patient_sqlite(r: &SqliteRow) -> Result<PatientFields, sqlx::Error> {
    decode_patient!(r)
}

fn decode_patient_pg(r: &PgRow) -> Result<PatientFields, sqlx::Error> {
    decode_patient!(r)
}

fn decode_instance_ref_sqlite(r: &SqliteRow) -> Result<InstanceRef, sqlx::Error> {
    decode_instance_ref!(r)
}

fn decode_instance_ref_pg(r: &PgRow) -> Result<InstanceRef, sqlx::Error> {
    decode_instance_ref!(r)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DuplicatePolicy, InstanceData, InstanceHeader, InstanceRecord, UpsertOutcome};
    use slicestream_core::FrameInfo;

    struct Fixture {
        idx: Index,
        _dir: tempfile::TempDir,
    }

    async fn open_fixture() -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let idx = Index::open(&dir.path().join("index.db")).await.unwrap();
        Fixture { idx, _dir: dir }
    }

    #[allow(clippy::too_many_arguments)]
    fn make_record(
        patient_id: &str,
        patient_name: Option<&str>,
        birth_date: Option<&str>,
        sex: Option<&str>,
        study_uid: &str,
        series_uid: &str,
        sop_uid: &str,
        instance_number: Option<i64>,
        slice_position: Option<f64>,
        scanned: bool,
        frame_info: Option<FrameInfo>,
        fill: u8,
    ) -> InstanceRecord {
        InstanceRecord {
            header: InstanceHeader {
                sop_class_uid: "1.2.840.10008.5.1.4.1.1.2".into(),
                sop_instance_uid: sop_uid.into(),
                study_instance_uid: study_uid.into(),
                series_instance_uid: series_uid.into(),
                patient_id: Some(patient_id.into()),
                patient_name: patient_name.map(str::to_string),
                study_date: Some("20240101".into()),
                study_description: None,
                accession_number: None,
                modality: Some("CT".into()),
                series_number: Some(1),
                series_description: None,
                instance_number,
                number_of_frames: 1,
                transfer_syntax: "1.2.840.10008.1.2.1".into(),
                slice_position,
                frame_info,
                study_time: None,
                study_id: None,
                referring_physician_name: None,
                patient_birth_date: birth_date.map(str::to_string),
                patient_sex: sex.map(str::to_string),
                performed_procedure_step_start_date: None,
                performed_procedure_step_start_time: None,
            },
            blob: BlobHash([fill; 32]),
            size_bytes: 256,
            source: "dimse".into(),
            calling_ae: Some("SCU".into()),
            data: InstanceData {
                metadata: None,
                frames: None,
                bulk: vec![],
                offsets_valid: false,
                problem: None,
            },
            scanned,
        }
    }

    async fn insert(idx: &Index, rec: &InstanceRecord) {
        let out = idx
            .upsert_instance(rec, DuplicatePolicy::Keep)
            .await
            .unwrap();
        assert_eq!(out, UpsertOutcome::Inserted);
    }

    fn sample_frame_info() -> FrameInfo {
        FrameInfo {
            rows: 512,
            columns: 512,
            bits_allocated: 16,
            bits_stored: 12,
            samples_per_pixel: 1,
            pixel_representation: 0,
            photometric_interpretation: "MONOCHROME2".into(),
            transfer_syntax: "1.2.840.10008.1.2.1".into(),
            rescale_slope: 1.0,
            rescale_intercept: -1024.0,
            window_center: Some(40.0),
            window_width: Some(400.0),
        }
    }

    async fn seeded_fixture() -> Fixture {
        let f = open_fixture().await;
        // P1: 2 studies, 3 series, 4 instances
        insert(
            &f.idx,
            &make_record(
                "P1",
                Some("DOE^JANE"),
                Some("19800512"),
                Some("F"),
                "1.2.1",
                "1.2.1.1",
                "1.2.1.1.1",
                Some(2),
                Some(20.0),
                true,
                Some(sample_frame_info()),
                1,
            ),
        )
        .await;
        insert(
            &f.idx,
            &make_record(
                "P1",
                Some("DOE^JANE"),
                Some("19800512"),
                Some("F"),
                "1.2.1",
                "1.2.1.1",
                "1.2.1.1.2",
                Some(1),
                Some(10.0),
                true,
                None,
                2,
            ),
        )
        .await;
        insert(
            &f.idx,
            &make_record(
                "P1",
                Some("DOE^JANE"),
                Some("19800512"),
                Some("F"),
                "1.2.1",
                "1.2.1.2",
                "1.2.1.2.1",
                Some(1),
                None,
                false,
                None,
                3,
            ),
        )
        .await;
        insert(
            &f.idx,
            &make_record(
                "P1",
                Some("DOE^JANE"),
                Some("19800512"),
                Some("F"),
                "1.2.2",
                "1.2.2.1",
                "1.2.2.1.1",
                Some(1),
                None,
                true,
                None,
                4,
            ),
        )
        .await;

        // P2: non-ASCII name, 1 study, 1 series, 1 instance
        insert(
            &f.idx,
            &make_record(
                "P2",
                Some("\u{c4}RZTIN^ANNA"),
                None,
                Some("F"),
                "1.2.3",
                "1.2.3.1",
                "1.2.3.1.1",
                Some(1),
                None,
                true,
                None,
                5,
            ),
        )
        .await;

        // P3: no name/birth_date/sex, 1 study, 1 series, 1 instance
        insert(
            &f.idx,
            &make_record(
                "P3",
                None,
                None,
                None,
                "1.2.4",
                "1.2.4.1",
                "1.2.4.1.1",
                Some(1),
                None,
                true,
                None,
                6,
            ),
        )
        .await;
        f
    }

    #[tokio::test]
    async fn find_patients_universal_and_counts() {
        let f = seeded_fixture().await;

        let all_none = f.idx.find_patients(None, None, 100).await.unwrap();
        let all_univ = f
            .idx
            .find_patients(Some(&Matcher::Universal), Some(&Matcher::Universal), 100)
            .await
            .unwrap();
        assert_eq!(all_none, all_univ);
        assert_eq!(
            all_none,
            vec![
                PatientFields {
                    patient_id: "P1".into(),
                    patient_name: Some("DOE^JANE".into()),
                    patient_birth_date: Some("19800512".into()),
                    patient_sex: Some("F".into()),
                    study_count: 2,
                    series_count: 3,
                    instance_count: 4,
                },
                PatientFields {
                    patient_id: "P2".into(),
                    patient_name: Some("\u{c4}RZTIN^ANNA".into()),
                    patient_birth_date: None,
                    patient_sex: Some("F".into()),
                    study_count: 1,
                    series_count: 1,
                    instance_count: 1,
                },
                PatientFields {
                    patient_id: "P3".into(),
                    patient_name: None,
                    patient_birth_date: None,
                    patient_sex: None,
                    study_count: 1,
                    series_count: 1,
                    instance_count: 1,
                },
            ]
        );
    }

    #[tokio::test]
    async fn find_patients_exact_and_case_insensitive_name() {
        let f = seeded_fixture().await;

        // PatientID is exact (case-sensitive).
        let p1 = f
            .idx
            .find_patients(Some(&Matcher::Single("P1".into())), None, 100)
            .await
            .unwrap();
        assert_eq!(p1.len(), 1);
        assert_eq!(p1[0].patient_id, "P1");

        let wrong_case_id = f
            .idx
            .find_patients(Some(&Matcher::Single("p1".into())), None, 100)
            .await
            .unwrap();
        assert!(wrong_case_id.is_empty());

        // PatientName is case-insensitive, including non-ASCII folding.
        let by_name = f
            .idx
            .find_patients(None, Some(&Matcher::Single("doe^jane".into())), 100)
            .await
            .unwrap();
        assert_eq!(by_name.len(), 1);
        assert_eq!(by_name[0].patient_id, "P1");

        let by_unicode = f
            .idx
            .find_patients(None, Some(&Matcher::Single("\u{e4}rztin^anna".into())), 100)
            .await
            .unwrap();
        assert_eq!(by_unicode.len(), 1);
        assert_eq!(by_unicode[0].patient_id, "P2");

        // Combined patient_id + patient_name must both hold.
        let mismatch = f
            .idx
            .find_patients(
                Some(&Matcher::Single("P1".into())),
                Some(&Matcher::Single("\u{e4}rztin^anna".into())),
                100,
            )
            .await
            .unwrap();
        assert!(mismatch.is_empty());
    }

    #[tokio::test]
    async fn find_patients_wildcard_and_glob_escape() {
        let f = open_fixture().await;
        insert(
            &f.idx,
            &make_record(
                "ID[1]",
                Some("[A]X"),
                None,
                None,
                "1.2.10",
                "1.2.10.1",
                "1.2.10.1.1",
                Some(1),
                None,
                true,
                None,
                10,
            ),
        )
        .await;
        insert(
            &f.idx,
            &make_record(
                "ID1",
                Some("AX"),
                None,
                None,
                "1.2.11",
                "1.2.11.1",
                "1.2.11.1.1",
                Some(1),
                None,
                true,
                None,
                11,
            ),
        )
        .await;
        insert(
            &f.idx,
            &make_record(
                "OTHER",
                Some("DOE^JOHN"),
                None,
                None,
                "1.2.12",
                "1.2.12.1",
                "1.2.12.1.1",
                Some(1),
                None,
                true,
                None,
                12,
            ),
        )
        .await;

        // Literal `[` and `]` in both patient_id and patient_name.
        let by_id = f
            .idx
            .find_patients(Some(&Matcher::Wildcard("ID[1]*".into())), None, 100)
            .await
            .unwrap();
        assert_eq!(by_id.len(), 1);
        assert_eq!(by_id[0].patient_id, "ID[1]");

        let by_name = f
            .idx
            .find_patients(None, Some(&Matcher::Wildcard("[a]?*".into())), 100)
            .await
            .unwrap();
        assert_eq!(by_name.len(), 1);
        assert_eq!(by_name[0].patient_id, "ID[1]");

        let doe = f
            .idx
            .find_patients(None, Some(&Matcher::Wildcard("doe^j?hn".into())), 100)
            .await
            .unwrap();
        assert_eq!(doe.len(), 1);
        assert_eq!(doe[0].patient_id, "OTHER");
    }

    #[tokio::test]
    async fn find_patients_list_range_and_max_results() {
        let f = seeded_fixture().await;

        // List of patient_ids (empty entry ignored).
        let ids = f
            .idx
            .find_patients(
                Some(&Matcher::List(vec!["P3".into(), "".into(), "P1".into()])),
                None,
                100,
            )
            .await
            .unwrap();
        assert_eq!(
            ids.iter()
                .map(|p| p.patient_id.as_str())
                .collect::<Vec<_>>(),
            vec!["P1", "P3"]
        );

        // Case-insensitive list of patient_names.
        let names = f
            .idx
            .find_patients(
                None,
                Some(&Matcher::List(vec![
                    "doe^jane".into(),
                    "\u{e4}rztin^anna".into(),
                ])),
                100,
            )
            .await
            .unwrap();
        assert_eq!(
            names
                .iter()
                .map(|p| p.patient_id.as_str())
                .collect::<Vec<_>>(),
            vec!["P1", "P2"]
        );

        // Original empty list -> universal.
        let empty_orig = f
            .idx
            .find_patients(Some(&Matcher::List(vec![])), None, 100)
            .await
            .unwrap();
        assert_eq!(empty_orig.len(), 3);

        // List containing only empty strings -> matches nothing (AND 0).
        let only_empty = f
            .idx
            .find_patients(Some(&Matcher::List(vec!["".into()])), None, 100)
            .await
            .unwrap();
        assert!(only_empty.is_empty());

        // Range on ID or Name -> matches nothing (AND 0).
        let range_id = f
            .idx
            .find_patients(
                Some(&Matcher::Range {
                    from: Some("P1".into()),
                    to: Some("P3".into()),
                }),
                None,
                100,
            )
            .await
            .unwrap();
        assert!(range_id.is_empty());

        let range_name = f
            .idx
            .find_patients(
                None,
                Some(&Matcher::Range {
                    from: Some("A".into()),
                    to: Some("Z".into()),
                }),
                100,
            )
            .await
            .unwrap();
        assert!(range_name.is_empty());

        // max_results cap.
        let capped = f.idx.find_patients(None, None, 2).await.unwrap();
        assert_eq!(
            capped
                .iter()
                .map(|p| p.patient_id.as_str())
                .collect::<Vec<_>>(),
            vec!["P1", "P2"]
        );

        let zero = f.idx.find_patients(None, None, 0).await.unwrap();
        assert!(zero.is_empty());
    }

    #[tokio::test]
    async fn retrieve_instances_empty_filter_and_uid_filters() {
        let f = seeded_fixture().await;

        // Empty filter returns empty immediately.
        let empty = f
            .idx
            .retrieve_instances(&RetrieveFilter::default())
            .await
            .unwrap();
        assert!(empty.is_empty());

        // By patient_ids (single and multi).
        let by_p1 = f
            .idx
            .retrieve_instances(&RetrieveFilter {
                patient_ids: vec!["P1".into()],
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(by_p1.len(), 4);

        let by_p2_p3 = f
            .idx
            .retrieve_instances(&RetrieveFilter {
                patient_ids: vec!["P2".into(), "P3".into()],
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            by_p2_p3
                .iter()
                .map(|i| i.sop_uid.as_str())
                .collect::<Vec<_>>(),
            vec!["1.2.3.1.1", "1.2.4.1.1"]
        );

        // By study_uids (multi-UID list).
        let by_studies = f
            .idx
            .retrieve_instances(&RetrieveFilter {
                study_uids: vec!["1.2.2".into(), "1.2.3".into()],
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            by_studies
                .iter()
                .map(|i| i.sop_uid.as_str())
                .collect::<Vec<_>>(),
            vec!["1.2.2.1.1", "1.2.3.1.1"]
        );

        // By series_uids.
        let by_series = f
            .idx
            .retrieve_instances(&RetrieveFilter {
                series_uids: vec!["1.2.1.1".into()],
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            by_series
                .iter()
                .map(|i| i.sop_uid.as_str())
                .collect::<Vec<_>>(),
            vec!["1.2.1.1.2", "1.2.1.1.1"]
        );

        // By sop_uids (multi-UID list).
        let by_sops = f
            .idx
            .retrieve_instances(&RetrieveFilter {
                sop_uids: vec!["1.2.1.2.1".into(), "1.2.4.1.1".into()],
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            by_sops
                .iter()
                .map(|i| i.sop_uid.as_str())
                .collect::<Vec<_>>(),
            vec!["1.2.1.2.1", "1.2.4.1.1"]
        );

        // Combined filters intersect.
        let intersected = f
            .idx
            .retrieve_instances(&RetrieveFilter {
                patient_ids: vec!["P1".into()],
                study_uids: vec!["1.2.1".into()],
                series_uids: vec!["1.2.1.1".into(), "1.2.1.2".into()],
                sop_uids: vec!["1.2.1.2.1".into()],
            })
            .await
            .unwrap();
        assert_eq!(intersected.len(), 1);
        assert_eq!(intersected[0].sop_uid, "1.2.1.2.1");
        assert!(!intersected[0].scanned);

        let disjoint = f
            .idx
            .retrieve_instances(&RetrieveFilter {
                patient_ids: vec!["P2".into()],
                study_uids: vec!["1.2.1".into()],
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(disjoint.is_empty());
    }

    #[tokio::test]
    async fn retrieve_instances_ordering_and_decoded_fields() {
        let f = open_fixture().await;

        // Insert out of slice_position / instance_number order across two studies & series.
        insert(
            &f.idx,
            &make_record(
                "P1",
                Some("TEST"),
                None,
                None,
                "2.25.10",
                "2.25.10.1",
                "2.25.10.1.a",
                Some(3),
                Some(30.0),
                true,
                Some(sample_frame_info()),
                20,
            ),
        )
        .await;
        insert(
            &f.idx,
            &make_record(
                "P1",
                Some("TEST"),
                None,
                None,
                "2.25.10",
                "2.25.10.2",
                "2.25.10.2.a",
                Some(1),
                Some(5.0),
                false,
                None,
                21,
            ),
        )
        .await;
        insert(
            &f.idx,
            &make_record(
                "P1",
                Some("TEST"),
                None,
                None,
                "2.25.10",
                "2.25.10.1",
                "2.25.10.1.b",
                Some(2),
                Some(10.0),
                true,
                None,
                22,
            ),
        )
        .await;
        insert(
            &f.idx,
            &make_record(
                "P1",
                Some("TEST"),
                None,
                None,
                "2.25.10",
                "2.25.10.1",
                "2.25.10.1.c",
                Some(1),
                Some(10.0),
                true,
                None,
                23,
            ),
        )
        .await;
        insert(
            &f.idx,
            &make_record(
                "P1",
                Some("TEST"),
                None,
                None,
                "2.25.20",
                "2.25.20.1",
                "2.25.20.1.a",
                Some(1),
                Some(1.0),
                true,
                None,
                24,
            ),
        )
        .await;

        let got = f
            .idx
            .retrieve_instances(&RetrieveFilter {
                patient_ids: vec!["P1".into()],
                ..Default::default()
            })
            .await
            .unwrap();

        // Ordered by st.id (2.25.10, then 2.25.20),
        // then s.id (2.25.10.1, then 2.25.10.2),
        // then i.slice_position (10.0 before 30.0),
        // then i.instance_number (1 before 2).
        let sops: Vec<_> = got.iter().map(|r| r.sop_uid.as_str()).collect();
        assert_eq!(
            sops,
            vec![
                "2.25.10.1.c",
                "2.25.10.1.b",
                "2.25.10.1.a",
                "2.25.10.2.a",
                "2.25.20.1.a",
            ]
        );

        let with_info = &got[2];
        assert_eq!(with_info.study_uid, "2.25.10");
        assert_eq!(with_info.series_uid, "2.25.10.1");
        assert_eq!(with_info.sop_class_uid, "1.2.840.10008.5.1.4.1.1.2");
        assert_eq!(with_info.blob, BlobHash([20; 32]));
        assert_eq!(with_info.transfer_syntax, "1.2.840.10008.1.2.1");
        assert_eq!(with_info.number_of_frames, 1);
        assert_eq!(with_info.frame_info, Some(sample_frame_info()));
        assert!(with_info.scanned);

        let unscanned = &got[3];
        assert!(!unscanned.scanned);
        assert_eq!(unscanned.frame_info, None);
    }

    #[test]
    fn pg_find_patients_query_uses_postgres_sql_and_dollar_bindings() {
        let id = Matcher::Single("P1".into());
        let name = Matcher::Wildcard("DOE*?".into());
        let qb = build_find_patients::<Postgres>(Some(&id), Some(&name), 25, Dialect::Postgres);
        let sql = qb.sql();

        assert!(sql.contains("FROM patients p WHERE TRUE"));
        assert!(!sql.contains("WHERE 1"));
        assert!(!sql.contains(" GLOB "));
        assert!(sql.contains("AND p.patient_id = $1"));
        assert!(sql.contains("LIKE $2 ESCAPE '\\'"));
        assert!(sql.ends_with(" ORDER BY p.id LIMIT $3"));
    }

    #[test]
    fn pg_find_patients_list_and_range_use_false_and_in() {
        let list_id = Matcher::List(vec!["P1".into(), "".into(), "P2".into()]);
        let range_name = Matcher::Range {
            from: Some("A".into()),
            to: Some("Z".into()),
        };
        let qb = build_find_patients::<Postgres>(
            Some(&list_id),
            Some(&range_name),
            10,
            Dialect::Postgres,
        );
        let sql = qb.sql();

        assert!(sql.contains("AND p.patient_id IN ($1, $2)"));
        assert!(sql.contains("AND FALSE"));
        assert!(!sql.contains("AND 0"));
        assert!(sql.ends_with(" ORDER BY p.id LIMIT $3"));

        let empty_only = Matcher::List(vec!["".into()]);
        let qb2 = build_find_patients::<Postgres>(Some(&empty_only), None, 5, Dialect::Postgres);
        let sql2 = qb2.sql();
        assert!(sql2.contains("AND FALSE"));
        assert!(!sql2.contains("AND 0"));
        assert!(sql2.ends_with(" ORDER BY p.id LIMIT $1"));
    }

    #[test]
    fn pg_retrieve_instances_query_uses_postgres_sql_and_nulls_first() {
        let filter = RetrieveFilter {
            patient_ids: vec!["P1".into()],
            study_uids: vec!["1.2.1".into(), "1.2.2".into()],
            series_uids: vec!["1.2.1.1".into()],
            sop_uids: vec!["1.2.1.1.1".into(), "1.2.1.1.2".into()],
        };
        let qb = build_retrieve_instances::<Postgres>(&filter, Dialect::Postgres);
        let sql = qb.sql();

        assert!(sql.contains("WHERE TRUE"));
        assert!(!sql.contains("WHERE 1"));
        assert!(sql.contains("AND p.patient_id IN ($1)"));
        assert!(sql.contains("AND st.study_instance_uid IN ($2, $3)"));
        assert!(sql.contains("AND s.series_instance_uid IN ($4)"));
        assert!(sql.contains("AND i.sop_instance_uid IN ($5, $6)"));
        assert!(sql.ends_with(
            " ORDER BY st.id, s.id, i.slice_position ASC NULLS FIRST, i.instance_number ASC NULLS FIRST, i.id"
        ));
    }
}
