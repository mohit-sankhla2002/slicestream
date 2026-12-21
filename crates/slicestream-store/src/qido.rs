//! QIDO-RS matching in SQL (DICOM PS3.18 section 10.6).
//!
//! One query joins `studies`, `series` and `instances` as far down as the query level
//! needs. Every value from the request goes in as a bound parameter; only fixed column
//! names and operators are written into the SQL text.

use slicestream_core::FrameInfo;
use slicestream_dicomweb::{Key, Level, Matcher, QidoQuery};
use sqlx::postgres::{PgRow, Postgres};
use sqlx::sqlite::{Sqlite, SqliteRow};
use sqlx::{QueryBuilder, Row};

use crate::index::DbPool;
use crate::{Index, fold_name};

/// Study attributes of a QIDO-RS result row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StudyFields {
    pub study_uid: String,
    pub study_date: Option<String>,
    pub study_time: Option<String>,
    pub accession_number: Option<String>,
    pub referring_physician_name: Option<String>,
    pub patient_name: Option<String>,
    /// Empty when the instances carried no Patient ID.
    pub patient_id: String,
    pub patient_birth_date: Option<String>,
    pub patient_sex: Option<String>,
    pub study_id: Option<String>,
    pub study_description: Option<String>,
    /// Distinct modalities of the study's series, sorted.
    pub modalities: Vec<String>,
    pub series_count: i64,
    pub instance_count: i64,
}

/// Series attributes of a QIDO-RS result row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeriesFields {
    pub series_uid: String,
    pub modality: Option<String>,
    pub series_number: Option<i64>,
    pub series_description: Option<String>,
    pub pps_start_date: Option<String>,
    pub pps_start_time: Option<String>,
    pub instance_count: i64,
}

/// Instance attributes of a QIDO-RS result row.
#[derive(Debug, Clone, PartialEq)]
pub struct InstanceFields {
    pub sop_uid: String,
    pub sop_class_uid: String,
    pub instance_number: Option<i64>,
    pub number_of_frames: u32,
    pub frame_info: Option<FrameInfo>,
}

/// One result of a QIDO-RS query. `series` is set at series and instance level, `instance`
/// at instance level.
#[derive(Debug, Clone, PartialEq)]
pub struct QidoRow {
    pub study: StudyFields,
    pub series: Option<SeriesFields>,
    pub instance: Option<InstanceFields>,
    /// Lowest instance id of the row's study (study level), series (series level) or the
    /// instance itself. Its stored metadata supplies attributes the index does not hold.
    pub representative: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct QidoPage {
    pub rows: Vec<QidoRow>,
    /// True when more matches exist beyond this page.
    pub more: bool,
}

const SELECT_SQLITE: &str = "SELECT st.study_instance_uid, st.study_date, st.study_time,
        st.accession_number, st.referring_physician_name, st.patient_name, p.patient_id,
        st.patient_birth_date, st.patient_sex, st.study_id, st.study_description,
        (SELECT group_concat(DISTINCT x.modality) FROM series x WHERE x.study_fk = st.id),
        (SELECT COUNT(*) FROM series x WHERE x.study_fk = st.id),
        (SELECT COUNT(*) FROM instances xi JOIN series x ON x.id = xi.series_fk
          WHERE x.study_fk = st.id)";

const SELECT_PG: &str = "SELECT st.study_instance_uid, st.study_date, st.study_time,
        st.accession_number, st.referring_physician_name, st.patient_name, p.patient_id,
        st.patient_birth_date, st.patient_sex, st.study_id, st.study_description,
        (SELECT STRING_AGG(DISTINCT x.modality, ',') FROM series x WHERE x.study_fk = st.id),
        (SELECT COUNT(*) FROM series x WHERE x.study_fk = st.id),
        (SELECT COUNT(*) FROM instances xi JOIN series x ON x.id = xi.series_fk
          WHERE x.study_fk = st.id)";

const SERIES_COLUMNS: &str = ", s.series_instance_uid, s.modality, s.series_number,
        s.series_description, s.performed_procedure_step_start_date,
        s.performed_procedure_step_start_time,
        (SELECT COUNT(*) FROM instances xi WHERE xi.series_fk = s.id)";
const NO_SERIES_COLUMNS: &str = ", NULL, NULL, NULL, NULL, NULL, NULL, NULL";
const INSTANCE_COLUMNS: &str =
    ", i.sop_instance_uid, i.sop_class_uid, i.instance_number, i.number_of_frames, i.frame_info";
const NO_INSTANCE_COLUMNS: &str = ", NULL, NULL, NULL, NULL, NULL";

const REPRESENTATIVE_STUDY: &str = ", COALESCE((SELECT MIN(xi.id) FROM instances xi
          JOIN series x ON x.id = xi.series_fk WHERE x.study_fk = st.id), 0)";
const REPRESENTATIVE_SERIES: &str =
    ", COALESCE((SELECT MIN(xi.id) FROM instances xi WHERE xi.series_fk = s.id), 0)";
const REPRESENTATIVE_INSTANCE: &str = ", i.id";

#[derive(Clone, Copy, PartialEq)]
enum Ty {
    Text,
    /// Integer string (IS): `Single` and `List` compare as integers, `Wildcard` as text.
    Int,
    /// Person name: compared folded against the `_folded` column.
    Name,
    Date,
    Time,
}

/// The SQL column of `key` and how its values compare.
fn column(key: Key) -> (&'static str, Ty) {
    match key {
        Key::StudyDate => ("st.study_date", Ty::Date),
        Key::StudyTime => ("st.study_time", Ty::Time),
        Key::AccessionNumber => ("st.accession_number", Ty::Text),
        Key::ReferringPhysicianName => ("st.referring_physician_name_folded", Ty::Name),
        Key::PatientName => ("st.patient_name_folded", Ty::Name),
        Key::PatientId => ("p.patient_id", Ty::Text),
        Key::StudyInstanceUid => ("st.study_instance_uid", Ty::Text),
        Key::StudyId => ("st.study_id", Ty::Text),
        Key::StudyDescription => ("st.study_description", Ty::Text),
        Key::Modality => ("s.modality", Ty::Text),
        Key::SeriesInstanceUid => ("s.series_instance_uid", Ty::Text),
        Key::SeriesNumber => ("s.series_number", Ty::Int),
        Key::PpsStartDate => ("s.performed_procedure_step_start_date", Ty::Date),
        Key::PpsStartTime => ("s.performed_procedure_step_start_time", Ty::Time),
        Key::SeriesDescription => ("s.series_description", Ty::Text),
        Key::SopClassUid => ("i.sop_class_uid", Ty::Text),
        Key::SopInstanceUid => ("i.sop_instance_uid", Ty::Text),
        Key::InstanceNumber => ("i.instance_number", Ty::Int),
        // Both handled before this lookup.
        Key::ModalitiesInStudy | Key::RequestAttributeSequence => ("", Ty::Text),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Dialect {
    Sqlite,
    Postgres,
}

/// Escape `[` and `]` so SQLite `GLOB` treats them as literal characters. `*` and `?` stay
/// wildcards, as in DICOM.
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

/// `HH[MM[SS[.F]]]` as `HHMMSS.FFFFFF`. A lower bound pads with zeros, an upper bound with
/// the largest value (`59` minutes and seconds, `9` fraction digits), so `1200` as an upper
/// bound covers all of 12:00.
fn normalize_time(t: &str, upper: bool) -> String {
    let (main, fraction) = t.split_once('.').unwrap_or((t, ""));
    let mut out = main.to_string();
    while out.len() < 6 {
        out.push_str(if upper { "59" } else { "00" });
    }
    out.push('.');
    out.push_str(fraction);
    while out.len() < 13 {
        out.push(if upper { '9' } else { '0' });
    }
    out
}

/// SQL that normalizes a stored TM column the same way as [`normalize_time`] with zero fill.
fn time_expr(col: &str, dialect: Dialect) -> String {
    match dialect {
        Dialect::Sqlite => format!(
            "(substr({col} || '000000', 1, 6) || '.' || substr(CASE WHEN instr({col}, '.') > 0 \
             THEN substr({col}, instr({col}, '.') + 1) ELSE '' END || '000000', 1, 6))"
        ),
        Dialect::Postgres => format!(
            "(SUBSTR({col} || '000000', 1, 6) || '.' || SUBSTR(CASE WHEN STRPOS({col}, '.') > 0 \
             THEN SUBSTR({col}, STRPOS({col}, '.') + 1) ELSE '' END || '000000', 1, 6))"
        ),
    }
}

/// A condition that never holds.
fn never<DB: sqlx::Database>(qb: &mut QueryBuilder<'_, DB>, dialect: Dialect) {
    match dialect {
        Dialect::Sqlite => {
            qb.push(" AND 0");
        }
        Dialect::Postgres => {
            qb.push(" AND FALSE");
        }
    }
}

fn push_in<'a, DB, T>(qb: &mut QueryBuilder<'a, DB>, col: &str, values: Vec<T>, dialect: Dialect)
where
    DB: sqlx::Database,
    T: 'a + sqlx::Encode<'a, DB> + sqlx::Type<DB> + Send,
{
    if values.is_empty() {
        return never(qb, dialect);
    }
    qb.push(" AND ").push(col).push(" IN (");
    let mut sep = qb.separated(", ");
    for v in values {
        sep.push_bind(v);
    }
    qb.push(")");
}

fn push_match<'a, DB>(qb: &mut QueryBuilder<'a, DB>, key: Key, matcher: &Matcher, dialect: Dialect)
where
    DB: sqlx::Database,
    String: sqlx::Encode<'a, DB> + sqlx::Type<DB>,
    i64: sqlx::Encode<'a, DB> + sqlx::Type<DB>,
{
    if *matcher == Matcher::Universal {
        return;
    }
    if key == Key::RequestAttributeSequence {
        // Deviation: no request attributes are indexed, so only the universal match (above)
        // can succeed. Any other matcher matches no series.
        return never(qb, dialect);
    }
    if key == Key::ModalitiesInStudy {
        let list = match matcher {
            Matcher::Single(v) => vec![v.clone()],
            Matcher::List(v) => non_empty(v),
            _ => return never(qb, dialect),
        };
        if list.is_empty() {
            return;
        }
        qb.push(" AND EXISTS (SELECT 1 FROM series x WHERE x.study_fk = st.id AND x.modality IN (");
        let mut sep = qb.separated(", ");
        for v in list {
            sep.push_bind(v);
        }
        qb.push("))");
        return;
    }
    let (col, ty) = column(key);
    let fold = |s: &str| {
        if ty == Ty::Name {
            fold_name(s)
        } else {
            s.to_string()
        }
    };
    match matcher {
        Matcher::Universal => {}
        Matcher::Single(v) => match ty {
            Ty::Int => match v.trim().parse::<i64>() {
                Ok(n) => {
                    qb.push(" AND ").push(col).push(" = ").push_bind(n);
                }
                Err(_) => never(qb, dialect),
            },
            // A short time value stands for the whole interval it names.
            Ty::Time => push_range(qb, col, ty, Some(v), Some(v), dialect),
            _ => {
                qb.push(" AND ").push(col).push(" = ").push_bind(fold(v));
            }
        },
        Matcher::List(values) => {
            let values = non_empty(values);
            if values.is_empty() {
                return;
            }
            if ty == Ty::Int {
                push_in(
                    qb,
                    col,
                    values
                        .iter()
                        .filter_map(|v| v.trim().parse::<i64>().ok())
                        .collect(),
                    dialect,
                );
            } else {
                push_in(qb, col, values.iter().map(|v| fold(v)).collect(), dialect);
            }
        }
        Matcher::Wildcard(p) => match dialect {
            Dialect::Sqlite => {
                let pattern = glob_escape(&fold(p));
                if ty == Ty::Int {
                    qb.push(" AND CAST(").push(col).push(" AS TEXT) GLOB ");
                } else {
                    qb.push(" AND ").push(col).push(" GLOB ");
                }
                qb.push_bind(pattern);
            }
            Dialect::Postgres => {
                let pattern = like_escape(&fold(p));
                if ty == Ty::Int {
                    qb.push(" AND CAST(").push(col).push(" AS TEXT) LIKE ");
                } else {
                    qb.push(" AND ").push(col).push(" LIKE ");
                }
                qb.push_bind(pattern).push(" ESCAPE '\\'");
            }
        },
        Matcher::Range { from, to } => {
            push_range(qb, col, ty, from.as_ref(), to.as_ref(), dialect);
        }
    }
}

fn push_range<'a, DB>(
    qb: &mut QueryBuilder<'a, DB>,
    col: &str,
    ty: Ty,
    from: Option<&String>,
    to: Option<&String>,
    dialect: Dialect,
) where
    DB: sqlx::Database,
    String: sqlx::Encode<'a, DB> + sqlx::Type<DB>,
{
    let (lhs, from, to) = if ty == Ty::Time {
        (
            time_expr(col, dialect),
            from.map(|v| normalize_time(v, false)),
            to.map(|v| normalize_time(v, true)),
        )
    } else {
        (col.to_string(), from.cloned(), to.cloned())
    };
    qb.push(format!(" AND {col} IS NOT NULL"));
    if let Some(f) = from {
        qb.push(format!(" AND {lhs} >= ")).push_bind(f);
    }
    if let Some(t) = to {
        qb.push(format!(" AND {lhs} <= ")).push_bind(t);
    }
}

/// The non-empty entries of a comma list (`1.2,,3` has an empty middle entry).
fn non_empty(values: &[String]) -> Vec<String> {
    values.iter().filter(|v| !v.is_empty()).cloned().collect()
}

fn build_qido<'a, DB>(q: &QidoQuery, limit: u32, dialect: Dialect) -> QueryBuilder<'a, DB>
where
    DB: sqlx::Database,
    String: sqlx::Encode<'a, DB> + sqlx::Type<DB>,
    i64: sqlx::Encode<'a, DB> + sqlx::Type<DB>,
{
    let select = match dialect {
        Dialect::Sqlite => SELECT_SQLITE,
        Dialect::Postgres => SELECT_PG,
    };
    let mut qb: QueryBuilder<'a, DB> = QueryBuilder::new(select);
    let (from, order) = match q.level {
        Level::Study => {
            qb.push(NO_SERIES_COLUMNS)
                .push(NO_INSTANCE_COLUMNS)
                .push(REPRESENTATIVE_STUDY);
            (
                " FROM studies st JOIN patients p ON p.id = st.patient_fk",
                " ORDER BY st.id",
            )
        }
        Level::Series => {
            qb.push(SERIES_COLUMNS)
                .push(NO_INSTANCE_COLUMNS)
                .push(REPRESENTATIVE_SERIES);
            (
                " FROM series s JOIN studies st ON st.id = s.study_fk \
                 JOIN patients p ON p.id = st.patient_fk",
                " ORDER BY s.id",
            )
        }
        Level::Instance => {
            qb.push(SERIES_COLUMNS)
                .push(INSTANCE_COLUMNS)
                .push(REPRESENTATIVE_INSTANCE);
            (
                " FROM instances i JOIN series s ON s.id = i.series_fk \
                 JOIN studies st ON st.id = s.study_fk \
                 JOIN patients p ON p.id = st.patient_fk",
                " ORDER BY i.id",
            )
        }
    };
    qb.push(from).push(match dialect {
        Dialect::Sqlite => " WHERE 1",
        Dialect::Postgres => " WHERE TRUE",
    });
    if let Some(uid) = &q.study_uid {
        qb.push(" AND st.study_instance_uid = ")
            .push_bind(uid.clone());
    }
    if let Some(uid) = &q.series_uid
        && q.level >= Level::Series
    {
        qb.push(" AND s.series_instance_uid = ")
            .push_bind(uid.clone());
    }
    for (key, matcher) in &q.matches {
        // Keys below the query level have no table to match against.
        if key.level() <= q.level {
            push_match(&mut qb, *key, matcher, dialect);
        }
    }
    qb.push(order)
        .push(" LIMIT ")
        .push_bind(i64::from(limit) + 1)
        .push(" OFFSET ")
        .push_bind(i64::from(q.offset));
    qb
}

impl Index {
    /// Run a QIDO-RS query. At most `min(q.limit, max_results)` rows come back; `more` says
    /// whether further matches exist. Rows are ordered by the level's id, so paging by
    /// `offset` is stable.
    pub async fn qido(&self, q: &QidoQuery, max_results: u32) -> Result<QidoPage, sqlx::Error> {
        let limit = q.limit.unwrap_or(max_results).min(max_results);
        match &self.pool {
            DbPool::Sqlite(pool) => {
                let mut qb = build_qido::<Sqlite>(q, limit, Dialect::Sqlite);
                let mut rows = qb.build().fetch_all(pool).await?;
                let more = rows.len() > limit as usize;
                rows.truncate(limit as usize);
                let rows = rows
                    .iter()
                    .map(|r| decode_sqlite_row(r, q.level))
                    .collect::<Result<_, _>>()?;
                Ok(QidoPage { rows, more })
            }
            DbPool::Postgres(pool) => {
                let mut qb = build_qido::<Postgres>(q, limit, Dialect::Postgres);
                let mut rows = qb.build().fetch_all(pool).await?;
                let more = rows.len() > limit as usize;
                rows.truncate(limit as usize);
                let rows = rows
                    .iter()
                    .map(|r| decode_pg_row(r, q.level))
                    .collect::<Result<_, _>>()?;
                Ok(QidoPage { rows, more })
            }
        }
    }
}

macro_rules! decode_qido_row {
    ($r:expr, $level:expr) => {{
        let r = $r;
        let level = $level;
        let modalities: Option<String> = r.try_get(11)?;
        let mut modalities: Vec<String> = modalities
            .map(|m| m.split(',').map(str::to_string).collect())
            .unwrap_or_default();
        modalities.sort();
        let study = StudyFields {
            study_uid: r.try_get(0)?,
            study_date: r.try_get(1)?,
            study_time: r.try_get(2)?,
            accession_number: r.try_get(3)?,
            referring_physician_name: r.try_get(4)?,
            patient_name: r.try_get(5)?,
            patient_id: r.try_get(6)?,
            patient_birth_date: r.try_get(7)?,
            patient_sex: r.try_get(8)?,
            study_id: r.try_get(9)?,
            study_description: r.try_get(10)?,
            modalities,
            series_count: r.try_get(12)?,
            instance_count: r.try_get(13)?,
        };
        let series = if level >= Level::Series {
            Some(SeriesFields {
                series_uid: r.try_get(14)?,
                modality: r.try_get(15)?,
                series_number: r.try_get(16)?,
                series_description: r.try_get(17)?,
                pps_start_date: r.try_get(18)?,
                pps_start_time: r.try_get(19)?,
                instance_count: r.try_get(20)?,
            })
        } else {
            None
        };
        let instance = if level == Level::Instance {
            let frames: i64 = r.try_get(24)?;
            let info: Option<&str> = r.try_get(25)?;
            Some(InstanceFields {
                sop_uid: r.try_get(21)?,
                sop_class_uid: r.try_get(22)?,
                instance_number: r.try_get(23)?,
                number_of_frames: u32::try_from(frames).map_err(|_| {
                    sqlx::Error::Decode(format!("invalid number_of_frames {frames}").into())
                })?,
                frame_info: info.map(serde_json::from_str).transpose().map_err(|e| {
                    sqlx::Error::Decode(format!("invalid frame_info JSON: {e}").into())
                })?,
            })
        } else {
            None
        };
        Ok(QidoRow {
            study,
            series,
            instance,
            representative: r.try_get(26)?,
        })
    }};
}

fn decode_sqlite_row(r: &SqliteRow, level: Level) -> Result<QidoRow, sqlx::Error> {
    decode_qido_row!(r, level)
}

fn decode_pg_row(r: &PgRow, level: Level) -> Result<QidoRow, sqlx::Error> {
    decode_qido_row!(r, level)
}

#[cfg(test)]
mod tests {
    use super::*;
    use slicestream_dicomweb::Include;

    fn empty_query(level: Level) -> QidoQuery {
        QidoQuery {
            level,
            study_uid: None,
            series_uid: None,
            matches: Vec::new(),
            include: Include::Default,
            limit: Some(25),
            offset: 10,
            fuzzy: false,
            ignored: Vec::new(),
        }
    }

    #[test]
    fn like_escape_translates_dicom_wildcards_and_escapes_sql_meta() {
        assert_eq!(like_escape("DOE*"), "DOE%");
        assert_eq!(like_escape("DOE?JANE"), "DOE_JANE");
        assert_eq!(like_escape(r"100%_foo\bar*?[1]"), r"100\%\_foo\\bar%_[1]");
    }

    #[test]
    fn pg_qido_study_query_uses_postgres_sql_and_dollar_bindings() {
        let mut q = empty_query(Level::Study);
        q.matches = vec![
            (
                Key::ModalitiesInStudy,
                Matcher::List(vec!["CT".into(), "MR".into()]),
            ),
            (Key::PatientName, Matcher::Wildcard("DOE*".into())),
            (
                Key::StudyDate,
                Matcher::Range {
                    from: Some("20240101".into()),
                    to: Some("20241231".into()),
                },
            ),
            (Key::StudyTime, Matcher::Single("0930".into())),
        ];

        let qb = build_qido::<Postgres>(&q, 25, Dialect::Postgres);
        let sql = qb.sql();

        assert!(sql.contains("STRING_AGG(DISTINCT x.modality, ',')"));
        assert!(!sql.contains("group_concat"));
        assert!(sql.contains(" WHERE TRUE"));
        assert!(!sql.contains(" WHERE 1"));
        assert!(!sql.contains(" GLOB "));
        assert!(!sql.contains("instr("));
        assert!(sql.contains(
            "AND EXISTS (SELECT 1 FROM series x WHERE x.study_fk = st.id AND x.modality IN ($1, $2))"
        ));
        assert!(sql.contains("AND st.patient_name_folded LIKE $3 ESCAPE '\\'"));
        assert!(sql.contains(
            "AND st.study_date IS NOT NULL AND st.study_date >= $4 AND st.study_date <= $5"
        ));
        assert!(sql.contains("STRPOS(st.study_time, '.')"));
        assert!(sql.contains(">= $6"));
        assert!(sql.contains("<= $7"));
        assert!(sql.ends_with(" ORDER BY st.id LIMIT $8 OFFSET $9"));
    }

    #[test]
    fn pg_qido_series_query_uses_postgres_sql_and_dollar_bindings() {
        let mut q = empty_query(Level::Series);
        q.study_uid = Some("1.2.3".into());
        q.matches = vec![
            (Key::Modality, Matcher::Single("CT".into())),
            (Key::SeriesNumber, Matcher::Wildcard("1*".into())),
            (
                Key::RequestAttributeSequence,
                Matcher::Single("unsupported".into()),
            ),
        ];

        let qb = build_qido::<Postgres>(&q, 50, Dialect::Postgres);
        let sql = qb.sql();

        assert!(sql.contains(" WHERE TRUE"));
        assert!(sql.contains("AND st.study_instance_uid = $1"));
        assert!(sql.contains("AND s.modality = $2"));
        assert!(sql.contains("AND CAST(s.series_number AS TEXT) LIKE $3 ESCAPE '\\'"));
        assert!(sql.contains("AND FALSE"));
        assert!(!sql.contains("AND 0"));
        assert!(sql.ends_with(" ORDER BY s.id LIMIT $4 OFFSET $5"));
    }

    #[test]
    fn pg_qido_instance_query_uses_postgres_sql_and_dollar_bindings() {
        let mut q = empty_query(Level::Instance);
        q.study_uid = Some("1.2.3".into());
        q.series_uid = Some("1.2.3.4".into());
        q.matches = vec![
            (
                Key::SopClassUid,
                Matcher::Single("1.2.840.10008.5.1.4.1.1.2".into()),
            ),
            (
                Key::InstanceNumber,
                Matcher::List(vec!["1".into(), "2".into()]),
            ),
        ];

        let qb = build_qido::<Postgres>(&q, 100, Dialect::Postgres);
        let sql = qb.sql();

        assert!(sql.contains("FROM instances i JOIN series s ON s.id = i.series_fk"));
        assert!(sql.contains(" WHERE TRUE"));
        assert!(sql.contains("AND st.study_instance_uid = $1"));
        assert!(sql.contains("AND s.series_instance_uid = $2"));
        assert!(sql.contains("AND i.sop_class_uid = $3"));
        assert!(sql.contains("AND i.instance_number IN ($4, $5)"));
        assert!(sql.ends_with(" ORDER BY i.id LIMIT $6 OFFSET $7"));
    }
}
