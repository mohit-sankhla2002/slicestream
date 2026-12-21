//! Study stability tracking and status queries.

use serde::Serialize;
use sqlx::Row;

use crate::Index;
use crate::index::DbPool;

/// Broadcast when a study transitions from unstable to stable.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct StudyStableEvent {
    pub study_instance_uid: String,
    pub patient_id: String,
    pub patient_name: Option<String>,
    pub study_date: Option<String>,
    pub study_description: Option<String>,
    pub series_count: i64,
    pub instance_count: i64,
    pub stable_at: String,
}

/// Study summary including stability status, returned by `/api/studies` and `/api/studies/{uid}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct StudyStatusRow {
    pub study_uid: String,
    pub patient_id: String,
    pub patient_name: Option<String>,
    pub study_date: Option<String>,
    pub study_description: Option<String>,
    pub series_count: i64,
    pub instance_count: i64,
    pub size_bytes: i64,
    pub stable: bool,
    pub stable_at: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

const STUDY_STATUS_SELECT_SQLITE: &str = "SELECT st.study_instance_uid,
       p.patient_id,
       COALESCE(st.patient_name, p.patient_name),
       st.study_date,
       st.study_description,
       (SELECT COUNT(*) FROM series s WHERE s.study_fk = st.id),
       (SELECT COUNT(*) FROM instances i JOIN series s ON s.id = i.series_fk
         WHERE s.study_fk = st.id),
       (SELECT COALESCE(SUM(i.size_bytes), 0) FROM instances i JOIN series s ON s.id = i.series_fk
         WHERE s.study_fk = st.id),
       st.stable_at,
       st.created_at,
       st.updated_at
FROM studies st
JOIN patients p ON p.id = st.patient_fk";

const STUDY_STATUS_SELECT_PG: &str = "SELECT st.study_instance_uid,
       p.patient_id,
       COALESCE(st.patient_name, p.patient_name),
       st.study_date,
       st.study_description,
       (SELECT COUNT(*)::BIGINT FROM series s WHERE s.study_fk = st.id),
       (SELECT COUNT(*)::BIGINT FROM instances i JOIN series s ON s.id = i.series_fk
         WHERE s.study_fk = st.id),
       (SELECT COALESCE(SUM(i.size_bytes), 0)::BIGINT FROM instances i JOIN series s ON s.id = i.series_fk
         WHERE s.study_fk = st.id),
       st.stable_at,
       st.created_at,
       st.updated_at
FROM studies st
JOIN patients p ON p.id = st.patient_fk";

/// Atomically claim and mark up to `$3` unstable studies as stable on
/// PostgreSQL using `FOR UPDATE SKIP LOCKED` so concurrent replicas never
/// double-claim or emit duplicate [`StudyStableEvent`]s.
const MARK_STABLE_STUDIES_PG_SQL: &str = "WITH claimed AS (
    UPDATE studies
       SET stable_at = $1
     WHERE id IN (
         SELECT id
           FROM studies
          WHERE stable_at IS NULL AND updated_at <= $2
          ORDER BY updated_at ASC, id ASC
          LIMIT $3
          FOR UPDATE SKIP LOCKED
     )
       AND stable_at IS NULL
       AND updated_at <= $2
    RETURNING id, study_instance_uid, patient_fk, patient_name,
              study_date, study_description, stable_at, updated_at
)
SELECT st.study_instance_uid,
       p.patient_id,
       COALESCE(st.patient_name, p.patient_name),
       st.study_date,
       st.study_description,
       (SELECT COUNT(*)::BIGINT FROM series s WHERE s.study_fk = st.id),
       (SELECT COUNT(*)::BIGINT FROM instances i JOIN series s ON s.id = i.series_fk
         WHERE s.study_fk = st.id),
       st.stable_at
  FROM claimed st
  JOIN patients p ON p.id = st.patient_fk
 ORDER BY st.updated_at ASC, st.id ASC";

fn list_studies_sql(is_postgres: bool, stable: Option<bool>) -> String {
    let filter = match stable {
        Some(true) => "WHERE st.stable_at IS NOT NULL",
        Some(false) => "WHERE st.stable_at IS NULL",
        None => "",
    };
    if is_postgres {
        format!(
            "{STUDY_STATUS_SELECT_PG}
             {filter}
             ORDER BY st.updated_at DESC, st.id DESC
             LIMIT $1 OFFSET $2"
        )
    } else {
        format!(
            "{STUDY_STATUS_SELECT_SQLITE}
             {filter}
             ORDER BY st.updated_at DESC, st.id DESC
             LIMIT ?1 OFFSET ?2"
        )
    }
}

fn study_status_sql(is_postgres: bool) -> String {
    if is_postgres {
        format!("{STUDY_STATUS_SELECT_PG} WHERE st.study_instance_uid = $1")
    } else {
        format!("{STUDY_STATUS_SELECT_SQLITE} WHERE st.study_instance_uid = ?1")
    }
}

macro_rules! decode_study_status_row {
    ($r:expr) => {{
        let r = $r;
        let stable_at: Option<String> = r.try_get(8)?;
        let stable = stable_at.is_some();
        Ok(StudyStatusRow {
            study_uid: r.try_get(0)?,
            patient_id: r.try_get(1)?,
            patient_name: r.try_get(2)?,
            study_date: r.try_get(3)?,
            study_description: r.try_get(4)?,
            series_count: r.try_get(5)?,
            instance_count: r.try_get(6)?,
            size_bytes: r.try_get(7)?,
            stable,
            stable_at,
            created_at: r.try_get(9)?,
            updated_at: r.try_get(10)?,
        })
    }};
}

impl Index {
    /// Mark up to `limit` unstable studies whose `updated_at <= cutoff` as stable,
    /// returning one [`StudyStableEvent`] per transitioned study.
    ///
    /// On PostgreSQL this runs an atomic `UPDATE ... FOR UPDATE SKIP LOCKED
    /// RETURNING` CTE so multiple replicas sweeping concurrently never claim
    /// the same study twice.
    pub async fn mark_stable_studies(
        &self,
        cutoff: &str,
        limit: i64,
    ) -> Result<Vec<StudyStableEvent>, sqlx::Error> {
        if limit <= 0 {
            return Ok(Vec::new());
        }

        match &self.pool {
            DbPool::Sqlite(pool) => {
                let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;

                let rows = sqlx::query(
                    "SELECT st.id,
                            st.study_instance_uid,
                            p.patient_id,
                            COALESCE(st.patient_name, p.patient_name),
                            st.study_date,
                            st.study_description,
                            (SELECT COUNT(*) FROM series s WHERE s.study_fk = st.id),
                            (SELECT COUNT(*) FROM instances i JOIN series s ON s.id = i.series_fk
                              WHERE s.study_fk = st.id)
                     FROM studies st
                     JOIN patients p ON p.id = st.patient_fk
                     WHERE st.stable_at IS NULL AND st.updated_at <= ?1
                     ORDER BY st.updated_at ASC, st.id ASC
                     LIMIT ?2",
                )
                .bind(cutoff)
                .bind(limit)
                .fetch_all(&mut *tx)
                .await?;

                let stable_at = crate::index::now();
                let mut events = Vec::with_capacity(rows.len());

                for r in &rows {
                    let id: i64 = r.try_get(0)?;
                    let done = sqlx::query(
                        "UPDATE studies SET stable_at = ?2
                         WHERE id = ?1 AND stable_at IS NULL AND updated_at <= ?3",
                    )
                    .bind(id)
                    .bind(&stable_at)
                    .bind(cutoff)
                    .execute(&mut *tx)
                    .await?;

                    if done.rows_affected() == 1 {
                        events.push(StudyStableEvent {
                            study_instance_uid: r.try_get(1)?,
                            patient_id: r.try_get(2)?,
                            patient_name: r.try_get(3)?,
                            study_date: r.try_get(4)?,
                            study_description: r.try_get(5)?,
                            series_count: r.try_get(6)?,
                            instance_count: r.try_get(7)?,
                            stable_at: stable_at.clone(),
                        });
                    }
                }

                tx.commit().await?;
                Ok(events)
            }
            DbPool::Postgres(pool) => {
                let stable_at = crate::index::now();
                let rows = sqlx::query(MARK_STABLE_STUDIES_PG_SQL)
                    .bind(&stable_at)
                    .bind(cutoff)
                    .bind(limit)
                    .fetch_all(pool)
                    .await?;

                rows.iter()
                    .map(|r| {
                        Ok(StudyStableEvent {
                            study_instance_uid: r.try_get(0)?,
                            patient_id: r.try_get(1)?,
                            patient_name: r.try_get(2)?,
                            study_date: r.try_get(3)?,
                            study_description: r.try_get(4)?,
                            series_count: r.try_get(5)?,
                            instance_count: r.try_get(6)?,
                            stable_at: r.try_get(7)?,
                        })
                    })
                    .collect()
            }
        }
    }

    /// List studies with stability status and aggregates, ordered most recently updated first.
    pub async fn list_studies(
        &self,
        stable: Option<bool>,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<StudyStatusRow>, sqlx::Error> {
        if limit <= 0 {
            return Ok(Vec::new());
        }
        let offset = offset.max(0);
        match &self.pool {
            DbPool::Sqlite(pool) => {
                let sql = list_studies_sql(false, stable);
                let rows = sqlx::query(&sql)
                    .bind(limit)
                    .bind(offset)
                    .fetch_all(pool)
                    .await?;
                rows.iter().map(|r| decode_study_status_row!(r)).collect()
            }
            DbPool::Postgres(pool) => {
                let sql = list_studies_sql(true, stable);
                let rows = sqlx::query(&sql)
                    .bind(limit)
                    .bind(offset)
                    .fetch_all(pool)
                    .await?;
                rows.iter().map(|r| decode_study_status_row!(r)).collect()
            }
        }
    }

    /// Return the stability status and aggregates for `study_uid`, or `None` if unknown.
    pub async fn study_status(
        &self,
        study_uid: &str,
    ) -> Result<Option<StudyStatusRow>, sqlx::Error> {
        match &self.pool {
            DbPool::Sqlite(pool) => {
                let sql = study_status_sql(false);
                let row = sqlx::query(&sql)
                    .bind(study_uid)
                    .fetch_optional(pool)
                    .await?;
                row.as_ref()
                    .map(|r| decode_study_status_row!(r))
                    .transpose()
            }
            DbPool::Postgres(pool) => {
                let sql = study_status_sql(true);
                let row = sqlx::query(&sql)
                    .bind(study_uid)
                    .fetch_optional(pool)
                    .await?;
                row.as_ref()
                    .map(|r| decode_study_status_row!(r))
                    .transpose()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        BlobHash, DuplicatePolicy, InstanceData, InstanceHeader, InstanceRecord, UpsertOutcome,
    };

    #[allow(clippy::too_many_arguments)]
    fn make_record(
        study_uid: &str,
        series_uid: &str,
        sop_uid: &str,
        patient_id: &str,
        patient_name: Option<&str>,
        study_date: Option<&str>,
        study_desc: Option<&str>,
        size_bytes: u64,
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
                study_date: study_date.map(str::to_string),
                study_description: study_desc.map(str::to_string),
                accession_number: None,
                modality: Some("CT".into()),
                series_number: Some(1),
                series_description: None,
                instance_number: Some(1),
                number_of_frames: 1,
                transfer_syntax: "1.2.840.10008.1.2.1".into(),
                slice_position: None,
                frame_info: None,
                study_time: None,
                study_id: None,
                referring_physician_name: None,
                patient_birth_date: None,
                patient_sex: None,
                performed_procedure_step_start_date: None,
                performed_procedure_step_start_time: None,
            },
            blob: BlobHash([fill; 32]),
            size_bytes,
            source: "stow".into(),
            calling_ae: None,
            data: InstanceData {
                metadata: None,
                frames: None,
                bulk: vec![],
                offsets_valid: false,
                problem: None,
            },
            scanned: false,
        }
    }

    async fn insert_instance(idx: &Index, rec: &InstanceRecord) {
        let outcome = idx
            .upsert_instance(rec, DuplicatePolicy::Keep)
            .await
            .unwrap();
        assert_eq!(outcome, UpsertOutcome::Inserted);
    }

    async fn set_study_updated_at(idx: &Index, study_uid: &str, updated_at: &str) {
        let res = sqlx::query("UPDATE studies SET updated_at = ?2 WHERE study_instance_uid = ?1")
            .bind(study_uid)
            .bind(updated_at)
            .execute(idx.sqlite_pool())
            .await
            .unwrap();
        assert_eq!(res.rows_affected(), 1);
    }

    #[tokio::test]
    async fn mark_stable_studies_cutoff_boundary_and_counts() {
        let dir = tempfile::tempdir().unwrap();
        let idx = Index::open(&dir.path().join("index.db")).await.unwrap();

        // Study 1: 2 series, 3 instances (updated_at < cutoff)
        insert_instance(
            &idx,
            &make_record(
                "1.2.1",
                "1.2.1.1",
                "1.2.1.1.1",
                "PAT1",
                Some("Doe^Jane"),
                Some("20260101"),
                Some("CT Chest"),
                100,
                1,
            ),
        )
        .await;
        insert_instance(
            &idx,
            &make_record(
                "1.2.1",
                "1.2.1.1",
                "1.2.1.1.2",
                "PAT1",
                Some("Doe^Jane"),
                Some("20260101"),
                Some("CT Chest"),
                200,
                2,
            ),
        )
        .await;
        insert_instance(
            &idx,
            &make_record(
                "1.2.1",
                "1.2.1.2",
                "1.2.1.2.1",
                "PAT1",
                Some("Doe^Jane"),
                Some("20260101"),
                Some("CT Chest"),
                300,
                3,
            ),
        )
        .await;
        set_study_updated_at(&idx, "1.2.1", "2026-01-01T00:00:00.000Z").await;

        // Study 2: exact cutoff boundary (updated_at == cutoff)
        insert_instance(
            &idx,
            &make_record(
                "1.2.2",
                "1.2.2.1",
                "1.2.2.1.1",
                "PAT2",
                None,
                None,
                None,
                500,
                4,
            ),
        )
        .await;
        set_study_updated_at(&idx, "1.2.2", "2026-01-01T00:01:00.000Z").await;

        // Study 3: newer than cutoff (updated_at > cutoff)
        insert_instance(
            &idx,
            &make_record(
                "1.2.3",
                "1.2.3.1",
                "1.2.3.1.1",
                "PAT3",
                Some("Smith^John"),
                Some("20260102"),
                Some("MR Brain"),
                700,
                5,
            ),
        )
        .await;
        set_study_updated_at(&idx, "1.2.3", "2026-01-01T00:01:00.001Z").await;

        let cutoff = "2026-01-01T00:01:00.000Z";
        let events = idx.mark_stable_studies(cutoff, 10).await.unwrap();
        assert_eq!(events.len(), 2);

        assert_eq!(events[0].study_instance_uid, "1.2.1");
        assert_eq!(events[0].patient_id, "PAT1");
        assert_eq!(events[0].patient_name.as_deref(), Some("Doe^Jane"));
        assert_eq!(events[0].study_date.as_deref(), Some("20260101"));
        assert_eq!(events[0].study_description.as_deref(), Some("CT Chest"));
        assert_eq!(events[0].series_count, 2);
        assert_eq!(events[0].instance_count, 3);
        assert!(!events[0].stable_at.is_empty());

        assert_eq!(events[1].study_instance_uid, "1.2.2");
        assert_eq!(events[1].patient_id, "PAT2");
        assert_eq!(events[1].patient_name, None);
        assert_eq!(events[1].study_date, None);
        assert_eq!(events[1].study_description, None);
        assert_eq!(events[1].series_count, 1);
        assert_eq!(events[1].instance_count, 1);
        assert_eq!(events[1].stable_at, events[0].stable_at);

        // Study 3 remains unstable
        let s3 = idx.study_status("1.2.3").await.unwrap().unwrap();
        assert!(!s3.stable);
        assert_eq!(s3.stable_at, None);
    }

    #[tokio::test]
    async fn mark_stable_studies_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let idx = Index::open(&dir.path().join("index.db")).await.unwrap();

        insert_instance(
            &idx,
            &make_record(
                "1.2.10",
                "1.2.10.1",
                "1.2.10.1.1",
                "P10",
                None,
                None,
                None,
                42,
                10,
            ),
        )
        .await;
        set_study_updated_at(&idx, "1.2.10", "2026-01-01T00:00:00.000Z").await;

        let first = idx
            .mark_stable_studies("2026-01-01T00:05:00.000Z", 10)
            .await
            .unwrap();
        assert_eq!(first.len(), 1);
        let original_stable_at = first[0].stable_at.clone();

        let second = idx
            .mark_stable_studies("2026-01-01T00:05:00.000Z", 10)
            .await
            .unwrap();
        assert!(second.is_empty());

        let status = idx.study_status("1.2.10").await.unwrap().unwrap();
        assert!(status.stable);
        assert_eq!(
            status.stable_at.as_deref(),
            Some(original_stable_at.as_str())
        );
    }

    #[tokio::test]
    async fn mark_stable_studies_limit_batching() {
        let dir = tempfile::tempdir().unwrap();
        let idx = Index::open(&dir.path().join("index.db")).await.unwrap();

        for (i, ts) in [
            "2026-01-01T00:00:01.000Z",
            "2026-01-01T00:00:02.000Z",
            "2026-01-01T00:00:03.000Z",
        ]
        .into_iter()
        .enumerate()
        {
            let uid = format!("1.2.20.{i}");
            insert_instance(
                &idx,
                &make_record(
                    &uid,
                    &format!("{uid}.1"),
                    &format!("{uid}.1.1"),
                    &format!("P{i}"),
                    None,
                    None,
                    None,
                    10,
                    i as u8 + 20,
                ),
            )
            .await;
            set_study_updated_at(&idx, &uid, ts).await;
        }

        let cutoff = "2026-01-01T00:01:00.000Z";

        // Zero limit marks nothing
        assert!(idx.mark_stable_studies(cutoff, 0).await.unwrap().is_empty());

        // First batch of 2 picks oldest two in updated_at ASC order
        let batch1 = idx.mark_stable_studies(cutoff, 2).await.unwrap();
        assert_eq!(batch1.len(), 2);
        assert_eq!(batch1[0].study_instance_uid, "1.2.20.0");
        assert_eq!(batch1[1].study_instance_uid, "1.2.20.1");

        // Second batch picks the remaining one
        let batch2 = idx.mark_stable_studies(cutoff, 2).await.unwrap();
        assert_eq!(batch2.len(), 1);
        assert_eq!(batch2[0].study_instance_uid, "1.2.20.2");

        // Nothing left
        let batch3 = idx.mark_stable_studies(cutoff, 2).await.unwrap();
        assert!(batch3.is_empty());
    }

    #[tokio::test]
    async fn list_studies_filters_and_pagination() {
        let dir = tempfile::tempdir().unwrap();
        let idx = Index::open(&dir.path().join("index.db")).await.unwrap();

        // Study A (oldest, will be stabilized): 2 series, 2 instances, 350 bytes
        insert_instance(
            &idx,
            &make_record(
                "1.2.30.1",
                "1.2.30.1.1",
                "1.2.30.1.1.1",
                "PA",
                Some("Alpha"),
                None,
                None,
                150,
                31,
            ),
        )
        .await;
        insert_instance(
            &idx,
            &make_record(
                "1.2.30.1",
                "1.2.30.1.2",
                "1.2.30.1.2.1",
                "PA",
                Some("Alpha"),
                None,
                None,
                200,
                32,
            ),
        )
        .await;
        set_study_updated_at(&idx, "1.2.30.1", "2026-01-01T00:00:01.000Z").await;

        // Study B (middle, will be stabilized): 1 series, 1 instance, 400 bytes
        insert_instance(
            &idx,
            &make_record(
                "1.2.30.2",
                "1.2.30.2.1",
                "1.2.30.2.1.1",
                "PB",
                Some("Beta"),
                None,
                None,
                400,
                33,
            ),
        )
        .await;
        set_study_updated_at(&idx, "1.2.30.2", "2026-01-01T00:00:02.000Z").await;

        // Study C (newest, stays unstable): 1 series, 1 instance, 900 bytes
        insert_instance(
            &idx,
            &make_record(
                "1.2.30.3",
                "1.2.30.3.1",
                "1.2.30.3.1.1",
                "PC",
                Some("Gamma"),
                None,
                None,
                900,
                34,
            ),
        )
        .await;
        set_study_updated_at(&idx, "1.2.30.3", "2026-01-01T00:00:05.000Z").await;

        let marked = idx
            .mark_stable_studies("2026-01-01T00:00:03.000Z", 10)
            .await
            .unwrap();
        assert_eq!(marked.len(), 2);

        // All studies ordered by updated_at DESC
        let all = idx.list_studies(None, 10, 0).await.unwrap();
        assert_eq!(all.len(), 3);
        assert_eq!(all[0].study_uid, "1.2.30.3");
        assert!(!all[0].stable);
        assert_eq!(all[0].stable_at, None);
        assert_eq!(all[0].size_bytes, 900);

        assert_eq!(all[1].study_uid, "1.2.30.2");
        assert!(all[1].stable);
        assert!(all[1].stable_at.is_some());
        assert_eq!(all[1].size_bytes, 400);

        assert_eq!(all[2].study_uid, "1.2.30.1");
        assert!(all[2].stable);
        assert_eq!(all[2].series_count, 2);
        assert_eq!(all[2].instance_count, 2);
        assert_eq!(all[2].size_bytes, 350);

        // Filter: stable = Some(true)
        let stable_only = idx.list_studies(Some(true), 10, 0).await.unwrap();
        assert_eq!(
            stable_only
                .iter()
                .map(|s| s.study_uid.as_str())
                .collect::<Vec<_>>(),
            vec!["1.2.30.2", "1.2.30.1"]
        );

        // Filter: stable = Some(false)
        let unstable_only = idx.list_studies(Some(false), 10, 0).await.unwrap();
        assert_eq!(
            unstable_only
                .iter()
                .map(|s| s.study_uid.as_str())
                .collect::<Vec<_>>(),
            vec!["1.2.30.3"]
        );

        // Pagination
        let page1 = idx.list_studies(None, 2, 0).await.unwrap();
        assert_eq!(
            page1
                .iter()
                .map(|s| s.study_uid.as_str())
                .collect::<Vec<_>>(),
            vec!["1.2.30.3", "1.2.30.2"]
        );
        let page2 = idx.list_studies(None, 2, 2).await.unwrap();
        assert_eq!(
            page2
                .iter()
                .map(|s| s.study_uid.as_str())
                .collect::<Vec<_>>(),
            vec!["1.2.30.1"]
        );
        let page3 = idx.list_studies(None, 2, 5).await.unwrap();
        assert!(page3.is_empty());
    }

    #[tokio::test]
    async fn study_status_found_and_missing() {
        let dir = tempfile::tempdir().unwrap();
        let idx = Index::open(&dir.path().join("index.db")).await.unwrap();

        assert_eq!(idx.study_status("1.2.999").await.unwrap(), None);

        insert_instance(
            &idx,
            &make_record(
                "1.2.40",
                "1.2.40.1",
                "1.2.40.1.1",
                "P40",
                Some("Forty^Test"),
                Some("20260202"),
                Some("MRI Knee"),
                1024,
                40,
            ),
        )
        .await;
        set_study_updated_at(&idx, "1.2.40", "2026-01-01T00:00:00.000Z").await;

        let before = idx.study_status("1.2.40").await.unwrap().unwrap();
        assert_eq!(before.study_uid, "1.2.40");
        assert_eq!(before.patient_id, "P40");
        assert_eq!(before.patient_name.as_deref(), Some("Forty^Test"));
        assert_eq!(before.study_date.as_deref(), Some("20260202"));
        assert_eq!(before.study_description.as_deref(), Some("MRI Knee"));
        assert_eq!(before.series_count, 1);
        assert_eq!(before.instance_count, 1);
        assert_eq!(before.size_bytes, 1024);
        assert!(!before.stable);
        assert_eq!(before.stable_at, None);
        assert!(!before.created_at.is_empty());
        assert_eq!(before.updated_at, "2026-01-01T00:00:00.000Z");

        let events = idx
            .mark_stable_studies("2026-01-01T00:00:00.000Z", 5)
            .await
            .unwrap();
        assert_eq!(events.len(), 1);

        let after = idx.study_status("1.2.40").await.unwrap().unwrap();
        assert!(after.stable);
        assert_eq!(
            after.stable_at.as_deref(),
            Some(events[0].stable_at.as_str())
        );
    }

    #[test]
    fn postgres_stability_sql_uses_skip_locked_and_bigint_casts() {
        assert!(MARK_STABLE_STUDIES_PG_SQL.contains("FOR UPDATE SKIP LOCKED"));
        assert!(MARK_STABLE_STUDIES_PG_SQL.contains("RETURNING"));
        assert!(MARK_STABLE_STUDIES_PG_SQL.contains("COUNT(*)::BIGINT"));
        assert!(MARK_STABLE_STUDIES_PG_SQL.contains("$1"));
        assert!(MARK_STABLE_STUDIES_PG_SQL.contains("$2"));
        assert!(MARK_STABLE_STUDIES_PG_SQL.contains("$3"));
        assert!(!MARK_STABLE_STUDIES_PG_SQL.contains("?1"));

        for filter in [None, Some(true), Some(false)] {
            let pg_list = list_studies_sql(true, filter);
            assert!(pg_list.contains("COUNT(*)::BIGINT"));
            assert!(pg_list.contains("COALESCE(SUM(i.size_bytes), 0)::BIGINT"));
            assert!(pg_list.contains("LIMIT $1 OFFSET $2"));
            assert!(!pg_list.contains("?1"));

            let sqlite_list = list_studies_sql(false, filter);
            assert!(sqlite_list.contains("LIMIT ?1 OFFSET ?2"));
            assert!(!sqlite_list.contains("$1"));
        }

        let pg_status = study_status_sql(true);
        assert!(pg_status.contains("WHERE st.study_instance_uid = $1"));
        assert!(pg_status.contains("COALESCE(SUM(i.size_bytes), 0)::BIGINT"));
        assert!(!pg_status.contains("?1"));

        let sqlite_status = study_status_sql(false);
        assert!(sqlite_status.contains("WHERE st.study_instance_uid = ?1"));
        assert!(!sqlite_status.contains("$1"));
    }
}
