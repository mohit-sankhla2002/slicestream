//! Auto-routing job persistence and metadata lookup queries on [`Index`].

use serde::{Deserialize, Serialize};
use sqlx::Row;

use crate::Index;
use crate::index::DbPool;

/// One row from the `routing_jobs` table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoutingJobRow {
    pub id: i64,
    pub rule_name: String,
    /// `"instance"` or `"study"`.
    pub target_type: String,
    /// SOP Instance UID or Study Instance UID.
    pub target_uid: String,
    /// Destination identifier (e.g. `"peer:PACS1"` or `"stow:https://..."`).
    pub destination: String,
    /// `"pending"`, `"running"`, `"completed"`, or `"failed"`.
    pub status: String,
    pub attempts: i64,
    pub max_attempts: i64,
    pub next_retry_at: Option<String>,
    pub last_error: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

/// Attributes used by routing rules to decide whether an instance or study matches.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RoutingMatchContext {
    pub modalities: Vec<String>,
    pub calling_aes: Vec<String>,
    pub study_description: Option<String>,
}

const ROUTING_JOB_COLS: &str = "id, rule_name, target_type, target_uid, destination, status,
    attempts, max_attempts, next_retry_at, last_error, created_at, updated_at";

/// Atomically claim up to `$2` due pending routing jobs on PostgreSQL using
/// `FOR UPDATE SKIP LOCKED` so concurrent replicas never double-dispatch a job.
const CLAIM_ROUTING_JOBS_PG_SQL: &str = "WITH claimed AS (
    SELECT id
      FROM routing_jobs
     WHERE status = 'pending'
       AND (next_retry_at IS NULL OR next_retry_at <= $1)
     ORDER BY id ASC
     LIMIT $2
     FOR UPDATE SKIP LOCKED
)
UPDATE routing_jobs j
   SET status = 'running',
       attempts = j.attempts + 1,
       updated_at = $1
  FROM claimed
 WHERE j.id = claimed.id
RETURNING j.id, j.rule_name, j.target_type, j.target_uid, j.destination,
          j.status, j.attempts, j.max_attempts, j.next_retry_at,
          j.last_error, j.created_at, j.updated_at";

macro_rules! decode_routing_job {
    ($r:expr) => {{
        let r = $r;
        Ok::<RoutingJobRow, sqlx::Error>(RoutingJobRow {
            id: r.try_get(0)?,
            rule_name: r.try_get(1)?,
            target_type: r.try_get(2)?,
            target_uid: r.try_get(3)?,
            destination: r.try_get(4)?,
            status: r.try_get(5)?,
            attempts: r.try_get(6)?,
            max_attempts: r.try_get(7)?,
            next_retry_at: r.try_get(8)?,
            last_error: r.try_get(9)?,
            created_at: r.try_get(10)?,
            updated_at: r.try_get(11)?,
        })
    }};
}

impl Index {
    /// Insert a new pending routing job and return the created row.
    pub async fn enqueue_routing_job(
        &self,
        rule_name: &str,
        target_type: &str,
        target_uid: &str,
        destination: &str,
        max_attempts: i64,
    ) -> Result<RoutingJobRow, sqlx::Error> {
        let now = crate::index::now();
        let max_attempts = max_attempts.max(1);
        match &self.pool {
            DbPool::Sqlite(pool) => {
                let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
                let res = sqlx::query(
                    "INSERT INTO routing_jobs
                        (rule_name, target_type, target_uid, destination, status,
                         attempts, max_attempts, next_retry_at, last_error, created_at, updated_at)
                     VALUES (?1, ?2, ?3, ?4, 'pending', 0, ?5, NULL, NULL, ?6, ?6)",
                )
                .bind(rule_name)
                .bind(target_type)
                .bind(target_uid)
                .bind(destination)
                .bind(max_attempts)
                .bind(&now)
                .execute(&mut *tx)
                .await?;
                let id = res.last_insert_rowid();
                tx.commit().await?;
                Ok(RoutingJobRow {
                    id,
                    rule_name: rule_name.to_owned(),
                    target_type: target_type.to_owned(),
                    target_uid: target_uid.to_owned(),
                    destination: destination.to_owned(),
                    status: "pending".to_owned(),
                    attempts: 0,
                    max_attempts,
                    next_retry_at: None,
                    last_error: None,
                    created_at: now.clone(),
                    updated_at: now,
                })
            }
            DbPool::Postgres(pool) => {
                let row = sqlx::query(
                    "INSERT INTO routing_jobs
                        (rule_name, target_type, target_uid, destination, status,
                         attempts, max_attempts, next_retry_at, last_error, created_at, updated_at)
                     VALUES ($1, $2, $3, $4, 'pending', 0, $5, NULL, NULL, $6, $6)
                     RETURNING id, rule_name, target_type, target_uid, destination, status,
                               attempts, max_attempts, next_retry_at, last_error, created_at, updated_at",
                )
                .bind(rule_name)
                .bind(target_type)
                .bind(target_uid)
                .bind(destination)
                .bind(max_attempts)
                .bind(&now)
                .fetch_one(pool)
                .await?;
                decode_routing_job!(&row)
            }
        }
    }

    /// Atomically claim up to `limit` pending routing jobs whose `next_retry_at`
    /// is null or `<= now`, transitioning them to `'running'` and incrementing
    /// `attempts`.
    ///
    /// On PostgreSQL this uses `FOR UPDATE SKIP LOCKED` so multiple replicas
    /// can dispatch concurrently without double-claiming jobs.
    pub async fn claim_due_routing_jobs(
        &self,
        limit: i64,
    ) -> Result<Vec<RoutingJobRow>, sqlx::Error> {
        if limit <= 0 {
            return Ok(Vec::new());
        }
        let now = crate::index::now();
        match &self.pool {
            DbPool::Sqlite(pool) => {
                let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
                let sql = format!(
                    "SELECT {ROUTING_JOB_COLS}
                       FROM routing_jobs
                      WHERE status = 'pending'
                        AND (next_retry_at IS NULL OR next_retry_at <= ?1)
                      ORDER BY id ASC
                      LIMIT ?2"
                );
                let rows = sqlx::query(&sql)
                    .bind(&now)
                    .bind(limit)
                    .fetch_all(&mut *tx)
                    .await?;
                let mut claimed = Vec::with_capacity(rows.len());
                for r in &rows {
                    let mut job: RoutingJobRow = decode_routing_job!(r)?;
                    let done = sqlx::query(
                        "UPDATE routing_jobs
                            SET status = 'running', attempts = attempts + 1, updated_at = ?2
                          WHERE id = ?1 AND status = 'pending'",
                    )
                    .bind(job.id)
                    .bind(&now)
                    .execute(&mut *tx)
                    .await?;
                    if done.rows_affected() == 1 {
                        job.status = "running".to_owned();
                        job.attempts += 1;
                        job.updated_at = now.clone();
                        claimed.push(job);
                    }
                }
                tx.commit().await?;
                Ok(claimed)
            }
            DbPool::Postgres(pool) => {
                let rows = sqlx::query(CLAIM_ROUTING_JOBS_PG_SQL)
                    .bind(&now)
                    .bind(limit)
                    .fetch_all(pool)
                    .await?;
                rows.iter().map(|r| decode_routing_job!(r)).collect()
            }
        }
    }

    /// Mark a running routing job as `'completed'`.
    pub async fn complete_routing_job(&self, id: i64) -> Result<(), sqlx::Error> {
        let now = crate::index::now();
        match &self.pool {
            DbPool::Sqlite(pool) => {
                sqlx::query(
                    "UPDATE routing_jobs
                        SET status = 'completed', next_retry_at = NULL,
                            last_error = NULL, updated_at = ?2
                      WHERE id = ?1",
                )
                .bind(id)
                .bind(&now)
                .execute(pool)
                .await?;
            }
            DbPool::Postgres(pool) => {
                sqlx::query(
                    "UPDATE routing_jobs
                        SET status = 'completed', next_retry_at = NULL,
                            last_error = NULL, updated_at = $2
                      WHERE id = $1",
                )
                .bind(id)
                .bind(&now)
                .execute(pool)
                .await?;
            }
        }
        Ok(())
    }

    /// Record a routing failure. When `retry_at` is `Some`, the job returns to
    /// `'pending'` scheduled for `retry_at`; when `None`, it becomes `'failed'`.
    pub async fn fail_routing_job(
        &self,
        id: i64,
        error: &str,
        retry_at: Option<&str>,
    ) -> Result<(), sqlx::Error> {
        let now = crate::index::now();
        let status = if retry_at.is_some() {
            "pending"
        } else {
            "failed"
        };
        match &self.pool {
            DbPool::Sqlite(pool) => {
                sqlx::query(
                    "UPDATE routing_jobs
                        SET status = ?2, next_retry_at = ?3, last_error = ?4, updated_at = ?5
                      WHERE id = ?1",
                )
                .bind(id)
                .bind(status)
                .bind(retry_at)
                .bind(error)
                .bind(&now)
                .execute(pool)
                .await?;
            }
            DbPool::Postgres(pool) => {
                sqlx::query(
                    "UPDATE routing_jobs
                        SET status = $2, next_retry_at = $3, last_error = $4, updated_at = $5
                      WHERE id = $1",
                )
                .bind(id)
                .bind(status)
                .bind(retry_at)
                .bind(error)
                .bind(&now)
                .execute(pool)
                .await?;
            }
        }
        Ok(())
    }

    /// Reset any `'running'` jobs whose `updated_at <= stale_before` back to
    /// `'pending'` so interrupted deliveries recover cleanly after a crash.
    pub async fn requeue_stale_routing_jobs(&self, stale_before: &str) -> Result<u64, sqlx::Error> {
        let now = crate::index::now();
        match &self.pool {
            DbPool::Sqlite(pool) => {
                let res = sqlx::query(
                    "UPDATE routing_jobs
                        SET status = 'pending', updated_at = ?2
                      WHERE status = 'running' AND updated_at <= ?1",
                )
                .bind(stale_before)
                .bind(&now)
                .execute(pool)
                .await?;
                Ok(res.rows_affected())
            }
            DbPool::Postgres(pool) => {
                let res = sqlx::query(
                    "UPDATE routing_jobs
                        SET status = 'pending', updated_at = $2
                      WHERE status = 'running' AND updated_at <= $1",
                )
                .bind(stale_before)
                .bind(&now)
                .execute(pool)
                .await?;
                Ok(res.rows_affected())
            }
        }
    }

    /// List recent routing jobs ordered newest first.
    pub async fn list_routing_jobs(
        &self,
        status: Option<&str>,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<RoutingJobRow>, sqlx::Error> {
        if limit <= 0 {
            return Ok(Vec::new());
        }
        let offset = offset.max(0);
        match &self.pool {
            DbPool::Sqlite(pool) => {
                let rows = if let Some(st) = status {
                    let sql = format!(
                        "SELECT {ROUTING_JOB_COLS}
                           FROM routing_jobs
                          WHERE status = ?1
                          ORDER BY created_at DESC, id DESC
                          LIMIT ?2 OFFSET ?3"
                    );
                    sqlx::query(&sql)
                        .bind(st)
                        .bind(limit)
                        .bind(offset)
                        .fetch_all(pool)
                        .await?
                } else {
                    let sql = format!(
                        "SELECT {ROUTING_JOB_COLS}
                           FROM routing_jobs
                          ORDER BY created_at DESC, id DESC
                          LIMIT ?1 OFFSET ?2"
                    );
                    sqlx::query(&sql)
                        .bind(limit)
                        .bind(offset)
                        .fetch_all(pool)
                        .await?
                };
                rows.iter().map(|r| decode_routing_job!(r)).collect()
            }
            DbPool::Postgres(pool) => {
                let rows = if let Some(st) = status {
                    let sql = format!(
                        "SELECT {ROUTING_JOB_COLS}
                           FROM routing_jobs
                          WHERE status = $1
                          ORDER BY created_at DESC, id DESC
                          LIMIT $2 OFFSET $3"
                    );
                    sqlx::query(&sql)
                        .bind(st)
                        .bind(limit)
                        .bind(offset)
                        .fetch_all(pool)
                        .await?
                } else {
                    let sql = format!(
                        "SELECT {ROUTING_JOB_COLS}
                           FROM routing_jobs
                          ORDER BY created_at DESC, id DESC
                          LIMIT $1 OFFSET $2"
                    );
                    sqlx::query(&sql)
                        .bind(limit)
                        .bind(offset)
                        .fetch_all(pool)
                        .await?
                };
                rows.iter().map(|r| decode_routing_job!(r)).collect()
            }
        }
    }

    /// Look up routing filter metadata (`modality`, `calling_ae`, `study_description`)
    /// for a single stored instance by SOP Instance UID.
    pub async fn routing_context_for_instance(
        &self,
        sop_uid: &str,
    ) -> Result<Option<RoutingMatchContext>, sqlx::Error> {
        let sql_sqlite = "SELECT s.modality, i.calling_ae, st.study_description
                            FROM instances i
                            JOIN series s ON s.id = i.series_fk
                            JOIN studies st ON st.id = s.study_fk
                           WHERE i.sop_instance_uid = ?1";
        let sql_pg = "SELECT s.modality, i.calling_ae, st.study_description
                        FROM instances i
                        JOIN series s ON s.id = i.series_fk
                        JOIN studies st ON st.id = s.study_fk
                       WHERE i.sop_instance_uid = $1";
        let row = match &self.pool {
            DbPool::Sqlite(pool) => sqlx::query(sql_sqlite)
                .bind(sop_uid)
                .fetch_optional(pool)
                .await?
                .map(|r| -> Result<RoutingMatchContext, sqlx::Error> {
                    let modality: Option<String> = r.try_get(0)?;
                    let calling_ae: Option<String> = r.try_get(1)?;
                    let study_description: Option<String> = r.try_get(2)?;
                    Ok(RoutingMatchContext {
                        modalities: modality.into_iter().collect(),
                        calling_aes: calling_ae.into_iter().collect(),
                        study_description,
                    })
                })
                .transpose()?,
            DbPool::Postgres(pool) => sqlx::query(sql_pg)
                .bind(sop_uid)
                .fetch_optional(pool)
                .await?
                .map(|r| -> Result<RoutingMatchContext, sqlx::Error> {
                    let modality: Option<String> = r.try_get(0)?;
                    let calling_ae: Option<String> = r.try_get(1)?;
                    let study_description: Option<String> = r.try_get(2)?;
                    Ok(RoutingMatchContext {
                        modalities: modality.into_iter().collect(),
                        calling_aes: calling_ae.into_iter().collect(),
                        study_description,
                    })
                })
                .transpose()?,
        };
        Ok(row)
    }

    /// Look up routing filter metadata (`modalities`, `calling_aes`, `study_description`)
    /// for a study by Study Instance UID.
    pub async fn routing_context_for_study(
        &self,
        study_uid: &str,
    ) -> Result<Option<RoutingMatchContext>, sqlx::Error> {
        let sql_sqlite = "SELECT st.study_description, s.modality, i.calling_ae
                            FROM studies st
                       LEFT JOIN series s ON s.study_fk = st.id
                       LEFT JOIN instances i ON i.series_fk = s.id
                           WHERE st.study_instance_uid = ?1";
        let sql_pg = "SELECT st.study_description, s.modality, i.calling_ae
                        FROM studies st
                   LEFT JOIN series s ON s.study_fk = st.id
                   LEFT JOIN instances i ON i.series_fk = s.id
                       WHERE st.study_instance_uid = $1";
        let mut study_description: Option<String> = None;
        let mut modalities: Vec<String> = Vec::new();
        let mut calling_aes: Vec<String> = Vec::new();
        let mut found = false;

        match &self.pool {
            DbPool::Sqlite(pool) => {
                let rows = sqlx::query(sql_sqlite)
                    .bind(study_uid)
                    .fetch_all(pool)
                    .await?;
                for r in &rows {
                    found = true;
                    if study_description.is_none() {
                        study_description = r.try_get(0)?;
                    }
                    if let Some(m) = r.try_get::<Option<String>, _>(1)?
                        && !modalities.iter().any(|x| x == &m)
                    {
                        modalities.push(m);
                    }
                    if let Some(ae) = r.try_get::<Option<String>, _>(2)?
                        && !calling_aes.iter().any(|x| x == &ae)
                    {
                        calling_aes.push(ae);
                    }
                }
            }
            DbPool::Postgres(pool) => {
                let rows = sqlx::query(sql_pg).bind(study_uid).fetch_all(pool).await?;
                for r in &rows {
                    found = true;
                    if study_description.is_none() {
                        study_description = r.try_get(0)?;
                    }
                    if let Some(m) = r.try_get::<Option<String>, _>(1)?
                        && !modalities.iter().any(|x| x == &m)
                    {
                        modalities.push(m);
                    }
                    if let Some(ae) = r.try_get::<Option<String>, _>(2)?
                        && !calling_aes.iter().any(|x| x == &ae)
                    {
                        calling_aes.push(ae);
                    }
                }
            }
        }

        Ok(found.then_some(RoutingMatchContext {
            modalities,
            calling_aes,
            study_description,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        BlobHash, DuplicatePolicy, InstanceData, InstanceHeader, InstanceRecord, UpsertOutcome,
    };

    #[tokio::test]
    async fn routing_jobs_lifecycle_enqueue_claim_retry_complete_fail() {
        let dir = tempfile::tempdir().unwrap();
        let idx = Index::open(&dir.path().join("index.db")).await.unwrap();

        let job1 = idx
            .enqueue_routing_job("rule-ct", "instance", "1.2.3.4", "peer:PACS1", 3)
            .await
            .unwrap();
        assert_eq!(job1.status, "pending");
        assert_eq!(job1.attempts, 0);
        assert_eq!(job1.max_attempts, 3);

        let job2 = idx
            .enqueue_routing_job("rule-mr", "study", "1.2.9", "stow:https://x/studies", 2)
            .await
            .unwrap();

        // Claim both due jobs.
        let claimed = idx.claim_due_routing_jobs(10).await.unwrap();
        assert_eq!(claimed.len(), 2);
        assert_eq!(claimed[0].id, job1.id);
        assert_eq!(claimed[0].status, "running");
        assert_eq!(claimed[0].attempts, 1);
        assert_eq!(claimed[1].id, job2.id);
        assert_eq!(claimed[1].attempts, 1);

        // Claiming again returns empty while both are running.
        assert!(idx.claim_due_routing_jobs(10).await.unwrap().is_empty());

        // Complete job1; schedule job2 for future retry.
        idx.complete_routing_job(job1.id).await.unwrap();
        idx.fail_routing_job(job2.id, "timeout", Some("2099-01-01T00:00:00.000Z"))
            .await
            .unwrap();

        // Future retry is not yet due.
        assert!(idx.claim_due_routing_jobs(10).await.unwrap().is_empty());

        // Move retry into the past and claim again.
        idx.fail_routing_job(job2.id, "timeout", Some("2000-01-01T00:00:00.000Z"))
            .await
            .unwrap();
        let retried = idx.claim_due_routing_jobs(10).await.unwrap();
        assert_eq!(retried.len(), 1);
        assert_eq!(retried[0].id, job2.id);
        assert_eq!(retried[0].attempts, 2);

        // Permanently fail job2.
        idx.fail_routing_job(job2.id, "connection refused", None)
            .await
            .unwrap();

        let all = idx.list_routing_jobs(None, 20, 0).await.unwrap();
        assert_eq!(all.len(), 2);
        let completed = idx
            .list_routing_jobs(Some("completed"), 20, 0)
            .await
            .unwrap();
        assert_eq!(completed.len(), 1);
        assert_eq!(completed[0].id, job1.id);
        let failed = idx.list_routing_jobs(Some("failed"), 20, 0).await.unwrap();
        assert_eq!(failed.len(), 1);
        assert_eq!(failed[0].id, job2.id);
        assert_eq!(failed[0].last_error.as_deref(), Some("connection refused"));
    }

    #[tokio::test]
    async fn routing_context_lookup_for_instance_and_study() {
        let dir = tempfile::tempdir().unwrap();
        let idx = Index::open(&dir.path().join("index.db")).await.unwrap();

        let rec = InstanceRecord {
            header: InstanceHeader {
                sop_class_uid: "1.2.840.10008.5.1.4.1.1.2".into(),
                sop_instance_uid: "1.2.840.1.1".into(),
                study_instance_uid: "1.2.840.1".into(),
                series_instance_uid: "1.2.840.1.10".into(),
                patient_id: Some("P1".into()),
                patient_name: None,
                study_date: None,
                study_description: Some("CT Chest Contrast".into()),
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
            blob: BlobHash([7u8; 32]),
            size_bytes: 512,
            source: "dimse".into(),
            calling_ae: Some("CT_SCANNER_1".into()),
            data: InstanceData {
                metadata: None,
                frames: None,
                bulk: vec![],
                offsets_valid: false,
                problem: None,
            },
            scanned: false,
        };
        assert_eq!(
            idx.upsert_instance(&rec, DuplicatePolicy::Keep)
                .await
                .unwrap(),
            UpsertOutcome::Inserted
        );

        let inst_ctx = idx
            .routing_context_for_instance("1.2.840.1.1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(inst_ctx.modalities, vec!["CT"]);
        assert_eq!(inst_ctx.calling_aes, vec!["CT_SCANNER_1"]);
        assert_eq!(
            inst_ctx.study_description.as_deref(),
            Some("CT Chest Contrast")
        );

        let study_ctx = idx
            .routing_context_for_study("1.2.840.1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(study_ctx.modalities, vec!["CT"]);
        assert_eq!(study_ctx.calling_aes, vec!["CT_SCANNER_1"]);
        assert_eq!(
            study_ctx.study_description.as_deref(),
            Some("CT Chest Contrast")
        );
        assert!(
            idx.routing_context_for_instance("1.2.999")
                .await
                .unwrap()
                .is_none()
        );
    }
}
