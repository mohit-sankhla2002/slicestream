//! Transactional deletion, tombstone-based blob garbage collection, and
//! retention policy candidate selection for SQLite and PostgreSQL.

use std::collections::BTreeSet;
use std::io;
use std::time::Duration;

use chrono::{Duration as ChronoDuration, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use tracing::{info, warn};

use crate::index::{DbPool, decode_err, now, parse_hash, to_u64};
use crate::ingest::PG_EVENTS_CHANNEL;
use crate::{BlobHash, BlobKind, Index, IngestError, Ingestor, Scope};

/// Summary of a completed study, series, or instance deletion.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct DeleteResult {
    pub deleted_instances: u64,
    pub deleted_series: u64,
    pub deleted_studies: u64,
    /// Study Instance UIDs affected (deleted or had children deleted).
    pub study_uids: Vec<String>,
    /// Series Instance UIDs affected (deleted or had children deleted).
    pub series_uids: Vec<String>,
    /// SOP Instance UIDs deleted.
    pub sop_uids: Vec<String>,
    /// Number of blob tombstones enqueued in `deleted_blobs`.
    pub blobs_enqueued: u64,
}

impl DeleteResult {
    /// Returns `true` when nothing matched the delete target.
    pub fn is_empty(&self) -> bool {
        self.deleted_instances == 0 && self.deleted_series == 0 && self.deleted_studies == 0
    }
}

/// Granularity of a [`DeletedEvent`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeleteScope {
    Study,
    Series,
    Instance,
}

/// Broadcast after a study, series, or instance is deleted locally.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeletedEvent {
    pub scope: DeleteScope,
    pub study_uid: Option<String>,
    pub series_uid: Option<String>,
    pub sop_uid: Option<String>,
    pub deleted_instances: u64,
    pub deleted_series: u64,
    pub deleted_studies: u64,
    pub study_uids: Vec<String>,
    pub series_uids: Vec<String>,
    pub sop_uids: Vec<String>,
}

/// One tombstone row returned by [`Index::claim_reclaimable_blobs`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReclaimableBlob {
    pub hash: BlobHash,
    pub kind: BlobKind,
    pub deleted_at: String,
}

/// Summary of one [`Ingestor::gc_deleted_blobs`] sweep.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GcReport {
    /// Tombstones inspected in this sweep.
    pub examined: usize,
    /// Blobs deleted from the underlying blob store.
    pub blobs_deleted: usize,
    /// Tombstones skipped because an active row still references the hash.
    pub still_in_use: usize,
    /// Tombstones removed from `deleted_blobs`.
    pub tombstones_removed: usize,
}

/// One study selected for eviction by [`Index::find_studies_for_retention`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionCandidate {
    pub study_instance_uid: String,
    pub updated_at: String,
    pub size_bytes: u64,
}

enum DeleteTarget<'a> {
    Study(&'a str),
    Series {
        study_uid: Option<&'a str>,
        series_uid: &'a str,
    },
    Instance {
        study_uid: Option<&'a str>,
        series_uid: Option<&'a str>,
        sop_uid: &'a str,
    },
}

fn parse_kind(ext: &str) -> Result<BlobKind, sqlx::Error> {
    BlobKind::from_ext(ext).ok_or_else(|| decode_err(format!("invalid blob kind {ext:?}")))
}

impl Index {
    /// Transactionally delete a study and all its series, instances, scan data,
    /// and derived HTJ2K rows, enqueuing affected blob hashes in `deleted_blobs`.
    pub async fn delete_study(&self, study_uid: &str) -> Result<DeleteResult, sqlx::Error> {
        self.delete_target(DeleteTarget::Study(study_uid)).await
    }

    /// Transactionally delete a series and all its instances, pruning the
    /// parent study if it becomes empty, and enqueuing affected blob hashes in
    /// `deleted_blobs`.
    pub async fn delete_series(&self, series_uid: &str) -> Result<DeleteResult, sqlx::Error> {
        self.delete_target(DeleteTarget::Series {
            study_uid: None,
            series_uid,
        })
        .await
    }

    /// Transactionally delete a single instance, pruning empty parent series
    /// and study rows, and enqueuing affected blob hashes in `deleted_blobs`.
    pub async fn delete_instance(&self, sop_uid: &str) -> Result<DeleteResult, sqlx::Error> {
        self.delete_target(DeleteTarget::Instance {
            study_uid: None,
            series_uid: None,
            sop_uid,
        })
        .await
    }

    /// Transactionally delete a DICOMweb [`Scope`], ensuring parent UID
    /// ownership (`study` -> `series` -> `instance`) matches before deleting.
    pub async fn delete_scope(&self, scope: &Scope) -> Result<DeleteResult, sqlx::Error> {
        match scope {
            Scope::Study(study) => self.delete_target(DeleteTarget::Study(study)).await,
            Scope::Series(study, series) => {
                self.delete_target(DeleteTarget::Series {
                    study_uid: Some(study),
                    series_uid: series,
                })
                .await
            }
            Scope::Instance(study, series, sop) => {
                self.delete_target(DeleteTarget::Instance {
                    study_uid: Some(study),
                    series_uid: Some(series),
                    sop_uid: sop,
                })
                .await
            }
        }
    }

    async fn delete_target(&self, target: DeleteTarget<'_>) -> Result<DeleteResult, sqlx::Error> {
        match &self.pool {
            DbPool::Sqlite(pool) => self.delete_target_sqlite(pool, target).await,
            DbPool::Postgres(pool) => self.delete_target_pg(pool, target).await,
        }
    }

    async fn delete_target_sqlite(
        &self,
        pool: &sqlx::SqlitePool,
        target: DeleteTarget<'_>,
    ) -> Result<DeleteResult, sqlx::Error> {
        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
        let ts = now();

        let (study_id, study_uid, series_rows, inst_rows): (
            i64,
            String,
            Vec<(i64, String)>,
            Vec<(i64, String, String)>,
        ) = match target {
            DeleteTarget::Study(uid) => {
                let Some(study_id): Option<i64> =
                    sqlx::query_scalar("SELECT id FROM studies WHERE study_instance_uid = ?1")
                        .bind(uid)
                        .fetch_optional(&mut *tx)
                        .await?
                else {
                    return Ok(DeleteResult::default());
                };
                let series_rows: Vec<(i64, String)> = sqlx::query_as(
                    "SELECT id, series_instance_uid FROM series WHERE study_fk = ?1 ORDER BY id",
                )
                .bind(study_id)
                .fetch_all(&mut *tx)
                .await?;
                let inst_rows: Vec<(i64, String, String)> = sqlx::query_as(
                    "SELECT i.id, i.sop_instance_uid, i.blob_sha256
                     FROM instances i
                     JOIN series s ON s.id = i.series_fk
                     WHERE s.study_fk = ?1
                     ORDER BY i.id",
                )
                .bind(study_id)
                .fetch_all(&mut *tx)
                .await?;
                (study_id, uid.to_owned(), series_rows, inst_rows)
            }
            DeleteTarget::Series {
                study_uid,
                series_uid,
            } => {
                let found: Option<(i64, i64, String)> = match study_uid {
                    Some(st) => {
                        sqlx::query_as(
                            "SELECT s.id, st.id, st.study_instance_uid
                             FROM series s
                             JOIN studies st ON st.id = s.study_fk
                             WHERE st.study_instance_uid = ?1 AND s.series_instance_uid = ?2",
                        )
                        .bind(st)
                        .bind(series_uid)
                        .fetch_optional(&mut *tx)
                        .await?
                    }
                    None => {
                        sqlx::query_as(
                            "SELECT s.id, st.id, st.study_instance_uid
                             FROM series s
                             JOIN studies st ON st.id = s.study_fk
                             WHERE s.series_instance_uid = ?1",
                        )
                        .bind(series_uid)
                        .fetch_optional(&mut *tx)
                        .await?
                    }
                };
                let Some((series_id, study_id, st_uid)) = found else {
                    return Ok(DeleteResult::default());
                };
                let inst_rows: Vec<(i64, String, String)> = sqlx::query_as(
                    "SELECT id, sop_instance_uid, blob_sha256
                     FROM instances
                     WHERE series_fk = ?1
                     ORDER BY id",
                )
                .bind(series_id)
                .fetch_all(&mut *tx)
                .await?;
                (
                    study_id,
                    st_uid,
                    vec![(series_id, series_uid.to_owned())],
                    inst_rows,
                )
            }
            DeleteTarget::Instance {
                study_uid,
                series_uid,
                sop_uid,
            } => {
                let found: Option<(i64, String, i64, String, i64, String)> =
                    match (study_uid, series_uid) {
                        (Some(st), Some(se)) => {
                            sqlx::query_as(
                                "SELECT i.id, i.blob_sha256, s.id, s.series_instance_uid,
                                        st.id, st.study_instance_uid
                                 FROM instances i
                                 JOIN series s ON s.id = i.series_fk
                                 JOIN studies st ON st.id = s.study_fk
                                 WHERE st.study_instance_uid = ?1
                                   AND s.series_instance_uid = ?2
                                   AND i.sop_instance_uid = ?3",
                            )
                            .bind(st)
                            .bind(se)
                            .bind(sop_uid)
                            .fetch_optional(&mut *tx)
                            .await?
                        }
                        _ => {
                            sqlx::query_as(
                                "SELECT i.id, i.blob_sha256, s.id, s.series_instance_uid,
                                        st.id, st.study_instance_uid
                                 FROM instances i
                                 JOIN series s ON s.id = i.series_fk
                                 JOIN studies st ON st.id = s.study_fk
                                 WHERE i.sop_instance_uid = ?1",
                            )
                            .bind(sop_uid)
                            .fetch_optional(&mut *tx)
                            .await?
                        }
                    };
                let Some((inst_id, blob_hex, series_id, se_uid, study_id, st_uid)) = found else {
                    return Ok(DeleteResult::default());
                };
                (
                    study_id,
                    st_uid,
                    vec![(series_id, se_uid)],
                    vec![(inst_id, sop_uid.to_owned(), blob_hex)],
                )
            }
        };

        let mut tombstones: BTreeSet<(String, &'static str)> = BTreeSet::new();
        let mut sop_uids = Vec::with_capacity(inst_rows.len());
        let mut deleted_instances = 0u64;

        for (inst_id, sop_uid, blob_hex) in &inst_rows {
            tombstones.insert((blob_hex.clone(), BlobKind::Dicom.ext()));
            let derived_blobs: Vec<String> = sqlx::query_scalar(
                "SELECT blob_sha256 FROM derived_htj2k
                 WHERE instance_fk = ?1 AND blob_sha256 IS NOT NULL",
            )
            .bind(inst_id)
            .fetch_all(&mut *tx)
            .await?;
            for derived_hex in derived_blobs {
                tombstones.insert((derived_hex, BlobKind::Htj2k.ext()));
            }
            sqlx::query("DELETE FROM instance_data WHERE instance_fk = ?1")
                .bind(inst_id)
                .execute(&mut *tx)
                .await?;
            sqlx::query("DELETE FROM derived_htj2k WHERE instance_fk = ?1")
                .bind(inst_id)
                .execute(&mut *tx)
                .await?;
            let n = sqlx::query("DELETE FROM instances WHERE id = ?1")
                .bind(inst_id)
                .execute(&mut *tx)
                .await?
                .rows_affected();
            deleted_instances += n;
            sop_uids.push(sop_uid.clone());
        }

        let mut deleted_series = 0u64;
        let mut series_uids = Vec::with_capacity(series_rows.len());
        for (series_id, se_uid) in &series_rows {
            series_uids.push(se_uid.clone());
            let n = sqlx::query(
                "DELETE FROM series
                 WHERE id = ?1
                   AND NOT EXISTS (SELECT 1 FROM instances WHERE series_fk = series.id)",
            )
            .bind(series_id)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            deleted_series += n;
        }

        let study_has_series: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM series WHERE study_fk = ?1)")
                .bind(study_id)
                .fetch_one(&mut *tx)
                .await?;
        let mut deleted_studies = 0u64;
        if !study_has_series {
            sqlx::query("UPDATE nifti_volumes SET study_fk = NULL WHERE study_fk = ?1")
                .bind(study_id)
                .execute(&mut *tx)
                .await?;
            deleted_studies = sqlx::query(
                "DELETE FROM studies
                 WHERE id = ?1
                   AND NOT EXISTS (SELECT 1 FROM series WHERE study_fk = studies.id)",
            )
            .bind(study_id)
            .execute(&mut *tx)
            .await?
            .rows_affected();
        }

        for (blob_hex, kind) in &tombstones {
            sqlx::query(
                "INSERT INTO deleted_blobs (blob_sha256, kind, deleted_at)
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT(blob_sha256, kind) DO UPDATE SET deleted_at = excluded.deleted_at",
            )
            .bind(blob_hex)
            .bind(*kind)
            .bind(&ts)
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;
        Ok(DeleteResult {
            deleted_instances,
            deleted_series,
            deleted_studies,
            study_uids: vec![study_uid],
            series_uids,
            sop_uids,
            blobs_enqueued: tombstones.len() as u64,
        })
    }

    async fn delete_target_pg(
        &self,
        pool: &sqlx::PgPool,
        target: DeleteTarget<'_>,
    ) -> Result<DeleteResult, sqlx::Error> {
        let mut tx = pool.begin().await?;
        let ts = now();

        let (study_id, study_uid, series_rows, inst_rows): (
            i64,
            String,
            Vec<(i64, String)>,
            Vec<(i64, String, String)>,
        ) = match target {
            DeleteTarget::Study(uid) => {
                let Some(study_id): Option<i64> = sqlx::query_scalar(
                    "SELECT id FROM studies WHERE study_instance_uid = $1 FOR UPDATE",
                )
                .bind(uid)
                .fetch_optional(&mut *tx)
                .await?
                else {
                    return Ok(DeleteResult::default());
                };
                let series_rows: Vec<(i64, String)> = sqlx::query_as(
                    "SELECT id, series_instance_uid FROM series
                     WHERE study_fk = $1 ORDER BY id FOR UPDATE",
                )
                .bind(study_id)
                .fetch_all(&mut *tx)
                .await?;
                let inst_rows: Vec<(i64, String, String)> = sqlx::query_as(
                    "SELECT i.id, i.sop_instance_uid, i.blob_sha256
                     FROM instances i
                     JOIN series s ON s.id = i.series_fk
                     WHERE s.study_fk = $1
                     ORDER BY i.id
                     FOR UPDATE OF i",
                )
                .bind(study_id)
                .fetch_all(&mut *tx)
                .await?;
                (study_id, uid.to_owned(), series_rows, inst_rows)
            }
            DeleteTarget::Series {
                study_uid,
                series_uid,
            } => {
                let found: Option<(i64, i64, String)> = match study_uid {
                    Some(st) => {
                        sqlx::query_as(
                            "SELECT s.id, st.id, st.study_instance_uid
                             FROM series s
                             JOIN studies st ON st.id = s.study_fk
                             WHERE st.study_instance_uid = $1 AND s.series_instance_uid = $2
                             FOR UPDATE OF s",
                        )
                        .bind(st)
                        .bind(series_uid)
                        .fetch_optional(&mut *tx)
                        .await?
                    }
                    None => {
                        sqlx::query_as(
                            "SELECT s.id, st.id, st.study_instance_uid
                             FROM series s
                             JOIN studies st ON st.id = s.study_fk
                             WHERE s.series_instance_uid = $1
                             FOR UPDATE OF s",
                        )
                        .bind(series_uid)
                        .fetch_optional(&mut *tx)
                        .await?
                    }
                };
                let Some((series_id, study_id, st_uid)) = found else {
                    return Ok(DeleteResult::default());
                };
                let inst_rows: Vec<(i64, String, String)> = sqlx::query_as(
                    "SELECT id, sop_instance_uid, blob_sha256
                     FROM instances
                     WHERE series_fk = $1
                     ORDER BY id
                     FOR UPDATE",
                )
                .bind(series_id)
                .fetch_all(&mut *tx)
                .await?;
                (
                    study_id,
                    st_uid,
                    vec![(series_id, series_uid.to_owned())],
                    inst_rows,
                )
            }
            DeleteTarget::Instance {
                study_uid,
                series_uid,
                sop_uid,
            } => {
                let found: Option<(i64, String, i64, String, i64, String)> =
                    match (study_uid, series_uid) {
                        (Some(st), Some(se)) => {
                            sqlx::query_as(
                                "SELECT i.id, i.blob_sha256, s.id, s.series_instance_uid,
                                        st.id, st.study_instance_uid
                                 FROM instances i
                                 JOIN series s ON s.id = i.series_fk
                                 JOIN studies st ON st.id = s.study_fk
                                 WHERE st.study_instance_uid = $1
                                   AND s.series_instance_uid = $2
                                   AND i.sop_instance_uid = $3
                                 FOR UPDATE OF i",
                            )
                            .bind(st)
                            .bind(se)
                            .bind(sop_uid)
                            .fetch_optional(&mut *tx)
                            .await?
                        }
                        _ => {
                            sqlx::query_as(
                                "SELECT i.id, i.blob_sha256, s.id, s.series_instance_uid,
                                        st.id, st.study_instance_uid
                                 FROM instances i
                                 JOIN series s ON s.id = i.series_fk
                                 JOIN studies st ON st.id = s.study_fk
                                 WHERE i.sop_instance_uid = $1
                                 FOR UPDATE OF i",
                            )
                            .bind(sop_uid)
                            .fetch_optional(&mut *tx)
                            .await?
                        }
                    };
                let Some((inst_id, blob_hex, series_id, se_uid, study_id, st_uid)) = found else {
                    return Ok(DeleteResult::default());
                };
                (
                    study_id,
                    st_uid,
                    vec![(series_id, se_uid)],
                    vec![(inst_id, sop_uid.to_owned(), blob_hex)],
                )
            }
        };

        let mut tombstones: BTreeSet<(String, &'static str)> = BTreeSet::new();
        let inst_ids: Vec<i64> = inst_rows.iter().map(|(id, _, _)| *id).collect();
        let sop_uids: Vec<String> = inst_rows.iter().map(|(_, uid, _)| uid.clone()).collect();
        for (_, _, blob_hex) in &inst_rows {
            tombstones.insert((blob_hex.clone(), BlobKind::Dicom.ext()));
        }

        let deleted_instances = if inst_ids.is_empty() {
            0
        } else {
            let derived_blobs: Vec<String> = sqlx::query_scalar(
                "SELECT blob_sha256 FROM derived_htj2k
                 WHERE instance_fk = ANY($1) AND blob_sha256 IS NOT NULL",
            )
            .bind(&inst_ids)
            .fetch_all(&mut *tx)
            .await?;
            for derived_hex in derived_blobs {
                tombstones.insert((derived_hex, BlobKind::Htj2k.ext()));
            }
            sqlx::query("DELETE FROM instance_data WHERE instance_fk = ANY($1)")
                .bind(&inst_ids)
                .execute(&mut *tx)
                .await?;
            sqlx::query("DELETE FROM derived_htj2k WHERE instance_fk = ANY($1)")
                .bind(&inst_ids)
                .execute(&mut *tx)
                .await?;
            sqlx::query("DELETE FROM instances WHERE id = ANY($1)")
                .bind(&inst_ids)
                .execute(&mut *tx)
                .await?
                .rows_affected()
        };

        let mut deleted_series = 0u64;
        let mut series_uids = Vec::with_capacity(series_rows.len());
        for (series_id, se_uid) in &series_rows {
            series_uids.push(se_uid.clone());
            let n = sqlx::query(
                "DELETE FROM series
                 WHERE id = $1
                   AND NOT EXISTS (SELECT 1 FROM instances WHERE series_fk = series.id)",
            )
            .bind(series_id)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            deleted_series += n;
        }

        let study_has_series: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM series WHERE study_fk = $1)")
                .bind(study_id)
                .fetch_one(&mut *tx)
                .await?;
        let mut deleted_studies = 0u64;
        if !study_has_series {
            sqlx::query("UPDATE nifti_volumes SET study_fk = NULL WHERE study_fk = $1")
                .bind(study_id)
                .execute(&mut *tx)
                .await?;
            deleted_studies = sqlx::query(
                "DELETE FROM studies
                 WHERE id = $1
                   AND NOT EXISTS (SELECT 1 FROM series WHERE study_fk = studies.id)",
            )
            .bind(study_id)
            .execute(&mut *tx)
            .await?
            .rows_affected();
        }

        for (blob_hex, kind) in &tombstones {
            sqlx::query(
                "INSERT INTO deleted_blobs (blob_sha256, kind, deleted_at)
                 VALUES ($1, $2, $3)
                 ON CONFLICT (blob_sha256, kind) DO UPDATE SET deleted_at = EXCLUDED.deleted_at",
            )
            .bind(blob_hex)
            .bind(*kind)
            .bind(&ts)
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;
        Ok(DeleteResult {
            deleted_instances,
            deleted_series,
            deleted_studies,
            study_uids: vec![study_uid],
            series_uids,
            sop_uids,
            blobs_enqueued: tombstones.len() as u64,
        })
    }

    /// Return up to `limit` tombstones from `deleted_blobs` whose `deleted_at`
    /// is at or before `cutoff_iso`, oldest first.
    pub async fn claim_reclaimable_blobs(
        &self,
        cutoff_iso: &str,
        limit: i64,
    ) -> Result<Vec<ReclaimableBlob>, sqlx::Error> {
        if limit <= 0 {
            return Ok(Vec::new());
        }
        match &self.pool {
            DbPool::Sqlite(pool) => {
                let rows = sqlx::query(
                    "SELECT blob_sha256, kind, deleted_at
                     FROM deleted_blobs
                     WHERE deleted_at <= ?1
                     ORDER BY deleted_at ASC, blob_sha256 ASC, kind ASC
                     LIMIT ?2",
                )
                .bind(cutoff_iso)
                .bind(limit)
                .fetch_all(pool)
                .await?;
                rows.iter()
                    .map(|r| {
                        Ok(ReclaimableBlob {
                            hash: parse_hash(r.try_get(0)?)?,
                            kind: parse_kind(r.try_get(1)?)?,
                            deleted_at: r.try_get(2)?,
                        })
                    })
                    .collect()
            }
            DbPool::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT blob_sha256, kind, deleted_at
                     FROM deleted_blobs
                     WHERE deleted_at <= $1
                     ORDER BY deleted_at ASC, blob_sha256 ASC, kind ASC
                     LIMIT $2",
                )
                .bind(cutoff_iso)
                .bind(limit)
                .fetch_all(pool)
                .await?;
                rows.iter()
                    .map(|r| {
                        Ok(ReclaimableBlob {
                            hash: parse_hash(r.try_get(0)?)?,
                            kind: parse_kind(r.try_get(1)?)?,
                            deleted_at: r.try_get(2)?,
                        })
                    })
                    .collect()
            }
        }
    }

    /// Delete processed tombstones from `deleted_blobs`. Returns how many rows
    /// were removed.
    pub async fn delete_tombstones(
        &self,
        blobs: &[(BlobHash, BlobKind)],
    ) -> Result<u64, sqlx::Error> {
        if blobs.is_empty() {
            return Ok(0);
        }
        match &self.pool {
            DbPool::Sqlite(pool) => {
                let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
                let mut removed = 0u64;
                for (hash, kind) in blobs {
                    removed += sqlx::query(
                        "DELETE FROM deleted_blobs WHERE blob_sha256 = ?1 AND kind = ?2",
                    )
                    .bind(hash.to_hex())
                    .bind(kind.ext())
                    .execute(&mut *tx)
                    .await?
                    .rows_affected();
                }
                tx.commit().await?;
                Ok(removed)
            }
            DbPool::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                let mut removed = 0u64;
                for (hash, kind) in blobs {
                    removed += sqlx::query(
                        "DELETE FROM deleted_blobs WHERE blob_sha256 = $1 AND kind = $2",
                    )
                    .bind(hash.to_hex())
                    .bind(kind.ext())
                    .execute(&mut *tx)
                    .await?
                    .rows_affected();
                }
                tx.commit().await?;
                Ok(removed)
            }
        }
    }

    /// Select up to `limit` studies eligible for retention eviction, ordered
    /// oldest (`updated_at` ascending) first.
    ///
    /// - `max_age_cutoff_iso`: studies with `updated_at <= max_age_cutoff_iso`
    ///   are selected for TTL eviction.
    /// - `max_storage_bytes`: when current indexed DICOM object bytes exceed
    ///   this watermark, the oldest studies are selected until projected
    ///   remaining bytes fall at or below `max_storage_bytes`.
    pub async fn find_studies_for_retention(
        &self,
        max_age_cutoff_iso: Option<&str>,
        max_storage_bytes: Option<u64>,
        limit: i64,
    ) -> Result<Vec<RetentionCandidate>, sqlx::Error> {
        if limit <= 0 || (max_age_cutoff_iso.is_none() && max_storage_bytes.is_none()) {
            return Ok(Vec::new());
        }
        let max_count = usize::try_from(limit).unwrap_or(0);

        // Fast path when only TTL is configured: push the filter and LIMIT to SQL.
        if let (Some(cutoff), None) = (max_age_cutoff_iso, max_storage_bytes) {
            return match &self.pool {
                DbPool::Sqlite(pool) => {
                    let rows = sqlx::query(
                        "SELECT st.study_instance_uid,
                                st.updated_at,
                                COALESCE((SELECT SUM(i.size_bytes) FROM instances i
                                          JOIN series s ON s.id = i.series_fk
                                          WHERE s.study_fk = st.id), 0)
                         FROM studies st
                         WHERE st.updated_at <= ?1
                         ORDER BY st.updated_at ASC, st.id ASC
                         LIMIT ?2",
                    )
                    .bind(cutoff)
                    .bind(limit)
                    .fetch_all(pool)
                    .await?;
                    rows.iter()
                        .map(|r| {
                            Ok(RetentionCandidate {
                                study_instance_uid: r.try_get(0)?,
                                updated_at: r.try_get(1)?,
                                size_bytes: to_u64(r.try_get(2)?, "size_bytes")?,
                            })
                        })
                        .collect()
                }
                DbPool::Postgres(pool) => {
                    let rows = sqlx::query(
                        "SELECT st.study_instance_uid,
                                st.updated_at,
                                COALESCE((SELECT SUM(i.size_bytes) FROM instances i
                                          JOIN series s ON s.id = i.series_fk
                                          WHERE s.study_fk = st.id), 0)::BIGINT
                         FROM studies st
                         WHERE st.updated_at <= $1
                         ORDER BY st.updated_at ASC, st.id ASC
                         LIMIT $2",
                    )
                    .bind(cutoff)
                    .bind(limit)
                    .fetch_all(pool)
                    .await?;
                    rows.iter()
                        .map(|r| {
                            Ok(RetentionCandidate {
                                study_instance_uid: r.try_get(0)?,
                                updated_at: r.try_get(1)?,
                                size_bytes: to_u64(r.try_get(2)?, "size_bytes")?,
                            })
                        })
                        .collect()
                }
            };
        }

        // Combined TTL + LRU high-watermark path.
        let cap = max_storage_bytes.expect("checked above");
        let counts = self.storage_counts().await?;
        let mut remaining_bytes = u64::try_from(counts.objects_bytes).unwrap_or(0);

        let all: Vec<RetentionCandidate> = match &self.pool {
            DbPool::Sqlite(pool) => {
                let rows = sqlx::query(
                    "SELECT st.study_instance_uid,
                            st.updated_at,
                            COALESCE((SELECT SUM(i.size_bytes) FROM instances i
                                      JOIN series s ON s.id = i.series_fk
                                      WHERE s.study_fk = st.id), 0)
                     FROM studies st
                     ORDER BY st.updated_at ASC, st.id ASC",
                )
                .fetch_all(pool)
                .await?;
                rows.iter()
                    .map(|r| {
                        Ok(RetentionCandidate {
                            study_instance_uid: r.try_get(0)?,
                            updated_at: r.try_get(1)?,
                            size_bytes: to_u64(r.try_get(2)?, "size_bytes")?,
                        })
                    })
                    .collect::<Result<Vec<_>, sqlx::Error>>()?
            }
            DbPool::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT st.study_instance_uid,
                            st.updated_at,
                            COALESCE((SELECT SUM(i.size_bytes) FROM instances i
                                      JOIN series s ON s.id = i.series_fk
                                      WHERE s.study_fk = st.id), 0)::BIGINT
                     FROM studies st
                     ORDER BY st.updated_at ASC, st.id ASC",
                )
                .fetch_all(pool)
                .await?;
                rows.iter()
                    .map(|r| {
                        Ok(RetentionCandidate {
                            study_instance_uid: r.try_get(0)?,
                            updated_at: r.try_get(1)?,
                            size_bytes: to_u64(r.try_get(2)?, "size_bytes")?,
                        })
                    })
                    .collect::<Result<Vec<_>, sqlx::Error>>()?
            }
        };

        let mut selected = Vec::new();
        for cand in all {
            if selected.len() >= max_count {
                break;
            }
            let expired = max_age_cutoff_iso.is_some_and(|c| cand.updated_at.as_str() <= c);
            let over_cap = remaining_bytes > cap;
            if !expired && !over_cap {
                break;
            }
            remaining_bytes = remaining_bytes.saturating_sub(cand.size_bytes);
            selected.push(cand);
        }
        Ok(selected)
    }
}

impl Ingestor {
    /// Delete a study, bump `content_version`, emit a [`DeletedEvent`], and
    /// notify PostgreSQL peers when running on Postgres.
    pub async fn delete_study(&self, study_uid: &str) -> Result<DeleteResult, IngestError> {
        let res = self.shared.index.delete_study(study_uid).await?;
        if !res.is_empty() {
            self.finish_delete(
                DeleteScope::Study,
                Some(study_uid.to_owned()),
                None,
                None,
                &res,
            )
            .await;
        }
        Ok(res)
    }

    /// Delete a series, bump `content_version`, emit a [`DeletedEvent`], and
    /// notify PostgreSQL peers when running on Postgres.
    pub async fn delete_series(&self, series_uid: &str) -> Result<DeleteResult, IngestError> {
        let res = self.shared.index.delete_series(series_uid).await?;
        if !res.is_empty() {
            let study_uid = res.study_uids.first().cloned();
            self.finish_delete(
                DeleteScope::Series,
                study_uid,
                Some(series_uid.to_owned()),
                None,
                &res,
            )
            .await;
        }
        Ok(res)
    }

    /// Delete a single instance, bump `content_version`, emit a
    /// [`DeletedEvent`], and notify PostgreSQL peers when running on Postgres.
    pub async fn delete_instance(&self, sop_uid: &str) -> Result<DeleteResult, IngestError> {
        let _guard = self.shared.lock_for(sop_uid).lock().await;
        let res = self.shared.index.delete_instance(sop_uid).await?;
        if !res.is_empty() {
            let study_uid = res.study_uids.first().cloned();
            let series_uid = res.series_uids.first().cloned();
            self.finish_delete(
                DeleteScope::Instance,
                study_uid,
                series_uid,
                Some(sop_uid.to_owned()),
                &res,
            )
            .await;
        }
        Ok(res)
    }

    /// Delete a DICOMweb [`Scope`] with parent UID validation, bumping
    /// `content_version`, emitting [`DeletedEvent`], and notifying PostgreSQL
    /// peers when running on Postgres.
    pub async fn delete_scope(&self, scope: &Scope) -> Result<DeleteResult, IngestError> {
        let res = match scope {
            Scope::Instance(_, _, sop) => {
                let _guard = self.shared.lock_for(sop).lock().await;
                self.shared.index.delete_scope(scope).await?
            }
            _ => self.shared.index.delete_scope(scope).await?,
        };
        if !res.is_empty() {
            let (del_scope, study_uid, series_uid, sop_uid) = match scope {
                Scope::Study(st) => (DeleteScope::Study, Some(st.clone()), None, None),
                Scope::Series(st, se) => (
                    DeleteScope::Series,
                    Some(st.clone()),
                    Some(se.clone()),
                    None,
                ),
                Scope::Instance(st, se, sop) => (
                    DeleteScope::Instance,
                    Some(st.clone()),
                    Some(se.clone()),
                    Some(sop.clone()),
                ),
            };
            self.finish_delete(del_scope, study_uid, series_uid, sop_uid, &res)
                .await;
        }
        Ok(res)
    }

    async fn finish_delete(
        &self,
        scope: DeleteScope,
        study_uid: Option<String>,
        series_uid: Option<String>,
        sop_uid: Option<String>,
        res: &DeleteResult,
    ) {
        self.bump_content_version();
        let event = DeletedEvent {
            scope,
            study_uid: study_uid.clone(),
            series_uid: series_uid.clone(),
            sop_uid: sop_uid.clone(),
            deleted_instances: res.deleted_instances,
            deleted_series: res.deleted_series,
            deleted_studies: res.deleted_studies,
            study_uids: res.study_uids.clone(),
            series_uids: res.series_uids.clone(),
            sop_uids: res.sop_uids.clone(),
        };
        let _ = self.shared.deleted_events.send(event);

        if self.shared.index.is_postgres() {
            let kind = match scope {
                DeleteScope::Study => "study_deleted",
                DeleteScope::Series => "series_deleted",
                DeleteScope::Instance => "instance_deleted",
            };
            let payload = serde_json::json!({
                "kind": kind,
                "origin": &self.shared.replica_id,
                "study_uid": study_uid,
                "series_uid": series_uid,
                "sop_uid": sop_uid,
                "study_uids": &res.study_uids,
                "series_uids": &res.series_uids,
                "sop_uids": &res.sop_uids,
            });
            if let Err(e) = self
                .shared
                .index
                .notify_event(PG_EVENTS_CHANNEL, &payload.to_string())
                .await
            {
                warn!(
                    kind,
                    error = %e,
                    "failed to emit deletion pg_notify"
                );
            }
        }
    }

    /// Find up to `limit` studies eligible for retention eviction using a
    /// `std::time::Duration` TTL age and/or storage high-watermark in bytes.
    pub async fn find_studies_for_retention(
        &self,
        max_study_age: Option<Duration>,
        max_storage_bytes: Option<u64>,
        limit: i64,
    ) -> Result<Vec<RetentionCandidate>, IngestError> {
        let cutoff = match max_study_age {
            Some(age) => {
                let dur = ChronoDuration::from_std(age).map_err(|e| {
                    IngestError::Storage(io::Error::new(io::ErrorKind::InvalidInput, e))
                })?;
                Some((Utc::now() - dur).to_rfc3339_opts(SecondsFormat::Millis, true))
            }
            None => None,
        };
        Ok(self
            .shared
            .index
            .find_studies_for_retention(cutoff.as_deref(), max_storage_bytes, limit)
            .await?)
    }

    /// Garbage-collect up to `limit` blob tombstones older than `grace_period`.
    ///
    /// Double-checks `!index.blob_in_use(&hash)` immediately before deleting
    /// each blob from [`BlobStore`](crate::BlobStore) so deduplicated blobs and
    /// concurrent multi-writer ingests are never deleted while still referenced.
    pub async fn gc_deleted_blobs(
        &self,
        grace_period: Duration,
        limit: i64,
    ) -> Result<GcReport, IngestError> {
        let grace = ChronoDuration::from_std(grace_period)
            .map_err(|e| IngestError::Storage(io::Error::new(io::ErrorKind::InvalidInput, e)))?;
        let cutoff = (Utc::now() - grace).to_rfc3339_opts(SecondsFormat::Millis, true);
        let candidates = self
            .shared
            .index
            .claim_reclaimable_blobs(&cutoff, limit)
            .await?;

        let mut report = GcReport {
            examined: candidates.len(),
            ..GcReport::default()
        };
        let mut to_remove = Vec::with_capacity(candidates.len());

        for cand in candidates {
            if self.shared.index.blob_in_use(&cand.hash).await? {
                report.still_in_use += 1;
                to_remove.push((cand.hash, cand.kind));
                continue;
            }
            match self.shared.blobs.delete(&cand.hash, cand.kind).await {
                Ok(()) => {
                    report.blobs_deleted += 1;
                    to_remove.push((cand.hash, cand.kind));
                }
                Err(e) => {
                    warn!(
                        blob = %cand.hash.to_hex(),
                        kind = cand.kind.ext(),
                        error = %e,
                        "failed to delete reclaimed blob; keeping tombstone for retry"
                    );
                }
            }
        }

        if !to_remove.is_empty() {
            let removed = self.shared.index.delete_tombstones(&to_remove).await?;
            report.tombstones_removed = removed as usize;
            if report.blobs_deleted > 0 {
                info!(
                    blobs_deleted = report.blobs_deleted,
                    still_in_use = report.still_in_use,
                    tombstones_removed = report.tombstones_removed,
                    "reclaimed deleted blobs"
                );
            }
        }
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use crate::{
        BlobKind, CopyState, DeleteScope, DuplicatePolicy, Expectations, IngestSource, Ingestor,
        NiftiMeta, Scope, StorageConfig,
    };

    async fn open_store(dir: &std::path::Path) -> Arc<Ingestor> {
        Ingestor::open(StorageConfig {
            root: dir.join("store"),
            max_instance_bytes: 1 << 30,
            on_duplicate: DuplicatePolicy::Keep,
            ..StorageConfig::default()
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn delete_instance_series_and_study_prunes_parents_and_enqueues_tombstones() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        crate::phantom::write_phantom(&src, 3, 16).unwrap();

        let ing = open_store(dir.path()).await;
        let mut stored = Vec::new();
        for i in 1..=3 {
            stored.push(
                ing.import_file(&src.join(format!("IM{i:05}.dcm")))
                    .await
                    .unwrap(),
            );
        }
        let study_uid = stored[0].study_instance_uid.clone();
        let series_uid = stored[0].series_instance_uid.clone();

        // Also link a NIfTI volume to the study to confirm study deletion unlinks it cleanly.
        let upload_id = ing
            .index()
            .create_upload("import", "test.nii", None)
            .await
            .unwrap();
        let mut temp = ing.create_temp().unwrap();
        temp.write_chunk(b"nifti-bytes").await.unwrap();
        let spooled = temp.finish().await.unwrap();
        let nifti = ing
            .ingest_nifti(
                spooled,
                NiftiMeta {
                    version: 1,
                    dims: vec![4, 4, 4],
                    pixdim: vec![1.0, 1.0, 1.0],
                    datatype: 4,
                    descrip: String::new(),
                    compressed: false,
                    original_name: "vol.nii".into(),
                },
                upload_id,
            )
            .await
            .unwrap();
        let (patient_fk, study_fk) = ing
            .index()
            .instance_links(&stored[0].sop_instance_uid)
            .await
            .unwrap()
            .unwrap();
        ing.index()
            .link_nifti(nifti.id, Some(patient_fk), Some(study_fk))
            .await
            .unwrap();

        let mut deleted_rx = ing.subscribe_deleted();
        let v0 = ing.content_version();

        // Delete one instance: parent series and study must remain.
        let r1 = ing
            .delete_instance(&stored[0].sop_instance_uid)
            .await
            .unwrap();
        assert_eq!(r1.deleted_instances, 1);
        assert_eq!(r1.deleted_series, 0);
        assert_eq!(r1.deleted_studies, 0);
        assert_eq!(r1.blobs_enqueued, 1);
        assert!(ing.content_version() > v0);
        let ev1 = deleted_rx.try_recv().unwrap();
        assert_eq!(ev1.scope, DeleteScope::Instance);
        assert_eq!(
            ev1.sop_uid.as_deref(),
            Some(stored[0].sop_instance_uid.as_str())
        );

        // Blob still exists on disk until GC runs.
        assert!(
            ing.blobs()
                .path_of(&stored[0].blob, BlobKind::Dicom)
                .is_file()
        );
        // Deleting again returns empty result.
        let dup = ing
            .delete_instance(&stored[0].sop_instance_uid)
            .await
            .unwrap();
        assert!(dup.is_empty());

        // Mismatched study UID in Scope::Series deletes nothing.
        let wrong_scope = ing
            .delete_scope(&Scope::Series("1.2.3.wrong".into(), series_uid.clone()))
            .await
            .unwrap();
        assert!(wrong_scope.is_empty());

        // Delete remaining series: prunes series and study, unlinks nifti_volumes.
        let r2 = ing.delete_series(&series_uid).await.unwrap();
        assert_eq!(r2.deleted_instances, 2);
        assert_eq!(r2.deleted_series, 1);
        assert_eq!(r2.deleted_studies, 1);
        assert_eq!(r2.blobs_enqueued, 2);
        let ev2 = deleted_rx.try_recv().unwrap();
        assert_eq!(ev2.scope, DeleteScope::Series);

        assert!(
            ing.index()
                .study_status(&study_uid)
                .await
                .unwrap()
                .is_none()
        );
        let nifti_row = ing.index().nifti_volume(nifti.id).await.unwrap().unwrap();
        assert_eq!(nifti_row.study_fk, None);

        // Grace period prevents premature GC.
        let early_gc = ing
            .gc_deleted_blobs(Duration::from_secs(3600), 100)
            .await
            .unwrap();
        assert_eq!(early_gc.examined, 0);
        assert_eq!(early_gc.blobs_deleted, 0);

        // Zero grace period reclaims all 3 blobs.
        let gc = ing.gc_deleted_blobs(Duration::ZERO, 100).await.unwrap();
        assert_eq!(gc.examined, 3);
        assert_eq!(gc.blobs_deleted, 3);
        assert_eq!(gc.still_in_use, 0);
        assert_eq!(gc.tombstones_removed, 3);
        for s in &stored {
            assert!(!ing.blobs().path_of(&s.blob, BlobKind::Dicom).exists());
        }
    }

    #[tokio::test]
    async fn gc_skips_blob_still_in_use_after_reingest_and_cleans_derived_htj2k() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        crate::phantom::write_phantom(&src, 1, 16).unwrap();
        let path = src.join("IM00001.dcm");

        let ing = open_store(dir.path()).await;
        let stored = ing.import_file(&path).await.unwrap();

        // Create a derived HTJ2K copy so its tombstone is also tracked.
        let copied = ing.copy_batch(10, 1, || false).await.unwrap();
        assert_eq!(copied, 1);
        let inst = ing
            .index()
            .find_instances(&Scope::Study(stored.study_instance_uid.clone()))
            .await
            .unwrap()
            .pop()
            .unwrap();
        let CopyState::Ready {
            blob: htj2k_blob, ..
        } = ing
            .index()
            .copy_for(inst.id, &inst.blob)
            .await
            .unwrap()
            .unwrap()
        else {
            panic!("expected ready HTJ2K copy");
        };
        assert!(ing.blobs().path_of(&htj2k_blob, BlobKind::Htj2k).is_file());
        assert!(ing.index().blob_in_use(&htj2k_blob).await.unwrap());

        // Delete study -> both DICOM and HTJ2K tombstones are enqueued.
        let del = ing.delete_study(&stored.study_instance_uid).await.unwrap();
        assert_eq!(del.deleted_studies, 1);
        assert_eq!(del.blobs_enqueued, 2);

        // Re-ingest the exact same DICOM bytes before GC runs!
        let bytes = std::fs::read(&path).unwrap();
        let mut temp = ing.create_temp().unwrap();
        temp.write_chunk(&bytes).await.unwrap();
        let spooled = temp.finish().await.unwrap();
        let re = ing
            .ingest(
                spooled,
                IngestSource::Http { remote: None },
                Expectations::default(),
            )
            .await
            .unwrap();
        assert_eq!(re.blob, stored.blob);

        // GC must skip the re-ingested DICOM blob (still_in_use = 1) but delete
        // the unreferenced HTJ2K blob (blobs_deleted = 1).
        let gc = ing.gc_deleted_blobs(Duration::ZERO, 100).await.unwrap();
        assert_eq!(gc.examined, 2);
        assert_eq!(gc.still_in_use, 1);
        assert_eq!(gc.blobs_deleted, 1);
        assert_eq!(gc.tombstones_removed, 2);
        assert!(ing.blobs().path_of(&stored.blob, BlobKind::Dicom).is_file());
        assert!(!ing.blobs().path_of(&htj2k_blob, BlobKind::Htj2k).exists());
    }

    #[tokio::test]
    async fn find_studies_for_retention_supports_ttl_and_lru_watermark() {
        let dir = tempfile::tempdir().unwrap();
        let ing = open_store(dir.path()).await;

        // Create 3 distinct studies using phantom files patched with distinct UIDs.
        for n in 1..=3u32 {
            let sdir = dir.path().join(format!("s{n}"));
            crate::phantom::write_phantom(&sdir, 1, 16).unwrap();
            let p = sdir.join("IM00001.dcm");
            let mut obj = dicom_object::open_file(&p).unwrap();
            let study = format!("2.25.999900{n}");
            let series = format!("{study}.1");
            let sop = format!("{series}.1");
            obj.put(dicom_core::DataElement::new(
                dicom_dictionary_std::tags::STUDY_INSTANCE_UID,
                dicom_core::VR::UI,
                dicom_core::PrimitiveValue::from(study.as_str()),
            ));
            obj.put(dicom_core::DataElement::new(
                dicom_dictionary_std::tags::SERIES_INSTANCE_UID,
                dicom_core::VR::UI,
                dicom_core::PrimitiveValue::from(series.as_str()),
            ));
            obj.put(dicom_core::DataElement::new(
                dicom_dictionary_std::tags::SOP_INSTANCE_UID,
                dicom_core::VR::UI,
                dicom_core::PrimitiveValue::from(sop.as_str()),
            ));
            // Give each instance distinct bytes so objects_bytes counts all 3.
            obj.put(dicom_core::DataElement::new(
                dicom_dictionary_std::tags::STUDY_DESCRIPTION,
                dicom_core::VR::LO,
                dicom_core::PrimitiveValue::from(format!("Study {n}")),
            ));
            obj.write_to_file(&p).unwrap();
            ing.import_file(&p).await.unwrap();
        }

        // Backdate studies to deterministic timestamps.
        let pool = ing.index().sqlite_pool();
        for (n, ts) in [
            (1, "2025-01-01T00:00:00.000Z"),
            (2, "2026-01-01T00:00:00.000Z"),
            (3, "2026-06-01T00:00:00.000Z"),
        ] {
            sqlx::query("UPDATE studies SET updated_at = ?1 WHERE study_instance_uid = ?2")
                .bind(ts)
                .bind(format!("2.25.999900{n}"))
                .execute(pool)
                .await
                .unwrap();
        }

        // TTL only: only study 1 is <= 2025-06-01.
        let ttl = ing
            .index()
            .find_studies_for_retention(Some("2025-06-01T00:00:00.000Z"), None, 10)
            .await
            .unwrap();
        assert_eq!(ttl.len(), 1);
        assert_eq!(ttl[0].study_instance_uid, "2.25.9999001");

        // LRU high-watermark only: keep only ~1 study worth of bytes -> evict oldest 2.
        let counts = ing.index().storage_counts().await.unwrap();
        let one_study_bytes = (counts.objects_bytes as u64) / 3 + 1;
        let lru = ing
            .index()
            .find_studies_for_retention(None, Some(one_study_bytes), 10)
            .await
            .unwrap();
        assert_eq!(lru.len(), 2);
        assert_eq!(lru[0].study_instance_uid, "2.25.9999001");
        assert_eq!(lru[1].study_instance_uid, "2.25.9999002");

        // Combined TTL + LRU: cutoff catches study 1, watermark catches study 2.
        let both = ing
            .index()
            .find_studies_for_retention(Some("2025-06-01T00:00:00.000Z"), Some(one_study_bytes), 10)
            .await
            .unwrap();
        assert_eq!(both.len(), 2);
        assert_eq!(both[0].study_instance_uid, "2.25.9999001");
        assert_eq!(both[1].study_instance_uid, "2.25.9999002");
    }
}
