//! `[storage]` configuration.

use std::fmt;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::DuplicatePolicy;

/// Crash-safety vs write-throughput durability mode for `[storage].durability`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StorageDurability {
    /// Per-blob `fsync`, ancestor directory `fsync`, and SQLite `SYNCHRONOUS=FULL`
    /// (default; survives abrupt power loss without losing acknowledged writes).
    #[default]
    Strict,
    /// SQLite WAL `SYNCHRONOUS=NORMAL` without per-blob `fsync` (survives
    /// process crashes with significantly higher STOW-RS/import throughput).
    Relaxed,
}

/// Backing blob storage provider for `[storage].backend`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StorageBackend {
    /// Local filesystem blob store under `[storage].root`.
    #[default]
    Filesystem,
    /// Amazon S3 or S3-compatible object store.
    S3,
    /// Google Cloud Storage.
    Gcs,
    /// Azure Blob Storage.
    Azure,
    /// Ephemeral in-memory object store (for testing).
    Memory,
}

/// Configuration for cloud or in-memory object storage (`[storage.object_store]`).
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ObjectStoreConfig {
    /// Bucket or container name (required for `s3`, `gcs`, and `azure`).
    pub bucket: String,
    /// Optional key prefix prepended to all object keys.
    pub prefix: String,
    /// Cloud region (for S3-compatible stores).
    pub region: Option<String>,
    /// Custom endpoint URL (for S3-compatible stores or emulators).
    pub endpoint: Option<String>,
    /// Allow plain `http://` endpoints instead of `https://`.
    pub allow_http: bool,
    /// Use path-style addressing (`endpoint/bucket/key`) instead of virtual-hosted style.
    pub path_style: bool,
    /// Storage account name (for Azure Blob Storage).
    pub account: Option<String>,
    /// Access key ID or account key name.
    pub access_key_id: Option<String>,
    /// Secret access key or account key.
    pub secret_access_key: Option<String>,
    /// Temporary session token.
    pub session_token: Option<String>,
    /// Path to a service-account JSON file (for GCS).
    pub service_account_path: Option<PathBuf>,
}

impl fmt::Debug for ObjectStoreConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectStoreConfig")
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .field("region", &self.region)
            .field("endpoint", &self.endpoint)
            .field("allow_http", &self.allow_http)
            .field("path_style", &self.path_style)
            .field("account", &self.account)
            .field(
                "access_key_id",
                &self.access_key_id.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "secret_access_key",
                &self.secret_access_key.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "<redacted>"),
            )
            .field("service_account_path", &self.service_account_path)
            .finish()
    }
}

/// Local tiered disk cache settings (`[storage.cache]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TieredCacheConfig {
    /// Whether the local tiered disk cache is enabled.
    pub enabled: bool,
    /// Cache directory; `None` defaults to `<storage.root>/cache`.
    pub dir: Option<PathBuf>,
    /// Maximum cached bytes on disk (10 GiB by default; `0` disables caching).
    pub max_bytes: u64,
}

impl Default for TieredCacheConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            dir: None,
            max_bytes: 10_737_418_240,
        }
    }
}

/// Index database backend provider for `[storage.index].backend`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum IndexBackend {
    /// Embedded SQLite index under `<storage.root>/index.sqlite`.
    #[default]
    Sqlite,
    /// Shared PostgreSQL index for multi-writer deployments.
    Postgres,
}

/// Index database settings (`[storage.index]`).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct IndexConfig {
    /// Index database backend (`sqlite` or `postgres`).
    pub backend: IndexBackend,
    /// PostgreSQL connection URL (falls back to `SLICESTREAM_DATABASE_URL`).
    pub url: Option<String>,
    /// Maximum number of pooled PostgreSQL connections.
    pub max_connections: u32,
    /// Minimum number of idle pooled PostgreSQL connections.
    pub min_connections: u32,
    /// Connection acquire timeout, in seconds.
    pub acquire_timeout_secs: u64,
    /// Allow pairing a PostgreSQL index with the local `filesystem` blob backend.
    pub allow_local_blobs: bool,
}

impl Default for IndexConfig {
    fn default() -> Self {
        Self {
            backend: IndexBackend::Sqlite,
            url: None,
            max_connections: 16,
            min_connections: 2,
            acquire_timeout_secs: 10,
            allow_local_blobs: false,
        }
    }
}

impl fmt::Debug for IndexConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IndexConfig")
            .field("backend", &self.backend)
            .field("url", &self.url.as_ref().map(|_| "<redacted>"))
            .field("max_connections", &self.max_connections)
            .field("min_connections", &self.min_connections)
            .field("acquire_timeout_secs", &self.acquire_timeout_secs)
            .field("allow_local_blobs", &self.allow_local_blobs)
            .finish()
    }
}

impl IndexConfig {
    /// Resolve the PostgreSQL connection URL from `url`, falling back to the
    /// `SLICESTREAM_DATABASE_URL` environment variable.
    pub fn resolved_url(&self) -> Option<String> {
        self.resolved_url_with(|key| std::env::var(key).ok())
    }

    fn resolved_url_with(&self, env_lookup: impl FnOnce(&str) -> Option<String>) -> Option<String> {
        if let Some(url) = self.url.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            return Some(url.to_string());
        }
        env_lookup("SLICESTREAM_DATABASE_URL")
            .map(|v| v.trim().to_string())
            .filter(|s| !s.is_empty())
    }
}

/// Storage settings. Every field has a default, so `[storage]` may be empty.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StorageConfig {
    /// Holds `tmp/`, `objects/` and `index.sqlite`.
    pub root: PathBuf,
    /// Largest accepted instance, in bytes (spooling aborts beyond this).
    pub max_instance_bytes: u64,
    /// What to do when a SOP Instance UID arrives again with different bytes.
    pub on_duplicate: DuplicatePolicy,
    /// Durability posture (`strict` default, or `relaxed` for higher ingest throughput).
    pub durability: StorageDurability,
    /// Blob storage backend provider.
    pub backend: StorageBackend,
    /// Object store settings used when `backend` is `s3`, `gcs`, `azure`, or `memory`.
    pub object_store: ObjectStoreConfig,
    /// Local tiered disk cache settings for remote backends.
    pub cache: TieredCacheConfig,
    /// Index database settings (`[storage.index]`).
    pub index: IndexConfig,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            root: PathBuf::from("storage"),
            max_instance_bytes: 2_147_483_648,
            on_duplicate: DuplicatePolicy::Keep,
            durability: StorageDurability::Strict,
            backend: StorageBackend::default(),
            object_store: ObjectStoreConfig::default(),
            cache: TieredCacheConfig::default(),
            index: IndexConfig::default(),
        }
    }
}

impl StorageConfig {
    /// Whether this configuration supports multiple concurrent server replicas
    /// (shared PostgreSQL index paired with a non-filesystem blob store).
    pub fn is_multi_writer(&self) -> bool {
        self.index.backend == IndexBackend::Postgres && self.backend != StorageBackend::Filesystem
    }

    /// Validate storage settings that parse cleanly but are invalid together.
    pub fn validate(&self) -> Result<(), String> {
        match self.backend {
            StorageBackend::S3 | StorageBackend::Gcs | StorageBackend::Azure => {
                if self.object_store.bucket.trim().is_empty() {
                    return Err(format!(
                        "[storage.object_store] bucket must not be empty when backend is {:?}",
                        self.backend
                    ));
                }
            }
            StorageBackend::Filesystem | StorageBackend::Memory => {}
        }

        if let Some(ep) = &self.object_store.endpoint {
            let trimmed = ep.trim_start();
            if trimmed
                .get(..7)
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case("http://"))
                && !self.object_store.allow_http
            {
                return Err(format!(
                    "[storage.object_store] endpoint {ep:?} uses http://; set allow_http = true or use https://"
                ));
            }
        }

        if self.index.backend == IndexBackend::Postgres {
            if self.index.resolved_url().is_none() {
                return Err(
                    "[storage.index] url (or SLICESTREAM_DATABASE_URL) must be set when backend is postgres"
                        .to_string(),
                );
            }
            if self.index.max_connections < 1 {
                return Err(
                    "[storage.index] max_connections must be at least 1 when backend is postgres"
                        .to_string(),
                );
            }
            if self.index.min_connections > self.index.max_connections {
                return Err(format!(
                    "[storage.index] min_connections ({}) must not exceed max_connections ({})",
                    self.index.min_connections, self.index.max_connections
                ));
            }
            if self.index.acquire_timeout_secs < 1 {
                return Err(
                    "[storage.index] acquire_timeout_secs must be at least 1 when backend is postgres"
                        .to_string(),
                );
            }
            if self.backend == StorageBackend::Filesystem && !self.index.allow_local_blobs {
                return Err(
                    "[storage.index] postgres backend with local filesystem blobs requires allow_local_blobs = true"
                        .to_string(),
                );
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_deserialize_from_empty_object() {
        let cfg: StorageConfig = serde_json::from_str("{}").unwrap();
        assert_eq!(cfg.root, PathBuf::from("storage"));
        assert_eq!(cfg.max_instance_bytes, 2_147_483_648);
        assert_eq!(cfg.on_duplicate, DuplicatePolicy::Keep);
        assert_eq!(cfg.backend, StorageBackend::Filesystem);
        assert_eq!(cfg.object_store, ObjectStoreConfig::default());
        assert!(cfg.cache.enabled);
        assert_eq!(cfg.cache.dir, None);
        assert_eq!(cfg.cache.max_bytes, 10_737_418_240);
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn backend_variants_roundtrip() {
        let cases = [
            (r#""filesystem""#, StorageBackend::Filesystem),
            (r#""s3""#, StorageBackend::S3),
            (r#""gcs""#, StorageBackend::Gcs),
            (r#""azure""#, StorageBackend::Azure),
            (r#""memory""#, StorageBackend::Memory),
        ];
        for (json, expected) in cases {
            let parsed: StorageBackend = serde_json::from_str(json).unwrap();
            assert_eq!(parsed, expected);
            let encoded = serde_json::to_string(&parsed).unwrap();
            assert_eq!(encoded, json);
        }
    }

    #[test]
    fn object_store_debug_redacts_secrets() {
        let cfg = ObjectStoreConfig {
            bucket: "my-bucket".to_string(),
            prefix: "dicom/".to_string(),
            region: Some("us-east-1".to_string()),
            endpoint: Some("https://s3.example.org".to_string()),
            allow_http: false,
            path_style: true,
            account: Some("acct".to_string()),
            access_key_id: Some("AKIA_SECRET_KEY_ID".to_string()),
            secret_access_key: Some("SUPER_SECRET_ACCESS_KEY".to_string()),
            session_token: Some("SUPER_SECRET_SESSION_TOKEN".to_string()),
            service_account_path: Some(PathBuf::from("/etc/gcp/sa.json")),
        };
        let rendered = format!("{cfg:?}");
        assert!(rendered.contains("my-bucket"));
        assert!(rendered.contains("us-east-1"));
        assert!(rendered.contains("<redacted>"));
        assert!(!rendered.contains("AKIA_SECRET_KEY_ID"));
        assert!(!rendered.contains("SUPER_SECRET_ACCESS_KEY"));
        assert!(!rendered.contains("SUPER_SECRET_SESSION_TOKEN"));

        let empty = ObjectStoreConfig::default();
        let rendered_empty = format!("{empty:?}");
        assert!(!rendered_empty.contains("<redacted>"));
    }

    #[test]
    fn unknown_fields_are_rejected() {
        let err = serde_json::from_str::<StorageConfig>(r#"{"unknown_key": 1}"#).unwrap_err();
        assert!(err.to_string().contains("unknown field"));

        let err =
            serde_json::from_str::<ObjectStoreConfig>(r#"{"bogus_option": true}"#).unwrap_err();
        assert!(err.to_string().contains("unknown field"));

        let err = serde_json::from_str::<TieredCacheConfig>(r#"{"max_entries": 10}"#).unwrap_err();
        assert!(err.to_string().contains("unknown field"));
    }

    #[test]
    fn validate_checks_bucket_for_cloud_backends() {
        for backend in [StorageBackend::Filesystem, StorageBackend::Memory] {
            let cfg = StorageConfig {
                backend,
                ..StorageConfig::default()
            };
            assert!(cfg.validate().is_ok());
        }

        for backend in [
            StorageBackend::S3,
            StorageBackend::Gcs,
            StorageBackend::Azure,
        ] {
            let empty_bucket = StorageConfig {
                backend,
                ..StorageConfig::default()
            };
            let err = empty_bucket.validate().unwrap_err();
            assert!(err.contains("bucket"));

            let whitespace_bucket = StorageConfig {
                backend,
                object_store: ObjectStoreConfig {
                    bucket: "   ".to_string(),
                    ..ObjectStoreConfig::default()
                },
                ..StorageConfig::default()
            };
            assert!(whitespace_bucket.validate().is_err());

            let valid = StorageConfig {
                backend,
                object_store: ObjectStoreConfig {
                    bucket: "medical-images".to_string(),
                    ..ObjectStoreConfig::default()
                },
                ..StorageConfig::default()
            };
            assert!(valid.validate().is_ok());
        }
    }

    #[test]
    fn validate_checks_http_endpoint_flag() {
        let disallowed = StorageConfig {
            backend: StorageBackend::S3,
            object_store: ObjectStoreConfig {
                bucket: "b".to_string(),
                endpoint: Some("http://127.0.0.1:9000".to_string()),
                allow_http: false,
                ..ObjectStoreConfig::default()
            },
            ..StorageConfig::default()
        };
        let err = disallowed.validate().unwrap_err();
        assert!(err.contains("allow_http"));
        assert!(err.contains("https://"));

        let disallowed_upper = StorageConfig {
            backend: StorageBackend::S3,
            object_store: ObjectStoreConfig {
                bucket: "b".to_string(),
                endpoint: Some("HTTP://minio.local:9000".to_string()),
                allow_http: false,
                ..ObjectStoreConfig::default()
            },
            ..StorageConfig::default()
        };
        assert!(disallowed_upper.validate().is_err());

        let allowed = StorageConfig {
            backend: StorageBackend::S3,
            object_store: ObjectStoreConfig {
                bucket: "b".to_string(),
                endpoint: Some("http://127.0.0.1:9000".to_string()),
                allow_http: true,
                ..ObjectStoreConfig::default()
            },
            ..StorageConfig::default()
        };
        assert!(allowed.validate().is_ok());

        let https = StorageConfig {
            backend: StorageBackend::S3,
            object_store: ObjectStoreConfig {
                bucket: "b".to_string(),
                endpoint: Some("https://s3.example.org".to_string()),
                allow_http: false,
                ..ObjectStoreConfig::default()
            },
            ..StorageConfig::default()
        };
        assert!(https.validate().is_ok());
    }

    #[test]
    fn index_config_defaults_and_roundtrip() {
        let cfg: IndexConfig = serde_json::from_str("{}").unwrap();
        assert_eq!(cfg.backend, IndexBackend::Sqlite);
        assert_eq!(cfg.url, None);
        assert_eq!(cfg.max_connections, 16);
        assert_eq!(cfg.min_connections, 2);
        assert_eq!(cfg.acquire_timeout_secs, 10);
        assert!(!cfg.allow_local_blobs);

        for (json, expected) in [
            (r#""sqlite""#, IndexBackend::Sqlite),
            (r#""postgres""#, IndexBackend::Postgres),
        ] {
            let parsed: IndexBackend = serde_json::from_str(json).unwrap();
            assert_eq!(parsed, expected);
            assert_eq!(serde_json::to_string(&parsed).unwrap(), json);
        }

        let err = serde_json::from_str::<IndexConfig>(r#"{"bogus": 1}"#).unwrap_err();
        assert!(err.to_string().contains("unknown field"));
    }

    #[test]
    fn index_config_debug_redacts_url() {
        let cfg = IndexConfig {
            backend: IndexBackend::Postgres,
            url: Some("postgres://admin:super_secret_pw@db.internal:5432/slicestream".into()),
            ..IndexConfig::default()
        };
        let rendered = format!("{cfg:?}");
        assert!(rendered.contains("Postgres"));
        assert!(rendered.contains("<redacted>"));
        assert!(!rendered.contains("super_secret_pw"));
        assert!(!rendered.contains("db.internal"));

        let empty = IndexConfig::default();
        let rendered_empty = format!("{empty:?}");
        assert!(!rendered_empty.contains("<redacted>"));
    }

    #[test]
    fn index_config_resolved_url_fallback() {
        let with_url = IndexConfig {
            url: Some("  postgres://direct/db  ".into()),
            ..IndexConfig::default()
        };
        assert_eq!(
            with_url
                .resolved_url_with(|_| Some("postgres://env/db".into()))
                .as_deref(),
            Some("postgres://direct/db")
        );

        let blank_url = IndexConfig {
            url: Some("   ".into()),
            ..IndexConfig::default()
        };
        assert_eq!(
            blank_url
                .resolved_url_with(|k| {
                    assert_eq!(k, "SLICESTREAM_DATABASE_URL");
                    Some("postgres://env/db".into())
                })
                .as_deref(),
            Some("postgres://env/db")
        );

        let missing = IndexConfig::default();
        assert_eq!(missing.resolved_url_with(|_| None), None);
        assert_eq!(missing.resolved_url_with(|_| Some("  ".into())), None);
    }

    #[test]
    fn is_multi_writer_depends_on_index_and_blob_backend() {
        let sqlite_fs = StorageConfig::default();
        assert!(!sqlite_fs.is_multi_writer());

        let sqlite_s3 = StorageConfig {
            backend: StorageBackend::S3,
            ..StorageConfig::default()
        };
        assert!(!sqlite_s3.is_multi_writer());

        let pg_fs = StorageConfig {
            backend: StorageBackend::Filesystem,
            index: IndexConfig {
                backend: IndexBackend::Postgres,
                allow_local_blobs: true,
                ..IndexConfig::default()
            },
            ..StorageConfig::default()
        };
        assert!(!pg_fs.is_multi_writer());

        for backend in [
            StorageBackend::S3,
            StorageBackend::Gcs,
            StorageBackend::Azure,
            StorageBackend::Memory,
        ] {
            let pg_remote = StorageConfig {
                backend,
                index: IndexConfig {
                    backend: IndexBackend::Postgres,
                    ..IndexConfig::default()
                },
                ..StorageConfig::default()
            };
            assert!(pg_remote.is_multi_writer());
        }
    }

    #[test]
    fn validate_checks_postgres_index_config() {
        let valid_pg_s3 = StorageConfig {
            backend: StorageBackend::S3,
            object_store: ObjectStoreConfig {
                bucket: "images".into(),
                ..ObjectStoreConfig::default()
            },
            index: IndexConfig {
                backend: IndexBackend::Postgres,
                url: Some("postgres://localhost/slicestream".into()),
                ..IndexConfig::default()
            },
            ..StorageConfig::default()
        };
        assert!(valid_pg_s3.validate().is_ok());

        if std::env::var_os("SLICESTREAM_DATABASE_URL").is_none() {
            let missing_url = StorageConfig {
                index: IndexConfig {
                    url: None,
                    ..valid_pg_s3.index.clone()
                },
                ..valid_pg_s3.clone()
            };
            assert!(
                missing_url
                    .validate()
                    .unwrap_err()
                    .contains("SLICESTREAM_DATABASE_URL")
            );
        }

        let zero_max = StorageConfig {
            index: IndexConfig {
                max_connections: 0,
                min_connections: 0,
                ..valid_pg_s3.index.clone()
            },
            ..valid_pg_s3.clone()
        };
        assert!(zero_max.validate().unwrap_err().contains("max_connections"));

        let min_gt_max = StorageConfig {
            index: IndexConfig {
                max_connections: 4,
                min_connections: 8,
                ..valid_pg_s3.index.clone()
            },
            ..valid_pg_s3.clone()
        };
        assert!(
            min_gt_max
                .validate()
                .unwrap_err()
                .contains("min_connections")
        );

        let zero_timeout = StorageConfig {
            index: IndexConfig {
                acquire_timeout_secs: 0,
                ..valid_pg_s3.index.clone()
            },
            ..valid_pg_s3.clone()
        };
        assert!(
            zero_timeout
                .validate()
                .unwrap_err()
                .contains("acquire_timeout_secs")
        );

        let pg_local_disallowed = StorageConfig {
            backend: StorageBackend::Filesystem,
            index: IndexConfig {
                backend: IndexBackend::Postgres,
                url: Some("postgres://localhost/slicestream".into()),
                allow_local_blobs: false,
                ..IndexConfig::default()
            },
            ..StorageConfig::default()
        };
        assert!(
            pg_local_disallowed
                .validate()
                .unwrap_err()
                .contains("allow_local_blobs")
        );

        let pg_local_allowed = StorageConfig {
            backend: StorageBackend::Filesystem,
            index: IndexConfig {
                backend: IndexBackend::Postgres,
                url: Some("postgres://localhost/slicestream".into()),
                allow_local_blobs: true,
                ..IndexConfig::default()
            },
            ..StorageConfig::default()
        };
        assert!(pg_local_allowed.validate().is_ok());
    }
}
