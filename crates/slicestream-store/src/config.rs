//! `[storage]` configuration.

use std::fmt;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::DuplicatePolicy;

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
    /// Blob storage backend provider.
    pub backend: StorageBackend,
    /// Object store settings used when `backend` is `s3`, `gcs`, `azure`, or `memory`.
    pub object_store: ObjectStoreConfig,
    /// Local tiered disk cache settings for remote backends.
    pub cache: TieredCacheConfig,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            root: PathBuf::from("storage"),
            max_instance_bytes: 2_147_483_648,
            on_duplicate: DuplicatePolicy::Keep,
            backend: StorageBackend::default(),
            object_store: ObjectStoreConfig::default(),
            cache: TieredCacheConfig::default(),
        }
    }
}

impl StorageConfig {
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
}
