//! Verified frame compression policy (`[compression]`) and atomic telemetry.
//!
//! Resolves a [`CompressionProfile`] from the default profile or per-modality
//! overrides, delegates round-trip verified compression to
//! [`slicestream_codec::compress_frame_verified`], and records atomic frame
//! and byte counters for Prometheus exposition.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};
use slicestream_codec::{
    CodecError, CompressionProfile, CompressionReport, LosslessCodec, LossyCodec,
    compress_frame_verified,
};
use slicestream_core::FrameInfo;

/// All profile names accepted by `[compression] default_profile` and
/// `[compression.modality_profiles]`.
pub const SUPPORTED_PROFILES: &[&str] = &[
    "htj2k_lossless",
    "jpegls_lossless",
    "j2k_lossless",
    "jpeg_lossless_sv1",
    "rle_lossless",
    "jpegls_near_lossless",
    "htj2k_lossy",
    "j2k_lossy",
];

/// Verified compression policy settings (`[compression]`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CompressionConfig {
    /// Enable the verified compression policy and its Prometheus counters.
    pub enabled: bool,
    /// Default compression profile name used when no modality override matches.
    pub default_profile: String,
    /// Optional per-modality profile overrides (e.g. `"CT" -> "jpegls_lossless"`,
    /// `"US" -> "j2k_lossy"`).
    pub modality_profiles: BTreeMap<String, String>,
    /// Maximum per-sample reconstruction error (`NEAR >= 1`) for `"jpegls_near_lossless"`.
    pub near_lossless_near: u8,
    /// Minimum acceptable PSNR in dB for PSNR-guarded lossy profiles.
    pub lossy_min_psnr_db: f64,
    /// Initial quantization step for PSNR-guarded lossy profiles.
    pub lossy_initial_qstep: f32,
    /// Minimum quantization step floor for PSNR-guarded lossy profiles.
    pub lossy_min_qstep: f32,
    /// Maximum adaptive encode/verify attempts before falling back or failing.
    pub lossy_max_attempts: u8,
    /// When `true`, fall back to bit-exact lossless if PSNR stays below `lossy_min_psnr_db`.
    pub lossy_fallback_to_lossless: bool,
}

impl Default for CompressionConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            default_profile: "htj2k_lossless".into(),
            modality_profiles: BTreeMap::new(),
            near_lossless_near: 2,
            lossy_min_psnr_db: 45.0,
            lossy_initial_qstep: 0.02,
            lossy_min_qstep: 0.001,
            lossy_max_attempts: 5,
            lossy_fallback_to_lossless: true,
        }
    }
}

impl CompressionConfig {
    /// Validate all profile names and numeric bounds.
    pub fn validate(&self) -> Result<(), String> {
        if !is_supported_profile(&self.default_profile) {
            return Err(format!(
                "[compression] unknown default_profile {:?}; expected one of: {}",
                self.default_profile,
                SUPPORTED_PROFILES.join(", ")
            ));
        }
        for (modality, profile) in &self.modality_profiles {
            if !is_supported_profile(profile) {
                return Err(format!(
                    "[compression.modality_profiles] unknown profile {profile:?} for modality {modality:?}; expected one of: {}",
                    SUPPORTED_PROFILES.join(", ")
                ));
            }
        }
        if self.near_lossless_near < 1 {
            return Err("[compression] near_lossless_near must be at least 1".into());
        }
        if !self.lossy_min_psnr_db.is_finite() || self.lossy_min_psnr_db <= 0.0 {
            return Err("[compression] lossy_min_psnr_db must be a finite number > 0".into());
        }
        if !self.lossy_initial_qstep.is_finite() || self.lossy_initial_qstep <= 0.0 {
            return Err("[compression] lossy_initial_qstep must be a finite number > 0".into());
        }
        if !self.lossy_min_qstep.is_finite() || self.lossy_min_qstep <= 0.0 {
            return Err("[compression] lossy_min_qstep must be a finite number > 0".into());
        }
        Ok(())
    }

    fn build_profile(&self, name: &str) -> Result<CompressionProfile, CodecError> {
        match name {
            "htj2k_lossless" => Ok(CompressionProfile::Lossless {
                codec: LosslessCodec::Htj2kRpcl,
            }),
            "jpegls_lossless" => Ok(CompressionProfile::Lossless {
                codec: LosslessCodec::JpegLs,
            }),
            "j2k_lossless" => Ok(CompressionProfile::Lossless {
                codec: LosslessCodec::J2kPart1,
            }),
            "jpeg_lossless_sv1" => Ok(CompressionProfile::Lossless {
                codec: LosslessCodec::JpegLosslessSv1,
            }),
            "rle_lossless" => Ok(CompressionProfile::Lossless {
                codec: LosslessCodec::Rle,
            }),
            "jpegls_near_lossless" => Ok(CompressionProfile::NearLosslessJpegLs {
                near: self.near_lossless_near,
            }),
            "htj2k_lossy" => Ok(CompressionProfile::LossyPsnrGuarded {
                codec: LossyCodec::Htj2kLossy,
                min_psnr_db: self.lossy_min_psnr_db,
                initial_qstep: self.lossy_initial_qstep,
                min_qstep: self.lossy_min_qstep,
                max_attempts: self.lossy_max_attempts,
                fallback_to_lossless: self.lossy_fallback_to_lossless,
            }),
            "j2k_lossy" => Ok(CompressionProfile::LossyPsnrGuarded {
                codec: LossyCodec::J2kPart1Lossy,
                min_psnr_db: self.lossy_min_psnr_db,
                initial_qstep: self.lossy_initial_qstep,
                min_qstep: self.lossy_min_qstep,
                max_attempts: self.lossy_max_attempts,
                fallback_to_lossless: self.lossy_fallback_to_lossless,
            }),
            other => Err(CodecError::BadFrame(format!(
                "unknown compression profile {other:?}"
            ))),
        }
    }
}

fn is_supported_profile(name: &str) -> bool {
    SUPPORTED_PROFILES.contains(&name)
}

/// Snapshot of atomic counters tracked by [`CompressionPolicy`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CompressionStatsSnapshot {
    pub frames_compressed: u64,
    pub frames_failed: u64,
    pub raw_bytes: u64,
    pub compressed_bytes: u64,
}

#[derive(Default)]
struct CompressionCounters {
    frames_compressed: AtomicU64,
    frames_failed: AtomicU64,
    raw_bytes: AtomicU64,
    compressed_bytes: AtomicU64,
}

struct Inner {
    config: CompressionConfig,
    counters: CompressionCounters,
}

/// Runtime compression policy with shared atomic telemetry counters.
///
/// `Default` is disabled (`enabled = false`) with zero counters.
#[derive(Clone)]
pub struct CompressionPolicy {
    inner: Arc<Inner>,
}

impl Default for CompressionPolicy {
    fn default() -> Self {
        Self::new(&CompressionConfig::default())
    }
}

impl CompressionPolicy {
    /// Construct a policy from `[compression]` configuration.
    pub fn new(config: &CompressionConfig) -> Self {
        Self {
            inner: Arc::new(Inner {
                config: config.clone(),
                counters: CompressionCounters::default(),
            }),
        }
    }

    /// Whether `[compression] enabled = true`.
    pub fn is_enabled(&self) -> bool {
        self.inner.config.enabled
    }

    /// Resolve the [`CompressionProfile`] for an optional DICOM modality string.
    pub fn profile_for(&self, modality: Option<&str>) -> Result<CompressionProfile, CodecError> {
        let cfg = &self.inner.config;
        let name = modality
            .map(str::trim)
            .filter(|m| !m.is_empty())
            .and_then(|m| {
                cfg.modality_profiles.get(m).or_else(|| {
                    let upper = m.to_ascii_uppercase();
                    cfg.modality_profiles.get(&upper)
                })
            })
            .map_or(cfg.default_profile.as_str(), String::as_str);
        cfg.build_profile(name)
    }

    /// Compress and verify a native frame using the profile resolved for `modality`,
    /// updating atomic frame and byte counters.
    pub fn compress_frame(
        &self,
        info: &FrameInfo,
        raw_pixels: &[u8],
        modality: Option<&str>,
    ) -> Result<CompressionReport, CodecError> {
        let profile = match self.profile_for(modality) {
            Ok(p) => p,
            Err(e) => {
                self.inner
                    .counters
                    .frames_failed
                    .fetch_add(1, Ordering::Relaxed);
                return Err(e);
            }
        };
        match compress_frame_verified(info, raw_pixels, &profile) {
            Ok(report) => {
                self.inner
                    .counters
                    .frames_compressed
                    .fetch_add(1, Ordering::Relaxed);
                self.inner
                    .counters
                    .raw_bytes
                    .fetch_add(report.raw_bytes as u64, Ordering::Relaxed);
                self.inner
                    .counters
                    .compressed_bytes
                    .fetch_add(report.compressed_bytes as u64, Ordering::Relaxed);
                Ok(report)
            }
            Err(e) => {
                self.inner
                    .counters
                    .frames_failed
                    .fetch_add(1, Ordering::Relaxed);
                Err(e)
            }
        }
    }

    /// Current atomic telemetry snapshot.
    pub fn stats(&self) -> CompressionStatsSnapshot {
        let c = &self.inner.counters;
        CompressionStatsSnapshot {
            frames_compressed: c.frames_compressed.load(Ordering::Relaxed),
            frames_failed: c.frames_failed.load(Ordering::Relaxed),
            raw_bytes: c.raw_bytes.load(Ordering::Relaxed),
            compressed_bytes: c.compressed_bytes.load(Ordering::Relaxed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use slicestream_codec::{EXPLICIT_VR_LE, HTJ2K_RPCL, J2K_LOSSY, JPEGLS_LOSSLESS};

    fn sample_ct_frame(rows: u16, cols: u16) -> (FrameInfo, Vec<u8>) {
        let info = FrameInfo {
            rows,
            columns: cols,
            bits_allocated: 16,
            bits_stored: 12,
            samples_per_pixel: 1,
            pixel_representation: 0,
            photometric_interpretation: "MONOCHROME2".into(),
            transfer_syntax: EXPLICIT_VR_LE.into(),
            rescale_slope: 1.0,
            rescale_intercept: -1024.0,
            window_center: Some(40.0),
            window_width: Some(400.0),
        };
        let mut raw = Vec::with_capacity(usize::from(rows) * usize::from(cols) * 2);
        for y in 0..usize::from(rows) {
            for x in 0..usize::from(cols) {
                let v = ((x * 23 + y * 19) % 3000) as u16;
                raw.extend_from_slice(&v.to_le_bytes());
            }
        }
        (info, raw)
    }

    #[test]
    fn config_defaults_and_toml_parsing() {
        let cfg: Config = toml::from_str("[compression]\n").unwrap();
        assert!(!cfg.compression.enabled);
        assert_eq!(cfg.compression.default_profile, "htj2k_lossless");
        assert!(cfg.compression.modality_profiles.is_empty());
        assert_eq!(cfg.compression.near_lossless_near, 2);
        assert_eq!(cfg.compression.lossy_min_psnr_db, 45.0);
        assert_eq!(cfg.compression.lossy_initial_qstep, 0.02);
        assert_eq!(cfg.compression.lossy_min_qstep, 0.001);
        assert_eq!(cfg.compression.lossy_max_attempts, 5);
        assert!(cfg.compression.lossy_fallback_to_lossless);
        assert!(cfg.validate().is_ok());

        let parsed: Config = toml::from_str(
            r#"
[compression]
enabled = true
default_profile = "htj2k_lossless"
near_lossless_near = 3
lossy_min_psnr_db = 48.0
lossy_initial_qstep = 0.015
lossy_min_qstep = 0.001
lossy_max_attempts = 6
lossy_fallback_to_lossless = false

[compression.modality_profiles]
CT = "jpegls_lossless"
US = "j2k_lossy"
"#,
        )
        .unwrap();
        assert!(parsed.compression.enabled);
        assert_eq!(
            parsed
                .compression
                .modality_profiles
                .get("CT")
                .map(String::as_str),
            Some("jpegls_lossless")
        );
        assert_eq!(
            parsed
                .compression
                .modality_profiles
                .get("US")
                .map(String::as_str),
            Some("j2k_lossy")
        );
        assert!(parsed.validate().is_ok());

        let err = toml::from_str::<Config>("[compression]\nunknown_key = 1\n").unwrap_err();
        assert!(err.to_string().contains("unknown field"), "{err}");
    }

    #[test]
    fn config_validation_rejects_bad_values() {
        let c = CompressionConfig {
            default_profile: "bogus_codec".into(),
            ..Default::default()
        };
        assert!(c.validate().is_err());

        let mut c = CompressionConfig::default();
        c.modality_profiles.insert("CT".into(), "nope".into());
        assert!(c.validate().is_err());

        let c = CompressionConfig {
            near_lossless_near: 0,
            ..Default::default()
        };
        assert!(c.validate().is_err());

        let c = CompressionConfig {
            lossy_min_psnr_db: 0.0,
            ..Default::default()
        };
        assert!(c.validate().is_err());

        let c = CompressionConfig {
            lossy_min_psnr_db: f64::NAN,
            ..Default::default()
        };
        assert!(c.validate().is_err());

        let c = CompressionConfig {
            lossy_initial_qstep: 0.0,
            ..Default::default()
        };
        assert!(c.validate().is_err());

        let c = CompressionConfig {
            lossy_min_qstep: -0.001,
            ..Default::default()
        };
        assert!(c.validate().is_err());
    }

    #[test]
    fn policy_resolves_profiles_and_tracks_atomic_stats() {
        let mut cfg = CompressionConfig {
            enabled: true,
            default_profile: "htj2k_lossless".into(),
            ..Default::default()
        };
        cfg.modality_profiles
            .insert("CT".into(), "jpegls_lossless".into());
        cfg.modality_profiles
            .insert("US".into(), "j2k_lossy".into());
        cfg.validate().unwrap();

        let policy = CompressionPolicy::new(&cfg);
        assert!(policy.is_enabled());
        assert_eq!(policy.stats(), CompressionStatsSnapshot::default());

        let (info, raw) = sample_ct_frame(32, 32);

        // Default profile (MR has no override -> HTJ2K lossless).
        let r_default = policy.compress_frame(&info, &raw, Some("MR")).unwrap();
        assert_eq!(r_default.transfer_syntax, HTJ2K_RPCL);
        assert!(!r_default.lossy);

        // Modality override (CT -> JPEG-LS lossless).
        let r_ct = policy.compress_frame(&info, &raw, Some("ct")).unwrap();
        assert_eq!(r_ct.transfer_syntax, JPEGLS_LOSSLESS);
        assert!(!r_ct.lossy);

        // Modality override (US -> J2K lossy).
        let r_us = policy.compress_frame(&info, &raw, Some("US")).unwrap();
        assert_eq!(r_us.transfer_syntax, J2K_LOSSY);
        assert!(r_us.lossy);

        // Failure increments frames_failed without changing byte totals.
        let bad_err = policy.compress_frame(&info, &[0u8; 4], Some("CT"));
        assert!(bad_err.is_err());

        let st = policy.stats();
        assert_eq!(st.frames_compressed, 3);
        assert_eq!(st.frames_failed, 1);
        assert_eq!(
            st.raw_bytes,
            (r_default.raw_bytes + r_ct.raw_bytes + r_us.raw_bytes) as u64
        );
        assert_eq!(
            st.compressed_bytes,
            (r_default.compressed_bytes + r_ct.compressed_bytes + r_us.compressed_bytes) as u64
        );
    }
}
