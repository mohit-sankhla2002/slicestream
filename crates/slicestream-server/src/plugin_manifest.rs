//! Plugin directory discovery and `plugin.toml` manifest schema (`api_version = "1"`).
//!
//! Drop-in plugins live under `[plugin_manager] dir` (default `<storage.root>/plugins`),
//! one subdirectory per plugin:
//!
//! ```text
//! plugins/
//! └── modality-router/
//!     ├── plugin.toml
//!     └── plugin.wasm          # or OS/arch binary referenced by [targets]
//! ```

use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::plugins::{PluginConfig, PluginKind, RestartPolicy, validate_plugins};

/// Current manifest schema version.
pub const PLUGIN_MANIFEST_API_VERSION: &str = "1";

/// `[plugin_manager]` section in `slicestream.toml`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PluginManagerConfig {
    /// Enable drop-in directory plugin management.
    pub enabled: bool,
    /// Directory containing installed plugin subdirectories.
    /// When omitted or empty, defaults to `<storage.root>/plugins`.
    pub dir: Option<PathBuf>,
    /// Automatically discover and load enabled `plugin.toml` folders at startup.
    pub auto_discover: bool,
}

impl Default for PluginManagerConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            dir: None,
            auto_discover: true,
        }
    }
}

impl PluginManagerConfig {
    /// Resolve the plugin directory against `storage_root`.
    pub fn resolved_dir(&self, storage_root: &Path) -> PathBuf {
        match &self.dir {
            Some(p) if !p.as_os_str().is_empty() => p.clone(),
            _ => storage_root.join("plugins"),
        }
    }
}

/// Optional per-OS/architecture target entrypoint for `kind = "exec"` manifests.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetArtifact {
    /// Executable command and arguments (relative paths resolve inside the plugin folder).
    pub command: Vec<String>,
    /// Optional lowercase hex SHA-256 checksum of the primary executable file.
    #[serde(default)]
    pub sha256: Option<String>,
}

/// On-disk `plugin.toml` manifest for a drop-in plugin directory.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PluginManifest {
    pub api_version: String,
    pub name: String,
    pub version: String,
    pub description: String,
    pub kind: PluginKind,
    pub enabled: bool,
    pub hooks: Vec<String>,
    pub timeout_secs: u64,
    pub fail_open: bool,
    /// Relative path to a universal `.wasm` WASI P2 component (`kind = "wasm"`).
    pub wasm: Option<PathBuf>,
    /// Optional SHA-256 hex digest verified against `wasm` or `command[0]` before load.
    pub sha256: Option<String>,
    /// Default command vector (`kind = "exec"`), e.g. `["python3", "plugin.py"]`.
    pub command: Vec<String>,
    /// Optional per-target command overrides keyed by Rust target triple.
    pub targets: BTreeMap<String, TargetArtifact>,
    /// External URL (`kind = "http"`).
    pub url: String,
    /// Optional static headers (`kind = "http"`).
    pub headers: BTreeMap<String, String>,
    /// Optional extra environment variables (`kind = "exec"`).
    pub env: BTreeMap<String, String>,
    /// Restart policy (`kind = "exec"`).
    pub restart_policy: RestartPolicy,
    /// Max restarts (`kind = "exec"`).
    pub max_restarts: u32,
    /// Linear memory limit in MiB (`kind = "wasm"`, default 64).
    pub max_memory_mb: u32,
    /// Instruction fuel cap per call (`kind = "wasm"`, default 50_000_000).
    pub max_fuel: u64,
    /// Arbitrary plugin-specific configuration passed as JSON.
    pub config: serde_json::Value,
}

impl Default for PluginManifest {
    fn default() -> Self {
        Self {
            api_version: PLUGIN_MANIFEST_API_VERSION.to_owned(),
            name: String::new(),
            version: "0.1.0".to_owned(),
            description: String::new(),
            kind: PluginKind::Wasm,
            enabled: true,
            hooks: Vec::new(),
            timeout_secs: 5,
            fail_open: true,
            wasm: None,
            sha256: None,
            command: Vec::new(),
            targets: BTreeMap::new(),
            url: String::new(),
            headers: BTreeMap::new(),
            env: BTreeMap::new(),
            restart_policy: RestartPolicy::OnFailure,
            max_restarts: 5,
            max_memory_mb: 64,
            max_fuel: 50_000_000,
            config: serde_json::Value::Object(serde_json::Map::new()),
        }
    }
}

/// Compile-time target triple matching GitHub Release artifact naming.
pub fn current_target_triple() -> &'static str {
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    {
        "x86_64-unknown-linux-gnu"
    }
    #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
    {
        "aarch64-unknown-linux-gnu"
    }
    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    {
        "aarch64-apple-darwin"
    }
    #[cfg(all(target_os = "macos", target_arch = "x86_64"))]
    {
        "x86_64-apple-darwin"
    }
    #[cfg(all(target_os = "windows", target_arch = "x86_64"))]
    {
        "x86_64-pc-windows-msvc"
    }
    #[cfg(all(target_os = "windows", target_arch = "aarch64"))]
    {
        "aarch64-pc-windows-msvc"
    }
    #[cfg(not(any(
        all(target_os = "linux", target_arch = "x86_64"),
        all(target_os = "linux", target_arch = "aarch64"),
        all(target_os = "macos", target_arch = "aarch64"),
        all(target_os = "macos", target_arch = "x86_64"),
        all(target_os = "windows", target_arch = "x86_64"),
        all(target_os = "windows", target_arch = "aarch64"),
    )))]
    {
        "unknown"
    }
}

/// Compute lowercase hex SHA-256 digest of a file on disk.
pub fn sha256_file(path: &Path) -> anyhow::Result<String> {
    let mut file =
        std::fs::File::open(path).with_context(|| format!("opening {}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file
            .read(&mut buf)
            .with_context(|| format!("reading {}", path.display()))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

/// Verify `expected_hex` (case-insensitive) against the SHA-256 digest of `path`.
pub fn verify_sha256(path: &Path, expected_hex: &str) -> anyhow::Result<()> {
    let actual = sha256_file(path)?;
    let expected = expected_hex.trim().to_ascii_lowercase();
    if actual != expected {
        bail!(
            "SHA-256 mismatch for {}: expected {expected}, got {actual}",
            path.display()
        );
    }
    Ok(())
}

/// Discovered plugin record combining the parsed manifest and its directory path.
#[derive(Debug, Clone)]
pub struct DiscoveredPlugin {
    pub dir: PathBuf,
    pub manifest: PluginManifest,
}

impl DiscoveredPlugin {
    /// Load and parse `<dir>/plugin.toml`.
    pub fn load(dir: &Path) -> anyhow::Result<Self> {
        let manifest_path = dir.join("plugin.toml");
        let text = std::fs::read_to_string(&manifest_path)
            .with_context(|| format!("reading {}", manifest_path.display()))?;
        let manifest: PluginManifest = toml::from_str(&text)
            .with_context(|| format!("parsing {}", manifest_path.display()))?;
        if manifest.api_version != PLUGIN_MANIFEST_API_VERSION {
            bail!(
                "{}: unsupported api_version {:?} (expected {:?})",
                manifest_path.display(),
                manifest.api_version,
                PLUGIN_MANIFEST_API_VERSION
            );
        }
        Ok(Self {
            dir: dir.to_path_buf(),
            manifest,
        })
    }

    /// Resolve a relative artifact path safely inside `self.dir`.
    fn resolve_inside(&self, rel: &Path) -> anyhow::Result<PathBuf> {
        if rel.is_absolute() {
            bail!(
                "plugin {:?}: artifact path {:?} must be relative to plugin directory",
                self.manifest.name,
                rel
            );
        }
        for comp in rel.components() {
            if matches!(comp, std::path::Component::ParentDir) {
                bail!(
                    "plugin {:?}: artifact path {:?} must not traverse '..'",
                    self.manifest.name,
                    rel
                );
            }
        }
        Ok(self.dir.join(rel))
    }

    /// Convert this manifest into a validated runtime [`PluginConfig`], verifying
    /// optional SHA-256 checksums for local artifacts.
    pub fn to_plugin_config(&self) -> anyhow::Result<PluginConfig> {
        let m = &self.manifest;
        let mut cfg = PluginConfig {
            name: m.name.clone(),
            kind: m.kind,
            enabled: m.enabled,
            url: m.url.clone(),
            hooks: m.hooks.clone(),
            secret: None,
            timeout_secs: m.timeout_secs,
            fail_open: m.fail_open,
            headers: m.headers.clone(),
            command: Vec::new(),
            working_dir: Some(self.dir.clone()),
            env: m.env.clone(),
            restart_policy: m.restart_policy,
            max_restarts: m.max_restarts,
            wasm_path: None,
            max_memory_mb: m.max_memory_mb,
            max_fuel: m.max_fuel,
            config: m.config.clone(),
        };

        match m.kind {
            PluginKind::Wasm => {
                let rel = m
                    .wasm
                    .as_deref()
                    .unwrap_or_else(|| Path::new("plugin.wasm"));
                let resolved = self.resolve_inside(rel)?;
                if !resolved.is_file() {
                    bail!(
                        "plugin {:?}: WASM file not found at {}",
                        m.name,
                        resolved.display()
                    );
                }
                if let Some(expected) = m.sha256.as_deref() {
                    verify_sha256(&resolved, expected)?;
                }
                cfg.wasm_path = Some(resolved);
            }
            PluginKind::Exec => {
                let triple = current_target_triple();
                let (raw_cmd, expected_sha) = if let Some(target) = m.targets.get(triple) {
                    (
                        target.command.clone(),
                        target.sha256.as_deref().or(m.sha256.as_deref()),
                    )
                } else if !m.command.is_empty() {
                    (m.command.clone(), m.sha256.as_deref())
                } else {
                    bail!(
                        "plugin {:?}: no command or target entry for {triple}",
                        m.name
                    );
                };
                if raw_cmd.is_empty() {
                    bail!("plugin {:?}: command must not be empty", m.name);
                }
                // Resolve a local relative executable inside the plugin dir if present,
                // while leaving system interpreters like `python3` or `node` untouched.
                let mut resolved_cmd = raw_cmd;
                let first_path = Path::new(&resolved_cmd[0]);
                if first_path.components().count() > 1 || self.dir.join(first_path).is_file() {
                    let full = self.resolve_inside(first_path)?;
                    if let Some(sha) = expected_sha {
                        verify_sha256(&full, sha)?;
                    }
                    resolved_cmd[0] = full.to_string_lossy().into_owned();
                } else if let Some(sha) = expected_sha {
                    // Check second argument if interpreter + local script (e.g. ["python3", "plugin.py"]).
                    if let Some(script) = resolved_cmd.get(1) {
                        let script_path = self.resolve_inside(Path::new(script))?;
                        if script_path.is_file() {
                            verify_sha256(&script_path, sha)?;
                        }
                    }
                }
                cfg.command = resolved_cmd;
            }
            PluginKind::Http => {}
        }

        validate_plugins(std::slice::from_ref(&cfg))?;
        Ok(cfg)
    }
}

/// Scan `plugins_dir` for `<subdir>/plugin.toml` manifests in deterministic sorted order.
pub fn discover_plugins(plugins_dir: &Path) -> anyhow::Result<Vec<DiscoveredPlugin>> {
    if !plugins_dir.is_dir() {
        return Ok(Vec::new());
    }
    let mut subdirs: Vec<PathBuf> = std::fs::read_dir(plugins_dir)
        .with_context(|| format!("listing plugins directory {}", plugins_dir.display()))?
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| p.is_dir() && p.join("plugin.toml").is_file())
        .collect();
    subdirs.sort();

    let mut out = Vec::with_capacity(subdirs.len());
    for dir in subdirs {
        match DiscoveredPlugin::load(&dir) {
            Ok(p) => out.push(p),
            Err(e) => {
                tracing::warn!(dir = %dir.display(), error = %e, "skipping invalid plugin manifest");
            }
        }
    }
    Ok(out)
}

/// Merge discovered directory plugins with explicit `[[plugins]]` config entries.
/// Explicit entries override discovered entries with the same `name`.
pub fn merge_plugin_configs(
    discovered: Vec<PluginConfig>,
    explicit: &[PluginConfig],
) -> Vec<PluginConfig> {
    let explicit_names: BTreeSet<&str> = explicit.iter().map(|p| p.name.as_str()).collect();
    let mut merged: Vec<PluginConfig> = discovered
        .into_iter()
        .filter(|p| !explicit_names.contains(p.name.as_str()))
        .collect();
    merged.extend(explicit.iter().cloned());
    merged
}
