//! `slicestream-server plugin` CLI subcommands:
//! `list`, `inspect`, `install`, `enable`, `disable`, `remove`, and `new`.

use std::fs;
use std::io::Write;
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, bail};
use clap::{Subcommand, ValueEnum};
use flate2::read::GzDecoder;

use crate::config::Config;
use crate::plugin_manifest::{
    DiscoveredPlugin, PLUGIN_MANIFEST_API_VERSION, PluginManifest, current_target_triple,
    discover_plugins, sha256_file, verify_sha256,
};
use crate::plugins::{HOOK_HTTP, HOOK_INSTANCE_STORED, HOOK_ROUTE_DECIDE, PluginKind};

/// Scaffold language template for `slicestream-server plugin new`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum ScaffoldLang {
    /// Universal WASI Preview 2 (.wasm) plugin written in Rust.
    RustWasm,
    /// Native supervised subprocess plugin written in Rust.
    RustExec,
    /// Zero-dependency Python 3.10+ plugin (`exec` or `http`).
    Python,
    /// Zero-dependency Node 22+ TypeScript/ESM plugin (`exec` or `http`).
    Typescript,
    /// Zero-dependency Java 11+ plugin (`exec` or `http`).
    Java,
}

/// Subcommands under `slicestream-server plugin`.
#[derive(Debug, Clone, PartialEq, Subcommand)]
pub enum PluginCommand {
    /// List installed plugins discovered under `[plugin_manager] dir`.
    List,
    /// Print full manifest details and checksum status for an installed plugin.
    Inspect {
        /// Plugin name.
        name: String,
    },
    /// Install a plugin from a local `.wasm`/directory/`.tar.gz`/`.zip`, HTTPS URL,
    /// or `github:<owner>/<repo>@<tag>` release reference.
    Install {
        /// Local path, `https://` URL, or `github:<owner>/<repo>@<tag>`.
        source: String,
        /// Override plugin name (used when installing a bare `.wasm` file).
        #[arg(long)]
        name: Option<String>,
        /// Optional expected lowercase hex SHA-256 checksum of the downloaded/source artifact.
        #[arg(long)]
        sha256: Option<String>,
        /// Enable the plugin immediately after installation.
        #[arg(long)]
        enable: bool,
    },
    /// Enable an installed plugin in its `plugin.toml`.
    Enable {
        /// Plugin name.
        name: String,
    },
    /// Disable an installed plugin in its `plugin.toml`.
    Disable {
        /// Plugin name.
        name: String,
    },
    /// Remove an installed plugin directory.
    Remove {
        /// Plugin name.
        name: String,
    },
    /// Scaffold a new runnable SliceStream plugin project.
    New {
        /// Plugin name (ASCII alphanumeric, '-' or '_').
        name: String,
        /// Template language / runtime.
        #[arg(long, value_enum, default_value_t = ScaffoldLang::RustWasm)]
        lang: ScaffoldLang,
        /// Output directory (defaults to `./<name>`).
        #[arg(long)]
        out: Option<PathBuf>,
    },
    /// Export the bundled zero-dependency Python, JavaScript/TypeScript, and Java SDKs
    /// directly from the `slicestream-server` binary (works offline on Windows, Linux, and macOS).
    Sdk {
        /// Language to export: `all` (default), `python`, `javascript`, or `java`.
        #[arg(default_value = "all")]
        lang: String,
        /// Output directory (defaults to `./slicestream-sdk`).
        #[arg(long, default_value = "slicestream-sdk")]
        out: PathBuf,
    },
}

fn validate_plugin_dir_name(name: &str) -> anyhow::Result<()> {
    if name.is_empty()
        || name.len() > 64
        || !name
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphanumeric())
        || !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        bail!(
            "invalid plugin name {name:?}: use 1..=64 ASCII alphanumeric, '-' or '_' characters starting with an alphanumeric"
        );
    }
    Ok(())
}

/// Dispatch a `slicestream-server plugin <subcommand>` invocation.
pub async fn run_plugin_command(config: &Config, cmd: PluginCommand) -> anyhow::Result<()> {
    let plugins_dir = config.plugin_manager.resolved_dir(&config.storage.root);
    match cmd {
        PluginCommand::List => cmd_list(&plugins_dir),
        PluginCommand::Inspect { name } => cmd_inspect(&plugins_dir, &name),
        PluginCommand::Install {
            source,
            name,
            sha256,
            enable,
        } => {
            let installed = install_plugin(
                &plugins_dir,
                &source,
                name.as_deref(),
                sha256.as_deref(),
                enable,
            )
            .await?;
            println!(
                "installed plugin {:?} ({}, version {}, enabled={}) into {}",
                installed.manifest.name,
                installed.manifest.kind.as_str(),
                installed.manifest.version,
                installed.manifest.enabled,
                installed.dir.display()
            );
            Ok(())
        }
        PluginCommand::Enable { name } => {
            set_plugin_enabled(&plugins_dir, &name, true)?;
            println!("enabled plugin {name:?}");
            Ok(())
        }
        PluginCommand::Disable { name } => {
            set_plugin_enabled(&plugins_dir, &name, false)?;
            println!("disabled plugin {name:?}");
            Ok(())
        }
        PluginCommand::Remove { name } => {
            remove_plugin(&plugins_dir, &name)?;
            println!("removed plugin {name:?}");
            Ok(())
        }
        PluginCommand::New { name, lang, out } => {
            let dest = out.unwrap_or_else(|| PathBuf::from(&name));
            scaffold_plugin(&name, lang, &dest)?;
            println!(
                "created {} plugin scaffold {:?} at {}",
                match lang {
                    ScaffoldLang::RustWasm => "rust-wasm",
                    ScaffoldLang::RustExec => "rust-exec",
                    ScaffoldLang::Python => "python",
                    ScaffoldLang::Typescript => "typescript",
                    ScaffoldLang::Java => "java",
                },
                name,
                dest.display()
            );
            Ok(())
        }
        PluginCommand::Sdk { lang, out } => {
            let files = crate::sdks::export_sdks(&lang, &out)?;
            println!(
                "exported {} SDK file(s) ({lang}) to {}:",
                files.len(),
                out.display()
            );
            for f in files {
                println!("  - {f}");
            }
            Ok(())
        }
    }
}

fn cmd_list(plugins_dir: &Path) -> anyhow::Result<()> {
    let found = discover_plugins(plugins_dir)?;
    if found.is_empty() {
        println!(
            "no plugins installed in {} (target: {})",
            plugins_dir.display(),
            current_target_triple()
        );
        return Ok(());
    }
    println!(
        "{:<24} {:<8} {:<10} {:<8} HOOKS",
        "NAME", "KIND", "VERSION", "ENABLED"
    );
    for item in found {
        let m = &item.manifest;
        println!(
            "{:<24} {:<8} {:<10} {:<8} {}",
            m.name,
            m.kind.as_str(),
            m.version,
            if m.enabled { "yes" } else { "no" },
            m.hooks.join(", ")
        );
    }
    Ok(())
}

fn cmd_inspect(plugins_dir: &Path, name: &str) -> anyhow::Result<()> {
    validate_plugin_dir_name(name)?;
    let dir = plugins_dir.join(name);
    let item = DiscoveredPlugin::load(&dir)?;
    let m = &item.manifest;
    println!("Name:        {}", m.name);
    println!("Version:     {}", m.version);
    println!("Kind:        {}", m.kind.as_str());
    println!("Enabled:     {}", m.enabled);
    println!("Hooks:       {}", m.hooks.join(", "));
    println!("Directory:   {}", item.dir.display());
    println!("Host target: {}", current_target_triple());
    if !m.description.is_empty() {
        println!("Description: {}", m.description);
    }
    match item.to_plugin_config() {
        Ok(cfg) => {
            println!("Validation:  OK");
            if let Some(wasm) = cfg.wasm_path {
                println!("WASM file:   {}", wasm.display());
                if let Ok(hash) = sha256_file(&wasm) {
                    println!("SHA-256:     {hash}");
                }
            }
            if !cfg.command.is_empty() {
                println!("Command:     {}", cfg.command.join(" "));
            }
        }
        Err(e) => {
            println!("Validation:  FAILED ({e})");
        }
    }
    Ok(())
}

/// Toggle `enabled = true|false` inside `<plugins_dir>/<name>/plugin.toml`.
pub fn set_plugin_enabled(plugins_dir: &Path, name: &str, enabled: bool) -> anyhow::Result<()> {
    validate_plugin_dir_name(name)?;
    let dir = plugins_dir.join(name);
    let mut item = DiscoveredPlugin::load(&dir)?;
    item.manifest.enabled = enabled;
    let rendered = toml::to_string_pretty(&item.manifest).context("serializing plugin.toml")?;
    fs::write(dir.join("plugin.toml"), rendered)
        .with_context(|| format!("writing {}", dir.join("plugin.toml").display()))?;
    Ok(())
}

/// Remove an installed plugin directory under `plugins_dir`.
pub fn remove_plugin(plugins_dir: &Path, name: &str) -> anyhow::Result<()> {
    validate_plugin_dir_name(name)?;
    let dir = plugins_dir.join(name);
    if !dir.is_dir() {
        bail!(
            "plugin {name:?} is not installed in {}",
            plugins_dir.display()
        );
    }
    fs::remove_dir_all(&dir).with_context(|| format!("removing {}", dir.display()))?;
    Ok(())
}

/// Install a plugin into `plugins_dir` from a local file/folder, archive, HTTPS URL,
/// or `github:<owner>/<repo>@<tag>` release reference.
pub async fn install_plugin(
    plugins_dir: &Path,
    source: &str,
    name_override: Option<&str>,
    expected_sha256: Option<&str>,
    enable: bool,
) -> anyhow::Result<DiscoveredPlugin> {
    fs::create_dir_all(plugins_dir)
        .with_context(|| format!("creating plugins directory {}", plugins_dir.display()))?;

    let stage_root = plugins_dir.join(format!(
        ".install-stage-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    ));
    fs::create_dir_all(&stage_root)?;

    let res = install_into_stage(
        &stage_root,
        plugins_dir,
        source,
        name_override,
        expected_sha256,
        enable,
    )
    .await;
    let _ = fs::remove_dir_all(&stage_root);
    res
}

async fn install_into_stage(
    stage_root: &Path,
    plugins_dir: &Path,
    source: &str,
    name_override: Option<&str>,
    expected_sha256: Option<&str>,
    enable: bool,
) -> anyhow::Result<DiscoveredPlugin> {
    let (local_source, auto_sha) = if let Some(gh) = source.strip_prefix("github:") {
        download_github_release_plugin(gh, stage_root).await?
    } else if source.starts_with("https://") || source.starts_with("http://") {
        let dl = download_url_to_stage(source, stage_root).await?;
        (dl, None)
    } else {
        (PathBuf::from(source), None)
    };

    let sha_to_check = expected_sha256.or(auto_sha.as_deref());
    if local_source.is_file()
        && let Some(expected) = sha_to_check
    {
        verify_sha256(&local_source, expected)?;
    }

    let extracted_dir = stage_root.join("unpacked");
    fs::create_dir_all(&extracted_dir)?;

    if local_source.is_dir() {
        copy_dir_recursive(&local_source, &extracted_dir)?;
    } else if local_source.is_file() {
        let lower = local_source
            .file_name()
            .map(|n| n.to_string_lossy().to_ascii_lowercase())
            .unwrap_or_default();
        if lower.ends_with(".wasm") {
            let inferred_name = name_override
                .map(str::to_owned)
                .or_else(|| {
                    local_source
                        .file_stem()
                        .map(|s| s.to_string_lossy().into_owned())
                })
                .unwrap_or_else(|| "plugin".to_owned());
            validate_plugin_dir_name(&inferred_name)?;
            let target_wasm = extracted_dir.join("plugin.wasm");
            fs::copy(&local_source, &target_wasm)?;
            let hash = sha256_file(&target_wasm)?;
            let manifest = PluginManifest {
                api_version: PLUGIN_MANIFEST_API_VERSION.to_owned(),
                name: inferred_name,
                version: "0.1.0".to_owned(),
                description: "Installed from standalone .wasm component".to_owned(),
                kind: PluginKind::Wasm,
                enabled: enable,
                hooks: vec![
                    HOOK_INSTANCE_STORED.to_owned(),
                    HOOK_ROUTE_DECIDE.to_owned(),
                    HOOK_HTTP.to_owned(),
                ],
                wasm: Some(PathBuf::from("plugin.wasm")),
                sha256: Some(hash),
                ..PluginManifest::default()
            };
            fs::write(
                extracted_dir.join("plugin.toml"),
                toml::to_string_pretty(&manifest)?,
            )?;
        } else if lower.ends_with(".tar.gz") || lower.ends_with(".tgz") {
            extract_tar_gz_safe(&local_source, &extracted_dir)?;
        } else if lower.ends_with(".zip") {
            extract_zip_safe(&local_source, &extracted_dir)?;
        } else {
            bail!(
                "unsupported plugin source {local_source:?}: expected a directory, .wasm, .tar.gz, .tgz, or .zip"
            );
        }
    } else {
        bail!("plugin source does not exist: {}", local_source.display());
    }

    let plugin_src_dir = find_manifest_root(&extracted_dir)?;
    let mut item = DiscoveredPlugin::load(&plugin_src_dir)?;
    if let Some(override_name) = name_override {
        validate_plugin_dir_name(override_name)?;
        item.manifest.name = override_name.to_owned();
    } else {
        validate_plugin_dir_name(&item.manifest.name)?;
    }
    if enable {
        item.manifest.enabled = true;
    }
    fs::write(
        plugin_src_dir.join("plugin.toml"),
        toml::to_string_pretty(&item.manifest)?,
    )?;

    // Validate before moving into the live plugins directory.
    let validated = DiscoveredPlugin::load(&plugin_src_dir)?;
    let _ = validated.to_plugin_config()?;

    let final_dir = plugins_dir.join(&validated.manifest.name);
    if final_dir.exists() {
        fs::remove_dir_all(&final_dir)
            .with_context(|| format!("replacing existing plugin at {}", final_dir.display()))?;
    }
    copy_dir_recursive(&plugin_src_dir, &final_dir)?;
    DiscoveredPlugin::load(&final_dir)
}

async fn download_url_to_stage(url: &str, stage_root: &Path) -> anyhow::Result<PathBuf> {
    let client = reqwest::Client::builder()
        .user_agent(concat!("slicestream/", env!("CARGO_PKG_VERSION")))
        .build()?;
    let resp = client
        .get(url)
        .send()
        .await
        .with_context(|| format!("downloading {url}"))?;
    if !resp.status().is_success() {
        bail!("downloading {url} failed with HTTP {}", resp.status());
    }
    let filename = url
        .rsplit('/')
        .next()
        .and_then(|s| s.split('?').next())
        .filter(|s| !s.is_empty())
        .unwrap_or("plugin.tar.gz");
    let dest = stage_root.join(filename);
    let bytes = resp.bytes().await?;
    fs::write(&dest, &bytes)?;
    Ok(dest)
}

async fn download_github_release_plugin(
    spec: &str,
    stage_root: &Path,
) -> anyhow::Result<(PathBuf, Option<String>)> {
    let (repo, tag) = match spec.split_once('@') {
        Some((r, t)) if !r.is_empty() && !t.is_empty() => (r, Some(t)),
        _ => (spec, None),
    };
    let api_url = match tag {
        Some(t) => format!("https://api.github.com/repos/{repo}/releases/tags/{t}"),
        None => format!("https://api.github.com/repos/{repo}/releases/latest"),
    };
    let client = reqwest::Client::builder()
        .user_agent(concat!("slicestream/", env!("CARGO_PKG_VERSION")))
        .build()?;
    let release_bytes = client
        .get(&api_url)
        .send()
        .await
        .with_context(|| format!("querying GitHub release {api_url}"))?
        .error_for_status()
        .with_context(|| format!("GitHub release lookup failed for {spec}"))?
        .bytes()
        .await?;
    let release: serde_json::Value = serde_json::from_slice(&release_bytes)
        .with_context(|| format!("parsing GitHub release JSON for {spec}"))?;

    let assets = release["assets"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("GitHub release {spec} has no assets"))?;

    let triple = current_target_triple();
    // Prefer universal `.wasm` bundle first, else an archive matching current OS/arch.
    let chosen = assets
        .iter()
        .find(|a| {
            a["name"].as_str().is_some_and(|n| {
                n.contains("wasm")
                    && (n.ends_with(".tar.gz") || n.ends_with(".zip") || n.ends_with(".wasm"))
            })
        })
        .or_else(|| {
            assets.iter().find(|a| {
                a["name"].as_str().is_some_and(|n| {
                    n.contains(triple) && (n.ends_with(".tar.gz") || n.ends_with(".zip"))
                })
            })
        })
        .ok_or_else(|| {
            anyhow::anyhow!(
                "no universal .wasm or {triple} plugin asset found in GitHub release {spec}"
            )
        })?;

    let asset_name = chosen["name"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("release asset missing name"))?;
    let download_url = chosen["browser_download_url"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("release asset missing browser_download_url"))?;

    let file_path = download_url_to_stage(download_url, stage_root).await?;

    // If the release also publishes SHA256SUMS.txt, extract the matching checksum automatically.
    let expected_sha = if let Some(sums) = assets
        .iter()
        .find(|a| {
            a["name"].as_str().is_some_and(|n| {
                n.eq_ignore_ascii_case("SHA256SUMS.txt") || n.eq_ignore_ascii_case("SHA256SUMS")
            })
        })
        .and_then(|a| a["browser_download_url"].as_str())
    {
        if let Ok(resp) = client.get(sums).send().await
            && let Ok(text) = resp.text().await
        {
            parse_sha256sums_for(&text, asset_name)
        } else {
            None
        }
    } else {
        None
    };

    Ok((file_path, expected_sha))
}

fn parse_sha256sums_for(text: &str, filename: &str) -> Option<String> {
    for line in text.lines() {
        let mut parts = line.split_whitespace();
        let hash = parts.next()?;
        let name = parts.next()?.trim_start_matches('*');
        if name == filename && hash.len() == 64 && hash.chars().all(|c| c.is_ascii_hexdigit()) {
            return Some(hash.to_ascii_lowercase());
        }
    }
    None
}

fn find_manifest_root(dir: &Path) -> anyhow::Result<PathBuf> {
    if dir.join("plugin.toml").is_file() {
        return Ok(dir.to_path_buf());
    }
    let subdirs: Vec<PathBuf> = fs::read_dir(dir)?
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| p.is_dir())
        .collect();
    if subdirs.len() == 1 && subdirs[0].join("plugin.toml").is_file() {
        return Ok(subdirs[0].clone());
    }
    bail!("plugin bundle does not contain a plugin.toml manifest at root or top-level folder")
}

fn safe_rel_path(path: &Path) -> anyhow::Result<PathBuf> {
    let mut clean = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Normal(c) => clean.push(c),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                bail!("unsafe path in plugin archive: {}", path.display());
            }
        }
    }
    Ok(clean)
}

fn extract_tar_gz_safe(archive_path: &Path, dest: &Path) -> anyhow::Result<()> {
    let file = fs::File::open(archive_path)?;
    let gz = GzDecoder::new(file);
    let mut archive = tar::Archive::new(gz);
    for entry in archive.entries()? {
        let mut entry = entry?;
        let rel = safe_rel_path(&entry.path()?)?;
        if rel.as_os_str().is_empty() {
            continue;
        }
        let target = dest.join(rel);
        if entry.header().entry_type().is_dir() {
            fs::create_dir_all(&target)?;
        } else if entry.header().entry_type().is_file() {
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent)?;
            }
            entry.unpack(&target)?;
        }
    }
    Ok(())
}

fn extract_zip_safe(archive_path: &Path, dest: &Path) -> anyhow::Result<()> {
    let file = fs::File::open(archive_path)?;
    let mut zip = zip::ZipArchive::new(file)?;
    for i in 0..zip.len() {
        let mut entry = zip.by_index(i)?;
        let Some(enclosed) = entry.enclosed_name() else {
            bail!("unsafe path in ZIP plugin archive");
        };
        let target = dest.join(enclosed);
        if entry.is_dir() {
            fs::create_dir_all(&target)?;
        } else {
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent)?;
            }
            let mut out = fs::File::create(&target)?;
            std::io::copy(&mut entry, &mut out)?;
        }
    }
    Ok(())
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> anyhow::Result<()> {
    fs::create_dir_all(dst)?;
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let path = entry.path();
        let target = dst.join(entry.file_name());
        if path.is_dir() {
            copy_dir_recursive(&path, &target)?;
        } else if path.is_file() {
            fs::copy(&path, &target)?;
        }
    }
    Ok(())
}

/// Generate a complete, runnable plugin scaffold project in `dest`.
pub fn scaffold_plugin(name: &str, lang: ScaffoldLang, dest: &Path) -> anyhow::Result<()> {
    validate_plugin_dir_name(name)?;
    if dest.exists() && fs::read_dir(dest)?.next().is_some() {
        bail!("destination directory {} is not empty", dest.display());
    }
    fs::create_dir_all(dest)?;
    match lang {
        ScaffoldLang::RustWasm => scaffold_rust_wasm(name, dest),
        ScaffoldLang::RustExec => scaffold_rust_exec(name, dest),
        ScaffoldLang::Python => scaffold_python(name, dest),
        ScaffoldLang::Typescript => scaffold_typescript(name, dest),
        ScaffoldLang::Java => scaffold_java(name, dest),
    }
}

fn write_text(path: &Path, content: &str) -> anyhow::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut f = fs::File::create(path)?;
    f.write_all(content.as_bytes())?;
    Ok(())
}

fn scaffold_rust_wasm(name: &str, dest: &Path) -> anyhow::Result<()> {
    let crate_name = name.replace('-', "_");
    write_text(
        &dest.join("plugin.toml"),
        &format!(
            r#"api_version = "1"
name = "{name}"
version = "0.1.0"
description = "SliceStream universal WASI P2 plugin"
kind = "wasm"
enabled = true
wasm = "plugin.wasm"
hooks = ["route.decide", "http"]
timeout_secs = 5
fail_open = true
max_memory_mb = 64
max_fuel = 50000000

[config]
default_peer = "WORKSTATION1"
"#
        ),
    )?;
    write_text(
        &dest.join("Cargo.toml"),
        &format!(
            r#"[package]
name = "{name}"
version = "0.1.0"
edition = "2024"

[lib]
crate-type = ["cdylib"]

[dependencies]
serde = {{ version = "1", features = ["derive"] }}
serde_json = "1"
wit-bindgen = "0.42"
"#
        ),
    )?;
    write_text(
        &dest.join("src/lib.rs"),
        &format!(
            r#"//! Build with:
//!   rustup target add wasm32-wasip2
//!   cargo build --target wasm32-wasip2 --release
//!   cp target/wasm32-wasip2/release/{crate_name}.wasm ./plugin.wasm

wit_bindgen::generate!({{
    path: "wit/slicestream-plugin.wit",
    world: "slicestream-plugin",
}});

use exports::slicestream::plugin::handler::{{
    BeforeStoreDecision, Guest, HttpRequest, HttpResponse,
}};

struct Plugin;

impl Guest for Plugin {{
    fn init(_config_json: String) -> Result<(), String> {{
        Ok(())
    }}

    fn on_instance_stored(_event_json: String) -> Result<(), String> {{
        Ok(())
    }}

    fn on_study_stable(_event_json: String) -> Result<(), String> {{
        Ok(())
    }}

    fn on_deleted(_hook: String, _event_json: String) -> Result<(), String> {{
        Ok(())
    }}

    fn on_before_store(_meta_json: String) -> Result<BeforeStoreDecision, String> {{
        Ok(BeforeStoreDecision {{
            accept: true,
            status: 200,
            reason: None,
        }})
    }}

    fn on_route_decide(meta_json: String) -> Result<Vec<String>, String> {{
        let meta: serde_json::Value = serde_json::from_str(&meta_json).unwrap_or_default();
        if meta.get("modality").and_then(|v| v.as_str()) == Some("CT") {{
            Ok(vec!["WORKSTATION1".to_owned()])
        }} else {{
            Ok(Vec::new())
        }}
    }}

    fn handle_http(req: HttpRequest) -> Result<HttpResponse, String> {{
        let body = serde_json::json!({{
            "plugin": "{name}",
            "method": req.method,
            "subpath": req.subpath,
        }})
        .to_string();
        Ok(HttpResponse {{
            status: 200,
            headers: vec![("content-type".into(), "application/json".into())],
            body: body.into_bytes(),
        }})
    }}
}}

export!(Plugin);
"#
        ),
    )?;
    write_text(
        &dest.join("wit/slicestream-plugin.wit"),
        include_str!("../../../wit/slicestream-plugin.wit"),
    )?;
    Ok(())
}

fn scaffold_rust_exec(name: &str, dest: &Path) -> anyhow::Result<()> {
    write_text(
        &dest.join("plugin.toml"),
        &format!(
            r#"api_version = "1"
name = "{name}"
version = "0.1.0"
description = "SliceStream supervised native Rust plugin"
kind = "exec"
enabled = true
command = ["./{name}"]
hooks = ["instance.stored", "http"]
timeout_secs = 5
fail_open = true
restart_policy = "on_failure"
max_restarts = 5
"#
        ),
    )?;
    write_text(
        &dest.join("README.md"),
        &format!(
            "# {name}\n\nSupervised native plugin communicating over loopback HTTP (`127.0.0.1:0`).\nBind `127.0.0.1:0`, print `{{\"ready\":true,\"port\":<PORT>}}` to stdout, verify `X-Slicestream-Signature` with `SLICESTREAM_PLUGIN_SECRET`, and handle `/hooks/*`, `/http/*`, `/healthz`, and `/_shutdown`.\n"
        ),
    )?;
    Ok(())
}

fn scaffold_python(name: &str, dest: &Path) -> anyhow::Result<()> {
    write_text(
        &dest.join("plugin.toml"),
        &format!(
            r#"api_version = "1"
name = "{name}"
version = "0.1.0"
description = "SliceStream Python plugin"
kind = "exec"
enabled = true
command = ["python3", "plugin.py"]
hooks = ["instance.before_store", "instance.stored", "study.anonymized", "http"]
timeout_secs = 5
fail_open = true

[targets."x86_64-pc-windows-msvc"]
command = ["python", "plugin.py"]

[targets."aarch64-pc-windows-msvc"]
command = ["python", "plugin.py"]
"#
        ),
    )?;
    write_text(
        &dest.join("plugin.py"),
        &format!(
            r#"#!/usr/bin/env python3
"""Minimal zero-dependency SliceStream Python plugin ({name})."""

import hashlib
import hmac
import json
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

SECRET = os.environ.get("SLICESTREAM_PLUGIN_SECRET", "")


def verify_sig(body: bytes, header: str) -> bool:
    if not SECRET:
        return True
    expected = "sha256=" + hmac.new(SECRET.encode(), body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, header or "")


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        sys.stderr.write(f"[{name}] " + (fmt % args) + "\n")

    def _send_json(self, status: int, payload: dict):
        raw = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        if self.path == "/healthz":
            return self._send_json(200, {{"status": "ok", "plugin": "{name}"}})
        return self._send_json(200, {{"plugin": "{name}", "path": self.path}})

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length) if length > 0 else b""
        if not verify_sig(body, self.headers.get("X-Slicestream-Signature", "")):
            return self._send_json(401, {{"error": "invalid signature"}})
        if self.path == "/_shutdown":
            self._send_json(200, {{"stopping": True}})
            threading.Thread(target=self.server.shutdown, daemon=True).start()
            return
        if self.path == "/hooks/before-store":
            return self._send_json(200, {{"decision": "accept"}})
        return self._send_json(200, {{"ok": True}})


if __name__ == "__main__":
    host = os.environ.get("SLICESTREAM_PLUGIN_HOST", "127.0.0.1")
    port = int(os.environ.get("SLICESTREAM_PLUGIN_PORT", "0"))
    server = ThreadingHTTPServer((host, port), Handler)
    bound_port = server.server_address[1]
    print(json.dumps({{"ready": True, "port": bound_port}}), flush=True)
    server.serve_forever()
"#
        ),
    )?;
    Ok(())
}

fn scaffold_typescript(name: &str, dest: &Path) -> anyhow::Result<()> {
    write_text(
        &dest.join("plugin.toml"),
        &format!(
            r#"api_version = "1"
name = "{name}"
version = "0.1.0"
description = "SliceStream Node.js / TypeScript plugin"
kind = "exec"
enabled = true
command = ["node", "plugin.mjs"]
hooks = ["instance.stored", "study.deleted", "http"]
timeout_secs = 5
fail_open = true
"#
        ),
    )?;
    write_text(
        &dest.join("plugin.mjs"),
        &format!(
            r#"import http from "node:http";
import crypto from "node:crypto";

const SECRET = process.env.SLICESTREAM_PLUGIN_SECRET || "";

function verifySig(buf, header) {{
  if (!SECRET) return true;
  const expected = "sha256=" + crypto.createHmac("sha256", SECRET).update(buf).digest("hex");
  const a = Buffer.from(expected);
  const b = Buffer.from(header || "");
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}}

const server = http.createServer(async (req, res) => {{
  const chunks = [];
  for await (const c of req) chunks.push(c);
  const body = Buffer.concat(chunks);

  if (req.url === "/healthz") {{
    res.writeHead(200, {{ "content-type": "application/json" }});
    return res.end(JSON.stringify({{ status: "ok", plugin: "{name}" }}));
  }}
  if (req.method === "POST" && !verifySig(body, req.headers["x-slicestream-signature"])) {{
    res.writeHead(401, {{ "content-type": "application/json" }});
    return res.end(JSON.stringify({{ error: "invalid signature" }}));
  }}
  if (req.url === "/_shutdown") {{
    res.writeHead(200, {{ "content-type": "application/json" }});
    res.end(JSON.stringify({{ stopping: true }}));
    return server.close(() => process.exit(0));
  }}
  res.writeHead(200, {{ "content-type": "application/json" }});
  res.end(JSON.stringify({{ plugin: "{name}", url: req.url, method: req.method }}));
}});

const host = process.env.SLICESTREAM_PLUGIN_HOST || "127.0.0.1";
const port = Number(process.env.SLICESTREAM_PLUGIN_PORT || "0");
server.listen(port, host, () => {{
  const addr = server.address();
  process.stdout.write(JSON.stringify({{ ready: true, port: addr.port }}) + "\n");
}});
"#
        ),
    )?;
    Ok(())
}

fn scaffold_java(name: &str, dest: &Path) -> anyhow::Result<()> {
    write_text(
        &dest.join("plugin.toml"),
        &format!(
            r#"api_version = "1"
name = "{name}"
version = "0.1.0"
description = "SliceStream Java 11+ plugin"
kind = "exec"
enabled = true
command = ["java", "Plugin.java"]
hooks = [
  "instance.stored",
  "study.stable",
  "study.deleted",
  "study.anonymized",
  "http",
]
timeout_secs = 5
fail_open = true
"#
        ),
    )?;
    write_text(
        &dest.join("Plugin.java"),
        &format!(
            r#"import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.concurrent.Executors;

/**
 * Minimal zero-dependency Java 11+ SliceStream plugin ({name}).
 * Run directly with: java Plugin.java
 */
public class Plugin {{
    private static final String SECRET = System.getenv().getOrDefault("SLICESTREAM_PLUGIN_SECRET", "");

    private static boolean verifySignature(byte[] body, String header) {{
        if (SECRET.isEmpty()) return true;
        if (header == null || header.isEmpty()) return false;
        try {{
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(SECRET.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            byte[] digest = mac.doFinal(body);
            StringBuilder sb = new StringBuilder("sha256=");
            for (byte b : digest) sb.append(String.format("%02x", b));
            return MessageDigest.isEqual(
                sb.toString().getBytes(StandardCharsets.UTF_8),
                header.trim().getBytes(StandardCharsets.UTF_8)
            );
        }} catch (Exception e) {{
            return false;
        }}
    }}

    private static void sendJson(HttpExchange ex, int status, String json) throws IOException {{
        byte[] out = json.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.sendResponseHeaders(status, out.length);
        ex.getResponseBody().write(out);
        ex.close();
    }}

    public static void main(String[] args) throws Exception {{
        String host = System.getenv().getOrDefault("SLICESTREAM_PLUGIN_HOST", "127.0.0.1");
        int port = Integer.parseInt(System.getenv().getOrDefault("SLICESTREAM_PLUGIN_PORT", "0"));
        HttpServer server = HttpServer.create(new InetSocketAddress(host, port), 0);
        server.setExecutor(Executors.newCachedThreadPool());

        server.createContext("/", ex -> {{
            String path = ex.getRequestURI().getPath();
            String method = ex.getRequestMethod();
            if ("GET".equals(method) && "/healthz".equals(path)) {{
                sendJson(ex, 200, "{{\"status\":\"ok\",\"plugin\":\"{name}\"}}");
                return;
            }}
            byte[] body = ex.getRequestBody().readAllBytes();
            if (!verifySignature(body, ex.getRequestHeaders().getFirst("X-Slicestream-Signature"))) {{
                sendJson(ex, 401, "{{\"error\":\"invalid signature\"}}");
                return;
            }}
            if ("POST".equals(method) && "/_shutdown".equals(path)) {{
                sendJson(ex, 200, "{{\"stopping\":true}}");
                new Thread(() -> {{ server.stop(0); System.exit(0); }}).start();
                return;
            }}
            if (path.startsWith("/hooks/")) {{
                System.err.println("[{name}] hook " + path + ": " + new String(body, StandardCharsets.UTF_8));
                sendJson(ex, 200, "{{\"ok\":true}}");
                return;
            }}
            sendJson(ex, 200, "{{\"plugin\":\"{name}\",\"path\":\"" + path + "\"}}");
        }});

        server.start();
        int boundPort = server.getAddress().getPort();
        System.out.println("{{\"ready\":true,\"port\":" + boundPort + "}}");
        System.out.flush();
    }}
}}
"#
        ),
    )?;
    Ok(())
}
