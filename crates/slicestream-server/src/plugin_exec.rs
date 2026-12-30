//! Managed subprocess (`kind = "exec"`) plugin driver.
//!
//! Spawns a local executable (native binary, Python script, Node/TS entrypoint)
//! on an ephemeral loopback HTTP port (`127.0.0.1:0`) with a per-session HMAC
//! signing secret, monitors stdout for the single-line JSON readiness handshake:
//!
//! ```json
//! {"ready": true, "port": 54321}
//! ```
//!
//! and supervises restarts with exponential backoff while keeping process
//! termination clean across Linux, macOS, and Windows.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use axum::extract::Request;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use rand::RngCore;
use serde::Deserialize;
use slicestream_store::{DeletedEvent, StoredEvent, StudyStableEvent};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::events::ServerEvent;
use crate::plugins::{
    BeforeStoreDecision, BeforeStoreMeta, BoxFuture, HttpPlugin, Plugin, PluginConfig,
    PluginHealth, PluginKind, PluginWsTarget, RestartPolicy, RouteMeta,
};
use crate::webhooks::sign_payload;

const MIN_RESTART_BACKOFF: Duration = Duration::from_secs(1);
const MAX_RESTART_BACKOFF: Duration = Duration::from_secs(30);
const SHUTDOWN_GRACE: Duration = Duration::from_secs(2);

#[derive(Debug, Deserialize)]
struct ReadyHandshake {
    ready: bool,
    port: u16,
}

#[derive(Debug, Clone)]
enum SupervisorState {
    Starting,
    Running {
        port: u16,
        pid: Option<u32>,
        http: Arc<HttpPlugin>,
    },
    Restarting {
        reason: String,
    },
    Stopped {
        reason: String,
    },
}

struct ExecInner {
    name: String,
    hooks: Vec<String>,
    command: Vec<String>,
    working_dir: Option<PathBuf>,
    env: BTreeMap<String, String>,
    secret: String,
    timeout: Duration,
    restart_policy: RestartPolicy,
    max_restarts: u32,
    config_json: String,
    api_base_url: Option<String>,
    state: RwLock<SupervisorState>,
    restarts: AtomicU64,
    ready_notify: Notify,
}

/// Supervised out-of-process executable plugin communicating over loopback HTTP.
pub struct ExecPlugin {
    inner: Arc<ExecInner>,
}

impl std::fmt::Debug for ExecPlugin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExecPlugin")
            .field("name", &self.inner.name)
            .field("command", &self.inner.command)
            .field("restarts", &self.inner.restarts.load(Ordering::Relaxed))
            .finish()
    }
}

fn generate_ephemeral_secret() -> String {
    let mut bytes = [0u8; 32];
    rand::rng().fill_bytes(&mut bytes);
    format!("plgsec_{}", hex::encode(bytes))
}

impl ExecPlugin {
    /// Construct and spawn the background supervisor for `config`.
    pub fn spawn(
        config: &PluginConfig,
        api_base_url: Option<String>,
        shutdown: CancellationToken,
    ) -> Self {
        let secret = config
            .secret
            .clone()
            .unwrap_or_else(generate_ephemeral_secret);
        let config_json = serde_json::to_string(&config.config).unwrap_or_else(|_| "{}".to_owned());
        let inner = Arc::new(ExecInner {
            name: config.name.clone(),
            hooks: config.hooks.clone(),
            command: config.command.clone(),
            working_dir: config.working_dir.clone(),
            env: config.env.clone(),
            secret,
            timeout: Duration::from_secs(config.timeout_secs.max(1)),
            restart_policy: config.restart_policy,
            max_restarts: config.max_restarts,
            config_json,
            api_base_url,
            state: RwLock::new(SupervisorState::Starting),
            restarts: AtomicU64::new(0),
            ready_notify: Notify::new(),
        });

        let sup_inner = Arc::clone(&inner);
        tokio::spawn(async move {
            supervise_loop(sup_inner, shutdown).await;
        });

        Self { inner }
    }

    /// Wait until the plugin reaches the `Running` state (or fails/times out).
    pub async fn wait_ready(&self, timeout: Duration) -> Result<(), String> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            {
                let guard = self.inner.state.read().unwrap_or_else(|p| p.into_inner());
                match &*guard {
                    SupervisorState::Running { .. } => return Ok(()),
                    SupervisorState::Stopped { reason } => return Err(reason.clone()),
                    SupervisorState::Starting | SupervisorState::Restarting { .. } => {}
                }
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(format!(
                    "exec plugin {:?} did not become ready within {}s",
                    self.inner.name,
                    timeout.as_secs()
                ));
            }
            let _ = tokio::time::timeout(
                remaining.min(Duration::from_millis(100)),
                self.inner.ready_notify.notified(),
            )
            .await;
        }
    }

    async fn active_http(&self) -> Result<Arc<HttpPlugin>, String> {
        // Fast path: already running.
        if let Some(http) = self.current_http() {
            return Ok(http);
        }
        // Give a freshly starting or restarting child a short window to report ready.
        let wait = self.inner.timeout.min(Duration::from_secs(5));
        self.wait_ready(wait).await?;
        self.current_http()
            .ok_or_else(|| format!("exec plugin {:?} is not running", self.inner.name))
    }

    fn current_http(&self) -> Option<Arc<HttpPlugin>> {
        let guard = self.inner.state.read().unwrap_or_else(|p| p.into_inner());
        match &*guard {
            SupervisorState::Running { http, .. } => Some(Arc::clone(http)),
            _ => None,
        }
    }
}

async fn supervise_loop(inner: Arc<ExecInner>, shutdown: CancellationToken) {
    let mut backoff = MIN_RESTART_BACKOFF;
    let mut consecutive_failures: u32 = 0;

    loop {
        if shutdown.is_cancelled() {
            set_state(
                &inner,
                SupervisorState::Stopped {
                    reason: "shutdown".into(),
                },
            );
            return;
        }

        let spawn_result = spawn_once(&inner).await;
        let (mut child, port, stderr_task) = match spawn_result {
            Ok(started) => {
                consecutive_failures = 0;
                backoff = MIN_RESTART_BACKOFF;
                started
            }
            Err(err) => {
                tracing::warn!(plugin = %inner.name, error = %err, "exec plugin failed to start");
                consecutive_failures = consecutive_failures.saturating_add(1);
                if inner.restart_policy == RestartPolicy::Never
                    || consecutive_failures > inner.max_restarts
                {
                    set_state(&inner, SupervisorState::Stopped { reason: err });
                    return;
                }
                inner.restarts.fetch_add(1, Ordering::Relaxed);
                set_state(&inner, SupervisorState::Restarting { reason: err });
                tokio::select! {
                    _ = shutdown.cancelled() => {
                        set_state(&inner, SupervisorState::Stopped { reason: "shutdown".into() });
                        return;
                    }
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(MAX_RESTART_BACKOFF);
                continue;
            }
        };

        let pid = child.id();
        let http = Arc::new(HttpPlugin::from_config(&PluginConfig {
            name: inner.name.clone(),
            kind: PluginKind::Http,
            enabled: true,
            url: format!("http://127.0.0.1:{port}"),
            hooks: inner.hooks.clone(),
            secret: Some(inner.secret.clone()),
            timeout_secs: inner.timeout.as_secs().max(1),
            fail_open: true,
            ..PluginConfig::default()
        }));

        tracing::info!(plugin = %inner.name, port, ?pid, "exec plugin ready");
        set_state(
            &inner,
            SupervisorState::Running {
                port,
                pid,
                http: Arc::clone(&http),
            },
        );

        let exit_reason = tokio::select! {
            _ = shutdown.cancelled() => {
                graceful_stop(&inner, &mut child, port).await;
                stderr_task.abort();
                set_state(&inner, SupervisorState::Stopped { reason: "shutdown".into() });
                return;
            }
            status = child.wait() => {
                stderr_task.abort();
                match status {
                    Ok(s) => format!("exited with {s}"),
                    Err(e) => format!("wait error: {e}"),
                }
            }
        };

        tracing::warn!(plugin = %inner.name, reason = %exit_reason, "exec plugin exited");
        consecutive_failures = consecutive_failures.saturating_add(1);
        if inner.restart_policy == RestartPolicy::Never || consecutive_failures > inner.max_restarts
        {
            set_state(
                &inner,
                SupervisorState::Stopped {
                    reason: exit_reason,
                },
            );
            return;
        }
        inner.restarts.fetch_add(1, Ordering::Relaxed);
        set_state(
            &inner,
            SupervisorState::Restarting {
                reason: exit_reason,
            },
        );
        tokio::select! {
            _ = shutdown.cancelled() => {
                set_state(&inner, SupervisorState::Stopped { reason: "shutdown".into() });
                return;
            }
            _ = tokio::time::sleep(backoff) => {}
        }
        backoff = (backoff * 2).min(MAX_RESTART_BACKOFF);
    }
}

fn set_state(inner: &ExecInner, next: SupervisorState) {
    let mut guard = inner.state.write().unwrap_or_else(|p| p.into_inner());
    *guard = next;
    drop(guard);
    inner.ready_notify.notify_waiters();
}

async fn spawn_once(
    inner: &ExecInner,
) -> Result<(Child, u16, tokio::task::JoinHandle<()>), String> {
    let Some((program, args)) = inner.command.split_first() else {
        return Err("empty plugin command".into());
    };
    let mut cmd = Command::new(program);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .env("SLICESTREAM_PLUGIN_NAME", &inner.name)
        .env("SLICESTREAM_PLUGIN_HOST", "127.0.0.1")
        .env("SLICESTREAM_PLUGIN_PORT", "0")
        .env("SLICESTREAM_PLUGIN_SECRET", &inner.secret)
        .env("SLICESTREAM_PLUGIN_CONFIG", &inner.config_json);
    if let Some(api_url) = &inner.api_base_url {
        cmd.env("SLICESTREAM_API_URL", api_url);
    }
    if let Some(dir) = &inner.working_dir {
        cmd.current_dir(dir);
    }
    for (k, v) in &inner.env {
        cmd.env(k, v);
    }

    let mut child = cmd
        .spawn()
        .map_err(|e| format!("spawning {program:?}: {e}"))?;

    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| "plugin stdout pipe unavailable".to_owned())?;
    let stderr = child.stderr.take();
    let stderr_name = inner.name.clone();
    let stderr_task = tokio::spawn(async move {
        if let Some(stderr) = stderr {
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                tracing::debug!(plugin = %stderr_name, stream = "stderr", "{line}");
            }
        }
    });

    let startup_timeout = inner.timeout.max(Duration::from_secs(10));
    let mut stdout_lines = BufReader::new(stdout).lines();
    let ready_res = tokio::time::timeout(startup_timeout, async {
        while let Ok(Some(line)) = stdout_lines.next_line().await {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Ok(hs) = serde_json::from_str::<ReadyHandshake>(trimmed)
                && hs.ready
                && hs.port > 0
            {
                return Ok(hs.port);
            }
            tracing::debug!(plugin = %inner.name, stream = "stdout", "{trimmed}");
        }
        Err("plugin closed stdout before sending ready handshake".to_owned())
    })
    .await;

    let port = match ready_res {
        Ok(Ok(port)) => port,
        Ok(Err(e)) => {
            let _ = child.kill().await;
            stderr_task.abort();
            return Err(e);
        }
        Err(_) => {
            let _ = child.kill().await;
            stderr_task.abort();
            return Err(format!(
                "timed out after {}s waiting for ready handshake",
                startup_timeout.as_secs()
            ));
        }
    };

    // Keep draining stdout in the background so the child never blocks on a full pipe.
    let stdout_name = inner.name.clone();
    tokio::spawn(async move {
        while let Ok(Some(line)) = stdout_lines.next_line().await {
            tracing::debug!(plugin = %stdout_name, stream = "stdout", "{line}");
        }
    });

    Ok((child, port, stderr_task))
}

async fn graceful_stop(inner: &ExecInner, child: &mut Child, port: u16) {
    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    let body = b"{}";
    let _ = client
        .post(format!("http://127.0.0.1:{port}/_shutdown"))
        .timeout(Duration::from_millis(750))
        .header("x-slicestream-plugin", &inner.name)
        .header("x-slicestream-signature", sign_payload(&inner.secret, body))
        .body(body.to_vec())
        .send()
        .await;

    if tokio::time::timeout(SHUTDOWN_GRACE, child.wait())
        .await
        .is_err()
    {
        let _ = child.kill().await;
        let _ = child.wait().await;
    }
}

impl Plugin for ExecPlugin {
    fn name(&self) -> &str {
        &self.inner.name
    }

    fn kind(&self) -> &str {
        PluginKind::Exec.as_str()
    }

    fn hooks(&self) -> Vec<String> {
        self.inner.hooks.clone()
    }

    fn on_instance_stored<'a>(
        &'a self,
        event: &'a StoredEvent,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let http = self.active_http().await?;
            http.on_instance_stored(event).await
        })
    }

    fn on_study_stable<'a>(
        &'a self,
        event: &'a StudyStableEvent,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let http = self.active_http().await?;
            http.on_study_stable(event).await
        })
    }

    fn on_deleted<'a>(&'a self, event: &'a DeletedEvent) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let http = self.active_http().await?;
            http.on_deleted(event).await
        })
    }

    fn on_event<'a>(
        &'a self,
        event: &'a str,
        data: &'a serde_json::Value,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let http = self.active_http().await?;
            http.on_event(event, data).await
        })
    }

    fn on_server_event<'a>(&'a self, event: &'a ServerEvent) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let http = self.active_http().await?;
            http.on_server_event(event).await
        })
    }

    fn ws_target<'a>(
        &'a self,
        subpath: &'a str,
        query: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Option<PluginWsTarget>, String>> {
        Box::pin(async move {
            let http = self.active_http().await?;
            http.ws_target(subpath, query).await
        })
    }

    fn on_before_store<'a>(
        &'a self,
        meta: &'a BeforeStoreMeta,
    ) -> BoxFuture<'a, Result<BeforeStoreDecision, String>> {
        Box::pin(async move {
            let http = self.active_http().await?;
            http.on_before_store(meta).await
        })
    }

    fn on_route_decide<'a>(
        &'a self,
        meta: &'a RouteMeta,
    ) -> BoxFuture<'a, Result<Vec<String>, String>> {
        Box::pin(async move {
            let http = self.active_http().await?;
            http.on_route_decide(meta).await
        })
    }

    fn handle_http<'a>(&'a self, subpath: &'a str, req: Request) -> BoxFuture<'a, Response> {
        Box::pin(async move {
            match self.active_http().await {
                Ok(http) => http.handle_http(subpath, req).await,
                Err(msg) => (StatusCode::SERVICE_UNAVAILABLE, msg).into_response(),
            }
        })
    }

    fn health<'a>(&'a self) -> BoxFuture<'a, PluginHealth> {
        Box::pin(async move {
            let restarts = self.inner.restarts.load(Ordering::Relaxed);
            let snapshot = self
                .inner
                .state
                .read()
                .unwrap_or_else(|p| p.into_inner())
                .clone();
            match snapshot {
                SupervisorState::Running { port, pid, .. } => PluginHealth {
                    name: self.inner.name.clone(),
                    kind: PluginKind::Exec.as_str().to_owned(),
                    status: "healthy".into(),
                    detail: Some(format!(
                        "running on 127.0.0.1:{port} (pid {})",
                        pid.map_or_else(|| "unknown".into(), |p| p.to_string())
                    )),
                    restarts,
                },
                SupervisorState::Starting => PluginHealth {
                    name: self.inner.name.clone(),
                    kind: PluginKind::Exec.as_str().to_owned(),
                    status: "degraded".into(),
                    detail: Some("starting".into()),
                    restarts,
                },
                SupervisorState::Restarting { reason } => PluginHealth {
                    name: self.inner.name.clone(),
                    kind: PluginKind::Exec.as_str().to_owned(),
                    status: "degraded".into(),
                    detail: Some(format!("restarting: {reason}")),
                    restarts,
                },
                SupervisorState::Stopped { reason } => PluginHealth {
                    name: self.inner.name.clone(),
                    kind: PluginKind::Exec.as_str().to_owned(),
                    status: "unhealthy".into(),
                    detail: Some(format!("stopped: {reason}")),
                    restarts,
                },
            }
        })
    }
}
