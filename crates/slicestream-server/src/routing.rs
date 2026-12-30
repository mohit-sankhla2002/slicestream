//! Event-driven auto-routing engine (`[routing]`) and on-demand DIMSE peer
//! HTTP endpoints (`/api/routing/jobs`, `/api/peers/{ae_title}/echo`,
//! `/api/peers/{ae_title}/store`).

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use chrono::{SecondsFormat, Utc};
use futures_util::TryStreamExt;
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use serde::{Deserialize, Serialize};
use slicestream_dicomweb::Multipart;
use slicestream_dimse::{ScpConfig, build_client_config, echo_peer_tls, store_instances_tls};
use slicestream_store::{BlobKind, Ingestor, InstanceRef, RetrieveFilter, RoutingMatchContext};
use tokio::sync::Notify;
use tokio::sync::broadcast::error::RecvError;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::AppState;
use crate::events::EventBus;
use crate::plugins::{HOOK_ROUTE_DECIDE, PluginRegistry, RouteMeta};

/// Rule name recorded on `routing_jobs` enqueued dynamically by `route.decide` plugins.
pub const PLUGIN_ROUTE_RULE_NAME: &str = "plugin:route.decide";

/// Event trigger name for newly stored instances.
pub const EVENT_INSTANCE_STORED: &str = "instance.stored";
/// Event trigger name for studies marked stable.
pub const EVENT_STUDY_STABLE: &str = "study.stable";

/// Maximum jobs claimed per worker sweep.
const CLAIM_BATCH_SIZE: i64 = 16;
/// Periodic sweep interval for due retries.
const RETRY_POLL_INTERVAL: Duration = Duration::from_millis(500);
/// Base exponential backoff delay for failed routing jobs.
const BASE_BACKOFF_SECS: u64 = 2;
/// Maximum exponential backoff delay.
const MAX_BACKOFF_SECS: u64 = 300;
/// Grace period for in-flight routing tasks on shutdown.
const SHUTDOWN_DRAIN: Duration = Duration::from_secs(5);

/// Auto-routing engine configuration (`[routing]`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RoutingConfig {
    /// Enable the background event-driven auto-routing dispatcher.
    pub enabled: bool,
    /// Ordered list of auto-routing rules (`[[routing.rules]]`).
    pub rules: Vec<RoutingRule>,
}

/// One auto-routing rule under `[[routing.rules]]`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RoutingRule {
    /// Unique human-readable rule name recorded on `routing_jobs`.
    pub name: String,
    /// Trigger event: `"instance.stored"` or `"study.stable"`.
    pub on: String,
    /// Optional modality filter (e.g. `"CT"`, `"MR"`, supports `*`/`?` wildcards).
    pub modality: Option<String>,
    /// Optional Calling AE Title filter (e.g. `"CT01"`, supports `*`/`?` wildcards).
    pub calling_ae: Option<String>,
    /// Optional Study Description filter (case-insensitive substring or `*`/`?` wildcard).
    pub study_description: Option<String>,
    /// Destination DIMSE peer AE title (must appear in `[[dimse.move_destinations]]`).
    pub peer: Option<String>,
    /// Destination remote DICOMweb STOW-RS endpoint URL (e.g. `https://pacs.example.org/dicom-web/studies`).
    pub stow_url: Option<String>,
    /// Optional Bearer token sent to `stow_url`.
    pub stow_token: Option<String>,
    /// Retry count after an initial failed attempt (default 3 => 4 total attempts).
    pub max_retries: u32,
}

impl Default for RoutingRule {
    fn default() -> Self {
        Self {
            name: String::new(),
            on: EVENT_INSTANCE_STORED.to_owned(),
            modality: None,
            calling_ae: None,
            study_description: None,
            peer: None,
            stow_url: None,
            stow_token: None,
            max_retries: 3,
        }
    }
}

impl std::fmt::Debug for RoutingRule {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RoutingRule")
            .field("name", &self.name)
            .field("on", &self.on)
            .field("modality", &self.modality)
            .field("calling_ae", &self.calling_ae)
            .field("study_description", &self.study_description)
            .field("peer", &self.peer)
            .field("stow_url", &self.stow_url)
            .field(
                "stow_token",
                &self.stow_token.as_ref().map(|_| "<redacted>"),
            )
            .field("max_retries", &self.max_retries)
            .finish()
    }
}

impl RoutingRule {
    /// Target destination label stored in `routing_jobs.destination`.
    pub fn destination_label(&self) -> String {
        if let Some(peer) = self
            .peer
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            format!("peer:{peer}")
        } else if let Some(url) = self
            .stow_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            format!("stow:{url}")
        } else {
            "unknown".to_owned()
        }
    }
}

impl RoutingConfig {
    /// Validate all routing rules and cross-check DIMSE `peer` names against `dimse.move_destinations`.
    pub fn validate(&self, dimse: &ScpConfig) -> Result<(), String> {
        let mut seen_names = HashSet::new();
        for (idx, rule) in self.rules.iter().enumerate() {
            let name = rule.name.trim();
            if name.is_empty() {
                return Err(format!("[routing.rules[{idx}]] name must not be empty"));
            }
            if !seen_names.insert(name.to_owned()) {
                return Err(format!(
                    "[routing.rules[{idx}]] duplicate rule name {name:?}"
                ));
            }
            if !matches!(rule.on.as_str(), EVENT_INSTANCE_STORED | EVENT_STUDY_STABLE) {
                return Err(format!(
                    "[routing.rules[{idx}]] invalid trigger `on` {:?}; expected \"instance.stored\" or \"study.stable\"",
                    rule.on
                ));
            }
            let has_peer = rule.peer.as_deref().is_some_and(|s| !s.trim().is_empty());
            let has_stow = rule
                .stow_url
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty());
            match (has_peer, has_stow) {
                (true, true) => {
                    return Err(format!(
                        "[routing.rules[{idx}]] specify either `peer` or `stow_url`, not both"
                    ));
                }
                (false, false) => {
                    return Err(format!(
                        "[routing.rules[{idx}]] must specify either `peer` or `stow_url`"
                    ));
                }
                (true, false) => {
                    if self.enabled {
                        let peer = rule.peer.as_deref().unwrap().trim();
                        if dimse.move_destination(peer).is_none() {
                            return Err(format!(
                                "[routing.rules[{idx}]] peer {peer:?} is not configured in [[dimse.move_destinations]]"
                            ));
                        }
                    }
                }
                (false, true) => {
                    let url = rule.stow_url.as_deref().unwrap().trim();
                    let rest = url
                        .strip_prefix("http://")
                        .or_else(|| url.strip_prefix("https://"));
                    if !rest.is_some_and(|r| !r.is_empty() && !r.starts_with('/')) {
                        return Err(format!(
                            "[routing.rules[{idx}]] stow_url must start with http:// or https:// and name a host: {url:?}"
                        ));
                    }
                }
            }
        }
        Ok(())
    }
}

/// Evaluate whether `rule` matches `ctx` (all specified filters must match).
pub fn rule_matches(rule: &RoutingRule, ctx: &RoutingMatchContext) -> bool {
    if let Some(mod_pat) = rule
        .modality
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        && !ctx
            .modalities
            .iter()
            .any(|m| wildcard_match_ci(mod_pat, m.trim()))
    {
        return false;
    }

    if let Some(ae_pat) = rule
        .calling_ae
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        && !ctx
            .calling_aes
            .iter()
            .any(|ae| wildcard_match_ci(ae_pat, ae.trim()))
    {
        return false;
    }

    if let Some(desc_pat) = rule
        .study_description
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let Some(desc) = ctx.study_description.as_deref() else {
            return false;
        };
        let matched = if desc_pat.contains('*') || desc_pat.contains('?') {
            wildcard_match_ci(desc_pat, desc.trim())
        } else {
            desc.to_lowercase().contains(&desc_pat.to_lowercase())
        };
        if !matched {
            return false;
        }
    }

    true
}

/// Case-insensitive glob matcher supporting `*` (0+ chars) and `?` (single char).
fn wildcard_match_ci(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.to_lowercase().chars().collect();
    let t: Vec<char> = text.to_lowercase().chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_idx: Option<usize> = None;
    let mut match_ti = 0usize;

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_idx = Some(pi);
            match_ti = ti;
            pi += 1;
        } else if let Some(s) = star_idx {
            pi = s + 1;
            match_ti += 1;
            ti = match_ti;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

fn is_loopback_url(url: &str) -> bool {
    let rest = url
        .strip_prefix("http://")
        .or_else(|| url.strip_prefix("https://"))
        .unwrap_or("");
    let authority = rest.split('/').next().unwrap_or("");
    let host = if let Some(bracketed) = authority.strip_prefix('[') {
        bracketed.split(']').next().unwrap_or("")
    } else {
        authority.split(':').next().unwrap_or("")
    };
    host.eq_ignore_ascii_case("localhost") || host == "127.0.0.1" || host == "::1"
}

/// Subscribe to ingestor events synchronously and spawn the background
/// auto-routing dispatcher + job execution worker.
pub fn spawn_dispatcher(
    ingestor: Arc<Ingestor>,
    config: RoutingConfig,
    dimse: ScpConfig,
    shutdown: CancellationToken,
) -> JoinHandle<()> {
    spawn_dispatcher_with_plugins(ingestor, config, dimse, PluginRegistry::new(), shutdown)
}

/// Variant of [`spawn_dispatcher`] that also consults `plugins` declaring the
/// `"route.decide"` hook when instances are stored.
pub fn spawn_dispatcher_with_plugins(
    ingestor: Arc<Ingestor>,
    config: RoutingConfig,
    dimse: ScpConfig,
    plugins: PluginRegistry,
    shutdown: CancellationToken,
) -> JoinHandle<()> {
    spawn_dispatcher_with_plugins_and_events(
        ingestor,
        config,
        dimse,
        plugins,
        EventBus::new(),
        shutdown,
    )
}

/// Variant of [`spawn_dispatcher_with_plugins`] that also publishes
/// `routing.completed` and `routing.failed` events onto `events`.
pub fn spawn_dispatcher_with_plugins_and_events(
    ingestor: Arc<Ingestor>,
    config: RoutingConfig,
    dimse: ScpConfig,
    plugins: PluginRegistry,
    events: EventBus,
    shutdown: CancellationToken,
) -> JoinHandle<()> {
    spawn_dispatcher_with_backoff_and_plugins(
        ingestor,
        config,
        dimse,
        plugins,
        events,
        shutdown,
        Duration::from_secs(BASE_BACKOFF_SECS),
        RETRY_POLL_INTERVAL,
    )
}

/// Variant of [`spawn_dispatcher`] allowing custom backoff & poll intervals in tests.
pub fn spawn_dispatcher_with_backoff(
    ingestor: Arc<Ingestor>,
    config: RoutingConfig,
    dimse: ScpConfig,
    shutdown: CancellationToken,
    base_backoff: Duration,
    poll_interval: Duration,
) -> JoinHandle<()> {
    spawn_dispatcher_with_backoff_and_plugins(
        ingestor,
        config,
        dimse,
        PluginRegistry::new(),
        EventBus::new(),
        shutdown,
        base_backoff,
        poll_interval,
    )
}

#[allow(clippy::too_many_arguments)]
fn spawn_dispatcher_with_backoff_and_plugins(
    ingestor: Arc<Ingestor>,
    config: RoutingConfig,
    dimse: ScpConfig,
    plugins: PluginRegistry,
    events: EventBus,
    shutdown: CancellationToken,
    base_backoff: Duration,
    poll_interval: Duration,
) -> JoinHandle<()> {
    let mut stored_rx = ingestor.subscribe();
    let mut stable_rx = ingestor.subscribe_local_stable();

    tokio::spawn(async move {
        let notify = Arc::new(Notify::new());
        let rules = Arc::new(config.rules);
        let dimse = Arc::new(dimse);

        let worker_ingestor = Arc::clone(&ingestor);
        let worker_rules = Arc::clone(&rules);
        let worker_dimse = Arc::clone(&dimse);
        let worker_notify = Arc::clone(&notify);
        let worker_events = events.clone();
        let worker_shutdown = shutdown.clone();

        let worker = tokio::spawn(async move {
            run_worker(
                worker_ingestor,
                worker_rules,
                worker_dimse,
                worker_notify,
                worker_events,
                worker_shutdown,
                base_backoff,
                poll_interval,
            )
            .await;
        });

        let mut stored_open = true;
        let mut stable_open = true;
        while stored_open || stable_open {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                res = stored_rx.recv(), if stored_open => match res {
                    Ok(ev) => {
                        let has_static = rules.iter().any(|r| r.on == EVENT_INSTANCE_STORED);
                        let has_plugin = plugins.has_hook(HOOK_ROUTE_DECIDE);
                        if has_static || has_plugin {
                            enqueue_matching_for_instance(
                                &ingestor,
                                &rules,
                                &dimse,
                                &plugins,
                                &ev.series_instance_uid,
                                &ev.sop_instance_uid,
                                &notify,
                            ).await;
                        }
                    }
                    Err(RecvError::Lagged(n)) => {
                        tracing::warn!(missed = n, event = EVENT_INSTANCE_STORED, "routing dispatcher lagged");
                    }
                    Err(RecvError::Closed) => {
                        stored_open = false;
                    }
                },
                res = stable_rx.recv(), if stable_open => match res {
                    Ok(ev) => {
                        if rules.iter().any(|r| r.on == EVENT_STUDY_STABLE) {
                            enqueue_matching_for_study(
                                &ingestor,
                                &rules,
                                &ev.study_instance_uid,
                                &notify,
                            ).await;
                        }
                    }
                    Err(RecvError::Lagged(n)) => {
                        tracing::warn!(missed = n, event = EVENT_STUDY_STABLE, "routing dispatcher lagged");
                    }
                    Err(RecvError::Closed) => {
                        stable_open = false;
                    }
                },
            }
        }

        notify.notify_one();
        let _ = tokio::time::timeout(SHUTDOWN_DRAIN, worker).await;
    })
}

async fn enqueue_matching_for_instance(
    ingestor: &Ingestor,
    rules: &[RoutingRule],
    dimse: &ScpConfig,
    plugins: &PluginRegistry,
    series_uid: &str,
    sop_uid: &str,
    notify: &Notify,
) {
    let ctx = match ingestor.index().routing_context_for_instance(sop_uid).await {
        Ok(Some(ctx)) => ctx,
        Ok(None) => return,
        Err(e) => {
            tracing::warn!(error = %e, sop_uid, "failed to look up routing context for instance");
            return;
        }
    };
    let mut enqueued = false;
    for rule in rules.iter().filter(|r| r.on == EVENT_INSTANCE_STORED) {
        if rule_matches(rule, &ctx) {
            let max_attempts = i64::from(rule.max_retries) + 1;
            match ingestor
                .index()
                .enqueue_routing_job(
                    &rule.name,
                    "instance",
                    sop_uid,
                    &rule.destination_label(),
                    max_attempts,
                )
                .await
            {
                Ok(_) => enqueued = true,
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        rule = %rule.name,
                        sop_uid,
                        "failed to enqueue instance routing job"
                    );
                }
            }
        }
    }

    if plugins.has_hook(HOOK_ROUTE_DECIDE) {
        let study_uid = ingestor
            .index()
            .retrieve_instances(&RetrieveFilter {
                sop_uids: vec![sop_uid.to_owned()],
                ..RetrieveFilter::default()
            })
            .await
            .ok()
            .and_then(|mut v| v.pop())
            .map(|i| i.study_uid)
            .unwrap_or_default();
        let meta = RouteMeta {
            study_instance_uid: study_uid,
            series_instance_uid: series_uid.to_owned(),
            sop_instance_uid: sop_uid.to_owned(),
            modality: ctx.modalities.first().cloned(),
            patient_id: None,
            source: ctx.calling_aes.first().cloned(),
        };
        match plugins.decide_routes(&meta).await {
            Ok(targets) => {
                for target in targets {
                    // Match a configured static rule name first, else a DIMSE peer AE title,
                    // else an explicit `http://`/`https://` STOW-RS endpoint URL.
                    let (rule_name, destination, max_attempts) =
                        if let Some(rule) = rules.iter().find(|r| r.name == target) {
                            (
                                rule.name.clone(),
                                rule.destination_label(),
                                i64::from(rule.max_retries) + 1,
                            )
                        } else if dimse.move_destination(&target).is_some() {
                            (
                                PLUGIN_ROUTE_RULE_NAME.to_owned(),
                                format!("dimse:{target}"),
                                4,
                            )
                        } else if target.starts_with("http://") || target.starts_with("https://") {
                            (
                                PLUGIN_ROUTE_RULE_NAME.to_owned(),
                                format!("stow:{target}"),
                                4,
                            )
                        } else {
                            tracing::warn!(
                                target = %target,
                                sop_uid,
                                "ignoring unknown route.decide destination from plugin"
                            );
                            continue;
                        };
                    match ingestor
                        .index()
                        .enqueue_routing_job(
                            &rule_name,
                            "instance",
                            sop_uid,
                            &destination,
                            max_attempts,
                        )
                        .await
                    {
                        Ok(_) => enqueued = true,
                        Err(e) => {
                            tracing::warn!(
                                error = %e,
                                destination = %destination,
                                sop_uid,
                                "failed to enqueue plugin-decided routing job"
                            );
                        }
                    }
                }
            }
            Err(e) => {
                tracing::warn!(error = %e, sop_uid, "plugin route.decide failed");
            }
        }
    }

    if enqueued {
        notify.notify_one();
    }
}

async fn enqueue_matching_for_study(
    ingestor: &Ingestor,
    rules: &[RoutingRule],
    study_uid: &str,
    notify: &Notify,
) {
    let ctx = match ingestor.index().routing_context_for_study(study_uid).await {
        Ok(Some(ctx)) => ctx,
        Ok(None) => return,
        Err(e) => {
            tracing::warn!(error = %e, study_uid, "failed to look up routing context for study");
            return;
        }
    };
    let mut enqueued = false;
    for rule in rules.iter().filter(|r| r.on == EVENT_STUDY_STABLE) {
        if rule_matches(rule, &ctx) {
            let max_attempts = i64::from(rule.max_retries) + 1;
            match ingestor
                .index()
                .enqueue_routing_job(
                    &rule.name,
                    "study",
                    study_uid,
                    &rule.destination_label(),
                    max_attempts,
                )
                .await
            {
                Ok(_) => enqueued = true,
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        rule = %rule.name,
                        study_uid,
                        "failed to enqueue study routing job"
                    );
                }
            }
        }
    }
    if enqueued {
        notify.notify_one();
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_worker(
    ingestor: Arc<Ingestor>,
    rules: Arc<Vec<RoutingRule>>,
    dimse: Arc<ScpConfig>,
    notify: Arc<Notify>,
    events: EventBus,
    shutdown: CancellationToken,
    base_backoff: Duration,
    poll_interval: Duration,
) {
    let proxy_client = reqwest::Client::builder()
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    let direct_client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap_or_else(|_| proxy_client.clone());

    loop {
        if shutdown.is_cancelled() {
            break;
        }
        let jobs = match ingestor
            .index()
            .claim_due_routing_jobs(CLAIM_BATCH_SIZE)
            .await
        {
            Ok(j) => j,
            Err(e) => {
                tracing::warn!(error = %e, "failed to claim routing jobs");
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    _ = tokio::time::sleep(poll_interval) => continue,
                }
            }
        };

        if jobs.is_empty() {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                _ = notify.notified() => continue,
                _ = tokio::time::sleep(poll_interval) => continue,
            }
        }

        for job in jobs {
            let dynamic_rule;
            let rule = if let Some(rule) = rules.iter().find(|r| r.name == job.rule_name) {
                rule
            } else if job.rule_name == PLUGIN_ROUTE_RULE_NAME {
                if let Some(peer) = job.destination.strip_prefix("dimse:") {
                    dynamic_rule = RoutingRule {
                        name: job.rule_name.clone(),
                        peer: Some(peer.to_owned()),
                        ..RoutingRule::default()
                    };
                    &dynamic_rule
                } else if let Some(url) = job.destination.strip_prefix("stow:") {
                    dynamic_rule = RoutingRule {
                        name: job.rule_name.clone(),
                        stow_url: Some(url.to_owned()),
                        ..RoutingRule::default()
                    };
                    &dynamic_rule
                } else {
                    let reason =
                        format!("invalid plugin routing destination {:?}", job.destination);
                    let _ = ingestor
                        .index()
                        .fail_routing_job(job.id, &reason, None)
                        .await;
                    events.publish(
                        "routing.failed",
                        serde_json::json!({
                            "job_id": job.id,
                            "rule_name": job.rule_name,
                            "target_type": job.target_type,
                            "target_uid": job.target_uid,
                            "destination": job.destination,
                            "attempts": job.attempts,
                            "error": reason,
                        }),
                    );
                    continue;
                }
            } else {
                let reason = format!("routing rule {:?} no longer configured", job.rule_name);
                let _ = ingestor
                    .index()
                    .fail_routing_job(job.id, &reason, None)
                    .await;
                events.publish(
                    "routing.failed",
                    serde_json::json!({
                        "job_id": job.id,
                        "rule_name": job.rule_name,
                        "target_type": job.target_type,
                        "target_uid": job.target_uid,
                        "destination": job.destination,
                        "attempts": job.attempts,
                        "error": reason,
                    }),
                );
                continue;
            };

            let result = execute_routing_job(
                &ingestor,
                &dimse,
                rule,
                &job.target_type,
                &job.target_uid,
                &proxy_client,
                &direct_client,
            )
            .await;

            match result {
                Ok(()) => {
                    tracing::info!(
                        job_id = job.id,
                        rule = %job.rule_name,
                        target_type = %job.target_type,
                        target_uid = %job.target_uid,
                        destination = %job.destination,
                        "routing job completed"
                    );
                    if let Err(e) = ingestor.index().complete_routing_job(job.id).await {
                        tracing::warn!(error = %e, job_id = job.id, "failed to mark routing job completed");
                    }
                    events.publish(
                        "routing.completed",
                        serde_json::json!({
                            "job_id": job.id,
                            "rule_name": job.rule_name,
                            "target_type": job.target_type,
                            "target_uid": job.target_uid,
                            "destination": job.destination,
                            "attempts": job.attempts,
                        }),
                    );
                }
                Err(err) => {
                    let retry_at = if job.attempts < job.max_attempts {
                        let exp = u32::try_from(job.attempts.saturating_sub(1))
                            .unwrap_or(0)
                            .min(10);
                        let delay = base_backoff
                            .saturating_mul(1u32 << exp)
                            .min(Duration::from_secs(MAX_BACKOFF_SECS));
                        let ts = Utc::now()
                            + chrono::Duration::from_std(delay).unwrap_or_else(|_| {
                                chrono::Duration::seconds(MAX_BACKOFF_SECS as i64)
                            });
                        Some(ts.to_rfc3339_opts(SecondsFormat::Millis, true))
                    } else {
                        None
                    };
                    tracing::warn!(
                        job_id = job.id,
                        rule = %job.rule_name,
                        attempt = job.attempts,
                        max_attempts = job.max_attempts,
                        retry_at = ?retry_at,
                        error = %err,
                        "routing job attempt failed"
                    );
                    if let Err(e) = ingestor
                        .index()
                        .fail_routing_job(job.id, &err, retry_at.as_deref())
                        .await
                    {
                        tracing::warn!(error = %e, job_id = job.id, "failed to record routing job failure");
                    }
                    if retry_at.is_none() {
                        events.publish(
                            "routing.failed",
                            serde_json::json!({
                                "job_id": job.id,
                                "rule_name": job.rule_name,
                                "target_type": job.target_type,
                                "target_uid": job.target_uid,
                                "destination": job.destination,
                                "attempts": job.attempts,
                                "error": err,
                            }),
                        );
                    }
                }
            }
        }
    }
}

async fn execute_routing_job(
    ingestor: &Ingestor,
    dimse: &ScpConfig,
    rule: &RoutingRule,
    target_type: &str,
    target_uid: &str,
    proxy_client: &reqwest::Client,
    direct_client: &reqwest::Client,
) -> Result<(), String> {
    let filter = match target_type {
        "instance" => RetrieveFilter {
            sop_uids: vec![target_uid.to_owned()],
            ..RetrieveFilter::default()
        },
        "study" => RetrieveFilter {
            study_uids: vec![target_uid.to_owned()],
            ..RetrieveFilter::default()
        },
        other => return Err(format!("unsupported routing target_type {other:?}")),
    };

    let instances = ingestor
        .index()
        .retrieve_instances(&filter)
        .await
        .map_err(|e| format!("query instances: {e}"))?;
    if instances.is_empty() {
        return Err(format!(
            "no stored instances found for {target_type} {target_uid}"
        ));
    }

    if let Some(peer_ae) = rule
        .peer
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let dest = dimse.move_destination(peer_ae).ok_or_else(|| {
            format!("peer {peer_ae:?} not configured in [[dimse.move_destinations]]")
        })?;
        let tls_cfg = if dest.tls {
            Some(build_client_config(&dimse.tls).map_err(|e| e.to_string())?)
        } else {
            None
        };
        let timeout = Duration::from_secs(dimse.connect_timeout_secs.max(1));
        let report = store_instances_tls(
            &dimse.ae_title,
            &dest.ae_title,
            &dest.addr,
            timeout,
            ingestor.blobs(),
            &instances,
            tls_cfg,
        )
        .await
        .map_err(|e| format!("C-STORE SCU to {peer_ae} ({}) failed: {e}", dest.addr))?;
        if report.failed > 0 {
            return Err(format!(
                "C-STORE SCU to {peer_ae}: {} failed ({:?}), {} completed",
                report.failed, report.failed_uids, report.completed
            ));
        }
        return Ok(());
    }

    if let Some(stow_url) = rule
        .stow_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let client = if is_loopback_url(stow_url) {
            direct_client
        } else {
            proxy_client
        };
        return forward_stow_rs(
            client,
            stow_url,
            rule.stow_token.as_deref(),
            ingestor,
            &instances,
        )
        .await;
    }

    Err("routing rule has neither `peer` nor `stow_url`".to_owned())
}

/// Forward `instances` to a remote DICOMweb STOW-RS endpoint using `multipart/related`.
pub async fn forward_stow_rs(
    client: &reqwest::Client,
    stow_url: &str,
    stow_token: Option<&str>,
    ingestor: &Ingestor,
    instances: &[InstanceRef],
) -> Result<(), String> {
    let mp = Multipart::new();
    let content_type = mp.content_type("application/dicom");
    let mut body = Vec::new();
    for inst in instances {
        let (_, stream) = ingestor
            .blobs()
            .read_stream(&inst.blob, BlobKind::Dicom)
            .await
            .map_err(|e| format!("read blob {}: {e}", inst.sop_uid))?;
        body.extend_from_slice(&mp.part_header("application/dicom"));
        let chunks: Vec<axum::body::Bytes> = stream
            .try_collect()
            .await
            .map_err(|e| format!("stream blob {}: {e}", inst.sop_uid))?;
        for chunk in chunks {
            body.extend_from_slice(&chunk);
        }
    }
    body.extend_from_slice(&mp.close());

    let mut req = client
        .post(stow_url)
        .timeout(Duration::from_secs(60))
        .header(CONTENT_TYPE, content_type)
        .header(ACCEPT, "application/dicom+json");
    if let Some(token) = stow_token.map(str::trim).filter(|t| !t.is_empty()) {
        req = req.header(AUTHORIZATION, format!("Bearer {token}"));
    }

    let resp = req
        .body(body)
        .send()
        .await
        .map_err(|e| format!("STOW-RS request to {stow_url} failed: {e}"))?;
    let status = resp.status();
    if status == reqwest::StatusCode::OK || status == reqwest::StatusCode::CREATED {
        Ok(())
    } else {
        let err_body = resp.text().await.unwrap_or_default();
        Err(format!(
            "STOW-RS {stow_url} returned HTTP {status}: {}",
            err_body.chars().take(256).collect::<String>()
        ))
    }
}

// ---------------------------------------------------------------------------
// HTTP Endpoints
// ---------------------------------------------------------------------------

fn no_store(mut res: Response) -> Response {
    res.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    res
}

fn json_error(status: StatusCode, msg: impl Into<String>) -> Response {
    no_store(
        (
            status,
            Json(serde_json::json!({
                "error": msg.into(),
                "status": status.as_u16(),
            })),
        )
            .into_response(),
    )
}

/// Query parameters for `GET /api/routing/jobs`.
#[derive(Debug, Deserialize)]
pub struct RoutingJobsQuery {
    pub status: Option<String>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

/// `GET /api/routing/jobs`: list recent auto-routing jobs, newest first.
pub async fn list_routing_jobs(
    State(state): State<Arc<AppState>>,
    Query(q): Query<RoutingJobsQuery>,
) -> Response {
    let limit = q.limit.unwrap_or(50).clamp(1, 500);
    let offset = q.offset.unwrap_or(0).max(0);
    match state
        .ingestor
        .index()
        .list_routing_jobs(q.status.as_deref(), limit, offset)
        .await
    {
        Ok(rows) => no_store(Json(rows).into_response()),
        Err(e) => {
            tracing::error!("routing jobs query error: {e:#}");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

/// Response body for `POST /api/peers/{ae_title}/echo`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerEchoResponse {
    pub ae_title: String,
    pub addr: String,
    pub tls: bool,
    pub status: String,
    pub latency_ms: u64,
}

/// `POST /api/peers/{ae_title}/echo`: run a DICOM C-ECHO SCU connectivity check
/// against a configured peer in `[[dimse.move_destinations]]`.
pub async fn peer_echo(
    State(state): State<Arc<AppState>>,
    Path(ae_title): Path<String>,
) -> Response {
    let dimse = &state.prod.dimse;
    let Some(dest) = dimse.move_destination(&ae_title) else {
        return json_error(
            StatusCode::NOT_FOUND,
            format!("unknown DIMSE peer {ae_title:?}"),
        );
    };
    let tls_cfg = if dest.tls {
        match build_client_config(&dimse.tls) {
            Ok(cfg) => Some(cfg),
            Err(e) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        }
    } else {
        None
    };

    let timeout = Duration::from_secs(dimse.connect_timeout_secs.max(1));
    let started = Instant::now();
    match echo_peer_tls(
        &dimse.ae_title,
        &dest.ae_title,
        &dest.addr,
        timeout,
        tls_cfg,
    )
    .await
    {
        Ok(()) => no_store(
            Json(PeerEchoResponse {
                ae_title: dest.ae_title.clone(),
                addr: dest.addr.clone(),
                tls: dest.tls,
                status: "ok".to_owned(),
                latency_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            })
            .into_response(),
        ),
        Err(e) => json_error(StatusCode::BAD_GATEWAY, format!("C-ECHO failed: {e}")),
    }
}

/// Request body for `POST /api/peers/{ae_title}/store`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerStoreRequest {
    pub study_uid: Option<String>,
    pub series_uid: Option<String>,
    pub sop_uid: Option<String>,
}

/// Response body for `POST /api/peers/{ae_title}/store`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerStoreResponse {
    pub ae_title: String,
    pub addr: String,
    pub completed: u16,
    pub failed: u16,
    pub warning: u16,
    pub failed_uids: Vec<String>,
}

/// `POST /api/peers/{ae_title}/store`: push stored DICOM instances matching
/// `studyUid`, `seriesUid`, and/or `sopUid` to a configured DIMSE peer via C-STORE SCU.
pub async fn peer_store(
    State(state): State<Arc<AppState>>,
    Path(ae_title): Path<String>,
    Json(req): Json<PeerStoreRequest>,
) -> Response {
    let dimse = &state.prod.dimse;
    let Some(dest) = dimse.move_destination(&ae_title) else {
        return json_error(
            StatusCode::NOT_FOUND,
            format!("unknown DIMSE peer {ae_title:?}"),
        );
    };

    let clean = |v: Option<String>| -> Vec<String> {
        v.map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .into_iter()
            .collect()
    };
    let filter = RetrieveFilter {
        patient_ids: Vec::new(),
        study_uids: clean(req.study_uid),
        series_uids: clean(req.series_uid),
        sop_uids: clean(req.sop_uid),
    };
    if filter.study_uids.is_empty() && filter.series_uids.is_empty() && filter.sop_uids.is_empty() {
        return json_error(
            StatusCode::BAD_REQUEST,
            "at least one of studyUid, seriesUid, or sopUid is required",
        );
    }

    let instances = match state.ingestor.index().retrieve_instances(&filter).await {
        Ok(list) => list,
        Err(e) => {
            tracing::error!("peer store retrieve error: {e:#}");
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
    };
    if instances.is_empty() {
        return json_error(StatusCode::NOT_FOUND, "no matching instances found");
    }

    let tls_cfg = if dest.tls {
        match build_client_config(&dimse.tls) {
            Ok(cfg) => Some(cfg),
            Err(e) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        }
    } else {
        None
    };

    let timeout = Duration::from_secs(dimse.connect_timeout_secs.max(1));
    match store_instances_tls(
        &dimse.ae_title,
        &dest.ae_title,
        &dest.addr,
        timeout,
        state.ingestor.blobs(),
        &instances,
        tls_cfg,
    )
    .await
    {
        Ok(report) => {
            let status = if report.failed == 0 {
                StatusCode::OK
            } else {
                StatusCode::BAD_GATEWAY
            };
            no_store(
                (
                    status,
                    Json(PeerStoreResponse {
                        ae_title: dest.ae_title.clone(),
                        addr: dest.addr.clone(),
                        completed: report.completed,
                        failed: report.failed,
                        warning: report.warning,
                        failed_uids: report.failed_uids,
                    }),
                )
                    .into_response(),
            )
        }
        Err(e) => json_error(StatusCode::BAD_GATEWAY, format!("C-STORE failed: {e}")),
    }
}

#[cfg(test)]
mod tests {
    use slicestream_dimse::MoveDestination;

    use super::*;

    #[test]
    fn rule_matching_filters_modality_calling_ae_and_study_description() {
        let ctx = RoutingMatchContext {
            modalities: vec!["CT".into(), "SR".into()],
            calling_aes: vec!["CT_SCANNER_01".into()],
            study_description: Some("CT Chest With Contrast".into()),
        };

        let all_match = RoutingRule {
            name: "r1".into(),
            modality: Some("ct".into()),
            calling_ae: Some("CT_SCANNER_*".into()),
            study_description: Some("chest".into()),
            peer: Some("ARCHIVE".into()),
            ..RoutingRule::default()
        };
        assert!(rule_matches(&all_match, &ctx));

        let wildcard_desc = RoutingRule {
            name: "r2".into(),
            study_description: Some("*contrast".into()),
            peer: Some("ARCHIVE".into()),
            ..RoutingRule::default()
        };
        assert!(rule_matches(&wildcard_desc, &ctx));

        let wrong_modality = RoutingRule {
            name: "r3".into(),
            modality: Some("MR".into()),
            peer: Some("ARCHIVE".into()),
            ..RoutingRule::default()
        };
        assert!(!rule_matches(&wrong_modality, &ctx));

        let wrong_ae = RoutingRule {
            name: "r4".into(),
            calling_ae: Some("MR_SCANNER".into()),
            peer: Some("ARCHIVE".into()),
            ..RoutingRule::default()
        };
        assert!(!rule_matches(&wrong_ae, &ctx));

        let wrong_desc = RoutingRule {
            name: "r5".into(),
            study_description: Some("Brain".into()),
            peer: Some("ARCHIVE".into()),
            ..RoutingRule::default()
        };
        assert!(!rule_matches(&wrong_desc, &ctx));
    }

    #[test]
    fn routing_config_validation() {
        let dimse = ScpConfig {
            move_destinations: vec![MoveDestination {
                ae_title: "ARCHIVE".into(),
                addr: "127.0.0.1:11113".into(),
                tls: false,
            }],
            ..ScpConfig::default()
        };

        let valid = RoutingConfig {
            enabled: true,
            rules: vec![
                RoutingRule {
                    name: "to-archive".into(),
                    on: "instance.stored".into(),
                    modality: Some("CT".into()),
                    peer: Some("ARCHIVE".into()),
                    ..RoutingRule::default()
                },
                RoutingRule {
                    name: "to-cloud".into(),
                    on: "study.stable".into(),
                    stow_url: Some("https://cloud.example.org/dicom-web/studies".into()),
                    stow_token: Some("secret-token".into()),
                    ..RoutingRule::default()
                },
            ],
        };
        assert!(valid.validate(&dimse).is_ok());

        // Redacts stow_token in Debug output.
        let dbg = format!("{:?}", valid.rules[1]);
        assert!(!dbg.contains("secret-token"), "{dbg}");

        // Rejects unknown peer when enabled.
        let unknown_peer = RoutingConfig {
            enabled: true,
            rules: vec![RoutingRule {
                name: "bad-peer".into(),
                peer: Some("NO_SUCH_PEER".into()),
                ..RoutingRule::default()
            }],
        };
        assert!(unknown_peer.validate(&dimse).is_err());

        // Rejects setting both peer and stow_url.
        let both = RoutingConfig {
            enabled: true,
            rules: vec![RoutingRule {
                name: "both".into(),
                peer: Some("ARCHIVE".into()),
                stow_url: Some("https://cloud.example.org/dicom-web/studies".into()),
                ..RoutingRule::default()
            }],
        };
        assert!(both.validate(&dimse).is_err());

        // Rejects invalid `on` event name.
        let bad_on = RoutingConfig {
            enabled: true,
            rules: vec![RoutingRule {
                name: "bad-on".into(),
                on: "study.deleted".into(),
                peer: Some("ARCHIVE".into()),
                ..RoutingRule::default()
            }],
        };
        assert!(bad_on.validate(&dimse).is_err());
    }
}
