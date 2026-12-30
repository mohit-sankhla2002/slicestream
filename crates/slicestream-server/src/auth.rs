//! Bearer authentication (`[auth]`): OIDC/JWT verification (RS256 and ES256
//! against the issuer's JWKS, HS256 against a shared secret), static API
//! tokens, and a reader / writer / admin route policy.
//!
//! With `[auth] enabled = false` (the default) [`auth_middleware`] passes
//! every request through untouched, so `[http] stow_token` keeps working as
//! before.

use std::collections::BTreeSet;
use std::net::IpAddr;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::extract::Request;
use axum::http::uri::PathAndQuery;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, Mac};
use ring::signature::{
    ECDSA_P256_SHA256_FIXED, RSA_PKCS1_2048_8192_SHA256, RsaPublicKeyComponents, UnparsedPublicKey,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::Sha256;
use subtle::ConstantTimeEq;

use crate::config::HttpConfig;
use crate::prod::{AuthFailure, Principal};

/// JWS algorithms this server can verify.
const SUPPORTED_ALGS: [&str; 3] = ["RS256", "ES256", "HS256"];
/// Least time between two JWKS refetches caused by an unknown `kid`.
const MIN_FORCED_REFRESH: Duration = Duration::from_secs(30);
/// Least time between two JWKS fetch attempts for an empty or stale cache
/// (throttles retries while the identity provider is down).
const MIN_RETRY: Duration = Duration::from_secs(5);
/// Timeout of one discovery or JWKS request.
const FETCH_TIMEOUT: Duration = Duration::from_secs(10);
/// Largest discovery document or JWKS accepted, in bytes.
const MAX_DOC_BYTES: usize = 1 << 20;
/// `realm` of every `WWW-Authenticate` challenge.
const REALM: &str = "slicestream";

/// Authentication settings (`[auth]`). Every field has a default, so
/// `[auth]` may be empty; auth stays off until `enabled = true`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AuthConfig {
    /// Require a bearer token on every non-public route.
    pub enabled: bool,
    /// OIDC issuer URL; checked against the `iss` claim, and its
    /// `/.well-known/openid-configuration` names the JWKS when `jwks_url`
    /// is unset.
    pub issuer: Option<String>,
    /// Expected `aud` claim (string or array). Unset: not checked.
    pub audience: Option<String>,
    /// JWKS URL, overriding discovery through `issuer`.
    pub jwks_url: Option<String>,
    /// Seconds a fetched JWKS is used before it is fetched again (at least 1).
    pub jwks_cache_secs: u64,
    /// Seconds of leeway on `exp` and `nbf`.
    pub clock_skew_secs: u64,
    /// Static bearer tokens (API keys) for service callers.
    pub static_tokens: Vec<StaticToken>,
    /// Serve `/healthz`, `/readyz`, `/openapi.json` and the static web files
    /// without a token.
    pub allow_anonymous_health: bool,
    /// Accepted JWS `alg` values, a subset of `RS256`, `ES256`, `HS256`.
    pub allowed_algs: Vec<String>,
    /// Shared secret for HS256 tokens (at least 32 bytes). Unset: HS256
    /// tokens are refused.
    pub hs256_secret: Option<String>,
    /// Claim holding the roles: a top-level name (namespaced names such as
    /// `https://example.org/roles` work) or a dotted path. Keycloak
    /// `realm_access.roles` and the `scope` claim (`slicestream:read`,
    /// `slicestream:write`, `slicestream:admin`) are always read as well.
    pub roles_claim: String,
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            issuer: None,
            audience: None,
            jwks_url: None,
            jwks_cache_secs: 300,
            clock_skew_secs: 60,
            static_tokens: Vec::new(),
            allow_anonymous_health: true,
            allowed_algs: SUPPORTED_ALGS.iter().map(|s| (*s).to_owned()).collect(),
            hs256_secret: None,
            roles_claim: "roles".to_owned(),
        }
    }
}

impl std::fmt::Debug for AuthConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthConfig")
            .field("enabled", &self.enabled)
            .field("issuer", &self.issuer)
            .field("audience", &self.audience)
            .field("jwks_url", &self.jwks_url)
            .field("jwks_cache_secs", &self.jwks_cache_secs)
            .field("clock_skew_secs", &self.clock_skew_secs)
            .field("static_tokens", &self.static_tokens)
            .field("allow_anonymous_health", &self.allow_anonymous_health)
            .field("allowed_algs", &self.allowed_algs)
            .field(
                "hs256_secret",
                &self.hs256_secret.as_ref().map(|_| "<redacted>"),
            )
            .field("roles_claim", &self.roles_claim)
            .finish()
    }
}

/// One `[[auth.static_tokens]]` entry.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StaticToken {
    /// The bearer token value.
    pub token: String,
    /// Subject reported for callers using this token.
    pub subject: String,
    /// Granted roles: `reader`, `writer`, `admin`.
    #[serde(default)]
    pub roles: Vec<String>,
}

impl std::fmt::Debug for StaticToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StaticToken")
            .field("token", &"<redacted>")
            .field("subject", &self.subject)
            .field("roles", &self.roles)
            .finish()
    }
}

/// `Some(s)` for a set, non-blank option.
fn non_empty(s: &Option<String>) -> Option<&str> {
    s.as_deref().map(str::trim).filter(|s| !s.is_empty())
}

fn is_http_url(url: &str) -> bool {
    let rest = url
        .strip_prefix("http://")
        .or_else(|| url.strip_prefix("https://"));
    rest.is_some_and(|r| !r.is_empty() && !r.starts_with('/'))
}

impl AuthConfig {
    /// Check values that parse but make no sense. `http` is consulted
    /// because `[http] stow_token` cannot be combined with `[auth]`.
    pub fn validate(&self, http: &HttpConfig) -> Result<(), String> {
        if !self.enabled {
            return Ok(());
        }
        let oidc = non_empty(&self.issuer).is_some() || non_empty(&self.jwks_url).is_some();
        let hs = non_empty(&self.hs256_secret).is_some();
        if !oidc && !hs && self.static_tokens.is_empty() {
            return Err(
                "[auth] enabled = true needs issuer, jwks_url, hs256_secret or static_tokens"
                    .into(),
            );
        }
        if http.stow_token.is_some() {
            return Err(
                "[auth] enabled = true replaces [http] stow_token; remove stow_token and grant \
                 the writer role instead"
                    .into(),
            );
        }
        for (name, url) in [("issuer", &self.issuer), ("jwks_url", &self.jwks_url)] {
            if let Some(url) = non_empty(url)
                && !is_http_url(url)
            {
                return Err(format!(
                    "[auth] {name} must start with http:// or https:// and name a host: {url:?}"
                ));
            }
        }
        if self.jwks_cache_secs == 0 {
            return Err("[auth] jwks_cache_secs must be at least 1".into());
        }
        for alg in &self.allowed_algs {
            if !SUPPORTED_ALGS.contains(&alg.as_str()) {
                return Err(format!(
                    "[auth] unknown allowed_algs entry {alg:?}; expected \"RS256\", \"ES256\" or \"HS256\""
                ));
            }
        }
        if (oidc || hs) && self.allowed_algs.is_empty() {
            return Err("[auth] allowed_algs must not be empty".into());
        }
        if let Some(secret) = non_empty(&self.hs256_secret)
            && secret.len() < 32
        {
            return Err("[auth] hs256_secret must be at least 32 bytes".into());
        }
        if self.roles_claim.trim().is_empty() {
            return Err("[auth] roles_claim must not be empty".into());
        }
        for (idx, t) in self.static_tokens.iter().enumerate() {
            if t.token.is_empty() {
                return Err(format!(
                    "[auth.static_tokens[{idx}]] token must not be empty"
                ));
            }
            if t.subject.trim().is_empty() {
                return Err(format!(
                    "[auth.static_tokens[{idx}]] subject must not be empty"
                ));
            }
            if t.roles.is_empty() {
                return Err(format!(
                    "[auth.static_tokens[{idx}]] roles must not be empty"
                ));
            }
            for r in &t.roles {
                if Role::parse(r).is_none() {
                    return Err(format!(
                        "[auth.static_tokens[{idx}]] unknown role {r:?}; expected \"reader\", \"writer\" or \"admin\""
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Authenticated bearer token attached only to WebSocket stream requests
/// (after `?access_token=` has been stripped from the URI) so WebSocket RPC
/// sub-requests inherit the exact caller credentials and RBAC rules.
#[derive(Clone)]
pub(crate) struct VerifiedToken(pub String);

impl std::fmt::Debug for VerifiedToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("VerifiedToken(<redacted>)")
    }
}

/// Access level; each role includes the ones below it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Role {
    /// GET/HEAD on the read API, DICOMweb and the stream.
    Reader,
    /// Reader plus ingest (STOW-RS, `/api/instances`, `/api/archives`).
    Writer,
    /// Everything, including metrics and the console.
    Admin,
}

impl Role {
    /// Name used in [`Principal::roles`].
    pub fn as_str(self) -> &'static str {
        match self {
            Role::Reader => "reader",
            Role::Writer => "writer",
            Role::Admin => "admin",
        }
    }

    /// A role name (`reader`, `writer`, `admin`) or scope
    /// (`slicestream:read`, `slicestream:write`, `slicestream:admin`).
    pub fn parse(s: &str) -> Option<Role> {
        match s {
            "reader" | "slicestream:read" => Some(Role::Reader),
            "writer" | "slicestream:write" => Some(Role::Writer),
            "admin" | "slicestream:admin" => Some(Role::Admin),
            _ => None,
        }
    }
}

/// What a request needs to be let through.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    /// No token required.
    Public,
    /// A principal holding this role (or a higher one).
    Role(Role),
}

/// `path` is `prefix` or below it.
fn under(path: &str, prefix: &str) -> bool {
    path.strip_prefix(prefix)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

/// WebSocket stream routes that accept `?access_token=` because browsers
/// cannot attach custom `Authorization` headers during a WebSocket handshake.
pub fn is_stream_route(path: &str) -> bool {
    let segs: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    matches!(
        segs.as_slice(),
        ["api", "series", uid, "stream"] if !uid.is_empty()
    ) || matches!(segs.as_slice(), ["api", "events", "ws"])
        || matches!(segs.as_slice(), ["api", "plugins", name, "ws"] if !name.is_empty())
}

/// Whether `path` is `/api/studies/{study}/anonymize` or `/api/studies/{study}/modify`.
fn is_study_transform_route(path: &str) -> bool {
    let segs: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    matches!(
        segs.as_slice(),
        ["api", "studies", study, "anonymize" | "modify"] if !study.is_empty()
    )
}

/// The route policy: what `method` on `path` requires.
pub fn required_access(
    method: &Method,
    path: &str,
    allow_anonymous_health: bool,
    prometheus_require_auth: bool,
) -> Access {
    let read = method == Method::GET || method == Method::HEAD;
    // CORS preflight carries no credentials; the CORS layer answers it.
    if method == Method::OPTIONS {
        return Access::Public;
    }
    if allow_anonymous_health && matches!(path, "/healthz" | "/readyz" | "/openapi.json") {
        return Access::Public;
    }
    if under(path, "/metrics") {
        if !prometheus_require_auth && read {
            return Access::Public;
        }
        return Access::Role(Role::Admin);
    }
    if under(path, "/api/metrics") || under(path, "/api/console") {
        return Access::Role(Role::Admin);
    }
    if under(path, "/api") || under(path, "/dicom-web") {
        if read {
            return Access::Role(Role::Reader);
        }
        let ingest = under(path, "/dicom-web/studies")
            || path == "/api/instances"
            || path == "/api/archives"
            || is_study_transform_route(path);
        if method == Method::POST && ingest {
            return Access::Role(Role::Writer);
        }
        return Access::Role(Role::Admin);
    }
    // Static web files (and `/healthz` etc. when not anonymous).
    match (allow_anonymous_health, read) {
        (true, _) => Access::Public,
        (false, true) => Access::Role(Role::Reader),
        (false, false) => Access::Role(Role::Admin),
    }
}

/// Whether `principal` holds `need` or a higher role.
pub fn has_role(principal: &Principal, need: Role) -> bool {
    principal
        .roles
        .iter()
        .filter_map(|r| Role::parse(r))
        .any(|r| r >= need)
}

/// Why a token was not accepted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AuthError {
    /// No token in the request (401).
    Missing,
    /// Malformed, unverifiable, expired or otherwise unacceptable (401).
    Invalid(String),
    /// No signing keys could be fetched from the identity provider (503).
    Unavailable(String),
}

impl std::fmt::Display for AuthError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AuthError::Missing => f.write_str("missing bearer token"),
            AuthError::Invalid(r) => write!(f, "invalid bearer token: {r}"),
            AuthError::Unavailable(r) => write!(f, "signing keys unavailable: {r}"),
        }
    }
}

/// A verification key from a JWKS.
#[derive(Clone, Debug, PartialEq, Eq)]
enum VerifyKey {
    /// Big-endian modulus and exponent.
    Rsa { n: Vec<u8>, e: Vec<u8> },
    /// Uncompressed P-256 point `04 || x || y`.
    Ec { point: Vec<u8> },
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Jwk {
    kid: Option<String>,
    alg: Option<String>,
    key: VerifyKey,
}

impl Jwk {
    fn fits(&self, kid: Option<&str>, alg: &str) -> bool {
        let kty_ok = matches!(
            (&self.key, alg),
            (VerifyKey::Rsa { .. }, "RS256") | (VerifyKey::Ec { .. }, "ES256")
        );
        let kid_ok = kid.is_none_or(|k| self.kid.as_deref() == Some(k));
        let alg_ok = self.alg.as_deref().is_none_or(|a| a == alg);
        kty_ok && kid_ok && alg_ok
    }

    fn verify(&self, msg: &[u8], sig: &[u8]) -> bool {
        match &self.key {
            VerifyKey::Rsa { n, e } => RsaPublicKeyComponents {
                n: n.as_slice(),
                e: e.as_slice(),
            }
            .verify(&RSA_PKCS1_2048_8192_SHA256, msg, sig)
            .is_ok(),
            VerifyKey::Ec { point } => UnparsedPublicKey::new(&ECDSA_P256_SHA256_FIXED, point)
                .verify(msg, sig)
                .is_ok(),
        }
    }
}

fn b64(s: &str) -> Option<Vec<u8>> {
    URL_SAFE_NO_PAD.decode(s.trim_end_matches('=')).ok()
}

/// The usable signature keys (`RSA`, `EC` P-256) of a JWKS document;
/// encryption keys and other types are skipped.
fn parse_jwks(doc: &Value) -> Vec<Jwk> {
    let Some(keys) = doc.get("keys").and_then(Value::as_array) else {
        return Vec::new();
    };
    keys.iter().filter_map(parse_jwk).collect()
}

fn parse_jwk(v: &Value) -> Option<Jwk> {
    let s = |k: &str| v.get(k).and_then(Value::as_str);
    if s("use").is_some_and(|u| u != "sig") {
        return None;
    }
    let key = match s("kty")? {
        "RSA" => VerifyKey::Rsa {
            n: b64(s("n")?)?,
            e: b64(s("e")?)?,
        },
        "EC" if s("crv") == Some("P-256") => {
            let (x, y) = (b64(s("x")?)?, b64(s("y")?)?);
            if x.len() != 32 || y.len() != 32 {
                return None;
            }
            let mut point = Vec::with_capacity(65);
            point.push(0x04);
            point.extend_from_slice(&x);
            point.extend_from_slice(&y);
            VerifyKey::Ec { point }
        }
        _ => return None,
    };
    Some(Jwk {
        kid: s("kid").map(str::to_owned),
        alg: s("alg").map(str::to_owned),
        key,
    })
}

#[derive(Default)]
struct JwksCache {
    keys: Vec<Jwk>,
    /// Last successful fetch.
    fetched_at: Option<Instant>,
    /// Last fetch attempt, successful or not.
    last_attempt: Option<Instant>,
    /// Last refetch caused by an unknown `kid`.
    last_forced: Option<Instant>,
    /// Bumped on every attempt; lets waiters see that a refresh happened.
    generation: u64,
    last_error: Option<String>,
}

impl JwksCache {
    fn matching(&self, kid: Option<&str>, alg: &str) -> Vec<Jwk> {
        self.keys
            .iter()
            .filter(|k| k.fits(kid, alg))
            .cloned()
            .collect()
    }
}

#[derive(Deserialize)]
struct JwtHeader {
    alg: String,
    #[serde(default)]
    kid: Option<String>,
    #[serde(default)]
    crit: Option<Value>,
}

struct AuthInner {
    config: AuthConfig,
    /// Whether `GET`/`HEAD /metrics` requires an admin principal (`[metrics] prometheus_require_auth`).
    prometheus_require_auth: bool,
    /// Token bytes and the principal they stand for.
    static_tokens: Vec<(Vec<u8>, Principal)>,
    jwks: tokio::sync::RwLock<JwksCache>,
    /// Single-flight guard for JWKS fetches.
    refresh: tokio::sync::Mutex<()>,
    /// Built on first use: loading native roots is not free.
    client: OnceLock<reqwest::Client>,
    /// For loopback IdPs (tests, sidecars): never through a proxy.
    loopback_client: OnceLock<reqwest::Client>,
}

/// Shared auth runtime state. `Default` is disabled: [`auth_middleware`]
/// then passes every request through untouched.
#[derive(Clone, Default)]
pub struct AuthState {
    inner: Option<Arc<AuthInner>>,
}

impl std::fmt::Debug for AuthState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthState")
            .field("enabled", &self.enabled())
            .finish()
    }
}

impl AuthState {
    /// Build from `[auth]` with `prometheus_require_auth = true` (the default).
    /// Nothing is fetched until the first JWT arrives.
    pub fn from_config(config: &AuthConfig) -> AuthState {
        Self::from_config_with_metrics(config, true)
    }

    /// Build from `[auth]` and `[metrics] prometheus_require_auth`. Nothing is
    /// fetched until the first JWT arrives.
    pub fn from_config_with_metrics(
        config: &AuthConfig,
        prometheus_require_auth: bool,
    ) -> AuthState {
        if !config.enabled {
            return AuthState::default();
        }
        let static_tokens = config
            .static_tokens
            .iter()
            .map(|t| {
                (
                    t.token.as_bytes().to_vec(),
                    Principal {
                        subject: t.subject.clone(),
                        roles: normalize_roles(t.roles.iter().map(String::as_str)),
                        method: "static",
                    },
                )
            })
            .collect();
        AuthState {
            inner: Some(Arc::new(AuthInner {
                config: config.clone(),
                prometheus_require_auth,
                static_tokens,
                jwks: tokio::sync::RwLock::new(JwksCache::default()),
                refresh: tokio::sync::Mutex::new(()),
                client: OnceLock::new(),
                loopback_client: OnceLock::new(),
            })),
        }
    }

    /// Whether `[auth]` is on.
    pub fn enabled(&self) -> bool {
        self.inner.is_some()
    }

    /// Verify a bearer token (static token or JWT) and return its principal.
    pub async fn authenticate(&self, token: &str) -> Result<Principal, AuthError> {
        match &self.inner {
            Some(inner) => inner.authenticate(token).await,
            None => Err(AuthError::Invalid("authentication is disabled".into())),
        }
    }

    /// Replace the cached JWKS as if just fetched (tests).
    #[cfg(test)]
    async fn set_jwks(&self, doc: &Value) {
        let inner = self.inner.as_ref().expect("auth enabled");
        let mut c = inner.jwks.write().await;
        c.keys = parse_jwks(doc);
        c.fetched_at = Some(Instant::now());
        c.last_attempt = c.fetched_at;
        c.generation += 1;
    }
}

/// Known role names, sorted and deduplicated.
fn normalize_roles<'a>(names: impl Iterator<Item = &'a str>) -> Vec<String> {
    let set: BTreeSet<Role> = names.filter_map(Role::parse).collect();
    set.into_iter().map(|r| r.as_str().to_owned()).collect()
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

/// A NumericDate claim (integer or fractional seconds).
fn numeric(v: &Value) -> Option<i64> {
    v.as_i64().or_else(|| v.as_f64().map(|f| f.floor() as i64))
}

/// `claims[name]`, or the dotted path `a.b.c` below `claims`.
fn claim_at<'a>(claims: &'a Value, name: &str) -> Option<&'a Value> {
    if let Some(v) = claims.get(name) {
        return Some(v);
    }
    name.split('.').try_fold(claims, |v, seg| v.get(seg))
}

/// Strings of an array claim or a space-separated string claim.
fn claim_strings(v: &Value) -> Vec<&str> {
    match v {
        Value::String(s) => s.split_whitespace().collect(),
        Value::Array(a) => a.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    }
}

/// Roles granted by verified `claims`: `roles_claim`, Keycloak
/// `realm_access.roles`, and the `scope` / `scp` claims.
fn roles_from_claims(claims: &Value, roles_claim: &str) -> Vec<String> {
    let mut names = Vec::new();
    for path in [roles_claim, "realm_access.roles", "scope", "scp"] {
        if let Some(v) = claim_at(claims, path) {
            names.extend(claim_strings(v));
        }
    }
    normalize_roles(names.into_iter())
}

fn url_is_loopback(url: &str) -> bool {
    let Ok(u) = reqwest::Url::parse(url) else {
        return false;
    };
    match u.host_str() {
        Some("localhost") => true,
        Some(h) => h
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<IpAddr>()
            .is_ok_and(|ip| ip.is_loopback()),
        None => false,
    }
}

impl AuthInner {
    async fn authenticate(&self, token: &str) -> Result<Principal, AuthError> {
        // Compare against every static token so timing does not reveal which.
        let mut found = None;
        for (t, p) in &self.static_tokens {
            if bool::from(t.as_slice().ct_eq(token.as_bytes())) && found.is_none() {
                found = Some(p);
            }
        }
        if let Some(p) = found {
            return Ok(p.clone());
        }
        if token.split('.').count() == 3 && self.jwt_enabled() {
            return self.verify_jwt(token).await;
        }
        Err(AuthError::Invalid("unknown token".into()))
    }

    fn jwt_enabled(&self) -> bool {
        self.jwks_source() || non_empty(&self.config.hs256_secret).is_some()
    }

    fn jwks_source(&self) -> bool {
        non_empty(&self.config.issuer).is_some() || non_empty(&self.config.jwks_url).is_some()
    }

    async fn verify_jwt(&self, token: &str) -> Result<Principal, AuthError> {
        let invalid = |r: &str| AuthError::Invalid(r.to_owned());
        let mut parts = token.split('.');
        let (Some(h), Some(p), Some(s), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(invalid("not a compact JWS"));
        };
        let header: JwtHeader = b64(h)
            .and_then(|b| serde_json::from_slice(&b).ok())
            .ok_or_else(|| invalid("malformed header"))?;
        if header.crit.is_some() {
            return Err(invalid("unsupported crit header"));
        }
        let alg = header.alg.as_str();
        if !self.config.allowed_algs.iter().any(|a| a == alg) {
            return Err(AuthError::Invalid(format!("alg {alg:?} not allowed")));
        }
        let sig = b64(s).ok_or_else(|| invalid("malformed signature"))?;
        let msg = &token.as_bytes()[..h.len() + 1 + p.len()];
        let ok = match alg {
            "HS256" => {
                let Some(secret) = non_empty(&self.config.hs256_secret) else {
                    return Err(invalid("HS256 needs [auth] hs256_secret"));
                };
                let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes())
                    .map_err(|_| invalid("bad hs256_secret"))?;
                mac.update(msg);
                mac.verify_slice(&sig).is_ok()
            }
            "RS256" | "ES256" => self
                .keys_for(header.kid.as_deref(), alg)
                .await?
                .iter()
                .any(|k| k.verify(msg, &sig)),
            _ => return Err(AuthError::Invalid(format!("alg {alg:?} not supported"))),
        };
        if !ok {
            return Err(invalid("bad signature"));
        }
        let claims: Value = b64(p)
            .and_then(|b| serde_json::from_slice(&b).ok())
            .filter(Value::is_object)
            .ok_or_else(|| invalid("malformed claims"))?;
        self.check_claims(&claims, now_secs())?;
        Ok(Principal {
            subject: claims
                .get("sub")
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .to_owned(),
            roles: roles_from_claims(&claims, &self.config.roles_claim),
            method: "jwt",
        })
    }

    /// `exp` (required), `nbf`, `iss` and `aud`, with the configured skew.
    fn check_claims(&self, claims: &Value, now: i64) -> Result<(), AuthError> {
        let invalid = |r: &str| Err(AuthError::Invalid(r.to_owned()));
        let skew = i64::try_from(self.config.clock_skew_secs).unwrap_or(i64::MAX);
        let Some(exp) = claims.get("exp").and_then(numeric) else {
            return invalid("missing exp");
        };
        if now > exp.saturating_add(skew) {
            return invalid("token expired");
        }
        if let Some(nbf) = claims.get("nbf") {
            match numeric(nbf) {
                Some(nbf) if now.saturating_add(skew) >= nbf => {}
                Some(_) => return invalid("token not yet valid"),
                None => return invalid("malformed nbf"),
            }
        }
        if let Some(issuer) = non_empty(&self.config.issuer) {
            let iss = claims.get("iss").and_then(Value::as_str).unwrap_or("");
            if iss.trim_end_matches('/') != issuer.trim_end_matches('/') {
                return invalid("wrong issuer");
            }
        }
        if let Some(audience) = non_empty(&self.config.audience) {
            let ok = claims.get("aud").is_some_and(|aud| match aud {
                Value::String(s) => s == audience,
                Value::Array(a) => a.iter().any(|v| v.as_str() == Some(audience)),
                _ => false,
            });
            if !ok {
                return invalid("wrong audience");
            }
        }
        Ok(())
    }

    /// Keys that may have signed a token with `kid` and `alg`, fetching the
    /// JWKS when the cache is empty, stale, or lacks `kid`.
    async fn keys_for(&self, kid: Option<&str>, alg: &str) -> Result<Vec<Jwk>, AuthError> {
        if !self.jwks_source() {
            return Err(AuthError::Invalid(format!(
                "{alg} needs [auth] issuer or jwks_url"
            )));
        }
        let ttl = Duration::from_secs(self.config.jwks_cache_secs);
        let (generation, fresh, found) = {
            let c = self.jwks.read().await;
            (
                c.generation,
                c.fetched_at.is_some_and(|t| t.elapsed() < ttl),
                c.matching(kid, alg),
            )
        };
        if fresh && !found.is_empty() {
            return Ok(found);
        }
        // A fresh cache without the key: the IdP may have rotated keys.
        self.refresh(generation, fresh).await;
        let c = self.jwks.read().await;
        let found = c.matching(kid, alg);
        if !found.is_empty() {
            Ok(found)
        } else if c.keys.is_empty() {
            Err(AuthError::Unavailable(
                c.last_error
                    .clone()
                    .unwrap_or_else(|| "no signing keys".into()),
            ))
        } else {
            Err(AuthError::Invalid(format!("no {alg} key for kid {kid:?}")))
        }
    }

    /// Fetch the JWKS once, unless another caller did since `seen`, or the
    /// rate limit says not yet. Stale keys are kept when a fetch fails.
    async fn refresh(&self, seen: u64, forced: bool) {
        let _flight = self.refresh.lock().await;
        {
            let c = self.jwks.read().await;
            if c.generation != seen {
                return;
            }
            let (last, min) = if forced {
                (c.last_forced, MIN_FORCED_REFRESH)
            } else {
                (c.last_attempt, MIN_RETRY)
            };
            if last.is_some_and(|t| t.elapsed() < min) {
                return;
            }
        }
        let result = self.fetch_jwks().await;
        let mut c = self.jwks.write().await;
        let now = Instant::now();
        c.generation += 1;
        c.last_attempt = Some(now);
        if forced {
            c.last_forced = Some(now);
        }
        match result {
            Ok(keys) => {
                tracing::debug!(keys = keys.len(), "JWKS refreshed");
                c.keys = keys;
                c.fetched_at = Some(now);
                c.last_error = None;
            }
            Err(e) => {
                tracing::warn!("JWKS refresh failed: {e}");
                c.last_error = Some(e);
            }
        }
    }

    async fn fetch_jwks(&self) -> Result<Vec<Jwk>, String> {
        let url = match non_empty(&self.config.jwks_url) {
            Some(u) => u.to_owned(),
            None => {
                let issuer = non_empty(&self.config.issuer).ok_or("no issuer")?;
                let discovery = format!(
                    "{}/.well-known/openid-configuration",
                    issuer.trim_end_matches('/')
                );
                let doc = self.get_json(&discovery).await?;
                let uri = doc
                    .get("jwks_uri")
                    .and_then(Value::as_str)
                    .filter(|u| is_http_url(u))
                    .ok_or_else(|| format!("{discovery}: no http(s) jwks_uri"))?;
                uri.to_owned()
            }
        };
        let keys = parse_jwks(&self.get_json(&url).await?);
        if keys.is_empty() {
            return Err(format!("{url}: no usable signing keys"));
        }
        Ok(keys)
    }

    fn client(&self, url: &str) -> Result<&reqwest::Client, String> {
        let loopback = url_is_loopback(url);
        let cell = if loopback {
            &self.loopback_client
        } else {
            &self.client
        };
        if let Some(c) = cell.get() {
            return Ok(c);
        }
        let mut builder = reqwest::Client::builder()
            .timeout(FETCH_TIMEOUT)
            .redirect(reqwest::redirect::Policy::limited(3));
        if loopback {
            builder = builder.no_proxy();
        }
        let client = builder
            .build()
            .map_err(|e| format!("building HTTP client: {e}"))?;
        Ok(cell.get_or_init(|| client))
    }

    /// GET `url` as JSON, at most [`MAX_DOC_BYTES`].
    async fn get_json(&self, url: &str) -> Result<Value, String> {
        let mut resp = self
            .client(url)?
            .get(url)
            .send()
            .await
            .map_err(|e| format!("GET {url}: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!("GET {url}: status {}", resp.status()));
        }
        let mut buf = Vec::new();
        while let Some(chunk) = resp.chunk().await.map_err(|e| format!("GET {url}: {e}"))? {
            if buf.len() + chunk.len() > MAX_DOC_BYTES {
                return Err(format!(
                    "GET {url}: document larger than {MAX_DOC_BYTES} bytes"
                ));
            }
            buf.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&buf).map_err(|e| format!("GET {url}: {e}"))
    }
}

/// The `Authorization: Bearer` token: `Ok(None)` without the header,
/// `Err` for another scheme or a malformed value.
fn bearer_token(headers: &HeaderMap) -> Result<Option<String>, ()> {
    let Some(v) = headers.get(header::AUTHORIZATION) else {
        return Ok(None);
    };
    let v = v.to_str().map_err(|_| ())?;
    let (scheme, token) = v.trim().split_once(' ').ok_or(())?;
    let token = token.trim();
    if !scheme.eq_ignore_ascii_case("bearer") || token.is_empty() {
        return Err(());
    }
    Ok(Some(token.to_owned()))
}

/// Decode `%XX` escapes (`+` is kept as is).
fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            let hex = |c: u8| (c as char).to_digit(16);
            if let (Some(hi), Some(lo)) = (hex(b[i + 1]), hex(b[i + 2])) {
                out.push((hi * 16 + lo) as u8);
                i += 3;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Remove every `access_token` query parameter from the request URI and
/// return the first one's (decoded) value.
fn take_query_token(req: &mut Request) -> Option<String> {
    let query = req.uri().query()?;
    let mut token = None;
    let mut kept = Vec::new();
    for pair in query.split('&') {
        match pair.split_once('=') {
            Some(("access_token", v)) => {
                if token.is_none() && !v.is_empty() {
                    token = Some(percent_decode(v));
                }
            }
            _ if pair == "access_token" => {}
            _ => kept.push(pair),
        }
    }
    let path = req.uri().path();
    let pq = if kept.is_empty() {
        path.to_owned()
    } else {
        format!("{path}?{}", kept.join("&"))
    };
    let mut parts = req.uri().clone().into_parts();
    if let Ok(pq) = PathAndQuery::try_from(pq)
        && {
            parts.path_and_query = Some(pq);
            true
        }
        && let Ok(uri) = Uri::from_parts(parts)
    {
        *req.uri_mut() = uri;
    }
    token
}

/// 401/403/503 response carrying an [`AuthFailure`] extension.
fn reject(err: &AuthError, subject: Option<String>) -> Response {
    let (status, challenge, body) = match err {
        AuthError::Missing => (
            StatusCode::UNAUTHORIZED,
            Some(format!("Bearer realm=\"{REALM}\"")),
            "missing bearer token",
        ),
        AuthError::Invalid(_) => (
            StatusCode::UNAUTHORIZED,
            Some(format!("Bearer realm=\"{REALM}\", error=\"invalid_token\"")),
            "invalid bearer token",
        ),
        AuthError::Unavailable(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            None,
            "authentication temporarily unavailable",
        ),
    };
    let mut resp = (status, body).into_response();
    if let Some(c) = challenge.and_then(|c| HeaderValue::from_str(&c).ok()) {
        resp.headers_mut().insert(header::WWW_AUTHENTICATE, c);
    }
    resp.extensions_mut().insert(AuthFailure {
        subject,
        reason: err.to_string(),
    });
    resp
}

fn forbidden(principal: &Principal, need: Role) -> Response {
    let mut resp = (StatusCode::FORBIDDEN, "insufficient role").into_response();
    resp.extensions_mut().insert(AuthFailure {
        subject: Some(principal.subject.clone()),
        reason: format!("{} role required", need.as_str()),
    });
    resp
}

/// Enforce `[auth]` on one request. Disabled: pass through untouched.
/// Enabled: public routes pass; others need a bearer token (header, or
/// `?access_token=` on the WebSocket stream route) whose principal holds the
/// role [`required_access`] asks for. On success the [`Principal`] goes into
/// the request and response extensions; a 401/403 carries [`AuthFailure`].
pub async fn auth_middleware(auth: AuthState, mut req: Request, next: Next) -> Response {
    let Some(inner) = auth.inner else {
        return next.run(req).await;
    };
    let path = req.uri().path().to_owned();
    // Always strip the query token so it never reaches handlers or logs.
    let query_token = if is_stream_route(&path) {
        take_query_token(&mut req)
    } else {
        None
    };
    let need = match required_access(
        req.method(),
        &path,
        inner.config.allow_anonymous_health,
        inner.prometheus_require_auth,
    ) {
        Access::Public => return next.run(req).await,
        Access::Role(r) => r,
    };
    let token = match bearer_token(req.headers()) {
        Ok(Some(t)) => t,
        Ok(None) => match query_token {
            Some(t) => t,
            None => return reject(&AuthError::Missing, None),
        },
        Err(()) => {
            return reject(
                &AuthError::Invalid("malformed Authorization header".into()),
                None,
            );
        }
    };
    let principal = match inner.authenticate(&token).await {
        Ok(p) => p,
        Err(e) => {
            tracing::debug!(%path, "auth rejected: {e}");
            return reject(&e, None);
        }
    };
    if !has_role(&principal, need) {
        tracing::debug!(%path, subject = %principal.subject, "auth forbidden");
        return forbidden(&principal, need);
    }
    req.extensions_mut().insert(principal.clone());
    if is_stream_route(&path) {
        req.extensions_mut().insert(VerifiedToken(token));
    }
    let mut resp = next.run(req).await;
    resp.extensions_mut().insert(principal);
    resp
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::Router;
    use axum::body::Body;
    use axum::extract::Extension;
    use axum::routing::{get, post};
    use ring::rand::SystemRandom;
    use ring::signature::{
        ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair, RSA_PKCS1_SHA256, RsaKeyPair,
    };
    use serde_json::json;
    use tower::ServiceExt;

    use super::*;

    const SECRET: &str = "0123456789abcdef0123456789abcdef";

    /// Throwaway RSA-2048 PKCS#8 key, generated for these tests only.
    const RSA_PKCS8_B64: &[&str] = &[
        "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQCt95vYuTo/CGXYDSl5q2TA2fdf",
        "e/ZTZAir06I17/5K4P6gS4PsVflLvOTMUEnkEusGFbTrjpPkoLq5irVezpXywAn+psfJ2wmu67DC",
        "L2zMsZriGMkwDs4b536Q5irG+mtxZwdhjpPV9ertjtBM0epAFqF4jhfnlIxHUC6oVIucvHt1YJhe",
        "QfQDHCEaTeZSyewOsT1kJ9D7Zm2hF0IpjEI5vSkiXoYw4O2kqRrlFXq6x13BldRpI1k5NZ0caTxK",
        "VipIFwEpvFz+rreKHQPIAimUb00i69M8g2F6j6xdlMOdJp3dO3IYxQr/B3SgB4ToeRZBGM4XWOxX",
        "Ba2imxTEsTX3AgMBAAECggEAR8kLyxMrwMTTWaKcwbMCwT1wATuiumhl15ldrwoYEYfkKfrfNg+H",
        "7kPE2bYrt2xDBODCJg1QY6AbTOK60qNGZsPtm+HwQRAcX8yrxIVTTOfgtHlr02PYktUkeeAwOKku",
        "2r2b4xq1UC3IwjwTIg/grI9qE9f2bz3x4J9qkVVJwuOphJS7tesMtKvBmiV+y4NDKbBEMHU3eaEl",
        "P+dLx+xrL2Se3CKBebZPk9CXOGd4hISWPwwvTTkTvPXK7vuxJ339k6CoJYJOxc79QHHNcqKkUjod",
        "ubS//7fEVgEJPcLC5oRdOi6h+n2/CiffeaSTrJxhVPeMS4xVARdVNJcT7Rpy4QKBgQDZXncgd8f1",
        "Usc77E97aucGXF6smZeA+QQT9wSfjyiMo+LyO+QBBrRg6cgf6tGCLnFXAvK7h+WZgUdG7fCW8ZEo",
        "asHesSSxdutpWoY4e9VSvqI5CWzLgP5CYDaWuxAJTijBcR9+gq6RpNDQbKdOKerb2JfZgfgwoxO0",
        "HEeeb+WVZwKBgQDM4oNXjpB2U+9k01og8dgsxVO2UZaz929lZvhBWkWJ8m+I/stZGLhRhqHUZIAc",
        "mKt2f8HU0AI+UmOqDlYcc4oH6s99dei/REUKu9B7wbWNrhXbT/OybSGD9c3cGZY+a0jC+xwq72fq",
        "/118TetM/RcTNsmNAE3v6mSNowaGHCnw8QKBgQCFE9OE+jBeXkaBxkRHAATenRCNRR8/I7U+b93R",
        "vfiKWg+oU8hcZHlsV9RgzgdkVwCmz7RB4YpMt5wmrae9EbnX77wvlW4sg+zOPFCuJgpNNU7l8oI7",
        "+QYxJuxkzbOcrtA+1f39Gw67Nhdtcwfez8Tswab90Bdd14lJnIKwWjtJgwKBgGqvsJDRLaxP/KJV",
        "4+KvzE9T2UlgpsbDm4AD5FWzee5hDW8ariyQ0LmzD2WXh5ZccTxdPkNgpSpqoHcWzAQ4rbF9tdmw",
        "oiemlwUF04P91FoYQk1XDqDkbsVWI4Hu2Otb1iGhvIMm8sfNfZKSyGnoiDF7H+yKMgsx1HZkY6tF",
        "0xkhAoGAEF2cyeVfd4qBD0HRRQ+eqFu5wZvhq/nfd9USTf/DyD8l4ymu/QwBdfi8ZGZqVEM9viGz",
        "/J30QPPJYHIMBRzLsnTHZuHZw3p82hciAZPJe2YuJrJ1p/CxlhP2S5KPmow3IM1Y6Xy/aTTaMz7O",
        "Cpg0daDHfRNNGmXTphC0QEoh/PE=",
    ];

    fn enc(v: &Value) -> String {
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(v).unwrap())
    }

    fn hs256(header: &Value, claims: &Value, secret: &str) -> String {
        let input = format!("{}.{}", enc(header), enc(claims));
        let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).unwrap();
        mac.update(input.as_bytes());
        format!(
            "{input}.{}",
            URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
        )
    }

    struct EcKey {
        pair: EcdsaKeyPair,
        kid: String,
    }

    impl EcKey {
        fn new(kid: &str) -> EcKey {
            let rng = SystemRandom::new();
            let pkcs8 =
                EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng).unwrap();
            let pair =
                EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, pkcs8.as_ref(), &rng)
                    .unwrap();
            EcKey {
                pair,
                kid: kid.into(),
            }
        }

        fn jwk(&self) -> Value {
            let p = self.pair.public_key().as_ref();
            json!({
                "kty": "EC", "crv": "P-256", "use": "sig", "alg": "ES256", "kid": self.kid,
                "x": URL_SAFE_NO_PAD.encode(&p[1..33]),
                "y": URL_SAFE_NO_PAD.encode(&p[33..65]),
            })
        }

        fn sign(&self, claims: &Value) -> String {
            let header = json!({"alg": "ES256", "typ": "JWT", "kid": self.kid});
            let input = format!("{}.{}", enc(&header), enc(claims));
            let sig = self
                .pair
                .sign(&SystemRandom::new(), input.as_bytes())
                .unwrap();
            format!("{input}.{}", URL_SAFE_NO_PAD.encode(sig.as_ref()))
        }
    }

    fn rsa_pair() -> RsaKeyPair {
        let der = base64::engine::general_purpose::STANDARD
            .decode(RSA_PKCS8_B64.concat())
            .unwrap();
        RsaKeyPair::from_pkcs8(&der).unwrap()
    }

    fn rsa_jwk(pair: &RsaKeyPair, kid: &str) -> Value {
        let c: RsaPublicKeyComponents<Vec<u8>> = pair.public().into();
        json!({
            "kty": "RSA", "kid": kid, "use": "sig",
            "n": URL_SAFE_NO_PAD.encode(&c.n), "e": URL_SAFE_NO_PAD.encode(&c.e),
        })
    }

    fn rs256(pair: &RsaKeyPair, kid: &str, claims: &Value) -> String {
        let header = json!({"alg": "RS256", "kid": kid});
        let input = format!("{}.{}", enc(&header), enc(claims));
        let mut sig = vec![0; pair.public().modulus_len()];
        pair.sign(
            &RSA_PKCS1_SHA256,
            &SystemRandom::new(),
            input.as_bytes(),
            &mut sig,
        )
        .unwrap();
        format!("{input}.{}", URL_SAFE_NO_PAD.encode(&sig))
    }

    const ISS: &str = "https://idp.example.org/realms/pacs";

    fn claims(roles: &[&str]) -> Value {
        json!({
            "sub": "alice", "iss": ISS, "aud": "slicestream",
            "exp": now_secs() + 600, "nbf": now_secs() - 10, "roles": roles,
        })
    }

    fn config() -> AuthConfig {
        AuthConfig {
            enabled: true,
            issuer: Some(ISS.into()),
            audience: Some("slicestream".into()),
            // Unreachable: tests preload the cache with `set_jwks`.
            jwks_url: Some("http://127.0.0.1:9/jwks".into()),
            hs256_secret: Some(SECRET.into()),
            static_tokens: vec![StaticToken {
                token: "static-admin-token".into(),
                subject: "svc".into(),
                roles: vec!["admin".into()],
            }],
            ..AuthConfig::default()
        }
    }

    fn hs_header() -> Value {
        json!({"alg": "HS256", "typ": "JWT"})
    }

    #[test]
    fn defaults_and_toml() {
        let c = AuthConfig::default();
        assert!(!c.enabled);
        assert_eq!(c.jwks_cache_secs, 300);
        assert_eq!(c.clock_skew_secs, 60);
        assert!(c.allow_anonymous_health);
        assert_eq!(c.allowed_algs, ["RS256", "ES256", "HS256"]);
        assert_eq!(c.roles_claim, "roles");
        assert!(c.validate(&HttpConfig::default()).is_ok());

        let c: AuthConfig = toml::from_str(
            r#"
enabled = true
issuer = "https://idp.example.org"
audience = "slicestream"
[[static_tokens]]
token = "abc"
subject = "svc"
roles = ["reader", "writer"]
"#,
        )
        .unwrap();
        assert!(c.enabled);
        assert_eq!(c.static_tokens[0].roles, ["reader", "writer"]);
        assert!(c.validate(&HttpConfig::default()).is_ok());
        let e = toml::from_str::<AuthConfig>("bogus = 1").unwrap_err();
        assert!(e.to_string().contains("unknown field"), "{e}");
    }

    #[test]
    fn validate_rejects_bad_settings() {
        let http = HttpConfig::default();
        let on = AuthConfig {
            enabled: true,
            ..AuthConfig::default()
        };
        let e = on.validate(&http).unwrap_err();
        assert!(e.contains("issuer"), "{e}");
        // Blank strings do not count as configured.
        let blank = AuthConfig {
            issuer: Some(" ".into()),
            ..on.clone()
        };
        assert!(blank.validate(&http).is_err());

        let ok = config();
        assert!(ok.validate(&http).is_ok());
        let with_stow = HttpConfig {
            stow_token: Some("t".into()),
            ..HttpConfig::default()
        };
        assert!(ok.validate(&with_stow).unwrap_err().contains("stow_token"));
        let mut c = ok.clone();
        c.allowed_algs = vec!["none".into()];
        assert!(c.validate(&http).unwrap_err().contains("allowed_algs"));
        let mut c = ok.clone();
        c.hs256_secret = Some("short".into());
        assert!(c.validate(&http).unwrap_err().contains("32 bytes"));
        let mut c = ok.clone();
        c.issuer = Some("ftp://idp".into());
        assert!(c.validate(&http).unwrap_err().contains("issuer"));
        let mut c = ok.clone();
        c.jwks_cache_secs = 0;
        assert!(c.validate(&http).is_err());
        let mut c = ok.clone();
        c.static_tokens[0].roles = vec!["superuser".into()];
        assert!(c.validate(&http).unwrap_err().contains("unknown role"));
        let mut c = ok.clone();
        c.static_tokens[0].roles.clear();
        assert!(c.validate(&http).is_err());
        // Static tokens alone are enough.
        let c = AuthConfig {
            enabled: true,
            static_tokens: ok.static_tokens.clone(),
            ..AuthConfig::default()
        };
        assert!(c.validate(&http).is_ok());
        // Disabled: never checked.
        let c = AuthConfig {
            enabled: false,
            hs256_secret: Some("short".into()),
            ..AuthConfig::default()
        };
        assert!(c.validate(&with_stow).is_ok());
    }

    #[test]
    fn debug_redacts_secrets() {
        let dbg = format!("{:?}", config());
        assert!(!dbg.contains(SECRET), "{dbg}");
        assert!(!dbg.contains("static-admin-token"), "{dbg}");
        assert!(dbg.contains("<redacted>"), "{dbg}");
    }

    #[test]
    fn route_policy() {
        use super::Role::*;
        use Access::*;
        let g = Method::GET;
        let h = Method::HEAD;
        let p = Method::POST;
        let cases: &[(&Method, &str, bool, bool, Access)] = &[
            (&g, "/healthz", true, true, Public),
            (&g, "/readyz", true, true, Public),
            (&g, "/openapi.json", true, true, Public),
            (&g, "/index.html", true, true, Public),
            (&g, "/", true, true, Public),
            (&g, "/openapi.json", false, true, Role(Reader)),
            (&g, "/index.html", false, true, Role(Reader)),
            (&g, "/healthz", false, true, Role(Reader)),
            (&g, "/readyz", false, true, Role(Reader)),
            (&g, "/api/series", true, true, Role(Reader)),
            (&h, "/api/series/1/frames/0", true, true, Role(Reader)),
            (&g, "/api/series/1.2/stream", true, true, Role(Reader)),
            (&g, "/dicom-web/studies", true, true, Role(Reader)),
            (&g, "/api/archives/abc", true, true, Role(Reader)),
            (&p, "/dicom-web/studies", true, true, Role(Writer)),
            (&p, "/dicom-web/studies/1.2.3", true, true, Role(Writer)),
            (&p, "/api/instances", true, true, Role(Writer)),
            (&p, "/api/archives", true, true, Role(Writer)),
            (&p, "/api/studies/1.2.3/anonymize", true, true, Role(Writer)),
            (&p, "/api/studies/1.2.3/modify", true, true, Role(Writer)),
            (&p, "/api/studies//anonymize", true, true, Role(Admin)),
            (&p, "/api/series", true, true, Role(Admin)),
            (
                &Method::DELETE,
                "/dicom-web/studies/1",
                true,
                true,
                Role(Admin),
            ),
            (&g, "/api/metrics", true, true, Role(Admin)),
            (&g, "/api/metrics/history", true, true, Role(Admin)),
            (&g, "/api/console/series", true, true, Role(Admin)),
            (&g, "/metrics", true, true, Role(Admin)),
            (&h, "/metrics", true, true, Role(Admin)),
            (&g, "/metrics", true, false, Public),
            (&h, "/metrics", true, false, Public),
            (&g, "/metrics", false, false, Public),
            (&p, "/metrics", true, false, Role(Admin)),
            (&g, "/api/metrics", true, false, Role(Admin)),
            (&Method::OPTIONS, "/dicom-web/studies", true, true, Public),
            (&p, "/upload", true, true, Public),
            (&p, "/upload", false, true, Role(Admin)),
            // Prefix matching is per path segment.
            (&g, "/apix", true, true, Public),
            (&g, "/dicom-webx", true, true, Public),
        ];
        for (m, path, anon, prom_auth, want) in cases {
            assert_eq!(
                required_access(m, path, *anon, *prom_auth),
                *want,
                "{m} {path} anon={anon} prom_auth={prom_auth}"
            );
        }
    }

    #[test]
    fn stream_route_detection() {
        assert!(is_stream_route("/api/series/1.2.3/stream"));
        assert!(!is_stream_route("/api/series//stream"));
        assert!(!is_stream_route("/api/series/1/frames/stream"));
        assert!(!is_stream_route("/api/series/1"));
        assert!(!is_stream_route("/dicom-web/studies"));
    }

    #[test]
    fn role_hierarchy() {
        let p = |roles: &[&str]| Principal {
            subject: "s".into(),
            roles: roles.iter().map(|r| (*r).to_owned()).collect(),
            method: "jwt",
        };
        assert!(has_role(&p(&["admin"]), Role::Reader));
        assert!(has_role(&p(&["writer"]), Role::Writer));
        assert!(!has_role(&p(&["writer"]), Role::Admin));
        assert!(!has_role(&p(&["reader"]), Role::Writer));
        assert!(!has_role(&p(&[]), Role::Reader));
        assert!(!has_role(&p(&["offline_access"]), Role::Reader));
    }

    #[test]
    fn roles_from_all_claim_shapes() {
        let c = json!({"roles": ["reader", "offline_access"]});
        assert_eq!(roles_from_claims(&c, "roles"), ["reader"]);
        let c = json!({"realm_access": {"roles": ["writer", "uma_authorization"]}});
        assert_eq!(roles_from_claims(&c, "roles"), ["writer"]);
        let c = json!({"scope": "openid profile slicestream:admin slicestream:read"});
        assert_eq!(roles_from_claims(&c, "roles"), ["reader", "admin"]);
        let c = json!({"scp": ["slicestream:write"]});
        assert_eq!(roles_from_claims(&c, "roles"), ["writer"]);
        let c = json!({"https://example.org/roles": ["admin"]});
        assert_eq!(
            roles_from_claims(&c, "https://example.org/roles"),
            ["admin"]
        );
        let c = json!({"resource_access": {"slicestream": {"roles": ["writer"]}}});
        assert_eq!(
            roles_from_claims(&c, "resource_access.slicestream.roles"),
            ["writer"]
        );
        let c = json!({"roles": "reader writer"});
        assert_eq!(roles_from_claims(&c, "roles"), ["reader", "writer"]);
        assert!(roles_from_claims(&json!({}), "roles").is_empty());
    }

    #[test]
    fn percent_decoding() {
        assert_eq!(percent_decode("a%2Bb%3d"), "a+b=");
        assert_eq!(percent_decode("abc"), "abc");
        assert_eq!(percent_decode("bad%zz"), "bad%zz");
        assert_eq!(percent_decode("tail%4"), "tail%4");
        assert_eq!(percent_decode("tail%"), "tail%");
        assert_eq!(percent_decode("%41"), "A");
    }

    #[test]
    fn parses_jwks_keys() {
        let ec = EcKey::new("k1");
        let rsa = rsa_pair();
        let doc = json!({"keys": [
            ec.jwk(),
            rsa_jwk(&rsa, "r1"),
            {"kty": "EC", "crv": "P-384", "x": "AA", "y": "AA"},
            {"kty": "RSA", "use": "enc", "n": "AQAB", "e": "AQAB"},
            {"kty": "oct", "k": "AA"},
            {"kty": "EC", "crv": "P-256", "x": "AA", "y": "AA"},
        ]});
        let keys = parse_jwks(&doc);
        assert_eq!(keys.len(), 2);
        assert_eq!(keys[0].kid.as_deref(), Some("k1"));
        assert!(keys[0].fits(Some("k1"), "ES256"));
        assert!(!keys[0].fits(Some("k1"), "RS256"));
        assert!(keys[0].fits(None, "ES256"));
        assert!(keys[1].fits(Some("r1"), "RS256"));
        assert!(parse_jwks(&json!({})).is_empty());
    }

    #[tokio::test]
    async fn hs256_tokens() {
        let auth = AuthState::from_config(&config());
        let t = hs256(&hs_header(), &claims(&["writer"]), SECRET);
        let p = auth.authenticate(&t).await.unwrap();
        assert_eq!(p.subject, "alice");
        assert_eq!(p.roles, ["writer"]);
        assert_eq!(p.method, "jwt");

        let bad = hs256(
            &hs_header(),
            &claims(&["writer"]),
            "another-secret-another-secret-xx",
        );
        assert_eq!(
            auth.authenticate(&bad).await,
            Err(AuthError::Invalid("bad signature".into()))
        );
        // Tampered payload.
        let parts: Vec<&str> = t.split('.').collect();
        let forged = format!("{}.{}.{}", parts[0], enc(&claims(&["admin"])), parts[2]);
        assert!(auth.authenticate(&forged).await.is_err());
        // `alg: none` and unknown algorithms are refused.
        let none = format!(
            "{}.{}.",
            enc(&json!({"alg": "none"})),
            enc(&claims(&["admin"]))
        );
        assert!(
            matches!(auth.authenticate(&none).await, Err(AuthError::Invalid(r)) if r.contains("not allowed"))
        );
        // `crit` headers are refused.
        let crit = hs256(
            &json!({"alg": "HS256", "crit": ["exp"]}),
            &claims(&["reader"]),
            SECRET,
        );
        assert!(auth.authenticate(&crit).await.is_err());
        // HS256 removed from allowed_algs.
        let mut c = config();
        c.allowed_algs = vec!["ES256".into()];
        let strict = AuthState::from_config(&c);
        assert!(strict.authenticate(&t).await.is_err());
        // No secret: refused.
        let mut c = config();
        c.hs256_secret = None;
        assert!(AuthState::from_config(&c).authenticate(&t).await.is_err());
    }

    #[tokio::test]
    async fn claim_checks() {
        let auth = AuthState::from_config(&config());
        let check = |c: Value| {
            let auth = auth.clone();
            async move { auth.authenticate(&hs256(&hs_header(), &c, SECRET)).await }
        };
        let now = now_secs();
        let mut c = claims(&["reader"]);
        c["exp"] = json!(now - 30); // within the 60 s skew
        assert!(check(c.clone()).await.is_ok());
        c["exp"] = json!(now - 120);
        assert_eq!(
            check(c).await,
            Err(AuthError::Invalid("token expired".into()))
        );
        let mut c = claims(&["reader"]);
        c.as_object_mut().unwrap().remove("exp");
        assert!(check(c).await.is_err());
        let mut c = claims(&["reader"]);
        c["exp"] = json!((now + 600) as f64 + 0.5);
        assert!(check(c).await.is_ok());
        let mut c = claims(&["reader"]);
        c["nbf"] = json!(now + 30);
        assert!(check(c.clone()).await.is_ok());
        c["nbf"] = json!(now + 300);
        assert_eq!(
            check(c).await,
            Err(AuthError::Invalid("token not yet valid".into()))
        );
        let mut c = claims(&["reader"]);
        c["iss"] = json!("https://evil.example.org");
        assert_eq!(
            check(c).await,
            Err(AuthError::Invalid("wrong issuer".into()))
        );
        let mut c = claims(&["reader"]);
        c["iss"] = json!(format!("{ISS}/"));
        assert!(check(c).await.is_ok());
        let mut c = claims(&["reader"]);
        c["aud"] = json!("other");
        assert_eq!(
            check(c).await,
            Err(AuthError::Invalid("wrong audience".into()))
        );
        let mut c = claims(&["reader"]);
        c["aud"] = json!(["account", "slicestream"]);
        assert!(check(c).await.is_ok());
        let mut c = claims(&["reader"]);
        c.as_object_mut().unwrap().remove("aud");
        assert!(check(c).await.is_err());
        // No audience configured: not checked.
        let mut cfg = config();
        cfg.audience = None;
        let lax = AuthState::from_config(&cfg);
        let mut c = claims(&["reader"]);
        c["aud"] = json!("other");
        assert!(
            lax.authenticate(&hs256(&hs_header(), &c, SECRET))
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn es256_and_rs256_with_cached_jwks() {
        let auth = AuthState::from_config(&config());
        let ec = EcKey::new("ec-1");
        let rsa = rsa_pair();
        auth.set_jwks(&json!({"keys": [ec.jwk(), rsa_jwk(&rsa, "rsa-1")]}))
            .await;

        let p = auth
            .authenticate(&ec.sign(&claims(&["reader"])))
            .await
            .unwrap();
        assert_eq!(p.roles, ["reader"]);
        let p = auth
            .authenticate(&rs256(&rsa, "rsa-1", &claims(&["admin"])))
            .await
            .unwrap();
        assert_eq!(p.roles, ["admin"]);

        // A different key with the same kid: bad signature.
        let impostor = EcKey::new("ec-1");
        assert_eq!(
            auth.authenticate(&impostor.sign(&claims(&["reader"])))
                .await,
            Err(AuthError::Invalid("bad signature".into()))
        );
        // Unknown kid: the forced refetch fails (unreachable URL), the stale
        // keys stay, and the token is refused.
        let other = EcKey::new("ec-2");
        assert!(matches!(
            auth.authenticate(&other.sign(&claims(&["reader"]))).await,
            Err(AuthError::Invalid(r)) if r.contains("kid")
        ));
        // RS256 token claiming an EC kid.
        assert!(
            auth.authenticate(&rs256(&rsa, "ec-1", &claims(&["admin"])))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn static_tokens_and_garbage() {
        let auth = AuthState::from_config(&config());
        let p = auth.authenticate("static-admin-token").await.unwrap();
        assert_eq!(
            p,
            Principal {
                subject: "svc".into(),
                roles: vec!["admin".into()],
                method: "static",
            }
        );
        assert!(auth.authenticate("static-admin-toke").await.is_err());
        assert!(auth.authenticate("static-admin-token2").await.is_err());
        assert!(auth.authenticate("a.b.c").await.is_err());
        assert!(auth.authenticate("").await.is_err());
        assert!(AuthState::default().authenticate("x").await.is_err());
        assert!(!AuthState::default().enabled());
        assert!(auth.enabled());
    }

    #[tokio::test]
    async fn no_jwks_source_is_unavailable_or_invalid() {
        // JWKS unreachable and nothing cached: 503-class error.
        let auth = AuthState::from_config(&config());
        let ec = EcKey::new("k");
        assert!(matches!(
            auth.authenticate(&ec.sign(&claims(&["reader"]))).await,
            Err(AuthError::Unavailable(_))
        ));
        // Only HS256 configured: ES256 refused as invalid.
        let mut c = config();
        c.issuer = None;
        c.jwks_url = None;
        let auth = AuthState::from_config(&c);
        assert!(matches!(
            auth.authenticate(&ec.sign(&claims(&["reader"]))).await,
            Err(AuthError::Invalid(_))
        ));
    }

    /// A mock IdP on loopback serving discovery and a JWKS, counting fetches.
    async fn mock_idp(jwks: Value) -> (String, Arc<AtomicUsize>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let hits = Arc::new(AtomicUsize::new(0));
        let h = Arc::clone(&hits);
        let b = base.clone();
        let app = Router::new()
            .route(
                "/.well-known/openid-configuration",
                get(move || {
                    let b = b.clone();
                    async move { axum::Json(json!({"issuer": b, "jwks_uri": format!("{b}/jwks")})) }
                }),
            )
            .route(
                "/jwks",
                get(move || {
                    let jwks = jwks.clone();
                    let h = Arc::clone(&h);
                    async move {
                        h.fetch_add(1, Ordering::SeqCst);
                        // Widen the race window for the single-flight test.
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        axum::Json(jwks)
                    }
                }),
            );
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (base, hits)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn discovery_fetch_is_single_flight() {
        let ec = EcKey::new("disc");
        let (base, hits) = mock_idp(json!({"keys": [ec.jwk()]})).await;
        let cfg = AuthConfig {
            enabled: true,
            issuer: Some(base.clone()),
            audience: Some("slicestream".into()),
            ..AuthConfig::default()
        };
        let auth = AuthState::from_config(&cfg);
        let mut c = claims(&["reader"]);
        c["iss"] = json!(base);
        let token = ec.sign(&c);
        let tasks: Vec<_> = (0..8)
            .map(|_| {
                let auth = auth.clone();
                let token = token.clone();
                tokio::spawn(async move { auth.authenticate(&token).await })
            })
            .collect();
        for t in tasks {
            assert_eq!(t.await.unwrap().unwrap().subject, "alice");
        }
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        // Cached: no further fetch.
        auth.authenticate(&token).await.unwrap();
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn loopback_urls() {
        assert!(url_is_loopback("http://127.0.0.1:8080/jwks"));
        assert!(url_is_loopback("http://localhost/jwks"));
        assert!(url_is_loopback("http://[::1]:9/x"));
        assert!(!url_is_loopback("https://idp.example.org/jwks"));
        assert!(!url_is_loopback("not a url"));
    }

    async fn echo(req: Request) -> String {
        let who = req
            .extensions()
            .get::<Principal>()
            .map_or("-".to_owned(), |p| p.subject.clone());
        format!("{who} {}", req.uri())
    }

    fn router(auth: AuthState) -> Router {
        Router::new()
            .route("/dicom-web/studies", get(echo).post(echo))
            .route("/api/series/{uid}/stream", get(echo))
            .route("/api/metrics", get(echo))
            .route("/openapi.json", get(echo))
            .route(
                "/api/whoami",
                get(|Extension(p): Extension<Principal>| async move { p.subject }),
            )
            .layer(axum::middleware::from_fn(move |req, next| {
                auth_middleware(auth.clone(), req, next)
            }))
    }

    async fn call(app: &Router, method: Method, uri: &str, token: Option<&str>) -> Response {
        let mut b = axum::http::Request::builder().method(method).uri(uri);
        if let Some(t) = token {
            b = b.header(header::AUTHORIZATION, format!("Bearer {t}"));
        }
        app.clone()
            .oneshot(b.body(Body::empty()).unwrap())
            .await
            .unwrap()
    }

    async fn body(resp: Response) -> String {
        let b = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap();
        String::from_utf8(b.to_vec()).unwrap()
    }

    #[tokio::test]
    async fn middleware_disabled_passes_through() {
        let app = router(AuthState::default());
        let r = call(&app, Method::GET, "/api/metrics", None).await;
        assert_eq!(r.status(), StatusCode::OK);
        assert!(r.extensions().get::<Principal>().is_none());
        assert_eq!(body(r).await, "- /api/metrics");
        // The query is left alone too.
        let r = call(
            &app,
            Method::GET,
            "/api/series/1/stream?access_token=x",
            None,
        )
        .await;
        assert_eq!(body(r).await, "- /api/series/1/stream?access_token=x");
    }

    #[tokio::test]
    async fn middleware_enforces_policy() {
        let app = router(AuthState::from_config(&config()));
        let reader = hs256(&hs_header(), &claims(&["reader"]), SECRET);
        let writer = hs256(&hs_header(), &claims(&["writer"]), SECRET);

        let r = call(&app, Method::GET, "/dicom-web/studies", None).await;
        assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            r.headers()[header::WWW_AUTHENTICATE],
            "Bearer realm=\"slicestream\""
        );
        let f = r.extensions().get::<AuthFailure>().unwrap();
        assert!(f.subject.is_none());
        assert!(f.reason.contains("missing"), "{}", f.reason);

        let r = call(&app, Method::GET, "/dicom-web/studies", Some("nope")).await;
        assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
        assert!(
            r.headers()[header::WWW_AUTHENTICATE]
                .to_str()
                .unwrap()
                .contains("invalid_token")
        );
        assert!(r.extensions().get::<AuthFailure>().is_some());

        // Another scheme is a malformed credential.
        let req = axum::http::Request::builder()
            .uri("/dicom-web/studies")
            .header(header::AUTHORIZATION, "Basic dXNlcjpwYXNz")
            .body(Body::empty())
            .unwrap();
        let r = app.clone().oneshot(req).await.unwrap();
        assert_eq!(r.status(), StatusCode::UNAUTHORIZED);

        let r = call(&app, Method::GET, "/dicom-web/studies", Some(&reader)).await;
        assert_eq!(r.status(), StatusCode::OK);
        let p = r.extensions().get::<Principal>().unwrap();
        assert_eq!(p.subject, "alice");
        assert_eq!(body(r).await, "alice /dicom-web/studies");

        let r = call(&app, Method::POST, "/dicom-web/studies", Some(&reader)).await;
        assert_eq!(r.status(), StatusCode::FORBIDDEN);
        let f = r.extensions().get::<AuthFailure>().unwrap();
        assert_eq!(f.subject.as_deref(), Some("alice"));
        assert!(r.extensions().get::<Principal>().is_none());

        let r = call(&app, Method::POST, "/dicom-web/studies", Some(&writer)).await;
        assert_eq!(r.status(), StatusCode::OK);
        let r = call(&app, Method::GET, "/api/metrics", Some(&writer)).await;
        assert_eq!(r.status(), StatusCode::FORBIDDEN);
        let r = call(
            &app,
            Method::GET,
            "/api/metrics",
            Some("static-admin-token"),
        )
        .await;
        assert_eq!(r.status(), StatusCode::OK);
        assert_eq!(r.extensions().get::<Principal>().unwrap().method, "static");

        // The principal is available to handlers as an extension.
        let r = call(&app, Method::GET, "/api/whoami", Some(&reader)).await;
        assert_eq!(body(r).await, "alice");

        // Public route: no token needed, no principal attached.
        let r = call(&app, Method::GET, "/openapi.json", None).await;
        assert_eq!(r.status(), StatusCode::OK);
        assert!(r.extensions().get::<Principal>().is_none());
    }

    #[tokio::test]
    async fn middleware_query_token_only_on_stream() {
        let app = router(AuthState::from_config(&config()));
        let reader = hs256(&hs_header(), &claims(&["reader"]), SECRET);

        let uri = format!("/api/series/1.2/stream?progressive=htj2k&access_token={reader}");
        let r = call(&app, Method::GET, &uri, None).await;
        assert_eq!(r.status(), StatusCode::OK);
        // The token is stripped before the handler sees the URI.
        assert_eq!(
            body(r).await,
            "alice /api/series/1.2/stream?progressive=htj2k"
        );

        let uri = format!("/api/series/1.2/stream?access_token={reader}");
        let r = call(&app, Method::GET, &uri, None).await;
        assert_eq!(body(r).await, "alice /api/series/1.2/stream");

        // Percent-encoded static token.
        let r = call(
            &app,
            Method::GET,
            "/api/series/1.2/stream?access_token=static%2Dadmin%2Dtoken",
            None,
        )
        .await;
        assert_eq!(r.status(), StatusCode::OK);

        let r = call(
            &app,
            Method::GET,
            "/api/series/1.2/stream?access_token=bad",
            None,
        )
        .await;
        assert_eq!(r.status(), StatusCode::UNAUTHORIZED);

        let uri = format!("/dicom-web/studies?access_token={reader}");
        let r = call(&app, Method::GET, &uri, None).await;
        assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn middleware_reports_unavailable_idp() {
        let app = router(AuthState::from_config(&config()));
        let token = EcKey::new("k").sign(&claims(&["reader"]));
        let r = call(&app, Method::GET, "/dicom-web/studies", Some(&token)).await;
        assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(r.extensions().get::<AuthFailure>().is_some());
    }

    #[tokio::test]
    async fn post_routes_need_writer() {
        let app = Router::new()
            .route("/api/instances", post(|| async { "ok" }))
            .layer(axum::middleware::from_fn({
                let auth = AuthState::from_config(&config());
                move |req, next| auth_middleware(auth.clone(), req, next)
            }));
        let reader = hs256(&hs_header(), &claims(&["reader"]), SECRET);
        let scoped = hs256(
            &hs_header(),
            &json!({"sub": "bob", "iss": ISS, "aud": "slicestream", "exp": now_secs() + 60,
                    "scope": "openid slicestream:write"}),
            SECRET,
        );
        let r = call(&app, Method::POST, "/api/instances", Some(&reader)).await;
        assert_eq!(r.status(), StatusCode::FORBIDDEN);
        let r = call(&app, Method::POST, "/api/instances", Some(&scoped)).await;
        assert_eq!(r.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn delete_routes_require_admin() {
        let paths = [
            "/api/studies/1.2.3",
            "/api/series/1.2.3.4",
            "/api/instances/1.2.3.4.5",
            "/dicom-web/studies/1.2.3",
            "/dicom-web/studies/1.2.3/series/1.2.3.4",
            "/dicom-web/studies/1.2.3/series/1.2.3.4/instances/1.2.3.4.5",
        ];
        for path in paths {
            assert_eq!(
                required_access(&Method::DELETE, path, true, true),
                Access::Role(Role::Admin),
                "{path}"
            );
        }

        let app = Router::new()
            .route(
                "/api/studies/{uid}",
                axum::routing::delete(|| async { "ok" }),
            )
            .route(
                "/api/series/{uid}",
                axum::routing::delete(|| async { "ok" }),
            )
            .route(
                "/api/instances/{sop}",
                axum::routing::delete(|| async { "ok" }),
            )
            .route(
                "/dicom-web/studies/{study}",
                axum::routing::delete(|| async { "ok" }),
            )
            .route(
                "/dicom-web/studies/{study}/series/{series}",
                axum::routing::delete(|| async { "ok" }),
            )
            .route(
                "/dicom-web/studies/{study}/series/{series}/instances/{instance}",
                axum::routing::delete(|| async { "ok" }),
            )
            .layer(axum::middleware::from_fn({
                let auth = AuthState::from_config(&config());
                move |req, next| auth_middleware(auth.clone(), req, next)
            }));

        let reader = hs256(&hs_header(), &claims(&["reader"]), SECRET);
        let writer = hs256(&hs_header(), &claims(&["writer"]), SECRET);
        let admin = hs256(&hs_header(), &claims(&["admin"]), SECRET);

        for path in paths {
            assert_eq!(
                call(&app, Method::DELETE, path, None).await.status(),
                StatusCode::UNAUTHORIZED,
                "unauth {path}"
            );
            assert_eq!(
                call(&app, Method::DELETE, path, Some(&reader))
                    .await
                    .status(),
                StatusCode::FORBIDDEN,
                "reader {path}"
            );
            assert_eq!(
                call(&app, Method::DELETE, path, Some(&writer))
                    .await
                    .status(),
                StatusCode::FORBIDDEN,
                "writer {path}"
            );
            assert_eq!(
                call(&app, Method::DELETE, path, Some(&admin))
                    .await
                    .status(),
                StatusCode::OK,
                "admin {path}"
            );
        }
    }

    #[tokio::test]
    async fn middleware_honors_health_and_prometheus_auth_flags() {
        let make_app = |auth: AuthState| {
            Router::new()
                .route("/healthz", get(echo))
                .route("/readyz", get(echo))
                .route("/metrics", get(echo))
                .layer(axum::middleware::from_fn(move |req, next| {
                    auth_middleware(auth.clone(), req, next)
                }))
        };

        // allow_anonymous_health = true, prometheus_require_auth = true
        let app = make_app(AuthState::from_config_with_metrics(&config(), true));
        assert_eq!(
            call(&app, Method::GET, "/healthz", None).await.status(),
            StatusCode::OK
        );
        assert_eq!(
            call(&app, Method::GET, "/readyz", None).await.status(),
            StatusCode::OK
        );
        assert_eq!(
            call(&app, Method::GET, "/metrics", None).await.status(),
            StatusCode::UNAUTHORIZED
        );

        // allow_anonymous_health = false, prometheus_require_auth = false
        let mut cfg = config();
        cfg.allow_anonymous_health = false;
        let app = make_app(AuthState::from_config_with_metrics(&cfg, false));
        assert_eq!(
            call(&app, Method::GET, "/healthz", None).await.status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            call(&app, Method::GET, "/readyz", None).await.status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            call(&app, Method::GET, "/metrics", None).await.status(),
            StatusCode::OK
        );
    }
}
