use std::collections::{HashSet, VecDeque};
use std::net::IpAddr;

use axum::http::{HeaderMap, Uri};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use dsh_storage::StorageJsonService;
use dsh_util::now_millis;
use hmac::{Hmac, Mac};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

type HmacSha256 = Hmac<Sha256>;

const AUTH_DOMAIN: &str = "auth";
const AUTH_RECORD_KEY: &str = "browser-session";
const MAX_API_TOKENS: usize = 1024;
const DEFAULT_COOKIE_MAX_AGE_DAYS: u64 = 30;

/// Validate that the configured bind host is not a wildcard address (`0.0.0.0`, `::`, etc.)
/// unless `allow_wildcard` is explicitly enabled with non-empty `trusted_hosts`.
pub fn validate_bind_host(host: &str) -> anyhow::Result<()> {
    validate_bind_host_with_options(host, false, &[])
}

pub fn validate_bind_host_with_options(
    host: &str,
    allow_wildcard: bool,
    trusted_hosts: &[String],
) -> anyhow::Result<()> {
    let trimmed = host.trim();
    if trimmed.is_empty() {
        anyhow::bail!("webserver: bind host cannot be empty");
    }
    let clean = trimmed
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(trimmed);
    let no_zone = clean.split('%').next().unwrap_or(clean);
    if let Ok(ip) = no_zone.parse::<IpAddr>() {
        let is_mapped_unspec = matches!(ip, IpAddr::V6(v6) if v6.to_ipv4_mapped().is_some_and(|v4| v4.is_unspecified()));
        if ip.is_unspecified() || is_mapped_unspec {
            if !allow_wildcard {
                anyhow::bail!(
                    "webserver: wildcard bind address {host:?} is rejected; specify a concrete loopback or interface IP"
                );
            }
            if trusted_hosts.is_empty() {
                anyhow::bail!(
                    "webserver: wildcard bind address {host:?} requires at least one trustedHosts entry"
                );
            }
        }
        return Ok(());
    }
    if no_zone.eq_ignore_ascii_case("localhost") {
        return Ok(());
    }
    anyhow::bail!("webserver: bind host {host:?} must be a concrete IP literal or 'localhost'")
}

/// Validate a `trustedHosts` entry (`host` or `host:port` bare authority without path/userinfo).
pub fn validate_trusted_host(entry: &str) -> anyhow::Result<()> {
    if entry.is_empty()
        || entry.chars().any(char::is_whitespace)
        || entry.contains('/')
        || entry.contains('@')
        || entry.contains('?')
        || entry.contains('#')
        || entry.contains("://")
    {
        anyhow::bail!("client-connection: trustedHosts entry {entry:?} is not a bare host[:port] authority");
    }
    let parsed: Uri = format!("http://{entry}")
        .parse()
        .map_err(|_| anyhow::anyhow!("client-connection: invalid trustedHosts entry {entry:?}"))?;
    if parsed.authority().is_none() {
        anyhow::bail!("client-connection: invalid trustedHosts entry {entry:?}");
    }
    Ok(())
}

pub struct HostOriginTrustPolicy {
    bound_host: String,
    trusted_hosts: Vec<String>,
}

impl HostOriginTrustPolicy {
    pub fn new(bound_host: impl Into<String>, trusted_hosts: Vec<String>) -> Self {
        Self {
            bound_host: bound_host.into(),
            trusted_hosts,
        }
    }

    pub fn is_trusted_request(&self, headers: &HeaderMap) -> bool {
        let Some(host_val) = headers.get("host").and_then(|v| v.to_str().ok()) else {
            return false;
        };
        if !self.is_allowed_authority(host_val, "http") {
            return false;
        }
        if let Some(sec_fetch) = headers.get("sec-fetch-site").and_then(|v| v.to_str().ok())
            && sec_fetch.trim().eq_ignore_ascii_case("cross-site")
        {
            return false;
        }
        if let Some(origin_val) = headers.get("origin").and_then(|v| v.to_str().ok()) {
            let trimmed = origin_val.trim();
            if trimmed.eq_ignore_ascii_case("null") {
                return false;
            }
            let Ok(uri) = trimmed.parse::<Uri>() else {
                return false;
            };
            let Some(scheme) = uri.scheme_str() else {
                return false;
            };
            if scheme != "http" && scheme != "https" {
                return false;
            }
            let Some(origin_auth) = uri.authority().map(|a| a.as_str()) else {
                return false;
            };
            if !same_authority_under_scheme(origin_auth, host_val, scheme) {
                return false;
            }
        }
        true
    }

    fn is_allowed_authority(&self, authority: &str, scheme: &str) -> bool {
        let Some((req_host, req_port)) = parse_host_port(authority, scheme) else {
            return false;
        };
        if is_loopback_name(&req_host) {
            return true;
        }
        let bound_clean = extract_hostname(&self.bound_host);
        if req_host.eq_ignore_ascii_case(&bound_clean) {
            return true;
        }
        self.trusted_hosts.iter().any(|t| {
            let has_explicit_port = t.rsplit_once(':').is_some_and(|(h, p)| {
                !h.ends_with(']') && !p.is_empty() && p.chars().all(|c| c.is_ascii_digit())
            }) || (t.starts_with('[') && t.contains("]:"));
            let Some((t_host, t_port)) = parse_host_port(t, scheme) else {
                return false;
            };
            if has_explicit_port {
                req_host.eq_ignore_ascii_case(&t_host) && req_port == t_port
            } else {
                req_host.eq_ignore_ascii_case(&t_host)
            }
        })
    }
}

fn same_authority_under_scheme(origin_auth: &str, host_auth: &str, scheme: &str) -> bool {
    let Some((oh, op)) = parse_host_port(origin_auth, scheme) else {
        return false;
    };
    let Some((hh, hp)) = parse_host_port(host_auth, scheme) else {
        return false;
    };
    oh.eq_ignore_ascii_case(&hh) && op == hp
}

fn parse_host_port(authority: &str, scheme: &str) -> Option<(String, u16)> {
    let default_port = if scheme == "https" { 443 } else { 80 };
    let uri: Uri = format!("{scheme}://{authority}").parse().ok()?;
    let auth = uri.authority()?;
    let host = auth.host().trim_matches(['[', ']']).to_ascii_lowercase();
    if host.is_empty() {
        return None;
    }
    let port = auth.port_u16().unwrap_or(default_port);
    Some((host, port))
}

fn extract_hostname(authority: &str) -> String {
    if let Some(rest) = authority.strip_prefix('[')
        && let Some((host, _)) = rest.split_once(']')
    {
        return host.to_ascii_lowercase();
    }
    authority
        .split(':')
        .next()
        .unwrap_or(authority)
        .to_ascii_lowercase()
}

fn is_loopback_name(host: &str) -> bool {
    matches!(host, "localhost" | "127.0.0.1" | "::1")
}

#[derive(Debug, Serialize, Deserialize)]
struct StoredSigningSecret {
    version: u32,
    secret: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CookiePayload {
    version: u32,
    authority: String,
    issued_at: u64,
    expires_at: u64,
}

pub struct BrowserAuthService {
    launch_token: String,
    signing_key: [u8; 32],
    cookie_name: String,
    max_age_ms: u64,
    api_token_hashes: RwLock<VecDeque<[u8; 32]>>,
    api_token_set: RwLock<HashSet<[u8; 32]>>,
}

fn resolve_fixed_launch_token() -> Option<String> {
    if let Ok(path) = std::env::var("DSH_WEB_TOKEN_FILE") {
        let trimmed_path = path.trim();
        if !trimmed_path.is_empty()
            && let Ok(content) = std::fs::read_to_string(trimmed_path)
        {
            let tok = content.trim().to_string();
            if !tok.is_empty() {
                return Some(tok);
            }
        }
    }
    if let Ok(tok) = std::env::var("DSH_WEB_TOKEN") {
        let trimmed = tok.trim().to_string();
        if !trimmed.is_empty() {
            return Some(trimmed);
        }
    }
    None
}

impl BrowserAuthService {
    pub fn new() -> Self {
        Self::with_storage(None, DEFAULT_COOKIE_MAX_AGE_DAYS)
    }

    pub fn with_storage(storage: Option<&StorageJsonService>, cookie_max_age_days: u64) -> Self {
        let launch_token = resolve_fixed_launch_token().unwrap_or_else(|| {
            let mut launch_bytes = [0u8; 32];
            fill_random(&mut launch_bytes);
            URL_SAFE_NO_PAD.encode(launch_bytes)
        });
        let digest = Sha256::digest(launch_token.as_bytes());
        let cookie_name = format!("dsh-auth-{}", URL_SAFE_NO_PAD.encode(digest));

        let signing_key = load_or_create_signing_key(storage);
        let max_age_ms = cookie_max_age_days.max(1) * 24 * 60 * 60 * 1000;

        Self {
            launch_token,
            signing_key,
            cookie_name,
            max_age_ms,
            api_token_hashes: RwLock::new(VecDeque::new()),
            api_token_set: RwLock::new(HashSet::new()),
        }
    }

    pub fn launch_token(&self) -> &str {
        &self.launch_token
    }

    pub fn cookie_name(&self) -> &str {
        &self.cookie_name
    }

    pub fn max_age_seconds(&self) -> u64 {
        self.max_age_ms / 1000
    }

    pub fn verify_launch_token(&self, candidate: &str) -> bool {
        ct_eq(candidate.as_bytes(), self.launch_token.as_bytes())
    }

    pub fn sign_cookie_value(&self, authority: &str) -> String {
        let issued_at = now_millis();
        let payload = CookiePayload {
            version: 1,
            authority: authority.to_string(),
            issued_at,
            expires_at: issued_at.saturating_add(self.max_age_ms),
        };
        let body = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&payload).unwrap_or_default());
        let mut mac = HmacSha256::new_from_slice(&self.signing_key).expect("32-byte key");
        mac.update(body.as_bytes());
        let sig = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
        format!("v1.{body}.{sig}")
    }

    pub fn verify_cookie_header(&self, headers: &HeaderMap, authority: &str) -> bool {
        let Some(cookie_hdr) = headers.get("cookie").and_then(|v| v.to_str().ok()) else {
            return false;
        };
        for pair in cookie_hdr.split(';') {
            let trimmed = pair.trim();
            if let Some((k, v)) = trimmed.split_once('=')
                && k.trim() == self.cookie_name
                && self.verify_cookie_token(v.trim(), authority)
            {
                return true;
            }
        }
        false
    }

    fn verify_cookie_token(&self, token: &str, expected_authority: &str) -> bool {
        let parts: Vec<&str> = token.split('.').collect();
        if parts.len() != 3 || parts[0] != "v1" {
            return false;
        }
        let body_b64 = parts[1];
        let sig_b64 = parts[2];
        let Ok(sig_bytes) = URL_SAFE_NO_PAD.decode(sig_b64) else {
            return false;
        };
        let mut mac = HmacSha256::new_from_slice(&self.signing_key).expect("32-byte key");
        mac.update(body_b64.as_bytes());
        let expected_sig = mac.finalize().into_bytes();
        if !ct_eq(&sig_bytes, &expected_sig) {
            return false;
        }
        let Ok(body_bytes) = URL_SAFE_NO_PAD.decode(body_b64) else {
            return false;
        };
        let Ok(payload) = serde_json::from_slice::<CookiePayload>(&body_bytes) else {
            return false;
        };
        let now = now_millis();
        payload.version == 1
            && payload.authority.eq_ignore_ascii_case(expected_authority)
            && payload.issued_at <= now
            && now < payload.expires_at
    }

    pub fn issue_api_token(&self) -> String {
        let mut raw = [0u8; 32];
        fill_random(&mut raw);
        let tok = URL_SAFE_NO_PAD.encode(raw);
        let hash: [u8; 32] = Sha256::digest(tok.as_bytes()).into();
        let mut order = self.api_token_hashes.write();
        let mut set = self.api_token_set.write();
        if order.len() >= MAX_API_TOKENS
            && let Some(evicted) = order.pop_front()
        {
            set.remove(&evicted);
        }
        order.push_back(hash);
        set.insert(hash);
        tok
    }

    pub fn verify_bearer(&self, headers: &HeaderMap) -> bool {
        let Some(auth) = headers.get("authorization").and_then(|v| v.to_str().ok()) else {
            return false;
        };
        let Some(tok) = auth.strip_prefix("Bearer ").map(str::trim) else {
            return false;
        };
        let hash: [u8; 32] = Sha256::digest(tok.as_bytes()).into();
        self.api_token_set.read().contains(&hash)
    }

    pub fn is_authenticated(&self, headers: &HeaderMap) -> bool {
        if self.verify_bearer(headers) {
            return true;
        }
        let Some(host) = headers.get("host").and_then(|v| v.to_str().ok()) else {
            return false;
        };
        self.verify_cookie_header(headers, host)
    }
}

impl Default for BrowserAuthService {
    fn default() -> Self {
        Self::new()
    }
}

fn load_or_create_signing_key(storage: Option<&StorageJsonService>) -> [u8; 32] {
    if let Some(store) = storage {
        if let Ok(Some(rec)) = store.read_record::<StoredSigningSecret>(AUTH_DOMAIN, AUTH_RECORD_KEY)
            && rec.version == 1
            && let Ok(bytes) = URL_SAFE_NO_PAD.decode(&rec.secret)
            && bytes.len() == 32
        {
            let mut key = [0u8; 32];
            key.copy_from_slice(&bytes);
            return key;
        }
        let mut key = [0u8; 32];
        fill_random(&mut key);
        let rec = StoredSigningSecret {
            version: 1,
            secret: URL_SAFE_NO_PAD.encode(key),
        };
        let _ = store.write_record(AUTH_DOMAIN, AUTH_RECORD_KEY, &rec);
        return key;
    }
    let mut key = [0u8; 32];
    fill_random(&mut key);
    key
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && bool::from(a.ct_eq(b))
}

fn fill_random(buf: &mut [u8; 32]) {
    let u1 = uuid::Uuid::new_v4();
    let u2 = uuid::Uuid::new_v4();
    buf[..16].copy_from_slice(u1.as_bytes());
    buf[16..].copy_from_slice(u2.as_bytes());
}
