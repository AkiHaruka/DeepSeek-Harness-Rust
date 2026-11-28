use std::collections::HashSet;

use axum::http::{HeaderMap, Uri};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, Mac};
use parking_lot::RwLock;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

type HmacSha256 = Hmac<Sha256>;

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
        if !self.is_allowed_authority(host_val) {
            return false;
        }
        if let Some(origin_val) = headers.get("origin").and_then(|v| v.to_str().ok()) {
            let Ok(uri) = origin_val.parse::<Uri>() else {
                return false;
            };
            let Some(auth) = uri.authority().map(|a| a.as_str()) else {
                return false;
            };
            if !self.is_allowed_authority(auth) {
                return false;
            }
        }
        true
    }

    fn is_allowed_authority(&self, authority: &str) -> bool {
        let hostname = extract_hostname(authority);
        if is_loopback_name(&hostname) {
            return true;
        }
        if hostname.eq_ignore_ascii_case(&extract_hostname(&self.bound_host)) {
            return true;
        }
        self.trusted_hosts.iter().any(|t| {
            authority.eq_ignore_ascii_case(t)
                || hostname.eq_ignore_ascii_case(&extract_hostname(t))
        })
    }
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

pub struct BrowserAuthService {
    launch_token: String,
    signing_key: [u8; 32],
    cookie_name: String,
    api_tokens: RwLock<HashSet<String>>,
}

impl BrowserAuthService {
    pub fn new() -> Self {
        let mut launch_bytes = [0u8; 32];
        let mut key_bytes = [0u8; 32];
        fill_random(&mut launch_bytes);
        fill_random(&mut key_bytes);
        let launch_token = URL_SAFE_NO_PAD.encode(launch_bytes);
        let digest = Sha256::digest(launch_token.as_bytes());
        let cookie_name = format!("dsh-auth-{}", URL_SAFE_NO_PAD.encode(digest));
        Self {
            launch_token,
            signing_key: key_bytes,
            cookie_name,
            api_tokens: RwLock::new(HashSet::new()),
        }
    }

    pub fn launch_token(&self) -> &str {
        &self.launch_token
    }

    pub fn cookie_name(&self) -> &str {
        &self.cookie_name
    }

    pub fn verify_launch_token(&self, candidate: &str) -> bool {
        ct_eq(candidate.as_bytes(), self.launch_token.as_bytes())
    }

    pub fn sign_cookie_value(&self, authority: &str) -> String {
        let payload = format!("{authority}:v1");
        let mut mac = HmacSha256::new_from_slice(&self.signing_key).expect("32-byte key");
        mac.update(payload.as_bytes());
        let sig = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
        let p_b64 = URL_SAFE_NO_PAD.encode(payload.as_bytes());
        format!("{p_b64}.{sig}")
    }

    pub fn verify_cookie_header(&self, headers: &HeaderMap, authority: &str) -> bool {
        let Some(cookie_hdr) = headers.get("cookie").and_then(|v| v.to_str().ok()) else {
            return false;
        };
        let expected = self.sign_cookie_value(authority);
        for pair in cookie_hdr.split(';') {
            let trimmed = pair.trim();
            if let Some((k, v)) = trimmed.split_once('=')
                && k.trim() == self.cookie_name
                && ct_eq(v.trim().as_bytes(), expected.as_bytes())
            {
                return true;
            }
        }
        false
    }

    pub fn issue_api_token(&self) -> String {
        let mut raw = [0u8; 32];
        fill_random(&mut raw);
        let tok = URL_SAFE_NO_PAD.encode(raw);
        self.api_tokens.write().insert(tok.clone());
        tok
    }

    pub fn verify_bearer(&self, headers: &HeaderMap) -> bool {
        let Some(auth) = headers.get("authorization").and_then(|v| v.to_str().ok()) else {
            return false;
        };
        let Some(tok) = auth.strip_prefix("Bearer ").map(str::trim) else {
            return false;
        };
        self.api_tokens.read().contains(tok)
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

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && bool::from(a.ct_eq(b))
}

fn fill_random(buf: &mut [u8; 32]) {
    let u1 = uuid::Uuid::new_v4();
    let u2 = uuid::Uuid::new_v4();
    buf[..16].copy_from_slice(u1.as_bytes());
    buf[16..].copy_from_slice(u2.as_bytes());
}
