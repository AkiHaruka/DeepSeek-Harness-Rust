//! OAuth 2.0 PKCE state manager & `/api/mcp/oauth/callback` handler for hosted MCP servers.

use std::collections::HashMap;
use std::sync::Arc;

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use base64::Engine;
use dsh_credentials::CredentialsService;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};

pub const MCP_OAUTH_CALLBACK_PATH: &str = "/api/mcp/oauth/callback";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PkcePair {
    pub code_verifier: String,
    pub code_challenge: String,
    pub challenge_method: &'static str,
}

impl PkcePair {
    pub fn generate() -> Self {
        let verifier = format!(
            "{}{}",
            dsh_util::random_uuid().replace('-', ""),
            dsh_util::random_uuid().replace('-', "")
        );
        Self::from_verifier(verifier)
    }

    pub fn from_verifier(verifier: impl Into<String>) -> Self {
        let code_verifier = verifier.into();
        let digest = Sha256::digest(code_verifier.as_bytes());
        let code_challenge = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(digest);
        Self {
            code_verifier,
            code_challenge,
            challenge_method: "S256",
        }
    }
}

#[derive(Debug, Clone)]
pub struct PendingOAuthFlow {
    pub server_name: String,
    pub pkce: PkcePair,
    pub client_id: String,
    pub token_url: Option<String>,
    pub redirect_uri: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OAuthCallbackResult {
    pub server_name: String,
    pub credential_ref: String,
    pub code_verifier: String,
    pub has_token: bool,
}

#[derive(Default)]
pub struct McpOAuthState {
    pending: RwLock<HashMap<String, PendingOAuthFlow>>,
}

impl McpOAuthState {
    pub fn begin_flow(
        &self,
        server_name: impl Into<String>,
        authorization_endpoint: &str,
        token_url: Option<String>,
        client_id: impl Into<String>,
        redirect_uri: impl Into<String>,
    ) -> (String, String, PkcePair) {
        let server_name = server_name.into();
        let client_id = client_id.into();
        let redirect_uri = redirect_uri.into();
        let state = dsh_util::random_uuid().replace('-', "");
        let pkce = PkcePair::generate();
        let sep = if authorization_endpoint.contains('?') { '&' } else { '?' };
        let url = format!(
            "{authorization_endpoint}{sep}response_type=code&client_id={}&redirect_uri={}&state={}&code_challenge={}&code_challenge_method={}",
            url_encode(&client_id),
            url_encode(&redirect_uri),
            url_encode(&state),
            url_encode(&pkce.code_challenge),
            pkce.challenge_method
        );
        self.pending.write().insert(
            state.clone(),
            PendingOAuthFlow {
                server_name,
                pkce: pkce.clone(),
                client_id,
                token_url,
                redirect_uri,
            },
        );
        (url, state, pkce)
    }

    pub async fn complete_callback(
        &self,
        state: &str,
        code: &str,
        credentials: Option<&Arc<CredentialsService>>,
    ) -> anyhow::Result<OAuthCallbackResult> {
        let flow = self
            .pending
            .write()
            .remove(state)
            .ok_or_else(|| anyhow::anyhow!("unknown or expired MCP OAuth state"))?;
        if code.trim().is_empty() {
            anyhow::bail!("missing authorization code in OAuth callback");
        }

        let token_value = if let Some(ref token_url) = flow.token_url {
            let client = reqwest::Client::new();
            let form_body = format!(
                "grant_type=authorization_code&code={}&redirect_uri={}&client_id={}&code_verifier={}",
                url_encode(code),
                url_encode(&flow.redirect_uri),
                url_encode(&flow.client_id),
                url_encode(&flow.pkce.code_verifier),
            );
            let resp = client
                .post(token_url)
                .header("Content-Type", "application/x-www-form-urlencoded")
                .body(form_body)
                .send()
                .await?;
            let status = resp.status();
            let val: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
            if !status.is_success() {
                anyhow::bail!("MCP OAuth token exchange failed ({status}): {val}");
            }
            val.get("access_token")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string()
        } else {
            code.to_string()
        };

        let ref_name = format!("MCP_OAUTH_{}", flow.server_name.to_ascii_uppercase().replace('-', "_"));
        let has_token = !token_value.is_empty();
        if has_token && let Some(creds) = credentials {
            creds.set_ref(&ref_name, &token_value)?;
        }

        Ok(OAuthCallbackResult {
            server_name: flow.server_name,
            credential_ref: ref_name,
            code_verifier: flow.pkce.code_verifier,
            has_token,
        })
    }
}

pub fn handle_oauth_callback_query(raw_query: &str) -> (Option<String>, Option<String>, Option<String>) {
    let mut state = None;
    let mut code = None;
    let mut err = None;
    for pair in raw_query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        match k {
            "state" => state = Some(url_decode(v)),
            "code" => code = Some(url_decode(v)),
            "error" => err = Some(url_decode(v)),
            _ => {}
        }
    }
    (state, code, err)
}

pub fn oauth_error_response(status: StatusCode, msg: &str) -> Response {
    (
        status,
        axum::Json(json!({ "ok": false, "error": msg })),
    )
        .into_response()
}

fn url_encode(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for b in raw.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn url_decode(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
        } else if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(h), Some(l)) = (
                (bytes[i + 1] as char).to_digit(16),
                (bytes[i + 2] as char).to_digit(16),
            )
        {
            out.push(((h << 4) | l) as u8);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}
