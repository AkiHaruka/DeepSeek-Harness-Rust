//! Durable MCP OAuth records, aligned with
//! `@deepseek-ai/dsh-mcp-client/src/oauth-credentials.ts`.
//!
//! This module owns the durable record schemas, the entry-owned registration
//! address, `client`/`saveClient`/`invalidateClient`, grant binding checks, and
//! token refresh/writeback. Interactive authorization lives in `oauth.rs`.
//!
//! Record bodies are written in the owning plugin's own format and the shared
//! document only ever sees `{ kind: "grant", payload }`; a payload that this
//! module cannot interpret is a `binding` authorization failure, never a
//! rewrite.

use std::fmt::Write as _;
use std::sync::Arc;

use dsh_cordis::Context;
use dsh_credentials::{CredentialsService, is_credential_key};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::time::{SystemTime, UNIX_EPOCH};
use url::Url;

use crate::oauth::OAuthProtocolError;
use crate::oauth_options::McpOAuthConfig;

/// Discriminant of a stored client registration (upstream `ClientRecordSchema.type`).
pub const CLIENT_RECORD_TYPE: &str = "mcp-oauth-client";

/// Discriminant of a stored authorization grant (upstream `GrantSchema.type`).
pub const GRANT_RECORD_TYPE: &str = "mcp-oauth-grant";

/// Every record schema is versioned and only version 1 is admitted.
const RECORD_VERSION: u32 = 1;

/// Infix that marks a registration record as owned by one managed entry.
const CLIENT_KEY_INFIX: &str = "-client-";

/// Message of an insecure authorization or resource URL.
pub const INSECURE_URL_MESSAGE: &str = "MCP OAuth requires HTTPS except for loopback HTTP";

/// Why a saved grant cannot satisfy this connection (upstream
/// `McpAuthorizationReason`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum McpAuthorizationReason {
    /// No grant is stored.
    Missing,
    /// The stored tokens expired and cannot be refreshed.
    Expired,
    /// The stored grant belongs to another endpoint, client, scope, or identity.
    Binding,
    /// The authorization server rejected the stored grant.
    Rejected,
    /// The stored grant lacks a scope the server now requires.
    Scope,
}

impl McpAuthorizationReason {
    /// The wire spelling of this reason.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Missing => "missing",
            Self::Expired => "expired",
            Self::Binding => "binding",
            Self::Rejected => "rejected",
            Self::Scope => "scope",
        }
    }
}

impl std::fmt::Display for McpAuthorizationReason {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Upstream `McpAuthorizationRequired`: the grant on disk cannot satisfy this
/// connection, and the reason says why. The message carries no upstream text
/// and no token value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct McpAuthorizationRequired {
    /// Why authorization is required again.
    pub reason: McpAuthorizationReason,
}

impl McpAuthorizationRequired {
    /// The error code this failure reports.
    pub const CODE: &'static str = "MCP_AUTHORIZATION_REQUIRED";
}

impl std::fmt::Display for McpAuthorizationRequired {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "MCP OAuth requires authorization: {}",
            self.reason
        )
    }
}

impl std::error::Error for McpAuthorizationRequired {}

/// The local error codes this module raises (upstream `MCP_LOCAL_ERROR_CODES`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum McpLocalErrorCode {
    /// OAuth is configured but no credentials provider is mounted.
    CredentialsUnavailable,
    /// An OAuth step failed locally.
    OAuthFailed,
    /// The explicit OAuth authorization deadline elapsed.
    Timeout,
}

impl McpLocalErrorCode {
    /// The wire spelling of this code.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CredentialsUnavailable => "MCP_CREDENTIALS_UNAVAILABLE",
            Self::OAuthFailed => "MCP_OAUTH_FAILED",
            Self::Timeout => "MCP_TIMEOUT",
        }
    }
}

/// Upstream `McpLocalError`: a local failure whose message contains no expanded
/// configuration and no upstream text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpLocalError {
    /// Which failure class this is.
    pub code: McpLocalErrorCode,
    /// Model-visible message.
    pub message: String,
}

impl McpLocalError {
    /// An OAuth step that failed locally.
    pub fn oauth_failed(message: impl Into<String>) -> Self {
        Self {
            code: McpLocalErrorCode::OAuthFailed,
            message: message.into(),
        }
    }

    /// OAuth configured without a credentials provider.
    pub fn credentials_unavailable() -> Self {
        Self {
            code: McpLocalErrorCode::CredentialsUnavailable,
            message: "MCP OAuth requires a credentials provider".to_string(),
        }
    }
}

impl std::fmt::Display for McpLocalError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for McpLocalError {}

/// RFC 6749 token response as the SDK stores it (upstream `OAuthTokensSchema`).
///
/// The SDK schema strips unknown keys, which is what plain `serde` does for a
/// struct without `deny_unknown_fields`, so a stored token set written by
/// another client keeps only the fields this struct names.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OAuthTokens {
    /// Bearer token value.
    pub access_token: String,
    /// Token type as issued.
    pub token_type: String,
    /// OIDC identity token, when the server issued one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id_token: Option<String>,
    /// Lifetime in seconds, when the server stated one.
    #[serde(
        default,
        deserialize_with = "deserialize_option_f64_coerce",
        skip_serializing_if = "Option::is_none"
    )]
    pub expires_in: Option<f64>,
    /// Granted scope, when the server stated one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    /// Rotation token for the next refresh.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refresh_token: Option<String>,
    /// Authorization-server identity stamped by the SDK.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,
}

fn deserialize_option_f64_coerce<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<f64>, D::Error> {
    let value = Option::<Value>::deserialize(deserializer)?;
    match value {
        None => Ok(None),
        Some(Value::Number(number)) => number
            .as_f64()
            .map(Some)
            .ok_or_else(|| serde::de::Error::custom("expires_in must be a finite number")),
        Some(Value::String(text)) if text.trim().is_empty() => Ok(Some(0.0)),
        Some(Value::String(text)) => text
            .parse::<f64>()
            .map(Some)
            .map_err(|_| serde::de::Error::custom("expires_in must be a number")),
        Some(Value::Bool(value)) => Ok(Some(if value { 1.0 } else { 0.0 })),
        Some(Value::Null) => Ok(Some(0.0)),
        Some(_) => Err(serde::de::Error::custom("expires_in must be a number")),
    }
}

/// Refreshed token payload and its absolute expiration time in epoch milliseconds.
#[derive(Debug, Clone, PartialEq)]
pub struct RefreshedOAuthTokens {
    pub tokens: OAuthTokens,
    pub expires_at: Option<f64>,
}

/// Refresh an OAuth grant with the upstream token form and safe error classification.
pub async fn refresh_authorization(
    client: &reqwest::Client,
    discovery: &crate::oauth::OAuthDiscoveryState,
    client_information: &ClientInformation,
    refresh_token: &str,
    resource: Option<&str>,
) -> Result<RefreshedOAuthTokens, OAuthProtocolError> {
    let mut fields = vec![
        ("grant_type", "refresh_token"),
        ("refresh_token", refresh_token),
    ];
    if let Some(resource) = resource {
        fields.push(("resource", resource));
    }
    let mut tokens = token_request(client, discovery, client_information, fields).await?;
    if tokens.refresh_token.is_none() {
        tokens.refresh_token = Some(refresh_token.to_string());
    }
    let expires_at = tokens.expires_in.map(|expires_in| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs_f64()
            * 1000.0
            + expires_in * 1000.0
    });
    Ok(RefreshedOAuthTokens { tokens, expires_at })
}

pub(crate) async fn token_request<'a>(
    client: &reqwest::Client,
    discovery: &crate::oauth::OAuthDiscoveryState,
    client_information: &ClientInformation,
    mut fields: Vec<(&'a str, &'a str)>,
) -> Result<OAuthTokens, OAuthProtocolError> {
    let endpoint = match discovery.authorization_server_metadata.as_ref() {
        Some(metadata) => metadata
            .get("token_endpoint")
            .and_then(Value::as_str)
            .ok_or(OAuthProtocolError::DiscoveryFailed)?
            .to_string(),
        None => Url::parse(&discovery.authorization_server_url)
            .and_then(|url| url.join("/token"))
            .map_err(|_| OAuthProtocolError::DiscoveryFailed)?
            .to_string(),
    };
    assert_oauth_url(&endpoint).map_err(|_| OAuthProtocolError::TokenRequestFailed)?;
    let supported = discovery
        .authorization_server_metadata
        .as_ref()
        .and_then(|metadata| metadata.get("token_endpoint_auth_methods_supported"))
        .and_then(Value::as_array)
        .map(|methods| methods.iter().filter_map(Value::as_str).collect::<Vec<_>>())
        .unwrap_or_default();
    let method = select_client_auth_method(client_information, &supported);
    fields.retain(|(key, _)| !matches!(*key, "client_id" | "client_secret"));
    let mut request = client
        .post(&endpoint)
        .header(reqwest::header::ACCEPT, "application/json");
    match method {
        "client_secret_basic" => {
            request = request.basic_auth(
                &client_information.client_id,
                client_information.client_secret.as_deref(),
            );
        }
        "client_secret_post" => {
            fields.push(("client_id", client_information.client_id.as_str()));
            if let Some(secret) = client_information.client_secret.as_deref() {
                fields.push(("client_secret", secret));
            }
        }
        _ => fields.push(("client_id", client_information.client_id.as_str())),
    }
    let response = request
        .form(&fields)
        .send()
        .await
        .map_err(|_| OAuthProtocolError::TokenRequestFailed)?;
    parse_token_response(response).await
}

fn select_client_auth_method(information: &ClientInformation, supported: &[&str]) -> &'static str {
    let has_secret = information.client_secret.is_some();
    if let Some(method) = information.token_endpoint_auth_method.as_deref()
        && matches!(
            method,
            "client_secret_basic" | "client_secret_post" | "none"
        )
        && (supported.is_empty() || supported.contains(&method))
    {
        return match method {
            "client_secret_basic" => "client_secret_basic",
            "client_secret_post" => "client_secret_post",
            _ => "none",
        };
    }
    if supported.is_empty() {
        return if has_secret {
            "client_secret_basic"
        } else {
            "none"
        };
    }
    if has_secret && supported.contains(&"client_secret_basic") {
        return "client_secret_basic";
    }
    if has_secret && supported.contains(&"client_secret_post") {
        return "client_secret_post";
    }
    if supported.contains(&"none") {
        return "none";
    }
    if has_secret {
        "client_secret_post"
    } else {
        "none"
    }
}

async fn parse_token_response(
    response: reqwest::Response,
) -> Result<OAuthTokens, OAuthProtocolError> {
    let status = response.status();
    let body = response
        .json::<Value>()
        .await
        .map_err(|_| OAuthProtocolError::InvalidResponse)?;
    if !status.is_success() {
        return Err(OAuthProtocolError::from_response(
            status,
            &body,
            OAuthProtocolError::TokenRequestFailed,
        ));
    }
    let mut body = body;
    if let Some(object) = body.as_object_mut() {
        object.remove("issuer");
    }
    serde_json::from_value(body).map_err(|_| OAuthProtocolError::InvalidResponse)
}

/// RFC 7591 client information, the union of the registered and the full
/// registration forms (upstream `OAuthClientInformation` |
/// `OAuthClientInformationFull`).
///
/// Only `client_id` is required; every other field is present exactly when the
/// authorization server published it, and unknown keys are dropped on read like
/// the SDK schema's strip behaviour. Metadata values are not re-validated as
/// URLs here; the durable layer only has to hand the SDK back what was stored.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ClientInformation {
    /// Registered client identifier.
    pub client_id: String,
    /// Registered client secret, when the server issued a confidential client.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_secret: Option<String>,
    /// Registration timestamp in seconds since the epoch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_id_issued_at: Option<f64>,
    /// Secret expiry in seconds since the epoch; 0 means no expiry.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_secret_expires_at: Option<f64>,
    /// Authorization-server identity stamped by the SDK.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,
    /// Redirect URIs the registration accepted.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub redirect_uris: Option<Vec<String>>,
    /// Token endpoint authentication method the registration selected.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_endpoint_auth_method: Option<String>,
    /// Grant types the registration may use.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub grant_types: Option<Vec<String>>,
    /// Response types the registration may request.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response_types: Option<Vec<String>>,
    /// Application type the registration declared.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub application_type: Option<String>,
    /// Human-readable client name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_name: Option<String>,
    /// Client home page.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_uri: Option<String>,
    /// Client logo.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub logo_uri: Option<String>,
    /// Scope the registration requested.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    /// Administrative contacts.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub contacts: Option<Vec<String>>,
    /// Terms of service.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tos_uri: Option<String>,
    /// Privacy policy.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub policy_uri: Option<String>,
    /// Client JSON Web Key Set location.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jwks_uri: Option<String>,
    /// Inline client JSON Web Key Set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jwks: Option<Value>,
    /// Software identifier.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub software_id: Option<String>,
    /// Software version.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub software_version: Option<String>,
    /// Signed software statement.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub software_statement: Option<String>,
}

/// One stored registration (upstream `ClientRecordSchema`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientRecord {
    /// Schema version; only 1 is admitted.
    pub version: u32,
    /// Record discriminant.
    #[serde(rename = "type")]
    pub record_type: String,
    /// Authorization server the registration belongs to.
    pub issuer: String,
    /// Client information as the server returned it.
    pub information: ClientInformation,
}

impl ClientRecord {
    /// The record written for one registration, exactly as upstream composes it.
    pub fn new(issuer: impl Into<String>, information: ClientInformation) -> Self {
        Self {
            version: RECORD_VERSION,
            record_type: CLIENT_RECORD_TYPE.to_string(),
            issuer: issuer.into(),
            information,
        }
    }

    fn from_payload(payload: &Value) -> Option<Self> {
        let record: Self = serde_json::from_value(payload.clone()).ok()?;
        (record.version == RECORD_VERSION && record.record_type == CLIENT_RECORD_TYPE)
            .then_some(record)
    }
}

/// One registration as the SDK consumes it: the stored information plus the
/// issuer it is bound to (upstream returns `{ ...information, issuer }`).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct StoredClientInformation {
    /// Registered client information.
    #[serde(flatten)]
    pub information: ClientInformation,
    /// Authorization server the registration is bound to.
    pub issuer: String,
}

/// Committed tokens bound to one authorization identity and resolved MCP
/// endpoint (upstream `GrantSchema`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpOAuthGrant {
    /// Schema version; only 1 is admitted.
    pub version: u32,
    /// Record discriminant.
    #[serde(rename = "type")]
    pub record_type: String,
    /// Stable grant identity; a rotated grant is a different identity.
    pub id: String,
    /// Resolved MCP endpoint this grant authorizes.
    pub server_url: String,
    /// Authorization server that issued the grant.
    pub issuer: String,
    /// Registration record that owns this grant.
    pub client_key: String,
    /// Client identifier used for this grant.
    pub client_id: String,
    /// Configured client identity the grant was authorized under.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub configured_client_id: Option<String>,
    /// Configured scope the grant was authorized under.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub configured_scope: Option<String>,
    /// Resource indicator the grant is bound to.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resource: Option<String>,
    /// Authorization-server metadata discovered when the grant was issued.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>,
    /// Issued tokens.
    pub tokens: OAuthTokens,
    /// Absolute epoch-millisecond expiry, when the server stated a lifetime.
    #[serde(with = "js_number", default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<f64>,
}

impl McpOAuthGrant {
    fn from_payload(payload: &Value) -> Option<Self> {
        let object = payload.as_object()?;
        // Zod's optional fields reject an explicit null; plain serde would read
        // one as absent, so the nulls are refused here first.
        for field in [
            "configuredClientId",
            "configuredScope",
            "resource",
            "metadata",
            "expiresAt",
        ] {
            if object.get(field).is_some_and(Value::is_null) {
                return None;
            }
        }
        let grant: Self = serde_json::from_value(payload.clone()).ok()?;
        let admitted = grant.version == RECORD_VERSION
            && grant.record_type == GRANT_RECORD_TYPE
            && is_uuid(&grant.id)
            && Url::parse(&grant.server_url).is_ok()
            && grant
                .resource
                .as_deref()
                .is_none_or(|resource| Url::parse(resource).is_ok())
            && is_credential_key(&grant.client_key)
            && grant
                .metadata
                .as_ref()
                .is_none_or(|metadata| metadata.is_object());
        admitted.then_some(grant)
    }
}

/// Write a JS number, so an integral `expiresAt` lands in the shared document as
/// `1700000000000`, which is what `JSON.stringify` produces upstream, rather
/// than the `1700000000000.0` a plain `f64` serialization would emit.
mod js_number {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(value: &Option<f64>, serializer: S) -> Result<S::Ok, S::Error> {
        match value {
            None => serializer.serialize_none(),
            Some(number)
                if number.fract() == 0.0
                    && *number >= i64::MIN as f64
                    && *number <= i64::MAX as f64 =>
            {
                serializer.serialize_i64(*number as i64)
            }
            Some(number) => serializer.serialize_f64(*number),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<f64>, D::Error> {
        Option::<f64>::deserialize(deserializer)
    }
}

/// Canonical hyphenated UUID shape, the form the upstream `z.uuid()` accepts and
/// the only form the SDK writes. Version and variant nibbles are not
/// constrained here: refusing a UUID the harness itself wrote would be worse
/// than admitting one a newer validator would reject.
fn is_uuid(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    for (index, byte) in bytes.iter().enumerate() {
        let expected_dash = matches!(index, 8 | 13 | 18 | 23);
        if expected_dash {
            if *byte != b'-' {
                return false;
            }
        } else if !byte.is_ascii_hexdigit() {
            return false;
        }
    }
    true
}

/// Encode an OAuth payload for the credential provider's opaque record storage
/// (upstream `oauthRecord`). The JSON round trip drops absent optional fields,
/// so a stored payload never carries an explicit null.
pub fn oauth_record<T: Serialize>(payload: &T) -> anyhow::Result<Value> {
    let payload = serde_json::to_value(payload)?;
    Ok(json!({ "kind": "grant", "payload": payload }))
}

/// Require HTTPS, or HTTP on a loopback host, for an OAuth request or browser
/// page (upstream `assertOAuthUrl`).
///
/// An unparseable URL fails as the upstream `new URL` does; a parseable one
/// with any other scheme or host fails with `MCP_OAUTH_FAILED`.
pub fn assert_oauth_url(value: &str) -> anyhow::Result<()> {
    let url = Url::parse(value)?;
    let loopback = matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
    if url.scheme() != "https" && !(url.scheme() == "http" && loopback) {
        return Err(anyhow::Error::new(McpLocalError::oauth_failed(
            INSECURE_URL_MESSAGE,
        )));
    }
    Ok(())
}

fn authorization_required(reason: McpAuthorizationReason) -> anyhow::Error {
    anyhow::Error::new(McpAuthorizationRequired { reason })
}

/// The grant payload of a stored record, when the record is a grant at all.
fn grant_payload(record: &Value) -> Option<&Value> {
    match record.get("kind").and_then(Value::as_str) {
        Some("grant") => record.get("payload"),
        _ => None,
    }
}

/// Owns an entry's grant and compatible client registrations; never starts
/// interactive authorization (upstream `McpOAuthCredentials`).
pub struct McpOAuthCredentials {
    ctx: Context,
    config: McpOAuthConfig,
    key: String,
}

impl McpOAuthCredentials {
    /// Bind one entry's credential address to the mounted credentials provider.
    ///
    /// The address is admitted as upstream admits it: it must already be a
    /// `<scope>/<id>` key, and the schema that produced the config has already
    /// required the `mcp-client/` scope, so an entry can never address a record
    /// another plugin owns.
    pub fn new(ctx: &Context, config: McpOAuthConfig) -> anyhow::Result<Self> {
        let key = config.credential_key().to_string();
        if !is_credential_key(&key) {
            let error = McpLocalError::oauth_failed(format!(
                "MCP OAuth credential key \"{key}\" must be \"<scope>/<id>\""
            ));
            return Err(anyhow::Error::new(error));
        }
        let store = Self {
            ctx: ctx.clone(),
            config,
            key,
        };
        // Upstream resolves the provider while constructing the entry, so a
        // composition that configures OAuth without a provider fails here
        // rather than at the first authorization attempt.
        store.credentials()?;
        Ok(store)
    }

    /// Durable address of the entry's active grant.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// The validated configuration this entry was built with.
    pub fn config(&self) -> &McpOAuthConfig {
        &self.config
    }

    fn credentials(&self) -> anyhow::Result<Arc<CredentialsService>> {
        self.ctx
            .get_named("credentials")
            .and_then(|service| service.downcast::<CredentialsService>().ok())
            .ok_or_else(|| anyhow::Error::new(McpLocalError::credentials_unavailable()))
    }

    /// Address a registration for the configured client ID and scope
    /// (upstream `clientKey`).
    ///
    /// The digest covers the endpoint, issuer, callback, and the configured
    /// client identity and scope, so a changed option re-registers instead of
    /// reusing a client the server issued for other bindings.
    pub fn client_key(&self, server_url: &str, issuer: &str, redirect_uri: &str) -> String {
        let material = json!([
            server_url,
            issuer,
            redirect_uri,
            self.config.client_id(),
            self.config.scope(),
        ]);
        let digest = Sha256::digest(material.to_string().as_bytes());
        let mut hex = String::with_capacity(64);
        for byte in digest.iter() {
            write!(hex, "{byte:02x}").expect("writing into a String cannot fail");
        }
        let (scope, id) = self
            .key
            .split_once('/')
            .expect("the credential key was validated at construction");
        format!("{scope}/{id}{CLIENT_KEY_INFIX}{hex}")
    }

    /// Read a registration, including its token endpoint authentication
    /// method (upstream `client`).
    ///
    /// An absent record is `None`; a record this module cannot interpret, or
    /// one registered for another issuer, is a `binding` failure and is left
    /// untouched.
    pub fn client(
        &self,
        key: &str,
        issuer: &str,
    ) -> anyhow::Result<Option<StoredClientInformation>> {
        let credentials = self.credentials()?;
        let Some(record) = credentials.read_record(key) else {
            return Ok(None);
        };
        let Some(payload) = grant_payload(&record) else {
            return Err(authorization_required(McpAuthorizationReason::Binding));
        };
        let Some(parsed) = ClientRecord::from_payload(payload) else {
            return Err(authorization_required(McpAuthorizationReason::Binding));
        };
        if parsed.issuer != issuer {
            return Err(authorization_required(McpAuthorizationReason::Binding));
        }
        Ok(Some(StoredClientInformation {
            information: parsed.information,
            issuer: issuer.to_string(),
        }))
    }

    /// Persist a registration, refusing to overwrite a record this module does
    /// not own (upstream `saveClient`).
    ///
    /// The compatibility check runs inside the write lock against the record as
    /// it stands on disk, so a concurrent writer cannot turn this into an
    /// overwrite of somebody else's record.
    pub fn save_client(
        &self,
        key: &str,
        issuer: &str,
        information: &ClientInformation,
    ) -> anyhow::Result<()> {
        let credentials = self.credentials()?;
        let record = oauth_record(&ClientRecord::new(issuer, information.clone()))?;
        credentials.modify_record(key, move |current| {
            if let Some(current) = current.as_ref() {
                let compatible = grant_payload(current)
                    .and_then(ClientRecord::from_payload)
                    .is_some();
                if !compatible {
                    return Err(anyhow::Error::new(McpLocalError::oauth_failed(
                        "MCP OAuth client record is incompatible",
                    )));
                }
            }
            Ok(Some(record.clone()))
        })?;
        Ok(())
    }

    /// Delete a rejected dynamic registration; a configured client identity is
    /// preserved because the entry did not create it (upstream
    /// `invalidateClient`).
    pub fn invalidate_client(&self, key: &str) -> anyhow::Result<()> {
        if self.config.client_id().is_none() {
            self.credentials()?.remove_record(key)?;
        }
        Ok(())
    }

    /// Reject a missing grant or one bound to another endpoint, client, or
    /// scope (upstream `parse`).
    fn parse(&self, record: Option<&Value>, server_url: &str) -> anyhow::Result<McpOAuthGrant> {
        let Some(record) = record else {
            return Err(authorization_required(McpAuthorizationReason::Missing));
        };
        let Some(grant) = grant_payload(record).and_then(McpOAuthGrant::from_payload) else {
            return Err(authorization_required(McpAuthorizationReason::Binding));
        };
        if grant.server_url != server_url
            || grant.configured_client_id.as_deref() != self.config.client_id()
            || grant.configured_scope.as_deref() != self.config.scope()
        {
            return Err(authorization_required(McpAuthorizationReason::Binding));
        }
        Ok(grant)
    }

    /// Read the entry's compatible grant (upstream `read`).
    pub fn read(&self, server_url: &str) -> anyhow::Result<McpOAuthGrant> {
        let record = self.credentials()?.read_record(&self.key);
        self.parse(record.as_ref(), server_url)
    }

    /// Refresh and atomically persist a grant while preserving its binding.
    pub async fn refresh(&self, server_url: &str) -> anyhow::Result<McpOAuthGrant> {
        self.refresh_inner(server_url, None).await
    }

    pub async fn refresh_if_access_token(
        &self,
        server_url: &str,
        access_token: &str,
    ) -> anyhow::Result<McpOAuthGrant> {
        self.refresh_inner(server_url, Some(access_token)).await
    }

    async fn refresh_inner(
        &self,
        server_url: &str,
        expected_access_token: Option<&str>,
    ) -> anyhow::Result<McpOAuthGrant> {
        let current = self.read(server_url)?;
        if expected_access_token.is_some_and(|token| token != current.tokens.access_token) {
            return Ok(current);
        }
        let refresh_token = current
            .tokens
            .refresh_token
            .as_deref()
            .ok_or_else(|| authorization_required(McpAuthorizationReason::Expired))?;
        let metadata: crate::oauth::OAuthDiscoveryState = current
            .metadata
            .as_ref()
            .and_then(|value| serde_json::from_value(value.clone()).ok())
            .ok_or_else(|| authorization_required(McpAuthorizationReason::Binding))?;
        let client = self
            .client(&current.client_key, &current.issuer)?
            .ok_or_else(|| authorization_required(McpAuthorizationReason::Binding))?;
        let http = reqwest::Client::builder()
            .timeout(std::time::Duration::from_millis(
                self.config.request_timeout_ms(),
            ))
            .build()?;
        let refreshed = refresh_authorization(
            &http,
            &metadata,
            &client.information,
            refresh_token,
            current.resource.as_deref(),
        )
        .await
        .map_err(|error| {
            if matches!(
                error,
                OAuthProtocolError::InvalidGrant
                    | OAuthProtocolError::InvalidClient
                    | OAuthProtocolError::UnauthorizedClient
            ) {
                authorization_required(McpAuthorizationReason::Rejected)
            } else {
                anyhow::Error::new(McpLocalError::oauth_failed(error.to_string()))
            }
        })?;
        let mut updated = current.clone();
        updated.tokens = refreshed.tokens;
        updated.expires_at = refreshed.expires_at;
        let record = oauth_record(&updated)?;
        let expected_id = current.id;
        self.credentials()?
            .modify_record(&self.key, move |stored| {
                let still_current = stored
                    .as_ref()
                    .and_then(grant_payload)
                    .and_then(McpOAuthGrant::from_payload)
                    .is_some_and(|grant| grant.id == expected_id);
                if !still_current {
                    return Err(authorization_required(McpAuthorizationReason::Binding));
                }
                Ok(Some(record.clone()))
            })?;
        self.read(server_url)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::oauth_options::McpOAuthConfigInput;
    use std::path::PathBuf;
    use tempfile::TempDir;

    const SERVER_URL: &str = "https://mcp.example.com/mcp";
    const ISSUER: &str = "https://auth.example.com";
    const REDIRECT_URI: &str = "http://127.0.0.1:3080/api/mcp/oauth/callback";
    const GRANT_ID: &str = "6f1c3c1e-1a2b-4c3d-8e4f-5a6b7c8d9e0f";

    /// Digest of `JSON.stringify([serverUrl, issuer, redirectUri, null, null])`,
    /// computed with the upstream expression so a drift in the digest input
    /// fails here instead of silently re-registering every server.
    const DYNAMIC_CLIENT_DIGEST: &str =
        "7c6732813747d1853a217de4170749919ece0c165afcac88f87ee36b1f28c3a6";

    /// Digest of the same array with the configured client ID and scope.
    const CONFIGURED_CLIENT_DIGEST: &str =
        "cc5b93559f1076f9c41eebc089a6802c6338afbe3d85d66c66fdab76214456c4";

    struct World {
        dir: TempDir,
        ctx: Context,
        credentials: Arc<CredentialsService>,
        store: McpOAuthCredentials,
    }

    fn world(input: McpOAuthConfigInput) -> World {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let credentials = CredentialsService::new(
            &ctx,
            Some(dir.path().join(".credentials.yaml")),
            Some(dir.path().to_path_buf()),
        );
        let store =
            McpOAuthCredentials::new(&ctx, McpOAuthConfig::resolve(input).unwrap()).unwrap();
        World {
            dir,
            ctx,
            credentials,
            store,
        }
    }

    fn input(credential_key: &str) -> McpOAuthConfigInput {
        McpOAuthConfigInput {
            credential_key: credential_key.to_string(),
            ..Default::default()
        }
    }

    fn document(world: &World) -> PathBuf {
        world.dir.path().join(".credentials.yaml")
    }

    fn reason(error: &anyhow::Error) -> Option<McpAuthorizationReason> {
        error
            .downcast_ref::<McpAuthorizationRequired>()
            .map(|required| required.reason)
    }

    fn local_code(error: &anyhow::Error) -> Option<McpLocalErrorCode> {
        error
            .downcast_ref::<McpLocalError>()
            .map(|local| local.code)
    }

    fn grant_record(world: &World) -> Value {
        let mut payload = json!({
            "version": 1,
            "type": "mcp-oauth-grant",
            "id": GRANT_ID,
            "serverUrl": SERVER_URL,
            "issuer": ISSUER,
            "clientKey": world.store.client_key(SERVER_URL, ISSUER, REDIRECT_URI),
            "clientId": "client-1",
            "tokens": {
                "access_token": "private-access",
                "token_type": "Bearer",
                "scope": "tools",
                "refresh_token": "private-refresh",
                "expires_in": 3600,
            },
            "expiresAt": 1_700_000_000_000_i64,
        });
        if let Some(client_id) = world.store.config().client_id() {
            payload["configuredClientId"] = json!(client_id);
        }
        if let Some(scope) = world.store.config().scope() {
            payload["configuredScope"] = json!(scope);
        }
        json!({ "kind": "grant", "payload": payload })
    }

    #[test]
    fn client_key_matches_the_upstream_digest_vector() {
        let dynamic = world(input("mcp-client/linear"));
        let key = dynamic.store.client_key(SERVER_URL, ISSUER, REDIRECT_URI);
        assert_eq!(
            key,
            format!("mcp-client/linear-client-{DYNAMIC_CLIENT_DIGEST}")
        );
        assert!(
            is_credential_key(&key),
            "the derived key must be addressable"
        );

        let configured = world(McpOAuthConfigInput {
            client_id: Some("pre-registered-client".to_string()),
            scope: Some("tools".to_string()),
            ..input("mcp-client/linear")
        });
        assert_eq!(
            configured
                .store
                .client_key(SERVER_URL, ISSUER, REDIRECT_URI),
            format!("mcp-client/linear-client-{CONFIGURED_CLIENT_DIGEST}")
        );
        // Every binding input participates in the digest.
        assert_ne!(
            configured
                .store
                .client_key(SERVER_URL, ISSUER, REDIRECT_URI),
            configured
                .store
                .client_key("https://mcp.example.com/other", ISSUER, REDIRECT_URI)
        );
    }

    #[test]
    fn a_registration_round_trips_through_the_shared_document() {
        let world = world(input("mcp-client/linear"));
        let key = world.store.client_key(SERVER_URL, ISSUER, REDIRECT_URI);
        assert!(world.store.client(&key, ISSUER).unwrap().is_none());

        let information = ClientInformation {
            client_id: "dynamic-client".to_string(),
            client_secret: Some("client-secret".to_string()),
            token_endpoint_auth_method: Some("none".to_string()),
            ..Default::default()
        };
        world.store.save_client(&key, ISSUER, &information).unwrap();
        let stored = world.store.client(&key, ISSUER).unwrap().unwrap();
        assert_eq!(stored.information, information);
        assert_eq!(stored.issuer, ISSUER);
        let serialized = serde_json::to_value(&stored).unwrap();
        assert_eq!(serialized["client_id"], json!("dynamic-client"));
        assert_eq!(serialized["issuer"], json!(ISSUER));

        let record = world.credentials.read_record(&key).unwrap();
        assert_eq!(record["kind"], json!("grant"));
        assert_eq!(record["payload"]["version"], json!(1));
        assert_eq!(record["payload"]["type"], json!(CLIENT_RECORD_TYPE));
        assert_eq!(record["payload"]["issuer"], json!(ISSUER));
        assert_eq!(
            record["payload"]["information"]["client_id"],
            json!("dynamic-client")
        );

        world
            .store
            .save_client(
                &key,
                ISSUER,
                &ClientInformation {
                    client_id: "updated".to_string(),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(
            world
                .store
                .client(&key, ISSUER)
                .unwrap()
                .unwrap()
                .information
                .client_id,
            "updated"
        );

        let error = world
            .store
            .client(&key, "https://other.invalid")
            .unwrap_err();
        assert_eq!(reason(&error), Some(McpAuthorizationReason::Binding));
    }

    #[test]
    fn incompatible_client_records_are_refused_and_left_untouched() {
        let world = world(input("mcp-client/linear"));
        let key = world.store.client_key(SERVER_URL, ISSUER, REDIRECT_URI);
        for record in [
            json!({ "kind": "api-key", "key": "private" }),
            json!({ "kind": "grant", "payload": {} }),
        ] {
            world
                .credentials
                .write_record(&key, record.clone())
                .unwrap();
            let error = world.store.client(&key, ISSUER).unwrap_err();
            assert_eq!(reason(&error), Some(McpAuthorizationReason::Binding));
            let error = world
                .store
                .save_client(
                    &key,
                    ISSUER,
                    &ClientInformation {
                        client_id: "replacement".to_string(),
                        ..Default::default()
                    },
                )
                .unwrap_err();
            assert_eq!(local_code(&error), Some(McpLocalErrorCode::OAuthFailed));
            assert!(error.to_string().contains("incompatible"));
            assert_eq!(world.credentials.read_record(&key).unwrap(), record);
        }
    }

    #[test]
    fn invalidate_client_keeps_a_configured_identity() {
        let dynamic = world(input("mcp-client/linear"));
        let key = dynamic.store.client_key(SERVER_URL, ISSUER, REDIRECT_URI);
        dynamic
            .store
            .save_client(
                &key,
                ISSUER,
                &ClientInformation {
                    client_id: "dynamic-client".to_string(),
                    ..Default::default()
                },
            )
            .unwrap();
        dynamic.store.invalidate_client(&key).unwrap();
        assert!(dynamic.credentials.read_record(&key).is_none());

        let configured = world(McpOAuthConfigInput {
            client_id: Some("pre-registered-client".to_string()),
            ..input("mcp-client/linear")
        });
        let key = configured
            .store
            .client_key(SERVER_URL, ISSUER, REDIRECT_URI);
        configured
            .store
            .save_client(
                &key,
                ISSUER,
                &ClientInformation {
                    client_id: "pre-registered-client".to_string(),
                    ..Default::default()
                },
            )
            .unwrap();
        configured.store.invalidate_client(&key).unwrap();
        assert!(configured.credentials.read_record(&key).is_some());
    }

    #[test]
    fn a_registration_write_preserves_comments_and_foreign_keys() {
        let world = world(input("mcp-client/linear"));
        std::fs::write(
            document(&world),
            "version: 1
# managed by hand
records:
  # keep this note
  other-owner/record:
    kind: grant
    payload:
      v: 1
foreignTool:
  enabled: true
",
        )
        .unwrap();
        let key = world.store.client_key(SERVER_URL, ISSUER, REDIRECT_URI);
        world
            .store
            .save_client(
                &key,
                ISSUER,
                &ClientInformation {
                    client_id: "dynamic-client".to_string(),
                    ..Default::default()
                },
            )
            .unwrap();
        let text = std::fs::read_to_string(document(&world)).unwrap();
        assert!(text.contains("# managed by hand"), "{text}");
        assert!(text.contains("# keep this note"), "{text}");
        assert!(text.contains("foreignTool:"), "{text}");
        assert!(text.contains("other-owner/record:"), "{text}");
        assert!(text.contains("mcp-oauth-client"), "{text}");
    }

    #[test]
    fn a_missing_or_incompatible_grant_reports_the_upstream_reason() {
        let world = world(input("mcp-client/linear"));
        let error = world.store.read(SERVER_URL).unwrap_err();
        assert_eq!(reason(&error), Some(McpAuthorizationReason::Missing));
        assert_eq!(
            error.to_string(),
            "MCP OAuth requires authorization: missing"
        );

        let valid = grant_record(&world);
        let mut variants: Vec<Value> = vec![
            json!({ "kind": "api-key", "key": "private" }),
            json!({ "kind": "grant", "payload": {} }),
        ];
        let with = |path: &str, value: Value| {
            let mut record = valid.clone();
            let payload = record["payload"].as_object_mut().unwrap();
            if value.is_null() {
                payload.remove(path);
            } else {
                payload.insert(path.to_string(), value);
            }
            record
        };
        variants.push(with("clientKey", json!("invalid-key")));
        variants.push(with("serverUrl", json!("https://mcp.example.com/another")));
        variants.push(with("configuredClientId", json!("different")));
        variants.push(with("configuredScope", json!("different")));
        variants.push(with("id", json!("not-a-uuid")));
        variants.push(with("version", json!(2)));
        variants.push(with("type", json!("mcp-oauth-client")));
        variants.push(with("tokens", json!({ "token_type": "Bearer" })));
        {
            let mut record = valid.clone();
            record["payload"]["configuredScope"] = Value::Null;
            variants.push(record);
        }

        for record in variants {
            world
                .credentials
                .write_record(world.store.key(), record.clone())
                .unwrap();
            let error = world.store.read(SERVER_URL).unwrap_err();
            assert_eq!(
                reason(&error),
                Some(McpAuthorizationReason::Binding),
                "record {record} must be refused as a binding failure"
            );
            assert_eq!(
                error.to_string(),
                "MCP OAuth requires authorization: binding"
            );
        }
    }

    #[test]
    fn read_returns_the_grant_bound_to_this_endpoint() {
        let world = world(McpOAuthConfigInput {
            client_id: Some("pre-registered-client".to_string()),
            scope: Some("tools".to_string()),
            ..input("mcp-client/linear")
        });
        world
            .credentials
            .write_record(world.store.key(), grant_record(&world))
            .unwrap();
        let grant = world.store.read(SERVER_URL).unwrap();
        assert_eq!(grant.id, GRANT_ID);
        assert_eq!(grant.server_url, SERVER_URL);
        assert_eq!(grant.issuer, ISSUER);
        assert_eq!(grant.client_id, "client-1");
        assert_eq!(
            grant.configured_client_id.as_deref(),
            Some("pre-registered-client")
        );
        assert_eq!(grant.configured_scope.as_deref(), Some("tools"));
        assert_eq!(grant.tokens.access_token, "private-access");
        assert_eq!(
            grant.tokens.refresh_token.as_deref(),
            Some("private-refresh")
        );
        assert_eq!(grant.tokens.expires_in, Some(3600.0));
        assert_eq!(grant.expires_at, Some(1_700_000_000_000.0));

        // Round-tripping the grant keeps an integer epoch millisecond and drops
        // absent optional fields, exactly like the upstream JSON round trip.
        let serialized = oauth_record(&grant).unwrap();
        let payload = &serialized["payload"];
        assert_eq!(payload["expiresAt"], json!(1_700_000_000_000_i64));
        assert!(payload["expiresAt"].is_i64());
        assert!(payload.get("resource").is_none());
        assert!(payload.get("metadata").is_none());

        // A grant for another configured client or scope is a binding failure.
        for other in [
            McpOAuthConfigInput {
                client_id: Some("another-client".to_string()),
                scope: Some("tools".to_string()),
                ..input("mcp-client/linear")
            },
            McpOAuthConfigInput {
                client_id: Some("pre-registered-client".to_string()),
                scope: Some("other".to_string()),
                ..input("mcp-client/linear")
            },
        ] {
            let other_store =
                McpOAuthCredentials::new(&world.ctx, McpOAuthConfig::resolve(other).unwrap())
                    .unwrap();
            let error = other_store.read(SERVER_URL).unwrap_err();
            assert_eq!(reason(&error), Some(McpAuthorizationReason::Binding));
        }
    }

    #[test]
    fn oauth_record_wraps_a_payload_as_a_grant() {
        let record = oauth_record(&ClientRecord::new(
            ISSUER,
            ClientInformation {
                client_id: "client-1".to_string(),
                ..Default::default()
            },
        ))
        .unwrap();
        assert_eq!(
            record,
            json!({
                "kind": "grant",
                "payload": {
                    "version": 1,
                    "type": "mcp-oauth-client",
                    "issuer": ISSUER,
                    "information": { "client_id": "client-1" },
                },
            })
        );
    }

    #[test]
    fn oauth_urls_require_https_except_on_loopback() {
        for accepted in [
            "https://example.invalid/mcp",
            "http://localhost/mcp",
            "http://127.0.0.1:3080/callback",
            "http://[::1]/mcp",
        ] {
            assert!(
                assert_oauth_url(accepted).is_ok(),
                "{accepted} must be accepted"
            );
        }
        assert_eq!(
            Url::parse("http://[::1]/mcp").unwrap().host_str(),
            Some("[::1]")
        );
        for refused in [
            "http://example.invalid/mcp",
            "http://192.0.2.1/mcp",
            "http://localhost.example.invalid/mcp",
            "ftp://localhost/mcp",
        ] {
            let error = assert_oauth_url(refused).unwrap_err();
            assert_eq!(
                local_code(&error),
                Some(McpLocalErrorCode::OAuthFailed),
                "{refused} must be refused"
            );
            assert_eq!(error.to_string(), INSECURE_URL_MESSAGE);
        }
        // An unparseable URL fails before any scheme decision, like new URL().
        assert!(assert_oauth_url("not a url").is_err());
    }

    #[test]
    fn an_entry_requires_a_credentials_provider() {
        let ctx = Context::root();
        let config = McpOAuthConfig::resolve(input("mcp-client/linear")).unwrap();
        let error = McpOAuthCredentials::new(&ctx, config).err().unwrap();
        assert_eq!(
            local_code(&error),
            Some(McpLocalErrorCode::CredentialsUnavailable)
        );
        assert_eq!(
            error.to_string(),
            "MCP OAuth requires a credentials provider"
        );
    }
}
