//! Explicit MCP OAuth authorization: protocol helpers, attempt lifecycle,
//! callback registry and browser response pages for hosted MCP servers.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use base64::Engine;
use dsh_authorization::{
    AuthorizationFlow, AuthorizationInteraction, AuthorizationMethod, AuthorizationRequest,
    AuthorizationService, AuthorizationSession, AuthorizationStatus,
};
use dsh_cordis::Context;
use dsh_credentials::CredentialsService;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::sync::{oneshot, watch};
use tokio::time::Duration;
use tokio_util::sync::CancellationToken;
use url::Url;
use uuid::Uuid;

use crate::oauth_credentials::{
    ClientInformation, McpLocalError, McpLocalErrorCode, McpOAuthGrant, OAuthTokens, oauth_record,
};
use crate::oauth_options::McpOAuthConfig;

pub const MCP_OAUTH_CALLBACK_PATH: &str = "/api/mcp/oauth/callback";

/// OAuth discovery details retained from the resource and authorization servers.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OAuthDiscoveryState {
    pub authorization_server_url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub authorization_server_metadata: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resource: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resource_metadata: Option<Value>,
}

/// Client metadata supplied to OAuth dynamic registration.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct OAuthClientMetadata {
    pub client_name: String,
    pub redirect_uris: Vec<String>,
    pub grant_types: Vec<String>,
    pub response_types: Vec<String>,
    pub token_endpoint_auth_method: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
}

/// State and client metadata equivalent to the upstream `OAuthClientProvider` contract.
#[derive(Debug, Clone)]
pub struct OAuthClientProvider {
    pub redirect_url: String,
    pub client_metadata: OAuthClientMetadata,
    pub state: String,
}

impl OAuthClientProvider {
    pub fn new(
        redirect_url: impl Into<String>,
        state: impl Into<String>,
        scope: Option<String>,
    ) -> Self {
        let redirect_url = redirect_url.into();
        Self {
            client_metadata: OAuthClientMetadata {
                client_name: "DeepSeek Harness".to_string(),
                redirect_uris: vec![redirect_url.clone()],
                grant_types: vec![
                    "authorization_code".to_string(),
                    "refresh_token".to_string(),
                ],
                response_types: vec!["code".to_string()],
                token_endpoint_auth_method: "none".to_string(),
                scope,
            },
            redirect_url,
            state: state.into(),
        }
    }
}

/// Input needed to validate one authorization-server redirect without handling HTTP itself.
#[derive(Debug, Clone)]
pub struct OAuthCallbackInput<'a> {
    pub method: &'a str,
    pub request_url: &'a str,
    pub redirect_url: &'a str,
    pub expected_state: &'a str,
    pub expected_issuer: Option<&'a str>,
    pub issuer_parameter_supported: bool,
    pub consumed: bool,
}

/// Validated authorization response returned to the caller for exchange or safe rejection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OAuthCallbackProtocolResult {
    pub code: Option<String>,
    pub error: Option<String>,
    pub issuer: Option<String>,
    pub consumed: bool,
}

/// Authorization-code exchange parameters not retained by the protocol layer.
#[derive(Debug, Clone, Copy)]
pub struct OAuthAuthorizationCodeExchange<'a> {
    pub code: &'a str,
    pub code_verifier: &'a str,
    pub redirect_uri: &'a str,
    pub issuer: Option<&'a str>,
    pub resource: Option<&'a str>,
}

/// Safe OAuth protocol failure; provider response bodies and transport errors are never surfaced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OAuthProtocolError {
    InvalidClient,
    InvalidGrant,
    UnauthorizedClient,
    DiscoveryFailed,
    RegistrationFailed,
    CallbackInvalid,
    CallbackConsumed,
    TokenRequestFailed,
    InvalidResponse,
}

impl std::fmt::Display for OAuthProtocolError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::InvalidClient => "MCP OAuth client registration was rejected",
            Self::InvalidGrant => "MCP OAuth grant was rejected",
            Self::UnauthorizedClient => "MCP OAuth client is not authorized",
            Self::DiscoveryFailed => "MCP OAuth discovery failed",
            Self::RegistrationFailed => "MCP OAuth client registration failed",
            Self::CallbackInvalid => "MCP OAuth callback is invalid",
            Self::CallbackConsumed => "MCP OAuth callback was already consumed",
            Self::TokenRequestFailed => "MCP OAuth token request failed",
            Self::InvalidResponse => "MCP OAuth server returned an invalid response",
        })
    }
}

impl std::error::Error for OAuthProtocolError {}

impl OAuthProtocolError {
    pub(crate) fn from_response(
        _status: reqwest::StatusCode,
        body: &Value,
        fallback: Self,
    ) -> Self {
        match body.get("error").and_then(Value::as_str) {
            Some("invalid_client") => Self::InvalidClient,
            Some("invalid_grant") => Self::InvalidGrant,
            Some("unauthorized_client") => Self::UnauthorizedClient,
            _ => fallback,
        }
    }
}

/// Resource metadata followed by authorization-server metadata discovery.
pub async fn discover_oauth(
    client: &reqwest::Client,
    resource_url: &str,
    resource_metadata_url: Option<&str>,
) -> Result<OAuthDiscoveryState, OAuthProtocolError> {
    let resource_url = Url::parse(resource_url).map_err(|_| OAuthProtocolError::DiscoveryFailed)?;
    let mut resource_metadata = None;
    let resource_metadata_endpoint = match resource_metadata_url {
        Some(url) => Some(Url::parse(url).map_err(|_| OAuthProtocolError::DiscoveryFailed)?),
        None => well_known_url(&resource_url, "oauth-protected-resource").ok(),
    };
    if let Some(endpoint) = resource_metadata_endpoint {
        resource_metadata = match get_json_optional(client, endpoint.as_str()).await {
            Ok(metadata) => metadata,
            Err(OAuthProtocolError::InvalidResponse) => {
                return Err(OAuthProtocolError::InvalidResponse);
            }
            Err(_) => None,
        };
    }
    let issuer = resource_metadata
        .as_ref()
        .and_then(|metadata| metadata.get("authorization_servers"))
        .and_then(Value::as_array)
        .and_then(|issuers| issuers.first())
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| {
            let mut root = resource_url.clone();
            root.set_path("/");
            root.set_query(None);
            root.set_fragment(None);
            root.to_string()
        });
    let issuer_url = Url::parse(&issuer).map_err(|_| OAuthProtocolError::DiscoveryFailed)?;
    let mut authorization_server_metadata = None;
    for endpoint in discovery_urls(&issuer_url, "oauth-authorization-server") {
        if let Some(metadata) = get_json_optional(client, endpoint.as_str()).await? {
            validate_discovered_issuer(&issuer, &metadata)?;
            authorization_server_metadata = Some(metadata);
            break;
        }
    }
    if authorization_server_metadata.is_none() {
        for endpoint in discovery_urls(&issuer_url, "openid-configuration") {
            if let Some(metadata) = get_json_optional(client, endpoint.as_str()).await? {
                validate_discovered_issuer(&issuer, &metadata)?;
                authorization_server_metadata = Some(metadata);
                break;
            }
        }
    }
    Ok(OAuthDiscoveryState {
        authorization_server_url: issuer,
        authorization_server_metadata,
        resource: resource_metadata
            .as_ref()
            .and_then(|metadata| metadata.get("resource"))
            .and_then(Value::as_str)
            .map(str::to_string),
        resource_metadata,
    })
}

/// Return configured client identity without registration, or register a public client.
pub async fn client_information(
    client: &reqwest::Client,
    discovery: &OAuthDiscoveryState,
    provider: &OAuthClientProvider,
    configured_client_id: Option<&str>,
) -> Result<ClientInformation, OAuthProtocolError> {
    if let Some(client_id) = configured_client_id {
        return Ok(ClientInformation {
            client_id: client_id.to_string(),
            issuer: Some(discovery.authorization_server_url.clone()),
            ..Default::default()
        });
    }
    let registration_endpoint = match discovery.authorization_server_metadata.as_ref() {
        Some(metadata) => metadata
            .get("registration_endpoint")
            .and_then(Value::as_str)
            .ok_or(OAuthProtocolError::RegistrationFailed)?
            .to_string(),
        None => Url::parse(&discovery.authorization_server_url)
            .and_then(|url| url.join("/register"))
            .map_err(|_| OAuthProtocolError::RegistrationFailed)?
            .to_string(),
    };
    let response = client
        .post(&registration_endpoint)
        .json(&provider.client_metadata)
        .send()
        .await
        .map_err(|_| OAuthProtocolError::RegistrationFailed)?;
    let status = response.status();
    let body = response
        .json::<Value>()
        .await
        .map_err(|_| OAuthProtocolError::InvalidResponse)?;
    if !status.is_success() {
        return Err(OAuthProtocolError::from_response(
            status,
            &body,
            OAuthProtocolError::RegistrationFailed,
        ));
    }
    if !body
        .get("redirect_uris")
        .and_then(Value::as_array)
        .is_some_and(|uris| uris.iter().all(Value::is_string))
    {
        return Err(OAuthProtocolError::InvalidResponse);
    }
    let mut information: ClientInformation =
        serde_json::from_value(body).map_err(|_| OAuthProtocolError::InvalidResponse)?;
    if information.client_id.is_empty() {
        return Err(OAuthProtocolError::InvalidResponse);
    }
    information.issuer = Some(discovery.authorization_server_url.clone());
    Ok(information)
}

fn replace_query_parameters(url: &mut Url, parameters: &[(&str, &str)]) {
    let existing = url
        .query_pairs()
        .filter(|(key, _)| !parameters.iter().any(|(managed, _)| managed == key))
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect::<Vec<_>>();
    url.set_query(None);
    let mut query = url.query_pairs_mut();
    for (key, value) in existing {
        query.append_pair(&key, &value);
    }
    for (key, value) in parameters {
        query.append_pair(key, value);
    }
}

/// Construct the authorization request using the server metadata and PKCE S256 challenge.
pub fn authorization_url(
    discovery: &OAuthDiscoveryState,
    provider: &OAuthClientProvider,
    client_information: &ClientInformation,
    pkce: &PkcePair,
    scope: Option<&str>,
) -> Result<Url, OAuthProtocolError> {
    let mut url = match discovery.authorization_server_metadata.as_ref() {
        Some(metadata) => {
            let response_types = metadata
                .get("response_types_supported")
                .and_then(Value::as_array);
            if !response_types
                .is_some_and(|values| values.iter().any(|value| value.as_str() == Some("code")))
            {
                return Err(OAuthProtocolError::DiscoveryFailed);
            }
            if let Some(methods) = metadata
                .get("code_challenge_methods_supported")
                .and_then(Value::as_array)
                && !methods.iter().any(|value| value.as_str() == Some("S256"))
            {
                return Err(OAuthProtocolError::DiscoveryFailed);
            }
            let endpoint = metadata
                .get("authorization_endpoint")
                .and_then(Value::as_str)
                .ok_or(OAuthProtocolError::DiscoveryFailed)?;
            Url::parse(endpoint).map_err(|_| OAuthProtocolError::DiscoveryFailed)?
        }
        None => Url::parse(&discovery.authorization_server_url)
            .and_then(|url| url.join("/authorize"))
            .map_err(|_| OAuthProtocolError::DiscoveryFailed)?,
    };
    let mut parameters = vec![
        ("response_type", "code"),
        ("client_id", client_information.client_id.as_str()),
        ("redirect_uri", provider.redirect_url.as_str()),
        ("code_challenge", pkce.code_challenge.as_str()),
        ("code_challenge_method", "S256"),
    ];
    if !provider.state.is_empty() {
        parameters.push(("state", provider.state.as_str()));
    }
    if let Some(resource) = discovery.resource.as_deref() {
        parameters.push(("resource", resource));
    }
    if let Some(scope) = scope {
        parameters.push(("scope", scope));
        if scope
            .split_whitespace()
            .any(|value| value == "offline_access")
        {
            parameters.push(("prompt", "consent"));
        }
    }
    replace_query_parameters(&mut url, &parameters);
    Ok(url)
}

/// Validate origin, path, method, state, response parameter multiplicity and issuer.
pub fn validate_oauth_callback(
    input: OAuthCallbackInput<'_>,
) -> Result<OAuthCallbackProtocolResult, OAuthProtocolError> {
    let redirect =
        Url::parse(input.redirect_url).map_err(|_| OAuthProtocolError::CallbackInvalid)?;
    let request = Url::parse(input.request_url).map_err(|_| OAuthProtocolError::CallbackInvalid)?;
    if input.method != "GET"
        || request.origin() != redirect.origin()
        || request.path() != redirect.path()
    {
        return Err(OAuthProtocolError::CallbackInvalid);
    }
    let pairs = request.query_pairs().collect::<Vec<_>>();
    let values = |name: &str| {
        pairs
            .iter()
            .filter(|(key, _)| key == name)
            .map(|(_, value)| value.as_ref())
            .collect::<Vec<_>>()
    };
    let states = values("state");
    let codes = values("code");
    let errors = values("error");
    let issuers = values("iss");
    let state_matches = states.first().is_some_and(|state| {
        state.len() == input.expected_state.len()
            && bool::from(state.as_bytes().ct_eq(input.expected_state.as_bytes()))
    });
    if states.len() != 1
        || !state_matches
        || codes.len() > 1
        || errors.len() > 1
        || issuers.len() > 1
        || codes.is_empty() == errors.is_empty()
        || codes.first().is_some_and(|value| value.is_empty())
        || errors.first().is_some_and(|value| value.is_empty())
    {
        return Err(OAuthProtocolError::CallbackInvalid);
    }
    if input.consumed {
        return Err(OAuthProtocolError::CallbackConsumed);
    }
    let issuer = issuers.first().map(|value| (*value).to_string());
    if let Some(expected) = input.expected_issuer {
        if input.issuer_parameter_supported && issuer.is_none() {
            return Err(OAuthProtocolError::CallbackInvalid);
        }
        if issuer.as_deref().is_some_and(|value| value != expected) {
            return Err(OAuthProtocolError::CallbackInvalid);
        }
    }
    Ok(OAuthCallbackProtocolResult {
        code: codes.first().map(|value| (*value).to_string()),
        error: errors.first().map(|value| (*value).to_string()),
        issuer,
        consumed: true,
    })
}

/// Exchange an authorization code, keeping request/response secrets out of errors.
pub async fn exchange_authorization(
    client: &reqwest::Client,
    discovery: &OAuthDiscoveryState,
    client_information: &ClientInformation,
    exchange: OAuthAuthorizationCodeExchange<'_>,
) -> Result<OAuthTokens, OAuthProtocolError> {
    if let Some(metadata) = discovery.authorization_server_metadata.as_ref() {
        let expected = metadata.get("issuer").and_then(Value::as_str);
        let supported = metadata
            .get("authorization_response_iss_parameter_supported")
            .and_then(Value::as_bool)
            == Some(true);
        if let Some(expected) = expected {
            if supported && exchange.issuer.is_none() {
                return Err(OAuthProtocolError::CallbackInvalid);
            }
            if exchange.issuer.is_some_and(|issuer| issuer != expected) {
                return Err(OAuthProtocolError::CallbackInvalid);
            }
        }
    }
    let mut fields = vec![
        ("grant_type", "authorization_code"),
        ("code", exchange.code),
        ("redirect_uri", exchange.redirect_uri),
        ("code_verifier", exchange.code_verifier),
    ];
    if let Some(resource) = exchange.resource {
        fields.push(("resource", resource));
    }
    crate::oauth_credentials::token_request(client, discovery, client_information, fields).await
}

fn well_known_url(issuer: &Url, name: &str) -> Result<Url, OAuthProtocolError> {
    let mut url = issuer.clone();
    url.set_query(None);
    url.set_fragment(None);
    let suffix = issuer.path().trim_matches('/');
    let path = if suffix.is_empty() {
        format!("/.well-known/{name}")
    } else {
        format!("/.well-known/{name}/{suffix}")
    };
    url.set_path(&path);
    Ok(url)
}

fn discovery_urls(issuer: &Url, name: &str) -> Vec<Url> {
    let mut urls = Vec::new();
    if let Ok(url) = well_known_url(issuer, name) {
        urls.push(url);
    }
    if name == "openid-configuration" && issuer.path() != "/" {
        let mut url = issuer.clone();
        url.set_query(None);
        url.set_fragment(None);
        let path = format!("{}/.well-known/{name}", issuer.path().trim_end_matches('/'));
        url.set_path(&path);
        urls.push(url);
    }
    urls
}

fn validate_discovered_issuer(expected: &str, metadata: &Value) -> Result<(), OAuthProtocolError> {
    let issuer = metadata
        .get("issuer")
        .and_then(Value::as_str)
        .ok_or(OAuthProtocolError::DiscoveryFailed)?;
    if issuer == expected || (expected.ends_with('/') && issuer == expected.trim_end_matches('/')) {
        Ok(())
    } else {
        Err(OAuthProtocolError::DiscoveryFailed)
    }
}

async fn get_json_optional(
    client: &reqwest::Client,
    endpoint: &str,
) -> Result<Option<Value>, OAuthProtocolError> {
    let response = client
        .get(endpoint)
        .header("MCP-Protocol-Version", "2025-11-25")
        .header(reqwest::header::ACCEPT, "application/json")
        .send()
        .await
        .map_err(|_| OAuthProtocolError::DiscoveryFailed)?;
    let status = response.status();
    if status.is_client_error() || status == reqwest::StatusCode::BAD_GATEWAY {
        let _ = response.bytes().await;
        return Ok(None);
    }
    if !status.is_success() {
        return Err(OAuthProtocolError::DiscoveryFailed);
    }
    response
        .json::<Value>()
        .await
        .map(Some)
        .map_err(|_| OAuthProtocolError::InvalidResponse)
}

const CLEANUP_UNSETTLED: &str = "MCP OAuth cleanup did not settle";
const CALLBACK_PREFIX: &str = "/mcp/oauth/callback/";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum McpOAuthAttemptPhase {
    Starting,
    WaitingBrowser,
    Exchanging,
    Committing,
    Authorized,
    Cancelled,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpOAuthAttemptView {
    pub id: String,
    pub phase: McpOAuthAttemptPhase,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub authorization_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpCloseResult {
    pub close_confirmed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cleanup_error: Option<String>,
}

struct Attempt {
    view: parking_lot::Mutex<McpOAuthAttemptView>,
    cancellation: CancellationToken,
    done: watch::Receiver<bool>,
}

impl Attempt {
    fn view(&self) -> McpOAuthAttemptView {
        self.view.lock().clone()
    }

    fn update(
        &self,
        phase: McpOAuthAttemptPhase,
        authorization_url: Option<String>,
        last_error: Option<String>,
        changed: &dyn Fn(),
    ) {
        let mut view = self.view.lock();
        let id = view.id.clone();
        *view = McpOAuthAttemptView {
            id,
            phase,
            authorization_url,
            last_error,
        };
        drop(view);
        changed();
    }

    async fn wait(&self, timeout_ms: u64) -> Result<(), &'static str> {
        let mut done = self.done.clone();
        if *done.borrow() {
            return Ok(());
        }
        tokio::time::timeout(Duration::from_millis(timeout_ms), async move {
            while !*done.borrow() {
                if done.changed().await.is_err() {
                    break;
                }
            }
        })
        .await
        .map_err(|_| CLEANUP_UNSETTLED)
    }
}

struct CallbackSlot {
    redirect_uri: String,
    state: String,
    issuer: parking_lot::Mutex<(Option<String>, bool)>,
    accepting: parking_lot::Mutex<bool>,
    consumed: parking_lot::Mutex<bool>,
    sender: parking_lot::Mutex<Option<oneshot::Sender<OAuthCallbackProtocolResult>>>,
    cancellation: CancellationToken,
}

fn callback_registry() -> &'static parking_lot::Mutex<HashMap<String, Arc<CallbackSlot>>> {
    static REGISTRY: OnceLock<parking_lot::Mutex<HashMap<String, Arc<CallbackSlot>>>> =
        OnceLock::new();
    REGISTRY.get_or_init(|| parking_lot::Mutex::new(HashMap::new()))
}

/// Owns one explicit browser authorization attempt for an MCP server.
pub struct McpOAuthAuthorization {
    ctx: Context,
    server_name: String,
    server_url: String,
    config: McpOAuthConfig,
    redirect_base_url: String,
    close_timeout_ms: u64,
    changed: Arc<dyn Fn() + Send + Sync>,
    credentials: Arc<crate::oauth_credentials::McpOAuthCredentials>,
    attempt: RwLock<Option<Arc<Attempt>>>,
    start_lock: tokio::sync::Mutex<()>,
    retired: Arc<std::sync::atomic::AtomicBool>,
}

impl McpOAuthAuthorization {
    pub fn new(
        ctx: &Context,
        server_name: impl Into<String>,
        server_url: impl Into<String>,
        oauth_config: McpOAuthConfig,
        redirect_base_url: impl Into<String>,
        close_timeout_ms: u64,
        changed: impl Fn() + Send + Sync + 'static,
    ) -> anyhow::Result<Self> {
        let credentials = Arc::new(crate::oauth_credentials::McpOAuthCredentials::new(
            ctx,
            oauth_config.clone(),
        )?);
        let retired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let change_callback = Arc::new(changed);
        let changed = {
            let retired = retired.clone();
            Arc::new(move || {
                if !retired.load(std::sync::atomic::Ordering::SeqCst) {
                    change_callback();
                }
            }) as Arc<dyn Fn() + Send + Sync>
        };
        Ok(Self {
            ctx: ctx.clone(),
            server_name: server_name.into(),
            server_url: server_url.into(),
            config: oauth_config,
            redirect_base_url: redirect_base_url.into(),
            close_timeout_ms,
            changed,
            credentials,
            attempt: RwLock::new(None),
            start_lock: tokio::sync::Mutex::new(()),
            retired,
        })
    }

    pub fn current(&self) -> Option<McpOAuthAttemptView> {
        self.attempt.read().as_ref().map(|attempt| attempt.view())
    }

    pub async fn start(&self) -> anyhow::Result<McpOAuthAttemptView> {
        if self.retired.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(local_error(
                "MCP OAuth authorization owner is closed",
                McpLocalErrorCode::OAuthFailed,
            ));
        }
        let _start_guard = self.start_lock.lock().await;
        let previous = self.attempt.read().clone();
        if let Some(previous) = previous {
            let phase = previous.view().phase;
            if matches!(
                phase,
                McpOAuthAttemptPhase::Starting
                    | McpOAuthAttemptPhase::WaitingBrowser
                    | McpOAuthAttemptPhase::Exchanging
                    | McpOAuthAttemptPhase::Committing
            ) {
                return Ok(previous.view());
            }
            previous
                .wait(self.close_timeout_ms)
                .await
                .map_err(|message| local_error(message, McpLocalErrorCode::OAuthFailed))?;
            if self.retired.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(local_error(
                    "MCP OAuth authorization owner is closed",
                    McpLocalErrorCode::OAuthFailed,
                ));
            }
        }
        let authorization = self.ctx.get::<AuthorizationService>().ok_or_else(|| {
            local_error(
                "Starting MCP OAuth requires the Authorization service",
                McpLocalErrorCode::OAuthFailed,
            )
        })?;
        let (done_tx, done_rx) = watch::channel(false);
        let attempt = Arc::new(Attempt {
            view: parking_lot::Mutex::new(McpOAuthAttemptView {
                id: Uuid::new_v4().to_string(),
                phase: McpOAuthAttemptPhase::Starting,
                authorization_url: None,
                last_error: None,
            }),
            cancellation: CancellationToken::new(),
            done: done_rx,
        });
        let owner = self.clone_for_task();
        let flow_attempt = attempt.clone();
        let flow = AuthorizationFlow {
            key: self.credentials.key().to_string(),
            label: self.server_name.clone(),
            methods: vec![AuthorizationMethod {
                id: "oauth".to_string(),
                label: "OAuth".to_string(),
            }],
            run: Arc::new(move |session| {
                let owner = owner.clone();
                let attempt = flow_attempt.clone();
                Box::pin(async move { owner.run(attempt, session).await })
            }),
        };
        let unregister = authorization.register_flow(flow).await.map_err(|_| {
            local_error(
                "MCP OAuth authorization flow could not be registered",
                McpLocalErrorCode::OAuthFailed,
            )
        })?;
        *self.attempt.write() = Some(attempt.clone());
        let task_attempt = attempt.clone();
        let task_owner = self.clone_for_task();
        tokio::spawn(async move {
            let interaction = Arc::new(AuthorizationInteraction {
                notify: Arc::new(|_| {}),
                prompt: Arc::new(|_| {
                    Box::pin(async {
                        Err(anyhow::Error::new(McpLocalError::oauth_failed(
                            "MCP OAuth does not request text input",
                        )))
                    })
                }),
            });
            let result = authorization
                .begin(AuthorizationRequest {
                    key: task_owner.config.credential_key().to_string(),
                    method: Some("oauth".to_string()),
                    interaction,
                    signal: Some(task_attempt.cancellation.clone()),
                })
                .await;
            match result {
                Ok(outcome) if outcome.status == AuthorizationStatus::Authorized => task_attempt
                    .update(
                        McpOAuthAttemptPhase::Authorized,
                        None,
                        None,
                        &*task_owner.changed,
                    ),
                Ok(_) => task_attempt.update(
                    McpOAuthAttemptPhase::Cancelled,
                    None,
                    None,
                    &*task_owner.changed,
                ),
                Err(error) => {
                    let failure = safe_attempt_error(&error);
                    task_attempt.update(
                        McpOAuthAttemptPhase::Failed,
                        None,
                        Some(failure),
                        &*task_owner.changed,
                    );
                }
            }
            unregister.dispose();
            let _ = done_tx.send(true);
        });
        (self.changed)();
        Ok(attempt.view())
    }

    pub fn retire(&self) {
        self.retired
            .store(true, std::sync::atomic::Ordering::SeqCst);
        if let Some(attempt) = self.attempt.read().as_ref() {
            attempt.cancellation.cancel();
        }
    }

    pub async fn cancel(&self, id: &str) -> anyhow::Result<()> {
        let attempt = self
            .attempt
            .read()
            .as_ref()
            .filter(|attempt| attempt.view().id == id)
            .cloned();
        let Some(attempt) = attempt else {
            return Ok(());
        };
        attempt.cancellation.cancel();
        attempt
            .wait(self.close_timeout_ms)
            .await
            .map_err(|message| local_error(message, McpLocalErrorCode::OAuthFailed))
    }

    pub async fn dispose(&self) -> McpCloseResult {
        self.retire();
        let attempt = self.attempt.read().clone();
        let Some(attempt) = attempt else {
            return McpCloseResult {
                close_confirmed: true,
                cleanup_error: None,
            };
        };
        match attempt.wait(self.close_timeout_ms).await {
            Ok(()) => McpCloseResult {
                close_confirmed: true,
                cleanup_error: None,
            },
            Err(message) => McpCloseResult {
                close_confirmed: true,
                cleanup_error: Some(message.to_string()),
            },
        }
    }

    pub fn submit_callback(
        path: &str,
        method: &str,
        request_url: &str,
    ) -> Result<OAuthCallbackProtocolResult, OAuthProtocolError> {
        let slot = callback_registry()
            .lock()
            .get(path)
            .cloned()
            .ok_or(OAuthProtocolError::CallbackInvalid)?;
        if !*slot.accepting.lock() {
            return Err(OAuthProtocolError::CallbackInvalid);
        }
        let (issuer, supported) = slot.issuer.lock().clone();
        let result = validate_oauth_callback(OAuthCallbackInput {
            method,
            request_url,
            redirect_url: &slot.redirect_uri,
            expected_state: &slot.state,
            expected_issuer: issuer.as_deref(),
            issuer_parameter_supported: supported,
            consumed: *slot.consumed.lock(),
        })?;
        *slot.consumed.lock() = true;
        if result.error.as_deref() == Some("access_denied") {
            slot.cancellation.cancel();
        }
        let page = result.clone();
        slot.sender
            .lock()
            .take()
            .ok_or(OAuthProtocolError::CallbackConsumed)?
            .send(result)
            .map_err(|_| OAuthProtocolError::CallbackConsumed)?;
        Ok(page)
    }

    /// Render the upstream bilingual callback page without leaking attempt state.
    pub fn callback_response(
        result: Option<&OAuthCallbackProtocolResult>,
    ) -> axum::response::Response {
        use axum::response::Html;
        let received = result.is_some_and(|result| result.code.is_some());
        let lines = if received {
            [
                "已收到授权。可以关闭此页，回到 DSH 查看连接结果。",
                "Authorization received. You can close this page and check the connection in DSH.",
            ]
        } else {
            [
                "授权未完成。请回到 DSH 重试。",
                "Authorization was not completed. Return to DSH to try again.",
            ]
        };
        let body = format!(
            "<!doctype html><html><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width\"><title>DSH</title><style>body{{font:15px/1.6 system-ui,sans-serif;max-width:32em;margin:20vh auto;padding:0 1em}}</style></head><body>{}</body></html>",
            lines.map(|line| format!("<p>{line}</p>")).join("")
        );
        let mut response = Html(body).into_response();
        let headers = response.headers_mut();
        headers.insert(
            axum::http::header::CACHE_CONTROL,
            axum::http::HeaderValue::from_static("no-store"),
        );
        headers.insert(
            axum::http::header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static("text/html; charset=utf-8"),
        );
        headers.insert(
            axum::http::header::CONTENT_SECURITY_POLICY,
            axum::http::HeaderValue::from_static("default-src 'none'; style-src 'unsafe-inline'"),
        );
        response
    }

    fn clone_for_task(&self) -> AuthorizationRunner {
        AuthorizationRunner {
            server_url: self.server_url.clone(),
            config: self.config.clone(),
            redirect_base_url: self.redirect_base_url.clone(),
            credentials: self.credentials.clone(),
            changed: self.changed.clone(),
        }
    }
}

struct CallbackRegistration {
    path: String,
}

struct PendingAuthorizationCallback {
    redirect_uri: String,
    state: String,
    pkce: PkcePair,
    slot: Arc<CallbackSlot>,
    receiver: oneshot::Receiver<OAuthCallbackProtocolResult>,
}

impl Drop for CallbackRegistration {
    fn drop(&mut self) {
        callback_registry().lock().remove(&self.path);
    }
}

#[derive(Clone)]
struct AuthorizationRunner {
    server_url: String,
    config: McpOAuthConfig,
    redirect_base_url: String,
    credentials: Arc<crate::oauth_credentials::McpOAuthCredentials>,
    changed: Arc<dyn Fn() + Send + Sync>,
}

impl AuthorizationRunner {
    async fn run(
        &self,
        attempt: Arc<Attempt>,
        session: AuthorizationSession,
    ) -> anyhow::Result<()> {
        let (callback_tx, callback_rx) = oneshot::channel();
        let path = format!("{CALLBACK_PREFIX}{}", hex_sha256(self.credentials.key()));
        let redirect_uri = format!("{}{}", self.redirect_base_url.trim_end_matches('/'), path);
        let state_bytes = [*Uuid::new_v4().as_bytes(), *Uuid::new_v4().as_bytes()].concat();
        let state = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(state_bytes);
        let verifier = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        let pkce = PkcePair::from_verifier(verifier);
        let slot = Arc::new(CallbackSlot {
            redirect_uri: redirect_uri.clone(),
            state: state.clone(),
            issuer: parking_lot::Mutex::new((None, false)),
            accepting: parking_lot::Mutex::new(false),
            consumed: parking_lot::Mutex::new(false),
            cancellation: session.signal.clone(),
            sender: parking_lot::Mutex::new(Some(callback_tx)),
        });
        callback_registry()
            .lock()
            .insert(path.clone(), slot.clone());
        let _registration = CallbackRegistration { path: path.clone() };
        let callback = PendingAuthorizationCallback {
            redirect_uri,
            state,
            pkce,
            slot,
            receiver: callback_rx,
        };
        let timeout_ms = self.config.authorization_timeout_ms();
        let flow = tokio::time::timeout(
            Duration::from_millis(timeout_ms),
            self.run_flow(attempt, session, callback),
        )
        .await;
        match flow {
            Ok(result) => result,
            Err(_) => Err(local_error(
                "MCP OAuth authorization timed out",
                McpLocalErrorCode::Timeout,
            )),
        }
    }

    async fn run_flow(
        &self,
        attempt: Arc<Attempt>,
        session: AuthorizationSession,
        callback: PendingAuthorizationCallback,
    ) -> anyhow::Result<()> {
        let PendingAuthorizationCallback {
            redirect_uri,
            state,
            pkce,
            slot,
            receiver: callback_rx,
        } = callback;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_millis(self.config.request_timeout_ms()))
            .build()
            .map_err(|_| safe_error(OAuthProtocolError::DiscoveryFailed))?;
        let response = tokio::select! {
            _ = session.signal.cancelled() => return Err(local_error("MCP OAuth authorization was cancelled", McpLocalErrorCode::OAuthFailed)),
            response = client.get(&self.server_url).header(reqwest::header::ACCEPT, "application/json, text/event-stream").send() => response.map_err(|_| safe_error(OAuthProtocolError::DiscoveryFailed))?,
        };
        let (resource_metadata_url, challenge_scope) =
            extract_www_authenticate_params(response.headers())?;
        drop(response);
        let discovery = discover_oauth(&client, &self.server_url, resource_metadata_url.as_deref())
            .await
            .map_err(safe_error)?;
        let issuer = discovery.authorization_server_url.clone();
        let supports_issuer = discovery
            .authorization_server_metadata
            .as_ref()
            .and_then(|metadata| metadata.get("authorization_response_iss_parameter_supported"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let expected_issuer = discovery
            .authorization_server_metadata
            .as_ref()
            .and_then(|metadata| metadata.get("issuer"))
            .and_then(Value::as_str)
            .map(str::to_string);
        *slot.issuer.lock() = (expected_issuer, supports_issuer);
        let provider =
            OAuthClientProvider::new(&redirect_uri, state, self.config.scope().map(str::to_owned));
        let client_key = self
            .credentials
            .client_key(&self.server_url, &issuer, &redirect_uri);
        let mut information = self
            .credentials
            .client(&client_key, &issuer)
            .map_err(|_| {
                local_error(
                    "MCP OAuth client record is incompatible",
                    McpLocalErrorCode::OAuthFailed,
                )
            })?
            .map(|stored| stored.information);
        if information.is_none() {
            let registered =
                client_information(&client, &discovery, &provider, self.config.client_id())
                    .await
                    .map_err(safe_error)?;
            self.credentials
                .save_client(&client_key, &issuer, &registered)
                .map_err(|_| {
                    local_error(
                        "MCP OAuth client information could not be saved",
                        McpLocalErrorCode::OAuthFailed,
                    )
                })?;
            information = Some(registered);
        }
        let information = information.expect("client information was loaded or registered");
        let scope = self.config.scope().or(challenge_scope.as_deref());
        let authorization = authorization_url(&discovery, &provider, &information, &pkce, scope)
            .map_err(safe_error)?;
        crate::oauth_credentials::assert_oauth_url(authorization.as_str()).map_err(|_| {
            local_error(
                "MCP OAuth authorization URL is not secure",
                McpLocalErrorCode::OAuthFailed,
            )
        })?;
        *slot.accepting.lock() = true;
        attempt.update(
            McpOAuthAttemptPhase::WaitingBrowser,
            Some(authorization.to_string()),
            None,
            &*self.changed,
        );
        let callback = tokio::select! {
            _ = session.signal.cancelled() => return Err(local_error("MCP OAuth authorization was cancelled", McpLocalErrorCode::OAuthFailed)),
            result = callback_rx => result.map_err(|_| safe_error(OAuthProtocolError::CallbackInvalid))?,
        };
        if let Some(error) = callback.error.as_deref() {
            match error {
                "access_denied" => {
                    return Err(local_error(
                        "MCP OAuth authorization was cancelled",
                        McpLocalErrorCode::OAuthFailed,
                    ));
                }
                "invalid_client" => {
                    self.credentials
                        .invalidate_client(&client_key)
                        .map_err(|_| {
                            local_error(
                                "MCP OAuth client information could not be removed",
                                McpLocalErrorCode::OAuthFailed,
                            )
                        })?;
                    return Err(safe_error(OAuthProtocolError::InvalidClient));
                }
                _ => {
                    return Err(local_error(
                        "MCP OAuth authorization was rejected",
                        McpLocalErrorCode::OAuthFailed,
                    ));
                }
            }
        }
        let code = callback
            .code
            .as_deref()
            .ok_or_else(|| safe_error(OAuthProtocolError::CallbackInvalid))?;
        attempt.update(McpOAuthAttemptPhase::Exchanging, None, None, &*self.changed);
        let tokens = exchange_authorization(
            &client,
            &discovery,
            &information,
            OAuthAuthorizationCodeExchange {
                code,
                code_verifier: &pkce.code_verifier,
                redirect_uri: &redirect_uri,
                issuer: callback.issuer.as_deref(),
                resource: discovery.resource.as_deref(),
            },
        )
        .await
        .map_err(|error| {
            if error == OAuthProtocolError::InvalidClient {
                let _ = self.credentials.invalidate_client(&client_key);
            }
            safe_error(error)
        })?;
        if session.signal.is_cancelled() {
            return Err(local_error(
                "MCP OAuth authorization was cancelled",
                McpLocalErrorCode::OAuthFailed,
            ));
        }
        let expires_at = tokens.expires_in.map(|seconds| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs_f64()
                * 1000.0
                + seconds * 1000.0
        });
        let grant = McpOAuthGrant {
            version: 1,
            record_type: "mcp-oauth-grant".to_string(),
            id: Uuid::new_v4().to_string(),
            server_url: self.server_url.clone(),
            issuer: issuer.clone(),
            client_key,
            client_id: information.client_id.clone(),
            configured_client_id: self.config.client_id().map(str::to_owned),
            configured_scope: self.config.scope().map(str::to_owned),
            resource: discovery.resource.clone(),
            metadata: discovery.authorization_server_metadata.clone(),
            tokens,
            expires_at,
        };
        attempt.update(McpOAuthAttemptPhase::Committing, None, None, &*self.changed);
        session.commit(oauth_record(&grant)?).await?;
        Ok(())
    }
}

fn local_error(message: &str, code: McpLocalErrorCode) -> anyhow::Error {
    anyhow::Error::new(McpLocalError {
        code,
        message: message.to_string(),
    })
}

fn safe_error(error: OAuthProtocolError) -> anyhow::Error {
    local_error(&error.to_string(), McpLocalErrorCode::OAuthFailed)
}

fn safe_attempt_error(error: &anyhow::Error) -> String {
    if let Some(local) = error.downcast_ref::<McpLocalError>() {
        return local.message.clone();
    }
    "MCP OAuth authorization failed".to_string()
}

fn hex_sha256(value: &str) -> String {
    let digest = Sha256::digest(value.as_bytes());
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn extract_www_authenticate_params(
    headers: &reqwest::header::HeaderMap,
) -> Result<(Option<String>, Option<String>), anyhow::Error> {
    let challenge = headers
        .get(reqwest::header::WWW_AUTHENTICATE)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| safe_error(OAuthProtocolError::DiscoveryFailed))?;
    let mut params = HashMap::new();
    let mut current = String::new();
    let mut quoted = false;
    let mut escaped = false;
    let mut parts = Vec::new();
    for character in challenge.chars() {
        if escaped {
            current.push(character);
            escaped = false;
            continue;
        }
        if character == '\\' && quoted {
            escaped = true;
            continue;
        }
        if character == '"' {
            quoted = !quoted;
            current.push(character);
            continue;
        }
        if character == ',' && !quoted {
            parts.push(std::mem::take(&mut current));
        } else {
            current.push(character);
        }
    }
    parts.push(current);
    for (index, part) in parts.into_iter().enumerate() {
        let part = part.trim();
        let part = if index == 0 {
            part.strip_prefix("Bearer ").unwrap_or(part)
        } else {
            part
        };
        let Some((key, value)) = part.split_once('=') else {
            continue;
        };
        let value = value.trim().trim_matches('"').to_string();
        params.insert(key.trim().to_ascii_lowercase(), value);
    }
    let resource = params.get("resource_metadata").cloned();
    let scope = params.get("scope").cloned();
    if resource.is_none() {
        return Err(safe_error(OAuthProtocolError::DiscoveryFailed));
    }
    Ok((resource, scope))
}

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
        let sep = if authorization_endpoint.contains('?') {
            '&'
        } else {
            '?'
        };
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

        let ref_name = format!(
            "MCP_OAUTH_{}",
            flow.server_name.to_ascii_uppercase().replace('-', "_")
        );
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

pub fn handle_oauth_callback_query(
    raw_query: &str,
) -> (Option<String>, Option<String>, Option<String>) {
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
    (status, axum::Json(json!({ "ok": false, "error": msg }))).into_response()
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

#[cfg(test)]
mod protocol_tests {
    use std::sync::Arc;

    use axum::body::{Body, to_bytes};
    use axum::extract::State;
    use axum::http::{Request, StatusCode};
    use axum::response::{IntoResponse, Response};
    use axum::routing::any;
    use axum::{Json, Router};
    use parking_lot::Mutex;
    use serde_json::{Value, json};
    use tokio::net::TcpListener;

    use super::*;

    #[derive(Default)]
    struct FixtureState {
        origin: Mutex<String>,
        requests: Mutex<Vec<(String, String)>>,
    }

    async fn endpoint(
        State(state): State<Arc<FixtureState>>,
        request: Request<Body>,
    ) -> Response<Body> {
        let path = request.uri().path().to_string();
        let body = to_bytes(request.into_body(), 16 * 1024)
            .await
            .unwrap_or_default();
        state
            .requests
            .lock()
            .push((path.clone(), String::from_utf8_lossy(&body).into_owned()));
        let origin = state.origin.lock().clone();
        match path.as_str() {
            "/mcp" => Response::builder().status(StatusCode::UNAUTHORIZED)
                .header(axum::http::header::WWW_AUTHENTICATE, format!("Bearer resource_metadata=\"{origin}/.well-known/oauth-protected-resource\", scope=\"tools\""))
                .body(Body::empty()).unwrap(),
            "/.well-known/oauth-protected-resource" => Json(json!({
                "resource": format!("{origin}/mcp"), "authorization_servers": [origin], "scopes_supported": ["tools"]
            })).into_response(),
            "/.well-known/openid-configuration" => (StatusCode::NOT_FOUND, Json(json!({"error":"not_found"}))).into_response(),
            "/.well-known/oauth-authorization-server" => Json(json!({
                "issuer": origin, "authorization_endpoint": format!("{origin}/authorize?existing=1"),
                "response_types_supported": ["code"], "code_challenge_methods_supported": ["S256"],
                "token_endpoint": format!("{origin}/token"), "registration_endpoint": format!("{origin}/register"),
                "authorization_response_iss_parameter_supported": true
            })).into_response(),
            "/register" => Json(json!({
                "client_id":"registered-client", "token_endpoint_auth_method":"none", "client_name":"DeepSeek Harness",
                "redirect_uris": [format!("{origin}/callback")]
            })).into_response(),
            "/token" => Json(json!({
                "access_token":"rotated-access", "refresh_token":"rotated-refresh", "token_type":"Bearer", "expires_in":3600, "scope":"tools"
            })).into_response(),
            path if path.starts_with("/error/") => {
                let code = path.trim_start_matches("/error/");
                (StatusCode::BAD_REQUEST, Json(json!({"error":code,"error_description":"private-secret-verifier"}))).into_response()
            }
            _ => (StatusCode::NOT_FOUND, Json(json!({"error":"not_found"}))).into_response(),
        }
    }

    async fn fixture() -> (String, Arc<FixtureState>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let state = Arc::new(FixtureState::default());
        *state.origin.lock() = format!("http://{address}");
        let app = Router::new()
            .route("/{*path}", any(endpoint))
            .route("/", any(endpoint))
            .with_state(state.clone());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let origin = state.origin.lock().clone();
        (origin, state)
    }

    fn token_metadata(origin: &str, token_path: &str) -> OAuthDiscoveryState {
        OAuthDiscoveryState {
            authorization_server_url: origin.to_string(),
            authorization_server_metadata: Some(
                json!({ "token_endpoint": format!("{origin}{token_path}") }),
            ),
            resource: Some(format!("{origin}/mcp")),
            resource_metadata: None,
        }
    }

    #[tokio::test]
    async fn discovery_then_registration_uses_resource_and_server_metadata() {
        let (origin, fixture) = fixture().await;
        let client = reqwest::Client::new();
        let discovered = discover_oauth(&client, &format!("{origin}/"), None)
            .await
            .unwrap();
        assert_eq!(discovered.authorization_server_url, origin);
        assert_eq!(
            discovered.resource.as_deref(),
            Some(format!("{origin}/mcp").as_str())
        );
        let provider =
            OAuthClientProvider::new(format!("{origin}/callback"), "state", Some("tools".into()));
        let information = client_information(&client, &discovered, &provider, None)
            .await
            .unwrap();
        assert_eq!(information.client_id, "registered-client");
        let requests = fixture.requests.lock();
        assert!(
            requests
                .iter()
                .any(|(path, _)| path == "/.well-known/oauth-protected-resource")
        );
        assert!(
            requests
                .iter()
                .any(|(path, _)| path == "/.well-known/oauth-authorization-server")
        );
        let registration = &requests
            .iter()
            .find(|(path, _)| path == "/register")
            .unwrap()
            .1;
        let registration: Value = serde_json::from_str(registration).unwrap();
        assert_eq!(registration["client_name"], "DeepSeek Harness");
        assert_eq!(
            registration["redirect_uris"],
            json!([format!("{origin}/callback")])
        );
        assert_eq!(
            registration["grant_types"],
            json!(["authorization_code", "refresh_token"])
        );
        assert_eq!(registration["response_types"], json!(["code"]));
        assert_eq!(registration["token_endpoint_auth_method"], "none");
        assert_eq!(registration["scope"], "tools");
    }

    #[tokio::test]
    async fn configured_client_skips_registration() {
        let (origin, fixture) = fixture().await;
        let client = reqwest::Client::new();
        let discovered = discover_oauth(&client, &format!("{origin}/"), None)
            .await
            .unwrap();
        let provider = OAuthClientProvider::new(format!("{origin}/callback"), "state", None);
        let information =
            client_information(&client, &discovered, &provider, Some("configured-id"))
                .await
                .unwrap();
        assert_eq!(information.client_id, "configured-id");
        assert!(
            !fixture
                .requests
                .lock()
                .iter()
                .any(|(path, _)| path == "/register")
        );
    }

    #[tokio::test]
    async fn authorization_url_encodes_fields_and_preserves_existing_query() {
        let (origin, _) = fixture().await;
        let discovered = discover_oauth(&reqwest::Client::new(), &format!("{origin}/"), None)
            .await
            .unwrap();
        let provider = OAuthClientProvider::new(
            format!("{origin}/return?x=a b"),
            "state/with space",
            Some("tools".into()),
        );
        let information = ClientInformation {
            client_id: "id +/?".into(),
            ..Default::default()
        };
        let pkce = PkcePair::from_verifier("secret-verifier");
        let url = authorization_url(
            &discovered,
            &provider,
            &information,
            &pkce,
            Some("read write"),
        )
        .unwrap();
        let pairs = url.query_pairs().collect::<Vec<_>>();
        for (key, value) in [
            ("existing", "1"),
            ("response_type", "code"),
            ("client_id", "id +/?"),
            ("redirect_uri", provider.redirect_url.as_str()),
            ("state", "state/with space"),
            ("code_challenge", pkce.code_challenge.as_str()),
            ("code_challenge_method", "S256"),
            ("resource", discovered.resource.as_deref().unwrap()),
            ("scope", "read write"),
        ] {
            assert!(
                pairs
                    .iter()
                    .any(|(actual_key, actual_value)| actual_key == key && actual_value == value)
            );
        }
        assert!(url.as_str().contains("%2B"));
    }

    #[test]
    fn callback_validation_rejects_invalid_parameter_matrix() {
        let cases = [
            (
                "POST",
                "http://127.0.0.1/callback?state=s&code=c&iss=i",
                false,
            ),
            ("GET", "http://evil/callback?state=s&code=c&iss=i", false),
            ("GET", "http://127.0.0.1/other?state=s&code=c&iss=i", false),
            (
                "GET",
                "http://127.0.0.1/callback?state=x&code=c&iss=i",
                false,
            ),
            (
                "GET",
                "http://127.0.0.1/callback?state=s&state=s&code=c&iss=i",
                false,
            ),
            (
                "GET",
                "http://127.0.0.1/callback?state=s&code=c&code=d&iss=i",
                false,
            ),
            (
                "GET",
                "http://127.0.0.1/callback?state=s&error=e&error=d&iss=i",
                false,
            ),
            (
                "GET",
                "http://127.0.0.1/callback?state=s&code=c&error=e&iss=i",
                false,
            ),
            ("GET", "http://127.0.0.1/callback?state=s&iss=i", false),
            (
                "GET",
                "http://127.0.0.1/callback?state=s&code=&iss=i",
                false,
            ),
            (
                "GET",
                "http://127.0.0.1/callback?state=s&code=c&iss=i&iss=i",
                false,
            ),
            (
                "GET",
                "http://127.0.0.1/callback?state=s&code=c&iss=other",
                false,
            ),
            ("GET", "http://127.0.0.1/callback?state=s&code=c", true),
        ];
        for (method, request_url, consumed) in cases {
            let result = validate_oauth_callback(OAuthCallbackInput {
                method,
                request_url,
                redirect_url: "http://127.0.0.1/callback",
                expected_state: "s",
                expected_issuer: Some("i"),
                issuer_parameter_supported: true,
                consumed,
            });
            assert!(result.is_err(), "accepted invalid callback: {request_url}");
        }
        let error = validate_oauth_callback(OAuthCallbackInput {
            method: "GET",
            request_url: "http://127.0.0.1/callback?state=s&error=access_denied&iss=i",
            redirect_url: "http://127.0.0.1/callback",
            expected_state: "s",
            expected_issuer: Some("i"),
            issuer_parameter_supported: true,
            consumed: false,
        })
        .unwrap();
        assert_eq!(error.error.as_deref(), Some("access_denied"));
        assert!(error.consumed);
    }

    #[tokio::test]
    async fn token_exchange_and_refresh_send_fields_and_rotate_tokens() {
        let (origin, fixture) = fixture().await;
        let client = reqwest::Client::new();
        let discovered = token_metadata(&origin, "/token");
        let information = ClientInformation {
            client_id: "client-id".into(),
            ..Default::default()
        };
        let exchanged = exchange_authorization(
            &client,
            &discovered,
            &information,
            OAuthAuthorizationCodeExchange {
                code: "one-time-code",
                code_verifier: "private-verifier",
                redirect_uri: "http://local/callback",
                issuer: Some(&origin),
                resource: Some("resource"),
            },
        )
        .await
        .unwrap();
        assert_eq!(exchanged.access_token, "rotated-access");
        let refreshed = crate::oauth_credentials::refresh_authorization(
            &client,
            &discovered,
            &information,
            "old-refresh",
            Some("resource"),
        )
        .await
        .unwrap();
        assert_eq!(
            refreshed.tokens.refresh_token.as_deref(),
            Some("rotated-refresh")
        );
        assert!(refreshed.expires_at.unwrap() > 0.0);
        let requests = fixture.requests.lock();
        let exchange: Value = serde_urlencoded_body(
            &requests
                .iter()
                .find(|(path, _)| path == "/token")
                .unwrap()
                .1,
        );
        assert_eq!(exchange["grant_type"], "authorization_code");
        assert_eq!(exchange["code"], "one-time-code");
        assert_eq!(exchange["code_verifier"], "private-verifier");
        assert_eq!(exchange["resource"], "resource");
        let refresh: Value = serde_urlencoded_body(
            &requests
                .iter()
                .rev()
                .find(|(path, _)| path == "/token")
                .unwrap()
                .1,
        );
        assert_eq!(refresh["grant_type"], "refresh_token");
        assert_eq!(refresh["refresh_token"], "old-refresh");
        assert_eq!(refresh["resource"], "resource");
    }

    #[tokio::test]
    async fn explicit_attempt_runs_discovery_callback_exchange_and_commit() {
        let (origin, fixture) = fixture().await;
        let directory = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let credentials = CredentialsService::new(
            &ctx,
            Some(directory.path().join(".credentials.yaml")),
            Some(directory.path().to_path_buf()),
        );
        let _authorization = AuthorizationService::new(&ctx, credentials.clone());
        let config = crate::oauth_options::McpOAuthConfig::resolve(
            crate::oauth_options::McpOAuthConfigInput {
                credential_key: "mcp-client/attempt-flow".to_string(),
                scope: Some("tools".to_string()),
                authorization_timeout_ms: Some(3_000),
                ..Default::default()
            },
        )
        .unwrap();
        let changed_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let changed_signal = changed_count.clone();
        let owner = McpOAuthAuthorization::new(
            &ctx,
            "Local MCP",
            format!("{origin}/mcp"),
            config,
            "http://127.0.0.1:4100",
            500,
            move || {
                changed_signal.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            },
        )
        .unwrap();
        assert!(owner.current().is_none());
        let first = owner.start().await.unwrap();
        let reused = owner.start().await.unwrap();
        assert_eq!(first.id, reused.id);
        let waiting = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let view = owner.current().unwrap();
                if view.phase == McpOAuthAttemptPhase::WaitingBrowser {
                    break view;
                }
                if view.phase == McpOAuthAttemptPhase::Failed {
                    panic!("attempt failed: {view:?}");
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let authorize = Url::parse(waiting.authorization_url.as_deref().unwrap()).unwrap();
        let state = authorize
            .query_pairs()
            .find(|(key, _)| key == "state")
            .unwrap()
            .1
            .into_owned();
        assert_eq!(
            base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(&state)
                .unwrap()
                .len(),
            32
        );
        let redirect = authorize
            .query_pairs()
            .find(|(key, _)| key == "redirect_uri")
            .unwrap()
            .1
            .into_owned();
        let path = format!("{CALLBACK_PREFIX}{}", hex_sha256("mcp-client/attempt-flow"));
        let request_url = format!("{redirect}?state={state}&code=browser-code&iss={origin}");
        McpOAuthAuthorization::submit_callback(&path, "GET", &request_url).unwrap();
        let done = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let view = owner.current().unwrap();
                if matches!(
                    view.phase,
                    McpOAuthAttemptPhase::Authorized
                        | McpOAuthAttemptPhase::Failed
                        | McpOAuthAttemptPhase::Cancelled
                ) {
                    break view;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(done.phase, McpOAuthAttemptPhase::Authorized, "{done:?}");
        assert!(changed_count.load(std::sync::atomic::Ordering::SeqCst) >= 3);
        let saved = credentials.read_record("mcp-client/attempt-flow").unwrap();
        assert_eq!(saved["kind"], "grant");
        assert_eq!(saved["payload"]["tokens"]["access_token"], "rotated-access");
        assert_eq!(saved["payload"]["clientId"], "registered-client");
        assert!(
            fixture
                .requests
                .lock()
                .iter()
                .any(|(path, _)| path == "/register")
        );
        let serialized = serde_json::to_string(&done).unwrap();
        for secret in [
            "rotated-access",
            "rotated-refresh",
            "browser-code",
            "code_verifier",
            "registered-client",
        ] {
            assert!(!serialized.contains(secret));
        }
        owner.retire();
        assert!(owner.start().await.is_err());
        assert!(owner.dispose().await.close_confirmed);
    }

    #[tokio::test]
    async fn configured_client_skips_registration_and_oauth_timeout_is_visible_safely() {
        let (origin, fixture) = fixture().await;
        let directory = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let credentials = CredentialsService::new(
            &ctx,
            Some(directory.path().join(".credentials.yaml")),
            Some(directory.path().to_path_buf()),
        );
        let _authorization = AuthorizationService::new(&ctx, credentials);
        let config = crate::oauth_options::McpOAuthConfig::resolve(
            crate::oauth_options::McpOAuthConfigInput {
                credential_key: "mcp-client/configured".to_string(),
                client_id: Some("configured-id".to_string()),
                authorization_timeout_ms: Some(80),
                ..Default::default()
            },
        )
        .unwrap();
        let owner = McpOAuthAuthorization::new(
            &ctx,
            "Configured",
            format!("{origin}/mcp"),
            config,
            "http://127.0.0.1:4101",
            500,
            || {},
        )
        .unwrap();
        let started = owner.start().await.unwrap();
        let finished = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let current = owner.current().unwrap();
                if current.phase == McpOAuthAttemptPhase::Failed {
                    break current;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(finished.id, started.id);
        assert_eq!(
            finished.last_error.as_deref(),
            Some("MCP OAuth authorization timed out")
        );
        assert!(
            fixture
                .requests
                .lock()
                .iter()
                .all(|(path, _)| path != "/register")
        );
        let data = serde_json::to_value(&finished).unwrap();
        assert!(data.get("authorizationUrl").is_none());
        assert!(data.get("tokens").is_none());
        owner.dispose().await;
    }

    #[tokio::test]
    async fn dispose_reports_cleanup_timeout() {
        let directory = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let credentials = CredentialsService::new(
            &ctx,
            Some(directory.path().join(".credentials.yaml")),
            Some(directory.path().to_path_buf()),
        );
        let _authorization = AuthorizationService::new(&ctx, credentials);
        let config = crate::oauth_options::McpOAuthConfig::resolve(
            crate::oauth_options::McpOAuthConfigInput {
                credential_key: "mcp-client/dispose-timeout".to_string(),
                ..Default::default()
            },
        )
        .unwrap();
        let owner = McpOAuthAuthorization::new(
            &ctx,
            "Dispose",
            "http://127.0.0.1:4103/mcp",
            config,
            "http://127.0.0.1:4103",
            1,
            || {},
        )
        .unwrap();
        let (_done_tx, done_rx) = watch::channel(false);
        *owner.attempt.write() = Some(Arc::new(Attempt {
            view: parking_lot::Mutex::new(McpOAuthAttemptView {
                id: "pending-dispose".to_string(),
                phase: McpOAuthAttemptPhase::WaitingBrowser,
                authorization_url: Some("https://issuer.example/authorize".to_string()),
                last_error: None,
            }),
            cancellation: CancellationToken::new(),
            done: done_rx,
        }));
        let result = owner.dispose().await;
        assert!(result.close_confirmed);
        assert_eq!(
            result.cleanup_error.as_deref(),
            Some("MCP OAuth cleanup did not settle")
        );
    }

    #[tokio::test]
    async fn callback_state_replay_and_access_denied_are_handled() {
        let (sender, receiver) = oneshot::channel();
        let cancellation = CancellationToken::new();
        let slot = Arc::new(CallbackSlot {
            redirect_uri: "http://127.0.0.1:4102/mcp/oauth/callback/test".to_string(),
            state: "expected-state".to_string(),
            issuer: parking_lot::Mutex::new((Some("https://issuer.example".to_string()), true)),
            accepting: parking_lot::Mutex::new(true),
            consumed: parking_lot::Mutex::new(false),
            sender: parking_lot::Mutex::new(Some(sender)),
            cancellation: cancellation.clone(),
        });
        let path = "/mcp/oauth/callback/test";
        callback_registry().lock().insert(path.to_string(), slot);
        let invalid = "http://127.0.0.1:4102/mcp/oauth/callback/test?state=wrong&code=secret&iss=https%3A%2F%2Fissuer.example".to_string();
        assert_eq!(
            McpOAuthAuthorization::submit_callback(path, "GET", &invalid).unwrap_err(),
            OAuthProtocolError::CallbackInvalid
        );
        let denied = "http://127.0.0.1:4102/mcp/oauth/callback/test?state=expected-state&error=access_denied&iss=https%3A%2F%2Fissuer.example".to_string();
        McpOAuthAuthorization::submit_callback(path, "GET", &denied).unwrap();
        assert!(cancellation.is_cancelled());
        assert_eq!(
            receiver.await.unwrap().error.as_deref(),
            Some("access_denied")
        );
        assert_eq!(
            McpOAuthAuthorization::submit_callback(path, "GET", &denied).unwrap_err(),
            OAuthProtocolError::CallbackConsumed
        );
        callback_registry().lock().remove(path);
    }

    #[tokio::test]
    async fn invalid_client_callback_invalidates_dynamic_registration() {
        let (origin, _) = fixture().await;
        let directory = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let credentials = CredentialsService::new(
            &ctx,
            Some(directory.path().join(".credentials.yaml")),
            Some(directory.path().to_path_buf()),
        );
        let _authorization = AuthorizationService::new(&ctx, credentials.clone());
        let config = crate::oauth_options::McpOAuthConfig::resolve(
            crate::oauth_options::McpOAuthConfigInput {
                credential_key: "mcp-client/invalid-client".to_string(),
                authorization_timeout_ms: Some(2_000),
                ..Default::default()
            },
        )
        .unwrap();
        let store =
            crate::oauth_credentials::McpOAuthCredentials::new(&ctx, config.clone()).unwrap();
        let owner = McpOAuthAuthorization::new(
            &ctx,
            "Invalid client",
            format!("{origin}/mcp"),
            config,
            "http://127.0.0.1:4103",
            500,
            || {},
        )
        .unwrap();
        owner.start().await.unwrap();
        let waiting = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let view = owner.current().unwrap();
                if view.phase == McpOAuthAttemptPhase::WaitingBrowser {
                    break view;
                }
                if view.phase == McpOAuthAttemptPhase::Failed {
                    panic!("attempt failed: {view:?}");
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let authorize = Url::parse(waiting.authorization_url.as_deref().unwrap()).unwrap();
        let state = authorize
            .query_pairs()
            .find(|(key, _)| key == "state")
            .unwrap()
            .1
            .into_owned();
        let redirect = authorize
            .query_pairs()
            .find(|(key, _)| key == "redirect_uri")
            .unwrap()
            .1
            .into_owned();
        let client_key = store.client_key(&format!("{origin}/mcp"), &origin, &redirect);
        assert!(credentials.read_record(&client_key).is_some());
        let request_url = format!("{redirect}?state={state}&error=invalid_client&iss={origin}");
        McpOAuthAuthorization::submit_callback(
            &format!(
                "{CALLBACK_PREFIX}{}",
                hex_sha256("mcp-client/invalid-client")
            ),
            "GET",
            &request_url,
        )
        .unwrap();
        let failed = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let view = owner.current().unwrap();
                if view.phase == McpOAuthAttemptPhase::Failed {
                    break view;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            failed.last_error.as_deref(),
            Some("MCP OAuth client registration was rejected")
        );
        assert!(credentials.read_record(&client_key).is_none());
        owner.dispose().await;
    }

    #[tokio::test]
    async fn cancel_only_with_matching_attempt_id() {
        let (origin, _) = fixture().await;
        let directory = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let credentials = CredentialsService::new(
            &ctx,
            Some(directory.path().join(".credentials.yaml")),
            Some(directory.path().to_path_buf()),
        );
        let _authorization = AuthorizationService::new(&ctx, credentials);
        let config = crate::oauth_options::McpOAuthConfig::resolve(
            crate::oauth_options::McpOAuthConfigInput {
                credential_key: "mcp-client/cancel-test".to_string(),
                authorization_timeout_ms: Some(2_000),
                ..Default::default()
            },
        )
        .unwrap();
        let owner = McpOAuthAuthorization::new(
            &ctx,
            "Cancel test",
            format!("{origin}/mcp"),
            config,
            "http://127.0.0.1:4104",
            500,
            || {},
        )
        .unwrap();
        let started = owner.start().await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if owner.current().unwrap().phase == McpOAuthAttemptPhase::WaitingBrowser {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        owner.cancel("stale-attempt-id").await.unwrap();
        assert_eq!(owner.current().unwrap().id, started.id);
        assert_eq!(
            owner.current().unwrap().phase,
            McpOAuthAttemptPhase::WaitingBrowser
        );
        owner.cancel(&started.id).await.unwrap();
        assert_eq!(
            owner.current().unwrap().phase,
            McpOAuthAttemptPhase::Cancelled
        );
        assert!(owner.dispose().await.close_confirmed);
    }

    fn serde_urlencoded_body(body: &str) -> Value {
        let pairs = url::form_urlencoded::parse(body.as_bytes())
            .map(|(key, value)| (key.into_owned(), Value::String(value.into_owned())))
            .collect::<serde_json::Map<_, _>>();
        Value::Object(pairs)
    }

    #[tokio::test]
    async fn oauth_error_classes_are_safe() {
        let (origin, _) = fixture().await;
        let client = reqwest::Client::new();
        let information = ClientInformation {
            client_id: "private-client-id".into(),
            ..Default::default()
        };
        for (code, expected) in [
            ("invalid_client", OAuthProtocolError::InvalidClient),
            ("invalid_grant", OAuthProtocolError::InvalidGrant),
            (
                "unauthorized_client",
                OAuthProtocolError::UnauthorizedClient,
            ),
        ] {
            let discovery = token_metadata(&origin, &format!("/error/{code}"));
            let error = crate::oauth_credentials::refresh_authorization(
                &client,
                &discovery,
                &information,
                "private-refresh",
                None,
            )
            .await
            .unwrap_err();
            assert_eq!(error, expected);
            let message = error.to_string();
            assert!(!message.contains("private"));
            assert!(!message.contains("verifier"));
            assert!(!message.contains("private-refresh"));
        }
    }
}
