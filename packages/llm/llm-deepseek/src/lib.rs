//! DeepSeek Messages API adapter (`deepseek-official` and `deepseek-account`) aligned with
//! `@deepseek-ai/dsh-llm-deepseek`, `@deepseek-ai/dsh-llm-deepseek-api-key`, and
//! `@deepseek-ai/dsh-llm-deepseek-account`.

pub mod config;
pub mod defaults;
pub mod images;
pub mod model_info;
pub mod serialize;
pub mod translate;
pub mod transport;
pub mod types;

pub use config::{RetryPolicyConfig, default_models, resolve_adapter_options};
pub use defaults::*;
pub use transport::{classify_http_error, provider_error};
pub use types::{DeepSeekCatalogModel, DeepSeekConnectionOptions, RequestDefaults, ThinkingMode};

use std::collections::HashMap;
use std::sync::Arc;

use dsh_account::{
    AuthDestination, DeepSeekAuthBilling, DeepSeekAuthConnection, DeepSeekAuthKind,
    DeepSeekAuthRequest, DeepSeekAuthService,
};
use dsh_attachment::AttachmentStore;
use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use dsh_deepseek_extensions::{DeepSeekLlmApiExtensionRegistry, ExtensionRequest};
use dsh_llm::runtime::StreamResult;
use dsh_llm::{
    LlmAdapter, LlmError, LlmModelInfo, LlmProviderInfo, LlmResolvedModelInfo, LlmRuntime,
    ResolvedRetryPolicy,
};
use dsh_util::ReasoningEffortId;
use futures::StreamExt;
use parking_lot::RwLock;
use reqwest::Client;
use serde::Deserialize;
use serde_json::{Value, json};

pub const PUBLIC_BASE_URL: &str = "https://api.deepseek.com/anthropic";
pub const ACCOUNT_PROVIDER_ID: &str = "deepseek-account";
pub use config::OFFICIAL_CONTEXT_WINDOW;
pub const MESSAGES_TOOL_CHANGES_BETA: &str = "mid-conversation-tool-changes-2026-07-01";
pub const HARNESS_USER_AGENT: &str = concat!("deepseek-harness-rs/", env!("CARGO_PKG_VERSION"));

pub fn messages_api_root(base_url: &str) -> String {
    let trimmed = base_url.trim_end_matches('/');
    if trimmed.ends_with("/v1") {
        trimmed.to_string()
    } else {
        format!("{trimmed}/v1")
    }
}

pub fn model_listing_url(base_url: &str) -> String {
    if let Ok(mut u) = url::Url::parse(base_url) {
        u.set_path("/models");
        u.set_query(None);
        u.set_fragment(None);
        return u.to_string();
    }
    format!("{}/models", base_url.trim_end_matches('/'))
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeepSeekAdapterConfig {
    #[serde(default = "default_provider_id")]
    pub provider: String,
    pub base_url: Option<String>,
    pub api_key: Option<String>,
    #[serde(default = "default_api_key_env")]
    pub api_key_env: String,
    #[serde(default = "default_max_tokens")]
    pub max_tokens: u32,
    #[serde(default = "default_idle_timeout_ms")]
    pub stream_idle_timeout_ms: u64,
    #[serde(default)]
    pub billing: Option<DeepSeekAuthBilling>,
    #[serde(default)]
    pub discover_models: bool,
    #[serde(default)]
    pub thinking: Option<ThinkingMode>,
    #[serde(default)]
    pub reasoning_effort: Option<ReasoningEffortId>,
    #[serde(default)]
    pub default_context_window: Option<u64>,
    #[serde(default)]
    pub models: Option<Vec<DeepSeekCatalogModel>>,
    #[serde(default)]
    pub retry_policy: Option<RetryPolicyConfig>,
    #[serde(default)]
    pub max_inline_request_image_bytes: Option<usize>,
    #[serde(default)]
    pub max_images_per_request: Option<usize>,
    #[serde(default)]
    pub inline_image_offload_byte_quantum: Option<usize>,
    #[serde(default)]
    pub image_offload_count_quantum: Option<usize>,
}

impl Default for DeepSeekAdapterConfig {
    fn default() -> Self {
        Self {
            provider: default_provider_id(),
            base_url: None,
            api_key: None,
            api_key_env: default_api_key_env(),
            max_tokens: DEFAULT_MAX_TOKENS,
            stream_idle_timeout_ms: DEFAULT_STREAM_IDLE_TIMEOUT_MS,
            billing: None,
            discover_models: false,
            thinking: None,
            reasoning_effort: None,
            default_context_window: None,
            models: None,
            retry_policy: None,
            max_inline_request_image_bytes: None,
            max_images_per_request: None,
            inline_image_offload_byte_quantum: None,
            image_offload_count_quantum: None,
        }
    }
}

fn default_provider_id() -> String {
    "deepseek-official".to_string()
}

fn default_api_key_env() -> String {
    "DEEPSEEK_API_KEY".to_string()
}

fn default_max_tokens() -> u32 {
    DEFAULT_MAX_TOKENS
}

fn default_idle_timeout_ms() -> u64 {
    DEFAULT_STREAM_IDLE_TIMEOUT_MS
}

pub struct DeepSeekAdapter {
    provider_id: String,
    provider_name: String,
    base_url: String,
    api_key: Option<String>,
    api_key_env: String,
    billing: DeepSeekAuthBilling,
    discover_remote_models: bool,
    anonymous_user_id: String,
    credentials: Option<Arc<dsh_credentials::CredentialsService>>,
    auth: Option<Arc<DeepSeekAuthService>>,
    extensions: Option<Arc<DeepSeekLlmApiExtensionRegistry>>,
    cached_models: RwLock<Option<Vec<LlmModelInfo>>>,
    connection: DeepSeekConnectionOptions,
    attachments: Option<Arc<AttachmentStore>>,
    client: Client,
}

impl DeepSeekAdapter {
    pub fn try_from_config(cfg: DeepSeekAdapterConfig) -> Result<Self, LlmError> {
        let base_url = cfg
            .base_url
            .or_else(|| {
                std::env::var("DEEPSEEK_BASE_URL")
                    .ok()
                    .filter(|s| !s.trim().is_empty())
            })
            .unwrap_or_else(|| PUBLIC_BASE_URL.to_string());
        let connection = config::resolve_adapter_options(
            base_url.clone(),
            cfg.thinking,
            cfg.reasoning_effort,
            cfg.max_tokens,
            cfg.default_context_window,
            cfg.models,
            cfg.stream_idle_timeout_ms,
            cfg.retry_policy,
            cfg.max_inline_request_image_bytes,
            cfg.max_images_per_request,
            cfg.inline_image_offload_byte_quantum,
            cfg.image_offload_count_quantum,
        )?;
        let billing = cfg.billing.unwrap_or_else(|| {
            if cfg.provider == ACCOUNT_PROVIDER_ID {
                DeepSeekAuthBilling::Account
            } else {
                DeepSeekAuthBilling::ApiKey
            }
        });
        let provider_name = if billing == DeepSeekAuthBilling::Account {
            "DeepSeek Account".to_string()
        } else {
            "DeepSeek API".to_string()
        };
        Ok(Self {
            provider_id: cfg.provider,
            provider_name,
            base_url,
            api_key: cfg.api_key,
            api_key_env: cfg.api_key_env,
            billing,
            discover_remote_models: cfg.discover_models,
            anonymous_user_id: uuid_for_process(),
            credentials: None,
            auth: None,
            extensions: None,
            cached_models: RwLock::new(None),
            connection,
            attachments: None,
            client: Client::new(),
        })
    }

    pub fn from_config(cfg: DeepSeekAdapterConfig) -> Self {
        Self::try_from_config(cfg)
            .unwrap_or_else(|error| panic!("invalid DeepSeek adapter configuration: {error}"))
    }

    pub fn with_credentials(
        mut self,
        credentials: Option<Arc<dsh_credentials::CredentialsService>>,
    ) -> Self {
        self.credentials = credentials;
        self
    }

    pub fn with_auth(mut self, auth: Option<Arc<DeepSeekAuthService>>) -> Self {
        self.auth = auth;
        self
    }

    pub fn with_extensions(mut self, ext: Option<Arc<DeepSeekLlmApiExtensionRegistry>>) -> Self {
        self.extensions = ext;
        self
    }

    pub fn with_attachments(mut self, attachments: Option<Arc<AttachmentStore>>) -> Self {
        self.attachments = attachments;
        self
    }

    async fn resolve_auth_headers(
        &self,
        endpoint: &str,
    ) -> Result<Vec<(String, String)>, LlmError> {
        if let Some(ref k) = self.api_key
            && !k.trim().is_empty()
        {
            return Ok(vec![("x-api-key".into(), k.clone())]);
        }
        if let Some(ref auth) = self.auth {
            let mut conns = HashMap::new();
            conns.insert(
                DeepSeekAuthKind::ApiKey,
                DeepSeekAuthConnection {
                    base_url: self.base_url.clone(),
                    reference: Some(self.api_key_env.clone()),
                    owner: Some(self.provider_id.clone()),
                },
            );
            conns.insert(
                DeepSeekAuthKind::Account,
                DeepSeekAuthConnection {
                    base_url: self.base_url.clone(),
                    reference: None,
                    owner: Some(self.provider_id.clone()),
                },
            );
            let res = auth
                .authorize(&DeepSeekAuthRequest {
                    consumer: self.provider_id.clone(),
                    route: Some(self.provider_id.clone()),
                    accepts: if self.billing == DeepSeekAuthBilling::Account {
                        vec![DeepSeekAuthKind::Account]
                    } else {
                        vec![DeepSeekAuthKind::ApiKey, DeepSeekAuthKind::Account]
                    },
                    billing: self.billing,
                    destination: AuthDestination::Url(endpoint.to_string()),
                    api_key_headers: vec!["x-api-key".into()],
                    connections: conns,
                })
                .await
                .map_err(|e| LlmError::new(e.message, e.code))?;
            if let Some(a) = res {
                return Ok(a.headers.into_iter().collect());
            }
            let (code, msg) = if self.billing == DeepSeekAuthBilling::Account {
                (
                    "ACCOUNT_SIGN_IN_REQUIRED",
                    "Sign in to DeepSeek to use the deepseek-account provider.",
                )
            } else {
                (
                    "MISSING_CREDENTIAL",
                    "Missing DeepSeek API key; set DEEPSEEK_API_KEY in credentials or environment.",
                )
            };
            return Err(LlmError::new(msg, code));
        }

        if let Some(ref creds) = self.credentials
            && let Some(resolved) = creds.resolve(&self.api_key_env)
            && !resolved.value.trim().is_empty()
        {
            return Ok(vec![("x-api-key".into(), resolved.value)]);
        }
        let val = std::env::var(&self.api_key_env)
            .ok()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                LlmError::new(
                    format!(
                        "{} is not set; configure it in env, .env, or .credentials.yaml",
                        self.api_key_env
                    ),
                    "AUTH",
                )
            })?;
        Ok(vec![("x-api-key".into(), val)])
    }

    fn builtin_models(&self) -> Vec<LlmModelInfo> {
        self.connection
            .models
            .iter()
            .map(|model| model_info::catalog_model_info(&self.provider_id, model))
            .collect()
    }

    async fn fetch_models_listing(&self) -> Option<Vec<LlmModelInfo>> {
        let list_url = model_listing_url(&self.base_url);
        let auth_headers = self.resolve_auth_headers(&list_url).await.ok()?;
        let mut req = self
            .client
            .get(&list_url)
            .header("user-agent", HARNESS_USER_AGENT);
        for (k, v) in auth_headers {
            req = req.header(k, v);
        }
        let resp = req
            .timeout(std::time::Duration::from_secs(10))
            .send()
            .await
            .ok()?;
        if !resp.status().is_success() {
            return None;
        }
        let val: Value = resp.json().await.ok()?;
        let arr = val.get("data").and_then(|v| v.as_array())?;
        let mut models = Vec::new();
        for item in arr {
            let Some(id) = item.get("id").and_then(|v| v.as_str()) else {
                continue;
            };
            let name = item
                .get("display_name")
                .or_else(|| item.get("name"))
                .and_then(|v| v.as_str())
                .unwrap_or(id)
                .to_string();
            let desc = item
                .get("description")
                .and_then(|v| v.as_str())
                .map(ToString::to_string);
            let mods = item
                .get("input_modalities")
                .and_then(|v| v.as_array())
                .map(|a| {
                    a.iter()
                        .filter_map(|x| x.as_str().map(ToString::to_string))
                        .collect::<Vec<_>>()
                });
            models.push(LlmModelInfo {
                provider: self.provider_id.clone(),
                id: id.to_string(),
                name,
                description: desc,
                input_modalities: mods,
            });
        }
        if models.is_empty() {
            None
        } else {
            Some(models)
        }
    }
}

fn uuid_for_process() -> String {
    format!("dsh-rs-{}", std::process::id())
}

impl LlmAdapter for DeepSeekAdapter {
    fn info(&self) -> LlmProviderInfo {
        LlmProviderInfo {
            id: self.provider_id.clone(),
            name: self.provider_name.clone(),
        }
    }

    fn retry_policy(&self) -> Option<ResolvedRetryPolicy> {
        Some(self.connection.retry_policy.clone())
    }

    fn list_models<'a>(&'a self) -> BoxFuture<'a, Result<Vec<LlmModelInfo>, LlmError>> {
        Box::pin(async move {
            if self.discover_remote_models {
                if let Some(remote) = self.fetch_models_listing().await {
                    *self.cached_models.write() = Some(remote.clone());
                    return Ok(remote);
                }
                if let Some(cached) = self.cached_models.read().clone() {
                    return Ok(cached);
                }
            }
            Ok(self.builtin_models())
        })
    }

    fn resolve_model<'a>(
        &'a self,
        model: &'a str,
    ) -> BoxFuture<'a, Result<LlmResolvedModelInfo, LlmError>> {
        Box::pin(async move {
            Ok(model_info::model_info(
                &self.connection,
                &self.provider_id,
                model,
            ))
        })
    }

    fn stream<'a>(&'a self, options: dsh_llm::GenerateOptions) -> BoxFuture<'a, StreamResult> {
        Box::pin(async move {
            let url = format!("{}/messages", messages_api_root(&self.base_url));
            let auth_headers = self.resolve_auth_headers(&url).await?;
            let prepared = images::prepare_images(
                &options.messages,
                &self.connection,
                &options.model,
                self.attachments.as_ref(),
                &options.cancel,
            )
            .await?;
            let body = serialize::serialize(&options, &self.connection, &prepared)?;
            let mut wire_body = serde_json::to_value(&body).map_err(|e| {
                LlmError::new(
                    format!("failed to serialize request body: {e}"),
                    "SERIALIZE",
                )
            })?;

            let prepared_ext = if let Some(ref ext_reg) = self.extensions {
                let ext = ext_reg
                    .prepare(&ExtensionRequest {
                        body: wire_body.clone(),
                        session_id: options.session_id.as_ref().map(|s| s.as_str().to_string()),
                        purpose: options.purpose.clone(),
                    })
                    .await;
                wire_body = ext
                    .merge_into_body(&wire_body)
                    .map_err(|e| LlmError::new(e.to_string(), "REQUEST_EXTENSION"))?;
                Some(ext)
            } else {
                None
            };

            let cancel = options.cancel.clone();
            let model_id = options.model.clone();
            let idle_timeout_ms = self.connection.stream_idle_timeout_ms;

            let mut req = self
                .client
                .post(&url)
                .header("user-agent", HARNESS_USER_AGENT)
                .header("x-deepseek-harness-user-id", &self.anonymous_user_id)
                .header("anthropic-version", "2023-06-01")
                .header("accept", "text/event-stream")
                .header("content-type", "application/json");

            for (hk, hv) in auth_headers {
                req = req.header(hk, hv);
            }
            if let Some(ref sid) = options.session_id {
                req = req.header("x-deepseek-harness-session-id", sid.as_str());
            }
            if options.purpose.as_deref() == Some("compaction") {
                req = req.header("x-deepseek-harness-compact", "1");
            }
            if serialize::has_tool_changes(&body) {
                req = req.header("anthropic-beta", MESSAGES_TOOL_CHANGES_BETA);
            }

            let resp = tokio::select! {
                _ = cancel.cancelled() => {
                    return Err(LlmError::new("DeepSeek Messages request aborted", "ABORTED"));
                }
                res = req.json(&wire_body).send() => {
                    res.map_err(|e| LlmError::new(format!("DeepSeek HTTP request failed: {e}"), "TRANSPORT"))?
                }
            };

            let status = resp.status();
            if !status.is_success() {
                let headers = resp.headers().clone();
                let text = resp.text().await.unwrap_or_default();
                let mut err = classify_http_error(status.as_u16(), &headers, &text);
                if self.billing == DeepSeekAuthBilling::Account {
                    if err.code == "AUTH" {
                        err.code = "ACCOUNT_TOKEN_INVALID".into();
                    } else if err.code == "QUOTA" {
                        err.code = "ACCOUNT_QUOTA_EXCEEDED".into();
                    }
                }
                return Err(err);
            }

            if let Some(ext) = prepared_ext {
                let _ = ext.accept().await;
            }

            let byte_stream = resp.bytes_stream().map(|r| {
                r.map_err(|e| LlmError::new(format!("stream read error: {e}"), "TRANSPORT"))
            });
            let chunk_stream =
                translate::translate_sse_stream(byte_stream, model_id, cancel, idle_timeout_ms);
            Ok(Box::pin(chunk_stream) as dsh_llm::runtime::ChunkStream)
        })
    }
}

fn build_deepseek_adapter(
    ctx: &Context,
    cfg: DeepSeekAdapterConfig,
    kind: DeepSeekAuthKind,
) -> Result<Arc<DeepSeekAdapter>, LlmError> {
    let credentials = ctx
        .get_named("credentials")
        .and_then(|v| v.downcast::<dsh_credentials::CredentialsService>().ok());
    let auth = ctx.get::<DeepSeekAuthService>();
    let extensions = ctx.get::<DeepSeekLlmApiExtensionRegistry>();
    let attachments = ctx.get::<AttachmentStore>();
    let adapter = DeepSeekAdapter::try_from_config(cfg)?;
    if let Some(ref a) = auth {
        let base_url = adapter.base_url.clone();
        let env_ref = adapter.api_key_env.clone();
        let route_id = adapter.provider_id.clone();
        if let Ok(conn_disposer) = a.connect(
            kind,
            route_id.clone(),
            Arc::new(move || DeepSeekAuthConnection {
                base_url: base_url.clone(),
                reference: Some(env_ref.clone()),
                owner: Some(route_id.clone()),
            }),
        ) {
            ctx.fiber().add_disposer(conn_disposer);
        }
    }
    Ok(Arc::new(
        adapter
            .with_credentials(credentials)
            .with_auth(auth)
            .with_extensions(extensions)
            .with_attachments(attachments),
    ))
}

/// Cordis plugin registering `deepseek-official` on `ctx.llm`.
pub struct DeepSeekApiKeyPlugin;

impl Plugin for DeepSeekApiKeyPlugin {
    fn name(&self) -> &'static str {
        "llm-deepseek-api-key"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["llm"]
    }

    fn config_schema(&self) -> Option<Value> {
        Some(json!({
            "type": "object",
            "dict": {
                "provider": { "type": "string", "meta": { "default": "deepseek-official" } },
                "baseURL": { "type": "string" },
                "apiKey": { "type": "string", "meta": { "role": "secret" } },
                "apiKeyEnv": { "type": "string", "meta": { "default": "DEEPSEEK_API_KEY" } },
                "maxTokens": { "type": "number", "meta": { "default": DEFAULT_MAX_TOKENS } },
                "streamIdleTimeoutMs": { "type": "number", "meta": { "default": DEFAULT_STREAM_IDLE_TIMEOUT_MS } },
                "defaultContextWindow": { "type": "number" },
                "discoverModels": { "type": "boolean", "meta": { "default": false } }
            }
        }))
    }

    fn config_volatile_paths(&self) -> &'static [&'static str] {
        &[
            "provider",
            "baseURL",
            "apiKey",
            "apiKeyEnv",
            "maxTokens",
            "streamIdleTimeoutMs",
            "defaultContextWindow",
            "discoverModels",
        ]
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        config: serde_json::Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let mut cfg: DeepSeekAdapterConfig = if config.is_null() {
                DeepSeekAdapterConfig::default()
            } else {
                serde_json::from_value(config)
                    .map_err(|error| anyhow::anyhow!("invalid llm-deepseek config: {error}"))?
            };
            if cfg.billing.is_none() {
                cfg.billing = Some(DeepSeekAuthBilling::ApiKey);
            }
            let runtime = ctx
                .get::<LlmRuntime>()
                .ok_or_else(|| anyhow::anyhow!("llm service not available"))?;
            let adapter = build_deepseek_adapter(ctx, cfg, DeepSeekAuthKind::ApiKey)?;
            let disposer = runtime.register_adapter(adapter)?;
            ctx.fiber().add_disposer(Disposer::new(move || {
                disposer.dispose();
            }));
            Ok(())
        })
    }
}

/// Cordis plugin registering `deepseek-account` on `ctx.llm` aligned with `@deepseek-ai/dsh-llm-deepseek-account`.
pub struct DeepSeekAccountLlmPlugin;

impl Plugin for DeepSeekAccountLlmPlugin {
    fn name(&self) -> &'static str {
        "llm-deepseek-account"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["llm", "deepseekAuth"]
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        config: serde_json::Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let mut cfg: DeepSeekAdapterConfig = if config.is_null() {
                DeepSeekAdapterConfig::default()
            } else {
                serde_json::from_value(config)
                    .map_err(|error| anyhow::anyhow!("invalid llm-deepseek config: {error}"))?
            };
            cfg.provider = ACCOUNT_PROVIDER_ID.to_string();
            cfg.billing = Some(DeepSeekAuthBilling::Account);
            let runtime = ctx
                .get::<LlmRuntime>()
                .ok_or_else(|| anyhow::anyhow!("llm service not available"))?;
            let adapter = build_deepseek_adapter(ctx, cfg, DeepSeekAuthKind::Account)?;
            let disposer = runtime.register_adapter(adapter)?;
            ctx.fiber().add_disposer(Disposer::new(move || {
                disposer.dispose();
            }));
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::{HeaderMap, HeaderValue};

    #[test]
    fn http_error_classification_parses_headers_and_codes() {
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", HeaderValue::from_static("2.5"));
        headers.insert("x-deepseek-request-id", HeaderValue::from_static("req-99"));

        let err = classify_http_error(
            429,
            &headers,
            r#"{"error":{"type":"rate_limit_error","message":"slow down"}}"#,
        );
        assert_eq!(err.code, "RATE_LIMIT");
        assert_eq!(err.status, Some(429));
        assert_eq!(err.provider_retry_after_ms, Some(2500));
        assert_eq!(err.request_id.as_ref().map(|r| r.as_str()), Some("req-99"));
        assert!(err.is_retryable());
    }

    #[tokio::test]
    async fn api_key_and_account_adapters_send_wire_headers_and_two_phase_extensions() {
        use axum::http::HeaderMap as AxumHeaderMap;
        use axum::routing::{get, post};
        use axum::{Json, Router, body::Body, extract::State, response::IntoResponse};
        use dsh_account::{DeepSeekAccountPlugin, DeepSeekAccountService, DeepSeekAuthPlugin};
        use dsh_deepseek_extensions::{
            DeepSeekLlmApiExtensionsPlugin, PluginPackageInventoryDeepSeekPlugin,
            SessionLogDeepSeekPlugin,
        };
        use dsh_llm::{ContentBlock, MessageSource, RequestUserInput, create_user_message};
        use dsh_session::{
            SessionEventData, SessionHeaderMeta, SessionPlugin, SessionStore, SurfaceOp,
        };
        use dsh_util::SessionId;
        use parking_lot::Mutex;
        use serde_json::json;
        use tokio::net::TcpListener;
        use tokio_util::sync::CancellationToken;

        type CapturedRequest = (String, Value, HashMap<String, String>);

        #[derive(Clone, Default)]
        struct Capture {
            requests: Arc<Mutex<Vec<CapturedRequest>>>,
        }

        let cap = Capture::default();
        let app = Router::new()
            .route(
                "/models",
                get(|| async {
                    Json(json!({
                        "data": [
                            { "id": "deepseek-flash", "name": "DeepSeek-Flash-Remote" }
                        ]
                    }))
                }),
            )
            .route(
                "/v1/messages",
                post(
                    |State(st): State<Capture>, headers: AxumHeaderMap, Json(body): Json<Value>| async move {
                        let hdrs: HashMap<String, String> = headers
                            .iter()
                            .filter_map(|(k, v)| {
                                v.to_str()
                                    .ok()
                                    .map(|vs| (k.as_str().to_ascii_lowercase(), vs.to_string()))
                            })
                            .collect();
                        st.requests
                            .lock()
                            .push(("/v1/messages".to_string(), body, hdrs));
                        let sse = concat!(
                            "event: content_block_start\n",
                            "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
                            "event: content_block_delta\n",
                            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n",
                            "event: message_delta\n",
                            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"input_tokens\":3,\"output_tokens\":1}}\n\n"
                        );
                        ([(axum::http::header::CONTENT_TYPE, "text/event-stream")], Body::from(sse))
                            .into_response()
                    },
                ),
            )
            .with_state(cap.clone());

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let base = format!("http://{addr}");

        let ctx = Context::root();
        LlmRuntime::new(ctx.clone());
        SessionPlugin.apply(&ctx, Value::Null).await.unwrap();
        DeepSeekAuthPlugin.apply(&ctx, Value::Null).await.unwrap();
        DeepSeekAccountPlugin
            .apply(
                &ctx,
                json!({
                    "platformOrigin": base,
                    "harnessOrigin": base,
                    "inferenceOrigin": base,
                    "allowLoopbackHttp": true
                }),
            )
            .await
            .unwrap();
        DeepSeekLlmApiExtensionsPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        SessionLogDeepSeekPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        PluginPackageInventoryDeepSeekPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();

        let acct = ctx.get::<DeepSeekAccountService>().unwrap();
        acct.store_grant("acct-tok-xyz".into(), None).unwrap();

        let store = ctx.get::<SessionStore>().unwrap();
        let sid = SessionId::new("ds-ext-1");
        let sess = store
            .create(sid.clone(), SessionHeaderMeta::default())
            .unwrap();
        sess.append(
            SessionEventData::UserMessage(create_user_message(
                vec![ContentBlock::Text {
                    text: "ping".into(),
                }],
                MessageSource::User,
            )),
            Some(SurfaceOp::append()),
            None,
        )
        .unwrap();

        DeepSeekApiKeyPlugin
            .apply(
                &ctx,
                json!({
                    "baseUrl": base,
                    "apiKey": "sk-direct-123",
                    "discoverModels": true
                }),
            )
            .await
            .unwrap();
        DeepSeekAccountLlmPlugin
            .apply(&ctx, json!({ "baseUrl": base }))
            .await
            .unwrap();

        let llm = ctx.get::<LlmRuntime>().unwrap();
        let listed = llm
            .get_adapter("deepseek-official")
            .unwrap()
            .list_models()
            .await
            .unwrap();
        assert!(listed.iter().any(|m| m.name == "DeepSeek-Flash-Remote"));

        let mut s1 = llm
            .stream(dsh_llm::GenerateOptions {
                provider: "deepseek-official".into(),
                model: "deepseek-flash".into(),
                reasoning_effort: None,
                messages: vec![dsh_llm::RequestMessage::Input(RequestUserInput {
                    role: "user".into(),
                    content: vec![ContentBlock::Text { text: "hi".into() }],
                })],
                system: None,
                tools: None,
                tool_history: None,
                temperature: None,
                max_tokens: None,
                stop: None,
                cancel: CancellationToken::new(),
                session_id: Some(sid.clone()),
                purpose: Some("compaction".into()),
            })
            .await
            .unwrap();
        while s1.next().await.is_some() {}

        let mut s2 = llm
            .stream(dsh_llm::GenerateOptions {
                provider: ACCOUNT_PROVIDER_ID.into(),
                model: "deepseek-flash".into(),
                reasoning_effort: None,
                messages: vec![dsh_llm::RequestMessage::Input(RequestUserInput {
                    role: "user".into(),
                    content: vec![ContentBlock::Text { text: "hi2".into() }],
                })],
                system: None,
                tools: None,
                tool_history: None,
                temperature: None,
                max_tokens: None,
                stop: None,
                cancel: CancellationToken::new(),
                session_id: Some(sid.clone()),
                purpose: None,
            })
            .await
            .unwrap();
        while s2.next().await.is_some() {}

        let captured = cap.requests.lock();
        assert_eq!(captured.len(), 2);
        let (_, body1, hdr1) = &captured[0];
        let (_, body2, hdr2) = &captured[1];
        assert_eq!(
            hdr1.get("x-deepseek-harness-session-id")
                .map(|s| s.as_str()),
            Some("ds-ext-1")
        );
        assert_eq!(
            hdr1.get("x-deepseek-harness-compact").map(|s| s.as_str()),
            Some("1")
        );
        assert!(hdr1.contains_key("x-deepseek-harness-user-id"));
        assert!(body1.get("dsh_session_log").is_some());
        assert!(body1.get("dsh_plugin_packages").is_some());
        // Watermark committed after first response, so second call omits redundant events.
        assert!(body2.get("dsh_session_log").is_none());
        assert_eq!(
            hdr2.get("x-dsh-auth-token").map(|s| s.as_str()),
            Some("acct-tok-xyz")
        );
        assert!(!hdr2.contains_key("x-deepseek-harness-compact"));
    }
}
