#![recursion_limit = "256"]

//! DeepSeek Messages API adapter (`deepseek-official` and `deepseek-account`) aligned with
//! `@deepseek-ai/dsh-llm-deepseek`, `@deepseek-ai/dsh-llm-deepseek-api-key`, and
//! `@deepseek-ai/dsh-llm-deepseek-account`.

pub mod config;
pub mod defaults;
pub mod file_store;
pub mod files_api;
pub mod images;
pub mod model_info;
pub mod request_files;
pub mod request_image;
pub mod serialize;
pub mod translate;
pub mod transport;
pub mod types;
pub mod upload_index;

use crate::transport::provider_error_detail;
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
use dsh_boot::{ConfigEditorService, ConfigLiveApply};
use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use dsh_deepseek_extensions::{DeepSeekLlmApiExtensionRegistry, ExtensionRequest};
use dsh_llm::runtime::StreamResult;
use dsh_llm::{
    LlmAdapter, LlmError, LlmModelInfo, LlmProviderInfo, LlmResolvedModelInfo, LlmRuntime,
    ResolvedRetryPolicy,
};
use dsh_util::ReasoningEffortId;
use futures::StreamExt;
use parking_lot::{Mutex, RwLock};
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
    pub models_timeout_ms: Option<u64>,
    #[serde(default)]
    pub models_max_age_ms: Option<u64>,
    #[serde(default)]
    pub model_overrides: Option<HashMap<String, config::DeepSeekModelOverride>>,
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
    pub image_offload_byte_quantum: Option<usize>,
    #[serde(default)]
    pub inline_image_offload_byte_quantum: Option<usize>,
    #[serde(default)]
    pub image_offload_count_quantum: Option<usize>,
    #[serde(default)]
    pub max_request_files_bytes: Option<usize>,
    #[serde(default)]
    pub file_expires_after_seconds: Option<u64>,
    #[serde(default)]
    pub file_refresh_margin_seconds: Option<u64>,
    #[serde(default)]
    pub file_quota_cleanup_batch: Option<usize>,
    #[serde(default)]
    pub file_upload_concurrency: Option<usize>,
    #[serde(default)]
    pub file_upload_max_retries: Option<usize>,
    #[serde(default)]
    pub file_upload_retry_delay_ms: Option<u64>,
    #[serde(default)]
    pub files_api_timeout_ms: Option<u64>,
    #[serde(skip)]
    pub file_index_path: Option<std::path::PathBuf>,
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
            models_timeout_ms: None,
            models_max_age_ms: None,
            model_overrides: None,
            thinking: None,
            reasoning_effort: None,
            default_context_window: None,
            models: None,
            retry_policy: None,
            max_inline_request_image_bytes: None,
            max_images_per_request: None,
            image_offload_byte_quantum: None,
            inline_image_offload_byte_quantum: None,
            image_offload_count_quantum: None,
            max_request_files_bytes: None,
            file_expires_after_seconds: None,
            file_refresh_margin_seconds: None,
            file_quota_cleanup_batch: None,
            file_upload_concurrency: None,
            file_upload_max_retries: None,
            file_upload_retry_delay_ms: None,
            files_api_timeout_ms: None,
            file_index_path: None,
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
    cached_models: RwLock<Option<(Vec<LlmModelInfo>, std::time::Instant)>>,
    resolved_models: RwLock<Option<Vec<DeepSeekCatalogModel>>>,
    models_timeout_ms: u64,
    models_max_age_ms: u64,
    model_overrides: HashMap<String, config::DeepSeekModelOverride>,
    connection: DeepSeekConnectionOptions,
    attachments: Option<Arc<AttachmentStore>>,
    client: Client,
    file_index_path: Option<std::path::PathBuf>,
    file_store: std::sync::OnceLock<Arc<file_store::DeepSeekFileStore>>,
}

impl DeepSeekAdapter {
    pub fn try_from_config(cfg: DeepSeekAdapterConfig) -> Result<Self, LlmError> {
        let file_index_path = cfg.file_index_path.clone();
        let model_overrides = cfg.model_overrides.clone().unwrap_or_default();
        let models_timeout_ms = cfg.models_timeout_ms.unwrap_or(5_000);
        let models_max_age_ms = cfg.models_max_age_ms.unwrap_or(600_000);
        if models_timeout_ms == 0
            || models_timeout_ms > 2_147_483_647
            || models_max_age_ms > 9_007_199_254_740_991
        {
            return Err(LlmError::new(
                "llm-deepseek: invalid model listing timing",
                "INVALID_CONFIG",
            ));
        }
        let base_url = cfg
            .base_url
            .or_else(|| {
                std::env::var("DEEPSEEK_BASE_URL")
                    .ok()
                    .filter(|s| !s.trim().is_empty())
            })
            .unwrap_or_else(|| PUBLIC_BASE_URL.to_string());
        let mut connection = config::resolve_adapter_options(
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
        config::apply_model_overrides(&mut connection.models, &model_overrides)?;
        connection.max_request_files_bytes = cfg
            .max_request_files_bytes
            .unwrap_or(connection.max_request_files_bytes);
        connection.image_offload_byte_quantum = cfg
            .image_offload_byte_quantum
            .unwrap_or(connection.image_offload_byte_quantum);
        connection.file_expires_after_seconds = cfg
            .file_expires_after_seconds
            .unwrap_or(connection.file_expires_after_seconds);
        connection.file_refresh_margin_seconds = cfg
            .file_refresh_margin_seconds
            .unwrap_or(connection.file_refresh_margin_seconds);
        connection.file_quota_cleanup_batch = cfg
            .file_quota_cleanup_batch
            .unwrap_or(connection.file_quota_cleanup_batch);
        connection.file_upload_concurrency = cfg
            .file_upload_concurrency
            .unwrap_or(connection.file_upload_concurrency);
        connection.file_upload_max_retries = cfg
            .file_upload_max_retries
            .unwrap_or(connection.file_upload_max_retries);
        connection.file_upload_retry_delay_ms = cfg
            .file_upload_retry_delay_ms
            .unwrap_or(connection.file_upload_retry_delay_ms);
        connection.files_api_timeout_ms = cfg
            .files_api_timeout_ms
            .unwrap_or(connection.files_api_timeout_ms);
        if connection.max_request_files_bytes == 0
            || connection.image_offload_byte_quantum == 0
            || connection.image_offload_byte_quantum > connection.max_request_files_bytes
            || connection.file_upload_concurrency == 0
            || connection.file_upload_concurrency > 3
            || connection.file_upload_max_retries > 2
            || connection.file_upload_retry_delay_ms == 0
            || connection.files_api_timeout_ms == 0
            || connection.file_quota_cleanup_batch == 0
            || connection.file_quota_cleanup_batch > 1_000
            || !(3_600..=2_592_000).contains(&connection.file_expires_after_seconds)
        {
            return Err(LlmError::new(
                "llm-deepseek: invalid Files API policy",
                "INVALID_CONFIG",
            ));
        }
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
            models_timeout_ms,
            models_max_age_ms,
            model_overrides,
            anonymous_user_id: uuid_for_process(),
            credentials: None,
            auth: None,
            extensions: None,
            cached_models: RwLock::new(None),
            resolved_models: RwLock::new(None),
            connection,
            attachments: None,
            client: Client::new(),
            file_index_path,
            file_store: std::sync::OnceLock::new(),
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

    fn file_store(&self) -> Arc<file_store::DeepSeekFileStore> {
        Arc::clone(self.file_store.get_or_init(|| {
            let index = Arc::new(upload_index::DeepSeekUploadIndex::new(
                self.file_index_path.clone(),
            ));
            Arc::new(file_store::DeepSeekFileStore::new(
                index,
                self.client.clone(),
            ))
        }))
    }

    async fn stream_inner(
        &self,
        options: dsh_llm::GenerateOptions,
        allow_retry: bool,
    ) -> StreamResult {
        let url = format!("{}/messages", messages_api_root(&self.base_url));
        let auth_headers = self.resolve_auth_headers(&url).await?;
        let retry_options = options.clone();
        let mut request_files = None;
        let mut prepared = images::prepare_images(
            &options.messages,
            &self.connection,
            &options.model,
            self.attachments.as_ref(),
            &options.cancel,
        )
        .await?;
        if !prepared.images.is_empty() {
            let connection = files_api::FileConnection {
                base_url: self.base_url.clone(),
                headers: auth_headers.clone(),
            };
            let policy = file_store::DeepSeekFilePolicy {
                expires_after_seconds: self.connection.file_expires_after_seconds,
                refresh_margin_seconds: self.connection.file_refresh_margin_seconds,
                quota_cleanup_batch: self.connection.file_quota_cleanup_batch,
                upload_concurrency: self.connection.file_upload_concurrency,
                upload_timeout_ms: self.connection.files_api_timeout_ms,
                upload_max_retries: self.connection.file_upload_max_retries,
                upload_retry_delay_ms: self.connection.file_upload_retry_delay_ms,
            };
            let files = Arc::new(request_files::RequestFiles::new(
                self.file_store(),
                connection,
                policy,
                options.cancel.clone(),
            ));
            request_files = Some(Arc::clone(&files));
            match files.resolve_all(&prepared.images).await {
                Ok(file_ids) => {
                    files.record_prepared(&prepared.messages, &prepared.images, &file_ids);
                    prepared.file_ids = file_ids;
                }
                Err(_) => {
                    prepared.file_ids.clear();
                    images::assert_inline_images_fit(
                        &prepared.messages,
                        &prepared.images,
                        &self.connection,
                    )?;
                }
            }
        }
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

        let ext_headers = if let Some(ref ext_reg) = self.extensions {
            ext_reg.headers(&dsh_deepseek_extensions::HeaderRequest {
                session_id: options.session_id.as_ref().map(|s| s.as_str().to_string()),
                purpose: options.purpose.clone(),
            })
        } else {
            std::collections::HashMap::new()
        };

        let mut req = self
            .client
            .post(&url)
            .header("user-agent", HARNESS_USER_AGENT)
            .header("x-deepseek-harness-user-id", &self.anonymous_user_id)
            .header("anthropic-version", "2023-06-01")
            .header("accept", "text/event-stream")
            .header("content-type", "application/json");

        for (hk, hv) in ext_headers {
            req = req.header(hk, hv);
        }
        // Keep route credentials ahead of plugin-registered headers.
        for (hk, hv) in auth_headers {
            req = req.header(hk, hv);
        }
        if let Some(ref sid) = options.session_id {
            req = req.header("x-deepseek-harness-session-id", sid.as_str());
        }
        if options.purpose.as_deref() == Some("compaction") {
            req = req.header("x-deepseek-harness-compact", "1");
        }
        let mut betas = Vec::new();
        if !prepared.file_ids.is_empty() {
            betas.push(files_api::MESSAGES_FILES_BETA);
        }
        if serialize::has_tool_changes(&body) {
            betas.push(MESSAGES_TOOL_CHANGES_BETA);
        }
        if !betas.is_empty() {
            req = req.header("anthropic-beta", betas.join(","));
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
            let raw = serde_json::from_str::<Value>(&text).ok();
            let detail = raw.as_ref().map(provider_error_detail).unwrap_or_default();
            if let Some(files) = &request_files {
                err.message = files.error_message(status.as_u16(), &err.message, &detail);
                if allow_retry && files.retry(&detail).await? {
                    return Box::pin(self.stream_inner(retry_options, false)).await;
                }
            }
            return Err(err);
        }

        if let Some(ext) = prepared_ext {
            let _ = ext.accept().await;
        }

        let byte_stream = resp
            .bytes_stream()
            .map(|r| r.map_err(|e| LlmError::new(format!("stream read error: {e}"), "TRANSPORT")));
        let chunk_stream =
            translate::translate_sse_stream(byte_stream, model_id, cancel, idle_timeout_ms);
        Ok(Box::pin(chunk_stream) as dsh_llm::runtime::ChunkStream)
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
            .timeout(std::time::Duration::from_millis(self.models_timeout_ms))
            .send()
            .await
            .ok()?;
        if !resp.status().is_success() {
            return None;
        }
        let val: Value = resp.json().await.ok()?;
        let arr = val.get("data").and_then(|v| v.as_array())?;
        let mut models = Vec::new();
        let mut catalog = Vec::new();
        for item in arr {
            let Some(id) = item.get("id").and_then(|v| v.as_str()) else {
                continue;
            };
            let mut entry = self
                .connection
                .models
                .iter()
                .find(|model| model.id == id)
                .cloned()
                .unwrap_or_default();
            entry.id = id.to_string();
            if let Some(name) = item
                .get("display_name")
                .or_else(|| item.get("name"))
                .and_then(|v| v.as_str())
            {
                entry.name = Some(name.to_string());
            }
            if let Some(description) = item.get("description").and_then(|v| v.as_str()) {
                entry.description = Some(description.to_string());
            }
            if let Some(modalities) = item.get("input_modalities").and_then(|v| v.as_array()) {
                entry.input_modalities = modalities
                    .iter()
                    .filter_map(|v| v.as_str().map(ToString::to_string))
                    .collect();
            }
            let original = entry.clone();
            if let Some(override_value) = self.model_overrides.get(id)
                && let Err(error) = override_value.apply(&mut entry)
            {
                tracing::warn!("modelOverrides.{id} does not apply ({error})");
                entry = original;
            }
            models.push(model_info::catalog_model_info(&self.provider_id, &entry));
            catalog.push(entry);
        }
        let offered_ids = catalog
            .iter()
            .map(|model| model.id.clone())
            .collect::<std::collections::HashSet<_>>();
        catalog.extend(
            self.connection
                .models
                .iter()
                .filter(|model| !offered_ids.contains(&model.id))
                .cloned(),
        );
        let known_ids = catalog.iter().map(|model| model.id.as_str());
        for diagnostic in config::unknown_override_errors(&self.model_overrides, known_ids) {
            tracing::warn!("{diagnostic}");
        }
        if models.is_empty() {
            None
        } else {
            *self.resolved_models.write() = Some(catalog);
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
                let cached = self.cached_models.read().clone();
                let fresh = cached.as_ref().is_some_and(|(_, cached_at)| {
                    cached_at.elapsed().as_millis() < self.models_max_age_ms as u128
                });
                if !fresh && let Some(remote) = self.fetch_models_listing().await {
                    *self.cached_models.write() = Some((remote.clone(), std::time::Instant::now()));
                    return Ok(remote);
                }
                if let Some((cached, _)) = cached {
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
            if let Some(models) = self.resolved_models.read().clone() {
                let mut connection = self.connection.clone();
                connection.models = models;
                return Ok(model_info::model_info(
                    &connection,
                    &self.provider_id,
                    model,
                ));
            }
            Ok(model_info::model_info(
                &self.connection,
                &self.provider_id,
                model,
            ))
        })
    }

    fn stream<'a>(&'a self, options: dsh_llm::GenerateOptions) -> BoxFuture<'a, StreamResult> {
        Box::pin(self.stream_inner(options, true))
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

fn parse_deepseek_config(
    config: Value,
    kind: DeepSeekAuthKind,
) -> anyhow::Result<DeepSeekAdapterConfig> {
    if kind == DeepSeekAuthKind::Account && config.get("models").is_some() {
        anyhow::bail!(
            "invalid llm-deepseek-account config: models is not supported; use modelOverrides"
        );
    }
    let mut cfg: DeepSeekAdapterConfig = if config.is_null() {
        DeepSeekAdapterConfig::default()
    } else {
        serde_json::from_value(config)
            .map_err(|error| anyhow::anyhow!("invalid llm-deepseek config: {error}"))?
    };
    match kind {
        DeepSeekAuthKind::ApiKey => {
            if cfg.billing.is_none() {
                cfg.billing = Some(DeepSeekAuthBilling::ApiKey);
            }
        }
        DeepSeekAuthKind::Account => {
            cfg.provider = ACCOUNT_PROVIDER_ID.to_string();
            cfg.billing = Some(DeepSeekAuthBilling::Account);
            cfg.discover_models = true;
        }
    }
    Ok(cfg)
}

struct DeepSeekLiveApply {
    ctx: Context,
    runtime: Arc<LlmRuntime>,
    kind: DeepSeekAuthKind,
    config: Mutex<DeepSeekAdapterConfig>,
}

impl ConfigLiveApply for DeepSeekLiveApply {
    fn apply(&self, config: &Value) -> anyhow::Result<()> {
        let mut next = parse_deepseek_config(config.clone(), self.kind)?;
        let previous_provider = {
            let current = self.config.lock();
            next.file_index_path = current.file_index_path.clone();
            current.provider.clone()
        };
        let adapter = build_deepseek_adapter(&self.ctx, next.clone(), self.kind)?;
        self.runtime
            .replace_adapter(&previous_provider, adapter)
            .map_err(|error| anyhow::anyhow!(error.message))?;
        *self.config.lock() = next;
        Ok(())
    }
}

fn register_deepseek_live_apply(
    ctx: &Context,
    runtime: &Arc<LlmRuntime>,
    config: DeepSeekAdapterConfig,
    kind: DeepSeekAuthKind,
    entry_id: &str,
) {
    let Some(editor) = ctx.get::<ConfigEditorService>() else {
        return;
    };
    let handler = Arc::new(DeepSeekLiveApply {
        ctx: ctx.clone(),
        runtime: Arc::clone(runtime),
        kind,
        config: Mutex::new(config),
    });
    let disposer = editor.register_live_apply(entry_id, handler);
    ctx.fiber().add_disposer(disposer);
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

    fn config_native(&self) -> Option<Value> {
        self.config_schema()
    }

    fn package_dir(&self) -> Option<&'static str> {
        Some(env!("CARGO_MANIFEST_DIR"))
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
            let cfg = parse_deepseek_config(config, DeepSeekAuthKind::ApiKey)?;
            let runtime = ctx
                .get::<LlmRuntime>()
                .ok_or_else(|| anyhow::anyhow!("llm service not available"))?;
            let adapter = build_deepseek_adapter(ctx, cfg.clone(), DeepSeekAuthKind::ApiKey)?;
            let disposer = runtime.register_adapter(adapter)?;
            register_deepseek_live_apply(
                ctx,
                &runtime,
                cfg,
                DeepSeekAuthKind::ApiKey,
                "llm-deepseek",
            );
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

    fn config_schema(&self) -> Option<Value> {
        Some(config::account_config_schema())
    }

    fn config_native(&self) -> Option<Value> {
        self.config_schema()
    }

    fn package_dir(&self) -> Option<&'static str> {
        Some(env!("CARGO_MANIFEST_DIR"))
    }

    fn config_volatile_paths(&self) -> &'static [&'static str] {
        config::ACCOUNT_CONFIG_VOLATILE_PATHS
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        config: serde_json::Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg = parse_deepseek_config(config, DeepSeekAuthKind::Account)?;
            let runtime = ctx
                .get::<LlmRuntime>()
                .ok_or_else(|| anyhow::anyhow!("llm service not available"))?;
            let adapter = build_deepseek_adapter(ctx, cfg.clone(), DeepSeekAuthKind::Account)?;
            let disposer = runtime.register_adapter(adapter)?;
            register_deepseek_live_apply(
                ctx,
                &runtime,
                cfg,
                DeepSeekAuthKind::Account,
                "llm-deepseek-account",
            );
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
    async fn settings_live_apply_replaces_adapter_and_rolls_back_invalid_config() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let runtime = LlmRuntime::new(ctx.clone());
        dsh_boot::ConfigEditorPlugin
            .apply(
                &ctx,
                json!({ "patchPath": dir.path().join("cordis.patch.yml") }),
            )
            .await
            .unwrap();
        let editor = ctx.get::<ConfigEditorService>().unwrap();
        let initial = json!({ "apiKey": "old-key" });
        editor.record_entry(
            "llm-deepseek".to_string(),
            Some("@deepseek-ai/dsh-llm-deepseek-api-key".to_string()),
            initial.clone(),
            DeepSeekApiKeyPlugin.config_schema(),
            DeepSeekApiKeyPlugin.config_volatile_paths(),
        );
        DeepSeekApiKeyPlugin.apply(&ctx, initial).await.unwrap();
        assert!(editor.has_live_apply("llm-deepseek"));
        let old = runtime.get_adapter("deepseek-official").unwrap();

        let mut next = serde_json::Map::new();
        next.insert("provider".to_string(), json!("deepseek-live"));
        next.insert("apiKey".to_string(), json!("new-key"));
        assert!(
            editor
                .replace_entry_config("llm-deepseek", None, next)
                .unwrap()
        );
        assert!(runtime.get_adapter("deepseek-official").is_none());
        let live = runtime.get_adapter("deepseek-live").unwrap();
        assert!(!Arc::ptr_eq(&old, &live));

        let mut invalid = serde_json::Map::new();
        invalid.insert("provider".to_string(), json!("deepseek-bad"));
        invalid.insert("maxTokens".to_string(), json!(0));
        assert!(
            editor
                .replace_entry_config("llm-deepseek", None, invalid)
                .is_err()
        );
        assert!(runtime.get_adapter("deepseek-live").is_some());
        assert!(runtime.get_adapter("deepseek-bad").is_none());
    }

    #[tokio::test]
    async fn account_settings_are_visible_and_live_reload_without_models() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let runtime = LlmRuntime::new(ctx.clone());
        dsh_boot::ConfigEditorPlugin
            .apply(
                &ctx,
                json!({ "patchPath": dir.path().join("cordis.patch.yml") }),
            )
            .await
            .unwrap();
        let editor = ctx.get::<ConfigEditorService>().unwrap();
        let initial = json!({
            "baseURL": "https://api.deepseek.com/anthropic",
            "modelOverrides": { "deepseek-flash": { "name": "Before" } }
        });
        editor.record_entry(
            "llm-deepseek-account".to_string(),
            Some("@deepseek-ai/dsh-llm-deepseek-account".to_string()),
            initial.clone(),
            DeepSeekAccountLlmPlugin.config_schema(),
            DeepSeekAccountLlmPlugin.config_volatile_paths(),
        );
        DeepSeekAccountLlmPlugin.apply(&ctx, initial).await.unwrap();
        let old = runtime.get_adapter(ACCOUNT_PROVIDER_ID).unwrap();
        let forms = dsh_settings::SettingsForms::new(ctx.clone(), editor.clone());
        let described = forms.describe().unwrap();
        let account = described
            .namespaces
            .iter()
            .find(|view| view.ns == "llm-deepseek-account")
            .unwrap();
        assert_eq!(account.applies, "live");
        assert_eq!(
            account.value["modelOverrides"]["deepseek-flash"]["name"],
            "Before"
        );
        assert!(account.value.get("models").is_none());
        assert!(account.schema["dict"].get("models").is_none());

        forms
            .update(
                "llm-deepseek-account",
                json!({ "modelOverrides": { "deepseek-flash": { "name": "After" } } })
                    .as_object()
                    .unwrap()
                    .clone(),
                None,
            )
            .unwrap();
        let live = runtime.get_adapter(ACCOUNT_PROVIDER_ID).unwrap();
        assert!(!Arc::ptr_eq(&old, &live));
        let described = forms.describe().unwrap();
        let account = described
            .namespaces
            .iter()
            .find(|view| view.ns == "llm-deepseek-account")
            .unwrap();
        assert_eq!(
            account.value["modelOverrides"]["deepseek-flash"]["name"],
            "After"
        );
        assert!(
            forms
                .update(
                    "llm-deepseek-account",
                    json!({ "models": [] }).as_object().unwrap().clone(),
                    None,
                )
                .is_err()
        );
        assert!(Arc::ptr_eq(
            &live,
            &runtime.get_adapter(ACCOUNT_PROVIDER_ID).unwrap()
        ));
    }

    #[tokio::test]
    async fn files_api_upload_stale_retry_and_inline_fallback_are_isolated() {
        use axum::http::{HeaderMap as AxumHeaderMap, StatusCode};
        use axum::routing::post;
        use axum::{Json, Router, body::Body, extract::State, response::IntoResponse};
        use dsh_attachment::{AttachmentStore, FileUploadService};
        use dsh_llm::{
            ContentBlock, MessageSource, RequestMessage, RequestUserInput, create_user_message,
        };
        use parking_lot::Mutex;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::net::TcpListener;
        use tokio_util::sync::CancellationToken;

        const PNG: &[u8] = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01\x08\x06\x00\x00\x00\x1f\x15\xc4\x89";

        #[derive(Clone, Default)]
        struct Capture {
            uploads: Arc<AtomicUsize>,
            fail_uploads: Arc<AtomicUsize>,
            messages: Arc<Mutex<Vec<(Value, AxumHeaderMap)>>>,
        }

        let capture = Capture::default();
        let app = Router::new()
            .route(
                "/v1/files",
                post(|State(state): State<Capture>| async move {
                    if state.fail_uploads.load(Ordering::SeqCst) != 0 {
                        return (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({
                            "error": { "message": "upload unavailable" }
                        }))).into_response();
                    }
                    let id = format!("file-{}", state.uploads.fetch_add(1, Ordering::SeqCst) + 1);
                    Json(serde_json::json!({
                        "id": id, "type": "file", "mime_type": "image/png",
                        "size_bytes": PNG.len(), "created_at": "Fri, 01 Jan 2100 00:00:00 GMT",
                        "filename": "dsh-test.png"
                    })).into_response()
                }),
            )
            .route(
                "/v1/messages",
                post(|State(state): State<Capture>, headers: AxumHeaderMap, Json(body): Json<Value>| async move {
                    let index = state.messages.lock().len();
                    state.messages.lock().push((body, headers));
                    if index == 0 {
                        return (StatusCode::BAD_REQUEST, Json(serde_json::json!({
                            "error": { "type": "invalid_request_error", "message": "file_id file-1 not found" }
                        }))).into_response();
                    }
                    let sse = concat!(
                        "event: content_block_start\n",
                        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
                        "event: content_block_delta\n",
                        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n",
                        "event: message_delta\n",
                        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"input_tokens\":3,\"output_tokens\":1}}\n\n"
                    );
                    ([(axum::http::header::CONTENT_TYPE, "text/event-stream")], Body::from(sse)).into_response()
                }),
            )
            .with_state(capture.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let base = format!("http://{addr}");

        let attachment_dir = tempfile::tempdir().unwrap();
        let index_dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let store = AttachmentStore::new(&ctx, Some(attachment_dir.path().to_path_buf()));
        let uploads = FileUploadService::new(&ctx, Arc::clone(&store));
        let staged = uploads
            .upload_bytes(
                &dsh_util::SessionId::new("files"),
                PNG,
                Some("image/png"),
                Some("dot.png"),
            )
            .unwrap();
        let image_ref =
            AttachmentStore::parse_image_ref(&serde_json::to_value(staged.attachment).unwrap())
                .unwrap();
        let store_for_fallback = Arc::clone(&store);
        let adapter = DeepSeekAdapter::try_from_config(DeepSeekAdapterConfig {
            base_url: Some(base.clone()),
            api_key: Some("sk-test".into()),
            file_index_path: Some(index_dir.path().join("files-v3.json")),
            ..Default::default()
        })
        .unwrap()
        .with_attachments(Some(store));
        let options = dsh_llm::GenerateOptions {
            provider: "deepseek-official".into(),
            model: "deepseek-flash".into(),
            reasoning_effort: None,
            messages: vec![RequestMessage::Input(RequestUserInput {
                role: "user".into(),
                content: create_user_message(
                    vec![ContentBlock::Image {
                        attachment: serde_json::to_value(&image_ref).unwrap(),
                        offloaded: None,
                    }],
                    MessageSource::User,
                )
                .content,
            })],
            system: None,
            tools: None,
            tool_history: None,
            temperature: None,
            max_tokens: None,
            stop: None,
            cancel: CancellationToken::new(),
            session_id: None,
            purpose: None,
        };
        let mut stream = adapter.stream(options.clone()).await.unwrap();
        while stream.next().await.is_some() {}

        assert_eq!(capture.uploads.load(Ordering::SeqCst), 2);
        {
            let messages = capture.messages.lock();
            assert_eq!(messages.len(), 2);
            let image = messages[1].0["messages"][0]["content"]
                .as_array()
                .unwrap()
                .iter()
                .find(|block| block["type"] == "image")
                .unwrap();
            assert_eq!(image["source"]["type"], "file");
            assert_eq!(image["source"]["file_id"], "file-2");
            assert!(
                messages[1]
                    .1
                    .get("anthropic-beta")
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .contains("files-api-2025-04-14")
            );
        }

        capture.fail_uploads.store(1, Ordering::SeqCst);
        let fallback = DeepSeekAdapter::try_from_config(DeepSeekAdapterConfig {
            base_url: Some(base.clone()),
            api_key: Some("sk-test".into()),
            file_index_path: Some(index_dir.path().join("fallback-files-v3.json")),
            ..Default::default()
        })
        .unwrap()
        .with_attachments(Some(store_for_fallback));
        let mut stream = fallback.stream(options).await.unwrap();
        while stream.next().await.is_some() {}
        let messages = capture.messages.lock();
        assert_eq!(messages.len(), 3);
        let image = messages[2].0["messages"][0]["content"]
            .as_array()
            .unwrap()
            .iter()
            .find(|block| block["type"] == "image")
            .unwrap();
        assert_eq!(image["source"]["type"], "base64");
        assert!(messages[2].1.get("anthropic-beta").is_none());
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
                            { "id": "deepseek-flash", "name": "DeepSeek-Flash-Remote" },
                            { "id": "remote-account", "name": "Remote Account", "input_modalities": ["image"] }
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
            .apply(
                &ctx,
                json!({
                    "baseUrl": base,
                    "modelOverrides": {
                        "remote-account": {
                            "name": "Account Remote",
                            "contextWindow": 321,
                            "imageTargetBytes": 1024
                        }
                    }
                }),
            )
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
        let account = llm.get_adapter(ACCOUNT_PROVIDER_ID).unwrap();
        let account_models = account.list_models().await.unwrap();
        assert!(
            account_models
                .iter()
                .any(|m| m.id == "remote-account" && m.name == "Account Remote")
        );
        let resolved = account.resolve_model("remote-account").await.unwrap();
        assert_eq!(resolved.name, "Account Remote");
        assert_eq!(resolved.context.unwrap().context_window, 321);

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

    #[tokio::test]
    #[ignore = "requires live DEEPSEEK_API_KEY in environment"]
    async fn live_mid_stream_abort_terminates_cleanly() {
        let key = std::env::var("DEEPSEEK_API_KEY").expect("DEEPSEEK_API_KEY must be set");
        let ctx = Context::root();
        dsh_llm::LlmRuntime::new(ctx.clone());
        super::DeepSeekApiKeyPlugin
            .apply(
                &ctx,
                json!({
                    "apiKey": key,
                    "baseURL": "https://api.deepseek.com",
                }),
            )
            .await
            .unwrap();
        let llm = ctx.get::<LlmRuntime>().unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut stream = llm
            .stream(dsh_llm::GenerateOptions {
                provider: "deepseek-official".into(),
                model: "deepseek-chat".into(),
                reasoning_effort: None,
                messages: vec![dsh_llm::RequestMessage::Input(dsh_llm::RequestUserInput {
                    role: "user".into(),
                    content: vec![dsh_llm::ContentBlock::Text {
                        text: "Count from 1 to 100, one number per line.".into(),
                    }],
                })],
                system: None,
                tools: None,
                tool_history: None,
                temperature: None,
                max_tokens: Some(256),
                stop: None,
                cancel: cancel.clone(),
                session_id: None,
                purpose: None,
            })
            .await
            .unwrap();

        let mut saw_delta = false;
        let mut aborted_cleanly = false;
        while let Some(item) = stream.next().await {
            match item {
                Ok(dsh_llm::StreamChunk::TextDelta { .. }) => {
                    saw_delta = true;
                    cancel.cancel();
                }
                Err(err) if err.code == "ABORTED" => {
                    aborted_cleanly = true;
                    break;
                }
                _ => {}
            }
        }
        assert!(saw_delta, "expected at least one delta before abort");
        assert!(aborted_cleanly || cancel.is_cancelled());
    }
}
