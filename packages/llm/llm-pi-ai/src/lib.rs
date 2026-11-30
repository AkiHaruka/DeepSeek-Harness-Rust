#![forbid(unsafe_code)]
//! Generic multi-protocol LLM adapter (`"llm-pi-ai"`) supporting:
//! - OpenAI Chat Completions (`/chat/completions`)
//! - OpenAI Responses API (`/responses`)
//! - Anthropic Messages API (`/messages`)
//!   aligned with `@deepseek-ai/dsh-llm-pi-ai`.
//!
//! Route defaults come from the installed pi-ai catalog: `provider_data` carries
//! the generated endpoint and environment metadata, and `catalog` materializes a
//! route's models from the catalog entry under the profile's own entries. A
//! route pi-ai has never heard of stays fully describable from configuration.

pub mod catalog;
pub mod compat;
pub mod provider_data;

mod image_policy;
mod replay;

use std::collections::{BTreeMap, HashMap};
use std::pin::Pin;
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use dsh_attachment::AttachmentStore;
use dsh_cordis::{BoxFuture, Context, Disposer, EventOptions, Plugin};
use dsh_credentials::CredentialsService;
use dsh_llm::error::{
    CONTEXT_WINDOW_EXCEEDED_CODE, QUOTA_EXCEEDED_CODE, is_context_window_exceeded_error,
    is_quota_exceeded_error,
};
use dsh_llm::runtime::StreamResult;
use dsh_llm::types::ContentBlockType;
use dsh_llm::{
    ContentBlock, FinishReason, GenerateOptions, LlmAdapter, LlmError, LlmModelContext,
    LlmModelInfo, LlmProviderInfo, LlmResolvedModelInfo, LlmRuntime, Message, MessageSource,
    ReplayEnvelope, RequestMessage, ResolvedRetryPolicy, StreamChunk, SystemPromptUpdate,
    TokenUsage, ToolUpdate,
};
use dsh_util::ToolCallId;
use futures::{Stream, StreamExt};
use parking_lot::RwLock;
use reqwest::Client;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tokio::sync::mpsc;

pub const DEFAULT_STREAM_IDLE_TIMEOUT_MS: u64 = 300_000;
pub const DEFAULT_CONTEXT_WINDOW: u64 = 1_000_000;
pub const DEFAULT_MAX_TOKENS: u32 = 128_000;
pub const DEFAULT_MAX_IMAGE_BYTES: usize = 20 * 1024 * 1024;
/// Modalities assumed for a model neither configuration nor the catalog declares.
pub const DEFAULT_INPUT: &[&str] = &["text"];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ProtocolKind {
    #[serde(
        rename = "openai-completions",
        alias = "openai-chat-completions",
        alias = "open-ai-chat-completions",
        alias = "openai"
    )]
    OpenAiChatCompletions,
    #[serde(rename = "openai-responses", alias = "open-ai-responses")]
    OpenAiResponses,
    #[serde(alias = "anthropic")]
    AnthropicMessages,
}

impl ProtocolKind {
    /// The pi-ai wire-protocol name this kind speaks.
    pub fn api_name(self) -> &'static str {
        match self {
            ProtocolKind::OpenAiChatCompletions => "openai-completions",
            ProtocolKind::OpenAiResponses => "openai-responses",
            ProtocolKind::AnthropicMessages => "anthropic-messages",
        }
    }

    /// The protocol kind a pi-ai wire-protocol name names, when this port speaks it.
    pub fn from_api_name(api: &str) -> Option<Self> {
        match api {
            "openai-completions" => Some(ProtocolKind::OpenAiChatCompletions),
            "openai-responses" => Some(ProtocolKind::OpenAiResponses),
            "anthropic-messages" => Some(ProtocolKind::AnthropicMessages),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PiAiModelProfile {
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub context_window: Option<u64>,
    #[serde(default)]
    pub max_tokens: Option<u32>,
    #[serde(default, rename = "input", alias = "inputModalities")]
    pub input_modalities: Option<Vec<String>>,
    #[serde(default)]
    pub reasoning_efforts: Option<HashMap<String, Option<String>>>,
    #[serde(default)]
    pub compat: Option<compat::PiAiCompatProfile>,
    #[serde(default)]
    pub system_prompt_update: Option<SystemPromptUpdate>,
    #[serde(default)]
    pub tool_update: Option<ToolUpdate>,
    #[serde(default, rename = "inputLimits")]
    pub input_limits: Option<Value>,
}

/// Customization of one installed catalog model, keyed by its id in the
/// route's `modelOverrides` dict.
///
/// The fields are the ones a `models` entry may set, with the id living in the
/// key. Unlike a `models` list, overrides leave the rest of the catalog serving
/// untouched, which is what makes "correct one model, keep the other
/// thirty-seven" a three-line edit.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PiAiModelOverride {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub context_window: Option<u64>,
    #[serde(default)]
    pub max_tokens: Option<u32>,
    #[serde(default, rename = "input", alias = "inputModalities")]
    pub input_modalities: Option<Vec<String>>,
    #[serde(default)]
    pub reasoning_efforts: Option<HashMap<String, Option<String>>>,
    #[serde(default)]
    pub compat: Option<compat::PiAiCompatProfile>,
    #[serde(default)]
    pub system_prompt_update: Option<SystemPromptUpdate>,
    #[serde(default)]
    pub tool_update: Option<ToolUpdate>,
    #[serde(default, rename = "inputLimits")]
    pub input_limits: Option<Value>,
    /// Keys this override does not declare, kept so one carrying its own `id` is refused.
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

impl PiAiModelOverride {
    /// Apply this override over a model entry, field by field.
    pub fn apply(&self, profile: &mut PiAiModelProfile) {
        if let Some(name) = &self.name {
            profile.name = Some(name.clone());
        }
        if let Some(description) = &self.description {
            profile.description = Some(description.clone());
        }
        if let Some(value) = self.context_window {
            profile.context_window = Some(value);
        }
        if let Some(value) = self.max_tokens {
            profile.max_tokens = Some(value);
        }
        if let Some(input) = &self.input_modalities {
            profile.input_modalities = Some(input.clone());
        }
        if let Some(efforts) = &self.reasoning_efforts {
            profile.reasoning_efforts = Some(efforts.clone());
        }
        if let Some(compat) = &self.compat {
            profile.compat = Some(compat.clone());
        }
        if self.system_prompt_update.is_some() {
            profile.system_prompt_update = self.system_prompt_update;
        }
        if self.tool_update.is_some() {
            profile.tool_update = self.tool_update;
        }
        if let Some(limits) = &self.input_limits {
            profile.input_limits = Some(limits.clone());
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PiAiProviderProfile {
    #[serde(default, alias = "api")]
    pub protocol: Option<ProtocolKind>,
    #[serde(default, rename = "baseURL", alias = "baseUrl")]
    pub base_url: Option<String>,
    #[serde(default)]
    pub display_name: Option<String>,
    #[serde(default)]
    pub credential: Option<String>,
    #[serde(default)]
    pub api_key: Option<String>,
    #[serde(default)]
    pub api_key_env: Option<String>,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    #[serde(default)]
    pub models: Vec<PiAiModelProfile>,
    #[serde(default)]
    pub model_overrides: Option<BTreeMap<String, PiAiModelOverride>>,
    #[serde(default)]
    pub compat: Option<compat::PiAiCompatProfile>,
    #[serde(default)]
    pub stream_idle_timeout_ms: Option<u64>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    #[serde(default)]
    pub default_context_window: Option<u64>,
    #[serde(default)]
    pub default_max_tokens: Option<u32>,
    /// Request modalities for a model neither its entry nor the catalog declares.
    /// A fallback like the capacities above, not an override: a catalog model
    /// keeps the modalities the catalog records for it.
    #[serde(default)]
    pub default_input: Option<Vec<String>>,
    #[serde(default)]
    pub max_image_bytes: Option<usize>,
    #[serde(default)]
    pub max_request_image_bytes: Option<usize>,
    #[serde(default)]
    pub max_request_images: Option<usize>,
    #[serde(default)]
    pub image_offload_count_quantum: Option<usize>,
    #[serde(default)]
    pub request_image_budget_count: Option<usize>,
    #[serde(default)]
    pub request_image_pixel_budget: Option<usize>,
    #[serde(default)]
    pub request_image_max_dimension: Option<usize>,
    #[serde(default)]
    pub request_image_max_bytes: Option<usize>,
    #[serde(default)]
    pub retry_policy: Option<ResolvedRetryPolicy>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PiAiConfig {
    #[serde(default)]
    pub providers: HashMap<String, PiAiProviderProfile>,
}

#[derive(Debug, Clone)]
pub struct PiAiRequestHeadersInput {
    pub provider: String,
    pub model: String,
    pub protocol: ProtocolKind,
    pub headers: BTreeMap<String, String>,
}

struct PiAiRouteAdapter {
    ctx: Context,
    provider_id: String,
    profile: PiAiProviderProfile,
    client: Client,
    /// This route's materialized catalog: the catalog entry under the profile's own.
    models: Vec<catalog::ResolvedCatalogModel>,
}

/// The output cap a request carries: the caller's own value, then the cap the
/// deployment configured for this model.
///
/// A catalog capability never lands here — materializing one would start
/// capping every request at a number nobody picked.
fn resolve_request_max_tokens(
    requested: Option<u32>,
    model: Option<&catalog::ResolvedCatalogModel>,
) -> Option<u32> {
    requested.or_else(|| model.and_then(|model| model.configured_max_tokens))
}

fn insert_optional_max_tokens(body: &mut Value, field: &str, max_tokens: Option<u32>) {
    if let Some(max_tokens) = max_tokens {
        body[field] = json!(max_tokens);
    }
}

fn openai_completions_max_tokens_field(
    model: Option<&catalog::ResolvedCatalogModel>,
) -> &'static str {
    match model
        .and_then(|model| model.compat.as_ref())
        .and_then(|compat| compat.get("maxTokensField"))
        .and_then(|value| value.as_str().map(str::to_owned))
        .as_deref()
    {
        Some("max_tokens") => "max_tokens",
        _ => "max_completion_tokens",
    }
}

fn map_openai_finish_reason(reason: Option<&str>) -> Result<FinishReason, LlmError> {
    match reason {
        None | Some("stop") | Some("end") => Ok(FinishReason::Stop),
        Some("length") => Ok(FinishReason::MaxTokens),
        Some("tool_calls") | Some("function_call") => Ok(FinishReason::ToolCalls),
        Some("content_filter") => Err(LlmError::new(
            "Provider finish_reason: content_filter",
            "TRANSPORT",
        )),
        Some("network_error") => Err(LlmError::new(
            "Provider finish_reason: network_error",
            "TRANSPORT",
        )),
        Some(other) => Err(LlmError::new(
            format!("Provider finish_reason: {other}"),
            "TRANSPORT",
        )),
    }
}

fn resolve_reasoning_effort<'a>(
    model: Option<&'a catalog::ResolvedCatalogModel>,
    effort: &'a str,
) -> Option<&'a str> {
    match model.and_then(|model| model.reasoning_efforts.as_ref()) {
        Some(efforts) => efforts.get(effort).and_then(Option::as_deref),
        None if effort != "off" => Some(effort),
        None => None,
    }
}

fn builtin_route_defaults(provider_id: &str) -> Option<(ProtocolKind, &'static str)> {
    match provider_id.trim().to_ascii_lowercase().as_str() {
        "openrouter" => Some((
            ProtocolKind::OpenAiChatCompletions,
            "https://openrouter.ai/api/v1",
        )),
        "openai" => Some((
            ProtocolKind::OpenAiChatCompletions,
            "https://api.openai.com/v1",
        )),
        "anthropic" => Some((ProtocolKind::AnthropicMessages, "https://api.anthropic.com")),
        "deepseek" => Some((
            ProtocolKind::AnthropicMessages,
            "https://api.deepseek.com/anthropic",
        )),
        _ => None,
    }
}

impl PiAiRouteAdapter {
    /// Register one configured route, materializing its catalog first.
    ///
    /// Write-path validation is strict, exactly as the upstream settings path
    /// is: a route that cannot serve a request is refused here rather than at
    /// the first stream call, naming the settings key at fault.
    fn new(
        ctx: Context,
        provider_id: String,
        profile: PiAiProviderProfile,
        client: Client,
    ) -> Result<Self, catalog::PiAiCatalogError> {
        let default_input = profile.default_input.clone().unwrap_or_else(|| {
            DEFAULT_INPUT
                .iter()
                .map(|modality| (*modality).to_string())
                .collect()
        });
        // Nothing sits below the route value, so an empty list states no answer
        // anything could take, and is refused where it is written.
        if default_input.is_empty() {
            return Err(catalog::PiAiCatalogError::new(format!(
                "llm-pi-ai: provider \"{provider_id}\" defaultInput must name at least one modality"
            )));
        }
        let builtin = builtin_route_defaults(&provider_id);
        let fallback_base_url = builtin.map(|(_, url)| url).or_else(|| {
            provider_data::provider_data(&provider_id).and_then(|data| data.default_base_url)
        });
        let request = catalog::RouteCatalogRequest {
            provider: &provider_id,
            protocol: profile.protocol,
            base_url: profile.base_url.as_deref(),
            models: (!profile.models.is_empty()).then_some(profile.models.as_slice()),
            model_overrides: profile.model_overrides.as_ref(),
            compat: profile.compat.as_ref(),
            default_input: &default_input,
            default_context_window: profile
                .default_context_window
                .unwrap_or(DEFAULT_CONTEXT_WINDOW),
            default_max_tokens: profile.default_max_tokens.unwrap_or(DEFAULT_MAX_TOKENS),
            fallback_base_url,
        };
        let resolved = catalog::resolve_route_models(&request, catalog::CatalogValidation::Strict)?;
        Ok(Self {
            ctx,
            provider_id,
            profile,
            client,
            models: resolved.models,
        })
    }

    /// The materialized catalog entry for one model id of this route.
    fn model(&self, model_id: &str) -> Option<&catalog::ResolvedCatalogModel> {
        self.models.iter().find(|model| model.id == model_id)
    }

    /// The wire protocol this route's requests are built for.
    ///
    /// One protocol per route: the port speaks three of them and dispatches per
    /// route, while pi-ai dispatches per model. A catalog model whose own api
    /// differs still resolves for metadata, and streams correctly once the route
    /// names the protocol its endpoint actually speaks.
    fn resolved_protocol(&self) -> ProtocolKind {
        self.profile
            .protocol
            .or_else(|| builtin_route_defaults(&self.provider_id).map(|(p, _)| p))
            .unwrap_or(ProtocolKind::OpenAiChatCompletions)
    }

    fn protocol_for_model(
        &self,
        model: Option<&catalog::ResolvedCatalogModel>,
    ) -> Option<ProtocolKind> {
        model
            .and_then(|model| ProtocolKind::from_api_name(&model.api))
            .or_else(|| model.is_none().then(|| self.resolved_protocol()))
    }

    fn require_model_protocol(
        &self,
        model: Option<&catalog::ResolvedCatalogModel>,
    ) -> Result<ProtocolKind, LlmError> {
        self.protocol_for_model(model).ok_or_else(|| {
            let api = model.map(|model| model.api.as_str()).unwrap_or("unknown");
            LlmError::new(
                format!("llm-pi-ai does not support model api \"{api}\"; supported apis are openai-completions, openai-responses, anthropic-messages"),
                "UNSUPPORTED_PROTOCOL",
            )
        })
    }

    /// The endpoint this route's requests go to.
    ///
    /// The configured route value wins, then the port's built-in route default,
    /// then the materialized model's own catalog endpoint, then the catalog
    /// provider's, then the generated provider metadata — the same chain the
    /// upstream resolver walks, with the port's built-in defaults kept where
    /// they already answered.
    fn resolved_base_url(
        &self,
        model: Option<&catalog::ResolvedCatalogModel>,
    ) -> Result<String, LlmError> {
        if let Some(ref b) = self.profile.base_url
            && !b.trim().is_empty()
        {
            return Ok(b.trim().to_string());
        }
        if let Some((_, b)) = builtin_route_defaults(&self.provider_id) {
            return Ok(b.to_string());
        }
        if let Some(model) = model
            && !model.base_url.trim().is_empty()
        {
            return Ok(model.base_url.clone());
        }
        if let Some(base) = catalog::catalog_provider(&self.provider_id)
            .and_then(|provider| provider.base_url.clone())
            && !base.trim().is_empty()
        {
            return Ok(base);
        }
        if let Some(base) =
            provider_data::provider_data(&self.provider_id).and_then(|data| data.default_base_url)
        {
            return Ok(base.to_string());
        }
        Err(LlmError::new(
            format!(
                "pi-ai provider {:?}: missing baseURL for custom route",
                self.provider_id
            ),
            "CONFIGURATION_ERROR",
        ))
    }

    fn resolve_api_key(&self) -> Result<Option<String>, LlmError> {
        if let Some(ref k) = self.profile.api_key
            && !k.trim().is_empty()
        {
            return Ok(Some(k.trim().to_string()));
        }
        let creds = self.ctx.get::<CredentialsService>();
        if let Some(ref r) = self.profile.credential {
            if let Some(ref c) = creds
                && let Some(res) = c.resolve(r)
                && !res.value.trim().is_empty()
            {
                return Ok(Some(res.value.trim().to_string()));
            }
            if let Ok(v) = std::env::var(r)
                && !v.trim().is_empty()
            {
                return Ok(Some(v.trim().to_string()));
            }
            return Err(LlmError::new(
                format!(
                    "pi-ai provider {:?}: missing required credential {r:?}",
                    self.provider_id
                ),
                "MISSING_CREDENTIAL",
            ));
        }
        if let Some(ref env_name) = self.profile.api_key_env {
            if let Some(ref c) = creds
                && let Some(res) = c.resolve(env_name)
                && !res.value.trim().is_empty()
            {
                return Ok(Some(res.value.trim().to_string()));
            }
            if let Ok(v) = std::env::var(env_name)
                && !v.trim().is_empty()
            {
                return Ok(Some(v.trim().to_string()));
            }
            return Err(LlmError::new(
                format!(
                    "pi-ai provider {:?}: missing credential {env_name:?}",
                    self.provider_id
                ),
                "MISSING_CREDENTIAL",
            ));
        }
        Ok(None)
    }

    async fn prepare_headers(
        &self,
        model: &str,
        api_key: Option<&str>,
    ) -> Result<HeaderMap, LlmError> {
        let protocol = self.require_model_protocol(self.model(model))?;
        let mut raw = BTreeMap::new();
        for (k, v) in &self.profile.headers {
            raw.insert(k.to_lowercase(), v.clone());
        }
        if let Some(key) = api_key {
            match protocol {
                ProtocolKind::AnthropicMessages => {
                    raw.entry("x-api-key".into())
                        .or_insert_with(|| key.to_string());
                }
                ProtocolKind::OpenAiChatCompletions | ProtocolKind::OpenAiResponses => {
                    raw.entry("authorization".into())
                        .or_insert_with(|| format!("Bearer {key}"));
                }
            }
        }
        let wf = self
            .ctx
            .waterfall(
                "llm-pi-ai/request-headers",
                PiAiRequestHeadersInput {
                    provider: self.provider_id.clone(),
                    model: model.to_string(),
                    protocol,
                    headers: raw,
                },
                |inp| Box::pin(async move { inp }),
            )
            .await;

        let mut hdrs = HeaderMap::new();
        for (k, v) in wf.headers {
            if let (Ok(hn), Ok(hv)) = (
                HeaderName::from_bytes(k.as_bytes()),
                HeaderValue::from_str(&v),
            ) {
                hdrs.insert(hn, hv);
            }
        }
        hdrs.insert(
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/json"),
        );
        hdrs.insert(
            HeaderName::from_static("accept"),
            HeaderValue::from_static("text/event-stream"),
        );
        if protocol == ProtocolKind::AnthropicMessages {
            hdrs.entry("anthropic-version")
                .or_insert(HeaderValue::from_static("2023-06-01"));
        }
        Ok(hdrs)
    }

    fn endpoint_url(
        &self,
        model: Option<&catalog::ResolvedCatalogModel>,
    ) -> Result<String, LlmError> {
        let resolved_base = self.resolved_base_url(model)?;
        let base = resolved_base.trim_end_matches('/');
        let endpoint = match self.require_model_protocol(model)? {
            ProtocolKind::OpenAiChatCompletions => {
                if base.ends_with("/chat/completions") {
                    base.to_string()
                } else {
                    format!("{base}/chat/completions")
                }
            }
            ProtocolKind::OpenAiResponses => {
                if base.ends_with("/responses") {
                    base.to_string()
                } else {
                    format!("{base}/responses")
                }
            }
            ProtocolKind::AnthropicMessages => {
                if base.ends_with("/messages") {
                    base.to_string()
                } else if base.ends_with("/v1") {
                    format!("{base}/messages")
                } else {
                    format!("{base}/v1/messages")
                }
            }
        };
        Ok(endpoint)
    }

    fn inline_image_base64(
        &self,
        att: &Value,
        budget: &mut image_policy::ImageRequestBudget,
    ) -> Option<(String, String)> {
        let store = self.ctx.get::<AttachmentStore>()?;
        let raw_id = att
            .get("attachmentId")
            .or_else(|| att.get("id"))
            .and_then(|v| v.as_str())?;
        let att_id = raw_id.strip_prefix("sha256:").unwrap_or(raw_id);
        let media_type = att
            .get("mediaType")
            .and_then(|v| v.as_str())
            .unwrap_or("image/png")
            .to_string();
        let bytes = store.read_blob(att_id).ok()?;
        let raw_bytes = bytes.len();
        let b64 = STANDARD.encode(bytes);
        let width = att.get("width").and_then(Value::as_u64).unwrap_or(0) as usize;
        let height = att.get("height").and_then(Value::as_u64).unwrap_or(0) as usize;
        if !budget.retain(width, height, raw_bytes, b64.len()) {
            tracing::debug!(
                offload_images = budget.offload_images(),
                "pi-ai image request budget exceeded"
            );
            return None;
        }
        Some((media_type, b64))
    }

    fn preflight_request_images(
        &self,
        messages: &[RequestMessage],
        policy: &image_policy::ImagePolicy,
    ) -> Result<(), LlmError> {
        let mut lengths = Vec::new();
        let mut encoded_by_id: HashMap<String, usize> = HashMap::new();
        let store = self.ctx.get::<AttachmentStore>();

        for message in messages {
            for block in message.content() {
                let ContentBlock::Image {
                    attachment,
                    offloaded,
                } = block
                else {
                    continue;
                };
                if *offloaded == Some(true) {
                    continue;
                }
                let Some(raw_id) = attachment
                    .get("attachmentId")
                    .or_else(|| attachment.get("id"))
                    .and_then(Value::as_str)
                else {
                    continue;
                };
                let att_id = raw_id.strip_prefix("sha256:").unwrap_or(raw_id);
                let b64_len = if let Some(&cached) = encoded_by_id.get(att_id) {
                    cached
                } else if let Some(ref store) = store
                    && let Ok(bytes) = store.read_blob(att_id)
                {
                    let len = bytes.len().div_ceil(3) * 4;
                    encoded_by_id.insert(att_id.to_string(), len);
                    len
                } else {
                    0
                };
                lengths.push(b64_len);
            }
        }

        let offload = image_policy::offloaded_image_prefix_count(
            &lengths,
            policy.max_request_images,
            policy.max_request_image_bytes,
            policy.image_offload_count_quantum,
        );
        if offload > 0 {
            return Err(image_policy::image_offload_required_error(offload));
        }
        Ok(())
    }

    fn validate_replay(&self, assistant: &dsh_llm::AssistantMessage) -> Option<Vec<Value>> {
        let MessageSource::Model(source) = &assistant.source else {
            return None;
        };
        let raw = source.replay_state.as_ref()?;
        let result = serde_json::from_value::<ReplayEnvelope>(raw.clone())
            .map_err(|error| {
                LlmError::new(
                    format!("invalid pi-ai replay state: expected a replay envelope ({error})"),
                    replay::INVALID_REPLAY_STATE_CODE,
                )
            })
            .and_then(|envelope| {
                replay::validate_for_message(
                    &envelope,
                    &source.provider,
                    &source.model,
                    &assistant.content,
                )
            });
        match result {
            Ok(blocks) => Some(blocks),
            Err(error) => {
                tracing::warn!(provider = %source.provider, model = %source.model, reason = %error, "pi-ai replay state is unavailable; using durable assistant content");
                None
            }
        }
    }

    fn build_request_body(&self, opts: &GenerateOptions) -> Result<Value, LlmError> {
        let model = self.model(&opts.model);
        let protocol = self.require_model_protocol(model)?;
        let max_tokens = resolve_request_max_tokens(opts.max_tokens, model);
        let reasoning_effort = opts
            .reasoning_effort
            .as_ref()
            .map(|effort| effort.as_str())
            .and_then(|effort| resolve_reasoning_effort(model, effort));
        let policy = image_policy::ImagePolicy {
            max_request_image_bytes: self
                .profile
                .max_request_image_bytes
                .unwrap_or(image_policy::DEFAULT_MAX_REQUEST_IMAGE_BYTES),
            max_request_images: self
                .profile
                .max_request_images
                .unwrap_or(image_policy::DEFAULT_MAX_REQUEST_IMAGES),
            image_offload_count_quantum: self
                .profile
                .image_offload_count_quantum
                .unwrap_or(image_policy::DEFAULT_IMAGE_OFFLOAD_COUNT_QUANTUM),
            request_image_budget_count: self
                .profile
                .request_image_budget_count
                .unwrap_or(image_policy::DEFAULT_REQUEST_IMAGE_BUDGET_COUNT),
            request_image_pixel_budget: self
                .profile
                .request_image_pixel_budget
                .unwrap_or(image_policy::DEFAULT_REQUEST_IMAGE_PIXEL_BUDGET),
            request_image_max_dimension: self.profile.request_image_max_dimension,
            catalog_max_width: None,
            catalog_max_height: None,
            request_image_max_bytes: self.profile.request_image_max_bytes,
        }
        .with_model_limits(model.and_then(|model| model.input_limits.as_ref()));
        let catalog_max_bytes = model
            .and_then(|model| model.input_limits.as_ref())
            .and_then(|limits| limits.get("images"))
            .and_then(|images| images.get("resize"))
            .and_then(|resize| resize.get("maxBytes"))
            .and_then(Value::as_u64)
            .and_then(|value| usize::try_from(value).ok());
        let mut image_budget = image_policy::ImageRequestBudget::new(policy, catalog_max_bytes);
        self.preflight_request_images(&opts.messages, &policy)?;

        match protocol {
            ProtocolKind::OpenAiChatCompletions => {
                let mut msgs = Vec::new();
                if let Some(ref sys) = opts.system
                    && !sys.trim().is_empty()
                {
                    msgs.push(json!({ "role": "system", "content": sys }));
                }
                for rm in &opts.messages {
                    msgs.extend(self.serialize_openai_chat_message(rm, &mut image_budget));
                }
                let mut body = json!({
                    "model": opts.model,
                    "messages": msgs,
                    "stream": true,
                    "stream_options": { "include_usage": true },
                });
                insert_optional_max_tokens(
                    &mut body,
                    openai_completions_max_tokens_field(model),
                    max_tokens,
                );
                if let Some(t) = opts.temperature {
                    body["temperature"] = json!(t);
                }
                if let Some(ref stop) = opts.stop {
                    body["stop"] = json!(stop);
                }
                if let Some(effort) = reasoning_effort {
                    body["reasoning_effort"] = json!(effort);
                }
                if let Some(ref tools) = opts.tools
                    && !tools.is_empty()
                {
                    body["tools"] = Value::Array(
                        tools
                            .iter()
                            .map(|t| {
                                json!({
                                    "type": "function",
                                    "function": {
                                        "name": t.name,
                                        "description": t.description,
                                        "parameters": t.parameters,
                                    }
                                })
                            })
                            .collect(),
                    );
                }
                Ok(body)
            }
            ProtocolKind::OpenAiResponses => {
                let mut input_items = Vec::new();
                for rm in &opts.messages {
                    input_items
                        .extend(self.serialize_openai_responses_items(rm, &mut image_budget));
                }
                let mut body = json!({
                    "model": opts.model,
                    "input": input_items,
                    "stream": true,
                });
                insert_optional_max_tokens(&mut body, "max_output_tokens", max_tokens);
                if let Some(ref sys) = opts.system
                    && !sys.trim().is_empty()
                {
                    body["instructions"] = json!(sys);
                }
                if let Some(t) = opts.temperature {
                    body["temperature"] = json!(t);
                }
                if let Some(effort) = reasoning_effort {
                    body["reasoning"] = json!({ "effort": effort });
                }
                if let Some(ref tools) = opts.tools
                    && !tools.is_empty()
                {
                    body["tools"] = Value::Array(
                        tools
                            .iter()
                            .map(|t| {
                                json!({
                                    "type": "function",
                                    "name": t.name,
                                    "description": t.description,
                                    "parameters": t.parameters,
                                })
                            })
                            .collect(),
                    );
                }
                Ok(body)
            }
            ProtocolKind::AnthropicMessages => {
                let mut msgs = Vec::new();
                for rm in &opts.messages {
                    msgs.extend(self.serialize_anthropic_messages(rm, &mut image_budget));
                }
                let mut body = json!({
                    "model": opts.model,
                    "messages": msgs,
                    "stream": true,
                });
                insert_optional_max_tokens(&mut body, "max_tokens", max_tokens);
                if let Some(ref sys) = opts.system
                    && !sys.trim().is_empty()
                {
                    body["system"] = json!(sys);
                }
                if let Some(t) = opts.temperature {
                    body["temperature"] = json!(t);
                }
                if let Some(ref stop) = opts.stop {
                    body["stop_sequences"] = json!(stop);
                }
                if let Some(ref tools) = opts.tools
                    && !tools.is_empty()
                {
                    body["tools"] = Value::Array(
                        tools
                            .iter()
                            .map(|t| {
                                json!({
                                    "name": t.name,
                                    "description": t.description,
                                    "input_schema": t.parameters,
                                })
                            })
                            .collect(),
                    );
                }
                Ok(body)
            }
        }
    }

    fn serialize_openai_chat_message(
        &self,
        rm: &RequestMessage,
        img_budget: &mut image_policy::ImageRequestBudget,
    ) -> Vec<Value> {
        match rm {
            RequestMessage::Durable(Message::System(s)) => {
                vec![json!({ "role": "system", "content": extract_text(&s.content) })]
            }
            RequestMessage::Durable(Message::Developer(d)) => {
                vec![json!({ "role": "developer", "content": extract_text(&d.content) })]
            }
            RequestMessage::Durable(Message::Tool(tr)) => {
                vec![json!({
                    "role": "tool",
                    "tool_call_id": tr.tool_call_id.as_str(),
                    "content": extract_text(&tr.content),
                })]
            }
            RequestMessage::Durable(Message::Assistant(a)) => {
                let replay_blocks = self.validate_replay(a);
                let mut text = String::new();
                let mut reasoning = String::new();
                let mut tool_calls = Vec::new();
                for (idx, b) in a.content.iter().enumerate() {
                    match b {
                        ContentBlock::Text { text: t } => text.push_str(t),
                        ContentBlock::Reasoning { text: r } => reasoning.push_str(r),
                        ContentBlock::ToolCall {
                            id,
                            name,
                            arguments,
                        } => {
                            let mut tc = json!({
                                "id": id.as_str(),
                                "type": "function",
                                "function": { "name": name, "arguments": arguments },
                            });
                            if let Some(sig) = replay_blocks
                                .as_ref()
                                .and_then(|rb| rb.get(idx))
                                .and_then(|entry| entry.get("thoughtSignature"))
                                .and_then(Value::as_str)
                            {
                                tc["extra_content"] = json!({
                                    "google": { "thought_signature": sig }
                                });
                            }
                            tool_calls.push(tc);
                        }
                        _ => {}
                    }
                }
                let mut obj = Map::new();
                obj.insert("role".into(), json!("assistant"));
                if text.is_empty() && !tool_calls.is_empty() {
                    obj.insert("content".into(), Value::Null);
                } else {
                    obj.insert("content".into(), json!(text));
                }
                if !reasoning.is_empty() {
                    obj.insert("reasoning_content".into(), json!(reasoning));
                }
                if !tool_calls.is_empty() {
                    obj.insert("tool_calls".into(), Value::Array(tool_calls));
                }
                vec![Value::Object(obj)]
            }
            RequestMessage::Durable(Message::User(u)) => {
                vec![json!({
                    "role": "user",
                    "content": self.openai_user_parts(&u.content, img_budget),
                })]
            }
            RequestMessage::Input(i) => {
                vec![json!({
                    "role": i.role,
                    "content": self.openai_user_parts(&i.content, img_budget),
                })]
            }
        }
    }

    fn openai_user_parts(
        &self,
        content: &[ContentBlock],
        img_budget: &mut image_policy::ImageRequestBudget,
    ) -> Value {
        let mut parts = Vec::new();
        for b in content {
            match b {
                ContentBlock::Text { text } => {
                    parts.push(json!({ "type": "text", "text": text }));
                }
                ContentBlock::Image {
                    attachment,
                    offloaded,
                } => {
                    if *offloaded == Some(true) {
                        parts.push(json!({
                            "type": "text",
                            "text": image_policy::offloaded_image_text(attachment),
                        }));
                    } else if let Some((mime, b64)) =
                        self.inline_image_base64(attachment, img_budget)
                    {
                        parts.push(json!({
                            "type": "image_url",
                            "image_url": { "url": format!("data:{mime};base64,{b64}") }
                        }));
                    }
                }
                _ => {}
            }
        }
        if parts.len() == 1 && parts[0].get("type").and_then(|v| v.as_str()) == Some("text") {
            return parts[0].get("text").cloned().unwrap_or(json!(""));
        }
        Value::Array(parts)
    }

    fn serialize_openai_responses_items(
        &self,
        rm: &RequestMessage,
        img_budget: &mut image_policy::ImageRequestBudget,
    ) -> Vec<Value> {
        match rm {
            RequestMessage::Durable(Message::Tool(tr)) => {
                vec![json!({
                    "type": "function_call_output",
                    "call_id": tr.tool_call_id.as_str(),
                    "output": extract_text(&tr.content),
                })]
            }
            RequestMessage::Durable(Message::Assistant(a)) => {
                let replay_blocks = self.validate_replay(a);
                let mut items = Vec::new();
                let mut text = String::new();
                let mut text_signature: Option<String> = None;
                for (idx, b) in a.content.iter().enumerate() {
                    match b {
                        ContentBlock::Text { text: t } => {
                            text.push_str(t);
                            if text_signature.is_none()
                                && let Some(sig) = replay_blocks
                                    .as_ref()
                                    .and_then(|rb| rb.get(idx))
                                    .and_then(|entry| entry.get("textSignature"))
                                    .and_then(Value::as_str)
                                    .filter(|s| !s.is_empty())
                            {
                                text_signature = Some(sig.to_string());
                            }
                        }
                        ContentBlock::ToolCall {
                            id,
                            name,
                            arguments,
                        } => items.push(json!({
                            "type": "function_call",
                            "call_id": id.as_str(),
                            "name": name,
                            "arguments": arguments,
                        })),
                        _ => {}
                    }
                }
                if !text.is_empty() {
                    let mut msg = json!({
                        "type": "message",
                        "role": "assistant",
                        "content": [{ "type": "output_text", "text": text }],
                    });
                    if let Some(sig) = text_signature {
                        msg["id"] = json!(sig);
                    }
                    items.insert(0, msg);
                }
                items
            }
            other => {
                let role = other.role();
                let mut parts = Vec::new();
                for b in other.content() {
                    if let ContentBlock::Text { text } = b {
                        parts.push(json!({ "type": "input_text", "text": text }));
                    } else if let ContentBlock::Image {
                        attachment,
                        offloaded,
                    } = b
                    {
                        if *offloaded == Some(true) {
                            parts.push(json!({
                                "type": "input_text",
                                "text": image_policy::offloaded_image_text(attachment),
                            }));
                        } else if let Some((mime, b64)) =
                            self.inline_image_base64(attachment, img_budget)
                        {
                            parts.push(json!({
                                "type": "input_image",
                                "image_url": format!("data:{mime};base64,{b64}")
                            }));
                        }
                    }
                }
                vec![json!({ "type": "message", "role": role, "content": parts })]
            }
        }
    }

    fn serialize_anthropic_messages(
        &self,
        rm: &RequestMessage,
        img_budget: &mut image_policy::ImageRequestBudget,
    ) -> Vec<Value> {
        match rm {
            RequestMessage::Durable(Message::System(_)) => Vec::new(),
            RequestMessage::Durable(Message::Developer(d)) => vec![json!({
                "role": "user",
                "content": [{ "type": "text", "text": extract_text(&d.content) }],
            })],
            RequestMessage::Durable(Message::Tool(tr)) => vec![json!({
                "role": "user",
                "content": [{
                    "type": "tool_result",
                    "tool_use_id": tr.tool_call_id.as_str(),
                    "content": extract_text(&tr.content),
                    "is_error": tr.is_error.unwrap_or(false),
                }],
            })],
            RequestMessage::Durable(Message::Assistant(a)) => {
                let replay_blocks = self.validate_replay(a);
                let mut blocks = Vec::new();
                for (idx, b) in a.content.iter().enumerate() {
                    match b {
                        ContentBlock::Reasoning { text: r } => {
                            if let Some(entry) = replay_blocks.as_ref().and_then(|rb| rb.get(idx))
                                && let Some(sig) =
                                    entry.get("thinkingSignature").and_then(Value::as_str)
                            {
                                if entry.get("redacted").and_then(Value::as_bool) == Some(true) {
                                    blocks.push(json!({
                                        "type": "redacted_thinking",
                                        "data": sig,
                                    }));
                                } else {
                                    blocks.push(json!({
                                        "type": "thinking",
                                        "thinking": r,
                                        "signature": sig,
                                    }));
                                }
                            }
                        }
                        ContentBlock::Text { text } if !text.is_empty() => {
                            blocks.push(json!({ "type": "text", "text": text }));
                        }
                        ContentBlock::ToolCall {
                            id,
                            name,
                            arguments,
                        } => {
                            let input: Value = serde_json::from_str(arguments).unwrap_or(json!({}));
                            blocks.push(json!({
                                "type": "tool_use",
                                "id": id.as_str(),
                                "name": name,
                                "input": input,
                            }));
                        }
                        _ => {}
                    }
                }
                if blocks.is_empty() {
                    blocks.push(json!({ "type": "text", "text": "" }));
                }
                vec![json!({ "role": "assistant", "content": blocks })]
            }
            other => {
                let mut blocks = Vec::new();
                for b in other.content() {
                    if let ContentBlock::Text { text } = b {
                        blocks.push(json!({ "type": "text", "text": text }));
                    } else if let ContentBlock::Image {
                        attachment,
                        offloaded,
                    } = b
                    {
                        if *offloaded == Some(true) {
                            blocks.push(json!({
                                "type": "text",
                                "text": image_policy::offloaded_image_text(attachment),
                            }));
                        } else if let Some((mime, b64)) =
                            self.inline_image_base64(attachment, img_budget)
                        {
                            blocks.push(json!({
                                "type": "image",
                                "source": { "type": "base64", "media_type": mime, "data": b64 },
                            }));
                        }
                    }
                }
                vec![json!({ "role": "user", "content": blocks })]
            }
        }
    }
}

fn extract_text(blocks: &[ContentBlock]) -> String {
    blocks
        .iter()
        .filter_map(|b| match b {
            ContentBlock::Text { text } => Some(text.clone()),
            ContentBlock::Image {
                attachment,
                offloaded: Some(true),
            } => Some(image_policy::offloaded_image_text(attachment)),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

impl LlmAdapter for PiAiRouteAdapter {
    fn info(&self) -> LlmProviderInfo {
        LlmProviderInfo {
            id: self.provider_id.clone(),
            name: self
                .profile
                .display_name
                .clone()
                .unwrap_or_else(|| self.provider_id.clone()),
        }
    }

    fn retry_policy(&self) -> Option<ResolvedRetryPolicy> {
        Some(self.profile.retry_policy.clone().unwrap_or_default())
    }

    fn list_models<'a>(&'a self) -> BoxFuture<'a, Result<Vec<LlmModelInfo>, LlmError>> {
        Box::pin(async move {
            let _ = self.resolve_api_key()?;
            Ok(self
                .models
                .iter()
                .map(|model| LlmModelInfo {
                    provider: self.provider_id.clone(),
                    id: model.id.clone(),
                    name: model.name.clone(),
                    description: model.description.clone(),
                    input_modalities: Some(model.input.clone()),
                })
                .collect())
        })
    }

    fn resolve_model<'a>(
        &'a self,
        model: &'a str,
    ) -> BoxFuture<'a, Result<LlmResolvedModelInfo, LlmError>> {
        let model_id = model.to_string();
        Box::pin(async move {
            let found = self.model(&model_id);
            Ok(LlmResolvedModelInfo {
                provider: self.provider_id.clone(),
                id: model_id.clone(),
                name: found
                    .map(|model| model.name.clone())
                    .unwrap_or_else(|| model_id.clone()),
                context: Some(LlmModelContext {
                    context_window: found
                        .map(|model| model.context_window)
                        .or(self.profile.default_context_window)
                        .unwrap_or(DEFAULT_CONTEXT_WINDOW),
                }),
                // Only a cap the deployment configured is a request default; the
                // catalog's maxTokens sizes the model and stops there.
                default_max_tokens: found.and_then(|model| model.configured_max_tokens),
                system_prompt_update: found.and_then(|model| model.system_prompt_update),
                tool_update: found.and_then(|model| model.tool_update),
                input_modalities: found.map(|model| model.input.clone()),
            })
        })
    }

    fn stream<'a>(&'a self, options: GenerateOptions) -> BoxFuture<'a, StreamResult> {
        Box::pin(async move {
            if options.stop.is_some() {
                return Err(LlmError::new(
                    "llm-pi-ai does not support GenerateOptions.stop",
                    "UNSUPPORTED_OPTION",
                ));
            }
            let has_image = options.messages.iter().any(|message| {
                message
                    .content()
                    .iter()
                    .any(|block| matches!(block, ContentBlock::Image { .. }))
            });
            let model = self.model(&options.model);
            let protocol = self.require_model_protocol(model)?;
            let input_modalities = model.map(|model| model.input.as_slice());
            image_policy::validate_capability(
                has_image,
                input_modalities,
                self.ctx.get::<AttachmentStore>().is_some(),
            )?;
            let api_key = self.resolve_api_key()?;
            let headers = self
                .prepare_headers(&options.model, api_key.as_deref())
                .await?;
            let url = self.endpoint_url(model)?;
            let body = self.build_request_body(&options)?;
            let cancel = options.cancel.clone();
            let idle_ms = self
                .profile
                .stream_idle_timeout_ms
                .unwrap_or(DEFAULT_STREAM_IDLE_TIMEOUT_MS);

            let req = self.client.post(&url).headers(headers).json(&body);
            let resp = tokio::select! {
                _ = cancel.cancelled() => {
                    return Err(LlmError::new("pi-ai request aborted", "ABORTED"));
                }
                res = req.send() => {
                    res.map_err(|e| LlmError::new(format!("pi-ai HTTP failed: {e}"), "TRANSPORT"))?
                }
            };

            let status = resp.status();
            if !status.is_success() {
                let code = status.as_u16();
                let txt = resp.text().await.unwrap_or_default();
                let err_code = if is_quota_exceeded_error(&txt) {
                    QUOTA_EXCEEDED_CODE
                } else if is_context_window_exceeded_error(&txt) {
                    CONTEXT_WINDOW_EXCEEDED_CODE
                } else {
                    match code {
                        401 | 403 => "AUTH",
                        429 => "RATE_LIMIT",
                        400 | 413 => "INVALID_REQUEST",
                        500..=599 => "SERVER",
                        _ => "PROVIDER_ERROR",
                    }
                };
                return Err(LlmError {
                    code: err_code.to_string(),
                    message: format!("pi-ai HTTP {code}: {txt}"),
                    status: Some(code),
                    provider_retry_after_ms: None,
                    request_id: None,
                    offload_images: None,
                });
            }

            let byte_stream = resp.bytes_stream().map(|r| {
                r.map_err(|e| LlmError::new(format!("pi-ai stream read error: {e}"), "TRANSPORT"))
            });
            Ok(spawn_sse_translator(
                protocol,
                self.provider_id.clone(),
                options.model.clone(),
                byte_stream,
                cancel,
                idle_ms,
            ))
        })
    }
}

fn spawn_sse_translator<S>(
    protocol: ProtocolKind,
    provider: String,
    requested_model: String,
    mut byte_stream: S,
    cancel: tokio_util::sync::CancellationToken,
    idle_ms: u64,
) -> Pin<Box<dyn Stream<Item = Result<StreamChunk, LlmError>> + Send>>
where
    S: Stream<Item = Result<bytes::Bytes, LlmError>> + Unpin + Send + 'static,
{
    let (tx, rx) = mpsc::unbounded_channel::<Result<StreamChunk, LlmError>>();
    tokio::spawn(async move {
        let mut buf: Vec<u8> = Vec::new();
        let mut text_started = false;
        let mut reasoning_started = false;
        let mut tool_calls: HashMap<usize, (String, String, String)> = HashMap::new();
        let mut next_block_idx = 0usize;
        let mut text_block_idx = 0usize;
        let mut reasoning_block_idx = 0usize;
        let mut finish_reason: Option<FinishReason> = None;
        let mut response_id: Option<String> = None;
        let mut response_model: Option<String> = None;
        let mut replay_blocks = BTreeMap::new();
        let mut saw_terminal_event = false;

        'stream: loop {
            let chunk_res = tokio::select! {
                _ = cancel.cancelled() => {
                    let _ = tx.send(Err(LlmError::new("pi-ai stream aborted", "ABORTED")));
                    return;
                }
                _ = tokio::time::sleep(std::time::Duration::from_millis(idle_ms)) => {
                    let _ = tx.send(Err(LlmError::new("pi-ai stream idle timeout", "TIMEOUT")));
                    return;
                }
                next = byte_stream.next() => next,
            };

            let Some(item) = chunk_res else {
                break;
            };
            let bytes = match item {
                Ok(b) => b,
                Err(e) => {
                    let _ = tx.send(Err(e));
                    return;
                }
            };
            buf.extend_from_slice(&bytes);

            while let Some(pos) = find_sse_event_boundary(&buf) {
                let raw_frame = buf.drain(..pos.0).collect::<Vec<u8>>();
                buf.drain(..pos.1);
                let frame_str = String::from_utf8_lossy(&raw_frame);
                let mut event_name: Option<String> = None;
                let mut data_lines = Vec::new();
                for line in frame_str.lines() {
                    let l = line.trim_end_matches('\r');
                    if let Some(ev) = l.strip_prefix("event:") {
                        event_name = Some(ev.trim().to_string());
                    } else if let Some(d) = l.strip_prefix("data:") {
                        data_lines.push(d.trim_start());
                    }
                }
                if data_lines.is_empty() {
                    continue;
                }
                let data_str = data_lines.join("\n");
                if data_str == "[DONE]" {
                    saw_terminal_event = true;
                    break 'stream;
                }
                let Ok(val) = serde_json::from_str::<Value>(&data_str) else {
                    continue;
                };
                let response = val
                    .get("response")
                    .or_else(|| val.get("message"))
                    .unwrap_or(&val);
                if let Some(id) = response.get("id").and_then(Value::as_str) {
                    response_id = Some(id.to_string());
                }
                if let Some(model) = response.get("model").and_then(Value::as_str) {
                    response_model = Some(model.to_string());
                }

                match protocol {
                    ProtocolKind::OpenAiChatCompletions => {
                        if let Some(usage) = val.get("usage")
                            && usage.is_object()
                        {
                            let _ = tx.send(Ok(StreamChunk::Usage {
                                usage: TokenUsage {
                                    input_tokens: usage
                                        .get("prompt_tokens")
                                        .and_then(|v| v.as_u64())
                                        .unwrap_or(0),
                                    output_tokens: usage
                                        .get("completion_tokens")
                                        .and_then(|v| v.as_u64())
                                        .unwrap_or(0),
                                    total_tokens: usage
                                        .get("total_tokens")
                                        .and_then(|v| v.as_u64()),
                                    cache_read_tokens: None,
                                    cache_write_tokens: None,
                                    reasoning_tokens: None,
                                },
                            }));
                        }
                        if let Some(choices) = val.get("choices").and_then(|v| v.as_array())
                            && let Some(c0) = choices.first()
                        {
                            if let Some(delta) = c0.get("delta") {
                                if let Some(r) =
                                    delta.get("reasoning_content").and_then(|v| v.as_str())
                                    && !r.is_empty()
                                {
                                    if !reasoning_started {
                                        reasoning_started = true;
                                        reasoning_block_idx = next_block_idx;
                                        next_block_idx += 1;
                                        replay_blocks.insert(
                                            reasoning_block_idx,
                                            json!({"type":"reasoning"}),
                                        );
                                        let _ = tx.send(Ok(StreamChunk::BlockStart {
                                            index: reasoning_block_idx,
                                            block_type: ContentBlockType::Reasoning,
                                        }));
                                    }
                                    let _ = tx.send(Ok(StreamChunk::ReasoningDelta {
                                        index: reasoning_block_idx,
                                        text: r.to_string(),
                                    }));
                                }
                                if let Some(t) = delta.get("content").and_then(|v| v.as_str())
                                    && !t.is_empty()
                                {
                                    if !text_started {
                                        text_started = true;
                                        text_block_idx = next_block_idx;
                                        next_block_idx += 1;
                                        replay_blocks
                                            .insert(text_block_idx, json!({"type":"text"}));
                                        let _ = tx.send(Ok(StreamChunk::BlockStart {
                                            index: text_block_idx,
                                            block_type: ContentBlockType::Text,
                                        }));
                                    }
                                    let _ = tx.send(Ok(StreamChunk::TextDelta {
                                        index: text_block_idx,
                                        text: t.to_string(),
                                    }));
                                }
                                if let Some(tcs) =
                                    delta.get("tool_calls").and_then(|v| v.as_array())
                                {
                                    for tc in tcs {
                                        let tc_idx =
                                            tc.get("index").and_then(|v| v.as_u64()).unwrap_or(0)
                                                as usize;
                                        let entry = tool_calls.entry(tc_idx).or_insert_with(|| {
                                            let bidx = next_block_idx;
                                            next_block_idx += 1;
                                            replay_blocks.insert(bidx, json!({"type":"tool-call"}));
                                            let id = tc
                                                .get("id")
                                                .and_then(|v| v.as_str())
                                                .unwrap_or("call_0")
                                                .to_string();
                                            let _ = tx.send(Ok(StreamChunk::BlockStart {
                                                index: bidx,
                                                block_type: ContentBlockType::ToolCall,
                                            }));
                                            (id, String::new(), bidx.to_string())
                                        });
                                        if let Some(id) = tc.get("id").and_then(|v| v.as_str()) {
                                            entry.0 = id.to_string();
                                        }
                                        if let Some(name) = tc
                                            .get("function")
                                            .and_then(|f| f.get("name"))
                                            .and_then(|v| v.as_str())
                                        {
                                            entry.1 = name.to_string();
                                        }
                                        let delta_args = tc
                                            .get("function")
                                            .and_then(|f| f.get("arguments"))
                                            .and_then(|v| v.as_str())
                                            .unwrap_or("");
                                        if let Ok(bidx) = entry.2.parse::<usize>() {
                                            let _ = tx.send(Ok(StreamChunk::ToolCallDelta {
                                                index: bidx,
                                                id: ToolCallId::new(entry.0.clone()),
                                                name: if entry.1.is_empty() {
                                                    None
                                                } else {
                                                    Some(entry.1.clone())
                                                },
                                                arguments_delta: delta_args.to_string(),
                                            }));
                                        }
                                    }
                                }
                            }
                            if let Some(fr) = c0.get("finish_reason") {
                                match map_openai_finish_reason(fr.as_str()) {
                                    Ok(reason) => finish_reason = Some(reason),
                                    Err(error) => {
                                        let _ = tx.send(Err(error));
                                        return;
                                    }
                                }
                            }
                        }
                    }
                    ProtocolKind::OpenAiResponses => {
                        let ev_type = event_name
                            .as_deref()
                            .or_else(|| val.get("type").and_then(|v| v.as_str()))
                            .unwrap_or("");
                        match ev_type {
                            "response.output_text.delta" => {
                                if let Some(d) = val.get("delta").and_then(|v| v.as_str()) {
                                    if !text_started {
                                        text_started = true;
                                        text_block_idx = next_block_idx;
                                        next_block_idx += 1;
                                        replay_blocks
                                            .insert(text_block_idx, json!({"type":"text"}));
                                        let _ = tx.send(Ok(StreamChunk::BlockStart {
                                            index: text_block_idx,
                                            block_type: ContentBlockType::Text,
                                        }));
                                    }
                                    let _ = tx.send(Ok(StreamChunk::TextDelta {
                                        index: text_block_idx,
                                        text: d.to_string(),
                                    }));
                                }
                            }
                            "response.reasoning_summary_text.delta" => {
                                if let Some(d) = val.get("delta").and_then(|v| v.as_str()) {
                                    if !reasoning_started {
                                        reasoning_started = true;
                                        reasoning_block_idx = next_block_idx;
                                        next_block_idx += 1;
                                        replay_blocks.insert(
                                            reasoning_block_idx,
                                            json!({"type":"reasoning"}),
                                        );
                                        let _ = tx.send(Ok(StreamChunk::BlockStart {
                                            index: reasoning_block_idx,
                                            block_type: ContentBlockType::Reasoning,
                                        }));
                                    }
                                    let _ = tx.send(Ok(StreamChunk::ReasoningDelta {
                                        index: reasoning_block_idx,
                                        text: d.to_string(),
                                    }));
                                }
                            }
                            "response.output_item.added" => {
                                if let Some(item) = val.get("item")
                                    && item.get("type").and_then(|v| v.as_str())
                                        == Some("function_call")
                                {
                                    let out_idx = val
                                        .get("output_index")
                                        .and_then(|v| v.as_u64())
                                        .unwrap_or(0)
                                        as usize;
                                    let bidx = next_block_idx;
                                    next_block_idx += 1;
                                    replay_blocks.insert(bidx, json!({"type":"tool-call"}));
                                    let cid = item
                                        .get("call_id")
                                        .and_then(|v| v.as_str())
                                        .unwrap_or("call_0")
                                        .to_string();
                                    let name = item
                                        .get("name")
                                        .and_then(|v| v.as_str())
                                        .unwrap_or("")
                                        .to_string();
                                    tool_calls.insert(
                                        out_idx,
                                        (cid.clone(), name.clone(), bidx.to_string()),
                                    );
                                    let _ = tx.send(Ok(StreamChunk::BlockStart {
                                        index: bidx,
                                        block_type: ContentBlockType::ToolCall,
                                    }));
                                    let _ = tx.send(Ok(StreamChunk::ToolCallDelta {
                                        index: bidx,
                                        id: ToolCallId::new(cid),
                                        name: Some(name),
                                        arguments_delta: String::new(),
                                    }));
                                }
                            }
                            "response.output_item.done" => {
                                if let Some(item) = val.get("item")
                                    && item.get("type").and_then(|v| v.as_str()) == Some("message")
                                    && let Some(item_id) = item
                                        .get("id")
                                        .and_then(|v| v.as_str())
                                        .filter(|s| !s.is_empty())
                                    && text_started
                                    && let Some(entry) = replay_blocks
                                        .get_mut(&text_block_idx)
                                        .and_then(Value::as_object_mut)
                                {
                                    entry.insert("textSignature".into(), json!(item_id));
                                }
                            }
                            "response.function_call_arguments.delta" => {
                                let out_idx =
                                    val.get("output_index")
                                        .and_then(|v| v.as_u64())
                                        .unwrap_or(0) as usize;
                                let d = val.get("delta").and_then(|v| v.as_str()).unwrap_or("");
                                if let Some((cid, name, bidx_s)) = tool_calls.get(&out_idx)
                                    && let Ok(bidx) = bidx_s.parse::<usize>()
                                {
                                    let _ = tx.send(Ok(StreamChunk::ToolCallDelta {
                                        index: bidx,
                                        id: ToolCallId::new(cid.clone()),
                                        name: Some(name.clone()),
                                        arguments_delta: d.to_string(),
                                    }));
                                }
                            }
                            "response.completed" => {
                                saw_terminal_event = true;
                                if let Some(u) = val.get("response").and_then(|r| r.get("usage")) {
                                    let _ = tx.send(Ok(StreamChunk::Usage {
                                        usage: TokenUsage {
                                            input_tokens: u
                                                .get("input_tokens")
                                                .and_then(|v| v.as_u64())
                                                .unwrap_or(0),
                                            output_tokens: u
                                                .get("output_tokens")
                                                .and_then(|v| v.as_u64())
                                                .unwrap_or(0),
                                            total_tokens: u
                                                .get("total_tokens")
                                                .and_then(|v| v.as_u64()),
                                            cache_read_tokens: None,
                                            cache_write_tokens: None,
                                            reasoning_tokens: None,
                                        },
                                    }));
                                }
                                finish_reason = Some(if tool_calls.is_empty() {
                                    FinishReason::Stop
                                } else {
                                    FinishReason::ToolCalls
                                });
                            }
                            "response.incomplete" => {
                                saw_terminal_event = true;
                                finish_reason = Some(FinishReason::MaxTokens);
                            }
                            "response.failed" => {
                                let message = val
                                    .get("response")
                                    .and_then(|response| response.get("error"))
                                    .and_then(|error| error.get("message"))
                                    .and_then(Value::as_str)
                                    .unwrap_or(
                                        "OpenAI Responses stream ended without a stop reason",
                                    );
                                let _ = tx.send(Err(LlmError::new(message, "TRANSPORT")));
                                return;
                            }
                            _ => {}
                        }
                    }
                    ProtocolKind::AnthropicMessages => {
                        let ev_type = event_name
                            .as_deref()
                            .or_else(|| val.get("type").and_then(|v| v.as_str()))
                            .unwrap_or("");
                        match ev_type {
                            "message_stop" => {
                                saw_terminal_event = true;
                            }
                            "content_block_start" => {
                                let idx =
                                    val.get("index").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
                                let cb = val.get("content_block").unwrap_or(&Value::Null);
                                match cb.get("type").and_then(|v| v.as_str()) {
                                    Some("thinking") => {
                                        let mut entry = json!({"type":"reasoning"});
                                        if let Some(sig) =
                                            cb.get("signature").and_then(|v| v.as_str())
                                        {
                                            entry["thinkingSignature"] = json!(sig);
                                        }
                                        replay_blocks.insert(idx, entry);
                                        let _ = tx.send(Ok(StreamChunk::BlockStart {
                                            index: idx,
                                            block_type: ContentBlockType::Reasoning,
                                        }));
                                    }
                                    Some("redacted_thinking") => {
                                        let data = cb
                                            .get("data")
                                            .and_then(|v| v.as_str())
                                            .unwrap_or("");
                                        replay_blocks.insert(
                                            idx,
                                            json!({
                                                "type": "reasoning",
                                                "thinkingSignature": data,
                                                "redacted": true,
                                            }),
                                        );
                                        let _ = tx.send(Ok(StreamChunk::BlockStart {
                                            index: idx,
                                            block_type: ContentBlockType::Reasoning,
                                        }));
                                    }
                                    Some("tool_use") => {
                                        replay_blocks.insert(idx, json!({"type":"tool-call"}));
                                        let cid = cb
                                            .get("id")
                                            .and_then(|v| v.as_str())
                                            .unwrap_or("call_0")
                                            .to_string();
                                        let name = cb
                                            .get("name")
                                            .and_then(|v| v.as_str())
                                            .unwrap_or("")
                                            .to_string();
                                        tool_calls.insert(
                                            idx,
                                            (cid.clone(), name.clone(), idx.to_string()),
                                        );
                                        let _ = tx.send(Ok(StreamChunk::BlockStart {
                                            index: idx,
                                            block_type: ContentBlockType::ToolCall,
                                        }));
                                        let _ = tx.send(Ok(StreamChunk::ToolCallDelta {
                                            index: idx,
                                            id: ToolCallId::new(cid),
                                            name: Some(name),
                                            arguments_delta: String::new(),
                                        }));
                                    }
                                    _ => {
                                        replay_blocks.insert(idx, json!({"type":"text"}));
                                        let _ = tx.send(Ok(StreamChunk::BlockStart {
                                            index: idx,
                                            block_type: ContentBlockType::Text,
                                        }));
                                    }
                                }
                            }
                            "content_block_delta" => {
                                let idx =
                                    val.get("index").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
                                let d = val.get("delta").unwrap_or(&Value::Null);
                                match d.get("type").and_then(|v| v.as_str()) {
                                    Some("text_delta") => {
                                        if let Some(t) = d.get("text").and_then(|v| v.as_str()) {
                                            let _ = tx.send(Ok(StreamChunk::TextDelta {
                                                index: idx,
                                                text: t.to_string(),
                                            }));
                                        }
                                    }
                                    Some("thinking_delta") => {
                                        if let Some(t) = d.get("thinking").and_then(|v| v.as_str())
                                        {
                                            let _ = tx.send(Ok(StreamChunk::ReasoningDelta {
                                                index: idx,
                                                text: t.to_string(),
                                            }));
                                        }
                                    }
                                    Some("signature_delta") => {
                                        if let Some(sig) =
                                            d.get("signature").and_then(|v| v.as_str())
                                            && let Some(entry) = replay_blocks
                                                .get_mut(&idx)
                                                .and_then(Value::as_object_mut)
                                        {
                                            let prev = entry
                                                .get("thinkingSignature")
                                                .and_then(Value::as_str)
                                                .unwrap_or("");
                                            entry.insert(
                                                "thinkingSignature".into(),
                                                json!(format!("{prev}{sig}")),
                                            );
                                        }
                                    }
                                    Some("input_json_delta") => {
                                        if let Some(pj) =
                                            d.get("partial_json").and_then(|v| v.as_str())
                                            && let Some((cid, name, _)) = tool_calls.get(&idx)
                                        {
                                            let _ = tx.send(Ok(StreamChunk::ToolCallDelta {
                                                index: idx,
                                                id: ToolCallId::new(cid.clone()),
                                                name: Some(name.clone()),
                                                arguments_delta: pj.to_string(),
                                            }));
                                        }
                                    }
                                    _ => {}
                                }
                            }
                            "message_delta" => {
                                if let Some(u) = val.get("usage") {
                                    let _ = tx.send(Ok(StreamChunk::Usage {
                                        usage: TokenUsage {
                                            input_tokens: u
                                                .get("input_tokens")
                                                .and_then(|v| v.as_u64())
                                                .unwrap_or(0),
                                            output_tokens: u
                                                .get("output_tokens")
                                                .and_then(|v| v.as_u64())
                                                .unwrap_or(0),
                                            total_tokens: None,
                                            cache_read_tokens: None,
                                            cache_write_tokens: None,
                                            reasoning_tokens: None,
                                        },
                                    }));
                                }
                                if let Some(sr) = val
                                    .get("delta")
                                    .and_then(|d| d.get("stop_reason"))
                                    .and_then(|v| v.as_str())
                                {
                                    finish_reason = Some(match sr {
                                        "tool_use" => FinishReason::ToolCalls,
                                        "max_tokens" => FinishReason::MaxTokens,
                                        _ => FinishReason::Stop,
                                    });
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }
        }

        if !saw_terminal_event {
            let message = match protocol {
                ProtocolKind::OpenAiChatCompletions => "Stream ended without finish_reason",
                ProtocolKind::OpenAiResponses => {
                    "OpenAI Responses stream ended without a stop reason"
                }
                ProtocolKind::AnthropicMessages => "Anthropic stream ended before message_stop",
            };
            let _ = tx.send(Err(LlmError::new(message, "TRANSPORT")));
            return;
        }

        let reason = finish_reason.unwrap_or({
            if tool_calls.is_empty() {
                FinishReason::Stop
            } else {
                FinishReason::ToolCalls
            }
        });
        let replay_state = replay::finish_state(
            match protocol {
                ProtocolKind::OpenAiChatCompletions => "openai-completions",
                ProtocolKind::OpenAiResponses => "openai-responses",
                ProtocolKind::AnthropicMessages => "anthropic-messages",
            },
            &provider,
            &requested_model,
            response_model.as_deref(),
            response_id.as_deref(),
            &reason,
            replay_blocks.into_values().collect(),
        );
        let _ = tx.send(Ok(StreamChunk::Finish {
            reason,
            replay_state: Some(replay_state),
        }));
    });

    Box::pin(tokio_stream_from_rx(rx))
}

fn tokio_stream_from_rx(
    mut rx: mpsc::UnboundedReceiver<Result<StreamChunk, LlmError>>,
) -> impl Stream<Item = Result<StreamChunk, LlmError>> {
    futures::stream::poll_fn(move |cx| rx.poll_recv(cx))
}

fn find_sse_event_boundary(buf: &[u8]) -> Option<(usize, usize)> {
    for i in 0..buf.len() {
        if i + 4 <= buf.len() && &buf[i..i + 4] == b"\r\n\r\n" {
            return Some((i, 4));
        }
        if i + 2 <= buf.len() && &buf[i..i + 2] == b"\n\n" {
            return Some((i, 2));
        }
    }
    None
}

/// Multi-provider `llm-pi-ai` plugin registering every configured route on `ctx.llm`.
pub struct LlmPiAiPlugin;

impl Plugin for LlmPiAiPlugin {
    fn name(&self) -> &'static str {
        "llm-pi-ai"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["llm"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: PiAiConfig = if config.is_null() {
                PiAiConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            let runtime = ctx
                .get::<LlmRuntime>()
                .ok_or_else(|| anyhow::anyhow!("llm service not available"))?;

            let disposers: Arc<RwLock<Vec<Disposer>>> = Arc::new(RwLock::new(Vec::new()));
            let client = Client::new();
            for (provider_id, profile) in cfg.providers {
                // Strict, like the upstream settings write path: a route that
                // cannot serve a request is refused here, naming the key at fault.
                let adapter = Arc::new(PiAiRouteAdapter::new(
                    ctx.clone(),
                    provider_id,
                    profile,
                    client.clone(),
                )?);
                let d = runtime.register_adapter(adapter)?;
                disposers.write().push(d);
            }
            ctx.fiber().add_disposer(Disposer::new(move || {
                for d in disposers.write().drain(..) {
                    d.dispose();
                }
            }));
            Ok(())
        })
    }
}

pub fn subscribe_request_headers<F>(ctx: &Context, f: F) -> Disposer
where
    F: Fn(&PiAiRequestHeadersInput, BTreeMap<String, String>) -> BTreeMap<String, String>
        + Send
        + Sync
        + 'static,
{
    let handler = Arc::new(f);
    ctx.on_waterfall::<PiAiRequestHeadersInput, PiAiRequestHeadersInput, _>(
        "llm-pi-ai/request-headers",
        EventOptions::default(),
        move |mut input, next| {
            let h = Arc::clone(&handler);
            Box::pin(async move {
                let hdrs = std::mem::take(&mut input.headers);
                let next_hdrs = h(&input, hdrs);
                input.headers = next_hdrs;
                next(input).await
            })
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::post;
    use axum::{Router, body::Body, response::IntoResponse};
    use dsh_llm::RequestUserInput;
    use dsh_util::ReasoningEffortId;
    use tokio::net::TcpListener;
    use tokio_util::sync::CancellationToken;

    #[test]
    fn model_profile_deserializes_upstream_input_modalities_key() {
        let model: PiAiModelProfile =
            serde_json::from_value(json!({"id":"m","input":["text","image"]})).unwrap();

        assert_eq!(
            model.input_modalities.unwrap(),
            vec!["text".to_string(), "image".to_string()]
        );
    }

    /// Materialize one route exactly as registration does, with a chosen validation.
    fn materialize_with(
        provider: &str,
        profile: Value,
        validation: catalog::CatalogValidation,
    ) -> Result<catalog::RouteCatalog, catalog::PiAiCatalogError> {
        let profile: PiAiProviderProfile = serde_json::from_value(profile).unwrap();
        let default_input: Vec<String> = profile.default_input.clone().unwrap_or_else(|| {
            DEFAULT_INPUT
                .iter()
                .map(|modality| (*modality).to_string())
                .collect()
        });
        let request = catalog::RouteCatalogRequest {
            provider,
            protocol: profile.protocol,
            base_url: profile.base_url.as_deref(),
            models: (!profile.models.is_empty()).then_some(profile.models.as_slice()),
            model_overrides: profile.model_overrides.as_ref(),
            compat: profile.compat.as_ref(),
            default_input: &default_input,
            default_context_window: profile
                .default_context_window
                .unwrap_or(DEFAULT_CONTEXT_WINDOW),
            default_max_tokens: profile.default_max_tokens.unwrap_or(DEFAULT_MAX_TOKENS),
            fallback_base_url: builtin_route_defaults(provider).map(|(_, url)| url),
        };
        catalog::resolve_route_models(&request, validation)
    }

    /// Materialize one route under strict validation.
    fn materialize(provider: &str, profile: Value) -> catalog::RouteCatalog {
        materialize_with(provider, profile, catalog::CatalogValidation::Strict).unwrap()
    }

    fn generate_options(model: &str) -> GenerateOptions {
        GenerateOptions {
            provider: "test".into(),
            model: model.into(),
            reasoning_effort: None,
            messages: Vec::new(),
            system: None,
            tools: None,
            tool_history: None,
            temperature: None,
            max_tokens: None,
            stop: None,
            cancel: CancellationToken::new(),
            session_id: None,
            purpose: None,
        }
    }

    #[test]
    fn route_api_overrides_the_catalog_model_api() {
        let adapter = PiAiRouteAdapter::new(
            Context::root(),
            "github-copilot".into(),
            serde_json::from_value(json!({
                "protocol": "openai-responses",
                "baseURL": "https://acme.test",
                "models": [{ "id": "claude-fable-5" }]
            }))
            .unwrap(),
            Client::new(),
        )
        .unwrap();
        let model = adapter.model("claude-fable-5").unwrap();
        assert_eq!(model.api, "openai-responses");
        assert_eq!(
            adapter.endpoint_url(Some(model)).unwrap(),
            "https://acme.test/responses"
        );
        let body = adapter
            .build_request_body(&generate_options(model.id.as_str()))
            .unwrap();
        assert!(body.get("input").is_some());
        assert!(body.get("messages").is_none());
    }

    #[test]
    fn unsupported_model_api_is_rejected_without_protocol_fallback() {
        let adapter = PiAiRouteAdapter::new(
            Context::root(),
            "opencode-go".into(),
            serde_json::from_value(json!({
                "baseURL": "https://acme.test",
                "models": [{ "id": "gemini-4-argon-contributor" }]
            }))
            .unwrap(),
            Client::new(),
        )
        .unwrap();
        let model = adapter.model("gemini-4-argon-contributor").unwrap();
        assert_eq!(model.api, "google-generative-ai");
        let error = adapter
            .build_request_body(&generate_options(model.id.as_str()))
            .unwrap_err();
        assert_eq!(error.code, "UNSUPPORTED_PROTOCOL");
        assert!(adapter.endpoint_url(Some(model)).is_err());
    }

    #[test]
    fn provider_retry_policy_uses_configured_mode() {
        let ctx = Context::root();
        let adapter = PiAiRouteAdapter::new(
            ctx,
            "test".into(),
            serde_json::from_value(json!({
                "protocol": "openai-completions",
                "baseURL": "https://acme.test",
                "models": [{ "id": "m" }],
                "retryPolicy": {"mode": "always"}
            }))
            .unwrap(),
            Client::new(),
        )
        .unwrap();

        assert_eq!(
            adapter.retry_policy().unwrap().mode,
            dsh_llm::RetryMode::Always
        );
    }

    #[test]
    fn model_reasoning_efforts_map_wire_values_and_suppress_null_efforts() {
        let ctx = Context::root();
        let adapter = PiAiRouteAdapter::new(
            ctx,
            "test".into(),
            serde_json::from_value(json!({
                "protocol": "openai-completions",
                "baseURL": "https://acme.test",
                "models": [{
                    "id": "m",
                    "reasoningEfforts": {"off": null, "high": "high"},
                    "compat": {"supportsDeveloperRole": true}
                }]
            }))
            .unwrap(),
            Client::new(),
        )
        .unwrap();

        let build_body = |effort: &str| {
            adapter
                .build_request_body(&GenerateOptions {
                    provider: "test".into(),
                    model: "m".into(),
                    reasoning_effort: Some(ReasoningEffortId::new(effort)),
                    messages: Vec::new(),
                    system: None,
                    tools: None,
                    tool_history: None,
                    temperature: None,
                    max_tokens: None,
                    stop: None,
                    cancel: CancellationToken::new(),
                    session_id: None,
                    purpose: None,
                })
                .unwrap()
        };

        let high = build_body("high");
        assert_eq!(high["reasoning_effort"], json!("high"));
        let off = build_body("off");
        assert!(off.get("reasoning_effort").is_none());
        assert_eq!(
            adapter.models[0].compat,
            Some(
                compat::PiAiModelCompat::from_value(json!({"supportsDeveloperRole": true}))
                    .unwrap()
            )
        );
    }

    #[test]
    fn openai_completions_is_the_protocol_name_and_accepts_legacy_alias() {
        assert_eq!(
            serde_json::to_value(ProtocolKind::OpenAiChatCompletions).unwrap(),
            json!("openai-completions")
        );
        for name in ["openai-completions", "openai-chat-completions"] {
            assert_eq!(
                serde_json::from_value::<ProtocolKind>(json!(name)).unwrap(),
                ProtocolKind::OpenAiChatCompletions
            );
        }
    }

    #[test]
    fn request_max_tokens_uses_only_explicit_model_or_request_value() {
        let declared = materialize(
            "acme-gateway",
            json!({
                "protocol": "openai-completions",
                "baseURL": "https://acme.test",
                "models": [{ "id": "m", "maxTokens": 4096 }]
            }),
        );
        let mut declared_body = json!({});
        insert_optional_max_tokens(
            &mut declared_body,
            "max_tokens",
            resolve_request_max_tokens(None, declared.models.first()),
        );
        assert_eq!(declared_body, json!({"max_tokens":4096}));

        let undeclared = materialize(
            "acme-gateway",
            json!({
                "protocol": "openai-completions",
                "baseURL": "https://acme.test",
                "models": [{ "id": "m" }]
            }),
        );
        let mut undeclared_body = json!({});
        insert_optional_max_tokens(
            &mut undeclared_body,
            "max_tokens",
            resolve_request_max_tokens(None, undeclared.models.first()),
        );
        assert_eq!(undeclared_body, json!({}));

        // The route fallback sizes the model; it is a capability, not a request
        // default, so it never reaches the wire on its own.
        let route_with_default = materialize(
            "acme-gateway",
            json!({
                "protocol": "openai-completions",
                "baseURL": "https://acme.test",
                "defaultMaxTokens": 8192,
                "models": [{ "id": "m" }]
            }),
        );
        assert_eq!(route_with_default.models[0].max_tokens, 8192);
        let mut route_default_body = json!({});
        insert_optional_max_tokens(
            &mut route_default_body,
            "max_tokens",
            resolve_request_max_tokens(None, route_with_default.models.first()),
        );
        assert_eq!(route_default_body, json!({}));

        // A catalog capability behaves the same way: inherited, never sent.
        let catalogued = materialize(
            "deepseek",
            json!({ "models": [{ "id": "deepseek-flash" }] }),
        );
        assert_eq!(catalogued.models[0].max_tokens, 384_000);
        assert_eq!(catalogued.models[0].configured_max_tokens, None);
        assert!(catalogued.configured_max_tokens.is_empty());
        let mut catalogued_body = json!({});
        insert_optional_max_tokens(
            &mut catalogued_body,
            "max_tokens",
            resolve_request_max_tokens(None, catalogued.models.first()),
        );
        assert_eq!(catalogued_body, json!({}));
    }

    #[test]
    fn openai_completions_uses_upstream_max_tokens_compat_field() {
        let plain = materialize(
            "acme-gateway",
            json!({
                "protocol": "openai-completions",
                "baseURL": "https://acme.test",
                "models": [{ "id": "m" }]
            }),
        );
        let compat = materialize(
            "acme-gateway",
            json!({
                "protocol": "openai-completions",
                "baseURL": "https://acme.test",
                "models": [{ "id": "m", "compat": {"maxTokensField": "max_tokens"} }]
            }),
        );

        assert_eq!(
            openai_completions_max_tokens_field(plain.models.first()),
            "max_completion_tokens"
        );
        assert_eq!(
            openai_completions_max_tokens_field(compat.models.first()),
            "max_tokens"
        );
        assert_eq!(
            openai_completions_max_tokens_field(None),
            "max_completion_tokens"
        );

        // The installed catalog entry answers when the profile stays silent.
        let catalogued = materialize(
            "deepseek",
            json!({ "models": [{ "id": "deepseek-flash" }] }),
        );
        assert_eq!(
            openai_completions_max_tokens_field(catalogued.models.first()),
            "max_tokens"
        );
    }

    #[test]
    fn openai_finish_reason_matches_pi_ai_mapping() {
        assert_eq!(
            map_openai_finish_reason(Some("stop")).unwrap(),
            FinishReason::Stop
        );
        assert_eq!(
            map_openai_finish_reason(Some("length")).unwrap(),
            FinishReason::MaxTokens
        );
        assert_eq!(
            map_openai_finish_reason(Some("tool_calls")).unwrap(),
            FinishReason::ToolCalls
        );
        assert_eq!(
            map_openai_finish_reason(Some("function_call")).unwrap(),
            FinishReason::ToolCalls
        );
        assert_eq!(map_openai_finish_reason(None).unwrap(), FinishReason::Stop);
        assert_eq!(
            map_openai_finish_reason(Some("content_filter"))
                .unwrap_err()
                .message,
            "Provider finish_reason: content_filter"
        );
        assert_eq!(
            map_openai_finish_reason(Some("other")).unwrap_err().message,
            "Provider finish_reason: other"
        );
    }

    #[tokio::test]
    async fn streams_without_protocol_termination_return_transport_errors() {
        for (protocol, sse, expected_message) in [
            (
                ProtocolKind::OpenAiChatCompletions,
                "data: {\"choices\":[{\"finish_reason\":\"stop\"}]}\n\n",
                "Stream ended without finish_reason",
            ),
            (
                ProtocolKind::OpenAiResponses,
                "event: response.created\ndata: {\"type\":\"response.created\"}\n\n",
                "OpenAI Responses stream ended without a stop reason",
            ),
            (
                ProtocolKind::AnthropicMessages,
                "event: message_start\ndata: {\"type\":\"message_start\"}\n\n",
                "Anthropic stream ended before message_stop",
            ),
        ] {
            let chunks = futures::stream::iter([Ok::<_, LlmError>(bytes::Bytes::from(sse))]);
            let result = spawn_sse_translator(
                protocol,
                "provider".into(),
                "model".into(),
                chunks,
                CancellationToken::new(),
                DEFAULT_STREAM_IDLE_TIMEOUT_MS,
            )
            .collect::<Vec<_>>()
            .await;

            let error = result.into_iter().find_map(Result::err).unwrap();
            assert_eq!(error.code, "TRANSPORT");
            assert_eq!(error.message, expected_message);
        }
    }

    #[tokio::test]
    async fn configured_stop_is_rejected_before_request_for_each_protocol() {
        for protocol in [
            "openai-completions",
            "openai-responses",
            "anthropic-messages",
        ] {
            let ctx = Context::root();
            LlmRuntime::new(ctx.clone());
            LlmPiAiPlugin
                .apply(
                    &ctx,
                    json!({
                        "providers": {
                            "p": {
                                "protocol": protocol,
                                "baseURL": "https://acme.test",
                                "models": [{ "id": "m" }]
                            }
                        }
                    }),
                )
                .await
                .unwrap();
            let result = ctx
                .get::<LlmRuntime>()
                .unwrap()
                .stream(GenerateOptions {
                    provider: "p".into(),
                    model: "m".into(),
                    reasoning_effort: None,
                    messages: Vec::new(),
                    system: None,
                    tools: None,
                    tool_history: None,
                    temperature: None,
                    max_tokens: None,
                    stop: Some(vec!["stop".into()]),
                    cancel: CancellationToken::new(),
                    session_id: None,
                    purpose: None,
                })
                .await;
            let err = match result {
                Err(error) => error,
                Ok(_) => panic!("configured stop unexpectedly started a stream"),
            };
            assert_eq!(err.code, "UNSUPPORTED_OPTION");
            assert_eq!(
                err.message,
                "llm-pi-ai does not support GenerateOptions.stop"
            );
        }
    }

    #[tokio::test]
    async fn http_quota_and_context_errors_map_to_canonical_codes() {
        let app = Router::new()
            .route(
                "/chat/completions",
                post(|| async {
                    (
                        axum::http::StatusCode::TOO_MANY_REQUESTS,
                        "insufficient_quota",
                    )
                }),
            )
            .route(
                "/responses",
                post(|| async {
                    (
                        axum::http::StatusCode::BAD_REQUEST,
                        "maximum allowed context length exceeded",
                    )
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let base = format!("http://{addr}");
        let ctx = Context::root();
        LlmRuntime::new(ctx.clone());
        LlmPiAiPlugin
            .apply(
                &ctx,
                json!({
                    "providers": {
                        "quota": {
                            "protocol": "openai-completions",
                            "baseURL": base,
                            "apiKey": "test-key",
                            "models": [{ "id": "m" }]
                        },
                        "context": {
                            "protocol": "openai-responses",
                            "baseURL": base,
                            "apiKey": "test-key",
                            "models": [{ "id": "m" }]
                        }
                    }
                }),
            )
            .await
            .unwrap();

        let llm = ctx.get::<LlmRuntime>().unwrap();
        for (provider, expected_code) in [
            ("quota", QUOTA_EXCEEDED_CODE),
            ("context", CONTEXT_WINDOW_EXCEEDED_CODE),
        ] {
            let result = llm
                .stream(GenerateOptions {
                    provider: provider.into(),
                    model: "m".into(),
                    reasoning_effort: None,
                    messages: Vec::new(),
                    system: None,
                    tools: None,
                    tool_history: None,
                    temperature: None,
                    max_tokens: None,
                    stop: None,
                    cancel: CancellationToken::new(),
                    session_id: None,
                    purpose: None,
                })
                .await;
            let error = match result {
                Err(error) => error,
                Ok(_) => panic!("error response unexpectedly started a stream"),
            };
            assert_eq!(error.code, expected_code);
        }
    }

    #[tokio::test]
    async fn streams_openai_chat_completions_responses_and_anthropic_protocols() {
        let app = Router::new()
            .route(
                "/chat/completions",
                post(|| async {
                    let sse = concat!(
                        "data: {\"choices\":[{\"delta\":{\"content\":\"hi openai\"}}]}\n\n",
                        "data: {\"choices\":[{\"finish_reason\":\"stop\"}]}\n\n",
                        "data: [DONE]\n\n"
                    );
                    ([(axum::http::header::CONTENT_TYPE, "text/event-stream")], Body::from(sse))
                        .into_response()
                }),
            )
            .route(
                "/responses",
                post(|| async {
                    let sse = concat!(
                        "event: response.output_text.delta\n",
                        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hi responses\"}\n\n",
                        "event: response.completed\n",
                        "data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":5,\"output_tokens\":2}}}\n\n"
                    );
                    ([(axum::http::header::CONTENT_TYPE, "text/event-stream")], Body::from(sse))
                        .into_response()
                }),
            )
            .route(
                "/v1/messages",
                post(|| async {
                    let sse = concat!(
                        "event: content_block_start\n",
                        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
                        "event: content_block_delta\n",
                        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hi anthropic\"}}\n\n",
                        "event: message_delta\n",
                        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":3}}\n\n",
                        "event: message_stop\n",
                        "data: {\"type\":\"message_stop\"}\n\n"
                    );
                    ([(axum::http::header::CONTENT_TYPE, "text/event-stream")], Body::from(sse))
                        .into_response()
                }),
            );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let base = format!("http://{addr}");
        let ctx = Context::root();
        LlmRuntime::new(ctx.clone());
        LlmPiAiPlugin
            .apply(
                &ctx,
                json!({
                    "providers": {
                        "openai": {
                            "protocol": "openai-chat-completions",
                            "baseURL": base,
                            "apiKey": "sk-oai",
                            "models": [{ "id": "gpt-4o" }]
                        },
                        "openai-resp": {
                            "protocol": "openai-responses",
                            "baseURL": base,
                            "apiKey": "sk-resp",
                            "models": [{ "id": "o3" }]
                        },
                        "anthropic": {
                            "protocol": "anthropic-messages",
                            "baseURL": base,
                            "apiKey": "sk-ant",
                            "models": [{ "id": "claude-sonnet" }]
                        },
                        "github-copilot": {
                            "baseURL": base,
                            "apiKey": "sk-copilot",
                            "models": [
                                { "id": "claude-fable-5" },
                                { "id": "gemini-3.5-flash" },
                                { "id": "gpt-5-mini" }
                            ]
                        }
                    }
                }),
            )
            .await
            .unwrap();

        let llm = ctx.get::<LlmRuntime>().unwrap();
        for (prov, model, expected, api) in [
            ("openai", "gpt-4o", "hi openai", "openai-completions"),
            ("openai-resp", "o3", "hi responses", "openai-responses"),
            (
                "anthropic",
                "claude-sonnet",
                "hi anthropic",
                "anthropic-messages",
            ),
            (
                "github-copilot",
                "claude-fable-5",
                "hi anthropic",
                "anthropic-messages",
            ),
            (
                "github-copilot",
                "gemini-3.5-flash",
                "hi openai",
                "openai-completions",
            ),
            (
                "github-copilot",
                "gpt-5-mini",
                "hi responses",
                "openai-responses",
            ),
        ] {
            let mut stream = llm
                .stream(GenerateOptions {
                    provider: prov.into(),
                    model: model.into(),
                    reasoning_effort: None,
                    messages: vec![RequestMessage::Input(RequestUserInput {
                        role: "user".into(),
                        content: vec![ContentBlock::Text { text: "yo".into() }],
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
                })
                .await
                .unwrap();

            let mut acc = String::new();
            let mut replay = None;
            while let Some(chunk) = stream.next().await {
                match chunk.unwrap() {
                    StreamChunk::TextDelta { text, .. } => acc.push_str(&text),
                    StreamChunk::Finish { replay_state, .. } => replay = replay_state,
                    _ => {}
                }
            }
            assert_eq!(acc, expected);
            let replay = replay.expect("successful protocol stream writes replay metadata");
            assert_eq!(replay.response["api"], api);
            assert_eq!(replay.response["provider"], prov);
            assert_eq!(replay.response["model"], model);
            assert_eq!(replay.blocks.unwrap(), vec![json!({"type":"text"})]);
        }
    }

    #[tokio::test]
    async fn accepts_upstream_api_field_and_builtin_catalog_route_defaults() {
        let ctx = Context::root();
        LlmRuntime::new(ctx.clone());
        LlmPiAiPlugin
            .apply(
                &ctx,
                json!({
                    "providers": {
                        "openrouter": {
                            "apiKeyEnv": "OPENROUTER_API_KEY",
                            "models": [{ "id": "inclusionai/ling-3.0-flash", "contextWindow": 1000000 }]
                        },
                        "openrouter1": {
                            "api": "openai-responses",
                            "baseURL": "https://openrouter.ai/api",
                            "apiKeyEnv": "OPENROUTER1_API_KEY",
                            "models": [{ "id": "stealth/ox-alpha" }]
                        }
                    }
                }),
            )
            .await
            .unwrap();
        let llm = ctx.get::<LlmRuntime>().unwrap();
        let resolved = llm
            .resolve_model("openrouter", "inclusionai/ling-3.0-flash")
            .await
            .unwrap();
        assert_eq!(resolved.context.unwrap().context_window, 1_000_000);
    }

    #[tokio::test]
    async fn resolve_model_reports_the_materialized_catalog_and_only_configured_caps() {
        let ctx = Context::root();
        LlmRuntime::new(ctx.clone());
        LlmPiAiPlugin
            .apply(
                &ctx,
                json!({
                    "providers": {
                        "deepseek": {
                            "modelOverrides": { "deepseek-flash": { "maxTokens": 4096 } }
                        }
                    }
                }),
            )
            .await
            .unwrap();
        let llm = ctx.get::<LlmRuntime>().unwrap();

        let overridden = llm
            .resolve_model("deepseek", "deepseek-flash")
            .await
            .unwrap();
        assert_eq!(overridden.name, "DeepSeek V4.1 Flash");
        assert_eq!(overridden.context.unwrap().context_window, 1_000_000);
        // An explicitly configured cap is the request default.
        assert_eq!(overridden.default_max_tokens, Some(4096));

        let sibling = llm
            .resolve_model("deepseek", "deepseek-v4-pro")
            .await
            .unwrap();
        assert_eq!(sibling.name, "DeepSeek V4 Pro");
        assert_eq!(sibling.context.unwrap().context_window, 1_000_000);
        // The catalog's maxTokens sizes the model and never becomes a request cap.
        assert_eq!(sibling.default_max_tokens, None);
    }

    #[tokio::test]
    async fn list_models_serves_the_installed_catalog_for_a_bare_route() {
        let ctx = Context::root();
        LlmRuntime::new(ctx.clone());
        LlmPiAiPlugin
            .apply(
                &ctx,
                json!({ "providers": { "deepseek": { "apiKey": "test-key" } } }),
            )
            .await
            .unwrap();
        let llm = ctx.get::<LlmRuntime>().unwrap();
        let models = llm
            .get_adapter("deepseek")
            .unwrap()
            .list_models()
            .await
            .unwrap();

        let ids: Vec<&str> = models.iter().map(|model| model.id.as_str()).collect();
        assert_eq!(ids, ["deepseek-flash", "deepseek-v4-pro"]);
        assert_eq!(models[0].name, "DeepSeek V4.1 Flash");
        assert_eq!(
            models[0].input_modalities.as_deref(),
            Some(&["text".to_owned(), "image".to_owned()][..])
        );
    }

    #[tokio::test]
    async fn a_renamed_catalog_provider_is_a_declared_route_without_catalog_defaults() {
        // Catalogs are keyed by route, not by the provider a route was copied
        // from: renaming is declaring, so the entry's own fields answer.
        let ctx = Context::root();
        LlmRuntime::new(ctx.clone());
        LlmPiAiPlugin
            .apply(
                &ctx,
                json!({
                    "providers": {
                        "opencode-go-1": {
                            "api": "openai-responses",
                            "baseURL": "https://opencode.ai/inference/go",
                            "models": [{ "id": "hy4-flash-free" }]
                        }
                    }
                }),
            )
            .await
            .unwrap();
        let llm = ctx.get::<LlmRuntime>().unwrap();
        let info = llm
            .resolve_model("opencode-go-1", "hy4-flash-free")
            .await
            .unwrap();
        assert_eq!(info.name, "hy4-flash-free");
        assert_eq!(info.context.unwrap().context_window, DEFAULT_CONTEXT_WINDOW);
        assert_eq!(info.default_max_tokens, None);
    }

    #[tokio::test]
    async fn registration_refuses_an_unserviceable_route_and_an_empty_default_input() {
        let ctx = Context::root();
        LlmRuntime::new(ctx.clone());
        let undeclared = LlmPiAiPlugin
            .apply(
                &ctx,
                json!({ "providers": { "acme-gateway": { "models": [{ "id": "m" }] } } }),
            )
            .await
            .unwrap_err();
        assert!(
            undeclared
                .to_string()
                .contains("model \"m\" needs an api; the installed catalog does not describe it"),
            "{undeclared}"
        );

        let empty_input = LlmPiAiPlugin
            .apply(
                &ctx,
                json!({ "providers": { "deepseek": { "defaultInput": [] } } }),
            )
            .await
            .unwrap_err();
        assert!(
            empty_input
                .to_string()
                .contains("provider \"deepseek\" defaultInput must name at least one modality"),
            "{empty_input}"
        );
    }

    #[tokio::test]
    async fn build_request_body_requests_offload_when_image_bytes_exceed_budget_and_projects_offloaded_placeholders()
    {
        let dir = std::env::temp_dir().join(format!("dsh_piai_img_test_{}", dsh_util::random_uuid()));
        let ctx = Context::root();
        let store = AttachmentStore::new(&ctx, Some(dir.clone()));
        let png = STANDARD
            .decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=")
            .unwrap();
        let refs = store
            .save_images(&[dsh_attachment::SaveImageAttachment {
                data: png.clone(),
                media_type: "image/png".to_string(),
                name: Some("pixel.png".to_string()),
            }])
            .unwrap();
        let att_val = serde_json::to_value(&refs[0]).unwrap();
        let b64_len = png.len().div_ceil(3) * 4;

        for api in ["openai-completions", "openai-responses", "anthropic-messages"] {
            let adapter = PiAiRouteAdapter::new(
                ctx.clone(),
                "fake".into(),
                serde_json::from_value(json!({
                    "protocol": api,
                    "baseURL": "https://example.invalid/v1",
                    "maxRequestImageBytes": b64_len,
                    "requestImageBudgetCount": 1,
                    "models": [{ "id": "vision", "input": ["text", "image"] }]
                }))
                .unwrap(),
                Client::new(),
            )
            .unwrap();

            let mut overflow_opts = generate_options("vision");
            overflow_opts.provider = "fake".to_string();
            overflow_opts.messages = vec![
                RequestMessage::Input(RequestUserInput {
                    role: "user".to_string(),
                    content: vec![ContentBlock::Image {
                        attachment: att_val.clone(),
                        offloaded: None,
                    }],
                }),
                RequestMessage::Input(RequestUserInput {
                    role: "user".to_string(),
                    content: vec![ContentBlock::Image {
                        attachment: att_val.clone(),
                        offloaded: None,
                    }],
                }),
            ];
            let err = adapter.build_request_body(&overflow_opts).unwrap_err();
            assert_eq!(err.code, "IMAGE_OFFLOAD_REQUIRED");
            assert_eq!(err.offload_images, Some(1));

            let mut offloaded_opts = overflow_opts.clone();
            offloaded_opts.messages[0] = RequestMessage::Input(RequestUserInput {
                role: "user".to_string(),
                content: vec![ContentBlock::Image {
                    attachment: att_val.clone(),
                    offloaded: Some(true),
                }],
            });
            let body = adapter.build_request_body(&offloaded_opts).unwrap();
            let serialized = serde_json::to_string(&body).unwrap();
            assert!(
                serialized.contains("[image omitted to fit request image limits;"),
                "{api}: {serialized}"
            );
            assert!(
                serialized.contains("iVBORw0KGgo"),
                "{api}: expected retained newest image in {serialized}"
            );
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn replay_restores_native_signatures_and_degrades_when_mismatched() {
        let ctx = Context::root();
        let anthropic = PiAiRouteAdapter::new(
            ctx.clone(),
            "anthropic".into(),
            serde_json::from_value(json!({
                "protocol": "anthropic-messages",
                "baseURL": "https://example.invalid/v1",
                "models": [{ "id": "claude-test" }]
            }))
            .unwrap(),
            Client::new(),
        )
        .unwrap();
        let envelope = replay::finish_state(
            "anthropic-messages",
            "anthropic",
            "claude-test",
            None,
            None,
            &FinishReason::Stop,
            vec![
                json!({ "type": "reasoning", "thinkingSignature": "sig_1" }),
                json!({ "type": "reasoning", "thinkingSignature": "redacted_blob", "redacted": true }),
                json!({ "type": "text" }),
            ],
        );
        let assistant = dsh_llm::create_assistant_message(
            vec![
                ContentBlock::Reasoning {
                    text: "hmm".into(),
                },
                ContentBlock::Reasoning {
                    text: String::new(),
                },
                ContentBlock::Text {
                    text: "answer".into(),
                },
            ],
            "anthropic",
            "claude-test",
            Some(serde_json::to_value(&envelope).unwrap()),
        );
        let mut opts = generate_options("claude-test");
        opts.provider = "anthropic".into();
        opts.messages = vec![RequestMessage::Durable(Message::Assistant(assistant.clone()))];
        let body = anthropic.build_request_body(&opts).unwrap();
        assert_eq!(
            body["messages"][0]["content"],
            json!([
                { "type": "thinking", "thinking": "hmm", "signature": "sig_1" },
                { "type": "redacted_thinking", "data": "redacted_blob" },
                { "type": "text", "text": "answer" },
            ])
        );

        // Mismatched provider degrades cleanly without emitting unsigned thinking blocks.
        let mut mismatched = assistant;
        if let MessageSource::Model(ref mut src) = mismatched.source {
            src.provider = "other".into();
        }
        opts.messages = vec![RequestMessage::Durable(Message::Assistant(mismatched))];
        let degraded = anthropic.build_request_body(&opts).unwrap();
        assert_eq!(
            degraded["messages"][0]["content"],
            json!([{ "type": "text", "text": "answer" }])
        );

        // OpenAI Responses restores textSignature as message item id.
        let responses = PiAiRouteAdapter::new(
            ctx.clone(),
            "openai".into(),
            serde_json::from_value(json!({
                "protocol": "openai-responses",
                "baseURL": "https://example.invalid/v1",
                "models": [{ "id": "gpt-test" }]
            }))
            .unwrap(),
            Client::new(),
        )
        .unwrap();
        let resp_env = replay::finish_state(
            "openai-responses",
            "openai",
            "gpt-test",
            None,
            None,
            &FinishReason::Stop,
            vec![json!({ "type": "text", "textSignature": "msg_123" })],
        );
        let mut resp_opts = generate_options("gpt-test");
        resp_opts.provider = "openai".into();
        resp_opts.messages = vec![RequestMessage::Durable(Message::Assistant(
            dsh_llm::create_assistant_message(
                vec![ContentBlock::Text {
                    text: "hello".into(),
                }],
                "openai",
                "gpt-test",
                Some(serde_json::to_value(&resp_env).unwrap()),
            ),
        ))];
        let resp_body = responses.build_request_body(&resp_opts).unwrap();
        assert_eq!(resp_body["input"][0]["id"], "msg_123");

        // OpenAI Completions restores thoughtSignature on tool_calls.
        let completions = PiAiRouteAdapter::new(
            ctx,
            "google".into(),
            serde_json::from_value(json!({
                "protocol": "openai-completions",
                "baseURL": "https://example.invalid/v1",
                "models": [{ "id": "gemini-test" }]
            }))
            .unwrap(),
            Client::new(),
        )
        .unwrap();
        let comp_env = replay::finish_state(
            "openai-completions",
            "google",
            "gemini-test",
            None,
            None,
            &FinishReason::ToolCalls,
            vec![json!({ "type": "tool-call", "thoughtSignature": "tsig_9" })],
        );
        let mut comp_opts = generate_options("gemini-test");
        comp_opts.provider = "google".into();
        comp_opts.messages = vec![RequestMessage::Durable(Message::Assistant(
            dsh_llm::create_assistant_message(
                vec![ContentBlock::ToolCall {
                    id: dsh_util::ToolCallId::new("call_1"),
                    name: "ping".into(),
                    arguments: "{}".into(),
                }],
                "google",
                "gemini-test",
                Some(serde_json::to_value(&comp_env).unwrap()),
            ),
        ))];
        let comp_body = completions.build_request_body(&comp_opts).unwrap();
        assert_eq!(
            comp_body["messages"][0]["tool_calls"][0]["extra_content"]["google"]
                ["thought_signature"],
            "tsig_9"
        );
    }

    #[tokio::test]
    async fn sse_stream_captures_anthropic_signature_delta_and_redacted_thinking() {
        let sse = concat!(
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"thinking\",\"thinking\":\"\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"step\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"signature_delta\",\"signature\":\"sig_ab\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"signature_delta\",\"signature\":\"cd\"}}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"redacted_thinking\",\"data\":\"opaque_1\"}}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":2,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":2,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );
        let app = Router::new().route(
            "/v1/messages",
            post(move || async move {
                (
                    [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
                    Body::from(sse),
                )
                    .into_response()
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let base_url = format!("http://{addr}");
        let adapter = PiAiRouteAdapter::new(
            Context::root(),
            "anthropic".into(),
            serde_json::from_value(json!({
                "protocol": "anthropic-messages",
                "baseURL": base_url,
                "apiKey": "test-key",
                "models": [{ "id": "claude-test" }]
            }))
            .unwrap(),
            Client::new(),
        )
        .unwrap();
        let mut opts = generate_options("claude-test");
        opts.provider = "anthropic".into();
        let mut stream = adapter.stream(opts).await.unwrap();
        let mut replay = None;
        while let Some(chunk) = stream.next().await {
            if let Ok(StreamChunk::Finish { replay_state, .. }) = chunk {
                replay = replay_state;
            }
        }
        handle.abort();
        let env = replay.unwrap();
        let blocks = env.blocks.unwrap();
        assert_eq!(blocks[0]["thinkingSignature"], "sig_abcd");
        assert_eq!(blocks[1]["thinkingSignature"], "opaque_1");
        assert_eq!(blocks[1]["redacted"], true);
        assert_eq!(blocks[2]["type"], "text");
    }
}
