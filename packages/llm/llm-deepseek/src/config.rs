//! DeepSeek configuration validation and request-local resolution.

use std::collections::HashMap;

use dsh_llm::{LlmError, ResolvedRetryPolicy, RetryMode, SystemPromptUpdate, ToolUpdate};
use dsh_util::ReasoningEffortId;
use serde::Deserialize;

use crate::defaults::{
    DEFAULT_CONTEXT_WINDOW, DEFAULT_IMAGE_OFFLOAD_BYTE_QUANTUM,
    DEFAULT_IMAGE_OFFLOAD_COUNT_QUANTUM, DEFAULT_INLINE_IMAGE_OFFLOAD_BYTE_QUANTUM,
    DEFAULT_MAX_IMAGES_PER_REQUEST, DEFAULT_MAX_INLINE_REQUEST_IMAGE_BYTES,
};
use crate::file_store::{
    DEFAULT_FILE_EXPIRY_SECONDS, DEFAULT_FILE_QUOTA_CLEANUP_BATCH,
    DEFAULT_FILE_REFRESH_MARGIN_SECONDS, DEFAULT_FILE_UPLOAD_CONCURRENCY,
    DEFAULT_FILE_UPLOAD_MAX_RETRIES, DEFAULT_FILE_UPLOAD_RETRY_DELAY_MS,
    DEFAULT_FILES_API_TIMEOUT_MS, DEFAULT_MAX_REQUEST_FILES_BYTES,
};
use crate::types::{
    DeepSeekCatalogModel, DeepSeekConnectionOptions, ImagePixelBudget, RequestDefaults,
    ThinkingMode, DEFAULT_REQUEST_IMAGE_TARGET_BYTES,
};

pub const OFFICIAL_CONTEXT_WINDOW: u64 = 1_048_576;

pub fn default_models() -> Vec<DeepSeekCatalogModel> {
    vec![
        DeepSeekCatalogModel {
            id: "deepseek-flash".into(),
            name: Some("DeepSeek-V4.1-Flash".into()),
            description: None,
            context_window: Some(OFFICIAL_CONTEXT_WINDOW),
            max_tokens: None,
            input_modalities: vec!["text".into(), "image".into()],
            system_prompt_update: Some(SystemPromptUpdate::InHistory),
            tool_update: Some(ToolUpdate::AdditionOnly),
            image_pixel_budget: None,
            image_target_bytes: Some(DEFAULT_REQUEST_IMAGE_TARGET_BYTES),
        },
        DeepSeekCatalogModel {
            id: "deepseek-v4-pro".into(),
            name: Some("DeepSeek-V4-Pro".into()),
            description: Some(
                "Stronger agentic coding, knowledge, and difficult reasoning; suited to complex or quality-critical tasks at higher cost.".into(),
            ),
            context_window: Some(OFFICIAL_CONTEXT_WINDOW),
            max_tokens: None,
            input_modalities: vec!["text".into()],
            system_prompt_update: None,
            tool_update: None,
            image_pixel_budget: None,
            image_target_bytes: None,
        },
    ]
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct DeepSeekModelOverride {
    pub name: Option<String>,
    pub description: Option<String>,
    pub context_window: Option<u64>,
    pub max_tokens: Option<u32>,
    pub input_modalities: Option<Vec<String>>,
    pub system_prompt_update: Option<SystemPromptUpdate>,
    pub tool_update: Option<ToolUpdate>,
    pub image_pixel_budget: Option<ImagePixelBudget>,
    pub image_target_bytes: Option<u64>,
}

impl DeepSeekModelOverride {
    pub fn validate(&self, model_id: &str) -> Result<(), LlmError> {
        if model_id.is_empty() {
            return Err(invalid("llm-deepseek: modelOverrides keys must be non-empty"));
        }
        if self.context_window.is_some_and(|value| value == 0)
            || self.max_tokens.is_some_and(|value| value == 0)
        {
            return Err(invalid(format!("llm-deepseek: modelOverrides.{model_id} limits must be positive")));
        }
        if let Some(modalities) = &self.input_modalities
            && (modalities.is_empty() || modalities.iter().any(|value| value != "text" && value != "image"))
        {
            return Err(invalid(format!("llm-deepseek: modelOverrides.{model_id}.inputModalities must contain only text or image")));
        }
        if self.image_pixel_budget.is_some_and(|value| value == ImagePixelBudget::Pixels(0)) {
            return Err(invalid(format!("llm-deepseek: modelOverrides.{model_id} imagePixelBudget must be \"low\" or a positive safe integer")));
        }
        if self.image_target_bytes.is_some_and(|value| value == 0 || value > 32 * 1024 * 1024) {
            return Err(invalid(format!("llm-deepseek: modelOverrides.{model_id} imageTargetBytes must be a positive safe integer no greater than 32 MiB")));
        }
        Ok(())
    }

    pub fn apply(&self, model: &mut DeepSeekCatalogModel) -> Result<(), LlmError> {
        if let Some(name) = &self.name { model.name = Some(name.clone()); }
        if let Some(description) = &self.description { model.description = Some(description.clone()); }
        if let Some(value) = self.context_window { model.context_window = Some(value); }
        if let Some(value) = self.max_tokens { model.max_tokens = Some(value); }
        if let Some(value) = &self.input_modalities { model.input_modalities = value.clone(); }
        if let Some(value) = self.system_prompt_update { model.system_prompt_update = Some(value); }
        if let Some(value) = self.tool_update { model.tool_update = Some(value); }
        if let Some(value) = self.image_pixel_budget { model.image_pixel_budget = Some(value); }
        if let Some(value) = self.image_target_bytes { model.image_target_bytes = Some(value); }
        let has_image = model.input_modalities.iter().any(|value| value == "image");
        if !has_image {
            if self.image_pixel_budget.is_none() { model.image_pixel_budget = None; }
            if self.image_target_bytes.is_none() { model.image_target_bytes = None; }
        }
        if !has_image && (model.image_pixel_budget.is_some() || model.image_target_bytes.is_some()) {
            return Err(invalid(format!("llm-deepseek: text-only catalog model \"{}\" cannot declare image request limits", model.id)));
        }
        if has_image && model.image_target_bytes.is_none() {
            model.image_target_bytes = Some(DEFAULT_REQUEST_IMAGE_TARGET_BYTES);
        }
        Ok(())
    }
}

pub fn apply_model_overrides(
    models: &mut [DeepSeekCatalogModel],
    overrides: &HashMap<String, DeepSeekModelOverride>,
) -> Result<(), LlmError> {
    for (id, override_value) in overrides {
        override_value.validate(id)?;
        if let Some(index) = models.iter().position(|model| model.id == *id) {
            let mut candidate = models[index].clone();
            override_value.apply(&mut candidate)?;
            models[index] = candidate;
        }
    }
    Ok(())
}

pub fn unknown_override_errors<'a>(
    overrides: &HashMap<String, DeepSeekModelOverride>,
    known_ids: impl IntoIterator<Item = &'a str>,
) -> Vec<String> {
    let known = known_ids.into_iter().collect::<std::collections::HashSet<_>>();
    overrides.keys().filter(|id| !known.contains(id.as_str())).map(|id| {
        format!("modelOverrides names \"{id}\", which neither the model listing nor the built-in catalog describes")
    }).collect()
}

pub const ACCOUNT_CONFIG_VOLATILE_PATHS: &[&str] = &[
    "baseURL", "thinking", "reasoningEffort", "maxTokens", "defaultContextWindow",
    "streamIdleTimeoutMs", "maxRequestFilesBytes", "maxInlineRequestImageBytes",
    "maxImagesPerRequest", "imageOffloadByteQuantum", "inlineImageOffloadByteQuantum",
    "imageOffloadCountQuantum", "fileUploadConcurrency", "fileUploadMaxRetries",
    "fileUploadRetryDelayMs", "filesApiTimeoutMs", "fileExpiresAfterSeconds",
    "fileRefreshMarginSeconds", "fileQuotaCleanupBatch", "retryPolicy",
    "modelsTimeoutMs", "modelsMaxAgeMs", "modelOverrides",
];

pub fn account_config_schema() -> serde_json::Value {
    use crate::defaults::{
        DEFAULT_FILE_UPLOAD_RETRY_DELAY_MS, DEFAULT_FILES_API_TIMEOUT_MS,
        DEFAULT_IMAGE_OFFLOAD_COUNT_QUANTUM, DEFAULT_IMAGE_OFFLOAD_BYTE_QUANTUM,
        DEFAULT_INLINE_IMAGE_OFFLOAD_BYTE_QUANTUM, DEFAULT_MAX_IMAGES_PER_REQUEST,
        DEFAULT_MAX_INLINE_REQUEST_IMAGE_BYTES, DEFAULT_MAX_TOKENS, DEFAULT_STREAM_IDLE_TIMEOUT_MS,
    };
    use crate::file_store::{
        DEFAULT_FILE_EXPIRY_SECONDS, DEFAULT_FILE_QUOTA_CLEANUP_BATCH,
        DEFAULT_FILE_REFRESH_MARGIN_SECONDS, DEFAULT_FILE_UPLOAD_CONCURRENCY,
        DEFAULT_FILE_UPLOAD_MAX_RETRIES, DEFAULT_MAX_REQUEST_FILES_BYTES,
    };
    serde_json::json!({
        "type": "object",
        "dict": {
            "baseURL": { "type": "string" },
            "thinking": { "type": "string", "enum": ["enabled", "disabled"] },
            "reasoningEffort": { "type": "string", "enum": ["off", "low", "high", "max"] },
            "maxTokens": { "type": "number", "meta": { "default": DEFAULT_MAX_TOKENS } },
            "defaultContextWindow": { "type": "number", "meta": { "default": DEFAULT_CONTEXT_WINDOW } },
            "streamIdleTimeoutMs": { "type": "number", "meta": { "default": DEFAULT_STREAM_IDLE_TIMEOUT_MS } },
            "maxRequestFilesBytes": { "type": "number", "meta": { "default": DEFAULT_MAX_REQUEST_FILES_BYTES } },
            "maxInlineRequestImageBytes": { "type": "number", "meta": { "default": DEFAULT_MAX_INLINE_REQUEST_IMAGE_BYTES } },
            "maxImagesPerRequest": { "type": "number", "meta": { "default": DEFAULT_MAX_IMAGES_PER_REQUEST } },
            "imageOffloadByteQuantum": { "type": "number", "meta": { "default": DEFAULT_IMAGE_OFFLOAD_BYTE_QUANTUM } },
            "inlineImageOffloadByteQuantum": { "type": "number", "meta": { "default": DEFAULT_INLINE_IMAGE_OFFLOAD_BYTE_QUANTUM } },
            "imageOffloadCountQuantum": { "type": "number", "meta": { "default": DEFAULT_IMAGE_OFFLOAD_COUNT_QUANTUM } },
            "fileUploadConcurrency": { "type": "number", "meta": { "default": DEFAULT_FILE_UPLOAD_CONCURRENCY } },
            "fileUploadMaxRetries": { "type": "number", "meta": { "default": DEFAULT_FILE_UPLOAD_MAX_RETRIES } },
            "fileUploadRetryDelayMs": { "type": "number", "meta": { "default": DEFAULT_FILE_UPLOAD_RETRY_DELAY_MS } },
            "filesApiTimeoutMs": { "type": "number", "meta": { "default": DEFAULT_FILES_API_TIMEOUT_MS } },
            "fileExpiresAfterSeconds": { "type": "number", "meta": { "default": DEFAULT_FILE_EXPIRY_SECONDS } },
            "fileRefreshMarginSeconds": { "type": "number", "meta": { "default": DEFAULT_FILE_REFRESH_MARGIN_SECONDS } },
            "fileQuotaCleanupBatch": { "type": "number", "meta": { "default": DEFAULT_FILE_QUOTA_CLEANUP_BATCH } },
            "retryPolicy": { "type": "object" },
            "modelsTimeoutMs": { "type": "number", "meta": { "default": 5_000 } },
            "modelsMaxAgeMs": { "type": "number", "meta": { "default": 600_000 } },
            "modelOverrides": {
                "type": "object", "meta": { "default": {} },
                "dict": {
                    "name": { "type": "string" },
                    "description": { "type": "string" },
                    "contextWindow": { "type": "number" },
                    "maxTokens": { "type": "number" },
                    "imagePixelBudget": { "type": "union", "list": [{ "type": "number" }, { "type": "const", "value": "low" }] },
                    "imageTargetBytes": { "type": "number", "meta": { "min": 1, "max": 32 * 1024 * 1024 } },
                    "inputModalities": { "type": "array", "items": { "type": "string", "enum": ["text", "image"] } },
                    "systemPromptUpdate": { "type": "string", "const": "in-history" },
                    "toolUpdate": { "type": "string", "enum": ["in-history", "addition-only"] }
                }
            }
        }
    })
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct BackoffConfig {
    pub initial_delay_ms: Option<u64>,
    pub max_delay_ms: Option<u64>,
    pub jitter_ratio: Option<f64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "mode", rename_all = "lowercase", deny_unknown_fields)]
pub enum RetryPolicyConfig {
    Normal {
        #[serde(default)]
        max_retries: Option<u32>,
        #[serde(default)]
        retryable_codes: Option<Vec<String>>,
        #[serde(default)]
        backoff: Option<BackoffConfig>,
    },
    Always {
        #[serde(default)]
        backoff: Option<BackoffConfig>,
    },
}

fn invalid(message: impl Into<String>) -> LlmError {
    LlmError::new(message, "INVALID_CONFIG")
}

fn resolve_backoff(backoff: Option<BackoffConfig>) -> Result<(u64, u64, f64), LlmError> {
    let backoff = backoff.unwrap_or_default();
    let initial = backoff.initial_delay_ms.unwrap_or(500);
    let max = backoff.max_delay_ms.unwrap_or(10_000);
    let jitter = backoff.jitter_ratio.unwrap_or(0.1);
    if initial == 0 || max == 0 || initial > max {
        return Err(invalid(
            "llm-deepseek: retry backoff requires 0 < initialDelayMs <= maxDelayMs",
        ));
    }
    if !jitter.is_finite() || !(0.0..=1.0).contains(&jitter) {
        return Err(invalid(
            "llm-deepseek: retry backoff jitterRatio must be between 0 and 1",
        ));
    }
    Ok((initial, max, jitter))
}

fn resolve_retry_policy(
    config: Option<RetryPolicyConfig>,
) -> Result<ResolvedRetryPolicy, LlmError> {
    let Some(config) = config else {
        return Ok(ResolvedRetryPolicy::default());
    };
    let (mode, max_retries, retryable_codes, backoff) = match config {
        RetryPolicyConfig::Normal {
            max_retries,
            retryable_codes,
            backoff,
        } => (
            RetryMode::Normal,
            max_retries.unwrap_or(5),
            retryable_codes.unwrap_or_else(|| ResolvedRetryPolicy::default().retryable_codes),
            backoff,
        ),
        RetryPolicyConfig::Always { backoff } => (RetryMode::Always, 0, Vec::new(), backoff),
    };
    if mode == RetryMode::Normal && retryable_codes.is_empty() {
        return Err(invalid(
            "llm-deepseek: retryableCodes must contain at least one code",
        ));
    }
    let mut unique = std::collections::HashSet::new();
    if retryable_codes
        .iter()
        .any(|code| code.is_empty() || !unique.insert(code.clone()))
    {
        return Err(invalid(
            "llm-deepseek: retryableCodes must contain distinct non-empty strings",
        ));
    }
    let (base_delay_ms, max_delay_ms, jitter_ratio) = resolve_backoff(backoff)?;
    Ok(ResolvedRetryPolicy {
        mode,
        max_retries,
        retryable_codes,
        base_delay_ms,
        max_delay_ms,
        jitter_ratio,
    })
}

fn validate_effort(effort: &ReasoningEffortId) -> Result<(), LlmError> {
    if matches!(effort.as_str(), "off" | "low" | "high" | "max") {
        Ok(())
    } else {
        Err(invalid(format!(
            "llm-deepseek: unsupported reasoning effort {}",
            effort
        )))
    }
}

#[allow(clippy::too_many_arguments)]
pub fn resolve_adapter_options(
    base_url: String,
    thinking: Option<ThinkingMode>,
    reasoning_effort: Option<ReasoningEffortId>,
    max_tokens: u32,
    default_context_window: Option<u64>,
    models: Option<Vec<DeepSeekCatalogModel>>,
    stream_idle_timeout_ms: u64,
    retry_policy: Option<RetryPolicyConfig>,
    max_inline_request_image_bytes: Option<usize>,
    max_images_per_request: Option<usize>,
    inline_image_offload_byte_quantum: Option<usize>,
    image_offload_count_quantum: Option<usize>,
) -> Result<DeepSeekConnectionOptions, LlmError> {
    let parsed_url = url::Url::parse(&base_url)
        .map_err(|_| invalid("llm-deepseek: baseURL must be an absolute HTTP(S) URL"))?;
    if !matches!(parsed_url.scheme(), "http" | "https")
        || !parsed_url.username().is_empty()
        || !parsed_url.password().is_none()
        || parsed_url.query().is_some()
        || parsed_url.fragment().is_some()
    {
        return Err(invalid(
            "llm-deepseek: baseURL must be an HTTP(S) root without credentials, query, or fragment",
        ));
    }
    if max_tokens == 0 {
        return Err(invalid("llm-deepseek: maxTokens must be positive"));
    }
    let default_context_window = default_context_window.unwrap_or(DEFAULT_CONTEXT_WINDOW);
    if default_context_window == 0 {
        return Err(invalid(
            "llm-deepseek: defaultContextWindow must be positive",
        ));
    }
    if stream_idle_timeout_ms == 0 {
        return Err(invalid(
            "llm-deepseek: streamIdleTimeoutMs must be positive",
        ));
    }
    if thinking == Some(ThinkingMode::Disabled)
        && reasoning_effort
            .as_ref()
            .is_some_and(|effort| effort.as_str() != "off")
    {
        return Err(invalid(
            "llm-deepseek: only reasoningEffort \"off\" is valid when thinking is disabled",
        ));
    }
    if let Some(effort) = &reasoning_effort {
        validate_effort(effort)?;
    }
    let mut seen = std::collections::HashSet::new();
    let mut models = models.unwrap_or_else(default_models);
    for model in &mut models {
        if model.id.is_empty() || !seen.insert(model.id.clone()) {
            return Err(invalid(
                "llm-deepseek: catalog model ids must be non-empty and distinct",
            ));
        }
        if model.context_window.is_some_and(|value| value == 0)
            || model.max_tokens.is_some_and(|value| value == 0)
        {
            return Err(invalid(format!(
                "llm-deepseek: model \"{}\" limits must be positive",
                model.id
            )));
        }
        let mut modalities = std::collections::HashSet::new();
        if model.input_modalities.is_empty()
            || model.input_modalities.iter().any(|modality| {
                (modality != "text" && modality != "image") || !modalities.insert(modality.as_str())
            })
        {
            return Err(invalid(format!(
                "llm-deepseek: model \"{}\" has invalid input modalities",
                model.id
            )));
        }
        let has_image = model.input_modalities.iter().any(|value| value == "image");
        if !has_image && (model.image_pixel_budget.is_some() || model.image_target_bytes.is_some()) {
            return Err(invalid(format!("llm-deepseek: text-only catalog model \"{}\" cannot declare image request limits", model.id)));
        }
        if model.image_pixel_budget.is_some_and(|value| value == ImagePixelBudget::Pixels(0)) {
            return Err(invalid(format!("llm-deepseek: catalog model \"{}\" imagePixelBudget must be \"low\" or a positive safe integer", model.id)));
        }
        if model.image_target_bytes.is_some_and(|value| value == 0 || value > 32 * 1024 * 1024) {
            return Err(invalid(format!("llm-deepseek: catalog model \"{}\" imageTargetBytes must be a positive safe integer no greater than 32 MiB", model.id)));
        }
        if has_image && model.image_target_bytes.is_none() {
            model.image_target_bytes = Some(DEFAULT_REQUEST_IMAGE_TARGET_BYTES);
        }
    }
    let max_inline_request_image_bytes =
        max_inline_request_image_bytes.unwrap_or(DEFAULT_MAX_INLINE_REQUEST_IMAGE_BYTES);
    let max_images_per_request = max_images_per_request.unwrap_or(DEFAULT_MAX_IMAGES_PER_REQUEST);
    let inline_image_offload_byte_quantum =
        inline_image_offload_byte_quantum.unwrap_or(DEFAULT_INLINE_IMAGE_OFFLOAD_BYTE_QUANTUM);
    let image_offload_count_quantum =
        image_offload_count_quantum.unwrap_or(DEFAULT_IMAGE_OFFLOAD_COUNT_QUANTUM);
    if max_inline_request_image_bytes == 0
        || max_images_per_request == 0
        || inline_image_offload_byte_quantum == 0
        || image_offload_count_quantum == 0
    {
        return Err(invalid(
            "llm-deepseek: image budgets and offload quanta must be positive",
        ));
    }
    Ok(DeepSeekConnectionOptions {
        base_url,
        defaults: RequestDefaults {
            thinking,
            reasoning_effort,
        },
        max_tokens,
        default_context_window,
        models,
        stream_idle_timeout_ms,
        retry_policy: resolve_retry_policy(retry_policy)?,
        max_inline_request_image_bytes,
        max_request_files_bytes: DEFAULT_MAX_REQUEST_FILES_BYTES,
        image_offload_byte_quantum: DEFAULT_IMAGE_OFFLOAD_BYTE_QUANTUM,
        max_images_per_request,
        file_expires_after_seconds: DEFAULT_FILE_EXPIRY_SECONDS,
        file_refresh_margin_seconds: DEFAULT_FILE_REFRESH_MARGIN_SECONDS,
        file_quota_cleanup_batch: DEFAULT_FILE_QUOTA_CLEANUP_BATCH,
        file_upload_concurrency: DEFAULT_FILE_UPLOAD_CONCURRENCY,
        file_upload_max_retries: DEFAULT_FILE_UPLOAD_MAX_RETRIES,
        file_upload_retry_delay_ms: DEFAULT_FILE_UPLOAD_RETRY_DELAY_MS,
        files_api_timeout_ms: DEFAULT_FILES_API_TIMEOUT_MS,
        inline_image_offload_byte_quantum,
        image_offload_count_quantum,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn account_schema_exposes_supported_fields_without_models() {
        let schema = account_config_schema();
        let fields = schema["dict"].as_object().unwrap();
        assert!(!fields.contains_key("models"));
        assert!(!fields.contains_key("apiKey"));
        assert!(fields.contains_key("modelOverrides"));
        assert!(fields.contains_key("modelsTimeoutMs"));
        assert!(ACCOUNT_CONFIG_VOLATILE_PATHS.contains(&"modelOverrides"));
        assert_eq!(fields["modelsTimeoutMs"]["meta"]["default"], 5_000);
        assert_eq!(fields["modelsMaxAgeMs"]["meta"]["default"], 600_000);
        let override_fields = fields["modelOverrides"]["dict"].as_object().unwrap();
        assert!(override_fields.contains_key("imagePixelBudget"));
        assert!(override_fields.contains_key("imageTargetBytes"));
        assert!(override_fields["imagePixelBudget"].get("meta").is_none());
    }

    #[test]
    fn image_overrides_project_and_text_only_drops_inherited_limits() {
        let mut models = default_models();
        let overrides = HashMap::from([(
            "deepseek-flash".to_string(),
            DeepSeekModelOverride {
                image_pixel_budget: Some(ImagePixelBudget::Pixels(4096)),
                image_target_bytes: Some(1024),
                ..Default::default()
            },
        )]);
        apply_model_overrides(&mut models, &overrides).unwrap();
        assert_eq!(models[0].image_pixel_budget, Some(ImagePixelBudget::Pixels(4096)));
        assert_eq!(models[0].image_target_bytes, Some(1024));
        assert_eq!(serde_json::to_value(ImagePixelBudget::Low).unwrap(), "low");
        assert_eq!(serde_json::from_value::<ImagePixelBudget>(serde_json::json!(4096)).unwrap(), ImagePixelBudget::Pixels(4096));
        let overrides = HashMap::from([(
            "deepseek-flash".to_string(),
            DeepSeekModelOverride { input_modalities: Some(vec!["text".into()]), ..Default::default() },
        )]);
        apply_model_overrides(&mut models, &overrides).unwrap();
        assert_eq!(models[0].image_pixel_budget, None);
        assert_eq!(models[0].image_target_bytes, None);
        let invalid = DeepSeekModelOverride { image_target_bytes: Some(32 * 1024 * 1024 + 1), ..Default::default() };
        assert_eq!(invalid.validate("deepseek-flash").unwrap_err().code, "INVALID_CONFIG");
    }

    #[test]
    fn unknown_override_diagnostic_matches_upstream() {
        let overrides = HashMap::from([(
            "missing-model".to_string(),
            DeepSeekModelOverride::default(),
        )]);
        assert_eq!(unknown_override_errors(&overrides, ["deepseek-flash"]), vec![
            "modelOverrides names \"missing-model\", which neither the model listing nor the built-in catalog describes"
        ]);
    }

    #[test]
    fn model_overrides_validate_and_project_supported_fields() {
        let mut models = default_models();
        let overrides = HashMap::from([(
            "deepseek-flash".to_string(),
            DeepSeekModelOverride {
                name: Some("Account Flash".into()),
                context_window: Some(123),
                input_modalities: Some(vec!["text".into()]),
                ..Default::default()
            },
        )]);
        apply_model_overrides(&mut models, &overrides).unwrap();
        assert_eq!(models[0].name.as_deref(), Some("Account Flash"));
        assert_eq!(models[0].context_window, Some(123));
        assert_eq!(models[0].input_modalities, vec!["text"]);
        let invalid = DeepSeekModelOverride { input_modalities: Some(vec!["audio".into()]), ..Default::default() };
        assert_eq!(invalid.validate("deepseek-flash").unwrap_err().code, "INVALID_CONFIG");
    }

    #[test]
    fn defaults_use_high_thinking_and_official_catalog() {
        let options = resolve_adapter_options(
            "https://api.deepseek.com/anthropic".into(),
            None,
            None,
            crate::defaults::DEFAULT_MAX_TOKENS,
            None,
            None,
            crate::defaults::DEFAULT_STREAM_IDLE_TIMEOUT_MS,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap();
        assert_eq!(options.default_context_window, 1_000_000);
        assert_eq!(
            options.models[0].system_prompt_update,
            Some(SystemPromptUpdate::InHistory)
        );
        assert_eq!(
            options.models[0].tool_update,
            Some(ToolUpdate::AdditionOnly)
        );
        assert_eq!(options.retry_policy.max_delay_ms, 10_000);
    }

    #[test]
    fn retry_policy_supports_custom_codes_and_always_mode() {
        let normal = resolve_retry_policy(Some(RetryPolicyConfig::Normal {
            max_retries: Some(2),
            retryable_codes: Some(vec!["SERVER".into()]),
            backoff: Some(BackoffConfig {
                initial_delay_ms: Some(100),
                max_delay_ms: Some(1000),
                jitter_ratio: Some(0.0),
            }),
        }))
        .unwrap();
        assert!(normal.allows("SERVER"));
        assert!(!normal.allows("RATE_LIMIT"));
        assert_eq!(normal.base_delay_ms, 100);
        let always =
            resolve_retry_policy(Some(RetryPolicyConfig::Always { backoff: None })).unwrap();
        assert_eq!(always.mode, RetryMode::Always);
        assert!(always.allows("CONTENT_REFUSED"));
    }

    #[test]
    fn rejects_invalid_base_url() {
        let error = resolve_adapter_options(
            "file:///tmp/deepseek".into(),
            None,
            None,
            crate::defaults::DEFAULT_MAX_TOKENS,
            None,
            None,
            crate::defaults::DEFAULT_STREAM_IDLE_TIMEOUT_MS,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap_err();
        assert_eq!(error.code, "INVALID_CONFIG");
    }

    #[test]
    fn disabled_thinking_rejects_non_off_default() {
        let error = resolve_adapter_options(
            "https://api.deepseek.com/anthropic".into(),
            Some(ThinkingMode::Disabled),
            Some(ReasoningEffortId::new("high")),
            crate::defaults::DEFAULT_MAX_TOKENS,
            None,
            None,
            crate::defaults::DEFAULT_STREAM_IDLE_TIMEOUT_MS,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap_err();
        assert_eq!(error.code, "INVALID_CONFIG");
    }
}
