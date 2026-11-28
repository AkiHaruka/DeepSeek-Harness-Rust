//! DeepSeek configuration validation and request-local resolution.

use dsh_llm::{LlmError, ResolvedRetryPolicy, RetryMode, SystemPromptUpdate, ToolUpdate};
use dsh_util::ReasoningEffortId;
use serde::Deserialize;

use crate::defaults::{
    DEFAULT_CONTEXT_WINDOW, DEFAULT_IMAGE_OFFLOAD_COUNT_QUANTUM,
    DEFAULT_INLINE_IMAGE_OFFLOAD_BYTE_QUANTUM, DEFAULT_MAX_IMAGES_PER_REQUEST,
    DEFAULT_MAX_INLINE_REQUEST_IMAGE_BYTES,
};
use crate::types::{
    DeepSeekCatalogModel, DeepSeekConnectionOptions, RequestDefaults, ThinkingMode,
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
        },
    ]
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
    let models = models.unwrap_or_else(default_models);
    for model in &models {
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
        max_images_per_request,
        inline_image_offload_byte_quantum,
        image_offload_count_quantum,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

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
