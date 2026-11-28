//! DeepSeek Messages API adapter (`deepseek-official`) aligned with `@deepseek-ai/dsh-llm-deepseek`.

pub mod serialize;
pub mod translate;

use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::runtime::StreamResult;
use dsh_llm::{
    LlmAdapter, LlmError, LlmModelContext, LlmModelInfo, LlmProviderInfo, LlmResolvedModelInfo,
    LlmRuntime, ResolvedRetryPolicy, SystemPromptUpdate, ToolUpdate,
};
use dsh_util::ProviderRequestId;
use futures::StreamExt;
use reqwest::header::HeaderMap;
use reqwest::Client;
use serde::Deserialize;

pub const PUBLIC_BASE_URL: &str = "https://api.deepseek.com/anthropic";
pub const OFFICIAL_CONTEXT_WINDOW: u64 = 1_048_576;
pub const DEFAULT_MAX_TOKENS: u32 = 256_000;
pub const DEFAULT_STREAM_IDLE_TIMEOUT_MS: u64 = 300_000;
pub const MESSAGES_TOOL_CHANGES_BETA: &str = "mid-conversation-tool-changes-2026-07-01";

pub fn messages_api_root(base_url: &str) -> String {
    let trimmed = base_url.trim_end_matches('/');
    if trimmed.ends_with("/v1") {
        trimmed.to_string()
    } else {
        format!("{trimmed}/v1")
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeepSeekAdapterConfig {
    #[serde(default = "default_provider_id")]
    pub provider: String,
    pub base_url: Option<String>,
    pub api_key: Option<String>,
    #[serde(default = "default_max_tokens")]
    pub max_tokens: u32,
    #[serde(default = "default_idle_timeout_ms")]
    pub stream_idle_timeout_ms: u64,
}

impl Default for DeepSeekAdapterConfig {
    fn default() -> Self {
        Self {
            provider: default_provider_id(),
            base_url: None,
            api_key: None,
            max_tokens: DEFAULT_MAX_TOKENS,
            stream_idle_timeout_ms: DEFAULT_STREAM_IDLE_TIMEOUT_MS,
        }
    }
}

fn default_provider_id() -> String {
    "deepseek-official".to_string()
}

fn default_max_tokens() -> u32 {
    DEFAULT_MAX_TOKENS
}

fn default_idle_timeout_ms() -> u64 {
    DEFAULT_STREAM_IDLE_TIMEOUT_MS
}

pub struct DeepSeekAdapter {
    provider_id: String,
    base_url: String,
    api_key: Option<String>,
    credentials: Option<Arc<dsh_credentials::CredentialsService>>,
    max_tokens: u32,
    stream_idle_timeout_ms: u64,
    client: Client,
}

impl DeepSeekAdapter {
    pub fn from_config(cfg: DeepSeekAdapterConfig) -> Self {
        let base_url = cfg
            .base_url
            .or_else(|| {
                std::env::var("DEEPSEEK_BASE_URL")
                    .ok()
                    .filter(|s| !s.trim().is_empty())
            })
            .unwrap_or_else(|| PUBLIC_BASE_URL.to_string());
        Self {
            provider_id: cfg.provider,
            base_url,
            api_key: cfg.api_key,
            credentials: None,
            max_tokens: cfg.max_tokens,
            stream_idle_timeout_ms: cfg.stream_idle_timeout_ms,
            client: Client::new(),
        }
    }

    pub fn with_credentials(
        mut self,
        credentials: Option<Arc<dsh_credentials::CredentialsService>>,
    ) -> Self {
        self.credentials = credentials;
        self
    }

    fn resolve_api_key(&self) -> Result<String, LlmError> {
        if let Some(ref k) = self.api_key
            && !k.trim().is_empty()
        {
            return Ok(k.clone());
        }
        if let Some(ref creds) = self.credentials
            && let Some(resolved) = creds.resolve("DEEPSEEK_API_KEY")
            && !resolved.value.trim().is_empty()
        {
            return Ok(resolved.value);
        }
        std::env::var("DEEPSEEK_API_KEY")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                LlmError::new(
                    "DEEPSEEK_API_KEY is not set; configure it in env, .env, or .credentials.yaml",
                    "AUTH",
                )
            })
    }
}

/// Normalize HTTP error response and headers into `LlmError` (aligned with `transport.ts`).
pub fn classify_http_error(status: u16, headers: &HeaderMap, body_text: &str) -> LlmError {
    let raw: serde_json::Value = serde_json::from_str(body_text).unwrap_or(serde_json::Value::Null);
    let err_obj = raw.get("error");
    let err_type = err_obj
        .and_then(|e| e.get("type"))
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let err_code = err_obj
        .and_then(|e| e.get("code"))
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let err_msg = err_obj
        .and_then(|e| e.get("message"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .unwrap_or_else(|| {
            if body_text.trim().is_empty() {
                format!("DeepSeek Messages request failed ({status})")
            } else {
                format!("DeepSeek Messages HTTP {status}: {body_text}")
            }
        });

    let detail = format!("{err_type} {err_code} {err_msg}").to_lowercase();
    let code = if status == 401
        || status == 403
        || matches!(err_type, "authentication_error" | "permission_error")
    {
        "AUTH".to_string()
    } else if status == 402
        || detail.contains("quota")
        || detail.contains("insufficient_balance")
    {
        "QUOTA".to_string()
    } else if status == 429 || err_type == "rate_limit_error" {
        "RATE_LIMIT".to_string()
    } else if detail.contains("context")
        && (detail.contains("length") || detail.contains("window") || detail.contains("exceeded"))
    {
        "CONTEXT_WINDOW_EXCEEDED".to_string()
    } else if status == 400 || status == 413 || err_type == "invalid_request_error" {
        "INVALID_REQUEST".to_string()
    } else if status >= 500 || matches!(err_type, "api_error" | "overloaded_error") {
        "SERVER".to_string()
    } else {
        format!("HTTP_{status}")
    };

    let retry_after_ms = headers
        .get("retry-after")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<f64>().ok())
        .filter(|&secs| secs.is_finite() && secs > 0.0)
        .map(|secs| (secs * 1000.0) as u64);

    let request_id = headers
        .get("request-id")
        .or_else(|| headers.get("x-request-id"))
        .or_else(|| headers.get("x-deepseek-request-id"))
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty())
        .map(ProviderRequestId::new);

    LlmError {
        code,
        message: err_msg,
        status: Some(status),
        provider_retry_after_ms: retry_after_ms,
        request_id,
    }
}

impl LlmAdapter for DeepSeekAdapter {
    fn info(&self) -> LlmProviderInfo {
        LlmProviderInfo {
            id: self.provider_id.clone(),
            name: "DeepSeek".to_string(),
        }
    }

    fn retry_policy(&self) -> Option<ResolvedRetryPolicy> {
        Some(ResolvedRetryPolicy::default())
    }

    fn list_models<'a>(&'a self) -> BoxFuture<'a, Result<Vec<LlmModelInfo>, LlmError>> {
        Box::pin(async move {
            Ok(vec![
                LlmModelInfo {
                    provider: self.provider_id.clone(),
                    id: "deepseek-flash".to_string(),
                    name: "DeepSeek-V4.1-Flash".to_string(),
                    description: None,
                    input_modalities: Some(vec!["text".into(), "image".into()]),
                },
                LlmModelInfo {
                    provider: self.provider_id.clone(),
                    id: "deepseek-v4-pro".to_string(),
                    name: "DeepSeek-V4-Pro".to_string(),
                    description: Some(
                        "Stronger agentic coding, knowledge, and difficult reasoning.".into(),
                    ),
                    input_modalities: None,
                },
                LlmModelInfo {
                    provider: self.provider_id.clone(),
                    id: "deepseek-chat".to_string(),
                    name: "DeepSeek Chat".to_string(),
                    description: None,
                    input_modalities: Some(vec!["text".into()]),
                },
                LlmModelInfo {
                    provider: self.provider_id.clone(),
                    id: "deepseek-reasoner".to_string(),
                    name: "DeepSeek Reasoner".to_string(),
                    description: None,
                    input_modalities: Some(vec!["text".into()]),
                },
            ])
        })
    }

    fn resolve_model<'a>(
        &'a self,
        model: &'a str,
    ) -> BoxFuture<'a, Result<LlmResolvedModelInfo, LlmError>> {
        let model_id = model.to_string();
        Box::pin(async move {
            let is_flash = model_id == "deepseek-flash";
            Ok(LlmResolvedModelInfo {
                provider: self.provider_id.clone(),
                id: model_id.clone(),
                name: model_id,
                context: Some(LlmModelContext {
                    context_window: OFFICIAL_CONTEXT_WINDOW,
                }),
                default_max_tokens: Some(self.max_tokens),
                system_prompt_update: if is_flash {
                    Some(SystemPromptUpdate::InHistory)
                } else {
                    None
                },
                tool_update: if is_flash {
                    Some(ToolUpdate::AdditionOnly)
                } else {
                    None
                },
            })
        })
    }

    fn stream<'a>(&'a self, options: dsh_llm::GenerateOptions) -> BoxFuture<'a, StreamResult> {
        Box::pin(async move {
            let api_key = self.resolve_api_key()?;
            let url = format!("{}/messages", messages_api_root(&self.base_url));
            let body = serialize::serialize(&options, self.max_tokens)?;
            let cancel = options.cancel.clone();
            let model_id = options.model.clone();
            let idle_timeout_ms = self.stream_idle_timeout_ms;

            let mut req = self
                .client
                .post(&url)
                .header("x-api-key", api_key)
                .header("anthropic-version", "2023-06-01")
                .header("accept", "text/event-stream")
                .header("content-type", "application/json");

            if serialize::has_tool_changes(&body) {
                req = req.header("anthropic-beta", MESSAGES_TOOL_CHANGES_BETA);
            }

            let resp = tokio::select! {
                _ = cancel.cancelled() => {
                    return Err(LlmError::new("DeepSeek Messages request aborted", "ABORTED"));
                }
                res = req.json(&body).send() => {
                    res.map_err(|e| LlmError::new(format!("DeepSeek HTTP request failed: {e}"), "TRANSPORT"))?
                }
            };

            let status = resp.status();
            if !status.is_success() {
                let headers = resp.headers().clone();
                let text = resp.text().await.unwrap_or_default();
                return Err(classify_http_error(status.as_u16(), &headers, &text));
            }

            let byte_stream = resp.bytes_stream().map(|r| {
                r.map_err(|e| LlmError::new(format!("stream read error: {e}"), "TRANSPORT"))
            });
            let chunk_stream = translate::translate_sse_stream(
                byte_stream,
                model_id,
                cancel,
                idle_timeout_ms,
            );
            Ok(Box::pin(chunk_stream) as dsh_llm::runtime::ChunkStream)
        })
    }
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

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        config: serde_json::Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: DeepSeekAdapterConfig = if config.is_null() {
                DeepSeekAdapterConfig::default()
            } else {
                serde_json::from_value(config).unwrap_or_default()
            };
            let runtime = ctx
                .get::<LlmRuntime>()
                .ok_or_else(|| anyhow::anyhow!("llm service not available"))?;
            let credentials = ctx
                .get_named("credentials")
                .and_then(|v| v.downcast::<dsh_credentials::CredentialsService>().ok());
            let adapter = Arc::new(DeepSeekAdapter::from_config(cfg).with_credentials(credentials));
            let disposer = runtime.register_adapter(adapter)?;
            ctx.effect(move || {
                disposer.dispose();
            });
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::HeaderValue;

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
}
