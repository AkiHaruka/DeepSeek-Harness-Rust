//! DeepSeek catalog and request-local connection types.

use dsh_llm::{ResolvedRetryPolicy, SystemPromptUpdate, ToolUpdate};
use dsh_util::ReasoningEffortId;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ThinkingMode {
    Enabled,
    Disabled,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeepSeekCatalogModel {
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u32>,
    #[serde(default = "default_input_modalities")]
    pub input_modalities: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub system_prompt_update: Option<SystemPromptUpdate>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_update: Option<ToolUpdate>,
}

fn default_input_modalities() -> Vec<String> {
    vec!["text".into()]
}

impl Default for DeepSeekCatalogModel {
    fn default() -> Self {
        Self {
            id: String::new(),
            name: None,
            description: None,
            context_window: None,
            max_tokens: None,
            input_modalities: default_input_modalities(),
            system_prompt_update: None,
            tool_update: None,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestDefaults {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thinking: Option<ThinkingMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<ReasoningEffortId>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeepSeekConnectionOptions {
    pub base_url: String,
    pub defaults: RequestDefaults,
    pub max_tokens: u32,
    pub default_context_window: u64,
    pub models: Vec<DeepSeekCatalogModel>,
    pub stream_idle_timeout_ms: u64,
    pub retry_policy: ResolvedRetryPolicy,
    pub max_inline_request_image_bytes: usize,
    pub max_images_per_request: usize,
    pub inline_image_offload_byte_quantum: usize,
    pub image_offload_count_quantum: usize,
}
