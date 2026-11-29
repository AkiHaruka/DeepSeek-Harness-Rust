//! DeepSeek catalog and request-local connection types.

use dsh_llm::{ResolvedRetryPolicy, SystemPromptUpdate, ToolUpdate};
use dsh_util::ReasoningEffortId;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ThinkingMode {
    Enabled,
    Disabled,
}

pub const DEFAULT_REQUEST_IMAGE_TARGET_BYTES: u64 = 2 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImagePixelBudget {
    Low,
    Pixels(u64),
}

impl Serialize for ImagePixelBudget {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Low => serializer.serialize_str("low"),
            Self::Pixels(value) => serializer.serialize_u64(*value),
        }
    }
}

impl<'de> Deserialize<'de> for ImagePixelBudget {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Wire {
            Low(String),
            Pixels(u64),
        }
        match Wire::deserialize(deserializer)? {
            Wire::Low(value) if value == "low" => Ok(Self::Low),
            Wire::Pixels(value) => Ok(Self::Pixels(value)),
            Wire::Low(_) => Err(serde::de::Error::custom("imagePixelBudget must be \"low\" or a positive integer")),
        }
    }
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_pixel_budget: Option<ImagePixelBudget>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_target_bytes: Option<u64>,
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
            image_pixel_budget: None,
            image_target_bytes: None,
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
    pub max_request_files_bytes: usize,
    pub max_images_per_request: usize,
    pub file_expires_after_seconds: u64,
    pub file_refresh_margin_seconds: u64,
    pub file_quota_cleanup_batch: usize,
    pub file_upload_concurrency: usize,
    pub file_upload_max_retries: usize,
    pub file_upload_retry_delay_ms: u64,
    pub files_api_timeout_ms: u64,
    pub image_offload_byte_quantum: usize,
    pub inline_image_offload_byte_quantum: usize,
    pub image_offload_count_quantum: usize,
}
