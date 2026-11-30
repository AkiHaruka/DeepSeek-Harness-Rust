use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ChatTemplateKwargValue {
    String(String),
    Number(f64),
    Boolean(bool),
    Null,
    Variable(ChatTemplateVariable),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ChatTemplateVariable {
    #[serde(rename = "$var")]
    pub variable: ThinkingVariable,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub omit_when_off: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ThinkingVariable {
    #[serde(rename = "thinking.enabled")]
    Enabled,
    #[serde(rename = "thinking.effort")]
    Effort,
    #[serde(rename = "thinking.budget")]
    Budget,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenRouterRouting {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_fallbacks: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub require_parameters: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_collection: Option<DataCollection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zdr: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enforce_distillable_text: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub only: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ignore: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quantizations: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sort: Option<RoutingSort>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_price: Option<RoutingPrice>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preferred_min_throughput: Option<RoutingThreshold>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preferred_max_latency: Option<RoutingThreshold>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DataCollection {
    #[serde(rename = "deny")]
    Deny,
    #[serde(rename = "allow")]
    Allow,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RoutingSort {
    Name(String),
    Options(RoutingSortOptions),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutingSortOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
    #[serde(default, skip_serializing_if = "NullableString::is_missing")]
    pub partition: NullableString,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub enum NullableString {
    #[default]
    Missing,
    Null,
    Value(String),
}
impl NullableString {
    fn is_missing(value: &Self) -> bool {
        matches!(value, Self::Missing)
    }
}
impl Serialize for NullableString {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Missing | Self::Null => serializer.serialize_none(),
            Self::Value(value) => serializer.serialize_str(value),
        }
    }
}
impl<'de> Deserialize<'de> for NullableString {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(match Option::<String>::deserialize(deserializer)? {
            Some(value) => Self::Value(value),
            None => Self::Null,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutingPrice {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt: Option<NumberOrString>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completion: Option<NumberOrString>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<NumberOrString>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audio: Option<NumberOrString>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request: Option<NumberOrString>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum NumberOrString {
    Number(f64),
    String(String),
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RoutingThreshold {
    Number(f64),
    Percentiles(RoutingPercentiles),
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutingPercentiles {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p50: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p75: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p90: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p99: Option<f64>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct VercelGatewayRouting {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub only: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct PiAiCompatProfile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_store: Option<bool>,
    pub supports_developer_role: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_reasoning_effort: Option<bool>,
    pub supports_usage_in_streaming: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_finish_reason: Option<bool>,
    pub max_tokens_field: Option<MaxTokensField>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requires_tool_result_name: Option<bool>,
    pub requires_assistant_after_tool_result: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requires_thinking_as_text: Option<bool>,
    pub requires_reasoning_content_on_assistant_messages: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_format: Option<ThinkingFormat>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chat_template_kwargs: Option<BTreeMap<String, ChatTemplateKwargValue>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chat_template_args: Option<BTreeMap<String, ChatTemplateKwargValue>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_thinking_token_budget: Option<bool>,
    pub thinking_token_budget_field: Option<ThinkingTokenBudgetField>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vllm_priority: Option<serde_json::Number>,
    pub supports_max_output_tokens: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_strict_mode: Option<bool>,
    pub cache_control_format: Option<AnthropicLiteral>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_long_cache_retention: Option<bool>,
    pub supports_eager_tool_input_streaming: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_cache_control_on_tools: Option<bool>,
    pub supports_temperature: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub force_adaptive_thinking: Option<bool>,
    pub allow_empty_signature: Option<bool>,
    pub supports_strict_tools: Option<bool>,
    /// Original entries, including unknown, withheld and valueless keys, retained
    /// for the upstream diagnostics before any protocol is resolved.
    #[serde(skip)]
    raw: Vec<(String, Value)>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PiAiCompatProfileFields {
    #[serde(default)]
    supports_store: Option<bool>,
    #[serde(default)]
    supports_developer_role: Option<bool>,
    #[serde(default)]
    supports_reasoning_effort: Option<bool>,
    #[serde(default)]
    supports_usage_in_streaming: Option<bool>,
    #[serde(default)]
    supports_finish_reason: Option<bool>,
    #[serde(default)]
    max_tokens_field: Option<MaxTokensField>,
    #[serde(default)]
    requires_tool_result_name: Option<bool>,
    #[serde(default)]
    requires_assistant_after_tool_result: Option<bool>,
    #[serde(default)]
    requires_thinking_as_text: Option<bool>,
    #[serde(default)]
    requires_reasoning_content_on_assistant_messages: Option<bool>,
    #[serde(default)]
    thinking_format: Option<ThinkingFormat>,
    #[serde(default)]
    chat_template_kwargs: Option<BTreeMap<String, ChatTemplateKwargValue>>,
    #[serde(default)]
    chat_template_args: Option<BTreeMap<String, ChatTemplateKwargValue>>,
    #[serde(default)]
    supports_thinking_token_budget: Option<bool>,
    #[serde(default)]
    thinking_token_budget_field: Option<ThinkingTokenBudgetField>,
    #[serde(default)]
    vllm_priority: Option<serde_json::Number>,
    #[serde(default)]
    supports_max_output_tokens: Option<bool>,
    #[serde(default)]
    supports_strict_mode: Option<bool>,
    #[serde(default)]
    cache_control_format: Option<AnthropicLiteral>,
    #[serde(default)]
    supports_long_cache_retention: Option<bool>,
    #[serde(default)]
    supports_eager_tool_input_streaming: Option<bool>,
    #[serde(default)]
    supports_cache_control_on_tools: Option<bool>,
    #[serde(default)]
    supports_temperature: Option<bool>,
    #[serde(default)]
    force_adaptive_thinking: Option<bool>,
    #[serde(default)]
    allow_empty_signature: Option<bool>,
    #[serde(default)]
    supports_strict_tools: Option<bool>,
}

impl<'de> Deserialize<'de> for PiAiCompatProfile {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        let object = value
            .as_object()
            .ok_or_else(|| serde::de::Error::custom("compat must be an object"))?;
        let raw = object
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        let known = object
            .iter()
            .filter(|(key, _)| PROFILE_FIELDS.contains(&key.as_str()))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        let fields: PiAiCompatProfileFields =
            serde_json::from_value(Value::Object(known)).map_err(serde::de::Error::custom)?;
        Ok(Self {
            supports_store: fields.supports_store,
            supports_developer_role: fields.supports_developer_role,
            supports_reasoning_effort: fields.supports_reasoning_effort,
            supports_usage_in_streaming: fields.supports_usage_in_streaming,
            supports_finish_reason: fields.supports_finish_reason,
            max_tokens_field: fields.max_tokens_field,
            requires_tool_result_name: fields.requires_tool_result_name,
            requires_assistant_after_tool_result: fields.requires_assistant_after_tool_result,
            requires_thinking_as_text: fields.requires_thinking_as_text,
            requires_reasoning_content_on_assistant_messages: fields
                .requires_reasoning_content_on_assistant_messages,
            thinking_format: fields.thinking_format,
            chat_template_kwargs: fields.chat_template_kwargs,
            chat_template_args: fields.chat_template_args,
            supports_thinking_token_budget: fields.supports_thinking_token_budget,
            thinking_token_budget_field: fields.thinking_token_budget_field,
            vllm_priority: fields.vllm_priority,
            supports_max_output_tokens: fields.supports_max_output_tokens,
            supports_strict_mode: fields.supports_strict_mode,
            cache_control_format: fields.cache_control_format,
            supports_long_cache_retention: fields.supports_long_cache_retention,
            supports_eager_tool_input_streaming: fields.supports_eager_tool_input_streaming,
            supports_cache_control_on_tools: fields.supports_cache_control_on_tools,
            supports_temperature: fields.supports_temperature,
            force_adaptive_thinking: fields.force_adaptive_thinking,
            allow_empty_signature: fields.allow_empty_signature,
            supports_strict_tools: fields.supports_strict_tools,
            raw,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RoutingCost {
    pub input: serde_json::Number,
    pub output: serde_json::Number,
    #[serde(rename = "cacheRead")]
    pub cache_read: serde_json::Number,
    #[serde(rename = "cacheWrite")]
    pub cache_write: serde_json::Number,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tiers: Option<Vec<RoutingCostTier>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RoutingCostTier {
    pub input: serde_json::Number,
    pub output: serde_json::Number,
    pub cache_read: serde_json::Number,
    pub cache_write: serde_json::Number,
    pub input_tokens_above: serde_json::Number,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AnthropicAllowedFallbackModel {
    pub provider: String,
    pub model: String,
    pub cost: RoutingCost,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PiAiModelCompat {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_store: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_developer_role: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_reasoning_effort: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_usage_in_streaming: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_finish_reason: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens_field: Option<MaxTokensField>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requires_tool_result_name: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requires_assistant_after_tool_result: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requires_thinking_as_text: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requires_reasoning_content_on_assistant_messages: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_format: Option<ThinkingFormat>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chat_template_kwargs: Option<BTreeMap<String, ChatTemplateKwargValue>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chat_template_args: Option<BTreeMap<String, ChatTemplateKwargValue>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_router_routing: Option<OpenRouterRouting>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vercel_gateway_routing: Option<VercelGatewayRouting>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zai_tool_stream: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_token_budget_field: Option<ThinkingTokenBudgetField>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_thinking_token_budget: Option<bool>,
    #[serde(
        rename = "supportsOpenAIGrammarTools",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub supports_open_ai_grammar_tools: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_mid_convo_system_messages: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_mid_convo_tool_additions: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_strict_mode: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_control_format: Option<AnthropicLiteral>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub send_session_affinity_headers: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_affinity_format: Option<SessionAffinityFormat>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_long_cache_retention: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vllm_priority: Option<serde_json::Number>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_additional_tools: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_tool_search: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_explicit_prompt_cache_mode: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_mid_convo_effort: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_max_output_tokens: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_eager_tool_input_streaming: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_cache_control_on_tools: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_temperature: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub force_adaptive_thinking: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_empty_signature: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_strict_tools: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_mid_convo_tool_changes: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_fallback_models: Option<Vec<AnthropicAllowedFallbackModel>>,
}

impl PiAiModelCompat {
    pub fn from_value(value: Value) -> Result<Self, serde_json::Error> {
        serde_json::from_value(value)
    }
    pub fn to_value(&self) -> Value {
        serde_json::to_value(self).expect("validated compat serializes")
    }
    pub fn get(&self, field: &str) -> Option<Value> {
        self.to_value().get(field).cloned()
    }
    pub fn from_profile(profile: &PiAiCompatProfile) -> Self {
        Self::from_value(profile.to_value()).expect("profile fields are part of model compat")
    }
    pub fn to_profile(&self) -> PiAiCompatProfile {
        let value = self.to_value();
        let filtered = value
            .as_object()
            .into_iter()
            .flat_map(|object| object.iter())
            .filter(|(field, _)| PROFILE_FIELDS.contains(&field.as_str()))
            .map(|(field, value)| (field.clone(), value.clone()))
            .collect();
        PiAiCompatProfile::from_value(Value::Object(filtered)).expect("profile subset is typed")
    }
    pub fn merge(&self, overlay: &Self) -> Self {
        let mut merged = self.to_value().as_object().cloned().unwrap_or_default();
        if let Some(values) = overlay.to_value().as_object() {
            for (field, value) in values {
                merged.insert(field.clone(), value.clone());
            }
        }
        Self::from_value(Value::Object(merged)).expect("merged compat remains typed")
    }
    pub fn merge_profile(&self, overlay: &PiAiCompatProfile) -> Self {
        self.merge(&Self::from_profile(overlay))
    }
    pub fn filter_for_api(&self, api: &str) -> Self {
        let allowed = offered_fields(api);
        let filtered = self
            .to_value()
            .as_object()
            .into_iter()
            .flat_map(|object| object.iter())
            .filter(|(field, _)| allowed.contains(&field.as_str()))
            .map(|(field, value)| (field.clone(), value.clone()))
            .collect();
        Self::from_value(Value::Object(filtered)).expect("filtered compat remains typed")
    }
    pub fn is_empty(&self) -> bool {
        self.to_value()
            .as_object()
            .is_none_or(|object| object.is_empty())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MaxTokensField {
    #[serde(rename = "max_completion_tokens")]
    MaxCompletionTokens,
    #[serde(rename = "max_tokens")]
    MaxTokens,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ThinkingTokenBudgetField {
    #[serde(rename = "thinking_token_budget")]
    ThinkingTokenBudget,
    #[serde(rename = "thinking_budget")]
    ThinkingBudget,
    #[serde(rename = "thinking_budget_tokens")]
    ThinkingBudgetTokens,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AnthropicLiteral {
    #[serde(rename = "anthropic")]
    Anthropic,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SessionAffinityFormat {
    #[serde(rename = "openai")]
    OpenAi,
    #[serde(rename = "openai-nosession")]
    OpenAiNoSession,
    #[serde(rename = "openrouter")]
    OpenRouter,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ThinkingFormat {
    #[serde(rename = "openai")]
    OpenAi,
    #[serde(rename = "openrouter")]
    OpenRouter,
    #[serde(rename = "deepseek")]
    DeepSeek,
    #[serde(rename = "together")]
    Together,
    #[serde(rename = "baseten")]
    Baseten,
    #[serde(rename = "zai")]
    Zai,
    #[serde(rename = "qwen")]
    Qwen,
    #[serde(rename = "chat-template")]
    ChatTemplate,
    #[serde(rename = "qwen-chat-template")]
    QwenChatTemplate,
    #[serde(rename = "string-thinking")]
    StringThinking,
    #[serde(rename = "ant-ling")]
    AntLing,
}

const PROFILE_FIELDS: &[&str] = &[
    "supportsStore",
    "supportsDeveloperRole",
    "supportsReasoningEffort",
    "supportsUsageInStreaming",
    "supportsFinishReason",
    "maxTokensField",
    "requiresToolResultName",
    "requiresAssistantAfterToolResult",
    "requiresThinkingAsText",
    "requiresReasoningContentOnAssistantMessages",
    "thinkingFormat",
    "chatTemplateKwargs",
    "chatTemplateArgs",
    "supportsThinkingTokenBudget",
    "thinkingTokenBudgetField",
    "vllmPriority",
    "supportsMaxOutputTokens",
    "supportsStrictMode",
    "cacheControlFormat",
    "supportsLongCacheRetention",
    "supportsEagerToolInputStreaming",
    "supportsCacheControlOnTools",
    "supportsTemperature",
    "forceAdaptiveThinking",
    "allowEmptySignature",
    "supportsStrictTools",
];

impl PiAiCompatProfile {
    pub fn from_value(value: serde_json::Value) -> Result<Self, serde_json::Error> {
        serde_json::from_value(value)
    }
    pub fn validate(&self) -> Result<(), String> {
        Ok(())
    }
    /// Every original key, including unknown, withheld and valueless entries.
    pub fn raw_entries(&self) -> &[(String, Value)] {
        &self.raw
    }

    /// Entries that state a value. Empty objects state nothing, matching
    /// upstream configuredCompatEntries; null remains here so validation can
    /// refuse it with the upstream valueless-key diagnostic.
    pub fn configured_entries(&self) -> Vec<(&str, &Value)> {
        self.raw
            .iter()
            .filter(|(_, value)| !value.as_object().is_some_and(|object| object.is_empty()))
            .map(|(field, value)| (field.as_str(), value))
            .collect()
    }

    pub fn field_names(&self) -> Vec<&'static str> {
        self.configured_entries()
            .into_iter()
            .filter(|(_, value)| !value.is_null())
            .filter_map(|(field, _)| PROFILE_FIELDS.iter().copied().find(|known| *known == field))
            .collect()
    }
    pub fn validate_for_api(&self, api: &str) -> Result<(), String> {
        let allowed = offered_fields(api);
        for field in self.field_names() {
            if !allowed.contains(&field) {
                return Err(format!(
                    "compat field {field:?} is not configurable for api {api:?}"
                ));
            }
        }
        Ok(())
    }
    pub fn for_api(&self, api: &str) -> Self {
        let allowed = offered_fields(api);
        let object = self.to_value();
        let filtered = self
            .field_names()
            .into_iter()
            .filter(|field| allowed.contains(field))
            .filter_map(|field| {
                object
                    .get(field)
                    .cloned()
                    .map(|value| (field.to_string(), value))
            })
            .collect();
        Self::from_value(serde_json::Value::Object(filtered)).expect("filtered compat is typed")
    }
    pub fn to_value(&self) -> serde_json::Value {
        let mut value = serde_json::to_value(self).expect("typed compat serializes");
        if let Some(object) = value.as_object_mut() {
            let fields = self.field_names();
            object.retain(|field, _| fields.contains(&field.as_str()));
        }
        value
    }
    pub fn is_empty(&self) -> bool {
        self.raw.is_empty()
    }
    pub fn merge(&self, overlay: &Self) -> Self {
        let mut merged = self.to_value().as_object().cloned().unwrap_or_default();
        let incoming = overlay.to_value();
        for field in overlay.field_names() {
            if let Some(value) = incoming.get(field) {
                merged.insert(field.to_string(), value.clone());
            }
        }
        Self::from_value(serde_json::Value::Object(merged)).expect("merged compat is typed")
    }
}

const COMPLETIONS_GATE: &[(&str, bool)] = &[
    ("supportsStore", true),
    ("supportsDeveloperRole", true),
    ("supportsReasoningEffort", true),
    ("supportsUsageInStreaming", true),
    ("supportsFinishReason", true),
    ("maxTokensField", true),
    ("requiresToolResultName", true),
    ("requiresAssistantAfterToolResult", true),
    ("requiresThinkingAsText", true),
    ("requiresReasoningContentOnAssistantMessages", true),
    ("thinkingFormat", true),
    ("chatTemplateKwargs", true),
    ("chatTemplateArgs", true),
    ("supportsThinkingTokenBudget", true),
    ("thinkingTokenBudgetField", true),
    ("vllmPriority", true),
    ("supportsStrictMode", true),
    ("cacheControlFormat", true),
    ("supportsLongCacheRetention", true),
    ("openRouterRouting", false),
    ("vercelGatewayRouting", false),
    ("zaiToolStream", false),
    ("supportsOpenAIGrammarTools", false),
    ("sendSessionAffinityHeaders", false),
    ("supportsMidConvoSystemMessages", false),
    ("supportsMidConvoToolAdditions", false),
    ("sessionAffinityFormat", false),
];

const RESPONSES_GATE: &[(&str, bool)] = &[
    ("supportsDeveloperRole", true),
    ("supportsMaxOutputTokens", true),
    ("supportsStrictMode", true),
    ("supportsLongCacheRetention", true),
    ("sessionAffinityFormat", false),
    ("supportsOpenAIGrammarTools", false),
    ("supportsAdditionalTools", false),
    ("supportsToolSearch", false),
    ("supportsExplicitPromptCacheMode", false),
    ("supportsMidConvoSystemMessages", false),
    ("supportsMidConvoEffort", false),
];

const ANTHROPIC_GATE: &[(&str, bool)] = &[
    ("supportsEagerToolInputStreaming", true),
    ("supportsLongCacheRetention", true),
    ("supportsCacheControlOnTools", true),
    ("supportsTemperature", true),
    ("forceAdaptiveThinking", true),
    ("allowEmptySignature", true),
    ("supportsStrictTools", true),
    ("sendSessionAffinityHeaders", false),
    ("sessionAffinityFormat", false),
    ("supportsMidConvoSystemMessages", false),
    ("supportsMidConvoToolChanges", false),
    ("supportsMidConvoEffort", false),
    ("allowedFallbackModels", false),
];

const BEDROCK_GATE: &[(&str, bool)] = &[("supportsStrictMode", true)];
const MISTRAL_GATE: &[(&str, bool)] = &[("supportsMidConvoSystemMessages", false)];

const API_ORDER: &[&str] = &[
    "mistral-conversations",
    "openai-completions",
    "openai-responses",
    "azure-openai-responses",
    "openai-codex-responses",
    "anthropic-messages",
    "bedrock-converse-stream",
];

fn compat_gate(api: &str) -> Option<&'static [(&'static str, bool)]> {
    match api {
        "mistral-conversations" => Some(MISTRAL_GATE),
        "openai-completions" => Some(COMPLETIONS_GATE),
        "openai-responses" | "azure-openai-responses" | "openai-codex-responses" => {
            Some(RESPONSES_GATE)
        }
        "anthropic-messages" => Some(ANTHROPIC_GATE),
        "bedrock-converse-stream" => Some(BEDROCK_GATE),
        _ => None,
    }
}

/// Some(true) offers the field, Some(false) declares it withheld, and
/// None means no upstream compat type declares it.
pub fn compat_disposition(api: &str, field: &str) -> Option<bool> {
    compat_gate(api)?
        .iter()
        .find(|(name, _)| *name == field)
        .map(|(_, offer)| *offer)
}

/// Whether any upstream compat type declares the field, offered or withheld.
pub fn compat_field_declared(field: &str) -> bool {
    API_ORDER
        .iter()
        .any(|api| compat_disposition(api, field).is_some())
}

/// Protocols offering one field, in upstream COMPAT_GATES order.
pub fn compat_protocols(field: &str) -> Vec<&'static str> {
    API_ORDER
        .iter()
        .copied()
        .filter(|api| compat_disposition(api, field) == Some(true))
        .collect()
}

/// Every offered field, deduplicated in upstream gate order.
pub fn all_offered_compat_fields() -> Vec<&'static str> {
    let mut fields = Vec::new();
    for api in API_ORDER {
        for (field, offer) in compat_gate(api).unwrap_or(&[]) {
            if *offer && !fields.contains(field) {
                fields.push(*field);
            }
        }
    }
    fields
}

pub fn offered_fields(api: &str) -> &'static [&'static str] {
    match api {
        "openai-completions" => &[
            "supportsStore",
            "supportsDeveloperRole",
            "supportsReasoningEffort",
            "supportsUsageInStreaming",
            "supportsFinishReason",
            "maxTokensField",
            "requiresToolResultName",
            "requiresAssistantAfterToolResult",
            "requiresThinkingAsText",
            "requiresReasoningContentOnAssistantMessages",
            "thinkingFormat",
            "chatTemplateKwargs",
            "chatTemplateArgs",
            "supportsThinkingTokenBudget",
            "thinkingTokenBudgetField",
            "vllmPriority",
            "supportsStrictMode",
            "cacheControlFormat",
            "supportsLongCacheRetention",
        ],
        "openai-responses" | "azure-openai-responses" | "openai-codex-responses" => &[
            "supportsDeveloperRole",
            "supportsMaxOutputTokens",
            "supportsStrictMode",
            "supportsLongCacheRetention",
        ],
        "anthropic-messages" => &[
            "supportsEagerToolInputStreaming",
            "supportsLongCacheRetention",
            "supportsCacheControlOnTools",
            "supportsTemperature",
            "forceAdaptiveThinking",
            "allowEmptySignature",
            "supportsStrictTools",
        ],
        "bedrock-converse-stream" => &["supportsStrictMode"],
        _ => &[],
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn chat_template_values_cover_schema_variants_and_reject_invalid_variables() {
        for value in [
            json!("x"),
            json!(2.5),
            json!(false),
            json!(null),
            json!({"$var":"thinking.enabled"}),
            json!({"$var":"thinking.effort","omitWhenOff":true}),
            json!({"$var":"thinking.budget","omitWhenOff":false}),
        ] {
            assert!(serde_json::from_value::<ChatTemplateKwargValue>(value).is_ok());
        }
        for value in [
            json!({"$var":"thinking.unknown"}),
            json!({"$var":"thinking.enabled","extra":true}),
            json!([]),
        ] {
            assert!(serde_json::from_value::<ChatTemplateKwargValue>(value).is_err());
        }
    }

    #[test]
    fn compat_profile_is_strict_and_serializes_only_configured_fields() {
        let compat = PiAiCompatProfile::from_value(json!({"supportsDeveloperRole":false})).unwrap();
        assert_eq!(compat.to_value(), json!({"supportsDeveloperRole":false}));
        assert!(!compat.is_empty());
        assert!(PiAiCompatProfile::default().is_empty());
        let withheld = PiAiCompatProfile::from_value(json!({"openRouterRouting":{}})).unwrap();
        assert_eq!(withheld.raw_entries()[0].0, "openRouterRouting");
        assert!(withheld.field_names().is_empty());
        assert!(PiAiCompatProfile::from_value(json!({"supportsDeveloperRole":"yes"})).is_err());
    }

    #[test]
    fn routing_partition_distinguishes_missing_explicit_null_and_string() {
        let missing: RoutingSortOptions = serde_json::from_value(json!({})).unwrap();
        let explicit_null: RoutingSortOptions =
            serde_json::from_value(json!({"partition":null})).unwrap();
        let string: RoutingSortOptions =
            serde_json::from_value(json!({"partition":"user"})).unwrap();
        assert_eq!(missing.partition, NullableString::Missing);
        assert_eq!(explicit_null.partition, NullableString::Null);
        assert_eq!(string.partition, NullableString::Value("user".into()));
        assert_eq!(serde_json::to_value(missing).unwrap(), json!({}));
        assert_eq!(
            serde_json::to_value(explicit_null).unwrap(),
            json!({"partition":null})
        );
    }

    #[test]
    fn typed_compat_merge_and_protocol_gate_preserve_precedence() {
        let catalog = PiAiCompatProfile::from_value(
            json!({"supportsDeveloperRole":true,"supportsUsageInStreaming":true}),
        )
        .unwrap();
        let route = PiAiCompatProfile::from_value(json!({"supportsDeveloperRole":false})).unwrap();
        let model =
            PiAiCompatProfile::from_value(json!({"supportsUsageInStreaming":false})).unwrap();
        let result = catalog.merge(&route).merge(&model);
        assert_eq!(
            result.to_value(),
            json!({"supportsDeveloperRole":false,"supportsUsageInStreaming":false})
        );
        assert_eq!(
            route.for_api("openai-responses").to_value(),
            json!({"supportsDeveloperRole":false})
        );
        assert!(route.validate_for_api("anthropic-messages").is_err());
    }

    fn catalog_compat_values(value: &Value, output: &mut Vec<Value>) {
        match value {
            Value::Object(object) => {
                if let Some(compat) = object.get("compat") {
                    output.push(compat.clone());
                }
                for child in object.values() {
                    catalog_compat_values(child, output);
                }
            }
            Value::Array(items) => {
                for child in items {
                    catalog_compat_values(child, output);
                }
            }
            _ => {}
        }
    }

    #[test]
    fn every_catalog_compat_object_deserializes_as_the_complete_schema() {
        let catalog: Value = serde_json::from_str(include_str!("catalog.json")).unwrap();
        let mut values = Vec::new();
        catalog_compat_values(&catalog, &mut values);
        assert!(!values.is_empty());
        for value in values {
            PiAiModelCompat::from_value(value).unwrap();
        }
    }

    #[test]
    fn every_model_compat_field_rejects_a_wrong_type() {
        let boolean_fields = [
            "supportsStore",
            "supportsDeveloperRole",
            "supportsReasoningEffort",
            "supportsUsageInStreaming",
            "supportsFinishReason",
            "requiresToolResultName",
            "requiresAssistantAfterToolResult",
            "requiresThinkingAsText",
            "requiresReasoningContentOnAssistantMessages",
            "zaiToolStream",
            "supportsThinkingTokenBudget",
            "supportsOpenAIGrammarTools",
            "supportsMidConvoSystemMessages",
            "supportsMidConvoToolAdditions",
            "supportsStrictMode",
            "sendSessionAffinityHeaders",
            "supportsAdditionalTools",
            "supportsToolSearch",
            "supportsExplicitPromptCacheMode",
            "supportsMidConvoEffort",
            "supportsMaxOutputTokens",
            "supportsEagerToolInputStreaming",
            "supportsCacheControlOnTools",
            "supportsTemperature",
            "forceAdaptiveThinking",
            "allowEmptySignature",
            "supportsStrictTools",
            "supportsMidConvoToolChanges",
        ];
        for field in boolean_fields {
            assert!(
                PiAiModelCompat::from_value(serde_json::json!({field:"wrong"})).is_err(),
                "{field}"
            );
        }
        let string_fields = [
            "maxTokensField",
            "thinkingFormat",
            "thinkingTokenBudgetField",
            "cacheControlFormat",
            "sessionAffinityFormat",
        ];
        for field in string_fields {
            assert!(
                PiAiModelCompat::from_value(serde_json::json!({field:17})).is_err(),
                "{field}"
            );
        }
        let number_fields = ["vllmPriority"];
        for field in number_fields {
            assert!(
                PiAiModelCompat::from_value(serde_json::json!({field:"wrong"})).is_err(),
                "{field}"
            );
        }
        let object_fields = [
            "chatTemplateKwargs",
            "chatTemplateArgs",
            "openRouterRouting",
            "vercelGatewayRouting",
        ];
        for field in object_fields {
            assert!(
                PiAiModelCompat::from_value(serde_json::json!({field:17})).is_err(),
                "{field}"
            );
        }
        assert!(
            PiAiModelCompat::from_value(serde_json::json!({"allowedFallbackModels":{}})).is_err()
        );
    }

    #[test]
    fn model_compat_rejects_unknown_fields_and_nested_unknown_fields() {
        assert!(PiAiModelCompat::from_value(serde_json::json!({"unknown":true})).is_err());
        assert!(
            PiAiModelCompat::from_value(serde_json::json!({"openRouterRouting":{"surprise":true}}))
                .is_err()
        );
    }

    #[test]
    fn withheld_catalog_fields_do_not_leak_into_the_offered_profile() {
        let compat = PiAiModelCompat::from_value(serde_json::json!({
            "supportsDeveloperRole":false,
            "openRouterRouting":{"allow_fallbacks":false},
            "vercelGatewayRouting":{"only":["provider"]},
            "zaiToolStream":true,
            "supportsMidConvoToolAdditions":true,
            "supportsAdditionalTools":true,
            "supportsToolSearch":true,
            "supportsExplicitPromptCacheMode":true,
            "supportsMidConvoToolChanges":true,
            "allowedFallbackModels":[]
        }))
        .unwrap();
        assert_eq!(
            compat.to_profile().to_value(),
            serde_json::json!({"supportsDeveloperRole":false})
        );
        assert_eq!(
            PiAiModelCompat::from_profile(&compat.to_profile()).to_value(),
            serde_json::json!({"supportsDeveloperRole":false})
        );
        assert_eq!(
            compat.get("openRouterRouting"),
            Some(serde_json::json!({"allow_fallbacks":false}))
        );
    }

    #[test]
    fn model_compat_round_trip_preserves_missing_and_explicit_null() {
        let missing = PiAiModelCompat::from_value(
            serde_json::json!({"openRouterRouting":{"sort":{"by":"price"}}}),
        )
        .unwrap();
        let explicit_null = PiAiModelCompat::from_value(
            serde_json::json!({"openRouterRouting":{"sort":{"partition":null}}}),
        )
        .unwrap();
        assert_eq!(
            serde_json::from_value::<PiAiModelCompat>(missing.to_value()).unwrap(),
            missing
        );
        assert_eq!(
            serde_json::from_value::<PiAiModelCompat>(explicit_null.to_value()).unwrap(),
            explicit_null
        );
        assert_eq!(
            missing.to_value(),
            serde_json::json!({"openRouterRouting":{"sort":{"by":"price"}}})
        );
        assert_eq!(
            explicit_null.to_value(),
            serde_json::json!({"openRouterRouting":{"sort":{"partition":null}}})
        );
    }
}
