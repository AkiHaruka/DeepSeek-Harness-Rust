use serde_json::{Map, Value, json};

use dsh_llm::{ContentBlock, FinishReason, LlmError, ReplayEnvelope};

pub const INVALID_REPLAY_STATE_CODE: &str = "INVALID_REPLAY_STATE";

pub fn finish_state(api: &str, provider: &str, model: &str, response_model: Option<&str>, response_id: Option<&str>, reason: &FinishReason, blocks: Vec<Value>) -> ReplayEnvelope {
    let stop_reason = match reason {
        FinishReason::Stop => "stop",
        FinishReason::MaxTokens => "length",
        FinishReason::ToolCalls => "toolUse",
        FinishReason::Aborted { .. } => "aborted",
        FinishReason::Error { .. } => "error",
    };
    let mut response = Map::new();
    response.insert("kind".into(), json!("pi-ai"));
    response.insert("version".into(), json!(2));
    response.insert("api".into(), json!(api));
    response.insert("provider".into(), json!(provider));
    response.insert("model".into(), json!(model));
    if let Some(value) = response_model { response.insert("responseModel".into(), json!(value)); }
    if let Some(value) = response_id { response.insert("responseId".into(), json!(value)); }
    response.insert("stopReason".into(), json!(stop_reason));
    ReplayEnvelope { response: Value::Object(response), blocks: Some(blocks) }
}

pub fn block_state(block: &ContentBlock) -> Option<Value> {
    match block {
        ContentBlock::Text { .. } => Some(json!({"type":"text"})),
        ContentBlock::Reasoning { .. } => Some(json!({"type":"reasoning"})),
        ContentBlock::ToolCall { .. } => Some(json!({"type":"tool-call"})),
        _ => None,
    }
}

pub fn validate_for_message(envelope: &ReplayEnvelope, provider: &str, model: &str, content: &[ContentBlock]) -> Result<Vec<Value>, LlmError> {
    let invalid = |reason: String| LlmError::new(format!("invalid pi-ai replay state: {reason}"), INVALID_REPLAY_STATE_CODE);
    let response = envelope.response.as_object().ok_or_else(|| invalid("expected a response object".into()))?;
    if response.get("kind").and_then(Value::as_str) != Some("pi-ai") { return Err(invalid("unknown state kind".into())); }
    if response.get("version").and_then(Value::as_u64) != Some(2) {
        let version = response.get("version").map(Value::to_string).unwrap_or_else(|| "undefined".into());
        return Err(invalid(format!("unsupported version {version}")));
    }
    for key in ["api", "provider", "model"] {
        if !response.get(key).and_then(Value::as_str).is_some_and(|value| !value.is_empty()) { return Err(invalid(format!("{key} must be a non-empty string"))); }
    }
    if !["stop", "length", "toolUse", "error", "aborted"].contains(&response.get("stopReason").and_then(Value::as_str).unwrap_or("")) {
        return Err(invalid("unknown stopReason".into()));
    }
    for key in ["responseModel", "responseId", "providerThinkingLevel", "prefixDigest"] {
        if response.get(key).is_some_and(|value| !value.is_string()) { return Err(invalid(format!("{key} must be a string"))); }
    }
    if response.get("provider").and_then(Value::as_str) != Some(provider) { return Err(invalid("provider does not match assistant source".into())); }
    if response.get("model").and_then(Value::as_str) != Some(model) { return Err(invalid("model does not match assistant source".into())); }
    let blocks = envelope.blocks.as_ref().ok_or_else(|| invalid("blocks must be an array".into()))?;
    if blocks.len() != content.len() { return Err(invalid("block count does not match assistant content".into())); }
    for (index, (raw, content_block)) in blocks.iter().zip(content).enumerate() {
        let block = raw.as_object().ok_or_else(|| invalid(format!("block {index} must be an object")))?;
        let kind = block.get("type").and_then(Value::as_str).unwrap_or("");
        if !["text", "reasoning", "tool-call"].contains(&kind) { return Err(invalid(format!("block {index} has an unknown type"))); }
        if block_state(content_block).and_then(|value| value.get("type").and_then(Value::as_str).map(str::to_owned)).as_deref() != Some(kind) {
            return Err(invalid(format!("block {index} does not match assistant content")));
        }
        for key in ["textSignature", "thinkingSignature", "thoughtSignature", "namespace"] {
            if block.get(key).is_some_and(|value| !value.is_string()) { return Err(invalid(format!("block {index} {key} must be a string"))); }
        }
        if block.get("redacted").is_some_and(|value| !value.is_boolean()) { return Err(invalid(format!("block {index} redacted must be boolean"))); }
    }
    Ok(blocks.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn text() -> ContentBlock { ContentBlock::Text { text: "durable".into() } }

    #[test]
    fn finish_writes_versioned_replay_envelope() {
        let envelope = finish_state("openai-completions", "provider", "model", Some("actual"), Some("resp"), &FinishReason::Stop, vec![json!({"type":"text"})]);
        assert_eq!(envelope.response["kind"], "pi-ai");
        assert_eq!(envelope.response["version"], 2);
        assert_eq!(envelope.response["responseModel"], "actual");
        assert_eq!(envelope.blocks.unwrap(), vec![json!({"type":"text"})]);
    }

    #[test]
    fn validates_matching_state_and_preserves_metadata() {
        let envelope = finish_state("api", "provider", "model", None, None, &FinishReason::ToolCalls, vec![json!({"type":"text", "textSignature":"sig"})]);
        let replay = validate_for_message(&envelope, "provider", "model", &[text()]).unwrap();
        assert_eq!(replay[0]["textSignature"], "sig");
    }

    #[test]
    fn rejects_unusable_state_without_mutating_durable_content() {
        let envelope = finish_state("api", "provider", "model", None, None, &FinishReason::Stop, vec![json!({"type":"text"})]);
        let durable = vec![text()];
        let error = validate_for_message(&envelope, "different", "model", &durable).unwrap_err();
        assert_eq!(error.code, INVALID_REPLAY_STATE_CODE);
        assert!(error.message.starts_with("invalid pi-ai replay state:"));
        assert_eq!(durable, vec![text()]);
        let malformed = ReplayEnvelope { response: json!({"kind":"other", "version":2}), blocks: Some(vec![]) };
        assert_eq!(validate_for_message(&malformed, "provider", "model", &[]).unwrap_err().code, INVALID_REPLAY_STATE_CODE);
    }
}
