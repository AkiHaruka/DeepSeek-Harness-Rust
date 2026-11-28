//! Request serialization from Harness `GenerateOptions` to DeepSeek Messages API JSON,
//! including native thinking `signature` replay validation (aligned with `replay.ts` and `serialize.ts`).

use dsh_llm::message::{extract_text_content, AssistantMessage};
use dsh_llm::{ContentBlock, GenerateOptions, LlmError, MessageSource, RequestMessage};
use serde_json::{json, Value};

#[derive(Debug, Clone)]
pub struct ReplayBlock {
    pub kind: String,
    pub signature: Option<String>,
}

/// Validate `replayState` against the message's source model and content block layout,
/// returning index-aligned metadata only when target model matches source model.
pub fn read_replay(message: &AssistantMessage, target_model: &str) -> Option<Vec<ReplayBlock>> {
    let MessageSource::Model(ref src) = message.source else {
        return None;
    };
    let replay_val = src.replay_state.as_ref()?;
    let env = replay_val.as_object()?;
    let resp = env.get("response")?.as_object()?;
    if resp.get("kind").and_then(|v| v.as_str()) != Some("deepseek-messages") {
        return None;
    }
    if resp.get("version").and_then(|v| v.as_u64()) != Some(1) {
        return None;
    }
    if resp.get("model").and_then(|v| v.as_str()) != Some(src.model.as_str()) {
        return None;
    }
    let raw_blocks = env.get("blocks")?.as_array()?;
    if raw_blocks.len() != message.content.len() {
        return None;
    }

    let mut out = Vec::with_capacity(raw_blocks.len());
    for (idx, rb) in raw_blocks.iter().enumerate() {
        let obj = rb.as_object()?;
        let bt = obj.get("type").and_then(|v| v.as_str())?;
        let expected_type = match &message.content[idx] {
            ContentBlock::Text { .. } => "text",
            ContentBlock::Reasoning { .. } => "reasoning",
            ContentBlock::ToolCall { .. } => "tool-call",
            _ => return None,
        };
        if bt != expected_type {
            return None;
        }
        let sig = match obj.get("signature") {
            Some(v) => Some(v.as_str()?),
            None => None,
        };
        if sig.is_some() && bt != "reasoning" {
            return None;
        }
        out.push(ReplayBlock {
            kind: bt.to_string(),
            signature: sig.map(|s| s.to_string()),
        });
    }

    if src.model == target_model {
        Some(out)
    } else {
        None
    }
}

pub fn has_tool_changes(body: &Value) -> bool {
    let Some(msgs) = body.get("messages").and_then(|v| v.as_array()) else {
        return false;
    };
    msgs.iter().any(|m| {
        m.get("content")
            .and_then(|c| c.as_array())
            .is_some_and(|blocks| {
                blocks.iter().any(|b| {
                    matches!(
                        b.get("type").and_then(|t| t.as_str()),
                        Some("tool_addition" | "tool_removal")
                    )
                })
            })
    })
}

pub fn serialize(options: &GenerateOptions, default_max_tokens: u32) -> Result<Value, LlmError> {
    let mut messages: Vec<Value> = Vec::new();
    let mut system_parts: Vec<String> = Vec::new();
    if let Some(ref sys) = options.system
        && !sys.trim().is_empty() {
            system_parts.push(sys.clone());
        }

    let mut pending_system_updates: Vec<Value> = Vec::new();
    let flush_system_updates = |msgs: &mut Vec<Value>, updates: &mut Vec<Value>| -> Result<(), LlmError> {
        if updates.is_empty() {
            return Ok(());
        }
        if msgs.last().and_then(|m| m.get("role")).and_then(|r| r.as_str()) != Some("user") {
            return Err(LlmError::new(
                "DeepSeek Messages cannot represent system update without a preceding user or tool-result turn",
                "UNSUPPORTED_CONTENT",
            ));
        }
        msgs.append(updates);
        Ok(())
    };

    for msg in &options.messages {
        match msg {
            RequestMessage::Durable(m) => match m {
                dsh_llm::Message::System(sm) => {
                    let t = extract_text_content(&sm.content, "\n\n", true);
                    if !t.is_empty() {
                        if !messages.is_empty() && options.model == "deepseek-flash" {
                            pending_system_updates.push(json!({
                                "role": "system",
                                "content": [{ "type": "text", "text": t }],
                            }));
                        } else {
                            system_parts.push(t);
                        }
                    }
                }
                dsh_llm::Message::Developer(dm) => {
                    let mut blocks = Vec::new();
                    for b in &dm.content {
                        match b {
                            ContentBlock::Text { text } if !text.is_empty() => {
                                blocks.push(json!({ "type": "text", "text": text }));
                            }
                            ContentBlock::ToolAddition { tool_name } => {
                                blocks.push(json!({
                                    "type": "tool_addition",
                                    "tool": { "type": "tool_reference", "name": tool_name }
                                }));
                            }
                            ContentBlock::ToolRemoval { tool_name } => {
                                blocks.push(json!({
                                    "type": "tool_removal",
                                    "tool": { "type": "tool_reference", "name": tool_name }
                                }));
                            }
                            _ => {}
                        }
                    }
                    if !blocks.is_empty() {
                        pending_system_updates.push(json!({ "role": "system", "content": blocks }));
                    }
                }
                dsh_llm::Message::User(um) => {
                    let blocks = serialize_user_blocks(&um.content);
                    if !blocks.is_empty() {
                        push_merged(&mut messages, "user", blocks);
                    }
                }
                dsh_llm::Message::Assistant(am) => {
                    let blocks = serialize_assistant_blocks(am, &options.model);
                    if !blocks.is_empty() {
                        flush_system_updates(&mut messages, &mut pending_system_updates)?;
                        push_merged(&mut messages, "assistant", blocks);
                    }
                }
                dsh_llm::Message::Tool(tm) => {
                    let inner = serialize_user_blocks(&tm.content);
                    let mut tr = json!({
                        "type": "tool_result",
                        "tool_use_id": tm.tool_call_id.as_str(),
                        "content": inner,
                    });
                    if tm.is_error == Some(true) {
                        tr["is_error"] = json!(true);
                    }
                    push_merged(&mut messages, "user", vec![tr]);
                }
            },
            RequestMessage::Input(input) => {
                let blocks = serialize_user_blocks(&input.content);
                if !blocks.is_empty() {
                    push_merged(&mut messages, "user", blocks);
                }
            }
        }
    }
    flush_system_updates(&mut messages, &mut pending_system_updates)?;

    let effort = options
        .reasoning_effort
        .as_ref()
        .map(|r| r.as_str())
        .unwrap_or("off");

    let mut body = json!({
        "model": options.model,
        "stream": true,
        "max_tokens": options.max_tokens.unwrap_or(default_max_tokens),
        "messages": messages,
    });

    if effort == "off" {
        body["thinking"] = json!({ "type": "disabled" });
    } else {
        body["thinking"] = json!({ "type": "enabled" });
        body["output_config"] = json!({ "effort": effort });
    }

    if !system_parts.is_empty() {
        body["system"] = json!(system_parts.join("\n\n"));
    }
    if let Some(temp) = options.temperature {
        body["temperature"] = json!(temp);
    }
    if let Some(ref stop) = options.stop {
        body["stop_sequences"] = json!(stop);
    }
    if let Some(ref tools) = options.tools
        && !tools.is_empty() {
            let wire_tools: Vec<Value> = tools
                .iter()
                .map(|t| {
                    let mut obj = json!({
                        "name": t.name,
                        "description": t.description,
                        "input_schema": t.parameters,
                    });
                    if t.defer_loading == Some(true) {
                        obj["defer_loading"] = json!(true);
                    }
                    obj
                })
                .collect();
            body["tools"] = json!(wire_tools);
        }

    Ok(body)
}

fn push_merged(messages: &mut Vec<Value>, role: &str, mut blocks: Vec<Value>) {
    if let Some(last) = messages.last_mut()
        && last.get("role").and_then(|r| r.as_str()) == Some(role)
            && let Some(arr) = last.get_mut("content").and_then(|c| c.as_array_mut()) {
                arr.append(&mut blocks);
                return;
            }
    messages.push(json!({ "role": role, "content": blocks }));
}

fn serialize_user_blocks(blocks: &[ContentBlock]) -> Vec<Value> {
    blocks
        .iter()
        .filter_map(|b| match b {
            ContentBlock::Text { text } if !text.is_empty() => {
                Some(json!({ "type": "text", "text": text }))
            }
            _ => None,
        })
        .collect()
}

fn serialize_assistant_blocks(am: &AssistantMessage, target_model: &str) -> Vec<Value> {
    let replay = read_replay(am, target_model);
    am.content
        .iter()
        .enumerate()
        .filter_map(|(idx, b)| match b {
            ContentBlock::Text { text } if !text.is_empty() => {
                Some(json!({ "type": "text", "text": text }))
            }
            ContentBlock::Reasoning { text } => {
                let mut obj = json!({ "type": "thinking", "thinking": text });
                if let Some(sig) = replay
                    .as_ref()
                    .and_then(|r| r.get(idx))
                    .and_then(|rb| rb.signature.as_ref())
                {
                    obj["signature"] = json!(sig);
                }
                Some(obj)
            }
            ContentBlock::ToolCall {
                id,
                name,
                arguments,
            } => {
                let input: Value = serde_json::from_str::<Value>(arguments)
                    .ok()
                    .filter(|v| v.is_object())
                    .unwrap_or_else(|| json!({}));
                Some(json!({
                    "type": "tool_use",
                    "id": id.as_str(),
                    "name": name,
                    "input": input,
                }))
            }
            _ => None,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_llm::create_assistant_message;
    use dsh_util::ReasoningEffortId;

    #[test]
    fn replay_signature_preserved_only_for_matching_model() {
        let replay = json!({
            "response": { "kind": "deepseek-messages", "version": 1, "model": "deepseek-flash" },
            "blocks": [
                { "type": "reasoning", "signature": "sig-abc" },
                { "type": "text" }
            ]
        });
        let am = create_assistant_message(
            vec![
                ContentBlock::Reasoning { text: "think".into() },
                ContentBlock::Text { text: "ans".into() },
            ],
            "deepseek-official",
            "deepseek-flash",
            Some(replay),
        );

        let opts = GenerateOptions {
            provider: "deepseek-official".into(),
            model: "deepseek-flash".into(),
            reasoning_effort: Some(ReasoningEffortId::new("high")),
            messages: vec![RequestMessage::Durable(dsh_llm::Message::Assistant(
                am.clone(),
            ))],
            system: None,
            tools: None,
            tool_history: None,
            temperature: None,
            max_tokens: None,
            stop: None,
            cancel: tokio_util::sync::CancellationToken::new(),
            session_id: None,
            purpose: None,
        };
        let wire = serialize(&opts, 8192).unwrap();
        assert_eq!(wire["messages"][0]["content"][0]["signature"], "sig-abc");

        // Cross-model request drops native signature cleanly.
        let mut cross = opts;
        cross.model = "deepseek-v4-pro".into();
        let wire2 = serialize(&cross, 8192).unwrap();
        assert!(wire2["messages"][0]["content"][0].get("signature").is_none());
    }
}
