//! Request serialization from Harness `GenerateOptions` to DeepSeek Messages API JSON.

use std::collections::HashSet;

use base64::Engine;
use dsh_llm::message::{AssistantMessage, extract_text_content};
use dsh_llm::{
    ContentBlock, GenerateOptions, LlmError, Message, MessageSource, RequestMessage,
    SystemPromptUpdate,
};
use serde_json::{Value, json};

use crate::images::{PreparedImages, request_image_handle_text};
use crate::types::{DeepSeekConnectionOptions, ThinkingMode};

#[derive(Debug, Clone)]
pub struct ReplayBlock {
    pub kind: String,
    pub signature: Option<String>,
}

fn unsupported(detail: impl std::fmt::Display) -> LlmError {
    LlmError::new(
        format!("DeepSeek Messages cannot represent {detail}"),
        "UNSUPPORTED_CONTENT",
    )
}

fn block_type(block: &ContentBlock) -> String {
    match block {
        ContentBlock::Text { .. } => "text",
        ContentBlock::Reasoning { .. } => "reasoning",
        ContentBlock::ToolCall { .. } => "tool-call",
        ContentBlock::ToolAddition { .. } => "tool-addition",
        ContentBlock::ToolRemoval { .. } => "tool-removal",
        ContentBlock::Image { .. } => "image",
        ContentBlock::File { .. } => "file",
        ContentBlock::Other(value) => value
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("unknown plugin content"),
    }
    .to_string()
}

/// Validate native replay metadata against durable assistant content.
pub fn read_replay(message: &AssistantMessage, target_model: &str) -> Option<Vec<ReplayBlock>> {
    let MessageSource::Model(ref src) = message.source else {
        return None;
    };
    let replay_val = src.replay_state.as_ref()?;
    let env = replay_val.as_object()?;
    let resp = env.get("response")?.as_object()?;
    if resp.get("kind").and_then(Value::as_str) != Some("deepseek-messages")
        || resp.get("version").and_then(Value::as_u64) != Some(1)
        || resp.get("model").and_then(Value::as_str) != Some(src.model.as_str())
    {
        return None;
    }
    let raw_blocks = env.get("blocks")?.as_array()?;
    if raw_blocks.len() != message.content.len() {
        return None;
    }
    let mut out = Vec::with_capacity(raw_blocks.len());
    for (index, raw) in raw_blocks.iter().enumerate() {
        let obj = raw.as_object()?;
        let kind = obj.get("type").and_then(Value::as_str)?;
        let expected = match &message.content[index] {
            ContentBlock::Text { .. } => "text",
            ContentBlock::Reasoning { .. } => "reasoning",
            ContentBlock::ToolCall { .. } => "tool-call",
            _ => return None,
        };
        if kind != expected {
            return None;
        }
        let signature = match obj.get("signature") {
            Some(value) => Some(value.as_str()?.to_string()),
            None => None,
        };
        if signature.is_some() && kind != "reasoning" {
            return None;
        }
        out.push(ReplayBlock {
            kind: kind.into(),
            signature,
        });
    }
    (src.model == target_model).then_some(out)
}

fn tool_input(raw: &str) -> Value {
    serde_json::from_str::<Value>(raw)
        .ok()
        .filter(|value| value.is_object())
        .unwrap_or_else(|| json!({}))
}

fn assistant_blocks(message: &AssistantMessage, model: &str) -> Result<Vec<Value>, LlmError> {
    let replay = read_replay(message, model);
    let mut blocks = Vec::with_capacity(message.content.len());
    for (index, block) in message.content.iter().enumerate() {
        match block {
            ContentBlock::Text { text } if !text.is_empty() => {
                blocks.push(json!({ "type": "text", "text": text }));
            }
            ContentBlock::Text { .. } => {}
            ContentBlock::Reasoning { text } => {
                let mut wire = json!({ "type": "thinking", "thinking": text });
                if let Some(signature) = replay
                    .as_ref()
                    .and_then(|blocks| blocks.get(index))
                    .and_then(|block| block.signature.as_ref())
                {
                    wire["signature"] = json!(signature);
                }
                blocks.push(wire);
            }
            ContentBlock::ToolCall {
                id,
                name,
                arguments,
            } => {
                blocks.push(json!({
                    "type": "tool_use",
                    "id": id.as_str(),
                    "name": name,
                    "input": tool_input(arguments),
                }));
            }
            other => {
                return Err(unsupported(format!(
                    "assistant content {}",
                    block_type(other)
                )));
            }
        }
    }
    Ok(blocks)
}

fn input_blocks(
    blocks: &[ContentBlock],
    images: &PreparedImages,
    model: Option<&crate::types::DeepSeekCatalogModel>,
) -> Result<Vec<Value>, LlmError> {
    let mut wire = Vec::with_capacity(blocks.len());
    for block in blocks {
        match block {
            ContentBlock::Text { text } if !text.is_empty() => {
                wire.push(json!({ "type": "text", "text": text }));
            }
            ContentBlock::Text { .. }
            | ContentBlock::Reasoning { .. }
            | ContentBlock::ToolCall { .. } => {}
            ContentBlock::Image {
                attachment,
                offloaded,
            } if *offloaded != Some(true) => {
                let image_ref = dsh_attachment::AttachmentStore::parse_image_ref(attachment)
                    .map_err(|error| LlmError::new(error.to_string(), "INVALID_REQUEST"))?;
                let image = images.images.get(&image_ref.attachment_id).ok_or_else(|| {
                    LlmError::new(
                        format!(
                            "DeepSeek Messages request image is missing for {}",
                            image_ref.attachment_id
                        ),
                        "INVALID_REQUEST",
                    )
                })?;
                let projected = match model {
                    Some(model) => {
                        crate::request_image::resolve_request_image_target(
                            model,
                            image_ref.width,
                            image_ref.height,
                        )
                        .0
                    }
                    None => crate::request_image::deep_seek_request_image_dimensions(
                        image_ref.width,
                        image_ref.height,
                    ),
                };
                let source = if let Some(file_id) = images.file_ids.get(&image_ref.attachment_id) {
                    json!({ "type": "file", "file_id": file_id })
                } else {
                    json!({
                        "type": "base64",
                        "media_type": image.image_ref.media_type,
                        "data": base64::engine::general_purpose::STANDARD.encode(&image.data),
                    })
                };
                wire.push(json!({
                    "type": "text",
                    "text": request_image_handle_text(
                        &image.image_ref,
                        projected.width,
                        projected.height,
                    ),
                }));
                wire.push(json!({
                    "type": "image",
                    "source": source,
                }));
            }
            other => {
                return Err(unsupported(format!(
                    "user/tool-result content {}",
                    block_type(other)
                )));
            }
        }
    }
    Ok(wire)
}

fn push_merged(messages: &mut Vec<Value>, role: &str, mut blocks: Vec<Value>) {
    if let Some(last) = messages.last_mut()
        && last.get("role").and_then(Value::as_str) == Some(role)
        && let Some(content) = last.get_mut("content").and_then(Value::as_array_mut)
    {
        content.append(&mut blocks);
        return;
    }
    messages.push(json!({ "role": role, "content": blocks }));
}

fn validate_tool_sequence(messages: &mut [Value]) -> Result<(), LlmError> {
    let mut pending: HashSet<String> = HashSet::new();
    for message in messages {
        let Some(role) = message.get("role").and_then(Value::as_str) else {
            continue;
        };
        if role == "assistant" {
            let calls: Vec<String> = message
                .get("content")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter(|block| block.get("type").and_then(Value::as_str) == Some("tool_use"))
                .filter_map(|block| block.get("id").and_then(Value::as_str))
                .map(str::to_string)
                .collect();
            let mut next = HashSet::with_capacity(calls.len());
            for id in calls {
                if !next.insert(id.clone()) {
                    return Err(LlmError::new(
                        "DeepSeek Messages duplicate tool call id",
                        "INVALID_REQUEST",
                    ));
                }
            }
            pending = next;
        } else if role == "user" {
            let Some(content) = message.get_mut("content").and_then(Value::as_array_mut) else {
                continue;
            };
            let mut results = Vec::new();
            let mut ordinary = Vec::new();
            for block in std::mem::take(content) {
                if block.get("type").and_then(Value::as_str) == Some("tool_result") {
                    let id = block
                        .get("tool_use_id")
                        .and_then(Value::as_str)
                        .ok_or_else(|| {
                            LlmError::new(
                                "DeepSeek Messages tool result has no matching call",
                                "INVALID_REQUEST",
                            )
                        })?;
                    if !pending.remove(id) {
                        return Err(LlmError::new(
                            "DeepSeek Messages tool result has no matching call",
                            "INVALID_REQUEST",
                        ));
                    }
                    results.push(block);
                } else {
                    ordinary.push(block);
                }
            }
            if !pending.is_empty() {
                return Err(LlmError::new(
                    "DeepSeek Messages tool calls need immediate results",
                    "INVALID_REQUEST",
                ));
            }
            results.extend(ordinary);
            *content = results;
        }
    }
    if !pending.is_empty() {
        return Err(LlmError::new(
            "DeepSeek Messages history ends with unresolved tools",
            "INVALID_REQUEST",
        ));
    }
    Ok(())
}

pub fn has_tool_changes(body: &Value) -> bool {
    body.get("messages")
        .and_then(Value::as_array)
        .is_some_and(|messages| {
            messages.iter().any(|message| {
                message
                    .get("content")
                    .and_then(Value::as_array)
                    .is_some_and(|blocks| {
                        blocks.iter().any(|block| {
                            matches!(
                                block.get("type").and_then(Value::as_str),
                                Some("tool_addition" | "tool_removal")
                            )
                        })
                    })
            })
        })
}

/// Serialize one complete DeepSeek Messages request.
pub fn serialize(
    options: &GenerateOptions,
    connection: &DeepSeekConnectionOptions,
    prepared: &PreparedImages,
) -> Result<Value, LlmError> {
    let model = connection
        .models
        .iter()
        .find(|entry| entry.id == options.model);
    let in_history =
        model.and_then(|entry| entry.system_prompt_update) == Some(SystemPromptUpdate::InHistory);
    let mut messages: Vec<Value> = Vec::new();
    let mut system_parts: Vec<String> = Vec::new();
    if let Some(system) = &options.system
        && !system.is_empty()
    {
        system_parts.push(system.clone());
    }
    let mut pending_system_updates: Vec<Value> = Vec::new();
    let flush_system_updates = |messages: &mut Vec<Value>, updates: &mut Vec<Value>| {
        if updates.is_empty() {
            return Ok(());
        }
        if messages
            .last()
            .and_then(|message| message.get("role"))
            .and_then(Value::as_str)
            != Some("user")
        {
            return Err(LlmError::new(
                "DeepSeek Messages cannot represent system update without a preceding user or tool-result turn",
                "UNSUPPORTED_CONTENT",
            ));
        }
        messages.append(updates);
        Ok(())
    };

    for request in &prepared.messages {
        if request.content().iter().any(|block| {
            matches!(
                block,
                ContentBlock::ToolAddition { .. } | ContentBlock::ToolRemoval { .. }
            )
        }) && !matches!(request, RequestMessage::Durable(Message::Developer(_)))
        {
            return Err(unsupported("tool-change blocks outside developer messages"));
        }
        match request {
            RequestMessage::Durable(Message::System(message)) => {
                if message
                    .content
                    .iter()
                    .any(|block| !matches!(block, ContentBlock::Text { .. }))
                {
                    return Err(unsupported("non-text system message"));
                }
                let text = extract_text_content(&message.content, "\n\n", true);
                if text.is_empty() {
                    continue;
                }
                if in_history && !messages.is_empty() {
                    pending_system_updates.push(json!({
                        "role": "system",
                        "content": [{ "type": "text", "text": text }],
                    }));
                } else {
                    system_parts.push(text);
                }
            }
            RequestMessage::Durable(Message::Developer(message)) => {
                let mut blocks = Vec::new();
                for block in &message.content {
                    match block {
                        ContentBlock::Text { text } if !text.is_empty() => {
                            blocks.push(json!({ "type": "text", "text": text }));
                        }
                        ContentBlock::Text { .. } => {}
                        ContentBlock::ToolAddition { tool_name } => {
                            blocks.push(json!({
                                "type": "tool_addition",
                                "tool": { "type": "tool_reference", "name": tool_name },
                            }));
                        }
                        ContentBlock::ToolRemoval { tool_name } => {
                            blocks.push(json!({
                                "type": "tool_removal",
                                "tool": { "type": "tool_reference", "name": tool_name },
                            }));
                        }
                        other => {
                            return Err(unsupported(format!(
                                "developer content {}",
                                block_type(other)
                            )));
                        }
                    }
                }
                if !blocks.is_empty() {
                    pending_system_updates.push(json!({ "role": "system", "content": blocks }));
                }
            }
            RequestMessage::Durable(Message::User(message)) => {
                let blocks = input_blocks(&message.content, prepared, model)?;
                if !blocks.is_empty() {
                    push_merged(&mut messages, "user", blocks);
                }
            }
            RequestMessage::Durable(Message::Assistant(message)) => {
                let blocks = assistant_blocks(message, &options.model)?;
                if !blocks.is_empty() {
                    flush_system_updates(&mut messages, &mut pending_system_updates)?;
                    push_merged(&mut messages, "assistant", blocks);
                }
            }
            RequestMessage::Durable(Message::Tool(message)) => {
                let mut result = json!({
                    "type": "tool_result",
                    "tool_use_id": message.tool_call_id.as_str(),
                    "content": input_blocks(&message.content, prepared, model)?,
                });
                if let Some(is_error) = message.is_error {
                    result["is_error"] = json!(is_error);
                }
                push_merged(&mut messages, "user", vec![result]);
            }
            RequestMessage::Input(input) => {
                let blocks = input_blocks(&input.content, prepared, model)?;
                if !blocks.is_empty() {
                    push_merged(&mut messages, "user", blocks);
                }
            }
        }
    }
    flush_system_updates(&mut messages, &mut pending_system_updates)?;
    validate_tool_sequence(&mut messages)?;

    let effort = options
        .reasoning_effort
        .clone()
        .or_else(|| connection.defaults.reasoning_effort.clone())
        .unwrap_or_else(|| {
            if connection.defaults.thinking == Some(ThinkingMode::Disabled) {
                "off".into()
            } else {
                "high".into()
            }
        });
    if !matches!(effort.as_str(), "off" | "low" | "high" | "max")
        || (connection.defaults.thinking == Some(ThinkingMode::Disabled)
            && effort.as_str() != "off")
    {
        return Err(LlmError::new(
            format!("DeepSeek Messages does not support reasoning effort {effort}"),
            "UNSUPPORTED_REASONING_EFFORT",
        ));
    }
    let mut body = json!({
        "model": options.model,
        "stream": true,
        "max_tokens": options.max_tokens.or(model.and_then(|entry| entry.max_tokens)).unwrap_or(connection.max_tokens),
        "messages": messages,
        "thinking": { "type": if effort.as_str() == "off" { "disabled" } else { "enabled" } },
    });
    if effort.as_str() != "off" {
        body["output_config"] = json!({ "effort": effort.as_str() });
    }
    if !system_parts.is_empty() {
        body["system"] = json!(system_parts.join("\n\n"));
    }
    if let Some(temperature) = options.temperature {
        body["temperature"] = json!(temperature);
    }
    if let Some(stop) = &options.stop {
        body["stop_sequences"] = json!(stop);
    }
    if let Some(tools) = &options.tools {
        body["tools"] = json!(
            tools
                .iter()
                .map(|tool| {
                    let mut wire = json!({
                        "name": tool.name,
                        "description": tool.description,
                        "input_schema": tool.parameters,
                    });
                    if tool.defer_loading == Some(true) {
                        wire["defer_loading"] = json!(true);
                    }
                    wire
                })
                .collect::<Vec<_>>()
        );
    }
    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::resolve_adapter_options;
    use dsh_llm::{
        ToolSchema, create_assistant_message, create_developer_message, create_system_message,
        create_tool_result_message, create_user_message,
    };
    use dsh_util::{ReasoningEffortId, ToolCallId};
    use tokio_util::sync::CancellationToken;

    fn connection() -> DeepSeekConnectionOptions {
        resolve_adapter_options(
            "https://api.deepseek.com/anthropic".into(),
            None,
            None,
            256_000,
            None,
            None,
            300_000,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap()
    }

    fn prepared(messages: Vec<RequestMessage>) -> PreparedImages {
        PreparedImages {
            messages,
            images: Default::default(),
            file_ids: Default::default(),
        }
    }

    fn body(messages: Vec<RequestMessage>) -> Result<Value, LlmError> {
        serialize(
            &options(messages.clone()),
            &connection(),
            &prepared(messages),
        )
    }

    fn options(messages: Vec<RequestMessage>) -> GenerateOptions {
        GenerateOptions {
            provider: "deepseek-official".into(),
            model: "deepseek-flash".into(),
            reasoning_effort: None,
            messages,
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

    fn user(text: &str) -> RequestMessage {
        RequestMessage::Durable(Message::User(create_user_message(
            vec![ContentBlock::Text { text: text.into() }],
            MessageSource::User,
        )))
    }

    fn call(id: &str) -> ContentBlock {
        ContentBlock::ToolCall {
            id: ToolCallId::new(id),
            name: "read".into(),
            arguments: "{\"path\":\"a\"}".into(),
        }
    }

    fn assistant(content: Vec<ContentBlock>) -> RequestMessage {
        RequestMessage::Durable(Message::Assistant(create_assistant_message(
            content,
            "deepseek-official",
            "deepseek-flash",
            None,
        )))
    }

    #[test]
    fn defaults_to_high_thinking_and_preserves_empty_tools() {
        let mut opts = options(vec![user("hello")]);
        opts.tools = Some(vec![]);
        let body = serialize(&opts, &connection(), &prepared(opts.messages.clone())).unwrap();
        assert_eq!(body["thinking"]["type"], "enabled");
        assert_eq!(body["output_config"]["effort"], "high");
        assert_eq!(body["tools"], json!([]));
    }

    #[test]
    fn rejects_unknown_content_and_misplaced_tool_changes() {
        let unknown = RequestMessage::Durable(Message::User(create_user_message(
            vec![ContentBlock::Other(
                json!({ "type": "plugin:note", "text": "x" }),
            )],
            MessageSource::User,
        )));
        assert_eq!(body(vec![unknown]).unwrap_err().code, "UNSUPPORTED_CONTENT");
        let misplaced = assistant(vec![ContentBlock::ToolAddition {
            tool_name: "search".into(),
        }]);
        assert_eq!(
            body(vec![misplaced]).unwrap_err().code,
            "UNSUPPORTED_CONTENT"
        );
    }

    #[test]
    fn validates_and_reorders_parallel_tool_results() {
        let messages = vec![
            user("hello"),
            assistant(vec![call("a"), call("b")]),
            user("follow-up"),
            RequestMessage::Durable(Message::Tool(create_tool_result_message(
                ToolCallId::new("a"),
                vec![ContentBlock::Text { text: "one".into() }],
                false,
            ))),
            RequestMessage::Durable(Message::Tool(create_tool_result_message(
                ToolCallId::new("b"),
                vec![ContentBlock::Text { text: "two".into() }],
                true,
            ))),
        ];
        let body = body(messages).unwrap();
        let content = body["messages"][2]["content"].as_array().unwrap();
        assert_eq!(content[0]["type"], "tool_result");
        assert_eq!(content[0]["tool_use_id"], "a");
        assert_eq!(content[0]["is_error"], false);
        assert_eq!(content[1]["is_error"], true);
        assert_eq!(content[2]["type"], "text");
    }

    #[test]
    fn rejects_duplicate_calls_and_non_immediate_results() {
        let duplicate = assistant(vec![call("a"), call("a")]);
        assert_eq!(body(vec![duplicate]).unwrap_err().code, "INVALID_REQUEST");
        let missing_result = vec![
            assistant(vec![call("a"), call("b")]),
            RequestMessage::Durable(Message::Tool(create_tool_result_message(
                ToolCallId::new("a"),
                vec![],
                false,
            ))),
        ];
        assert_eq!(body(missing_result).unwrap_err().code, "INVALID_REQUEST");
    }

    #[test]
    fn rejects_orphan_result_and_unresolved_call() {
        let orphan = RequestMessage::Durable(Message::Tool(create_tool_result_message(
            ToolCallId::new("missing"),
            vec![],
            false,
        )));
        assert_eq!(body(vec![orphan]).unwrap_err().code, "INVALID_REQUEST");
        assert_eq!(
            body(vec![assistant(vec![call("a")])]).unwrap_err().code,
            "INVALID_REQUEST"
        );
    }

    #[test]
    fn native_system_updates_flush_before_assistant_not_empty_assistant() {
        let messages = vec![
            user("first"),
            RequestMessage::Durable(Message::System(create_system_message("updated"))),
            assistant(vec![ContentBlock::Text {
                text: String::new(),
            }]),
            user("second"),
            assistant(vec![ContentBlock::Text {
                text: "answer".into(),
            }]),
        ];
        let body = body(messages).unwrap();
        assert_eq!(body["messages"][0]["role"], "user");
        assert_eq!(body["messages"][1]["role"], "system");
        assert_eq!(body["messages"][2]["role"], "assistant");
        assert_eq!(body["messages"][0]["content"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn explicit_off_and_invalid_effort_are_distinct() {
        let mut opts = options(vec![user("hello")]);
        opts.reasoning_effort = Some(ReasoningEffortId::new("off"));
        let body = serialize(&opts, &connection(), &prepared(opts.messages.clone())).unwrap();
        assert_eq!(body["thinking"]["type"], "disabled");
        assert!(body.get("output_config").is_none());
        opts.reasoning_effort = Some(ReasoningEffortId::new("medium"));
        assert_eq!(
            serialize(&opts, &connection(), &prepared(opts.messages.clone()))
                .unwrap_err()
                .code,
            "UNSUPPORTED_REASONING_EFFORT"
        );
    }

    #[test]
    fn replay_signature_preserved_only_for_matching_model() {
        let replay = json!({
            "response": { "kind": "deepseek-messages", "version": 1, "model": "deepseek-flash" },
            "blocks": [{ "type": "reasoning", "signature": "sig" }, { "type": "text" }],
        });
        let message = create_assistant_message(
            vec![
                ContentBlock::Reasoning {
                    text: "think".into(),
                },
                ContentBlock::Text {
                    text: "answer".into(),
                },
            ],
            "deepseek-official",
            "deepseek-flash",
            Some(replay),
        );
        let body = body(vec![RequestMessage::Durable(Message::Assistant(
            message.clone(),
        ))])
        .unwrap();
        assert_eq!(body["messages"][0]["content"][0]["signature"], "sig");
        let mut opts = options(vec![RequestMessage::Durable(Message::Assistant(message))]);
        opts.model = "deepseek-v4-pro".into();
        assert!(
            serialize(&opts, &connection(), &prepared(opts.messages.clone())).unwrap()["messages"]
                [0]["content"][0]
                .get("signature")
                .is_none()
        );
    }

    #[test]
    fn model_specific_max_tokens_wins_over_connection_default() {
        let mut models = crate::config::default_models();
        models[0].max_tokens = Some(1234);
        let connection = resolve_adapter_options(
            "https://api.deepseek.com/anthropic".into(),
            None,
            None,
            256_000,
            None,
            Some(models),
            300_000,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap();
        let options = options(vec![user("hello")]);
        let body = serialize(&options, &connection, &prepared(options.messages.clone())).unwrap();
        assert_eq!(body["max_tokens"], 1234);
    }

    #[test]
    fn image_handle_text_reports_projected_request_dimensions() {
        // Upstream reports the request dimensions the provider will receive, not
        // the source dimensions: a 1600x900 image on a "low" budget route is
        // projected to 682x384 before the handle text is written.
        let image_ref = dsh_attachment::ImageAttachmentRef {
            attachment_id: format!("sha256:{}", "a".repeat(64)),
            media_type: "image/png".into(),
            bytes: 10,
            width: 1600,
            height: 900,
            name: Some("wide.png".into()),
        };
        let mut models = crate::config::default_models();
        models[0].image_pixel_budget = Some(crate::types::ImagePixelBudget::Low);
        let connection = resolve_adapter_options(
            "https://api.deepseek.com/anthropic".into(),
            None,
            None,
            256_000,
            None,
            Some(models),
            300_000,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap();
        let mut opts = options(vec![RequestMessage::Input(dsh_llm::RequestUserInput {
            role: "user".into(),
            content: vec![ContentBlock::Image {
                attachment: serde_json::to_value(&image_ref).unwrap(),
                offloaded: None,
            }],
        })]);
        opts.model = "deepseek-flash".into();
        let mut images = PreparedImages {
            messages: opts.messages.clone(),
            images: Default::default(),
            file_ids: Default::default(),
        };
        images.images.insert(
            image_ref.attachment_id.clone(),
            crate::images::InlineImage {
                image_ref,
                data: vec![1, 2, 3],
                variant_id: "v1".into(),
                has_alpha: false,
            },
        );
        let body = serialize(&opts, &connection, &images).unwrap();
        let handle = body["messages"][0]["content"][0]["text"].as_str().unwrap();
        assert!(
            handle.contains("request preview 682x384px"),
            "unexpected handle: {handle}"
        );
    }

    #[test]
    fn developer_changes_map_after_preceding_user() {
        let developer = create_developer_message(
            vec![
                ContentBlock::ToolAddition {
                    tool_name: "search".into(),
                },
                ContentBlock::ToolRemoval {
                    tool_name: "fetch".into(),
                },
                ContentBlock::Text {
                    text: "switch".into(),
                },
            ],
            MessageSource::Other(json!({ "kind": "tool-registry" })),
        );
        let body = body(vec![
            user("hello"),
            RequestMessage::Durable(Message::Developer(developer)),
            assistant(vec![call("a")]),
            RequestMessage::Durable(Message::Tool(create_tool_result_message(
                ToolCallId::new("a"),
                vec![],
                false,
            ))),
        ])
        .unwrap();
        assert_eq!(body["messages"][1]["role"], "system");
        assert_eq!(body["messages"][1]["content"][0]["type"], "tool_addition");
        assert_eq!(body["messages"][1]["content"][1]["type"], "tool_removal");
    }

    #[test]
    fn tool_schema_keeps_defer_loading() {
        let mut opts = options(vec![user("hello")]);
        opts.tools = Some(vec![ToolSchema {
            output: None,
            name: "search".into(),
            description: "Search".into(),
            parameters: json!({}),
            defer_loading: Some(true),
        }]);
        assert_eq!(
            serialize(&opts, &connection(), &prepared(opts.messages.clone())).unwrap()["tools"][0]
                ["defer_loading"],
            true
        );
    }
}
