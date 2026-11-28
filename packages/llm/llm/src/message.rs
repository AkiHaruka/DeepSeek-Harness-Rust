//! Conversation message types and constructors aligned with `@deepseek-ai/dsh-llm/message`.
//! Every message struct embeds its fixed `"role"` marker so direct serialization inside
//! `SessionEvent` (`user/message`, `system/message`, `developer/message`, `assistant/message`,
//! `tool/result`) always emits `"role"` on disk and wire.

use dsh_util::{random_uuid, MessageId, ToolCallId};
use serde::{de, Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

use crate::types::ContentBlock;

macro_rules! role_marker {
    ($name:ident, $role:literal) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
        pub struct $name;

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str($role)
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let s = String::deserialize(deserializer)?;
                if s == $role {
                    Ok($name)
                } else {
                    Err(de::Error::custom(format!(
                        "expected role {:?}, got {:?}",
                        $role, s
                    )))
                }
            }
        }
    };
}

role_marker!(SystemRole, "system");
role_marker!(DeveloperRole, "developer");
role_marker!(UserRole, "user");
role_marker!(AssistantRole, "assistant");
role_marker!(ToolRole, "tool");

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelMessageSource {
    pub provider: String,
    pub model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replay_state: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolMessageSource {
    pub call_id: ToolCallId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SystemPromptMessageSource {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub complete: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reset: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sections: Option<Vec<Value>>,
}

/// Producer source of a message. Open-ended via `Other` for plugin-defined sources.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
#[serde(from = "MessageSourceWire")]
pub enum MessageSource {
    User,
    Model(ModelMessageSource),
    Tool(ToolMessageSource),
    SystemPrompt(SystemPromptMessageSource),
    #[serde(untagged)]
    Other(Value),
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
enum MessageSourceWire {
    User {
        #[serde(rename = "clientTimeZone")]
        client_time_zone: Option<String>,
        #[serde(flatten)]
        extra: serde_json::Map<String, Value>,
    },
    Model(ModelMessageSource),
    Tool(ToolMessageSource),
    SystemPrompt(SystemPromptMessageSource),
    #[serde(untagged)]
    Other(Value),
}

impl From<MessageSourceWire> for MessageSource {
    fn from(source: MessageSourceWire) -> Self {
        match source {
            MessageSourceWire::User { client_time_zone, mut extra } => {
                if extra.is_empty() {
                    Self::user_in_time_zone(client_time_zone)
                } else {
                    extra.insert("kind".into(), Value::String("user".into()));
                    if let Some(zone) = client_time_zone {
                        extra.insert("clientTimeZone".into(), Value::String(zone));
                    }
                    Self::Other(Value::Object(extra))
                }
            }
            MessageSourceWire::Model(model) => Self::Model(model),
            MessageSourceWire::Tool(tool) => Self::Tool(tool),
            MessageSourceWire::SystemPrompt(prompt) => Self::SystemPrompt(prompt),
            MessageSourceWire::Other(value) => Self::Other(value),
        }
    }
}

impl MessageSource {
    pub fn user_in_time_zone(time_zone: Option<String>) -> Self {
        match time_zone {
            Some(zone) => Self::Other(serde_json::json!({ "kind": "user", "clientTimeZone": zone })),
            None => Self::User,
        }
    }

    pub fn is_user(&self) -> bool {
        matches!(self, Self::User)
            || matches!(self, Self::Other(value) if value.get("kind").and_then(Value::as_str) == Some("user"))
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SystemMessage {
    pub id: MessageId,
    pub role: SystemRole,
    pub content: Vec<ContentBlock>,
    pub source: MessageSource,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DeveloperMessage {
    pub id: MessageId,
    pub role: DeveloperRole,
    pub content: Vec<ContentBlock>,
    pub source: MessageSource,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UserMessage {
    pub id: MessageId,
    pub role: UserRole,
    pub content: Vec<ContentBlock>,
    pub source: MessageSource,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AssistantMessage {
    pub id: MessageId,
    pub role: AssistantRole,
    pub content: Vec<ContentBlock>,
    pub source: MessageSource,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolResultMessage {
    pub id: MessageId,
    pub role: ToolRole,
    pub content: Vec<ContentBlock>,
    pub source: MessageSource,
    pub tool_call_id: ToolCallId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_error: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Message {
    System(SystemMessage),
    Developer(DeveloperMessage),
    User(UserMessage),
    Assistant(AssistantMessage),
    Tool(ToolResultMessage),
}

impl Message {
    pub fn id(&self) -> &MessageId {
        match self {
            Self::System(m) => &m.id,
            Self::Developer(m) => &m.id,
            Self::User(m) => &m.id,
            Self::Assistant(m) => &m.id,
            Self::Tool(m) => &m.id,
        }
    }

    pub fn role(&self) -> &'static str {
        match self {
            Self::System(_) => "system",
            Self::Developer(_) => "developer",
            Self::User(_) => "user",
            Self::Assistant(_) => "assistant",
            Self::Tool(_) => "tool",
        }
    }

    pub fn content(&self) -> &[ContentBlock] {
        match self {
            Self::System(m) => &m.content,
            Self::Developer(m) => &m.content,
            Self::User(m) => &m.content,
            Self::Assistant(m) => &m.content,
            Self::Tool(m) => &m.content,
        }
    }
}

pub fn create_system_message(text: &str) -> SystemMessage {
    SystemMessage {
        id: MessageId::new(random_uuid()),
        role: SystemRole,
        content: if text.is_empty() {
            Vec::new()
        } else {
            vec![ContentBlock::Text {
                text: text.to_string(),
            }]
        },
        source: MessageSource::SystemPrompt(SystemPromptMessageSource {
            complete: None,
            reset: None,
            sections: None,
        }),
    }
}

pub fn create_developer_message(
    content: Vec<ContentBlock>,
    source: MessageSource,
) -> DeveloperMessage {
    DeveloperMessage {
        id: MessageId::new(random_uuid()),
        role: DeveloperRole,
        content,
        source,
    }
}

pub fn create_user_message(content: Vec<ContentBlock>, source: MessageSource) -> UserMessage {
    UserMessage {
        id: MessageId::new(random_uuid()),
        role: UserRole,
        content,
        source,
    }
}

pub fn create_assistant_message(
    content: Vec<ContentBlock>,
    provider: impl Into<String>,
    model: impl Into<String>,
    replay_state: Option<Value>,
) -> AssistantMessage {
    AssistantMessage {
        id: MessageId::new(random_uuid()),
        role: AssistantRole,
        content,
        source: MessageSource::Model(ModelMessageSource {
            provider: provider.into(),
            model: model.into(),
            replay_state,
        }),
    }
}

pub fn create_tool_result_message(
    call_id: ToolCallId,
    content: Vec<ContentBlock>,
    is_error: bool,
) -> ToolResultMessage {
    ToolResultMessage {
        id: MessageId::new(random_uuid()),
        role: ToolRole,
        content,
        source: MessageSource::Tool(ToolMessageSource {
            call_id: call_id.clone(),
        }),
        tool_call_id: call_id,
        is_error: if is_error { Some(true) } else { None },
    }
}

pub fn extract_text_content(content: &[ContentBlock], separator: &str, trim: bool) -> String {
    let mut parts = Vec::new();
    for block in content {
        if let ContentBlock::Text { text } = block {
            if trim {
                let t = text.trim();
                if !t.is_empty() {
                    parts.push(t);
                }
            } else {
                parts.push(text.as_str());
            }
        }
    }
    parts.join(separator)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::assembler::BlockAssembler;
    use crate::assistant_stream::AssistantStreamAccumulator;
    use crate::types::{ContentBlockType, FinishReason, ReplayEnvelope, StreamChunk};

    #[test]
    fn message_structs_include_exact_role_field() {
        let um = create_user_message(
            vec![ContentBlock::Text {
                text: "hi".into(),
            }],
            MessageSource::User,
        );
        let json = serde_json::to_value(&um).unwrap();
        assert_eq!(json["role"], "user");
        let roundtrip: Message = serde_json::from_value(json).unwrap();
        assert_eq!(roundtrip.role(), "user");

        let tm = create_tool_result_message(
            ToolCallId::new("c1"),
            vec![ContentBlock::Text { text: "ok".into() }],
            true,
        );
        let tjson = serde_json::to_value(&tm).unwrap();
        assert_eq!(tjson["role"], "tool");
        assert_eq!(tjson["toolCallId"], "c1");
        assert_eq!(tjson["isError"], true);
        let t_roundtrip: ToolResultMessage = serde_json::from_value(tjson).unwrap();
        assert_eq!(t_roundtrip.tool_call_id.as_str(), "c1");
    }

    #[test]
    fn assembler_drops_tool_calls_and_replay_on_max_tokens() {
        let mut asm = BlockAssembler::new();
        asm.push(&StreamChunk::BlockStart {
            index: 0,
            block_type: ContentBlockType::Text,
        });
        asm.push(&StreamChunk::TextDelta {
            index: 0,
            text: "partial".into(),
        });
        asm.push(&StreamChunk::BlockStart {
            index: 1,
            block_type: ContentBlockType::ToolCall,
        });
        asm.push(&StreamChunk::ToolCallDelta {
            index: 1,
            id: ToolCallId::new("call_1"),
            name: Some("bash".into()),
            arguments_delta: "{\"cmd\":".into(),
        });
        asm.push(&StreamChunk::Finish {
            reason: FinishReason::MaxTokens,
            replay_state: Some(ReplayEnvelope {
                response: serde_json::json!({"kind": "deepseek-messages", "version": 1, "model": "m"}),
                blocks: Some(vec![
                    serde_json::json!({"type": "text"}),
                    serde_json::json!({"type": "tool-call"}),
                ]),
            }),
        });

        let blocks = asm.blocks();
        assert_eq!(blocks.len(), 1);
        assert!(matches!(&blocks[0], ContentBlock::Text { text } if text == "partial"));

        let msg = asm.message("deepseek-official", "m");
        if let MessageSource::Model(ms) = msg.source {
            let env: ReplayEnvelope = serde_json::from_value(ms.replay_state.unwrap()).unwrap();
            assert_eq!(env.blocks.unwrap().len(), 1);
        } else {
            panic!("expected model source");
        }
    }

    #[test]
    fn accumulator_packs_contiguous_deltas() {
        let mut acc = AssistantStreamAccumulator::new();
        acc.push(
            100,
            StreamChunk::TextDelta {
                index: 0,
                text: "a".into(),
            },
        );
        acc.push(
            115,
            StreamChunk::TextDelta {
                index: 0,
                text: "b".into(),
            },
        );
        let snap = acc.snapshot();
        assert_eq!(snap.len(), 1);
        let val = serde_json::to_value(&snap[0]).unwrap();
        assert_eq!(val["type"], "text-chunks");
        assert_eq!(val["time0"], 100);
        assert_eq!(val["dt"], serde_json::json!([15]));
        assert_eq!(val["texts"], serde_json::json!(["a", "b"]));
    }
}
