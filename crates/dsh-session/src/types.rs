//! Session format v4 event and header types with strict admission,
//! `ignorable` handling, and physical `sourceEventSeqs` range encoding.

use std::collections::HashSet;

use dsh_llm::{
    AssistantMessage, AssistantStreamRecord, DeveloperMessage, LlmCallConfig,
    LlmCallConfigAdapterDefaults, LlmFailure, SystemMessage, SystemPromptUpdate, TokenUsage,
    ToolResultMessage, ToolSchema, UserMessage,
};
use dsh_util::{ReasoningEffortId, SessionId, SessionSeq, ToolCallId};
use serde::{de, Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{json, Map, Value};

use crate::known_events::{is_known_session_event_type, is_surface_eligible_type};

pub const SESSION_FORMAT_VERSION: u32 = 4;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionHeader {
    pub version: u32,
    pub id: SessionId,
    pub created_at: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_session: Option<SessionId>,
    pub is_seeded: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub origin: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delegation_depth: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_preset: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct SessionHeaderMeta {
    pub cwd: Option<String>,
    pub parent_session: Option<SessionId>,
    pub created_at: Option<u64>,
    pub is_seeded: bool,
    pub origin: Option<String>,
    pub delegation_depth: Option<u32>,
    pub agent_preset: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum AgentCancelCause {
    User,
    Parent,
    Hook { reason: String },
    Disposed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum TurnEndCancelCause {
    User,
    Parent,
    Hook { reason: String },
    Disposed,
    Legacy,
}

impl From<AgentCancelCause> for TurnEndCancelCause {
    fn from(c: AgentCancelCause) -> Self {
        match c {
            AgentCancelCause::User => Self::User,
            AgentCancelCause::Parent => Self::Parent,
            AgentCancelCause::Hook { reason } => Self::Hook { reason },
            AgentCancelCause::Disposed => Self::Disposed,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum TurnEndReason {
    Completed,
    Aborted { reason: TurnEndCancelCause },
    Blocked,
    Error { error: LlmFailure },
    MaxTokens,
    Interrupted,
    Forked,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EpochHeader {
    pub config: LlmCallConfig,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub adapter_defaults: Option<LlmCallConfigAdapterDefaults>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tools: Option<Vec<ToolSchema>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestContext {
    pub provider: String,
    pub model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub system_prompt_update: Option<SystemPromptUpdate>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RequestHeaderReason {
    Initial,
    Resume,
    Change,
    Series,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum InboxTargetKind {
    NextTurn,
    NextStep,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelSelectionRecord {
    pub provider: String,
    pub model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<ReasoningEffortId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SurfaceOp {
    Append(SurfaceAppendTag),
    Replace {
        op: SurfaceReplaceTag,
        #[serde(rename = "startSeq")]
        start_seq: SessionSeq,
        #[serde(rename = "endSeq")]
        end_seq: SessionSeq,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SurfaceAppendTag {
    Append,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SurfaceReplaceTag {
    Replace,
}

impl SurfaceOp {
    pub fn append() -> Self {
        Self::Append(SurfaceAppendTag::Append)
    }

    pub fn replace(start_seq: SessionSeq, end_seq: SessionSeq) -> Self {
        Self::Replace {
            op: SurfaceReplaceTag::Replace,
            start_seq,
            end_seq,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum SessionEventData {
    TurnStart {
        turn: u64,
    },
    TurnEnd {
        turn: u64,
        reason: TurnEndReason,
    },
    StepStart {
        turn: u64,
        step: u64,
    },
    StepEnd {
        turn: u64,
        step: u64,
    },
    UserMessage(UserMessage),
    DeveloperMessage {
        turn: u64,
        step: u64,
        message: DeveloperMessage,
        header_seq: Option<SessionSeq>,
    },
    SystemMessage {
        turn: u64,
        step: u64,
        message: SystemMessage,
    },
    AssistantMessage {
        turn: u64,
        step: u64,
        message: AssistantMessage,
        stream: Vec<AssistantStreamRecord>,
        usage: Option<TokenUsage>,
        interrupted: Option<bool>,
    },
    AssistantAttempt {
        turn: u64,
        step: u64,
        stream: Vec<AssistantStreamRecord>,
    },
    ToolCall {
        turn: u64,
        step: u64,
        call_id: ToolCallId,
        name: String,
        arguments: String,
    },
    ToolResult {
        turn: u64,
        step: u64,
        message: ToolResultMessage,
        error: Option<Value>,
        meta: Option<Value>,
    },
    RequestHeader {
        header: EpochHeader,
        reason: RequestHeaderReason,
        starts_series: Option<bool>,
    },
    RequestContext(RequestContext),
    SessionEndSeed {
        inherited: Option<bool>,
    },
    AgentInboxSpliced {
        target: InboxTargetKind,
        start: usize,
        removed_count: Option<usize>,
        inserted: Vec<UserMessage>,
        outcome: Option<String>,
    },
    ModelSelection(ModelSelectionRecord),
    /// Known upstream/plugin event types not yet deeply modeled in Rust.
    KnownOpaque {
        event_type: String,
        data: Value,
    },
    /// Unknown future event carrying `ignorable: true`.
    IgnorableUnknown {
        event_type: String,
        data: Value,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct SessionEvent {
    pub payload: SessionEventData,
    pub seq: SessionSeq,
    pub time: u64,
    pub ignorable: Option<bool>,
    pub surface_op: Option<SurfaceOp>,
    pub source_event_seqs: Option<Vec<SessionSeq>>,
}

impl SessionEvent {
    pub fn event_type(&self) -> &str {
        match &self.payload {
            SessionEventData::TurnStart { .. } => "turn/start",
            SessionEventData::TurnEnd { .. } => "turn/end",
            SessionEventData::StepStart { .. } => "step/start",
            SessionEventData::StepEnd { .. } => "step/end",
            SessionEventData::UserMessage(_) => "user/message",
            SessionEventData::DeveloperMessage { .. } => "developer/message",
            SessionEventData::SystemMessage { .. } => "system/message",
            SessionEventData::AssistantMessage { .. } => "assistant/message",
            SessionEventData::AssistantAttempt { .. } => "assistant/attempt",
            SessionEventData::ToolCall { .. } => "tool/call",
            SessionEventData::ToolResult { .. } => "tool/result",
            SessionEventData::RequestHeader { .. } => "request/header",
            SessionEventData::RequestContext(_) => "request/context",
            SessionEventData::SessionEndSeed { .. } => "session/end-seed",
            SessionEventData::AgentInboxSpliced { .. } => "agent/inbox/spliced",
            SessionEventData::ModelSelection(_) => "model/selection",
            SessionEventData::KnownOpaque { event_type, .. }
            | SessionEventData::IgnorableUnknown { event_type, .. } => event_type.as_str(),
        }
    }
}

/// Compress strictly increasing contiguous runs of length >= 3 into `[start, end]` pairs
/// (mirrors `encodeSeqRanges` in `session-format-v1-to-v2/src/codec.ts`).
pub fn encode_seq_ranges(values: &[SessionSeq]) -> Value {
    let nums: Vec<u64> = values.iter().map(|s| s.as_u64()).collect();
    if nums.windows(2).any(|w| w[1] <= w[0]) {
        return Value::Array(nums.into_iter().map(|n| json!(n)).collect());
    }
    let mut out = Vec::new();
    let mut i = 0;
    while i < nums.len() {
        let start = nums[i];
        let mut end = start;
        while i + 1 < nums.len() && nums[i + 1] == end + 1 {
            i += 1;
            end += 1;
        }
        if end - start >= 2 {
            out.push(json!([start, end]));
        } else if end - start == 1 {
            out.push(json!(start));
            out.push(json!(end));
        } else {
            out.push(json!(start));
        }
        i += 1;
    }
    Value::Array(out)
}

/// Decode physical `sourceEventSeqs` containing numbers or `[start, end]` inclusive pairs.
pub fn decode_seq_ranges(val: &Value, max_seq: u64) -> Result<Vec<SessionSeq>, String> {
    let arr = val
        .as_array()
        .ok_or_else(|| "sourceEventSeqs must be an array".to_string())?;
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for entry in arr {
        if let Some(n) = entry.as_u64() {
            if n >= max_seq || !seen.insert(n) {
                return Err(format!("invalid sourceEventSeq {n} for seq {max_seq}"));
            }
            out.push(SessionSeq(n));
        } else if let Some(pair) = entry.as_array() {
            if pair.len() != 2 {
                return Err("sourceEventSeqs range must be a [start, end] pair".to_string());
            }
            let start = pair[0]
                .as_u64()
                .ok_or_else(|| "sourceEventSeqs range start must be integer".to_string())?;
            let end = pair[1]
                .as_u64()
                .ok_or_else(|| "sourceEventSeqs range end must be integer".to_string())?;
            if start > end || end >= max_seq {
                return Err(format!(
                    "sourceEventSeqs range [{start}, {end}] out of bounds for seq {max_seq}"
                ));
            }
            for s in start..=end {
                if !seen.insert(s) {
                    return Err(format!("duplicate seq {s} in sourceEventSeqs"));
                }
                out.push(SessionSeq(s));
            }
        } else {
            return Err("sourceEventSeqs entry must be integer or [start, end]".to_string());
        }
    }
    Ok(out)
}

impl Serialize for SessionEvent {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let data_val = match &self.payload {
            SessionEventData::TurnStart { turn } => json!({ "turn": turn }),
            SessionEventData::TurnEnd { turn, reason } => json!({ "turn": turn, "reason": reason }),
            SessionEventData::StepStart { turn, step } => json!({ "turn": turn, "step": step }),
            SessionEventData::StepEnd { turn, step } => json!({ "turn": turn, "step": step }),
            SessionEventData::UserMessage(m) => {
                serde_json::to_value(m).map_err(serde::ser::Error::custom)?
            }
            SessionEventData::DeveloperMessage {
                turn,
                step,
                message,
                header_seq,
            } => {
                let mut obj = json!({ "turn": turn, "step": step, "message": message });
                if let Some(hs) = header_seq {
                    obj["headerSeq"] = json!(hs);
                }
                obj
            }
            SessionEventData::SystemMessage {
                turn,
                step,
                message,
            } => json!({ "turn": turn, "step": step, "message": message }),
            SessionEventData::AssistantMessage {
                turn,
                step,
                message,
                stream,
                usage,
                interrupted,
            } => {
                let mut obj = json!({
                    "turn": turn,
                    "step": step,
                    "message": message,
                    "stream": stream,
                });
                if let Some(u) = usage {
                    obj["usage"] = serde_json::to_value(u).map_err(serde::ser::Error::custom)?;
                }
                if let Some(int) = interrupted {
                    obj["interrupted"] = json!(int);
                }
                obj
            }
            SessionEventData::AssistantAttempt { turn, step, stream } => {
                json!({ "turn": turn, "step": step, "stream": stream })
            }
            SessionEventData::ToolCall {
                turn,
                step,
                call_id,
                name,
                arguments,
            } => json!({
                "turn": turn,
                "step": step,
                "callId": call_id,
                "name": name,
                "arguments": arguments,
            }),
            SessionEventData::ToolResult {
                turn,
                step,
                message,
                error,
                meta,
            } => {
                let mut obj = json!({ "turn": turn, "step": step, "message": message });
                if let Some(e) = error {
                    obj["error"] = e.clone();
                }
                if let Some(m) = meta {
                    obj["meta"] = m.clone();
                }
                obj
            }
            SessionEventData::RequestHeader {
                header,
                reason,
                starts_series,
            } => {
                let mut obj = json!({ "header": header, "reason": reason });
                if let Some(ss) = starts_series {
                    obj["startsSeries"] = json!(ss);
                }
                obj
            }
            SessionEventData::RequestContext(rc) => {
                serde_json::to_value(rc).map_err(serde::ser::Error::custom)?
            }
            SessionEventData::SessionEndSeed { inherited } => {
                let mut obj = Map::new();
                if let Some(i) = inherited {
                    obj.insert("inherited".into(), json!(i));
                }
                Value::Object(obj)
            }
            SessionEventData::AgentInboxSpliced {
                target,
                start,
                removed_count,
                inserted,
                outcome,
            } => {
                let mut obj = json!({
                    "target": target,
                    "start": start,
                    "inserted": inserted,
                });
                if let Some(rc) = removed_count {
                    obj["removedCount"] = json!(rc);
                }
                if let Some(o) = outcome {
                    obj["outcome"] = json!(o);
                }
                obj
            }
            SessionEventData::ModelSelection(ms) => {
                serde_json::to_value(ms).map_err(serde::ser::Error::custom)?
            }
            SessionEventData::KnownOpaque { data, .. }
            | SessionEventData::IgnorableUnknown { data, .. } => data.clone(),
        };

        let mut root = Map::new();
        root.insert("type".into(), json!(self.event_type()));
        root.insert("seq".into(), json!(self.seq));
        root.insert("time".into(), json!(self.time));
        root.insert("data".into(), data_val);
        if let Some(ign) = self.ignorable {
            root.insert("ignorable".into(), json!(ign));
        }
        if let Some(ref op) = self.surface_op {
            root.insert(
                "surfaceOp".into(),
                serde_json::to_value(op).map_err(serde::ser::Error::custom)?,
            );
        }
        if let Some(ref seqs) = self.source_event_seqs {
            root.insert("sourceEventSeqs".into(), encode_seq_ranges(seqs));
        }
        root.serialize(serializer)
    }
}

const ALLOWED_EVENT_KEYS: &[&str] = &[
    "type",
    "seq",
    "time",
    "data",
    "ignorable",
    "surfaceOp",
    "sourceEventSeqs",
];

impl<'de> Deserialize<'de> for SessionEvent {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let obj = Map::<String, Value>::deserialize(deserializer)?;
        for key in obj.keys() {
            if !ALLOWED_EVENT_KEYS.contains(&key.as_str()) {
                return Err(de::Error::custom(format!(
                    "unexpected session event field {key:?}"
                )));
            }
        }
        let ev_type = obj
            .get("type")
            .and_then(|v| v.as_str())
            .ok_or_else(|| de::Error::missing_field("type"))?
            .to_string();
        let seq = obj
            .get("seq")
            .and_then(|v| v.as_u64())
            .map(SessionSeq)
            .ok_or_else(|| de::Error::missing_field("seq"))?;
        let time = obj
            .get("time")
            .and_then(|v| v.as_u64())
            .ok_or_else(|| de::Error::missing_field("time"))?;
        let data = obj
            .get("data")
            .cloned()
            .ok_or_else(|| de::Error::missing_field("data"))?;

        let ignorable = match obj.get("ignorable") {
            None => None,
            Some(Value::Bool(true)) => Some(true),
            Some(_) => {
                return Err(de::Error::custom(
                    "session event ignorable must be true when present",
                ));
            }
        };

        let surface_op = match obj.get("surfaceOp") {
            None => None,
            Some(v) => Some(serde_json::from_value(v.clone()).map_err(de::Error::custom)?),
        };

        let source_event_seqs = match obj.get("sourceEventSeqs") {
            None => None,
            Some(v) => Some(decode_seq_ranges(v, seq.as_u64()).map_err(de::Error::custom)?),
        };

        let payload = parse_event_payload(&ev_type, data, ignorable).map_err(de::Error::custom)?;
        let ev = SessionEvent {
            payload,
            seq,
            time,
            ignorable,
            surface_op,
            source_event_seqs,
        };
        validate_session_event_data(&ev).map_err(de::Error::custom)?;
        Ok(ev)
    }
}

fn parse_event_payload(
    ev_type: &str,
    data: Value,
    ignorable: Option<bool>,
) -> Result<SessionEventData, String> {
    let err = |e: serde_json::Error| format!("malformed {ev_type:?} event data: {e}");
    match ev_type {
        "turn/start" => {
            #[derive(Deserialize)]
            struct D {
                turn: u64,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::TurnStart { turn: d.turn })
        }
        "turn/end" => {
            #[derive(Deserialize)]
            struct D {
                turn: u64,
                reason: TurnEndReason,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::TurnEnd {
                turn: d.turn,
                reason: d.reason,
            })
        }
        "step/start" => {
            #[derive(Deserialize)]
            struct D {
                turn: u64,
                step: u64,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::StepStart {
                turn: d.turn,
                step: d.step,
            })
        }
        "step/end" => {
            #[derive(Deserialize)]
            struct D {
                turn: u64,
                step: u64,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::StepEnd {
                turn: d.turn,
                step: d.step,
            })
        }
        "user/message" => {
            let m: UserMessage = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::UserMessage(m))
        }
        "developer/message" => {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct D {
                turn: u64,
                step: u64,
                message: DeveloperMessage,
                header_seq: Option<SessionSeq>,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::DeveloperMessage {
                turn: d.turn,
                step: d.step,
                message: d.message,
                header_seq: d.header_seq,
            })
        }
        "system/message" => {
            #[derive(Deserialize)]
            struct D {
                turn: u64,
                step: u64,
                message: SystemMessage,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::SystemMessage {
                turn: d.turn,
                step: d.step,
                message: d.message,
            })
        }
        "assistant/message" => {
            #[derive(Deserialize)]
            struct D {
                turn: u64,
                step: u64,
                message: AssistantMessage,
                stream: Vec<AssistantStreamRecord>,
                usage: Option<TokenUsage>,
                interrupted: Option<bool>,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::AssistantMessage {
                turn: d.turn,
                step: d.step,
                message: d.message,
                stream: d.stream,
                usage: d.usage,
                interrupted: d.interrupted,
            })
        }
        "assistant/attempt" => {
            #[derive(Deserialize)]
            struct D {
                turn: u64,
                step: u64,
                stream: Vec<AssistantStreamRecord>,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::AssistantAttempt {
                turn: d.turn,
                step: d.step,
                stream: d.stream,
            })
        }
        "tool/call" => {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct D {
                turn: u64,
                step: u64,
                call_id: ToolCallId,
                name: String,
                arguments: String,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::ToolCall {
                turn: d.turn,
                step: d.step,
                call_id: d.call_id,
                name: d.name,
                arguments: d.arguments,
            })
        }
        "tool/result" => {
            #[derive(Deserialize)]
            struct D {
                turn: u64,
                step: u64,
                message: ToolResultMessage,
                error: Option<Value>,
                meta: Option<Value>,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::ToolResult {
                turn: d.turn,
                step: d.step,
                message: d.message,
                error: d.error,
                meta: d.meta,
            })
        }
        "request/header" => {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct D {
                header: EpochHeader,
                reason: RequestHeaderReason,
                starts_series: Option<bool>,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::RequestHeader {
                header: d.header,
                reason: d.reason,
                starts_series: d.starts_series,
            })
        }
        "request/context" => {
            let rc: RequestContext = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::RequestContext(rc))
        }
        "session/end-seed" => {
            #[derive(Deserialize)]
            struct D {
                inherited: Option<bool>,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::SessionEndSeed {
                inherited: d.inherited,
            })
        }
        "agent/inbox/spliced" => {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct D {
                target: InboxTargetKind,
                start: usize,
                removed_count: Option<usize>,
                inserted: Vec<UserMessage>,
                outcome: Option<String>,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::AgentInboxSpliced {
                target: d.target,
                start: d.start,
                removed_count: d.removed_count,
                inserted: d.inserted,
                outcome: d.outcome,
            })
        }
        "model/selection" => {
            let ms: ModelSelectionRecord = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::ModelSelection(ms))
        }
        other => {
            if is_known_session_event_type(other) || other.starts_with("plugin:") {
                Ok(SessionEventData::KnownOpaque {
                    event_type: other.to_string(),
                    data,
                })
            } else if ignorable == Some(true) {
                Ok(SessionEventData::IgnorableUnknown {
                    event_type: other.to_string(),
                    data,
                })
            } else {
                Err(format!(
                    "unsupported session event type {other:?} without ignorable: true (upgrade harness)"
                ))
            }
        }
    }
}

/// Validate event-local surface metadata and v4 payload invariants (mirrors `surface.ts` + `tool-role.ts`).
pub fn validate_session_event_data(ev: &SessionEvent) -> Result<(), String> {
    let ev_type = ev.event_type();
    if is_surface_eligible_type(ev_type) {
        if ev.surface_op.is_none() {
            return Err(format!(
                "surface-eligible event {ev_type:?} requires surfaceOp"
            ));
        }
        if let Some(SurfaceOp::Replace {
            start_seq, end_seq, ..
        }) = ev.surface_op
            && (start_seq >= ev.seq || end_seq >= ev.seq) {
                return Err(format!(
                    "surface replace at seq {} must reference earlier events",
                    ev.seq
                ));
            }
        if matches!(ev.payload, SessionEventData::AssistantMessage { .. })
            && ev.source_event_seqs.is_some()
        {
            return Err("assistant/message cannot carry sourceEventSeqs".to_string());
        }
    } else if !matches!(ev.payload, SessionEventData::IgnorableUnknown { .. })
        && (ev.surface_op.is_some() || ev.source_event_seqs.is_some())
    {
        return Err(format!(
            "non-surface event {ev_type:?} cannot carry surfaceOp or sourceEventSeqs"
        ));
    }

    match &ev.payload {
        SessionEventData::ToolResult { message, error, .. } => {
            if error.is_some() && message.is_error != Some(true) {
                return Err("tool/result error requires message.isError === true".to_string());
            }
            if let dsh_llm::MessageSource::Tool(ref ts) = message.source {
                if ts.call_id != message.tool_call_id {
                    return Err("tool/result requires toolCallId matching source.callId".to_string());
                }
            } else {
                return Err("tool/result requires tool source".to_string());
            }
        }
        SessionEventData::RequestHeader { header, .. } => {
            if let Some(ref tools) = header.tools
                && tools.is_empty() {
                    return Err("request/header must omit empty tools".to_string());
                }
        }
        _ => {}
    }

    Ok(())
}
