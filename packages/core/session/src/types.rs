//! Session format v4 event and header types with strict admission,
//! `ignorable` handling, and physical `sourceEventSeqs` range encoding.

use std::collections::HashSet;

use dsh_llm::{
    AssistantMessage, AssistantStreamRecord, ContentBlock, DeveloperMessage, LlmCallConfig,
    LlmCallConfigAdapterDefaults, LlmFailure, SystemMessage, SystemPromptUpdate, TokenUsage,
    ToolResultMessage, ToolSchema, UserMessage,
};
use dsh_util::{ReasoningEffortId, SessionId, SessionSeq, ToolCallId};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use serde_json::{Map, Value, json};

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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SeqRange {
    pub start: SessionSeq,
    pub end: SessionSeq,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImageOffloadTarget {
    pub seq: SessionSeq,
    pub image_indexes: Vec<usize>,
}

fn serialize_delay_ms<S>(value: &f64, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    if value.is_finite() && value.fract() == 0.0 {
        if *value >= 0.0 {
            serializer.serialize_u64(*value as u64)
        } else {
            serializer.serialize_i64(*value as i64)
        }
    } else {
        serializer.serialize_f64(*value)
    }
}

/// Durable provider-routed retry scheduled before a cancellable wait.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LlmRetryEventData {
    pub retry_id: String,
    pub turn: u64,
    pub step: u64,
    pub provider: String,
    pub mode: dsh_llm::RetryMode,
    pub policy_key: String,
    pub retry: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_retries: Option<u32>,
    #[serde(serialize_with = "serialize_delay_ms")]
    pub delay_ms: f64,
    pub failure: LlmFailure,
}

/// Durable transition written after a retry wait completes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LlmRetryStartedEventData {
    pub retry_id: String,
    pub turn: u64,
    pub step: u64,
    pub retry: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionSummaryData {
    pub compaction_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_command_id: Option<String>,
    pub summary: Vec<ContentBlock>,
    pub shadowed_range: SeqRange,
    pub shadowed_seqs: Vec<SessionSeq>,
    pub shadowed_token_count: usize,
    pub provider: String,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<TokenUsage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_output: Option<Vec<ContentBlock>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub llm_stream_call: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PresentedFileRecord {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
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
    /// Opaque forward-compatible surface operation carried by `ignorable: true` future/plugin events.
    Opaque(Value),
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
        error: Option<ToolResultError>,
        meta: Option<Value>,
    },
    RequestHeader {
        header: EpochHeader,
        reason: RequestHeaderReason,
        starts_series: Option<bool>,
    },
    RequestContext(RequestContext),
    LlmRetry(LlmRetryEventData),
    LlmRetryStarted(LlmRetryStartedEventData),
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
    SandboxMode {
        mode: String,
        source: Option<String>,
    },
    ApprovalPolicy {
        policy: String,
        source: Option<String>,
    },
    ApprovalAsked {
        id: String,
        tool_name: String,
        call_id: Option<ToolCallId>,
        reason: Option<String>,
    },
    ApprovalDecided {
        id: String,
        outcome: Value,
    },
    PermissionPreset {
        preset: String,
    },
    CompactionStart {
        compaction_id: String,
        source_command_id: Option<String>,
        turn: Option<u64>,
        extra: Value,
    },
    CompactionEnd {
        compaction_id: String,
        source_command_id: Option<String>,
        turn: Option<u64>,
        error: Option<String>,
    },
    CompactionSummary(Box<CompactionSummaryData>),
    CompactionPrune(Value),
    ImageOffload {
        targets: Vec<ImageOffloadTarget>,
    },
    AgentPresetSelected {
        agent_preset: String,
    },
    GoalChange(Value),
    TeamMode {
        enabled: bool,
    },
    TeamTask {
        version: u32,
        team_id: String,
        task: Value,
    },
    TeamMember {
        version: u32,
        team_id: String,
        member: Value,
    },
    TeamMessageQueued {
        version: u32,
        team_id: String,
        message: Value,
    },
    TeamMessageDelivered {
        version: u32,
        team_id: String,
        message_id: String,
        target_id: String,
    },
    DeliverablesPresented {
        turn: u64,
        call_id: ToolCallId,
        files: Vec<PresentedFileRecord>,
    },
    WorkspaceChanges(Value),
    ScheduleChange(Value),
    SessionTitle {
        title: String,
        extra: Value,
    },
    PlanMode {
        active: bool,
    },
    TodoWrite {
        todos: Value,
    },
    CommandRun {
        command_id: String,
        name: String,
        args: Option<String>,
        source: Value,
    },
    CommandDone {
        command_id: String,
        kind: String,
        text: Option<String>,
        source_event_seq: Option<SessionSeq>,
    },
    SubagentDescriptor(Value),
    WorkingDirectoryChange {
        cwd: String,
    },
    WorkspaceRootChange {
        root: String,
    },
    ActionCardsDecision(Value),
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

/// Failure identity carried by `tool/result` outside model content.
/// Upstream declares exactly `{ name, code, reason? }` and allows it only when the
/// result message has `isError: true`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolResultError {
    pub name: String,
    pub code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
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
            SessionEventData::LlmRetry(_) => "llm/retry",
            SessionEventData::LlmRetryStarted(_) => "llm/retry-started",
            SessionEventData::SessionEndSeed { .. } => "session/end-seed",
            SessionEventData::AgentInboxSpliced { .. } => "agent/inbox/spliced",
            SessionEventData::ModelSelection(_) => "model/selection",
            SessionEventData::SandboxMode { .. } => "sandbox/mode",
            SessionEventData::ApprovalPolicy { .. } => "approval/policy",
            SessionEventData::ApprovalAsked { .. } => "approval/asked",
            SessionEventData::ApprovalDecided { .. } => "approval/decided",
            SessionEventData::PermissionPreset { .. } => "permission/preset",
            SessionEventData::CompactionStart { .. } => "compaction/start",
            SessionEventData::CompactionEnd { .. } => "compaction/end",
            SessionEventData::CompactionSummary(_) => "compaction/summary",
            SessionEventData::CompactionPrune(_) => "compaction/prune",
            SessionEventData::ImageOffload { .. } => "image/offload",
            SessionEventData::AgentPresetSelected { .. } => "agent-preset/selected",
            SessionEventData::GoalChange(_) => "goal/change",
            SessionEventData::TeamMode { .. } => "team/mode",
            SessionEventData::TeamTask { .. } => "team/task",
            SessionEventData::TeamMember { .. } => "team/member",
            SessionEventData::TeamMessageQueued { .. } => "team/message/queued",
            SessionEventData::TeamMessageDelivered { .. } => "team/message/delivered",
            SessionEventData::DeliverablesPresented { .. } => "deliverables/presented",
            SessionEventData::WorkspaceChanges(_) => "workspace/changes",
            SessionEventData::ScheduleChange(_) => "schedule/change",
            SessionEventData::SessionTitle { .. } => "session/title",
            SessionEventData::PlanMode { .. } => "plan/mode",
            SessionEventData::TodoWrite { .. } => "todo/write",
            SessionEventData::CommandRun { .. } => "command/run",
            SessionEventData::CommandDone { .. } => "command/done",
            SessionEventData::SubagentDescriptor(_) => "subagent/descriptor",
            SessionEventData::WorkingDirectoryChange { .. } => "working-directory/change",
            SessionEventData::WorkspaceRootChange { .. } => "workspace-root/change",
            SessionEventData::ActionCardsDecision(_) => "action-cards/decision",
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
                    obj["error"] = serde_json::to_value(e).unwrap_or(Value::Null);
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
            SessionEventData::LlmRetry(retry) => {
                serde_json::to_value(retry).map_err(serde::ser::Error::custom)?
            }
            SessionEventData::LlmRetryStarted(retry) => {
                serde_json::to_value(retry).map_err(serde::ser::Error::custom)?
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
            SessionEventData::SandboxMode { mode, source } => {
                let mut obj = json!({ "mode": mode });
                if let Some(s) = source {
                    obj["source"] = json!(s);
                }
                obj
            }
            SessionEventData::ApprovalPolicy { policy, source } => {
                let mut obj = json!({ "policy": policy });
                if let Some(s) = source {
                    obj["source"] = json!(s);
                }
                obj
            }
            SessionEventData::ApprovalAsked {
                id,
                tool_name,
                call_id,
                reason,
            } => {
                let mut obj = json!({ "id": id, "toolName": tool_name });
                if let Some(cid) = call_id {
                    obj["callId"] = json!(cid);
                }
                if let Some(r) = reason {
                    obj["reason"] = json!(r);
                }
                obj
            }
            SessionEventData::ApprovalDecided { id, outcome } => {
                json!({ "id": id, "outcome": outcome })
            }
            SessionEventData::PermissionPreset { preset } => json!({ "preset": preset }),
            SessionEventData::CompactionStart {
                compaction_id,
                source_command_id,
                turn,
                extra,
            } => {
                let mut obj = if extra.is_object() {
                    extra.clone()
                } else {
                    json!({})
                };
                obj["compactionId"] = json!(compaction_id);
                if let Some(sc) = source_command_id {
                    obj["sourceCommandId"] = json!(sc);
                }
                // Upstream declares `turn: number | null`; the key is always present.
                obj["turn"] = json!(turn);
                obj
            }
            SessionEventData::CompactionEnd {
                compaction_id,
                source_command_id,
                turn,
                error,
            } => {
                let mut obj = json!({ "compactionId": compaction_id });
                if let Some(sc) = source_command_id {
                    obj["sourceCommandId"] = json!(sc);
                }
                obj["turn"] = json!(turn);
                if let Some(e) = error {
                    obj["error"] = json!(e);
                }
                obj
            }
            SessionEventData::CompactionSummary(sum) => {
                serde_json::to_value(sum).map_err(serde::ser::Error::custom)?
            }
            SessionEventData::CompactionPrune(v) => v.clone(),
            SessionEventData::ImageOffload { targets } => json!({ "targets": targets }),
            SessionEventData::AgentPresetSelected { agent_preset } => {
                json!({ "agentPreset": agent_preset })
            }
            SessionEventData::GoalChange(v) => v.clone(),
            SessionEventData::TeamMode { enabled } => json!({ "enabled": enabled }),
            SessionEventData::TeamTask {
                version,
                team_id,
                task,
            } => json!({ "version": version, "teamId": team_id, "task": task }),
            SessionEventData::TeamMember {
                version,
                team_id,
                member,
            } => json!({ "version": version, "teamId": team_id, "member": member }),
            SessionEventData::TeamMessageQueued {
                version,
                team_id,
                message,
            } => json!({ "version": version, "teamId": team_id, "message": message }),
            SessionEventData::TeamMessageDelivered {
                version,
                team_id,
                message_id,
                target_id,
            } => json!({
                "version": version,
                "teamId": team_id,
                "messageId": message_id,
                "targetId": target_id,
            }),
            SessionEventData::DeliverablesPresented {
                turn,
                call_id,
                files,
            } => json!({ "turn": turn, "callId": call_id, "files": files }),
            SessionEventData::WorkspaceChanges(v) | SessionEventData::ScheduleChange(v) => {
                v.clone()
            }
            SessionEventData::SessionTitle { title, extra } => {
                let mut obj = if extra.is_object() {
                    extra.clone()
                } else {
                    json!({})
                };
                obj["title"] = json!(title);
                obj
            }
            SessionEventData::PlanMode { active } => json!({ "active": active }),
            SessionEventData::TodoWrite { todos } => json!({ "todos": todos }),
            SessionEventData::CommandRun {
                command_id,
                name,
                args,
                source,
            } => {
                let mut obj = json!({
                    "commandId": command_id,
                    "name": name,
                    "source": source,
                });
                if let Some(a) = args {
                    obj["args"] = json!(a);
                }
                obj
            }
            SessionEventData::CommandDone {
                command_id,
                kind,
                text,
                source_event_seq,
            } => {
                let mut obj = json!({ "commandId": command_id, "kind": kind });
                if let Some(t) = text {
                    obj["text"] = json!(t);
                }
                if let Some(seq) = source_event_seq {
                    obj["sourceEventSeq"] = json!(seq);
                }
                obj
            }
            SessionEventData::SubagentDescriptor(v) => v.clone(),
            SessionEventData::WorkingDirectoryChange { cwd } => json!({ "cwd": cwd }),
            SessionEventData::WorkspaceRootChange { root } => json!({ "root": root }),
            SessionEventData::ActionCardsDecision(v) => v.clone(),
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
                error: Option<ToolResultError>,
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
        "llm/retry" => {
            let retry: LlmRetryEventData = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::LlmRetry(retry))
        }
        "llm/retry-started" => {
            let retry: LlmRetryStartedEventData = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::LlmRetryStarted(retry))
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
        "sandbox/mode" => {
            #[derive(Deserialize)]
            struct D {
                mode: String,
                source: Option<String>,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::SandboxMode {
                mode: d.mode,
                source: d.source,
            })
        }
        "approval/policy" => {
            #[derive(Deserialize)]
            struct D {
                policy: String,
                source: Option<String>,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::ApprovalPolicy {
                policy: d.policy,
                source: d.source,
            })
        }
        "approval/asked" => {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct D {
                id: String,
                tool_name: String,
                call_id: Option<ToolCallId>,
                reason: Option<String>,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::ApprovalAsked {
                id: d.id,
                tool_name: d.tool_name,
                call_id: d.call_id,
                reason: d.reason,
            })
        }
        "approval/decided" => {
            #[derive(Deserialize)]
            struct D {
                id: String,
                outcome: Value,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::ApprovalDecided {
                id: d.id,
                outcome: d.outcome,
            })
        }
        "permission/preset" => {
            #[derive(Deserialize)]
            struct D {
                preset: String,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::PermissionPreset { preset: d.preset })
        }
        "compaction/start" => {
            let obj = data.clone();
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct D {
                compaction_id: String,
                source_command_id: Option<String>,
                turn: Option<u64>,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::CompactionStart {
                compaction_id: d.compaction_id,
                source_command_id: d.source_command_id,
                turn: d.turn,
                extra: obj,
            })
        }
        "compaction/end" => {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct D {
                compaction_id: String,
                source_command_id: Option<String>,
                turn: Option<u64>,
                error: Option<String>,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::CompactionEnd {
                compaction_id: d.compaction_id,
                source_command_id: d.source_command_id,
                turn: d.turn,
                error: d.error,
            })
        }
        "compaction/summary" => {
            let sum: CompactionSummaryData = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::CompactionSummary(Box::new(sum)))
        }
        "compaction/prune" => Ok(SessionEventData::CompactionPrune(data)),
        "image/offload" => {
            #[derive(Deserialize)]
            struct D {
                targets: Vec<ImageOffloadTarget>,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::ImageOffload { targets: d.targets })
        }
        "agent-preset/selected" => {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct D {
                agent_preset: String,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::AgentPresetSelected {
                agent_preset: d.agent_preset,
            })
        }
        "goal/change" => Ok(SessionEventData::GoalChange(data)),
        "team/mode" => {
            #[derive(Deserialize)]
            struct D {
                enabled: bool,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::TeamMode { enabled: d.enabled })
        }
        "team/task" => {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct D {
                version: u32,
                team_id: String,
                task: Value,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::TeamTask {
                version: d.version,
                team_id: d.team_id,
                task: d.task,
            })
        }
        "team/member" => {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct D {
                version: u32,
                team_id: String,
                member: Value,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::TeamMember {
                version: d.version,
                team_id: d.team_id,
                member: d.member,
            })
        }
        "team/message/queued" => {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct D {
                version: u32,
                team_id: String,
                message: Value,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::TeamMessageQueued {
                version: d.version,
                team_id: d.team_id,
                message: d.message,
            })
        }
        "team/message/delivered" => {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct D {
                version: u32,
                team_id: String,
                message_id: String,
                target_id: String,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::TeamMessageDelivered {
                version: d.version,
                team_id: d.team_id,
                message_id: d.message_id,
                target_id: d.target_id,
            })
        }
        "deliverables/presented" => {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct D {
                turn: u64,
                call_id: ToolCallId,
                files: Vec<PresentedFileRecord>,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::DeliverablesPresented {
                turn: d.turn,
                call_id: d.call_id,
                files: d.files,
            })
        }
        "workspace/changes" => Ok(SessionEventData::WorkspaceChanges(data)),
        "schedule/change" => Ok(SessionEventData::ScheduleChange(data)),
        "session/title" => {
            let extra = data.clone();
            #[derive(Deserialize)]
            struct D {
                title: String,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::SessionTitle {
                title: d.title,
                extra,
            })
        }
        "plan/mode" => {
            #[derive(Deserialize)]
            struct D {
                active: bool,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::PlanMode { active: d.active })
        }
        "todo/write" => {
            #[derive(Deserialize)]
            struct D {
                todos: Value,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::TodoWrite { todos: d.todos })
        }
        "command/run" => {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct D {
                command_id: String,
                name: String,
                args: Option<String>,
                source: Value,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::CommandRun {
                command_id: d.command_id,
                name: d.name,
                args: d.args,
                source: d.source,
            })
        }
        "command/done" => {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct D {
                command_id: String,
                kind: String,
                text: Option<String>,
                source_event_seq: Option<SessionSeq>,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::CommandDone {
                command_id: d.command_id,
                kind: d.kind,
                text: d.text,
                source_event_seq: d.source_event_seq,
            })
        }
        "subagent/descriptor" => Ok(SessionEventData::SubagentDescriptor(data)),
        "working-directory/change" => {
            #[derive(Deserialize)]
            struct D {
                cwd: String,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::WorkingDirectoryChange { cwd: d.cwd })
        }
        "workspace-root/change" => {
            #[derive(Deserialize)]
            struct D {
                root: String,
            }
            let d: D = serde_json::from_value(data).map_err(err)?;
            Ok(SessionEventData::WorkspaceRootChange { root: d.root })
        }
        "action-cards/decision" => Ok(SessionEventData::ActionCardsDecision(data)),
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
        match &ev.surface_op {
            None | Some(SurfaceOp::Opaque(_)) => {
                return Err(format!(
                    "surface-eligible event {ev_type:?} requires surfaceOp"
                ));
            }
            Some(SurfaceOp::Replace {
                start_seq, end_seq, ..
            }) if start_seq >= &ev.seq || end_seq >= &ev.seq => {
                return Err(format!(
                    "surface replace at seq {} must reference earlier events",
                    ev.seq
                ));
            }
            _ => {}
        }
        if matches!(ev.payload, SessionEventData::AssistantMessage { .. })
            && ev.source_event_seqs.is_some()
        {
            return Err("assistant/message cannot carry sourceEventSeqs".to_string());
        }
    } else if ev.ignorable != Some(true)
        && !matches!(ev.payload, SessionEventData::IgnorableUnknown { .. })
        && (ev.surface_op.is_some() || ev.source_event_seqs.is_some())
    {
        return Err(format!(
            "non-surface event {ev_type:?} cannot carry surfaceOp or sourceEventSeqs"
        ));
    }

    match &ev.payload {
        SessionEventData::LlmRetry(data) => {
            // Upstream models this payload as a discriminated union: `normal`
            // carries maxRetries, `always` has no such member at all.
            match data.mode {
                dsh_llm::RetryMode::Normal if data.max_retries.is_none() => {
                    return Err("llm/retry normal mode requires maxRetries".to_string());
                }
                dsh_llm::RetryMode::Always if data.max_retries.is_some() => {
                    return Err("llm/retry always mode must omit maxRetries".to_string());
                }
                _ => {}
            }
        }
        SessionEventData::ToolResult { message, error, .. } => {
            if error.is_some() && message.is_error != Some(true) {
                return Err("tool/result error requires message.isError === true".to_string());
            }
            if let dsh_llm::MessageSource::Tool(ref ts) = message.source {
                if ts.call_id != message.tool_call_id {
                    return Err(
                        "tool/result requires toolCallId matching source.callId".to_string()
                    );
                }
            } else {
                return Err("tool/result requires tool source".to_string());
            }
        }
        SessionEventData::RequestHeader { header, .. } => {
            if let Some(ref tools) = header.tools
                && tools.is_empty()
            {
                return Err("request/header must omit empty tools".to_string());
            }
        }
        _ => {}
    }

    Ok(())
}
