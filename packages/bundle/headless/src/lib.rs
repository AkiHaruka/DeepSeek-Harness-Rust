//! One-shot headless runner (`dsh-headless`) aligned with `@deepseek-ai/dsh-headless`
//! and `packages/bundle/headless/src/json-stream.ts`.

use std::io::Write;
use std::sync::Arc;

use dsh_agent::{
    AgentAssistantStreamEvent, AgentDefaultModelService, AgentRegistry, AssistantStreamFrame,
};
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::{
    create_user_message, extract_text_content, ContentBlock, MessageSource, StreamChunk,
};
use dsh_session::{
    SessionEventData, SessionEventNotification, SessionHeaderMeta, SessionStore, SurfaceOp,
    TurnEndReason,
};
use dsh_util::{random_uuid, SessionId, SessionLogOffset};
use serde::Deserialize;
use serde_json::{json, Map, Value};

pub const MAX_STRING_BYTES: usize = 8 * 1024;
pub const MAX_EVENT_BYTES: usize = 32 * 1024;

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HeadlessRunnerConfig {
    pub task: Option<String>,
    pub session_id: Option<String>,
    #[serde(default)]
    pub json: bool,
}

fn truncate_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_string()
}

fn bound_value(val: &Value, max_string_bytes: usize, depth: usize, truncated: &mut bool) -> Value {
    if depth >= 64 {
        *truncated = true;
        return Value::String("[truncated: depth]".to_string());
    }
    match val {
        Value::String(s) => {
            if s.len() <= max_string_bytes {
                Value::String(s.clone())
            } else {
                *truncated = true;
                Value::String(truncate_utf8(s, max_string_bytes))
            }
        }
        Value::Array(arr) => Value::Array(
            arr.iter()
                .map(|v| bound_value(v, max_string_bytes, depth + 1, truncated))
                .collect(),
        ),
        Value::Object(map) => {
            let mut out = Map::new();
            for (k, v) in map {
                let bk = if k.len() <= max_string_bytes {
                    k.clone()
                } else {
                    *truncated = true;
                    truncate_utf8(k, max_string_bytes)
                };
                out.insert(bk, bound_value(v, max_string_bytes, depth + 1, truncated));
            }
            Value::Object(out)
        }
        other => other.clone(),
    }
}

/// Bound every string/key at `max_string_bytes` and serialized JSON line at `max_event_bytes - 1`
/// (aligned with `packages/bundle/headless/src/json-stream.ts`).
pub fn bound_json_line(event: Value, max_string_bytes: usize, max_event_bytes: usize) -> String {
    let limit = max_event_bytes.saturating_sub(1);
    let mut truncated = false;
    let mut bounded = bound_value(&event, max_string_bytes, 0, &mut truncated);
    if truncated
        && let Some(obj) = bounded.as_object_mut() {
            obj.insert("truncated".into(), Value::Bool(true));
        }
    let line = serde_json::to_string(&bounded).unwrap_or_else(|_| "{}".into());
    if line.len() <= limit {
        return line;
    }
    if let Some(obj) = bounded.as_object() {
        let mut scalars = Map::new();
        for (k, v) in obj {
            if !v.is_object() && !v.is_array() {
                scalars.insert(k.clone(), v.clone());
            }
        }
        scalars.insert("truncated".into(), Value::Bool(true));
        let short = serde_json::to_string(&Value::Object(scalars)).unwrap_or_else(|_| "{}".into());
        if short.len() <= limit {
            return short;
        }
        let type_val = obj.get("type").cloned().unwrap_or(Value::Null);
        return serde_json::to_string(&json!({ "type": type_val, "truncated": true }))
            .unwrap_or_else(|_| "{}".into());
    }
    line
}

pub struct HeadlessRunnerPlugin;

impl Plugin for HeadlessRunnerPlugin {
    fn name(&self) -> &'static str {
        "headless-runner"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["agentDefaultModel", "agents", "sessions"]
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        config: Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: HeadlessRunnerConfig = if config.is_null() {
                HeadlessRunnerConfig::default()
            } else {
                serde_json::from_value(config).unwrap_or_default()
            };

            let task = cfg
                .task
                .filter(|t| !t.trim().is_empty())
                .ok_or_else(|| anyhow::anyhow!("headless task is empty"))?;

            let sessions = ctx
                .get::<SessionStore>()
                .ok_or_else(|| anyhow::anyhow!("sessions service missing"))?;
            let agents = ctx
                .get::<AgentRegistry>()
                .ok_or_else(|| anyhow::anyhow!("agents service missing"))?;
            let default_model = ctx
                .get::<AgentDefaultModelService>()
                .ok_or_else(|| anyhow::anyhow!("agentDefaultModel service missing"))?;

            let cwd = std::env::current_dir()
                .ok()
                .map(|p| p.to_string_lossy().into_owned());

            let session = match cfg.session_id {
                Some(ref id) => {
                    let sid = SessionId::new(id);
                    sessions.resume(&sid, cwd.as_deref()).await?
                }
                None => {
                    let sid = SessionId::new(format!("session-{}", random_uuid()));
                    sessions.create(
                        sid,
                        SessionHeaderMeta {
                            cwd: cwd.clone(),
                            ..Default::default()
                        },
                    )?
                }
            };

            let start_seq = SessionLogOffset(session.seq());
            let agent = agents
                .create(Arc::clone(&session), default_model.selection.clone())
                .await?;

            let target_id = agent.id().clone();
            let _disposer = if cfg.json {
                let opening = json!({
                    "type": "session",
                    "sessionId": target_id.as_str(),
                    "cwd": cwd.clone().unwrap_or_else(|| ".".into()),
                });
                println!(
                    "{}",
                    bound_json_line(opening, MAX_STRING_BYTES, MAX_EVENT_BYTES)
                );

                let tid = target_id.clone();
                ctx.on_emit("session/event", move |ev: &SessionEventNotification| {
                    if ev.session.id() != &tid {
                        return;
                    }
                    match &ev.event.payload {
                        SessionEventData::TurnStart { turn } => {
                            let line = bound_json_line(
                                json!({"type": "status", "phase": "turn_start", "turn": turn}),
                                MAX_STRING_BYTES,
                                MAX_EVENT_BYTES,
                            );
                            println!("{line}");
                        }
                        SessionEventData::StepStart { turn, step } => {
                            let line = bound_json_line(
                                json!({"type": "status", "phase": "step_start", "turn": turn, "step": step}),
                                MAX_STRING_BYTES,
                                MAX_EVENT_BYTES,
                            );
                            println!("{line}");
                        }
                        SessionEventData::AssistantMessage { message, .. } => {
                            for block in &message.content {
                                match block {
                                    ContentBlock::Reasoning { text } => {
                                        println!(
                                            "{}",
                                            bound_json_line(
                                                json!({"type": "thinking", "text": text}),
                                                MAX_STRING_BYTES,
                                                MAX_EVENT_BYTES
                                            )
                                        );
                                    }
                                    ContentBlock::Text { text } => {
                                        println!(
                                            "{}",
                                            bound_json_line(
                                                json!({"type": "text", "text": text}),
                                                MAX_STRING_BYTES,
                                                MAX_EVENT_BYTES
                                            )
                                        );
                                    }
                                    _ => {}
                                }
                            }
                        }
                        SessionEventData::ToolCall {
                            call_id,
                            name,
                            arguments,
                            ..
                        } => {
                            let input: Value = serde_json::from_str(arguments)
                                .unwrap_or_else(|_| Value::String(arguments.clone()));
                            println!(
                                "{}",
                                bound_json_line(
                                    json!({
                                        "type": "tool_call",
                                        "callId": call_id.as_str(),
                                        "tool": name,
                                        "input": input,
                                    }),
                                    MAX_STRING_BYTES,
                                    MAX_EVENT_BYTES
                                )
                            );
                        }
                        SessionEventData::ToolResult { message, error, .. } => {
                            if matches!(ev.event.surface_op, Some(SurfaceOp::Append(_))) {
                                let status = if message.is_error == Some(true) {
                                    "error"
                                } else {
                                    "completed"
                                };
                                let result_text = extract_text_content(&message.content, "", false);
                                let mut obj = json!({
                                    "type": "tool_result",
                                    "callId": message.tool_call_id.as_str(),
                                    "status": status,
                                    "result": result_text,
                                });
                                if let Some(err) = error {
                                    obj["error"] = serde_json::to_value(err).unwrap_or(serde_json::Value::Null);
                                }
                                println!(
                                    "{}",
                                    bound_json_line(obj, MAX_STRING_BYTES, MAX_EVENT_BYTES)
                                );
                            }
                        }
                        SessionEventData::StepEnd { turn, step } => {
                            println!(
                                "{}",
                                bound_json_line(
                                    json!({"type": "status", "phase": "step_end", "turn": turn, "step": step}),
                                    MAX_STRING_BYTES,
                                    MAX_EVENT_BYTES
                                )
                            );
                        }
                        SessionEventData::TurnEnd { turn, reason } => {
                            println!(
                                "{}",
                                bound_json_line(
                                    json!({"type": "status", "phase": "turn_end", "turn": turn, "reason": reason}),
                                    MAX_STRING_BYTES,
                                    MAX_EVENT_BYTES
                                )
                            );
                        }
                        _ => {}
                    }
                })
            } else {
                let tid = target_id.clone();
                ctx.on_emit(
                    "agent/assistant-stream",
                    move |ev: &AgentAssistantStreamEvent| {
                        if ev.agent.id() != &tid {
                            return;
                        }
                        if let AssistantStreamFrame::Chunk {
                            chunk: StreamChunk::ReasoningDelta { ref text, .. },
                            ..
                        } = ev.frame
                        {
                            let mut err = std::io::stderr();
                            let _ = err.write_all(text.as_bytes());
                            let _ = err.flush();
                        }
                    },
                )
            };

            let user_msg =
                create_user_message(vec![ContentBlock::Text { text: task }], MessageSource::User);
            agent.followup(user_msg);
            let reason = agent.when_idle().await;
            sessions.flush(session.id()).await?;

            let mut final_text = String::new();
            for ev in session
                .snapshot_events()
                .into_iter()
                .skip(start_seq.as_u64() as usize)
            {
                if let SessionEventData::AssistantMessage { ref message, .. } = ev.payload {
                    let t = extract_text_content(&message.content, "", false);
                    if !t.is_empty() {
                        final_text = t;
                    }
                }
            }

            if cfg.json {
                let out = json!({
                    "type": "final",
                    "sessionId": session.id().as_str(),
                    "reason": reason,
                    "text": final_text,
                });
                println!("{}", serde_json::to_string(&out)?);
            } else {
                if !final_text.is_empty() {
                    println!("{final_text}");
                }
                if let Some(TurnEndReason::Error { error }) = reason {
                    anyhow::bail!("[{}] {}", error.code, error.message);
                }
            }

            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bound_json_line_caps_strings_and_lines_safely() {
        let huge = "中".repeat(5000);
        let line = bound_json_line(json!({"type": "text", "text": huge}), 100, 1024);
        let parsed: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(parsed["truncated"], true);
        assert!(parsed["text"].as_str().unwrap().len() <= 100);

        let huge_line = bound_json_line(
            json!({"type": "tool_call", "nested": {"arr": ["x".repeat(400), "y".repeat(400)]}}),
            500,
            120,
        );
        assert!(huge_line.len() < 120);
        let parsed2: Value = serde_json::from_str(&huge_line).unwrap();
        assert_eq!(parsed2["truncated"], true);
    }
}
