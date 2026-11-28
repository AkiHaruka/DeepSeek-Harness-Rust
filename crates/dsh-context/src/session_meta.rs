//! Session metadata projections (`session-title`, `session-stats`, `session-turn-outline`)
//! and inter-session control tool (`tool-session-control`: `session_send_message`).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use dsh_agent::AgentRegistry;
use dsh_commands::{CommandDefinition, CommandInvocation, CommandResult, CommandsService};
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::{RpcFailure, TypertGatewayService};
use dsh_llm::assistant_stream::AssistantStreamRecord;
use dsh_llm::{create_user_message, extract_text_content, ContentBlock, MessageSource, StreamChunk};
use dsh_session::{Session, SessionEvent, SessionEventData, SessionHeader, SessionStore};
use dsh_session_projection::{ProjectionDefinition, SessionProjectionRegistry};
use dsh_storage::WorkspaceRegistryService;
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use dsh_util::SessionId;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub const DEFAULT_FALLBACK_MAX_WORDS: usize = 10;
pub const DEFAULT_FALLBACK_MAX_BYTES: usize = 80;
pub const DEFAULT_MAX_TITLE_BYTES: usize = 120;

// ── 1. session-title ────────────────────────────────────────────────────────

fn strip_controls_and_collapse_ws(input: &str) -> String {
    // Remove ANSI OSC/CSI/ESC sequences and invisible directional/C0 controls safely without regex.
    let mut cleaned = String::with_capacity(input.len());
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0usize;
    while i < chars.len() {
        let c = chars[i];
        if c == '\u{001B}' {
            if i + 1 < chars.len() {
                match chars[i + 1] {
                    '[' => {
                        i += 2;
                        while i < chars.len() && !('@'..='~').contains(&chars[i]) {
                            i += 1;
                        }
                        i += usize::from(i < chars.len());
                        continue;
                    }
                    ']' => {
                        i += 2;
                        while i < chars.len() {
                            if chars[i] == '\u{0007}' {
                                i += 1;
                                break;
                            }
                            if chars[i] == '\u{001B}' && i + 1 < chars.len() && chars[i + 1] == '\\' {
                                i += 2;
                                break;
                            }
                            i += 1;
                        }
                        continue;
                    }
                    _ => {
                        i += 2;
                        continue;
                    }
                }
            }
            i += 1;
            continue;
        }
        let is_directional = matches!(
            c,
            '\u{200B}'
                | '\u{200E}'
                | '\u{200F}'
                | '\u{202A}'..='\u{202E}'
                | '\u{2060}'..='\u{2064}'
                | '\u{2066}'..='\u{206F}'
                | '\u{FEFF}'
        );
        if is_directional || (c.is_control() && !c.is_whitespace()) {
            i += 1;
            continue;
        }
        cleaned.push(c);
        i += 1;
    }
    cleaned.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub fn truncate_title_utf8(input: &str, max_bytes: usize) -> String {
    if max_bytes == 0 {
        return String::new();
    }
    if input.len() <= max_bytes {
        return input.to_string();
    }
    let mut end = max_bytes;
    while !input.is_char_boundary(end) {
        end -= 1;
    }
    input[..end].trim_end().to_string()
}

pub fn normalize_session_title(input: &str, max_bytes: usize) -> String {
    truncate_title_utf8(&strip_controls_and_collapse_ws(input), max_bytes)
}

pub fn fallback_session_title(input: &str, max_words: usize, max_bytes: usize) -> String {
    let cleaned = strip_controls_and_collapse_ws(input);
    let words: Vec<&str> = cleaned.split_whitespace().take(max_words.max(1)).collect();
    truncate_title_utf8(&words.join(" "), max_bytes)
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct TitleState {
    title: Option<String>,
    user_pinned: bool,
    first_prompt_seen: bool,
}

struct TitleProjection;

impl ProjectionDefinition for TitleProjection {
    fn key(&self) -> &'static str {
        "title"
    }

    fn init(&self, _header: &SessionHeader, _inherited: u64) -> Value {
        serde_json::to_value(TitleState::default()).unwrap_or(Value::Null)
    }

    fn apply(&self, state: &Value, event: &SessionEvent) -> Option<Value> {
        let mut st: TitleState = serde_json::from_value(state.clone()).unwrap_or_default();
        match &event.payload {
            SessionEventData::SessionTitle { title, extra } => {
                st.title = Some(title.clone());
                if extra
                    .get("source")
                    .and_then(|s| s.get("kind"))
                    .and_then(|k| k.as_str())
                    == Some("user")
                {
                    st.user_pinned = true;
                }
                serde_json::to_value(st).ok()
            }
            SessionEventData::UserMessage(m) if matches!(m.source, MessageSource::User) => {
                if !st.first_prompt_seen {
                    st.first_prompt_seen = true;
                    serde_json::to_value(st).ok()
                } else {
                    None
                }
            }
            _ => None,
        }
    }

    fn view(&self, state: &Value) -> Option<Value> {
        let st: TitleState = serde_json::from_value(state.clone()).unwrap_or_default();
        Some(match st.title {
            Some(t) => Value::String(t),
            None => Value::Null,
        })
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionTitleConfig {
    #[serde(default = "default_auto_fallback")]
    pub auto_fallback: bool,
    #[serde(default = "default_fallback_words")]
    pub fallback_max_words: usize,
    #[serde(default = "default_fallback_bytes")]
    pub fallback_max_bytes: usize,
    #[serde(default = "default_title_bytes")]
    pub max_title_bytes: usize,
}

fn default_auto_fallback() -> bool {
    true
}
fn default_fallback_words() -> usize {
    DEFAULT_FALLBACK_MAX_WORDS
}
fn default_fallback_bytes() -> usize {
    DEFAULT_FALLBACK_MAX_BYTES
}
fn default_title_bytes() -> usize {
    DEFAULT_MAX_TITLE_BYTES
}

impl Default for SessionTitleConfig {
    fn default() -> Self {
        Self {
            auto_fallback: true,
            fallback_max_words: default_fallback_words(),
            fallback_max_bytes: default_fallback_bytes(),
            max_title_bytes: default_title_bytes(),
        }
    }
}

pub struct SessionTitleService {
    cfg: SessionTitleConfig,
}

impl SessionTitleService {
    pub fn new(ctx: &Context, cfg: SessionTitleConfig) -> Arc<Self> {
        let svc = Arc::new(Self { cfg });
        ctx.provide_named("sessionTitle", Arc::clone(&svc));
        svc
    }

    pub fn set_user_title(&self, session: &Arc<Session>, raw_title: &str) -> anyhow::Result<String> {
        let normalized = normalize_session_title(raw_title, self.cfg.max_title_bytes);
        if normalized.is_empty() {
            anyhow::bail!("session-title: title must contain non-whitespace characters");
        }
        session.append(
            SessionEventData::SessionTitle {
                title: normalized.clone(),
                extra: json!({
                    "messageSeqs": [],
                    "source": { "kind": "user" },
                }),
            },
            None,
            None,
        )?;
        Ok(normalized)
    }

    pub fn maybe_apply_fallback(&self, session: &Arc<Session>, seq: u64, raw_text: &str) {
        if !self.cfg.auto_fallback {
            return;
        }
        let has_title = session
            .snapshot_events()
            .iter()
            .any(|e| matches!(e.payload, SessionEventData::SessionTitle { .. }));
        if has_title {
            return;
        }
        let derived = fallback_session_title(
            raw_text,
            self.cfg.fallback_max_words,
            self.cfg.fallback_max_bytes,
        );
        if derived.is_empty() {
            return;
        }
        let _ = session.append(
            SessionEventData::SessionTitle {
                title: derived,
                extra: json!({
                    "messageSeqs": [seq],
                    "source": { "kind": "fallback" },
                }),
            },
            None,
            None,
        );
    }
}

pub struct SessionTitlePlugin;

impl Plugin for SessionTitlePlugin {
    fn name(&self) -> &'static str {
        "session-title"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["sessions", "sessionProjections"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: SessionTitleConfig = if config.is_null() {
                SessionTitleConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            let projs = ctx
                .get::<SessionProjectionRegistry>()
                .ok_or_else(|| anyhow::anyhow!("session-title requires sessionProjections"))?;
            let pd = projs.register(Arc::new(TitleProjection))?;
            ctx.fiber().add_disposer(pd);

            let svc = SessionTitleService::new(ctx, cfg);
            let s_ev = Arc::clone(&svc);
            let ev_disp = ctx.on_emit(
                "session/event",
                move |notif: &dsh_session::SessionEventNotification| {
                    if let SessionEventData::UserMessage(ref msg) = notif.event.payload
                        && matches!(msg.source, MessageSource::User)
                    {
                        let txt = extract_text_content(&msg.content, "\n", true);
                        if !txt.trim().is_empty() {
                            s_ev.maybe_apply_fallback(&notif.session, notif.event.seq.as_u64(), &txt);
                        }
                    }
                },
            );
            ctx.fiber().add_disposer(ev_disp);

            if let Some(cmds) = ctx.get::<CommandsService>() {
                let s_cmd = Arc::clone(&svc);
                let cd = cmds.register(
                    ctx,
                    CommandDefinition {
                        definition_id: Some("@deepseek-ai/dsh-session-title".into()),
                        name: "title".into(),
                        description: "Rename this session".into(),
                        input_hint: Some("<title>".into()),
                        record_input: true,
                        handler: Arc::new(move |inv: CommandInvocation| {
                            let s_cmd = Arc::clone(&s_cmd);
                            Box::pin(async move {
                                match s_cmd.set_user_title(inv.agent.session(), &inv.raw_input) {
                                    Ok(t) => CommandResult::ok(format!("Session title updated: {t}")),
                                    Err(e) => CommandResult::err(e.to_string()),
                                }
                            })
                        }),
                    },
                )?;
                ctx.fiber().add_disposer(cd);
            }

            if let Some(gw) = ctx.get::<TypertGatewayService>() {
                let ctx_gw = ctx.clone();
                let s_gw = Arc::clone(&svc);
                gw.register_rpc("session/setTitle", move |payload| {
                    let ctx_gw = ctx_gw.clone();
                    let s_gw = Arc::clone(&s_gw);
                    Box::pin(async move {
                        let sid = payload
                            .get("sessionId")
                            .and_then(|v| v.as_str())
                            .ok_or_else(|| RpcFailure::new("session/invalid-params", "missing sessionId"))?;
                        let title = payload
                            .get("title")
                            .and_then(|v| v.as_str())
                            .ok_or_else(|| RpcFailure::new("session/invalid-params", "missing title"))?;
                        let store = ctx_gw
                            .get::<SessionStore>()
                            .ok_or_else(|| RpcFailure::new("session/unavailable", "store missing"))?;
                        let sess = store
                            .get(&SessionId::new(sid.to_string()))
                            .ok_or_else(|| RpcFailure::new("session/not-found", "session not found"))?;
                        let out = s_gw
                            .set_user_title(&sess, title)
                            .map_err(|e| RpcFailure::new("session/invalid-title", e.to_string()))?;
                        Ok(json!({ "ok": true, "title": out }))
                    })
                });
            }

            Ok(())
        })
    }
}

// ── 2. session-stats ────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SessionStatsProjection {
    pub turns: u64,
    pub steps: u64,
    pub llm_ms: u64,
    pub tool_ms: u64,
    pub ttft_ms: u64,
    pub ttft_steps: u64,
    pub decode_ms: u64,
    pub decode_tokens: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct SessionStatsState {
    stats: SessionStatsProjection,
    seen_turns: HashSet<u64>,
    open_steps: HashMap<String, u64>,
    open_tools: HashMap<String, u64>,
}

fn first_stream_token_time(stream: &[AssistantStreamRecord]) -> Option<u64> {
    let mut best: Option<u64> = None;
    for rec in stream {
        let candidate = match rec {
            AssistantStreamRecord::TextChunks { time0, .. }
            | AssistantStreamRecord::ReasoningChunks { time0, .. }
            | AssistantStreamRecord::ToolCallChunks { time0, .. } => Some(*time0),
            AssistantStreamRecord::Chunk { time, chunk } => match chunk {
                StreamChunk::TextDelta { .. }
                | StreamChunk::ReasoningDelta { .. }
                | StreamChunk::ToolCallDelta { .. } => Some(*time),
                _ => None,
            },
        };
        if let Some(t) = candidate {
            best = Some(best.map_or(t, |cur| cur.min(t)));
        }
    }
    best
}

struct StatsProjectionDef;

impl ProjectionDefinition for StatsProjectionDef {
    fn key(&self) -> &'static str {
        "sessionStats"
    }

    fn summary(&self) -> bool {
        false
    }

    fn init(&self, _header: &SessionHeader, _inherited: u64) -> Value {
        serde_json::to_value(SessionStatsState::default()).unwrap_or(Value::Null)
    }

    fn apply(&self, state: &Value, event: &SessionEvent) -> Option<Value> {
        let mut st: SessionStatsState = serde_json::from_value(state.clone()).unwrap_or_default();
        let mut changed = false;

        match &event.payload {
            SessionEventData::StepStart { turn, step } => {
                st.open_steps.insert(format!("{turn}:{step}"), event.time);
                changed = true;
            }
            SessionEventData::AssistantMessage {
                turn,
                step,
                stream,
                usage,
                ..
            } => {
                if let Some(&start_ms) = st.open_steps.get(&format!("{turn}:{step}")) {
                    st.stats.llm_ms += event.time.saturating_sub(start_ms);
                    if let Some(first_ms) = first_stream_token_time(stream)
                        && first_ms >= start_ms
                    {
                        st.stats.ttft_ms += first_ms - start_ms;
                        st.stats.ttft_steps += 1;
                        if let Some(u) = usage
                            && u.output_tokens > 0
                        {
                            st.stats.decode_ms += event.time.saturating_sub(first_ms);
                            st.stats.decode_tokens += u.output_tokens;
                        }
                    }
                    changed = true;
                }
            }
            SessionEventData::StepEnd { turn, step } => {
                st.open_steps.remove(&format!("{turn}:{step}"));
                st.stats.steps += 1;
                st.seen_turns.insert(*turn);
                st.stats.turns = st.seen_turns.len() as u64;
                changed = true;
            }
            SessionEventData::ToolCall { call_id, .. } => {
                st.open_tools.insert(call_id.as_str().to_string(), event.time);
                changed = true;
            }
            SessionEventData::ToolResult { message, .. } => {
                if let Some(started) = st.open_tools.remove(message.tool_call_id.as_str()) {
                    st.stats.tool_ms += event.time.saturating_sub(started);
                    changed = true;
                }
            }
            _ => {}
        }

        if changed {
            serde_json::to_value(st).ok()
        } else {
            None
        }
    }

    fn view(&self, state: &Value) -> Option<Value> {
        let st: SessionStatsState = serde_json::from_value(state.clone()).unwrap_or_default();
        serde_json::to_value(st.stats).ok()
    }
}

pub struct SessionStatsPlugin;

impl Plugin for SessionStatsPlugin {
    fn name(&self) -> &'static str {
        "session-stats"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["sessionProjections"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let projs = ctx
                .get::<SessionProjectionRegistry>()
                .ok_or_else(|| anyhow::anyhow!("session-stats requires sessionProjections"))?;
            let d = projs.register(Arc::new(StatsProjectionDef))?;
            ctx.fiber().add_disposer(d);
            Ok(())
        })
    }
}

// ── 3. session-turn-outline ─────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TurnOutlineEntry {
    pub turn: u64,
    pub seq: u64,
    pub prompt: String,
    pub response: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct TurnOutlineState {
    turns: Vec<TurnOutlineEntry>,
    draft: String,
    open_turn: Option<u64>,
}

fn compact_preview(raw: &str, max_bytes: usize) -> String {
    normalize_session_title(raw, max_bytes)
}

struct TurnOutlineProjectionDef;

impl ProjectionDefinition for TurnOutlineProjectionDef {
    fn key(&self) -> &'static str {
        "turnOutline"
    }

    fn summary(&self) -> bool {
        false
    }

    fn init(&self, _header: &SessionHeader, _inherited: u64) -> Value {
        serde_json::to_value(TurnOutlineState::default()).unwrap_or(Value::Null)
    }

    fn apply(&self, state: &Value, event: &SessionEvent) -> Option<Value> {
        let mut st: TurnOutlineState = serde_json::from_value(state.clone()).unwrap_or_default();
        let mut changed = false;

        match &event.payload {
            SessionEventData::TurnStart { turn } => {
                st.open_turn = Some(*turn);
                st.draft.clear();
                st.turns.push(TurnOutlineEntry {
                    turn: *turn,
                    seq: event.seq.as_u64(),
                    prompt: String::new(),
                    response: String::new(),
                });
                changed = true;
            }
            SessionEventData::UserMessage(msg) if matches!(msg.source, MessageSource::User) => {
                if let Some(open) = st.open_turn
                    && let Some(entry) = st.turns.iter_mut().rfind(|e| e.turn == open)
                    && entry.prompt.is_empty()
                {
                    let txt = extract_text_content(&msg.content, "\n", true);
                    let preview = compact_preview(&txt, 160);
                    if !preview.is_empty() {
                        entry.prompt = preview;
                        changed = true;
                    }
                }
            }
            SessionEventData::AssistantMessage { turn, message, .. } => {
                if st.open_turn == Some(*turn) {
                    let txt = extract_text_content(&message.content, "\n", true);
                    let preview = compact_preview(&txt, 320);
                    if !preview.is_empty() {
                        st.draft = preview;
                        changed = true;
                    }
                }
            }
            SessionEventData::TurnEnd { turn, .. } if st.open_turn == Some(*turn) => {
                let draft = std::mem::take(&mut st.draft);
                if !draft.is_empty()
                    && let Some(entry) = st.turns.iter_mut().rfind(|e| e.turn == *turn)
                {
                    entry.response = draft;
                }
                st.open_turn = None;
                changed = true;
            }
            _ => {}
        }

        if changed {
            serde_json::to_value(st).ok()
        } else {
            None
        }
    }

    fn view(&self, state: &Value) -> Option<Value> {
        let st: TurnOutlineState = serde_json::from_value(state.clone()).unwrap_or_default();
        serde_json::to_value(st.turns).ok()
    }
}

pub struct SessionTurnOutlinePlugin;

impl Plugin for SessionTurnOutlinePlugin {
    fn name(&self) -> &'static str {
        "session-turn-outline"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["sessionProjections"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let projs = ctx
                .get::<SessionProjectionRegistry>()
                .ok_or_else(|| anyhow::anyhow!("session-turn-outline requires sessionProjections"))?;
            let d = projs.register(Arc::new(TurnOutlineProjectionDef))?;
            ctx.fiber().add_disposer(d);
            Ok(())
        })
    }
}

// ── 4. tool-session-control (`session_send_message`) ────────────────────────

pub struct ToolSessionControlPlugin;

impl Plugin for ToolSessionControlPlugin {
    fn name(&self) -> &'static str {
        "tool-session-control"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["tools", "agents", "sessions"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let tools = ctx
                .get::<ToolsService>()
                .ok_or_else(|| anyhow::anyhow!("tool-session-control requires tools service"))?;
            let d = tools.register(Arc::new(SessionSendMessageTool { ctx: ctx.clone() }));
            ctx.fiber().add_disposer(d);
            Ok(())
        })
    }
}

struct SessionSendMessageTool {
    ctx: Context,
}

impl ToolDefinition for SessionSendMessageTool {
    fn schema(&self) -> dsh_llm::ToolSchema {
        dsh_llm::ToolSchema {
            defer_loading: None,
            name: "session_send_message".into(),
            description: "Send a steered relay message to another active, non-archived top-level session."
                .into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "session_id": { "type": "string", "description": "Target live session ID" },
                    "message": { "type": "string", "description": "Non-empty relay message text" }
                },
                "required": ["session_id", "message"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(target_raw) = exec.arguments.get("session_id").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "session_send_message requires `session_id`",
                );
            };
            let Some(message_raw) = exec.arguments.get("message").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "session_send_message requires `message`",
                );
            };
            if message_raw.trim().is_empty() {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "message must contain non-whitespace text",
                );
            }
            let target_id = SessionId::new(target_raw.to_string());
            if target_id == exec.session_id {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "SESSION_MESSAGE_SELF: session_send_message requires another session",
                );
            }

            if let Some(ws) = self.ctx.get::<WorkspaceRegistryService>() {
                let is_archived = ws
                    .list()
                    .iter()
                    .any(|w| w.archived_session_ids.iter().any(|id| id == target_raw));
                if is_archived {
                    return ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        format!("SESSION_MESSAGE_ARCHIVED: session {target_raw:?} is archived"),
                    );
                }
            }

            if let Some(store) = self.ctx.get::<SessionStore>()
                && let Some(target_sess) = store.get(&target_id)
            {
                let subagent_owned = target_sess
                    .header()
                    .origin
                    .as_deref()
                    .is_some_and(|o| o.contains("subagent"))
                    || target_sess
                        .snapshot_events()
                        .iter()
                        .any(|e| matches!(e.payload, SessionEventData::SubagentDescriptor(_)));
                if subagent_owned {
                    return ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        format!(
                            "SESSION_MESSAGE_SUBAGENT_OWNED: session {target_raw:?} is not available to session_send_message"
                        ),
                    );
                }
            }

            let Some(agents) = self.ctx.get::<AgentRegistry>() else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "AgentRegistry service unavailable",
                );
            };
            let Some(agent) = agents.get(&target_id) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    format!("SESSION_NOT_FOUND: no active agent for session {target_raw:?}"),
                );
            };

            let msg = create_user_message(
                vec![
                    ContentBlock::Text {
                        text: format!("Session {} sent a message: ", exec.session_id.as_str()),
                    },
                    ContentBlock::Text {
                        text: message_raw.to_string(),
                    },
                ],
                MessageSource::Other(json!({
                    "kind": "agent-message",
                    "form": "relay",
                    "senderSessionId": exec.session_id.as_str(),
                })),
            );
            let msg_id = msg.id.as_str().to_string();
            agent.steer(msg);

            ToolExecutionResult::ok_text(
                exec.call_id.clone(),
                serde_json::to_string(&json!({ "message_id": msg_id })).unwrap_or_default(),
            )
        })
    }
}
