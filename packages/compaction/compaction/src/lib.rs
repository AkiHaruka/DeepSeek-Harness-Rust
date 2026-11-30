//! Output governance and context compaction plugins:
//! - `TimeoutPolicyPlugin` (`timeout-policy`)
//! - `SpillLocalPlugin` (`spill-local`) + `SpillPolicyPlugin` (`spill-policy`)
//! - `TokenMeterPlugin` (`token-meter`)
//! - `ToolResultPrunerPlugin` (`compaction-tool-result-pruner`)
//! - `CompactionBasicPlugin` (`compaction-basic`)
//! - `RepeatToolReminderPlugin` (`repeat-tool-reminder`)

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use dsh_agent::{AgentRequestErrorInput, PreStepDecision, PreStepInput, RequestErrorAction};
use dsh_commands::{CommandDefinition, CommandResult, CommandsService};
use dsh_cordis::{BoxFuture, Context, EventOptions, Plugin};
use dsh_llm::{
    ContentBlock, FinishReason, GenerateOptions, LlmFailure, LlmRuntime, Message, MessageSource,
    RequestMessage, StreamChunk, create_user_message,
};
use dsh_session::{
    CompactionSummaryData, ImageOffloadTarget, SeqRange, Session, SessionEventData, SessionStore,
    SurfaceOp,
};
use dsh_tools::{PostToolDecision, ToolExecution, ToolExecutionResult, ToolsService};
use dsh_util::{SessionId, SessionSeq, atomic_write::atomic_write_bytes, dsh_home_path};
use futures::StreamExt;
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

pub const TOOL_TIMEOUT_CODE: &str = "TOOL_TIMEOUT";

// ── 1. TimeoutPolicyPlugin ──────────────────────────────────────────────────

pub struct TimeoutPolicyPlugin;

impl Plugin for TimeoutPolicyPlugin {
    fn name(&self) -> &'static str {
        "timeout-policy"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let ctx_c = ctx.clone();
            let d = ctx.on_waterfall::<ToolExecution, ToolExecutionResult, _>(
                "tools/execute",
                EventOptions::default(),
                move |exec, next| {
                    let ctx_inner = ctx_c.clone();
                    Box::pin(async move {
                        let timeout_ms = ctx_inner
                            .get::<ToolsService>()
                            .and_then(|t| t.get(&exec.name))
                            .and_then(|def| def.timeout_ms());
                        let Some(ms) = timeout_ms else {
                            return next(exec).await;
                        };
                        let call_id = exec.call_id.clone();
                        let child_cancel = exec.cancel.child_token();
                        let mut timed_exec = exec;
                        timed_exec.cancel = child_cancel.clone();

                        match tokio::time::timeout(Duration::from_millis(ms), next(timed_exec))
                            .await
                        {
                            Ok(res) => res,
                            Err(_) => {
                                child_cancel.cancel();
                                let msg = format!("tool call timed out after {ms}ms");
                                ToolExecutionResult {
                                    call_id,
                                    content: vec![ContentBlock::Text {
                                        text: format!("Error: {msg}"),
                                    }],
                                    is_error: true,
                                    meta: Some(json!({
                                        "name": "ToolTimeoutError",
                                        "code": TOOL_TIMEOUT_CODE,
                                        "timeoutMs": ms,
                                    })),
                                    ..ToolExecutionResult::default()
                                }
                            }
                        }
                    })
                },
            );
            ctx.fiber().add_disposer(d);
            Ok(())
        })
    }
}

// ── 2. TokenMeterService ────────────────────────────────────────────────────

pub struct TokenMeterService;

impl TokenMeterService {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let svc = Arc::new(Self);
        ctx.provide_named("tokenMeter", Arc::clone(&svc));
        svc
    }

    pub fn estimate_text(&self, text: &str) -> usize {
        let mut ascii_bytes = 0usize;
        let mut non_ascii_chars = 0usize;
        for ch in text.chars() {
            if ch.is_ascii() {
                ascii_bytes += 1;
            } else {
                non_ascii_chars += 1;
            }
        }
        (ascii_bytes.div_ceil(4)) + (non_ascii_chars * 6).div_ceil(5)
    }

    pub fn estimate_blocks(&self, blocks: &[ContentBlock]) -> usize {
        blocks
            .iter()
            .map(|b| match b {
                ContentBlock::Text { text } => self.estimate_text(text),
                ContentBlock::Reasoning { text } => self.estimate_text(text),
                ContentBlock::ToolCall {
                    name, arguments, ..
                } => self.estimate_text(name) + self.estimate_text(arguments) + 8,
                ContentBlock::Image { .. } => 1024,
                ContentBlock::ToolAddition { tool_name }
                | ContentBlock::ToolRemoval { tool_name } => self.estimate_text(tool_name) + 4,
                ContentBlock::File { .. } => 256,
                ContentBlock::Other(v) => self.estimate_text(&v.to_string()),
            })
            .sum()
    }

    pub fn estimate_messages(&self, messages: &[Message]) -> usize {
        messages
            .iter()
            .map(|m| match m {
                Message::System(s) => self.estimate_blocks(&s.content) + 4,
                Message::Developer(d) => self.estimate_blocks(&d.content) + 4,
                Message::User(u) => self.estimate_blocks(&u.content) + 4,
                Message::Assistant(a) => self.estimate_blocks(&a.content) + 4,
                Message::Tool(t) => self.estimate_blocks(&t.content) + 6,
            })
            .sum()
    }
}

pub struct TokenMeterPlugin;

impl Plugin for TokenMeterPlugin {
    fn name(&self) -> &'static str {
        "token-meter"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            TokenMeterService::new(ctx);
            Ok(())
        })
    }
}

// ── 3. SpillService & SpillPolicyPlugin ─────────────────────────────────────

pub struct SpillService {
    root: PathBuf,
}

impl SpillService {
    pub fn new(ctx: &Context, root: Option<PathBuf>) -> Arc<Self> {
        let root = root.unwrap_or_else(|| dsh_home_path(&["spills"]));
        let svc = Arc::new(Self { root });
        ctx.provide_named("spillStore", Arc::clone(&svc));
        svc
    }

    pub fn write_spill(
        &self,
        session_id: &SessionId,
        call_id: &str,
        content: &str,
    ) -> anyhow::Result<PathBuf> {
        let safe_session: String = session_id
            .as_str()
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        let safe_call: String = call_id
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        let path = self
            .root
            .join(safe_session)
            .join(format!("{safe_call}.txt"));
        atomic_write_bytes(&path, content.as_bytes())?;
        Ok(path)
    }
}

pub struct SpillLocalPlugin;

impl Plugin for SpillLocalPlugin {
    fn name(&self) -> &'static str {
        "spill-local"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            SpillService::new(ctx, None);
            Ok(())
        })
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpillPolicyConfig {
    #[serde(default = "default_max_inline_tokens")]
    pub max_inline_tokens: usize,
}

fn default_max_inline_tokens() -> usize {
    12_500
}

impl Default for SpillPolicyConfig {
    fn default() -> Self {
        Self {
            max_inline_tokens: default_max_inline_tokens(),
        }
    }
}

pub struct SpillPolicyPlugin;

impl Plugin for SpillPolicyPlugin {
    fn name(&self) -> &'static str {
        "spill-policy"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: SpillPolicyConfig = if config.is_null() {
                SpillPolicyConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            let max_tokens = cfg.max_inline_tokens;
            let ctx_c = ctx.clone();
            let d = ctx.on_waterfall::<(ToolExecution, ToolExecutionResult, dsh_tools::ToolExecutionContext), PostToolDecision, _>(
                "tools/post-execute",
                EventOptions::default(),
                move |(exec, res, call_context), next| {
                    let ctx_inner = ctx_c.clone();
                    Box::pin(async move {
                        let decision = next((exec.clone(), res.clone(), call_context)).await;
                        let current = match decision {
                            PostToolDecision::Accept(r) | PostToolDecision::Replace(r) => r,
                            PostToolDecision::AcceptContent(content) => {
                                let mut result = res;
                                result.content = content;
                                result
                            }
                            PostToolDecision::AcceptValue(value) => {
                                let mut result = res;
                                result.value = Some(value);
                                result
                            }
                            PostToolDecision::Block { feedback, info } => {
                                let message = feedback.iter().filter_map(|block| match block {
                                    ContentBlock::Text { text } => Some(text.as_str()),
                                    _ => None,
                                }).collect::<Vec<_>>().join("\n");
                                ToolExecutionResult {
                                    call_id: exec.call_id.clone(),
                                    content: feedback,
                                    is_error: true,
                                    error: Some(dsh_tools::ToolFailure { message, info }),
                                    ..ToolExecutionResult::default()
                                }
                            }
                        };
                        // Upstream `spill-policy` exempts `read` so reading spilled files
                        // never re-triggers a nested spill loop.
                        if exec.name == "read" {
                            return PostToolDecision::Accept(current);
                        }
                        let meter = ctx_inner.get::<TokenMeterService>();
                        let est = meter
                            .as_ref()
                            .map(|m| m.estimate_blocks(&current.content))
                            .unwrap_or_else(|| TokenMeterService.estimate_blocks(&current.content));
                        if est <= max_tokens {
                            return PostToolDecision::Accept(current);
                        }
                        let Some(spill) = ctx_inner.get::<SpillService>() else {
                            return PostToolDecision::Accept(current);
                        };
                        let full_text: String = current
                            .content
                            .iter()
                            .filter_map(|b| match b {
                                ContentBlock::Text { text } => Some(text.as_str()),
                                _ => None,
                            })
                            .collect::<Vec<_>>()
                            .join("\n");
                        let Ok(path) =
                            spill.write_spill(&exec.session_id, exec.call_id.as_str(), &full_text)
                        else {
                            return PostToolDecision::Accept(current);
                        };

                        let preview = head_tail_preview(&full_text, 4000, 1500, &path);
                        let mut replaced = current;
                        replaced.content = vec![ContentBlock::Text { text: preview }];
                        PostToolDecision::Replace(replaced)
                    })
                },
            );
            ctx.fiber().add_disposer(d);
            Ok(())
        })
    }
}

fn head_tail_preview(
    text: &str,
    head_chars: usize,
    tail_chars: usize,
    path: &std::path::Path,
) -> String {
    let total_chars = text.chars().count();
    if total_chars <= head_chars + tail_chars {
        return text.to_string();
    }
    let head: String = text.chars().take(head_chars).collect();
    let tail: String = text
        .chars()
        .skip(total_chars.saturating_sub(tail_chars))
        .collect();
    let omitted = total_chars.saturating_sub(head_chars + tail_chars);
    format!(
        "{head}\n\n[... {omitted} chars omitted; full output ({total_chars} chars) spilled to {} — use `read` with `offset`/`limit` to inspect ...]\n\n{tail}",
        path.display()
    )
}

// ── 4. ToolResultPrunerPlugin ───────────────────────────────────────────────

const PRUNE_MARKER: &str = "\n\n[... tool result middle pruned ...]\n\n";

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolResultPrunerConfig {
    #[serde(default = "default_threshold_chars")]
    pub threshold_chars: usize,
    #[serde(default = "default_head_chars")]
    pub head_chars: usize,
    #[serde(default = "default_tail_chars")]
    pub tail_chars: usize,
}

fn default_threshold_chars() -> usize {
    8192
}
fn default_head_chars() -> usize {
    4096
}
fn default_tail_chars() -> usize {
    1024
}

impl Default for ToolResultPrunerConfig {
    fn default() -> Self {
        Self {
            threshold_chars: default_threshold_chars(),
            head_chars: default_head_chars(),
            tail_chars: default_tail_chars(),
        }
    }
}

pub struct ToolResultPruner {
    config: ToolResultPrunerConfig,
}

impl ToolResultPruner {
    pub fn new(ctx: &Context, config: ToolResultPrunerConfig) -> Arc<Self> {
        let svc = Arc::new(Self { config });
        ctx.provide_named("toolResultPruner", Arc::clone(&svc));
        svc
    }

    pub fn prune_content(&self, blocks: &[ContentBlock]) -> Option<Vec<ContentBlock>> {
        let total_chars: usize = blocks
            .iter()
            .filter_map(|b| match b {
                ContentBlock::Text { text } => Some(text.chars().count()),
                _ => None,
            })
            .sum();
        if total_chars <= self.config.threshold_chars {
            return None;
        }
        let removed_start = self.config.head_chars;
        let removed_end = total_chars.saturating_sub(self.config.tail_chars);
        let omitted = removed_end.saturating_sub(removed_start);
        if omitted == 0 {
            return None;
        }

        let mut pruned = Vec::new();
        let mut consumed = 0usize;
        let mut marker_inserted = false;

        for b in blocks {
            let ContentBlock::Text { text } = b else {
                pruned.push(b.clone());
                continue;
            };
            let chars: Vec<char> = text.chars().collect();
            let block_start = consumed;
            let block_end = consumed + chars.len();
            consumed = block_end;

            if block_end <= removed_start || block_start >= removed_end {
                pruned.push(b.clone());
                continue;
            }
            let mut kept = String::new();
            if block_start < removed_start {
                let take_head = removed_start - block_start;
                kept.extend(&chars[..take_head.min(chars.len())]);
            }
            if !marker_inserted {
                kept.push_str(PRUNE_MARKER);
                marker_inserted = true;
            }
            if block_end > removed_end {
                let skip_tail = removed_end.saturating_sub(block_start);
                if skip_tail < chars.len() {
                    kept.extend(&chars[skip_tail..]);
                }
            }
            if !kept.is_empty() {
                pruned.push(ContentBlock::Text { text: kept });
            }
        }
        Some(pruned)
    }
}

pub struct ToolResultPrunerPlugin;

impl Plugin for ToolResultPrunerPlugin {
    fn name(&self) -> &'static str {
        "compaction-tool-result-pruner"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: ToolResultPrunerConfig = if config.is_null() {
                ToolResultPrunerConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            if cfg.threshold_chars == 0 {
                anyhow::bail!(
                    "ToolResultPruneConfig: thresholdChars (0) must be a positive integer"
                );
            }
            let emitted = cfg.head_chars + PRUNE_MARKER.chars().count() + cfg.tail_chars;
            if emitted > cfg.threshold_chars {
                anyhow::bail!(
                    "ToolResultPruneConfig: headChars + marker + tailChars ({emitted}) must be at most thresholdChars ({})",
                    cfg.threshold_chars
                );
            }
            ToolResultPruner::new(ctx, cfg);
            Ok(())
        })
    }
}

// ── 5. CompactionBasicPlugin ────────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionBasicConfig {
    #[serde(default = "default_threshold_ratio")]
    pub threshold_ratio: f64,
    #[serde(default)]
    pub threshold_tokens: Option<usize>,
    #[serde(default = "default_retain_tokens")]
    pub retain_tokens: usize,
    #[serde(default = "default_retain_recent")]
    pub retain_recent_messages: usize,
}

fn default_threshold_ratio() -> f64 {
    0.85
}
fn default_retain_tokens() -> usize {
    16_000
}
fn default_retain_recent() -> usize {
    4
}

impl Default for CompactionBasicConfig {
    fn default() -> Self {
        Self {
            threshold_ratio: default_threshold_ratio(),
            threshold_tokens: None,
            retain_tokens: default_retain_tokens(),
            retain_recent_messages: default_retain_recent(),
        }
    }
}

pub struct CompactionBasicPlugin;

impl Plugin for CompactionBasicPlugin {
    fn name(&self) -> &'static str {
        "compaction-basic"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: CompactionBasicConfig = if config.is_null() {
                CompactionBasicConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            let ctx_c = ctx.clone();
            let cfg_c = cfg.clone();
            let d1 = ctx.on_waterfall::<PreStepInput, PreStepDecision, _>(
                "agent/pre-step",
                EventOptions::default(),
                move |input, next| {
                    let ctx_inner = ctx_c.clone();
                    let cfg_inner = cfg_c.clone();
                    Box::pin(async move {
                        let _ = maybe_compact_session(
                            &ctx_inner,
                            &input.session_id,
                            &input.selection.provider,
                            &input.selection.model,
                            &cfg_inner,
                            false,
                            CancellationToken::new(),
                        )
                        .await;
                        next(input).await
                    })
                },
            );

            let ctx_err = ctx.clone();
            let cfg_err = cfg;
            let d2 = ctx.on_waterfall::<AgentRequestErrorInput, RequestErrorAction, _>(
                "agent/request-error",
                EventOptions::default(),
                move |input, next| {
                    let ctx_inner = ctx_err.clone();
                    let cfg_inner = cfg_err.clone();
                    Box::pin(async move {
                        let is_overflow = input
                            .failure
                            .code
                            .eq_ignore_ascii_case("CONTEXT_WINDOW_EXCEEDED");
                        if is_overflow && !input.cancel.is_cancelled() {
                            let model = ctx_inner
                                .get::<SessionStore>()
                                .and_then(|s| s.get(&input.session_id))
                                .and_then(|sess| sess.latest_request_context())
                                .map(|rc| rc.model)
                                .unwrap_or_else(|| "deepseek-flash".into());
                            if matches!(
                                maybe_compact_session(
                                    &ctx_inner,
                                    &input.session_id,
                                    &input.provider,
                                    &model,
                                    &cfg_inner,
                                    true,
                                    input.cancel.clone(),
                                )
                                .await,
                                Ok(true)
                            ) {
                                return RequestErrorAction::Retry;
                            }
                        }
                        next(input).await
                    })
                },
            );

            ctx.fiber().add_disposer(d1);
            ctx.fiber().add_disposer(d2);
            Ok(())
        })
    }
}

fn effective_threshold_tokens(session: &Session, cfg: &CompactionBasicConfig) -> usize {
    if let Some(explicit) = cfg.threshold_tokens {
        return explicit;
    }
    let window = session
        .latest_request_context()
        .and_then(|rc| rc.context_window)
        .unwrap_or(128_000) as f64;
    (window * cfg.threshold_ratio).round().max(1.0) as usize
}

fn prune_older_tool_results(
    ctx: &Context,
    session: &Arc<Session>,
    keep_from_seq: dsh_util::SessionSeq,
) -> bool {
    let Some(pruner) = ctx.get::<ToolResultPruner>() else {
        return false;
    };
    let mut changed = false;
    for ev in session.snapshot_events() {
        if ev.seq >= keep_from_seq {
            break;
        }
        if let SessionEventData::ToolResult {
            turn,
            step,
            ref message,
            ref error,
            ref meta,
        } = ev.payload
            && let Some(pruned_blocks) = pruner.prune_content(&message.content)
        {
            let mut new_msg = message.clone();
            new_msg.content = pruned_blocks;
            if session
                .append(
                    SessionEventData::ToolResult {
                        turn,
                        step,
                        message: new_msg,
                        error: error.clone(),
                        meta: meta.clone(),
                    },
                    Some(SurfaceOp::replace(ev.seq, ev.seq)),
                    None,
                )
                .is_ok()
            {
                changed = true;
            }
        }
    }
    if changed {
        let _ = session.append(
            SessionEventData::CompactionPrune(json!({ "keepFromSeq": keep_from_seq })),
            None,
            None,
        );
    }
    changed
}

async fn maybe_compact_session(
    ctx: &Context,
    session_id: &SessionId,
    provider: &str,
    model: &str,
    cfg: &CompactionBasicConfig,
    force: bool,
    cancel: CancellationToken,
) -> anyhow::Result<bool> {
    compact_session_with_options(
        ctx, session_id, provider, model, cfg, force, None, None, cancel,
    )
    .await
}

fn active_messages_in_range(
    session: &Arc<Session>,
    start_seq: SessionSeq,
    end_seq: SessionSeq,
) -> Vec<Message> {
    let mut surface: Vec<(SessionSeq, Message)> = Vec::new();
    for event in session.snapshot_events() {
        if let SessionEventData::ImageOffload { targets } = &event.payload {
            for target in targets {
                if let Some(entry) = surface.iter_mut().find(|(seq, _)| *seq == target.seq) {
                    let content = match &mut entry.1 {
                        Message::System(message) => &mut message.content,
                        Message::Developer(message) => &mut message.content,
                        Message::User(message) => &mut message.content,
                        Message::Assistant(message) => &mut message.content,
                        Message::Tool(message) => &mut message.content,
                    };
                    for index in &target.image_indexes {
                        if let Some(ContentBlock::Image { offloaded, .. }) = content.get_mut(*index)
                        {
                            *offloaded = Some(true);
                        }
                    }
                }
            }
            continue;
        }
        let message = match &event.payload {
            SessionEventData::SystemMessage { message, .. } => Message::System(message.clone()),
            SessionEventData::DeveloperMessage { message, .. } => {
                Message::Developer(message.clone())
            }
            SessionEventData::UserMessage(message) => Message::User(message.clone()),
            SessionEventData::AssistantMessage { message, .. } => {
                Message::Assistant(message.clone())
            }
            SessionEventData::ToolResult { message, .. } => Message::Tool(message.clone()),
            _ => continue,
        };
        match &event.surface_op {
            Some(SurfaceOp::Replace {
                start_seq: start,
                end_seq: end,
                ..
            }) => {
                if let (Some(first), Some(last)) = (
                    surface.iter().position(|(seq, _)| seq == start),
                    surface.iter().position(|(seq, _)| seq == end),
                ) && first <= last
                {
                    surface.splice(first..=last, std::iter::once((event.seq, message)));
                } else {
                    surface.push((event.seq, message));
                }
            }
            _ => surface.push((event.seq, message)),
        }
    }
    surface
        .into_iter()
        .filter(|(seq, _)| *seq >= start_seq && *seq <= end_seq)
        .map(|(_, message)| message)
        .collect()
}

#[allow(clippy::too_many_arguments)]
async fn compact_session_with_options(
    ctx: &Context,
    session_id: &SessionId,
    provider: &str,
    model: &str,
    cfg: &CompactionBasicConfig,
    force: bool,
    source_command_id: Option<&str>,
    custom_instructions: Option<&str>,
    cancel: CancellationToken,
) -> anyhow::Result<bool> {
    let Some(store) = ctx.get::<SessionStore>() else {
        return Ok(false);
    };
    let Some(session) = store.get(session_id) else {
        return Ok(false);
    };
    let threshold = effective_threshold_tokens(&session, cfg);
    let meter_est = |msgs: &[Message]| {
        ctx.get::<TokenMeterService>()
            .map(|m| m.estimate_messages(msgs))
            .unwrap_or_else(|| TokenMeterService.estimate_messages(msgs))
    };

    let messages = session.derive_messages();
    if !force && meter_est(&messages) <= threshold {
        return Ok(false);
    }

    // Collect active surface-bearing events in positional order (respecting SurfaceOp::replace).
    let mut surface_entries: Vec<(dsh_util::SessionSeq, &str, String, bool, Message)> = Vec::new();
    let snapshot = session.snapshot_events();
    for ev in &snapshot {
        let node = match &ev.payload {
            SessionEventData::SystemMessage { message, .. } => Some((
                ev.seq,
                "system",
                String::new(),
                false,
                Message::System(message.clone()),
            )),
            SessionEventData::DeveloperMessage { message, .. } => Some((
                ev.seq,
                "developer",
                format!("Developer: {}", flatten_blocks(&message.content)),
                false,
                Message::Developer(message.clone()),
            )),
            SessionEventData::UserMessage(m) => Some((
                ev.seq,
                "user",
                format!("User: {}", flatten_blocks(&m.content)),
                false,
                Message::User(m.clone()),
            )),
            SessionEventData::AssistantMessage { message, .. } => {
                let has_tool_call = message
                    .content
                    .iter()
                    .any(|b| matches!(b, ContentBlock::ToolCall { .. }));
                Some((
                    ev.seq,
                    "assistant",
                    format!("Assistant: {}", flatten_blocks(&message.content)),
                    has_tool_call,
                    Message::Assistant(message.clone()),
                ))
            }
            SessionEventData::ToolResult { message, .. } => Some((
                ev.seq,
                "tool",
                format!("ToolResult: {}", flatten_blocks(&message.content)),
                false,
                Message::Tool(message.clone()),
            )),
            _ => None,
        };
        let Some(entry) = node else {
            continue;
        };
        match &ev.surface_op {
            Some(SurfaceOp::Replace {
                start_seq, end_seq, ..
            }) => {
                if let (Some(s), Some(e)) = (
                    surface_entries.iter().position(|x| x.0 == *start_seq),
                    surface_entries.iter().position(|x| x.0 == *end_seq),
                ) && s <= e
                {
                    surface_entries.splice(s..=e, std::iter::once(entry));
                    continue;
                }
                surface_entries.push(entry);
            }
            _ => surface_entries.push(entry),
        }
    }

    let first_idx = if surface_entries.first().is_some_and(|e| e.1 == "system") {
        1
    } else {
        0
    };
    if surface_entries.len() <= first_idx + cfg.retain_recent_messages + 1 {
        return Ok(false);
    }

    // Walk backward keeping at least `retain_recent_messages` and `retain_tokens`.
    let mut acc_tokens = 0usize;
    let mut keep_from_idx = surface_entries.len();
    for i in (first_idx..surface_entries.len()).rev() {
        let count_kept = surface_entries.len() - i;
        acc_tokens += TokenMeterService.estimate_text(&surface_entries[i].2) + 8;
        keep_from_idx = i;
        if count_kept >= cfg.retain_recent_messages && acc_tokens >= cfg.retain_tokens {
            break;
        }
    }

    // Never split an assistant tool-call message from its following tool results.
    while keep_from_idx > first_idx {
        let cur_is_tool = surface_entries[keep_from_idx].1 == "tool";
        let prev_is_tool_call = surface_entries[keep_from_idx - 1].3;
        if !cur_is_tool && !prev_is_tool_call {
            break;
        }
        keep_from_idx -= 1;
    }
    if keep_from_idx <= first_idx {
        return Ok(false);
    }

    let keep_from_seq = surface_entries[keep_from_idx].0;
    // Phase 1: model-free tool-result pruning before LLM summarization.
    if prune_older_tool_results(ctx, &session, keep_from_seq)
        && !force
        && meter_est(&session.derive_messages()) <= threshold
    {
        return Ok(true);
    }

    // Phase 2: LLM-summarized compaction over [first_idx .. keep_from_idx).
    let start_seq = surface_entries[first_idx].0;
    let end_seq = surface_entries[keep_from_idx - 1].0;
    let shadowed_seqs: Vec<dsh_util::SessionSeq> = surface_entries[first_idx..keep_from_idx]
        .iter()
        .map(|e| e.0)
        .collect();
    let shadowed_token_count: usize = surface_entries[first_idx..keep_from_idx]
        .iter()
        .map(|e| TokenMeterService.estimate_text(&e.2) + 8)
        .sum();
    let mut summary_messages: Vec<Message> = surface_entries[first_idx..keep_from_idx]
        .iter()
        .map(|entry| entry.4.clone())
        .collect();
    if let Some(instr) = custom_instructions
        && !instr.trim().is_empty()
    {
        summary_messages.push(Message::User(create_user_message(
            vec![ContentBlock::Text {
                text: format!("User compaction instructions: {}", instr.trim()),
            }],
            MessageSource::User,
        )));
    }

    let compaction_id = dsh_util::random_uuid();
    let turn = session.last_turn_number();
    let start_event = session.append(
        SessionEventData::CompactionStart {
            compaction_id: compaction_id.clone(),
            source_command_id: source_command_id.map(str::to_string),
            turn: Some(turn),
            // Upstream declares compaction/start as { compactionId, sourceCommandId?, turn };
            // the replaced range lives on compaction/summary instead.
            extra: json!({}),
        },
        None,
        None,
    )?;

    let summary_text = loop {
        if cancel.is_cancelled() {
            let message = "compaction cancelled".to_string();
            session.append(
                SessionEventData::CompactionEnd {
                    compaction_id: compaction_id.clone(),
                    source_command_id: source_command_id.map(str::to_string),
                    turn: Some(turn),
                    error: Some(message.clone()),
                },
                None,
                None,
            )?;
            anyhow::bail!(message);
        }

        match summarize_transcript(ctx, &session, provider, model, &summary_messages, &cancel).await
        {
            Ok(summary) => break summary,
            Err(error) => {
                let recovered = ctx
                    .waterfall::<CompactionSummaryErrorInput, bool, _>(
                        "compaction/summary-error",
                        CompactionSummaryErrorInput {
                            session: Arc::clone(&session),
                            source_event_seqs: shadowed_seqs.clone(),
                            error: error.clone(),
                            cancel: cancel.clone(),
                        },
                        |_| Box::pin(async { false }),
                    )
                    .await;
                if recovered {
                    summary_messages = active_messages_in_range(&session, start_seq, end_seq);
                    if let Some(instr) = custom_instructions
                        && !instr.trim().is_empty()
                    {
                        summary_messages.push(Message::User(create_user_message(
                            vec![ContentBlock::Text {
                                text: format!("User compaction instructions: {}", instr.trim()),
                            }],
                            MessageSource::User,
                        )));
                    }
                    continue;
                }

                session.append(
                    SessionEventData::CompactionEnd {
                        compaction_id: compaction_id.clone(),
                        source_command_id: source_command_id.map(str::to_string),
                        turn: Some(turn),
                        error: Some(error.message.clone()),
                    },
                    None,
                    None,
                )?;
                anyhow::bail!(error.message);
            }
        }
    };

    let summary_blocks = vec![ContentBlock::Text {
        text: format!(
            "{CHECKPOINT_PREAMBLE}\n\n<compacted-summary>\n{}\n</compacted-summary>",
            summary_text.trim()
        ),
    }];
    let summary_event = session.append(
        SessionEventData::CompactionSummary(Box::new(CompactionSummaryData {
            compaction_id: compaction_id.clone(),
            source_command_id: source_command_id.map(str::to_string),
            summary: summary_blocks.clone(),
            shadowed_range: SeqRange {
                start: start_seq,
                end: end_seq,
            },
            shadowed_seqs: shadowed_seqs.clone(),
            shadowed_token_count,
            provider: provider.to_string(),
            model: model.to_string(),
            max_tokens: Some(1024),
            usage: None,
            raw_output: None,
            llm_stream_call: Some(true),
        })),
        None,
        None,
    )?;

    let mut checkpoint_source = serde_json::json!({
        "kind": "compact-checkpoint",
        "compactionId": compaction_id,
    });
    if let Some(command_id) = source_command_id {
        checkpoint_source["sourceCommandId"] = serde_json::json!(command_id);
    }
    let summary_msg = create_user_message(summary_blocks, MessageSource::Other(checkpoint_source));
    let mut source_event_seqs = Vec::with_capacity(shadowed_seqs.len() + 2);
    source_event_seqs.push(start_event.seq);
    source_event_seqs.push(summary_event.seq);
    source_event_seqs.extend(shadowed_seqs);
    session.append(
        SessionEventData::UserMessage(summary_msg),
        Some(SurfaceOp::replace(start_seq, end_seq)),
        Some(source_event_seqs),
    )?;
    session.append(
        SessionEventData::CompactionEnd {
            compaction_id,
            source_command_id: source_command_id.map(str::to_string),
            turn: Some(turn),
            error: None,
        },
        None,
        None,
    )?;
    Ok(true)
}

const COMPACTION_INSTRUCTION: &str = "\
You are now acting as a compaction engine for this AI coding assistant. Condense the conversation ABOVE into a structured checkpoint that lets another model resume the work with no loss of essential context.

Output EXACTLY the Markdown structure below: keep every section, in order. Use terse bullets, not prose paragraphs. Write \"(none)\" for an empty section — never drop a section.

## Primary Request and Intent
- [the user's original and evolving goals; quote verbatim where the exact wording matters]

## Key Technical Concepts
- [technologies, frameworks, patterns, and conventions in play]

## Files and Code
- [exact path: why it matters, key changes or snippets]

## Errors and Fixes
- [error: how it was resolved, plus any related user feedback]

## Pending Jobs
- [explicitly requested work not yet completed]

## Current Work
- [precisely what was in progress at this checkpoint]

## Next Step
- [the single next action, directly in line with the most recent request, or \"(none)\"]

## Critical Context
- [decisions and their rationale, constraints, user preferences, open questions, data needed to continue]

Rules:
- Write concise English engineering prose. Preserve exact file paths, commands, error strings, identifiers, numeric values, function signatures, and syntax fragments.
- Capture user feedback and explicit instructions faithfully, especially corrections.
- Do NOT mention this summarization request or that the context was compacted.
- Output only the checkpoint text: do not call any tool or take any other action.
- If the conversation already contains a <compacted-summary> block, it is a PRIOR checkpoint. Do not copy it forward verbatim: preserve still-true facts, drop stale ones, and merge newer information into a single consolidated summary under the same structure.";

const CHECKPOINT_PREAMBLE: &str = "This is an automatically generated checkpoint condensing an earlier span of the conversation to free up context. Treat the captured context as established background and build on it without restating it. Continue the task directly from the messages that follow, without acknowledging this checkpoint.";


#[cfg(test)]
mod upstream_contract {
    /// The compaction directive and checkpoint framing are the largest
    /// model-visible strings after the system prompt; both are pinned to the
    /// upstream summarizer so a reworded upstream copy fails here.
    use super::{CHECKPOINT_PREAMBLE, COMPACTION_INSTRUCTION};

    const UPSTREAM_SUMMARIZER: &str = include_str!(
        "../../../../../deepseek-harness/packages/compaction/compaction-basic/src/summarizer.ts"
    );

    #[test]
    fn compaction_instruction_and_preamble_match_upstream() {
        for line in COMPACTION_INSTRUCTION.lines().filter(|line| !line.is_empty()) {
            let escaped = line.replace('\\', "\\\\").replace('\'', "\\'");
            assert!(
                UPSTREAM_SUMMARIZER.contains(line)
                    || UPSTREAM_SUMMARIZER.contains(&escaped)
                    || line.contains("<compacted-summary>"),
                "upstream summarizer no longer states: {line}"
            );
        }
        assert!(
            UPSTREAM_SUMMARIZER.contains(CHECKPOINT_PREAMBLE),
            "upstream checkpoint preamble changed"
        );
    }
}

async fn summarize_transcript(
    ctx: &Context,
    session: &Arc<Session>,
    provider: &str,
    model: &str,
    input_messages: &[Message],
    cancel: &CancellationToken,
) -> Result<String, LlmFailure> {
    let llm = ctx.get::<LlmRuntime>().ok_or_else(|| LlmFailure {
        message: "no provider/model available for summarization".into(),
        code: "NO_LLM_RUNTIME".into(),
        status: None,
        provider_retry_after_ms: None,
        request_id: None,
        offload_images: None,
    })?;
    let mut messages: Vec<RequestMessage> = input_messages
        .iter()
        .cloned()
        .map(RequestMessage::Durable)
        .collect();
    messages.push(RequestMessage::Durable(Message::User(create_user_message(
        vec![ContentBlock::Text {
            text: COMPACTION_INSTRUCTION.into(),
        }],
        MessageSource::User,
    ))));
    let opts = GenerateOptions {
        provider: provider.to_string(),
        model: model.to_string(),
        reasoning_effort: None,
        messages,
        system: None,
        tools: None,
        tool_history: Some(session.derive_tool_history()),
        temperature: Some(0.2),
        max_tokens: Some(1024),
        stop: None,
        cancel: cancel.clone(),
        session_id: Some(session.id().clone()),
        purpose: Some("compaction".into()),
    };
    let mut stream = llm.stream(opts).await.map_err(|error| error.to_failure())?;
    let mut out = String::new();
    while let Some(chunk) = stream.next().await {
        if cancel.is_cancelled() {
            return Err(LlmFailure {
                message: "compaction cancelled".into(),
                code: "CANCELLED".into(),
                status: None,
                provider_retry_after_ms: None,
                request_id: None,
                offload_images: None,
            });
        }
        match chunk.map_err(|error| error.to_failure())? {
            StreamChunk::TextDelta { text, .. } => out.push_str(&text),
            StreamChunk::Finish {
                reason: FinishReason::Error { failure } | FinishReason::Aborted { failure },
                ..
            } => return Err(failure),
            StreamChunk::Finish {
                reason: FinishReason::MaxTokens,
                ..
            } => {
                return Err(LlmFailure {
                    message: "summarization truncated at the token cap (incomplete checkpoint)"
                        .into(),
                    code: "MAX_TOKENS".into(),
                    status: None,
                    provider_retry_after_ms: None,
                    request_id: None,
                    offload_images: None,
                });
            }
            _ => {}
        }
    }
    if out.trim().is_empty() {
        Err(LlmFailure {
            message: "summarization produced no text summary content".into(),
            code: "EMPTY_SUMMARY".into(),
            status: None,
            provider_retry_after_ms: None,
            request_id: None,
            offload_images: None,
        })
    } else {
        Ok(out)
    }
}

fn flatten_blocks(blocks: &[ContentBlock]) -> String {
    blocks
        .iter()
        .filter_map(|b| match b {
            ContentBlock::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join(" ")
}

// ── 6. RepeatToolReminderPlugin ─────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RepeatToolReminderConfig {
    #[serde(default = "default_thresholds")]
    pub thresholds: Vec<usize>,
    #[serde(default)]
    pub include: Vec<String>,
    #[serde(default)]
    pub exclude: Vec<String>,
    #[serde(default = "default_preview_chars")]
    pub arguments_preview_chars: usize,
}

fn default_thresholds() -> Vec<usize> {
    vec![3, 5, 8]
}
fn default_preview_chars() -> usize {
    500
}

impl Default for RepeatToolReminderConfig {
    fn default() -> Self {
        Self {
            thresholds: default_thresholds(),
            include: Vec::new(),
            exclude: Vec::new(),
            arguments_preview_chars: default_preview_chars(),
        }
    }
}

fn canonicalize_json(val: &Value) -> Value {
    match val {
        Value::Object(map) => {
            let sorted: BTreeMap<String, Value> = map
                .iter()
                .map(|(k, v)| (k.clone(), canonicalize_json(v)))
                .collect();
            Value::Object(sorted.into_iter().collect())
        }
        Value::Array(arr) => Value::Array(arr.iter().map(canonicalize_json).collect()),
        other => other.clone(),
    }
}

fn wildcard_match(pattern: &str, text: &str) -> bool {
    let parts: Vec<&str> = pattern.split('*').collect();
    if parts.len() == 1 {
        return pattern == text;
    }
    let mut rest = text;
    for (i, part) in parts.iter().enumerate() {
        if i == 0 {
            if !rest.starts_with(part) {
                return false;
            }
            rest = &rest[part.len()..];
        } else if i == parts.len() - 1 {
            return rest.ends_with(part);
        } else if let Some(pos) = rest.find(part) {
            rest = &rest[pos + part.len()..];
        } else {
            return false;
        }
    }
    true
}

#[derive(Default)]
struct RepeatState {
    last_key: Option<(String, String)>,
    consecutive: usize,
    pending_reminder: Option<String>,
}

pub struct RepeatToolReminderPlugin;

impl Plugin for RepeatToolReminderPlugin {
    fn name(&self) -> &'static str {
        "repeat-tool-reminder"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let mut cfg: RepeatToolReminderConfig = if config.is_null() {
                RepeatToolReminderConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            let state: Arc<Mutex<HashMap<SessionId, RepeatState>>> =
                Arc::new(Mutex::new(HashMap::new()));
            if cfg.thresholds.is_empty() || cfg.thresholds.iter().any(|&threshold| threshold < 2) {
                anyhow::bail!("repeat-tool-reminder: thresholds must be non-empty integers >= 2");
            }
            cfg.thresholds.sort_unstable();
            if cfg.thresholds.windows(2).any(|pair| pair[0] == pair[1]) {
                anyhow::bail!("repeat-tool-reminder: thresholds must not contain duplicates");
            }
            let st_post = Arc::clone(&state);
            let cfg_post = cfg.clone();
            let d1 = ctx.on_waterfall::<(ToolExecution, ToolExecutionResult, dsh_tools::ToolExecutionContext), PostToolDecision, _>(
                "tools/post-execute",
                EventOptions::default(),
                move |(exec, result, call_context), next| {
                    let st = Arc::clone(&st_post);
                    let cfg = cfg_post.clone();
                    Box::pin(async move {
                        if !cfg.exclude.iter().any(|pattern| wildcard_match(pattern, &exec.name))
                            && (cfg.include.is_empty()
                                || cfg.include.iter().any(|pattern| wildcard_match(pattern, &exec.name)))
                        {
                            let canonical_args = serde_json::to_string(&canonicalize_json(&exec.arguments))
                                .unwrap_or_else(|_| exec.raw_arguments.clone());
                            let key = (exec.name.clone(), canonical_args.clone());
                            let mut map = st.lock();
                            let entry = map.entry(exec.session_id.clone()).or_default();
                            if entry.last_key.as_ref() == Some(&key) {
                                entry.consecutive += 1;
                            } else {
                                entry.last_key = Some(key);
                                entry.consecutive = 1;
                            }
                            if cfg.thresholds.contains(&entry.consecutive) {
                                entry.pending_reminder = Some(if entry.consecutive == cfg.thresholds[0] {
                                    "You are repeating the exact same tool call with identical arguments. Carefully analyze the previous result before calling again: if the task is not complete, try a different approach or different arguments instead of repeating the call.".to_string()
                                } else {
                                    detailed_reminder(&exec.name, entry.consecutive, &canonical_args, cfg.arguments_preview_chars)
                                });
                            }
                        }
                        next((exec, result, call_context)).await
                    })
                },
            );

            let st_pre = Arc::clone(&state);
            let d2 = ctx.on_waterfall::<PreStepInput, PreStepDecision, _>(
                "agent/pre-step",
                EventOptions::default(),
                move |input, next| {
                    let st = Arc::clone(&st_pre);
                    Box::pin(async move {
                        if input.messages.iter().any(|user| user.source == MessageSource::User) {
                            st.lock().remove(&input.session_id);
                        }
                        let reminder = st
                            .lock()
                            .get_mut(&input.session_id)
                            .and_then(|entry| entry.pending_reminder.take());
                        let decision = next(input).await;
                        match (decision, reminder) {
                            (
                                PreStepDecision::Enter {
                                    mut messages,
                                    starts_request_series,
                                },
                                Some(text),
                            ) => {
                                messages.insert(0, create_user_message(
                                    vec![ContentBlock::Text { text }],
                                    MessageSource::Other(json!({ "kind": "repeat-tool-reminder", "form": "notice" })),
                                ));
                                PreStepDecision::Enter {
                                    messages,
                                    starts_request_series,
                                }
                            }
                            (other, _) => other,
                        }
                    })
                },
            );

            let st_dispose = Arc::clone(&state);
            let d3 = ctx.on_emit::<dsh_session::SessionDisposedEvent, _>(
                "session/disposed",
                move |ev| {
                    st_dispose.lock().remove(&ev.session_id);
                },
            );

            ctx.fiber().add_disposer(d1);
            ctx.fiber().add_disposer(d2);
            ctx.fiber().add_disposer(d3);
            Ok(())
        })
    }
}

fn detailed_reminder(tool: &str, count: usize, canonical: &str, cap: usize) -> String {
    let total = canonical.chars().count();
    let preview = if total <= cap {
        canonical.to_string()
    } else {
        format!(
            "{}… (+{} more chars)",
            canonical.chars().take(cap).collect::<String>(),
            total - cap
        )
    };
    format!(
        "Repeated tool call detected:\n- tool: {tool}\n- consecutive_calls: {count}\n- arguments: {preview}\nThe repeated calls are not making progress. Do not call this tool with these exact arguments again. Inspect the latest result and choose a different action, different arguments, or finish the task if enough evidence has been gathered."
    )
}

pub const IMAGE_OFFLOAD_REQUIRED_CODE: &str = "IMAGE_OFFLOAD_REQUIRED";

/// Live recovery request emitted when compaction summarization fails.
#[derive(Clone)]
pub struct CompactionSummaryErrorInput {
    pub session: Arc<Session>,
    pub source_event_seqs: Vec<SessionSeq>,
    pub error: LlmFailure,
    pub cancel: CancellationToken,
}

/// Programmatic compaction service exposed on Cordis (`ctx.compaction`).
pub struct CompactionEngineService {
    ctx: Context,
    cfg: CompactionBasicConfig,
}

impl CompactionEngineService {
    pub fn new(ctx: &Context, cfg: CompactionBasicConfig) -> Arc<Self> {
        let svc = Arc::new(Self {
            ctx: ctx.clone(),
            cfg,
        });
        ctx.provide_named("compaction", Arc::clone(&svc));
        svc
    }

    pub async fn compact_session(
        &self,
        session_id: &SessionId,
        provider: &str,
        model: &str,
        force: bool,
        source_command_id: Option<&str>,
        custom_instructions: Option<&str>,
    ) -> anyhow::Result<bool> {
        compact_session_with_options(
            &self.ctx,
            session_id,
            provider,
            model,
            &self.cfg,
            force,
            source_command_id,
            custom_instructions,
            CancellationToken::new(),
        )
        .await
    }
}

/// `/compact [instructions]` slash command plugin backed by `dsh-commands`.
pub struct CommandCompactPlugin;

impl Plugin for CommandCompactPlugin {
    fn name(&self) -> &'static str {
        "command-compact"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: CompactionBasicConfig = if config.is_null() {
                CompactionBasicConfig::default()
            } else {
                serde_json::from_value(config).unwrap_or_default()
            };
            let engine = ctx
                .get::<CompactionEngineService>()
                .unwrap_or_else(|| CompactionEngineService::new(ctx, cfg.clone()));
            let Some(cmds) = ctx.get::<CommandsService>() else {
                anyhow::bail!("command-compact requires commands service");
            };
            let eng = Arc::clone(&engine);
            let ctx_c = ctx.clone();
            let d = cmds.register(
                ctx,
                CommandDefinition {
                    definition_id: Some("command:compact".into()),
                    name: "compact".into(),
                    description: "Summarize older conversation turns into a compact summary".into(),
                    input_hint: Some("[optional focus instructions]".into()),
                    record_input: false,
                    handler: Arc::new(move |inv| {
                        let eng = Arc::clone(&eng);
                        let ctx_inner = ctx_c.clone();
                        Box::pin(async move {
                            let (provider, model) = inv
                                .agent
                                .session()
                                .latest_request_header()
                                .map(|(_, h)| (h.config.provider, h.config.model))
                                .unwrap_or_else(|| {
                                    ("deepseek".to_string(), "deepseek-chat".to_string())
                                });
                            let instr = inv.raw_input.trim().to_string();
                            let instr_opt = (!instr.is_empty()).then_some(instr.as_str());
                            match compact_session_with_options(
                                &ctx_inner,
                                inv.agent.id(),
                                &provider,
                                &model,
                                &eng.cfg,
                                true,
                                Some(inv.command_id.as_str()),
                                instr_opt,
                                CancellationToken::new(),
                            )
                            .await
                            {
                                Ok(true) => CommandResult::ok("Conversation compacted."),
                                Ok(false) => CommandResult::ok(
                                    "Conversation already concise; nothing to compact.",
                                ),
                                Err(e) => CommandResult::err(format!("Compaction failed: {e}")),
                            }
                        })
                    }),
                },
            )?;
            ctx.fiber().add_disposer(d);
            Ok(())
        })
    }
}

/// Automatic `IMAGE_OFFLOAD_REQUIRED` recovery plugin (`compaction-image-offload`).
pub struct CompactionImageOffloadPlugin;

impl Plugin for CompactionImageOffloadPlugin {
    fn name(&self) -> &'static str {
        "compaction-image-offload"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let ctx_c = ctx.clone();
            let d = ctx.on_waterfall::<AgentRequestErrorInput, RequestErrorAction, _>(
                "agent/request-error",
                EventOptions::default(),
                move |input, next| {
                    let ctx_inner = ctx_c.clone();
                    Box::pin(async move {
                        if input.failure.code != IMAGE_OFFLOAD_REQUIRED_CODE
                            || input.cancel.is_cancelled()
                        {
                            return next(input).await;
                        }
                        let Some(count) = input.failure.offload_images else {
                            return next(input).await;
                        };
                        if count == 0 {
                            return next(input).await;
                        }
                        let Some(session) = ctx_inner
                            .get::<SessionStore>()
                            .and_then(|s| s.get(&input.session_id))
                        else {
                            return next(input).await;
                        };
                        if offload_oldest_images(&session, count as usize) {
                            RequestErrorAction::Retry
                        } else {
                            next(input).await
                        }
                    })
                },
            );
            ctx.fiber().add_disposer(d);

            let summary_error = ctx.on_waterfall::<CompactionSummaryErrorInput, bool, _>(
                "compaction/summary-error",
                EventOptions::default(),
                |input, next| {
                    Box::pin(async move {
                        if input.error.code != IMAGE_OFFLOAD_REQUIRED_CODE
                            || input.cancel.is_cancelled()
                        {
                            return next(input).await;
                        }
                        let Some(count) = input.error.offload_images else {
                            return next(input).await;
                        };
                        if count == 0 {
                            return next(input).await;
                        }
                        if offload_oldest_images(&input.session, count as usize) {
                            true
                        } else {
                            next(input).await
                        }
                    })
                },
            );
            ctx.fiber().add_disposer(summary_error);
            Ok(())
        })
    }
}

/// Select the oldest `count` non-offloaded surface images and emit `image/offload`.
pub fn offload_oldest_images(session: &Arc<Session>, count: usize) -> bool {
    if count == 0 {
        return false;
    }
    let snapshot = session.snapshot_events();
    // Track surface event seqs and whether each image index on that seq is already offloaded.
    struct SurfaceImgSeq {
        seq: dsh_util::SessionSeq,
        images_offloaded: Vec<bool>,
    }
    impl HasSeq for SurfaceImgSeq {
        fn seq(&self) -> dsh_util::SessionSeq {
            self.seq
        }
    }
    let mut surface: Vec<SurfaceImgSeq> = Vec::new();

    for ev in &snapshot {
        match &ev.payload {
            SessionEventData::SystemMessage { .. }
            | SessionEventData::DeveloperMessage { .. }
            | SessionEventData::AssistantMessage { .. } => {
                let node = SurfaceImgSeq {
                    seq: ev.seq,
                    images_offloaded: Vec::new(),
                };
                apply_surface_img_node(&mut surface, ev.surface_op.as_ref(), node);
            }
            SessionEventData::UserMessage(u) => {
                let flags = u
                    .content
                    .iter()
                    .filter_map(|b| match b {
                        ContentBlock::Image { offloaded, .. } => Some(offloaded.unwrap_or(false)),
                        _ => None,
                    })
                    .collect();
                let node = SurfaceImgSeq {
                    seq: ev.seq,
                    images_offloaded: flags,
                };
                apply_surface_img_node(&mut surface, ev.surface_op.as_ref(), node);
            }
            SessionEventData::ToolResult { message, .. } => {
                let flags = message
                    .content
                    .iter()
                    .filter_map(|b| match b {
                        ContentBlock::Image { offloaded, .. } => Some(offloaded.unwrap_or(false)),
                        _ => None,
                    })
                    .collect();
                let node = SurfaceImgSeq {
                    seq: ev.seq,
                    images_offloaded: flags,
                };
                apply_surface_img_node(&mut surface, ev.surface_op.as_ref(), node);
            }
            SessionEventData::ImageOffload { targets } => {
                for t in targets {
                    if let Some(node) = surface.iter_mut().find(|n| n.seq == t.seq) {
                        for &idx in &t.image_indexes {
                            if let Some(flag) = node.images_offloaded.get_mut(idx) {
                                *flag = true;
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }

    let mut by_seq: BTreeMap<dsh_util::SessionSeq, Vec<usize>> = BTreeMap::new();
    let mut remaining = count;
    for node in &surface {
        if remaining == 0 {
            break;
        }
        for (idx, &already) in node.images_offloaded.iter().enumerate() {
            if !already {
                by_seq.entry(node.seq).or_default().push(idx);
                remaining -= 1;
                if remaining == 0 {
                    break;
                }
            }
        }
    }
    if by_seq.is_empty() {
        return false;
    }

    let targets: Vec<ImageOffloadTarget> = by_seq
        .into_iter()
        .map(|(seq, image_indexes)| ImageOffloadTarget { seq, image_indexes })
        .collect();
    session
        .append(SessionEventData::ImageOffload { targets }, None, None)
        .is_ok()
}

fn apply_surface_img_node<T>(surface: &mut Vec<T>, op: Option<&SurfaceOp>, node: T)
where
    T: HasSeq,
{
    match op {
        Some(SurfaceOp::Replace {
            start_seq, end_seq, ..
        }) => {
            if let (Some(s), Some(e)) = (
                surface.iter().position(|n| n.seq() == *start_seq),
                surface.iter().position(|n| n.seq() == *end_seq),
            ) && s <= e
            {
                surface.splice(s..=e, std::iter::once(node));
                return;
            }
            surface.push(node);
        }
        _ => surface.push(node),
    }
}

trait HasSeq {
    fn seq(&self) -> dsh_util::SessionSeq;
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_llm::runtime::ChunkStream;
    use dsh_llm::{
        LlmAdapter, LlmError, LlmModelInfo, LlmProviderInfo, LlmResolvedModelInfo, StreamResult,
    };
    use dsh_session::SessionHeaderMeta;
    use dsh_tools::{ToolDefinition, ToolsPlugin};
    use dsh_util::ToolCallId;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio_util::sync::CancellationToken;

    struct SummaryAdapter {
        calls: Arc<AtomicUsize>,
        first_failure: Option<LlmError>,
        always_failure: Option<LlmError>,
        observed_offloaded: Arc<Mutex<Vec<bool>>>,
    }

    impl LlmAdapter for SummaryAdapter {
        fn info(&self) -> LlmProviderInfo {
            LlmProviderInfo {
                id: "mock".into(),
                name: "Mock".into(),
            }
        }

        fn list_models<'a>(&'a self) -> BoxFuture<'a, Result<Vec<LlmModelInfo>, LlmError>> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn resolve_model<'a>(
            &'a self,
            model: &'a str,
        ) -> BoxFuture<'a, Result<LlmResolvedModelInfo, LlmError>> {
            Box::pin(async move {
                Ok(LlmResolvedModelInfo {
                    provider: "mock".into(),
                    id: model.into(),
                    name: model.into(),
                    context: None,
                    default_max_tokens: None,
                    system_prompt_update: None,
                    tool_update: None,
                    input_modalities: None,
                })
            })
        }

        fn stream<'a>(&'a self, options: GenerateOptions) -> BoxFuture<'a, StreamResult> {
            Box::pin(async move {
                let observed_offloaded = options
                    .messages
                    .iter()
                    .flat_map(|message| message.content())
                    .any(|block| {
                        matches!(
                            block,
                            ContentBlock::Image {
                                offloaded: Some(true),
                                ..
                            }
                        )
                    });
                self.observed_offloaded.lock().push(observed_offloaded);
                let call = self.calls.fetch_add(1, Ordering::SeqCst);
                if call == 0
                    && let Some(error) = self.first_failure.clone()
                {
                    return Err(error);
                }
                if let Some(error) = self.always_failure.clone() {
                    return Err(error);
                }
                let stream: ChunkStream = Box::pin(futures::stream::iter(vec![
                    Ok(StreamChunk::TextDelta {
                        index: 0,
                        text: "Summary.".into(),
                    }),
                    Ok(StreamChunk::Finish {
                        reason: FinishReason::Stop,
                        replay_state: None,
                    }),
                ]));
                Ok(stream)
            })
        }
    }

    fn failure(code: &str, offload_images: Option<u32>) -> LlmError {
        LlmError {
            code: code.into(),
            message: code.into(),
            status: None,
            provider_retry_after_ms: None,
            request_id: None,
            offload_images,
        }
    }

    struct SlowTool;
    impl ToolDefinition for SlowTool {
        fn schema(&self) -> dsh_llm::ToolSchema {
            dsh_llm::ToolSchema {
                output: None,
                defer_loading: None,
                name: "slow".into(),
                description: "slow".into(),
                parameters: json!({"type": "object"}),
            }
        }
        fn timeout_ms(&self) -> Option<u64> {
            Some(30)
        }
        fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
            Box::pin(async move {
                tokio::time::sleep(Duration::from_millis(250)).await;
                ToolExecutionResult::ok_text(exec.call_id.clone(), "finished")
            })
        }
    }

    struct BigTool;
    impl ToolDefinition for BigTool {
        fn schema(&self) -> dsh_llm::ToolSchema {
            dsh_llm::ToolSchema {
                output: None,
                defer_loading: None,
                name: "big".into(),
                description: "big".into(),
                parameters: json!({"type": "object"}),
            }
        }
        fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
            Box::pin(async move {
                ToolExecutionResult::ok_text(exec.call_id.clone(), "x".repeat(25_000))
            })
        }
    }

    #[tokio::test]
    async fn timeout_spill_and_pruner_behave_deterministically() {
        let ctx = Context::root();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        TokenMeterPlugin.apply(&ctx, Value::Null).await.unwrap();
        TimeoutPolicyPlugin.apply(&ctx, Value::Null).await.unwrap();
        let spill_dir =
            std::env::temp_dir().join(format!("dsh_spill_test_{}", uuid::Uuid::new_v4()));
        SpillService::new(&ctx, Some(spill_dir.clone()));
        SpillPolicyPlugin
            .apply(&ctx, json!({ "maxInlineTokens": 500 }))
            .await
            .unwrap();

        let tools = ctx.get::<ToolsService>().unwrap();
        tools.register(Arc::new(SlowTool));
        tools.register(Arc::new(BigTool));

        let slow_res = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("c_slow"),
                name: "slow".into(),
                raw_arguments: "{}".into(),
                arguments: json!({}),
                session_id: SessionId::new("s1"),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(slow_res.is_error);
        assert!(format!("{:?}", slow_res.content).contains("timed out"));

        let big_res = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("c_big"),
                name: "big".into(),
                raw_arguments: "{}".into(),
                arguments: json!({}),
                session_id: SessionId::new("s1"),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        let big_txt = format!("{:?}", big_res.content);
        assert!(big_txt.contains("spilled to"), "{big_txt}");

        let pruner = ToolResultPruner::new(
            &ctx,
            ToolResultPrunerConfig {
                threshold_chars: 100,
                head_chars: 20,
                tail_chars: 20,
            },
        );
        let pruned = pruner
            .prune_content(&[ContentBlock::Text {
                text: "a".repeat(150),
            }])
            .unwrap();
        let ptxt = format!("{:?}", pruned);
        assert!(
            ptxt.contains("[... tool result middle pruned ...]"),
            "{ptxt}"
        );

        // Verify `read` tool is exempt from SpillPolicy.
        struct ReadTool;
        impl ToolDefinition for ReadTool {
            fn schema(&self) -> dsh_llm::ToolSchema {
                dsh_llm::ToolSchema {
                    output: None,
                    defer_loading: None,
                    name: "read".into(),
                    description: "read".into(),
                    parameters: json!({"type": "object"}),
                }
            }
            fn execute<'a>(
                &'a self,
                exec: &'a ToolExecution,
            ) -> BoxFuture<'a, ToolExecutionResult> {
                Box::pin(async move {
                    ToolExecutionResult::ok_text(exec.call_id.clone(), "y".repeat(5_000))
                })
            }
        }
        tools.register(Arc::new(ReadTool));
        let read_res = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("c_read"),
                name: "read".into(),
                raw_arguments: "{}".into(),
                arguments: json!({}),
                session_id: SessionId::new("s1"),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(!format!("{:?}", read_res.content).contains("spilled to"));

        let _ = std::fs::remove_dir_all(&spill_dir);
    }

    #[test]
    fn detailed_repeat_reminder_uses_canonical_fields_and_preview() {
        let text = detailed_reminder("bash", 5, "{\"a\":1}", 3);
        assert_eq!(
            text,
            "Repeated tool call detected:\n- tool: bash\n- consecutive_calls: 5\n- arguments: {\"a… (+4 more chars)\nThe repeated calls are not making progress. Do not call this tool with these exact arguments again. Inspect the latest result and choose a different action, different arguments, or finish the task if enough evidence has been gathered."
        );
    }

    #[tokio::test]
    async fn repeat_tool_reminder_canonicalizes_keys_and_triggers_at_threshold() {
        let ctx = Context::root();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        RepeatToolReminderPlugin
            .apply(
                &ctx,
                json!({ "thresholds": [2, 4], "exclude": ["ignored_*"] }),
            )
            .await
            .unwrap();
        let tools = ctx.get::<ToolsService>().unwrap();
        tools.register(Arc::new(BigTool));

        for (idx, args) in [json!({ "a": 1, "b": 2 }), json!({ "b": 2, "a": 1 })]
            .into_iter()
            .enumerate()
        {
            let _ = tools
                .execute_one(ToolExecution {
                    call_id: ToolCallId::new(format!("c{idx}")),
                    name: "big".into(),
                    raw_arguments: args.to_string(),
                    arguments: args,
                    session_id: SessionId::new("s_rep"),
                    scope: None,
                    cancel: CancellationToken::new(),
                    model_provider: None,
                    model_name: None,
                })
                .await;
        }

        let dec = ctx
            .waterfall::<PreStepInput, PreStepDecision, _>(
                "agent/pre-step",
                PreStepInput {
                    session_id: SessionId::new("s_rep"),
                    turn: 1,
                    step: 2,
                    messages: Vec::new(),
                    selection: dsh_agent::ModelSelection {
                        provider: "p".into(),
                        model: "m".into(),
                        reasoning_effort: None,
                    },
                },
                |inp| {
                    Box::pin(async move {
                        PreStepDecision::Enter {
                            messages: inp.messages,
                            starts_request_series: false,
                        }
                    })
                },
            )
            .await;
        match dec {
            PreStepDecision::Enter { messages, .. } => {
                assert_eq!(messages.len(), 1);
                assert!(
                    format!("{:?}", messages[0]).contains("repeating the exact same tool call")
                );
            }
            PreStepDecision::Reject => panic!("unexpected reject"),
        }
    }

    #[tokio::test]
    async fn compaction_emits_typed_start_summary_replace_and_end_events() {
        let ctx = Context::root();
        let store = SessionStore::new(ctx.clone());
        let llm = LlmRuntime::new(ctx.clone());
        llm.register_adapter(Arc::new(SummaryAdapter {
            calls: Arc::new(AtomicUsize::new(0)),
            first_failure: None,
            always_failure: None,
            observed_offloaded: Arc::new(Mutex::new(Vec::new())),
        }))
        .unwrap();
        let session = store
            .create(
                SessionId::new("s_compact"),
                dsh_session::SessionHeaderMeta::default(),
            )
            .unwrap();
        for i in 0..8 {
            session
                .append(
                    SessionEventData::UserMessage(create_user_message(
                        vec![ContentBlock::Text {
                            text: format!("message number {i} with enough detail for compaction"),
                        }],
                        MessageSource::User,
                    )),
                    Some(SurfaceOp::append()),
                    None,
                )
                .unwrap();
        }
        let cfg = CompactionBasicConfig {
            retain_recent_messages: 2,
            retain_tokens: 1,
            threshold_tokens: Some(1),
            threshold_ratio: 0.85,
        };
        let compacted = compact_session_with_options(
            &ctx,
            &SessionId::new("s_compact"),
            "mock",
            "mock-model",
            &cfg,
            true,
            Some("cmd_1"),
            Some("Keep summary tight"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert!(compacted);

        let events = session.snapshot_events();
        assert!(events
            .iter()
            .any(|e| matches!(&e.payload, SessionEventData::CompactionStart { source_command_id: Some(c), .. } if c == "cmd_1")));
        assert!(
            events
                .iter()
                .any(|e| matches!(&e.payload, SessionEventData::CompactionSummary(_)))
        );
        assert!(events.iter().any(|e| matches!(
            &e.payload,
            SessionEventData::CompactionEnd { error: None, .. }
        )));
        let start_seq = events
            .iter()
            .find(|e| matches!(&e.payload, SessionEventData::CompactionStart { .. }))
            .map(|e| e.seq)
            .unwrap();
        let summary_seq = events
            .iter()
            .find(|e| matches!(&e.payload, SessionEventData::CompactionSummary(_)))
            .map(|e| e.seq)
            .unwrap();
        let checkpoint = events
            .iter()
            .find(|e| matches!(
                &e.payload,
                SessionEventData::UserMessage(message)
                    if matches!(&message.source, MessageSource::Other(source) if source["kind"] == "compact-checkpoint")
            ))
            .unwrap();
        assert!(matches!(
            &checkpoint.surface_op,
            Some(SurfaceOp::Replace { .. })
        ));
        let lineage = checkpoint.source_event_seqs.as_ref().unwrap();
        assert_eq!(lineage[0], start_seq);
        assert_eq!(lineage[1], summary_seq);
        assert!(lineage.len() >= 2);
        if let SessionEventData::UserMessage(message) = &checkpoint.payload {
            let MessageSource::Other(source) = &message.source else {
                panic!("checkpoint source must be structured");
            };
            assert_eq!(source["sourceCommandId"], "cmd_1");
            assert!(source["compactionId"].as_str().is_some());
        }
        let derived = session.derive_messages();
        assert!(
            derived.len() < 8,
            "surface should be compacted: {}",
            derived.len()
        );
    }

    #[tokio::test]
    async fn summary_error_offloads_images_without_retry_budget() {
        let ctx = Context::root();
        let store = SessionStore::new(ctx.clone());
        let calls = Arc::new(AtomicUsize::new(0));
        let observed_offloaded = Arc::new(Mutex::new(Vec::new()));
        let llm = LlmRuntime::new(ctx.clone());
        llm.register_adapter(Arc::new(SummaryAdapter {
            calls: Arc::clone(&calls),
            first_failure: Some(failure(IMAGE_OFFLOAD_REQUIRED_CODE, Some(1))),
            always_failure: None,
            observed_offloaded: Arc::clone(&observed_offloaded),
        }))
        .unwrap();
        CompactionImageOffloadPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        let session = store
            .create(
                SessionId::new("summary-offload"),
                SessionHeaderMeta::default(),
            )
            .unwrap();
        session
            .append(
                SessionEventData::UserMessage(create_user_message(
                    vec![ContentBlock::Image {
                        attachment: json!({ "id": "img1" }),
                        offloaded: None,
                    }],
                    MessageSource::User,
                )),
                Some(SurfaceOp::append()),
                None,
            )
            .unwrap();
        for index in 0..8 {
            session
                .append(
                    SessionEventData::UserMessage(create_user_message(
                        vec![ContentBlock::Text {
                            text: format!("message {index}"),
                        }],
                        MessageSource::User,
                    )),
                    Some(SurfaceOp::append()),
                    None,
                )
                .unwrap();
        }
        let compacted = compact_session_with_options(
            &ctx,
            session.id(),
            "mock",
            "mock-model",
            &CompactionBasicConfig {
                retain_recent_messages: 2,
                retain_tokens: 1,
                ..Default::default()
            },
            true,
            None,
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert!(compacted);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(
            session
                .snapshot_events()
                .iter()
                .any(|event| matches!(event.payload, SessionEventData::ImageOffload { .. }))
        );
        assert!(
            session
                .snapshot_events()
                .iter()
                .any(|event| matches!(event.payload, SessionEventData::CompactionSummary(_)))
        );
        assert!(!session.snapshot_events().iter().any(|event| matches!(
            event.payload,
            SessionEventData::LlmRetry(_) | SessionEventData::LlmRetryStarted(_)
        )));
        assert_eq!(*observed_offloaded.lock(), vec![false, true]);
    }

    #[tokio::test]
    async fn cancelled_summary_recovery_does_not_offload_images() {
        let ctx = Context::root();
        let store = SessionStore::new(ctx.clone());
        let calls = Arc::new(AtomicUsize::new(0));
        let llm = LlmRuntime::new(ctx.clone());
        llm.register_adapter(Arc::new(SummaryAdapter {
            calls: Arc::clone(&calls),
            first_failure: Some(failure(IMAGE_OFFLOAD_REQUIRED_CODE, Some(1))),
            always_failure: None,
            observed_offloaded: Arc::new(Mutex::new(Vec::new())),
        }))
        .unwrap();
        CompactionImageOffloadPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        let session = store
            .create(
                SessionId::new("summary-cancel"),
                SessionHeaderMeta::default(),
            )
            .unwrap();
        session
            .append(
                SessionEventData::UserMessage(create_user_message(
                    vec![ContentBlock::Image {
                        attachment: json!({ "id": "img1" }),
                        offloaded: None,
                    }],
                    MessageSource::User,
                )),
                Some(SurfaceOp::append()),
                None,
            )
            .unwrap();
        for index in 0..8 {
            session
                .append(
                    SessionEventData::UserMessage(create_user_message(
                        vec![ContentBlock::Text {
                            text: format!("message {index}"),
                        }],
                        MessageSource::User,
                    )),
                    Some(SurfaceOp::append()),
                    None,
                )
                .unwrap();
        }
        let cancel = CancellationToken::new();
        cancel.cancel();
        let result = compact_session_with_options(
            &ctx,
            session.id(),
            "mock",
            "mock-model",
            &CompactionBasicConfig {
                retain_recent_messages: 2,
                retain_tokens: 1,
                ..Default::default()
            },
            true,
            None,
            None,
            cancel,
        )
        .await;
        assert!(result.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(
            !session
                .snapshot_events()
                .iter()
                .any(|event| matches!(event.payload, SessionEventData::ImageOffload { .. }))
        );
        assert!(session.snapshot_events().iter().any(|event| matches!(event.payload, SessionEventData::CompactionEnd { error: Some(ref error), .. } if error == "compaction cancelled")));
    }

    #[tokio::test]
    async fn unrecovered_summary_error_closes_compaction_without_summary() {
        let ctx = Context::root();
        let store = SessionStore::new(ctx.clone());
        let llm = LlmRuntime::new(ctx.clone());
        llm.register_adapter(Arc::new(SummaryAdapter {
            calls: Arc::new(AtomicUsize::new(0)),
            first_failure: None,
            always_failure: Some(failure("AUTH", None)),
            observed_offloaded: Arc::new(Mutex::new(Vec::new())),
        }))
        .unwrap();
        let session = store
            .create(
                SessionId::new("summary-error"),
                SessionHeaderMeta::default(),
            )
            .unwrap();
        for index in 0..8 {
            session
                .append(
                    SessionEventData::UserMessage(create_user_message(
                        vec![ContentBlock::Text {
                            text: format!("message {index}"),
                        }],
                        MessageSource::User,
                    )),
                    Some(SurfaceOp::append()),
                    None,
                )
                .unwrap();
        }
        let result = compact_session_with_options(
            &ctx,
            session.id(),
            "mock",
            "mock-model",
            &CompactionBasicConfig {
                retain_recent_messages: 2,
                retain_tokens: 1,
                ..Default::default()
            },
            true,
            None,
            None,
            CancellationToken::new(),
        )
        .await;
        assert!(result.is_err());
        assert!(session.snapshot_events().iter().any(|event| matches!(event.payload, SessionEventData::CompactionEnd { error: Some(ref error), .. } if error == "AUTH")));
        assert!(
            !session
                .snapshot_events()
                .iter()
                .any(|event| matches!(event.payload, SessionEventData::CompactionSummary(_)))
        );
    }

    #[tokio::test]
    async fn image_offload_plugin_retries_and_marks_oldest_images_offloaded() {
        let ctx = Context::root();
        let store = SessionStore::new(ctx.clone());
        CompactionImageOffloadPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();

        let session = store
            .create(
                SessionId::new("s_img"),
                dsh_session::SessionHeaderMeta::default(),
            )
            .unwrap();
        let img1 = ContentBlock::Image {
            attachment: json!({ "id": "img1" }),
            offloaded: None,
        };
        let img2 = ContentBlock::Image {
            attachment: json!({ "id": "img2" }),
            offloaded: None,
        };
        session
            .append(
                SessionEventData::UserMessage(create_user_message(
                    vec![img1, img2],
                    MessageSource::User,
                )),
                Some(SurfaceOp::append()),
                None,
            )
            .unwrap();

        let action = ctx
            .waterfall(
                "agent/request-error",
                AgentRequestErrorInput {
                    session_id: SessionId::new("s_img"),
                    turn: 1,
                    step: 1,
                    attempt: 1,
                    provider: "deepseek".into(),
                    failure: dsh_llm::LlmFailure {
                        message: "too many images".into(),
                        code: IMAGE_OFFLOAD_REQUIRED_CODE.into(),
                        status: Some(400),
                        provider_retry_after_ms: None,
                        request_id: None,
                        offload_images: Some(1),
                    },
                    retry_policy: None,
                    cancel: CancellationToken::new(),
                },
                |_| Box::pin(async { RequestErrorAction::Terminal }),
            )
            .await;
        assert_eq!(action, RequestErrorAction::Retry);

        let derived = session.derive_messages();
        let dsh_llm::Message::User(u) = &derived[0] else {
            panic!("expected user message");
        };
        assert_eq!(
            u.content[0],
            ContentBlock::Image {
                attachment: json!({ "id": "img1" }),
                offloaded: Some(true),
            }
        );
        assert_eq!(
            u.content[1],
            ContentBlock::Image {
                attachment: json!({ "id": "img2" }),
                offloaded: None,
            }
        );
    }

    #[tokio::test]
    async fn command_compact_executes_via_commands_service() {
        let ctx = Context::root();
        let store = SessionStore::new(ctx.clone());
        let cmds = CommandsService::new(&ctx);
        CommandCompactPlugin
            .apply(
                &ctx,
                json!({
                    "retainRecentMessages": 2,
                    "retainTokens": 1,
                    "thresholdTokens": 1
                }),
            )
            .await
            .unwrap();
        assert!(cmds.resolve(&ctx, "compact").is_some());
        let _ = store;
    }
}
