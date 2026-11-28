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

use dsh_agent::{
    AgentRequestErrorInput, PreStepDecision, PreStepInput, RequestErrorAction,
};
use dsh_cordis::{BoxFuture, Context, EventOptions, Plugin};
use dsh_llm::{
    ContentBlock, GenerateOptions, LlmRuntime, Message, MessageSource, RequestMessage,
    StreamChunk, create_user_message,
};
use dsh_session::{Session, SessionEventData, SessionStore, SurfaceOp};
use dsh_tools::{
    PostToolDecision, ToolExecution, ToolExecutionResult, ToolsService,
};
use dsh_util::{SessionId, atomic_write::atomic_write_bytes, dsh_home_path};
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
            .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
            .collect();
        let safe_call: String = call_id
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
            .collect();
        let path = self.root.join(safe_session).join(format!("{safe_call}.txt"));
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
            let d = ctx.on_waterfall::<(ToolExecution, ToolExecutionResult), PostToolDecision, _>(
                "tools/post-execute",
                EventOptions::default(),
                move |(exec, res), next| {
                    let ctx_inner = ctx_c.clone();
                    Box::pin(async move {
                        let decision = next((exec.clone(), res.clone())).await;
                        let current = match decision {
                            PostToolDecision::Accept(r) | PostToolDecision::Replace(r) => r,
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
                            .unwrap_or_else(|| {
                                TokenMeterService.estimate_blocks(&current.content)
                            });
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

fn head_tail_preview(text: &str, head_chars: usize, tail_chars: usize, path: &std::path::Path) -> String {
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
                kept.push_str(&format!("\n\n[... pruned {omitted} chars ...]\n\n"));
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

fn prune_older_tool_results(ctx: &Context, session: &Arc<Session>, keep_from_seq: dsh_util::SessionSeq) -> bool {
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
            SessionEventData::KnownOpaque {
                event_type: "compaction/prune".into(),
                data: json!({ "keepFromSeq": keep_from_seq }),
            },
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

    // Collect current surface-bearing events in positional order.
    let mut surface_entries: Vec<(dsh_util::SessionSeq, &str, String, bool)> = Vec::new();
    let snapshot = session.snapshot_events();
    for ev in &snapshot {
        match &ev.payload {
            SessionEventData::SystemMessage { .. } => {
                surface_entries.push((ev.seq, "system", String::new(), false));
            }
            SessionEventData::UserMessage(m) => {
                surface_entries.push((
                    ev.seq,
                    "user",
                    format!("User: {}", flatten_blocks(&m.content)),
                    false,
                ));
            }
            SessionEventData::AssistantMessage { message, .. } => {
                let has_tool_call = message
                    .content
                    .iter()
                    .any(|b| matches!(b, ContentBlock::ToolCall { .. }));
                surface_entries.push((
                    ev.seq,
                    "assistant",
                    format!("Assistant: {}", flatten_blocks(&message.content)),
                    has_tool_call,
                ));
            }
            SessionEventData::ToolResult { message, .. } => {
                surface_entries.push((
                    ev.seq,
                    "tool",
                    format!("ToolResult: {}", flatten_blocks(&message.content)),
                    false,
                ));
            }
            _ => {}
        }
    }

    let first_idx = if surface_entries
        .first()
        .is_some_and(|e| e.1 == "system")
    {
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
    let transcript: String = surface_entries[first_idx..keep_from_idx]
        .iter()
        .map(|e| e.2.as_str())
        .collect::<Vec<_>>()
        .join("\n");

    let compaction_id = dsh_util::random_uuid();
    session.append(
        SessionEventData::KnownOpaque {
            event_type: "compaction/start".into(),
            data: json!({
                "compactionId": compaction_id,
                "startSeq": start_seq,
                "endSeq": end_seq,
            }),
        },
        None,
        None,
    )?;

    let summary_text = summarize_transcript(ctx, session_id, provider, model, &transcript)
        .await
        .unwrap_or_else(|| {
            let preview: String = transcript.chars().take(2000).collect();
            format!("[Compacted conversation summary]\n{preview}")
        });

    let summary_msg = create_user_message(
        vec![ContentBlock::Text {
            text: format!("[Conversation Summary]\n{summary_text}"),
        }],
        MessageSource::Other("compaction".into()),
    );
    session.append(
        SessionEventData::UserMessage(summary_msg),
        Some(SurfaceOp::replace(start_seq, end_seq)),
        None,
    )?;
    session.append(
        SessionEventData::KnownOpaque {
            event_type: "compaction/end".into(),
            data: json!({ "compactionId": compaction_id }),
        },
        None,
        None,
    )?;
    Ok(true)
}

async fn summarize_transcript(
    ctx: &Context,
    session_id: &SessionId,
    provider: &str,
    model: &str,
    transcript: &str,
) -> Option<String> {
    let llm = ctx.get::<LlmRuntime>()?;
    let prompt = format!(
        "Summarize the following conversation history concisely, preserving file paths, decisions, and pending tasks:\n\n{transcript}"
    );
    let req_msg = RequestMessage::Durable(Message::User(create_user_message(
        vec![ContentBlock::Text { text: prompt }],
        MessageSource::User,
    )));
    let opts = GenerateOptions {
        provider: provider.to_string(),
        model: model.to_string(),
        reasoning_effort: None,
        messages: vec![req_msg],
        system: Some("You are a concise conversation summarizer.".into()),
        tools: None,
        tool_history: None,
        temperature: Some(0.2),
        max_tokens: Some(1024),
        stop: None,
        cancel: CancellationToken::new(),
        session_id: Some(session_id.clone()),
        purpose: Some("compaction".into()),
    };
    let mut stream = llm.stream(opts).await.ok()?;
    let mut out = String::new();
    while let Some(chunk) = stream.next().await {
        if let Ok(StreamChunk::TextDelta { text, .. }) = chunk {
            out.push_str(&text);
        }
    }
    if out.trim().is_empty() {
        None
    } else {
        Some(out)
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
            let cfg: RepeatToolReminderConfig = if config.is_null() {
                RepeatToolReminderConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            if cfg.thresholds.is_empty() || cfg.thresholds.iter().any(|&t| t < 2) {
                anyhow::bail!("repeat-tool-reminder: thresholds must be non-empty integers >= 2");
            }

            let state: Arc<Mutex<HashMap<SessionId, RepeatState>>> =
                Arc::new(Mutex::new(HashMap::new()));

            let st_res = Arc::clone(&state);
            let cfg_res = cfg.clone();
            let d1 = ctx.on_emit::<(ToolExecution, ToolExecutionResult), _>(
                "tools/result",
                move |(exec, _res)| {
                    if cfg_res.exclude.iter().any(|p| wildcard_match(p, &exec.name)) {
                        return;
                    }
                    if !cfg_res.include.is_empty()
                        && !cfg_res.include.iter().any(|p| wildcard_match(p, &exec.name))
                    {
                        return;
                    }
                    let mut map = st_res.lock();
                    let entry = map.entry(exec.session_id.clone()).or_default();
                    let canonical_args = serde_json::to_string(&canonicalize_json(&exec.arguments))
                        .unwrap_or_else(|_| exec.raw_arguments.clone());
                    let key = (exec.name.clone(), canonical_args.clone());
                    if entry.last_key.as_ref() == Some(&key) {
                        entry.consecutive += 1;
                    } else {
                        entry.last_key = Some(key);
                        entry.consecutive = 1;
                    }
                    if cfg_res.thresholds.contains(&entry.consecutive) {
                        if entry.consecutive == cfg_res.thresholds[0] {
                            entry.pending_reminder = Some(
                                "You are repeating the exact same tool call with identical arguments. Carefully analyze the previous result before calling again: if the task is not complete, try a different approach or different arguments instead of repeating the call.".to_string(),
                            );
                        } else {
                            let preview: String = canonical_args
                                .chars()
                                .take(cfg_res.arguments_preview_chars)
                                .collect();
                            entry.pending_reminder = Some(format!(
                                "Repeated tool call detected:\n- tool: {}\n- consecutive_calls: {}\n- arguments_preview: {}",
                                exec.name, entry.consecutive, preview
                            ));
                        }
                    }
                },
            );

            let st_pre = Arc::clone(&state);
            let d2 = ctx.on_waterfall::<PreStepInput, PreStepDecision, _>(
                "agent/pre-step",
                EventOptions::default(),
                move |input, next| {
                    let st_inner = Arc::clone(&st_pre);
                    Box::pin(async move {
                        let reminder = st_inner
                            .lock()
                            .get_mut(&input.session_id)
                            .and_then(|e| e.pending_reminder.take());
                        let decision = next(input).await;
                        match (decision, reminder) {
                            (
                                PreStepDecision::Enter {
                                    mut messages,
                                    starts_request_series,
                                },
                                Some(text),
                            ) => {
                                messages.push(create_user_message(
                                    vec![ContentBlock::Text { text }],
                                    MessageSource::Other("repeat-tool-reminder".into()),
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

            ctx.fiber().add_disposer(d1);
            ctx.fiber().add_disposer(d2);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_tools::{ToolDefinition, ToolsPlugin};
    use dsh_util::ToolCallId;
    use tokio_util::sync::CancellationToken;

    struct SlowTool;
    impl ToolDefinition for SlowTool {
        fn schema(&self) -> dsh_llm::ToolSchema {
            dsh_llm::ToolSchema {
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
        let spill_dir = std::env::temp_dir().join(format!("dsh_spill_test_{}", uuid::Uuid::new_v4()));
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
        assert!(ptxt.contains("pruned 110 chars"), "{ptxt}");

        // Verify `read` tool is exempt from SpillPolicy.
        struct ReadTool;
        impl ToolDefinition for ReadTool {
            fn schema(&self) -> dsh_llm::ToolSchema {
                dsh_llm::ToolSchema {
                    defer_loading: None,
                    name: "read".into(),
                    description: "read".into(),
                    parameters: json!({"type": "object"}),
                }
            }
            fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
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

        for (idx, args) in [
            json!({ "a": 1, "b": 2 }),
            json!({ "b": 2, "a": 1 }),
        ]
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
                assert!(format!("{:?}", messages[0]).contains("repeating the exact same tool call"));
            }
            PreStepDecision::Reject => panic!("unexpected reject"),
        }
    }
}
