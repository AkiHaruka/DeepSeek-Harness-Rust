//! Workspace instruction loader (`agent-instructions`), durable task list
//! (`tool-todo`), plan mode (`plan-mode`), and Phase 6C context & session
//! metadata plugins (`time-context`, `file-reference-local`, `session-reference`,
//! `tmux-context`, `session-title`, `session-stats`, `session-turn-outline`,
//! `tool-session-control`).

pub mod file_reference;
pub mod session_meta;
pub mod session_reference;
pub mod time_context;
pub mod tmux_context;

pub use file_reference::{
    FileReferenceCandidate, FileReferenceConfig, FileReferenceLocalPlugin, FileReferenceService,
    FILE_REFERENCE_PROMPT,
};
pub use session_meta::{
    fallback_session_title, normalize_session_title, truncate_title_utf8, SessionStatsPlugin,
    SessionStatsProjection, SessionTitleConfig, SessionTitlePlugin, SessionTitleService,
    SessionTurnOutlinePlugin, ToolSessionControlPlugin, TurnOutlineEntry,
};
pub use session_reference::{
    decode_session_reference_uri, encode_session_reference_uri, format_session_reference_mention,
    parse_session_reference_text, ParsedSessionReferenceText, SessionReferenceInput,
    SessionReferencePlugin, SessionReferenceService, SessionReferenceSnapshot,
    SESSION_REFERENCE_SCHEME,
};
pub use time_context::{format_elapsed_duration, TimeContextConfig, TimeContextPlugin};
pub use tmux_context::{TmuxContextConfig, TmuxContextInfo, TmuxContextPlugin};

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use dsh_agent::{PreStepDecision, PreStepInput};
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::{ContentBlock, MessageSource, ToolSchema, create_user_message};
use dsh_sandbox::WorkingDirectoryService;
use dsh_session::{SessionEventData, SessionStore};
use dsh_system_prompt::{PromptSectionProvider, SystemPromptService, section_orders};
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use dsh_util::SessionId;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

// ── 1. AgentInstructionsPlugin ──────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentInstructionsConfig {
    #[serde(default = "default_max_bytes")]
    pub max_bytes: usize,
}

fn default_max_bytes() -> usize {
    65_536
}

impl Default for AgentInstructionsConfig {
    fn default() -> Self {
        Self {
            max_bytes: default_max_bytes(),
        }
    }
}

#[derive(Default)]
struct InstructionSessionState {
    baseline_loaded: bool,
    loaded_digests: HashMap<PathBuf, String>,
    pending_updates: Vec<(PathBuf, String)>,
}

pub struct AgentInstructionsPlugin;

impl Plugin for AgentInstructionsPlugin {
    fn name(&self) -> &'static str {
        "agent-instructions"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: AgentInstructionsConfig = if config.is_null() {
                AgentInstructionsConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            let state: Arc<Mutex<HashMap<SessionId, InstructionSessionState>>> =
                Arc::new(Mutex::new(HashMap::new()));

            let ctx_pre = ctx.clone();
            let st_pre = Arc::clone(&state);
            let max_bytes = cfg.max_bytes;
            let d1 = ctx.on_waterfall::<PreStepInput, PreStepDecision, _>(
                "agent/pre-step",
                dsh_cordis::EventOptions::default(),
                move |input, next| {
                    let ctx_inner = ctx_pre.clone();
                    let st_inner = Arc::clone(&st_pre);
                    Box::pin(async move {
                        let injected =
                            collect_instructions_for_step(&ctx_inner, &st_inner, &input, max_bytes);
                        let decision = next(input).await;
                        match (decision, injected) {
                            (
                                PreStepDecision::Enter {
                                    mut messages,
                                    starts_request_series,
                                },
                                Some(text),
                            ) => {
                                messages.push(create_user_message(
                                    vec![ContentBlock::Text { text }],
                                    MessageSource::Other("agent-instructions".into()),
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

            let ctx_res = ctx.clone();
            let st_res = Arc::clone(&state);
            let d2 = ctx.on_emit::<(ToolExecution, ToolExecutionResult), _>(
                "tools/result",
                move |(exec, res)| {
                    if res.is_error || !matches!(exec.name.as_str(), "read" | "write" | "edit") {
                        return;
                    }
                    let Some(raw_path) = exec.arguments.get("file_path").and_then(|v| v.as_str())
                    else {
                        return;
                    };
                    let cwd = resolve_session_cwd(&ctx_res, &exec.session_id);
                    let resolved = if let Some(wd) = ctx_res.get::<WorkingDirectoryService>() {
                        wd.resolve_path(&cwd, raw_path).ok()
                    } else {
                        Some(cwd.join(raw_path))
                    };
                    let Some(path) = resolved else { return };
                    let Some(start_dir) = path.parent() else {
                        return;
                    };

                    // Walk all ancestor directories from `start_dir` up to `cwd` (inclusive).
                    let mut dirs = Vec::new();
                    let mut cur = Some(start_dir);
                    while let Some(d) = cur {
                        dirs.push(d.to_path_buf());
                        if d == cwd {
                            break;
                        }
                        cur = d.parent();
                    }
                    dirs.reverse();

                    let mut map = st_res.lock();
                    let entry = map.entry(exec.session_id.clone()).or_default();
                    for dir in dirs {
                        for name in ["AGENTS.md", "CLAUDE.md"] {
                            let candidate = dir.join(name);
                            if !candidate.is_file() {
                                continue;
                            }
                            if let Ok(content) = std::fs::read_to_string(&candidate) {
                                let trimmed = content.trim().to_string();
                                if trimmed.is_empty() {
                                    continue;
                                }
                                let prev = entry.loaded_digests.get(&candidate);
                                if prev != Some(&trimmed) {
                                    entry.loaded_digests.insert(candidate.clone(), trimmed);
                                    entry.pending_updates.push((candidate, content));
                                }
                            }
                            break;
                        }
                    }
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

fn resolve_session_cwd(ctx: &Context, session_id: &SessionId) -> PathBuf {
    let session = ctx
        .get::<SessionStore>()
        .and_then(|s| s.get(session_id));
    if let Some(wd) = ctx.get::<WorkingDirectoryService>() {
        wd.resolve_for_session(session.as_deref())
    } else if let Some(cwd) = session.as_deref().and_then(|s| s.header().cwd.as_deref()) {
        PathBuf::from(cwd)
    } else {
        std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
    }
}

fn collect_instructions_for_step(
    ctx: &Context,
    state: &Mutex<HashMap<SessionId, InstructionSessionState>>,
    input: &PreStepInput,
    max_bytes: usize,
) -> Option<String> {
    let mut map = state.lock();
    let entry = map.entry(input.session_id.clone()).or_default();

    let mut sections: Vec<(PathBuf, String)> = Vec::new();
    if !entry.baseline_loaded {
        entry.baseline_loaded = true;
        let already_in_history = ctx
            .get::<SessionStore>()
            .and_then(|s| s.get(&input.session_id))
            .is_some_and(|s| {
                s.derive_messages().iter().any(|m| {
                    matches!(
                        m,
                        dsh_llm::Message::User(u)
                            if matches!(&u.source, MessageSource::Other(k) if k == "agent-instructions")
                    )
                })
            });
        let cwd = resolve_session_cwd(ctx, &input.session_id);
        for path in discover_instruction_files(&cwd) {
            if let Ok(text) = std::fs::read_to_string(&path) {
                let trimmed = text.trim().to_string();
                if !trimmed.is_empty() {
                    entry.loaded_digests.insert(path.clone(), trimmed);
                    if !already_in_history {
                        sections.push((path, text));
                    }
                }
            }
        }
    }

    if !entry.pending_updates.is_empty() {
        sections.append(&mut entry.pending_updates);
    }
    if sections.is_empty() {
        return None;
    }

    let mut out = String::new();
    let mut used = 0usize;
    for (path, text) in sections {
        let block = format!("# Workspace Instructions ({})\n\n{}\n", path.display(), text.trim());
        if used + block.len() > max_bytes {
            let remain = max_bytes.saturating_sub(used);
            if remain > 64 {
                let mut cut = remain;
                while !block.is_char_boundary(cut) && cut > 0 {
                    cut -= 1;
                }
                out.push_str(&block[..cut]);
                out.push_str("\n...[truncated due to maxBytes limit]");
            }
            break;
        }
        used += block.len();
        if !out.is_empty() {
            out.push('\n');
        }
        out.push_str(&block);
    }
    if out.trim().is_empty() {
        None
    } else {
        Some(out)
    }
}

pub fn discover_instruction_files(cwd: &Path) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    let mut cur = Some(cwd);
    while let Some(d) = cur {
        dirs.push(d.to_path_buf());
        if d.join(".git").exists() {
            break;
        }
        cur = d.parent();
    }
    dirs.reverse();

    let mut files = Vec::new();
    for d in dirs {
        let agents = d.join("AGENTS.md");
        if agents.is_file() {
            files.push(agents);
            continue;
        }
        let claude = d.join("CLAUDE.md");
        if claude.is_file() {
            files.push(claude);
        }
    }
    files
}

// ── 2. ToolTodoPlugin (durable `todo/write` folding) ────────────────────────

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolTodoConfig {
    #[serde(default = "default_true")]
    pub allow_parallel_in_progress: bool,
}

fn default_true() -> bool {
    true
}

impl Default for ToolTodoConfig {
    fn default() -> Self {
        Self {
            allow_parallel_in_progress: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TodoStatus {
    Pending,
    InProgress,
    Completed,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TodoItem {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub content: String,
    pub status: TodoStatus,
}

pub fn fold_session_todos(session: &dsh_session::Session) -> Option<Vec<TodoItem>> {
    let mut current: Option<Vec<TodoItem>> = None;
    for ev in session.snapshot_events() {
        match &ev.payload {
            SessionEventData::TurnStart { .. } => {
                current = None;
            }
            SessionEventData::TodoWrite { todos } => {
                if let Ok(parsed) = serde_json::from_value::<Vec<TodoItem>>(todos.clone()) {
                    current = Some(parsed);
                }
            }
            _ => {}
        }
    }
    current
}

pub struct ToolTodoPlugin;

impl Plugin for ToolTodoPlugin {
    fn name(&self) -> &'static str {
        "tool-todo"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["tools"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: ToolTodoConfig = if config.is_null() {
                ToolTodoConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            let tools = ctx
                .get::<ToolsService>()
                .ok_or_else(|| anyhow::anyhow!("tool-todo requires tools service"))?;
            let store: Arc<Mutex<HashMap<SessionId, Vec<TodoItem>>>> =
                Arc::new(Mutex::new(HashMap::new()));
            let store_dispose = Arc::clone(&store);
            let d_dispose = ctx.on_emit::<dsh_session::SessionDisposedEvent, _>(
                "session/disposed",
                move |ev| {
                    store_dispose.lock().remove(&ev.session_id);
                },
            );
            ctx.fiber().add_disposer(d_dispose);
            let d = tools.register(Arc::new(TodoWriteTool {
                ctx: ctx.clone(),
                cfg,
                store,
            }));
            ctx.fiber().add_disposer(d);
            Ok(())
        })
    }
}

struct TodoWriteTool {
    ctx: Context,
    cfg: ToolTodoConfig,
    store: Arc<Mutex<HashMap<SessionId, Vec<TodoItem>>>>,
}

impl ToolDefinition for TodoWriteTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "todo_write".into(),
            description: "Create or update the structured task list for the current session.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "todos": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "id": { "type": "string" },
                                "content": { "type": "string" },
                                "status": { "type": "string", "enum": ["pending", "in_progress", "completed"] }
                            },
                            "required": ["content", "status"]
                        }
                    }
                },
                "required": ["todos"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(raw) = exec.arguments.get("todos") else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "todo_write requires `todos` array",
                );
            };
            let mut items: Vec<TodoItem> = match serde_json::from_value(raw.clone()) {
                Ok(v) => v,
                Err(e) => {
                    return ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        format!("Invalid `todos` payload: {e}"),
                    );
                }
            };
            let mut seen = HashSet::new();
            let mut active = 0usize;
            for (idx, item) in items.iter_mut().enumerate() {
                item.content = item.content.trim().to_string();
                if item.content.is_empty() {
                    return ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        format!("todos[{idx}].content must be a non-empty string"),
                    );
                }
                if !seen.insert(item.content.clone()) {
                    return ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        format!("todos[{idx}].content duplicates {:?}", item.content),
                    );
                }
                if item.status == TodoStatus::InProgress {
                    active += 1;
                }
            }
            if !self.cfg.allow_parallel_in_progress && active > 1 {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "Only one task may be `in_progress` at a time",
                );
            }

            if let Some(session) = self
                .ctx
                .get::<SessionStore>()
                .and_then(|s| s.get(&exec.session_id))
            {
                let _ = session.append(
                    SessionEventData::TodoWrite {
                        todos: json!(items),
                    },
                    None,
                    None,
                );
            }
            self.store
                .lock()
                .insert(exec.session_id.clone(), items.clone());

            let rendered = items
                .iter()
                .map(|t| format!("- [{:?}] {}", t.status, t.content))
                .collect::<Vec<_>>()
                .join("\n");
            ToolExecutionResult::ok_text(
                exec.call_id.clone(),
                format!("Updated {} todo item(s):\n{}", items.len(), rendered),
            )
        })
    }
}

// ── 3. PlanModePlugin ───────────────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlanModeConfig {
    #[serde(default = "default_plan_section")]
    pub section: String,
    #[serde(default = "default_true")]
    pub headless_auto_approve: bool,
}

fn default_plan_section() -> String {
    "You are in plan mode. Explore the codebase with read-only tools and present a clear implementation plan using `exit_plan_mode` before making changes.".into()
}

impl Default for PlanModeConfig {
    fn default() -> Self {
        Self {
            section: default_plan_section(),
            headless_auto_approve: true,
        }
    }
}

pub struct PlanModeController {
    ctx: Context,
    cfg: PlanModeConfig,
}

impl PlanModeController {
    fn state(&self, session_id: &SessionId) -> (bool, bool) {
        let Some(session) = self
            .ctx
            .get::<SessionStore>()
            .and_then(|store| store.get(session_id))
        else {
            return (false, false);
        };
        let mut active = false;
        let mut entered = false;
        for event in session.snapshot_events() {
            if let SessionEventData::PlanMode { active: selected } = &event.payload {
                active = *selected;
                entered |= *selected;
            }
        }
        (active, entered)
    }

    pub fn is_active(&self, session_id: &SessionId) -> bool {
        self.state(session_id).0
    }

    pub fn has_entered(&self, session_id: &SessionId) -> bool {
        self.state(session_id).1
    }

    pub fn set_active(&self, session_id: &SessionId, active: bool) -> anyhow::Result<()> {
        let session = self
            .ctx
            .get::<SessionStore>()
            .and_then(|store| store.get(session_id))
            .ok_or_else(|| anyhow::anyhow!("session not found: {}", session_id.as_str()))?;
        session.append(SessionEventData::PlanMode { active }, None, None)?;
        Ok(())
    }
}

fn register_plan_sections(
    ctx: &Context,
    ctrl: &Arc<PlanModeController>,
) -> anyhow::Result<()> {
    let Some(system_prompt) = ctx.get::<SystemPromptService>() else {
        return Ok(());
    };
    let policy_ctrl = Arc::clone(ctrl);
    let policy = system_prompt.add_dynamic_section(
        ctx,
        PromptSectionProvider {
            name: "plan:policy".into(),
            order: section_orders::PLAN_POLICY as f64,
            text: Arc::new(move |context| {
                let Some(session) = context.session.as_ref() else {
                    return String::new();
                };
                if !policy_ctrl.has_entered(session.id()) {
                    return String::new();
                }
                format!(
                    "The following instructions apply only while plan mode is active.\n\n{}",
                    policy_ctrl.cfg.section
                )
            }),
            interpolate: Some(true),
            complete: None,
            replacement: None,
            retirement: Some(
                "Plan mode is no longer available. Its instructions no longer apply."
                    .into(),
            ),
        },
    )?;
    ctx.fiber().add_disposer(policy);

    let status_ctrl = Arc::clone(ctrl);
    let status = system_prompt.add_dynamic_section(
        ctx,
        PromptSectionProvider {
            name: "plan:status".into(),
            order: section_orders::PLAN_POLICY as f64 + 1.0,
            text: Arc::new(move |context| {
                let Some(session) = context.session.as_ref() else {
                    return String::new();
                };
                let (active, entered) = status_ctrl.state(session.id());
                if !entered && !active {
                    return String::new();
                }
                if active {
                    "Plan mode is active. Follow the plan-mode instructions.".into()
                } else {
                    "Plan mode is inactive. The plan-mode instructions no longer apply."
                        .into()
                }
            }),
            interpolate: Some(false),
            complete: None,
            replacement: Some(String::new()),
            retirement: Some("Plan mode is inactive.".into()),
        },
    )?;
    ctx.fiber().add_disposer(status);
    Ok(())
}

pub struct PlanModePlugin;

impl Plugin for PlanModePlugin {
    fn name(&self) -> &'static str {
        "plan-mode"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: PlanModeConfig = if config.is_null() {
                PlanModeConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            let ctrl = Arc::new(PlanModeController {
                ctx: ctx.clone(),
                cfg: cfg.clone(),
            });
            ctx.provide_named("planMode", Arc::clone(&ctrl));

            // The upstream bundle mounts plan-mode before system-prompt, so bind the
            // dynamic sections now when possible and otherwise on the first step.
            let sections_bound = Arc::new(std::sync::atomic::AtomicBool::new(false));
            if ctx.get::<SystemPromptService>().is_some() {
                register_plan_sections(ctx, &ctrl)?;
                sections_bound.store(true, std::sync::atomic::Ordering::Release);
            }

            let ctrl_pre = Arc::clone(&ctrl);
            let ctx_pre = ctx.clone();
            let bound_pre = Arc::clone(&sections_bound);
            let d = ctx.on_waterfall::<PreStepInput, PreStepDecision, _>(
                "agent/pre-step",
                dsh_cordis::EventOptions::default(),
                move |input, next| {
                    let ctrl_i = Arc::clone(&ctrl_pre);
                    let ctx_i = ctx_pre.clone();
                    let bound_i = Arc::clone(&bound_pre);
                    Box::pin(async move {
                        if !bound_i.load(std::sync::atomic::Ordering::Acquire)
                            && ctx_i.get::<SystemPromptService>().is_some()
                            && register_plan_sections(&ctx_i, &ctrl_i).is_ok()
                        {
                            bound_i.store(true, std::sync::atomic::Ordering::Release);
                        }
                        if ctrl_i.is_active(&input.session_id)
                            && let Some(tools) = ctx_i.get::<ToolsService>()
                            && tools.get("exit_plan_mode").is_none()
                        {
                            let d_tool = tools.register(Arc::new(ExitPlanModeTool {
                                ctrl: Arc::clone(&ctrl_i),
                            }));
                            ctx_i.fiber().add_disposer(d_tool);
                        }
                        next(input).await
                    })
                },
            );
            ctx.fiber().add_disposer(d);
            Ok(())
        })
    }
}

struct ExitPlanModeTool {
    ctrl: Arc<PlanModeController>,
}

impl ToolDefinition for ExitPlanModeTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "exit_plan_mode".into(),
            description: "Present your completed implementation plan and exit plan mode when approved.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "plan": { "type": "string", "description": "Complete markdown plan." }
                },
                "required": ["plan"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(plan) = exec.arguments.get("plan").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "exit_plan_mode requires string parameter `plan`",
                );
            };
            if plan.trim().is_empty() {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "exit_plan_mode requires a non-empty plan",
                );
            }
            if self.ctrl.cfg.headless_auto_approve {
                let _ = self.ctrl.set_active(&exec.session_id, false);
                ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    "Plan approved; exited plan mode. You may now proceed with implementation.",
                )
            } else {
                ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    "Plan presented for user review; remain in plan mode until explicitly switched.",
                )
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_agent::ModelSelection;
    use dsh_session::{SessionHeaderMeta, SessionPlugin};
    use dsh_session_projection::SessionProjectionPlugin;
    use dsh_system_prompt::{AssembleContext, SystemPromptPlugin};
    use dsh_tools::ToolsPlugin;
    use dsh_util::ToolCallId;
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn instructions_discovery_todo_persistence_and_plan_mode_work() {
        let dir = std::env::temp_dir().join(format!("dsh_ctx_test_{}", uuid::Uuid::new_v4()));
        let sub = dir.join("sub");
        std::fs::create_dir_all(&sub).unwrap();
        std::fs::write(dir.join(".git"), "").unwrap();
        std::fs::write(dir.join("AGENTS.md"), "Always write tests.").unwrap();

        let found = discover_instruction_files(&sub);
        assert_eq!(found, vec![dir.join("AGENTS.md")]);

        let ctx = Context::root();
        SessionPlugin.apply(&ctx, Value::Null).await.unwrap();
        SessionProjectionPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        SystemPromptPlugin.apply(&ctx, Value::Null).await.unwrap();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        ToolTodoPlugin.apply(&ctx, Value::Null).await.unwrap();
        AgentInstructionsPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        PlanModePlugin.apply(&ctx, Value::Null).await.unwrap();
        init_working_dir_for_test(&ctx, &sub);

        let sessions = ctx.get::<SessionStore>().unwrap();
        let sid = SessionId::new("s1");
        let sess = sessions
            .create(
                sid.clone(),
                SessionHeaderMeta {
                    cwd: Some(sub.to_string_lossy().into_owned()),
                    ..Default::default()
                },
            )
            .unwrap();

        // Verify plan mode publishes dynamic guidance and keeps the exit tool.
        let pm = ctx.get::<PlanModeController>().unwrap();
        pm.set_active(&sid, true).unwrap();
        let prompt = ctx.get::<SystemPromptService>().unwrap();
        let active_assembly = prompt
            .assemble_for(
                &ctx,
                &AssembleContext {
                    session: Some(Arc::clone(&sess)),
                    scope: None,
                    model: "m".into(),
                    signal: None,
                },
            )
            .await
            .unwrap();
        assert!(active_assembly.render_prompt().contains(&pm.cfg.section));
        assert!(
            active_assembly
                .sections
                .iter()
                .any(|section| section.name == "plan:status"
                    && section.text == "Plan mode is active. Follow the plan-mode instructions.")
        );

        let decision = ctx
            .waterfall::<PreStepInput, PreStepDecision, _>(
                "agent/pre-step",
                PreStepInput {
                    session_id: sid.clone(),
                    turn: 1,
                    step: 1,
                    messages: Vec::new(),
                    selection: ModelSelection {
                        provider: "p".into(),
                        model: "m".into(),
                        reasoning_effort: None,
                    },
                },
                |inp| {
                    Box::pin(async move {
                        PreStepDecision::Enter {
                            messages: inp.messages,
                            starts_request_series: true,
                        }
                    })
                },
            )
            .await;
        match decision {
            PreStepDecision::Enter { messages, .. } => {
                let txt = format!("{messages:?}");
                assert!(txt.contains("Always write tests."));
                assert!(!txt.contains("plan mode"));
            }
            PreStepDecision::Reject => panic!("unexpected reject"),
        }

        let tools = ctx.get::<ToolsService>().unwrap();
        assert!(tools.get("exit_plan_mode").is_some());
        let exit_res = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("c_exit"),
                name: "exit_plan_mode".into(),
                raw_arguments: "{}".into(),
                arguments: json!({ "plan": "# Plan\n1. Step one" }),
                session_id: sid.clone(),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(!exit_res.is_error);
        assert!(!pm.is_active(&sid));
        let inactive_assembly = prompt
            .assemble_for(
                &ctx,
                &AssembleContext {
                    session: Some(Arc::clone(&sess)),
                    scope: None,
                    model: "m".into(),
                    signal: None,
                },
            )
            .await
            .unwrap();
        assert!(inactive_assembly.render_prompt().contains(&pm.cfg.section));
        assert!(
            inactive_assembly
                .sections
                .iter()
                .any(|section| section.name == "plan:status"
                    && section.text
                        == "Plan mode is inactive. The plan-mode instructions no longer apply.")
        );

        let res = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("c1"),
                name: "todo_write".into(),
                raw_arguments: "{}".into(),
                arguments: json!({
                    "todos": [{ "content": "Run cargo test", "status": "in_progress" }]
                }),
                session_id: sid.clone(),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(!res.is_error);
        let folded = fold_session_todos(&sess).unwrap();
        assert_eq!(folded.len(), 1);
        assert_eq!(folded[0].content, "Run cargo test");

        let _ = std::fs::remove_dir_all(&dir);
    }

    async fn plan_fixture() -> (
        Context,
        Arc<dsh_session::Session>,
        Arc<SystemPromptService>,
        Arc<PlanModeController>,
    ) {
        let ctx = Context::root();
        SessionPlugin.apply(&ctx, Value::Null).await.unwrap();
        SessionProjectionPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        SystemPromptPlugin.apply(&ctx, Value::Null).await.unwrap();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        PlanModePlugin
            .apply(&ctx, json!({ "section": "TEST PLAN POLICY" }))
            .await
            .unwrap();
        let session = ctx
            .get::<SessionStore>()
            .unwrap()
            .create(
                SessionId::new("plan-sections"),
                SessionHeaderMeta::default(),
            )
            .unwrap();
        let prompt = ctx.get::<SystemPromptService>().unwrap();
        let controller = ctx.get::<PlanModeController>().unwrap();
        (ctx, session, prompt, controller)
    }

    async fn plan_assembly(
        ctx: &Context,
        session: &Arc<dsh_session::Session>,
        prompt: &SystemPromptService,
    ) -> dsh_system_prompt::PromptAssembly {
        prompt
            .assemble_for(
                ctx,
                &AssembleContext {
                    session: Some(Arc::clone(session)),
                    scope: None,
                    model: "m".into(),
                    signal: None,
                },
            )
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn plan_sections_follow_enter_exit_and_reentry() {
        let (ctx, session, prompt, controller) = plan_fixture().await;
        let initial = plan_assembly(&ctx, &session, &prompt).await;
        for name in ["plan:policy", "plan:status"] {
            assert_eq!(
                initial
                    .sections
                    .iter()
                    .find(|section| section.name == name)
                    .map(|section| section.text.as_str()),
                Some("")
            );
        }

        controller.set_active(session.id(), true).unwrap();
        let active = plan_assembly(&ctx, &session, &prompt).await;
        assert_eq!(
            active
                .sections
                .iter()
                .find(|section| section.name == "plan:policy")
                .map(|section| section.text.as_str()),
            Some(
                "The following instructions apply only while plan mode is active.\n\nTEST PLAN POLICY"
            )
        );
        assert_eq!(
            active
                .sections
                .iter()
                .find(|section| section.name == "plan:status")
                .map(|section| section.text.as_str()),
            Some("Plan mode is active. Follow the plan-mode instructions.")
        );

        controller.set_active(session.id(), false).unwrap();
        let inactive = plan_assembly(&ctx, &session, &prompt).await;
        assert_eq!(
            inactive
                .sections
                .iter()
                .find(|section| section.name == "plan:policy")
                .map(|section| section.text.as_str()),
            Some(
                "The following instructions apply only while plan mode is active.\n\nTEST PLAN POLICY"
            )
        );
        assert_eq!(
            inactive
                .sections
                .iter()
                .find(|section| section.name == "plan:status")
                .map(|section| section.text.as_str()),
            Some("Plan mode is inactive. The plan-mode instructions no longer apply.")
        );

        controller.set_active(session.id(), true).unwrap();
        let reentered = plan_assembly(&ctx, &session, &prompt).await;
        assert_eq!(
            reentered
                .sections
                .iter()
                .find(|section| section.name == "plan:status")
                .map(|section| section.text.as_str()),
            Some("Plan mode is active. Follow the plan-mode instructions.")
        );
    }

    #[tokio::test]
    async fn plan_sections_retire_when_plugin_fiber_is_disposed() {
        let ctx = Context::root();
        SessionPlugin.apply(&ctx, Value::Null).await.unwrap();
        SessionProjectionPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        SystemPromptPlugin.apply(&ctx, Value::Null).await.unwrap();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        let session = ctx
            .get::<SessionStore>()
            .unwrap()
            .create(
                SessionId::new("plan-disposal"),
                SessionHeaderMeta::default(),
            )
            .unwrap();
        session
            .append(SessionEventData::TurnStart { turn: 1 }, None, None)
            .unwrap();
        session
            .append(SessionEventData::StepStart { turn: 1, step: 1 }, None, None)
            .unwrap();

        let plugin_ctx = ctx.child("plan-mode");
        PlanModePlugin
            .apply(&plugin_ctx, json!({ "section": "TEST PLAN POLICY" }))
            .await
            .unwrap();
        let controller = plugin_ctx.get::<PlanModeController>().unwrap();
        controller.set_active(session.id(), true).unwrap();
        let prompt = ctx.get::<SystemPromptService>().unwrap();
        let assembly = plan_assembly(&ctx, &session, &prompt).await;
        for update in assembly.system_updates(false).unwrap() {
            session
                .append(
                    SessionEventData::SystemMessage {
                        turn: 1,
                        step: 1,
                        message: update.message,
                    },
                    Some(update.surface_op),
                    update.source_event_seqs,
                )
                .unwrap();
        }

        plugin_ctx.fiber().dispose();
        let retired = plan_assembly(&ctx, &session, &prompt).await;
        assert_eq!(
            retired
                .sections
                .iter()
                .find(|section| section.name == "plan:policy")
                .map(|section| (section.retire, section.text.as_str())),
            Some((
                true,
                "Plan mode is no longer available. Its instructions no longer apply."
            ))
        );
        assert_eq!(
            retired
                .sections
                .iter()
                .find(|section| section.name == "plan:status")
                .map(|section| (section.retire, section.text.as_str())),
            Some((true, "Plan mode is inactive."))
        );
        let updates = retired.system_updates(false).unwrap();
        let text = updates
            .iter()
            .map(|update| dsh_llm::extract_text_content(&update.message.content, "\n", true))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            text.contains("Plan mode is no longer available. Its instructions no longer apply.")
        );
        assert!(text.contains("Plan mode is inactive."));
    }

    #[tokio::test]
    async fn wave6c_context_references_time_titles_stats_and_session_control() {
        use dsh_agent::{
            Agent, AgentFactory, AgentPlugin, AgentRegistry, AgentStatus, InboxTarget,
            ModelSelection,
        };
        use dsh_commands::CommandsPlugin;
        use dsh_llm::assistant_stream::AssistantStreamRecord;
        use dsh_llm::{create_assistant_message, create_tool_result_message, StreamChunk, TokenUsage};
        use dsh_session::{AgentCancelCause, TurnEndReason};
        use dsh_session_projection::{SessionProjectionPlugin, SessionProjectionRegistry};

        struct StubAgent {
            id: SessionId,
            sess: Arc<dsh_session::Session>,
            inbox: parking_lot::Mutex<Vec<dsh_llm::UserMessage>>,
        }
        impl Agent for StubAgent {
            fn id(&self) -> &SessionId {
                &self.id
            }
            fn session(&self) -> &Arc<dsh_session::Session> {
                &self.sess
            }
            fn status(&self) -> AgentStatus {
                AgentStatus::Idle
            }
            fn send(&self, message: dsh_llm::UserMessage, _target: InboxTarget, _wakeup: bool) {
                self.inbox.lock().push(message);
            }
            fn cancel_with_options(&self, _cause: AgentCancelCause, _abort: bool) {}
            fn when_idle(&self) -> BoxFuture<'_, Option<TurnEndReason>> {
                Box::pin(async { Some(TurnEndReason::Completed) })
            }
        }
        struct StubFactory(Arc<StubAgent>);
        impl AgentFactory for StubFactory {
            fn create<'a>(
                &'a self,
                _session: Arc<dsh_session::Session>,
                _selection: ModelSelection,
            ) -> BoxFuture<'a, anyhow::Result<Arc<dyn Agent>>> {
                let a: Arc<dyn Agent> = Arc::clone(&self.0) as Arc<dyn Agent>;
                Box::pin(async move { Ok(a) })
            }
        }

        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("src")).unwrap();
        std::fs::create_dir_all(dir.path().join("node_modules/pkg")).unwrap();
        std::fs::write(dir.path().join("src/main.rs"), "fn main() {}").unwrap();
        std::fs::write(dir.path().join("node_modules/pkg/index.js"), "").unwrap();

        let ctx = Context::root();
        SessionPlugin.apply(&ctx, Value::Null).await.unwrap();
        SessionProjectionPlugin.apply(&ctx, Value::Null).await.unwrap();
        AgentPlugin.apply(&ctx, Value::Null).await.unwrap();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        CommandsPlugin.apply(&ctx, Value::Null).await.unwrap();
        SystemPromptPlugin.apply(&ctx, Value::Null).await.unwrap();
        init_working_dir_for_test(&ctx, dir.path());

        TimeContextPlugin
            .apply(&ctx, json!({ "timeZone": "UTC", "refreshIntervalMs": 0 }))
            .await
            .unwrap();
        FileReferenceLocalPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        SessionReferencePlugin.apply(&ctx, Value::Null).await.unwrap();
        TmuxContextPlugin
            .apply(&ctx, json!({ "tmuxPane": "%1" }))
            .await
            .unwrap();
        SessionTitlePlugin.apply(&ctx, Value::Null).await.unwrap();
        SessionStatsPlugin.apply(&ctx, Value::Null).await.unwrap();
        SessionTurnOutlinePlugin.apply(&ctx, Value::Null).await.unwrap();
        ToolSessionControlPlugin.apply(&ctx, Value::Null).await.unwrap();

        // File discovery ignores node_modules and scores src/main.rs.
        let fr = ctx.get::<FileReferenceService>().unwrap();
        let hits = fr.list(dir.path(), "main.rs");
        assert_eq!(hits[0].path, "src/main.rs");
        assert!(!hits.iter().any(|h| h.path.contains("node_modules")));

        // Canonical session URI & mention roundtrip.
        let mention = format_session_reference_mention("sess/a+b", Some("Auth]Bug"));
        let parsed = parse_session_reference_text(&format!("Compare with {mention}")).unwrap();
        assert_eq!(parsed.references[0].session_id, "sess/a+b");
        assert_eq!(parsed.references[0].label, "Auth]Bug");

        // Projections: title fallback, stats, turn outline.
        let store = ctx.get::<SessionStore>().unwrap();
        let projs = ctx.get::<SessionProjectionRegistry>().unwrap();
        let s1 = store
            .create(SessionId::new("c-main"), SessionHeaderMeta::default())
            .unwrap();
        let s2 = store
            .create(SessionId::new("c-peer"), SessionHeaderMeta::default())
            .unwrap();
        let s_sub = store
            .create(
                SessionId::new("c-sub"),
                SessionHeaderMeta {
                    origin: Some("subagent".into()),
                    ..Default::default()
                },
            )
            .unwrap();

        s1.append(SessionEventData::TurnStart { turn: 1 }, None, None)
            .unwrap();
        s1.append(
            SessionEventData::StepStart { turn: 1, step: 1 },
            None,
            None,
        )
        .unwrap();
        s1.append(
            SessionEventData::UserMessage(create_user_message(
                vec![ContentBlock::Text {
                    text: "\u{001B}[31mRefactor\u{001B}[0m authentication pipeline quickly".into(),
                }],
                MessageSource::User,
            )),
            Some(dsh_session::SurfaceOp::append()),
            None,
        )
        .unwrap();
        s1.append(
            SessionEventData::AssistantMessage {
                turn: 1,
                step: 1,
                message: create_assistant_message(
                    vec![ContentBlock::Text {
                        text: "Done refactoring".into(),
                    }],
                    "deepseek-official",
                    "deepseek-flash",
                    None,
                ),
                stream: vec![AssistantStreamRecord::Chunk {
                    time: dsh_util::now_millis(),
                    chunk: StreamChunk::TextDelta {
                        index: 0,
                        text: "Done".into(),
                    },
                }],
                usage: Some(TokenUsage {
                    input_tokens: 10,
                    output_tokens: 42,
                    total_tokens: None,
                    cache_read_tokens: None,
                    cache_write_tokens: None,
                    reasoning_tokens: None,
                }),
                interrupted: None,
            },
            Some(dsh_session::SurfaceOp::append()),
            None,
        )
        .unwrap();
        s1.append(
            SessionEventData::ToolCall {
                turn: 1,
                step: 1,
                call_id: ToolCallId::new("tc1"),
                name: "read".into(),
                arguments: "{}".into(),
            },
            None,
            None,
        )
        .unwrap();
        s1.append(
            SessionEventData::ToolResult {
                turn: 1,
                step: 1,
                message: create_tool_result_message(
                    ToolCallId::new("tc1"),
                    vec![ContentBlock::Text { text: "ok".into() }],
                    false,
                ),
                error: None,
                meta: None,
            },
            Some(dsh_session::SurfaceOp::append()),
            None,
        )
        .unwrap();
        s1.append(SessionEventData::StepEnd { turn: 1, step: 1 }, None, None)
            .unwrap();
        s1.append(
            SessionEventData::TurnEnd {
                turn: 1,
                reason: TurnEndReason::Completed,
            },
            None,
            None,
        )
        .unwrap();

        assert_eq!(
            projs.view_of(&s1, "title").expect("title view validation"),
            Some(json!("Refactor authentication pipeline quickly"))
        );
        let stats: SessionStatsProjection =
            serde_json::from_value(
                projs
                    .view_of(&s1, "sessionStats")
                    .expect("session stats view validation")
                    .expect("session stats view registered"),
            )
            .unwrap();
        assert_eq!(stats.turns, 1);
        assert_eq!(stats.steps, 1);
        assert_eq!(stats.decode_tokens, 42);
        let outline: Vec<TurnOutlineEntry> =
            serde_json::from_value(
                projs
                    .view_of(&s1, "turnOutline")
                    .expect("turn outline view validation")
                    .expect("turn outline view registered"),
            )
            .unwrap();
        assert_eq!(outline.len(), 1);
        assert_eq!(outline[0].response, "Done refactoring");

        // Inter-session control tool: blocks self & subagent, delivers to peer.
        let tools = ctx.get::<ToolsService>().unwrap();
        let peer_agent = Arc::new(StubAgent {
            id: SessionId::new("c-peer"),
            sess: Arc::clone(&s2),
            inbox: parking_lot::Mutex::new(Vec::new()),
        });
        let agents = ctx.get::<AgentRegistry>().unwrap();
        agents.set_factory(Arc::new(StubFactory(Arc::clone(&peer_agent))));
        agents
            .create(
                s2,
                ModelSelection {
                    provider: "p".into(),
                    model: "m".into(),
                    reasoning_effort: None,
                },
            )
            .await
            .unwrap();
        let _keep_sub = s_sub;

        let ok_res = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("c_ok"),
                name: "session_send_message".into(),
                raw_arguments: "{}".into(),
                arguments: json!({ "session_id": "c-peer", "message": "please check logs" }),
                session_id: SessionId::new("c-main"),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(!ok_res.is_error);
        assert_eq!(peer_agent.inbox.lock().len(), 1);

        let self_res = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("c_self"),
                name: "session_send_message".into(),
                raw_arguments: "{}".into(),
                arguments: json!({ "session_id": "c-main", "message": "hi" }),
                session_id: SessionId::new("c-main"),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(self_res.is_error);
        let sub_res = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("c_sub"),
                name: "session_send_message".into(),
                raw_arguments: "{}".into(),
                arguments: json!({ "session_id": "c-sub", "message": "hi" }),
                session_id: SessionId::new("c-main"),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(sub_res.is_error);
    }

    fn init_working_dir_for_test(ctx: &Context, root: &Path) {
        WorkingDirectoryService::new(ctx, Some(root.to_path_buf()));
    }
}
