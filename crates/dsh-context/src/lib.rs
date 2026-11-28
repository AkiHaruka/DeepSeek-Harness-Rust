//! Workspace instruction loader (`agent-instructions`) and task list tool (`tool-todo`).

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use dsh_agent::{PreStepDecision, PreStepInput};
use dsh_cordis::{BoxFuture, Context, EventOptions, Plugin};
use dsh_llm::{ContentBlock, MessageSource, ToolSchema, create_user_message};
use dsh_sandbox::WorkingDirectoryService;
use dsh_session::SessionStore;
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
    loaded_files: HashSet<PathBuf>,
    pending_nested: Vec<(PathBuf, String)>,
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
                EventOptions::default(),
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
                    if res.is_error
                        || !matches!(exec.name.as_str(), "read" | "write" | "edit")
                    {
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
                    let Some(dir) = path.parent() else { return };
                    let candidate = dir.join("AGENTS.md");
                    if !candidate.is_file() {
                        return;
                    }
                    let mut map = st_res.lock();
                    let entry = map.entry(exec.session_id.clone()).or_default();
                    if entry.loaded_files.contains(&candidate) {
                        return;
                    }
                    if let Ok(content) = std::fs::read_to_string(&candidate)
                        && !content.trim().is_empty()
                    {
                        entry.loaded_files.insert(candidate.clone());
                        entry.pending_nested.push((candidate, content));
                    }
                },
            );

            ctx.fiber().add_disposer(d1);
            ctx.fiber().add_disposer(d2);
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
        // Skip baseline injection if resumed session already contains baseline instructions.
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
        if !already_in_history {
            let cwd = resolve_session_cwd(ctx, &input.session_id);
            for path in discover_instruction_files(&cwd) {
                if entry.loaded_files.insert(path.clone())
                    && let Ok(text) = std::fs::read_to_string(&path)
                    && !text.trim().is_empty()
                {
                    sections.push((path, text));
                }
            }
        }
    }

    if !entry.pending_nested.is_empty() {
        sections.append(&mut entry.pending_nested);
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

// ── 2. ToolTodoPlugin ───────────────────────────────────────────────────────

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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TodoItem {
    pub id: String,
    pub content: String,
    pub status: TodoStatus,
}

pub struct ToolTodoPlugin;

impl Plugin for ToolTodoPlugin {
    fn name(&self) -> &'static str {
        "tool-todo"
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
            let d = tools.register(Arc::new(TodoWriteTool { cfg, store }));
            ctx.fiber().add_disposer(d);
            Ok(())
        })
    }
}

struct TodoWriteTool {
    cfg: ToolTodoConfig,
    store: Arc<Mutex<HashMap<SessionId, Vec<TodoItem>>>>,
}

impl ToolDefinition for TodoWriteTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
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
                            "required": ["id", "content", "status"]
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
            let items: Vec<TodoItem> = match serde_json::from_value(raw.clone()) {
                Ok(v) => v,
                Err(e) => {
                    return ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        format!("Invalid `todos` payload: {e}"),
                    );
                }
            };
            if !self.cfg.allow_parallel_in_progress {
                let in_prog = items
                    .iter()
                    .filter(|t| t.status == TodoStatus::InProgress)
                    .count();
                if in_prog > 1 {
                    return ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        "Only one task may be `in_progress` at a time",
                    );
                }
            }
            self.store
                .lock()
                .insert(exec.session_id.clone(), items.clone());

            let rendered = items
                .iter()
                .map(|t| format!("- [{:?}] ({}) {}", t.status, t.id, t.content))
                .collect::<Vec<_>>()
                .join("\n");
            ToolExecutionResult::ok_text(
                exec.call_id.clone(),
                format!("Updated {} todo item(s):\n{}", items.len(), rendered),
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_agent::ModelSelection;
    use dsh_tools::ToolsPlugin;
    use dsh_util::ToolCallId;
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn instructions_discovery_and_todo_write_work() {
        let dir = std::env::temp_dir().join(format!("dsh_ctx_test_{}", uuid::Uuid::new_v4()));
        let sub = dir.join("sub");
        std::fs::create_dir_all(&sub).unwrap();
        std::fs::write(dir.join(".git"), "").unwrap();
        std::fs::write(dir.join("AGENTS.md"), "Always write tests.").unwrap();

        let found = discover_instruction_files(&sub);
        assert_eq!(found, vec![dir.join("AGENTS.md")]);

        let ctx = Context::root();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        ToolTodoPlugin.apply(&ctx, Value::Null).await.unwrap();
        AgentInstructionsPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        init_working_dir_for_test(&ctx, &sub);

        let decision = ctx
            .waterfall::<PreStepInput, PreStepDecision, _>(
                "agent/pre-step",
                PreStepInput {
                    session_id: SessionId::new("s1"),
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
                assert_eq!(messages.len(), 1);
                assert!(format!("{:?}", messages[0]).contains("Always write tests."));
            }
            PreStepDecision::Reject => panic!("unexpected reject"),
        }

        let tools = ctx.get::<ToolsService>().unwrap();
        let res = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("c1"),
                name: "todo_write".into(),
                raw_arguments: "{}".into(),
                arguments: json!({
                    "todos": [{ "id": "1", "content": "Run cargo test", "status": "in_progress" }]
                }),
                session_id: SessionId::new("s1"),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(!res.is_error);
        assert!(format!("{:?}", res.content).contains("Run cargo test"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    fn init_working_dir_for_test(ctx: &Context, root: &Path) {
        WorkingDirectoryService::new(ctx, Some(root.to_path_buf()));
    }
}
