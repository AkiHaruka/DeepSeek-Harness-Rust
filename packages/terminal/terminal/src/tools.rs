//! Six model-facing persistent terminal tools (`tool-terminal`) and read-only
//! user terminal panel tools (`terminal-panel`).

use std::collections::HashMap;
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::ToolSchema;
use dsh_sandbox::{SandboxMode, SandboxPolicyService, WorkingDirectoryService};
use dsh_session::SessionStore;
use dsh_subprocess::JobsService;
use dsh_system_prompt::{PromptSection, SystemPromptService};
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use dsh_util::{SessionId, ToolCallId};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::AsyncRead;

use crate::{TerminalInfo, TerminalSendOutcome, TerminalSessionService};

#[path = "render.rs"]
mod render;

use render::{RenderSession, RenderStatus};

const DEFAULT_SEND_TIMEOUT_MS: u64 = 15_000;
const DEFAULT_MAX_RESULT_BYTES: usize = 256 * 1024;
const SUBAGENT_USER_TERMINALS: &str = "Subagents cannot read the user's terminals, which belong to the main conversation; report what you need to the main agent instead.";

type OwnershipEntry = (SessionId, Option<String>, String);

#[derive(Default)]
struct TerminalOwnership {
    /// terminal_id -> (owning SessionId, optional display name, backend type)
    entries: RwLock<HashMap<String, OwnershipEntry>>,
}

impl TerminalOwnership {
    fn register(&self, id: String, owner: SessionId, name: Option<String>, kind: String) {
        self.entries.write().insert(id, (owner, name, kind));
    }

    fn verify_owner(&self, id: &str, session_id: &SessionId) -> anyhow::Result<()> {
        let guard = self.entries.read();
        match guard.get(id) {
            Some((owner, _, _)) if owner == session_id => Ok(()),
            Some(_) => anyhow::bail!("terminal session {id:?} belongs to another owner session"),
            None => Ok(()),
        }
    }

    fn meta(&self, id: &str) -> (Option<String>, String) {
        self.entries
            .read()
            .get(id)
            .map(|(_, n, k)| (n.clone(), k.clone()))
            .unwrap_or((None, "shell".into()))
    }

    fn remove(&self, id: &str) {
        self.entries.write().remove(id);
    }
}

pub struct ToolTerminalPlugin;

impl Plugin for ToolTerminalPlugin {
    fn name(&self) -> &'static str {
        "tool-terminal"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let tools = ctx
                .get::<ToolsService>()
                .ok_or_else(|| anyhow::anyhow!("tool-terminal requires tools service"))?;
            let terminals = ctx
                .get::<TerminalSessionService>()
                .ok_or_else(|| anyhow::anyhow!("tool-terminal requires terminals service"))?;
            let ownership = Arc::new(TerminalOwnership::default());

            let disposers = vec![
                tools.register(Arc::new(TerminalOpenTool {
                    ctx: ctx.clone(),
                    terminals: Arc::clone(&terminals),
                    ownership: Arc::clone(&ownership),
                })),
                tools.register(Arc::new(TerminalSendTool {
                    ctx: ctx.clone(),
                    terminals: Arc::clone(&terminals),
                    ownership: Arc::clone(&ownership),
                })),
                tools.register(Arc::new(TerminalReadTool {
                    terminals: Arc::clone(&terminals),
                    ownership: Arc::clone(&ownership),
                })),
                tools.register(Arc::new(TerminalSignalTool {
                    terminals: Arc::clone(&terminals),
                    ownership: Arc::clone(&ownership),
                })),
                tools.register(Arc::new(TerminalCloseTool {
                    terminals: Arc::clone(&terminals),
                    ownership: Arc::clone(&ownership),
                })),
                tools.register(Arc::new(TerminalListTool {
                    terminals: Arc::clone(&terminals),
                    ownership,
                })),
            ];
            ctx.effect(move || {
                for d in disposers {
                    d.dispose();
                }
            });

            if let Some(sp) = ctx.get::<SystemPromptService>() {
                sp.add_section(
                    ctx,
                    PromptSection {
                        name: "tool:pty".into(),
                        order: dsh_system_prompt::section_orders::TOOL_PTY,
                        text: "Use a terminal session only when work needs persistent terminal state or interactive stdin; prefer shell/read/write/edit for bounded one-shot operations. Track every terminal session id and close sessions that no longer matter. An inferred_idle or timeout result does not prove the foreground command exited."
                            .into(),
                    },
                );
            }
            Ok(())
        })
    }
}

fn terminal_err_text(call_id: ToolCallId, message: impl Into<String>) -> ToolExecutionResult {
    let message = message.into();
    ToolExecutionResult::err_text(
        call_id,
        render::bound_terminal_text(&message, DEFAULT_MAX_RESULT_BYTES),
    )
}

fn status_for_info(info: &TerminalInfo) -> RenderStatus {
    if info.exited {
        RenderStatus::Exited {
            exit_code: info.exit_code,
            signal: info.signal.clone(),
        }
    } else {
        RenderStatus::Running
    }
}

struct TerminalOpenTool {
    ctx: Context,
    terminals: Arc<TerminalSessionService>,
    ownership: Arc<TerminalOwnership>,
}

impl ToolDefinition for TerminalOpenTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "terminal_open".into(),
            description: "Create a persistent, owner-isolated terminal session for shell or REPL state that survives across tool calls.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "type": { "type": "string", "description": "Terminal backend type, usually \"shell\"" },
                    "name": { "type": "string", "description": "Optional owner-local display name" },
                    "cwd": { "type": "string", "description": "Optional initial working directory" }
                }
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let kind = exec
                .arguments
                .get("type")
                .and_then(|v| v.as_str())
                .unwrap_or("shell");
            if kind != "shell" && kind != "pwsh" && kind != "bash" {
                return terminal_err_text(
                    exec.call_id.clone(),
                    format!("Unknown terminal backend type {kind:?}; expected \"shell\""),
                );
            }
            let session = self
                .ctx
                .get::<SessionStore>()
                .and_then(|s| s.get(&exec.session_id));
            let base_cwd = self
                .ctx
                .get::<WorkingDirectoryService>()
                .map(|wd| wd.resolve_for_session(session.as_deref()))
                .unwrap_or_else(|| self.terminals.default_cwd());
            let resolved_cwd = match exec.arguments.get("cwd").and_then(|v| v.as_str()) {
                Some(raw) => {
                    if let Some(wd) = self.ctx.get::<WorkingDirectoryService>() {
                        match wd.resolve_path(&base_cwd, raw) {
                            Ok(p) => p,
                            Err(e) => {
                                return terminal_err_text(exec.call_id.clone(), e.to_string());
                            }
                        }
                    } else {
                        base_cwd.join(raw)
                    }
                }
                None => base_cwd,
            };

            if let Some(sp) = self.ctx.get::<SandboxPolicyService>() {
                let policy = sp.resolve(session.as_deref(), None);
                if policy.mode == SandboxMode::ReadOnly {
                    return terminal_err_text(
                        exec.call_id.clone(),
                        "terminal_open denied under read-only sandbox mode; escalate permission or use read tools",
                    );
                }
            }

            let name = exec
                .arguments
                .get("name")
                .and_then(|v| v.as_str())
                .map(str::to_string);
            let shell_arg = if kind == "pwsh" || kind == "bash" {
                Some(kind.to_string())
            } else {
                None
            };
            match self.terminals.open(crate::CreateTerminalOptions {
                session_id: Some(exec.session_id.as_str().to_string()),
                cwd: Some(resolved_cwd.to_string_lossy().into_owned()),
                cols: None,
                rows: None,
                shell: shell_arg,
            }) {
                Ok(info) => {
                    #[cfg(target_os = "linux")]
                    if matches!(kind, "shell" | "bash")
                        && let Err(error) = self.terminals.wait_ready(&info.id, 10_000).await
                    {
                        let _ = self.terminals.close(&info.id).await;
                        return terminal_err_text(exec.call_id.clone(), error.to_string());
                    }
                    self.ownership.register(
                        info.id.clone(),
                        exec.session_id.clone(),
                        name.clone(),
                        kind.to_string(),
                    );
                    let session = RenderSession {
                        session_id: info.id.clone(),
                        name: name.clone(),
                        kind: kind.to_string(),
                        pid: info.pid,
                        status: status_for_info(&info),
                    };
                    ToolExecutionResult::ok_text(
                        exec.call_id.clone(),
                        render::render_spawn(&session, "", DEFAULT_MAX_RESULT_BYTES),
                    )
                }
                Err(e) => terminal_err_text(exec.call_id.clone(), e.to_string()),
            }
        })
    }
}

struct TerminalSendTool {
    ctx: Context,
    terminals: Arc<TerminalSessionService>,
    ownership: Arc<TerminalOwnership>,
}

impl ToolDefinition for TerminalSendTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "terminal_send".into(),
            description: "Send UTF-8 text to a persistent terminal session and wait for prompt readiness, idle silence, exit, or timeout.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "sessionId": { "type": "string" },
                    "text": { "type": "string" },
                    "submit": { "type": "boolean" },
                    "run_in_background": { "type": "boolean" },
                    "timeoutMs": { "type": "integer", "minimum": 1 }
                },
                "required": ["sessionId", "text"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(tid) = exec.arguments.get("sessionId").and_then(|v| v.as_str()) else {
                return terminal_err_text(exec.call_id.clone(), "sessionId is required");
            };
            let Some(text) = exec.arguments.get("text").and_then(|v| v.as_str()) else {
                return terminal_err_text(exec.call_id.clone(), "text is required");
            };
            if let Err(e) = self.ownership.verify_owner(tid, &exec.session_id) {
                return terminal_err_text(exec.call_id.clone(), e.to_string());
            }
            let submit = exec
                .arguments
                .get("submit")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            let timeout_ms = exec
                .arguments
                .get("timeoutMs")
                .and_then(|v| v.as_u64())
                .unwrap_or(DEFAULT_SEND_TIMEOUT_MS);
            let run_in_bg = exec
                .arguments
                .get("run_in_background")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);

            if run_in_bg {
                let Some(jobs) = self.ctx.get::<JobsService>() else {
                    return terminal_err_text(
                        exec.call_id.clone(),
                        "background terminal sends require jobs service",
                    );
                };
                let terminals = Arc::clone(&self.terminals);
                let tid_owned = tid.to_string();
                let text_owned = text.to_string();
                let cmd_label = format!("{tid}: {text}");
                let (mut tx, rx) = tokio::io::duplex(4096);
                let wait_fut = Box::pin(async move {
                    let res = terminals
                        .send_and_wait(&tid_owned, &text_owned, submit, timeout_ms)
                        .await;
                    use tokio::io::AsyncWriteExt;
                    match res {
                        Ok(out) => {
                            let rendered = render::render_send_read(
                                &out.viewport,
                                out.viewport.len() > DEFAULT_MAX_RESULT_BYTES,
                                DEFAULT_MAX_RESULT_BYTES,
                            );
                            let _ = tx.write_all(rendered.as_bytes()).await;
                            let _ = tx.shutdown().await;
                            out.exit_code.or(Some(0))
                        }
                        Err(e) => {
                            let rendered = render::bound_terminal_text(
                                &e.to_string(),
                                DEFAULT_MAX_RESULT_BYTES,
                            );
                            let _ = tx.write_all(rendered.as_bytes()).await;
                            let _ = tx.shutdown().await;
                            Some(1)
                        }
                    }
                });
                let reader: std::pin::Pin<Box<dyn AsyncRead + Send>> = Box::pin(rx);
                let job_id = jobs.spawn_managed_streams(
                    "pty-send",
                    cmd_label,
                    &self.terminals.default_cwd(),
                    None,
                    Some(reader),
                    None,
                    wait_fut,
                    None,
                );
                return ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    render::bound_terminal_text(
                        &format!("started background job {job_id}"),
                        DEFAULT_MAX_RESULT_BYTES,
                    ),
                );
            }

            let res: anyhow::Result<TerminalSendOutcome> = tokio::select! {
                _ = exec.cancel.cancelled() => {
                    return terminal_err_text(exec.call_id.clone(), "terminal send aborted");
                }
                r = self.terminals.send_and_wait(tid, text, submit, timeout_ms) => r,
            };
            match res {
                Ok(out) => {
                    let status = if out.exited {
                        RenderStatus::Exited {
                            exit_code: out.exit_code,
                            signal: out.signal,
                        }
                    } else {
                        RenderStatus::Running
                    };
                    ToolExecutionResult::ok_text(
                        exec.call_id.clone(),
                        render::render_send(
                            &out.viewport,
                            &out.wait_reason,
                            &status,
                            out.viewport.len() > DEFAULT_MAX_RESULT_BYTES,
                            DEFAULT_MAX_RESULT_BYTES,
                        ),
                    )
                }
                Err(e) => terminal_err_text(exec.call_id.clone(), e.to_string()),
            }
        })
    }
}

struct TerminalReadTool {
    terminals: Arc<TerminalSessionService>,
    ownership: Arc<TerminalOwnership>,
}

impl ToolDefinition for TerminalReadTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "terminal_read".into(),
            description: "Read a bounded page of retained output from a persistent terminal without sending input.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "sessionId": { "type": "string" },
                    "offset": { "type": "integer", "minimum": 0 },
                    "count": { "type": "integer", "minimum": 1 }
                },
                "required": ["sessionId"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(tid) = exec.arguments.get("sessionId").and_then(|v| v.as_str()) else {
                return terminal_err_text(exec.call_id.clone(), "sessionId is required");
            };
            if let Err(e) = self.ownership.verify_owner(tid, &exec.session_id) {
                return terminal_err_text(exec.call_id.clone(), e.to_string());
            }
            let offset = exec
                .arguments
                .get("offset")
                .and_then(|v| v.as_u64())
                .unwrap_or(0) as usize;
            let count = exec
                .arguments
                .get("count")
                .and_then(|v| v.as_u64())
                .unwrap_or(500) as usize;
            match self.terminals.read_page(tid, offset, count) {
                Ok(page) => ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    render::render_read(
                        &page.text,
                        page.total_lines,
                        page.line_begin,
                        page.line_end,
                        page.truncated,
                        DEFAULT_MAX_RESULT_BYTES,
                    ),
                ),
                Err(e) => terminal_err_text(exec.call_id.clone(), e.to_string()),
            }
        })
    }
}

struct TerminalSignalTool {
    terminals: Arc<TerminalSessionService>,
    ownership: Arc<TerminalOwnership>,
}

impl ToolDefinition for TerminalSignalTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "terminal_signal".into(),
            description: "Send a signal (SIGINT, SIGTERM, SIGTSTP, SIGHUP; shell-targeted SIGKILL is rejected) to a persistent terminal.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "sessionId": { "type": "string" },
                    "signal": { "type": "string", "enum": ["SIGINT", "SIGTERM", "SIGKILL", "SIGTSTP", "SIGHUP"] }
                },
                "required": ["sessionId", "signal"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(tid) = exec.arguments.get("sessionId").and_then(|v| v.as_str()) else {
                return terminal_err_text(exec.call_id.clone(), "sessionId is required");
            };
            let Some(sig) = exec.arguments.get("signal").and_then(|v| v.as_str()) else {
                return terminal_err_text(exec.call_id.clone(), "signal is required");
            };
            if let Err(e) = self.ownership.verify_owner(tid, &exec.session_id) {
                return terminal_err_text(exec.call_id.clone(), e.to_string());
            }
            match self.terminals.send_signal(tid, sig) {
                Ok(val) => ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    render::render_signal(
                        sig,
                        val["targetPgid"].as_i64().unwrap_or_default(),
                        DEFAULT_MAX_RESULT_BYTES,
                    ),
                ),
                Err(e) => terminal_err_text(exec.call_id.clone(), e.to_string()),
            }
        })
    }
}

struct TerminalCloseTool {
    terminals: Arc<TerminalSessionService>,
    ownership: Arc<TerminalOwnership>,
}

impl ToolDefinition for TerminalCloseTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "terminal_close".into(),
            description: "Close a persistent terminal session and terminate its process tree."
                .into(),
            parameters: json!({
                "type": "object",
                "properties": { "sessionId": { "type": "string" } },
                "required": ["sessionId"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(tid) = exec.arguments.get("sessionId").and_then(|v| v.as_str()) else {
                return terminal_err_text(exec.call_id.clone(), "sessionId is required");
            };
            if let Err(e) = self.ownership.verify_owner(tid, &exec.session_id) {
                return terminal_err_text(exec.call_id.clone(), e.to_string());
            }
            self.ownership.remove(tid);
            match self.terminals.close(tid).await {
                Ok(closed) => ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    render::render_close(tid, closed, DEFAULT_MAX_RESULT_BYTES),
                ),
                Err(e) => terminal_err_text(exec.call_id.clone(), e.to_string()),
            }
        })
    }
}

struct TerminalListTool {
    terminals: Arc<TerminalSessionService>,
    ownership: Arc<TerminalOwnership>,
}

impl ToolDefinition for TerminalListTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "terminal_list".into(),
            description: "List persistent terminal sessions owned by the current agent session."
                .into(),
            parameters: json!({ "type": "object", "properties": {} }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let sessions: Vec<RenderSession> = self
                .terminals
                .list(Some(exec.session_id.as_str()))
                .into_iter()
                .map(|info| {
                    let (name, kind) = self.ownership.meta(&info.id);
                    RenderSession {
                        session_id: info.id.clone(),
                        name: name.clone(),
                        kind: kind.clone(),
                        pid: info.pid,
                        status: status_for_info(&info),
                    }
                })
                .collect();
            ToolExecutionResult::ok_text(
                exec.call_id.clone(),
                render::render_list(&sessions, DEFAULT_MAX_RESULT_BYTES),
            )
        })
    }
}

// ── TerminalPanelPlugin (`user_terminal_list` / `user_terminal_read`) ────────

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserTerminalRecord {
    pub id: String,
    pub session_id: SessionId,
    pub title: String,
    pub cwd: String,
    pub running: String,
    pub terminal_id: String,
}

#[derive(Default)]
pub struct UserTerminalRegistry {
    records: RwLock<HashMap<String, UserTerminalRecord>>,
}

impl UserTerminalRegistry {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let reg = Arc::new(Self::default());
        ctx.provide_named("userTerminals", Arc::clone(&reg));
        reg
    }

    pub fn register(&self, record: UserTerminalRecord) {
        self.records.write().insert(record.id.clone(), record);
    }

    pub fn remove(&self, id: &str) {
        self.records.write().remove(id);
    }

    pub fn list_for_session(&self, session_id: &SessionId) -> Vec<UserTerminalRecord> {
        self.records
            .read()
            .values()
            .filter(|r| &r.session_id == session_id)
            .cloned()
            .collect()
    }

    pub fn get_for_session(&self, session_id: &SessionId, id: &str) -> Option<UserTerminalRecord> {
        self.records
            .read()
            .get(id)
            .filter(|r| &r.session_id == session_id)
            .cloned()
    }
}

pub struct TerminalPanelPlugin;

impl Plugin for TerminalPanelPlugin {
    fn name(&self) -> &'static str {
        "terminal-panel"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let tools = ctx
                .get::<ToolsService>()
                .ok_or_else(|| anyhow::anyhow!("terminal-panel requires tools service"))?;
            let terminals = ctx
                .get::<TerminalSessionService>()
                .ok_or_else(|| anyhow::anyhow!("terminal-panel requires terminals service"))?;
            let reg = ctx
                .get::<UserTerminalRegistry>()
                .unwrap_or_else(|| UserTerminalRegistry::new(ctx));

            let disposers = vec![
                tools.register(Arc::new(UserTerminalListTool {
                    ctx: ctx.clone(),
                    registry: Arc::clone(&reg),
                })),
                tools.register(Arc::new(UserTerminalReadTool {
                    ctx: ctx.clone(),
                    terminals,
                    registry: reg,
                })),
            ];
            ctx.effect(move || {
                for d in disposers {
                    d.dispose();
                }
            });
            Ok(())
        })
    }
}

fn ensure_not_subagent(ctx: &Context, session_id: &SessionId) -> Result<(), &'static str> {
    if let Some(store) = ctx.get::<SessionStore>()
        && let Some(session) = store.get(session_id)
        && session.header().origin.as_deref() == Some("subagent")
    {
        return Err(SUBAGENT_USER_TERMINALS);
    }
    Ok(())
}

struct UserTerminalListTool {
    ctx: Context,
    registry: Arc<UserTerminalRegistry>,
}

impl ToolDefinition for UserTerminalListTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "user_terminal_list".into(),
            description:
                "List the terminals the user controls in the side panel beside this conversation."
                    .into(),
            parameters: json!({ "type": "object", "properties": {} }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            if let Err(msg) = ensure_not_subagent(&self.ctx, &exec.session_id) {
                return terminal_err_text(exec.call_id.clone(), msg);
            }
            let items: Vec<Value> = self
                .registry
                .list_for_session(&exec.session_id)
                .into_iter()
                .map(|r| {
                    json!({
                        "id": r.id,
                        "title": r.title,
                        "cwd": r.cwd,
                        "running": r.running
                    })
                })
                .collect();
            ToolExecutionResult::ok_text(
                exec.call_id.clone(),
                serde_json::to_string_pretty(&items).unwrap_or_else(|_| "[]".into()),
            )
        })
    }
}

struct UserTerminalReadTool {
    ctx: Context,
    terminals: Arc<TerminalSessionService>,
    registry: Arc<UserTerminalRegistry>,
}

impl ToolDefinition for UserTerminalReadTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "user_terminal_read".into(),
            description: "Read retained output from a user sidebar terminal by id.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "id": { "type": "string" },
                    "lines": { "type": "integer", "minimum": 1 }
                },
                "required": ["id"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            if let Err(msg) = ensure_not_subagent(&self.ctx, &exec.session_id) {
                return terminal_err_text(exec.call_id.clone(), msg);
            }
            let Some(id) = exec.arguments.get("id").and_then(|v| v.as_str()) else {
                return terminal_err_text(exec.call_id.clone(), "id is required");
            };
            let Some(rec) = self.registry.get_for_session(&exec.session_id, id) else {
                return terminal_err_text(
                    exec.call_id.clone(),
                    format!("Unknown user terminal {id:?}"),
                );
            };
            let count = exec
                .arguments
                .get("lines")
                .and_then(|v| v.as_u64())
                .unwrap_or(500) as usize;
            match self.terminals.read_page(&rec.terminal_id, 0, count) {
                Ok(page) => ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    serde_json::to_string_pretty(&page).unwrap_or_default(),
                ),
                Err(e) => terminal_err_text(exec.call_id.clone(), e.to_string()),
            }
        })
    }
}
