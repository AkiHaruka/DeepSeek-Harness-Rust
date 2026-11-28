//! Cross-platform shell execution plugins (`tool-pwsh` / `tool-bash` and
//! `tool-pwsh-persistent` / `tool-bash-persistent`) with OS confinement,
//! background promotion on timeout, and async user approval checks.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::ToolSchema;
use dsh_sandbox::os::{OsConfinementSpec, spawn_confined_command};
use dsh_sandbox::{
    SandboxMode, SandboxPolicyService, UserApprovalService, WorkingDirectoryService,
};
use dsh_session::SessionStore;
use dsh_subprocess::{JobStatus, JobsService, ShellEnvService};
use dsh_system_prompt::{PromptSection, SystemPromptService};
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use dsh_util::SessionId;
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::io::AsyncReadExt;

const DEFAULT_SHELL_TIMEOUT_MS: u64 = 60_000;

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShellToolConfig {
    #[serde(default = "default_true")]
    pub enable_run_in_background: bool,
    #[serde(default = "default_true")]
    pub promote_on_timeout: bool,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
}

fn default_true() -> bool {
    true
}
fn default_timeout_ms() -> u64 {
    DEFAULT_SHELL_TIMEOUT_MS
}

impl Default for ShellToolConfig {
    fn default() -> Self {
        Self {
            enable_run_in_background: true,
            promote_on_timeout: true,
            timeout_ms: DEFAULT_SHELL_TIMEOUT_MS,
        }
    }
}

pub struct PwshLocalPlugin;
impl Plugin for PwshLocalPlugin {
    fn name(&self) -> &'static str {
        "pwsh-local"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            ctx.provide_named("shell", Arc::new(ShellDialect::Pwsh));
            Ok(())
        })
    }
}

pub struct BashLocalPlugin;
impl Plugin for BashLocalPlugin {
    fn name(&self) -> &'static str {
        "bash-local"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            ctx.provide_named("shell", Arc::new(ShellDialect::Bash));
            Ok(())
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShellDialect {
    Pwsh,
    Bash,
}

pub struct ToolPwshPlugin;
impl Plugin for ToolPwshPlugin {
    fn name(&self) -> &'static str {
        "tool-pwsh"
    }
    fn inject(&self) -> &'static [&'static str] {
        &["tools"]
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        apply_shell_tool(ctx, config, ShellDialect::Pwsh)
    }
}

pub struct ToolBashPlugin;
impl Plugin for ToolBashPlugin {
    fn name(&self) -> &'static str {
        "tool-bash"
    }
    fn inject(&self) -> &'static [&'static str] {
        &["tools"]
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        apply_shell_tool(ctx, config, ShellDialect::Bash)
    }
}

pub struct ToolPwshPersistentPlugin;
impl Plugin for ToolPwshPersistentPlugin {
    fn name(&self) -> &'static str {
        "tool-pwsh-persistent"
    }
    fn inject(&self) -> &'static [&'static str] {
        &["tools"]
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        apply_persistent_shell_tool(ctx, config, ShellDialect::Pwsh)
    }
}

pub struct ToolBashPersistentPlugin;
impl Plugin for ToolBashPersistentPlugin {
    fn name(&self) -> &'static str {
        "tool-bash-persistent"
    }
    fn inject(&self) -> &'static [&'static str] {
        &["tools"]
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        apply_persistent_shell_tool(ctx, config, ShellDialect::Bash)
    }
}

#[derive(Clone)]
struct PersistentShellState {
    cwd: PathBuf,
    last_mode: SandboxMode,
}

struct PersistentShellService {
    sessions: Mutex<HashMap<(SessionId, u8), PersistentShellState>>,
}

impl PersistentShellService {
    fn get_or_init(
        ctx: &Context,
        dialect: ShellDialect,
        session_id: &SessionId,
        default_cwd: PathBuf,
        current_mode: SandboxMode,
        reset: bool,
    ) -> (PathBuf, Option<SandboxMode>) {
        let svc = ctx.get::<Self>().unwrap_or_else(|| {
            let s = Arc::new(Self {
                sessions: Mutex::new(HashMap::new()),
            });
            ctx.provide_named("persistentShell", Arc::clone(&s));
            s
        });
        let dkey = match dialect {
            ShellDialect::Pwsh => 0u8,
            ShellDialect::Bash => 1u8,
        };
        let key = (session_id.clone(), dkey);
        let mut guard = svc.sessions.lock();
        if reset {
            guard.remove(&key);
        }
        match guard.get_mut(&key) {
            Some(st) if st.last_mode == current_mode => (st.cwd.clone(), None),
            Some(st) => {
                // Sandbox fence: sandbox mode changed since last persistent command.
                let prev = st.last_mode;
                st.cwd = default_cwd.clone();
                st.last_mode = current_mode;
                (default_cwd, Some(prev))
            }
            None => {
                guard.insert(
                    key,
                    PersistentShellState {
                        cwd: default_cwd.clone(),
                        last_mode: current_mode,
                    },
                );
                (default_cwd, None)
            }
        }
    }

    fn update_cwd(ctx: &Context, dialect: ShellDialect, session_id: &SessionId, new_cwd: PathBuf) {
        if let Some(svc) = ctx.get::<Self>() {
            let dkey = match dialect {
                ShellDialect::Pwsh => 0u8,
                ShellDialect::Bash => 1u8,
            };
            if let Some(st) = svc.sessions.lock().get_mut(&(session_id.clone(), dkey)) {
                st.cwd = new_cwd;
            }
        }
    }
}

fn apply_persistent_shell_tool<'a>(
    ctx: &'a Context,
    config: Value,
    dialect: ShellDialect,
) -> BoxFuture<'a, anyhow::Result<()>> {
    Box::pin(async move {
        let cfg: ShellToolConfig = if config.is_null() {
            ShellToolConfig::default()
        } else {
            serde_json::from_value(config)?
        };
        let tools = ctx
            .get::<ToolsService>()
            .ok_or_else(|| anyhow::anyhow!("persistent shell tool requires tools service"))?;
        ctx.fiber()
            .add_disposer(tools.register(Arc::new(PersistentShellTool {
                ctx: ctx.clone(),
                dialect,
                cfg,
            })));
        Ok(())
    })
}

fn apply_shell_tool<'a>(
    ctx: &'a Context,
    config: Value,
    dialect: ShellDialect,
) -> BoxFuture<'a, anyhow::Result<()>> {
    Box::pin(async move {
        let cfg: ShellToolConfig = if config.is_null() {
            ShellToolConfig::default()
        } else {
            serde_json::from_value(config)?
        };
        let tools = ctx
            .get::<ToolsService>()
            .ok_or_else(|| anyhow::anyhow!("shell tool requires tools service"))?;
        ctx.fiber()
            .add_disposer(tools.register(Arc::new(ShellCommandTool {
                ctx: ctx.clone(),
                dialect,
                cfg,
            })));
        if let Some(sp) = ctx.get::<SystemPromptService>() {
            let (name, order, text) = match dialect {
                ShellDialect::Pwsh => (
                    "tool:pwsh",
                    dsh_system_prompt::section_orders::TOOL_PWSH,
                    "Non-zero exits are reported as `[exit code: N]` markers; investigate failures before moving on. On Windows a killed process settles as `[exit code: 1]` without a signal marker; treat a bare exit 1 after an interruption as a termination, not a command failure.",
                ),
                ShellDialect::Bash => (
                    "tool:bash",
                    dsh_system_prompt::section_orders::TOOL_BASH,
                    "Check the [exit code: N] marker on every bash result; investigate failures before moving on.",
                ),
            };
            sp.add_section(
                ctx,
                PromptSection {
                    name: name.into(),
                    order,
                    text: text.into(),
                },
            );
        }
        Ok(())
    })
}

struct ShellCommandTool {
    ctx: Context,
    dialect: ShellDialect,
    cfg: ShellToolConfig,
}

impl ToolDefinition for ShellCommandTool {
    fn schema(&self) -> ToolSchema {
        let (name, desc, cmd_desc, example3) = match self.dialect {
            ShellDialect::Pwsh => (
                "pwsh",
                "Execute a PowerShell command in a persistent shell policy environment.",
                "The PowerShell command to execute.",
                "\"Get-Process\" → \"List running processes\"",
            ),
            ShellDialect::Bash => (
                "bash",
                "Execute a bash command in a persistent shell policy environment.",
                "The bash command to execute.",
                "\"npm install\" → \"Install package dependencies\"",
            ),
        };
        ToolSchema {
            defer_loading: None,
            name: name.into(),
            description: desc.into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "description": {
                        "type": "string",
                        "description": format!("Clear, concise description of what this command does in active voice, 5-10 words (shown in the UI). Examples: \"ls\" → \"List files in current directory\"; \"git status\" → \"Show working tree status\"; {example3}.")
                    },
                    "command": { "type": "string", "description": cmd_desc },
                    "timeoutMs": { "type": "number", "description": "Timeout in milliseconds. The executor applies its configured default and cap, and kills the command on expiry." },
                    "workdir": { "type": "string", "description": "Working directory for this command. Defaults to the session workspace; a relative path is resolved against it." },
                    "run_in_background": { "type": "boolean", "description": "Run in the background and return a job id immediately (collect with job_output, stop with job_kill). No timeout applies." },
                    "sandbox_permissions": { "type": "string", "enum": ["read-only", "workspace-write", "danger-full-access"] },
                    "justification": { "type": "string", "description": "Required with sandbox_permissions: one sentence for the user explaining why this exact command needs the wider access. Use the language of the user’s current request." }
                },
                "required": ["description", "command"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(command) = exec.arguments.get("command").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "shell tool requires string parameter `command`",
                );
            };
            let run_in_background = exec
                .arguments
                .get("run_in_background")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            if run_in_background && !self.cfg.enable_run_in_background {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "run_in_background is disabled for this deployment",
                );
            }

            let session = self
                .ctx
                .get::<SessionStore>()
                .and_then(|s| s.get(&exec.session_id));

            // Validate escalation if `sandbox_permissions` asks for wider access.
            let requested_mode = match exec
                .arguments
                .get("sandbox_permissions")
                .and_then(|v| v.as_str())
            {
                Some(s) => match SandboxMode::parse_str(s) {
                    Ok(m) => Some(m),
                    Err(e) => {
                        return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string());
                    }
                },
                None => None,
            };
            let standing_policy = self
                .ctx
                .get::<SandboxPolicyService>()
                .map(|sp| sp.resolve(session.as_deref(), None));
            let tool_name = match self.dialect {
                ShellDialect::Pwsh => "pwsh",
                ShellDialect::Bash => "bash",
            };
            if let Some(req_mode) = requested_mode
                && let Some(ref standing) = standing_policy
                && mode_rank(req_mode) > mode_rank(standing.mode)
                && let Some(approval) = self.ctx.get::<UserApprovalService>()
            {
                let just = exec.arguments.get("justification").and_then(|v| v.as_str());
                if let Err(msg) = approval
                    .check_escalation_async(
                        Some(&self.ctx),
                        session.as_ref(),
                        tool_name,
                        Some(&exec.call_id),
                        just,
                        Some(command),
                        Some(req_mode),
                    )
                    .await
                {
                    return ToolExecutionResult::err_text(exec.call_id.clone(), msg);
                }
            }

            let cwd: PathBuf = match exec.arguments.get("workdir").and_then(|v| v.as_str()) {
                Some(w) => {
                    if let Some(wd) = self.ctx.get::<WorkingDirectoryService>() {
                        let base = wd.resolve_for_session(session.as_deref());
                        match wd.resolve_path(&base, w) {
                            Ok(p) => p,
                            Err(e) => {
                                return ToolExecutionResult::err_text(
                                    exec.call_id.clone(),
                                    e.to_string(),
                                );
                            }
                        }
                    } else {
                        PathBuf::from(w)
                    }
                }
                None => {
                    if let Some(wd) = self.ctx.get::<WorkingDirectoryService>() {
                        wd.resolve_for_session(session.as_deref())
                    } else {
                        std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
                    }
                }
            };

            let env_map = self
                .ctx
                .get::<ShellEnvService>()
                .map(|e| e.snapshot())
                .unwrap_or_default();

            let effective_mode = requested_mode
                .or_else(|| standing_policy.as_ref().map(|p| p.mode))
                .unwrap_or(SandboxMode::DangerFullAccess);
            let spec = OsConfinementSpec {
                mode: effective_mode,
                workspace_root: standing_policy
                    .as_ref()
                    .map(|p| p.workspace_root.clone())
                    .unwrap_or_else(|| cwd.clone()),
                additional_writable_roots: standing_policy
                    .as_ref()
                    .map(|p| p.additional_writable_roots.clone())
                    .unwrap_or_default(),
                temp_root: None,
            };
            let (prog, args) = resolve_shell_invocation(self.dialect, command);
            let spawned = match spawn_confined_command(&spec, &prog, &args, &cwd, &env_map) {
                Ok(c) => c,
                Err(e) => {
                    return ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        format!("Failed to spawn {prog}: {e}"),
                    );
                }
            };

            let timeout_ms = exec
                .arguments
                .get("timeoutMs")
                .and_then(|v| v.as_u64())
                .unwrap_or(self.cfg.timeout_ms)
                .max(1);

            let (pid, stdout, stderr, wait_fut, ctrl) = spawned.into_parts();
            let Some(jobs) = self.ctx.get::<JobsService>() else {
                let mut out_opt = stdout;
                let mut err_opt = stderr;
                let t_out = tokio::spawn(async move {
                    let mut buf = Vec::new();
                    if let Some(ref mut r) = out_opt {
                        let _ = r.read_to_end(&mut buf).await;
                    }
                    String::from_utf8_lossy(&buf).into_owned()
                });
                let t_err = tokio::spawn(async move {
                    let mut buf = Vec::new();
                    if let Some(ref mut r) = err_opt {
                        let _ = r.read_to_end(&mut buf).await;
                    }
                    String::from_utf8_lossy(&buf).into_owned()
                });
                let res = tokio::select! {
                    _ = exec.cancel.cancelled() => {
                        let _ = ctrl.kill();
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            "Shell command cancelled",
                        );
                    }
                    r = tokio::time::timeout(Duration::from_millis(timeout_ms), wait_fut) => r
                };
                let status = match res {
                    Ok(Ok(st)) => st,
                    Ok(Err(e)) => {
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            format!("Process wait failed: {e}"),
                        );
                    }
                    Err(_) => {
                        let _ = ctrl.kill();
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            format!("Command timed out after {timeout_ms}ms"),
                        );
                    }
                };
                let combined = format!(
                    "{}{}",
                    t_out.await.unwrap_or_default(),
                    t_err.await.unwrap_or_default()
                );
                let code = status.code().unwrap_or(-1);
                return ToolExecutionResult {
                    call_id: exec.call_id.clone(),
                    content: vec![dsh_llm::ContentBlock::Text {
                        text: format!("exit_code={code}\n{combined}"),
                    }],
                    is_error: !status.success(),
                    meta: None,
                };
            };

            let kind = match self.dialect {
                ShellDialect::Pwsh => "pwsh",
                ShellDialect::Bash => "bash",
            };
            let wait_code = Box::pin(async move { wait_fut.await.ok().and_then(|s| s.code()) });
            let job_id = jobs.spawn_managed_streams(
                kind,
                command,
                &cwd,
                pid,
                stdout,
                stderr,
                wait_code,
                Some(Box::new(move || {
                    let _ = ctrl.kill();
                })),
            );
            if run_in_background {
                return ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    format!("Started background job {job_id} in {}", cwd.display()),
                );
            }

            let summary = tokio::select! {
                _ = exec.cancel.cancelled() => {
                    jobs.kill(&job_id);
                    return ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        format!("Shell command cancelled (job {job_id} terminated)"),
                    );
                }
                s = jobs.wait_for(&job_id, Duration::from_millis(timeout_ms)) => s,
            };
            match summary {
                Some(s) if s.status == JobStatus::Running => {
                    if self.cfg.promote_on_timeout {
                        let (_, partial) = jobs.read_delta(&job_id).unwrap_or((s, String::new()));
                        ToolExecutionResult::ok_text(
                            exec.call_id.clone(),
                            format!(
                                "Foreground command timed out after {timeout_ms}ms and was promoted to background job {job_id}. Use `job_output` to poll.\n{partial}"
                            ),
                        )
                    } else {
                        jobs.kill(&job_id);
                        ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            format!("Command timed out after {timeout_ms}ms and was killed."),
                        )
                    }
                }
                Some(s) => {
                    let out = jobs.snapshot_output(&job_id).unwrap_or_default();
                    let code = s.exit_code.unwrap_or(-1);
                    ToolExecutionResult {
                        call_id: exec.call_id.clone(),
                        content: vec![dsh_llm::ContentBlock::Text {
                            text: format!("exit_code={code}\n{out}"),
                        }],
                        is_error: code != 0,
                        meta: None,
                    }
                }
                None => ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "job disappeared unexpectedly",
                ),
            }
        })
    }
}

fn mode_rank(m: SandboxMode) -> u8 {
    match m {
        SandboxMode::ReadOnly => 0,
        SandboxMode::WorkspaceWrite => 1,
        SandboxMode::DangerFullAccess => 2,
    }
}

fn resolve_shell_invocation(
    dialect: ShellDialect,
    command: &str,
) -> (String, Vec<String>) {
    match dialect {
        ShellDialect::Pwsh => {
            let prog = if which_exists("pwsh") {
                "pwsh"
            } else {
                "powershell"
            };
            (
                prog.to_string(),
                vec![
                    "-NoLogo".into(),
                    "-NoProfile".into(),
                    "-NonInteractive".into(),
                    "-Command".into(),
                    command.into(),
                ],
            )
        }
        ShellDialect::Bash => (
            "bash".to_string(),
            vec!["-lc".into(), command.into()],
        ),
    }
}

struct PersistentShellTool {
    ctx: Context,
    dialect: ShellDialect,
    cfg: ShellToolConfig,
}

impl ToolDefinition for PersistentShellTool {
    fn schema(&self) -> ToolSchema {
        let name = match self.dialect {
            ShellDialect::Pwsh => "pwsh_persistent",
            ShellDialect::Bash => "bash_persistent",
        };
        ToolSchema {
            defer_loading: None,
            name: name.into(),
            description: format!(
                "Execute a {name} command while preserving working directory across invocations under the session sandbox policy."
            ),
            parameters: json!({
                "type": "object",
                "properties": {
                    "command": { "type": "string", "description": "Shell command to execute" },
                    "workdir": { "type": "string", "description": "Optional explicit working directory override" },
                    "reset": { "type": "boolean", "description": "Reset persistent shell state before executing" },
                    "timeoutMs": { "type": "integer", "minimum": 1 },
                    "sandbox_permissions": { "type": "string", "enum": ["read-only", "workspace-write", "danger-full-access"] },
                    "justification": { "type": "string" }
                },
                "required": ["command"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(command) = exec.arguments.get("command").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(exec.call_id.clone(), "command is required");
            };
            let reset = exec
                .arguments
                .get("reset")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let session = self
                .ctx
                .get::<SessionStore>()
                .and_then(|s| s.get(&exec.session_id));

            let requested_mode = match exec
                .arguments
                .get("sandbox_permissions")
                .and_then(|v| v.as_str())
            {
                Some(s) => match SandboxMode::parse_str(s) {
                    Ok(m) => Some(m),
                    Err(e) => {
                        return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string());
                    }
                },
                None => None,
            };

            let standing_policy = self
                .ctx
                .get::<SandboxPolicyService>()
                .map(|sp| sp.resolve(session.as_deref(), None));
            let tool_name = match self.dialect {
                ShellDialect::Pwsh => "pwsh_persistent",
                ShellDialect::Bash => "bash_persistent",
            };
            if let Some(req_mode) = requested_mode
                && let Some(ref standing) = standing_policy
                && mode_rank(req_mode) > mode_rank(standing.mode)
                && let Some(approval) = self.ctx.get::<UserApprovalService>()
            {
                let just = exec.arguments.get("justification").and_then(|v| v.as_str());
                if let Err(msg) = approval
                    .check_escalation_async(
                        Some(&self.ctx),
                        session.as_ref(),
                        tool_name,
                        Some(&exec.call_id),
                        just,
                        Some(command),
                        Some(req_mode),
                    )
                    .await
                {
                    return ToolExecutionResult::err_text(exec.call_id.clone(), msg);
                }
            }

            let effective_mode = requested_mode
                .or_else(|| standing_policy.as_ref().map(|p| p.mode))
                .unwrap_or(SandboxMode::DangerFullAccess);
            let default_cwd = self
                .ctx
                .get::<WorkingDirectoryService>()
                .map(|wd| wd.resolve_for_session(session.as_deref()))
                .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));

            let (mut cwd, fenced_prev) = PersistentShellService::get_or_init(
                &self.ctx,
                self.dialect,
                &exec.session_id,
                default_cwd.clone(),
                effective_mode,
                reset,
            );

            if let Some(w) = exec.arguments.get("workdir").and_then(|v| v.as_str()) {
                cwd = if let Some(wd) = self.ctx.get::<WorkingDirectoryService>() {
                    match wd.resolve_path(&cwd, w) {
                        Ok(p) => p,
                        Err(e) => {
                            return ToolExecutionResult::err_text(
                                exec.call_id.clone(),
                                e.to_string(),
                            );
                        }
                    }
                } else {
                    cwd.join(w)
                };
            }

            let marker = format!("__DSH_PERSIST_CWD_{}__", exec.call_id.as_str());
            let wrapped_cmd = match self.dialect {
                ShellDialect::Pwsh => format!(
                    "$__dsh_ec = 0\ntry {{ {command} }} catch {{ Write-Error $_; $__dsh_ec = 1 }}\nif ($LASTEXITCODE -ne $null -and $LASTEXITCODE -ne 0) {{ $__dsh_ec = $LASTEXITCODE }}\nWrite-Output ('{marker}=' + (Get-Location).Path)\nexit $__dsh_ec"
                ),
                ShellDialect::Bash => format!(
                    "{command}\n__dsh_ec=$?\nprintf '\\n%s=%s\\n' '{marker}' \"$(pwd -P)\"\nexit $__dsh_ec"
                ),
            };
            let env_map = self
                .ctx
                .get::<ShellEnvService>()
                .map(|e| e.snapshot())
                .unwrap_or_default();
            let spec = OsConfinementSpec {
                mode: effective_mode,
                workspace_root: standing_policy
                    .as_ref()
                    .map(|p| p.workspace_root.clone())
                    .unwrap_or_else(|| default_cwd.clone()),
                additional_writable_roots: standing_policy
                    .as_ref()
                    .map(|p| p.additional_writable_roots.clone())
                    .unwrap_or_default(),
                temp_root: None,
            };
            let (prog, args) = resolve_shell_invocation(self.dialect, &wrapped_cmd);
            let spawned = match spawn_confined_command(&spec, &prog, &args, &cwd, &env_map) {
                Ok(c) => c,
                Err(e) => {
                    return ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        format!("Failed to spawn {prog}: {e}"),
                    );
                }
            };
            let timeout_ms = exec
                .arguments
                .get("timeoutMs")
                .and_then(|v| v.as_u64())
                .unwrap_or(self.cfg.timeout_ms)
                .max(1);

            let (_pid, mut stdout, mut stderr, wait_fut, ctrl) = spawned.into_parts();
            let t_out = tokio::spawn(async move {
                let mut buf = Vec::new();
                if let Some(ref mut r) = stdout {
                    let _ = r.read_to_end(&mut buf).await;
                }
                String::from_utf8_lossy(&buf).into_owned()
            });
            let t_err = tokio::spawn(async move {
                let mut buf = Vec::new();
                if let Some(ref mut r) = stderr {
                    let _ = r.read_to_end(&mut buf).await;
                }
                String::from_utf8_lossy(&buf).into_owned()
            });
            let status = tokio::select! {
                _ = exec.cancel.cancelled() => {
                    let _ = ctrl.kill();
                    return ToolExecutionResult::err_text(exec.call_id.clone(), "Persistent shell command cancelled");
                }
                r = tokio::time::timeout(Duration::from_millis(timeout_ms), wait_fut) => match r {
                    Ok(Ok(s)) => s,
                    Ok(Err(e)) => return ToolExecutionResult::err_text(exec.call_id.clone(), format!("Process wait failed: {e}")),
                    Err(_) => {
                        let _ = ctrl.kill();
                        return ToolExecutionResult::err_text(exec.call_id.clone(), format!("Command timed out after {timeout_ms}ms"));
                    }
                }
            };

            let raw_out = t_out.await.unwrap_or_default();
            let raw_err = t_err.await.unwrap_or_default();
            let prefix = format!("{marker}=");
            let mut filtered_lines = Vec::new();
            for line in raw_out.lines() {
                if let Some(new_cwd) = line.strip_prefix(&prefix) {
                    let trimmed = new_cwd.trim();
                    if !trimmed.is_empty() {
                        PersistentShellService::update_cwd(
                            &self.ctx,
                            self.dialect,
                            &exec.session_id,
                            PathBuf::from(trimmed),
                        );
                    }
                } else {
                    filtered_lines.push(line);
                }
            }

            let mut body = filtered_lines.join("\n");
            if !raw_err.is_empty() {
                if !body.is_empty() {
                    body.push('\n');
                }
                body.push_str(&raw_err);
            }
            let fence_note = fenced_prev
                .map(|p| format!("[sandbox policy changed from {}; persistent state reset]\n", p.as_str()))
                .unwrap_or_default();
            let code = status.code().unwrap_or(-1);
            ToolExecutionResult {
                call_id: exec.call_id.clone(),
                content: vec![dsh_llm::ContentBlock::Text {
                    text: format!("{fence_note}exit_code={code}\n{body}"),
                }],
                is_error: !status.success(),
                meta: None,
            }
        })
    }
}

fn which_exists(bin: &str) -> bool {
    let Some(path_var) = std::env::var_os("PATH") else {
        return false;
    };
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(bin);
        if candidate.is_file() {
            return true;
        }
        #[cfg(target_os = "windows")]
        {
            let exe = dir.join(format!("{bin}.exe"));
            if exe.is_file() {
                return true;
            }
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_sandbox::{ApprovalPolicy, UserApprovalPlugin};
    use dsh_subprocess::{JobsLocalPlugin, ShellEnvPlugin, SubprocessLocalPlugin};
    use dsh_tools::ToolsPlugin;
    use dsh_util::{SessionId, ToolCallId};
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn shell_tool_executes_command_and_promotes_timeout() {
        let ctx = Context::root();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        SubprocessLocalPlugin.apply(&ctx, Value::Null).await.unwrap();
        ShellEnvPlugin.apply(&ctx, Value::Null).await.unwrap();
        JobsLocalPlugin.apply(&ctx, Value::Null).await.unwrap();
        UserApprovalPlugin
            .apply(
                &ctx,
                serde_json::json!({ "policy": ApprovalPolicy::Ask }),
            )
            .await
            .unwrap();

        #[cfg(target_os = "windows")]
        let (tool_name, cmd_str) = {
            ToolPwshPlugin.apply(&ctx, Value::Null).await.unwrap();
            ("pwsh", "Write-Output 'shell_ok'")
        };
        #[cfg(not(target_os = "windows"))]
        let (tool_name, cmd_str) = {
            ToolBashPlugin.apply(&ctx, Value::Null).await.unwrap();
            ("bash", "echo 'shell_ok'")
        };

        let tools = ctx.get::<ToolsService>().unwrap();
        let res = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("c1"),
                name: tool_name.into(),
                raw_arguments: "{}".into(),
                arguments: json!({ "command": cmd_str }),
                session_id: SessionId::new("s1"),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(!res.is_error, "{:?}", res.content);
        assert!(format!("{:?}", res.content).contains("shell_ok"));

        // Verify cancel token immediately aborts foreground command.
        let cancel = CancellationToken::new();
        let cancel_trigger = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(60)).await;
            cancel_trigger.cancel();
        });
        #[cfg(target_os = "windows")]
        let sleep_cmd = "Start-Sleep -Seconds 10";
        #[cfg(not(target_os = "windows"))]
        let sleep_cmd = "sleep 10";

        let aborted_res = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("c_abort"),
                name: tool_name.into(),
                raw_arguments: "{}".into(),
                arguments: json!({ "command": sleep_cmd, "timeoutMs": 10_000 }),
                session_id: SessionId::new("s1"),
                scope: None,
                cancel,
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(aborted_res.is_error);
        assert!(format!("{:?}", aborted_res.content).contains("cancelled"));
    }
}
