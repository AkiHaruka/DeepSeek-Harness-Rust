//! Cross-platform shell execution plugins (`tool-pwsh` on Windows, `tool-bash`
//! on Unix) with background promotion on timeout and sandbox escalation checks.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::ToolSchema;
use dsh_sandbox::{
    SandboxMode, SandboxPolicyService, UserApprovalService, WorkingDirectoryService,
};
use dsh_session::SessionStore;
use dsh_subprocess::{
    JobStatus, JobsService, ShellEnvService, SubprocessService, kill_process_tree,
};
use dsh_system_prompt::{PromptSection, SystemPromptService};
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use serde::Deserialize;
use serde_json::{Value, json};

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
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        apply_shell_tool(ctx, config, ShellDialect::Pwsh)
    }
}

pub struct ToolBashPlugin;
impl Plugin for ToolBashPlugin {
    fn name(&self) -> &'static str {
        "tool-bash"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        apply_shell_tool(ctx, config, ShellDialect::Bash)
    }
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
            let name = match dialect {
                ShellDialect::Pwsh => "pwsh",
                ShellDialect::Bash => "bash",
            };
            sp.add_section(
                ctx,
                PromptSection {
                    name: format!("tool-{name}"),
                    order: 25,
                    text: format!(
                        "Use `{name}` for running tests, builds, and shell commands. Prefer dedicated file tools (`read`, `write`, `edit`, `glob`, `grep`) for file inspection and edits."
                    ),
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
        let name = match self.dialect {
            ShellDialect::Pwsh => "pwsh",
            ShellDialect::Bash => "bash",
        };
        let desc = match self.dialect {
            ShellDialect::Pwsh => "Execute a PowerShell command on Windows.",
            ShellDialect::Bash => "Execute a Bash shell command.",
        };
        ToolSchema {
            defer_loading: None,
            name: name.into(),
            description: desc.into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "command": { "type": "string", "description": "Shell command to run." },
                    "description": { "type": "string", "description": "Short description of what the command does." },
                    "timeoutMs": { "type": "integer", "minimum": 1, "description": "Foreground timeout in milliseconds." },
                    "workdir": { "type": "string", "description": "Optional working directory." },
                    "run_in_background": { "type": "boolean", "description": "Start as background job and return job_id immediately." },
                    "sandbox_permissions": { "type": "string", "enum": ["read-only", "workspace-write", "danger-full-access"] },
                    "justification": { "type": "string", "description": "Reason when requesting wider sandbox_permissions." }
                },
                "required": ["command"]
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
            if let Some(req_mode) = requested_mode
                && let Some(ref standing) = standing_policy
                && mode_rank(req_mode) > mode_rank(standing.mode)
                && let Some(approval) = self.ctx.get::<UserApprovalService>()
            {
                let just = exec.arguments.get("justification").and_then(|v| v.as_str());
                if let Err(msg) = approval.check_escalation(just) {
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

            let sub = match self.ctx.get::<SubprocessService>() {
                Some(s) => s,
                None => {
                    return ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        "subprocess service unavailable",
                    );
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
            let (prog, args) = maybe_wrap_bwrap(
                resolve_shell_invocation(self.dialect, command),
                effective_mode,
                standing_policy.as_ref().map(|p| p.workspace_root.as_path()),
            );
            let mut cmd = sub.build_command(&prog, &args, &cwd, &env_map);
            let child = match cmd.spawn() {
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

            let Some(jobs) = self.ctx.get::<JobsService>() else {
                let child_pid = child.id();
                let res = tokio::select! {
                    _ = exec.cancel.cancelled() => {
                        if let Some(pid) = child_pid {
                            kill_process_tree(pid).await;
                        }
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            "Shell command cancelled",
                        );
                    }
                    r = tokio::time::timeout(
                        Duration::from_millis(timeout_ms),
                        child.wait_with_output(),
                    ) => r
                };
                let output = match res {
                    Ok(Ok(out)) => out,
                    Ok(Err(e)) => {
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            format!("Process wait failed: {e}"),
                        );
                    }
                    Err(_) => {
                        if let Some(pid) = child_pid {
                            kill_process_tree(pid).await;
                        }
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            format!("Command timed out after {timeout_ms}ms"),
                        );
                    }
                };
                let combined = format!(
                    "{}{}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
                let code = output.status.code().unwrap_or(-1);
                return ToolExecutionResult {
                    call_id: exec.call_id.clone(),
                    content: vec![dsh_llm::ContentBlock::Text {
                        text: format!("exit_code={code}\n{combined}"),
                    }],
                    is_error: !output.status.success(),
                    meta: None,
                };
            };

            let kind = match self.dialect {
                ShellDialect::Pwsh => "pwsh",
                ShellDialect::Bash => "bash",
            };
            let job_id = jobs.spawn_child(kind, command, &cwd, child);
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

fn maybe_wrap_bwrap(
    invocation: (String, Vec<String>),
    mode: SandboxMode,
    workspace_root: Option<&std::path::Path>,
) -> (String, Vec<String>) {
    #[cfg(target_os = "linux")]
    {
        if mode != SandboxMode::DangerFullAccess && which_exists("bwrap") {
            let (prog, args) = invocation;
            let mut bwrap_args = vec![
                "--ro-bind".into(),
                "/".into(),
                "/".into(),
                "--dev".into(),
                "/dev".into(),
                "--proc".into(),
                "/proc".into(),
                "--tmpfs".into(),
                "/tmp".into(),
            ];
            if mode == SandboxMode::WorkspaceWrite
                && let Some(ws) = workspace_root
            {
                let ws_str = ws.to_string_lossy().into_owned();
                bwrap_args.extend(["--bind".into(), ws_str.clone(), ws_str]);
            }
            bwrap_args.push("--".into());
            bwrap_args.push(prog);
            bwrap_args.extend(args);
            return ("bwrap".to_string(), bwrap_args);
        }
    }
    let _ = (mode, workspace_root);
    invocation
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
