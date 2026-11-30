//! Cross-platform shell execution plugins (`tool-pwsh` / `tool-bash` and
//! `tool-pwsh-persistent` / `tool-bash-persistent`) with OS confinement,
//! background promotion on timeout, and async user approval checks.

mod capture;
mod render;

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
use dsh_subprocess::capture::CaptureConfig;
use dsh_subprocess::{JobStatus, JobsService, ShellEnvService};
use dsh_system_prompt::{PromptSection, SystemPromptService};
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use dsh_util::SessionId;
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::io::AsyncReadExt;

use render::{ShellRunResult, render_job_read, render_promoted, render_result};

const DEFAULT_SHELL_TIMEOUT_MS: u64 = 120_000;
const DEFAULT_MAX_SHELL_TIMEOUT_MS: u64 = 600_000;
const DEFAULT_MAX_OUTPUT_BYTES: usize = 64_000;
const DEFAULT_MAX_SPILL_BYTES: usize = 64 * 1024 * 1024;
const DEFAULT_GRACE_MS: u64 = 3_000;

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShellToolConfig {
    #[serde(default = "default_true")]
    pub enable_run_in_background: bool,
    #[serde(default = "default_true")]
    pub promote_on_timeout: bool,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default = "default_max_timeout_ms")]
    pub max_timeout_ms: u64,
    #[serde(default = "default_max_output_bytes")]
    pub max_output_bytes: usize,
    #[serde(default = "default_max_spill_bytes")]
    pub max_spill_bytes: usize,
    #[serde(default = "default_grace_ms")]
    pub grace_ms: u64,
}

fn default_true() -> bool {
    true
}

fn default_timeout_ms() -> u64 {
    DEFAULT_SHELL_TIMEOUT_MS
}

fn default_max_timeout_ms() -> u64 {
    DEFAULT_MAX_SHELL_TIMEOUT_MS
}

fn default_max_output_bytes() -> usize {
    DEFAULT_MAX_OUTPUT_BYTES
}

fn default_max_spill_bytes() -> usize {
    DEFAULT_MAX_SPILL_BYTES
}

fn default_grace_ms() -> u64 {
    DEFAULT_GRACE_MS
}

impl ShellToolConfig {
    fn validate(&self) -> anyhow::Result<()> {
        if self.timeout_ms == 0
            || self.max_timeout_ms == 0
            || self.max_output_bytes == 0
            || self.max_spill_bytes == 0
            || self.grace_ms == 0
        {
            anyhow::bail!("shell tool budgets must be positive integers");
        }
        if self.max_spill_bytes < self.max_output_bytes {
            anyhow::bail!("shell tool maxSpillBytes must be at least maxOutputBytes");
        }
        Ok(())
    }

    fn resolve_timeout(&self, value: Option<&serde_json::Value>) -> anyhow::Result<u64> {
        let Some(value) = value else {
            return Ok(self.timeout_ms.min(self.max_timeout_ms).max(1));
        };
        let Some(timeout) = value.as_f64() else {
            anyhow::bail!("invalid timeoutMs: expected a positive finite number");
        };
        if !timeout.is_finite() || timeout <= 0.0 {
            anyhow::bail!("invalid timeoutMs: expected a positive finite number");
        }
        Ok((timeout.min(self.max_timeout_ms as f64) as u64).max(1))
    }

    fn capture_config(&self) -> CaptureConfig {
        CaptureConfig {
            max_bytes: self.max_output_bytes,
            max_spill_bytes: self.max_spill_bytes,
            spill_dir: None,
        }
    }
}

impl Default for ShellToolConfig {
    fn default() -> Self {
        Self {
            enable_run_in_background: true,
            promote_on_timeout: true,
            timeout_ms: DEFAULT_SHELL_TIMEOUT_MS,
            max_timeout_ms: DEFAULT_MAX_SHELL_TIMEOUT_MS,
            max_output_bytes: DEFAULT_MAX_OUTPUT_BYTES,
            max_spill_bytes: DEFAULT_MAX_SPILL_BYTES,
            grace_ms: DEFAULT_GRACE_MS,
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
        cfg.validate()?;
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
        cfg.validate()?;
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

fn bash_description() -> String {
    "Execute a bash command (`bash -c`) and return its stdout/stderr. Each call runs in a fresh shell; pass `workdir` instead of using `cd`. Managed `$DSH_*` variables expose current harness environment facts. Long output is truncated to its tail; the full output is saved to a file whose path is reported when available. Provide `description` before `command` in the arguments. Before any delete or move, verify that the resolved absolute target path is the intended one; never run it against a computed path you have not checked. An unset variable expands to an empty string, so guard variables in such paths with `${VAR:?}`. Commands may run under a file sandbox; a blocked file operation is reported as `[sandbox: file access denied under <mode> mode]`, a policy denial: do not retry another way.".to_string()
}

fn pwsh_description(windows_sandbox: bool) -> String {
    let mut text = "Execute a PowerShell command (`pwsh -Command`) and return its stdout/stderr. Each call runs in a fresh pwsh process; pass `workdir` instead of using `cd`. Paths use native Windows form (`C:\\...`); read environment variables with `$env:NAME`. Managed `$env:DSH_*` variables expose current harness environment facts. Long output is truncated to its tail; the full output is saved to a file whose path is reported when available. On Windows a force-killed command settles as `[exit code: 1]` without a signal marker — treat it as an interruption, not a command failure. Provide `description` before `command` in the arguments. Before any delete or move, verify that the resolved absolute target path is the intended one; never run it against a computed path you have not checked. Do not assign to automatic variables such as `$HOME`; variable names are case-insensitive, so `$home` is the same read-only variable. Commands may run under a file sandbox; a blocked file operation is reported as `[sandbox: file access denied under <mode> mode]`, a policy denial: do not retry another way.".to_string();
    if windows_sandbox {
        text.push_str(" Under the Windows sandbox, read-only pwsh runs in PowerShell ConstrainedLanguage mode, while workspace-write stays in FullLanguage unless host policy says otherwise. In read-only, prefer cmdlets and core types (`[string]`, `[datetime]`, `[regex]`, `[guid]`); .NET static calls (`[System.IO.*]::`, `[math]::`), `Add-Type`, COM objects, and reflection fail with \"only core types\" errors. `-f` formatting, property access, and core cmdlets work. In both confined modes, programs cannot open named pipes, so a command that captures another program's output through piped stdio (Node.js `child_process.spawn`/`exec` with the default `stdio: 'pipe'`) fails with EPERM, while `stdio: 'inherit'` and `stdio: 'ignore'` spawns work and PowerShell's own pipelines are unaffected. That EPERM is the documented boundary: do not retry the command another way — escalate the exact command once or restructure it to avoid capturing output.");
    }
    text
}

struct ShellCommandTool {
    ctx: Context,
    dialect: ShellDialect,
    cfg: ShellToolConfig,
}

impl ToolDefinition for ShellCommandTool {
    fn schema(&self) -> ToolSchema {
        let background =
            self.cfg.enable_run_in_background && self.ctx.get::<JobsService>().is_some();
        let promote = background && self.cfg.promote_on_timeout;
        let escalation = self.ctx.get::<SandboxPolicyService>().is_some();
        let (name, desc, cmd_desc, example3) = match self.dialect {
            ShellDialect::Pwsh => (
                "pwsh",
                pwsh_description(cfg!(target_os = "windows") && escalation),
                "The PowerShell command to execute.",
                "\"Get-Process\" → \"List running processes\"",
            ),
            ShellDialect::Bash => (
                "bash",
                bash_description(),
                "The bash command to execute.",
                "\"npm install\" → \"Install package dependencies\"",
            ),
        };
        let timeout_desc = if promote {
            "Timeout in milliseconds. The executor applies its configured default and cap; on expiry the command moves to the background as a job instead of being killed."
        } else {
            "Timeout in milliseconds. The executor applies its configured default and cap, and kills the command on expiry."
        };
        let mut properties = serde_json::Map::new();
        properties.insert(
            "description".into(),
            json!({
                "type": "string",
                "description": format!("Clear, concise description of what this command does in active voice, 5-10 words (shown in the UI). Examples: \"ls\" → \"List files in current directory\"; \"git status\" → \"Show working tree status\"; {example3}.")
            }),
        );
        properties.insert(
            "command".into(),
            json!({ "type": "string", "description": cmd_desc }),
        );
        properties.insert(
            "timeoutMs".into(),
            json!({ "type": "number", "description": timeout_desc }),
        );
        properties.insert("workdir".into(), json!({ "type": "string", "description": "Working directory for this command. Defaults to the session workspace; a relative path is resolved against it." }));
        if background {
            properties.insert(
                "run_in_background".into(),
                json!({ "type": "boolean", "description": "Run in the background and return a job id immediately (collect with job_output, stop with job_kill). No timeout applies." }),
            );
        }
        if escalation {
            properties.insert(
                "sandbox_permissions".into(),
                json!({ "type": "string", "enum": ["read-only", "workspace-write", "danger-full-access"], "description": "Wider sandbox mode for this command; requires justification and approval." }),
            );
            properties.insert(
                "justification".into(),
                json!({ "type": "string", "description": "Required with sandbox_permissions: one sentence for the user explaining why this exact command needs the wider access. Use the language of the user’s current request." }),
            );
        }
        ToolSchema {
            output: None,
            defer_loading: None,
            name: name.into(),
            description: desc,
            parameters: json!({
                "type": "object",
                "properties": properties,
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
            let Some(description) = exec.arguments.get("description").and_then(|v| v.as_str())
            else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "invalid description: expected a non-empty string",
                );
            };
            if description.trim().is_empty() {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "invalid description: expected a non-empty string",
                );
            }
            let timeout_ms = match self.cfg.resolve_timeout(exec.arguments.get("timeoutMs")) {
                Ok(timeout) => timeout,
                Err(error) => {
                    return ToolExecutionResult::err_text(exec.call_id.clone(), error.to_string());
                }
            };
            let run_in_background = exec
                .arguments
                .get("run_in_background")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let background_available =
                self.cfg.enable_run_in_background && self.ctx.get::<JobsService>().is_some();
            if run_in_background && !self.cfg.enable_run_in_background {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "run_in_background is disabled for this deployment (enableRunInBackground: false)",
                );
            }
            if run_in_background && !background_available {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "background jobs unavailable: load @deepseek-ai/dsh-jobs and @deepseek-ai/dsh-tool-jobs",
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

            let standing_mode = standing_policy
                .as_ref()
                .map(|p| p.mode)
                .unwrap_or(SandboxMode::DangerFullAccess);
            let effective_mode = match requested_mode {
                Some(req) if mode_rank(req) > mode_rank(standing_mode) => req,
                _ => standing_mode,
            };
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

            let (pid, stdout, stderr, mut wait_fut, ctrl) = spawned.into_parts();
            let capture = capture::ShellCapture::new(self.cfg.capture_config());

            if let Some(jobs) = self.ctx.get::<JobsService>() {
                let kind = match self.dialect {
                    ShellDialect::Pwsh => "pwsh",
                    ShellDialect::Bash => "bash",
                };
                let signal_state: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
                let signal_for_wait = Arc::clone(&signal_state);
                let wait_code = Box::pin(async move {
                    wait_fut
                        .await
                        .ok()
                        .and_then(|status| {
                            *signal_for_wait.lock() = exit_status_signal(&status);
                            status.code()
                        })
                });
                let out_reader = stdout.map(|reader| capture.stdout.tee(reader));
                let err_reader = stderr.map(|reader| capture.stderr.tee(reader));
                let job_id = jobs.spawn_managed_streams(
                    kind,
                    command,
                    &cwd,
                    pid,
                    out_reader,
                    err_reader,
                    wait_code,
                    Some(Box::new(move || {
                        let _ = ctrl.kill();
                    })),
                );
                if run_in_background {
                    return ToolExecutionResult::ok_text(
                        exec.call_id.clone(),
                        format!("started background job {job_id}"),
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
                    summary = jobs.wait_for(&job_id, Duration::from_millis(timeout_ms)) => summary,
                };
                let Some(summary) = summary else {
                    return ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        "job disappeared unexpectedly",
                    );
                };
                if summary.status == JobStatus::Running {
                    if self.cfg.promote_on_timeout {
                        let _ = jobs.read_delta(&job_id);
                        let (stdout, stderr) = capture.snapshot();
                        let output = render_job_read(&stdout, &stderr);
                        return ToolExecutionResult::ok_text(
                            exec.call_id.clone(),
                            render_promoted(&job_id, timeout_ms, &output),
                        );
                    }
                    jobs.kill(&job_id);
                    let _ = jobs
                        .wait_for(&job_id, Duration::from_millis(self.cfg.grace_ms))
                        .await;
                    jobs.remove(&job_id);
                    let (stdout, stderr) = capture.snapshot();
                    let result = ShellRunResult {
                        stdout,
                        stderr,
                        exit_code: summary.exit_code,
                        signal: signal_state.lock().clone(),
                        timed_out: true,
                        timeout_ms,
                        stopped: None,
                    };
                    return ToolExecutionResult::ok_text(
                        exec.call_id.clone(),
                        render_result(&result),
                    );
                }

                jobs.remove(&job_id);
                let (stdout, stderr) = capture.snapshot();
                let result = ShellRunResult {
                    stdout,
                    stderr,
                    exit_code: summary.exit_code,
                    signal: signal_state.lock().clone(),
                    timed_out: false,
                    timeout_ms,
                    stopped: None,
                };
                return ToolExecutionResult::ok_text(exec.call_id.clone(), render_result(&result));
            }

            let out_capture = Arc::clone(&capture.stdout);
            let err_capture = Arc::clone(&capture.stderr);
            let mut t_out =
                tokio::spawn(
                    async move { out_capture.pump(stdout.unwrap_or_else(empty_reader)).await },
                );
            let mut t_err =
                tokio::spawn(
                    async move { err_capture.pump(stderr.unwrap_or_else(empty_reader)).await },
                );
            let waited = tokio::select! {
                _ = exec.cancel.cancelled() => {
                    let _ = ctrl.kill();
                    return ToolExecutionResult::err_text(exec.call_id.clone(), "Shell command cancelled");
                }
                status = tokio::time::timeout(Duration::from_millis(timeout_ms), &mut wait_fut) => status,
            };
            let (status, timed_out) = match waited {
                Ok(Ok(status)) => (Some(status), false),
                Ok(Err(error)) => {
                    return ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        format!("Process wait failed: {error}"),
                    );
                }
                Err(_) => {
                    let _ = ctrl.kill();
                    let status = tokio::time::timeout(
                        Duration::from_millis(self.cfg.grace_ms),
                        &mut wait_fut,
                    )
                    .await
                    .ok()
                    .and_then(|result| result.ok());
                    (status, true)
                }
            };
            let _ =
                tokio::time::timeout(Duration::from_millis(self.cfg.grace_ms), &mut t_out).await;
            let _ =
                tokio::time::timeout(Duration::from_millis(self.cfg.grace_ms), &mut t_err).await;
            let (stdout, stderr) = capture.snapshot();
            let result = ShellRunResult {
                stdout,
                stderr,
                exit_code: status.as_ref().and_then(|status| status.code()),
                signal: status.as_ref().and_then(exit_status_signal),
                timed_out,
                timeout_ms,
                stopped: None,
            };
            ToolExecutionResult::ok_text(exec.call_id.clone(), render_result(&result))
        })
    }
}

fn empty_reader() -> std::pin::Pin<Box<dyn tokio::io::AsyncRead + Send>> {
    Box::pin(tokio::io::empty())
}

fn exit_status_signal(status: &std::process::ExitStatus) -> Option<String> {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        status.signal().map(|signal| match signal {
            1 => "SIGHUP".to_string(),
            2 => "SIGINT".to_string(),
            3 => "SIGQUIT".to_string(),
            6 => "SIGABRT".to_string(),
            9 => "SIGKILL".to_string(),
            11 => "SIGSEGV".to_string(),
            15 => "SIGTERM".to_string(),
            other => format!("SIG{other}"),
        })
    }
    #[cfg(not(unix))]
    {
        let _ = status;
        None
    }
}

fn mode_rank(m: SandboxMode) -> u8 {
    match m {
        SandboxMode::ReadOnly => 0,
        SandboxMode::WorkspaceWrite => 1,
        SandboxMode::DangerFullAccess => 2,
    }
}

fn resolve_shell_invocation(dialect: ShellDialect, command: &str) -> (String, Vec<String>) {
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
        ShellDialect::Bash => ("bash".to_string(), vec!["-c".into(), command.into()]),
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
            output: None,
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

            let standing_mode = standing_policy
                .as_ref()
                .map(|p| p.mode)
                .unwrap_or(SandboxMode::DangerFullAccess);
            let effective_mode = match requested_mode {
                Some(req) if mode_rank(req) > mode_rank(standing_mode) => req,
                _ => standing_mode,
            };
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
            let timeout_ms = match self.cfg.resolve_timeout(exec.arguments.get("timeoutMs")) {
                Ok(timeout) => timeout,
                Err(error) => {
                    return ToolExecutionResult::err_text(exec.call_id.clone(), error.to_string());
                }
            };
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
                .map(|p| {
                    format!(
                        "[sandbox policy changed from {}; persistent state reset]\n",
                        p.as_str()
                    )
                })
                .unwrap_or_default();
            let code = status.code().unwrap_or(-1);
            ToolExecutionResult {
                call_id: exec.call_id.clone(),
                content: vec![dsh_llm::ContentBlock::Text {
                    text: format!("{fence_note}exit_code={code}\n{body}"),
                }],
                is_error: !status.success(),
                meta: None,
                ..ToolExecutionResult::default()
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
    use dsh_subprocess::{JobsLocalPlugin, ShellEnvPlugin, SubprocessLocalPlugin};
    use dsh_tools::ToolsPlugin;
    use dsh_util::{SessionId, ToolCallId};
    use tokio_util::sync::CancellationToken;

    fn result_text(result: &ToolExecutionResult) -> String {
        result
            .content
            .iter()
            .filter_map(|block| match block {
                dsh_llm::ContentBlock::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect()
    }

    fn execution(call_id: &str, tool_name: &str, command: &str, extra: Value) -> ToolExecution {
        let mut arguments = json!({
            "description": "Run shell parity fixture",
            "command": command,
        });
        if let Some(object) = arguments.as_object_mut()
            && let Some(extra) = extra.as_object()
        {
            object.extend(extra.clone());
        }
        ToolExecution {
            call_id: ToolCallId::new(call_id),
            name: tool_name.into(),
            raw_arguments: arguments.to_string(),
            arguments,
            session_id: SessionId::new("s1"),
            scope: None,
            cancel: CancellationToken::new(),
            model_provider: None,
            model_name: None,
        }
    }

    #[test]
    fn shell_config_defaults_and_timeout_cap_match_upstream() {
        let cfg = ShellToolConfig::default();
        assert_eq!(cfg.timeout_ms, 120_000);
        assert_eq!(cfg.max_timeout_ms, 600_000);
        assert_eq!(cfg.max_output_bytes, 64_000);
        assert_eq!(cfg.max_spill_bytes, 64 * 1024 * 1024);
        assert_eq!(cfg.resolve_timeout(None).unwrap(), 120_000);
        assert_eq!(cfg.resolve_timeout(Some(&json!(900_000))).unwrap(), 600_000);
        assert!(cfg.resolve_timeout(Some(&json!(0))).is_err());
    }

    #[test]
    fn bash_invocation_is_non_login() {
        let (program, args) = resolve_shell_invocation(ShellDialect::Bash, "echo ok");
        assert_eq!(program, "bash");
        assert_eq!(args, vec!["-c", "echo ok"]);
    }

    #[tokio::test]
    async fn shell_tool_renders_success_failure_and_promoted_timeout() {
        let ctx = Context::root();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        SubprocessLocalPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        ShellEnvPlugin.apply(&ctx, Value::Null).await.unwrap();
        JobsLocalPlugin.apply(&ctx, Value::Null).await.unwrap();

        #[cfg(target_os = "windows")]
        let (tool_name, ok_cmd, fail_cmd, sleep_cmd) = {
            ToolPwshPlugin.apply(&ctx, Value::Null).await.unwrap();
            (
                "pwsh",
                "Write-Output 'shell_ok'",
                "Write-Output 'bad'; exit 7",
                "Start-Sleep -Seconds 10",
            )
        };
        #[cfg(not(target_os = "windows"))]
        let (tool_name, ok_cmd, fail_cmd, sleep_cmd) = {
            ToolBashPlugin.apply(&ctx, Value::Null).await.unwrap();
            ("bash", "echo 'shell_ok'", "printf bad; exit 7", "sleep 10")
        };

        let tools = ctx.get::<ToolsService>().unwrap();
        let success = tools
            .execute_one(execution("c1", tool_name, ok_cmd, json!({})))
            .await;
        assert!(!success.is_error, "{:?}", success.content);
        #[cfg(target_os = "windows")]
        assert_eq!(result_text(&success), "shell_ok\r\n");
        #[cfg(not(target_os = "windows"))]
        assert_eq!(result_text(&success), "shell_ok\n");

        let failure = tools
            .execute_one(execution("c2", tool_name, fail_cmd, json!({})))
            .await;
        assert!(!failure.is_error, "{:?}", failure.content);
        #[cfg(target_os = "windows")]
        assert_eq!(result_text(&failure), "bad\r\n[exit code: 7]");
        #[cfg(not(target_os = "windows"))]
        assert_eq!(result_text(&failure), "bad\n[exit code: 7]");

        let promoted = tools
            .execute_one(execution(
                "c3",
                tool_name,
                sleep_cmd,
                json!({ "timeoutMs": 20 }),
            ))
            .await;
        assert!(!promoted.is_error, "{:?}", promoted.content);
        let promoted_text = result_text(&promoted);
        assert!(
            promoted_text.contains("[still running after 20ms; moved to background job job_"),
            "{promoted_text}"
        );
        let jobs = ctx.get::<JobsService>().unwrap();
        for job in jobs.list() {
            jobs.kill(&job.id);
        }
    }

    #[tokio::test]
    async fn shell_tool_hides_background_controls_without_jobs_and_still_aborts() {
        let ctx = Context::root();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        SubprocessLocalPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        ShellEnvPlugin.apply(&ctx, Value::Null).await.unwrap();

        #[cfg(target_os = "windows")]
        let (tool_name, sleep_cmd) = {
            ToolPwshPlugin.apply(&ctx, Value::Null).await.unwrap();
            ("pwsh", "Start-Sleep -Seconds 10")
        };
        #[cfg(not(target_os = "windows"))]
        let (tool_name, sleep_cmd) = {
            ToolBashPlugin.apply(&ctx, Value::Null).await.unwrap();
            ("bash", "sleep 10")
        };

        let tools = ctx.get::<ToolsService>().unwrap();
        let schema = tools
            .schemas()
            .into_iter()
            .find(|schema| schema.name == tool_name)
            .unwrap();
        assert!(
            schema.parameters["properties"]
                .get("run_in_background")
                .is_none()
        );
        assert!(
            schema.parameters["properties"]["timeoutMs"]["description"]
                .as_str()
                .unwrap()
                .contains("kills the command on expiry")
        );

        let cancel = CancellationToken::new();
        let trigger = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(60)).await;
            trigger.cancel();
        });
        let mut aborted = execution(
            "c_abort",
            tool_name,
            sleep_cmd,
            json!({ "timeoutMs": 10_000 }),
        );
        aborted.cancel = cancel;
        let result = tools.execute_one(aborted).await;
        assert!(result.is_error);
        assert_eq!(result_text(&result), "Shell command cancelled");
    }
}
