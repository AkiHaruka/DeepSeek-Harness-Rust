//! `dsh` CLI entrypoint (Phase 1.5: single-threaded `.env` load, headless profile,
//! `--dump-config`, `--json`, `--session-id`, `--patch`).

use std::io::Read;
use std::path::PathBuf;
use std::sync::Arc;

use dsh_agent::{AgentDefaultModelPlugin, AgentPlugin};
use dsh_agent_loop::{AgentLoopPlugin, LlmRetryPlugin, SessionCheckpointPolicyPlugin};
use dsh_boot::{compose_profile_entries, resolve_entries_for_dump, PluginRegistry};
use dsh_compaction::{
    CompactionBasicPlugin, RepeatToolReminderPlugin, SpillLocalPlugin, SpillPolicyPlugin,
    TimeoutPolicyPlugin, TokenMeterPlugin, ToolResultPrunerPlugin,
};
use dsh_context::{AgentInstructionsPlugin, PlanModePlugin, ToolTodoPlugin};
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_fs::{FsLocalPlugin, ToolFsPlugin, ToolFsSearchPlugin};
use dsh_headless::HeadlessRunnerPlugin;
use dsh_llm::LlmRuntime;
use dsh_llm_deepseek::DeepSeekApiKeyPlugin;
use dsh_sandbox::{
    FsSandboxPlugin, PermissionPresetsPlugin, SandboxLocalPlugin, SandboxMode,
    SandboxPolicyPlugin, UserApprovalPlugin, WorkingDirectoryPlugin,
};
use dsh_session::SessionPlugin;
use dsh_session_persistence_jsonl::JsonlPersistencePlugin;
use dsh_subagent::{
    SubagentForkInProcessPlugin, SubagentPlugin, SubagentSpawnInProcessPlugin,
    ToolSubagentControlPlugin, ToolSubagentPlugin,
};
use dsh_subprocess::{JobsLocalPlugin, ShellEnvPlugin, SubprocessLocalPlugin, ToolJobsPlugin};
use dsh_system_prompt::SystemPromptPlugin;
use dsh_tool_shell::{BashLocalPlugin, PwshLocalPlugin, ToolBashPlugin, ToolPwshPlugin};
use dsh_tools::ToolsPlugin;
use dsh_util::resolve_dsh_home;
use dsh_web::{ToolWebPlugin, WebFetchHttpPlugin, WebPlugin, WebSearchDeepSeekPlugin};
use serde_json::{json, Map, Value};

const BASE_PATCH_YAML: &str = r#"
- insert:
    - id: llm
      name: '@deepseek-ai/dsh-llm'
    - id: session
      name: '@deepseek-ai/dsh-session'
    - id: agent
      name: '@deepseek-ai/dsh-agent'
    - id: agent-default-model
      name: '@deepseek-ai/dsh-agent-default-model'
      config:
        provider: deepseek-official
        model: deepseek-flash
    - id: llm-retry
      name: '@deepseek-ai/dsh-llm-retry'
    - id: session-persistence-jsonl
      name: '@deepseek-ai/dsh-session-persistence-jsonl'
      config:
        root: !!js dshHomePath('sessions')
    - id: working-directory
      name: '@deepseek-ai/dsh-working-directory'
    - id: subprocess
      name: '@deepseek-ai/dsh-subprocess-local'
    - id: sandbox
      name: '@deepseek-ai/dsh-sandbox-local'
    - id: sandbox-policy
      name: '@deepseek-ai/dsh-sandbox-policy'
      config:
        mode: !!js process.env.DSH_PERMISSION_MODE ?? 'workspace-write'
        workspaceRoot: !!js process.cwd()
    - id: approval
      name: '@deepseek-ai/dsh-user-approval'
      config:
        policy: !!js "(process.env.DSH_PERMISSION_MODE ?? 'workspace-write') === 'danger-full-access' ? 'never' : 'ask'"
    - id: permission
      name: '@deepseek-ai/dsh-permission-presets'
      config:
        presets:
          read-only:
            sandbox: read-only
            approval: ask
          workspace-write:
            sandbox: workspace-write
            approval: ask
          danger-full-access:
            sandbox: danger-full-access
            approval: never
    - id: shell-env
      name: '@deepseek-ai/dsh-shell-env'
    - id: jobs
      name: '@deepseek-ai/dsh-jobs-local'
    - id: tools
      name: '@deepseek-ai/dsh-tools'
    - id: system-prompt
      name: '@deepseek-ai/dsh-system-prompt'
      config:
        personaPrefix: ''
    - id: fs-sandbox
      name: '@deepseek-ai/dsh-fs-sandbox'
    - id: fs-local
      name: '@deepseek-ai/dsh-fs-local'
    - id: tool-fs
      name: '@deepseek-ai/dsh-tool-fs'
      config:
        applyPatch: false
    - id: tool-fs-search
      name: '@deepseek-ai/dsh-tool-fs-search'
      config:
        sampleOverCapGlobResults: false
    - id: bash-local
      name: '@deepseek-ai/dsh-bash-local'
      disabled: !!js process.platform === 'win32'
    - id: pwsh-local
      name: '@deepseek-ai/dsh-pwsh-local'
      disabled: !!js process.platform !== 'win32'
    - id: tool-bash
      name: '@deepseek-ai/dsh-tool-bash'
      disabled: !!js process.platform === 'win32'
    - id: tool-pwsh
      name: '@deepseek-ai/dsh-tool-pwsh'
      disabled: !!js process.platform !== 'win32'
    - id: tool-jobs
      name: '@deepseek-ai/dsh-tool-jobs'
    - id: timeout-policy
      name: '@deepseek-ai/dsh-tool-call-timeout-policy'
    - id: token-meter
      name: '@deepseek-ai/dsh-token-meter'
    - id: spill-local
      name: '@deepseek-ai/dsh-spill-local'
    - id: spill-policy
      name: '@deepseek-ai/dsh-spill-policy'
      config:
        maxInlineTokens: 12500
    - id: tool-result-pruner
      name: '@deepseek-ai/dsh-compaction-tool-result-pruner'
      config:
        thresholdChars: 8192
        headChars: 4096
        tailChars: 1024
    - id: compaction-basic
      name: '@deepseek-ai/dsh-compaction-basic'
    - id: repeat-tool-reminder
      name: '@deepseek-ai/dsh-repeat-tool-reminder'
      config:
        thresholds: [3, 5, 8]
        argumentsPreviewChars: 500
    - id: agent-instructions
      name: '@deepseek-ai/dsh-agent-instructions'
      config:
        maxBytes: 65536
    - id: tool-todo
      name: '@deepseek-ai/dsh-tool-todo'
      config:
        allowParallelInProgress: true
    - id: plan-mode
      name: '@deepseek-ai/dsh-plan-mode'
    - id: session-checkpoint-policy
      name: '@deepseek-ai/dsh-session-checkpoint-policy'
    - id: subagent
      name: '@deepseek-ai/dsh-subagent'
    - id: subagent-spawn-in-process
      name: '@deepseek-ai/dsh-subagent-spawn-in-process'
      config:
        providerName: spawn
    - id: subagent-fork-in-process
      name: '@deepseek-ai/dsh-subagent-fork-in-process'
      config:
        providerName: fork
    - id: tool-subagent-control
      name: '@deepseek-ai/dsh-tool-subagent-control'
    - id: tool-subagent
      name: '@deepseek-ai/dsh-tool-subagent'
      config:
        provider: spawn
        toolName: subagent
    - id: tool-subagent-fork
      name: '@deepseek-ai/dsh-tool-subagent'
      config:
        provider: fork
        toolName: subagent_fork
    - id: web
      name: '@deepseek-ai/dsh-web'
    - id: web-fetch-http
      name: '@deepseek-ai/dsh-web-fetch-http'
    - id: web-search-deepseek
      name: '@deepseek-ai/dsh-web-search-deepseek'
      config:
        apiKeyEnv: DEEPSEEK_API_KEY
    - id: tool-web
      name: '@deepseek-ai/dsh-tool-web'
      config:
        fetch: true
        searchTimeoutMs: 60000
    - id: agent-loop
      name: '@deepseek-ai/dsh-agent-loop'
    - id: llm-deepseek
      name: '@deepseek-ai/dsh-llm-deepseek-api-key'
"#;

const HEADLESS_PATCH_YAML: &str = r#"
- id: system-prompt
  config:
    personaPrefix: 'You are a coding agent powered by the {{model}} model.'
- id: sandbox-policy
  inject: [headlessStartup]
  config:
    mode: !!js process.env.DSH_PERMISSION_MODE ?? 'workspace-write'
    workspaceRoot: !!js process.cwd()
    additionalWritableRoots: !!js ctx.headlessStartup.additionalWritableRoots
- insert:
    - id: headless-runner
      name: '@deepseek-ai/dsh-headless'
      inject: [headlessStartup]
      config:
        task: !!js ctx.headlessStartup.task
        sessionId: !!js ctx.headlessStartup.sessionId
        json: !!js ctx.headlessStartup.json
"#;

struct LlmRuntimePlugin;

impl Plugin for LlmRuntimePlugin {
    fn name(&self) -> &'static str {
        "llm"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        _config: Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            LlmRuntime::new(ctx.clone());
            Ok(())
        })
    }
}

/// Must only be called from `fn main()` before constructing the Tokio runtime,
/// while the process is strictly single-threaded.
unsafe fn load_dotenv_single_threaded() {
    for candidate in [
        std::env::current_dir().ok().map(|d| d.join(".env")),
        Some(resolve_dsh_home(None).join(".env")),
    ]
    .into_iter()
    .flatten()
    {
        if let Ok(content) = std::fs::read_to_string(&candidate) {
            for line in content.lines() {
                let line = line.trim();
                if line.is_empty() || line.starts_with('#') {
                    continue;
                }
                if let Some((k, v)) = line.split_once('=') {
                    let k = k.trim();
                    let v = v.trim().trim_matches('"').trim_matches('\'');
                    if std::env::var_os(k).is_none() {
                        unsafe {
                            std::env::set_var(k, v);
                        }
                    }
                }
            }
        }
    }
}

struct CliArgs {
    profile: String,
    dump_config: bool,
    json: bool,
    session_id: Option<String>,
    model: Option<String>,
    permission_mode: Option<SandboxMode>,
    add_dirs: Vec<String>,
    patch_files: Vec<PathBuf>,
    task: Option<String>,
    help: bool,
}

fn parse_args() -> anyhow::Result<CliArgs> {
    let mut args = std::env::args().skip(1).peekable();
    let mut profile = "headless".to_string();
    let mut dump_config = false;
    let mut json = false;
    let mut session_id = None;
    let mut model = None;
    let mut permission_mode = None;
    let mut add_dirs = Vec::new();
    let mut patch_files = Vec::new();
    let mut positional = Vec::new();
    let mut help = false;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-h" | "--help" => help = true,
            "--dump-config" => dump_config = true,
            "--json" => json = true,
            "--profile" => {
                profile = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--profile requires a value"))?;
            }
            "--session-id" => {
                session_id = Some(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("--session-id requires a value"))?,
                );
            }
            "--model" => {
                model = Some(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("--model requires a value"))?,
                );
            }
            "--permission-mode" => {
                let raw = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--permission-mode requires a value"))?;
                permission_mode = Some(SandboxMode::parse_str(&raw)?);
            }
            "--add-dir" => {
                let raw = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--add-dir requires a path"))?;
                let pb = PathBuf::from(&raw);
                let abs = if pb.is_absolute() {
                    pb
                } else {
                    std::env::current_dir()?.join(pb)
                };
                add_dirs.push(abs.to_string_lossy().into_owned());
            }
            "--patch" => {
                let p = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--patch requires a path"))?;
                patch_files.push(PathBuf::from(p));
            }
            "--" => {
                positional.extend(args);
                break;
            }
            other if !other.starts_with('-') || other == "-" => {
                positional.push(arg);
            }
            unknown => {
                anyhow::bail!("unknown option: {unknown}");
            }
        }
    }

    let task = if positional.is_empty() {
        if !atty_is_tty() && !dump_config && !help {
            let mut buf = String::new();
            std::io::stdin().read_to_string(&mut buf)?;
            let trimmed = buf.trim().to_string();
            (!trimmed.is_empty()).then_some(trimmed)
        } else {
            None
        }
    } else if positional.len() == 1 && positional[0] == "-" {
        let mut buf = String::new();
        std::io::stdin().read_to_string(&mut buf)?;
        Some(buf.trim().to_string())
    } else {
        Some(positional.join(" "))
    };

    Ok(CliArgs {
        profile,
        dump_config,
        json,
        session_id,
        model,
        permission_mode,
        add_dirs,
        patch_files,
        task,
        help,
    })
}

fn atty_is_tty() -> bool {
    use std::io::IsTerminal;
    std::io::stdin().is_terminal()
}

fn main() -> anyhow::Result<()> {
    // Load `.env` strictly before starting the multi-threaded Tokio runtime.
    unsafe {
        load_dotenv_single_threaded();
    }

    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();

    let cli = parse_args()?;
    if cli.help {
        println!(
            "dsh (Rust port of DeepSeek Harness)\n\n\
             Usage: dsh [options] [task...]\n\n\
             Options:\n\
               --profile <name>           Select profile (default: headless)\n\
               --model <id>               Override default model (e.g. deepseek-flash, deepseek-chat)\n\
               --permission-mode <mode>   Sandbox mode: read-only | workspace-write | danger-full-access\n\
               --add-dir <path>           Add extra writable directory (repeatable)\n\
               --session-id <id>          Resume an existing persisted session\n\
               --json                     Emit newline-delimited JSON events to stdout\n\
               --patch <file>             Apply an extra cordis.patch.yml overlay\n\
               --dump-config              Print composed plugin entries and exit\n\
               -h, --help                 Show this help"
        );
        return Ok(());
    }

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    rt.block_on(async_main(cli))
}

async fn async_main(cli: CliArgs) -> anyhow::Result<()> {
    let ctx = Context::root();

    let mut startup = Map::new();
    startup.insert(
        "task".into(),
        cli.task.clone().map(Value::String).unwrap_or(Value::Null),
    );
    startup.insert(
        "sessionId".into(),
        cli.session_id
            .clone()
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    startup.insert("json".into(), Value::Bool(cli.json));
    startup.insert(
        "additionalWritableRoots".into(),
        Value::Array(cli.add_dirs.iter().cloned().map(Value::String).collect()),
    );
    ctx.provide_named("headlessStartup", Arc::new(startup));

    let extra_refs: Vec<&std::path::Path> = cli.patch_files.iter().map(|p| p.as_path()).collect();
    let mut entries = compose_profile_entries(
        &[BASE_PATCH_YAML, HEADLESS_PATCH_YAML],
        &cli.profile,
        &extra_refs,
    )?;

    if let Some(ref model_override) = cli.model {
        for e in &mut entries {
            if e.id.as_deref() == Some("agent-default-model")
                && let Some(obj) = e.config.as_object_mut()
            {
                obj.insert("model".into(), json!(model_override));
            }
        }
    }

    if let Some(perm_mode) = cli.permission_mode {
        for e in &mut entries {
            if e.id.as_deref() == Some("sandbox-policy")
                && let Some(obj) = e.config.as_object_mut()
            {
                obj.insert("mode".into(), json!(perm_mode.as_str()));
            }
            if e.id.as_deref() == Some("approval")
                && let Some(obj) = e.config.as_object_mut()
            {
                let pol = if perm_mode == SandboxMode::DangerFullAccess {
                    "never"
                } else {
                    "ask"
                };
                obj.insert("policy".into(), json!(pol));
            }
        }
    }

    if cli.dump_config {
        let dumped = resolve_entries_for_dump(&entries, &ctx)?;
        println!("{}", serde_json::to_string_pretty(&dumped)?);
        return Ok(());
    }

    if cli.task.is_none() {
        anyhow::bail!(
            "no task provided (pass a prompt argument or pipe via stdin; use --help for usage)"
        );
    }

    let mut registry = PluginRegistry::new();
    registry.register(Arc::new(LlmRuntimePlugin));
    registry.register(Arc::new(SessionPlugin));
    registry.register(Arc::new(AgentPlugin));
    registry.register(Arc::new(AgentDefaultModelPlugin));
    registry.register(Arc::new(LlmRetryPlugin));
    registry.register(Arc::new(JsonlPersistencePlugin));
    registry.register(Arc::new(WorkingDirectoryPlugin));
    registry.register(Arc::new(SubprocessLocalPlugin));
    registry.register(Arc::new(SandboxLocalPlugin));
    registry.register(Arc::new(SandboxPolicyPlugin));
    registry.register(Arc::new(UserApprovalPlugin));
    registry.register(Arc::new(PermissionPresetsPlugin));
    registry.register(Arc::new(ShellEnvPlugin));
    registry.register(Arc::new(JobsLocalPlugin));
    registry.register(Arc::new(ToolsPlugin));
    registry.register(Arc::new(SystemPromptPlugin));
    registry.register(Arc::new(FsSandboxPlugin));
    registry.register(Arc::new(FsLocalPlugin));
    registry.register(Arc::new(ToolFsPlugin));
    registry.register(Arc::new(ToolFsSearchPlugin));
    registry.register(Arc::new(BashLocalPlugin));
    registry.register(Arc::new(PwshLocalPlugin));
    registry.register(Arc::new(ToolBashPlugin));
    registry.register(Arc::new(ToolPwshPlugin));
    registry.register(Arc::new(ToolJobsPlugin));
    registry.register(Arc::new(TimeoutPolicyPlugin));
    registry.register(Arc::new(TokenMeterPlugin));
    registry.register(Arc::new(SpillLocalPlugin));
    registry.register(Arc::new(SpillPolicyPlugin));
    registry.register(Arc::new(ToolResultPrunerPlugin));
    registry.register(Arc::new(CompactionBasicPlugin));
    registry.register(Arc::new(RepeatToolReminderPlugin));
    registry.register(Arc::new(AgentInstructionsPlugin));
    registry.register(Arc::new(ToolTodoPlugin));
    registry.register(Arc::new(PlanModePlugin));
    registry.register(Arc::new(SessionCheckpointPolicyPlugin));
    registry.register(Arc::new(SubagentPlugin));
    registry.register(Arc::new(SubagentSpawnInProcessPlugin));
    registry.register(Arc::new(SubagentForkInProcessPlugin));
    registry.register(Arc::new(ToolSubagentControlPlugin));
    registry.register(Arc::new(ToolSubagentPlugin));
    registry.register(Arc::new(WebPlugin));
    registry.register(Arc::new(WebFetchHttpPlugin));
    registry.register(Arc::new(WebSearchDeepSeekPlugin));
    registry.register(Arc::new(ToolWebPlugin));
    registry.register(Arc::new(AgentLoopPlugin));
    registry.register(Arc::new(DeepSeekApiKeyPlugin));
    registry.register(Arc::new(HeadlessRunnerPlugin));

    registry.mount_entries(&ctx, &entries).await?;
    ctx.dispose();
    Ok(())
}
