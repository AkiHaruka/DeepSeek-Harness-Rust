//! `dsh` CLI entrypoint (Phase 1.5: single-threaded `.env` load, headless profile,
//! `--dump-config`, `--json`, `--session-id`, `--patch`).

use std::io::Read;
use std::path::PathBuf;
use std::sync::Arc;

use dsh_agent::{AgentDefaultModelPlugin, AgentPlugin};
use dsh_agent_loop::{AgentLoopPlugin, LlmRetryPlugin};
use dsh_boot::{compose_profile_entries, resolve_entries_for_dump, PluginRegistry};
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_headless::HeadlessRunnerPlugin;
use dsh_llm::LlmRuntime;
use dsh_llm_deepseek::DeepSeekApiKeyPlugin;
use dsh_session::SessionPlugin;
use dsh_session_persistence_jsonl::JsonlPersistencePlugin;
use dsh_system_prompt::SystemPromptPlugin;
use dsh_tools::ToolsPlugin;
use dsh_util::resolve_dsh_home;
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
    - id: tools
      name: '@deepseek-ai/dsh-tools'
    - id: system-prompt
      name: '@deepseek-ai/dsh-system-prompt'
      config:
        personaPrefix: ''
    - id: agent-loop
      name: '@deepseek-ai/dsh-agent-loop'
    - id: llm-deepseek
      name: '@deepseek-ai/dsh-llm-deepseek-api-key'
"#;

const HEADLESS_PATCH_YAML: &str = r#"
- id: system-prompt
  config:
    personaPrefix: 'You are a coding agent powered by the {{model}} model.'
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
               --profile <name>      Select profile (default: headless)\n\
               --model <id>          Override default model (e.g. deepseek-flash, deepseek-chat)\n\
               --session-id <id>     Resume an existing persisted session\n\
               --json                Emit newline-delimited JSON events to stdout\n\
               --patch <file>        Apply an extra cordis.patch.yml overlay\n\
               --dump-config         Print composed plugin entries and exit\n\
               -h, --help            Show this help"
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
    registry.register(Arc::new(ToolsPlugin));
    registry.register(Arc::new(SystemPromptPlugin));
    registry.register(Arc::new(AgentLoopPlugin));
    registry.register(Arc::new(DeepSeekApiKeyPlugin));
    registry.register(Arc::new(HeadlessRunnerPlugin));

    registry.mount_entries(&ctx, &entries).await?;
    ctx.dispose();
    Ok(())
}
