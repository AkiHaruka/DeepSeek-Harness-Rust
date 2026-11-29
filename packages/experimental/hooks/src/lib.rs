#![forbid(unsafe_code)]
//! External lifecycle & tool hook protocol (`hooks-claude-code`, `hooks-codex`)
//! reading `hooks.json`, substituting `${CLAUDE_PLUGIN_ROOT}` / `${CLAUDE_PROJECT_DIR}`,
//! enforcing regex matchers & blocking decisions, and appending `"hook/invoked"` / `"hook/result"`.

pub mod protocol;

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use dsh_agent::{PreStepDecision, PreStepInput};
use dsh_cordis::{BoxFuture, Context, EventOptions, Plugin};
use dsh_session::{SessionCreatedEvent, SessionEventData, SessionStore};
use dsh_tools::{PostToolDecision, PreToolDecision, ToolExecution, ToolExecutionResult};
use regex::Regex;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

pub use protocol::{
    DEFAULT_HOOK_TIMEOUT_MS, DEFAULT_STDERR_SUMMARY_MAX_CHARS, HookCommand, HookDecisionKind,
    HookDialect, HookOutput, MatcherGroup, MergedHookOutcome, RunHookOptions, RunHookResult,
    merge_hook_outcomes, parse_hook_output, run_hook, select_hook_groups,
};

const CLAUDE_EVENTS: &[&str] = &[
    "SessionStart",
    "UserPromptSubmit",
    "PreToolUse",
    "PostToolUse",
    "Stop",
    "SubagentStart",
    "SubagentStop",
];

const CODEX_EVENTS: &[&str] = &[
    "SessionStart",
    "UserPromptSubmit",
    "PreToolUse",
    "PostToolUse",
    "Stop",
];

#[derive(Debug, Clone, Default)]
pub struct ParsedHookConfig {
    pub groups_by_event: BTreeMap<String, Vec<MatcherGroup>>,
    pub skipped: Vec<(String, String)>,
}

pub fn substitute_vars(command: &str, plugin_root: Option<&str>, project_dir: Option<&str>) -> String {
    let mut out = command.to_string();
    if let Some(root) = plugin_root {
        out = out.replace("${CLAUDE_PLUGIN_ROOT}", root);
    }
    if let Some(dir) = project_dir {
        out = out.replace("${CLAUDE_PROJECT_DIR}", dir);
    }
    out
}

pub fn parse_hooks_json(
    raw: &Value,
    allowed_events: &[&str],
    plugin_root: Option<&str>,
    project_dir: Option<&str>,
) -> anyhow::Result<ParsedHookConfig> {
    let mut out = ParsedHookConfig::default();
    let Some(root_obj) = raw.as_object() else {
        return Ok(out);
    };
    let hooks_map = root_obj
        .get("hooks")
        .and_then(|v| v.as_object())
        .unwrap_or(root_obj);

    for &event in allowed_events {
        let Some(arr) = hooks_map.get(event).and_then(|v| v.as_array()) else {
            continue;
        };
        let mut groups = Vec::new();
        for g_val in arr {
            let Some(g_obj) = g_val.as_object() else {
                continue;
            };
            let Some(hooks_arr) = g_obj.get("hooks").and_then(|v| v.as_array()) else {
                continue;
            };
            let has_subject = !matches!(event, "UserPromptSubmit" | "Stop");
            let matcher = if has_subject {
                g_obj
                    .get("matcher")
                    .and_then(|v| v.as_str())
                    .map(ToString::to_string)
            } else {
                None
            };
            let mut cmds = Vec::new();
            for h_val in hooks_arr {
                let Some(h_obj) = h_val.as_object() else {
                    continue;
                };
                let kind = h_obj
                    .get("type")
                    .and_then(|v| v.as_str())
                    .unwrap_or("command");
                if kind != "command" {
                    out.skipped.push((event.to_string(), kind.to_string()));
                    continue;
                }
                let Some(raw_cmd) = h_obj.get("command").and_then(|v| v.as_str()) else {
                    continue;
                };
                let command = substitute_vars(raw_cmd, plugin_root, project_dir);
                let timeout_sec = h_obj.get("timeout").and_then(|v| v.as_u64());
                cmds.push(HookCommand {
                    command,
                    timeout_sec,
                });
            }
            if !cmds.is_empty() {
                if let Some(ref m) = matcher
                    && !m.trim().is_empty()
                    && m.trim() != "*"
                {
                    Regex::new(m.trim()).map_err(|e| {
                        anyhow::anyhow!("invalid matcher regex {m:?} on {event}: {e}")
                    })?;
                }
                groups.push(MatcherGroup {
                    matcher,
                    hooks: cmds,
                });
            }
        }
        if !groups.is_empty() {
            out.groups_by_event.insert(event.to_string(), groups);
        }
    }
    Ok(out)
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HooksConfig {
    pub config_path: Option<PathBuf>,
    #[serde(default)]
    pub plugin_root: Option<String>,
    #[serde(default)]
    pub project_dir: Option<String>,
    #[serde(default = "default_timeout_ms")]
    pub default_timeout_ms: u64,
    #[serde(default = "default_stderr_chars")]
    pub stderr_summary_max_chars: usize,
    #[serde(default)]
    pub model: Option<String>,
}

fn default_timeout_ms() -> u64 {
    DEFAULT_HOOK_TIMEOUT_MS
}

fn default_stderr_chars() -> usize {
    DEFAULT_STDERR_SUMMARY_MAX_CHARS
}

impl Default for HooksConfig {
    fn default() -> Self {
        Self {
            config_path: None,
            plugin_root: None,
            project_dir: None,
            default_timeout_ms: DEFAULT_HOOK_TIMEOUT_MS,
            stderr_summary_max_chars: DEFAULT_STDERR_SUMMARY_MAX_CHARS,
            model: None,
        }
    }
}

fn summarize_stderr(stderr: &str, max_chars: usize) -> String {
    if stderr.chars().count() <= max_chars {
        stderr.to_string()
    } else {
        let mut s: String = stderr.chars().take(max_chars).collect();
        s.push_str("...");
        s
    }
}

struct HookBridgeRuntime {
    ctx: Context,
    dialect: HookDialect,
    config: ParsedHookConfig,
    cfg: HooksConfig,
    seq_counter: AtomicU64,
}

impl HookBridgeRuntime {
    fn next_handler_id(&self, point: &str) -> String {
        let n = self.seq_counter.fetch_add(1, Ordering::Relaxed) + 1;
        let prefix = match self.dialect {
            HookDialect::ClaudeCode => "cc",
            HookDialect::Codex => "codex",
        };
        format!("{prefix}:{point}:{n}")
    }

    async fn run_point(
        &self,
        point: &str,
        match_query: &str,
        payload: Value,
        session_id: Option<&dsh_util::SessionId>,
        cancel: &CancellationToken,
    ) -> MergedHookOutcome {
        let groups = select_hook_groups(
            self.config.groups_by_event.get(point),
            match_query,
            self.dialect,
        );
        if groups.is_empty() {
            return MergedHookOutcome::default();
        }

        let mut env = HashMap::new();
        let proj = self
            .cfg
            .project_dir
            .clone()
            .or_else(|| std::env::current_dir().ok().map(|p| p.to_string_lossy().into_owned()));
        if let Some(ref p) = proj
            && self.dialect == HookDialect::ClaudeCode
        {
            env.insert("CLAUDE_PROJECT_DIR".to_string(), p.clone());
        }
        if let Some(ref pr) = self.cfg.plugin_root
            && self.dialect == HookDialect::ClaudeCode
        {
            env.insert("CLAUDE_PLUGIN_ROOT".to_string(), pr.clone());
        }

        let cwd_path = proj.as_ref().map(PathBuf::from);
        let cwd_ref = cwd_path.as_deref().filter(|p| p.is_dir());
        let sess = session_id.and_then(|sid| self.ctx.get::<SessionStore>().and_then(|s| s.get(sid)));
        let dialect_str = match self.dialect {
            HookDialect::ClaudeCode => "claude-code",
            HookDialect::Codex => "codex",
        };
        let trailing_newline = self.dialect == HookDialect::ClaudeCode;

        let mut outputs = Vec::new();
        for g in groups {
            for hook in &g.hooks {
                let handler_id = self.next_handler_id(point);
                if let Some(ref s) = sess {
                    let _ = s.append(
                        SessionEventData::KnownOpaque {
                            event_type: "hook/invoked".to_string(),
                            data: json!({
                                "point": point,
                                "dialect": dialect_str,
                                "handlerId": handler_id,
                                "matcher": g.matcher,
                            }),
                        },
                        None,
                        None,
                    );
                }

                let res = run_hook(
                    hook,
                    RunHookOptions {
                        payload: &payload,
                        env: &env,
                        cwd: cwd_ref,
                        default_timeout_ms: self.cfg.default_timeout_ms,
                        trailing_newline,
                        expected_event_name: Some(point),
                        cancel,
                    },
                )
                .await;

                if let Some(ref s) = sess {
                    let _ = s.append(
                        SessionEventData::KnownOpaque {
                            event_type: "hook/result".to_string(),
                            data: json!({
                                "point": point,
                                "dialect": dialect_str,
                                "handlerId": handler_id,
                                "exitCode": res.output.exit_code,
                                "decision": res.output.decision,
                                "durationMs": res.duration_ms,
                                "stderrSummary": summarize_stderr(&res.output.stderr, self.cfg.stderr_summary_max_chars),
                            }),
                        },
                        None,
                        None,
                    );
                }

                outputs.push(res.output);
            }
        }

        merge_hook_outcomes(&outputs)
    }
}

fn attach_hook_listeners(ctx: &Context, rt: Arc<HookBridgeRuntime>) {
    // 1. PreToolUse (`tools/pre-execute`)
    let r_pre = Arc::clone(&rt);
    ctx.on_waterfall::<ToolExecution, PreToolDecision, _>(
        "tools/pre-execute",
        EventOptions::default(),
        move |exec, next| {
            let rt_i = Arc::clone(&r_pre);
            Box::pin(async move {
                let payload = json!({
                    "hook_event_name": "PreToolUse",
                    "session_id": exec.session_id.as_str(),
                    "tool_name": exec.name,
                    "tool_input": exec.arguments,
                });
                let merged = rt_i
                    .run_point(
                        "PreToolUse",
                        &exec.name,
                        payload,
                        Some(&exec.session_id),
                        &exec.cancel,
                    )
                    .await;
                if merged.is_blocking() {
                    return PreToolDecision::Deny {
                        reason: merged
                            .reason
                            .unwrap_or_else(|| "blocked by PreToolUse hook".to_string()),
                    };
                }
                next(exec).await
            })
        },
    );

    // 2. PostToolUse (`tools/post-execute`)
    let r_post = Arc::clone(&rt);
    ctx.on_waterfall::<(ToolExecution, ToolExecutionResult, dsh_tools::ToolExecutionContext), PostToolDecision, _>(
        "tools/post-execute",
        EventOptions::default(),
        move |(exec, result, call_context), next| {
            let rt_i = Arc::clone(&r_post);
            Box::pin(async move {
                let payload = json!({
                    "hook_event_name": "PostToolUse",
                    "session_id": exec.session_id.as_str(),
                    "tool_name": exec.name,
                    "is_error": result.is_error,
                });
                let _ = rt_i
                    .run_point(
                        "PostToolUse",
                        &exec.name,
                        payload,
                        Some(&exec.session_id),
                        &exec.cancel,
                    )
                    .await;
                next((exec, result, call_context)).await
            })
        },
    );

    // 3. UserPromptSubmit (`agent/pre-step`)
    let r_step = Arc::clone(&rt);
    ctx.on_waterfall::<PreStepInput, PreStepDecision, _>(
        "agent/pre-step",
        EventOptions::default(),
        move |inp, next| {
            let rt_i = Arc::clone(&r_step);
            Box::pin(async move {
                let cancel = CancellationToken::new();
                let payload = json!({
                    "hook_event_name": "UserPromptSubmit",
                    "session_id": inp.session_id.as_str(),
                    "turn": inp.turn,
                    "step": inp.step,
                });
                let merged = rt_i
                    .run_point(
                        "UserPromptSubmit",
                        "",
                        payload,
                        Some(&inp.session_id),
                        &cancel,
                    )
                    .await;
                if merged.is_blocking() {
                    return PreStepDecision::Reject;
                }
                next(inp).await
            })
        },
    );

    // 4. SessionStart (`session/created`)
    let r_sess = Arc::clone(&rt);
    ctx.on_emit::<SessionCreatedEvent, _>("session/created", move |ev| {
        let rt_i = Arc::clone(&r_sess);
        let sid = ev.session.id().clone();
        if let Ok(h) = tokio::runtime::Handle::try_current() {
            h.spawn(async move {
                let payload = json!({
                    "hook_event_name": "SessionStart",
                    "session_id": sid.as_str(),
                });
                let cancel = CancellationToken::new();
                let _ = rt_i
                    .run_point("SessionStart", "startup", payload, Some(&sid), &cancel)
                    .await;
            });
        }
    });
}

fn load_config_and_mount(
    ctx: &Context,
    raw_cfg: Value,
    dialect: HookDialect,
) -> anyhow::Result<()> {
    let cfg: HooksConfig = if raw_cfg.is_null() {
        HooksConfig::default()
    } else {
        serde_json::from_value(raw_cfg).unwrap_or_default()
    };
    let Some(ref path) = cfg.config_path else {
        return Ok(());
    };
    if !path.is_file() {
        tracing::warn!("hooks config {:?} does not exist; skipping", path);
        return Ok(());
    }
    let text = std::fs::read_to_string(path)?;
    let parsed_json: Value = serde_json::from_str(&text)?;
    let allowed = match dialect {
        HookDialect::ClaudeCode => CLAUDE_EVENTS,
        HookDialect::Codex => CODEX_EVENTS,
    };
    let parsed = parse_hooks_json(
        &parsed_json,
        allowed,
        cfg.plugin_root.as_deref(),
        cfg.project_dir.as_deref(),
    )?;
    let rt = Arc::new(HookBridgeRuntime {
        ctx: ctx.clone(),
        dialect,
        config: parsed,
        cfg,
        seq_counter: AtomicU64::new(0),
    });
    attach_hook_listeners(ctx, rt);
    Ok(())
}

pub struct HooksClaudeCodePlugin;

impl Plugin for HooksClaudeCodePlugin {
    fn name(&self) -> &'static str {
        "hooks-claude-code"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move { load_config_and_mount(ctx, config, HookDialect::ClaudeCode) })
    }
}

pub struct HooksCodexPlugin;

impl Plugin for HooksCodexPlugin {
    fn name(&self) -> &'static str {
        "hooks-codex"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move { load_config_and_mount(ctx, config, HookDialect::Codex) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_session::{SessionHeaderMeta, SessionPlugin};
    use dsh_tools::{ToolDefinition, ToolsPlugin, ToolsService};
    use dsh_util::{SessionId, ToolCallId};

    struct DummyShell;
    impl ToolDefinition for DummyShell {
        fn schema(&self) -> dsh_llm::ToolSchema {
            dsh_llm::ToolSchema {
                output: None,
                defer_loading: None,
                name: "shell".into(),
                description: "shell".into(),
                parameters: json!({ "type": "object" }),
            }
        }
        fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
            Box::pin(async move { ToolExecutionResult::ok_text(exec.call_id.clone(), "ran") })
        }
    }

    #[tokio::test]
    async fn claude_code_pre_tool_use_blocks_and_records_audit_events() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("guard.js");
        std::fs::write(
            &script,
            r#"
const fs = require('fs');
const raw = fs.readFileSync(0, 'utf8');
const data = JSON.parse(raw);
if (String(data.tool_input?.command || '').includes('rm -rf')) {
  process.stdout.write(JSON.stringify({
    hookSpecificOutput: {
      hookEventName: 'PreToolUse',
      permissionDecision: 'deny',
      permissionDecisionReason: 'dangerous command blocked by policy'
    }
  }));
}
"#,
        )
        .unwrap();

        let hooks_json = dir.path().join("hooks.json");
        let cmd_str = "node \"${CLAUDE_PLUGIN_ROOT}/guard.js\"".to_string();
        std::fs::write(
            &hooks_json,
            json!({
                "hooks": {
                    "PreToolUse": [{
                        "matcher": "shell",
                        "hooks": [{ "type": "command", "command": cmd_str }]
                    }]
                }
            })
            .to_string(),
        )
        .unwrap();

        let ctx = Context::root();
        SessionPlugin.apply(&ctx, Value::Null).await.unwrap();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        let tools = ctx.get::<ToolsService>().unwrap();
        tools.register(Arc::new(DummyShell));

        HooksClaudeCodePlugin
            .apply(
                &ctx,
                json!({
                    "configPath": hooks_json,
                    "pluginRoot": dir.path().to_string_lossy(),
                }),
            )
            .await
            .unwrap();

        let store = ctx.get::<SessionStore>().unwrap();
        let sess = store
            .create(SessionId::new("hook-s1"), SessionHeaderMeta::default())
            .unwrap();

        let blocked = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("c1"),
                name: "shell".into(),
                raw_arguments: "{}".into(),
                arguments: json!({ "command": "rm -rf /tmp/x" }),
                session_id: SessionId::new("hook-s1"),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(blocked.is_error);
        let msg = dsh_llm::extract_text_content(&blocked.content, "\n", true);
        assert!(msg.contains("dangerous command blocked by policy"));

        let ok_res = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("c2"),
                name: "shell".into(),
                raw_arguments: "{}".into(),
                arguments: json!({ "command": "echo safe" }),
                session_id: SessionId::new("hook-s1"),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(!ok_res.is_error);

        let events = sess.snapshot_events();
        assert_eq!(
            events
                .iter()
                .filter(|e| e.event_type() == "hook/invoked")
                .count(),
            2
        );
        assert_eq!(
            events
                .iter()
                .filter(|e| e.event_type() == "hook/result")
                .count(),
            2
        );
    }
}
