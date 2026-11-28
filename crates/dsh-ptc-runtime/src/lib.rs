//! Dual-rail Programmatic Tool Calling (`run_code`) sandbox runtime:
//! - Rail A: embedded QuickJS-ng (`rquickjs` async VM, memory/interrupt limits, zero external deps)
//! - Rail B: external Node.js worker (`node --experimental-strip-types`, stdio NDJSON bridge)
//!
//! Includes `PtcToolExecutor` & `PtcToolExecutorPlugin` aligned with
//! `@deepseek-ai/dsh-ptc-runtime` and `@deepseek-ai/dsh-tool-executor-ptc`.

pub mod sdk;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::{extract_text_content, ToolSchema};
use dsh_session::{SessionEventData, SessionStore};
use dsh_system_prompt::{PromptSection, SystemPromptService};
use dsh_tools::{
    register_tool_executor, ToolExecutor, ToolExecution, ToolExecutionResult, ToolsService,
};
use dsh_util::{random_uuid, ToolCallId};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

pub use sdk::render_tools_sdk;

pub const RUN_CODE_NAME: &str = "run_code";
pub const DEFAULT_MAX_SUB_CALLS: usize = 128;
pub const DEFAULT_MEMORY_LIMIT_MB: usize = 64;
pub const DEFAULT_TIMEOUT_MS: u64 = 120_000;
pub const MAX_TIMEOUT_MS: u64 = 600_000;

const PTC_ONLY_INSTRUCTION: &str = "`run_code` is the only tool you can call directly — a tool call naming any other tool fails. Call all declared SDK tools via `await tools.<name>(args)` inside `run_code` and output key findings with `inspect(...)`.";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum PtcBackend {
    #[default]
    Auto,
    Quickjs,
    Node,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PtcRuntimeConfig {
    #[serde(default)]
    pub backend: PtcBackend,
    #[serde(default = "default_max_sub_calls")]
    pub max_sub_calls: usize,
    #[serde(default = "default_memory_mb")]
    pub memory_limit_mb: usize,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default)]
    pub direct_tools: Vec<String>,
    pub node_command: Option<String>,
}

fn default_max_sub_calls() -> usize {
    DEFAULT_MAX_SUB_CALLS
}
fn default_memory_mb() -> usize {
    DEFAULT_MEMORY_LIMIT_MB
}
fn default_timeout_ms() -> u64 {
    DEFAULT_TIMEOUT_MS
}

impl Default for PtcRuntimeConfig {
    fn default() -> Self {
        Self {
            backend: PtcBackend::Auto,
            max_sub_calls: DEFAULT_MAX_SUB_CALLS,
            memory_limit_mb: DEFAULT_MEMORY_LIMIT_MB,
            timeout_ms: DEFAULT_TIMEOUT_MS,
            direct_tools: Vec::new(),
            node_command: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PtcRunOutput {
    pub inspected: Vec<String>,
    pub return_value: Option<Value>,
    pub sub_calls: usize,
}

pub type SubToolDispatcher = Arc<
    dyn Fn(String, Value) -> BoxFuture<'static, Result<String, String>> + Send + Sync,
>;

/// Dual-rail PTC code sandbox service (`ctx.ptcRuntime`).
pub struct PtcRuntimeService {
    cfg: PtcRuntimeConfig,
}

impl PtcRuntimeService {
    pub fn new(ctx: &Context, cfg: PtcRuntimeConfig) -> Arc<Self> {
        let svc = Arc::new(Self { cfg });
        ctx.provide_named("ptcRuntime", Arc::clone(&svc));
        svc
    }

    pub fn config(&self) -> &PtcRuntimeConfig {
        &self.cfg
    }

    pub fn resolved_backend(&self) -> PtcBackend {
        match self.cfg.backend {
            PtcBackend::Quickjs => PtcBackend::Quickjs,
            PtcBackend::Node => PtcBackend::Node,
            PtcBackend::Auto => PtcBackend::Quickjs,
        }
    }

    pub async fn execute_program(
        &self,
        code: &str,
        cancel: CancellationToken,
        dispatcher: SubToolDispatcher,
    ) -> Result<PtcRunOutput, String> {
        let timeout = Duration::from_millis(self.cfg.timeout_ms.clamp(100, MAX_TIMEOUT_MS));
        match self.resolved_backend() {
            PtcBackend::Quickjs | PtcBackend::Auto => {
                tokio::time::timeout(
                    timeout,
                    run_quickjs_program(
                        code,
                        self.cfg.memory_limit_mb,
                        cancel,
                        dispatcher,
                    ),
                )
                .await
                .unwrap_or_else(|_| Err(format!("PTC execution timed out after {timeout:?}")))
            }
            PtcBackend::Node => {
                let node_cmd = self
                    .cfg
                    .node_command
                    .as_deref()
                    .unwrap_or("node");
                tokio::time::timeout(
                    timeout,
                    run_node_worker_program(node_cmd, code, cancel, dispatcher),
                )
                .await
                .unwrap_or_else(|_| Err(format!("PTC Node worker timed out after {timeout:?}")))
            }
        }
    }
}

async fn run_quickjs_program(
    code: &str,
    memory_limit_mb: usize,
    cancel: CancellationToken,
    dispatcher: SubToolDispatcher,
) -> Result<PtcRunOutput, String> {
    let (tx, rx) = tokio::sync::oneshot::channel::<Result<PtcRunOutput, String>>();
    let code_owned = code.to_string();
    std::thread::Builder::new()
        .name("dsh-quickjs".to_string())
        .spawn(move || {
            let res = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| format!("quickjs worker runtime failed: {e}"))
                .and_then(|rt| {
                    rt.block_on(run_quickjs_local(
                        &code_owned,
                        memory_limit_mb,
                        cancel,
                        dispatcher,
                    ))
                });
            let _ = tx.send(res);
        })
        .map_err(|e| format!("failed to spawn quickjs thread: {e}"))?;

    rx.await
        .map_err(|_| "quickjs worker thread terminated unexpectedly".to_string())?
}

async fn run_quickjs_local(
    code: &str,
    memory_limit_mb: usize,
    cancel: CancellationToken,
    dispatcher: SubToolDispatcher,
) -> Result<PtcRunOutput, String> {
    use rquickjs::function::{Async, Func};
    use rquickjs::{AsyncContext, AsyncRuntime, Promise, Value as JsValue};

    let rt = AsyncRuntime::new().map_err(|e| format!("quickjs runtime init failed: {e}"))?;
    rt.set_memory_limit(memory_limit_mb.saturating_mul(1024 * 1024))
        .await;
    let cancel_interrupt = cancel.clone();
    rt.set_interrupt_handler(Some(Box::new(move || cancel_interrupt.is_cancelled())))
        .await;

    let js_ctx = AsyncContext::full(&rt)
        .await
        .map_err(|e| format!("quickjs context init failed: {e}"))?;

    let logs: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let calls_count = Arc::new(AtomicUsize::new(0));
    let program = code.to_string();

    let eval_fut = js_ctx.async_with(async |ctx| {
        let globals = ctx.globals();
        let logs_w = Arc::clone(&logs);
        globals
            .set(
                "__dsh_inspect_one",
                Func::from(move |s: String| {
                    logs_w.lock().push(s);
                }),
            )
            .map_err(|e| format!("failed to bind inspect: {e}"))?;

        let disp = Arc::clone(&dispatcher);
        let cnt = Arc::clone(&calls_count);
        globals
            .set(
                "__dsh_call_tool",
                Func::from(Async(move |tool_name: String, args_json: String| {
                    let d = Arc::clone(&disp);
                    let c = Arc::clone(&cnt);
                    async move {
                        c.fetch_add(1, Ordering::Relaxed);
                        let parsed: Value = serde_json::from_str(&args_json)
                            .unwrap_or_else(|_| json!({}));
                        match d(tool_name, parsed).await {
                            Ok(txt) => json!({ "ok": true, "text": txt }).to_string(),
                            Err(err) => json!({ "ok": false, "error": err }).to_string(),
                        }
                    }
                })),
            )
            .map_err(|e| format!("failed to bind __dsh_call_tool: {e}"))?;

        let preamble = r#"
            globalThis.inspect = (...args) => {
                const line = args.map(v => typeof v === 'string' ? v : JSON.stringify(v)).join(' ');
                globalThis.__dsh_inspect_one(line);
            };
            globalThis.console = {
                log: (...a) => globalThis.inspect(...a),
                info: (...a) => globalThis.inspect(...a),
                warn: (...a) => globalThis.inspect(...a),
                error: (...a) => globalThis.inspect(...a),
            };
            globalThis.tools = new Proxy({}, {
                get(_, prop) {
                    const name = String(prop);
                    return async (args) => {
                        const raw = await globalThis.__dsh_call_tool(name, JSON.stringify(args ?? {}));
                        const res = JSON.parse(raw);
                        if (!res.ok) {
                            throw new Error(res.error || ('tool ' + name + ' failed'));
                        }
                        return res.text;
                    };
                }
            });
        "#;
        ctx.eval::<(), _>(preamble)
            .map_err(|e| format!("quickjs preamble failed: {e}"))?;

        let wrapped = format!(
            "(async () => {{\n{program}\n}})().then(v => v === undefined ? null : JSON.stringify(v))"
        );
        let promise: Promise = ctx.eval(wrapped).map_err(|e| {
            if cancel.is_cancelled() {
                "PTC execution cancelled".to_string()
            } else {
                format!("quickjs compile/eval failed: {e}")
            }
        })?;
        let out: JsValue<'_> = promise.into_future::<JsValue<'_>>().await.map_err(|e| {
            if cancel.is_cancelled() {
                "PTC execution cancelled".to_string()
            } else {
                format!("quickjs runtime error: {e}")
            }
        })?;
        let ret_val = out
            .as_string()
            .and_then(|s| s.to_string().ok())
            .and_then(|s| serde_json::from_str::<Value>(&s).ok());
        Ok::<Option<Value>, String>(ret_val)
    });

    let ret = tokio::select! {
        _ = cancel.cancelled() => Err("PTC execution cancelled".to_string()),
        res = eval_fut => match res {
            Ok(inner) => inner,
            Err(err) => Err(format!("quickjs async job error: {err}")),
        },
    };
    let _ = rt.idle().await;

    let ret_val = ret?;
    Ok(PtcRunOutput {
        inspected: logs.lock().clone(),
        return_value: ret_val,
        sub_calls: calls_count.load(Ordering::Relaxed),
    })
}

/// Rail B: external Node >= 20 worker supporting TypeScript erasure + bidirectional stdio NDJSON RPC.
async fn run_node_worker_program(
    node_bin: &str,
    code: &str,
    cancel: CancellationToken,
    dispatcher: SubToolDispatcher,
) -> Result<PtcRunOutput, String> {
    let bootstrap = r#"
import readline from 'node:readline';
const code = process.env.DSH_PTC_CODE ?? '';
const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
const pending = new Map();
let nextId = 1;
const inspected = [];
rl.on('line', (line) => {
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  if (msg.type === 'tool_result' && pending.has(msg.id)) {
    const p = pending.get(msg.id);
    pending.delete(msg.id);
    if (msg.ok) p.resolve(msg.text);
    else p.reject(new Error(msg.error || 'tool failed'));
  }
});
globalThis.inspect = (...args) => {
  inspected.push(args.map(v => typeof v === 'string' ? v : JSON.stringify(v)).join(' '));
};
globalThis.console = { log: inspect, info: inspect, warn: inspect, error: inspect };
globalThis.tools = new Proxy({}, {
  get(_, prop) {
    const name = String(prop);
    return (args) => new Promise((resolve, reject) => {
      const id = nextId++;
      pending.set(id, { resolve, reject });
      process.stdout.write(JSON.stringify({ type: 'tool_call', id, name, args: args ?? {} }) + '\n');
    });
  }
});
(async () => {
  const fn = new Function('return (async () => {\n' + code + '\n})()');
  const val = await fn();
  process.stdout.write(JSON.stringify({ type: 'done', ok: true, inspected, returnValue: val ?? null }) + '\n');
  process.exit(0);
})().catch((err) => {
  process.stdout.write(JSON.stringify({ type: 'done', ok: false, error: err?.message ?? String(err), inspected }) + '\n');
  process.exit(1);
});
"#;

    let mut child = Command::new(node_bin)
        .args(["--input-type=module", "-e", bootstrap])
        .env("DSH_PTC_CODE", code)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| format!("failed to spawn Node PTC worker ({node_bin}): {e}"))?;

    let stdin = Arc::new(tokio::sync::Mutex::new(child.stdin.take().unwrap()));
    let stdout = child.stdout.take().unwrap();
    let mut lines = BufReader::new(stdout).lines();
    let sub_calls = Arc::new(AtomicUsize::new(0));

    loop {
        tokio::select! {
            _ = cancel.cancelled() => {
                let _ = child.kill().await;
                return Err("Node PTC execution cancelled".into());
            }
            next_line = lines.next_line() => {
                let Ok(Some(line)) = next_line else {
                    break;
                };
                let Ok(val) = serde_json::from_str::<Value>(&line) else {
                    continue;
                };
                match val.get("type").and_then(|v| v.as_str()) {
                    Some("tool_call") => {
                        let req_id = val["id"].as_u64().unwrap_or(0);
                        let name = val["name"].as_str().unwrap_or("").to_string();
                        let args = val["args"].clone();
                        let disp = Arc::clone(&dispatcher);
                        let st = Arc::clone(&stdin);
                        let cnt = Arc::clone(&sub_calls);
                        tokio::spawn(async move {
                            cnt.fetch_add(1, Ordering::Relaxed);
                            let reply = match disp(name, args).await {
                                Ok(text) => json!({ "type": "tool_result", "id": req_id, "ok": true, "text": text }),
                                Err(err) => json!({ "type": "tool_result", "id": req_id, "ok": false, "error": err }),
                            };
                            let mut guard = st.lock().await;
                            let _ = guard.write_all(format!("{reply}\n").as_bytes()).await;
                            let _ = guard.flush().await;
                        });
                    }
                    Some("done") => {
                        let _ = child.wait().await;
                        if val["ok"].as_bool() == Some(true) {
                            let inspected: Vec<String> = serde_json::from_value(val["inspected"].clone())
                                .unwrap_or_default();
                            return Ok(PtcRunOutput {
                                inspected,
                                return_value: val.get("returnValue").cloned().filter(|v| !v.is_null()),
                                sub_calls: sub_calls.load(Ordering::Relaxed),
                            });
                        } else {
                            return Err(val["error"].as_str().unwrap_or("Node PTC error").to_string());
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    Err("Node PTC worker exited unexpectedly".into())
}

// ── PtcToolExecutor & run_code transport ────────────────────────────────────

pub struct PtcToolExecutor {
    ctx: Context,
    cfg: PtcRuntimeConfig,
    runtime: Arc<PtcRuntimeService>,
}

impl PtcToolExecutor {
    pub fn new(ctx: Context, cfg: PtcRuntimeConfig, runtime: Arc<PtcRuntimeService>) -> Arc<Self> {
        Arc::new(Self { ctx, cfg, runtime })
    }

    fn run_code_schema() -> ToolSchema {
        ToolSchema {
            defer_loading: None,
            name: RUN_CODE_NAME.into(),
            description: "Execute a JavaScript/TypeScript async program against declared tools via `await tools.<name>(args)`. Use `inspect(...)` to surface text/data results.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "code": { "type": "string", "description": "Async JS/TS program body; `tools` and `inspect` are pre-bound." },
                    "description": { "type": "string", "description": "Short summary of what this program does." }
                },
                "required": ["code", "description"]
            }),
        }
    }

    async fn execute_run_code(
        &self,
        tools_svc: &ToolsService,
        exec: ToolExecution,
    ) -> ToolExecutionResult {
        let Some(code) = exec.arguments.get("code").and_then(|v| v.as_str()) else {
            return ToolExecutionResult::err_text(exec.call_id, "run_code requires `code` string");
        };
        let _desc = exec
            .arguments
            .get("description")
            .and_then(|v| v.as_str())
            .unwrap_or("");

        let sub_count = Arc::new(AtomicUsize::new(0));
        let max_sub = self.cfg.max_sub_calls;
        let ctx_c = self.ctx.clone();
        let parent_exec = exec.clone();
        let tools_owned = ctx_c.get::<ToolsService>();

        let disp: SubToolDispatcher = Arc::new(move |tool_name: String, args: Value| {
            let sub_count = Arc::clone(&sub_count);
            let ctx_i = ctx_c.clone();
            let p_exec = parent_exec.clone();
            let tools_opt = tools_owned.clone();
            Box::pin(async move {
                if tool_name == RUN_CODE_NAME {
                    return Err("nested `run_code` calls are forbidden inside PTC programs".into());
                }
                let seq_idx = sub_count.fetch_add(1, Ordering::SeqCst);
                if seq_idx >= max_sub {
                    return Err(format!(
                        "TOOL_CALL_LIMIT_EXCEEDED: program exceeded maxSubCalls ({max_sub})"
                    ));
                }
                let sub_call_id = ToolCallId::new(format!("ptc_{}", random_uuid()));
                let sess_opt = ctx_i
                    .get::<SessionStore>()
                    .and_then(|st| st.get(&p_exec.session_id));

                if let Some(ref s) = sess_opt {
                    let _ = s.append(
                        SessionEventData::KnownOpaque {
                            event_type: "tool/ptc-dispatch-start".to_string(),
                            data: json!({
                                "parentCallId": p_exec.call_id.as_str(),
                                "callId": sub_call_id.as_str(),
                                "name": tool_name,
                                "arguments": args,
                            }),
                        },
                        None,
                        None,
                    );
                }

                let sub_exec = ToolExecution {
                    call_id: sub_call_id.clone(),
                    name: tool_name.clone(),
                    raw_arguments: serde_json::to_string(&args).unwrap_or_else(|_| "{}".into()),
                    arguments: args,
                    session_id: p_exec.session_id.clone(),
                    scope: p_exec.scope,
                    cancel: p_exec.cancel.clone(),
                    model_provider: p_exec.model_provider.clone(),
                    model_name: p_exec.model_name.clone(),
                };
                let res = match tools_opt {
                    Some(t) => t.execute_one(sub_exec).await,
                    None => {
                        return Err("ToolsService unavailable".into());
                    }
                };
                let txt = extract_text_content(&res.content, "\n", true);

                if let Some(ref s) = sess_opt {
                    let _ = s.append(
                        SessionEventData::KnownOpaque {
                            event_type: "tool/ptc-dispatch".to_string(),
                            data: json!({
                                "parentCallId": p_exec.call_id.as_str(),
                                "callId": sub_call_id.as_str(),
                                "name": tool_name,
                                "isError": res.is_error,
                                "outputChars": txt.len(),
                            }),
                        },
                        None,
                        None,
                    );
                }

                if res.is_error {
                    Err(txt)
                } else {
                    Ok(txt)
                }
            })
        });

        let _ = tools_svc;
        match self
            .runtime
            .execute_program(code, exec.cancel.clone(), disp)
            .await
        {
            Ok(out) => {
                let mut chunks = out.inspected;
                if let Some(ret) = out.return_value {
                    chunks.push(format!("Return: {ret}"));
                }
                let body = if chunks.is_empty() {
                    "(program completed with no inspect() output)".to_string()
                } else {
                    chunks.join("\n")
                };
                ToolExecutionResult::ok_text(exec.call_id, body)
            }
            Err(err) => ToolExecutionResult::err_text(exec.call_id, err),
        }
    }
}

impl ToolExecutor for PtcToolExecutor {
    fn name(&self) -> &str {
        "ptc"
    }

    fn describe(&self, visible_tools: &[ToolSchema]) -> Vec<ToolSchema> {
        let mut out = vec![Self::run_code_schema()];
        for t in visible_tools {
            if self.cfg.direct_tools.iter().any(|d| d == &t.name) {
                out.push(t.clone());
            }
        }
        out
    }

    fn prompt_sections(&self, visible_tools: &[ToolSchema]) -> Vec<(String, i32, String)> {
        let sdk_tools: Vec<ToolSchema> = visible_tools
            .iter()
            .filter(|t| !self.cfg.direct_tools.iter().any(|d| d == &t.name))
            .cloned()
            .collect();
        vec![
            ("tools:ptc-only".into(), 80, PTC_ONLY_INSTRUCTION.into()),
            ("tools:sdk".into(), 85, render_tools_sdk(&sdk_tools)),
        ]
    }

    fn execute_batch<'a>(
        &'a self,
        tools_svc: &'a ToolsService,
        batch: Vec<ToolExecution>,
    ) -> BoxFuture<'a, Vec<ToolExecutionResult>> {
        Box::pin(async move {
            let mut results = Vec::with_capacity(batch.len());
            for exec in batch {
                if exec.name == RUN_CODE_NAME {
                    results.push(self.execute_run_code(tools_svc, exec).await);
                } else if self.cfg.direct_tools.iter().any(|d| d == &exec.name) {
                    results.push(tools_svc.execute_one(exec).await);
                } else {
                    results.push(ToolExecutionResult::err_text(
                        exec.call_id,
                        format!(
                            "only `{RUN_CODE_NAME}` is callable directly — call `{}` from inside a `{RUN_CODE_NAME}` program instead",
                            exec.name
                        ),
                    ));
                }
            }
            results
        })
    }
}

pub struct PtcRuntimePlugin;

impl Plugin for PtcRuntimePlugin {
    fn name(&self) -> &'static str {
        "ptc-runtime"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: PtcRuntimeConfig = if config.is_null() {
                PtcRuntimeConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            PtcRuntimeService::new(ctx, cfg);
            Ok(())
        })
    }
}

pub struct PtcToolExecutorPlugin;

impl Plugin for PtcToolExecutorPlugin {
    fn name(&self) -> &'static str {
        "tool-executor-ptc"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["tools", "ptcRuntime"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let runtime = ctx
                .get::<PtcRuntimeService>()
                .ok_or_else(|| anyhow::anyhow!("ptcRuntime service not available"))?;
            let exec = PtcToolExecutor::new(ctx.clone(), runtime.config().clone(), runtime);

            if let Some(sp) = ctx.get::<SystemPromptService>()
                && let Some(tools_svc) = ctx.get::<ToolsService>()
            {
                let refresh = {
                    let ctx_r = ctx.clone();
                    let sp_r = Arc::clone(&sp);
                    let tools_r = Arc::clone(&tools_svc);
                    let exec_r = Arc::clone(&exec);
                    Arc::new(move || {
                        let visible = tools_r.schemas();
                        for (name, order, text) in exec_r.prompt_sections(&visible) {
                            let _ = sp_r.add_section(&ctx_r, PromptSection { name, order, text });
                        }
                    })
                };
                refresh();
                let r_ev = Arc::clone(&refresh);
                let d_ev = ctx.on_emit("tools/change", move |_: &()| {
                    r_ev();
                });
                ctx.fiber().add_disposer(d_ev);
            }

            let d_exec = register_tool_executor(ctx, exec);
            ctx.fiber().add_disposer(d_exec);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_session::{SessionHeaderMeta, SessionPlugin};
    use dsh_system_prompt::SystemPromptPlugin;
    use dsh_tools::{ToolDefinition, ToolsPlugin};
    use dsh_util::SessionId;

    struct DummyReadTool;
    impl ToolDefinition for DummyReadTool {
        fn schema(&self) -> ToolSchema {
            ToolSchema {
                defer_loading: None,
                name: "read".into(),
                description: "Read mock file".into(),
                parameters: json!({
                    "type": "object",
                    "properties": { "path": { "type": "string", "description": "File path" } },
                    "required": ["path"]
                }),
            }
        }

        fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
            Box::pin(async move {
                let p = exec.arguments["path"].as_str().unwrap_or("");
                ToolExecutionResult::ok_text(exec.call_id.clone(), format!("content:{p}"))
            })
        }
    }

    #[tokio::test]
    async fn quickjs_ptc_dispatches_parallel_tools_logs_and_honors_cancel() {
        let ctx = Context::root();
        SessionPlugin.apply(&ctx, Value::Null).await.unwrap();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        SystemPromptPlugin.apply(&ctx, Value::Null).await.unwrap();
        PtcRuntimePlugin.apply(&ctx, Value::Null).await.unwrap();
        PtcToolExecutorPlugin.apply(&ctx, Value::Null).await.unwrap();

        let tools = ctx.get::<ToolsService>().unwrap();
        tools.register(Arc::new(DummyReadTool));
        let store = ctx.get::<SessionStore>().unwrap();
        let sess = store
            .create(SessionId::new("ptc-s1"), SessionHeaderMeta::default())
            .unwrap();

        let executor = dsh_tools::get_tool_executor(&ctx);
        let described = executor.describe(&tools.schemas());
        assert_eq!(described.len(), 1);
        assert_eq!(described[0].name, "run_code");

        // Parallel reads inside QuickJS `Promise.all` + `inspect`.
        let res = executor
            .execute_batch(
                &tools,
                vec![ToolExecution {
                    call_id: ToolCallId::new("call_root"),
                    name: "run_code".into(),
                    raw_arguments: "{}".into(),
                    arguments: json!({
                        "description": "Batch read two files",
                        "code": r#"
                            const [a, b] = await Promise.all([
                                tools.read({ path: "a.rs" }),
                                tools.read({ path: "b.rs" }),
                            ]);
                            inspect("merged:", a, "|", b);
                        "#
                    }),
                    session_id: SessionId::new("ptc-s1"),
                    scope: None,
                    cancel: CancellationToken::new(),
                    model_provider: None,
                    model_name: None,
                }],
            )
            .await;
        assert!(!res[0].is_error);
        let out = extract_text_content(&res[0].content, "\n", true);
        assert!(out.contains("merged: content:a.rs | content:b.rs"));

        let events = sess.snapshot_events();
        assert_eq!(
            events
                .iter()
                .filter(|e| e.event_type() == "tool/ptc-dispatch-start")
                .count(),
            2
        );
        assert_eq!(
            events
                .iter()
                .filter(|e| e.event_type() == "tool/ptc-dispatch")
                .count(),
            2
        );

        // Infinite loop aborts immediately on CancellationToken.
        let rt = ctx.get::<PtcRuntimeService>().unwrap();
        let cancel = CancellationToken::new();
        let c_trigger = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            c_trigger.cancel();
        });
        let loop_err = rt
            .execute_program(
                "while (true) {}",
                cancel,
                Arc::new(|_, _| Box::pin(async { Ok("ok".into()) })),
            )
            .await
            .unwrap_err();
        assert!(loop_err.contains("cancelled"));
    }
}
