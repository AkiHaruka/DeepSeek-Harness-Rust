//! Dual-rail Programmatic Tool Calling (`run_code`) sandbox runtime:
//! - Rail A: embedded QuickJS-ng (`rquickjs` async VM, memory/interrupt limits, zero external deps)
//! - Rail B: external Node.js worker (`node --experimental-strip-types`, stdio NDJSON bridge)
//!
//! Includes `PtcToolExecutor` & `PtcToolExecutorPlugin` aligned with
//! `@deepseek-ai/dsh-ptc-runtime` and `@deepseek-ai/dsh-tool-executor-ptc`.

pub mod render;
pub mod scheduler;
pub mod sdk;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use dsh_llm::{ContentBlock, MessageSource, ToolSchema, create_user_message, extract_text_content};
use dsh_sandbox::{SandboxMode, SandboxPolicyService, UserApprovalService};
#[cfg(test)]
use dsh_session::SessionEventData;
use dsh_session::SessionStore;
use dsh_system_prompt::{PromptSection, SystemPromptService};
use dsh_tools::{
    ToolExecution, ToolExecutionBatch, ToolExecutionResult, ToolExecutor, ToolsService,
    execute_scheduled_batch, register_tool_executor,
};
use dsh_util::ToolCallId;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

pub use sdk::render_tools_sdk;

pub const RUN_CODE_NAME: &str = "run_code";
pub const DEFAULT_MAX_SUB_CALLS: usize = 128;
pub const DEFAULT_MAX_SUB_CALLS_PER_MINUTE: usize = 1024;
pub const DEFAULT_MAX_PARALLEL_SUB_CALLS: usize = 10;
pub const DEFAULT_MAX_OUTPUT_BYTES: usize = 64 * 1024 * 1024;
pub const DEFAULT_MEMORY_LIMIT_MB: usize = 64;
pub const DEFAULT_TIMEOUT_MS: u64 = 120_000;
pub const MAX_TIMEOUT_MS: u64 = 600_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodeResetFailedError {
    pub code: &'static str,
    pub message: String,
}

impl std::fmt::Display for CodeResetFailedError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for CodeResetFailedError {}

const PTC_ONLY_INSTRUCTION: &str = "`run_code` is the only tool you can call directly — a tool call naming any other tool fails. Call all declared SDK tools via `await tools.<name>(args)` inside `run_code` and output key findings with `inspect(...)`.";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum PtcBackend {
    #[default]
    Auto,
    Quickjs,
    Node,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum PtcProgramFormat {
    #[default]
    Script,
    FunctionBody,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PtcRuntimeConfig {
    #[serde(default)]
    pub backend: PtcBackend,
    #[serde(default)]
    pub program_format: PtcProgramFormat,
    #[serde(default = "default_max_sub_calls")]
    pub max_sub_calls: usize,
    #[serde(default = "default_memory_mb")]
    pub memory_limit_mb: usize,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default = "default_max_sub_calls_per_minute")]
    pub max_sub_calls_per_minute: usize,
    #[serde(default = "default_max_parallel_sub_calls")]
    pub max_parallel_sub_calls: usize,
    #[serde(default = "default_max_output_bytes")]
    pub max_output_bytes: usize,
    #[serde(default)]
    pub retained_state: bool,
    #[serde(default)]
    pub sandbox_mode: Option<SandboxMode>,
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

fn default_max_sub_calls_per_minute() -> usize {
    DEFAULT_MAX_SUB_CALLS_PER_MINUTE
}

fn default_max_parallel_sub_calls() -> usize {
    DEFAULT_MAX_PARALLEL_SUB_CALLS
}

fn default_max_output_bytes() -> usize {
    DEFAULT_MAX_OUTPUT_BYTES
}

impl Default for PtcRuntimeConfig {
    fn default() -> Self {
        Self {
            backend: PtcBackend::Auto,
            program_format: PtcProgramFormat::Script,
            max_sub_calls: DEFAULT_MAX_SUB_CALLS,
            memory_limit_mb: DEFAULT_MEMORY_LIMIT_MB,
            timeout_ms: DEFAULT_TIMEOUT_MS,
            max_sub_calls_per_minute: DEFAULT_MAX_SUB_CALLS_PER_MINUTE,
            max_parallel_sub_calls: DEFAULT_MAX_PARALLEL_SUB_CALLS,
            max_output_bytes: DEFAULT_MAX_OUTPUT_BYTES,
            retained_state: false,
            sandbox_mode: None,
            direct_tools: Vec::new(),
            node_command: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum PtcOutput {
    Text { text: String },
    Image { attachment: Value },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PtcSandbox {
    pub mode: String,
    pub denied: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enforcement: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PtcRunOutput {
    pub inspected: Vec<String>,
    pub return_value: Option<Value>,
    pub sub_calls: usize,
    pub output: Vec<PtcOutput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_truncated: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<PtcSandbox>,
}

pub fn truncate_output(output: &mut Vec<PtcOutput>, max_bytes: usize) -> bool {
    let mut remaining = max_bytes;
    let mut truncated = false;
    let mut kept = Vec::with_capacity(output.len());
    for block in std::mem::take(output) {
        match block {
            PtcOutput::Text { text } => {
                if text.len() <= remaining {
                    remaining -= text.len();
                    kept.push(PtcOutput::Text { text });
                } else {
                    let mut end = text.len().min(remaining);
                    while !text.is_char_boundary(end) {
                        end -= 1;
                    }
                    if end > 0 {
                        kept.push(PtcOutput::Text {
                            text: text[..end].to_string(),
                        });
                    }
                    truncated = true;
                    break;
                }
            }
            image @ PtcOutput::Image { .. } => kept.push(image),
        }
    }
    *output = kept;
    truncated
}

pub type SubToolDispatcher =
    Arc<dyn Fn(String, Value) -> BoxFuture<'static, Result<Value, String>> + Send + Sync>;

struct RetainedRuntime {
    runtime: rquickjs::AsyncRuntime,
    context: rquickjs::AsyncContext,
}

enum RetainedCommand {
    Execute {
        code: String,
        max_output_bytes: usize,
        cancel: CancellationToken,
        dispatcher: SubToolDispatcher,
        reply: tokio::sync::oneshot::Sender<Result<PtcRunOutput, String>>,
    },
    Reset {
        reply: tokio::sync::oneshot::Sender<Result<(), String>>,
    },
    Shutdown,
}

struct RetainedProvider {
    tx: std::sync::mpsc::Sender<RetainedCommand>,
    current_cancel: Arc<Mutex<Option<CancellationToken>>>,
}

impl RetainedProvider {
    fn spawn(memory_limit_mb: usize) -> Self {
        let (tx, rx) = std::sync::mpsc::channel();
        let current_cancel = Arc::new(Mutex::new(None));
        let worker_cancel = Arc::clone(&current_cancel);
        std::thread::Builder::new()
            .name("dsh-ptc-retained".into())
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("retained PTC tokio runtime");
                let mut retained: Option<RetainedRuntime> = None;
                while let Ok(command) = rx.recv() {
                    match command {
                        RetainedCommand::Execute {
                            code,
                            max_output_bytes,
                            cancel,
                            dispatcher,
                            reply,
                        } => {
                            *worker_cancel.lock() = Some(cancel.clone());
                            if retained.is_none() {
                                match runtime.block_on(new_quickjs_runtime(memory_limit_mb)) {
                                    Ok((runtime, context)) => {
                                        retained = Some(RetainedRuntime { runtime, context })
                                    }
                                    Err(error) => {
                                        *worker_cancel.lock() = None;
                                        let _ = reply.send(Err(error));
                                        continue;
                                    }
                                }
                            }
                            let active = retained.as_ref().unwrap();
                            let interrupt = cancel.clone();
                            runtime.block_on(active.runtime.set_interrupt_handler(Some(Box::new(
                                move || interrupt.is_cancelled(),
                            ))));
                            let result = runtime.block_on(run_quickjs_context(
                                &active.context,
                                &code,
                                max_output_bytes,
                                cancel,
                                dispatcher,
                            ));
                            *worker_cancel.lock() = None;
                            let _ = reply.send(result);
                        }
                        RetainedCommand::Reset { reply } => {
                            retained = None;
                            let _ = reply.send(Ok(()));
                        }
                        RetainedCommand::Shutdown => break,
                    }
                }
            })
            .expect("spawn retained PTC provider");
        Self { tx, current_cancel }
    }

    async fn execute(
        &self,
        code: &str,
        max_output_bytes: usize,
        cancel: CancellationToken,
        dispatcher: SubToolDispatcher,
    ) -> Result<PtcRunOutput, String> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.tx
            .send(RetainedCommand::Execute {
                code: code.into(),
                max_output_bytes,
                cancel: cancel.clone(),
                dispatcher,
                reply: tx,
            })
            .map_err(|_| "retained PTC provider stopped".to_string())?;
        *self.current_cancel.lock() = Some(cancel);
        rx.await
            .map_err(|_| "retained PTC provider stopped".to_string())?
    }

    async fn reset(&self) -> Result<(), String> {
        if let Some(cancel) = self.current_cancel.lock().take() {
            cancel.cancel();
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.tx
            .send(RetainedCommand::Reset { reply: tx })
            .map_err(|_| "retained PTC provider stopped".to_string())?;
        rx.await
            .map_err(|_| "retained PTC provider stopped".to_string())?
    }

    fn shutdown(&self) {
        if let Some(cancel) = self.current_cancel.lock().take() {
            cancel.cancel();
        }
        let _ = self.tx.send(RetainedCommand::Shutdown);
    }
}

/// Dual-rail PTC code sandbox service (`ctx.ptcRuntime`).
pub struct PtcRuntimeService {
    cfg: PtcRuntimeConfig,
    retained: Mutex<HashMap<dsh_util::SessionId, Arc<RetainedProvider>>>,
}

impl PtcRuntimeService {
    pub fn new(ctx: &Context, cfg: PtcRuntimeConfig) -> Arc<Self> {
        let svc = Arc::new(Self {
            cfg,
            retained: Mutex::new(HashMap::new()),
        });
        ctx.provide_named("ptcRuntime", Arc::clone(&svc));
        svc
    }

    pub fn config(&self) -> &PtcRuntimeConfig {
        &self.cfg
    }

    fn provider_for_session(
        &self,
        session_id: &dsh_util::SessionId,
    ) -> Result<Arc<RetainedProvider>, String> {
        if !self.cfg.retained_state {
            return Err("retained PTC provider unavailable".to_string());
        }
        let mut guard = self.retained.lock();
        if let Some(existing) = guard.get(session_id) {
            return Ok(Arc::clone(existing));
        }
        let spawned = Arc::new(RetainedProvider::spawn(self.cfg.memory_limit_mb));
        guard.insert(session_id.clone(), Arc::clone(&spawned));
        Ok(spawned)
    }

    pub async fn release_agent(&self, session_id: &dsh_util::SessionId) -> Result<(), String> {
        let provider = self.retained.lock().get(session_id).cloned();
        if let Some(provider) = provider {
            provider.reset().await?;
        }
        Ok(())
    }

    pub async fn reset(&self) -> Result<(), String> {
        let providers: Vec<Arc<RetainedProvider>> =
            self.retained.lock().values().cloned().collect();
        for provider in providers {
            provider.reset().await?;
        }
        Ok(())
    }

    pub async fn release(&self) -> Result<(), String> {
        self.reset().await
    }

    pub fn retains_state(&self) -> bool {
        self.cfg.retained_state
    }

    pub fn sandbox_mode(&self) -> Option<SandboxMode> {
        self.cfg.sandbox_mode
    }

    pub fn program_format(&self) -> PtcProgramFormat {
        self.cfg.program_format
    }

    pub fn resolved_backend(&self) -> PtcBackend {
        match self.cfg.backend {
            PtcBackend::Quickjs => PtcBackend::Quickjs,
            PtcBackend::Node => PtcBackend::Node,
            PtcBackend::Auto => PtcBackend::Quickjs,
        }
    }

    async fn execute_quickjs_retained(
        &self,
        session_id: &dsh_util::SessionId,
        code: &str,
        cancel: CancellationToken,
        dispatcher: SubToolDispatcher,
        timeout: Duration,
    ) -> Result<PtcRunOutput, String> {
        let provider = self.provider_for_session(session_id)?;
        let reset_cancel = cancel.clone();
        let result = tokio::time::timeout(
            timeout,
            provider.execute(code, self.cfg.max_output_bytes, cancel, dispatcher),
        )
        .await;
        if result.is_err() {
            reset_cancel.cancel();
            let _ = provider.reset().await;
        }
        result.unwrap_or_else(|_| {
            Err(format!(
                "PTC execution timed out after {}ms",
                timeout.as_millis()
            ))
        })
    }

    pub async fn execute_program(
        &self,
        code: &str,
        cancel: CancellationToken,
        dispatcher: SubToolDispatcher,
    ) -> Result<PtcRunOutput, String> {
        self.execute_program_with_timeout(code, cancel, dispatcher, None)
            .await
    }

    pub async fn execute_program_with_timeout(
        &self,
        code: &str,
        cancel: CancellationToken,
        dispatcher: SubToolDispatcher,
        timeout_ms: Option<u64>,
    ) -> Result<PtcRunOutput, String> {
        self.execute_program_for_session(
            &dsh_util::SessionId::new(""),
            code,
            cancel,
            dispatcher,
            timeout_ms,
        )
        .await
    }

    pub async fn execute_program_for_session(
        &self,
        session_id: &dsh_util::SessionId,
        code: &str,
        cancel: CancellationToken,
        dispatcher: SubToolDispatcher,
        timeout_ms: Option<u64>,
    ) -> Result<PtcRunOutput, String> {
        let timeout = Duration::from_millis(
            timeout_ms
                .unwrap_or(self.cfg.timeout_ms)
                .clamp(100, MAX_TIMEOUT_MS),
        );
        match self.resolved_backend() {
            PtcBackend::Quickjs | PtcBackend::Auto => {
                if self.cfg.retained_state {
                    self.execute_quickjs_retained(session_id, code, cancel, dispatcher, timeout)
                        .await
                } else {
                    tokio::time::timeout(
                        timeout,
                        run_quickjs_program(
                            code,
                            self.cfg.memory_limit_mb,
                            self.cfg.max_output_bytes,
                            cancel,
                            dispatcher,
                        ),
                    )
                    .await
                    .unwrap_or_else(|_| {
                        Err(format!(
                            "PTC execution timed out after {}ms",
                            timeout.as_millis()
                        ))
                    })
                }
            }
            PtcBackend::Node => {
                let node_cmd = self.cfg.node_command.as_deref().unwrap_or("node");
                tokio::time::timeout(
                    timeout,
                    run_node_worker_program(
                        node_cmd,
                        code,
                        self.cfg.max_output_bytes,
                        cancel,
                        dispatcher,
                    ),
                )
                .await
                .unwrap_or_else(|_| {
                    Err(format!(
                        "PTC Node worker timed out after {}ms",
                        timeout.as_millis()
                    ))
                })
            }
        }
    }
}

async fn run_quickjs_program(
    code: &str,
    memory_limit_mb: usize,
    max_output_bytes: usize,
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
                        max_output_bytes,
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

async fn new_quickjs_runtime(
    memory_limit_mb: usize,
) -> Result<(rquickjs::AsyncRuntime, rquickjs::AsyncContext), String> {
    let runtime =
        rquickjs::AsyncRuntime::new().map_err(|e| format!("quickjs runtime init failed: {e}"))?;
    runtime
        .set_memory_limit(memory_limit_mb.saturating_mul(1024 * 1024))
        .await;
    let context = rquickjs::AsyncContext::full(&runtime)
        .await
        .map_err(|e| format!("quickjs context init failed: {e}"))?;
    Ok((runtime, context))
}

async fn run_quickjs_local(
    code: &str,
    memory_limit_mb: usize,
    max_output_bytes: usize,
    cancel: CancellationToken,
    dispatcher: SubToolDispatcher,
) -> Result<PtcRunOutput, String> {
    let (runtime, context) = new_quickjs_runtime(memory_limit_mb).await?;
    let cancel_interrupt = cancel.clone();
    runtime
        .set_interrupt_handler(Some(Box::new(move || cancel_interrupt.is_cancelled())))
        .await;
    run_quickjs_context(&context, code, max_output_bytes, cancel, dispatcher).await
}

async fn run_quickjs_context(
    js_ctx: &rquickjs::AsyncContext,
    code: &str,
    max_output_bytes: usize,
    cancel: CancellationToken,
    dispatcher: SubToolDispatcher,
) -> Result<PtcRunOutput, String> {
    use rquickjs::function::{Async, Func};
    use rquickjs::{Promise, Value as JsValue};

    let logs: Arc<Mutex<Vec<PtcOutput>>> = Arc::new(Mutex::new(Vec::new()));
    let calls_count = Arc::new(AtomicUsize::new(0));
    let program = code.to_string();

    let eval_fut = js_ctx.async_with(async |ctx| -> Result<Option<Value>, String> {
        let globals = ctx.globals();
        let logs_w = Arc::clone(&logs);
        globals
            .set(
                "__dsh_inspect_one",
                Func::from(move |s: String| {
                    logs_w.lock().push(PtcOutput::Text { text: s });
                }),
            )
            .map_err(|e| format!("failed to bind inspect: {e}"))?;
        let logs_img = Arc::clone(&logs);
        globals.set("__dsh_inspect_image", Func::from(move |raw: String| {
            if let Ok(attachment) = serde_json::from_str::<Value>(&raw) {
                logs_img.lock().push(PtcOutput::Image { attachment });
            }
        })).map_err(|e| format!("failed to bind image inspect: {e}"))?;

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
                            Ok(value) => json!({ "ok": true, "value": value }).to_string(),
                            Err(err) => json!({ "ok": false, "error": err }).to_string(),
                        }
                    }
                })),
            )
            .map_err(|e| format!("failed to bind __dsh_call_tool: {e}"))?;

        let preamble = r#"
            globalThis.ToolCallError = class ToolCallError extends Error {
                constructor(message, toolName) { super(message); this.name = 'ToolCallError'; this.toolName = toolName; }
            };
            globalThis.__dsh_revive_images = (value) => {
                if (Array.isArray(value)) return value.map(globalThis.__dsh_revive_images);
                if (value && typeof value === 'object') {
                    if (value.__dshPtcImage) return { __dshPtcImage: true, attachment: value.attachment };
                    return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, globalThis.__dsh_revive_images(item)]));
                }
                return value;
            };
            globalThis.inspect = (...args) => {
                const line = [];
                for (const value of args) {
                    if (value && value.__dshPtcImage) {
                        if (line.length) { globalThis.__dsh_inspect_one(line.join(' ')); line.length = 0; }
                        globalThis.__dsh_inspect_image(JSON.stringify(value.attachment));
                    } else {
                        line.push(typeof value === 'string' ? value : JSON.stringify(value));
                    }
                }
                if (line.length) globalThis.__dsh_inspect_one(line.join(' '));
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
                            throw new globalThis.ToolCallError(res.error || ('tool ' + name + ' failed'), name);
                        }
                        const value = res.value;
                        if (typeof value === 'string') return value;
                        if (value && typeof value === 'object') {
                            if (JSON.stringify(value).includes('"__dshPtcImage":true')) {
                                return globalThis.__dsh_revive_images(value);
                            }
                            return JSON.stringify(value);
                        }
                        return value === null || value === undefined ? '' : String(value);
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
        Ok(ret_val)
    });
    let ret_val = eval_fut
        .await
        .map_err(|e: rquickjs::JobError| format!("quickjs async job error: {e}"))
        .and_then(|result| result)?;
    let output = logs.lock().clone();
    let inspected = output
        .iter()
        .filter_map(|block| match block {
            PtcOutput::Text { text } => Some(text.clone()),
            PtcOutput::Image { .. } => None,
        })
        .collect::<Vec<_>>();
    let mut output = output;
    let output_truncated = truncate_output(&mut output, max_output_bytes);
    Ok(PtcRunOutput {
        output,
        inspected,
        return_value: ret_val,
        sub_calls: calls_count.load(Ordering::Relaxed),
        output_truncated: output_truncated.then_some(true),
        sandbox: None,
    })
}

/// Rail B: external Node >= 20 worker supporting TypeScript erasure + bidirectional stdio NDJSON RPC.
async fn run_node_worker_program(
    node_bin: &str,
    code: &str,
    max_output_bytes: usize,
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
globalThis.__dsh_revive_images = (value) => {
  if (Array.isArray(value)) return value.map(globalThis.__dsh_revive_images);
  if (value && typeof value === 'object') {
    if (value.__dshPtcImage) return { __dshPtcImage: true, attachment: value.attachment };
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, globalThis.__dsh_revive_images(item)]));
  }
  return value;
};
rl.on('line', (line) => {
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  if (msg.type === 'tool_result' && pending.has(msg.id)) {
    const p = pending.get(msg.id);
    pending.delete(msg.id);
    if (msg.ok) {
      if (typeof msg.text === 'string' && msg.text.includes('"__dshPtcImage":true')) {
        p.resolve(globalThis.__dsh_revive_images(JSON.parse(msg.text)));
      } else p.resolve(msg.text);
    }
    else p.reject(new Error(msg.error || 'tool failed'));
  }
});
globalThis.inspect = (...args) => {
  const line = [];
  for (const value of args) {
    if (value && value.__dshPtcImage) {
      if (line.length) { inspected.push(line.join(' ')); line.length = 0; }
      inspected.push({ type: 'image', attachment: value.attachment });
    } else line.push(typeof value === 'string' ? value : JSON.stringify(value));
  }
  if (line.length) inspected.push(line.join(' '));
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
                            let mut output = serde_json::from_value::<Vec<PtcOutput>>(val["inspected"].clone()).unwrap_or_default();
                            let inspected = output.iter().filter_map(|block| match block {
                                PtcOutput::Text { text } => Some(text.clone()),
                                PtcOutput::Image { .. } => None,
                            }).collect::<Vec<_>>();
                            let runtime_truncated = truncate_output(&mut output, max_output_bytes);
                            let output_truncated = val.get("outputTruncated").and_then(Value::as_bool).unwrap_or(false) || runtime_truncated;
                            return Ok(PtcRunOutput {
                                output,
                                inspected,
                                return_value: val.get("returnValue").cloned().filter(|v| !v.is_null()),
                                sub_calls: sub_calls.load(Ordering::Relaxed),
                                output_truncated: output_truncated.then_some(true),
                                sandbox: serde_json::from_value(val.get("sandbox").cloned().unwrap_or(Value::Null)).ok(),
                            });
                        }
                        return Err(val["error"].as_str().unwrap_or("Node PTC error").to_string());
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
    calls: Arc<scheduler::PtcCalls>,
}

fn validate_escalation_args(args: &Value) -> Result<(), String> {
    let mode = args.get("sandbox_permissions").and_then(Value::as_str);
    let justification = args.get("justification").and_then(Value::as_str);
    if mode.is_some() && justification.is_none() {
        return Err("invalid escalation: sandbox_permissions requires a justification".into());
    }
    if justification.is_some() && mode.is_none() {
        return Err(
            "invalid escalation: justification is only valid together with sandbox_permissions"
                .into(),
        );
    }
    if justification.is_some_and(|value| value.trim().is_empty()) {
        return Err("invalid justification: expected a non-empty sentence".into());
    }
    Ok(())
}

fn wider_mode(effective: SandboxMode, requested: SandboxMode) -> bool {
    matches!(
        (effective, requested),
        (
            SandboxMode::ReadOnly,
            SandboxMode::WorkspaceWrite | SandboxMode::DangerFullAccess
        ) | (SandboxMode::WorkspaceWrite, SandboxMode::DangerFullAccess)
    )
}

async fn approve_program_escalation(
    ctx: &Context,
    exec: &ToolExecution,
    requested: SandboxMode,
    justification: &str,
    effective: SandboxMode,
) -> Result<SandboxMode, (String, String)> {
    if requested == effective {
        return Ok(requested);
    }
    if !wider_mode(effective, requested) {
        return Err((
            "SANDBOX_ESCALATION_INVALID_ARGUMENT".into(),
            format!(
                "sandbox escalation to \"{}\" is not strictly wider than this call's current \"{}\" mode",
                requested.as_str(),
                effective.as_str()
            ),
        ));
    }
    let Some(approval) = ctx.get::<UserApprovalService>() else {
        return Err((
            "SANDBOX_ESCALATION_UNAVAILABLE".into(),
            format!(
                "sandbox escalation to \"{}\" requires approval, but no approval service is composed",
                requested.as_str()
            ),
        ));
    };
    let session = ctx
        .get::<SessionStore>()
        .and_then(|store| store.get(&exec.session_id));
    if session.is_none() {
        return Err((
            "SANDBOX_ESCALATION_UNAVAILABLE".into(),
            format!(
                "sandbox escalation to \"{}\" requires approval, but the call has no agent to route it through",
                requested.as_str()
            ),
        ));
    }
    let outcome = approval
        .request_approval(
            Some(ctx),
            session.as_ref(),
            RUN_CODE_NAME,
            Some(&exec.call_id),
            Some(&format!(
                "escalate sandbox to {}: {justification}",
                requested.as_str()
            )),
            None,
            None,
            Some(requested),
        )
        .await;
    if outcome.is_allowed() {
        return Ok(requested);
    }
    let (code, message) = match outcome.decision {
        dsh_sandbox::ApprovalDecisionKind::Reject => (
            "SANDBOX_ESCALATION_REJECTED",
            format!(
                "the user rejected escalating this program to \"{}\"; it stays denied, so stop and explain instead of working around it",
                requested.as_str()
            ),
        ),
        dsh_sandbox::ApprovalDecisionKind::Cancelled => (
            "SANDBOX_ESCALATION_CANCELLED",
            format!(
                "approval for escalating to \"{}\" was cancelled",
                requested.as_str()
            ),
        ),
        _ => (
            "SANDBOX_ESCALATION_UNAVAILABLE",
            format!(
                "sandbox escalation to \"{}\" requires approval, but no approval channel is available",
                requested.as_str()
            ),
        ),
    };
    Err((code.into(), message))
}

impl PtcToolExecutor {
    pub fn new(ctx: Context, cfg: PtcRuntimeConfig, runtime: Arc<PtcRuntimeService>) -> Arc<Self> {
        let calls = scheduler::PtcCalls::new(&ctx);
        Arc::new(Self { ctx, cfg, runtime, calls })
    }

    pub async fn reset(
        &self,
        session_id: dsh_util::SessionId,
        notify: impl FnOnce(dsh_llm::UserMessage) + Send + 'static,
    ) -> Result<(), CodeResetFailedError> {
        if !self.runtime.retains_state() {
            return Err(CodeResetFailedError {
                code: "CODE_RESET_FAILED",
                message: "The PTC runtime does not retain an environment".into(),
            });
        }
        let runtime = Arc::clone(&self.runtime);
        let reset_sid = session_id.clone();
        let result = self.calls.reset(
            session_id,
            move || async move { runtime.release_agent(&reset_sid).await },
            move || notify(create_user_message(
                vec![ContentBlock::Text {
                    text: "Program environment reset; retained variables cleared. Completed tool effects remain.".into(),
                }],
                MessageSource::Other(json!({ "kind": "ptc-mode" })),
            )),
        ).await;
        result.map_err(|error| CodeResetFailedError {
            code: "CODE_RESET_FAILED",
            message: format!("Program environment reset failed: {error}. State may not be cleared; retry the host reset before running more code."),
        })
    }

    fn run_code_schema(function_body: bool, sandbox: bool) -> ToolSchema {
        let mut properties = json!({
            "code": { "type": "string", "description": render::code_description(function_body) },
            "description": { "type": "string", "description": render::RUN_CODE_DESCRIPTION_PARAM_DESCRIPTION },
            "timeoutMs": { "type": "number", "description": render::timeout_description(DEFAULT_TIMEOUT_MS, MAX_TIMEOUT_MS) }
        });
        if sandbox {
            properties["sandbox_permissions"] = json!({ "type": "string", "enum": ["workspace-write", "danger-full-access"], "description": "Wider sandbox mode for this complete program execution; requires justification and approval." });
            properties["justification"] = json!({ "type": "string", "description": "Reason this complete program needs wider access, shown to the user for approval. Use the language of the user’s current request." });
        }
        ToolSchema {
            output: None,
            defer_loading: None,
            name: RUN_CODE_NAME.into(),
            description: render::run_code_description(function_body, sandbox),
            parameters: json!({
                "type": "object",
                "properties": properties,
                "required": ["code", "description"]
            }),
        }
    }

    async fn execute_run_code(
        &self,
        _tools_svc: &ToolsService,
        exec: ToolExecution,
    ) -> ToolExecutionResult {
        let calls = Arc::clone(&self.calls);
        let ctx = self.ctx.clone();
        let session_id = exec.session_id.clone();
        let call_id = exec.call_id.clone();
        let caller_cancel = exec.cancel.clone();
        let result = calls.run(
            session_id.clone(),
            caller_cancel,
            move || {
                let policy = ctx.get::<SandboxPolicyService>();
                let session = ctx.get::<SessionStore>().and_then(|store| store.get(&session_id));
                policy.map(|policy| policy.resolve(session.as_deref(), None).mode)
            },
            |cancel, mode| async move {
                let mut exec = exec;
                exec.cancel = cancel;
                Ok::<_, String>(self.execute_run_code_inner(exec, mode).await)
            },
        ).await;
        match result {
            Ok(result) => result,
            Err(error) => ToolExecutionResult::err_structured(
                call_id,
                if error == "PTC tool executor disposed" { "CODE_RUN_UNAVAILABLE" } else { "CODE_RUN_FAILED" },
                error,
            ),
        }
    }

    async fn execute_run_code_inner(
        &self,
        exec: ToolExecution,
        standing_mode: Option<SandboxMode>,
    ) -> ToolExecutionResult {
        let Some(code) = exec.arguments.get("code").and_then(|v| v.as_str()) else {
            return ToolExecutionResult::err_text(exec.call_id, "run_code requires `code` string");
        };
        let Some(description) = exec.arguments.get("description").and_then(|v| v.as_str()) else {
            return ToolExecutionResult::err_text(
                exec.call_id,
                "invalid description: expected a non-empty string",
            );
        };
        if description.trim().is_empty() {
            return ToolExecutionResult::err_text(
                exec.call_id,
                "invalid description: expected a non-empty string",
            );
        }
        let sandbox = if self.runtime.sandbox_mode().is_some() {
            if let Err(message) = validate_escalation_args(&exec.arguments) {
                return ToolExecutionResult::err_text(exec.call_id.clone(), message);
            }
            let Some(policy) = self.ctx.get::<SandboxPolicyService>() else {
                return ToolExecutionResult::err_structured(
                    exec.call_id,
                    "CODE_RUN_UNAVAILABLE",
                    "dsh-tools: confined PTC runtime requires sandboxPolicy",
                );
            };
            let session = self
                .ctx
                .get::<SessionStore>()
                .and_then(|store| store.get(&exec.session_id));
            let standing = standing_mode.unwrap_or_else(|| policy.resolve(session.as_deref(), None).mode);
            let mode = match (
                exec.arguments
                    .get("sandbox_permissions")
                    .and_then(Value::as_str),
                exec.arguments.get("justification").and_then(Value::as_str),
            ) {
                (Some(raw), Some(justification)) => {
                    let requested = match SandboxMode::parse_str(raw) {
                        Ok(mode) => mode,
                        Err(_) => {
                            return ToolExecutionResult::err_structured(
                                exec.call_id.clone(),
                                "SANDBOX_ESCALATION_INVALID_ARGUMENT",
                                format!(
                                    "sandbox escalation to \"{raw}\" is not strictly wider than this call's current \"{}\" mode",
                                    standing.as_str()
                                ),
                            );
                        }
                    };
                    match approve_program_escalation(
                        &self.ctx,
                        &exec,
                        requested,
                        justification,
                        standing,
                    )
                    .await
                    {
                        Ok(mode) => mode,
                        Err((code, message)) => {
                            return ToolExecutionResult::err_structured(
                                exec.call_id.clone(),
                                code,
                                message,
                            );
                        }
                    }
                }
                _ => standing,
            };
            Some(PtcSandbox {
                mode: mode.as_str().into(),
                denied: false,
                enforcement: None,
            })
        } else {
            if exec.arguments.get("sandbox_permissions").is_some()
                || exec.arguments.get("justification").is_some()
            {
                return ToolExecutionResult::err_text(
                    exec.call_id,
                    "sandbox_permissions and justification are not available for this PTC runtime",
                );
            }
            None
        };
        let timeout_ms = match exec.arguments.get("timeoutMs") {
            None => self.cfg.timeout_ms.clamp(100, MAX_TIMEOUT_MS),
            Some(value) => {
                let Some(timeout) = value.as_f64() else {
                    return ToolExecutionResult::err_text(
                        exec.call_id,
                        "invalid timeoutMs: expected a positive finite number",
                    );
                };
                if !timeout.is_finite() || timeout <= 0.0 {
                    return ToolExecutionResult::err_text(
                        exec.call_id,
                        "invalid timeoutMs: expected a positive finite number",
                    );
                }
                (timeout as u64).clamp(100, MAX_TIMEOUT_MS)
            }
        };
        let max_sub = (timeout_ms as u128 / 60_000 * self.cfg.max_sub_calls_per_minute as u128)
            .min(usize::MAX as u128) as usize;
        let sub_count = Arc::new(AtomicUsize::new(0));
        let ctx_c = self.ctx.clone();
        let parent_exec = exec.clone();
        let tools_owned = ctx_c.get::<ToolsService>();

        let max_sub_for_dispatch = max_sub;
        let calls_per_minute = self.cfg.max_sub_calls_per_minute;
        let deferred_images: Arc<Mutex<Vec<ContentBlock>>> = Arc::new(Mutex::new(Vec::new()));
        let scheduler = tools_owned.clone().map(|tools| {
            scheduler::StagedScheduler::new(
                tools,
                self.cfg.max_parallel_sub_calls,
                exec.cancel.clone(),
            )
        });
        let scheduler_for_dispatch = scheduler.clone();
        let images_for_dispatch = Arc::clone(&deferred_images);
        let disp: SubToolDispatcher = Arc::new(move |tool_name: String, args: Value| {
            let sub_count = Arc::clone(&sub_count);
            let ctx_i = ctx_c.clone();
            let p_exec = parent_exec.clone();
            let scheduler = scheduler_for_dispatch.clone();
            let images = Arc::clone(&images_for_dispatch);
            Box::pin(async move {
                if tool_name == RUN_CODE_NAME {
                    return Err(
                        "nested \u{60}run_code\u{60} calls are forbidden inside PTC programs"
                            .into(),
                    );
                }
                let seq_idx = sub_count.fetch_add(1, Ordering::SeqCst);
                if seq_idx >= max_sub_for_dispatch {
                    return Err(render::tool_call_limit_error(
                        RUN_CODE_NAME,
                        max_sub_for_dispatch,
                        seq_idx + 1,
                        calls_per_minute,
                    ));
                }
                let Some(scheduler) = scheduler else {
                    return Err("ToolsService unavailable".into());
                };
                let sub_call_id =
                    ToolCallId::new(format!("{}:ptc:{}", p_exec.call_id.as_str(), seq_idx + 1));
                let sess_opt = ctx_i
                    .get::<SessionStore>()
                    .and_then(|store| store.get(&p_exec.session_id));
                let start = sess_opt.clone().map(|session| scheduler::StartLog {
                    session,
                    data: json!({
                        "rootCallId": p_exec.call_id.as_str(),
                        "parentCallId": p_exec.call_id.as_str(),
                        "subCallId": sub_call_id.as_str(),
                        "name": tool_name,
                        "arguments": args.clone(),
                    }),
                });
                let settle = Some(scheduler::SettleLog {
                    session: sess_opt,
                    ctx: ctx_i,
                    parent_call_id: p_exec.call_id.as_str().to_string(),
                    root_call_id: p_exec.call_id.as_str().to_string(),
                    name: tool_name.clone(),
                    arguments: args.clone(),
                    images,
                });
                let sub_exec = ToolExecution {
                    call_id: sub_call_id,
                    name: tool_name,
                    raw_arguments: serde_json::to_string(&args).unwrap_or_else(|_| "{}".into()),
                    arguments: args,
                    session_id: p_exec.session_id,
                    scope: p_exec.scope,
                    cancel: p_exec.cancel,
                    model_provider: p_exec.model_provider,
                    model_name: p_exec.model_name,
                };
                scheduler.submit(sub_exec, start, settle).await
            })
        });

        let run_result = self
            .runtime
            .execute_program_for_session(&exec.session_id, code, exec.cancel.clone(), disp, Some(timeout_ms))
            .await;
        if let Some(scheduler) = &scheduler {
            scheduler.finish().await;
        }
        match run_result {
            Ok(mut out) => {
                out.sandbox = sandbox.clone();
                out.output
                    .extend(deferred_images.lock().drain(..).map(|block| match block {
                        ContentBlock::Image { attachment, .. } => PtcOutput::Image { attachment },
                        ContentBlock::Text { text } => PtcOutput::Text { text },
                        other => PtcOutput::Text {
                            text: extract_text_content(&[other], "\n", true),
                        },
                    }));
                let logs = out
                    .output
                    .iter()
                    .filter_map(|block| match block {
                        PtcOutput::Text { text } => Some(text.clone()),
                        PtcOutput::Image { .. } => None,
                    })
                    .collect::<Vec<_>>();
                let content = render::render_success(&out, RUN_CODE_NAME, sandbox.is_some());
                let mut meta = json!({ "logs": logs });
                if let Some(truncated) = out.output_truncated {
                    meta["outputTruncated"] = json!(truncated);
                }
                if let Some(sandbox) = out.sandbox {
                    meta["sandbox"] = serde_json::to_value(sandbox).unwrap_or(Value::Null);
                }
                ToolExecutionResult {
                    call_id: exec.call_id,
                    content,
                    is_error: false,
                    meta: Some(meta),
                    ..ToolExecutionResult::default()
                }
            }
            Err(error) => {
                let _ = self.runtime.reset().await;
                if exec.cancel.is_cancelled() {
                    return ToolExecutionResult::err_structured(
                        exec.call_id,
                        "TOOL_ABORTED",
                        render::render_abort_message(&error, self.runtime.retains_state(), false),
                    );
                }
                let kind = if error.contains("timed out") {
                    "timeout"
                } else {
                    "runtime"
                };
                let message = render::render_failure_message(
                    kind,
                    &error,
                    &[],
                    false,
                    sandbox.as_ref(),
                    false,
                    sandbox.is_some(),
                );
                let mut content = vec![ContentBlock::Text { text: message }];
                content.extend(deferred_images.lock().drain(..));
                ToolExecutionResult {
                    call_id: exec.call_id,
                    content,
                    is_error: true,
                    meta: Some(json!({ "code": "CODE_RUN_FAILED" })),
                    ..ToolExecutionResult::default()
                }
            }
        }
    }
}

impl ToolExecutor for PtcToolExecutor {
    fn name(&self) -> &str {
        "ptc"
    }

    fn describe(&self, visible_tools: &[ToolSchema]) -> Vec<ToolSchema> {
        let mut out = vec![Self::run_code_schema(
            self.runtime.program_format() == PtcProgramFormat::FunctionBody,
            self.runtime.sandbox_mode().is_some(),
        )];
        for tool in visible_tools {
            if self
                .cfg
                .direct_tools
                .iter()
                .any(|direct| direct == &tool.name)
            {
                out.push(tool.clone());
            }
        }
        out
    }

    fn prompt_sections(&self, visible_tools: &[ToolSchema]) -> Vec<(String, i32, String)> {
        let sdk_tools = visible_tools
            .iter()
            .filter(|tool| {
                !self
                    .cfg
                    .direct_tools
                    .iter()
                    .any(|direct| direct == &tool.name)
            })
            .cloned()
            .collect::<Vec<_>>();
        vec![
            ("tools:ptc-only".into(), 80, PTC_ONLY_INSTRUCTION.into()),
            (
                "tools:sdk".into(),
                85,
                render_tools_sdk(&sdk_tools, self.runtime.program_format()),
            ),
        ]
    }

    fn execute_batch<'a>(
        &'a self,
        tools_svc: &'a ToolsService,
        batch: ToolExecutionBatch,
        configured_max_parallel_tool_calls: usize,
    ) -> BoxFuture<'a, Vec<ToolExecutionResult>> {
        Box::pin(async move {
            execute_scheduled_batch(tools_svc, batch, configured_max_parallel_tool_calls, |exec| async move {
                if exec.name == RUN_CODE_NAME {
                    self.execute_run_code(tools_svc, exec).await
                } else if self
                    .cfg
                    .direct_tools
                    .iter()
                    .any(|direct| direct == &exec.name)
                {
                    tools_svc.execute_one(exec).await
                } else {
                    ToolExecutionResult::err_text(
                        exec.call_id,
                        format!(
                            "only `{RUN_CODE_NAME}` is callable directly — call `{}` from inside a `{RUN_CODE_NAME}` program instead",
                            exec.name
                        ),
                    )
                }
            }).await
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
            if cfg.max_sub_calls_per_minute == 0
                || cfg.max_parallel_sub_calls == 0
                || cfg.max_output_bytes < 4
                || (cfg.retained_state && cfg.backend == PtcBackend::Node)
                || cfg.timeout_ms == 0
                || cfg.memory_limit_mb == 0
            {
                anyhow::bail!("PTC runtime limits must be positive integers");
            }
            let runtime = PtcRuntimeService::new(ctx, cfg);
            let disposal_runtime = Arc::clone(&runtime);
            ctx.fiber().add_disposer(Disposer::new(move || {
                for provider in disposal_runtime.retained.lock().values() {
                    provider.shutdown();
                }
            }));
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
                output: None,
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

    #[test]
    fn run_code_schema_matches_upstream_text_and_controls() {
        let schema = PtcToolExecutor::run_code_schema(false, false);
        assert_eq!(
            schema.description,
            "Execute a TypeScript program against the available tools. Takes two required arguments: \u{60}code\u{60}, the program to execute, and \u{60}description\u{60}, a short summary of what the program does. Call tools as \u{60}await tools.name(args)\u{60} per the declarations in the system prompt. Show selected text and images with inspect(...values). Each program starts in the Session's current directory. Running programs keep their initial directory."
        );
        assert_eq!(
            schema.parameters["required"],
            json!(["code", "description"])
        );
        assert_eq!(
            schema.parameters["properties"]["timeoutMs"]["description"],
            "Positive elapsed-time budget in milliseconds, including nested tool and approval waits. Default 120000; capped at 600000. Zero does not disable the deadline."
        );
        assert!(
            schema.parameters["properties"]
                .get("sandbox_permissions")
                .is_none()
        );
        let confined = PtcToolExecutor::run_code_schema(false, true);
        assert!(confined.description.ends_with(render::ESCALATION_GUIDANCE));
        assert_eq!(
            confined.parameters["properties"]["sandbox_permissions"]["enum"],
            json!(["workspace-write", "danger-full-access"])
        );
        assert_eq!(
            confined.parameters["properties"]["justification"]["description"],
            "Reason this complete program needs wider access, shown to the user for approval. Use the language of the user’s current request."
        );
    }

    #[test]
    fn escalation_arguments_fail_closed_with_upstream_messages() {
        assert_eq!(
            validate_escalation_args(&json!({ "sandbox_permissions": "workspace-write" }))
                .unwrap_err(),
            "invalid escalation: sandbox_permissions requires a justification"
        );
        assert_eq!(
            validate_escalation_args(&json!({ "justification": "why" })).unwrap_err(),
            "invalid escalation: justification is only valid together with sandbox_permissions"
        );
        assert_eq!(
            validate_escalation_args(
                &json!({ "sandbox_permissions": "workspace-write", "justification": "  " })
            )
            .unwrap_err(),
            "invalid justification: expected a non-empty sentence"
        );
        assert!(wider_mode(
            SandboxMode::ReadOnly,
            SandboxMode::WorkspaceWrite
        ));
        assert!(!wider_mode(
            SandboxMode::WorkspaceWrite,
            SandboxMode::WorkspaceWrite
        ));
    }

    #[tokio::test]
    async fn confined_run_code_approves_escalation_and_reports_effective_mode() {
        let ctx = Context::root();
        SessionPlugin.apply(&ctx, Value::Null).await.unwrap();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        SandboxPolicyService::new(&ctx, dsh_sandbox::SandboxPolicyConfig::default()).unwrap();
        UserApprovalService::new(&ctx, dsh_sandbox::UserApprovalConfig::default());
        let _approval = ctx
            .on_waterfall::<dsh_sandbox::ApprovalRequest, dsh_sandbox::ApprovalOutcome, _>(
                "approval/request",
                dsh_cordis::EventOptions::default(),
                |request, next| {
                    Box::pin(async move {
                        assert_eq!(request.requested_mode, Some(SandboxMode::WorkspaceWrite));
                        assert!(request.reason.as_deref().unwrap().contains(
                            "escalate sandbox to workspace-write: test needs write access"
                        ));
                        let _ = next(request).await;
                        dsh_sandbox::ApprovalOutcome::allow_once()
                    })
                },
            );
        let cfg = PtcRuntimeConfig {
            sandbox_mode: Some(SandboxMode::ReadOnly),
            ..PtcRuntimeConfig::default()
        };
        let runtime = PtcRuntimeService::new(&ctx, cfg);
        let executor = PtcToolExecutor::new(ctx.clone(), PtcRuntimeConfig::default(), runtime);
        let store = ctx.get::<SessionStore>().unwrap();
        store
            .create(SessionId::new("sandbox-s1"), SessionHeaderMeta::default())
            .unwrap();
        let tools = ctx.get::<ToolsService>().unwrap();
        let result = executor.execute_run_code(&tools, ToolExecution {
            call_id: ToolCallId::new("sandbox-call"), name: RUN_CODE_NAME.into(), raw_arguments: "{}".into(),
            arguments: json!({ "code": "inspect('ok');", "description": "Test sandbox escalation", "sandbox_permissions": "workspace-write", "justification": "test needs write access" }),
            session_id: SessionId::new("sandbox-s1"), scope: None, cancel: CancellationToken::new(), model_provider: None, model_name: None,
        }).await;
        assert!(!result.is_error);
        assert_eq!(result.meta.unwrap()["sandbox"]["mode"], "workspace-write");
    }

    struct DummyImageTool;

    impl ToolDefinition for DummyImageTool {
        fn schema(&self) -> ToolSchema {
            ToolSchema {
                output: None,
                defer_loading: None,
                name: "read_image".into(),
                description: "Read mock image".into(),
                parameters: json!({ "type": "object" }),
            }
        }

        fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
            Box::pin(async move {
                ToolExecutionResult {
                    call_id: exec.call_id.clone(),
                    content: vec![ContentBlock::Image {
                        attachment: json!({ "id": "image-1", "mimeType": "image/png" }),
                        offloaded: None,
                    }],
                    is_error: false,
                    meta: None,
                    ..ToolExecutionResult::default()
                }
            })
        }
    }

    #[test]
    fn output_truncation_preserves_utf8_and_image_order() {
        let mut output = vec![
            PtcOutput::Text { text: "中".into() },
            PtcOutput::Image {
                attachment: json!({ "id": "img" }),
            },
            PtcOutput::Text {
                text: "tail".into(),
            },
        ];
        assert!(truncate_output(&mut output, 5));
        assert_eq!(
            output,
            vec![
                PtcOutput::Text { text: "中".into() },
                PtcOutput::Image {
                    attachment: json!({ "id": "img" })
                },
                PtcOutput::Text { text: "ta".into() }
            ]
        );
    }

    #[tokio::test]
    async fn retained_provider_persists_state_and_reset_clears_it() {
        let ctx = Context::root();
        let cfg = PtcRuntimeConfig {
            retained_state: true,
            backend: PtcBackend::Quickjs,
            ..PtcRuntimeConfig::default()
        };
        let runtime = PtcRuntimeService::new(&ctx, cfg);
        let dispatcher: SubToolDispatcher = Arc::new(|_, _| Box::pin(async { Ok("ok".into()) }));
        let first = runtime
            .execute_program(
                "globalThis.counter = (globalThis.counter ?? 0) + 1; inspect(counter);",
                CancellationToken::new(),
                Arc::clone(&dispatcher),
            )
            .await
            .unwrap();
        assert_eq!(first.inspected, ["1"]);
        let second = runtime
            .execute_program(
                "counter += 1; inspect(counter);",
                CancellationToken::new(),
                Arc::clone(&dispatcher),
            )
            .await
            .unwrap();
        assert_eq!(second.inspected, ["2"]);
        runtime.reset().await.unwrap();
        let cleared = runtime
            .execute_program(
                "inspect(typeof counter);",
                CancellationToken::new(),
                dispatcher,
            )
            .await
            .unwrap();
        assert_eq!(cleared.inspected, ["undefined"]);
        runtime.release().await.unwrap();
        runtime
            .retained
            .lock()
            .get(&SessionId::new(""))
            .unwrap()
            .shutdown();
        let stopped = runtime
            .execute_program(
                "inspect(1);",
                CancellationToken::new(),
                Arc::new(|_, _| Box::pin(async { Ok("ok".into()) })),
            )
            .await
            .unwrap_err();
        assert!(stopped.contains("provider stopped"));
    }

    #[tokio::test]
    async fn retained_timeout_cancels_and_resets_provider() {
        let ctx = Context::root();
        let cfg = PtcRuntimeConfig {
            retained_state: true,
            backend: PtcBackend::Quickjs,
            ..PtcRuntimeConfig::default()
        };
        let runtime = PtcRuntimeService::new(&ctx, cfg);
        let dispatcher: SubToolDispatcher = Arc::new(|_, _| Box::pin(async { Ok("ok".into()) }));
        let error = runtime
            .execute_program_with_timeout(
                "globalThis.counter = 1; while (true) {}",
                CancellationToken::new(),
                Arc::clone(&dispatcher),
                Some(100),
            )
            .await
            .unwrap_err();
        assert!(error.contains("timed out"));
        let cleared = runtime
            .execute_program(
                "inspect(typeof counter);",
                CancellationToken::new(),
                dispatcher,
            )
            .await
            .unwrap();
        assert_eq!(cleared.inspected, ["undefined"]);
        runtime.release().await.unwrap();
    }

    #[tokio::test]
    async fn stateless_runtime_reset_succeeds() {
        let ctx = Context::root();
        let runtime = PtcRuntimeService::new(&ctx, PtcRuntimeConfig::default());
        runtime.reset().await.unwrap();
    }

    #[tokio::test]
    async fn failed_nested_tool_rejects_with_tool_call_error() {
        let ctx = Context::root();
        let tools = ToolsService::new(ctx.clone());
        struct Failing;
        impl ToolDefinition for Failing {
            fn schema(&self) -> ToolSchema {
                ToolSchema {
                    output: None,
                    defer_loading: None,
                    name: "explode".into(),
                    description: "always fails".into(),
                    parameters: json!({ "type": "object", "properties": {} }),
                }
            }
            fn execute<'a>(
                &'a self,
                exec: &'a ToolExecution,
            ) -> BoxFuture<'a, ToolExecutionResult> {
                Box::pin(
                    async move { ToolExecutionResult::err_text(exec.call_id.clone(), "kaboom") },
                )
            }
        }
        tools.register(Arc::new(Failing));
        PtcRuntimePlugin
            .apply(&ctx, json!({ "programFormat": "function-body" }))
            .await
            .unwrap();
        let runtime = ctx.get::<PtcRuntimeService>().unwrap();
        let out = runtime
            .execute_program(
                "try { await tools.explode({}); } catch (error) { inspect(error.name, '|', error.toolName, '|', error.message); }",
                CancellationToken::new(),
                Arc::new(move |name: String, args: Value| {
                    let tools = tools.clone();
                    Box::pin(async move {
                        let exec = ToolExecution {
                            call_id: ToolCallId::new("sub-1"),
                            name,
                            raw_arguments: serde_json::to_string(&args).unwrap_or_else(|_| "{}".into()),
                            arguments: args,
                            session_id: SessionId::new("ptc-error"),
                            scope: None,
                            cancel: CancellationToken::new(),
                            model_provider: None,
                            model_name: None,
                        };
                        let result = tools.execute_one(exec).await;
                        if result.is_error {
                            Err(extract_text_content(&result.content, "\n", true))
                        } else {
                            Ok(extract_text_content(&result.content, "\n", true).into())
                        }
                    })
                }),
            )
            .await
            .unwrap();
        assert_eq!(out.inspected, vec!["ToolCallError | explode | kaboom"]);
    }

    #[tokio::test]
    async fn quickjs_ptc_dispatches_parallel_tools_logs_and_honors_cancel() {
        let ctx = Context::root();
        SessionPlugin.apply(&ctx, Value::Null).await.unwrap();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        SystemPromptPlugin.apply(&ctx, Value::Null).await.unwrap();
        PtcRuntimePlugin.apply(&ctx, Value::Null).await.unwrap();
        PtcToolExecutorPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();

        let tools = ctx.get::<ToolsService>().unwrap();
        tools.register(Arc::new(DummyReadTool));
        tools.register(Arc::new(DummyImageTool));
        let _dispatch_log = ctx.on_waterfall::<Value, Vec<ContentBlock>, _>(
            "tools/ptc-dispatch-log",
            dsh_cordis::EventOptions::default(),
            |dispatch, next| {
                Box::pin(async move {
                    let mut content = next(dispatch).await;
                    content.insert(
                        0,
                        ContentBlock::Text {
                            text: "shaped:".into(),
                        },
                    );
                    content
                })
            },
        );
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
                ToolExecutionBatch { calls: vec![ToolExecution {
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
                }], max_parallel_tool_calls: None },
                10,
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
        let settled = events
            .iter()
            .find(|event| event.event_type() == "tool/ptc-dispatch")
            .unwrap();
        if let SessionEventData::KnownOpaque { data, .. } = &settled.payload {
            assert_eq!(data["rootCallId"], "call_root");
            assert_eq!(data["parentCallId"], "call_root");
            assert!(data["content"].to_string().contains("shaped:"));
        } else {
            panic!("unexpected dispatch event");
        }

        let image_res = executor.execute_batch(&tools, ToolExecutionBatch { calls: vec![ToolExecution {
            call_id: ToolCallId::new("call_image"), name: "run_code".into(), raw_arguments: "{}".into(),
            arguments: json!({ "description": "Read one image", "code": "const image = await tools.read_image({}); if (image.attachment.id !== 'image-1') throw new Error('bad image'); inspect(image);" }),
            session_id: SessionId::new("ptc-s1"), scope: None, cancel: CancellationToken::new(), model_provider: None, model_name: None,
        }], max_parallel_tool_calls: None }, 10).await;
        assert!(!image_res[0].is_error);
        assert!(image_res[0].content.iter().any(|block| matches!(block, ContentBlock::Image { attachment, .. } if attachment["id"] == "image-1")));

        for event in events
            .iter()
            .filter(|event| event.event_type() == "tool/ptc-dispatch-start")
        {
            if let SessionEventData::KnownOpaque { data, .. } = &event.payload {
                assert_eq!(data["rootCallId"], "call_root");
                assert_eq!(data["parentCallId"], "call_root");
            }
        }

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

    #[tokio::test]
    async fn reset_agent_clears_only_the_target_session_state() {
        let ctx = Context::root();
        let cfg = PtcRuntimeConfig {
            retained_state: true,
            ..Default::default()
        };
        let rt = PtcRuntimeService::new(&ctx, cfg.clone());
        let exec = PtcToolExecutor::new(ctx, cfg, Arc::clone(&rt));
        let noop_disp: SubToolDispatcher = Arc::new(|_, _| Box::pin(async { Ok("ok".into()) }));

        let sid_a = SessionId::new("ptc-agent-a");
        let sid_b = SessionId::new("ptc-agent-b");

        rt.execute_program_for_session(
            &sid_a,
            "globalThis.val = 'A'; return globalThis.val;",
            CancellationToken::new(),
            Arc::clone(&noop_disp),
            None,
        )
        .await
        .unwrap();
        rt.execute_program_for_session(
            &sid_b,
            "globalThis.val = 'B'; return globalThis.val;",
            CancellationToken::new(),
            Arc::clone(&noop_disp),
            None,
        )
        .await
        .unwrap();

        let notices = Arc::new(Mutex::new(Vec::new()));
        let notices_clone = Arc::clone(&notices);
        exec.reset(sid_a.clone(), move |msg| {
            notices_clone.lock().push(msg);
        })
        .await
        .unwrap();
        assert_eq!(notices.lock().len(), 1);

        let after_a = rt
            .execute_program_for_session(
                &sid_a,
                "return String(typeof globalThis.val);",
                CancellationToken::new(),
                Arc::clone(&noop_disp),
                None,
            )
            .await
            .unwrap();
        assert_eq!(after_a.return_value, Some(json!("undefined")));

        let after_b = rt
            .execute_program_for_session(
                &sid_b,
                "return globalThis.val;",
                CancellationToken::new(),
                noop_disp,
                None,
            )
            .await
            .unwrap();
        assert_eq!(after_b.return_value, Some(json!("B")));
    }
}
