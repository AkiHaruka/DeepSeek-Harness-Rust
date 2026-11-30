//! Actor-isolated QuickJS runtime for standard Cordis Host halves.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use dsh_agent::AgentRegistry;
use dsh_attachment::{AttachmentStore, ImageAttachmentLimits};
use dsh_boot::ConfigEditorService;
use dsh_commands::CommandsService;
use dsh_cordis::{BoxFuture, Context, Disposer};
use dsh_credentials::CredentialsService;
use dsh_fs::FsLocalService;
use dsh_llm::{LlmRuntime, ToolSchema};
use dsh_mcp::McpManagerService;
use dsh_preset::AgentPresetRegistry;
use dsh_sandbox::PermissionPresetsService;
use dsh_session::SessionStore;
use dsh_settings::SettingsForms;
use dsh_skill::SkillService;
use dsh_storage::{StorageJsonService, WorkspaceRegistryService};
use dsh_system_prompt::{PromptSectionSpec, SystemPromptService};
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use parking_lot::{Mutex, RwLock};
use rquickjs::function::{Async, Func};
use rquickjs::{AsyncContext, AsyncRuntime, Ctx, Function, Persistent, Promise, Value as JsValue};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

type ReadyHook = Arc<dyn Fn(Vec<String>) + Send + Sync>;

#[cfg(test)]
#[path = "tests.rs"]
mod tests;

#[derive(Debug, Clone, Copy)]
enum CallbackKind {
    Event,
    OnceEvent,
    Cleanup,
    Handler,
    Tool,
    Timer,
}

struct CallbackMeta {
    kind: CallbackKind,
}

// ActorState is confined to the QuickJS actor thread; Persistent values are not Sync.
struct ActorState {
    ctx: Context,
    callbacks: Mutex<HashMap<String, CallbackMeta>>,
    next_callback: AtomicU64,
    disposers: Mutex<Vec<Disposer>>,
    cancel: CancellationToken,
    plugin: Mutex<Option<Persistent<JsValue<'static>>>>,
    handlers: Mutex<HashMap<String, String>>,
    handler_names: Arc<Mutex<Vec<String>>>,
    provided: Mutex<HashMap<String, Disposer>>,
    event_disposers: Mutex<HashMap<String, Disposer>>,
    timer_disposers: Mutex<HashMap<String, Disposer>>,
    tool_disposers: Mutex<HashMap<String, Disposer>>,
    cmd_tx: mpsc::UnboundedSender<Command>,
}

enum Command {
    Evaluate {
        code: String,
        timeout_ms: u64,
        reply: oneshot::Sender<anyhow::Result<Vec<String>>>,
    },
    Apply {
        declared: String,
        reply: oneshot::Sender<anyhow::Result<()>>,
    },
    Invoke {
        id: String,
        payload: Value,
        reply: oneshot::Sender<anyhow::Result<Value>>,
    },
    ReleaseTimer {
        id: String,
    },
    Dispose {
        reply: Option<oneshot::Sender<()>>,
    },
}

/// One exact Host activation. The QuickJS runtime lives on its own thread.
pub struct HostRun {
    pub plugin_id: String,
    pub package_id: String,
    pub plugin_run_id: String,
    pub session_id: String,
    pub ctx: Context,
    cmd_tx: mpsc::UnboundedSender<Command>,
    inject: Vec<String>,
    waiting_for: RwLock<Vec<String>>,
    watchers: Mutex<Vec<Disposer>>,
    applied: AtomicBool,
    ready_hook: Mutex<Option<ReadyHook>>,
    handler_names: Arc<Mutex<Vec<String>>>,
}

impl HostRun {
    #[allow(clippy::arc_with_non_send_sync)]
    pub async fn start(
        ctx: Context,
        plugin_id: String,
        package_id: String,
        plugin_run_id: String,
        session_id: String,
        host_code: String,
        vm_timeout_ms: u64,
    ) -> anyhow::Result<Arc<Self>> {
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let actor_tx = cmd_tx.clone();
        let actor_ctx = ctx.clone();
        let handler_names = Arc::new(Mutex::new(Vec::new()));
        let actor_handler_names = Arc::clone(&handler_names);
        std::thread::Builder::new()
            .name(format!("cordis-{plugin_run_id}"))
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build();
                let Ok(runtime) = runtime else { return };
                let dispose_reply = Arc::new(Mutex::new(None));
                let dispose_reply_inner = Arc::clone(&dispose_reply);
                runtime.block_on(async move {
                    let Ok(qjs) = AsyncRuntime::new() else { return };
                    let _ = qjs.set_memory_limit(64 * 1024 * 1024).await;
                    let Ok(js) = AsyncContext::full(&qjs).await else { return };
                    let state = Arc::new(ActorState {
                        ctx: actor_ctx,
                        callbacks: Mutex::new(HashMap::new()),
                        next_callback: AtomicU64::new(1),
                        disposers: Mutex::new(Vec::new()),
                        cancel: CancellationToken::new(),
                        plugin: Mutex::new(None),
                        handlers: Mutex::new(HashMap::new()),
                        handler_names: actor_handler_names,
                        provided: Mutex::new(HashMap::new()),
                        event_disposers: Mutex::new(HashMap::new()),
                        timer_disposers: Mutex::new(HashMap::new()),
                        tool_disposers: Mutex::new(HashMap::new()),
                        cmd_tx: actor_tx.clone(),
                    });
                    if install_bridges(&js, Arc::clone(&state)).await.is_err() { return; }
                    loop {
                        tokio::select! {
                            command = cmd_rx.recv() => {
                                let Some(command) = command else { break };
                                match command {
                                    Command::Evaluate { code, timeout_ms, reply } => {
                                        let result = evaluate(&js, Arc::clone(&state), code, timeout_ms).await;
                                        let _ = reply.send(result);
                                    }
                                    Command::Apply { declared, reply } => {
                                        let _ = reply.send(apply(&js, declared).await);
                                    }
                                    Command::Invoke { id, payload, reply } => {
                                        let _ = reply.send(invoke(&js, Arc::clone(&state), &id, payload).await);
                                    }
                                    Command::ReleaseTimer { id } => {
                                        state.callbacks.lock().remove(&id);
                                        if let Some(disposer) = state.timer_disposers.lock().remove(&id) { disposer.dispose(); }
                                    }
                                    Command::Dispose { reply } => {
                                        dispose_actor(&js, &qjs, Arc::clone(&state)).await;
                                        *dispose_reply_inner.lock() = reply;
                                        break;
                                    }
                                }
                            }
                            _ = qjs.idle() => {}
                        }
                    }
                });
                if let Some(reply) = dispose_reply.lock().take() { let _ = reply.send(()); }
            })
            .map_err(|error| anyhow::anyhow!("spawn Cordis Host actor: {error}"))?;
        let (tx, rx) = oneshot::channel();
        cmd_tx
            .send(Command::Evaluate {
                code: host_code,
                timeout_ms: vm_timeout_ms,
                reply: tx,
            })
            .map_err(|_| anyhow::anyhow!("Cordis Host actor stopped before evaluation"))?;
        let inject = rx
            .await
            .map_err(|_| anyhow::anyhow!("Cordis Host actor stopped during evaluation"))??;
        let run = Arc::new(Self {
            plugin_id,
            package_id,
            plugin_run_id,
            session_id,
            ctx,
            cmd_tx,
            inject,
            waiting_for: RwLock::new(Vec::new()),
            watchers: Mutex::new(Vec::new()),
            applied: AtomicBool::new(false),
            ready_hook: Mutex::new(None),
            handler_names,
        });
        let missing = run.missing_services();
        *run.waiting_for.write() = missing.clone();
        if missing.is_empty() {
            run.apply().await?;
        } else {
            run.arm_service_watchers();
        }
        Ok(run)
    }

    pub fn waiting_for(&self) -> Vec<String> {
        self.waiting_for.read().clone()
    }

    pub fn set_ready_hook(&self, hook: ReadyHook) {
        *self.ready_hook.lock() = Some(hook);
        if self.applied.load(Ordering::Acquire)
            && let Some(hook) = self.ready_hook.lock().clone()
        {
            hook(self.waiting_for());
        }
    }

    fn missing_services(&self) -> Vec<String> {
        self.inject
            .iter()
            .filter(|name| !self.ctx.has_service(name))
            .cloned()
            .collect()
    }

    fn arm_service_watchers(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        for name in &self.inject {
            let weak = weak.clone();
            let callback = Arc::new(move || {
                let Some(run) = weak.upgrade() else { return };
                if run.applied.load(Ordering::Acquire) || !run.missing_services().is_empty() {
                    return;
                }
                let run = Arc::clone(&run);
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    handle.spawn(async move {
                        let _ = run.apply().await;
                    });
                }
            });
            self.watchers
                .lock()
                .push(self.ctx.watch_service(name.clone(), callback));
        }
    }

    async fn apply(self: &Arc<Self>) -> anyhow::Result<()> {
        if self.applied.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        for watcher in self.watchers.lock().drain(..) {
            watcher.dispose();
        }
        if !self.missing_services().is_empty() {
            self.applied.store(false, Ordering::Release);
            anyhow::bail!("dynamic plugin activated before inject services were available");
        }
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::Apply {
                declared: json!(self.inject).to_string(),
                reply: tx,
            })
            .map_err(|_| anyhow::anyhow!("Cordis Host actor stopped before apply"))?;
        if let Err(error) = rx
            .await
            .map_err(|_| anyhow::anyhow!("Cordis Host actor stopped during apply"))?
        {
            self.applied.store(false, Ordering::Release);
            self.dispose_async().await;
            return Err(error);
        }
        *self.waiting_for.write() = Vec::new();
        if let Some(hook) = self.ready_hook.lock().clone() {
            hook(Vec::new());
        }
        Ok(())
    }

    pub async fn invoke(&self, method: &str, args: Value) -> anyhow::Result<Value> {
        let callback = self.handler_callback(method)?;
        self.invoke_callback(&callback, args).await
    }

    pub fn handler_names(&self) -> Vec<String> {
        self.handler_names.lock().clone()
    }

    pub fn handler_callback(&self, method: &str) -> anyhow::Result<String> {
        // Handler metadata lives in the actor; invoke uses a reserved method command instead.
        if method.is_empty() {
            anyhow::bail!("method-not-found");
        }
        Ok(format!("method:{method}"))
    }

    async fn invoke_callback(&self, id: &str, payload: Value) -> anyhow::Result<Value> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::Invoke {
                id: id.into(),
                payload,
                reply: tx,
            })
            .map_err(|_| anyhow::anyhow!("Cordis Host actor stopped"))?;
        rx.await
            .map_err(|_| anyhow::anyhow!("Cordis Host actor stopped"))?
    }

    pub async fn dispose_async(&self) {
        let (tx, rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(Command::Dispose { reply: Some(tx) })
            .is_ok()
        {
            let _ = rx.await;
        }
        for watcher in self.watchers.lock().drain(..) {
            watcher.dispose();
        }
        self.ctx.dispose();
    }

    pub fn dispose(&self) {
        let _ = self.cmd_tx.send(Command::Dispose { reply: None });
        for watcher in self.watchers.lock().drain(..) {
            watcher.dispose();
        }
        self.ctx.dispose();
    }
}

impl Drop for HostRun {
    fn drop(&mut self) {
        self.dispose();
    }
}

async fn evaluate(
    js: &AsyncContext,
    state: Arc<ActorState>,
    code: String,
    timeout_ms: u64,
) -> anyhow::Result<Vec<String>> {
    let future = js.async_with(async move |ctx| {
        let globals = ctx.globals();
        globals.set("require", Func::from(|| -> rquickjs::Result<()> { Err(js_error("require is not available in the Cordis sandbox")) }))?;
        globals.set("process", Func::from(|| -> rquickjs::Result<()> { Err(js_error("process is not available in the Cordis sandbox")) }))?;
        let wrapped = format!("(async () => {{\n{code}\n}})()");
        let promise: Promise = ctx.eval(wrapped)?;
        let value: JsValue<'_> = promise.into_future::<JsValue<'_>>().await?;
        globals.set("__cordis_plugin", value)?;
        let valid: bool = ctx.eval("typeof __cordis_plugin === 'function' || (__cordis_plugin && typeof __cordis_plugin.apply === 'function')")?;
        if !valid {
            let message = if ctx.eval::<bool, _>("__cordis_plugin === undefined")? { "the Host half returned undefined — did you forget return?" } else { "the Host half must return a Plugin function or an object with apply(ctx)" };
            anyhow::bail!(message);
        }
        *state.plugin.lock() = Some(Persistent::save(&ctx, globals.get::<_, JsValue<'_>>("__cordis_plugin")?));
        let raw: String = ctx.eval(r#"(() => { const p = globalThis.__cordis_plugin; const i = p && p.inject; if (i === undefined) return '[]'; if (Array.isArray(i)) return JSON.stringify(i); if (i && typeof i === 'object') return JSON.stringify([...(i.required || []), ...(i.optional || [])]); return '[]'; })()"#)?;
        serde_json::from_str(&raw).map_err(Into::into)
    });
    tokio::time::timeout(Duration::from_millis(timeout_ms.max(1)), future)
        .await
        .map_err(|_| anyhow::anyhow!("Host half evaluation timed out after {timeout_ms}ms"))??
}

async fn apply(js: &AsyncContext, declared: String) -> anyhow::Result<()> {
    js.async_with(async |ctx| {
        ctx.globals().set("__cordis_declared", declared)?;
        ctx.eval::<(), _>(FACADE_PREAMBLE)?;
        let apply: Function = ctx.eval(
            "typeof __cordis_plugin === 'function' ? __cordis_plugin : __cordis_plugin.apply",
        )?;
        let value: JsValue<'_> = apply
            .call((ctx.globals().get::<_, JsValue<'_>>("__cordis_ctx")?,))
            .map_err(|error| js_error(&caught_message(&ctx, &error)))?;
        if let Some(promise) = value.as_promise() {
            promise
                .clone()
                .into_future::<JsValue<'_>>()
                .await
                .map_err(|error| js_error(&caught_message(&ctx, &error)))?;
        }
        Ok(())
    })
    .await
    .map_err(|error| anyhow::anyhow!("Host plugin apply failed: {error}"))?
}

async fn invoke(
    js: &AsyncContext,
    state: Arc<ActorState>,
    id: &str,
    payload: Value,
) -> anyhow::Result<Value> {
    let callback = if let Some(method) = id.strip_prefix("method:") {
        state
            .handlers
            .lock()
            .get(method)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("method-not-found"))?
    } else {
        id.to_string()
    };
    let once = state
        .callbacks
        .lock()
        .get(&callback)
        .is_some_and(|meta| matches!(meta.kind, CallbackKind::OnceEvent));
    if !state.callbacks.lock().contains_key(&callback) {
        anyhow::bail!("callback is no longer registered");
    }
    let payload = payload.to_string();
    let callback_for_js = callback.clone();
    let result = js
        .async_with(async move |ctx| {
            let callback_literal = serde_json::to_string(&callback_for_js)
                .map_err(|error| js_error(&error.to_string()))?;
            let payload_literal =
                serde_json::to_string(&payload).map_err(|error| js_error(&error.to_string()))?;
            let expression =
                format!("globalThis.__cordis_invoke({callback_literal}, {payload_literal})");
            let promise: Promise = ctx.eval(expression)?;
            let value: JsValue<'_> = match promise.into_future::<JsValue<'_>>().await {
                Ok(value) => value,
                Err(error) => {
                    let caught = ctx.catch();
                    let message = caught
                        .as_string()
                        .and_then(|string| string.to_string().ok())
                        .or_else(|| {
                            caught
                                .as_object()
                                .and_then(|object| object.get::<_, String>("message").ok())
                        })
                        .unwrap_or_else(|| error.to_string());
                    return Err(js_error(&message));
                }
            };
            let raw = value.as_string().and_then(|string| string.to_string().ok());
            match raw {
                Some(raw) if raw != "null" => {
                    let value: Value =
                        serde_json::from_str(&raw).map_err(|error| js_error(&error.to_string()))?;
                    if let Some(message) = value.get("__cordisError").and_then(Value::as_str) {
                        return Err(js_error(message));
                    }
                    Ok(value)
                }
                _ => Ok(Value::Null),
            }
        })
        .await
        .map_err(anyhow::Error::from)??;
    if once {
        state.callbacks.lock().remove(&callback);
        if let Some(disposer) = state.event_disposers.lock().remove(&callback) {
            disposer.dispose();
        }
    }
    Ok(result)
}

async fn install_bridges(js: &AsyncContext, state: Arc<ActorState>) -> anyhow::Result<()> {
    js.async_with(async |ctx| {
        let globals = ctx.globals();
        let provide_state = Arc::clone(&state);
        globals.set("__cordis_provide", Func::from(move |name: String, raw: String| -> rquickjs::Result<String> {
            let value: Value = serde_json::from_str(&raw).map_err(|error| js_error(&error.to_string()))?;
            let id = format!("svc-{}", provide_state.next_callback.fetch_add(1, Ordering::Relaxed));
            let disposer = provide_state.ctx.provide_named(name, Arc::new(value));
            provide_state.provided.lock().insert(id.clone(), disposer);
            Ok(id)
        }))?;
        let unprovide_state = Arc::clone(&state);
        globals.set("__cordis_unprovide", Func::from(move |id: String| { if let Some(disposer) = unprovide_state.provided.lock().remove(&id) { disposer.dispose(); } }))?;
        let callback_state = Arc::clone(&state);
        globals.set("__cordis_next_callback", Func::from(move || format!("cb-{}", callback_state.next_callback.fetch_add(1, Ordering::Relaxed))))?;
        let on_state = Arc::clone(&state);
        globals.set("__cordis_on", Func::from(move |event: String, once: bool, id: String| -> rquickjs::Result<String> {
            let tx = on_state.cmd_tx.clone();
            let callback_id = id.clone();
            let callback = Arc::new(move |payload: Value| {
                let (reply, _) = oneshot::channel();
                let _ = tx.send(Command::Invoke { id: callback_id.clone(), payload, reply });
                if once { /* actor removes the listener after invocation through callback metadata */ }
            });
            let disposer = on_state.ctx.on_emit::<Value, _>(&event, move |payload| callback(payload.clone()));
            on_state.event_disposers.lock().insert(id.clone(), disposer);
            Ok(id)
        }))?;
        let timer_state = Arc::clone(&state);
        globals.set("__cordis_timer", Func::from(move |kind: String, delay: u64, interval: u64, id: String| -> rquickjs::Result<String> {
            let tx = timer_state.cmd_tx.clone();
            let callback_id = id.clone();
            let repeating = kind == "interval" || kind == "setInterval";
            let cancel = CancellationToken::new();
            let thread_cancel = cancel.clone();
            std::thread::Builder::new()
                .name(format!("cordis-timer-{id}"))
                .spawn(move || {
                    let period = Duration::from_millis(if repeating { interval.max(1) } else { delay.max(1) });
                    loop {
                        std::thread::sleep(period);
                        if thread_cancel.is_cancelled() { break; }
                        let (reply, _) = oneshot::channel();
                        if tx.send(Command::Invoke { id: callback_id.clone(), payload: Value::Null, reply }).is_err() { break; }
                        if !repeating {
                            let _ = tx.send(Command::ReleaseTimer { id: callback_id });
                            break;
                        }
                    }
                })
                .map_err(|error| js_error(&error.to_string()))?;
            timer_state.timer_disposers.lock().insert(id.clone(), Disposer::new(move || { cancel.cancel(); }));
            Ok(id)
        }))?;
        let service_state = Arc::clone(&state);
        globals.set("__cordis_service_exists", Func::from(move |name: String| service_state.ctx.has_service(&name)))?;
        let service_state = Arc::clone(&state);
        globals.set("__cordis_service_call", Func::from(move |name: String, method: String, raw: String| -> rquickjs::Result<String> { service_state.service_call(&name, &method, raw) }))?;
        let async_service_state = Arc::clone(&state);
        globals.set(
            "__cordis_service_call_async",
            Func::from(Async(move |name: String, method: String, raw: String| {
                let st = Arc::clone(&async_service_state);
                async move { st.service_call_async(&name, &method, raw).await }
            })),
        )?;
        let tools_state = Arc::clone(&state);
        globals.set("__cordis_tools_register", Func::from(move |raw: String, callback_id: String| -> rquickjs::Result<String> { tools_state.register_tool(raw, callback_id).map_err(|error| js_error(&error.to_string())) }))?;
        let handle_state = Arc::clone(&state);
        globals.set("__cordis_handle", Func::from(move |method: String, id: String| {
            if !handle_state.handlers.lock().contains_key(&method) { handle_state.handler_names.lock().push(method.clone()); }
            handle_state.handlers.lock().insert(method, id);
        }))?;
        let callback_state = Arc::clone(&state);
        globals.set("__cordis_callback", Func::from(move |id: String, kind: String| {
            callback_state.callbacks.lock().insert(id, CallbackMeta { kind: match kind.as_str() { "once" => CallbackKind::OnceEvent, "cleanup" => CallbackKind::Cleanup, "handler" => CallbackKind::Handler, "tool" => CallbackKind::Tool, "timer" => CallbackKind::Timer, _ => CallbackKind::Event } });
        }))?;
        let callback_state = Arc::clone(&state);
        globals.set("__cordis_uncallback", Func::from(move |id: String| {
            callback_state.callbacks.lock().remove(&id);
            if let Some(disposer) = callback_state.event_disposers.lock().remove(&id) { disposer.dispose(); }
            if let Some(disposer) = callback_state.timer_disposers.lock().remove(&id) { disposer.dispose(); }
        }))?;
        let tools_state = Arc::clone(&state);
        globals.set("__cordis_tools_unregister", Func::from(move |id: String| { if let Some(disposer) = tools_state.tool_disposers.lock().remove(&id) { disposer.dispose(); } }))?;
        ctx.eval::<(), _>(BRIDGE_PREAMBLE)?;
        Ok::<_, rquickjs::Error>(())
    }).await.map_err(anyhow::Error::from)??;
    Ok(())
}

impl ActorState {
    fn service_call(&self, name: &str, method: &str, raw: String) -> rquickjs::Result<String> {
        let args: Value =
            serde_json::from_str(&raw).map_err(|error| js_error(&error.to_string()))?;
        let positional: Vec<Value> = args.as_array().cloned().unwrap_or_default();
        let result = if name == "tools" {
            let tools = self
                .ctx
                .get::<ToolsService>()
                .ok_or_else(|| js_error("tools service not available"))?;
            match method {
                "schemas" => serde_json::to_value(tools.schemas())
                    .map_err(|error| js_error(&error.to_string()))?,
                "get" => {
                    let tool_name = args
                        .as_array()
                        .and_then(|args| args.first())
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    serde_json::to_value(
                        tools
                            .schemas()
                            .into_iter()
                            .find(|schema| schema.name == tool_name),
                    )
                    .map_err(|error| js_error(&error.to_string()))?
                }
                _ => return Err(js_error(&format!("tools.{method} is not exposed"))),
            }
        } else if name == "agents" {
            let service = self
                .ctx
                .get::<AgentRegistry>()
                .ok_or_else(|| js_error("agents service not available"))?;
            let id = args
                .as_array()
                .and_then(|args| args.first())
                .and_then(Value::as_str)
                .unwrap_or_default();
            match method {
                "get" => match service.get(&dsh_util::SessionId::new(id)) {
                    Some(agent) => {
                        json!({ "id": agent.id().to_string(), "status": serde_json::to_value(agent.status()).map_err(|error| js_error(&error.to_string()))? })
                    }
                    None => Value::Null,
                },
                _ => return Err(js_error(&format!("agents.{method} is not exposed"))),
            }
        } else if name == "configEditor" {
            let service = self
                .ctx
                .get::<ConfigEditorService>()
                .ok_or_else(|| js_error("configEditor service not available"))?;
            let id = args
                .as_array()
                .and_then(|args| args.first())
                .and_then(Value::as_str)
                .unwrap_or_default();
            match method {
                "entries" => Value::Array(
                    service
                        .entries()
                        .into_iter()
                        .map(|entry| {
                            json!({
                                "id": entry.id,
                                "name": entry.name,
                                "config": entry.config,
                                "schema": entry.schema,
                                "native": entry.native,
                                "status": entry.status,
                                "packageDir": entry.package_dir,
                                "tree": entry.tree,
                                "volatilePaths": entry.volatile_paths,
                                "order": entry.order,
                            })
                        })
                        .collect(),
                ),
                "userConfig" => serde_json::to_value(service.user_config(id, None))
                    .map_err(|error| js_error(&error.to_string()))?,
                "documentPath" => json!(service.document_path().to_string_lossy()),
                _ => return Err(js_error(&format!("configEditor.{method} is not exposed"))),
            }
        } else if name == "settingsForms" {
            let service = self
                .ctx
                .get::<SettingsForms>()
                .ok_or_else(|| js_error("settingsForms service not available"))?;
            match method {
                "describe" => serde_json::to_value(
                    service
                        .describe()
                        .map_err(|error| js_error(&error.to_string()))?,
                )
                .map_err(|error| js_error(&error.to_string()))?,
                "prepareDocument" => json!(service.prepare_document()),
                _ => return Err(js_error(&format!("settingsForms.{method} is not exposed"))),
            }
        } else if name == "commands" {
            let service = self
                .ctx
                .get::<CommandsService>()
                .ok_or_else(|| js_error("commands service not available"))?;
            match method {
                "list" => serde_json::to_value(service.list(&self.ctx))
                    .map_err(|error| js_error(&error.to_string()))?,
                _ => return Err(js_error(&format!("commands.{method} is not exposed"))),
            }
        } else if name == "systemPrompt" {
            let service = self
                .ctx
                .get::<SystemPromptService>()
                .ok_or_else(|| js_error("systemPrompt service not available"))?;
            match method {
                "assemble" => {
                    let model = positional
                        .first()
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    json!(service.assemble(model))
                }
                "addSection" => {
                    let raw_spec = positional.first().cloned().unwrap_or(Value::Null);
                    let obj = raw_spec
                        .as_object()
                        .ok_or_else(|| js_error("systemPrompt.addSection expects an object"))?;
                    let section_name = obj
                        .get("name")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| js_error("systemPrompt.addSection requires a non-empty name"))?
                        .to_string();
                    let text = obj
                        .get("text")
                        .and_then(Value::as_str)
                        .ok_or_else(|| js_error("systemPrompt.addSection requires text"))?
                        .to_string();
                    let order = obj
                        .get("order")
                        .and_then(Value::as_i64)
                        .and_then(|v| i32::try_from(v).ok())
                        .unwrap_or(0);
                    let spec = PromptSectionSpec {
                        name: section_name,
                        order,
                        text,
                        interpolate: obj
                            .get("interpolate")
                            .and_then(Value::as_bool)
                            .unwrap_or(false),
                        complete: obj
                            .get("complete")
                            .and_then(Value::as_bool)
                            .unwrap_or(false),
                        replacement: obj
                            .get("replacement")
                            .and_then(Value::as_str)
                            .map(ToString::to_string),
                        retirement: obj
                            .get("retirement")
                            .and_then(Value::as_str)
                            .map(ToString::to_string),
                    };
                    let disposer = service
                        .add_section_spec(&self.ctx, spec)
                        .map_err(|error| js_error(&error.to_string()))?;
                    self.disposers.lock().push(disposer);
                    Value::Null
                }
                _ => return Err(js_error(&format!("systemPrompt.{method} is not exposed"))),
            }
        } else if name == "llm" {
            let service = self
                .ctx
                .get::<LlmRuntime>()
                .ok_or_else(|| js_error("llm service not available"))?;
            match method {
                "listProviders" => serde_json::to_value(service.list_providers())
                    .map_err(|error| js_error(&error.to_string()))?,
                "retryPolicyFor" => {
                    let provider = positional
                        .first()
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    serde_json::to_value(service.retry_policy_for(provider))
                        .map_err(|error| js_error(&error.to_string()))?
                }
                _ => return Err(js_error(&format!("llm.{method} is not exposed"))),
            }
        } else if name == "storage" {
            let service = self
                .ctx
                .get::<StorageJsonService>()
                .ok_or_else(|| js_error("storage service not available"))?;
            let domain = positional
                .first()
                .and_then(Value::as_str)
                .unwrap_or_default();
            match method {
                "readDomain" => service
                    .read_domain::<Value>(domain)
                    .map_err(|error| js_error(&error.to_string()))?
                    .unwrap_or(Value::Null),
                "writeDomain" => {
                    let value = positional.get(1).cloned().unwrap_or(Value::Null);
                    service
                        .write_domain(domain, &value)
                        .map_err(|error| js_error(&error.to_string()))?;
                    Value::Null
                }
                "readRecord" => {
                    let key = positional
                        .get(1)
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    service
                        .read_record::<Value>(domain, key)
                        .map_err(|error| js_error(&error.to_string()))?
                        .unwrap_or(Value::Null)
                }
                "writeRecord" => {
                    let key = positional
                        .get(1)
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let value = positional.get(2).cloned().unwrap_or(Value::Null);
                    service
                        .write_record(domain, key, &value)
                        .map_err(|error| js_error(&error.to_string()))?;
                    Value::Null
                }
                "deleteRecord" => {
                    let key = positional
                        .get(1)
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    service
                        .delete_record(domain, key)
                        .map_err(|error| js_error(&error.to_string()))?;
                    Value::Null
                }
                _ => return Err(js_error(&format!("storage.{method} is not exposed"))),
            }
        } else if name == "workspaceRegistry" || name == "workspaces" {
            let service = self
                .ctx
                .get::<WorkspaceRegistryService>()
                .ok_or_else(|| js_error("workspaceRegistry service not available"))?;
            match method {
                "list" => serde_json::to_value(service.list())
                    .map_err(|error| js_error(&error.to_string()))?,
                "get" => {
                    let id = positional
                        .first()
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    serde_json::to_value(service.get(id))
                        .map_err(|error| js_error(&error.to_string()))?
                }
                _ => return Err(js_error(&format!("{name}.{method} is not exposed"))),
            }
        } else if name == "skills" {
            let service = self
                .ctx
                .get::<SkillService>()
                .ok_or_else(|| js_error("skills service not available"))?;
            match method {
                "list" => serde_json::to_value(service.list())
                    .map_err(|error| js_error(&error.to_string()))?,
                "get" => {
                    let skill_name = positional
                        .first()
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    serde_json::to_value(service.get(skill_name))
                        .map_err(|error| js_error(&error.to_string()))?
                }
                _ => return Err(js_error(&format!("skills.{method} is not exposed"))),
            }
        } else if name == "credentials" {
            let service = self
                .ctx
                .get::<CredentialsService>()
                .ok_or_else(|| js_error("credentials service not available"))?;
            match method {
                "has" => {
                    let key = positional
                        .first()
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    json!(service.read_record(key).is_some())
                }
                "describe" => {
                    let ref_name = positional
                        .first()
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    serde_json::to_value(service.describe(ref_name))
                        .map_err(|error| js_error(&error.to_string()))?
                }
                _ => return Err(js_error(&format!("credentials.{method} is not exposed"))),
            }
        } else if name == "sessions" {
            let service = self
                .ctx
                .get::<SessionStore>()
                .ok_or_else(|| js_error("sessions service not available"))?;
            match method {
                "list" => Value::Array(
                    service
                        .list()
                        .into_iter()
                        .map(|session| {
                            json!({
                                "id": session.id().to_string(),
                                "seq": session.seq(),
                                "header": session.header(),
                            })
                        })
                        .collect(),
                ),
                "get" => {
                    let id = positional
                        .first()
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    match service.get(&dsh_util::SessionId::new(id)) {
                        Some(session) => json!({
                            "id": session.id().to_string(),
                            "seq": session.seq(),
                            "header": session.header(),
                        }),
                        None => Value::Null,
                    }
                }
                "events" => {
                    let id = positional
                        .first()
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let start_seq = positional.get(1).and_then(Value::as_u64).unwrap_or(0);
                    let session = service
                        .get(&dsh_util::SessionId::new(id))
                        .ok_or_else(|| js_error(&format!("session {id:?} not found")))?;
                    serde_json::to_value(session.events_from(start_seq))
                        .map_err(|error| js_error(&error.to_string()))?
                }
                "messages" => {
                    let id = positional
                        .first()
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let session = service
                        .get(&dsh_util::SessionId::new(id))
                        .ok_or_else(|| js_error(&format!("session {id:?} not found")))?;
                    serde_json::to_value(session.derive_messages())
                        .map_err(|error| js_error(&error.to_string()))?
                }
                _ => return Err(js_error(&format!("sessions.{method} is not exposed"))),
            }
        } else if name == "fs" {
            let service = self
                .ctx
                .get::<FsLocalService>()
                .ok_or_else(|| js_error("fs service not available"))?;
            let sid = positional
                .first()
                .and_then(Value::as_str)
                .unwrap_or_default();
            match method {
                "resolveCwd" => json!(
                    service
                        .resolve_cwd(&dsh_util::SessionId::new(sid))
                        .to_string_lossy()
                ),
                "resolvePath" => {
                    let raw = positional
                        .get(1)
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let resolved = service
                        .resolve_path(&dsh_util::SessionId::new(sid), raw)
                        .map_err(|error| js_error(&error.to_string()))?;
                    json!(resolved.to_string_lossy())
                }
                _ => return Err(js_error(&format!("fs.{method} is not exposed"))),
            }
        } else if name == "attachments" {
            let service = self
                .ctx
                .get::<AttachmentStore>()
                .ok_or_else(|| js_error("attachments service not available"))?;
            match method {
                "imageLimits" => {
                    let limits = ImageAttachmentLimits::default();
                    json!({
                        "maxImageBytes": limits.max_image_bytes,
                        "maxImagesPerMessage": limits.max_images_per_message,
                        "maxMessageImageBytes": limits.max_message_image_bytes,
                        "maxImagePixels": limits.max_image_pixels,
                        "maxImageDimension": limits.max_image_dimension,
                        "mediaTypes": limits.media_types,
                    })
                }
                "readImageMeta" => {
                    let ref_val = positional.first().unwrap_or(&Value::Null);
                    let stored = service
                        .read_image_value(ref_val)
                        .map_err(|error| js_error(&error.to_string()))?;
                    serde_json::to_value(stored.image_ref)
                        .map_err(|error| js_error(&error.to_string()))?
                }
                _ => return Err(js_error(&format!("attachments.{method} is not exposed"))),
            }
        } else if name == "agentPresets" {
            let service = self
                .ctx
                .get::<AgentPresetRegistry>()
                .ok_or_else(|| js_error("agentPresets service not available"))?;
            let id = args
                .as_array()
                .and_then(|args| args.first())
                .and_then(Value::as_str)
                .unwrap_or_default();
            match method {
                "list" => serde_json::to_value(service.list_roster())
                    .map_err(|error| js_error(&error.to_string()))?,
                "get" => serde_json::to_value(service.get_definition(id))
                    .map_err(|error| js_error(&error.to_string()))?,
                "effectiveDefaultId" => json!(service.effective_default_id()),
                _ => return Err(js_error(&format!("agentPresets.{method} is not exposed"))),
            }
        } else if name == "permissionPresets" {
            let service = self
                .ctx
                .get::<PermissionPresetsService>()
                .ok_or_else(|| js_error("permissionPresets service not available"))?;
            let id = args
                .as_array()
                .and_then(|args| args.first())
                .and_then(Value::as_str)
                .unwrap_or_default();
            match method {
                "list" => serde_json::to_value(service.list())
                    .map_err(|error| js_error(&error.to_string()))?,
                "get" => serde_json::to_value(service.get(id))
                    .map_err(|error| js_error(&error.to_string()))?,
                "defaultPresetName" => serde_json::to_value(service.default_preset_name())
                    .map_err(|error| js_error(&error.to_string()))?,
                _ => {
                    return Err(js_error(&format!(
                        "permissionPresets.{method} is not exposed"
                    )));
                }
            }
        } else if let Some(value) = self
            .ctx
            .get_named(name)
            .and_then(|service| service.downcast::<Value>().ok())
        {
            // A JSON-only service has no typed methods here; upstream plugins
            // reach the real object. Expose an explicit read-only view instead of
            // returning the whole value for every method name.
            match method {
                "value" => (*value).clone(),
                "get" => {
                    let key = positional
                        .first()
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    value.get(key).cloned().unwrap_or(Value::Null)
                }
                "has" => {
                    let key = positional
                        .first()
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    json!(value.get(key).is_some())
                }
                "keys" => match &*value {
                    Value::Object(map) => json!(map.keys().cloned().collect::<Vec<_>>()),
                    Value::Array(items) => json!((0..items.len()).collect::<Vec<_>>()),
                    _ => json!([]),
                },
                "list" => match &*value {
                    Value::Array(items) => Value::Array(items.clone()),
                    _ => json!([]),
                },
                _ => {
                    return Err(js_error(&format!(
                        "{name}.{method} is not exposed; a data service here is read-only and answers value/get/has/keys/list"
                    )));
                }
            }
        } else {
            return Err(js_error(&format!(
                "service {name} has no dynamic Cordis bridge"
            )));
        };
        Ok(result.to_string())
    }

    async fn service_call_async(
        &self,
        name: &str,
        method: &str,
        raw: String,
    ) -> rquickjs::Result<String> {
        let args: Value =
            serde_json::from_str(&raw).map_err(|error| js_error(&error.to_string()))?;
        let positional: Vec<Value> = args.as_array().cloned().unwrap_or_default();
        let result = if name == "mcpManager" {
            let service = self
                .ctx
                .get::<McpManagerService>()
                .ok_or_else(|| js_error("mcpManager service not available"))?;
            match method {
                "listServers" => serde_json::to_value(service.list_servers().await)
                    .map_err(|error| js_error(&error.to_string()))?,
                "status" => {
                    let server = positional
                        .first()
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let found = service
                        .list_servers()
                        .await
                        .into_iter()
                        .find(|status| status.name == server);
                    serde_json::to_value(found).map_err(|error| js_error(&error.to_string()))?
                }
                "reconnect" => {
                    let server = positional
                        .first()
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let status = service
                        .reconnect_server(server)
                        .await
                        .map_err(|error| js_error(&error.to_string()))?;
                    serde_json::to_value(status).map_err(|error| js_error(&error.to_string()))?
                }
                _ => return Err(js_error(&format!("mcpManager.{method} is not exposed"))),
            }
        } else if name == "sessions" {
            let service = self
                .ctx
                .get::<SessionStore>()
                .ok_or_else(|| js_error("sessions service not available"))?;
            let id = positional
                .first()
                .and_then(Value::as_str)
                .unwrap_or_default();
            match method {
                "resume" => {
                    let cwd = positional.get(1).and_then(Value::as_str);
                    let session = service
                        .resume(&dsh_util::SessionId::new(id), cwd)
                        .await
                        .map_err(|error| js_error(&error.to_string()))?;
                    json!({
                        "id": session.id().to_string(),
                        "seq": session.seq(),
                        "header": session.header(),
                    })
                }
                "flush" => {
                    service
                        .flush(&dsh_util::SessionId::new(id))
                        .await
                        .map_err(|error| js_error(&error.to_string()))?;
                    Value::Null
                }
                _ => return Err(js_error(&format!("sessions.{method} is not exposed"))),
            }
        } else if name == "tools" {
            let service = self
                .ctx
                .get::<ToolsService>()
                .ok_or_else(|| js_error("tools service not available"))?;
            match method {
                "execute" => {
                    let tool_name = positional
                        .first()
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string();
                    let arguments = positional.get(1).cloned().unwrap_or_else(|| json!({}));
                    let sid = positional
                        .get(2)
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let exec = ToolExecution {
                        call_id: dsh_util::ToolCallId::new(format!(
                            "dyn_{}",
                            dsh_util::random_uuid()
                        )),
                        name: tool_name,
                        raw_arguments: arguments.to_string(),
                        arguments,
                        session_id: dsh_util::SessionId::new(sid),
                        cancel: self.cancel.clone(),
                        ..ToolExecution::default()
                    };
                    let res = service.execute_one(exec).await;
                    json!({
                        "callId": res.call_id.as_str(),
                        "content": res.content,
                        "isError": res.is_error,
                    })
                }
                _ => return Err(js_error(&format!("tools.{method} is not exposed"))),
            }
        } else {
            return Err(js_error(&format!(
                "service {name}.{method} has no async Cordis bridge"
            )));
        };
        Ok(result.to_string())
    }

    fn register_tool(&self, raw: String, callback_id: String) -> anyhow::Result<String> {
        let spec: Value = serde_json::from_str(&raw)?;
        let schema = ToolSchema {
            output: None,
            defer_loading: spec.get("deferLoading").and_then(Value::as_bool),
            name: spec
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            description: spec
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            parameters: spec
                .get("parameters")
                .cloned()
                .unwrap_or_else(|| json!({ "type": "object" })),
        };
        if schema.name.is_empty() {
            anyhow::bail!("dynamic tool name must not be empty");
        }
        let tools = self
            .ctx
            .get::<ToolsService>()
            .ok_or_else(|| anyhow::anyhow!("tools service not available"))?;
        let disposer = tools.register(Arc::new(DynamicTool {
            schema,
            tx: self.cmd_tx.clone(),
            callback_id: callback_id.clone(),
        }));
        self.tool_disposers
            .lock()
            .insert(callback_id.clone(), disposer);
        Ok(callback_id)
    }
}

async fn dispose_actor(js: &AsyncContext, qjs: &AsyncRuntime, state: Arc<ActorState>) {
    let cleanup_ids: Vec<String> = state
        .callbacks
        .lock()
        .iter()
        .filter(|(_, meta)| matches!(meta.kind, CallbackKind::Cleanup))
        .map(|(id, _)| id.clone())
        .collect();
    for id in cleanup_ids {
        let _ = invoke(js, Arc::clone(&state), &id, Value::Null).await;
    }
    let _ = js.async_with(async |ctx| {
        ctx.eval::<(), _>("for (const key of Object.getOwnPropertyNames(globalThis)) { if (key.startsWith('__cordis_') || key === 'harness') delete globalThis[key]; }")
    }).await;
    state.plugin.lock().take();
    qjs.run_gc().await;
    dispose_state(&state);
}

fn dispose_state(state: &ActorState) {
    state.cancel.cancel();
    for disposer in std::mem::take(&mut *state.disposers.lock())
        .into_iter()
        .rev()
    {
        disposer.dispose();
    }
    for map in [
        &state.provided,
        &state.event_disposers,
        &state.timer_disposers,
        &state.tool_disposers,
    ] {
        for (_, disposer) in std::mem::take(&mut *map.lock()) {
            disposer.dispose();
        }
    }
    state.callbacks.lock().clear();
    state.handlers.lock().clear();
    state.handler_names.lock().clear();
    state.ctx.dispose();
}

struct DynamicTool {
    schema: ToolSchema,
    tx: mpsc::UnboundedSender<Command>,
    callback_id: String,
}

impl ToolDefinition for DynamicTool {
    fn schema(&self) -> ToolSchema {
        self.schema.clone()
    }
    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let (reply, rx) = oneshot::channel();
            if self
                .tx
                .send(Command::Invoke {
                    id: self.callback_id.clone(),
                    payload: exec.arguments.clone(),
                    reply,
                })
                .is_err()
            {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "dynamic plugin stopped",
                );
            }
            match rx.await {
                Ok(Ok(Value::String(text))) => {
                    ToolExecutionResult::ok_text(exec.call_id.clone(), text)
                }
                Ok(Ok(value)) => {
                    ToolExecutionResult::ok_text(exec.call_id.clone(), value.to_string())
                }
                Ok(Err(error)) => {
                    ToolExecutionResult::err_text(exec.call_id.clone(), error.to_string())
                }
                Err(_) => {
                    ToolExecutionResult::err_text(exec.call_id.clone(), "dynamic plugin stopped")
                }
            }
        })
    }
}

fn caught_message(ctx: &Ctx<'_>, error: &rquickjs::Error) -> String {
    let caught = ctx.catch();
    caught
        .as_string()
        .and_then(|string| string.to_string().ok())
        .or_else(|| {
            caught
                .as_object()
                .and_then(|object| object.get::<_, String>("message").ok())
        })
        .unwrap_or_else(|| error.to_string())
}

fn js_error(message: &str) -> rquickjs::Error {
    rquickjs::Error::FromJs {
        from: "Host",
        to: "JavaScript",
        message: Some(message.to_string()),
    }
}

const BRIDGE_PREAMBLE: &str = r#"
globalThis.__cordis_callbacks = globalThis.__cordis_callbacks || {};
globalThis.__cordis_invoke = async (id, payload) => {
    const callback = globalThis.__cordis_callbacks[id];
    if (typeof callback !== 'function') return JSON.stringify({ __cordisError: 'callback is no longer registered: ' + id + '; keys=' + Object.keys(globalThis.__cordis_callbacks).join(',') });
    try {
        const value = await callback(JSON.parse(payload));
        return value === undefined ? null : JSON.stringify(value);
    } catch (error) {
        return JSON.stringify({ __cordisError: (error && error.message ? error.message : String(error)) + (error && error.stack ? '\n' + error.stack : '') });
    }
};
globalThis.__cordis_dispose_callback = (id) => {
    delete globalThis.__cordis_callbacks[id];
    globalThis.__cordis_uncallback(id);
};
"#;

const FACADE_PREAMBLE: &str = r#"
(() => {
    const declared = new Set(JSON.parse(globalThis.__cordis_declared || '[]'));
    const verbs = new Set(['effect', 'on', 'once', 'provide', 'timeout', 'interval', 'setTimeout', 'setInterval', 'throttle', 'debounce']);
    const timers = new Set(['timeout', 'interval', 'setTimeout', 'setInterval', 'throttle', 'debounce']);
    const callback = (kind, fn) => {
        const id = globalThis.__cordis_next_callback();
        globalThis.__cordis_callbacks[id] = fn;
        globalThis.__cordis_callback(id, kind);
        return id;
    };
    const service = (name, requireDeclaration) => {
        if (requireDeclaration && !declared.has(name)) {
            if (globalThis.__cordis_service_exists(name)) throw new Error('service "' + name + '" is not injected. Declare it in inject so cordis can park this package when the provider goes away.');
            throw new Error('sandbox ctx does not expose "' + name + '". Framework internals are withheld by design.');
        }
        if (!globalThis.__cordis_service_exists(name)) return undefined;
        const asyncMethods = {
            mcpManager: new Set(['listServers', 'status', 'reconnect']),
            sessions: new Set(['resume', 'flush']),
            tools: new Set(['execute']),
        };
        return new Proxy({}, {
            get(_, method) {
                const key = String(method);
                if (asyncMethods[name]?.has(key)) {
                    return async (...args) => JSON.parse(await globalThis.__cordis_service_call_async(name, key, JSON.stringify(args)));
                }
                return (...args) => JSON.parse(globalThis.__cordis_service_call(name, key, JSON.stringify(args)));
            },
            set() { throw new Error('sandbox service views are read-only'); }
        });
    };
    const tools = {
        register(tool, execute) {
            const handler = typeof execute === 'function' ? execute : tool.execute;
            if (typeof handler !== 'function') throw new Error('ctx.tools.register needs a ToolDefinition with execute(ctx, args) or a second handler function');
            const spec = typeof execute === 'function' ? { ...tool, execute: undefined } : tool;
            const id = callback('tool', handler);
            globalThis.__cordis_tools_register(JSON.stringify(spec), id);
            return () => { globalThis.__cordis_tools_unregister(id); globalThis.__cordis_dispose_callback(id); };
        },
        schemas: () => service('tools', false).schemas(),
        get: (name) => service('tools', false).get(name),
        execute: (name, args, sessionId) => service('tools', false).execute(name, args, sessionId),
    };
    const ctx = new Proxy({}, {
        get(_, prop) {
            if (prop === 'tools') return tools;
            if (prop === 'get') return (name) => String(name) === 'tools' ? tools : service(String(name), false);
            if (verbs.has(prop)) {
                return (...args) => {
                    if (timers.has(prop) && !declared.has('timer')) throw new Error('service "timer" is not injected');
                    if (prop === 'on' || prop === 'once') {
                        const once = prop === 'once';
                        const id = callback(once ? 'once' : 'event', args[1]);
                        globalThis.__cordis_on(String(args[0]), once, id);
                        return () => globalThis.__cordis_dispose_callback(id);
                    }
                    if (prop === 'provide') {
                        const id = globalThis.__cordis_provide(String(args[0]), JSON.stringify(args[1]));
                        return () => globalThis.__cordis_unprovide(id);
                    }
                    if (prop === 'effect') {
                        const cleanup = args[0]();
                        const cleanupId = typeof cleanup === 'function' ? callback('cleanup', cleanup) : null;
                        return () => { if (cleanupId) { globalThis.__cordis_invoke(cleanupId, 'null'); globalThis.__cordis_dispose_callback(cleanupId); } };
                    }
                    if (prop === 'throttle' || prop === 'debounce') {
                        const fn = args[0];
                        const delay = Number(args[1] || 0);
                        const noTrailing = !!args[2];
                        let timerId = null;
                        let lastCall = -Infinity;
                        let disposed = false;
                        const clear = () => { if (timerId) { globalThis.__cordis_dispose_callback(timerId); timerId = null; } };
                        const schedule = (fn, wait) => { clear(); const id = callback('timer', fn); timerId = globalThis.__cordis_timer('timeout', wait, wait, id); };
                        const dispose = ctx.effect(() => () => { disposed = true; clear(); });
                        const wrapper = (...values) => {
                            if (disposed) return;
                            clear();
                            if (prop === 'debounce') {
                                schedule(() => fn(...values), delay);
                                return;
                            }
                            const now = Date.now();
                            const remaining = delay - now + lastCall;
                            if (remaining <= 0) {
                                lastCall = now;
                                fn(...values);
                            } else if (!noTrailing) {
                                schedule(() => { lastCall = Date.now(); fn(...values); }, remaining);
                            }
                        };
                        wrapper.dispose = dispose;
                        return wrapper;
                    }
                    if ((prop === 'timeout' || prop === 'setTimeout') && typeof args[0] === 'number') {
                        const delay = Number(args[0]);
                        return new Promise((resolve) => {
                            const id = callback('timer', resolve);
                            globalThis.__cordis_timer(prop, delay, delay, id);
                        });
                    }
                    const id = callback('timer', args[0]);
                    const timerId = globalThis.__cordis_timer(prop, Number(args[1] || 0), Number(args[2] || args[1] || 0), id);
                    return () => globalThis.__cordis_dispose_callback(timerId);
                };
            }
            return service(String(prop), true);
        },
        set(_, prop) { throw new Error('sandbox ctx is read-only; cannot assign "' + String(prop) + '"'); },
        has(_, prop) { return prop === 'tools' || prop === 'get' || (verbs.has(prop) && (!timers.has(prop) || declared.has('timer'))) || declared.has(prop); }
    });
    globalThis.__cordis_ctx = ctx;
    const marker = Symbol('cordis-host-runner.dynamic-tool');
    globalThis.harness = {
        defineTool(definition) { return { ...definition, [marker]: true, execute: definition.execute }; },
        registerTool(tool) { if (!tool || !tool[marker]) throw new Error('harness.registerTool only accepts harness.defineTool output'); return tools.register(tool); },
        handle(method, fn) { const id = callback('handler', fn); globalThis.__cordis_handle(String(method), id); return () => globalThis.__cordis_dispose_callback(id); }
    };
})();
"#;
