//! Scoped tool registry and guarded execution pipeline (`ctx.tools`),
//! aligned with `@deepseek-ai/dsh-tools`.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Disposer, Plugin, ScopeId};
use dsh_llm::{ContentBlock, ToolSchema};
use dsh_util::{SessionId, ToolCallId};
use futures::stream::{FuturesUnordered, StreamExt};
use parking_lot::RwLock;
use serde::Serialize;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone)]
pub struct ToolExecution {
    pub call_id: ToolCallId,
    pub name: String,
    pub raw_arguments: String,
    pub arguments: Value,
    pub session_id: SessionId,
    pub scope: Option<ScopeId>,
    pub cancel: CancellationToken,
    pub model_provider: Option<String>,
    pub model_name: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ToolExecutionBatch {
    pub calls: Vec<ToolExecution>,
    pub max_parallel_tool_calls: Option<f64>,
}

#[derive(Debug, Clone)]
pub struct ToolExecutionResult {
    pub call_id: ToolCallId,
    pub content: Vec<ContentBlock>,
    pub is_error: bool,
    pub meta: Option<Value>,
}

impl ToolExecutionResult {
    pub fn ok_text(call_id: ToolCallId, text: impl Into<String>) -> Self {
        Self {
            call_id,
            content: vec![ContentBlock::Text { text: text.into() }],
            is_error: false,
            meta: None,
        }
    }

    pub fn ok_text_with_meta(call_id: ToolCallId, text: impl Into<String>, meta: Value) -> Self {
        Self {
            call_id,
            content: vec![ContentBlock::Text { text: text.into() }],
            is_error: false,
            meta: Some(meta),
        }
    }

    pub fn try_ok_json_compact<T: Serialize>(
        call_id: ToolCallId,
        value: &T,
    ) -> Result<Self, serde_json::Error> {
        Ok(Self::ok_text(call_id, serde_json::to_string(value)?))
    }

    pub fn err_text(call_id: ToolCallId, text: impl Into<String>) -> Self {
        Self {
            call_id,
            content: vec![ContentBlock::Text { text: text.into() }],
            is_error: true,
            meta: None,
        }
    }

    pub fn err_structured(
        call_id: ToolCallId,
        code: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            call_id,
            content: vec![ContentBlock::Text {
                text: message.into(),
            }],
            is_error: true,
            meta: Some(serde_json::json!({ "code": code.into() })),
        }
    }
}

#[derive(Debug, Clone)]
pub enum PreToolDecision {
    Allow,
    Deny { reason: String },
    Cancel,
}

#[derive(Debug, Clone)]
pub enum PostToolDecision {
    Accept(ToolExecutionResult),
    Replace(ToolExecutionResult),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolExecutionMode {
    Parallel,
    Exclusive,
}

pub trait ToolDefinition: Send + Sync + 'static {
    fn schema(&self) -> ToolSchema;

    /// Optional cooperative timeout budget in milliseconds, enforced by
    /// `dsh-timeout-policy` when mounted on `tools/execute`.
    fn timeout_ms(&self) -> Option<u64> {
        None
    }

    fn is_concurrency_safe(&self, _args: &Value) -> Option<bool> {
        None
    }

    fn result_value(&self, _result: &ToolExecutionResult) -> Option<Value> {
        None
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult>;
}

pub type ToolVisibility = Arc<dyn Fn(&SessionId) -> bool + Send + Sync>;

struct RegisteredTool {
    definition: Arc<dyn ToolDefinition>,
    visible: Option<ToolVisibility>,
}

pub struct PreparedTool {
    pub exec: ToolExecution,
    pub scoped_ctx: Context,
    pub tool: Option<Arc<dyn ToolDefinition>>,
    pub pre_result: Option<ToolExecutionResult>,
}

pub struct ToolsService {
    ctx: Context,
    tools: RwLock<HashMap<String, RegisteredTool>>,
}

impl ToolsService {
    pub fn new(ctx: Context) -> Arc<Self> {
        let svc = Arc::new(Self {
            ctx: ctx.clone(),
            tools: RwLock::new(HashMap::new()),
        });
        ctx.provide_named("tools", Arc::clone(&svc));
        svc
    }

    pub fn register(&self, tool: Arc<dyn ToolDefinition>) -> Disposer {
        self.register_with_visibility(tool, None)
    }

    pub fn register_when<F>(&self, tool: Arc<dyn ToolDefinition>, visible: F) -> Disposer
    where
        F: Fn(&SessionId) -> bool + Send + Sync + 'static,
    {
        self.register_with_visibility(tool, Some(Arc::new(visible)))
    }

    fn register_with_visibility(
        &self,
        tool: Arc<dyn ToolDefinition>,
        visible: Option<ToolVisibility>,
    ) -> Disposer {
        let name = tool.schema().name;
        self.tools.write().insert(
            name.clone(),
            RegisteredTool {
                definition: tool,
                visible,
            },
        );
        self.ctx.emit("tools/change", &());
        let ctx = self.ctx.clone();
        Disposer::new(move || {
            if let Some(svc) = ctx.get::<ToolsService>() {
                svc.tools.write().remove(&name);
                ctx.emit("tools/change", &());
            }
        })
    }

    pub fn get(&self, name: &str) -> Option<Arc<dyn ToolDefinition>> {
        self.tools
            .read()
            .get(name)
            .map(|entry| Arc::clone(&entry.definition))
    }

    pub fn schemas(&self) -> Vec<ToolSchema> {
        let mut list: Vec<ToolSchema> = self
            .tools
            .read()
            .values()
            .map(|entry| entry.definition.schema())
            .collect();
        list.sort_by(|a, b| a.name.cmp(&b.name));
        list
    }

    pub fn schemas_for_session(&self, session_id: &SessionId) -> Vec<ToolSchema> {
        let mut list: Vec<ToolSchema> = self
            .tools
            .read()
            .values()
            .filter(|entry| {
                entry
                    .visible
                    .as_ref()
                    .is_none_or(|visible| visible(session_id))
            })
            .map(|entry| entry.definition.schema())
            .collect();
        list.sort_by(|a, b| a.name.cmp(&b.name));
        list
    }

    pub fn execution_mode(&self, name: &str, args: &Value) -> ToolExecutionMode {
        let Some(tool) = self.get(name) else {
            return ToolExecutionMode::Exclusive;
        };
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            tool.is_concurrency_safe(args)
        })) {
            Ok(Some(true)) => ToolExecutionMode::Parallel,
            _ => ToolExecutionMode::Exclusive,
        }
    }

    pub async fn prepare(&self, exec: ToolExecution) -> PreparedTool {
        let visible = self
            .tools
            .read()
            .get(&exec.name)
            .map(|entry| {
                entry
                    .visible
                    .as_ref()
                    .is_none_or(|visible| visible(&exec.session_id))
            })
            .unwrap_or(false);
        if !visible {
            let call_id = exec.call_id.clone();
            let name = exec.name.clone();
            return PreparedTool {
                exec,
                scoped_ctx: self.ctx.clone(),
                tool: None,
                pre_result: Some(ToolExecutionResult::err_text(
                    call_id,
                    format!("Unknown tool {name:?}"),
                )),
            };
        }
        let scoped_ctx = match exec.scope {
            Some(scope) => self.ctx.with_scope(scope),
            None => self.ctx.clone(),
        };
        let pre = scoped_ctx
            .waterfall("tools/pre-execute", exec.clone(), |_| {
                Box::pin(async { PreToolDecision::Allow })
            })
            .await;
        let pre_result = match pre {
            PreToolDecision::Allow => None,
            PreToolDecision::Deny { reason } => Some(ToolExecutionResult::err_text(
                exec.call_id.clone(),
                format!("Tool call denied: {reason}"),
            )),
            PreToolDecision::Cancel => Some(ToolExecutionResult::err_text(
                exec.call_id.clone(),
                "Tool call cancelled",
            )),
        };
        let tool = self.get(&exec.name);
        PreparedTool {
            exec,
            scoped_ctx,
            tool,
            pre_result,
        }
    }

    pub async fn dispatch(&self, prepared: &PreparedTool) -> ToolExecutionResult {
        if let Some(result) = &prepared.pre_result {
            return result.clone();
        }
        let Some(tool) = &prepared.tool else {
            return ToolExecutionResult::err_text(
                prepared.exec.call_id.clone(),
                format!("Unknown tool {:?}", prepared.exec.name),
            );
        };
        let scoped_ctx = prepared.scoped_ctx.clone();
        let tool = Arc::clone(tool);
        scoped_ctx
            .waterfall("tools/execute", prepared.exec.clone(), move |exec| {
                Box::pin(async move { tool.execute(&exec).await })
            })
            .await
    }

    pub async fn settle(
        &self,
        prepared: PreparedTool,
        raw_result: ToolExecutionResult,
    ) -> ToolExecutionResult {
        self.settle_with_value(prepared, raw_result).await.0
    }

    pub async fn settle_with_value(
        &self,
        prepared: PreparedTool,
        raw_result: ToolExecutionResult,
    ) -> (ToolExecutionResult, Option<Value>) {
        let tool = prepared.tool.clone();
        let post = prepared
                .scoped_ctx
                .waterfall(
                    "tools/post-execute",
                    (prepared.exec.clone(), raw_result.clone()),
                    |(_, result)| Box::pin(async move { PostToolDecision::Accept(result) }),
                )
                .await;
        let final_result = match post {
            PostToolDecision::Accept(result) | PostToolDecision::Replace(result) => result,
        };
        let value = if prepared.pre_result.is_none() {
            tool.as_ref()
                .and_then(|tool| tool.result_value(&final_result))
        } else {
            None
        };
        prepared
            .scoped_ctx
            .emit("tools/result", &(prepared.exec, final_result.clone()));
        (final_result, value)
    }

    pub async fn execute_one(&self, exec: ToolExecution) -> ToolExecutionResult {
        let call_id = exec.call_id.clone();
        let prepared = self.prepare(exec).await;
        if prepared.pre_result.is_some() {
            let result = prepared.pre_result.clone().unwrap();
            return self.settle(prepared, result).await;
        }
        let mut raw = self.dispatch(&prepared).await;
        if raw.call_id != call_id {
            raw.call_id = call_id;
        }
        self.settle(prepared, raw).await
    }

    pub async fn execute_batch(
        &self,
        batch: ToolExecutionBatch,
        configured_max_parallel_tool_calls: usize,
    ) -> Vec<ToolExecutionResult> {
        execute_scheduled_batch(self, batch, configured_max_parallel_tool_calls, |call| async move {
            self.execute_one(call).await
        }).await
    }
}

pub fn resolve_parallel_limit(configured: usize, override_value: Option<f64>) -> Result<usize, String> {
    let value = override_value.unwrap_or(configured as f64);
    if !value.is_finite() || value < 1.0 || value.fract() != 0.0 || value > usize::MAX as f64 {
        return Err("maxParallelToolCalls must be a positive integer".into());
    }
    Ok(value as usize)
}

pub async fn execute_scheduled_batch<F, Fut>(
    tools: &ToolsService,
    batch: ToolExecutionBatch,
    configured_max_parallel_tool_calls: usize,
    execute: F,
) -> Vec<ToolExecutionResult>
where
    F: Fn(ToolExecution) -> Fut + Send + Sync,
    Fut: Future<Output = ToolExecutionResult> + Send,
{
    let limit = match resolve_parallel_limit(configured_max_parallel_tool_calls, batch.max_parallel_tool_calls) {
        Ok(limit) => limit,
        Err(message) => return batch.calls.into_iter().map(|call| ToolExecutionResult::err_text(call.call_id, message.clone())).collect(),
    };
    let mut results = Vec::with_capacity(batch.calls.len());
    let mut remaining = batch.calls.into_iter().peekable();
    while let Some(first) = remaining.next() {
        if tools.execution_mode(&first.name, &first.arguments) == ToolExecutionMode::Exclusive {
            results.push(execute(first).await);
            continue;
        }
        let mut group = vec![first];
        while let Some(next) = remaining.peek() {
            if tools.execution_mode(&next.name, &next.arguments) != ToolExecutionMode::Parallel {
                break;
            }
            group.push(remaining.next().expect("peeked call exists"));
        }
        let execute = &execute;
        let mut pending = group.into_iter().enumerate();
        let mut in_flight: FuturesUnordered<BoxFuture<'_, (usize, ToolExecutionResult)>> = FuturesUnordered::new();
        let mut ordered = Vec::new();
        while in_flight.len() < limit {
            let Some((index, call)) = pending.next() else { break };
            in_flight.push(Box::pin(async move { (index, execute(call).await) }));
        }
        ordered.resize_with(pending.len() + in_flight.len(), || None);
        while let Some((index, result)) = in_flight.next().await {
            ordered[index] = Some(result);
            if let Some((next_index, call)) = pending.next() {
                in_flight.push(Box::pin(async move { (next_index, execute(call).await) }));
            }
        }
        results.extend(ordered.into_iter().map(|result| result.expect("scheduled call completed")));
    }
    results
}

/// Model-facing tool schema projection & batch scheduler strategy (`ToolExecutor`).
pub trait ToolExecutor: Send + Sync + 'static {
    fn name(&self) -> &str;

    fn describe(&self, visible_tools: &[ToolSchema]) -> Vec<ToolSchema>;

    fn prompt_sections(&self, visible_tools: &[ToolSchema]) -> Vec<(String, i32, String)> {
        let _ = visible_tools;
        Vec::new()
    }

    fn execute_batch<'a>(
        &'a self,
        tools_svc: &'a ToolsService,
        batch: ToolExecutionBatch,
        configured_max_parallel_tool_calls: usize,
    ) -> BoxFuture<'a, Vec<ToolExecutionResult>>;
}

/// Sized wrapper around `Arc<dyn ToolExecutor>` stored in Cordis under `"toolExecutor"`.
#[derive(Clone)]
pub struct ToolExecutorHandle(pub Arc<dyn ToolExecutor>);

pub fn register_tool_executor(ctx: &Context, executor: Arc<dyn ToolExecutor>) -> Disposer {
    let handle = Arc::new(ToolExecutorHandle(executor));
    ctx.provide_named("toolExecutor", handle);
    let ctx_c = ctx.clone();
    Disposer::new(move || {
        let _ = &ctx_c;
    })
}

pub fn get_tool_executor(ctx: &Context) -> Arc<dyn ToolExecutor> {
    if let Some(h) = ctx.get::<ToolExecutorHandle>() {
        Arc::clone(&h.0)
    } else {
        Arc::new(NativeToolExecutor)
    }
}

/// Default executor exposing all registered tools directly.
pub struct NativeToolExecutor;

impl ToolExecutor for NativeToolExecutor {
    fn name(&self) -> &str {
        "native"
    }

    fn describe(&self, visible_tools: &[ToolSchema]) -> Vec<ToolSchema> {
        visible_tools.to_vec()
    }

    fn execute_batch<'a>(
        &'a self,
        tools_svc: &'a ToolsService,
        batch: ToolExecutionBatch,
        configured_max_parallel_tool_calls: usize,
    ) -> BoxFuture<'a, Vec<ToolExecutionResult>> {
        Box::pin(async move { tools_svc.execute_batch(batch, configured_max_parallel_tool_calls).await })
    }
}

pub struct NativeToolExecutorPlugin;

impl Plugin for NativeToolExecutorPlugin {
    fn name(&self) -> &'static str {
        "tool-executor-native"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["tools"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let d = register_tool_executor(ctx, Arc::new(NativeToolExecutor));
            ctx.fiber().add_disposer(d);
            Ok(())
        })
    }
}

pub struct ToolsPlugin;

impl Plugin for ToolsPlugin {
    fn name(&self) -> &'static str {
        "tools"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            ToolsService::new(ctx.clone());
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_cordis::EventOptions;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::sync::Notify;

    struct EchoTool;
    impl ToolDefinition for EchoTool {
        fn schema(&self) -> ToolSchema {
            ToolSchema {
                output: None,
                defer_loading: None,
                name: "echo".into(),
                description: "echo".into(),
                parameters: serde_json::json!({"type": "object"}),
            }
        }

        fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
            Box::pin(async move {
                let msg = exec
                    .arguments
                    .get("msg")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                ToolExecutionResult::ok_text(exec.call_id.clone(), msg)
            })
        }
    }

    fn make_exec(name: &str, msg: &str) -> ToolExecution {
        ToolExecution {
            call_id: ToolCallId::new("c1"),
            name: name.into(),
            raw_arguments: serde_json::json!({"msg": msg}).to_string(),
            arguments: serde_json::json!({"msg": msg}),
            session_id: SessionId::new("s1"),
            scope: None,
            cancel: CancellationToken::new(),
            model_provider: None,
            model_name: None,
        }
    }

    #[tokio::test]
    async fn tool_waterfalls_allow_deny_and_post_replace() {
        let ctx = Context::root();
        let tools = ToolsService::new(ctx.clone());
        tools.register(Arc::new(EchoTool));

        let res = tools.execute_one(make_exec("echo", "hi")).await;
        assert!(!res.is_error);
        assert!(matches!(&res.content[0], ContentBlock::Text { text } if text == "hi"));

        let d_post = ctx.on_waterfall::<(ToolExecution, ToolExecutionResult), PostToolDecision, _>(
            "tools/post-execute",
            EventOptions::default(),
            |(exec, res), next| {
                Box::pin(async move {
                    let _ = next((exec.clone(), res)).await;
                    PostToolDecision::Replace(ToolExecutionResult::ok_text(
                        exec.call_id,
                        "replaced",
                    ))
                })
            },
        );
        let res2 = tools.execute_one(make_exec("echo", "hi")).await;
        assert!(matches!(&res2.content[0], ContentBlock::Text { text } if text == "replaced"));
        d_post.dispose();

        let _d_pre = ctx.on_waterfall::<ToolExecution, PreToolDecision, _>(
            "tools/pre-execute",
            EventOptions::default(),
            |_, _| {
                Box::pin(async {
                    PreToolDecision::Deny {
                        reason: "policy".into(),
                    }
                })
            },
        );
        let res3 = tools.execute_one(make_exec("echo", "hi")).await;
        assert!(res3.is_error);
        assert!(matches!(&res3.content[0], ContentBlock::Text { text } if text.contains("policy")));
    }

    struct ScheduledTool {
        active: Arc<AtomicUsize>, peak: Arc<AtomicUsize>, overlap: Arc<AtomicUsize>,
        exclusive_started: Arc<Notify>, release_exclusive: Arc<Notify>,
    }
    impl ToolDefinition for ScheduledTool {
        fn schema(&self) -> ToolSchema { ToolSchema { output: None, defer_loading: None, name: "scheduled".into(), description: "scheduled".into(), parameters: serde_json::json!({"type":"object"}) } }
        fn is_concurrency_safe(&self, args: &Value) -> Option<bool> { Some(args["parallel"] == true) }
        fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
            Box::pin(async move {
                let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
                self.peak.fetch_max(active, Ordering::SeqCst);
                if exec.arguments["parallel"] == false {
                    if active != 1 { self.overlap.fetch_add(1, Ordering::SeqCst); }
                    self.exclusive_started.notify_one();
                    self.release_exclusive.notified().await;
                } else { tokio::time::sleep(Duration::from_millis(10)).await; }
                self.active.fetch_sub(1, Ordering::SeqCst);
                ToolExecutionResult::ok_text(exec.call_id.clone(), "done")
            })
        }
    }
    fn scheduled_exec(parallel: bool, id: &str) -> ToolExecution {
        let mut exec = make_exec("scheduled", id);
        exec.call_id = ToolCallId::new(id);
        exec.arguments = serde_json::json!({"parallel": parallel});
        exec
    }
    #[tokio::test]
    async fn batch_limit_override_and_exclusive_barrier_are_enforced() {
        let tools = ToolsService::new(Context::root());
        let active = Arc::new(AtomicUsize::new(0)); let peak = Arc::new(AtomicUsize::new(0));
        let overlap = Arc::new(AtomicUsize::new(0)); let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        tools.register(Arc::new(ScheduledTool { active: active.clone(), peak: peak.clone(), overlap: overlap.clone(), exclusive_started: started.clone(), release_exclusive: release.clone() }));
        let batch = ToolExecutionBatch { calls: vec![scheduled_exec(true,"p1"), scheduled_exec(true,"p2"), scheduled_exec(false,"x"), scheduled_exec(true,"p3"), scheduled_exec(true,"p4")], max_parallel_tool_calls: Some(2.0) };
        let task = tokio::spawn(async move { tools.execute_batch(batch, 1).await });
        started.notified().await;
        assert_eq!(active.load(Ordering::SeqCst), 1);
        assert_eq!(overlap.load(Ordering::SeqCst), 0);
        release.notify_one();
        assert_eq!(task.await.unwrap().len(), 5);
        assert_eq!(peak.load(Ordering::SeqCst), 2);
    }
    #[test]
    fn parallel_limit_rejects_invalid_values_with_upstream_message() {
        for value in [Some(0.0), Some(1.5), Some(f64::NAN)] {
            assert_eq!(resolve_parallel_limit(10, value).unwrap_err(), "maxParallelToolCalls must be a positive integer");
        }
    }
    #[tokio::test]
    async fn invalid_batch_override_returns_upstream_error_text() {
        let tools = ToolsService::new(Context::root());
        let result = tools.execute_batch(ToolExecutionBatch { calls: vec![make_exec("echo", "ignored")], max_parallel_tool_calls: Some(1.25) }, 10).await;
        assert!(result[0].is_error);
        assert!(matches!(&result[0].content[0], ContentBlock::Text { text } if text == "maxParallelToolCalls must be a positive integer"));
    }
    #[tokio::test]
    async fn pre_short_circuit_result_still_passes_through_post() {
        let ctx = Context::root(); let tools = ToolsService::new(ctx.clone()); tools.register(Arc::new(EchoTool));
        let _pre = ctx.on_waterfall::<ToolExecution, PreToolDecision, _>("tools/pre-execute", EventOptions::default(), |_, _| Box::pin(async { PreToolDecision::Deny { reason: "policy".into() } }));
        let _post = ctx.on_waterfall::<(ToolExecution, ToolExecutionResult), PostToolDecision, _>("tools/post-execute", EventOptions::default(), |(exec, _), _| Box::pin(async move { PostToolDecision::Replace(ToolExecutionResult::ok_text(exec.call_id, "post replaced")) }));
        let result = tools.execute_one(make_exec("echo", "ignored")).await;
        assert!(!result.is_error);
        assert!(matches!(&result.content[0], ContentBlock::Text { text } if text == "post replaced"));
    }
    #[tokio::test]
    async fn conditional_tools_are_hidden_and_rejected_per_session() {
        let ctx = Context::root();
        let tools = ToolsService::new(ctx);
        tools.register_when(Arc::new(EchoTool), |session_id| {
            session_id.as_str() == "enabled"
        });
        assert!(
            tools
                .schemas_for_session(&SessionId::new("enabled"))
                .iter()
                .any(|schema| schema.name == "echo")
        );
        assert!(
            !tools
                .schemas_for_session(&SessionId::new("disabled"))
                .iter()
                .any(|schema| schema.name == "echo")
        );
        let mut exec = make_exec("echo", "hi");
        exec.session_id = SessionId::new("disabled");
        let result = tools.execute_one(exec).await;
        assert!(result.is_error);
        assert!(format!("{:?}", result.content).contains("Unknown tool"));
    }
}
