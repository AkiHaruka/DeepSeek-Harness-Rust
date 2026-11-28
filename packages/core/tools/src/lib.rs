//! Scoped tool registry and guarded execution pipeline (`ctx.tools`),
//! aligned with `@deepseek-ai/dsh-tools`.

use std::collections::HashMap;
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Disposer, Plugin, ScopeId};
use dsh_llm::{ContentBlock, ToolSchema};
use dsh_util::{SessionId, ToolCallId};
use futures::future::join_all;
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

pub trait ToolDefinition: Send + Sync + 'static {
    fn schema(&self) -> ToolSchema;

    /// Optional cooperative timeout budget in milliseconds, enforced by
    /// `dsh-timeout-policy` when mounted on `tools/execute`.
    fn timeout_ms(&self) -> Option<u64> {
        None
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult>;
}

pub struct ToolsService {
    ctx: Context,
    tools: RwLock<HashMap<String, Arc<dyn ToolDefinition>>>,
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
        let name = tool.schema().name;
        self.tools.write().insert(name.clone(), tool);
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
        self.tools.read().get(name).cloned()
    }

    pub fn schemas(&self) -> Vec<ToolSchema> {
        let mut list: Vec<ToolSchema> = self.tools.read().values().map(|t| t.schema()).collect();
        list.sort_by(|a, b| a.name.cmp(&b.name));
        list
    }

    pub async fn execute_one(&self, exec: ToolExecution) -> ToolExecutionResult {
        let scoped_ctx = match exec.scope {
            Some(s) => self.ctx.with_scope(s),
            None => self.ctx.clone(),
        };

        let pre = scoped_ctx
            .waterfall("tools/pre-execute", exec.clone(), |_| {
                Box::pin(async { PreToolDecision::Allow })
            })
            .await;

        let final_result = match pre {
            PreToolDecision::Deny { reason } => ToolExecutionResult::err_text(
                exec.call_id.clone(),
                format!("Tool call denied: {reason}"),
            ),
            PreToolDecision::Cancel => {
                ToolExecutionResult::err_text(exec.call_id.clone(), "Tool call cancelled")
            }
            PreToolDecision::Allow => {
                let tool = self.tools.read().get(&exec.name).cloned();
                let raw_result = match tool {
                    Some(t) => {
                        scoped_ctx
                            .waterfall("tools/execute", exec.clone(), move |e| {
                                Box::pin(async move { t.execute(&e).await })
                            })
                            .await
                    }
                    None => ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        format!("Unknown tool {:?}", exec.name),
                    ),
                };

                let post = scoped_ctx
                    .waterfall(
                        "tools/post-execute",
                        (exec.clone(), raw_result.clone()),
                        |(_, r)| Box::pin(async move { PostToolDecision::Accept(r) }),
                    )
                    .await;

                match post {
                    PostToolDecision::Accept(r) | PostToolDecision::Replace(r) => r,
                }
            }
        };

        scoped_ctx.emit("tools/result", &(exec, final_result.clone()));
        final_result
    }

    pub async fn execute_batch(&self, batch: Vec<ToolExecution>) -> Vec<ToolExecutionResult> {
        let futs = batch.into_iter().map(|e| self.execute_one(e));
        join_all(futs).await
    }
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
        batch: Vec<ToolExecution>,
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
        batch: Vec<ToolExecution>,
    ) -> BoxFuture<'a, Vec<ToolExecutionResult>> {
        Box::pin(async move { tools_svc.execute_batch(batch).await })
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

    struct EchoTool;
    impl ToolDefinition for EchoTool {
        fn schema(&self) -> ToolSchema {
            ToolSchema {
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
}
