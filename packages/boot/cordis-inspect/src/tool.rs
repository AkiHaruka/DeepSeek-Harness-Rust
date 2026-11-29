//! Model-facing cordis_inspect tool.

use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_cordis_host_runner::{CordisInspectPlatform, CordisInspectRegistryService};
use dsh_llm::ToolSchema;
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use serde_json::{Value, json};

pub const CORDIS_INSPECT_NAME: &str = "cordis_inspect";

pub struct CordisInspectTool {
    inspect: Arc<CordisInspectRegistryService>,
}

impl ToolDefinition for CordisInspectTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: CORDIS_INSPECT_NAME.into(),
            description: "Inspect Host and Client runtime APIs before writing plugin code. Omit query to discover providers; then pass platform, provider, method, and optional input.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "query": {
                        "type": "object",
                        "properties": {
                            "platform": { "type": "string", "enum": ["host", "client"] },
                            "provider": { "type": "string" },
                            "method": { "type": "string" },
                            "input": {}
                        },
                        "required": ["platform", "provider", "method"],
                        "additionalProperties": false
                    }
                },
                "additionalProperties": false
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let query = exec.arguments.get("query").cloned();
            let result = match query {
                None => serde_json::to_value(json!({ "providers": self.inspect.list() }))
                    .map_err(|error| error.to_string()),
                Some(query) => {
                    let platform = match query.get("platform").and_then(Value::as_str) {
                        Some("host") => CordisInspectPlatform::Host,
                        Some("client") => CordisInspectPlatform::Client,
                        _ => {
                            return ToolExecutionResult::err_text(
                                exec.call_id.clone(),
                                "query.platform must be host or client",
                            );
                        }
                    };
                    let provider = query
                        .get("provider")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let method = query
                        .get("method")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    if provider.is_empty() || method.is_empty() {
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            "query.provider and query.method are required",
                        );
                    }
                    let data = match self
                        .inspect
                        .query(
                            platform.clone(),
                            provider,
                            method,
                            query.get("input").cloned(),
                            &exec.session_id.to_string(),
                        )
                        .await
                    {
                        Ok(data) => data,
                        Err(error) => {
                            return ToolExecutionResult::err_text(
                                exec.call_id.clone(),
                                error.to_string(),
                            );
                        }
                    };
                    serde_json::to_value(json!({ "platform": platform, "provider": provider, "method": method, "data": data })).map_err(|error| error.to_string())
                }
            };
            match result {
                Ok(value) => ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    serde_json::to_string_pretty(&value).unwrap_or_else(|_| value.to_string()),
                ),
                Err(error) => ToolExecutionResult::err_text(exec.call_id.clone(), error),
            }
        })
    }
}

pub struct CordisInspectToolPlugin;

impl Plugin for CordisInspectToolPlugin {
    fn name(&self) -> &'static str {
        "cordis-inspect-tool"
    }
    fn inject(&self) -> &'static [&'static str] {
        &["cordisInspect", "tools"]
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let inspect = ctx
                .get::<CordisInspectRegistryService>()
                .ok_or_else(|| anyhow::anyhow!("cordisInspect service not available"))?;
            let tools = ctx
                .get::<ToolsService>()
                .ok_or_else(|| anyhow::anyhow!("tools service not available"))?;
            let disposer = tools.register(Arc::new(CordisInspectTool { inspect }));
            ctx.fiber().add_disposer(disposer);
            Ok(())
        })
    }
}
