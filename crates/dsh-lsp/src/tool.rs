use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::ToolSchema;
use dsh_system_prompt::{PromptSection, SystemPromptService};
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use serde_json::json;

use crate::LspService;

pub struct LspTool {
    lsp: Arc<LspService>,
}

impl LspTool {
    pub fn new(lsp: Arc<LspService>) -> Self {
        Self { lsp }
    }
}

impl ToolDefinition for LspTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            defer_loading: None,
            name: "lsp".to_string(),
            description: "Query a Language Server Protocol (LSP) backend for definitions, references, hover info, symbols, or diagnostics.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "operation": {
                        "type": "string",
                        "enum": ["goToDefinition", "findReferences", "hover", "documentSymbol", "workspaceSymbol", "diagnostics"]
                    },
                    "filePath": { "type": "string" },
                    "line": { "type": "integer", "minimum": 0 },
                    "character": { "type": "integer", "minimum": 0 },
                    "query": { "type": "string" }
                },
                "required": ["operation"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(op) = exec.arguments.get("operation").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "operation is required",
                );
            };
            let file_path = exec
                .arguments
                .get("filePath")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let line = exec
                .arguments
                .get("line")
                .and_then(|v| v.as_u64())
                .unwrap_or(0) as u32;
            let character = exec
                .arguments
                .get("character")
                .and_then(|v| v.as_u64())
                .unwrap_or(0) as u32;

            let backend = if !file_path.is_empty() {
                self.lsp.backend_for_file(file_path)
            } else {
                self.lsp.first_backend()
            };
            let Some(backend) = backend else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "No LSP server configured for this file type",
                );
            };

            let res = match op {
                "goToDefinition" => backend.definition(file_path, line, character).await,
                "findReferences" => backend.references(file_path, line, character).await,
                "hover" => backend.hover(file_path, line, character).await,
                "documentSymbol" => backend.document_symbol(file_path).await,
                "workspaceSymbol" => {
                    let query = exec
                        .arguments
                        .get("query")
                        .and_then(|v| v.as_str())
                        .unwrap_or("");
                    backend.workspace_symbol(query).await
                }
                "diagnostics" => backend.diagnostics(file_path).await,
                other => Err(anyhow::anyhow!("unsupported LSP operation: {other}")),
            };

            match res {
                Ok(val) => ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    serde_json::to_string_pretty(&val).unwrap_or_else(|_| val.to_string()),
                ),
                Err(err) => ToolExecutionResult::err_text(exec.call_id.clone(), err.to_string()),
            }
        })
    }
}

pub struct ToolLspPlugin;

impl Plugin for ToolLspPlugin {
    fn name(&self) -> &'static str {
        "tool-lsp"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        _config: serde_json::Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let tools = ctx
                .get::<ToolsService>()
                .ok_or_else(|| anyhow::anyhow!("tools service not available"))?;
            let lsp = ctx
                .get_named("lsp")
                .and_then(|v| v.downcast::<LspService>().ok())
                .ok_or_else(|| anyhow::anyhow!("lsp service not available"))?;

            let tool_disposer = tools.register(Arc::new(LspTool::new(lsp)));
            let prompt_disposer = ctx.get::<SystemPromptService>().map(|sp| {
                sp.add_section(
                    ctx,
                    PromptSection {
                        name: "tool:lsp".to_string(),
                        order: 45,
                        text: "Use `lsp` for code intelligence (goToDefinition, findReferences, hover, documentSymbol, workspaceSymbol, diagnostics) when an LSP server is configured.".to_string(),
                    },
                )
            });

            ctx.effect(move || {
                tool_disposer.dispose();
                if let Some(d) = prompt_disposer {
                    d.dispose();
                }
            });
            Ok(())
        })
    }
}
