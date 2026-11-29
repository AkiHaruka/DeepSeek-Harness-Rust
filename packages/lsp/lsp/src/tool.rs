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
            output: None,
            defer_loading: None,
            name: "lsp".to_string(),
            description: "Query a language server for precise code navigation. operation is one of goToDefinition, findReferences, goToImplementation, hover. line and character are one-based UTF-16 cursor coordinates. findReferences includes the declaration.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "operation": {
                        "type": "string",
                        "enum": ["goToDefinition", "findReferences", "goToImplementation", "hover"],
                        "description": "goToDefinition, findReferences, goToImplementation, or hover."
                    },
                    "file_path": { "type": "string", "description": "The source file to query, relative to the workspace or absolute." },
                    "line": { "type": "number", "description": "One-based line of the cursor." },
                    "character": { "type": "number", "description": "One-based UTF-16 column of the cursor." }
                },
                "required": ["operation", "file_path", "line", "character"]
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
                .get("file_path")
                .or_else(|| exec.arguments.get("filePath"))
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
                        order: dsh_system_prompt::section_orders::TOOL_LSP,
                        text: "Use search/read for ordinary navigation. Use lsp when textual matches are ambiguous or before a change requires precise definitions, implementations, or references. Positions are one-based line and character (UTF-16) at the cursor; an off-symbol position may return no results. findReferences always includes the declaration.".to_string(),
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
