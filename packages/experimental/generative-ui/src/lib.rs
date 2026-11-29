#![forbid(unsafe_code)]
//! Generative UI outline parser, 18-part catalog, and self-healing line-numbered validator
//! (`@deepseek-ai/dsh-generative-ui` / `opencode-rune/crates/rune-parts`).

pub mod catalog;
pub mod check;
pub mod note;
pub mod outline;

use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::ToolSchema;
use dsh_system_prompt::{PromptSection, SystemPromptService};
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use serde_json::{Value, json};

pub use catalog::{CATALOG, Kids, PartSpec, Tone, docs, spec};
pub use check::{BudgetProfile, Issue, check, check_outline};
pub use note::{Block, parse_note};
pub use outline::{Node, Part, parse_outline, to_plain};

struct UiValidateTool;

impl ToolDefinition for UiValidateTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "ui_validate".to_string(),
            description: "Validate a Markdown note containing ```ui outlines and return line-numbered structural or budget diagnostics (self-healing feedback).".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "note": { "type": "string", "description": "Note markdown or raw ```ui fence text" },
                    "profile": { "type": "string", "enum": ["chat", "card"], "default": "chat" }
                },
                "required": ["note"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let note = exec
                .arguments
                .get("note")
                .and_then(Value::as_str)
                .unwrap_or("");
            let profile = match exec
                .arguments
                .get("profile")
                .and_then(Value::as_str)
                .unwrap_or("chat")
            {
                "card" => BudgetProfile::CARD,
                _ => BudgetProfile::CHAT,
            };
            let trimmed = note.trim_start();
            let issues = if trimmed.starts_with("```") || trimmed.starts_with("~~~") {
                check(note, &profile)
            } else {
                check_outline(note, &profile)
            };
            let blocks = if trimmed.starts_with("```") || trimmed.starts_with("~~~") {
                parse_note(note, false)
            } else {
                vec![Block::Ui {
                    line: 1,
                    src: note.to_string(),
                    nodes: parse_outline(note),
                    open: false,
                }]
            };
            let ok = issues.is_empty();
            ToolExecutionResult::ok_text(
                exec.call_id.clone(),
                json!({
                    "ok": ok,
                    "issues": issues,
                    "blocks": blocks,
                })
                .to_string(),
            )
        })
    }
}

pub struct GenerativeUiPlugin;

impl Plugin for GenerativeUiPlugin {
    fn name(&self) -> &'static str {
        "generative-ui"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            ctx.provide_named("generativeUi", Arc::new(CATALOG));
            if let Some(tools) = ctx.get::<ToolsService>() {
                let d = tools.register(Arc::new(UiValidateTool));
                ctx.fiber().add_disposer(d);
            }
            if let Some(sp) = ctx.get::<SystemPromptService>() {
                let catalog_docs = docs(None).unwrap_or_default();
                let d = sp.add_section(
                    ctx,
                    PromptSection {
                        name: "tool:generative-ui".to_string(),
                        order: 55,
                        text: catalog_docs,
                    },
                );
                ctx.fiber().add_disposer(d);
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_examples_validate_cleanly_under_chat_budget() {
        assert_eq!(CATALOG.len(), 18);
        for item in CATALOG {
            let issues = check_outline(item.example, &BudgetProfile::CHAT);
            assert!(
                issues.is_empty(),
                "catalog example for {} failed: {issues:?}",
                item.name
            );
        }
    }

    #[test]
    fn reports_accurate_line_numbers_for_excess_depth_and_unknown_parts() {
        let note = "\
Here is a sketch:

```ui
box Root
  box L2
    box L3
      box L4
        box TooDeep
          buton Click me
```
";
        let issues = check(note, &BudgetProfile::CHAT);
        assert!(
            issues
                .iter()
                .any(|i| i.line == 8 && i.msg.contains("nested 5 deep") && i.msg.contains("most is 4")),
            "expected depth=5 diagnostic on line 8, got: {issues:?}"
        );
        assert!(
            issues
                .iter()
                .any(|i| i.line == 9 && i.msg.contains("unknown part `buton`") && i.msg.contains("did you mean `button`")),
            "expected unknown part suggestion on line 9, got: {issues:?}"
        );
    }
}
