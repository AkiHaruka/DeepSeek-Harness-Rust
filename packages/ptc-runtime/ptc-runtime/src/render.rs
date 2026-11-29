//! Canonical model-facing PTC schema and result rendering.

use dsh_llm::ContentBlock;

use crate::{PtcOutput, PtcRunOutput, PtcSandbox};

pub const TYPESCRIPT_OUTPUT_INSTRUCTION: &str =
    "Show selected text and images with inspect(...values).";
pub const RUN_CODE_DESCRIPTION_PARAM_DESCRIPTION: &str = "Clear, concise description of what this program does in active voice, 5-10 words (shown in the UI). Examples: \"Count TODO markers across packages\"; \"Read failing test and its fixture\"; \"Rename config key in every cordis.yml\".";
pub const ESCALATION_GUIDANCE: &str = " A sandbox escalation approves this complete program for one execution only. Nested tools retain their own policies and approvals. Request wider access only after evidence of a denial. Earlier effects may already have completed: inspect them before explicitly retrying. Programs are never replayed automatically.";

pub fn run_code_description(function_body: bool, sandbox: bool) -> String {
    let program = if function_body {
        "the BODY of an async function (erasable syntax only; top-level \u{60}await\u{60} and \u{60}return\u{60} work)"
    } else {
        "the program to execute"
    };
    let mut text = format!(
        "Execute a TypeScript program against the available tools. Takes two required arguments: \u{60}code\u{60}, {program}, and \u{60}description\u{60}, a short summary of what the program does. Call tools as \u{60}await tools.name(args)\u{60} per the declarations in the system prompt. {TYPESCRIPT_OUTPUT_INSTRUCTION} Each program starts in the Session's current directory. Running programs keep their initial directory."
    );
    if sandbox {
        text.push_str(ESCALATION_GUIDANCE);
    }
    text
}

pub fn code_description(function_body: bool) -> &'static str {
    if function_body {
        "The program: the body of an async TypeScript function."
    } else {
        "The TypeScript program to execute, following this tool's execution instructions."
    }
}

pub fn timeout_description(default_ms: u64, max_ms: u64) -> String {
    format!(
        "Positive elapsed-time budget in milliseconds, including nested tool and approval waits. Default {default_ms}; capped at {max_ms}. Zero does not disable the deadline."
    )
}

pub fn tool_call_limit_error(
    tool_name: &str,
    limit: usize,
    call_number: usize,
    calls_per_minute: usize,
) -> String {
    format!(
        "{tool_name} exceeded its limit of {limit} tool calls ({calls_per_minute} per minute of its timeout); call {call_number} was not dispatched. The {tool_name} program may contain an infinite loop. Check loop termination or split the work into smaller {tool_name} calls."
    )
}

fn append_text(content: &mut Vec<ContentBlock>, text: String) {
    if !text.is_empty() {
        content.push(ContentBlock::Text { text });
    }
}

pub fn render_success(
    value: &PtcRunOutput,
    tool_name: &str,
    escalation_guidance: bool,
) -> Vec<ContentBlock> {
    let mut content = Vec::new();
    let mut remaining = String::new();
    for block in &value.output {
        match block {
            PtcOutput::Text { text } => remaining.push_str(text),
            PtcOutput::Image { attachment } => {
                append_text(&mut content, std::mem::take(&mut remaining));
                content.push(ContentBlock::Image {
                    attachment: attachment.clone(),
                    offloaded: None,
                });
            }
        }
    }
    append_text(&mut content, remaining);
    let mut details = Vec::new();
    if value.output_truncated == Some(true) {
        details.push("Program completed. Output was truncated; read current state for missing information without repeating completed actions.".to_string());
    }
    if let Some(sandbox) = &value.sandbox {
        if sandbox.enforcement.as_deref() == Some("partial") {
            details.push("File sandbox enforcement is partial on this host.".to_string());
        }
        if sandbox.denied {
            let guidance = if escalation_guidance {
                ESCALATION_GUIDANCE
            } else {
                ""
            };
            details.push(format!(
                "The {} file sandbox denied an operation.{guidance}",
                sandbox.mode
            ));
        }
    }
    append_text(&mut content, details.join("\n"));
    if content.is_empty() {
        content.push(ContentBlock::Text {
            text: format!("({tool_name} completed with no output)"),
        });
    }
    content
}

pub fn render_failure_message(
    kind: &str,
    error: &str,
    logs: &[String],
    has_images: bool,
    sandbox: Option<&PtcSandbox>,
    output_truncated: bool,
    escalation_guidance: bool,
) -> String {
    let logs_text = if !logs.is_empty() && !has_images {
        format!("\nCaptured output:\n{}", logs.join(""))
    } else {
        String::new()
    };
    let sandbox_text = sandbox
        .map(|sandbox| {
            let enforcement = sandbox
                .enforcement
                .as_ref()
                .map(|value| format!("; enforcement: {value}"))
                .unwrap_or_default();
            let denied = if sandbox.denied {
                "; operation denied"
            } else {
                ""
            };
            let separator = if logs_text.ends_with('\n') { "" } else { "\n" };
            format!(
                "{separator}File sandbox: {}{enforcement}{denied}.",
                sandbox.mode
            )
        })
        .unwrap_or_default();
    let guidance = if escalation_guidance && sandbox.is_some_and(|sandbox| sandbox.denied) {
        ESCALATION_GUIDANCE
    } else {
        ""
    };
    let truncation = if output_truncated {
        "\nOutput was truncated."
    } else {
        ""
    };
    format!("code run failed ({kind}): {error}{logs_text}{sandbox_text}{guidance}{truncation}")
}

pub fn render_abort_message(error: &str, retains_state: bool, output_truncated: bool) -> String {
    let mut message = if retains_state {
        format!("tool call aborted: {error}")
    } else {
        "tool call aborted".to_string()
    };
    if output_truncated {
        message.push_str("\nOutput was truncated.");
    }
    message
}

#[cfg(test)]
mod upstream_contract {
    /// The PTC tool description is model-visible text; pin its fixed clauses to
    /// the upstream source so a reworded sentence fails here.
    const UPSTREAM_PTC: &str =
        include_str!("../../../../../deepseek-harness/packages/core/tool-executor-ptc/src/ptc.ts");

    #[test]
    fn run_code_description_matches_the_upstream_flavor() {
        let literals = [
            "Execute a ${language} program against the available tools. Takes two required arguments: ",
            "Call tools as `await tools.name(args)` per the declarations in the system prompt. ",
            "the BODY of an async function (erasable syntax only; top-level `await` and `return` work)",
            "The program: the body of an async TypeScript function.",
        ];
        for literal in literals {
            assert!(
                UPSTREAM_PTC.contains(literal),
                "upstream PTC flavor text changed: {literal}"
            );
        }
        assert_eq!(
            super::code_description(true),
            "The program: the body of an async TypeScript function."
        );
        assert_eq!(
            super::code_description(false),
            "The TypeScript program to execute, following this tool's execution instructions."
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RUN_CODE_NAME;

    fn output() -> PtcRunOutput {
        PtcRunOutput {
            inspected: vec!["a".into(), "b".into()],
            return_value: None,
            sub_calls: 0,
            output: vec![
                PtcOutput::Text { text: "a".into() },
                PtcOutput::Text { text: "b".into() },
            ],
            output_truncated: None,
            sandbox: None,
        }
    }

    #[test]
    fn renders_adjacent_text_and_empty_success() {
        let content = render_success(&output(), RUN_CODE_NAME, false);
        assert_eq!(content, vec![ContentBlock::Text { text: "ab".into() }]);
        let empty = PtcRunOutput {
            output: vec![],
            ..output()
        };
        assert_eq!(
            render_success(&empty, RUN_CODE_NAME, false),
            vec![ContentBlock::Text {
                text: "(run_code completed with no output)".into()
            }]
        );
    }

    #[test]
    fn renders_truncation_and_sandbox_details() {
        let mut value = output();
        value.output_truncated = Some(true);
        value.sandbox = Some(PtcSandbox {
            mode: "workspace-write".into(),
            denied: true,
            enforcement: Some("partial".into()),
        });
        let rendered = render_success(&value, RUN_CODE_NAME, false);
        let text = match &rendered[1] {
            ContentBlock::Text { text } => text,
            other => panic!("unexpected {other:?}"),
        };
        assert_eq!(
            text,
            "Program completed. Output was truncated; read current state for missing information without repeating completed actions.\nFile sandbox enforcement is partial on this host.\nThe workspace-write file sandbox denied an operation."
        );
    }

    #[test]
    fn renders_failure_and_limit_messages() {
        assert_eq!(
            tool_call_limit_error("run_code", 2, 3, 1024),
            "run_code exceeded its limit of 2 tool calls (1024 per minute of its timeout); call 3 was not dispatched. The run_code program may contain an infinite loop. Check loop termination or split the work into smaller run_code calls."
        );
        assert_eq!(
            render_failure_message("timeout", "late", &["log".into()], false, None, true, false),
            "code run failed (timeout): late\nCaptured output:\nlog\nOutput was truncated."
        );
    }
}
