//! TypeScript SDK declaration renderer (`tools:sdk`) projecting registered `ToolSchema`s
//! into the upstream `renderToolsSdk` section, aligned with
//! `@deepseek-ai/dsh-tool-executor-ptc/ts-types`.

use dsh_llm::ToolSchema;
use serde_json::Value;

use crate::PtcProgramFormat;

const JSON_VALUE_TYPE: &str = "type JsonValue = null | boolean | number | string | JsonValue[] | { [key: string]: JsonValue }";

fn is_valid_ts_ident(s: &str) -> bool {
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_' || first == '$')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
}

fn render_key(name: &str) -> String {
    if is_valid_ts_ident(name) {
        name.to_string()
    } else {
        serde_json::to_string(name).unwrap_or_else(|_| format!("{name:?}"))
    }
}

fn render_schema_node(node: &Value, indent: usize) -> String {
    let pad = "  ".repeat(indent);
    if let Some(one_of) = node.get("oneOf").and_then(|v| v.as_array()) {
        let alts: Vec<String> = one_of
            .iter()
            .map(|c| render_schema_node(c, indent))
            .collect();
        return if alts.is_empty() {
            "unknown".into()
        } else {
            alts.join(" | ")
        };
    }
    if let Some(c) = node.get("const") {
        return serde_json::to_string(c).unwrap_or_else(|_| "unknown".into());
    }
    if let Some(en) = node.get("enum").and_then(|v| v.as_array()) {
        return en
            .iter()
            .filter_map(|v| serde_json::to_string(v).ok())
            .collect::<Vec<_>>()
            .join(" | ");
    }
    let ty = node.get("type").and_then(|v| v.as_str()).unwrap_or("any");
    match ty {
        "string" | "boolean" | "null" => ty.to_string(),
        "number" | "integer" => "number".to_string(),
        "array" => {
            let item = node
                .get("items")
                .map(|it| render_schema_node(it, indent))
                .unwrap_or_else(|| "unknown".into());
            if item.contains('|') {
                format!("({item})[]")
            } else {
                format!("{item}[]")
            }
        }
        "object" => {
            let Some(props) = node.get("properties").and_then(|v| v.as_object()) else {
                return "Record<string, unknown>".into();
            };
            let req: std::collections::HashSet<&str> = node
                .get("required")
                .and_then(|v| v.as_array())
                .into_iter()
                .flatten()
                .filter_map(|v| v.as_str())
                .collect();
            let mut lines = vec!["{".to_string()];
            let inner_pad = "  ".repeat(indent + 1);
            for (k, prop) in props {
                if let Some(desc) = prop.get("description").and_then(|v| v.as_str())
                    && !desc.trim().is_empty()
                {
                    let collapsed = desc
                        .split_whitespace()
                        .collect::<Vec<_>>()
                        .join(" ")
                        .replace("*/", "*\\/");
                    lines.push(format!("{inner_pad}/** {collapsed} */"));
                }
                let opt = if req.contains(k.as_str()) { "" } else { "?" };
                let child = render_schema_node(prop, indent + 1);
                lines.push(format!("{inner_pad}{}{opt}: {child};", render_key(k)));
            }
            lines.push(format!("{pad}}}"));
            lines.join("\n")
        }
        _ => "unknown".to_string(),
    }
}

fn render_sdk_instructions(program_format: PtcProgramFormat) -> String {
    let program_description = if program_format == PtcProgramFormat::FunctionBody {
        "the body of an async TypeScript function (erasable syntax only — no \u{60}enum\u{60} or namespaces; type annotations are advisory, the code runs type-stripped)"
    } else {
        "the program to execute"
    };
    format!(
        "## Writing code for run_code\n\n\u{60}run_code\u{60} takes two required arguments: \u{60}code\u{60}, {program_description}, and \u{60}description\u{60}, a short summary of what the program does. The declarations below are SDK bindings for this program. A declaration does not make its name a directly callable tool; only names supplied as separate tool schemas may be called directly."
    )
}

const PROGRAM_INSTRUCTIONS: &str = "Inside the program:\n\n- Call tools as \u{60}await tools.name(args)\u{60} — quoted access for exotic names: \u{60}tools[\"my-tool\"](args)\u{60}. Every call resolves to its declared value, which may be an Image. Tool arguments must be lossless JSON.\n- A FAILED tool call rejects with \u{60}ToolCallError\u{60}, whose \u{60}toolName\u{60} identifies the failed tool and whose \u{60}message\u{60} is human-readable — \u{60}try/catch\u{60} it to handle and continue.\n- Independent read-only calls MAY overlap under \u{60}Promise.all\u{60} (safe calls run concurrently; mutating calls run alone, in submission order). Sequence dependent work with \u{60}await\u{60}.\n- Show selected values and images with \u{60}inspect(...values)\u{60}; every other intermediate value stays out of the conversation, so extract just what you need.\n- Inspecting a tool result directly shows the text that tool call returns; for example, \u{60}inspect(await tools.read({ file_path: 'README.md' }))\u{60} prints its line-numbered content.\n\nProgram-only SDK bindings:";

fn accepts_example_string(parameters: &Value, name: &str, value: &str) -> bool {
    let Some(node) = parameters
        .get("properties")
        .and_then(|props| props.get(name))
    else {
        return false;
    };
    if node.get("type").and_then(Value::as_str) != Some("string") {
        return false;
    }
    if let Some(constant) = node.get("const")
        && constant.as_str() != Some(value)
    {
        return false;
    }
    if let Some(entries) = node.get("enum").and_then(Value::as_array)
        && !entries.iter().any(|entry| entry.as_str() == Some(value))
    {
        return false;
    }
    true
}

/// Render the bash example only when its literal arguments satisfy the schema.
fn render_bash_example(tools: &[&ToolSchema]) -> String {
    let Some(bash) = tools.iter().find(|tool| tool.name == "bash") else {
        return String::new();
    };
    let parameters = &bash.parameters;
    if parameters.get("type").and_then(Value::as_str) != Some("object") {
        return String::new();
    }
    let required: Vec<&str> = parameters
        .get("required")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    if required
        .iter()
        .any(|name| *name != "command" && *name != "description")
    {
        return String::new();
    }
    if !accepts_example_string(parameters, "command", "pwd") {
        return String::new();
    }
    let needs_description = required.contains(&"description");
    if needs_description
        && !accepts_example_string(parameters, "description", "Show current directory")
    {
        return String::new();
    }
    let description = if needs_description {
        "description: 'Show current directory', "
    } else {
        ""
    };
    let program = format!("inspect(await tools.bash({{ {description}command: 'pwd' }}))");
    format!(
        " When no separate \u{60}bash\u{60} schema is supplied, invoke a declared \u{60}bash\u{60} binding inside \u{60}run_code\u{60}:\n\n\u{60}run_code({{ code: \"{program}\", description: \"Show current directory\" }})\u{60}"
    )
}

fn output_member(tool: &ToolSchema) -> String {
    let output = tool
        .output
        .as_ref()
        .map(|schema| render_schema_node(schema, 1))
        .unwrap_or_else(|| "unknown".to_string());
    match tool.name.as_str() {
        "read_image" => "Image".to_string(),
        "cua" => format!("Image | {output}"),
        _ => output,
    }
}

pub fn render_tools_sdk(tools: &[ToolSchema], program_format: PtcProgramFormat) -> String {
    let mut sorted: Vec<&ToolSchema> = tools.iter().collect();
    sorted.sort_by(|left, right| left.name.cmp(&right.name));
    let mut args_members: Vec<String> = Vec::new();
    let mut output_members: Vec<String> = Vec::new();
    for tool in &sorted {
        let desc = tool
            .description
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .replace("*/", "*\\/");
        if !desc.is_empty() {
            args_members.push(format!("  /** {desc} */"));
        }
        args_members.push(format!(
            "  {}: {};",
            render_key(&tool.name),
            render_schema_node(&tool.parameters, 1)
        ));
        output_members.push(format!(
            "  {}: {};",
            render_key(&tool.name),
            output_member(tool)
        ));
    }
    let args_map = if args_members.is_empty() {
        "interface ToolArgsMap {}".to_string()
    } else {
        format!("interface ToolArgsMap {{\n{}\n}}", args_members.join("\n"))
    };
    let output_map = if output_members.is_empty() {
        "interface ToolOutputMap {}".to_string()
    } else {
        format!(
            "interface ToolOutputMap {{\n{}\n}}",
            output_members.join("\n")
        )
    };
    let tool_call_error = [
        "declare class ToolCallError extends Error {",
        "  readonly name: \"ToolCallError\";",
        "  readonly toolName: ToolName;",
        "}",
    ]
    .join("\n");
    let declaration = [
        "declare class Image { private constructor(); readonly attachmentId: string; readonly path: string; readonly width: number; readonly height: number; }"
            .to_string(),
        "declare function inspect(...values: unknown[]): void;".to_string(),
        args_map,
        output_map,
        "type ToolName = keyof ToolOutputMap".to_string(),
        tool_call_error,
        [
            "declare const tools: {",
            "  [K in ToolName]: (args: ToolArgsMap[K]) => Promise<ToolOutputMap[K]>;",
            "}",
        ]
        .join("\n"),
    ]
    .join("\n\n");
    let instructions = render_sdk_instructions(program_format);
    let bash_example = render_bash_example(&sorted);
    format!(
        "{instructions}{bash_example}\n\n{PROGRAM_INSTRUCTIONS}\n\n\u{60}\u{60}\u{60}ts\n{JSON_VALUE_TYPE}\n\n{declaration}\n\u{60}\u{60}\u{60}"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn tool(name: &str, parameters: Value) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: name.to_string(),
            description: format!("{name} tool"),
            parameters,
        }
    }

    fn tool_with_output(name: &str, parameters: Value, output: Value) -> ToolSchema {
        ToolSchema {
            output: Some(output),
            ..tool(name, parameters)
        }
    }

    fn bash_schema(required: Value) -> Value {
        json!({
            "type": "object",
            "properties": {
                "command": { "type": "string" },
                "description": { "type": "string" }
            },
            "required": required
        })
    }

    #[test]
    fn function_body_flavor_changes_the_sdk_instruction() {
        let tools = vec![tool("read", json!({ "type": "object" }))];
        let body = render_tools_sdk(&tools, PtcProgramFormat::FunctionBody);
        assert!(body.starts_with("## Writing code for run_code\n\n\u{60}run_code\u{60} takes two required arguments: \u{60}code\u{60}, the body of an async TypeScript function (erasable syntax only — no \u{60}enum\u{60} or namespaces; type annotations are advisory, the code runs type-stripped), and"));
        let script = render_tools_sdk(&tools, PtcProgramFormat::Script);
        assert!(script.contains("\u{60}code\u{60}, the program to execute, and"));
        assert!(!script.contains("erasable syntax only"));
    }

    #[test]
    fn declarations_cover_args_outputs_and_tool_call_error() {
        let tools = vec![
            tool("read_image", json!({ "type": "object", "properties": {} })),
            tool("cua", json!({ "type": "object" })),
            tool(
                "weird name",
                json!({ "type": "object", "properties": { "path": { "type": "string", "description": "Target */ path" } }, "required": ["path"] }),
            ),
        ];
        let text = render_tools_sdk(&tools, PtcProgramFormat::FunctionBody);
        // Lexicographic order, independent of registration order.
        let cua = text.find("  cua: Image | unknown;").expect("cua output");
        let image = text.find("  read_image: Image;").expect("image output");
        let weird = text
            .find("  \"weird name\": unknown;")
            .expect("quoted name output");
        assert!(cua < image && image < weird);
        assert!(text.contains("interface ToolArgsMap {"));
        assert!(text.contains("  \"weird name\": {"));
        assert!(text.contains("/** Target *\\/ path */"));
        assert!(text.contains("declare class ToolCallError extends Error {"));
        assert!(text.contains("declare const tools: {\n  [K in ToolName]: (args: ToolArgsMap[K]) => Promise<ToolOutputMap[K]>;\n}"));
        assert!(text.contains(JSON_VALUE_TYPE));
    }

    #[test]
    fn output_types_are_derived_from_object_and_array_schemas() {
        let tools = vec![
            tool_with_output(
                "object_result",
                json!({ "type": "object" }),
                json!({
                    "type": "object",
                    "properties": {
                        "count": { "type": "integer" },
                        "label": { "type": "string" }
                    },
                    "required": ["count"]
                }),
            ),
            tool_with_output(
                "array_result",
                json!({ "type": "object" }),
                json!({ "type": "array", "items": { "type": "string" } }),
            ),
            tool("no_output", json!({ "type": "object" })),
        ];
        let text = render_tools_sdk(&tools, PtcProgramFormat::FunctionBody);

        assert!(text.contains("  object_result: {\n    count: number;\n    label?: string;\n  };"));
        assert!(text.contains("  array_result: string[];"));
        assert!(text.contains("  no_output: unknown;"));
    }

    #[test]
    fn bash_example_requires_a_compatible_bash_schema() {
        let with_bash = vec![tool("bash", bash_schema(json!(["command", "description"])))];
        let text = render_tools_sdk(&with_bash, PtcProgramFormat::Script);
        assert!(text.contains("\u{60}run_code({ code: \"inspect(await tools.bash({ description: 'Show current directory', command: 'pwd' }))\", description: \"Show current directory\" })\u{60}"));

        let command_only = vec![tool("bash", bash_schema(json!(["command"])))];
        let text = render_tools_sdk(&command_only, PtcProgramFormat::Script);
        assert!(text.contains("\u{60}run_code({ code: \"inspect(await tools.bash({ command: 'pwd' }))\", description: \"Show current directory\" })\u{60}"));

        let mut hostile = bash_schema(json!(["command"]));
        hostile["properties"]["command"] = json!({ "type": "number" });
        let text = render_tools_sdk(&[tool("bash", hostile)], PtcProgramFormat::Script);
        assert!(!text.contains("invoke a declared"));
    }
}
