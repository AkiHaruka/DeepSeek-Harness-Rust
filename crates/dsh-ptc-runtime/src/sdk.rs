//! TypeScript SDK declaration renderer (`tools:sdk`) projecting registered `ToolSchema`s
//! into `declare const tools` aligned with `@deepseek-ai/dsh-tool-executor-ptc/ts-types`.

use dsh_llm::ToolSchema;
use serde_json::Value;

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
        let alts: Vec<String> = one_of.iter().map(|c| render_schema_node(c, indent)).collect();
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
                    let collapsed = desc.split_whitespace().collect::<Vec<_>>().join(" ").replace("*/", "*\\/");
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

pub fn render_tools_sdk(tools: &[ToolSchema]) -> String {
    let mut out = String::from(
        "```ts\ntype PtcOutput = string;\ndeclare function inspect(...values: unknown[]): void;\ndeclare const tools: {\n",
    );
    for t in tools {
        let desc = t.description.split_whitespace().collect::<Vec<_>>().join(" ").replace("*/", "*\\/");
        if !desc.is_empty() {
            out.push_str(&format!("  /** {desc} */\n"));
        }
        let params_ts = render_schema_node(&t.parameters, 1);
        out.push_str(&format!(
            "  {}: (args: {params_ts}) => Promise<PtcOutput>;\n",
            render_key(&t.name)
        ));
    }
    out.push_str("};\n```");
    out
}
