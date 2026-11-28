use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use dsh_llm::ToolSchema;
use dsh_util::SessionId;
use parking_lot::RwLock;
use serde::Deserialize;
use serde_json::Value;

pub const HARNESS_IDENTITY_SECTION: &str = "harness:identity";
pub const HARNESS_IDENTITY_TEXT: &str = "You are an AI agent powered by DeepSeek Harness.";
pub const PERSONA_PREFIX_SECTION: &str = "deployment:persona-prefix";
pub const PERSONA_SUFFIX_SECTION: &str = "deployment:persona-suffix";
pub const TOOL_ORDER_REST: &str = "<unlisted-tools>";

/// Centrally allocated prompt section orders matching upstream `SECTION_ORDERS`.
pub mod section_orders {
    pub const HARNESS_IDENTITY: i32 = -1000;
    pub const DEPLOYMENT_PERSONA_PREFIX: i32 = 0;
    pub const PLAN_POLICY: i32 = 500;
    pub const TEAM_POLICY: i32 = 600;
    pub const PTC_ONLY: i32 = 800;
    pub const FILE_REFERENCE: i32 = 900;
    pub const TOOL_BASH: i32 = 1000;
    pub const TOOL_PWSH: i32 = 1010;
    pub const TOOL_READ: i32 = 1100;
    pub const TOOL_WRITE: i32 = 1200;
    pub const TOOL_EDIT: i32 = 1300;
    pub const TOOL_APPLY_PATCH: i32 = 1350;
    pub const TOOL_GLOB: i32 = 1400;
    pub const TOOL_GREP: i32 = 1500;
    pub const TOOL_JOBS: i32 = 1600;
    pub const TOOL_PTY: i32 = 1700;
    pub const TOOL_PTY_PANEL: i32 = 1710;
    pub const TOOL_WEB_SEARCH: i32 = 2000;
    pub const TOOL_WEB_FETCH: i32 = 2100;
    pub const TOOL_LSP: i32 = 2200;
    pub const TOOL_SESSION_QUERY: i32 = 2300;
    pub const TOOL_GOAL: i32 = 2400;
    pub const TOOL_SCHEDULE: i32 = 2500;
    pub const TOOL_WORKFLOW: i32 = 2600;
    pub const TOOL_RALPH: i32 = 2700;
    pub const TOOL_SUBAGENT: i32 = 2800;
    pub const TOOL_REPORT: i32 = 2900;
    pub const TOOL_COMPUTER_USE: i32 = 3000;
    pub const MCP_SERVERS: i32 = 3100;
    pub const TOOLS_SDK: i32 = 5000;
    pub const DELIVERABLE_FILE_REFERENCES: i32 = 9000;
    pub const STRUCTURED_OUTPUT: i32 = 9900;
    pub const HARNESS_SOURCE: i32 = 10000;
    pub const WEB_SURFACE: i32 = 10100;
    pub const DEPLOYMENT_PERSONA_SUFFIX: i32 = 10200;
}

/// Centrally allocated runtime-context orders matching upstream `CONTEXT_ORDERS`.
pub mod context_orders {
    pub const WORKING_DIRECTORY: i32 = 100;
    pub const SANDBOX_POLICY: i32 = 110;
    pub const APPROVAL_POLICY: i32 = 115;
    pub const SUBAGENT_DELEGATION: i32 = 120;
    pub const HARNESS_SOURCE: i32 = 200;
    pub const WEB_SURFACE: i32 = 210;
    pub const PLUGIN_CLIS: i32 = 220;
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SystemPromptConfig {
    #[serde(default = "default_true")]
    pub include_harness_identity: bool,
    #[serde(default = "default_true")]
    pub include_runtime_context: bool,
    #[serde(default)]
    pub persona_prefix: String,
    #[serde(default)]
    pub persona_suffix: String,
    #[serde(default)]
    pub tool_order: Option<Vec<String>>,
}

impl Default for SystemPromptConfig {
    fn default() -> Self {
        Self {
            include_harness_identity: true,
            include_runtime_context: true,
            persona_prefix: String::new(),
            persona_suffix: String::new(),
            tool_order: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct PromptSection {
    pub name: String,
    pub order: i32,
    pub text: String,
}

#[derive(Debug, Clone)]
pub struct PromptSectionSpec {
    pub name: String,
    pub order: i32,
    pub text: String,
    pub interpolate: bool,
    pub complete: bool,
    pub replacement: Option<String>,
    pub retirement: Option<String>,
}

impl From<PromptSection> for PromptSectionSpec {
    fn from(s: PromptSection) -> Self {
        Self {
            name: s.name,
            order: s.order,
            text: s.text,
            interpolate: true,
            complete: false,
            replacement: None,
            retirement: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContextSnapshotSection {
    pub name: String,
    pub text: String,
}

type ContextRenderer = Arc<dyn Fn(&SessionId) -> Option<String> + Send + Sync>;
type VariableProvider = Arc<dyn Fn() -> Option<String> + Send + Sync>;

#[derive(Clone)]
struct ContextEntry {
    name: String,
    order: i32,
    required: bool,
    interpolate: bool,
    renderer: ContextRenderer,
}

pub struct SystemPromptService {
    sections: RwLock<Vec<PromptSectionSpec>>,
    contexts: RwLock<Vec<ContextEntry>>,
    variables: RwLock<HashMap<String, VariableProvider>>,
    complete_prompt: RwLock<Option<String>>,
    suppress_runtime_context: RwLock<bool>,
    tool_order: RwLock<Option<Vec<String>>>,
}

impl SystemPromptService {
    pub fn standalone() -> Self {
        Self {
            sections: RwLock::new(Vec::new()),
            contexts: RwLock::new(Vec::new()),
            variables: RwLock::new(HashMap::new()),
            complete_prompt: RwLock::new(None),
            suppress_runtime_context: RwLock::new(false),
            tool_order: RwLock::new(None),
        }
    }

    pub fn new(ctx: Context, cfg: SystemPromptConfig) -> Arc<Self> {
        let svc = Arc::new(Self::standalone());
        if let Some(ref order) = cfg.tool_order {
            let _ = svc.set_tool_order(Some(order.clone()));
        }
        if !cfg.include_runtime_context {
            svc.set_suppress_runtime_context(true);
        }
        if cfg.include_harness_identity {
            svc.add_section_spec(
                &ctx,
                PromptSectionSpec {
                    name: HARNESS_IDENTITY_SECTION.into(),
                    order: section_orders::HARNESS_IDENTITY,
                    text: HARNESS_IDENTITY_TEXT.into(),
                    interpolate: false,
                    complete: false,
                    replacement: None,
                    retirement: None,
                },
            );
        }
        if !cfg.persona_prefix.is_empty() {
            svc.add_section(
                &ctx,
                PromptSection {
                    name: PERSONA_PREFIX_SECTION.into(),
                    order: section_orders::DEPLOYMENT_PERSONA_PREFIX,
                    text: cfg.persona_prefix,
                },
            );
        }
        if !cfg.persona_suffix.is_empty() {
            svc.add_section(
                &ctx,
                PromptSection {
                    name: PERSONA_SUFFIX_SECTION.into(),
                    order: section_orders::DEPLOYMENT_PERSONA_SUFFIX,
                    text: cfg.persona_suffix,
                },
            );
        }
        ctx.provide_named("systemPrompt", Arc::clone(&svc));
        svc
    }

    pub fn set_complete_prompt(&self, prompt: Option<String>) {
        *self.complete_prompt.write() = prompt;
    }

    pub fn set_suppress_runtime_context(&self, suppress: bool) {
        *self.suppress_runtime_context.write() = suppress;
    }

    pub fn is_runtime_context_suppressed(&self) -> bool {
        *self.suppress_runtime_context.read()
    }

    pub fn set_tool_order(&self, order: Option<Vec<String>>) -> anyhow::Result<()> {
        if let Some(ref list) = order {
            validate_tool_order(list)?;
        }
        *self.tool_order.write() = order;
        Ok(())
    }

    pub fn add_variable(
        &self,
        ctx: &Context,
        name: impl Into<String>,
        provider: impl Fn() -> Option<String> + Send + Sync + 'static,
    ) -> Disposer {
        let name = name.into();
        let name_c = name.clone();
        self.variables.write().insert(name, Arc::new(provider));
        let ctx_c = ctx.clone();
        let d = Disposer::new(move || {
            if let Some(svc) = ctx_c.get::<SystemPromptService>() {
                svc.variables.write().remove(&name_c);
            }
        });
        ctx.fiber().add_disposer(d.clone());
        d
    }

    pub fn add_section(&self, ctx: &Context, section: PromptSection) -> Disposer {
        self.add_section_spec(ctx, section.into())
    }

    pub fn add_section_spec(&self, ctx: &Context, section: PromptSectionSpec) -> Disposer {
        let name = section.name.clone();
        {
            let mut guard = self.sections.write();
            guard.retain(|s| s.name != name);
            guard.push(section);
        }
        let ctx_c = ctx.clone();
        let d = Disposer::new(move || {
            if let Some(svc) = ctx_c.get::<SystemPromptService>() {
                svc.sections.write().retain(|s| s.name != name);
            }
        });
        ctx.fiber().add_disposer(d.clone());
        d
    }

    /// Register a per-request dynamic context provider (e.g. `sandbox:policy`)
    /// rendered into `<system-reminder>` runtime-context snapshots without mutating
    /// the stable system prompt.
    pub fn add_context(
        &self,
        ctx: &Context,
        name: impl Into<String>,
        order: i32,
        renderer: impl Fn(&SessionId) -> Option<String> + Send + Sync + 'static,
    ) -> Disposer {
        self.add_context_with_options(ctx, name, order, false, true, renderer)
    }

    pub fn add_required_context(
        &self,
        ctx: &Context,
        name: impl Into<String>,
        order: i32,
        renderer: impl Fn(&SessionId) -> Option<String> + Send + Sync + 'static,
    ) -> Disposer {
        self.add_context_with_options(ctx, name, order, true, true, renderer)
    }

    pub fn add_context_with_options(
        &self,
        ctx: &Context,
        name: impl Into<String>,
        order: i32,
        required: bool,
        interpolate: bool,
        renderer: impl Fn(&SessionId) -> Option<String> + Send + Sync + 'static,
    ) -> Disposer {
        let name = name.into();
        let name_c = name.clone();
        {
            let mut guard = self.contexts.write();
            guard.retain(|c| c.name != name);
            guard.push(ContextEntry {
                name,
                order,
                required,
                interpolate,
                renderer: Arc::new(renderer),
            });
        }
        let ctx_c = ctx.clone();
        let d = Disposer::new(move || {
            if let Some(svc) = ctx_c.get::<SystemPromptService>() {
                svc.contexts.write().retain(|c| c.name != name_c);
            }
        });
        ctx.fiber().add_disposer(d.clone());
        d
    }

    pub fn render_context_sections(&self, session_id: &SessionId) -> Vec<ContextSnapshotSection> {
        let suppressed = *self.suppress_runtime_context.read();
        let mut entries = self.contexts.read().clone();
        entries.sort_by(|a, b| a.order.cmp(&b.order).then_with(|| a.name.cmp(&b.name)));
        let vars = self.resolve_variables(None);
        let mut out = Vec::new();
        for entry in entries {
            if suppressed && !entry.required {
                continue;
            }
            if let Some(raw) = (entry.renderer)(session_id) {
                let text = if entry.interpolate {
                    interpolate_lenient(&raw, &vars)
                } else {
                    raw
                };
                if !text.is_empty() {
                    out.push(ContextSnapshotSection {
                        name: entry.name,
                        text,
                    });
                }
            }
        }
        out
    }

    pub fn assemble_context(&self, session_id: &SessionId) -> String {
        let sections = self.render_context_sections(session_id);
        let body: Vec<&str> = sections.iter().map(|s| s.text.as_str()).collect();
        let joined = body.join("\n\n");
        if joined.is_empty() {
            String::new()
        } else {
            format!(
                "Current runtime context. This snapshot supersedes earlier runtime-context snapshots.\n\n{joined}"
            )
        }
    }

    pub fn assemble(&self, model: &str) -> String {
        let vars = self.resolve_variables(Some(model));
        if let Some(ref complete) = *self.complete_prompt.read() {
            return interpolate_lenient(complete, &vars).trim().to_string();
        }
        let mut sections = self.sections.read().clone();
        sections.sort_by(|a, b| a.order.cmp(&b.order).then_with(|| a.name.cmp(&b.name)));

        if let Some(complete_sec) = sections.iter().find(|s| s.complete) {
            let text = if complete_sec.interpolate {
                interpolate_lenient(&complete_sec.text, &vars)
            } else {
                complete_sec.text.clone()
            };
            return text.trim().to_string();
        }

        let mut parts = Vec::new();
        for s in sections {
            let text = if s.interpolate {
                interpolate_lenient(&s.text, &vars)
            } else {
                s.text
            };
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                parts.push(trimmed.to_string());
            }
        }
        parts.join("\n\n")
    }

    /// Order tool schemas canonically: by configured `toolOrder` (inserting unlisted
    /// tools lexicographically at `<unlisted-tools>`), or lexicographically by name
    /// when `toolOrder` is omitted.
    pub fn order_tools(&self, mut tools: Vec<ToolSchema>) -> Vec<ToolSchema> {
        let order_opt = self.tool_order.read().clone();
        let Some(tool_order) = order_opt else {
            tools.sort_by(|a, b| a.name.cmp(&b.name));
            return tools;
        };
        let listed: HashSet<&str> = tool_order.iter().map(String::as_str).collect();
        let mut rest: Vec<ToolSchema> = tools
            .iter()
            .filter(|t| !listed.contains(t.name.as_str()))
            .cloned()
            .collect();
        rest.sort_by(|a, b| a.name.cmp(&b.name));

        let mut by_name: HashMap<String, Vec<ToolSchema>> = HashMap::new();
        for t in tools {
            if listed.contains(t.name.as_str()) {
                by_name.entry(t.name.clone()).or_default().push(t);
            }
        }

        let mut ordered = Vec::new();
        for name in &tool_order {
            if name == TOOL_ORDER_REST {
                ordered.append(&mut rest);
            } else if let Some(group) = by_name.remove(name) {
                ordered.extend(group);
            }
        }
        ordered
    }

    fn resolve_variables(&self, model: Option<&str>) -> HashMap<String, String> {
        let mut out = HashMap::new();
        if let Some(m) = model {
            out.insert("model".to_string(), m.to_string());
        }
        for (name, provider) in self.variables.read().iter() {
            if let Some(val) = provider() {
                out.insert(name.clone(), val);
            }
        }
        out
    }
}

impl Default for SystemPromptService {
    fn default() -> Self {
        Self::standalone()
    }
}

fn validate_tool_order(tool_order: &[String]) -> anyhow::Result<()> {
    let mut seen = HashSet::new();
    for name in tool_order {
        if !seen.insert(name.as_str()) {
            anyhow::bail!("toolOrder lists \"{name}\" more than once");
        }
    }
    if !seen.contains(TOOL_ORDER_REST) {
        anyhow::bail!(
            "toolOrder must contain the \"{TOOL_ORDER_REST}\" rest entry (where unlisted tools are inserted)"
        );
    }
    Ok(())
}

fn interpolate_lenient(text: &str, vars: &HashMap<String, String>) -> String {
    let mut result = String::with_capacity(text.len());
    let mut last = 0;
    while let Some(rel_open) = text[last..].find("{{") {
        let open = last + rel_open;
        let after_open = open + 2;
        if let Some(rel_close) = text[after_open..].find("}}") {
            let close = after_open + rel_close;
            let name = &text[after_open..close];
            if !name.is_empty()
                && !name.contains('{')
                && !name.contains('}')
                && let Some(val) = vars.get(name)
            {
                result.push_str(&text[last..open]);
                result.push_str(val);
                last = close + 2;
                continue;
            }
        }
        result.push_str(&text[last..after_open]);
        last = after_open;
    }
    result.push_str(&text[last..]);
    result
}

pub struct SystemPromptPlugin;

impl Plugin for SystemPromptPlugin {
    fn name(&self) -> &'static str {
        "system-prompt"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: SystemPromptConfig = if config.is_null() {
                SystemPromptConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            let svc = SystemPromptService::new(ctx.clone(), cfg.clone());
            if let Some(ref order) = cfg.tool_order {
                svc.set_tool_order(Some(order.clone()))?;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tool(name: &str) -> ToolSchema {
        ToolSchema {
            name: name.to_string(),
            description: String::new(),
            parameters: serde_json::json!({"type": "object"}),
            defer_loading: None,
        }
    }

    #[test]
    fn default_assemble_includes_harness_identity_first() {
        let svc = SystemPromptService::standalone();
        let ctx = Context::root();
        svc.add_section_spec(
            &ctx,
            PromptSectionSpec {
                name: HARNESS_IDENTITY_SECTION.into(),
                order: section_orders::HARNESS_IDENTITY,
                text: HARNESS_IDENTITY_TEXT.into(),
                interpolate: false,
                complete: false,
                replacement: None,
                retirement: None,
            },
        );
        svc.add_section(
            &ctx,
            PromptSection {
                name: PERSONA_PREFIX_SECTION.into(),
                order: section_orders::DEPLOYMENT_PERSONA_PREFIX,
                text: "Custom persona".into(),
            },
        );
        svc.add_section(
            &ctx,
            PromptSection {
                name: PERSONA_SUFFIX_SECTION.into(),
                order: section_orders::DEPLOYMENT_PERSONA_SUFFIX,
                text: "Suffix policy".into(),
            },
        );
        assert_eq!(
            svc.assemble("deepseek-chat"),
            "You are an AI agent powered by DeepSeek Harness.\n\nCustom persona\n\nSuffix policy"
        );
    }

    #[test]
    fn order_tools_defaults_to_lexicographic_and_respects_rest_marker() {
        let svc = SystemPromptService::standalone();
        let tools = vec![tool("write"), tool("bash"), tool("read"), tool("edit")];
        let names: Vec<_> = svc
            .order_tools(tools.clone())
            .into_iter()
            .map(|t| t.name)
            .collect();
        assert_eq!(names, vec!["bash", "edit", "read", "write"]);

        svc.set_tool_order(Some(vec![
            "read".into(),
            TOOL_ORDER_REST.into(),
            "bash".into(),
        ]))
        .unwrap();
        let names2: Vec<_> = svc.order_tools(tools).into_iter().map(|t| t.name).collect();
        assert_eq!(names2, vec!["read", "edit", "write", "bash"]);
    }
}
