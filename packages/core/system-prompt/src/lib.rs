//! System prompt assembly (`ctx.systemPrompt`) aligned with `@deepseek-ai/dsh-system-prompt`.

use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use dsh_util::SessionId;
use parking_lot::RwLock;
use serde::Deserialize;

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SystemPromptConfig {
    #[serde(default)]
    pub persona_prefix: String,
}

#[derive(Clone)]
pub struct PromptSection {
    pub name: String,
    pub order: i32,
    pub text: String,
}

type ContextRenderer = Arc<dyn Fn(&SessionId) -> Option<String> + Send + Sync>;

#[derive(Clone)]
struct ContextEntry {
    name: String,
    order: i32,
    renderer: ContextRenderer,
}

pub struct SystemPromptService {
    persona_prefix: RwLock<String>,
    complete_prompt: RwLock<Option<String>>,
    suppress_runtime_context: RwLock<bool>,
    sections: RwLock<Vec<PromptSection>>,
    contexts: RwLock<Vec<ContextEntry>>,
}

impl SystemPromptService {
    pub fn new(ctx: Context, config: SystemPromptConfig) -> Arc<Self> {
        let svc = Arc::new(Self {
            persona_prefix: RwLock::new(config.persona_prefix),
            complete_prompt: RwLock::new(None),
            suppress_runtime_context: RwLock::new(false),
            sections: RwLock::new(Vec::new()),
            contexts: RwLock::new(Vec::new()),
        });
        ctx.provide_named("systemPrompt", Arc::clone(&svc));
        svc
    }

    pub fn set_persona_prefix(&self, prefix: impl Into<String>) {
        *self.persona_prefix.write() = prefix.into();
    }

    pub fn set_complete_prompt(&self, complete: Option<String>) {
        *self.complete_prompt.write() = complete;
    }

    pub fn set_suppress_runtime_context(&self, suppress: bool) {
        *self.suppress_runtime_context.write() = suppress;
    }

    pub fn add_section(&self, ctx: &Context, section: PromptSection) -> Disposer {
        let name = section.name.clone();
        self.sections.write().push(section);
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
    /// rendered after durable history without mutating the stable system prompt.
    pub fn add_context(
        &self,
        ctx: &Context,
        name: impl Into<String>,
        order: i32,
        renderer: impl Fn(&SessionId) -> Option<String> + Send + Sync + 'static,
    ) -> Disposer {
        let name = name.into();
        let name_c = name.clone();
        self.contexts.write().push(ContextEntry {
            name,
            order,
            renderer: Arc::new(renderer),
        });
        let ctx_c = ctx.clone();
        let d = Disposer::new(move || {
            if let Some(svc) = ctx_c.get::<SystemPromptService>() {
                svc.contexts.write().retain(|c| c.name != name_c);
            }
        });
        ctx.fiber().add_disposer(d.clone());
        d
    }

    pub fn assemble_context(&self, session_id: &SessionId) -> String {
        if *self.suppress_runtime_context.read() {
            return String::new();
        }
        let mut entries = self.contexts.read().clone();
        entries.sort_by(|a, b| a.order.cmp(&b.order).then_with(|| a.name.cmp(&b.name)));
        let mut parts = Vec::new();
        for entry in entries {
            if let Some(text) = (entry.renderer)(session_id)
                && !text.trim().is_empty()
            {
                parts.push(text);
            }
        }
        parts.join("\n\n")
    }

    pub fn assemble(&self, model: &str) -> String {
        if let Some(ref complete) = *self.complete_prompt.read() {
            return complete.replace("{{model}}", model);
        }
        let mut parts = Vec::new();
        let prefix = self.persona_prefix.read().replace("{{model}}", model);
        if !prefix.trim().is_empty() {
            parts.push(prefix);
        }
        let mut secs = self.sections.read().clone();
        secs.sort_by(|a, b| a.order.cmp(&b.order).then_with(|| a.name.cmp(&b.name)));
        for s in secs {
            let rendered = s.text.replace("{{model}}", model);
            if !rendered.trim().is_empty() {
                parts.push(rendered);
            }
        }
        parts.join("\n\n")
    }
}

pub struct SystemPromptPlugin;

impl Plugin for SystemPromptPlugin {
    fn name(&self) -> &'static str {
        "system-prompt"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        config: serde_json::Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: SystemPromptConfig = if config.is_null() {
                SystemPromptConfig::default()
            } else {
                serde_json::from_value(config).unwrap_or_default()
            };
            SystemPromptService::new(ctx.clone(), cfg);
            Ok(())
        })
    }
}
