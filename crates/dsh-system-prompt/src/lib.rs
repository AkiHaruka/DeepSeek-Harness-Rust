//! System prompt assembly (`ctx.systemPrompt`) aligned with `@deepseek-ai/dsh-system-prompt`.

use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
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

pub struct SystemPromptService {
    persona_prefix: RwLock<String>,
    sections: RwLock<Vec<PromptSection>>,
}

impl SystemPromptService {
    pub fn new(ctx: Context, config: SystemPromptConfig) -> Arc<Self> {
        let svc = Arc::new(Self {
            persona_prefix: RwLock::new(config.persona_prefix),
            sections: RwLock::new(Vec::new()),
        });
        ctx.provide_named("systemPrompt", Arc::clone(&svc));
        svc
    }

    pub fn set_persona_prefix(&self, prefix: impl Into<String>) {
        *self.persona_prefix.write() = prefix.into();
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

    pub fn assemble(&self, model: &str) -> String {
        let mut parts = Vec::new();
        let prefix = self.persona_prefix.read().replace("{{model}}", model);
        if !prefix.trim().is_empty() {
            parts.push(prefix);
        }
        let mut secs = self.sections.read().clone();
        secs.sort_by(|a, b| a.order.cmp(&b.order).then_with(|| a.name.cmp(&b.name)));
        for s in secs {
            if !s.text.trim().is_empty() {
                parts.push(s.text);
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
