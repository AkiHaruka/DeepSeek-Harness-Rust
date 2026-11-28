//! Optional `tmux` terminal pane runtime context (`tmux-context`) aligned with
//! `@deepseek-ai/dsh-context-tmux-context`.

use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_system_prompt::{PromptSection, SystemPromptService};
use serde::Deserialize;
use serde_json::Value;

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TmuxContextConfig {
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    pub tmux_pane: Option<String>,
    pub tmux_session: Option<String>,
}

fn default_enabled() -> bool {
    true
}

impl Default for TmuxContextConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            tmux_pane: None,
            tmux_session: None,
        }
    }
}

pub struct TmuxContextInfo {
    pub pane: String,
    pub session: Option<String>,
}

pub struct TmuxContextPlugin;

impl Plugin for TmuxContextPlugin {
    fn name(&self) -> &'static str {
        "tmux-context"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: TmuxContextConfig = if config.is_null() {
                TmuxContextConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            if !cfg.enabled {
                return Ok(());
            }
            let env_tmux = std::env::var("TMUX").ok().filter(|s| !s.trim().is_empty());
            let pane = cfg
                .tmux_pane
                .filter(|s| !s.trim().is_empty())
                .or_else(|| std::env::var("TMUX_PANE").ok().filter(|s| !s.trim().is_empty()));
            let Some(pane_id) = pane else {
                return Ok(());
            };
            let info = Arc::new(TmuxContextInfo {
                pane: pane_id.clone(),
                session: cfg.tmux_session.or(env_tmux),
            });
            ctx.provide_named("tmuxContext", info);

            if let Some(sp) = ctx.get::<SystemPromptService>() {
                sp.add_section(
                    ctx,
                    PromptSection {
                        name: "tmux-context".into(),
                        order: 35,
                        text: format!(
                            "Running inside tmux pane `{pane_id}`. Long-running interactive tasks can inspect or coordinate panes carefully without assuming exclusive terminal control."
                        ),
                    },
                );
            }
            Ok(())
        })
    }
}
