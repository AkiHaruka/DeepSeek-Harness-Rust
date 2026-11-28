//! Plugin-owned slash command registry (`ctx.commands`) aligned with `@deepseek-ai/dsh-commands`.

use std::sync::Arc;

use dsh_agent::Agent;
use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use dsh_llm::ContentBlock;
use dsh_scope::{NamedEntries, ScopedLayers};
use dsh_session::SessionEventData;
use dsh_util::{random_uuid, SessionSeq};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParsedCommand {
    pub name: String,
    pub raw_input: String,
}

/// Parse an exact `/name[ args...]` line preserving trailing whitespace after the command name.
pub fn parse_command(line: &str) -> Option<ParsedCommand> {
    let rest = line.strip_prefix('/')?;
    let mut name_end = 0usize;
    for (idx, ch) in rest.char_indices() {
        if idx == 0 {
            if !ch.is_ascii_lowercase() {
                return None;
            }
            name_end = idx + ch.len_utf8();
        } else if ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_' || ch == '-' {
            name_end = idx + ch.len_utf8();
        } else if matches!(ch, ' ' | '\t' | '\n' | '\r') {
            break;
        } else {
            return None;
        }
    }
    if name_end == 0 {
        return None;
    }
    Some(ParsedCommand {
        name: rest[..name_end].to_string(),
        raw_input: rest[name_end..].to_string(),
    })
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CommandDescriptor {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub definition_id: Option<String>,
    pub name: String,
    pub description: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_hint: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum CommandResult {
    Success {
        text: String,
        #[serde(rename = "sourceEventSeq", skip_serializing_if = "Option::is_none")]
        source_event_seq: Option<SessionSeq>,
    },
    Error {
        text: String,
    },
}

impl CommandResult {
    pub fn ok(text: impl Into<String>) -> Self {
        Self::Success {
            text: text.into(),
            source_event_seq: None,
        }
    }

    pub fn err(text: impl Into<String>) -> Self {
        Self::Error { text: text.into() }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommandExecution {
    pub command_id: String,
    pub name: String,
    pub result: CommandResult,
}

#[derive(Clone)]
pub struct CommandInvocation {
    pub command_id: String,
    pub agent: Arc<dyn Agent>,
    pub raw_input: String,
    pub attachments: Vec<ContentBlock>,
    pub cancel: CancellationToken,
}

pub type CommandHandler =
    Arc<dyn Fn(CommandInvocation) -> BoxFuture<'static, CommandResult> + Send + Sync>;

#[derive(Clone)]
pub struct CommandDefinition {
    pub definition_id: Option<String>,
    pub name: String,
    pub description: String,
    pub input_hint: Option<String>,
    pub record_input: bool,
    pub handler: CommandHandler,
}

struct CommandLayer {
    commands: NamedEntries<CommandDefinition>,
}

impl Default for CommandLayer {
    fn default() -> Self {
        Self {
            commands: NamedEntries::new(),
        }
    }
}

/// Runtime registry of human slash commands (`ctx.commands`).
pub struct CommandsService {
    layers: ScopedLayers<CommandLayer>,
}

impl CommandsService {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let svc = Arc::new(Self {
            layers: ScopedLayers::default(),
        });
        ctx.provide_named("commands", Arc::clone(&svc));
        svc
    }

    pub fn register(&self, ctx: &Context, def: CommandDefinition) -> anyhow::Result<Disposer> {
        if !def
            .name
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_lowercase())
            || !def
                .name
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-')
        {
            anyhow::bail!("invalid command name {:?}", def.name);
        }
        let layer = self.layers.layer_for(ctx);
        let d = layer.commands.insert(def.name.clone(), def)?;
        Ok(d)
    }

    pub fn list(&self, ctx: &Context) -> Vec<CommandDescriptor> {
        let mut by_name = std::collections::BTreeMap::new();
        for layer in self.layers.visible_layers(ctx, ctx.scope()) {
            for (name, def) in layer.commands.snapshot_cloned() {
                by_name.insert(
                    name,
                    CommandDescriptor {
                        definition_id: def.definition_id,
                        name: def.name,
                        description: def.description,
                        input_hint: def.input_hint,
                    },
                );
            }
        }
        by_name.into_values().collect()
    }

    pub fn resolve(&self, ctx: &Context, name: &str) -> Option<CommandDefinition> {
        self.layers.resolve(ctx, ctx.scope(), |layer| {
            layer.commands.with_get(name, Clone::clone)
        })
    }

    pub async fn execute(
        &self,
        ctx: &Context,
        agent: Arc<dyn Agent>,
        line: &str,
        source: &str,
        attachments: Vec<ContentBlock>,
        cancel: CancellationToken,
    ) -> anyhow::Result<CommandExecution> {
        let parsed = parse_command(line.trim())
            .ok_or_else(|| anyhow::anyhow!("not a valid slash command: {line:?}"))?;
        let def = self
            .resolve(ctx, &parsed.name)
            .ok_or_else(|| anyhow::anyhow!("unknown command /{}", parsed.name))?;

        let command_id = format!("cmd-{}", random_uuid());
        let recorded_args = def.record_input.then(|| parsed.raw_input.clone());
        let _ = agent.session().append(
            SessionEventData::CommandRun {
                command_id: command_id.clone(),
                name: def.name.clone(),
                args: recorded_args,
                source: json!({ "kind": source }),
            },
            None,
            None,
        );

        let inv = CommandInvocation {
            command_id: command_id.clone(),
            agent: Arc::clone(&agent),
            raw_input: parsed.raw_input,
            attachments,
            cancel,
        };
        let result = (def.handler)(inv).await;

        let (kind_str, text_val, source_seq) = match &result {
            CommandResult::Success {
                text,
                source_event_seq,
            } => ("success".to_string(), Some(text.clone()), *source_event_seq),
            CommandResult::Error { text } => ("error".to_string(), Some(text.clone()), None),
        };
        let _ = agent.session().append(
            SessionEventData::CommandDone {
                command_id: command_id.clone(),
                kind: kind_str,
                text: text_val,
                source_event_seq: source_seq,
            },
            None,
            None,
        );

        Ok(CommandExecution {
            command_id,
            name: def.name,
            result,
        })
    }
}

pub struct CommandsPlugin;

impl Plugin for CommandsPlugin {
    fn name(&self) -> &'static str {
        "commands"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        _config: Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            CommandsService::new(ctx);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_valid_slash_commands() {
        let p = parse_command("/compact").unwrap();
        assert_eq!(p.name, "compact");
        assert_eq!(p.raw_input, "");

        let g = parse_command("/goal ship phase 5").unwrap();
        assert_eq!(g.name, "goal");
        assert_eq!(g.raw_input, " ship phase 5");

        assert!(parse_command("hello /compact").is_none());
        assert!(parse_command("/123").is_none());
    }
}
