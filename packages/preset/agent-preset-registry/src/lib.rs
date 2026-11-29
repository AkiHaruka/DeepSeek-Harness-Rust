//! Declarative scoped Agent presets, persona overrides, and session-preset
//! persistence aligned with `@deepseek-ai/dsh-agent-preset-registry` and
//! `@deepseek-ai/dsh-persona`.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use dsh_agent::{Agent, AgentRegistry, ModelSelection};
use dsh_boot::{ConfigEditorService, ConfigLiveApply, EntryOptions, PluginRegistry};
use dsh_commands::{CommandDefinition, CommandResult, CommandsService};
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_scope::{ScopeHandle, ScopeKey, create_scope};
use dsh_session::{Session, SessionEvent, SessionEventData, SessionHeader};
use dsh_session_projection::{ProjectionDefinition, SessionProjectionRegistry};
use dsh_system_prompt::{PromptSection, SystemPromptConfig, SystemPromptService};
use dsh_tools::ToolsService;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub const PROJECTION_AGENT_PRESET: &str = "agentPreset";
pub const PERSONA_PREFIX_SECTION: &str = "deployment:persona-prefix";
pub const PERSONA_SUFFIX_SECTION: &str = "deployment:persona-suffix";

// ── 1. AgentPresetProjection ────────────────────────────────────────────────

pub struct AgentPresetProjection;

impl ProjectionDefinition for AgentPresetProjection {
    fn key(&self) -> &'static str {
        PROJECTION_AGENT_PRESET
    }

    fn init(&self, header: &SessionHeader, _inherited_event_count: u64) -> Value {
        match &header.agent_preset {
            Some(p) => Value::String(p.clone()),
            None => Value::Null,
        }
    }

    fn apply(&self, _state: &Value, event: &SessionEvent) -> Option<Value> {
        if let SessionEventData::AgentPresetSelected { agent_preset } = &event.payload {
            return Some(Value::String(agent_preset.clone()));
        }
        None
    }
}

// ── 2. PersonaPlugin ────────────────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PersonaConfig {
    pub prefix: String,
    #[serde(default)]
    pub suffix: Option<String>,
    #[serde(default)]
    pub complete: bool,
    #[serde(default = "default_true")]
    pub include_runtime_context: bool,
}

fn default_true() -> bool {
    true
}

impl Default for PersonaConfig {
    fn default() -> Self {
        Self {
            prefix: "You are a coding agent powered by the {{model}} model.".into(),
            suffix: None,
            complete: false,
            include_runtime_context: true,
        }
    }
}

/// Applies persona prefix/suffix/complete overrides onto the mounting `SystemPromptService`.
pub struct PersonaPlugin;

impl Plugin for PersonaPlugin {
    fn name(&self) -> &'static str {
        "persona"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: PersonaConfig = if config.is_null() {
                PersonaConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            let Some(sp) = ctx.get::<SystemPromptService>() else {
                anyhow::bail!("persona plugin requires systemPrompt service");
            };
            if cfg.complete {
                sp.set_complete_prompt(Some(cfg.prefix.clone()));
            } else {
                sp.set_complete_prompt(None);
                let d1 = sp.add_section(
                    ctx,
                    PromptSection {
                        name: PERSONA_PREFIX_SECTION.into(),
                        order: 0,
                        text: cfg.prefix,
                    },
                );
                let d2 = sp.add_section(
                    ctx,
                    PromptSection {
                        name: PERSONA_SUFFIX_SECTION.into(),
                        order: dsh_system_prompt::section_orders::DEPLOYMENT_PERSONA_SUFFIX,
                        text: cfg.suffix.unwrap_or_default(),
                    },
                );
                ctx.fiber().add_disposer(d1);
                ctx.fiber().add_disposer(d2);
            }
            sp.set_suppress_runtime_context(!cfg.include_runtime_context);
            Ok(())
        })
    }
}

// ── 3. Preset definitions & registry ────────────────────────────────────────

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PresetDefinition {
    pub id: String,
    #[serde(default)]
    pub order: i32,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub plugins: Vec<EntryOptions>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentPresetRosterItem {
    pub id: String,
    pub order: i32,
    pub description: String,
    pub mounted: bool,
    pub tool_names: Vec<String>,
    pub broken: Option<String>,
}

struct PresetMountState {
    handle: ScopeHandle,
    mounted_plugins: Vec<String>,
    broken: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentPresetRegistryConfig {
    #[serde(default = "default_preset_id")]
    pub default: String,
    #[serde(default)]
    pub selected_default: Option<String>,
}

fn default_preset_id() -> String {
    "standard".into()
}

impl Default for AgentPresetRegistryConfig {
    fn default() -> Self {
        Self {
            default: default_preset_id(),
            selected_default: None,
        }
    }
}

pub struct AgentPresetRegistry {
    owner: Context,
    default_id: RwLock<String>,
    selected_default: RwLock<Option<String>>,
    plugin_registry: RwLock<Option<Arc<PluginRegistry>>>,
    definitions: RwLock<BTreeMap<String, PresetDefinition>>,
    mounts: RwLock<HashMap<String, PresetMountState>>,
}

impl AgentPresetRegistry {
    pub fn new(ctx: &Context, config: AgentPresetRegistryConfig) -> Arc<Self> {
        if let Some(proj) = ctx.get::<SessionProjectionRegistry>() {
            let _ = proj.register(Arc::new(AgentPresetProjection));
        }
        let mut defs = BTreeMap::new();
        for def in builtin_preset_definitions() {
            defs.insert(def.id.clone(), def);
        }
        let svc = Arc::new(Self {
            owner: ctx.clone(),
            default_id: RwLock::new(config.default),
            selected_default: RwLock::new(config.selected_default),
            plugin_registry: RwLock::new(ctx.get::<PluginRegistry>()),
            definitions: RwLock::new(defs),
            mounts: RwLock::new(HashMap::new()),
        });
        ctx.provide_named("agentPresets", Arc::clone(&svc));
        svc
    }

    pub fn set_plugin_registry(&self, registry: Arc<PluginRegistry>) {
        *self.plugin_registry.write() = Some(registry);
    }

    pub fn effective_default_id(&self) -> String {
        self.selected_default
            .read()
            .clone()
            .unwrap_or_else(|| self.default_id.read().clone())
    }

    /// Apply a persisted config without rebuilding the registry or mounted preset scopes.
    pub fn reload_config(&self, config: &Value) -> anyhow::Result<()> {
        let config: AgentPresetRegistryConfig = serde_json::from_value(config.clone())?;
        if let Some(id) = &config.selected_default
            && !self.definitions.read().contains_key(id)
        {
            anyhow::bail!("unknown agent preset {id:?}");
        }
        *self.default_id.write() = config.default;
        *self.selected_default.write() = config.selected_default;
        Ok(())
    }

    pub fn set_selected_default(&self, preset_id: Option<String>) -> anyhow::Result<()> {
        if let Some(ref id) = preset_id
            && !self.definitions.read().contains_key(id)
        {
            anyhow::bail!("unknown agent preset {id:?}");
        }
        *self.selected_default.write() = preset_id;
        Ok(())
    }

    pub fn register(&self, def: PresetDefinition) -> anyhow::Result<()> {
        let id = def.id.trim();
        if id.is_empty() {
            anyhow::bail!("agent preset id must not be empty");
        }
        self.definitions.write().insert(id.to_string(), def);
        Ok(())
    }

    pub async fn register_and_mount(&self, def: PresetDefinition) -> anyhow::Result<Context> {
        let id = def.id.trim().to_string();
        self.register(def)?;
        self.mount_preset(&id).await
    }

    pub fn unregister(&self, id: &str) {
        self.definitions.write().remove(id);
        if let Some(old) = self.mounts.write().remove(id) {
            old.handle.dispose();
        }
    }

    pub fn get_definition(&self, id: &str) -> Option<PresetDefinition> {
        self.definitions.read().get(id).cloned()
    }

    /// Mount (or rebuild) an isolated `Scope` for `id`, provisioning isolated
    /// `ToolsService`, `SystemPromptService`, and `CommandsService` instances
    /// while inheriting shared host services from the parent chain.
    pub async fn mount_preset(&self, id: &str) -> anyhow::Result<Context> {
        let def = self
            .definitions
            .read()
            .get(id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("unknown agent preset {id:?}"))?;

        if let Some(prev) = self.mounts.write().remove(id) {
            prev.handle.dispose();
        }

        let handle = create_scope(&self.owner, format!("preset:{id}"), self.owner.scope())
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        let scoped_ctx = handle.ctx.clone();

        // Seed isolated per-preset registries inside the new ScopeKey.
        SystemPromptService::new(scoped_ctx.clone(), SystemPromptConfig::default());
        ToolsService::new(scoped_ctx.clone());
        CommandsService::new(&scoped_ctx);

        let registry = self
            .plugin_registry
            .read()
            .clone()
            .or_else(|| self.owner.get::<PluginRegistry>());

        let mut mounted_plugins = Vec::new();
        let mut broken = None;
        if let Some(reg) = registry {
            match reg.mount_entries(&scoped_ctx, &def.plugins).await {
                Ok(names) => mounted_plugins = names,
                Err(e) => broken = Some(e.to_string()),
            }
        } else {
            for entry in &def.plugins {
                if let Some(ref name) = entry.name
                    && (name == "persona" || name == "@deepseek-ai/dsh-persona")
                    && let Err(e) = PersonaPlugin.apply(&scoped_ctx, entry.config.clone()).await
                {
                    broken = Some(e.to_string());
                }
            }
        }

        self.mounts.write().insert(
            id.to_string(),
            PresetMountState {
                handle,
                mounted_plugins,
                broken: broken.clone(),
            },
        );
        if let Some(err) = broken {
            anyhow::bail!("failed to mount preset {id:?}: {err}");
        }
        Ok(scoped_ctx)
    }

    pub fn scope_key_for(&self, id: &str) -> Option<ScopeKey> {
        self.mounts.read().get(id).map(|m| m.handle.key)
    }

    pub fn context_for_preset(&self, id: Option<&str>) -> Context {
        let target = id
            .map(str::to_string)
            .unwrap_or_else(|| self.effective_default_id());
        self.mounts
            .read()
            .get(&target)
            .map(|m| m.handle.ctx.clone())
            .unwrap_or_else(|| self.owner.clone())
    }

    /// Resolve effective preset name for `session`, reading the `agentPreset`
    /// projection first, then header creation preset, then deployment default.
    pub fn preset_for_session(&self, session: &Session) -> String {
        if let Some(proj) = self.owner.get::<SessionProjectionRegistry>()
            && let Some(val) = proj.state_of(session, PROJECTION_AGENT_PRESET)
            && let Some(s) = val.as_str()
        {
            return s.to_string();
        }
        if let Some(ref p) = session.header().agent_preset {
            return p.clone();
        }
        self.effective_default_id()
    }

    pub fn context_for_session(&self, session: &Session) -> Context {
        let id = self.preset_for_session(session);
        self.context_for_preset(Some(&id))
    }

    /// Switch preset while a session is blank (`agent-preset/selected`).
    pub fn select_for_session(
        &self,
        session: &Arc<Session>,
        preset_id: &str,
    ) -> anyhow::Result<()> {
        if !self.definitions.read().contains_key(preset_id) {
            anyhow::bail!("unknown agent preset {preset_id:?}");
        }
        let has_turns = session.snapshot_events().iter().any(|e| {
            matches!(
                e.payload,
                SessionEventData::TurnStart { .. }
                    | SessionEventData::UserMessage(_)
                    | SessionEventData::AssistantMessage { .. }
            )
        });
        if has_turns {
            anyhow::bail!("cannot switch agent preset after session conversation has started");
        }
        session.append(
            SessionEventData::AgentPresetSelected {
                agent_preset: preset_id.to_string(),
            },
            None,
            None,
        )?;
        self.owner.emit(
            "agent-preset/selected",
            &(session.id().clone(), preset_id.to_string()),
        );
        Ok(())
    }

    /// Spawn or resume an `Agent` inside the isolated `Scope` belonging to its
    /// recorded session preset.
    pub async fn spawn_agent_for_session(
        &self,
        session: Arc<Session>,
        selection: ModelSelection,
    ) -> anyhow::Result<Arc<dyn Agent>> {
        let preset_id = self.preset_for_session(&session);
        let is_mounted = self.mounts.read().contains_key(&preset_id);
        let preset_ctx = if is_mounted {
            self.context_for_preset(Some(&preset_id))
        } else if self.definitions.read().contains_key(&preset_id) {
            self.mount_preset(&preset_id).await?
        } else {
            self.owner.clone()
        };
        let Some(agents) = preset_ctx.get::<AgentRegistry>() else {
            anyhow::bail!("agent registry unavailable");
        };
        agents.create_in_ctx(&preset_ctx, session, selection).await
    }

    pub fn list_roster(&self) -> Vec<AgentPresetRosterItem> {
        let defs = self.definitions.read();
        let mounts = self.mounts.read();
        let mut list: Vec<AgentPresetRosterItem> = defs
            .values()
            .map(|d| {
                let m = mounts.get(&d.id);
                let tool_names = m
                    .and_then(|ms| ms.handle.ctx.get::<ToolsService>())
                    .map(|t| t.schemas().into_iter().map(|s| s.name).collect())
                    .unwrap_or_default();
                let _ = m.map(|ms| ms.mounted_plugins.len());
                AgentPresetRosterItem {
                    id: d.id.clone(),
                    order: d.order,
                    description: d.description.clone(),
                    mounted: m.is_some(),
                    tool_names,
                    broken: m.and_then(|ms| ms.broken.clone()),
                }
            })
            .collect();
        list.sort_by(|a, b| a.order.cmp(&b.order).then_with(|| a.id.cmp(&b.id)));
        list
    }
}

pub fn builtin_preset_definitions() -> Vec<PresetDefinition> {
    vec![
        PresetDefinition {
            id: "standard".into(),
            order: 1,
            description: "Default coding agent with filesystem, shell, search, scheduling, compaction, and delegation tools.".into(),
            plugins: vec![
                EntryOptions {
                    id: Some("persona".into()),
                    name: Some("persona".into()),
                    config: json!({
                        "prefix": "You are a coding agent powered by the {{model}} model.",
                    }),
                    ..Default::default()
                },
                EntryOptions {
                    id: Some("tool-fs".into()),
                    name: Some("tool-fs".into()),
                    config: json!({ "applyPatch": false }),
                    ..Default::default()
                },
                EntryOptions {
                    id: Some("tool-fs-search".into()),
                    name: Some("tool-fs-search".into()),
                    config: Value::Null,
                    ..Default::default()
                },
                EntryOptions {
                    id: Some("tool-jobs".into()),
                    name: Some("tool-jobs".into()),
                    config: Value::Null,
                    ..Default::default()
                },
                EntryOptions {
                    id: Some("tool-schedule".into()),
                    name: Some("tool-schedule".into()),
                    config: Value::Null,
                    ..Default::default()
                },
                EntryOptions {
                    id: Some("compaction-basic".into()),
                    name: Some("compaction-basic".into()),
                    config: Value::Null,
                    ..Default::default()
                },
                EntryOptions {
                    id: Some("command-compact".into()),
                    name: Some("command-compact".into()),
                    config: Value::Null,
                    ..Default::default()
                },
                #[cfg(windows)]
                EntryOptions {
                    id: Some("tool-pwsh".into()),
                    name: Some("tool-pwsh".into()),
                    config: Value::Null,
                    ..Default::default()
                },
                #[cfg(not(windows))]
                EntryOptions {
                    id: Some("tool-bash".into()),
                    name: Some("tool-bash".into()),
                    config: Value::Null,
                    ..Default::default()
                },
            ],
        },
        PresetDefinition {
            id: "ptc".into(),
            order: 2,
            description: "Programmatic tool-calling / workflow preset.".into(),
            plugins: vec![
                EntryOptions {
                    id: Some("persona".into()),
                    name: Some("persona".into()),
                    config: json!({
                        "prefix": "You are a coding agent powered by the {{model}} model with programmatic workflow orchestration.",
                    }),
                    ..Default::default()
                },
                EntryOptions {
                    id: Some("tool-fs".into()),
                    name: Some("tool-fs".into()),
                    config: json!({ "applyPatch": false }),
                    ..Default::default()
                },
                EntryOptions {
                    id: Some("tool-fs-search".into()),
                    name: Some("tool-fs-search".into()),
                    config: Value::Null,
                    ..Default::default()
                },
                #[cfg(windows)]
                EntryOptions {
                    id: Some("tool-pwsh".into()),
                    name: Some("tool-pwsh".into()),
                    config: Value::Null,
                    ..Default::default()
                },
                #[cfg(not(windows))]
                EntryOptions {
                    id: Some("tool-bash".into()),
                    name: Some("tool-bash".into()),
                    config: Value::Null,
                    ..Default::default()
                },
            ],
        },
        PresetDefinition {
            id: "minimal".into(),
            order: 3,
            description: "Minimal terminal-first preset with read_image, compaction, and persistent shell only.".into(),
            plugins: vec![
                EntryOptions {
                    id: Some("persona".into()),
                    name: Some("persona".into()),
                    config: json!({
                        "prefix": "You are a helpful software engineer assistant.",
                        "complete": true,
                        "includeRuntimeContext": false,
                    }),
                    ..Default::default()
                },
                EntryOptions {
                    id: Some("tool-fs".into()),
                    name: Some("tool-fs".into()),
                    config: json!({
                        "read": false,
                        "readImage": true,
                        "write": false,
                        "edit": false,
                        "applyPatch": false,
                    }),
                    ..Default::default()
                },
                EntryOptions {
                    id: Some("compaction-basic".into()),
                    name: Some("compaction-basic".into()),
                    config: Value::Null,
                    ..Default::default()
                },
                EntryOptions {
                    id: Some("command-compact".into()),
                    name: Some("command-compact".into()),
                    config: Value::Null,
                    ..Default::default()
                },
                #[cfg(windows)]
                EntryOptions {
                    id: Some("persistent-pwsh".into()),
                    name: Some("tool-pwsh-persistent".into()),
                    config: Value::Null,
                    ..Default::default()
                },
                #[cfg(not(windows))]
                EntryOptions {
                    id: Some("persistent-bash".into()),
                    name: Some("tool-bash-persistent".into()),
                    config: Value::Null,
                    ..Default::default()
                },
            ],
        },
        PresetDefinition {
            id: "cordis".into(),
            order: 4,
            description: "Self-authoring DeepSeek Harness customization preset.".into(),
            plugins: vec![
                EntryOptions {
                    id: Some("persona".into()),
                    name: Some("persona".into()),
                    config: json!({
                        "prefix": "You are a coding agent powered by the {{model}} model. You help the user customize DeepSeek Harness itself.",
                    }),
                    ..Default::default()
                },
                EntryOptions {
                    id: Some("tool-fs".into()),
                    name: Some("tool-fs".into()),
                    config: json!({ "applyPatch": false }),
                    ..Default::default()
                },
                EntryOptions {
                    id: Some("tool-fs-search".into()),
                    name: Some("tool-fs-search".into()),
                    config: Value::Null,
                    ..Default::default()
                },
            ],
        },
    ]
}

// ── 4. Plugins ──────────────────────────────────────────────────────────────

pub struct AgentPresetRegistryPlugin;

struct PresetLiveApply(Arc<AgentPresetRegistry>);

impl ConfigLiveApply for PresetLiveApply {
    fn apply(&self, config: &Value) -> anyhow::Result<()> {
        self.0.reload_config(config)
    }
}

impl Plugin for AgentPresetRegistryPlugin {
    fn name(&self) -> &'static str {
        "agent-preset-registry"
    }

    fn config_schema(&self) -> Option<Value> {
        Some(json!({
            "type": "object",
            "dict": {
                "default": { "type": "string", "meta": { "default": "standard" } },
                "selectedDefault": { "type": "string" }
            }
        }))
    }

    fn config_native(&self) -> Option<Value> {
        self.config_schema()
    }

    fn package_dir(&self) -> Option<&'static str> {
        Some(env!("CARGO_MANIFEST_DIR"))
    }

    fn config_volatile_paths(&self) -> &'static [&'static str] {
        &["selectedDefault"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: AgentPresetRegistryConfig = if config.is_null() {
                AgentPresetRegistryConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            let reg = AgentPresetRegistry::new(ctx, cfg);
            if let Some(editor) = ctx.get::<ConfigEditorService>() {
                let registry = Arc::clone(&reg);
                let disposer = editor.register_live_apply(
                    "agent-preset-registry",
                    Arc::new(PresetLiveApply(registry)),
                );
                ctx.fiber().add_disposer(disposer);
            }
            // Eagerly mount configured built-in presets when a PluginRegistry is already attached.
            if ctx.get::<PluginRegistry>().is_some() {
                for def in builtin_preset_definitions() {
                    let _ = reg.mount_preset(&def.id).await;
                }
            }
            Ok(())
        })
    }
}

/// Declarative entry plugin (`agent-preset` / `@deepseek-ai/dsh-agent-preset`).
pub struct AgentPresetPlugin;

impl Plugin for AgentPresetPlugin {
    fn name(&self) -> &'static str {
        "agent-preset"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            if config.is_null() {
                return Ok(());
            }
            let def: PresetDefinition = serde_json::from_value(config)?;
            let Some(reg) = ctx.get::<AgentPresetRegistry>() else {
                anyhow::bail!("agent-preset requires agent-preset-registry");
            };
            reg.register_and_mount(def).await?;
            Ok(())
        })
    }
}

/// `/preset [id]` human slash command (`command-preset`).
pub struct CommandPresetPlugin;

impl Plugin for CommandPresetPlugin {
    fn name(&self) -> &'static str {
        "command-preset"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let Some(cmds) = ctx.get::<CommandsService>() else {
                anyhow::bail!("command-preset requires commands service");
            };
            let ctx_c = ctx.clone();
            let d = cmds.register(
                ctx,
                CommandDefinition {
                    definition_id: Some("command:preset".into()),
                    name: "preset".into(),
                    description: "List agent presets or select one for an empty session".into(),
                    input_hint: Some("[preset-id]".into()),
                    record_input: false,
                    handler: Arc::new(move |inv| {
                        let ctx_inner = ctx_c.clone();
                        Box::pin(async move {
                            let Some(reg) = ctx_inner.get::<AgentPresetRegistry>() else {
                                return CommandResult::err("agent-preset-registry not available");
                            };
                            let arg = inv.raw_input.trim();
                            if arg.is_empty() {
                                let cur = reg.preset_for_session(inv.agent.session());
                                let list: Vec<String> = reg
                                    .list_roster()
                                    .into_iter()
                                    .map(|r| {
                                        if r.id == cur {
                                            format!("* {} - {}", r.id, r.description)
                                        } else {
                                            format!("  {} - {}", r.id, r.description)
                                        }
                                    })
                                    .collect();
                                return CommandResult::ok(list.join("\n"));
                            }
                            match reg.select_for_session(inv.agent.session(), arg) {
                                Ok(()) => {
                                    CommandResult::ok(format!("Selected agent preset {arg:?}."))
                                }
                                Err(e) => CommandResult::err(e.to_string()),
                            }
                        })
                    }),
                },
            )?;
            ctx.fiber().add_disposer(d);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_agent::AgentPlugin;
    use dsh_llm::ToolSchema;
    use dsh_session::{SessionHeaderMeta, SessionStore};
    use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult};
    use dsh_util::SessionId;
    use tokio_util::sync::CancellationToken;

    struct DummyToolPlugin(&'static str);
    struct DummyTool(&'static str);
    impl ToolDefinition for DummyTool {
        fn schema(&self) -> ToolSchema {
            ToolSchema {
                output: None,
                defer_loading: None,
                name: self.0.into(),
                description: "dummy".into(),
                parameters: json!({"type": "object"}),
            }
        }
        fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
            Box::pin(async move { ToolExecutionResult::ok_text(exec.call_id.clone(), "ok") })
        }
    }
    impl Plugin for DummyToolPlugin {
        fn name(&self) -> &'static str {
            self.0
        }
        fn apply<'a>(
            &'a self,
            ctx: &'a Context,
            _config: Value,
        ) -> BoxFuture<'a, anyhow::Result<()>> {
            Box::pin(async move {
                if let Some(tools) = ctx.get::<ToolsService>() {
                    let d = tools.register(Arc::new(DummyTool(self.0)));
                    ctx.fiber().add_disposer(d);
                }
                Ok(())
            })
        }
    }

    #[tokio::test]
    async fn presets_isolate_tools_prompts_and_persist_blank_selection() {
        let ctx = Context::root();
        let proj = SessionProjectionRegistry::new(&ctx);
        let store = SessionStore::new(ctx.clone());
        AgentPlugin.apply(&ctx, Value::Null).await.unwrap();

        let mut preg = PluginRegistry::new();
        preg.register(Arc::new(PersonaPlugin));
        preg.register(Arc::new(DummyToolPlugin("alpha_tool")));
        preg.register(Arc::new(DummyToolPlugin("beta_tool")));
        let preg = Arc::new(preg);
        ctx.provide_named("pluginRegistry", Arc::clone(&preg));

        let reg = AgentPresetRegistry::new(&ctx, AgentPresetRegistryConfig::default());
        reg.register_and_mount(PresetDefinition {
            id: "alpha".into(),
            order: 1,
            description: "alpha".into(),
            plugins: vec![
                EntryOptions {
                    name: Some("persona".into()),
                    config: json!({ "prefix": "Alpha {{model}}" }),
                    ..Default::default()
                },
                EntryOptions {
                    name: Some("alpha_tool".into()),
                    ..Default::default()
                },
            ],
        })
        .await
        .unwrap();
        reg.register_and_mount(PresetDefinition {
            id: "beta".into(),
            order: 2,
            description: "beta".into(),
            plugins: vec![
                EntryOptions {
                    name: Some("persona".into()),
                    config: json!({
                        "prefix": "Beta {{model}} only",
                        "complete": true,
                        "includeRuntimeContext": false
                    }),
                    ..Default::default()
                },
                EntryOptions {
                    name: Some("beta_tool".into()),
                    ..Default::default()
                },
            ],
        })
        .await
        .unwrap();

        let alpha_ctx = reg.context_for_preset(Some("alpha"));
        let beta_ctx = reg.context_for_preset(Some("beta"));
        assert!(
            alpha_ctx
                .get::<ToolsService>()
                .unwrap()
                .get("alpha_tool")
                .is_some()
        );
        assert!(
            alpha_ctx
                .get::<ToolsService>()
                .unwrap()
                .get("beta_tool")
                .is_none()
        );
        assert!(
            beta_ctx
                .get::<ToolsService>()
                .unwrap()
                .get("beta_tool")
                .is_some()
        );
        assert!(
            beta_ctx
                .get::<ToolsService>()
                .unwrap()
                .get("alpha_tool")
                .is_none()
        );

        assert_eq!(
            beta_ctx
                .get::<SystemPromptService>()
                .unwrap()
                .assemble("deepseek-chat"),
            "Beta deepseek-chat only"
        );

        // Blank session selection emits `agent-preset/selected` & updates projection.
        let sid = SessionId::new("s_preset");
        let sess = store
            .create(
                sid.clone(),
                SessionHeaderMeta {
                    agent_preset: Some("alpha".into()),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(reg.preset_for_session(&sess), "alpha");
        reg.select_for_session(&sess, "beta").unwrap();
        assert_eq!(reg.preset_for_session(&sess), "beta");
        assert_eq!(
            proj.state_of(&sess, PROJECTION_AGENT_PRESET),
            Some(Value::String("beta".into()))
        );

        // Once a turn starts, preset selection cannot change.
        sess.append(SessionEventData::TurnStart { turn: 1 }, None, None)
            .unwrap();
        assert!(reg.select_for_session(&sess, "alpha").is_err());

        let _ = CancellationToken::new();
    }

    #[test]
    fn reload_config_updates_defaults_without_rebuilding_presets() {
        let ctx = Context::root();
        let registry = AgentPresetRegistry::new(&ctx, AgentPresetRegistryConfig::default());
        registry
            .reload_config(&json!({ "default": "standard", "selectedDefault": "standard" }))
            .unwrap();
        assert_eq!(registry.effective_default_id(), "standard");
        let error = registry
            .reload_config(&json!({ "default": "standard", "selectedDefault": "missing" }))
            .unwrap_err();
        assert!(error.to_string().contains("unknown agent preset"));
        assert_eq!(registry.effective_default_id(), "standard");
    }
}
