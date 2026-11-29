use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use dsh_llm::ToolSchema;
use dsh_scope::{AnonymousEntries, ScopeKey, ScopedLayers, scope_of};
use dsh_session::{Session, SessionDisposedEvent};
use dsh_session_projection::SessionProjectionRegistry;
use dsh_util::SessionId;
use parking_lot::RwLock;
use serde::Deserialize;
use serde_json::Value;

mod admission;
mod projection;
mod surface;

pub use admission::{
    RenderedSection, SystemAdmission, SystemUpdate, assemble_system_admission,
    assert_distinct_sections, compare_names, compare_sections,
};
pub use projection::{
    CommittedSection, SectionAdmissions, SectionAdmissionsProjection, apply_section_admission,
};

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

/// Compatibility input for a static prompt section.
#[derive(Debug, Clone)]
pub struct PromptSection {
    pub name: String,
    pub order: i32,
    pub text: String,
}

/// Compatibility input for a static section with transition metadata.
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
    fn from(section: PromptSection) -> Self {
        Self {
            name: section.name,
            order: section.order,
            text: section.text,
            interpolate: true,
            complete: false,
            replacement: None,
            retirement: None,
        }
    }
}

/// Context supplied to one prompt assembly.
#[derive(Clone)]
pub struct AssembleContext {
    pub session: Option<Arc<Session>>,
    pub scope: Option<ScopeKey>,
    pub model: String,
    pub signal: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
}

#[derive(Clone)]
pub struct PromptPresentation {
    pub sections: Vec<AssembledSection>,
    pub contexts: Vec<AssembledContext>,
    pub variables: HashMap<String, Option<String>>,
}

/// Dynamic section registration input.
#[derive(Clone)]
pub struct PromptSectionProvider {
    pub name: String,
    pub order: f64,
    pub text: Arc<dyn Fn(&AssembleContext) -> String + Send + Sync>,
    pub interpolate: Option<bool>,
    pub complete: Option<bool>,
    pub replacement: Option<String>,
    pub retirement: Option<String>,
}

impl PromptSectionProvider {
    pub fn new<F>(name: impl Into<String>, order: f64, text: F) -> Self
    where
        F: Fn(&AssembleContext) -> String + Send + Sync + 'static,
    {
        Self {
            name: name.into(),
            order,
            text: Arc::new(text),
            interpolate: None,
            complete: None,
            replacement: None,
            retirement: None,
        }
    }
}

/// Tool schemas contributed by one provider for a specific assembly.
#[derive(Debug, Clone)]
pub struct ToolProviderResult {
    pub schemas: Vec<ToolSchema>,
    /// Pre-restriction tool universe used to validate configured ordering.
    pub known_names: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AssembledSection {
    pub name: String,
    pub order: f64,
    pub text: String,
    pub interpolate: bool,
    pub complete: bool,
    pub replacement: Option<String>,
    pub retire: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AssembledContext {
    pub name: String,
    pub text: String,
    pub interpolate: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContextSnapshotSection {
    pub name: String,
    pub text: String,
}

/// Captured model inputs plus the session-bound admission closure.
pub struct PromptAssembly {
    pub sections: Vec<AssembledSection>,
    pub contexts: Vec<AssembledContext>,
    pub variables: HashMap<String, Option<String>>,
    pub tools: Vec<ToolSchema>,
    captured_sections: Vec<RenderedSection>,
    session: Option<Arc<Session>>,
    admission: Option<Arc<SessionProjectionRegistry>>,
}

impl PromptAssembly {
    /// Render the current presentation for diagnostics and compatibility callers.
    pub fn render_prompt(&self) -> String {
        let vars: HashMap<String, String> = self
            .variables
            .iter()
            .filter_map(|(name, value)| value.as_ref().map(|value| (name.clone(), value.clone())))
            .collect();
        self.sections
            .iter()
            .filter(|section| !section.retire)
            .map(|section| {
                if section.interpolate {
                    interpolate_lenient(&section.text, &vars)
                } else {
                    section.text.clone()
                }
            })
            .map(|text| text.trim().to_string())
            .filter(|text| !text.is_empty())
            .collect::<Vec<_>>()
            .join("\n\n")
    }

    /// Return the durable writes for one attempt. Retries write only a pending rebuild.
    pub fn system_updates(&self, retry: bool) -> anyhow::Result<Vec<SystemUpdate>> {
        let Some(session) = self.session.as_ref() else {
            return Ok(Vec::new());
        };
        let admission = self
            .admission
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("systemSections projection is not registered"))?;
        let raw = admission
            .state_of(session, "systemSections")
            .ok_or_else(|| anyhow::anyhow!("systemSections projection is not registered"))?;
        let state: SectionAdmissions = serde_json::from_value(raw)
            .map_err(|error| anyhow::anyhow!("invalid systemSections state: {error}"))?;
        if retry && !state.needs_rebuild {
            return Ok(Vec::new());
        }

        match assemble_system_admission(&state, &self.captured_sections) {
            SystemAdmission::Append { messages } => {
                if messages.is_empty()
                    && surface::fold_surface(&session.snapshot_events()).is_empty()
                {
                    return Ok(vec![SystemUpdate::append_empty()]);
                }
                Ok(messages.into_iter().map(SystemUpdate::append).collect())
            }
            SystemAdmission::Rebuild { message } => {
                let nodes = surface::system_nodes(&session.snapshot_events());
                let Some((head, additions)) = nodes.split_first() else {
                    return Ok(vec![SystemUpdate::append(message)]);
                };
                let mut updates = Vec::new();
                for addition in additions {
                    if !addition.is_empty {
                        updates.push(SystemUpdate::clear(addition.seq));
                    }
                }
                updates.push(SystemUpdate::replace(message, head.seq));
                Ok(updates)
            }
        }
    }
}

type SectionText = Arc<dyn Fn(&AssembleContext) -> String + Send + Sync>;
type ToolProvider = Arc<dyn Fn(&AssembleContext) -> ToolProviderResult + Send + Sync>;
type VariableProvider = Arc<dyn Fn(&AssembleContext) -> Option<String> + Send + Sync>;
type ContextRenderer = Arc<dyn Fn(&SessionId) -> Option<String> + Send + Sync>;

#[derive(Clone)]
struct SectionDefinition {
    name: String,
    order: f64,
    text: SectionText,
    interpolate: bool,
    complete: bool,
    replacement: Option<String>,
    retirement: Option<String>,
}

#[derive(Clone)]
struct SectionRegistration {
    id: u64,
    definition: SectionDefinition,
    /// Zero means live; otherwise the service-local disposal order.
    disposed_at: Arc<AtomicU64>,
}

impl SectionRegistration {
    fn is_live(&self) -> bool {
        self.disposed_at.load(Ordering::Acquire) == 0
    }

    fn disposal_order(&self) -> u64 {
        self.disposed_at.load(Ordering::Acquire)
    }
}

#[derive(Clone)]
struct NamedRegistration<T> {
    id: u64,
    value: T,
}

#[derive(Clone)]
struct ContextEntry {
    name: String,
    order: i32,
    required: bool,
    interpolate: bool,
    renderer: ContextRenderer,
}

#[derive(Default)]
struct PromptLayer {
    sections: RwLock<HashMap<String, Vec<SectionRegistration>>>,
    contexts: RwLock<HashMap<String, Vec<NamedRegistration<ContextEntry>>>>,
    runtime_context_suppressors: AnonymousEntries<()>,
    tool_providers: AnonymousEntries<ToolProvider>,
    variables: RwLock<HashMap<String, Vec<NamedRegistration<VariableProvider>>>>,
}

struct PromptRegistry {
    layers: ScopedLayers<PromptLayer>,
    next_registration_id: AtomicU64,
    retirement_order: AtomicU64,
}

impl PromptRegistry {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            layers: ScopedLayers::new(PromptLayer::default()),
            next_registration_id: AtomicU64::new(1),
            retirement_order: AtomicU64::new(1),
        })
    }

    fn next_id(&self) -> u64 {
        self.next_registration_id.fetch_add(1, Ordering::Relaxed)
    }

    fn next_disposal_order(&self) -> u64 {
        self.retirement_order.fetch_add(1, Ordering::Relaxed)
    }
}

type CapturedSources = HashMap<String, Vec<SectionRegistration>>;

/// Registry and assembly service for system sections, runtime context, tools, and variables.
pub struct SystemPromptService {
    ctx: Context,
    scope: Option<ScopeKey>,
    registry: Arc<PromptRegistry>,
    session_sources: RwLock<HashMap<SessionId, CapturedSources>>,
    complete_prompt: RwLock<Option<String>>,
    suppress_runtime_context: RwLock<bool>,
    tool_order: RwLock<Option<Vec<String>>>,
}

impl SystemPromptService {
    pub fn standalone() -> Self {
        Self {
            ctx: Context::root(),
            scope: None,
            registry: PromptRegistry::new(),
            session_sources: RwLock::new(HashMap::new()),
            complete_prompt: RwLock::new(None),
            suppress_runtime_context: RwLock::new(false),
            tool_order: RwLock::new(None),
        }
    }

    pub fn new(ctx: Context, cfg: SystemPromptConfig) -> Arc<Self> {
        let scope = scope_of(&ctx);
        let svc = Arc::new(Self {
            ctx: ctx.clone(),
            scope,
            registry: PromptRegistry::new(),
            session_sources: RwLock::new(HashMap::new()),
            complete_prompt: RwLock::new(None),
            suppress_runtime_context: RwLock::new(false),
            tool_order: RwLock::new(None),
        });

        if let Some(order) = cfg.tool_order {
            svc.set_tool_order(Some(order))
                .expect("valid default tool order");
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
            )
            .expect("valid default identity section");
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

        let weak = Arc::downgrade(&svc);
        let disposed = ctx.on_emit::<SessionDisposedEvent, _>("session/disposed", move |event| {
            if let Some(service) = weak.upgrade() {
                service.session_sources.write().remove(&event.session_id);
            }
        });
        ctx.fiber().add_disposer(disposed);
        ctx.provide_named("systemPrompt", Arc::clone(&svc));
        svc
    }

    pub fn set_complete_prompt(&self, prompt: Option<String>) {
        *self.complete_prompt.write() = prompt;
        self.ctx.emit("system-prompt/change", &());
    }

    pub fn set_suppress_runtime_context(&self, suppress: bool) {
        *self.suppress_runtime_context.write() = suppress;
        self.ctx.emit("system-prompt/change", &());
    }

    pub fn is_runtime_context_suppressed(&self) -> bool {
        *self.suppress_runtime_context.read()
    }

    pub fn set_tool_order(&self, order: Option<Vec<String>>) -> anyhow::Result<()> {
        if let Some(order) = order.as_ref() {
            validate_tool_order(order)?;
        }
        *self.tool_order.write() = order;
        self.ctx.emit("system-prompt/change", &());
        Ok(())
    }

    fn register_section(&self, ctx: &Context, definition: SectionDefinition) -> Disposer {
        let layer = self.registry.layers.layer_for(ctx);
        let id = self.registry.next_id();
        let registration = SectionRegistration {
            id,
            definition,
            disposed_at: Arc::new(AtomicU64::new(0)),
        };
        layer
            .sections
            .write()
            .entry(registration.definition.name.clone())
            .or_default()
            .push(registration.clone());

        let registry = Arc::clone(&self.registry);
        let layer_for_cleanup = Arc::clone(&layer);
        let name = registration.definition.name.clone();
        let registration_for_cleanup = registration.clone();
        let ctx_for_cleanup = ctx.clone();
        let disposer = Disposer::new(move || {
            registration_for_cleanup
                .disposed_at
                .store(registry.next_disposal_order(), Ordering::Release);
            let mut sections = layer_for_cleanup.sections.write();
            if let Some(registrations) = sections.get_mut(&name) {
                registrations.retain(|item| item.id != id);
                if registrations.is_empty() {
                    sections.remove(&name);
                }
            }
            drop(sections);
            ctx_for_cleanup.emit("system-prompt/change", &());
        });
        ctx.fiber().add_disposer(disposer.clone());
        ctx.emit("system-prompt/change", &());
        disposer
    }

    pub fn add_section(&self, ctx: &Context, section: PromptSection) -> Disposer {
        self.add_section_spec(ctx, section.into())
            .expect("static prompt section is valid")
    }

    pub fn add_section_spec(
        &self,
        ctx: &Context,
        section: PromptSectionSpec,
    ) -> anyhow::Result<Disposer> {
        if section
            .retirement
            .as_ref()
            .is_some_and(|text| text.trim().is_empty())
        {
            anyhow::bail!(
                "retirement for prompt section \"{}\" requires nonempty literal text",
                section.name
            );
        }
        let text = section.text.clone();
        self.register_section(
            ctx,
            SectionDefinition {
                name: section.name,
                order: section.order as f64,
                text: Arc::new(move |_| text.clone()),
                interpolate: section.interpolate,
                complete: section.complete,
                replacement: section.replacement,
                retirement: section.retirement,
            },
        )
        .pipe(Ok)
    }

    pub fn add_dynamic_section(
        &self,
        ctx: &Context,
        section: PromptSectionProvider,
    ) -> anyhow::Result<Disposer> {
        if section.name.is_empty() {
            anyhow::bail!("prompt section name must be nonempty");
        }
        if !section.order.is_finite() {
            anyhow::bail!(
                "prompt section \"{}\" order must be a finite number",
                section.name
            );
        }
        if section
            .retirement
            .as_ref()
            .is_some_and(|text| text.trim().is_empty())
        {
            anyhow::bail!(
                "retirement for prompt section \"{}\" requires nonempty literal text",
                section.name
            );
        }
        self.register_section(
            ctx,
            SectionDefinition {
                name: section.name,
                order: section.order,
                text: section.text,
                interpolate: section.interpolate.unwrap_or(true),
                complete: section.complete.unwrap_or(false),
                replacement: section.replacement,
                retirement: section.retirement,
            },
        )
        .pipe(Ok)
    }

    fn register_variable(
        &self,
        ctx: &Context,
        name: String,
        provider: VariableProvider,
    ) -> Disposer {
        let layer = self.registry.layers.layer_for(ctx);
        let id = self.registry.next_id();
        layer
            .variables
            .write()
            .entry(name.clone())
            .or_default()
            .push(NamedRegistration {
                id,
                value: provider,
            });
        let layer_for_cleanup = Arc::clone(&layer);
        let inner = Disposer::new(move || {
            let mut variables = layer_for_cleanup.variables.write();
            if let Some(registrations) = variables.get_mut(&name) {
                registrations.retain(|item| item.id != id);
                if registrations.is_empty() {
                    variables.remove(&name);
                }
            }
        });
        let disposer = track_change(ctx, inner);
        ctx.emit("system-prompt/change", &());
        disposer
    }

    pub fn add_variable<F>(&self, ctx: &Context, name: impl Into<String>, provider: F) -> Disposer
    where
        F: Fn() -> Option<String> + Send + Sync + 'static,
    {
        self.register_variable(ctx, name.into(), Arc::new(move |_| provider()))
    }

    fn register_context(&self, ctx: &Context, entry: ContextEntry) -> Disposer {
        let layer = self.registry.layers.layer_for(ctx);
        let id = self.registry.next_id();
        let name = entry.name.clone();
        layer
            .contexts
            .write()
            .entry(name.clone())
            .or_default()
            .push(NamedRegistration { id, value: entry });
        let layer_for_cleanup = Arc::clone(&layer);
        let inner = Disposer::new(move || {
            let mut contexts = layer_for_cleanup.contexts.write();
            if let Some(registrations) = contexts.get_mut(&name) {
                registrations.retain(|item| item.id != id);
                if registrations.is_empty() {
                    contexts.remove(&name);
                }
            }
        });
        let disposer = track_change(ctx, inner);
        ctx.emit("system-prompt/change", &());
        disposer
    }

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
        self.register_context(
            ctx,
            ContextEntry {
                name: name.clone(),
                order,
                required,
                interpolate,
                renderer: Arc::new(renderer),
            },
        )
    }

    pub fn add_tool_provider<F>(&self, ctx: &Context, provider: F) -> Disposer
    where
        F: Fn(&AssembleContext) -> ToolProviderResult + Send + Sync + 'static,
    {
        let layer = self.registry.layers.layer_for(ctx);
        let inner = layer.tool_providers.insert(Arc::new(provider));
        let disposer = track_change(ctx, inner);
        ctx.emit("system-prompt/change", &());
        disposer
    }

    pub fn suppress_runtime_context(&self, ctx: &Context) -> Disposer {
        let layer = self.registry.layers.layer_for(ctx);
        let inner = layer.runtime_context_suppressors.insert(());
        let disposer = track_change(ctx, inner);
        ctx.emit("system-prompt/change", &());
        disposer
    }

    fn effective_sections(
        &self,
        ctx: &Context,
        scope: Option<ScopeKey>,
    ) -> (
        HashMap<String, SectionDefinition>,
        HashMap<String, Vec<SectionRegistration>>,
    ) {
        let mut definitions = HashMap::new();
        let mut visible = HashMap::new();
        for layer in self.registry.layers.visible_layers(ctx, scope) {
            let sections = layer.sections.read();
            for (name, registrations) in sections.iter() {
                let mut all: Vec<SectionRegistration> = visible.remove(name).unwrap_or_default();
                all.extend(registrations.iter().cloned());
                visible.insert(name.clone(), all);
                for registration in registrations {
                    definitions.insert(name.clone(), registration.definition.clone());
                }
            }
        }
        (definitions, visible)
    }

    fn effective_contexts(&self, ctx: &Context, scope: Option<ScopeKey>) -> Vec<ContextEntry> {
        let mut entries = Vec::new();
        let mut index_by_name = HashMap::new();
        for layer in self.registry.layers.visible_layers(ctx, scope) {
            let mut registrations: Vec<_> = layer
                .contexts
                .read()
                .values()
                .filter_map(|registrations| registrations.last())
                .cloned()
                .collect();
            registrations.sort_by_key(|registration| registration.id);
            for registration in registrations {
                let entry = registration.value;
                if let Some(index) = index_by_name.get(&entry.name) {
                    entries[*index] = entry;
                } else {
                    index_by_name.insert(entry.name.clone(), entries.len());
                    entries.push(entry);
                }
            }
        }
        entries.sort_by_key(|entry| entry.order);
        entries
    }

    fn effective_variables(
        &self,
        ctx: &Context,
        scope: Option<ScopeKey>,
    ) -> HashMap<String, VariableProvider> {
        let mut providers = HashMap::new();
        for layer in self.registry.layers.visible_layers(ctx, scope) {
            for (name, registrations) in layer.variables.read().iter() {
                if let Some(registration) = registrations.last() {
                    providers.insert(name.clone(), registration.value.clone());
                }
            }
        }
        providers
    }

    fn effective_tool_providers(
        &self,
        ctx: &Context,
        scope: Option<ScopeKey>,
    ) -> Vec<ToolProvider> {
        self.registry
            .layers
            .visible_layers(ctx, scope)
            .into_iter()
            .flat_map(|layer| layer.tool_providers.snapshot_cloned())
            .collect()
    }

    fn runtime_context_suppressed(&self, ctx: &Context, scope: Option<ScopeKey>) -> bool {
        *self.suppress_runtime_context.read()
            || self
                .registry
                .layers
                .visible_layers(ctx, scope)
                .iter()
                .any(|layer| !layer.runtime_context_suppressors.is_empty())
    }

    pub fn render_context_sections(&self, session_id: &SessionId) -> Vec<ContextSnapshotSection> {
        let entries = self.effective_contexts(&self.ctx, self.scope);
        let vars = self
            .effective_variables(&self.ctx, self.scope)
            .into_iter()
            .filter_map(|(name, provider)| {
                provider(&AssembleContext {
                    session: None,
                    scope: self.scope,
                    model: String::new(),
                    signal: None,
                })
                .map(|value| (name, value))
            })
            .collect();
        let suppressed = self.runtime_context_suppressed(&self.ctx, self.scope);
        let mut out = Vec::new();
        for entry in entries {
            if suppressed && !entry.required {
                continue;
            }
            let Some(raw) = (entry.renderer)(session_id) else {
                continue;
            };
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
        out
    }

    pub fn assemble_context(&self, session_id: &SessionId) -> String {
        let sections = self.render_context_sections(session_id);
        let body: Vec<&str> = sections
            .iter()
            .map(|section| section.text.as_str())
            .collect();
        let joined = body.join("\n\n");
        if joined.is_empty() {
            String::new()
        } else {
            format!(
                "Current runtime context. This snapshot supersedes earlier runtime-context snapshots.\n\n{joined}"
            )
        }
    }

    /// Legacy string assembly used by callers that do not yet pass a Session.
    pub fn assemble(&self, model: &str) -> String {
        if let Some(complete) = self.complete_prompt.read().as_ref() {
            let vars = self.resolve_variables(Some(model));
            return interpolate_lenient(complete, &vars).trim().to_string();
        }
        let context = AssembleContext {
            session: None,
            scope: self.scope,
            model: model.to_string(),
            signal: None,
        };
        let (mut definitions, _) = self.effective_sections(&self.ctx, self.scope);
        let mut sections: Vec<SectionDefinition> =
            definitions.drain().map(|(_, value)| value).collect();
        sections.sort_by(|left, right| {
            compare_sections(&left.name, left.order, &right.name, right.order)
        });
        if let Some(complete) = sections.iter().find(|section| section.complete) {
            let text = (complete.text)(&context);
            return if complete.interpolate {
                interpolate_lenient(&text, &self.resolve_variables(Some(model)))
            } else {
                text
            }
            .trim()
            .to_string();
        }
        let vars = self.resolve_variables(Some(model));
        sections
            .into_iter()
            .map(|section| {
                let text = (section.text)(&context);
                if section.interpolate {
                    interpolate_lenient(&text, &vars)
                } else {
                    text
                }
            })
            .map(|text| text.trim().to_string())
            .filter(|text| !text.is_empty())
            .collect::<Vec<_>>()
            .join("\n\n")
    }

    /// Assemble and capture all model inputs for one Session/scope.
    pub async fn assemble_for(
        &self,
        ctx: &Context,
        context: &AssembleContext,
    ) -> anyhow::Result<PromptAssembly> {
        let scope = context.scope.or(self.scope);
        let (definitions, visible) = self.effective_sections(ctx, scope);
        let admission =
            if context.session.is_some() {
                Some(ctx.get::<SessionProjectionRegistry>().ok_or_else(|| {
                    anyhow::anyhow!("sessionProjections service is not available")
                })?)
            } else {
                None
            };
        let committed = if let (Some(session), Some(admission)) =
            (context.session.as_ref(), admission.as_ref())
        {
            let raw = admission
                .state_of(session, "systemSections")
                .ok_or_else(|| anyhow::anyhow!("systemSections projection is not registered"))?;
            serde_json::from_value::<SectionAdmissions>(raw)
                .map_err(|error| anyhow::anyhow!("invalid systemSections state: {error}"))?
        } else {
            SectionAdmissions::empty()
        };

        let variable_providers = self.effective_variables(ctx, scope);
        let mut variables = HashMap::from([("model".to_string(), Some(context.model.clone()))]);
        for (name, provider) in variable_providers {
            variables.insert(name, provider(context));
        }
        let vars: HashMap<String, String> = variables
            .iter()
            .filter_map(|(name, value)| value.as_ref().map(|value| (name.clone(), value.clone())))
            .collect();

        let mut assembled = Vec::new();
        let mut captured = Vec::new();
        let mut complete_sections = Vec::new();
        for definition in definitions.values().cloned() {
            let raw_text = (definition.text)(context);
            let rendered_text = if definition.interpolate {
                interpolate_lenient(&raw_text, &vars)
            } else {
                raw_text.clone()
            };
            let section = AssembledSection {
                name: definition.name.clone(),
                order: definition.order,
                text: raw_text,
                interpolate: definition.interpolate,
                complete: definition.complete,
                replacement: definition.replacement.clone(),
                retire: false,
            };
            if definition.complete {
                complete_sections.push(section.clone());
            }
            captured.push(RenderedSection::Active {
                name: definition.name,
                order: definition.order,
                text: rendered_text.trim().to_string(),
                replacement: definition.replacement,
                complete: definition.complete,
            });
            assembled.push(section);
        }

        if let Some(session) = context.session.as_ref() {
            let mut all_sources = self.session_sources.write();
            let sources = all_sources.entry(session.id().clone()).or_default();
            for (name, registrations) in visible {
                sources.insert(name, registrations);
            }
            let mut stale = Vec::new();
            for (name, registrations) in sources.iter() {
                if definitions.contains_key(name) {
                    continue;
                }
                let last_disposed = registrations
                    .iter()
                    .filter(|registration| !registration.is_live())
                    .max_by_key(|registration| registration.disposal_order());
                let Some(registration) = last_disposed else {
                    continue;
                };
                if !committed.contains(name) {
                    stale.push(name.clone());
                    continue;
                }
                let definition = &registration.definition;
                let notice = definition.retirement.clone().unwrap_or_else(|| {
                    format!("The earlier instructions from {name} no longer apply.")
                });
                assembled.push(AssembledSection {
                    name: name.clone(),
                    order: definition.order,
                    text: notice.clone(),
                    interpolate: false,
                    complete: false,
                    replacement: None,
                    retire: true,
                });
                captured.push(RenderedSection::Retired {
                    name: name.clone(),
                    order: definition.order,
                    notice,
                    complete: false,
                });
            }
            for name in stale {
                sources.remove(&name);
            }
        }

        if complete_sections.len() > 1 {
            anyhow::bail!(
                "multiple complete prompt sections are active: {}",
                complete_sections
                    .iter()
                    .map(|section| format!("{:?}", section.name))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
        }
        if let Some(complete) = complete_sections.into_iter().next() {
            let rendered = if complete.interpolate {
                interpolate_lenient(&complete.text, &vars)
            } else {
                complete.text.clone()
            };
            assembled = vec![complete.clone()];
            captured = vec![RenderedSection::Active {
                name: complete.name,
                order: complete.order,
                text: rendered.trim().to_string(),
                replacement: complete.replacement,
                complete: true,
            }];
        }

        if let Some(complete) = self.complete_prompt.read().as_ref() {
            let section = AssembledSection {
                name: "deployment:complete".into(),
                order: 0.0,
                text: complete.clone(),
                interpolate: true,
                complete: true,
                replacement: None,
                retire: false,
            };
            assembled = vec![section.clone()];
            captured = vec![RenderedSection::Active {
                name: section.name,
                order: section.order,
                text: interpolate_lenient(&section.text, &vars).trim().to_string(),
                replacement: None,
                complete: true,
            }];
        }

        assembled.sort_by(|left, right| {
            compare_sections(&left.name, left.order, &right.name, right.order)
        });
        captured.sort_by(|left, right| {
            compare_sections(left.name(), left.order(), right.name(), right.order())
        });
        assert_distinct_sections(&captured)?;

        let context_session_id = context
            .session
            .as_ref()
            .map(|session| session.id().clone())
            .unwrap_or_else(|| SessionId::new(""));
        let contexts = self
            .effective_contexts(ctx, scope)
            .into_iter()
            .filter(|entry| !self.runtime_context_suppressed(ctx, scope) || entry.required)
            .map(|entry| AssembledContext {
                name: entry.name,
                text: (entry.renderer)(&context_session_id).unwrap_or_default(),
                interpolate: entry.interpolate,
            })
            .collect();

        if context.signal.as_ref().is_some_and(|signal| signal()) {
            anyhow::bail!("system prompt assembly cancelled");
        }
        let protected_complete = assembled.iter().find(|section| section.complete).cloned();
        let presentation = PromptPresentation {
            sections: assembled,
            contexts,
            variables,
        };
        let scoped_ctx = scope.map_or_else(|| ctx.clone(), |scope| ctx.with_scope(scope));
        let presentation = scoped_ctx
            .waterfall(
                "system-prompt/assemble",
                (presentation, context.clone()),
                |(presentation, _)| Box::pin(async move { Ok::<_, String>(presentation) }),
            )
            .await;
        if context.signal.as_ref().is_some_and(|signal| signal()) {
            anyhow::bail!("system prompt assembly cancelled");
        }
        let mut presentation = presentation.map_err(anyhow::Error::msg)?;
        if let Some(complete) = protected_complete {
            presentation.sections = vec![complete];
        }
        if self.runtime_context_suppressed(ctx, scope) {
            let required_names: HashSet<_> = self
                .effective_contexts(ctx, scope)
                .into_iter()
                .filter(|entry| entry.required)
                .map(|entry| entry.name)
                .collect();
            presentation
                .contexts
                .retain(|entry| required_names.contains(&entry.name));
        }
        presentation.sections.sort_by(|left, right| {
            compare_sections(&left.name, left.order, &right.name, right.order)
        });
        assembled = presentation.sections;
        let contexts = presentation.contexts;
        let variables = presentation.variables;
        captured = assembled
            .iter()
            .map(|section| {
                let text = if section.interpolate {
                    interpolate_lenient(
                        &section.text,
                        &variables
                            .iter()
                            .filter_map(|(name, value)| {
                                value.as_ref().map(|value| (name.clone(), value.clone()))
                            })
                            .collect(),
                    )
                } else {
                    section.text.clone()
                };
                if section.retire {
                    RenderedSection::Retired {
                        name: section.name.clone(),
                        order: section.order,
                        notice: text.trim().to_string(),
                        complete: section.complete,
                    }
                } else {
                    RenderedSection::Active {
                        name: section.name.clone(),
                        order: section.order,
                        text: text.trim().to_string(),
                        replacement: section.replacement.clone(),
                        complete: section.complete,
                    }
                }
            })
            .collect();
        captured.sort_by(|left, right| {
            compare_sections(left.name(), left.order(), right.name(), right.order())
        });
        assert_distinct_sections(&captured)?;

        let mut tools = Vec::new();
        let mut known_names = HashSet::new();
        for provider in self.effective_tool_providers(ctx, scope) {
            let result = provider(context);
            known_names.extend(result.known_names.unwrap_or_else(|| {
                result
                    .schemas
                    .iter()
                    .map(|tool| tool.name.clone())
                    .collect()
            }));
            tools.extend(result.schemas);
        }
        let tools = self.order_tools_checked(tools, known_names)?;

        Ok(PromptAssembly {
            sections: assembled,
            contexts,
            variables,
            tools,
            captured_sections: captured,
            session: context.session.clone(),
            admission,
        })
    }

    pub fn refresh_context(
        &self,
        ctx: &Context,
        assembly: &PromptAssembly,
        context: &AssembleContext,
    ) -> PromptAssembly {
        let scope = context.scope.or(self.scope);
        let providers = self.effective_contexts(ctx, scope);
        let mut required: Vec<_> = providers.iter().filter(|entry| entry.required).cloned().collect();
        let suppressed = self.runtime_context_suppressed(ctx, scope);
        let session_id = context.session.as_ref().map(|session| session.id().clone())
            .unwrap_or_else(|| SessionId::new(""));
        let mut contexts = Vec::new();
        for accepted in &assembly.contexts {
            let provider = providers.iter().find(|entry| entry.name == accepted.name);
            if let Some(index) = required.iter().position(|entry| entry.name == accepted.name) {
                required.remove(index);
            }
            if suppressed && !provider.is_some_and(|entry| entry.required) {
                continue;
            }
            contexts.push(match provider {
                Some(entry) => AssembledContext {
                    name: entry.name.clone(),
                    text: (entry.renderer)(&session_id).unwrap_or_default(),
                    interpolate: entry.interpolate,
                },
                None => accepted.clone(),
            });
        }
        for entry in required {
            let index = contexts.iter().position(|existing| providers.iter()
                .find(|provider| provider.name == existing.name)
                .is_some_and(|provider| provider.order > entry.order))
                .unwrap_or(contexts.len());
            contexts.insert(index, AssembledContext {
                name: entry.name.clone(),
                text: (entry.renderer)(&session_id).unwrap_or_default(),
                interpolate: entry.interpolate,
            });
        }
        PromptAssembly {
            sections: assembly.sections.clone(),
            contexts,
            variables: assembly.variables.clone(),
            tools: assembly.tools.clone(),
            captured_sections: assembly.captured_sections.clone(),
            session: assembly.session.clone(),
            admission: assembly.admission.clone(),
        }
    }

    fn resolve_variables(&self, model: Option<&str>) -> HashMap<String, String> {
        let mut out = HashMap::new();
        if let Some(model) = model {
            out.insert("model".to_string(), model.to_string());
        }
        let context = AssembleContext {
            session: None,
            scope: self.scope,
            model: model.unwrap_or_default().to_string(),
            signal: None,
        };
        for (name, provider) in self.effective_variables(&self.ctx, self.scope) {
            if let Some(value) = provider(&context) {
                out.insert(name, value);
            }
        }
        out
    }

    /// Order tool schemas canonically. Compatibility wrapper retains the legacy infallible API.
    pub fn order_tools(&self, mut tools: Vec<ToolSchema>) -> Vec<ToolSchema> {
        let order = self.tool_order.read().clone();
        let Some(order) = order else {
            tools.sort_by(|left, right| compare_names(&left.name, &right.name));
            return tools;
        };
        let listed: HashSet<&str> = order.iter().map(String::as_str).collect();
        let mut rest: Vec<ToolSchema> = tools
            .iter()
            .filter(|tool| !listed.contains(tool.name.as_str()))
            .cloned()
            .collect();
        rest.sort_by(|left, right| compare_names(&left.name, &right.name));
        let mut by_name: HashMap<String, Vec<ToolSchema>> = HashMap::new();
        for tool in tools {
            if listed.contains(tool.name.as_str()) {
                by_name.entry(tool.name.clone()).or_default().push(tool);
            }
        }
        let mut ordered = Vec::new();
        for name in order {
            if name == TOOL_ORDER_REST {
                ordered.append(&mut rest);
            } else if let Some(group) = by_name.remove(&name) {
                ordered.extend(group);
            }
        }
        ordered
    }

    fn order_tools_checked(
        &self,
        mut tools: Vec<ToolSchema>,
        known_names: HashSet<String>,
    ) -> anyhow::Result<Vec<ToolSchema>> {
        if tools.iter().any(|tool| tool.name == TOOL_ORDER_REST) {
            anyhow::bail!(
                "tool provider returned reserved tool name \"{}\" (reserved for toolOrder's rest entry)",
                TOOL_ORDER_REST
            );
        }
        let Some(order) = self.tool_order.read().clone() else {
            tools.sort_by(|left, right| compare_names(&left.name, &right.name));
            return Ok(tools);
        };
        let unknown: Vec<&str> = order
            .iter()
            .filter(|name| name.as_str() != TOOL_ORDER_REST && !known_names.contains(*name))
            .map(String::as_str)
            .collect();
        if !unknown.is_empty() {
            anyhow::bail!(
                "toolOrder lists unregistered tool{} {}; known tools: {}",
                if unknown.len() > 1 { "s" } else { "" },
                unknown
                    .iter()
                    .map(|name| format!("\"{}\"", name))
                    .collect::<Vec<_>>()
                    .join(", "),
                {
                    let mut names: Vec<&str> = known_names.iter().map(String::as_str).collect();
                    names.sort_by(|left, right| compare_names(left, right));
                    if names.is_empty() {
                        "(none)".to_string()
                    } else {
                        names.join(", ")
                    }
                }
            );
        }
        Ok(self.order_tools(tools))
    }
}

impl Default for SystemPromptService {
    fn default() -> Self {
        Self::standalone()
    }
}

trait Pipe: Sized {
    fn pipe<T>(self, function: impl FnOnce(Self) -> T) -> T {
        function(self)
    }
}

impl<T> Pipe for T {}

fn track_change(ctx: &Context, inner: Disposer) -> Disposer {
    let ctx_for_cleanup = ctx.clone();
    let disposer = Disposer::new(move || {
        inner.dispose();
        ctx_for_cleanup.emit("system-prompt/change", &());
    });
    ctx.fiber().add_disposer(disposer.clone());
    disposer
}

/// Register the host-only `systemSections` projection when the registry is composed.
pub fn register_section_admission_projection(ctx: &Context) -> anyhow::Result<()> {
    if let Some(registry) = ctx.get::<SessionProjectionRegistry>() {
        let disposer = registry.register(Arc::new(SectionAdmissionsProjection))?;
        ctx.fiber().add_disposer(disposer);
    }
    Ok(())
}

fn validate_tool_order(tool_order: &[String]) -> anyhow::Result<()> {
    let mut seen = HashSet::new();
    for name in tool_order {
        if !seen.insert(name.as_str()) {
            anyhow::bail!("toolOrder lists \"{}\" more than once", name);
        }
    }
    if !seen.contains(TOOL_ORDER_REST) {
        anyhow::bail!(
            "toolOrder must contain the \"{}\" rest entry (where unlisted tools are inserted)",
            TOOL_ORDER_REST
        );
    }
    Ok(())
}

fn interpolate_lenient(text: &str, vars: &HashMap<String, String>) -> String {
    let mut result = String::with_capacity(text.len());
    let mut last = 0;
    while let Some(relative_open) = text[last..].find("{{") {
        let open = last + relative_open;
        let after_open = open + 2;
        if let Some(relative_close) = text[after_open..].find("}}") {
            let close = after_open + relative_close;
            let name = &text[after_open..close];
            if !name.is_empty()
                && !name.contains('{')
                && !name.contains('}')
                && let Some(value) = vars.get(name)
            {
                result.push_str(&text[last..open]);
                result.push_str(value);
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
            register_section_admission_projection(ctx)?;
            let cfg: SystemPromptConfig = if config.is_null() {
                SystemPromptConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            SystemPromptService::new(ctx.clone(), cfg);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;
    use dsh_llm::{MessageSource, SystemPromptMessageSource, create_system_message};
    use dsh_scope::create_scope;
    use dsh_session::{
        CompactionSummaryData, SESSION_FORMAT_VERSION, SeqRange, SessionEvent, SessionEventData,
        SessionHeader, SurfaceOp,
    };
    use dsh_util::SessionSeq;
    use serde_json::json;

    fn tool(name: &str) -> ToolSchema {
        ToolSchema {
            output: None,
            name: name.into(),
            description: String::new(),
            parameters: json!({"type": "object"}),
            defer_loading: None,
        }
    }

    fn session(seed: Vec<SessionEvent>) -> Arc<Session> {
        Arc::new(Session::new(
            SessionHeader {
                version: SESSION_FORMAT_VERSION,
                id: SessionId::new("system-prompt-test"),
                created_at: 0,
                cwd: None,
                parent_session: None,
                is_seeded: false,
                origin: None,
                delegation_depth: Some(0),
                agent_preset: None,
            },
            seed,
            None,
        ))
    }

    fn event(seq: u64, payload: SessionEventData) -> SessionEvent {
        SessionEvent {
            payload,
            seq: SessionSeq(seq),
            time: seq,
            ignorable: None,
            surface_op: None,
            source_event_seqs: None,
        }
    }

    fn projection_context() -> (Context, Arc<SessionProjectionRegistry>) {
        let ctx = Context::root();
        let registry = SessionProjectionRegistry::new(&ctx);
        registry
            .register(Arc::new(SectionAdmissionsProjection))
            .unwrap();
        (ctx, registry)
    }

    fn append_update(session: &Arc<Session>, update: SystemUpdate) {
        session
            .append(
                SessionEventData::SystemMessage {
                    turn: 1,
                    step: 1,
                    message: update.message,
                },
                Some(update.surface_op),
                update.source_event_seqs,
            )
            .unwrap();
    }

    #[tokio::test]
    async fn default_assemble_includes_harness_identity_first() {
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
        )
        .unwrap();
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
        let assembly = svc
            .assemble_for(
                &ctx,
                &AssembleContext {
                    session: None,
                    scope: None,
                    model: "deepseek-chat".into(),
                    signal: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(
            assembly.render_prompt(),
            "You are an AI agent powered by DeepSeek Harness.\n\nCustom persona\n\nSuffix policy"
        );
    }

    #[test]
    fn equal_order_contexts_keep_registration_order() {
        let svc = SystemPromptService::standalone();
        let ctx = Context::root();
        svc.add_context(&ctx, "zz-last-registered", 10, |_| Some("last".into()));
        svc.add_context(&ctx, "aa-first", 10, |_| Some("first".into()));

        let names: Vec<_> = svc
            .render_context_sections(&SessionId::new("context-order-test"))
            .into_iter()
            .map(|section| section.name)
            .collect();

        assert_eq!(names, vec!["zz-last-registered", "aa-first"]);
    }

    #[test]
    fn contexts_with_different_orders_are_sorted_ascending() {
        let svc = SystemPromptService::standalone();
        let ctx = Context::root();
        svc.add_context(&ctx, "later", 20, |_| Some("later".into()));
        svc.add_context(&ctx, "earlier", 10, |_| Some("earlier".into()));

        let names: Vec<_> = svc
            .render_context_sections(&SessionId::new("context-order-test"))
            .into_iter()
            .map(|section| section.name)
            .collect();

        assert_eq!(names, vec!["earlier", "later"]);
    }

    #[test]
    fn order_tools_defaults_to_lexicographic_and_respects_rest_marker() {
        let svc = SystemPromptService::standalone();
        let tools = vec![tool("write"), tool("bash"), tool("read"), tool("edit")];
        let names: Vec<_> = svc
            .order_tools(tools.clone())
            .into_iter()
            .map(|tool| tool.name)
            .collect();
        assert_eq!(names, vec!["bash", "edit", "read", "write"]);

        svc.set_tool_order(Some(vec![
            "read".into(),
            TOOL_ORDER_REST.into(),
            "bash".into(),
        ]))
        .unwrap();
        let names: Vec<_> = svc
            .order_tools(tools)
            .into_iter()
            .map(|tool| tool.name)
            .collect();
        assert_eq!(names, vec!["read", "edit", "write", "bash"]);
    }

    #[tokio::test]
    async fn same_name_disposer_removes_only_its_registration() {
        let ctx = Context::root();
        let svc = SystemPromptService::standalone();
        let old = svc.add_section(
            &ctx,
            PromptSection {
                name: "same".into(),
                order: 1,
                text: "Old.".into(),
            },
        );
        let new = svc.add_section(
            &ctx,
            PromptSection {
                name: "same".into(),
                order: 1,
                text: "New.".into(),
            },
        );
        let context = AssembleContext {
            session: None,
            scope: None,
            model: "m".into(),
            signal: None,
        };
        assert_eq!(svc.assemble_for(&ctx, &context).await.unwrap().render_prompt(), "New.");
        old.dispose();
        assert_eq!(svc.assemble_for(&ctx, &context).await.unwrap().render_prompt(), "New.");
        new.dispose();
        assert_eq!(svc.assemble_for(&ctx, &context).await.unwrap().render_prompt(), "");
    }

    #[tokio::test]
    async fn scoped_sections_override_without_leaking() {
        let ctx = Context::root();
        let svc = SystemPromptService::standalone();
        svc.add_section(
            &ctx,
            PromptSection {
                name: "policy".into(),
                order: 1,
                text: "Global.".into(),
            },
        );
        let parent = create_scope(&ctx, "parent", None).unwrap();
        let child = create_scope(&ctx, "child", Some(parent.key)).unwrap();
        svc.add_section(
            &parent.ctx,
            PromptSection {
                name: "policy".into(),
                order: 1,
                text: "Parent.".into(),
            },
        );
        let child_disposer = svc.add_section(
            &child.ctx,
            PromptSection {
                name: "policy".into(),
                order: 1,
                text: "Child.".into(),
            },
        );
        let child_assembly = svc
            .assemble_for(
                &child.ctx,
                &AssembleContext {
                    session: None,
                    scope: Some(child.key),
                    model: "m".into(),
                    signal: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(child_assembly.render_prompt(), "Child.");
        child_disposer.dispose();
        let parent_assembly = svc
            .assemble_for(
                &child.ctx,
                &AssembleContext {
                    session: None,
                    scope: Some(child.key),
                    model: "m".into(),
                    signal: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(parent_assembly.render_prompt(), "Parent.");
        let global_assembly = svc
            .assemble_for(
                &ctx,
                &AssembleContext {
                    session: None,
                    scope: None,
                    model: "m".into(),
                    signal: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(global_assembly.render_prompt(), "Global.");
    }

    #[tokio::test]
    async fn dynamic_section_and_tool_provider_use_assembly_context() {
        let ctx = Context::root();
        let svc = SystemPromptService::standalone();
        svc.add_dynamic_section(
            &ctx,
            PromptSectionProvider::new("dynamic", 1.0, |context| {
                format!("model={}", context.model)
            }),
        )
        .unwrap();
        svc.add_tool_provider(&ctx, |context| ToolProviderResult {
            schemas: vec![tool(&format!("tool_{}", context.model))],
            known_names: None,
        });
        let assembly = svc
            .assemble_for(
                &ctx,
                &AssembleContext {
                    session: None,
                    scope: None,
                    model: "alpha".into(),
                    signal: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(assembly.render_prompt(), "model=alpha");
        assert_eq!(assembly.tools[0].name, "tool_alpha");
    }

    #[tokio::test]
    async fn assembly_appends_then_retires_once() {
        let (ctx, _registry) = projection_context();
        let svc = SystemPromptService::standalone();
        let session = session(vec![
            event(0, SessionEventData::TurnStart { turn: 1 }),
            event(1, SessionEventData::StepStart { turn: 1, step: 1 }),
        ]);
        let registration = svc
            .add_dynamic_section(
                &ctx,
                PromptSectionProvider {
                    name: "policy".into(),
                    order: 1.0,
                    text: Arc::new(|_| "Policy.".into()),
                    interpolate: Some(false),
                    complete: None,
                    replacement: None,
                    retirement: Some("Policy retired.".into()),
                },
            )
            .unwrap();
        let assembly = svc
            .assemble_for(
                &ctx,
                &AssembleContext {
                    session: Some(session.clone()),
                    scope: None,
                    model: "m".into(),
                    signal: None,
                },
            )
            .await
            .unwrap();
        let updates = assembly.system_updates(false).unwrap();
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].surface_op, SurfaceOp::append());
        append_update(&session, updates[0].clone());
        assert!(assembly.system_updates(false).unwrap().is_empty());

        registration.dispose();
        let retired = svc
            .assemble_for(
                &ctx,
                &AssembleContext {
                    session: Some(session.clone()),
                    scope: None,
                    model: "m".into(),
                    signal: None,
                },
            )
            .await
            .unwrap();
        assert!(retired.sections[0].retire);
        let updates = retired.system_updates(false).unwrap();
        assert_eq!(updates.len(), 1);
        assert_eq!(
            dsh_llm::extract_text_content(&updates[0].message.content, "\n", true),
            "Policy retired."
        );
        append_update(&session, updates[0].clone());
        let again = svc
            .assemble_for(
                &ctx,
                &AssembleContext {
                    session: Some(session),
                    scope: None,
                    model: "m".into(),
                    signal: None,
                },
            )
            .await
            .unwrap();
        assert!(again.system_updates(false).unwrap().is_empty());
    }

    #[tokio::test]
    async fn compaction_rebuild_clears_additions_and_replaces_head() {
        let (ctx, _registry) = projection_context();
        let svc = SystemPromptService::standalone();
        let head = create_system_message("Old head.");
        let mut head = head;
        head.source = MessageSource::SystemPrompt(SystemPromptMessageSource {
            complete: None,
            reset: None,
            sections: Some(vec![json!({
                "name":"policy","order":1.0,"state":"active","contentIndex":0
            })]),
        });
        let addition = create_system_message("Old addition.");
        let mut addition = addition;
        addition.source = MessageSource::SystemPrompt(SystemPromptMessageSource {
            complete: None,
            reset: None,
            sections: Some(vec![json!({
                "name":"extra","order":2.0,"state":"active","contentIndex":0
            })]),
        });
        let session = session(vec![
            event(0, SessionEventData::TurnStart { turn: 1 }),
            event(1, SessionEventData::StepStart { turn: 1, step: 1 }),
            event(
                2,
                SessionEventData::SystemMessage {
                    turn: 1,
                    step: 1,
                    message: head,
                },
            ),
            event(
                3,
                SessionEventData::CompactionSummary(Box::new(CompactionSummaryData {
                    compaction_id: "c1".into(),
                    source_command_id: None,
                    summary: vec![],
                    shadowed_range: SeqRange {
                        start: SessionSeq(2),
                        end: SessionSeq(2),
                    },
                    shadowed_seqs: vec![SessionSeq(2)],
                    shadowed_token_count: 0,
                    provider: "test".into(),
                    model: "test".into(),
                    max_tokens: None,
                    usage: None,
                    raw_output: None,
                    llm_stream_call: None,
                })),
            ),
            event(
                4,
                SessionEventData::SystemMessage {
                    turn: 1,
                    step: 1,
                    message: addition,
                },
            ),
        ]);
        svc.add_section_spec(
            &ctx,
            PromptSectionSpec {
                name: "policy".into(),
                order: 1,
                text: "Latest.".into(),
                interpolate: false,
                complete: false,
                replacement: None,
                retirement: None,
            },
        )
        .unwrap();
        let assembly = svc
            .assemble_for(
                &ctx,
                &AssembleContext {
                    session: Some(session.clone()),
                    scope: None,
                    model: "m".into(),
                    signal: None,
                },
            )
            .await
            .unwrap();
        let updates = assembly.system_updates(false).unwrap();
        assert_eq!(updates.len(), 2);
        assert_eq!(
            updates[0].surface_op,
            SurfaceOp::replace(SessionSeq(4), SessionSeq(4))
        );
        assert!(updates[0].message.content.is_empty());
        assert_eq!(
            updates[1].surface_op,
            SurfaceOp::replace(SessionSeq(2), SessionSeq(2))
        );
        assert_eq!(
            dsh_llm::extract_text_content(&updates[1].message.content, "\n", true),
            "Latest."
        );
        for update in updates {
            append_update(&session, update);
        }
        assert!(assembly.system_updates(true).unwrap().is_empty());
    }

    #[tokio::test]
    async fn tool_provider_validation_rejects_reserved_and_unknown_order() {
        let ctx = Context::root();
        let svc = SystemPromptService::standalone();
        svc.add_tool_provider(&ctx, |_| ToolProviderResult {
            schemas: vec![tool(TOOL_ORDER_REST)],
            known_names: None,
        });
        let error = svc
            .assemble_for(
                &ctx,
                &AssembleContext {
                    session: None,
                    scope: None,
                    model: "m".into(),
                    signal: None,
                },
            )
            .await
            .err()
            .expect("expected assembly error");
        assert!(error.to_string().contains("reserved tool name"));

        let ctx = Context::root();
        let svc = SystemPromptService::standalone();
        svc.set_tool_order(Some(vec!["ghost".into(), TOOL_ORDER_REST.into()]))
            .unwrap();
        svc.add_tool_provider(&ctx, |_| ToolProviderResult {
            schemas: vec![tool("known")],
            known_names: None,
        });
        let error = svc
            .assemble_for(
                &ctx,
                &AssembleContext {
                    session: None,
                    scope: None,
                    model: "m".into(),
                    signal: None,
                },
            )
            .await
            .err()
            .expect("expected assembly error");
        assert!(error.to_string().contains("unregistered tool"));
    }

    #[tokio::test]
    async fn multiple_complete_sections_fail_assembly() {
        let ctx = Context::root();
        let svc = SystemPromptService::standalone();
        for name in ["first", "second"] {
            svc.add_section_spec(
                &ctx,
                PromptSectionSpec {
                    name: name.into(),
                    order: 1,
                    text: name.into(),
                    interpolate: false,
                    complete: true,
                    replacement: None,
                    retirement: None,
                },
            )
            .unwrap();
        }
        let error = svc
            .assemble_for(
                &ctx,
                &AssembleContext {
                    session: None,
                    scope: None,
                    model: "m".into(),
                    signal: None,
                },
            )
            .await
            .err()
            .expect("expected assembly error");
        assert!(
            error
                .to_string()
                .contains("multiple complete prompt sections")
        );
    }

    #[tokio::test]
    async fn assembly_waterfall_replaces_sections() {
        let ctx = Context::root();
        let svc = SystemPromptService::standalone();
        svc.add_section(
            &ctx,
            PromptSection {
                name: "base".into(),
                order: 1,
                text: "before".into(),
            },
        );
        ctx.on_waterfall::<(PromptPresentation, AssembleContext), Result<PromptPresentation, String>, _>(
            "system-prompt/assemble",
            dsh_cordis::EventOptions::default(),
            |(mut presentation, _), _next| {
                Box::pin(async move {
                    presentation.sections[0].text = "after".into();
                    Ok(presentation)
                })
            },
        );

        let assembly = svc
            .assemble_for(
                &ctx,
                &AssembleContext {
                    session: None,
                    scope: None,
                    model: "m".into(),
                    signal: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(assembly.render_prompt(), "after");
    }

    #[tokio::test]
    async fn assembly_observes_cancellation_after_waterfall() {
        let ctx = Context::root();
        let svc = SystemPromptService::standalone();
        let cancelled = Arc::new(AtomicBool::new(false));
        let listener_cancelled = Arc::clone(&cancelled);
        ctx.on_waterfall::<(PromptPresentation, AssembleContext), Result<PromptPresentation, String>, _>(
            "system-prompt/assemble",
            dsh_cordis::EventOptions::default(),
            move |(presentation, _), _next| {
                let cancelled = Arc::clone(&listener_cancelled);
                Box::pin(async move {
                    cancelled.store(true, Ordering::SeqCst);
                    Ok(presentation)
                })
            },
        );

        let signal_cancelled = Arc::clone(&cancelled);
        let error = svc
            .assemble_for(
                &ctx,
                &AssembleContext {
                    session: None,
                    scope: None,
                    model: "m".into(),
                    signal: Some(Arc::new(move || signal_cancelled.load(Ordering::SeqCst))),
                },
            )
            .await
            .err()
            .expect("cancelled assembly should fail");
        assert_eq!(error.to_string(), "system prompt assembly cancelled");
    }

    #[tokio::test]
    async fn refresh_context_preserves_accepted_contexts_and_restores_required_order() {
        let ctx = Context::root();
        let svc = SystemPromptService::standalone();
        svc.add_required_context(&ctx, "required-first", 10, |_| Some("first".into()));
        svc.add_context(&ctx, "optional", 20, |_| Some("optional".into()));
        svc.add_required_context(&ctx, "required-last", 30, |_| Some("last".into()));
        let mut assembly = svc
            .assemble_for(
                &ctx,
                &AssembleContext {
                    session: None,
                    scope: None,
                    model: "m".into(),
                    signal: None,
                },
            )
            .await
            .unwrap();
        assembly.contexts = vec![
            AssembledContext {
                name: "required-last".into(),
                text: "accepted last".into(),
                interpolate: true,
            },
            AssembledContext {
                name: "optional".into(),
                text: "accepted optional".into(),
                interpolate: true,
            },
            AssembledContext {
                name: "waterfall-only".into(),
                text: "accepted custom".into(),
                interpolate: false,
            },
        ];

        let refreshed = svc.refresh_context(
            &ctx,
            &assembly,
            &AssembleContext {
                session: None,
                scope: None,
                model: "m".into(),
                signal: None,
            },
        );
        assert_eq!(
            refreshed.contexts.iter().map(|entry| entry.name.as_str()).collect::<Vec<_>>(),
            vec!["required-first", "required-last", "optional", "waterfall-only"]
        );
        assert_eq!(refreshed.contexts[0].text, "first");
        assert_eq!(refreshed.contexts[1].text, "last");
        assert_eq!(refreshed.contexts[3].text, "accepted custom");

        let suppressor = svc.suppress_runtime_context(&ctx);
        let suppressed = svc.refresh_context(
            &ctx,
            &refreshed,
            &AssembleContext {
                session: None,
                scope: None,
                model: "m".into(),
                signal: None,
            },
        );
        assert_eq!(
            suppressed.contexts.iter().map(|entry| entry.name.as_str()).collect::<Vec<_>>(),
            vec!["required-first", "required-last"]
        );
        suppressor.dispose();
    }
}
