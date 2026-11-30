//! In-process subagent delegation (`subagent`, `subagent_fork`, `send_message`)
//! aligned with `@deepseek-ai/dsh-subagent`, `@deepseek-ai/dsh-subagent-spawn-in-process`,
//! `@deepseek-ai/dsh-subagent-fork-in-process`, `@deepseek-ai/dsh-tool-subagent`, and
//! `@deepseek-ai/dsh-tool-subagent-control`.

use std::collections::HashMap;
use std::sync::Arc;

use dsh_agent::{Agent, AgentDefaultModelService, AgentRegistry, ModelSelection};
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::{ContentBlock, MessageSource, ToolSchema, create_user_message, extract_text_content};
use dsh_session::{SessionEvent, SessionEventData, SessionHeaderMeta, SessionStore};
use dsh_system_prompt::{PromptSection, SystemPromptService};
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult};
use dsh_util::{SessionId, random_uuid};
use parking_lot::RwLock;
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubagentMode {
    Spawn,
    Fork,
}

#[derive(Debug, Clone)]
pub struct SubagentProviderSpec {
    pub name: String,
    pub mode: SubagentMode,
}

/// Subagent runtime registry (`ctx.subagents`).
pub struct SubagentService {
    ctx: Context,
    providers: RwLock<HashMap<String, SubagentProviderSpec>>,
    depths: RwLock<HashMap<SessionId, u32>>,
    children: RwLock<HashMap<SessionId, Arc<dyn Agent>>>,
}

impl SubagentService {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let svc = Arc::new(Self {
            ctx: ctx.clone(),
            providers: RwLock::new(HashMap::new()),
            depths: RwLock::new(HashMap::new()),
            children: RwLock::new(HashMap::new()),
        });
        let weak_dispose = Arc::downgrade(&svc);
        let d_dispose =
            ctx.on_emit::<dsh_session::SessionDisposedEvent, _>("session/disposed", move |ev| {
                if let Some(s) = weak_dispose.upgrade() {
                    s.depths.write().remove(&ev.session_id);
                    s.children.write().remove(&ev.session_id);
                }
            });
        ctx.fiber().add_disposer(d_dispose);
        if let Some(store) = ctx.get::<dsh_session::SessionStore>() {
            let weak_pin = Arc::downgrade(&svc);
            let d_pin = store.register_pin(
                "subagent-child",
                Arc::new(move |id| {
                    weak_pin
                        .upgrade()
                        .is_some_and(|s| s.children.read().contains_key(id))
                }),
            );
            ctx.fiber().add_disposer(d_pin);
        }
        ctx.provide_named("subagents", Arc::clone(&svc));
        svc
    }

    pub fn register_provider(&self, spec: SubagentProviderSpec) {
        self.providers.write().insert(spec.name.clone(), spec);
    }

    pub fn get_provider(&self, name: &str) -> Option<SubagentProviderSpec> {
        self.providers.read().get(name).cloned()
    }

    pub fn depth_of(&self, session_id: &SessionId) -> u32 {
        self.depths.read().get(session_id).copied().unwrap_or(0)
    }

    pub async fn delegate(
        &self,
        parent_session_id: &SessionId,
        provider_name: &str,
        prompt: &str,
        max_depth: u32,
        model_override: Option<(Option<String>, Option<String>)>,
        preset_override: Option<String>,
    ) -> anyhow::Result<(SessionId, String)> {
        let provider = self
            .get_provider(provider_name)
            .ok_or_else(|| anyhow::anyhow!("unknown subagent provider {provider_name:?}"))?;
        let parent_depth = self.depth_of(parent_session_id);
        if parent_depth >= max_depth {
            anyhow::bail!(
                "subagent maxDepth ({max_depth}) reached at depth {parent_depth}; nested delegation refused"
            );
        }

        let sessions = self
            .ctx
            .get::<SessionStore>()
            .ok_or_else(|| anyhow::anyhow!("sessions service unavailable"))?;
        let agents = self
            .ctx
            .get::<AgentRegistry>()
            .ok_or_else(|| anyhow::anyhow!("agents registry unavailable"))?;
        let parent_sess = sessions.get(parent_session_id);

        let child_sid = SessionId::new(format!("sub-{}", random_uuid()));
        let inherited_preset = parent_sess.as_ref().and_then(|session| {
            resolve_child_preset(
                current_agent_preset(
                    &session.snapshot_events(),
                    session.header().agent_preset.clone(),
                )
                .as_deref(),
                None,
                None,
            )
        });
        let child_meta = SessionHeaderMeta {
            cwd: parent_sess
                .as_ref()
                .and_then(|s| s.header().cwd.clone()),
            parent_session: Some(parent_session_id.clone()),
            is_seeded: provider.mode == SubagentMode::Fork,
            origin: Some("subagent".into()),
            agent_preset: preset_override.or(inherited_preset),
            ..Default::default()
        };
        let child_sess = sessions.create(child_sid.clone(), child_meta)?;
        self.depths.write().insert(child_sid.clone(), parent_depth + 1);

        // For `fork`, seed child session with parent's completed turns up to last TurnEnd.
        if provider.mode == SubagentMode::Fork && let Some(ref p_sess) = parent_sess {
            for ev in completed_turn_prefix(&p_sess.snapshot_events()) {
                append_seed_event(&child_sess, ev)?;
            }
        }

        let _ = child_sess.append(
            SessionEventData::SubagentDescriptor(subagent_descriptor(provider_name)),
            None,
            None,
        );

        let default_sel = self
            .ctx
            .get::<AgentDefaultModelService>()
            .map(|d| d.selection.clone())
            .unwrap_or(ModelSelection {
                provider: "deepseek-official".into(),
                model: "deepseek-flash".into(),
                reasoning_effort: None,
            });
        let parent_header = parent_sess
            .as_ref()
            .and_then(|s| s.latest_request_header().map(|(_, header)| header));
        let parent_route = parent_sess
            .as_ref()
            .and_then(|s| s.latest_request_context());
        let mut selection = ModelSelection {
            provider: parent_route
                .as_ref()
                .map(|r| r.provider.clone())
                .unwrap_or(default_sel.provider),
            model: parent_route
                .map(|r| r.model)
                .unwrap_or(default_sel.model),
            reasoning_effort: parent_header
                .as_ref()
                .and_then(|header| header.config.controls.reasoning_effort.clone())
                .or(default_sel.reasoning_effort),
        };
        if let Some((p_ov, m_ov)) = model_override {
            if let Some(p) = p_ov {
                selection.provider = p;
            }
            if let Some(m) = m_ov {
                selection.model = m;
            }
        }
        if provider.mode == SubagentMode::Spawn && let Some(header) = parent_header {
            let _ = child_sess.append(
                SessionEventData::RequestHeader {
                    header: inherited_epoch_header(header, &selection),
                    reason: dsh_session::RequestHeaderReason::Initial,
                    starts_series: Some(true),
                },
                None,
                None,
            );
        }
        let child_agent = agents.create(Arc::clone(&child_sess), selection).await?;
        self.children
            .write()
            .insert(child_sid.clone(), Arc::clone(&child_agent));

        child_agent.followup(create_user_message(
            vec![ContentBlock::Text {
                text: prompt.to_string(),
            }],
            MessageSource::User,
        ));
        let _ = child_agent.when_idle().await;

        let reply = last_assistant_reply(&child_sess);
        Ok((child_sid, reply))
    }

    pub async fn send_message(
        &self,
        child_session_id: &SessionId,
        message: &str,
    ) -> anyhow::Result<String> {
        let child = self
            .children
            .read()
            .get(child_session_id)
            .cloned()
            .ok_or_else(|| {
                anyhow::anyhow!("unknown or inactive subagent {}", child_session_id.as_str())
            })?;
        child.followup(create_user_message(
            vec![ContentBlock::Text {
                text: message.to_string(),
            }],
            MessageSource::User,
        ));
        let _ = child.when_idle().await;
        Ok(last_assistant_reply(child.session()))
    }
}

fn last_assistant_reply(session: &dsh_session::Session) -> String {
    for ev in session.snapshot_events().into_iter().rev() {
        if let SessionEventData::AssistantMessage { message, .. } = ev.payload {
            let txt = extract_text_content(&message.content, "\n", false);
            if !txt.trim().is_empty() {
                return txt;
            }
        }
    }
    "(subagent completed with no text output)".into()
}

fn append_seed_event(
    session: &Arc<dsh_session::Session>,
    event: &SessionEvent,
) -> anyhow::Result<()> {
    session.append(
        event.payload.clone(),
        event.surface_op.clone(),
        event.source_event_seqs.clone(),
    )?;
    Ok(())
}

fn completed_turn_prefix(events: &[SessionEvent]) -> &[SessionEvent] {
    events
        .iter()
        .rposition(|event| matches!(event.payload, SessionEventData::TurnEnd { .. }))
        .map_or(&[], |last_end| &events[..=last_end])
}

fn inherited_epoch_header(
    mut header: dsh_session::EpochHeader,
    selection: &ModelSelection,
) -> dsh_session::EpochHeader {
    header.config.provider = selection.provider.clone();
    header.config.model = selection.model.clone();
    header.config.controls.reasoning_effort = selection.reasoning_effort.clone();
    header
}

fn subagent_descriptor(provider: &str) -> Value {
    json!({
        "version": 3,
        "mode": "one-shot",
        "provider": provider,
    })
}

fn resolve_child_preset(
    parent_preset: Option<&str>,
    default_preset: Option<String>,
    selected_preset: Option<String>,
) -> Option<String> {
    selected_preset.or_else(|| parent_preset.map(str::to_owned)).or(default_preset)
}

fn current_agent_preset(events: &[SessionEvent], header_preset: Option<String>) -> Option<String> {
    events
        .iter()
        .rev()
        .find_map(|event| match &event.payload {
            SessionEventData::AgentPresetSelected { agent_preset } => Some(agent_preset.clone()),
            _ => None,
        })
        .or(header_preset)
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_session::{EpochHeader, RequestContext, TurnEndReason};
    use dsh_util::SessionSeq;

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

    #[test]
    fn fork_prefix_keeps_every_event_through_last_turn_end_only() {
        let events = vec![
            event(0, SessionEventData::TurnStart { turn: 1 }),
            event(
                1,
                SessionEventData::RequestContext(RequestContext {
                    provider: "p".into(),
                    model: "m".into(),
                    context_window: None,
                    system_prompt_update: None,
                }),
            ),
            event(
                2,
                SessionEventData::TurnEnd {
                    turn: 1,
                    reason: TurnEndReason::Completed,
                },
            ),
            event(3, SessionEventData::TurnStart { turn: 2 }),
        ];

        let prefix = completed_turn_prefix(&events);

        assert_eq!(prefix.len(), 3);
        assert!(matches!(prefix[1].payload, SessionEventData::RequestContext(_)));
    }

    #[test]
    fn child_route_header_inherits_reasoning_and_max_tokens() {
        let parent_header: EpochHeader = serde_json::from_value(json!({
            "config": {
                "provider": "parent-provider",
                "model": "parent-model",
                "reasoningEffort": "high",
                "maxTokens": 321
            }
        }))
        .unwrap();
        let selection = ModelSelection {
            provider: "parent-provider".into(),
            model: "parent-model".into(),
            reasoning_effort: Some("high".into()),
        };

        let child_header = inherited_epoch_header(parent_header, &selection);

        assert_eq!(
            child_header
                .config
                .controls
                .reasoning_effort
                .as_ref()
                .map(|effort| effort.0.as_str()),
            Some("high")
        );
        assert_eq!(child_header.config.controls.max_tokens, Some(321));
    }

    #[test]
    fn child_preset_prefers_selection_then_parent_then_default() {
        assert_eq!(
            resolve_child_preset(Some("parent"), Some("default".into()), None),
            Some("parent".into())
        );
        assert_eq!(
            resolve_child_preset(None, Some("default".into()), None),
            Some("default".into())
        );
        assert_eq!(
            resolve_child_preset(Some("parent"), None, Some("selected".into())),
            Some("selected".into())
        );
    }

    #[test]
    fn current_parent_preset_uses_latest_selection_event() {
        let events = vec![
            event(
                0,
                SessionEventData::AgentPresetSelected {
                    agent_preset: "current".into(),
                },
            ),
        ];

        assert_eq!(
            current_agent_preset(&events, Some("initial".into())).as_deref(),
            Some("current")
        );
    }

    #[test]
    fn descriptor_uses_versioned_one_shot_contract() {
        assert_eq!(
            subagent_descriptor("spawn"),
            json!({"version": 3, "mode": "one-shot", "provider": "spawn"})
        );
    }
}

pub mod control;
pub use control::{
    DEFAULT_MAX_ACTIVE_SUBAGENTS, ROOT_AGENT_NAME, SubagentActivationHandle,
    SubagentActivationSpec, SubagentCapacity, SubagentDeliveryTarget, SubagentDescendantEntry,
    SubagentError, SubagentMemberNames, SubagentTree, SubagentWaitResult,
};

// ── Plugins ─────────────────────────────────────────────────────────────────

pub struct SubagentPlugin;
impl Plugin for SubagentPlugin {
    fn name(&self) -> &'static str {
        "subagent"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            SubagentService::new(ctx);
            control::SubagentTree::new(ctx);
            Ok(())
        })
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubagentProviderConfig {
    #[serde(default = "default_spawn_name")]
    pub provider_name: String,
}

fn default_spawn_name() -> String {
    "spawn".into()
}

pub struct SubagentSpawnInProcessPlugin;
impl Plugin for SubagentSpawnInProcessPlugin {
    fn name(&self) -> &'static str {
        "subagent-spawn-in-process"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: SubagentProviderConfig = if config.is_null() {
                SubagentProviderConfig {
                    provider_name: "spawn".into(),
                }
            } else {
                serde_json::from_value(config)?
            };
            let svc = ctx
                .get::<SubagentService>()
                .ok_or_else(|| anyhow::anyhow!("subagent-spawn-in-process requires subagents"))?;
            svc.register_provider(SubagentProviderSpec {
                name: cfg.provider_name,
                mode: SubagentMode::Spawn,
            });
            Ok(())
        })
    }
}

pub struct SubagentForkInProcessPlugin;
impl Plugin for SubagentForkInProcessPlugin {
    fn name(&self) -> &'static str {
        "subagent-fork-in-process"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: SubagentProviderConfig = if config.is_null() {
                SubagentProviderConfig {
                    provider_name: "fork".into(),
                }
            } else {
                serde_json::from_value(config)?
            };
            let svc = ctx
                .get::<SubagentService>()
                .ok_or_else(|| anyhow::anyhow!("subagent-fork-in-process requires subagents"))?;
            svc.register_provider(SubagentProviderSpec {
                name: cfg.provider_name,
                mode: SubagentMode::Fork,
            });
            Ok(())
        })
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolSubagentConfig {
    pub provider: String,
    #[serde(default = "default_tool_name")]
    pub tool_name: String,
    #[serde(default = "default_max_depth")]
    pub max_depth: u32,
    #[serde(default)]
    pub model_selection: bool,
    #[serde(default)]
    pub model_discovery: bool,
    #[serde(default)]
    pub agent_preset: Option<String>,
}

fn default_tool_name() -> String {
    "subagent".into()
}
fn default_max_depth() -> u32 {
    1
}

pub struct ToolSubagentPlugin;
impl Plugin for ToolSubagentPlugin {
    fn name(&self) -> &'static str {
        "tool-subagent"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["tools", "subagents"]
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: ToolSubagentConfig = serde_json::from_value(config)?;
            let sub = ctx
                .get::<SubagentService>()
                .ok_or_else(|| anyhow::anyhow!("tool-subagent requires subagents service"))?;
            let provider = sub
                .get_provider(&cfg.provider)
                .ok_or_else(|| anyhow::anyhow!("unknown subagent provider {:?}", cfg.provider))?;
            if provider.mode == SubagentMode::Fork && cfg.agent_preset.is_some() {
                anyhow::bail!("fork subagent provider does not accept an independent agent preset");
            }
            let inherits = provider.mode == SubagentMode::Fork;
            let d = control::register_delegation_tool(ctx, Arc::clone(&sub), &cfg, inherits)?;
            ctx.fiber().add_disposer(d);

            if let Some(sp) = ctx.get::<SystemPromptService>() {
                let max_active = sub.max_active_subagents();
                sp.add_section(
                    ctx,
                    PromptSection {
                        name: format!("tool:{}", cfg.tool_name),
                        order: dsh_system_prompt::section_orders::TOOL_SUBAGENT,
                        text: format!(
                            "Start independent delegations with `{}` together in one assistant message and continue useful work while they run. The concurrency limit of all the subagents is {max_active}. When only waiting for their results remains, end your turn instead of sleeping or polling; the next result starts a new turn. Collect the subagent results required to complete the task before giving the user a final answer.\n\nBash, formatters, code generators, and scripts can overwrite concurrent edits without conflict detection; coordinate their changes explicitly. The agent integrating the work must review the final diff and run relevant tests.",
                            cfg.tool_name
                        ),
                    },
                );
            }
            Ok(())
        })
    }
}

#[allow(dead_code)]
struct SubagentDelegationTool {
    sub: Arc<SubagentService>,
    cfg: ToolSubagentConfig,
    inherits_parent_context: bool,
}

impl ToolDefinition for SubagentDelegationTool {
    fn schema(&self) -> ToolSchema {
        let desc = if self.inherits_parent_context {
            "Delegate a task to a subagent that inherits this conversation: a child agent seeded with all completed turns so far (it does not see the current in-flight turn). Use this when the subtask builds on this conversation's context — a follow-up analysis, a review, a continuation — without consuming this conversation's context for the work itself. You receive its result, not its intermediate steps."
        } else {
            "Delegate a self-contained task to a subagent (a separate agent that works in its own context) to offload focused, independent work — research, a scoped implementation, an analysis — so it does not consume this conversation's context. The subagent returns its result, not its intermediate steps."
        };
        ToolSchema {
            output: None,
            defer_loading: None,
            name: self.cfg.tool_name.clone(),
            description: desc.into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "prompt": { "type": "string", "description": "Task instruction for the subagent." },
                    "model": { "type": "string", "description": "Optional model override (spawn only)." }
                },
                "required": ["prompt"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(prompt) = exec.arguments.get("prompt").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "subagent requires string parameter `prompt`",
                );
            };
            let model_override = if !self.inherits_parent_context {
                exec.arguments
                    .get("model")
                    .and_then(|v| v.as_str())
                    .map(|m| (None, Some(m.to_string())))
            } else {
                None
            };
            match self
                .sub
                .delegate(
                    &exec.session_id,
                    &self.cfg.provider,
                    prompt,
                    self.cfg.max_depth,
                    model_override,
                    self.cfg.agent_preset.clone(),
                )
                .await
            {
                Ok((child_id, reply)) => ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    format!("subagent_id={}\n\n{}", child_id.as_str(), reply),
                ),
                Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
            }
        })
    }
}

pub struct ToolSubagentControlPlugin;
impl Plugin for ToolSubagentControlPlugin {
    fn name(&self) -> &'static str {
        "tool-subagent-control"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["tools", "subagents"]
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let sub = ctx
                .get::<SubagentService>()
                .ok_or_else(|| anyhow::anyhow!("tool-subagent-control requires subagents service"))?;
            let enable_interrupt = config
                .get("interrupt")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            control::register_control_tools(ctx, sub, enable_interrupt)?;
            Ok(())
        })
    }
}

#[allow(dead_code)]
struct SendMessageTool {
    sub: Arc<SubagentService>,
}

impl ToolDefinition for SendMessageTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "send_message".into(),
            description: "Send a follow-up message to an existing subagent by its subagent_id.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "subagent_id": { "type": "string", "description": "Target subagent session id." },
                    "message": { "type": "string", "description": "Follow-up instruction." }
                },
                "required": ["subagent_id", "message"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(sid) = exec.arguments.get("subagent_id").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "send_message requires `subagent_id`",
                );
            };
            let Some(msg) = exec.arguments.get("message").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "send_message requires `message`",
                );
            };
            match self.sub.send_message(&SessionId::new(sid), msg).await {
                Ok(reply) => ToolExecutionResult::ok_text(exec.call_id.clone(), reply),
                Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
            }
        })
    }
}
