//! Core `Agent` interface, `AgentRegistry` (`ctx.agents`), `AgentDefaultModel`,
//! and `agent/*` event contracts aligned with `@deepseek-ai/dsh-agent`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::{LlmCallConfig, LlmFailure, ResolvedRetryPolicy, StreamChunk, UserMessage};
use dsh_session::{AgentCancelCause, Session, SessionDisposedEvent, SessionStore, TurnEndReason};
use dsh_util::{LlmAttemptId, ReasoningEffortId, SessionId, SessionSeq};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelSelection {
    pub provider: String,
    pub model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<ReasoningEffortId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum InboxTarget {
    NextTurn,
    NextStep,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AgentStatus {
    Idle,
    Running,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamEndOutcome {
    Committed {
        event_type: &'static str,
        seq: SessionSeq,
    },
    Abandoned,
}

#[derive(Debug, Clone)]
pub enum AssistantStreamFrame {
    Start {
        attempt_id: LlmAttemptId,
        revision: u64,
        turn: u64,
        step: u64,
    },
    Chunk {
        attempt_id: LlmAttemptId,
        revision: u64,
        index: usize,
        time: u64,
        chunk: StreamChunk,
    },
    End {
        attempt_id: LlmAttemptId,
        revision: u64,
        index: usize,
        outcome: StreamEndOutcome,
    },
}

#[derive(Clone)]
pub struct AgentAssistantStreamEvent {
    pub agent: Arc<dyn Agent>,
    pub frame: AssistantStreamFrame,
}

#[derive(Clone)]
pub struct AgentStatusEvent {
    pub agent: Arc<dyn Agent>,
    pub status: AgentStatus,
}

#[derive(Clone)]
pub struct AgentErrorEvent {
    pub agent: Arc<dyn Agent>,
    pub turn: u64,
    pub step: u64,
    pub error: String,
}

#[derive(Debug, Clone)]
pub struct PreStepInput {
    pub session_id: SessionId,
    pub turn: u64,
    pub step: u64,
    pub messages: Vec<UserMessage>,
    pub selection: ModelSelection,
}

#[derive(Debug, Clone)]
pub enum PreStepDecision {
    Reject,
    Enter {
        messages: Vec<UserMessage>,
        starts_request_series: bool,
    },
}

#[derive(Debug, Clone)]
pub struct AgentRequestInput {
    pub session_id: SessionId,
    pub turn: u64,
    pub step: u64,
    pub config: LlmCallConfig,
}

#[derive(Debug, Clone)]
pub struct AgentRequestErrorInput {
    pub session_id: SessionId,
    pub turn: u64,
    pub step: u64,
    pub attempt: u32,
    pub provider: String,
    pub failure: LlmFailure,
    pub retry_policy: Option<ResolvedRetryPolicy>,
    pub cancel: CancellationToken,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestErrorAction {
    Retry,
    Terminal,
}

#[derive(Clone)]
pub struct AgentTurnStoppingInput {
    pub agent: Arc<dyn Agent>,
    pub turn: u64,
    pub cancel: CancellationToken,
}

/// Live Agent handle driving a `Session`.
pub trait Agent: Send + Sync + 'static {
    fn id(&self) -> &SessionId;

    fn session(&self) -> &Arc<Session>;

    fn status(&self) -> AgentStatus;

    fn select_model(&self, _selection: ModelSelection) -> anyhow::Result<()> {
        anyhow::bail!("this agent does not support changing models")
    }

    fn send(&self, message: UserMessage, target: InboxTarget, wakeup: bool);

    fn followup(&self, message: UserMessage) {
        self.send(message, InboxTarget::NextTurn, true);
    }

    fn steer(&self, message: UserMessage) {
        self.send(message, InboxTarget::NextStep, true);
    }

    fn inject(&self, message: UserMessage) {
        self.send(message, InboxTarget::NextStep, false);
    }

    fn cancel(&self, cause: AgentCancelCause) {
        self.cancel_with_options(cause, false);
    }

    fn cancel_with_options(&self, cause: AgentCancelCause, keep_inbox: bool);

    fn when_idle<'a>(&'a self) -> BoxFuture<'a, Option<TurnEndReason>>;

    /// Whether the next-turn or next-step inbox currently holds input.
    fn has_pending_input(&self) -> bool {
        false
    }

    /// Wait for the next inbox input. Returns `true` when input arrived and
    /// `false` when the supplied timeout elapsed.
    fn wait_for_input<'a>(&'a self, timeout: Duration) -> BoxFuture<'a, bool> {
        let _ = timeout;
        Box::pin(async { false })
    }

    /// Optional reference to this agent's scoped Cordis `Context`.
    fn agent_ctx(&self) -> Option<&Context> {
        None
    }
}

/// Factory registered by `dsh-agent-loop` to instantiate Agents.
pub trait AgentFactory: Send + Sync + 'static {
    fn create<'a>(
        &'a self,
        session: Arc<Session>,
        selection: ModelSelection,
    ) -> BoxFuture<'a, anyhow::Result<Arc<dyn Agent>>>;

    fn create_in_ctx<'a>(
        &'a self,
        _ctx: &'a Context,
        session: Arc<Session>,
        selection: ModelSelection,
    ) -> BoxFuture<'a, anyhow::Result<Arc<dyn Agent>>> {
        self.create(session, selection)
    }
}

pub struct AgentRegistry {
    ctx: Context,
    factory: RwLock<Option<Arc<dyn AgentFactory>>>,
    agents: RwLock<HashMap<SessionId, Arc<dyn Agent>>>,
}

impl AgentRegistry {
    pub fn new(ctx: Context) -> Arc<Self> {
        let reg = Arc::new(Self {
            ctx: ctx.clone(),
            factory: RwLock::new(None),
            agents: RwLock::new(HashMap::new()),
        });
        let weak_dispose = Arc::downgrade(&reg);
        let d_dispose = ctx.on_emit::<SessionDisposedEvent, _>("session/disposed", move |ev| {
            if let Some(r) = weak_dispose.upgrade() {
                r.dispose_agent(&ev.session_id);
            }
        });
        ctx.fiber().add_disposer(d_dispose);
        if let Some(store) = ctx.get::<SessionStore>() {
            let weak_pin = Arc::downgrade(&reg);
            let d_pin = store.register_pin(
                "agent-active",
                Arc::new(move |id| {
                    let Some(r) = weak_pin.upgrade() else {
                        return false;
                    };
                    let Some(agent) = r.get(id) else {
                        return false;
                    };
                    agent.status() == AgentStatus::Running || agent.has_pending_input()
                }),
            );
            ctx.fiber().add_disposer(d_pin);
        }
        ctx.provide_named("agents", Arc::clone(&reg));
        reg
    }

    pub fn active_count(&self) -> usize {
        self.agents
            .read()
            .values()
            .filter(|a| a.status() == AgentStatus::Running || a.has_pending_input())
            .count()
    }

    pub fn set_factory(&self, factory: Arc<dyn AgentFactory>) {
        *self.factory.write() = Some(factory);
    }

    pub async fn create(
        &self,
        session: Arc<Session>,
        selection: ModelSelection,
    ) -> anyhow::Result<Arc<dyn Agent>> {
        self.create_in_ctx(&self.ctx, session, selection).await
    }

    pub async fn create_in_ctx(
        &self,
        caller_ctx: &Context,
        session: Arc<Session>,
        selection: ModelSelection,
    ) -> anyhow::Result<Arc<dyn Agent>> {
        let factory = self
            .factory
            .read()
            .clone()
            .ok_or_else(|| anyhow::anyhow!("no AgentFactory registered (mount agent-loop)"))?;
        let agent = factory
            .create_in_ctx(caller_ctx, session, selection)
            .await?;
        let id = agent.id().clone();
        self.agents.write().insert(id, Arc::clone(&agent));
        let _ = caller_ctx
            .serial::<Arc<dyn Agent>, ()>("agent/created", Arc::new(Arc::clone(&agent)))
            .await;
        caller_ctx.emit("agent/created", &Arc::clone(&agent));
        Ok(agent)
    }

    pub fn get(&self, id: &SessionId) -> Option<Arc<dyn Agent>> {
        self.agents.read().get(id).cloned()
    }

    /// Remove and dispose one resident `Agent` from the registry, cancelling any
    /// active/parked work and emitting `"agent/disposed"`.
    pub fn dispose_agent(&self, id: &SessionId) -> Option<Arc<dyn Agent>> {
        let agent = self.agents.write().remove(id)?;
        agent.cancel(AgentCancelCause::Disposed);
        self.ctx.emit("agent/disposed", &Arc::clone(&agent));
        Some(agent)
    }

    /// Dispose an `Agent` and wait until its loop reaches idle.
    pub async fn dispose_and_wait(&self, id: &SessionId) -> bool {
        let Some(agent) = self.dispose_agent(id) else {
            return false;
        };
        let _ = agent.when_idle().await;
        true
    }
}

pub struct AgentPlugin;

impl Plugin for AgentPlugin {
    fn name(&self) -> &'static str {
        "agent"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        _config: serde_json::Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            AgentRegistry::new(ctx.clone());
            Ok(())
        })
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentDefaultModelConfig {
    #[serde(default = "default_provider")]
    pub provider: String,
    #[serde(default = "default_model")]
    pub model: String,
    pub reasoning_effort: Option<ReasoningEffortId>,
}

fn default_provider() -> String {
    "deepseek-official".to_string()
}

fn default_model() -> String {
    "deepseek-flash".to_string()
}

impl Default for AgentDefaultModelConfig {
    fn default() -> Self {
        Self {
            provider: default_provider(),
            model: default_model(),
            reasoning_effort: None,
        }
    }
}

pub struct AgentDefaultModelService {
    pub selection: ModelSelection,
}

pub struct AgentDefaultModelPlugin;

impl Plugin for AgentDefaultModelPlugin {
    fn name(&self) -> &'static str {
        "agent-default-model"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        config: serde_json::Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: AgentDefaultModelConfig = if config.is_null() {
                AgentDefaultModelConfig::default()
            } else {
                serde_json::from_value(config).unwrap_or_default()
            };
            let svc = Arc::new(AgentDefaultModelService {
                selection: ModelSelection {
                    provider: cfg.provider,
                    model: cfg.model,
                    reasoning_effort: cfg.reasoning_effort,
                },
            });
            ctx.provide_named("agentDefaultModel", svc);
            Ok(())
        })
    }
}
