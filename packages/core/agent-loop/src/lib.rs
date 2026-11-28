//! Default `ReactLoopAgent` driver (`ctx.agentLoop`) and built-in retry handler (`LlmRetryPlugin`),
//! aligned with `@deepseek-ai/dsh-agent-loop` and `@deepseek-ai/dsh-llm-retry`.

use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use dsh_agent::{
    Agent, AgentAssistantStreamEvent, AgentErrorEvent, AgentFactory, AgentRegistry,
    AgentRequestErrorInput, AgentRequestInput, AgentStatus, AgentStatusEvent,
    AgentTurnStoppingInput, AssistantStreamFrame, InboxTarget, ModelSelection, PreStepDecision,
    PreStepInput, RequestErrorAction, StreamEndOutcome,
};
use dsh_cordis::{BoxFuture, Context, EventOptions, Plugin, ScopeId};
use dsh_llm::{
    AssistantStreamAccumulator, BlockAssembler, ContentBlock, FinishReason, GenerateOptions,
    LlmCallConfig, LlmCallControls, LlmError, LlmFailure, LlmRuntime, MessageSource,
    RequestMessage, ResolvedRetryPolicy, StreamChunk, UserMessage, create_developer_message,
    create_system_message, create_user_message,
};
use dsh_session::{
    AgentCancelCause, EpochHeader, InboxTargetKind, OpenTurnCloseCause, RequestContext,
    RequestHeaderReason, Session, SessionEventData, SurfaceOp, ToolCallRecovery, TurnEndReason,
};
use dsh_system_prompt::{AssembleContext, PromptAssembly, SystemPromptService, ToolProviderResult};
use dsh_tools::{ToolExecution, ToolsService};
use dsh_util::{LlmAttemptId, SessionId, ToolCallId, now_millis};
use futures::StreamExt;
use parking_lot::Mutex;
use serde_json::Value;
use tokio::sync::Notify;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

struct InboxState {
    selection: ModelSelection,
    next_turn: VecDeque<UserMessage>,
    next_step: VecDeque<UserMessage>,
    running: bool,
    last_turn: u64,
    last_reason: Option<TurnEndReason>,
    active_cancel: Option<CancellationToken>,
    cancel_cause: Option<AgentCancelCause>,
}

pub struct ReactLoopAgent {
    weak_self: Weak<Self>,
    ctx: Context,
    scoped_ctx: Context,
    scope: ScopeId,
    session: Arc<Session>,
    state: Mutex<InboxState>,
    idle_notify: Notify,
    input_notify: Notify,
    attempt_counter: AtomicU64,
    stream_revision: AtomicU64,
}

impl ReactLoopAgent {
    pub fn spawn(ctx: Context, session: Arc<Session>, selection: ModelSelection) -> Arc<Self> {
        let scope = ScopeId::next();
        if let Some(parent_scope) = ctx.scope() {
            let _ = ctx.event_bus().bind_scope_parent(scope, parent_scope);
        }
        let scoped_ctx = ctx.with_scope(scope);
        let last_turn = session.last_turn_number();
        Arc::new_cyclic(|weak| Self {
            weak_self: weak.clone(),
            ctx,
            scoped_ctx,
            scope,
            session,
            state: Mutex::new(InboxState {
                selection,
                next_turn: VecDeque::new(),
                next_step: VecDeque::new(),
                running: false,
                last_turn,
                last_reason: None,
                active_cancel: None,
                cancel_cause: None,
            }),
            idle_notify: Notify::new(),
            input_notify: Notify::new(),
            attempt_counter: AtomicU64::new(0),
            stream_revision: AtomicU64::new(0),
        })
    }

    fn emit_status(self: &Arc<Self>, status: AgentStatus) {
        self.ctx.with_scope(self.scope).emit(
            "agent/status",
            &AgentStatusEvent {
                agent: Arc::clone(self) as Arc<dyn Agent>,
                status,
            },
        );
    }

    fn emit_error(self: &Arc<Self>, turn: u64, step: u64, msg: impl Into<String>) {
        self.ctx.with_scope(self.scope).emit(
            "agent/error",
            &AgentErrorEvent {
                agent: Arc::clone(self) as Arc<dyn Agent>,
                turn,
                step,
                error: msg.into(),
            },
        );
    }

    fn start_if_idle(&self) {
        let started_arc = {
            let mut st = self.state.lock();
            if st.running {
                return;
            }
            st.running = true;
            self.weak_self.upgrade()
        };
        if let Some(me) = started_arc {
            me.emit_status(AgentStatus::Running);
            tokio::spawn(async move {
                me.run_loop().await;
            });
        }
    }

    async fn run_loop(self: Arc<Self>) {
        loop {
            let claimed = {
                let mut st = self.state.lock();
                if let Some(msg) = st.next_turn.pop_front() {
                    let mut batch = vec![msg];
                    while let Some(inj) = st.next_step.pop_front() {
                        batch.push(inj);
                    }
                    Some(batch)
                } else if !st.next_step.is_empty() {
                    let mut batch = Vec::new();
                    while let Some(inj) = st.next_step.pop_front() {
                        batch.push(inj);
                    }
                    Some(batch)
                } else {
                    st.running = false;
                    None
                }
            };

            let Some(first_batch) = claimed else {
                self.emit_status(AgentStatus::Idle);
                self.idle_notify.notify_waiters();
                return;
            };

            let reason = self.run_turn(first_batch).await;
            {
                let mut st = self.state.lock();
                st.last_reason = Some(reason);
                st.active_cancel = None;
                st.cancel_cause = None;
            }
        }
    }

    async fn run_turn(self: &Arc<Self>, initial_messages: Vec<UserMessage>) -> TurnEndReason {
        let (turn, cancel, selection) = {
            let mut st = self.state.lock();
            st.last_turn += 1;
            let cancel = CancellationToken::new();
            st.active_cancel = Some(cancel.clone());
            st.cancel_cause = None;
            (st.last_turn, cancel, st.selection.clone())
        };

        if let Err(e) = self
            .session
            .append(SessionEventData::TurnStart { turn }, None, None)
        {
            self.emit_error(turn, 0, e.to_string());
            return TurnEndReason::Error {
                error: LlmFailure {
                    message: e.to_string(),
                    code: "SESSION_APPEND_FAILED".into(),
                    status: None,
                    provider_retry_after_ms: None,
                    request_id: None,
                    offload_images: None,
                },
            };
        }

        let scoped_ctx = self.ctx.with_scope(self.scope);
        let mut step: u64 = 0;
        let mut pending_messages = initial_messages;
        let mut system_ever_sent = has_active_system_head(&self.session);
        let mut request_header_logged = false;
        let mut sticky_max_tokens = false;

        let final_reason = loop {
            if cancel.is_cancelled() {
                let cause = self
                    .state
                    .lock()
                    .cancel_cause
                    .clone()
                    .unwrap_or(AgentCancelCause::User);
                break TurnEndReason::Aborted {
                    reason: cause.into(),
                };
            }

            step += 1;
            let pre = scoped_ctx
                .waterfall(
                    "agent/pre-step",
                    PreStepInput {
                        session_id: self.session.id().clone(),
                        turn,
                        step,
                        messages: pending_messages,
                        selection: selection.clone(),
                    },
                    |inp| {
                        Box::pin(async move {
                            PreStepDecision::Enter {
                                messages: inp.messages,
                                starts_request_series: false,
                            }
                        })
                    },
                )
                .await;

            if cancel.is_cancelled() {
                let cause = self
                    .state
                    .lock()
                    .cancel_cause
                    .clone()
                    .unwrap_or(AgentCancelCause::User);
                break TurnEndReason::Aborted {
                    reason: cause.into(),
                };
            }

            let (entered, mut starts_series_from_prestep) = match pre {
                PreStepDecision::Reject => break TurnEndReason::Blocked,
                PreStepDecision::Enter {
                    messages,
                    starts_request_series,
                } => {
                    if step == 1 && messages.is_empty() {
                        break TurnEndReason::Completed;
                    }
                    (messages, starts_request_series)
                }
            };

            let _ = self
                .session
                .append(SessionEventData::StepStart { turn, step }, None, None);

            let tools_svc = scoped_ctx.get::<ToolsService>();
            let executor = dsh_tools::get_tool_executor(&scoped_ctx);
            let visible_tools = tools_svc.as_ref().map(|t| t.schemas()).unwrap_or_default();
            let described_tools = executor.describe(&visible_tools);
            let mut step_abort_or_err: Option<TurnEndReason> = None;
            let prompt_assembly: Option<PromptAssembly> =
                match scoped_ctx.get::<SystemPromptService>() {
                    Some(sp) => match sp.assemble_for(
                        &scoped_ctx,
                        &AssembleContext {
                            session: Some(self.session.clone()),
                            scope: scoped_ctx.scope(),
                            model: selection.model.clone(),
                        },
                    ) {
                        Ok(assembly) => Some(assembly),
                        Err(error) => {
                            self.emit_error(turn, step, error.to_string());
                            step_abort_or_err = Some(TurnEndReason::Error {
                                error: LlmFailure {
                                    message: error.to_string(),
                                    code: "SYSTEM_PROMPT_ASSEMBLY_FAILED".into(),
                                    status: None,
                                    provider_retry_after_ms: None,
                                    request_id: None,
                                    offload_images: None,
                                },
                            });
                            None
                        }
                    },
                    None => None,
                };
            if let Some(reason) = step_abort_or_err.take() {
                break reason;
            }
            let tool_schemas = prompt_assembly
                .as_ref()
                .map(|assembly| assembly.tools.clone())
                .unwrap_or_else(|| {
                    let mut sorted = described_tools;
                    sorted.sort_by(|a, b| a.name.cmp(&b.name));
                    sorted
                });

            // Step loop allowing retries via `agent/request-error`.
            let mut attempt_num: u32 = 0;
            let mut first_attempt_in_step = true;
            let mut step_tool_calls: Vec<(ToolCallId, String, String)> = Vec::new();
            let mut step_finish: Option<FinishReason> = None;

            loop {
                attempt_num += 1;
                let seed_config = LlmCallConfig {
                    provider: selection.provider.clone(),
                    model: selection.model.clone(),
                    controls: LlmCallControls {
                        reasoning_effort: selection.reasoning_effort.clone(),
                        temperature: None,
                        max_tokens: None,
                        stop: None,
                    },
                };

                let proposed_config = scoped_ctx
                    .waterfall(
                        "agent/request",
                        AgentRequestInput {
                            session_id: self.session.id().clone(),
                            turn,
                            step,
                            config: seed_config.clone(),
                        },
                        |inp| Box::pin(async move { inp.config }),
                    )
                    .await;

                if cancel.is_cancelled() {
                    let cause = self
                        .state
                        .lock()
                        .cancel_cause
                        .clone()
                        .unwrap_or(AgentCancelCause::User);
                    step_abort_or_err = Some(TurnEndReason::Aborted {
                        reason: cause.into(),
                    });
                    break;
                }

                if proposed_config.provider != selection.provider
                    || proposed_config.model != selection.model
                    || proposed_config.controls.reasoning_effort != selection.reasoning_effort
                {
                    let msg = "agent/request cannot change provider, model, or reasoningEffort after step preparation";
                    self.emit_error(turn, step, msg);
                    step_abort_or_err = Some(TurnEndReason::Error {
                        error: LlmFailure {
                            message: msg.into(),
                            code: "INVALID_REQUEST_OVERRIDE".into(),
                            status: None,
                            provider_retry_after_ms: None,
                            request_id: None,
                            offload_images: None,
                        },
                    });
                    break;
                }

                if let Some(assembly) = prompt_assembly.as_ref() {
                    let updates = match assembly.system_updates(!first_attempt_in_step) {
                        Ok(updates) => updates,
                        Err(error) => {
                            self.emit_error(turn, step, error.to_string());
                            step_abort_or_err = Some(TurnEndReason::Error {
                                error: LlmFailure {
                                    message: error.to_string(),
                                    code: "SYSTEM_PROMPT_ADMISSION_FAILED".into(),
                                    status: None,
                                    provider_retry_after_ms: None,
                                    request_id: None,
                                    offload_images: None,
                                },
                            });
                            break;
                        }
                    };
                    for update in updates {
                        if matches!(update.surface_op, SurfaceOp::Replace { .. }) {
                            starts_series_from_prestep = true;
                        }
                        if let Err(error) = self.session.append(
                            SessionEventData::SystemMessage {
                                turn,
                                step,
                                message: update.message,
                            },
                            Some(update.surface_op),
                            update.source_event_seqs,
                        ) {
                            self.emit_error(turn, step, error.to_string());
                            step_abort_or_err = Some(TurnEndReason::Error {
                                error: LlmFailure {
                                    message: error.to_string(),
                                    code: "SESSION_APPEND_FAILED".into(),
                                    status: None,
                                    provider_retry_after_ms: None,
                                    request_id: None,
                                    offload_images: None,
                                },
                            });
                            break;
                        }
                    }
                }

                if first_attempt_in_step {
                    if prompt_assembly.is_none() && !has_active_system_head(&self.session) {
                        let sys_text = scoped_ctx
                            .get::<SystemPromptService>()
                            .map(|sp| sp.assemble(&selection.model))
                            .unwrap_or_default();
                        let sys_msg = create_system_message(&sys_text);
                        let _ = self.session.append(
                            SessionEventData::SystemMessage {
                                turn,
                                step,
                                message: sys_msg,
                            },
                            Some(SurfaceOp::append()),
                            None,
                        );
                        if system_ever_sent {
                            starts_series_from_prestep = true;
                        }
                        system_ever_sent = true;
                    }
                    for um in &entered {
                        let _ = self.session.append(
                            SessionEventData::UserMessage(um.clone()),
                            Some(SurfaceOp::append()),
                            None,
                        );
                    }
                    first_attempt_in_step = false;
                }

                let header = EpochHeader {
                    config: proposed_config.clone(),
                    adapter_defaults: None,
                    tools: if tool_schemas.is_empty() {
                        None
                    } else {
                        Some(tool_schemas.clone())
                    },
                };

                let baseline = self.session.latest_request_header();
                let mut logged_header_seq = None;
                if !request_header_logged {
                    let reason = if baseline.is_some() {
                        RequestHeaderReason::Resume
                    } else {
                        RequestHeaderReason::Initial
                    };
                    if let Ok(ev) = self.session.append(
                        SessionEventData::RequestHeader {
                            header: header.clone(),
                            reason,
                            starts_series: starts_series_from_prestep.then_some(true),
                        },
                        None,
                        None,
                    ) {
                        logged_header_seq = Some(ev.seq);
                    }
                    request_header_logged = true;
                } else if baseline.as_ref().is_none_or(|(_, b)| b != &header) {
                    if let Ok(ev) = self.session.append(
                        SessionEventData::RequestHeader {
                            header: header.clone(),
                            reason: RequestHeaderReason::Change,
                            starts_series: starts_series_from_prestep.then_some(true),
                        },
                        None,
                        None,
                    ) {
                        logged_header_seq = Some(ev.seq);
                    }
                } else if starts_series_from_prestep {
                    let _ = self.session.append(
                        SessionEventData::RequestHeader {
                            header: header.clone(),
                            reason: RequestHeaderReason::Series,
                            starts_series: None,
                        },
                        None,
                        None,
                    );
                }

                // Record developer/message if tools changed mid-conversation.
                if let (Some((_, prev_hdr)), Some(hdr_seq)) = (&baseline, logged_header_seq) {
                    let prev_names: HashSet<&str> = prev_hdr
                        .tools
                        .as_deref()
                        .unwrap_or(&[])
                        .iter()
                        .map(|t| t.name.as_str())
                        .collect();
                    let cur_names: HashSet<&str> =
                        tool_schemas.iter().map(|t| t.name.as_str()).collect();
                    let mut dev_blocks = Vec::new();
                    let mut has_add = false;
                    for t in &tool_schemas {
                        if !prev_names.contains(t.name.as_str()) {
                            has_add = true;
                            dev_blocks.push(ContentBlock::ToolAddition {
                                tool_name: t.name.clone(),
                            });
                        }
                    }
                    for t in prev_hdr.tools.as_deref().unwrap_or(&[]) {
                        if !cur_names.contains(t.name.as_str()) {
                            dev_blocks.push(ContentBlock::ToolRemoval {
                                tool_name: t.name.clone(),
                            });
                        }
                    }
                    if !dev_blocks.is_empty() {
                        let _ = self.session.append(
                            SessionEventData::DeveloperMessage {
                                turn,
                                step,
                                message: create_developer_message(
                                    dev_blocks,
                                    MessageSource::Other(
                                        serde_json::json!({ "kind": "tool-registry" }),
                                    ),
                                ),
                                header_seq: has_add.then_some(hdr_seq),
                            },
                            Some(SurfaceOp::append()),
                            None,
                        );
                    }
                }

                let llm = match scoped_ctx.get::<LlmRuntime>() {
                    Some(l) => l,
                    None => {
                        let msg = "no LLM runtime available";
                        self.emit_error(turn, step, msg);
                        step_abort_or_err = Some(TurnEndReason::Error {
                            error: LlmFailure {
                                message: msg.into(),
                                code: "NO_LLM_RUNTIME".into(),
                                status: None,
                                provider_retry_after_ms: None,
                                request_id: None,
                                offload_images: None,
                            },
                        });
                        break;
                    }
                };

                let resolved_model = llm
                    .resolve_model(&proposed_config.provider, &proposed_config.model)
                    .await
                    .ok();
                let req_ctx = RequestContext {
                    provider: proposed_config.provider.clone(),
                    model: proposed_config.model.clone(),
                    context_window: resolved_model
                        .as_ref()
                        .and_then(|m| m.context.as_ref().map(|c| c.context_window)),
                    system_prompt_update: resolved_model
                        .as_ref()
                        .and_then(|m| m.system_prompt_update),
                };
                if self.session.latest_request_context().as_ref() != Some(&req_ctx) {
                    let _ =
                        self.session
                            .append(SessionEventData::RequestContext(req_ctx), None, None);
                }

                if attempt_num == 1
                    && let Some(sp) = scoped_ctx.get::<SystemPromptService>()
                {
                    admit_runtime_context_snapshot(&self.session, &sp);
                }

                let history: Vec<RequestMessage> = self
                    .session
                    .derive_messages()
                    .into_iter()
                    .map(RequestMessage::Durable)
                    .collect();

                let gen_opts = GenerateOptions {
                    provider: proposed_config.provider.clone(),
                    model: proposed_config.model.clone(),
                    reasoning_effort: proposed_config.controls.reasoning_effort.clone(),
                    messages: history,
                    system: None,
                    tools: (!tool_schemas.is_empty()).then_some(tool_schemas.clone()),
                    tool_history: Some(self.session.derive_tool_history()),
                    temperature: proposed_config.controls.temperature,
                    max_tokens: proposed_config.controls.max_tokens,
                    stop: proposed_config.controls.stop.clone(),
                    cancel: cancel.clone(),
                    session_id: Some(self.session.id().clone()),
                    purpose: None,
                };

                let retry_policy = llm.retry_policy_for(&proposed_config.provider);
                let attempt_num_id = self.attempt_counter.fetch_add(1, Ordering::Relaxed) + 1;
                let attempt_id =
                    LlmAttemptId::new(format!("{}:{}", self.session.id().as_str(), attempt_num_id));
                let agent_dyn: Arc<dyn Agent> = Arc::clone(self) as Arc<dyn Agent>;

                scoped_ctx.emit(
                    "agent/assistant-stream",
                    &AgentAssistantStreamEvent {
                        agent: Arc::clone(&agent_dyn),
                        frame: AssistantStreamFrame::Start {
                            attempt_id: attempt_id.clone(),
                            revision: self.stream_revision.fetch_add(1, Ordering::Relaxed) + 1,
                            turn,
                            step,
                        },
                    },
                );

                let stream_res = llm.stream(gen_opts).await;
                let mut stream = match stream_res {
                    Ok(s) => s,
                    Err(err) => {
                        if cancel.is_cancelled() {
                            let cause = self
                                .state
                                .lock()
                                .cancel_cause
                                .clone()
                                .unwrap_or(AgentCancelCause::User);
                            step_abort_or_err = Some(TurnEndReason::Aborted {
                                reason: cause.into(),
                            });
                            break;
                        }
                        let failure = err.to_failure();
                        let mut failed_acc = AssistantStreamAccumulator::new();
                        failed_acc.push(
                            now_millis(),
                            StreamChunk::Finish {
                                reason: FinishReason::Error {
                                    failure: failure.clone(),
                                },
                                replay_state: None,
                            },
                        );
                        let outcome = match self.session.append(
                            SessionEventData::AssistantAttempt {
                                turn,
                                step,
                                stream: failed_acc.snapshot(),
                            },
                            None,
                            None,
                        ) {
                            Ok(ev) => StreamEndOutcome::Committed {
                                event_type: "assistant/attempt",
                                seq: ev.seq,
                            },
                            Err(error) => {
                                self.emit_error(turn, step, error.to_string());
                                StreamEndOutcome::Abandoned
                            }
                        };
                        scoped_ctx.emit(
                            "agent/assistant-stream",
                            &AgentAssistantStreamEvent {
                                agent: Arc::clone(&agent_dyn),
                                frame: AssistantStreamFrame::End {
                                    attempt_id,
                                    revision: self.stream_revision.fetch_add(1, Ordering::Relaxed)
                                        + 1,
                                    index: 0,
                                    outcome: outcome.clone(),
                                },
                            },
                        );
                        if matches!(&outcome, StreamEndOutcome::Abandoned) {
                            step_abort_or_err = Some(TurnEndReason::Error {
                                error: LlmFailure {
                                    message: "failed to persist assistant attempt".into(),
                                    code: "SESSION_APPEND_FAILED".into(),
                                    status: None,
                                    provider_retry_after_ms: None,
                                    request_id: None,
                                    offload_images: None,
                                },
                            });
                            break;
                        }
                        let action = scoped_ctx
                            .waterfall(
                                "agent/request-error",
                                AgentRequestErrorInput {
                                    session_id: self.session.id().clone(),
                                    turn,
                                    step,
                                    attempt: attempt_num,
                                    provider: proposed_config.provider.clone(),
                                    failure: failure.clone(),
                                    retry_policy,
                                    cancel: cancel.clone(),
                                },
                                |_| Box::pin(async { RequestErrorAction::Terminal }),
                            )
                            .await;
                        if action == RequestErrorAction::Retry && !cancel.is_cancelled() {
                            continue;
                        }
                        self.emit_error(turn, step, err.message);
                        step_abort_or_err = Some(TurnEndReason::Error { error: failure });
                        break;
                    }
                };

                let mut acc = AssistantStreamAccumulator::new();
                let mut asm = BlockAssembler::new();
                let mut stream_err: Option<LlmError> = None;
                let mut frame_index = 0usize;

                while let Some(item) = stream.next().await {
                    match item {
                        Ok(chunk) => {
                            let t = now_millis();
                            acc.push(t, chunk.clone());
                            asm.push(&chunk);
                            scoped_ctx.emit(
                                "agent/assistant-stream",
                                &AgentAssistantStreamEvent {
                                    agent: Arc::clone(&agent_dyn),
                                    frame: AssistantStreamFrame::Chunk {
                                        attempt_id: attempt_id.clone(),
                                        revision: self
                                            .stream_revision
                                            .fetch_add(1, Ordering::Relaxed)
                                            + 1,
                                        index: frame_index,
                                        time: t,
                                        chunk,
                                    },
                                },
                            );
                            frame_index += 1;
                        }
                        Err(e) => {
                            stream_err = Some(e);
                            break;
                        }
                    }
                }

                if stream_err.is_none() && cancel.is_cancelled() {
                    stream_err = Some(LlmError::new("stream cancelled", "ABORTED"));
                }

                if let Some(err) = stream_err {
                    let records = acc.snapshot();
                    if cancel.is_cancelled() {
                        let partial_blocks = asm.interrupted_blocks();
                        let outcome = if !partial_blocks.is_empty() {
                            let partial_msg = dsh_llm::create_assistant_message(
                                partial_blocks,
                                &selection.provider,
                                &selection.model,
                                None,
                            );
                            match self.session.append(
                                SessionEventData::AssistantMessage {
                                    turn,
                                    step,
                                    message: partial_msg,
                                    stream: records,
                                    usage: asm.usage().cloned(),
                                    interrupted: Some(true),
                                },
                                Some(SurfaceOp::append()),
                                None,
                            ) {
                                Ok(ev) => StreamEndOutcome::Committed {
                                    event_type: "assistant/message",
                                    seq: ev.seq,
                                },
                                Err(_) => StreamEndOutcome::Abandoned,
                            }
                        } else {
                            match self.session.append(
                                SessionEventData::AssistantAttempt {
                                    turn,
                                    step,
                                    stream: records,
                                },
                                None,
                                None,
                            ) {
                                Ok(ev) => StreamEndOutcome::Committed {
                                    event_type: "assistant/attempt",
                                    seq: ev.seq,
                                },
                                Err(_) => StreamEndOutcome::Abandoned,
                            }
                        };
                        scoped_ctx.emit(
                            "agent/assistant-stream",
                            &AgentAssistantStreamEvent {
                                agent: Arc::clone(&agent_dyn),
                                frame: AssistantStreamFrame::End {
                                    attempt_id,
                                    revision: self.stream_revision.fetch_add(1, Ordering::Relaxed)
                                        + 1,
                                    index: frame_index,
                                    outcome,
                                },
                            },
                        );
                        let cause = self
                            .state
                            .lock()
                            .cancel_cause
                            .clone()
                            .unwrap_or(AgentCancelCause::User);
                        step_abort_or_err = Some(TurnEndReason::Aborted {
                            reason: cause.into(),
                        });
                        break;
                    }

                    let outcome = match self.session.append(
                        SessionEventData::AssistantAttempt {
                            turn,
                            step,
                            stream: records,
                        },
                        None,
                        None,
                    ) {
                        Ok(ev) => StreamEndOutcome::Committed {
                            event_type: "assistant/attempt",
                            seq: ev.seq,
                        },
                        Err(_) => StreamEndOutcome::Abandoned,
                    };
                    scoped_ctx.emit(
                        "agent/assistant-stream",
                        &AgentAssistantStreamEvent {
                            agent: Arc::clone(&agent_dyn),
                            frame: AssistantStreamFrame::End {
                                attempt_id,
                                revision: self.stream_revision.fetch_add(1, Ordering::Relaxed) + 1,
                                index: frame_index,
                                outcome,
                            },
                        },
                    );

                    let failure = err.to_failure();
                    let action = scoped_ctx
                        .waterfall(
                            "agent/request-error",
                            AgentRequestErrorInput {
                                session_id: self.session.id().clone(),
                                turn,
                                step,
                                attempt: attempt_num,
                                provider: proposed_config.provider.clone(),
                                failure: failure.clone(),
                                retry_policy,
                                cancel: cancel.clone(),
                            },
                            |_| Box::pin(async { RequestErrorAction::Terminal }),
                        )
                        .await;
                    if action == RequestErrorAction::Retry && !cancel.is_cancelled() {
                        continue;
                    }
                    self.emit_error(turn, step, err.message);
                    step_abort_or_err = Some(TurnEndReason::Error { error: failure });
                    break;
                }

                let assistant_msg = asm.message(&selection.provider, &selection.model);
                let usage = asm.usage().cloned();
                let finish = asm.finish();
                let records = acc.snapshot();

                let outcome = match self.session.append(
                    SessionEventData::AssistantMessage {
                        turn,
                        step,
                        message: assistant_msg.clone(),
                        stream: records,
                        usage,
                        interrupted: None,
                    },
                    Some(SurfaceOp::append()),
                    None,
                ) {
                    Ok(ev) => StreamEndOutcome::Committed {
                        event_type: "assistant/message",
                        seq: ev.seq,
                    },
                    Err(error) => {
                        self.emit_error(turn, step, error.to_string());
                        step_abort_or_err = Some(TurnEndReason::Error {
                            error: LlmFailure {
                                message: error.to_string(),
                                code: "SESSION_APPEND_FAILED".into(),
                                status: None,
                                provider_retry_after_ms: None,
                                request_id: None,
                                offload_images: None,
                            },
                        });
                        StreamEndOutcome::Abandoned
                    }
                };
                scoped_ctx.emit(
                    "agent/assistant-stream",
                    &AgentAssistantStreamEvent {
                        agent: Arc::clone(&agent_dyn),
                        frame: AssistantStreamFrame::End {
                            attempt_id,
                            revision: self.stream_revision.fetch_add(1, Ordering::Relaxed) + 1,
                            index: frame_index,
                            outcome: outcome.clone(),
                        },
                    },
                );
                if matches!(outcome, StreamEndOutcome::Abandoned) {
                    break;
                }

                step_tool_calls = assistant_msg
                    .content
                    .iter()
                    .filter_map(|b| match b {
                        ContentBlock::ToolCall {
                            id,
                            name,
                            arguments,
                        } => Some((id.clone(), name.clone(), arguments.clone())),
                        _ => None,
                    })
                    .collect();
                step_finish = Some(finish);
                break;
            }

            if let Some(reason) = step_abort_or_err {
                self.recover_pending_tool_calls();
                let _ = self
                    .session
                    .append(SessionEventData::StepEnd { turn, step }, None, None);
                break reason;
            }

            if !step_tool_calls.is_empty() {
                let mut batch = Vec::with_capacity(step_tool_calls.len());
                for (call_id, name, arguments) in step_tool_calls {
                    let _ = self.session.append(
                        SessionEventData::ToolCall {
                            turn,
                            step,
                            call_id: call_id.clone(),
                            name: name.clone(),
                            arguments: arguments.clone(),
                        },
                        None,
                        None,
                    );
                    let parsed_args =
                        serde_json::from_str(&arguments).unwrap_or_else(|_| serde_json::json!({}));
                    batch.push(ToolExecution {
                        call_id,
                        name,
                        raw_arguments: arguments,
                        arguments: parsed_args,
                        session_id: self.session.id().clone(),
                        scope: Some(self.scope),
                        cancel: cancel.clone(),
                        model_provider: Some(selection.provider.clone()),
                        model_name: Some(selection.model.clone()),
                    });
                }

                let results = match scoped_ctx.get::<ToolsService>() {
                    Some(svc) => {
                        dsh_tools::get_tool_executor(&scoped_ctx)
                            .execute_batch(&svc, batch)
                            .await
                    }
                    None => batch
                        .into_iter()
                        .map(|e| {
                            dsh_tools::ToolExecutionResult::err_text(
                                e.call_id,
                                "no tools service available",
                            )
                        })
                        .collect(),
                };

                for res in results {
                    let msg =
                        dsh_llm::create_tool_result_message(res.call_id, res.content, res.is_error);
                    let _ = self.session.append(
                        SessionEventData::ToolResult {
                            turn,
                            step,
                            message: msg,
                            error: None,
                            meta: res.meta,
                        },
                        Some(SurfaceOp::append()),
                        None,
                    );
                }

                let _ = self
                    .session
                    .append(SessionEventData::StepEnd { turn, step }, None, None);

                if cancel.is_cancelled() {
                    let cause = self
                        .state
                        .lock()
                        .cancel_cause
                        .clone()
                        .unwrap_or(AgentCancelCause::User);
                    break TurnEndReason::Aborted {
                        reason: cause.into(),
                    };
                }

                pending_messages = self.claim_next_step();
                continue;
            }

            let _ = self
                .session
                .append(SessionEventData::StepEnd { turn, step }, None, None);

            if matches!(step_finish, Some(FinishReason::MaxTokens)) {
                sticky_max_tokens = true;
            }

            let extra = self.claim_next_step();
            if !extra.is_empty() {
                pending_messages = extra;
                continue;
            }

            // Allow `agent/turn-stopping` listeners to steer additional input before closing.
            let _ = scoped_ctx
                .serial::<AgentTurnStoppingInput, ()>(
                    "agent/turn-stopping",
                    Arc::new(AgentTurnStoppingInput {
                        agent: Arc::clone(self) as Arc<dyn Agent>,
                        turn,
                        cancel: cancel.clone(),
                    }),
                )
                .await;

            if cancel.is_cancelled() {
                let cause = self
                    .state
                    .lock()
                    .cancel_cause
                    .clone()
                    .unwrap_or(AgentCancelCause::User);
                break TurnEndReason::Aborted {
                    reason: cause.into(),
                };
            }

            let steered = self.claim_next_step();
            if !steered.is_empty() {
                pending_messages = steered;
                continue;
            }

            if sticky_max_tokens {
                break TurnEndReason::MaxTokens;
            }
            match step_finish {
                Some(FinishReason::Error { failure }) => {
                    break TurnEndReason::Error { error: failure };
                }
                Some(FinishReason::Aborted { .. }) => {
                    break TurnEndReason::Aborted {
                        reason: AgentCancelCause::User.into(),
                    };
                }
                _ => break TurnEndReason::Completed,
            }
        };

        let _ = self.session.append(
            SessionEventData::TurnEnd {
                turn,
                reason: final_reason.clone(),
            },
            None,
            None,
        );
        final_reason
    }

    fn claim_next_step(&self) -> Vec<UserMessage> {
        let mut st = self.state.lock();
        let mut v = Vec::new();
        while let Some(m) = st.next_step.pop_front() {
            v.push(m);
        }
        v
    }

    fn recover_pending_tool_calls(&self) {
        let mut rec = ToolCallRecovery::new(OpenTurnCloseCause::Interrupted);
        for ev in self.session.snapshot_events() {
            rec.observe(&ev);
        }
        for synthetic in rec.results() {
            let _ = self.session.append(
                synthetic.payload,
                synthetic.surface_op,
                synthetic.source_event_seqs,
            );
        }
    }
}

impl Agent for ReactLoopAgent {
    fn id(&self) -> &SessionId {
        self.session.id()
    }

    fn session(&self) -> &Arc<Session> {
        &self.session
    }

    fn status(&self) -> AgentStatus {
        if self.state.lock().running {
            AgentStatus::Running
        } else {
            AgentStatus::Idle
        }
    }

    fn send(&self, message: UserMessage, target: InboxTarget, wakeup: bool) {
        let (target_kind, start_idx) = {
            let mut st = self.state.lock();
            match target {
                InboxTarget::NextTurn => {
                    let idx = st.next_turn.len();
                    st.next_turn.push_back(message.clone());
                    (InboxTargetKind::NextTurn, idx)
                }
                InboxTarget::NextStep => {
                    let idx = st.next_step.len();
                    st.next_step.push_back(message.clone());
                    (InboxTargetKind::NextStep, idx)
                }
            }
        };
        let _ = self.session.append(
            SessionEventData::AgentInboxSpliced {
                target: target_kind,
                start: start_idx,
                removed_count: Some(0),
                inserted: vec![message],
                outcome: None,
            },
            None,
            None,
        );
        self.input_notify.notify_one();
        if wakeup {
            self.start_if_idle();
        }
    }

    fn select_model(&self, selection: ModelSelection) -> anyhow::Result<()> {
        let mut state = self.state.lock();
        if state.running {
            anyhow::bail!("cannot change models while the agent is running");
        }
        state.selection = selection;
        Ok(())
    }

    fn cancel_with_options(&self, cause: AgentCancelCause, keep_inbox: bool) {
        let mut cleared_step = 0usize;
        let mut cleared_turn = 0usize;
        {
            let mut st = self.state.lock();
            if !keep_inbox {
                cleared_step = st.next_step.len();
                cleared_turn = st.next_turn.len();
                st.next_step.clear();
                st.next_turn.clear();
            }
            if st.cancel_cause.is_none() {
                st.cancel_cause = Some(cause);
            }
            if let Some(ref token) = st.active_cancel {
                token.cancel();
            }
        }
        if cleared_step > 0 {
            let _ = self.session.append(
                SessionEventData::AgentInboxSpliced {
                    target: InboxTargetKind::NextStep,
                    start: 0,
                    removed_count: Some(cleared_step),
                    inserted: Vec::new(),
                    outcome: Some("canceled".into()),
                },
                None,
                None,
            );
        }
        if cleared_turn > 0 {
            let _ = self.session.append(
                SessionEventData::AgentInboxSpliced {
                    target: InboxTargetKind::NextTurn,
                    start: 0,
                    removed_count: Some(cleared_turn),
                    inserted: Vec::new(),
                    outcome: Some("canceled".into()),
                },
                None,
                None,
            );
        }
    }

    fn has_pending_input(&self) -> bool {
        let st = self.state.lock();
        !st.next_turn.is_empty() || !st.next_step.is_empty()
    }

    fn wait_for_input<'a>(&'a self, timeout: Duration) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            let deadline = Instant::now() + timeout;
            loop {
                let notified = self.input_notify.notified();
                if self.has_pending_input() {
                    return true;
                }
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return false;
                }
                tokio::select! {
                    _ = notified => {}
                    _ = tokio::time::sleep(remaining) => return false,
                }
            }
        })
    }

    fn when_idle<'a>(&'a self) -> BoxFuture<'a, Option<TurnEndReason>> {
        Box::pin(async move {
            loop {
                let notified = self.idle_notify.notified();
                {
                    let st = self.state.lock();
                    if !st.running && st.next_turn.is_empty() && st.next_step.is_empty() {
                        return st.last_reason.clone();
                    }
                }
                notified.await;
            }
        })
    }

    fn agent_ctx(&self) -> Option<&Context> {
        Some(&self.scoped_ctx)
    }
}

fn has_active_system_head(session: &Session) -> bool {
    session
        .derive_messages()
        .iter()
        .any(|m| matches!(m, dsh_llm::Message::System(_)))
}

fn admit_runtime_context_snapshot(session: &Arc<Session>, sp: &SystemPromptService) {
    let sections = sp.render_context_sections(session.id());
    let derived = session.derive_messages();

    // Find the latest runtime-context message on the active surface.
    let last_rc = derived.iter().rev().find_map(|m| {
        let dsh_llm::Message::User(u) = m else {
            return None;
        };
        let dsh_llm::MessageSource::Other(ref val) = u.source else {
            return None;
        };
        if val.get("kind").and_then(|v| v.as_str()) == Some("runtime-context") {
            Some(val)
        } else {
            None
        }
    });

    if sections.is_empty() {
        let had_active_snapshot = last_rc
            .and_then(|v| v.get("form").and_then(|f| f.as_str()))
            .is_some_and(|form| form == "snapshot");
        if had_active_snapshot {
            let msg = dsh_llm::create_user_message(
                vec![ContentBlock::Text {
                    text: "<system-reminder>\nEarlier runtime-context snapshots no longer apply.\n</system-reminder>".to_string(),
                }],
                dsh_llm::MessageSource::Other(serde_json::json!({
                    "kind": "runtime-context",
                    "form": "cleared",
                })),
            );
            let _ = session.append(
                SessionEventData::UserMessage(msg),
                Some(SurfaceOp::append()),
                None,
            );
        }
        return;
    }

    let sections_json: Vec<serde_json::Value> = sections
        .iter()
        .map(|s| serde_json::json!({ "name": s.name, "text": s.text }))
        .collect();

    let unchanged = last_rc.is_some_and(|prev| {
        prev.get("form").and_then(|f| f.as_str()) == Some("snapshot")
            && prev
                .get("sections")
                .and_then(|s| s.as_array())
                .is_some_and(|arr| *arr == sections_json)
    });
    if unchanged {
        return;
    }

    let intro = if last_rc.is_some() {
        "The following information supersedes earlier runtime-context snapshots."
    } else {
        "The following information describes your current session:"
    };
    let body = sections
        .iter()
        .map(|s| s.text.replace("</system-reminder>", "<\\/system-reminder>"))
        .collect::<Vec<_>>()
        .join("\n\n");
    let text = format!("<system-reminder>\n{intro}\n\n{body}\n</system-reminder>");
    let msg = dsh_llm::create_user_message(
        vec![ContentBlock::Text { text }],
        dsh_llm::MessageSource::Other(serde_json::json!({
            "kind": "runtime-context",
            "form": "snapshot",
            "sections": sections_json,
        })),
    );
    let _ = session.append(
        SessionEventData::UserMessage(msg),
        Some(SurfaceOp::append()),
        None,
    );
}

struct ReactLoopFactory {
    ctx: Context,
}

impl AgentFactory for ReactLoopFactory {
    fn create<'a>(
        &'a self,
        session: Arc<Session>,
        selection: ModelSelection,
    ) -> BoxFuture<'a, anyhow::Result<Arc<dyn Agent>>> {
        Box::pin(async move {
            Ok(ReactLoopAgent::spawn(self.ctx.clone(), session, selection) as Arc<dyn Agent>)
        })
    }

    fn create_in_ctx<'a>(
        &'a self,
        ctx: &'a Context,
        session: Arc<Session>,
        selection: ModelSelection,
    ) -> BoxFuture<'a, anyhow::Result<Arc<dyn Agent>>> {
        Box::pin(async move {
            Ok(ReactLoopAgent::spawn(ctx.clone(), session, selection) as Arc<dyn Agent>)
        })
    }
}

pub struct AgentLoopPlugin;

impl Plugin for AgentLoopPlugin {
    fn name(&self) -> &'static str {
        "agent-loop"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["agents"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let registry = ctx
                .get::<AgentRegistry>()
                .ok_or_else(|| anyhow::anyhow!("agents service not available"))?;
            registry.set_factory(Arc::new(ReactLoopFactory { ctx: ctx.clone() }));
            if let (Some(prompt), Some(tools)) =
                (ctx.get::<SystemPromptService>(), ctx.get::<ToolsService>())
            {
                let executor = dsh_tools::get_tool_executor(ctx);
                let provider = prompt.add_tool_provider(ctx, move |_| {
                    let schemas = executor.describe(&tools.schemas());
                    ToolProviderResult {
                        known_names: Some(schemas.iter().map(|tool| tool.name.clone()).collect()),
                        schemas,
                    }
                });
                ctx.fiber().add_disposer(provider);
            }
            let ctx_answer = ctx.clone();
            let answer_disposer = ctx.on_emit::<dsh_interaction::UserQuestionAnsweredEvent, _>(
                "user-question/answered",
                move |ev| {
                    let Some(agent) = ctx_answer
                        .get::<AgentRegistry>()
                        .and_then(|registry| registry.get(&SessionId::new(ev.session_id.clone())))
                    else {
                        return;
                    };
                    let source = serde_json::json!({
                        "kind": "answer_to_pending_question",
                        "callId": ev.call_id,
                        "questions": ev.questions,
                        "answers": ev.answers,
                    });
                    let message = create_user_message(
                        vec![ContentBlock::Text {
                            text: serde_json::to_string(&source).unwrap_or_default(),
                        }],
                        MessageSource::Other(source),
                    );
                    agent.followup(message);
                },
            );
            ctx.fiber().add_disposer(answer_disposer);
            Ok(())
        })
    }
}

/// Retry middleware aligned with `@deepseek-ai/dsh-llm-retry`: intercepts
/// `agent/request-error` for transient failures and sleeps with backoff.
pub struct LlmRetryPlugin;

impl Plugin for LlmRetryPlugin {
    fn name(&self) -> &'static str {
        "llm-retry"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            ctx.on_waterfall::<AgentRequestErrorInput, RequestErrorAction, _>(
                "agent/request-error",
                EventOptions::default(),
                |inp, next| {
                    Box::pin(async move {
                        let policy: ResolvedRetryPolicy =
                            inp.retry_policy.clone().unwrap_or_default();
                        if inp.attempt > policy.max_retries
                            || !policy.allows(&inp.failure.code)
                        {
                            return next(inp).await;
                        }
                        let Some(delay_ms) = retry_delay_ms(
                            &policy,
                            inp.attempt,
                            inp.failure.provider_retry_after_ms,
                        ) else {
                            return next(inp).await;
                        };
                        tokio::select! {
                            _ = inp.cancel.cancelled() => RequestErrorAction::Terminal,
                            _ = tokio::time::sleep(Duration::from_millis(delay_ms)) => RequestErrorAction::Retry,
                        }
                    })
                },
            );
            Ok(())
        })
    }
}

fn retry_delay_ms(
    policy: &ResolvedRetryPolicy,
    attempt: u32,
    provider_delay_ms: Option<u64>,
) -> Option<u64> {
    let exponent = attempt.saturating_sub(1).min(10);
    let local = policy
        .base_delay_ms
        .saturating_mul(1u64 << exponent)
        .min(policy.max_delay_ms);
    let base = match provider_delay_ms {
        Some(delay) if delay > policy.max_delay_ms && policy.mode == dsh_llm::RetryMode::Normal => {
            return None;
        }
        Some(delay) => delay.min(policy.max_delay_ms),
        None => local,
    };
    if policy.jitter_ratio <= 0.0 || base == 0 {
        return Some(base);
    }
    let seed =
        now_millis() ^ (u64::from(attempt) << 32) ^ provider_delay_ms.unwrap_or(0);
    let fraction = (seed % 1000) as f64 / 1000.0;
    let jitter = (base as f64 * policy.jitter_ratio * fraction) as u64;
    Some(base.saturating_add(jitter))
}

/// Semantic durability checkpoints for model requests, top-level tool dispatch,
/// and agent steps (`@deepseek-ai/dsh-session-checkpoint-policy`).
pub struct SessionCheckpointPolicyPlugin;

impl Plugin for SessionCheckpointPolicyPlugin {
    fn name(&self) -> &'static str {
        "session-checkpoint-policy"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        _config: serde_json::Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let ctx_llm = ctx.clone();
            let d1 = ctx.on_waterfall::<GenerateOptions, dsh_llm::StreamResult, _>(
                "llm/stream",
                EventOptions::default(),
                move |opts, next| {
                    let ctx_i = ctx_llm.clone();
                    Box::pin(async move {
                        if let Some(ref sid) = opts.session_id
                            && let Some(store) = ctx_i.get::<dsh_session::SessionStore>()
                            && let Err(e) = store.flush(sid).await
                        {
                            return Err(LlmError::new(
                                format!("session checkpoint flush failed before llm/stream: {e}"),
                                "CHECKPOINT_FAILED",
                            ));
                        }
                        next(opts).await
                    })
                },
            );

            let ctx_tool = ctx.clone();
            let d2 = ctx.on_waterfall::<ToolExecution, dsh_tools::ToolExecutionResult, _>(
                "tools/execute",
                EventOptions::default(),
                move |exec, next| {
                    let ctx_i = ctx_tool.clone();
                    Box::pin(async move {
                        if let Some(store) = ctx_i.get::<dsh_session::SessionStore>()
                            && let Err(e) = store.flush(&exec.session_id).await
                        {
                            return dsh_tools::ToolExecutionResult::err_text(
                                exec.call_id,
                                format!(
                                    "session checkpoint flush failed before tool dispatch: {e}"
                                ),
                            );
                        }
                        if exec.cancel.is_cancelled() {
                            return dsh_tools::ToolExecutionResult::err_text(
                                exec.call_id,
                                "Error: tool call aborted before dispatch",
                            );
                        }
                        next(exec).await
                    })
                },
            );

            let ctx_step = ctx.clone();
            let d3 = ctx.on_waterfall::<PreStepInput, PreStepDecision, _>(
                "agent/pre-step",
                EventOptions::default(),
                move |input, next| {
                    let ctx_i = ctx_step.clone();
                    Box::pin(async move {
                        if let Some(store) = ctx_i.get::<dsh_session::SessionStore>() {
                            let _ = store.flush(&input.session_id).await;
                        }
                        next(input).await
                    })
                },
            );

            ctx.fiber().add_disposer(d1);
            ctx.fiber().add_disposer(d2);
            ctx.fiber().add_disposer(d3);
            Ok(())
        })
    }
}

#[cfg(test)]
mod retry_tests {
    use super::*;
    use dsh_llm::RetryMode;

    #[test]
    fn normal_mode_stops_on_provider_delay_above_cap() {
        let policy = ResolvedRetryPolicy {
            jitter_ratio: 0.0,
            ..ResolvedRetryPolicy::default()
        };
        assert_eq!(
            retry_delay_ms(&policy, 1, Some(policy.max_delay_ms + 1)),
            None
        );
        let always = ResolvedRetryPolicy {
            mode: RetryMode::Always,
            ..policy
        };
        assert_eq!(
            retry_delay_ms(&always, 1, Some(always.max_delay_ms + 1)),
            Some(always.max_delay_ms)
        );
    }

    #[test]
    fn policy_controls_retryable_codes() {
        let policy = ResolvedRetryPolicy {
            retryable_codes: vec!["CUSTOM".into()],
            ..ResolvedRetryPolicy::default()
        };
        assert!(policy.allows("CUSTOM"));
        assert!(!policy.allows("SERVER"));
        let always = ResolvedRetryPolicy {
            mode: RetryMode::Always,
            ..policy
        };
        assert!(always.allows("SERVER"));
    }
}
