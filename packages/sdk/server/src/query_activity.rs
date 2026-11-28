use std::sync::Arc;

use dsh_agent::{Agent, AgentErrorEvent, AgentStatus, AgentStatusEvent};
use dsh_commands::CommandResult;
use dsh_cordis::{Context, Disposer};
use dsh_llm::extract_text_content;
use dsh_session::{SessionEventData, SessionEventNotification, TurnEndReason};
use dsh_util::SessionId;
use parking_lot::Mutex;
use serde_json::json;

use crate::SdkPeer;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GoalOutcome {
    Completed,
    Aborted,
    Error,
}

impl GoalOutcome {
    fn as_reason(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Aborted => "aborted",
            Self::Error => "error",
        }
    }
}

struct QueryActivityState {
    closed: bool,
    owns_invocation: bool,
    command_id: Option<String>,
    result: Option<(bool, String)>,
    has_input: bool,
    input_idle: bool,
    goal_id: Option<String>,
    goal_outcome: Option<GoalOutcome>,
    goal_stopped: bool,
    response: Option<String>,
    turn_reason: String,
    disposers: Vec<Disposer>,
}

/// Observes command-admitted model/goal activity through quiescence and emits a
/// single `session.query.completed` notification aligned with upstream
/// `packages/sdk/server/src/query-activity.ts`.
pub(crate) struct QueryActivity {
    session_id: SessionId,
    agent: Arc<dyn Agent>,
    peer: Arc<SdkPeer>,
    state: Mutex<QueryActivityState>,
}

impl QueryActivity {
    pub fn start(
        ctx: &Context,
        agent: Arc<dyn Agent>,
        peer: Arc<SdkPeer>,
    ) -> Arc<Self> {
        let activity = Arc::new(Self {
            session_id: agent.session().id().clone(),
            agent: Arc::clone(&agent),
            peer,
            state: Mutex::new(QueryActivityState {
                closed: false,
                owns_invocation: true,
                command_id: None,
                result: None,
                has_input: false,
                input_idle: false,
                goal_id: None,
                goal_outcome: None,
                goal_stopped: false,
                response: None,
                turn_reason: "completed".to_owned(),
                disposers: Vec::new(),
            }),
        });

        let a_ev = Arc::clone(&activity);
        let d_ev = ctx.on_emit::<SessionEventNotification, _>("session/event", move |notif| {
            if notif.session.id() != &a_ev.session_id {
                return;
            }
            a_ev.on_session_event(&notif.event.payload);
        });

        let a_st = Arc::clone(&activity);
        let d_st = ctx.on_emit::<AgentStatusEvent, _>("agent/status", move |ev| {
            if ev.agent.session().id() == &a_st.session_id {
                a_st.check();
            }
        });

        let a_err = Arc::clone(&activity);
        let d_err = ctx.on_emit::<AgentErrorEvent, _>("agent/error", move |ev| {
            if ev.agent.session().id() != &a_err.session_id {
                return;
            }
            let mut st = a_err.state.lock();
            if st.has_input || st.goal_id.is_some() {
                st.turn_reason = "error".to_owned();
            }
        });

        let a_disp = Arc::clone(&activity);
        let d_disp = ctx.on_emit::<Arc<dyn Agent>, _>("agent/disposed", move |disposed| {
            if disposed.session().id() == &a_disp.session_id {
                a_disp.finish(
                    "error".to_owned(),
                    "The Session Agent was disposed before the input finished.".to_owned(),
                );
            }
        });

        let mut st = activity.state.lock();
        if st.closed {
            d_ev.dispose();
            d_st.dispose();
            d_err.dispose();
            d_disp.dispose();
        } else {
            st.disposers.extend([d_ev, d_st, d_err, d_disp]);
        }
        drop(st);
        activity
    }

    fn on_session_event(&self, payload: &SessionEventData) {
        {
            let mut st = self.state.lock();
            if st.closed {
                return;
            }
            let own = st.result.is_none() && st.owns_invocation;
            match payload {
                SessionEventData::CommandRun { command_id, .. } if own => {
                    if st.command_id.is_none() {
                        st.command_id = Some(command_id.clone());
                    }
                }
                SessionEventData::AgentInboxSpliced { inserted, .. }
                    if own && inserted.iter().any(|msg| msg.source.is_user()) =>
                {
                    st.has_input = true;
                }
                SessionEventData::GoalChange(val) => {
                    let op = val.get("operation").and_then(|v| v.as_str());
                    if own
                        && matches!(op, Some("create") | Some("resume"))
                        && let Some(id) = val.pointer("/goal/id").and_then(|v| v.as_str())
                    {
                        st.goal_id = Some(id.to_owned());
                    }
                    if op == Some("clear") {
                        let cleared_id = val
                            .pointer("/cleared/id")
                            .or_else(|| val.pointer("/goal/id"))
                            .and_then(|v| v.as_str());
                        if (st.goal_id.as_deref() == cleared_id || cleared_id.is_none())
                            && st.goal_id.is_some()
                            && st.goal_outcome.is_none()
                        {
                            st.goal_outcome = Some(GoalOutcome::Aborted);
                        }
                    } else if let Some(goal) = val.get("goal")
                        && st.goal_id.as_deref() == goal.get("id").and_then(|v| v.as_str())
                    {
                        let phase = goal.get("phase").and_then(|v| v.as_str());
                        match phase {
                            Some("complete") => {
                                st.goal_outcome.get_or_insert(GoalOutcome::Completed);
                            }
                            Some("paused") => {
                                st.goal_outcome.get_or_insert(GoalOutcome::Aborted);
                            }
                            Some("blocked") => {
                                st.goal_outcome.get_or_insert(GoalOutcome::Error);
                            }
                            _ => {
                                if goal.get("activation").and_then(|v| v.as_str()) == Some("disarmed")
                                    && phase == Some("active")
                                {
                                    st.goal_stopped = true;
                                }
                            }
                        }
                    }
                }
                SessionEventData::AssistantMessage { message, .. }
                    if st.has_input || st.goal_id.is_some() =>
                {
                    st.response = Some(extract_text_content(&message.content, "", false));
                }
                SessionEventData::TurnEnd { reason, .. }
                    if st.has_input || st.goal_id.is_some() =>
                {
                    st.turn_reason = turn_end_reason_kind(reason).to_owned();
                }
                _ => {}
            }
        }
        self.check();
    }

    pub fn accept(self: &Arc<Self>, command_id: String, result: &CommandResult) {
        let (is_error, text) = match result {
            CommandResult::Success { text, .. } => (false, text.clone()),
            CommandResult::Error { text } => (true, text.clone()),
        };
        let watch_input = {
            let mut st = self.state.lock();
            if st.closed {
                return;
            }
            st.owns_invocation = false;
            st.command_id = Some(command_id);
            st.result = Some((is_error, text));
            st.has_input
        };
        if watch_input {
            let this = Arc::clone(self);
            tokio::spawn(async move {
                let _ = this.agent.when_idle().await;
                {
                    let mut st = this.state.lock();
                    if st.closed {
                        return;
                    }
                    st.input_idle = true;
                }
                this.check();
            });
        }
        self.check();
    }

    pub fn close(&self) {
        let disposers = {
            let mut st = self.state.lock();
            if st.closed {
                return;
            }
            st.closed = true;
            std::mem::take(&mut st.disposers)
        };
        for d in disposers {
            d.dispose();
        }
    }

    fn check(&self) {
        let maybe_done: Option<(String, String)> = {
            let st = self.state.lock();
            if st.closed {
                return;
            }
            let Some((is_error, ref text)) = st.result else {
                return;
            };
            if is_error {
                Some(("error".to_owned(), text.clone()))
            } else if st.has_input && !st.input_idle {
                None
            } else if st.goal_id.is_some() {
                let Some(outcome) = st
                    .goal_outcome
                    .or_else(|| st.goal_stopped.then_some(GoalOutcome::Error))
                    .filter(|_| self.agent.status() == AgentStatus::Idle)
                else {
                    return;
                };
                let reason = if outcome == GoalOutcome::Completed {
                    st.turn_reason.clone()
                } else {
                    outcome.as_reason().to_owned()
                };
                let failure = if st.goal_outcome.is_none() {
                    "Goal execution stopped before reaching a terminal state.".to_owned()
                } else {
                    String::new()
                };
                let final_response = match st.response.as_deref() {
                    Some(r) if !r.is_empty() => r.to_owned(),
                    _ => failure,
                };
                Some((reason, final_response))
            } else if st.has_input {
                Some((
                    st.turn_reason.clone(),
                    st.response.clone().unwrap_or_default(),
                ))
            } else {
                Some(("completed".to_owned(), text.clone()))
            }
        };

        if let Some((finish_reason, final_response)) = maybe_done {
            self.finish(finish_reason, final_response);
        }
    }

    fn finish(&self, finish_reason: String, final_response: String) {
        let (command_id, disposers) = {
            let mut st = self.state.lock();
            if st.closed {
                return;
            }
            st.closed = true;
            (st.command_id.take(), std::mem::take(&mut st.disposers))
        };
        for d in disposers {
            d.dispose();
        }
        if let Some(cmd_id) = command_id {
            let peer = Arc::clone(&self.peer);
            let sid = self.session_id.as_str().to_owned();
            tokio::spawn(async move {
                let _ = peer
                    .notify(
                        "session.query.completed",
                        json!({
                            "sessionId": sid,
                            "commandId": cmd_id,
                            "finishReason": finish_reason,
                            "finalResponse": final_response,
                        }),
                    )
                    .await;
            });
        }
    }
}

fn turn_end_reason_kind(reason: &TurnEndReason) -> &'static str {
    match reason {
        TurnEndReason::Completed => "completed",
        TurnEndReason::MaxTokens => "max-tokens",
        TurnEndReason::Interrupted => "interrupted",
        TurnEndReason::Aborted { .. } => "aborted",
        TurnEndReason::Error { .. } => "error",
        TurnEndReason::Blocked => "blocked",
        TurnEndReason::Forked => "forked",
    }
}
