//! Pending tool-result recovery shared by failed live steps, interrupted logs,
//! and fork seeds (aligned with `packages/core/session/src/repair.ts`).

use dsh_llm::{create_tool_result_message, ContentBlock};
use dsh_util::{MessageId, SessionSeq, ToolCallId};
use indexmap::IndexMap;

use crate::types::{SessionEvent, SessionEventData, SurfaceOp, ToolResultError, TurnEndReason};

pub const TOOL_NOT_STARTED: &str = "TOOL_NOT_STARTED";
pub const TOOL_OUTCOME_UNKNOWN: &str = "TOOL_OUTCOME_UNKNOWN";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenTurnCloseCause {
    Interrupted,
    Forked,
}

impl OpenTurnCloseCause {
    fn tag(self) -> &'static str {
        match self {
            Self::Interrupted => "interrupted",
            Self::Forked => "forked",
        }
    }

    fn text(self, started: bool) -> &'static str {
        match (self, started) {
            (Self::Interrupted, true) => {
                "The tool call was interrupted after it was recorded, but no result was durably recorded. Its outcome is unknown. Decide whether to retry from the tool semantics: retry only if the operation is read-only or idempotent; if it may have side effects, first verify external state or ask the user. Do not retry blindly."
            }
            (Self::Interrupted, false) => {
                "The tool call was interrupted before the Harness recorded it as started. Retry it if it is still needed."
            }
            (Self::Forked, true) => {
                "The history inherited by this branch records this tool call starting but does not include its result. The parent session may have completed it after the fork point. Decide whether to retry from the tool semantics: retry only if the operation is read-only or idempotent; if it may have side effects, first verify external state or ask the user. Do not retry blindly."
            }
            (Self::Forked, false) => {
                "The history inherited by this branch has no record of this tool call starting. The parent session may have executed it after the fork point. Decide whether to retry from the tool semantics: retry only if the operation is read-only or idempotent; if it may have side effects, first verify external state or ask the user. Do not retry blindly."
            }
        }
    }
}

struct PendingCall {
    turn: u64,
    step: u64,
    call_seq: Option<SessionSeq>,
}

/// Tracks unanswered assistant tool requests across committed events.
pub struct ToolCallRecovery {
    cause: OpenTurnCloseCause,
    pending: IndexMap<ToolCallId, PendingCall>,
    last: Option<(SessionSeq, u64)>,
}

impl ToolCallRecovery {
    pub fn new(cause: OpenTurnCloseCause) -> Self {
        Self {
            cause,
            pending: IndexMap::new(),
            last: None,
        }
    }

    pub fn observe(&mut self, event: &SessionEvent) {
        self.last = Some((event.seq, event.time));
        match &event.payload {
            SessionEventData::TurnStart { .. }
            | SessionEventData::TurnEnd { .. }
            | SessionEventData::StepEnd { .. } => {
                self.pending.clear();
            }
            SessionEventData::AssistantMessage {
                turn,
                step,
                message,
                ..
            } => {
                for block in &message.content {
                    if let ContentBlock::ToolCall { id, .. } = block {
                        self.pending.insert(
                            id.clone(),
                            PendingCall {
                                turn: *turn,
                                step: *step,
                                call_seq: None,
                            },
                        );
                    }
                }
            }
            SessionEventData::ToolCall { call_id, .. } => {
                if let Some(entry) = self.pending.get_mut(call_id) {
                    entry.call_seq = Some(event.seq);
                }
            }
            SessionEventData::ToolResult {
                turn,
                step,
                message,
                ..
            } => {
                if matches!(event.surface_op, Some(SurfaceOp::Append(_)))
                    && let Some(entry) = self.pending.get(&message.tool_call_id)
                        && entry.turn == *turn && entry.step == *step {
                            self.pending.shift_remove(&message.tool_call_id);
                        }
            }
            _ => {}
        }
    }

    /// Build synthetic error `tool/result` events in assistant transcript order.
    pub fn results(&self) -> Vec<SessionEvent> {
        let Some((last_seq, time)) = self.last else {
            return Vec::new();
        };
        let mut out = Vec::with_capacity(self.pending.len());

        for (seq, (call_id, info)) in (last_seq.as_u64() + 1..).zip(&self.pending) {
            let started = info.call_seq.is_some();
            let mut msg = create_tool_result_message(
                call_id.clone(),
                vec![ContentBlock::Text {
                    text: self.cause.text(started).to_string(),
                }],
                true,
            );
            msg.id = MessageId::new(format!(
                "{}-tool-result-{}-{}",
                self.cause.tag(),
                call_id.as_str(),
                seq
            ));
            let err_obj = if started {
                ToolResultError {
                    name: "ToolOutcomeUnknownError".into(),
                    code: TOOL_OUTCOME_UNKNOWN.into(),
                    reason: None,
                }
            } else {
                ToolResultError {
                    name: "ToolNotStartedError".into(),
                    code: TOOL_NOT_STARTED.into(),
                    reason: None,
                }
            };
            out.push(SessionEvent {
                payload: SessionEventData::ToolResult {
                    turn: info.turn,
                    step: info.step,
                    message: msg,
                    error: Some(err_obj),
                    meta: None,
                },
                seq: SessionSeq(seq),
                time,
                ignorable: None,
                surface_op: Some(SurfaceOp::append()),
                source_event_seqs: info.call_seq.map(|s| vec![s]),
            });
        }
        out
    }
}

/// Return deterministic synthetic closers for an unsealed interrupted/forked tail turn.
pub fn open_turn_closers(events: &[SessionEvent], cause: OpenTurnCloseCause) -> Vec<SessionEvent> {
    let mut open_turn: Option<u64> = None;
    let mut open_step: Option<u64> = None;
    let mut recovery = ToolCallRecovery::new(cause);

    for ev in events {
        recovery.observe(ev);
        match &ev.payload {
            SessionEventData::TurnStart { turn } => {
                open_turn = Some(*turn);
                open_step = None;
            }
            SessionEventData::TurnEnd { .. } => {
                open_turn = None;
                open_step = None;
            }
            SessionEventData::StepStart { step, .. } => {
                open_step = Some(*step);
            }
            SessionEventData::StepEnd { .. } => {
                open_step = None;
            }
            _ => {}
        }
    }

    let (Some(turn), Some(last)) = (open_turn, events.last()) else {
        return Vec::new();
    };

    let mut closers = recovery.results();
    let mut seq = last.seq.as_u64() + closers.len() as u64 + 1;
    let time = last.time;

    if let Some(step) = open_step {
        closers.push(SessionEvent {
            payload: SessionEventData::StepEnd { turn, step },
            seq: SessionSeq(seq),
            time,
            ignorable: None,
            surface_op: None,
            source_event_seqs: None,
        });
        seq += 1;
    }

    let reason = match cause {
        OpenTurnCloseCause::Interrupted => TurnEndReason::Interrupted,
        OpenTurnCloseCause::Forked => TurnEndReason::Forked,
    };
    closers.push(SessionEvent {
        payload: SessionEventData::TurnEnd { turn, reason },
        seq: SessionSeq(seq),
        time,
        ignorable: None,
        surface_op: None,
        source_event_seqs: None,
    });
    closers
}
