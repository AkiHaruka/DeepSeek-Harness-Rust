use std::collections::HashMap;

use dsh_agent::{AssistantStreamFrame, StreamEndOutcome};
use dsh_gateway::RpcFailure;
use dsh_llm::AssistantStreamAccumulator;
use dsh_session::{Session, SessionEvent, SessionEventData};
use parking_lot::RwLock;
use serde_json::{Value, json};

#[derive(Default)]
pub(crate) struct BrowserStreams(RwLock<HashMap<String, BrowserStream>>);

#[derive(Default)]
struct BrowserStream {
    revision: u64,
    active: Option<BrowserAttempt>,
}

struct BrowserAttempt {
    opening: Value,
    next_index: usize,
    stream: AssistantStreamAccumulator,
}

impl BrowserStreams {
    pub fn record(&self, id: &str, frame: &AssistantStreamFrame, after_seq: i64) -> Value {
        let mut streams = self.0.write();
        let stream = streams.entry(id.to_owned()).or_default();
        match frame {
            AssistantStreamFrame::Start {
                attempt_id,
                revision,
                turn,
                step,
            } => {
                stream.revision = *revision;
                stream.active = Some(BrowserAttempt {
                    opening: json!({
                        "attemptId": attempt_id.as_str(), "startedAfterSeq": after_seq,
                        "turn": turn, "step": step,
                    }),
                    next_index: 0,
                    stream: AssistantStreamAccumulator::new(),
                });
                json!({
                    "type": "start", "attemptId": attempt_id.as_str(), "revision": revision,
                    "startedAfterSeq": after_seq, "turn": turn, "step": step,
                })
            }
            AssistantStreamFrame::Chunk {
                attempt_id,
                revision,
                index,
                time,
                chunk,
            } => {
                stream.revision = *revision;
                if let Some(attempt) = &mut stream.active {
                    attempt.stream.push(*time, chunk.clone());
                    attempt.next_index = index + 1;
                }
                json!({
                    "type": "chunk", "attemptId": attempt_id.as_str(), "revision": revision,
                    "index": index, "time": time, "chunk": chunk,
                })
            }
            AssistantStreamFrame::End {
                attempt_id,
                revision,
                index,
                outcome,
            } => {
                stream.revision = *revision;
                stream.active = None;
                let outcome = match outcome {
                    StreamEndOutcome::Committed { event_type, seq } => {
                        json!({ "kind": "committed", "eventType": event_type, "seq": seq })
                    }
                    StreamEndOutcome::Abandoned => json!({ "kind": "abandoned" }),
                };
                json!({
                    "type": "end", "attemptId": attempt_id.as_str(), "revision": revision,
                    "index": index, "outcome": outcome,
                })
            }
        }
    }

    pub fn snapshot(&self, id: &str) -> (u64, Value) {
        let streams = self.0.read();
        let Some(stream) = streams.get(id) else {
            return (0, json!({ "revision": 0 }));
        };
        let mut value = json!({ "revision": stream.revision });
        if let Some(active) = &stream.active {
            let mut attempt = active.opening.clone();
            attempt["nextIndex"] = json!(active.next_index);
            attempt["stream"] = json!(active.stream.snapshot());
            value["activeAttempt"] = attempt;
        }
        (stream.revision, value)
    }
}

pub(crate) fn session_id(params: &Value) -> Result<String, RpcFailure> {
    let address = params.get("address");
    if matches!(address.and_then(|address| address.get("kind")).and_then(Value::as_str), Some(kind) if kind != "session")
    {
        return Err(RpcFailure::new(
            "invalid_params",
            "only ordinary session addresses are supported",
        ));
    }
    crate::require_str(address.unwrap_or(params), "sessionId")
}

pub(crate) fn log_end(session: &Session) -> i64 {
    session.seq() as i64 - 1
}

pub(crate) fn log_page(events: &[SessionEvent], params: &Value) -> (Vec<Value>, bool) {
    let end = params
        .get("throughSeq")
        .and_then(Value::as_u64)
        .map(|seq| seq.saturating_add(1) as usize)
        .unwrap_or(events.len());
    let end = end
        .min(
            params
                .get("beforeSeq")
                .and_then(Value::as_u64)
                .unwrap_or(u64::MAX) as usize,
        )
        .min(events.len());
    let max = params
        .get("maxMessages")
        .and_then(Value::as_u64)
        .unwrap_or(100)
        .clamp(1, 1000);
    let mut start = end;
    let mut messages = 0;
    while start > 0 && messages < max {
        start -= 1;
        if matches!(
            events[start].payload,
            SessionEventData::UserMessage(_) | SessionEventData::AssistantMessage { .. }
        ) {
            messages += 1;
        }
    }
    let records = events[start..end]
        .iter()
        .map(|event| json!({ "type": "event", "event": event }))
        .collect();
    (records, start != 0)
}
