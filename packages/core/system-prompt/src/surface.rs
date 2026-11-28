//! Temporary surface fold used by system-prompt rebuild writes.
//!
//! The Session crate keeps its own message projection private. This module mirrors only the
//! positional facts needed to locate system heads/additions until the Session exposes a shared
//! surface-node API.

use std::collections::HashMap;

use dsh_session::{SessionEvent, SessionEventData, SurfaceOp};
use dsh_util::SessionSeq;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SurfaceKind {
    System { is_empty: bool },
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SurfaceEntry {
    pub seq: SessionSeq,
    pub kind: SurfaceKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SurfaceSystemNode {
    pub seq: SessionSeq,
    pub is_empty: bool,
}

fn entry(event: &SessionEvent) -> Option<SurfaceEntry> {
    let kind = match &event.payload {
        SessionEventData::SystemMessage { message, .. } => SurfaceKind::System {
            is_empty: message.content.is_empty(),
        },
        SessionEventData::DeveloperMessage { .. }
        | SessionEventData::UserMessage(_)
        | SessionEventData::AssistantMessage { .. }
        | SessionEventData::ToolResult { .. } => SurfaceKind::Other,
        _ => return None,
    };
    Some(SurfaceEntry {
        seq: event.seq,
        kind,
    })
}

pub(crate) fn fold_surface(events: &[SessionEvent]) -> Vec<SurfaceEntry> {
    let mut surface: Vec<SurfaceEntry> = Vec::new();
    let mut index_by_seq: HashMap<SessionSeq, usize> = HashMap::new();

    for event in events {
        let Some(node) = entry(event) else {
            continue;
        };
        match &event.surface_op {
            Some(SurfaceOp::Replace {
                start_seq, end_seq, ..
            }) => {
                if let (Some(start), Some(end)) = (
                    index_by_seq.get(start_seq).copied(),
                    index_by_seq.get(end_seq).copied(),
                ) && start <= end
                {
                    surface.splice(start..=end, std::iter::once(node));
                    index_by_seq.clear();
                    for (index, item) in surface.iter().enumerate() {
                        index_by_seq.insert(item.seq, index);
                    }
                    continue;
                }
                let index = surface.len();
                surface.push(node);
                index_by_seq.insert(node.seq, index);
            }
            _ => {
                let index = surface.len();
                surface.push(node);
                index_by_seq.insert(node.seq, index);
            }
        }
    }
    surface
}

pub(crate) fn system_nodes(events: &[SessionEvent]) -> Vec<SurfaceSystemNode> {
    fold_surface(events)
        .into_iter()
        .filter_map(|item| match item.kind {
            SurfaceKind::System { is_empty } => Some(SurfaceSystemNode {
                seq: item.seq,
                is_empty,
            }),
            SurfaceKind::Other => None,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_llm::create_system_message;

    fn event(seq: u64, payload: SessionEventData, surface_op: Option<SurfaceOp>) -> SessionEvent {
        SessionEvent {
            payload,
            seq: SessionSeq(seq),
            time: seq,
            ignorable: None,
            surface_op,
            source_event_seqs: None,
        }
    }

    fn system(seq: u64, text: &str) -> SessionEvent {
        event(
            seq,
            SessionEventData::SystemMessage {
                turn: 1,
                step: 1,
                message: create_system_message(text),
            },
            Some(SurfaceOp::append()),
        )
    }

    #[test]
    fn keeps_empty_system_head_and_later_additions() {
        let events = vec![system(0, ""), system(1, "addition")];
        assert_eq!(
            system_nodes(&events),
            vec![
                SurfaceSystemNode {
                    seq: SessionSeq(0),
                    is_empty: true,
                },
                SurfaceSystemNode {
                    seq: SessionSeq(1),
                    is_empty: false,
                },
            ]
        );
    }

    #[test]
    fn replace_removes_old_surface_positions() {
        let user = |seq| {
            event(
                seq,
                SessionEventData::UserMessage(dsh_llm::create_user_message(
                    vec![dsh_llm::ContentBlock::Text { text: "u".into() }],
                    dsh_llm::MessageSource::User,
                )),
                Some(SurfaceOp::append()),
            )
        };
        let events = vec![
            system(0, "head"),
            user(1),
            system(2, "old addition"),
            event(
                3,
                SessionEventData::UserMessage(dsh_llm::create_user_message(
                    vec![dsh_llm::ContentBlock::Text {
                        text: "replacement".into(),
                    }],
                    dsh_llm::MessageSource::User,
                )),
                Some(SurfaceOp::replace(SessionSeq(1), SessionSeq(2))),
            ),
        ];
        assert_eq!(
            system_nodes(&events),
            vec![SurfaceSystemNode {
                seq: SessionSeq(0),
                is_empty: false,
            }]
        );
        assert_eq!(fold_surface(&events).len(), 2);
    }
}
