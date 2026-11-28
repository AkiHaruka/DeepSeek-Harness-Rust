//! Session-log projection for committed system-prompt sections.

use dsh_llm::{ContentBlock, MessageSource, SystemMessage};
use dsh_session::{SessionEvent, SessionEventData, SessionHeader};
use dsh_session_projection::ProjectionDefinition;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Effective instructions contributed by one named source.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommittedSection {
    pub name: String,
    pub order: f64,
    pub text: String,
}

/// Committed system instructions and pending compaction recovery.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SectionAdmissions {
    pub sections: Vec<CommittedSection>,
    pub complete: bool,
    pub needs_rebuild: bool,
}

impl SectionAdmissions {
    pub fn empty() -> Self {
        Self {
            sections: Vec::new(),
            complete: false,
            needs_rebuild: false,
        }
    }

    pub fn needs_rebuild() -> Self {
        Self {
            sections: Vec::new(),
            complete: false,
            needs_rebuild: true,
        }
    }

    pub fn contains(&self, name: &str) -> bool {
        self.sections.iter().any(|section| section.name == name)
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "state", rename_all = "lowercase")]
enum SectionState {
    Active {
        name: String,
        order: f64,
        #[serde(rename = "contentIndex")]
        content_index: usize,
    },
    Retired {
        name: String,
    },
}

fn text_at(message: &SystemMessage, index: usize) -> Option<String> {
    match message.content.get(index)? {
        ContentBlock::Text { text } => Some(text.clone()),
        _ => None,
    }
}

/// Fold one event into the committed section state.
pub fn apply_section_admission(
    state: &SectionAdmissions,
    event: &SessionEvent,
) -> SectionAdmissions {
    if matches!(event.payload, SessionEventData::CompactionSummary(_)) {
        return if state.needs_rebuild {
            state.clone()
        } else {
            SectionAdmissions {
                needs_rebuild: true,
                ..state.clone()
            }
        };
    }

    let SessionEventData::SystemMessage { message, .. } = &event.payload else {
        return state.clone();
    };
    let MessageSource::SystemPrompt(source) = &message.source else {
        return SectionAdmissions::needs_rebuild();
    };
    let Some(source_sections) = source.sections.as_ref() else {
        return SectionAdmissions::needs_rebuild();
    };
    if !source.reset.unwrap_or(false) && source_sections.is_empty() {
        return state.clone();
    }

    let mut sections = if source.reset.unwrap_or(false) {
        Vec::new()
    } else {
        state.sections.clone()
    };
    for raw in source_sections {
        let Ok(section) = serde_json::from_value::<SectionState>(raw.clone()) else {
            return SectionAdmissions::needs_rebuild();
        };
        match section {
            SectionState::Active {
                name,
                order,
                content_index,
            } => {
                let Some(text) = text_at(message, content_index) else {
                    return SectionAdmissions::needs_rebuild();
                };
                let committed = CommittedSection {
                    name: name.clone(),
                    order,
                    text,
                };
                if let Some(existing) = sections.iter_mut().find(|item| item.name == name) {
                    *existing = committed;
                } else {
                    sections.push(committed);
                }
            }
            SectionState::Retired { name } => {
                sections.retain(|item| item.name != name);
            }
        }
    }

    SectionAdmissions {
        sections,
        complete: source.complete.unwrap_or(false),
        needs_rebuild: if source.reset.unwrap_or(false) {
            false
        } else {
            state.needs_rebuild
        },
    }
}

/// Host-only projection registered as `systemSections`.
pub struct SectionAdmissionsProjection;

impl ProjectionDefinition for SectionAdmissionsProjection {
    fn key(&self) -> &'static str {
        "systemSections"
    }

    fn state_version(&self) -> u32 {
        4
    }

    fn summary(&self) -> bool {
        false
    }

    fn init(&self, _header: &SessionHeader, _inherited_event_count: u64) -> Value {
        serde_json::to_value(SectionAdmissions::empty()).expect("section admissions serialize")
    }

    fn apply(&self, state: &Value, event: &SessionEvent) -> Option<Value> {
        let current = serde_json::from_value::<SectionAdmissions>(state.clone())
            .unwrap_or_else(|_| SectionAdmissions::needs_rebuild());
        let next = apply_section_admission(&current, event);
        (next != current).then(|| serde_json::to_value(next).expect("section admissions serialize"))
    }

    fn view(&self, _state: &Value) -> Option<Value> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_llm::{SystemPromptMessageSource, create_system_message};
    use dsh_session::{CompactionSummaryData, SeqRange};
    use dsh_util::SessionSeq;
    use serde_json::json;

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

    fn system_message(text: &str, name: &str, reset: bool) -> SystemMessage {
        let mut message = create_system_message(text);
        message.source = MessageSource::SystemPrompt(SystemPromptMessageSource {
            complete: None,
            reset: reset.then_some(true),
            sections: Some(vec![json!({
                "name": name,
                "order": 1,
                "state": "active",
                "contentIndex": 0,
            })]),
        });
        message
    }

    fn summary(seq: u64) -> SessionEvent {
        event(
            seq,
            SessionEventData::CompactionSummary(Box::new(CompactionSummaryData {
                compaction_id: "c1".into(),
                source_command_id: None,
                summary: vec![ContentBlock::Text {
                    text: "summary".into(),
                }],
                shadowed_range: SeqRange {
                    start: SessionSeq(1),
                    end: SessionSeq(1),
                },
                shadowed_seqs: vec![SessionSeq(1)],
                shadowed_token_count: 1,
                provider: "test".into(),
                model: "test".into(),
                max_tokens: None,
                usage: None,
                raw_output: None,
                llm_stream_call: None,
            })),
        )
    }

    #[test]
    fn folds_active_retired_and_reset_sections() {
        let mut state = SectionAdmissions::empty();
        state = apply_section_admission(
            &state,
            &event(
                0,
                SessionEventData::SystemMessage {
                    turn: 1,
                    step: 1,
                    message: system_message("Policy.", "policy", false),
                },
            ),
        );
        assert_eq!(state.sections[0].text, "Policy.");
        assert!(!state.needs_rebuild);

        state = apply_section_admission(&state, &summary(1));
        assert!(state.needs_rebuild);
        assert_eq!(state.sections[0].text, "Policy.");

        state = apply_section_admission(
            &state,
            &event(
                2,
                SessionEventData::SystemMessage {
                    turn: 1,
                    step: 1,
                    message: system_message("Latest.", "policy", true),
                },
            ),
        );
        assert!(!state.needs_rebuild);
        assert_eq!(state.sections[0].text, "Latest.");
    }

    #[test]
    fn legacy_system_without_sections_requires_rebuild() {
        let state = apply_section_admission(
            &SectionAdmissions::empty(),
            &event(
                0,
                SessionEventData::SystemMessage {
                    turn: 1,
                    step: 1,
                    message: create_system_message("Legacy."),
                },
            ),
        );
        assert!(state.needs_rebuild);
        assert!(state.sections.is_empty());
    }

    #[test]
    fn retired_section_is_removed_from_committed_state() {
        let active = apply_section_admission(
            &SectionAdmissions::empty(),
            &event(
                0,
                SessionEventData::SystemMessage {
                    turn: 1,
                    step: 1,
                    message: system_message("Policy.", "policy", false),
                },
            ),
        );
        let mut message = create_system_message("Retired.");
        message.source = MessageSource::SystemPrompt(SystemPromptMessageSource {
            complete: None,
            reset: None,
            sections: Some(vec![json!({
                "name": "policy",
                "state": "retired",
                "noticeIndex": [0],
            })]),
        });
        let state = apply_section_admission(
            &active,
            &event(
                1,
                SessionEventData::SystemMessage {
                    turn: 1,
                    step: 1,
                    message,
                },
            ),
        );
        assert!(state.sections.is_empty());
        assert!(!state.needs_rebuild);
    }

    #[test]
    fn projection_is_host_only_and_versioned() {
        let projection = SectionAdmissionsProjection;
        assert_eq!(projection.key(), "systemSections");
        assert_eq!(projection.state_version(), 4);
        assert!(!projection.summary());
        let header = SessionHeader {
            version: dsh_session::SESSION_FORMAT_VERSION,
            id: dsh_util::SessionId::new("projection-test"),
            created_at: 0,
            cwd: None,
            parent_session: None,
            is_seeded: false,
            origin: None,
            delegation_depth: Some(0),
            agent_preset: None,
        };
        assert_eq!(
            projection.init(&header, 0),
            json!({ "sections": [], "complete": false, "needsRebuild": false })
        );
        assert_eq!(projection.view(&json!({})), None, "host-only projection");
    }
}
