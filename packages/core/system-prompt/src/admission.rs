//! Pure admission algorithm from captured prompt sections to durable system writes.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use dsh_llm::{
    ContentBlock, MessageSource, SystemMessage, SystemPromptMessageSource, create_system_message,
};
use dsh_session::SurfaceOp;
use dsh_util::SessionSeq;
use serde_json::{Value, json};

use crate::projection::{CommittedSection, SectionAdmissions};

/// One captured section: either live instructions or a retirement notice.
#[derive(Debug, Clone, PartialEq)]
pub enum RenderedSection {
    Active {
        name: String,
        order: f64,
        text: String,
        replacement: Option<String>,
        complete: bool,
    },
    Retired {
        name: String,
        order: f64,
        notice: String,
        complete: bool,
    },
}

impl RenderedSection {
    pub fn name(&self) -> &str {
        match self {
            Self::Active { name, .. } | Self::Retired { name, .. } => name,
        }
    }

    pub fn order(&self) -> f64 {
        match self {
            Self::Active { order, .. } | Self::Retired { order, .. } => *order,
        }
    }

    pub fn complete(&self) -> bool {
        match self {
            Self::Active { complete, .. } | Self::Retired { complete, .. } => *complete,
        }
    }
}

/// Operation that brings committed state to the captured contributions.
#[derive(Debug, Clone, PartialEq)]
pub enum SystemAdmission {
    Append { messages: Vec<SystemMessage> },
    Rebuild { message: SystemMessage },
}

/// One durable system write and its surface intent.
#[derive(Debug, Clone, PartialEq)]
pub struct SystemUpdate {
    pub message: SystemMessage,
    pub surface_op: SurfaceOp,
    pub source_event_seqs: Option<Vec<SessionSeq>>,
}

impl SystemUpdate {
    pub fn append(message: SystemMessage) -> Self {
        Self {
            message,
            surface_op: SurfaceOp::append(),
            source_event_seqs: None,
        }
    }

    pub fn replace(message: SystemMessage, seq: SessionSeq) -> Self {
        Self {
            message,
            surface_op: SurfaceOp::replace(seq, seq),
            source_event_seqs: Some(vec![seq]),
        }
    }

    pub fn append_empty() -> Self {
        Self::append(empty_system_message())
    }

    pub fn clear(seq: SessionSeq) -> Self {
        Self::replace(empty_system_message(), seq)
    }
}

#[derive(Debug, Default)]
struct MessageParts {
    content: Vec<ContentBlock>,
    sections: Vec<Value>,
}

/// JavaScript compares strings by UTF-16 code units; Rust's default `str` order is UTF-8 bytes.
pub fn compare_names(left: &str, right: &str) -> Ordering {
    left.encode_utf16().cmp(right.encode_utf16())
}

pub fn compare_sections(
    left_name: &str,
    left_order: f64,
    right_name: &str,
    right_order: f64,
) -> Ordering {
    left_order
        .partial_cmp(&right_order)
        .unwrap_or(Ordering::Equal)
        .then_with(|| compare_names(left_name, right_name))
}

/// Reject contributions that cannot be attributed to one named source.
pub fn assert_distinct_sections(sections: &[RenderedSection]) -> anyhow::Result<()> {
    let mut names = HashSet::new();
    for section in sections {
        if section.name().is_empty() {
            anyhow::bail!("assembled prompt section name must be nonempty");
        }
        if !names.insert(section.name()) {
            anyhow::bail!("duplicate assembled prompt section \"{}\"", section.name());
        }
    }
    Ok(())
}

fn append_text(target: &mut MessageParts, text: &str) -> usize {
    let index = target.content.len();
    target.content.push(ContentBlock::Text {
        text: text.trim().to_string(),
    });
    index
}

fn append_active(
    target: &mut MessageParts,
    name: &str,
    order: f64,
    text: &str,
    notice: Option<&str>,
) {
    let notice_index = notice
        .filter(|notice| !notice.is_empty())
        .map(|notice| vec![append_text(target, notice)]);
    let content_index = append_text(target, text);
    let mut section = json!({
        "name": name,
        "order": order,
        "state": "active",
        "contentIndex": content_index,
    });
    if let Some(notice_index) = notice_index {
        section["noticeIndex"] = json!(notice_index);
    }
    target.sections.push(section);
}

fn append_retirement(target: &mut MessageParts, section: &RenderedSection) {
    let RenderedSection::Retired { name, notice, .. } = section else {
        return;
    };
    let notice_index = append_text(target, notice);
    target.sections.push(json!({
        "name": name,
        "state": "retired",
        "noticeIndex": [notice_index],
    }));
}

fn supersession(complete: bool, has_instructions: bool) -> String {
    if !has_instructions {
        "From this point onward, none of the earlier system-prompt sections apply.".to_string()
    } else if complete {
        "From this point onward, the following complete system prompt replaces all earlier system-prompt sections.".to_string()
    } else {
        "From this point onward, the following system-prompt sections replace all earlier system-prompt sections.".to_string()
    }
}

fn system_message(parts: MessageParts, reset: bool, complete: bool) -> SystemMessage {
    let mut message = create_system_message("");
    message.content = parts.content;
    message.source = MessageSource::SystemPrompt(SystemPromptMessageSource {
        complete: complete.then_some(true),
        reset: reset.then_some(true),
        sections: Some(parts.sections),
    });
    message
}

fn empty_system_message() -> SystemMessage {
    system_message(MessageParts::default(), false, false)
}

/// Compare captured source values with the committed state.
pub fn assemble_system_admission(
    state: &SectionAdmissions,
    sections: &[RenderedSection],
) -> SystemAdmission {
    let previous: HashMap<&str, &CommittedSection> = state
        .sections
        .iter()
        .map(|section| (section.name.as_str(), section))
        .collect();
    let eligible: Vec<&RenderedSection> = sections
        .iter()
        .filter(|section| {
            !matches!(section, RenderedSection::Retired { .. })
                || previous.contains_key(section.name())
        })
        .collect();
    let complete = sections.iter().any(RenderedSection::complete);

    if state.needs_rebuild {
        return SystemAdmission::Rebuild {
            message: rebuild_system_prompt(&previous, &eligible, complete),
        };
    }

    if complete != state.complete {
        return SystemAdmission::Append {
            messages: vec![replace_system_prompt(state, sections, &eligible)],
        };
    }

    let mut updates = Vec::new();
    for section in &eligible {
        match section {
            RenderedSection::Retired { .. } => updates.push(*section),
            RenderedSection::Active {
                name, order, text, ..
            } => match previous.get(name.as_str()) {
                None if complete || !text.is_empty() => updates.push(*section),
                None => {}
                Some(committed) if committed.text != *text || committed.order != *order => {
                    updates.push(*section)
                }
                Some(_) => {}
            },
        }
    }

    if updates.is_empty() {
        return SystemAdmission::Append {
            messages: Vec::new(),
        };
    }

    if complete {
        return SystemAdmission::Append {
            messages: vec![replace_system_prompt(state, sections, &updates)],
        };
    }

    let mut result = MessageParts::default();
    for section in updates {
        match section {
            RenderedSection::Retired { .. } => append_retirement(&mut result, section),
            RenderedSection::Active {
                name,
                text,
                replacement,
                ..
            } => {
                let committed = previous.get(name.as_str());
                if committed.is_none() || committed.is_some_and(|item| item.text == *text) {
                    // New sections and order-only updates need no replacement notice.
                    append_active(&mut result, name, section.order(), text, None);
                    continue;
                }

                let notice = replacement.clone().unwrap_or_else(|| {
                    if text.is_empty() {
                        format!("The earlier instructions from {name} no longer apply.")
                    } else {
                        format!("The following replaces the earlier instructions from {name}.")
                    }
                });
                append_active(
                    &mut result,
                    name,
                    section.order(),
                    text,
                    Some(notice.as_str()),
                );
            }
        }
    }

    SystemAdmission::Append {
        messages: vec![system_message(result, false, false)],
    }
}

fn replace_system_prompt(
    state: &SectionAdmissions,
    presentation: &[RenderedSection],
    contributions: &[&RenderedSection],
) -> SystemMessage {
    let mut result = MessageParts::default();
    let complete = presentation.iter().any(RenderedSection::complete);
    if !state.sections.is_empty() {
        let has_instructions = presentation.iter().any(
            |section| matches!(section, RenderedSection::Active { text, .. } if !text.is_empty()),
        );
        append_text(&mut result, &supersession(complete, has_instructions));
    }

    for section in contributions {
        match section {
            RenderedSection::Retired { .. } => append_retirement(&mut result, section),
            RenderedSection::Active { text, .. } => {
                if complete || !text.is_empty() {
                    append_active(&mut result, section.name(), section.order(), text, None);
                }
            }
        }
    }

    system_message(result, true, complete)
}

fn rebuild_system_prompt(
    previous: &HashMap<&str, &CommittedSection>,
    eligible: &[&RenderedSection],
    complete: bool,
) -> SystemMessage {
    let mut result = MessageParts::default();
    for section in eligible {
        let RenderedSection::Active { name, text, .. } = section else {
            continue;
        };
        if complete || !text.is_empty() || previous.contains_key(name.as_str()) {
            append_active(&mut result, name, section.order(), text, None);
        }
    }
    system_message(result, true, complete)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::projection::CommittedSection;
    use serde_json::json;

    fn active(name: &str, order: f64, text: &str) -> RenderedSection {
        RenderedSection::Active {
            name: name.into(),
            order,
            text: text.into(),
            replacement: None,
            complete: false,
        }
    }

    fn retired(name: &str, order: f64, notice: &str) -> RenderedSection {
        RenderedSection::Retired {
            name: name.into(),
            order,
            notice: notice.into(),
            complete: false,
        }
    }

    fn state(
        sections: Vec<CommittedSection>,
        complete: bool,
        needs_rebuild: bool,
    ) -> SectionAdmissions {
        SectionAdmissions {
            sections,
            complete,
            needs_rebuild,
        }
    }

    fn text(message: &SystemMessage) -> Vec<&str> {
        message
            .content
            .iter()
            .filter_map(|block| match block {
                ContentBlock::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn appends_new_and_changed_sections_with_notices() {
        let current = state(
            vec![CommittedSection {
                name: "policy".into(),
                order: 1.0,
                text: "Before.".into(),
            }],
            false,
            false,
        );
        let admission = assemble_system_admission(
            &current,
            &[
                active("policy", 1.0, "After."),
                active("extra", 2.0, "Extra."),
            ],
        );
        let SystemAdmission::Append { messages } = admission else {
            panic!("expected append");
        };
        assert_eq!(
            text(&messages[0]),
            vec![
                "The following replaces the earlier instructions from policy.",
                "After.",
                "Extra.",
            ]
        );
        assert_eq!(
            messages[0].source,
            MessageSource::SystemPrompt(SystemPromptMessageSource {
                complete: None,
                reset: None,
                sections: Some(vec![
                    json!({"name":"policy","order":1.0,"state":"active","contentIndex":1,"noticeIndex":[0]}),
                    json!({"name":"extra","order":2.0,"state":"active","contentIndex":2}),
                ]),
            })
        );
    }

    #[test]
    fn order_only_update_has_no_replacement_notice() {
        let current = state(
            vec![CommittedSection {
                name: "policy".into(),
                order: 1.0,
                text: "Same.".into(),
            }],
            false,
            false,
        );
        let SystemAdmission::Append { messages } =
            assemble_system_admission(&current, &[active("policy", 2.0, "Same.")])
        else {
            panic!("expected append");
        };
        assert_eq!(text(&messages[0]), vec!["Same."]);
    }

    #[test]
    fn retirement_is_emitted_once_and_uncommitted_retirement_is_ignored() {
        let current = state(
            vec![CommittedSection {
                name: "policy".into(),
                order: 1.0,
                text: "Before.".into(),
            }],
            false,
            false,
        );
        let SystemAdmission::Append { messages } = assemble_system_admission(
            &current,
            &[
                retired("policy", 1.0, "Policy retired."),
                retired("never", 2.0, "Never committed."),
            ],
        ) else {
            panic!("expected append");
        };
        assert_eq!(text(&messages[0]), vec!["Policy retired."]);
        assert_eq!(
            serde_json::to_value(&messages[0].source).unwrap(),
            json!({
                "kind":"system-prompt",
                "sections":[{"name":"policy","state":"retired","noticeIndex":[0]}]
            })
        );
    }

    #[test]
    fn rebuild_drops_retired_sources_and_prior_notices() {
        let current = state(
            vec![CommittedSection {
                name: "old".into(),
                order: 0.0,
                text: "Old.".into(),
            }],
            false,
            true,
        );
        let SystemAdmission::Rebuild { message } = assemble_system_admission(
            &current,
            &[
                retired("old", 0.0, "Old retired."),
                active("stable", 1.0, "Stable."),
                active("empty", 2.0, ""),
            ],
        ) else {
            panic!("expected rebuild");
        };
        assert_eq!(text(&message), vec!["Stable."]);
        let MessageSource::SystemPrompt(source) = &message.source else {
            panic!("expected system prompt source");
        };
        assert_eq!(source.reset, Some(true));
        assert_eq!(
            source.sections,
            Some(vec![
                json!({"name":"stable","order":1.0,"state":"active","contentIndex":0}),
            ])
        );
    }

    #[test]
    fn complete_transition_replaces_the_whole_prompt() {
        let current = state(
            vec![CommittedSection {
                name: "ordinary".into(),
                order: 1.0,
                text: "Ordinary.".into(),
            }],
            false,
            false,
        );
        let complete = RenderedSection::Active {
            name: "exclusive".into(),
            order: 2.0,
            text: "Exclusive.".into(),
            replacement: None,
            complete: true,
        };
        let SystemAdmission::Append { messages } = assemble_system_admission(&current, &[complete])
        else {
            panic!("expected append");
        };
        assert_eq!(
            text(&messages[0]),
            vec![
                "From this point onward, the following complete system prompt replaces all earlier system-prompt sections.",
                "Exclusive.",
            ]
        );
    }

    #[test]
    fn duplicate_and_empty_section_names_are_rejected() {
        assert!(assert_distinct_sections(&[active("", 0.0, "x")]).is_err());
        assert!(assert_distinct_sections(&[active("x", 0.0, "a"), active("x", 1.0, "b")]).is_err());
    }
}
