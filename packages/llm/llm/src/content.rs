//! Provider-neutral request projection for tool declaration updates.

use std::collections::{HashMap, HashSet};

use dsh_util::MessageId;

use crate::{ContentBlock, Message, RequestMessage, ToolSchema, ToolUpdate};

/// Request messages and tools after one route's tool-update projection.
#[derive(Debug, Clone, PartialEq)]
pub struct ProjectedToolUpdates {
    pub messages: Vec<RequestMessage>,
    pub tools: Option<Vec<ToolSchema>>,
}

fn without_developer_messages(messages: &[RequestMessage]) -> Vec<RequestMessage> {
    messages
        .iter()
        .filter(|message| !matches!(message, RequestMessage::Durable(Message::Developer(_))))
        .cloned()
        .collect()
}

fn immediate_tools(tools: Option<&[ToolSchema]>) -> Option<Vec<ToolSchema>> {
    tools.map(|tools| {
        tools
            .iter()
            .cloned()
            .map(|mut tool| {
                tool.defer_loading = None;
                tool
            })
            .collect()
    })
}

fn tool_position(tools: &[ToolSchema], name: &str) -> Option<usize> {
    tools.iter().position(|tool| tool.name == name)
}

fn upsert_tool(tools: &mut Vec<ToolSchema>, tool: ToolSchema) {
    if let Some(index) = tool_position(tools, &tool.name) {
        tools[index] = tool;
    } else {
        tools.push(tool);
    }
}

fn tool_declarations(history: &crate::ToolHistory) -> Vec<ToolSchema> {
    let mut declarations = history.tools.clone();
    for update in &history.updates {
        for tool in &update.additions {
            if tool_position(&declarations, &tool.name).is_none() {
                let mut deferred = tool.clone();
                deferred.defer_loading = Some(true);
                declarations.push(deferred);
            }
        }
    }
    declarations
}

fn rebase_addition_only_history(
    history: &crate::ToolHistory,
    messages: &HashMap<MessageId, &[ContentBlock]>,
) -> crate::ToolHistory {
    let mut available = history.tools.clone();
    let mut baseline = history.tools.clone();
    let mut retained_from = 0;

    for (index, update) in history.updates.iter().enumerate() {
        let additions: Vec<ToolSchema> = update.additions.clone();
        let mut reset = available.is_empty() && !additions.is_empty();
        if let Some(blocks) = messages.get(&update.message_id) {
            for block in *blocks {
                match block {
                    ContentBlock::ToolAddition { tool_name } => {
                        if let Some(tool) = additions.iter().find(|tool| tool.name == *tool_name) {
                            let mut immediate = tool.clone();
                            immediate.defer_loading = None;
                            upsert_tool(&mut available, immediate);
                        }
                    }
                    ContentBlock::ToolRemoval { tool_name } => {
                        reset = true;
                        available.retain(|tool| tool.name != *tool_name);
                    }
                    _ => {}
                }
            }
        }
        if reset {
            baseline = available.clone();
            retained_from = index + 1;
        }
    }

    if retained_from == 0 {
        history.clone()
    } else {
        crate::ToolHistory {
            tools: baseline,
            updates: history.updates[retained_from..].to_vec(),
        }
    }
}

/// Project tool declarations and developer updates for one model route.
///
/// Unsupported routes receive the current complete declarations and no developer
/// messages. Addition-only routes rebuild their declaration baseline on removals
/// or additions to an empty set. In-history routes retain effective additions and
/// removals in conversation order.
pub fn project_tool_updates(
    messages: &[RequestMessage],
    tools: Option<&[ToolSchema]>,
    tool_update: Option<ToolUpdate>,
    history: Option<&crate::ToolHistory>,
) -> ProjectedToolUpdates {
    let Some(tool_update) = tool_update else {
        return ProjectedToolUpdates {
            messages: without_developer_messages(messages),
            tools: immediate_tools(tools),
        };
    };

    let Some(history) = history else {
        return ProjectedToolUpdates {
            messages: without_developer_messages(messages),
            tools: tools.map(<[ToolSchema]>::to_vec),
        };
    };

    let updates: HashMap<MessageId, &[ContentBlock]> = messages
        .iter()
        .filter_map(|message| match message {
            RequestMessage::Durable(Message::Developer(message)) => {
                Some((message.id.clone(), message.content.as_slice()))
            }
            _ => None,
        })
        .collect();
    if history
        .updates
        .iter()
        .any(|update| !updates.contains_key(&update.message_id))
    {
        return ProjectedToolUpdates {
            messages: without_developer_messages(messages),
            tools: tools.map(<[ToolSchema]>::to_vec),
        };
    }

    let projected_history = if tool_update == ToolUpdate::AdditionOnly {
        rebase_addition_only_history(history, &updates)
    } else {
        history.clone()
    };
    let declarations = tool_declarations(&projected_history);
    let update_ids: HashSet<MessageId> = history
        .updates
        .iter()
        .map(|update| update.message_id.clone())
        .collect();
    let retained_update_ids: HashSet<MessageId> = projected_history
        .updates
        .iter()
        .map(|update| update.message_id.clone())
        .collect();
    let mut offered: HashSet<String> = projected_history
        .tools
        .iter()
        .filter(|tool| tool.defer_loading != Some(true))
        .map(|tool| tool.name.clone())
        .collect();

    let mut projected_messages = Vec::with_capacity(messages.len());
    for message in messages {
        let RequestMessage::Durable(Message::Developer(message)) = message else {
            projected_messages.push(message.clone());
            continue;
        };
        if !update_ids.contains(&message.id) {
            continue;
        }
        let content: Vec<ContentBlock> = message
            .content
            .iter()
            .filter(|block| match block {
                ContentBlock::ToolAddition { tool_name } => {
                    retained_update_ids.contains(&message.id)
                        && tool_position(&declarations, tool_name).is_some()
                        && offered.insert(tool_name.clone())
                }
                ContentBlock::ToolRemoval { tool_name } => {
                    tool_update == ToolUpdate::InHistory && offered.remove(tool_name)
                }
                _ => true,
            })
            .cloned()
            .collect();
        if content.is_empty() {
            continue;
        }
        let mut projected = message.clone();
        projected.content = content;
        projected_messages.push(RequestMessage::Durable(Message::Developer(projected)));
    }

    ProjectedToolUpdates {
        messages: projected_messages,
        tools: Some(declarations),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MessageSource, RequestUserInput, ToolHistoryUpdate, create_developer_message};
    use dsh_util::MessageId;
    use serde_json::json;

    fn tool(name: &str, deferred: bool) -> ToolSchema {
        ToolSchema {
            output: None,
            name: name.into(),
            description: name.into(),
            parameters: json!({}),
            defer_loading: deferred.then_some(true),
        }
    }

    fn user() -> RequestMessage {
        RequestMessage::Input(RequestUserInput {
            role: "user".into(),
            content: vec![ContentBlock::Text {
                text: "hello".into(),
            }],
        })
    }

    fn developer(id: &str, content: Vec<ContentBlock>) -> RequestMessage {
        let mut message = create_developer_message(
            content,
            MessageSource::Other(json!({ "kind": "tool-registry" })),
        );
        message.id = MessageId::new(id);
        RequestMessage::Durable(Message::Developer(message))
    }

    #[test]
    fn unsupported_route_drops_developer_and_defers_nothing() {
        let messages = vec![
            user(),
            developer(
                "d",
                vec![ContentBlock::ToolAddition {
                    tool_name: "search".into(),
                }],
            ),
        ];
        let projected = project_tool_updates(&messages, Some(&[tool("search", true)]), None, None);
        assert_eq!(projected.messages.len(), 1);
        assert_eq!(projected.tools.unwrap()[0].defer_loading, None);
    }

    #[test]
    fn addition_only_rebuilds_on_removal_and_drops_removal_block() {
        let messages = vec![
            user(),
            developer(
                "add",
                vec![ContentBlock::ToolAddition {
                    tool_name: "search".into(),
                }],
            ),
            developer(
                "remove",
                vec![ContentBlock::ToolRemoval {
                    tool_name: "search".into(),
                }],
            ),
        ];
        let history = crate::ToolHistory {
            tools: vec![tool("search", true)],
            updates: vec![
                ToolHistoryUpdate {
                    message_id: MessageId::new("add"),
                    additions: vec![tool("search", false)],
                },
                ToolHistoryUpdate {
                    message_id: MessageId::new("remove"),
                    additions: vec![],
                },
            ],
        };
        let projected = project_tool_updates(
            &messages,
            Some(&history.tools),
            Some(ToolUpdate::AdditionOnly),
            Some(&history),
        );
        assert_eq!(projected.messages.len(), 1);
        assert!(projected.tools.unwrap().is_empty());
    }

    #[test]
    fn in_history_retains_effective_changes_and_deferred_definitions() {
        let messages = vec![
            user(),
            developer(
                "add",
                vec![ContentBlock::ToolAddition {
                    tool_name: "search".into(),
                }],
            ),
        ];
        let history = crate::ToolHistory {
            tools: vec![tool("search", true)],
            updates: vec![ToolHistoryUpdate {
                message_id: MessageId::new("add"),
                additions: vec![tool("search", false)],
            }],
        };
        let projected = project_tool_updates(
            &messages,
            Some(&history.tools),
            Some(ToolUpdate::InHistory),
            Some(&history),
        );
        assert_eq!(projected.messages.len(), 2);
        assert_eq!(projected.tools.unwrap()[0].defer_loading, Some(true));
    }

    #[test]
    fn addition_only_rebuilds_when_adding_to_an_empty_baseline() {
        let messages = vec![
            user(),
            developer(
                "add",
                vec![ContentBlock::ToolAddition {
                    tool_name: "search".into(),
                }],
            ),
        ];
        let history = crate::ToolHistory {
            tools: vec![],
            updates: vec![ToolHistoryUpdate {
                message_id: MessageId::new("add"),
                additions: vec![tool("search", false)],
            }],
        };
        let projected = project_tool_updates(
            &messages,
            Some(&history.tools),
            Some(ToolUpdate::AdditionOnly),
            Some(&history),
        );
        assert_eq!(projected.messages.len(), 1);
        let tools = projected.tools.unwrap();
        assert_eq!(tools[0].name, "search");
        assert_eq!(tools[0].defer_loading, None);
    }

    #[test]
    fn duplicate_additions_are_sent_once() {
        let messages = vec![
            user(),
            developer(
                "first",
                vec![ContentBlock::ToolAddition {
                    tool_name: "search".into(),
                }],
            ),
            developer(
                "second",
                vec![ContentBlock::ToolAddition {
                    tool_name: "search".into(),
                }],
            ),
        ];
        let history = crate::ToolHistory {
            tools: vec![tool("search", true)],
            updates: vec![
                ToolHistoryUpdate {
                    message_id: MessageId::new("first"),
                    additions: vec![tool("search", false)],
                },
                ToolHistoryUpdate {
                    message_id: MessageId::new("second"),
                    additions: vec![tool("search", false)],
                },
            ],
        };
        let projected = project_tool_updates(
            &messages,
            Some(&history.tools),
            Some(ToolUpdate::InHistory),
            Some(&history),
        );
        assert_eq!(projected.messages.len(), 2);
        assert!(
            matches!(&projected.messages[1], RequestMessage::Durable(Message::Developer(message)) if message.id == MessageId::new("first"))
        );
    }

    #[test]
    fn missing_history_falls_back_without_developer_messages() {
        let messages = vec![developer(
            "d",
            vec![ContentBlock::ToolAddition {
                tool_name: "search".into(),
            }],
        )];
        let projected = project_tool_updates(
            &messages,
            Some(&[tool("search", true)]),
            Some(ToolUpdate::InHistory),
            None,
        );
        assert!(projected.messages.is_empty());
        assert_eq!(projected.tools.unwrap()[0].defer_loading, Some(true));
    }
}
