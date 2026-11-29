//! Upstream-compatible human-readable session-query result rendering.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use dsh_session::SessionEvent;
use dsh_util::SessionId;

use crate::extract::extract_session_event_text;
use crate::service::SessionEventWindow;
use crate::types::{
    SessionEventSearchHit, SessionEventSurface, SessionEventTrace, SessionLineageNode,
    SessionLineageTrace, SessionRecord, SessionSearchHit,
};

pub type SessionTitles = HashMap<SessionId, String>;
pub type AuthorizedSessions = HashSet<SessionId>;

fn format_time(value: i64) -> String {
    DateTime::<Utc>::from_timestamp_millis(value)
        .map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
        .unwrap_or_else(|| value.to_string())
}

fn surface_text(surface: SessionEventSurface) -> &'static str {
    match surface {
        SessionEventSurface::Current => "current",
        SessionEventSurface::Shadowed => "shadowed",
        SessionEventSurface::LogOnly => "log-only",
    }
}

fn title_text(id: &SessionId, titles: &SessionTitles) -> String {
    titles.get(id).cloned().unwrap_or_else(|| "untitled".into())
}

fn availability(record: &SessionRecord) -> String {
    let mut values = Vec::new();
    if record.live {
        values.push("live");
    }
    if record.persisted {
        values.push("persisted");
    }
    if values.is_empty() {
        "unavailable".into()
    } else {
        values.join(", ")
    }
}

fn parent_label(parent: Option<&SessionId>, authorized: &AuthorizedSessions) -> String {
    match parent {
        Some(id) if authorized.contains(id) => id.as_str().to_string(),
        Some(_) => "[outside workspace]".into(),
        None => "root".into(),
    }
}

fn seq_list(values: &[u64]) -> String {
    if values.is_empty() {
        "none".into()
    } else {
        values
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ")
    }
}

pub fn format_session_search(
    hits: &[SessionSearchHit],
    capped: bool,
    titles: &SessionTitles,
    authorized: &AuthorizedSessions,
) -> String {
    if hits.is_empty() {
        return "No prior session matches found.".into();
    }
    let mut lines = vec![format!("Session search results ({}):", hits.len())];
    for (index, hit) in hits.iter().enumerate() {
        lines.push(String::new());
        lines.push(format!(
            "{}. Session {} — {}",
            index + 1,
            hit.session.header.id.as_str(),
            title_text(&hit.session.header.id, titles)
        ));
        lines.push(format!(
            "   Created: {}",
            format_time(hit.session.header.created_at as i64)
        ));
        lines.push(format!(
            "   Parent: {}",
            parent_label(hit.session.header.parent_session.as_ref(), authorized)
        ));
        lines.push(format!("   Availability: {}", availability(&hit.session)));
        lines.push(format!(
            "   Best match: seq {} | {} | {} | {}",
            hit.best_event.seq,
            hit.best_event.event_type,
            surface_text(hit.best_event.surface),
            format_time(hit.best_event.time)
        ));
        lines.push(format!("   Snippet: {}", hit.snippet));
    }
    if capped {
        lines.push(String::new());
        lines.push(
            "Result cap reached. Narrow the query or add filters to find additional matches."
                .into(),
        );
    }
    lines.join("\n")
}

pub fn format_event_search(
    session_id: &SessionId,
    hits: &[SessionEventSearchHit],
    capped: bool,
    titles: &SessionTitles,
) -> String {
    let mut lines = vec![format!(
        "Session {} — {}",
        session_id.as_str(),
        title_text(session_id, titles)
    )];
    if hits.is_empty() {
        lines.push(String::new());
        lines.push("No prior event matches found.".into());
        return lines.join("\n");
    }
    lines.push(String::new());
    lines.push(format!("Event search results ({}):", hits.len()));
    for (index, hit) in hits.iter().enumerate() {
        lines.push(format!(
            "{}. seq {} | {} | {} | {}",
            index + 1,
            hit.event.seq,
            hit.event.event_type,
            surface_text(hit.event.surface),
            format_time(hit.event.time)
        ));
        lines.push(format!("   Snippet: {}", hit.snippet));
    }
    if capped {
        lines.push(String::new());
        lines.push(
            "Result cap reached. Narrow the query or add filters to find additional matches."
                .into(),
        );
    }
    lines.join("\n")
}

fn render_descendants(
    lines: &mut Vec<String>,
    nodes: &[SessionLineageNode],
    depth: usize,
    titles: &SessionTitles,
    authorized: &AuthorizedSessions,
) {
    for node in nodes {
        let indent = "  ".repeat(depth);
        if !authorized.contains(&node.session.header.id) {
            lines.push(format!("{indent}- [outside workspace subtree]"));
            continue;
        }
        lines.push(format!(
            "{indent}- {} — {} | {} | {}",
            node.session.header.id.as_str(),
            title_text(&node.session.header.id, titles),
            format_time(node.session.header.created_at as i64),
            availability(&node.session)
        ));
        render_descendants(lines, &node.descendants, depth + 1, titles, authorized);
    }
}

pub fn format_session_trace(
    trace: &SessionLineageTrace,
    titles: &SessionTitles,
    authorized: &AuthorizedSessions,
) -> String {
    let boundary = trace
        .target
        .header
        .parent_session
        .as_ref()
        .is_some_and(|id| !authorized.contains(id))
        || trace.ancestors.iter().any(|record| {
            record
                .header
                .parent_session
                .as_ref()
                .is_some_and(|id| !authorized.contains(id))
        });
    let mut lines = vec![
        format!(
            "Session {} — {}",
            trace.target.header.id.as_str(),
            title_text(&trace.target.header.id, titles)
        ),
        format!(
            "Created: {}",
            format_time(trace.target.header.created_at as i64)
        ),
        format!("Availability: {}", availability(&trace.target)),
        String::new(),
        "Ancestors (nearest first):".into(),
    ];
    if trace.ancestors.is_empty() && !boundary {
        lines.push("- none (target is a root session)".into());
    }
    for record in &trace.ancestors {
        lines.push(format!(
            "- {} — {} | {} | {}",
            record.header.id.as_str(),
            title_text(&record.header.id, titles),
            format_time(record.header.created_at as i64),
            availability(record)
        ));
    }
    if boundary {
        lines.push("- [outside workspace boundary]".into());
    }
    lines.push(String::new());
    lines.push("Descendants:".into());
    if trace.descendants.is_empty() {
        lines.push("- none".into());
    } else {
        render_descendants(&mut lines, &trace.descendants, 0, titles, authorized);
    }
    lines.join("\n")
}

pub fn format_event_trace(
    session_id: &SessionId,
    trace: &SessionEventTrace,
    titles: &SessionTitles,
) -> String {
    [
        format!(
            "Session {} — {}",
            session_id.as_str(),
            title_text(session_id, titles)
        ),
        format!(
            "Target: seq {} | {} | {} | {}",
            trace.target.seq,
            trace.target.event_type,
            surface_text(trace.target.surface),
            format_time(trace.target.time)
        ),
        format!(
            "Replaced by: {}",
            trace
                .replaced_by
                .map(|value| value.to_string())
                .unwrap_or_else(|| "none".into())
        ),
        format!("Replacement chain: {}", seq_list(&trace.replacement_chain)),
        format!(
            "Events replaced by target: {}",
            seq_list(&trace.replaced_event_seqs)
        ),
        format!(
            "Events cited directly as sources: {}",
            seq_list(&trace.source_event_seqs)
        ),
        format!(
            "Direct derived events: {}",
            seq_list(&trace.derived_event_seqs)
        ),
    ]
    .join("\n")
}

fn format_neighbor(event: &SessionEvent) -> String {
    let text = extract_session_event_text(event);
    let mut line = format!(
        "- seq {} | {} | {}",
        event.seq.as_u64(),
        event.event_type(),
        format_time(event.time as i64)
    );
    if !text.is_empty() {
        line.push_str("\n  ");
        line.push_str(&text.replace('\n', "\n  "));
    } else {
        line.push_str(" | (no semantic text)");
    }
    line
}

pub fn format_event_read(
    session_id: &SessionId,
    window: &SessionEventWindow,
    titles: &SessionTitles,
) -> String {
    let before = window
        .events
        .iter()
        .filter(|event| event.seq.as_u64() < window.target.seq)
        .collect::<Vec<_>>();
    let after = window
        .events
        .iter()
        .filter(|event| event.seq.as_u64() > window.target.seq)
        .collect::<Vec<_>>();
    let mut lines = vec![
        format!(
            "Session {} — {}",
            session_id.as_str(),
            title_text(session_id, titles)
        ),
        format!("Target event seq {}:", window.target.seq),
        "\u{60}\u{60}\u{60}json".into(),
        serde_json::to_string_pretty(&window.target).unwrap_or_default(),
        "\u{60}\u{60}\u{60}".into(),
    ];
    if !before.is_empty() {
        lines.push(String::new());
        lines.push("Before:".into());
        lines.extend(before.into_iter().map(format_neighbor));
    }
    if !after.is_empty() {
        lines.push(String::new());
        lines.push("After:".into());
        lines.extend(after.into_iter().map(format_neighbor));
    }
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_search_uses_titles_and_workspace_parent_labels() {
        let id = SessionId::new("s1");
        let outside = SessionId::new("outside");
        let record = SessionRecord {
            header: dsh_session::SessionHeader {
                version: 4,
                id: id.clone(),
                created_at: 0,
                cwd: None,
                parent_session: Some(outside),
                is_seeded: false,
                origin: None,
                delegation_depth: None,
                agent_preset: None,
            },
            live: true,
            persisted: false,
            format_status: None,
        };
        let hit = SessionSearchHit {
            session: record,
            best_event: crate::types::SessionEventRecord {
                session_id: id.clone(),
                seq: 1,
                event_type: "user/message".into(),
                time: 0,
                surface: SessionEventSurface::Current,
            },
            snippet: "needle".into(),
            match_count: 1,
            score: 1,
        };
        let mut titles = SessionTitles::new();
        titles.insert(id.clone(), "Alpha".into());
        let authorized = HashSet::from([id]);
        assert_eq!(
            format_session_search(&[hit], false, &titles, &authorized),
            "Session search results (1):\n\n1. Session s1 — Alpha\n   Created: 1970-01-01T00:00:00.000Z\n   Parent: [outside workspace]\n   Availability: live\n   Best match: seq 1 | user/message | current | 1970-01-01T00:00:00.000Z\n   Snippet: needle"
        );
    }

    #[test]
    fn formats_empty_search_and_event_trace_exactly() {
        let titles = SessionTitles::new();
        assert_eq!(
            format_session_search(&[], false, &titles, &AuthorizedSessions::new()),
            "No prior session matches found."
        );
        let trace = SessionEventTrace {
            target: crate::types::SessionEventRecord {
                session_id: SessionId::new("s1"),
                seq: 4,
                event_type: "user/message".into(),
                time: 0,
                surface: crate::types::SessionEventSurface::Current,
            },
            replaced_by: None,
            replacement_chain: vec![],
            replaced_event_seqs: vec![1, 2],
            source_event_seqs: vec![],
            derived_event_seqs: vec![5],
        };
        assert_eq!(
            format_event_trace(&SessionId::new("s1"), &trace, &titles),
            "Session s1 — untitled\nTarget: seq 4 | user/message | current | 1970-01-01T00:00:00.000Z\nReplaced by: none\nReplacement chain: none\nEvents replaced by target: 1, 2\nEvents cited directly as sources: none\nDirect derived events: 5"
        );
    }
}
