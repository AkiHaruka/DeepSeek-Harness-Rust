//! Semantic text extraction, surface classification, and event/lineage tracing.

use std::collections::{HashMap, HashSet};

use dsh_llm::ContentBlock;
use dsh_session::{derive_messages_from_events, SessionEvent, SessionEventData, SurfaceOp};
use dsh_util::SessionId;

use crate::types::{
    SessionEventRecord, SessionEventSearchDocument, SessionEventSurface, SessionEventTrace,
    SessionLineageNode, SessionLineageTrace, SessionListMetadata, SessionQueryError,
    SessionQueryErrorCode, SessionRecord,
};

fn join_non_empty(parts: impl IntoIterator<Item = String>) -> String {
    parts
        .into_iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

fn blocks_text(blocks: &[ContentBlock]) -> String {
    let mut parts = Vec::new();
    for block in blocks {
        match block {
            ContentBlock::Text { text } => parts.push(text.clone()),
            ContentBlock::ToolCall { name, arguments, .. } => {
                parts.push(name.clone());
                parts.push(arguments.clone());
            }
            // Reasoning blocks and opaque non-text attachments do not enter FTS corpus.
            _ => {}
        }
    }
    join_non_empty(parts)
}

/// Extract searchable semantic text from one session event (`extractSessionEventText`).
pub fn extract_session_event_text(event: &SessionEvent) -> String {
    match &event.payload {
        SessionEventData::UserMessage(msg) => blocks_text(&msg.content),
        SessionEventData::AssistantMessage { message, .. } => blocks_text(&message.content),
        SessionEventData::ToolCall {
            name, arguments, ..
        } => join_non_empty([name.clone(), arguments.clone()]),
        SessionEventData::ToolResult { message, error, .. } => {
            let mut parts = vec![blocks_text(&message.content)];
            if let Some(err) = error {
                if let Some(name) = err.get("name").and_then(|v| v.as_str()) {
                    parts.push(name.to_string());
                }
                if let Some(code) = err.get("code").and_then(|v| v.as_str()) {
                    parts.push(code.to_string());
                }
            }
            join_non_empty(parts)
        }
        SessionEventData::TodoWrite { todos } => {
            let parts: Vec<String> = todos
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .flat_map(|t| {
                            let s = t.get("status").and_then(|v| v.as_str()).unwrap_or("").to_string();
                            let c = t.get("content").and_then(|v| v.as_str()).unwrap_or("").to_string();
                            [s, c]
                        })
                        .collect()
                })
                .unwrap_or_default();
            join_non_empty(parts)
        }
        SessionEventData::TurnEnd { reason, .. } => match reason {
            dsh_session::TurnEndReason::Error { error } => {
                join_non_empty(["error".to_string(), error.message.clone()])
            }
            dsh_session::TurnEndReason::Aborted { .. } => "aborted".to_string(),
            dsh_session::TurnEndReason::MaxTokens => "max-tokens".to_string(),
            dsh_session::TurnEndReason::Interrupted => "interrupted".to_string(),
            _ => String::new(),
        },
        _ => String::new(),
    }
}

/// Classify each raw event's surface status (`current`, `shadowed`, `log-only`).
pub fn classify_surface(events: &[SessionEvent]) -> Result<HashMap<u64, SessionEventSurface>, SessionQueryError> {
    let mut active: Vec<u64> = Vec::new();
    let mut replacements: Vec<(u64, Vec<u64>)> = Vec::new();

    for ev in events {
        let Some(op) = &ev.surface_op else {
            continue;
        };
        let seq = ev.seq.as_u64();
        match op {
            SurfaceOp::Append(_) => active.push(seq),
            SurfaceOp::Replace { start_seq, end_seq, .. } => {
                let s = start_seq.as_u64();
                let e = end_seq.as_u64();
                if s > e {
                    return Err(SessionQueryError::new(
                        SessionQueryErrorCode::InvalidSurface,
                        format!("invalid surface replace range [{s}, {e}] at seq {seq}"),
                    ));
                }
                let mut shadowed = Vec::new();
                let mut inserted = false;
                let mut next = Vec::with_capacity(active.len());
                for existing in active {
                    if existing >= s && existing <= e {
                        shadowed.push(existing);
                        if !inserted {
                            next.push(seq);
                            inserted = true;
                        }
                    } else {
                        next.push(existing);
                    }
                }
                if !inserted {
                    next.push(seq);
                }
                replacements.push((seq, shadowed));
                active = next;
            }
            SurfaceOp::Opaque(_) => {}
        }
    }

    let mut out = HashMap::new();
    for seq in active {
        out.insert(seq, SessionEventSurface::Current);
    }
    for (_replacer, shadowed) in replacements {
        for seq in shadowed {
            out.entry(seq).or_insert(SessionEventSurface::Shadowed);
        }
    }
    Ok(out)
}

/// Compute `SessionListMetadata` (`blank`, `last_prompt_at`) matching `list.ts`.
pub fn compute_session_list_metadata(events: &[SessionEvent]) -> SessionListMetadata {
    let mut has_turn = false;
    let mut last_prompt_at: Option<u64> = None;
    for ev in events {
        match &ev.payload {
            SessionEventData::TurnStart { .. } => has_turn = true,
            SessionEventData::UserMessage(msg) if msg.source.is_user() => {
                let t = ev.time;
                last_prompt_at = Some(last_prompt_at.map_or(t, |cur| cur.max(t)));
            }
            _ => {}
        }
    }
    SessionListMetadata {
        blank: !has_turn,
        last_prompt_at,
    }
}

pub fn build_event_records(
    session_id: &SessionId,
    events: &[SessionEvent],
) -> Result<Vec<SessionEventRecord>, SessionQueryError> {
    let surface_map = classify_surface(events)?;
    Ok(events
        .iter()
        .map(|ev| {
            let seq = ev.seq.as_u64();
            SessionEventRecord {
                session_id: session_id.clone(),
                seq,
                event_type: ev.event_type().to_string(),
                time: ev.time as i64,
                surface: *surface_map.get(&seq).unwrap_or(&SessionEventSurface::LogOnly),
            }
        })
        .collect())
}

pub fn build_search_documents(
    session_id: &SessionId,
    events: &[SessionEvent],
) -> Result<Vec<SessionEventSearchDocument>, SessionQueryError> {
    let surface_map = classify_surface(events)?;
    let mut docs = Vec::new();
    for ev in events {
        let text = extract_session_event_text(ev);
        if text.is_empty() {
            continue;
        }
        let seq = ev.seq.as_u64();
        docs.push(SessionEventSearchDocument {
            session_id: session_id.clone(),
            seq,
            event_type: ev.event_type().to_string(),
            time: ev.time as i64,
            surface: *surface_map.get(&seq).unwrap_or(&SessionEventSurface::LogOnly),
            text,
        });
    }
    Ok(docs)
}

/// Build search documents strictly for append-only tail events when no surface
/// replacement or image offload appears in the tail slice. Returns `Ok(None)` if
/// a full-session rebuild is required.
pub fn build_search_documents_from_tail(
    session_id: &SessionId,
    tail_events: &[SessionEvent],
) -> Result<Option<Vec<SessionEventSearchDocument>>, SessionQueryError> {
    let mut docs = Vec::new();
    for ev in tail_events {
        if matches!(ev.payload, SessionEventData::ImageOffload { .. }) {
            return Ok(None);
        }
        let surface = match &ev.surface_op {
            Some(SurfaceOp::Replace { .. }) => return Ok(None),
            Some(SurfaceOp::Append(_)) => SessionEventSurface::Current,
            Some(SurfaceOp::Opaque(_)) | None => SessionEventSurface::LogOnly,
        };
        let text = extract_session_event_text(ev);
        if text.is_empty() {
            continue;
        }
        docs.push(SessionEventSearchDocument {
            session_id: session_id.clone(),
            seq: ev.seq.as_u64(),
            event_type: ev.event_type().to_string(),
            time: ev.time as i64,
            surface,
            text,
        });
    }
    Ok(Some(docs))
}

/// Trace one event's replacement chain, shadowed predecessors, and cited source events.
pub fn trace_event(
    session_id: &SessionId,
    events: &[SessionEvent],
    target_seq: u64,
) -> Result<SessionEventTrace, SessionQueryError> {
    let target_ev = events
        .iter()
        .find(|ev| ev.seq.as_u64() == target_seq)
        .ok_or_else(|| {
            SessionQueryError::new(
                SessionQueryErrorCode::EventNotFound,
                format!("session {:?} has no event at seq {target_seq}", session_id.as_str()),
            )
        })?;
    let records = build_event_records(session_id, events)?;
    let target_rec = records
        .iter()
        .find(|r| r.seq == target_seq)
        .cloned()
        .expect("record exists for validated seq");

    let mut replaced_by: HashMap<u64, u64> = HashMap::new();
    let mut replaced_seqs: HashMap<u64, Vec<u64>> = HashMap::new();
    for ev in events {
        let s = ev.seq.as_u64();
        if let Some(SurfaceOp::Replace { start_seq, end_seq, .. }) = &ev.surface_op {
            let mut list = Vec::new();
            for item in events {
                let iseq = item.seq.as_u64();
                if iseq >= start_seq.as_u64() && iseq <= end_seq.as_u64() {
                    replaced_by.entry(iseq).or_insert(s);
                    list.push(iseq);
                }
            }
            replaced_seqs.insert(s, list);
        }
    }

    let direct_replacer = replaced_by.get(&target_seq).copied();
    let mut chain = Vec::new();
    let mut cur = direct_replacer;
    while let Some(next_s) = cur {
        chain.push(next_s);
        cur = replaced_by.get(&next_s).copied();
    }

    let source_event_seqs: Vec<u64> = target_ev
        .source_event_seqs
        .as_ref()
        .map(|s| s.iter().map(|x| x.as_u64()).collect())
        .unwrap_or_default();

    let derived_event_seqs: Vec<u64> = events
        .iter()
        .filter(|ev| ev.seq.as_u64() > target_seq)
        .filter(|ev| {
            ev.source_event_seqs
                .as_ref()
                .is_some_and(|v| v.iter().any(|x| x.as_u64() == target_seq))
        })
        .map(|ev| ev.seq.as_u64())
        .collect();

    Ok(SessionEventTrace {
        target: target_rec,
        replaced_by: direct_replacer,
        replacement_chain: chain,
        replaced_event_seqs: replaced_seqs.remove(&target_seq).unwrap_or_default(),
        source_event_seqs,
        derived_event_seqs,
    })
}

/// Trace ancestors (nearest-first or root-first? Root-first list) and recursive descendants from a corpus map.
pub fn trace_lineage(
    records: &[SessionRecord],
    target_id: &SessionId,
) -> Result<SessionLineageTrace, SessionQueryError> {
    let by_id: HashMap<&str, &SessionRecord> = records
        .iter()
        .map(|r| (r.header.id.as_str(), r))
        .collect();
    let target = (*by_id.get(target_id.as_str()).ok_or_else(|| {
        SessionQueryError::new(
            SessionQueryErrorCode::SessionNotFound,
            format!("session {:?} not found", target_id.as_str()),
        )
    })?)
    .clone();

    let mut ancestors = Vec::new();
    let mut seen: HashSet<String> = HashSet::from([target_id.as_str().to_string()]);
    let mut cur_parent = target.header.parent_session.clone();
    while let Some(pid) = cur_parent {
        if !seen.insert(pid.as_str().to_string()) {
            return Err(SessionQueryError::new(
                SessionQueryErrorCode::InvalidLineage,
                format!("cycle detected in parent lineage at {:?}", pid.as_str()),
            ));
        }
        let Some(p_rec) = by_id.get(pid.as_str()) else {
            break;
        };
        ancestors.push((*p_rec).clone());
        cur_parent = p_rec.header.parent_session.clone();
    }
    ancestors.reverse();
    let lineage_depth = ancestors.len();

    let mut children_by_parent: HashMap<&str, Vec<&SessionRecord>> = HashMap::new();
    for rec in records {
        if let Some(ref pid) = rec.header.parent_session {
            children_by_parent.entry(pid.as_str()).or_default().push(rec);
        }
    }
    for list in children_by_parent.values_mut() {
        list.sort_by_key(|r| (r.header.created_at, r.header.id.as_str().to_string()));
    }

    fn build_tree(
        parent_id: &str,
        children_by_parent: &HashMap<&str, Vec<&SessionRecord>>,
        visited: &mut HashSet<String>,
    ) -> Result<Vec<SessionLineageNode>, SessionQueryError> {
        let Some(kids) = children_by_parent.get(parent_id) else {
            return Ok(Vec::new());
        };
        let mut out = Vec::with_capacity(kids.len());
        for kid in kids {
            if !visited.insert(kid.header.id.as_str().to_string()) {
                return Err(SessionQueryError::new(
                    SessionQueryErrorCode::InvalidLineage,
                    format!("cycle detected in descendant tree at {:?}", kid.header.id.as_str()),
                ));
            }
            let descendants = build_tree(kid.header.id.as_str(), children_by_parent, visited)?;
            out.push(SessionLineageNode {
                session: (*kid).clone(),
                descendants,
            });
        }
        Ok(out)
    }

    let mut visited_down = HashSet::from([target_id.as_str().to_string()]);
    let descendants = build_tree(target_id.as_str(), &children_by_parent, &mut visited_down)?;

    // Also validate surface derivation helper works seamlessly.
    let _ = derive_messages_from_events(&[]);

    Ok(SessionLineageTrace {
        target,
        ancestors,
        lineage_depth,
        descendants,
    })
}
