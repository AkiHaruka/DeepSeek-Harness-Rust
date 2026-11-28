//! Pure ZIP (`session.export`) and Markdown (`session.markdown`) exporters aligned with
//! `@deepseek-ai/dsh-session-log-export`.

use std::collections::{HashMap, HashSet};
use std::io::Write;
use std::sync::Arc;

use dsh_attachment::AttachmentStore;
use dsh_llm::ContentBlock;
use dsh_session::{SessionEvent, SessionEventData, SessionHeader, SessionStore};
use dsh_session_format::session_format_log_filename;
use zip::write::SimpleFileOptions;
use zip::{CompressionMethod, ZipWriter};

use crate::types::{SessionLineageNode, SessionQueryError, SessionQueryErrorCode};

pub const DEFAULT_SESSION_LOG_COMPRESSION_LEVEL: i64 = 6;
pub const SESSION_LOG_EXPORT_PATH: &str = "/api/session.export";
pub const SESSION_MARKDOWN_EXPORT_PATH: &str = "/api/session.markdown";

/// Serialize one session header and committed event slice as canonical V4 JSONL.
pub fn serialize_session_log(header: &SessionHeader, events: &[SessionEvent]) -> anyhow::Result<String> {
    let mut hdr = serde_json::json!({
        "type": "session",
        "version": header.version,
        "id": header.id.as_str(),
        "createdAt": header.created_at,
        "isSeeded": header.is_seeded,
        "delegationDepth": header.delegation_depth.unwrap_or(0),
    });
    if let Some(obj) = hdr.as_object_mut() {
        if let Some(ref cwd) = header.cwd {
            obj.insert("cwd".into(), serde_json::Value::String(cwd.clone()));
        }
        if let Some(ref parent) = header.parent_session {
            obj.insert(
                "parentSession".into(),
                serde_json::Value::String(parent.as_str().to_string()),
            );
        }
        if let Some(ref orig) = header.origin {
            obj.insert("origin".into(), serde_json::Value::String(orig.clone()));
        }
        if let Some(ref preset) = header.agent_preset {
            obj.insert(
                "agentPreset".into(),
                serde_json::Value::String(preset.clone()),
            );
        }
    }
    let mut lines = Vec::with_capacity(events.len() + 1);
    lines.push(serde_json::to_string(&hdr)?);
    for ev in events {
        lines.push(serde_json::to_string(ev)?);
    }
    Ok(format!("{}\n", lines.join("\n")))
}

fn attachment_entry_info(att: &serde_json::Value, is_image: bool) -> Option<(String, String)> {
    let att_id = att
        .get("attachmentId")
        .or_else(|| att.get("id"))
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())?
        .to_string();
    let archive_path = if is_image {
        let ext = match att.get("mediaType").and_then(|v| v.as_str()) {
            Some("image/png") => "png",
            Some("image/jpeg") => "jpg",
            Some("image/webp") => "webp",
            Some("image/gif") => "gif",
            _ => "bin",
        };
        format!("media/{att_id}.{ext}")
    } else {
        let digest = att_id.strip_prefix("sha256:").unwrap_or(&att_id);
        let prefix: String = digest.chars().take(2).collect();
        let raw_name = att.get("name").and_then(|v| v.as_str()).unwrap_or("file");
        let safe_name: String = raw_name
            .chars()
            .map(|c| if c == '\\' || c == '/' || c.is_control() { '_' } else { c })
            .collect();
        let safe = if safe_name.is_empty() || safe_name == "." || safe_name == ".." {
            "file".to_string()
        } else {
            safe_name
        };
        format!("files/{prefix}/{digest}/{safe}")
    };
    Some((att_id, archive_path))
}

fn blocks_referenced_attachments(
    blocks: &[ContentBlock],
    entries: &mut HashMap<String, String>,
) {
    for b in blocks {
        match b {
            ContentBlock::Image { attachment, .. } => {
                if let Some((id, path)) = attachment_entry_info(attachment, true) {
                    entries.entry(id).or_insert(path);
                }
            }
            ContentBlock::File { attachment } => {
                if let Some((id, path)) = attachment_entry_info(attachment, false) {
                    entries.entry(id).or_insert(path);
                }
            }
            _ => {}
        }
    }
}

/// Collect referenced `(attachment_id, zip_archive_path)` pairs across committed events.
pub fn collect_referenced_attachment_ids(events: &[SessionEvent]) -> Vec<(String, String)> {
    let mut map = HashMap::new();
    for ev in events {
        match &ev.payload {
            SessionEventData::UserMessage(m) => blocks_referenced_attachments(&m.content, &mut map),
            SessionEventData::AssistantMessage { message, .. } => {
                blocks_referenced_attachments(&message.content, &mut map)
            }
            SessionEventData::ToolResult { message, .. } => {
                blocks_referenced_attachments(&message.content, &mut map)
            }
            _ => {}
        }
    }
    let mut sorted: Vec<(String, String)> = map.into_iter().collect();
    sorted.sort_by(|a, b| a.0.cmp(&b.0));
    sorted
}

pub fn session_log_zip_filename(session_id: &str) -> String {
    let safe: String = session_id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    format!("session-{safe}.zip")
}

/// Build a complete ZIP archive containing the root session JSONL, subagent logs, and attachments.
pub fn build_session_zip_bytes(
    root_header: &SessionHeader,
    root_events: &[SessionEvent],
    subagent_logs: &[(SessionHeader, Vec<SessionEvent>)],
    attachments: Option<&AttachmentStore>,
    compression_level: i64,
) -> Result<Vec<u8>, SessionQueryError> {
    let lvl = compression_level.clamp(0, 9);
    let opts = SimpleFileOptions::default()
        .compression_method(CompressionMethod::Deflated)
        .compression_level(Some(lvl));

    let buf = std::io::Cursor::new(Vec::new());
    let mut zip = ZipWriter::new(buf);

    let root_name = session_format_log_filename(root_header.version);
    let root_text = serialize_session_log(root_header, root_events)
        .map_err(|e| SessionQueryError::new(SessionQueryErrorCode::PersistenceFailed, e.to_string()))?;
    zip.start_file(&root_name, opts)
        .map_err(|e| SessionQueryError::new(SessionQueryErrorCode::PersistenceFailed, e.to_string()))?;
    zip.write_all(root_text.as_bytes())
        .map_err(|e| SessionQueryError::new(SessionQueryErrorCode::PersistenceFailed, e.to_string()))?;

    let mut all_attachments = collect_referenced_attachment_ids(root_events);
    for (sub_hdr, sub_evs) in subagent_logs {
        let sub_path = format!(
            "subagents/{}/{}",
            sub_hdr.id.as_str(),
            session_format_log_filename(sub_hdr.version)
        );
        let sub_text = serialize_session_log(sub_hdr, sub_evs).map_err(|e| {
            SessionQueryError::new(SessionQueryErrorCode::PersistenceFailed, e.to_string())
        })?;
        zip.start_file(&sub_path, opts).map_err(|e| {
            SessionQueryError::new(SessionQueryErrorCode::PersistenceFailed, e.to_string())
        })?;
        zip.write_all(sub_text.as_bytes()).map_err(|e| {
            SessionQueryError::new(SessionQueryErrorCode::PersistenceFailed, e.to_string())
        })?;
        all_attachments.extend(collect_referenced_attachment_ids(sub_evs));
    }

    if let Some(att_store) = attachments {
        let mut seen = HashSet::new();
        for (att_id, archive_path) in all_attachments {
            if !seen.insert(att_id.clone()) {
                continue;
            }
            if let Ok(blob) = att_store.read_blob(&att_id) {
                zip.start_file(&archive_path, opts).map_err(|e| {
                    SessionQueryError::new(SessionQueryErrorCode::PersistenceFailed, e.to_string())
                })?;
                zip.write_all(&blob).map_err(|e| {
                    SessionQueryError::new(SessionQueryErrorCode::PersistenceFailed, e.to_string())
                })?;
            }
        }
    }

    let cursor = zip
        .finish()
        .map_err(|e| SessionQueryError::new(SessionQueryErrorCode::PersistenceFailed, e.to_string()))?;
    Ok(cursor.into_inner())
}

/// Flatten recursive `SessionLineageNode` descendants in deterministic creation order.
pub fn flatten_descendant_ids(nodes: &[SessionLineageNode], out: &mut Vec<dsh_util::SessionId>) {
    for node in nodes {
        out.push(node.session.header.id.clone());
        flatten_descendant_ids(&node.descendants, out);
    }
}

/// Render a complete committed Session log as Markdown aligned with `formatSessionMarkdown`.
pub fn format_session_markdown(events: &[SessionEvent], source_path: Option<&str>) -> String {
    let title = events
        .iter()
        .rev()
        .find_map(|ev| match &ev.payload {
            SessionEventData::SessionTitle { title, .. } => Some(title.as_str()),
            _ => None,
        })
        .map(|s| {
            s.replace("\r\n", " ")
                .replace(['\r', '\n'], " ")
                .trim()
                .to_string()
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "Untitled Session".to_string());

    let mut sections = vec![format!("# {title}")];
    if let Some(path) = source_path.filter(|p| !p.is_empty()) {
        sections.push(format!("Session file:\n\n```text\n{path}\n```"));
    }

    #[derive(Clone)]
    enum Entry {
        Assistant { text: String, has_tool_calls: bool },
        Tool {
            name: String,
            arguments: String,
            result: Option<(String, bool)>,
        },
        User { text: String },
    }

    struct Turn {
        segments: Vec<Entry>,
        call_indices: HashMap<String, usize>,
    }

    let mut turns: Vec<Turn> = Vec::new();
    let mut current: Option<usize> = None;

    let ensure_turn = |turns: &mut Vec<Turn>, current: &mut Option<usize>| -> usize {
        if let Some(idx) = *current {
            return idx;
        }
        turns.push(Turn {
            segments: Vec::new(),
            call_indices: HashMap::new(),
        });
        let idx = turns.len() - 1;
        *current = Some(idx);
        idx
    };

    for ev in events {
        match &ev.payload {
            SessionEventData::TurnStart { .. } => {
                turns.push(Turn {
                    segments: Vec::new(),
                    call_indices: HashMap::new(),
                });
                current = Some(turns.len() - 1);
            }
            SessionEventData::TurnEnd { .. } => {
                current = None;
            }
            SessionEventData::UserMessage(msg) => {
                let is_append = ev
                    .surface_op
                    .as_ref()
                    .is_some_and(|op| matches!(op, dsh_session::SurfaceOp::Append(_)));
                if !is_append || !matches!(msg.source, dsh_llm::MessageSource::User) {
                    continue;
                }
                let text: String = msg
                    .content
                    .iter()
                    .filter_map(|b| match b {
                        ContentBlock::Text { text } => Some(text.as_str()),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
                    .join("\n\n");
                if !text.trim().is_empty() {
                    let tidx = ensure_turn(&mut turns, &mut current);
                    turns[tidx].segments.push(Entry::User { text });
                }
            }
            SessionEventData::AssistantMessage { message, .. } => {
                let is_append = ev
                    .surface_op
                    .as_ref()
                    .is_some_and(|op| matches!(op, dsh_session::SurfaceOp::Append(_)));
                if !is_append {
                    continue;
                }
                let text: String = message
                    .content
                    .iter()
                    .filter_map(|b| match b {
                        ContentBlock::Text { text } => Some(text.as_str()),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
                    .join("\n\n");
                let has_tool_calls = message
                    .content
                    .iter()
                    .any(|b| matches!(b, ContentBlock::ToolCall { .. }));
                if !text.trim().is_empty() {
                    let tidx = ensure_turn(&mut turns, &mut current);
                    turns[tidx].segments.push(Entry::Assistant {
                        text,
                        has_tool_calls,
                    });
                }
            }
            SessionEventData::ToolCall {
                call_id,
                name,
                arguments,
                ..
            } => {
                let tidx = ensure_turn(&mut turns, &mut current);
                let sidx = turns[tidx].segments.len();
                turns[tidx].segments.push(Entry::Tool {
                    name: name.clone(),
                    arguments: arguments.clone(),
                    result: None,
                });
                turns[tidx]
                    .call_indices
                    .insert(call_id.as_str().to_string(), sidx);
            }
            SessionEventData::ToolResult { message, .. } => {
                let is_append = ev
                    .surface_op
                    .as_ref()
                    .is_some_and(|op| matches!(op, dsh_session::SurfaceOp::Append(_)));
                if !is_append {
                    continue;
                }
                let tidx = ensure_turn(&mut turns, &mut current);
                let call_id = message.tool_call_id.as_str().to_string();
                let sidx = if let Some(&existing) = turns[tidx].call_indices.get(&call_id) {
                    existing
                } else {
                    let new_idx = turns[tidx].segments.len();
                    turns[tidx].segments.push(Entry::Tool {
                        name: "unknown".into(),
                        arguments: String::new(),
                        result: None,
                    });
                    turns[tidx].call_indices.insert(call_id, new_idx);
                    new_idx
                };
                let text: String = message
                    .content
                    .iter()
                    .filter_map(|b| match b {
                        ContentBlock::Text { text } => Some(text.as_str()),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
                    .join("\n\n");
                if let Entry::Tool { result, .. } = &mut turns[tidx].segments[sidx] {
                    *result = Some((text, message.is_error.unwrap_or(false)));
                }
            }
            _ => {}
        }
    }

    let render_entry = |entry: &Entry| -> String {
        match entry {
            Entry::Assistant { text, .. } => format!("**Assistant**\n\n{}", text.trim()),
            Entry::Tool {
                name,
                arguments,
                result,
            } => {
                let args_md = if arguments.is_empty() {
                    "(no arguments)".to_string()
                } else {
                    format!("```json\n{}\n```", arguments)
                };
                let res_md = match result {
                    None => "**Result**\n\n(no result recorded)".to_string(),
                    Some((txt, is_err)) => {
                        let hd = if *is_err {
                            "**Result (error)**"
                        } else {
                            "**Result**"
                        };
                        if txt.is_empty() {
                            format!("{hd}\n\n(no output)")
                        } else {
                            format!("{hd}\n\n```text\n{txt}\n```")
                        }
                    }
                };
                format!("**Tool: `{name}`**\n\n{args_md}\n\n{res_md}")
            }
            Entry::User { .. } => String::new(),
        }
    };

    for turn in turns.into_iter().filter(|t| !t.segments.is_empty()) {
        let final_idx = match turn.segments.last() {
            Some(Entry::Assistant {
                has_tool_calls: false,
                ..
            }) => Some(turn.segments.len() - 1),
            _ => None,
        };
        let end = final_idx.unwrap_or(turn.segments.len());
        let mut pending: Vec<Entry> = Vec::new();
        for seg in &turn.segments[..end] {
            match seg {
                Entry::User { text } => {
                    if !pending.is_empty() {
                        let summary = if pending.len() == 1 {
                            "1 previous message".to_string()
                        } else {
                            format!("{} previous messages", pending.len())
                        };
                        let body = pending
                            .iter()
                            .map(render_entry)
                            .collect::<Vec<_>>()
                            .join("\n\n");
                        sections.push(format!(
                            "<details><summary>{summary}</summary>\n\n{body}\n\n</details>"
                        ));
                        pending.clear();
                    }
                    let quoted = text
                        .lines()
                        .map(|l| if l.is_empty() { ">".into() } else { format!("> {l}") })
                        .collect::<Vec<_>>()
                        .join("\n");
                    sections.push(quoted);
                }
                other => pending.push(other.clone()),
            }
        }
        if !pending.is_empty() {
            let summary = if pending.len() == 1 {
                "1 previous message".to_string()
            } else {
                format!("{} previous messages", pending.len())
            };
            let body = pending
                .iter()
                .map(render_entry)
                .collect::<Vec<_>>()
                .join("\n\n");
            sections.push(format!(
                "<details><summary>{summary}</summary>\n\n{body}\n\n</details>"
            ));
        }
        if let Some(fidx) = final_idx
            && let Entry::Assistant { text, .. } = &turn.segments[fidx]
        {
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                sections.push(trimmed.to_string());
            }
        }
    }

    format!("{}\n", sections.join("\n\n").trim_end())
}

/// Helper to flush any live session in `SessionStore` before export.
pub async fn flush_live_session_for_export(sessions: Option<&Arc<SessionStore>>, id: &dsh_util::SessionId) {
    if let Some(store) = sessions
        && store.get(id).is_some()
    {
        let _ = store.flush(id).await;
    }
}
