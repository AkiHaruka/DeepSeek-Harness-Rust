//! Opt-in Workspace/Session list, search, trace, and export command/tool plugins.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use dsh_commands::{CommandDefinition, CommandResult, CommandsService};
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::ToolSchema;
use dsh_session::SessionEventData;
use dsh_storage::{SessionProjectionCacheService, WorkspaceRegistryService};
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use dsh_util::SessionId;
use serde_json::{Value, json};

use crate::export::{
    DEFAULT_SESSION_LOG_COMPRESSION_LEVEL, build_session_zip_bytes, flatten_descendant_ids,
    flush_live_session_for_export,
};
use crate::render::{AuthorizedSessions, SessionTitles};
use crate::service::{
    SessionQueryEngine, compute_session_list_metadata_from_engine, get_query_engine,
};
use crate::types::{
    SESSION_QUERY_DEFAULT_LIMIT, SESSION_QUERY_MAX_LIMIT, SESSION_QUERY_READ_WINDOW_MAX,
    SessionEventResultFilter, SessionEventSearchRequest, SessionLineageNode, SessionRecord,
    SessionResultFilter, SessionSearchRequest,
};

async fn load_titles(engine: &Arc<dyn SessionQueryEngine>, ids: &[SessionId]) -> SessionTitles {
    let mut titles = HashMap::new();
    for id in ids {
        let title = match engine.read_session_log(id).await {
            Ok(snapshot) => snapshot
                .events
                .iter()
                .rev()
                .find(|event| event.event_type() == "session/title")
                .and_then(|event| match &event.payload {
                    SessionEventData::SessionTitle { title, .. } => Some(title.clone()),
                    _ => None,
                })
                .unwrap_or_else(|| "untitled".into()),
            Err(error) => format!("untitled (title unavailable: {})", error.code.as_str()),
        };
        titles.insert(id.clone(), title);
    }
    titles
}

fn same_workspace(left: Option<&str>, right: Option<&str>) -> bool {
    left.is_some() && left == right
}

fn authorize_records(records: &[SessionRecord], caller_cwd: Option<&str>) -> AuthorizedSessions {
    records
        .iter()
        .filter(|record| same_workspace(record.header.cwd.as_deref(), caller_cwd))
        .map(|record| record.header.id.clone())
        .collect()
}

fn collect_lineage_records<'a>(node: &'a SessionLineageNode, out: &mut Vec<&'a SessionRecord>) {
    out.push(&node.session);
    for child in &node.descendants {
        collect_lineage_records(child, out);
    }
}
fn iso_millis(ms: u64) -> String {
    let dt = DateTime::<Utc>::from_timestamp_millis(ms as i64)
        .unwrap_or_else(|| DateTime::<Utc>::from_timestamp(0, 0).unwrap());
    dt.to_rfc3339()
}

fn parse_pagination(args: &Value) -> Result<(usize, usize), String> {
    let limit = match args.get("limit") {
        None | Some(Value::Null) => SESSION_QUERY_DEFAULT_LIMIT,
        Some(v) => {
            let n = v.as_u64().ok_or_else(|| {
                format!("limit must be an integer from 1 to {SESSION_QUERY_MAX_LIMIT}")
            })?;
            let n = usize::try_from(n).unwrap_or(usize::MAX);
            if !(1..=SESSION_QUERY_MAX_LIMIT).contains(&n) {
                return Err(format!(
                    "limit must be an integer from 1 to {SESSION_QUERY_MAX_LIMIT}"
                ));
            }
            n
        }
    };
    let offset = match args.get("offset") {
        None | Some(Value::Null) => 0,
        Some(v) => {
            let n = v
                .as_u64()
                .ok_or_else(|| "offset must be a non-negative integer".to_string())?;
            usize::try_from(n).unwrap_or(usize::MAX)
        }
    };
    Ok((limit, offset))
}

struct ListWorkspaceTool {
    ctx: Context,
}

impl ToolDefinition for ListWorkspaceTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "list_workspace".into(),
            description: "List workspaces in registry order, including empty workspaces. Returns IDs, titles, paths, and creation and update times.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "limit": { "type": "integer", "description": format!("Maximum entries to return (1..={SESSION_QUERY_MAX_LIMIT}, default {SESSION_QUERY_DEFAULT_LIMIT}).") },
                    "offset": { "type": "integer", "description": "Number of entries to skip (default 0)." }
                },
                "additionalProperties": false
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let (limit, offset) = match parse_pagination(&exec.arguments) {
                Ok(p) => p,
                Err(msg) => return ToolExecutionResult::err_text(exec.call_id.clone(), msg),
            };
            let Some(reg) = self.ctx.get::<WorkspaceRegistryService>() else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "workspaceRegistry service not mounted",
                );
            };
            let items: Vec<Value> = reg
                .list()
                .into_iter()
                .skip(offset)
                .take(limit)
                .map(|w| {
                    json!({
                        "workspace_id": w.id,
                        "title": w.title,
                        "path": w.path,
                        "created_at": iso_millis(w.created_at),
                        "updated_at": iso_millis(w.updated_at),
                    })
                })
                .collect();
            ToolExecutionResult::ok_text(
                exec.call_id.clone(),
                serde_json::to_string(&items).unwrap_or_else(|_| "[]".into()),
            )
        })
    }
}

struct ListSessionTool {
    ctx: Context,
}

impl ToolDefinition for ListSessionTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "list_session".into(),
            description:
                "List non-subagent sessions by latest human prompt time, newest first, then by ID."
                    .into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "workspace_id": { "type": "string" },
                    "archived": { "type": "boolean" },
                    "limit": { "type": "integer" },
                    "offset": { "type": "integer" }
                },
                "additionalProperties": false
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let (limit, offset) = match parse_pagination(&exec.arguments) {
                Ok(p) => p,
                Err(msg) => return ToolExecutionResult::err_text(exec.call_id.clone(), msg),
            };
            let ws_filter = exec
                .arguments
                .get("workspace_id")
                .and_then(|v| v.as_str())
                .map(ToString::to_string);
            let want_archived = exec
                .arguments
                .get("archived")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);

            let reg = self.ctx.get::<WorkspaceRegistryService>();
            let mut archived_ids: HashSet<String> = HashSet::new();
            let mut ws_path_filter: Option<String> = None;

            if let Some(ref registry) = reg {
                for w in registry.list() {
                    for aid in w.archived_session_ids {
                        archived_ids.insert(aid);
                    }
                    if ws_filter.as_deref() == Some(w.id.as_str()) {
                        ws_path_filter = Some(w.path);
                    }
                }
                if let Some(ref wsid) = ws_filter
                    && ws_path_filter.is_none()
                {
                    return ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        format!("workspace not found: {wsid}"),
                    );
                }
            }

            let Some(engine) = get_query_engine(&self.ctx) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "sessionQuery service not mounted",
                );
            };
            let corpus = match engine.list_sessions().await {
                Ok(c) => c,
                Err(e) => {
                    return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string());
                }
            };
            let proj = self.ctx.get::<SessionProjectionCacheService>();

            struct Row {
                id: String,
                title: Option<String>,
                created_at: u64,
                updated_at: u64,
            }

            let mut rows = Vec::new();
            for rec in corpus {
                if rec.header.origin.as_deref() == Some("subagent") {
                    continue;
                }
                if let Some(ref path) = ws_path_filter
                    && rec.header.cwd.as_deref() != Some(path.as_str())
                {
                    continue;
                }
                let sid = rec.header.id.as_str().to_string();
                let is_arch = archived_ids.contains(&sid);
                if is_arch != want_archived {
                    continue;
                }
                let summary = proj.as_ref().and_then(|p| p.get(&sid));
                let meta =
                    compute_session_list_metadata_from_engine(&*engine, &rec.header.id).await;
                let updated = meta
                    .and_then(|m| m.last_prompt_at)
                    .or_else(|| summary.as_ref().map(|s| s.last_activity_at))
                    .unwrap_or(rec.header.created_at);
                let title = summary.and_then(|s| s.title);
                rows.push(Row {
                    id: sid,
                    title,
                    created_at: rec.header.created_at,
                    updated_at: updated,
                });
            }

            rows.sort_by(|a, b| {
                b.updated_at
                    .cmp(&a.updated_at)
                    .then_with(|| a.id.cmp(&b.id))
            });

            let items: Vec<Value> = rows
                .into_iter()
                .skip(offset)
                .take(limit)
                .map(|r| {
                    json!({
                        "session_id": r.id,
                        "title": r.title,
                        "created_at": iso_millis(r.created_at),
                        "updated_at": iso_millis(r.updated_at),
                    })
                })
                .collect();

            ToolExecutionResult::ok_text(
                exec.call_id.clone(),
                serde_json::to_string(&items).unwrap_or_else(|_| "[]".into()),
            )
        })
    }
}

pub struct ToolSessionListPlugin;

impl Plugin for ToolSessionListPlugin {
    fn name(&self) -> &'static str {
        "tool-session-list"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["tools", "sessionQuery", "workspaceRegistry"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let tools = ctx
                .get::<ToolsService>()
                .ok_or_else(|| anyhow::anyhow!("tools service not available"))?;
            let d1 = tools.register(Arc::new(ListWorkspaceTool { ctx: ctx.clone() }));
            let d2 = tools.register(Arc::new(ListSessionTool { ctx: ctx.clone() }));
            ctx.fiber().add_disposer(d1);
            ctx.fiber().add_disposer(d2);
            Ok(())
        })
    }
}

struct SessionSearchTool {
    ctx: Context,
}

impl ToolDefinition for SessionSearchTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "session_search".into(),
            description: "Search prior sessions in the caller workspace and return the strongest matching event from each session.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "query": { "type": "string" },
                    "sessionFilters": { "type": "array" },
                    "eventFilters": { "type": "array" },
                    "limit": { "type": "integer" }
                },
                "required": ["query"],
                "additionalProperties": false
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(query) = exec.arguments.get("query").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(exec.call_id.clone(), "missing query");
            };
            let session_filters: Vec<SessionResultFilter> = exec
                .arguments
                .get("sessionFilters")
                .cloned()
                .and_then(|v| serde_json::from_value(v).ok())
                .unwrap_or_default();
            let event_filters: Vec<SessionEventResultFilter> = exec
                .arguments
                .get("eventFilters")
                .cloned()
                .and_then(|v| serde_json::from_value(v).ok())
                .unwrap_or_default();
            let limit = exec
                .arguments
                .get("limit")
                .and_then(|v| v.as_u64())
                .map(|n| n as usize);
            let Some(engine) = get_query_engine(&self.ctx) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "sessionQuery service not mounted",
                );
            };
            let max_results = limit
                .unwrap_or(SESSION_QUERY_MAX_LIMIT)
                .clamp(1, SESSION_QUERY_MAX_LIMIT);
            let mut hits = Vec::new();
            let mut cursor = None;
            let capped = loop {
                let page = match engine
                    .search_sessions(SessionSearchRequest {
                        query: query.to_string(),
                        session_filters: session_filters.clone(),
                        event_filters: event_filters.clone(),
                        limit: Some(max_results.saturating_sub(hits.len()).max(1)),
                        cursor: cursor.clone(),
                    })
                    .await
                {
                    Ok(page) => page,
                    Err(error) => {
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            error.to_string(),
                        );
                    }
                };
                hits.extend(
                    page.hits
                        .into_iter()
                        .filter(|hit| hit.session.header.id != exec.session_id),
                );
                if hits.len() >= max_results {
                    break page.next_cursor.is_some();
                }
                match page.next_cursor {
                    Some(next) => cursor = Some(next),
                    None => break false,
                }
            };
            let records = hits
                .iter()
                .map(|hit| hit.session.clone())
                .collect::<Vec<_>>();
            let ids = records
                .iter()
                .map(|record| record.header.id.clone())
                .collect::<Vec<_>>();
            let titles = load_titles(&engine, &ids).await;
            let caller_cwd = self
                .ctx
                .get::<dsh_session::SessionStore>()
                .and_then(|store| store.get(&exec.session_id))
                .and_then(|session| session.header().cwd.clone());
            let authorized = authorize_records(&records, caller_cwd.as_deref());
            ToolExecutionResult::ok_text(
                exec.call_id.clone(),
                crate::render::format_session_search(&hits, capped, &titles, &authorized),
            )
        })
    }
}

struct SessionEventSearchTool {
    ctx: Context,
}

impl ToolDefinition for SessionEventSearchTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "session_event_search".into(),
            description: "Search prior events in one authorized session; the current session excludes the step performing this call.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "query": { "type": "string" },
                    "filters": { "type": "array" },
                    "limit": { "type": "integer" }
                },
                "required": ["query"],
                "additionalProperties": false
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let sid = exec
                .arguments
                .get("session_id")
                .and_then(|v| v.as_str())
                .map(ToString::to_string)
                .unwrap_or_else(|| exec.session_id.as_str().to_string());
            let Some(query) = exec.arguments.get("query").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(exec.call_id.clone(), "missing query");
            };
            let filters: Vec<SessionEventResultFilter> = exec
                .arguments
                .get("filters")
                .cloned()
                .and_then(|v| serde_json::from_value(v).ok())
                .unwrap_or_default();
            let limit = exec
                .arguments
                .get("limit")
                .and_then(|v| v.as_u64())
                .map(|n| n as usize);
            let Some(engine) = get_query_engine(&self.ctx) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "sessionQuery service not mounted",
                );
            };
            let max_results = limit
                .unwrap_or(SESSION_QUERY_MAX_LIMIT)
                .clamp(1, SESSION_QUERY_MAX_LIMIT);
            let current_seq = self
                .ctx
                .get::<dsh_session::SessionStore>()
                .and_then(|store| store.get(&exec.session_id))
                .map(|session| session.seq());
            let mut hits = Vec::new();
            let mut cursor = None;
            let capped = loop {
                let page = match engine
                    .search_events(SessionEventSearchRequest {
                        session_id: sid.clone(),
                        query: query.to_string(),
                        filters: filters.clone(),
                        limit: Some(max_results.saturating_sub(hits.len()).max(1)),
                        cursor: cursor.clone(),
                    })
                    .await
                {
                    Ok(page) => page,
                    Err(error) => {
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            error.to_string(),
                        );
                    }
                };
                hits.extend(page.hits.into_iter().filter(|hit| {
                    sid != exec.session_id.as_str()
                        || current_seq.is_none_or(|seq| hit.event.seq < seq)
                }));
                if hits.len() >= max_results {
                    break page.next_cursor.is_some();
                }
                match page.next_cursor {
                    Some(next) => cursor = Some(next),
                    None => break false,
                }
            };
            let target_id = SessionId::new(sid);
            let titles = load_titles(&engine, std::slice::from_ref(&target_id)).await;
            ToolExecutionResult::ok_text(
                exec.call_id.clone(),
                crate::render::format_event_search(&target_id, &hits, capped, &titles),
            )
        })
    }
}

struct SessionEventReadTool {
    ctx: Context,
}

impl ToolDefinition for SessionEventReadTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "session_event_read".into(),
            description: "Read one full unabridged event and optional neighboring raw-event summaries from an authorized session.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "seq": { "type": "integer" },
                    "before": { "type": "integer", "maximum": SESSION_QUERY_READ_WINDOW_MAX },
                    "after": { "type": "integer", "maximum": SESSION_QUERY_READ_WINDOW_MAX }
                },
                "required": ["seq"],
                "additionalProperties": false
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let sid = exec
                .arguments
                .get("session_id")
                .and_then(|v| v.as_str())
                .map(ToString::to_string)
                .unwrap_or_else(|| exec.session_id.as_str().to_string());
            let Some(seq) = exec.arguments.get("seq").and_then(|v| v.as_u64()) else {
                return ToolExecutionResult::err_text(exec.call_id.clone(), "missing seq");
            };
            let before = exec
                .arguments
                .get("before")
                .and_then(|v| v.as_u64())
                .unwrap_or(0) as usize;
            let after = exec
                .arguments
                .get("after")
                .and_then(|v| v.as_u64())
                .unwrap_or(0) as usize;
            let Some(engine) = get_query_engine(&self.ctx) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "sessionQuery service not mounted",
                );
            };
            match engine
                .read_event_window(&SessionId::new(sid.to_string()), seq, before, after)
                .await
            {
                Ok(win) => {
                    let target_id = SessionId::new(sid.to_string());
                    let titles = load_titles(&engine, std::slice::from_ref(&target_id)).await;
                    ToolExecutionResult::ok_text(
                        exec.call_id.clone(),
                        crate::render::format_event_read(&target_id, &win, &titles),
                    )
                }
                Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
            }
        })
    }
}

struct SessionTraceTool {
    ctx: Context,
}

impl ToolDefinition for SessionTraceTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "session_trace".into(),
            description: "Read the authorized session lineage around one session, including complete visible ancestor and descendant relationships.".into(),
            parameters: json!({
                "type": "object",
                "properties": { "session_id": { "type": "string" } },
                "required": [],
                "additionalProperties": false
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let sid = exec
                .arguments
                .get("session_id")
                .and_then(|v| v.as_str())
                .map(ToString::to_string)
                .unwrap_or_else(|| exec.session_id.as_str().to_string());
            let Some(engine) = get_query_engine(&self.ctx) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "sessionQuery service not mounted",
                );
            };
            match engine.trace_lineage(&SessionId::new(sid.to_string())).await {
                Ok(trace) => {
                    let mut records = vec![&trace.target];
                    records.extend(trace.ancestors.iter());
                    for node in &trace.descendants {
                        collect_lineage_records(node, &mut records);
                    }
                    let ids = records
                        .iter()
                        .map(|record| record.header.id.clone())
                        .collect::<Vec<_>>();
                    let titles = load_titles(&engine, &ids).await;
                    let caller_cwd = self
                        .ctx
                        .get::<dsh_session::SessionStore>()
                        .and_then(|store| store.get(&exec.session_id))
                        .and_then(|session| session.header().cwd.clone());
                    let owned = records.into_iter().cloned().collect::<Vec<_>>();
                    let authorized = authorize_records(&owned, caller_cwd.as_deref());
                    ToolExecutionResult::ok_text(
                        exec.call_id.clone(),
                        crate::render::format_session_trace(&trace, &titles, &authorized),
                    )
                }
                Err(error) => {
                    ToolExecutionResult::err_text(exec.call_id.clone(), error.to_string())
                }
            }
        })
    }
}

struct SessionEventTraceTool {
    ctx: Context,
}

impl ToolDefinition for SessionEventTraceTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "session_event_trace".into(),
            description: "Read every direct replacement and relationship to a cited source event for one event in an authorized session.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "seq": { "type": "integer" }
                },
                "required": ["seq"],
                "additionalProperties": false
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let sid = exec
                .arguments
                .get("session_id")
                .and_then(|v| v.as_str())
                .map(ToString::to_string)
                .unwrap_or_else(|| exec.session_id.as_str().to_string());
            let Some(seq) = exec.arguments.get("seq").and_then(|v| v.as_u64()) else {
                return ToolExecutionResult::err_text(exec.call_id.clone(), "missing seq");
            };
            let Some(engine) = get_query_engine(&self.ctx) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "sessionQuery service not mounted",
                );
            };
            match engine
                .trace_event(&SessionId::new(sid.to_string()), seq)
                .await
            {
                Ok(trace) => {
                    let target_id = SessionId::new(sid.to_string());
                    let titles = load_titles(&engine, std::slice::from_ref(&target_id)).await;
                    ToolExecutionResult::ok_text(
                        exec.call_id.clone(),
                        crate::render::format_event_trace(&target_id, &trace, &titles),
                    )
                }
                Err(error) => {
                    ToolExecutionResult::err_text(exec.call_id.clone(), error.to_string())
                }
            }
        })
    }
}

pub struct ToolSessionSearchPlugin;

impl Plugin for ToolSessionSearchPlugin {
    fn name(&self) -> &'static str {
        "tool-session-search"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["tools", "sessionQuery"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let tools = ctx
                .get::<ToolsService>()
                .ok_or_else(|| anyhow::anyhow!("tools service not available"))?;
            let d1 = tools.register(Arc::new(SessionSearchTool { ctx: ctx.clone() }));
            let d2 = tools.register(Arc::new(SessionEventSearchTool { ctx: ctx.clone() }));
            let d3 = tools.register(Arc::new(SessionEventReadTool { ctx: ctx.clone() }));
            let d4 = tools.register(Arc::new(SessionTraceTool { ctx: ctx.clone() }));
            let d5 = tools.register(Arc::new(SessionEventTraceTool { ctx: ctx.clone() }));
            ctx.fiber().add_disposer(d1);
            ctx.fiber().add_disposer(d2);
            ctx.fiber().add_disposer(d3);
            ctx.fiber().add_disposer(d4);
            ctx.fiber().add_disposer(d5);
            Ok(())
        })
    }
}

pub struct SessionLogExportPlugin;

impl Plugin for SessionLogExportPlugin {
    fn name(&self) -> &'static str {
        "session-log-export"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["commands"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let commands = ctx
                .get::<CommandsService>()
                .ok_or_else(|| anyhow::anyhow!("commands service not available"))?;
            let ctx_c = ctx.clone();
            let d = commands.register(
                ctx,
                CommandDefinition {
                    definition_id: Some("@deepseek-ai/dsh-session-log-export".into()),
                    name: "export".into(),
                    description: "Export this Session log as a ZIP archive".into(),
                    input_hint: Some("[output_path.zip]".into()),
                    record_input: false,
                    handler: Arc::new(move |inv| {
                        let ctx_c = ctx_c.clone();
                        Box::pin(async move {
                            let target = inv.raw_input.trim().to_string();
                            if target.is_empty() {
                                return CommandResult::ok("Session log export requested.");
                            }
                            let Some(engine) = get_query_engine(&ctx_c) else {
                                return CommandResult::err("sessionQuery service not available");
                            };
                            let sid = inv.agent.session().id().clone();
                            let sessions = ctx_c.get::<dsh_session::SessionStore>();
                            let attachments = ctx_c.get::<dsh_attachment::AttachmentStore>();
                            flush_live_session_for_export(sessions.as_ref(), &sid).await;
                            let Ok(root_snap) = engine.read_session_log(&sid).await else {
                                return CommandResult::err("failed to read session log");
                            };
                            let mut sub_ids = Vec::new();
                            if let Ok(trace) = engine.trace_lineage(&sid).await {
                                flatten_descendant_ids(&trace.descendants, &mut sub_ids);
                            }
                            let mut sub_logs = Vec::new();
                            for sub_id in &sub_ids {
                                flush_live_session_for_export(sessions.as_ref(), sub_id).await;
                                if let Ok(s) = engine.read_session_log(sub_id).await {
                                    sub_logs.push((s.session, s.events));
                                }
                            }
                            match build_session_zip_bytes(
                                &root_snap.session,
                                &root_snap.events,
                                &sub_logs,
                                attachments.as_deref(),
                                DEFAULT_SESSION_LOG_COMPRESSION_LEVEL,
                            ) {
                                Ok(bytes) => match dsh_util::atomic_write::atomic_write_bytes(
                                    std::path::Path::new(&target),
                                    &bytes,
                                ) {
                                    Ok(()) => CommandResult::ok(format!(
                                        "Exported session archive to {target} ({} bytes).",
                                        bytes.len()
                                    )),
                                    Err(e) => CommandResult::err(format!(
                                        "Failed to write export archive: {e}"
                                    )),
                                },
                                Err(e) => CommandResult::err(e.to_string()),
                            }
                        })
                    }),
                },
            )?;
            ctx.fiber().add_disposer(d);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_tools::ToolsPlugin;

    #[tokio::test]
    async fn registers_five_cursor_free_query_tools() {
        let ctx = Context::root();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        ToolSessionSearchPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        let schemas = ctx.get::<ToolsService>().unwrap().schemas();
        let mut names = schemas
            .iter()
            .map(|schema| schema.name.as_str())
            .collect::<Vec<_>>();
        names.sort_unstable();
        assert_eq!(
            names,
            vec![
                "session_event_read",
                "session_event_search",
                "session_event_trace",
                "session_search",
                "session_trace"
            ]
        );
        assert!(
            schemas
                .iter()
                .all(|schema| schema.parameters["properties"].get("cursor").is_none())
        );
        let trace = schemas
            .iter()
            .find(|schema| schema.name == "session_trace")
            .unwrap();
        assert!(trace.parameters["properties"].get("seq").is_none());
        let event_trace = schemas
            .iter()
            .find(|schema| schema.name == "session_event_trace")
            .unwrap();
        assert_eq!(event_trace.parameters["required"], json!(["seq"]));
    }
}
