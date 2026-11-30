use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use dsh_agent::{
    AgentAssistantStreamEvent, AgentDefaultModelService, AgentErrorEvent, AgentRegistry,
    AgentStatus, AgentStatusEvent, AssistantStreamFrame, ModelSelection,
};
use dsh_context::{PlanModeController, fold_session_todos};
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::RpcFailure;
use dsh_host::OpenInAppService;
use dsh_llm::{ContentBlock, LlmRuntime, MessageSource, create_user_message};
use dsh_sandbox::{WorkingDirectoryService, lexical_normalize};
use dsh_session::{
    Session, SessionCreatedEvent, SessionEventData, SessionEventNotification, SessionHeader,
    SessionHeaderMeta, SessionStore,
};
use dsh_session_projection::{ProjectionChangeNotification, SessionProjectionRegistry};
use dsh_storage::{SessionProjectionCacheService, StorageJsonService, WorkspaceRegistryService};
use dsh_util::{SessionId, SessionSeq, random_uuid};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::broadcast;

use crate::web_timeline::{BrowserStreams, log_end, log_page};
use crate::{get_service, require_gateway, require_str};

const SESSION_TITLES_DOMAIN: &str = "session-titles";

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct SessionTitlesStore {
    #[serde(default)]
    titles: HashMap<String, String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
enum SessionStreamPayload {
    Event {
        session_id: String,
        event: Box<dsh_session::SessionEvent>,
    },
    Status {
        session_id: String,
        status: AgentStatus,
    },
    AssistantStream {
        session_id: String,
        frame: Value,
        browser_frame: Value,
    },
}

#[derive(Debug, Clone, Default)]
struct SessionReadRecord {
    completed_turn: u64,
    failed: bool,
    read_turn: u64,
    manual_unread: bool,
}

impl SessionReadRecord {
    fn view(&self, session_id: &str) -> Value {
        json!({
            "sessionId": session_id,
            "completedTurn": self.completed_turn,
            "failed": self.failed,
            "readTurn": self.read_turn,
            "manualUnread": self.manual_unread,
        })
    }
}

struct SessionControllerState {
    selected_models: RwLock<HashMap<SessionId, ModelSelection>>,
    browser_streams: BrowserStreams,
    read_statuses: RwLock<HashMap<String, SessionReadRecord>>,
    status_tx: broadcast::Sender<Value>,
}

impl Default for SessionControllerState {
    fn default() -> Self {
        let (status_tx, _) = broadcast::channel(256);
        Self {
            selected_models: RwLock::new(HashMap::new()),
            browser_streams: BrowserStreams::default(),
            read_statuses: RwLock::new(HashMap::new()),
            status_tx,
        }
    }
}

pub(crate) fn serialize_stream_frame(frame: &AssistantStreamFrame) -> Value {
    match frame {
        AssistantStreamFrame::Start {
            attempt_id,
            revision,
            turn,
            step,
        } => json!({
            "kind": "start",
            "attemptId": attempt_id.as_str(),
            "revision": revision,
            "turn": turn,
            "step": step,
        }),
        AssistantStreamFrame::Chunk {
            attempt_id,
            revision,
            index,
            time,
            chunk,
        } => json!({
            "kind": "chunk",
            "attemptId": attempt_id.as_str(),
            "revision": revision,
            "index": index,
            "time": time,
            "chunk": serde_json::to_value(chunk).unwrap_or(Value::Null),
        }),
        AssistantStreamFrame::End {
            attempt_id,
            revision,
            index,
            outcome,
        } => json!({
            "kind": "end",
            "attemptId": attempt_id.as_str(),
            "revision": revision,
            "index": index,
            "outcome": format!("{outcome:?}"),
        }),
    }
}

fn resolve_session_title(
    session: &Session,
    titles: &HashMap<String, String>,
    cache: Option<&SessionProjectionCacheService>,
) -> String {
    if let Some(t) = titles.get(session.id().as_str()) {
        return t.clone();
    }
    if let Some(c) = cache
        && let Some(p) = c.get(session.id().as_str())
        && let Some(t) = p.title
    {
        return t;
    }
    for ev in session.snapshot_events() {
        if let SessionEventData::UserMessage(msg) = ev.payload {
            for block in msg.content {
                if let ContentBlock::Text { text } = block {
                    let trimmed = text.trim();
                    if !trimmed.is_empty() {
                        return trimmed.chars().take(60).collect();
                    }
                }
            }
        }
    }
    let id_str = session.id().as_str();
    format!("Session {}", &id_str[..id_str.len().min(8)])
}

fn workspace_flags(
    ctx: &Context,
    session_id: &str,
    cwd: Option<&str>,
) -> (Option<String>, bool, bool) {
    let mut archived = false;
    let mut pinned = false;
    let mut workspace_id: Option<String> = None;
    if let Some(ws_reg) = get_service::<WorkspaceRegistryService>(ctx, "workspaceRegistry") {
        for ws in ws_reg.list() {
            if let Some(c) = cwd
                && ws.path == c
            {
                workspace_id = Some(ws.id.clone());
            }
            if ws.archived_session_ids.iter().any(|s| s == session_id) {
                archived = true;
                workspace_id = Some(ws.id.clone());
            }
            if ws.pinned_session_ids.iter().any(|s| s == session_id) {
                pinned = true;
                workspace_id = Some(ws.id.clone());
            }
        }
    }
    (workspace_id, archived, pinned)
}

fn session_summary_json(
    session: &Session,
    state: &SessionControllerState,
    ctx: &Context,
    titles: &HashMap<String, String>,
) -> Value {
    let agents = get_service::<AgentRegistry>(ctx, "agents");
    let default_model = get_service::<AgentDefaultModelService>(ctx, "agentDefaultModel");
    let cache = get_service::<SessionProjectionCacheService>(ctx, "sessionProjectionCache");
    let plan_mode = get_service::<PlanModeController>(ctx, "planMode");

    let agent = agents.as_ref().and_then(|a| a.get(session.id()));
    let status = agent
        .as_ref()
        .map(|a| a.status())
        .unwrap_or(AgentStatus::Idle);

    let model = state
        .selected_models
        .read()
        .get(session.id())
        .cloned()
        .or_else(|| default_model.map(|d| d.selection.clone()));

    let (workspace_id, archived, pinned) =
        workspace_flags(ctx, session.id().as_str(), session.header().cwd.as_deref());

    let todos = fold_session_todos(session);
    let updated_at = session
        .seq()
        .checked_sub(1)
        .and_then(|seq| session.event_at(SessionSeq(seq)))
        .map_or(session.header().created_at, |event| event.time);
    json!({
        "sessionId": session.id().as_str(),
        "agentAvailable": agent.is_some(),
        "createdAt": session.header().created_at,
        "updatedAt": updated_at,
        "running": !matches!(status, AgentStatus::Idle),
        "blank": session.last_turn_number() == 0,
        "cwd": session.header().cwd,
        "parentSession": session.header().parent_session.as_ref().map(|p| p.as_str()),
        "parentSessionId": session.header().parent_session.as_ref().map(|p| p.as_str()),
        "title": resolve_session_title(session, titles, cache.as_deref()),
        "status": status,
        "seq": session.seq(),
        "model": model,
        "planMode": plan_mode.map(|p| p.is_active(session.id())).unwrap_or(false),
        "todos": todos,
        "workspaceId": workspace_id,
        "archived": archived,
        "pinned": pinned,
    })
}

fn cold_header_summary_json(
    header: &SessionHeader,
    ctx: &Context,
    titles: &HashMap<String, String>,
) -> Value {
    let cache = get_service::<SessionProjectionCacheService>(ctx, "sessionProjectionCache");
    let default_model = get_service::<AgentDefaultModelService>(ctx, "agentDefaultModel");
    let id_str = header.id.as_str();
    let title = titles
        .get(id_str)
        .cloned()
        .or_else(|| cache.and_then(|c| c.get(id_str)).and_then(|p| p.title))
        .unwrap_or_else(|| format!("Session {}", &id_str[..id_str.len().min(8)]));
    let (workspace_id, archived, pinned) = workspace_flags(ctx, id_str, header.cwd.as_deref());
    json!({
        "sessionId": id_str,
        "agentAvailable": false,
        "createdAt": header.created_at,
        "updatedAt": header.created_at,
        "running": false,
        "blank": false,
        "cwd": header.cwd,
        "parentSession": header.parent_session.as_ref().map(|p| p.as_str()),
        "parentSessionId": header.parent_session.as_ref().map(|p| p.as_str()),
        "title": title,
        "status": AgentStatus::Idle,
        "seq": 0,
        "model": default_model.map(|d| d.selection.clone()),
        "planMode": false,
        "todos": Value::Null,
        "workspaceId": workspace_id,
        "archived": archived,
        "pinned": pinned,
    })
}

fn load_titles(ctx: &Context) -> HashMap<String, String> {
    get_service::<StorageJsonService>(ctx, "storage")
        .and_then(|s| {
            s.read_domain::<SessionTitlesStore>(SESSION_TITLES_DOMAIN)
                .ok()
                .flatten()
        })
        .map(|t| t.titles)
        .unwrap_or_default()
}

async fn resolve_session(
    store: &SessionStore,
    sid: &SessionId,
) -> Result<Arc<Session>, RpcFailure> {
    if let Some(s) = store.get(sid) {
        return Ok(s);
    }
    store
        .resume(sid, None)
        .await
        .map_err(|e| RpcFailure::new("not_found", e.to_string()))
}

fn extract_prompt_text(params: &Value) -> Result<String, RpcFailure> {
    if let Some(s) = params
        .get("prompt")
        .or_else(|| params.get("text"))
        .and_then(|v| v.as_str())
    {
        let trimmed = s.trim();
        if !trimmed.is_empty() {
            return Ok(s.to_string());
        }
    }
    if let Some(parts) = params.get("content").and_then(|v| v.as_array()) {
        let mut buf = String::new();
        for part in parts {
            if part.get("type").and_then(|v| v.as_str()) == Some("text")
                && let Some(t) = part.get("text").and_then(|v| v.as_str())
            {
                buf.push_str(t);
            }
        }
        if !buf.trim().is_empty() {
            return Ok(buf);
        }
    }
    Err(RpcFailure::new(
        "gateway/bad-request",
        "missing prompt text or non-empty content parts",
    ))
}

pub struct SessionControllerPlugin;

impl Plugin for SessionControllerPlugin {
    fn name(&self) -> &'static str {
        "session-controller"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let gateway = require_gateway(ctx)?;
            let state = Arc::new(SessionControllerState::default());
            let weak_dispose = Arc::downgrade(&state);
            let d_dispose = ctx.on_emit::<dsh_session::SessionDisposedEvent, _>(
                "session/disposed",
                move |ev| {
                    if let Some(st) = weak_dispose.upgrade() {
                        st.selected_models.write().remove(&ev.session_id);
                        st.read_statuses.write().remove(ev.session_id.as_str());
                    }
                },
            );
            ctx.fiber().add_disposer(d_dispose);
            let (stream_tx, _) = broadcast::channel::<SessionStreamPayload>(512);

            let has_central_remotes = ctx.get_named("apiRemotes").is_some();
            if let Some(ra) = get_service::<dsh_gateway::RemoteAccessService>(ctx, "remoteAccess") {
                for ep in [
                    "session/get",
                    "session/events",
                    "session/send",
                    "session/abort",
                    "session/answer",
                    "session/follow",
                    "session/page",
                    "session/attachment",
                ] {
                    let ctx_ext = ctx.clone();
                    ra.register_resource_extractor(
                        ep,
                        Arc::new(move |_act, params| {
                            let mut out = Vec::new();
                            if let Some(ws_id) = params
                                .get("workspaceId")
                                .and_then(|v| v.as_str())
                                .filter(|s| !s.trim().is_empty())
                            {
                                out.push(dsh_gateway::RemoteAccessResource::Workspace {
                                    id: ws_id.trim().to_string(),
                                });
                            }
                            let sid_opt = params
                                .get("sessionId")
                                .or_else(|| params.pointer("/address/sessionId"))
                                .or_else(|| params.get("id"))
                                .and_then(|v| v.as_str())
                                .map(|s| s.trim().to_string())
                                .filter(|s| !s.is_empty());
                            if let Some(ref sid) = sid_opt {
                                if out.is_empty()
                                    && let Some(store) =
                                        get_service::<SessionStore>(&ctx_ext, "sessions")
                                    && let Some(sess) = store.get(&SessionId::new(sid))
                                    && let (Some(ws_id), _, _) =
                                        workspace_flags(&ctx_ext, sid, sess.header().cwd.as_deref())
                                {
                                    out.push(dsh_gateway::RemoteAccessResource::Workspace {
                                        id: ws_id,
                                    });
                                }
                                if out.is_empty() {
                                    out.push(dsh_gateway::RemoteAccessResource::Session {
                                        id: sid.clone(),
                                    });
                                }
                            }
                            if out.is_empty() {
                                out.push(dsh_gateway::RemoteAccessResource::Global);
                            }
                            out
                        }),
                    );
                }
            }

            // Bridge internal Cordis events to Typert `$events` (unless `api-remotes` owns forwarding) and `session/follow`.
            if !has_central_remotes {
                let gw = Arc::clone(&gateway);
                let d = ctx.on_emit("session/created", move |ev: &SessionCreatedEvent| {
                    gw.emit_remote_event(
                        "session/created",
                        json!({
                            "sessionId": ev.session.id().as_str(),
                            "createdAt": ev.session.header().created_at,
                            "cwd": ev.session.header().cwd,
                        }),
                    );
                });
                ctx.fiber().add_disposer(d);
            }
            {
                let gw = Arc::clone(&gateway);
                let tx = stream_tx.clone();
                let st_ev = Arc::clone(&state);
                let d = ctx.on_emit("session/event", move |ev: &SessionEventNotification| {
                    let sid = ev.session.id().as_str().to_string();
                    if matches!(ev.event.payload, SessionEventData::TurnEnd { .. }) {
                        let mut guard = st_ev.read_statuses.write();
                        let rec = guard.entry(sid.clone()).or_default();
                        rec.completed_turn = ev.session.last_turn_number();
                        let view = rec.view(&sid);
                        let _ = st_ev
                            .status_tx
                            .send(json!({ "type": "changed", "state": view }));
                    }
                    if !has_central_remotes {
                        gw.emit_remote_event(
                            "session/event",
                            json!({
                                "sessionId": sid,
                                "event": ev.event,
                            }),
                        );
                    }
                    let _ = tx.send(SessionStreamPayload::Event {
                        session_id: sid,
                        event: Box::new(ev.event.clone()),
                    });
                });
                ctx.fiber().add_disposer(d);
            }
            {
                let gw = Arc::clone(&gateway);
                let tx = stream_tx.clone();
                let d = ctx.on_emit("agent/status", move |ev: &AgentStatusEvent| {
                    let sid = ev.agent.id().as_str().to_string();
                    if !has_central_remotes {
                        gw.emit_remote_event(
                            "agent/status",
                            json!({
                                "sessionId": sid,
                                "status": ev.status,
                            }),
                        );
                    }
                    let _ = tx.send(SessionStreamPayload::Status {
                        session_id: sid,
                        status: ev.status,
                    });
                });
                ctx.fiber().add_disposer(d);
            }
            {
                let gw = Arc::clone(&gateway);
                let tx = stream_tx.clone();
                let st = Arc::clone(&state);
                let d = ctx.on_emit(
                    "agent/assistant-stream",
                    move |ev: &AgentAssistantStreamEvent| {
                        let sid = ev.agent.id().as_str().to_string();
                        let frame = serialize_stream_frame(&ev.frame);
                        let browser_frame =
                            st.browser_streams
                                .record(&sid, &ev.frame, log_end(ev.agent.session()));
                        if !has_central_remotes {
                            gw.emit_remote_event(
                                "agent/assistant-stream",
                                json!({
                                    "sessionId": sid,
                                    "frame": frame,
                                }),
                            );
                        }
                        let _ = tx.send(SessionStreamPayload::AssistantStream {
                            session_id: sid,
                            frame,
                            browser_frame,
                        });
                    },
                );
                ctx.fiber().add_disposer(d);
            }
            if !has_central_remotes {
                let gw = Arc::clone(&gateway);
                let d = ctx.on_emit("agent/error", move |ev: &AgentErrorEvent| {
                    gw.emit_remote_event(
                        "agent/error",
                        json!({
                            "sessionId": ev.agent.id().as_str(),
                            "turn": ev.turn,
                            "step": ev.step,
                            "error": ev.error,
                        }),
                    );
                });
                ctx.fiber().add_disposer(d);
            }

            // session/list (live + persisted cold sessions)
            {
                let ctx_c = ctx.clone();
                let st = Arc::clone(&state);
                gateway.register_rpc("session/list", move |_params| {
                    let ctx_c = ctx_c.clone();
                    let st = Arc::clone(&st);
                    Box::pin(async move {
                        let store =
                            get_service::<SessionStore>(&ctx_c, "sessions").ok_or_else(|| {
                                RpcFailure::new("unavailable", "sessions not mounted")
                            })?;
                        let ra =
                            get_service::<dsh_gateway::RemoteAccessService>(&ctx_c, "remoteAccess");
                        let titles = load_titles(&ctx_c);
                        let mut seen = HashSet::new();
                        let mut list = Vec::new();
                        for s in store.list() {
                            seen.insert(s.id().as_str().to_string());
                            let summary = session_summary_json(&s, &st, &ctx_c, &titles);
                            if session_summary_allowed(ra.as_deref(), &summary) {
                                list.push(summary);
                            }
                        }
                        if let Ok(headers) = store.list_persisted_headers().await {
                            for hdr in headers {
                                if seen.insert(hdr.id.as_str().to_string()) {
                                    let summary = cold_header_summary_json(&hdr, &ctx_c, &titles);
                                    if session_summary_allowed(ra.as_deref(), &summary) {
                                        list.push(summary);
                                    }
                                }
                            }
                        }
                        Ok(json!({ "sessions": list, "items": list }))
                    })
                });
            }

            // session/search
            {
                let ctx_c = ctx.clone();
                let st = Arc::clone(&state);
                gateway.register_rpc("session/search", move |params| {
                    let ctx_c = ctx_c.clone();
                    let st = Arc::clone(&st);
                    Box::pin(async move {
                        let query = params
                            .get("query")
                            .and_then(|v| v.as_str())
                            .unwrap_or("")
                            .to_lowercase();
                        let store =
                            get_service::<SessionStore>(&ctx_c, "sessions").ok_or_else(|| {
                                RpcFailure::new("unavailable", "sessions not mounted")
                            })?;
                        let ra =
                            get_service::<dsh_gateway::RemoteAccessService>(&ctx_c, "remoteAccess");
                        let titles = load_titles(&ctx_c);
                        let mut seen = HashSet::new();
                        let mut all = Vec::new();
                        for s in store.list() {
                            seen.insert(s.id().as_str().to_string());
                            let summary = session_summary_json(&s, &st, &ctx_c, &titles);
                            if session_summary_allowed(ra.as_deref(), &summary) {
                                all.push(summary);
                            }
                        }
                        if let Ok(headers) = store.list_persisted_headers().await {
                            for hdr in headers {
                                if seen.insert(hdr.id.as_str().to_string()) {
                                    let summary = cold_header_summary_json(&hdr, &ctx_c, &titles);
                                    if session_summary_allowed(ra.as_deref(), &summary) {
                                        all.push(summary);
                                    }
                                }
                            }
                        }
                        let matches: Vec<Value> = all
                            .into_iter()
                            .filter(|v| {
                                if query.is_empty() {
                                    return true;
                                }
                                let title = v
                                    .get("title")
                                    .and_then(|x| x.as_str())
                                    .unwrap_or("")
                                    .to_lowercase();
                                let id = v
                                    .get("sessionId")
                                    .and_then(|x| x.as_str())
                                    .unwrap_or("")
                                    .to_lowercase();
                                let cwd = v
                                    .get("cwd")
                                    .and_then(|x| x.as_str())
                                    .unwrap_or("")
                                    .to_lowercase();
                                title.contains(&query)
                                    || id.contains(&query)
                                    || cwd.contains(&query)
                            })
                            .collect();
                        Ok(json!({ "sessions": matches, "items": matches, "hasMore": false }))
                    })
                });
            }

            // session/create
            {
                let ctx_c = ctx.clone();
                let st = Arc::clone(&state);
                gateway.register_rpc("session/create", move |params| {
                    let ctx_c = ctx_c.clone();
                    let st = Arc::clone(&st);
                    Box::pin(async move {
                        let store =
                            get_service::<SessionStore>(&ctx_c, "sessions").ok_or_else(|| {
                                RpcFailure::new("unavailable", "sessions not mounted")
                            })?;
                        let agents = get_service::<AgentRegistry>(&ctx_c, "agents");
                        let default_model =
                            get_service::<AgentDefaultModelService>(&ctx_c, "agentDefaultModel");
                        let ws_reg =
                            get_service::<WorkspaceRegistryService>(&ctx_c, "workspaceRegistry");
                        let wd = get_service::<WorkingDirectoryService>(&ctx_c, "workingDirectory");

                        let cwd = if let Some(c) = params.get("cwd").and_then(|v| v.as_str()) {
                            let p = Path::new(c);
                            if !p.is_dir() {
                                return Err(RpcFailure::new(
                                    "gateway/bad-request",
                                    format!("session cwd does not exist: {c:?}"),
                                ));
                            }
                            Some(c.to_string())
                        } else if let Some(ws_id) =
                            params.get("workspaceId").and_then(|v| v.as_str())
                        {
                            ws_reg.as_ref().and_then(|r| r.get(ws_id)).map(|w| w.path)
                        } else {
                            wd.map(|w| w.fallback_root().to_string_lossy().into_owned())
                        };

                        let sid = params
                            .get("sessionId")
                            .and_then(|v| v.as_str())
                            .map(|s| SessionId::new(s.to_string()))
                            .unwrap_or_else(|| SessionId::new(random_uuid()));

                        let session = store
                            .create(
                                sid.clone(),
                                SessionHeaderMeta {
                                    cwd,
                                    ..Default::default()
                                },
                            )
                            .map_err(|e| RpcFailure::new("session_create_failed", e.to_string()))?;

                        let selection = if let (Some(p), Some(m)) = (
                            params.get("provider").and_then(|v| v.as_str()),
                            params.get("model").and_then(|v| v.as_str()),
                        ) {
                            ModelSelection {
                                provider: p.to_string(),
                                model: m.to_string(),
                                reasoning_effort: None,
                            }
                        } else if let Some(m) = params.get("model").and_then(|v| v.as_str()) {
                            let mut sel = default_model
                                .as_ref()
                                .map(|d| d.selection.clone())
                                .unwrap_or(ModelSelection {
                                    provider: "deepseek-official".to_string(),
                                    model: m.to_string(),
                                    reasoning_effort: None,
                                });
                            sel.model = m.to_string();
                            sel
                        } else {
                            default_model
                                .as_ref()
                                .map(|d| d.selection.clone())
                                .unwrap_or(ModelSelection {
                                    provider: "deepseek-official".to_string(),
                                    model: "deepseek-flash".to_string(),
                                    reasoning_effort: None,
                                })
                        };

                        st.selected_models
                            .write()
                            .insert(sid.clone(), selection.clone());
                        if let Some(ref reg) = agents {
                            reg.create(Arc::clone(&session), selection)
                                .await
                                .map_err(|e| {
                                    RpcFailure::new("agent_create_failed", e.to_string())
                                })?;
                        }

                        if let Some(title) = params.get("title").and_then(|v| v.as_str())
                            && let Some(storage) =
                                get_service::<StorageJsonService>(&ctx_c, "storage")
                        {
                            let _ = storage.modify_domain::<SessionTitlesStore, _, _>(
                                SESSION_TITLES_DOMAIN,
                                |store_titles| {
                                    store_titles
                                        .titles
                                        .insert(sid.as_str().to_string(), title.to_string());
                                    Ok(())
                                },
                            );
                            if let Some(cache) = get_service::<SessionProjectionCacheService>(
                                &ctx_c,
                                "sessionProjectionCache",
                            ) {
                                cache.set_title(sid.as_str(), title.to_string());
                            }
                        }

                        let titles = load_titles(&ctx_c);
                        Ok(session_summary_json(&session, &st, &ctx_c, &titles))
                    })
                });
            }

            // session/rename
            {
                let ctx_c = ctx.clone();
                let gw = Arc::clone(&gateway);
                gateway.register_rpc("session/rename", move |params| {
                    let ctx_c = ctx_c.clone();
                    let gw = Arc::clone(&gw);
                    Box::pin(async move {
                        let sid = require_str(&params, "sessionId")?;
                        let title = require_str(&params, "title")?;
                        let storage = get_service::<StorageJsonService>(&ctx_c, "storage")
                            .ok_or_else(|| RpcFailure::new("unavailable", "storage not mounted"))?;
                        storage
                            .modify_domain::<SessionTitlesStore, _, _>(
                                SESSION_TITLES_DOMAIN,
                                |store_titles| {
                                    store_titles.titles.insert(sid.clone(), title.clone());
                                    Ok(())
                                },
                            )
                            .map_err(|e| RpcFailure::new("storage_error", e.to_string()))?;
                        if let Some(cache) = get_service::<SessionProjectionCacheService>(
                            &ctx_c,
                            "sessionProjectionCache",
                        ) {
                            cache.set_title(&sid, title.clone());
                        }
                        gw.emit_remote_event(
                            "session/renamed",
                            json!({ "sessionId": sid, "title": title }),
                        );
                        Ok(json!({ "sessionId": sid, "title": title }))
                    })
                });
            }

            // session/fork (supports cold sessions)
            {
                let ctx_c = ctx.clone();
                let st = Arc::clone(&state);
                gateway.register_rpc("session/fork", move |params| {
                    let ctx_c = ctx_c.clone();
                    let st = Arc::clone(&st);
                    Box::pin(async move {
                        let sid = SessionId::new(require_str(&params, "sessionId")?);
                        let store =
                            get_service::<SessionStore>(&ctx_c, "sessions").ok_or_else(|| {
                                RpcFailure::new("unavailable", "sessions not mounted")
                            })?;
                        let source = resolve_session(&store, &sid).await?;
                        let mut seed = source.snapshot_events();
                        if let Some(upto) = params.get("seq").and_then(|v| v.as_u64()) {
                            seed.retain(|e| e.seq.as_u64() <= upto);
                        }
                        let new_id = SessionId::new(random_uuid());
                        let forked = store
                            .create_with_seed(
                                new_id,
                                SessionHeaderMeta {
                                    cwd: source.header().cwd.clone(),
                                    parent_session: Some(sid),
                                    is_seeded: true,
                                    ..Default::default()
                                },
                                seed,
                            )
                            .map_err(|e| RpcFailure::new("fork_failed", e.to_string()))?;
                        let titles = load_titles(&ctx_c);
                        Ok(session_summary_json(&forked, &st, &ctx_c, &titles))
                    })
                });
            }

            // session/selectModel
            {
                let ctx_c = ctx.clone();
                let st = Arc::clone(&state);
                let gw = Arc::clone(&gateway);
                gateway.register_rpc("session/selectModel", move |params| {
                    let ctx_c = ctx_c.clone();
                    let st = Arc::clone(&st);
                    let gw = Arc::clone(&gw);
                    Box::pin(async move {
                        let sid = SessionId::new(require_str(&params, "sessionId")?);
                        let model = require_str(&params, "model")?;
                        let default_provider =
                            get_service::<AgentDefaultModelService>(&ctx_c, "agentDefaultModel")
                                .map(|d| d.selection.provider.clone())
                                .unwrap_or_else(|| "deepseek-official".to_string());
                        let provider = params
                            .get("provider")
                            .and_then(|v| v.as_str())
                            .map(|s| s.to_string())
                            .unwrap_or(default_provider);
                        let selection = ModelSelection {
                            provider,
                            model,
                            reasoning_effort: None,
                        };
                        if let Some(agent) = ctx_c.get::<AgentRegistry>().and_then(|agents| agents.get(&sid)) {
                            agent.select_model(selection.clone())
                                .map_err(|err| RpcFailure::new("session/model-selection-unavailable", err.to_string()))?;
                        }
                        st.selected_models
                            .write()
                            .insert(sid.clone(), selection.clone());
                        gw.emit_remote_event(
                            "session/model-selected",
                            json!({ "sessionId": sid.as_str(), "model": selection }),
                        );
                        Ok(json!({ "sessionId": sid.as_str(), "model": selection, "selected": selection }))
                    })
                });
            }

            // session/modelCatalog
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("session/modelCatalog", move |_params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let llm = get_service::<LlmRuntime>(&ctx_c, "llm");
                        let default_model =
                            get_service::<AgentDefaultModelService>(&ctx_c, "agentDefaultModel")
                                .map(|d| d.selection.clone());
                        let providers = llm.map(|l| l.list_providers()).unwrap_or_default();
                        Ok(json!({
                            "defaultModel": default_model,
                            "providers": providers,
                        }))
                    })
                });
            }

            // session/prompt
            {
                let ctx_c = ctx.clone();
                let st = Arc::clone(&state);
                gateway.register_rpc("session/prompt", move |params| {
                    let ctx_c = ctx_c.clone();
                    let st = Arc::clone(&st);
                    Box::pin(async move {
                        let sid_str = require_str(&params, "sessionId")?;
                        let sid = SessionId::new(sid_str.clone());
                        let mut blocks: Vec<ContentBlock> = Vec::new();
                        if let Some(parts_val) = params
                            .get("content")
                            .or_else(|| params.get("parts"))
                            .and_then(|v| v.as_array())
                            && let Some(uploads) = get_service::<dsh_attachment::FileUploadService>(
                                &ctx_c,
                                "fileUploads",
                            )
                        {
                            blocks = uploads
                                .admit_prompt_parts(&sid, parts_val)
                                .map_err(|e| RpcFailure::new("invalid_params", e.to_string()))?;
                        }
                        if blocks.is_empty() {
                            let prompt = extract_prompt_text(&params)?;
                            blocks.push(ContentBlock::Text { text: prompt });
                        }

                        let store =
                            get_service::<SessionStore>(&ctx_c, "sessions").ok_or_else(|| {
                                RpcFailure::new("unavailable", "sessions not mounted")
                            })?;
                        let agents = get_service::<AgentRegistry>(&ctx_c, "agents")
                            .ok_or_else(|| RpcFailure::new("unavailable", "agents not mounted"))?;

                        let session = resolve_session(&store, &sid).await?;
                        let agent = match agents.get(&sid) {
                            Some(a) => a,
                            None => {
                                let selection = st
                                    .selected_models
                                    .read()
                                    .get(&sid)
                                    .cloned()
                                    .or_else(|| {
                                        get_service::<AgentDefaultModelService>(
                                            &ctx_c,
                                            "agentDefaultModel",
                                        )
                                        .map(|d| d.selection.clone())
                                    })
                                    .unwrap_or(ModelSelection {
                                        provider: "deepseek-official".to_string(),
                                        model: "deepseek-flash".to_string(),
                                        reasoning_effort: None,
                                    });
                                agents.create(session, selection).await.map_err(|e| {
                                    RpcFailure::new("agent_create_failed", e.to_string())
                                })?
                            }
                        };

                        let time_zone = params
                            .get("clientTimeZone")
                            .and_then(Value::as_str)
                            .map(str::to_owned);
                        let source =
                            if let Some(id) = params.get("requestId").and_then(Value::as_str) {
                                let mut source = json!({ "kind": "user", "rpcId": id });
                                if let Some(zone) = time_zone {
                                    source["clientTimeZone"] = json!(zone);
                                }
                                MessageSource::Other(source)
                            } else {
                                MessageSource::user_in_time_zone(time_zone)
                            };
                        let msg = create_user_message(blocks, source);
                        let target = params
                            .get("target")
                            .and_then(|v| v.as_str())
                            .unwrap_or("next-turn");
                        if target == "next-step" || params["mode"] == "steer" {
                            agent.steer(msg);
                        } else {
                            agent.followup(msg);
                        }

                        Ok(json!({
                            "sessionId": sid_str,
                            "status": "accepted",
                            "accepted": true,
                        }))
                    })
                });
            }

            // Current browser verb plus the previous Rust route.
            for endpoint in ["session/abort", "session/cancel"] {
                let ctx_c = ctx.clone();
                gateway.register_rpc(endpoint, move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let sid = SessionId::new(require_str(&params, "sessionId")?);
                        let keep_inbox = params
                            .get("keepInbox")
                            .and_then(|v| v.as_bool())
                            .unwrap_or(false);
                        let agents = get_service::<AgentRegistry>(&ctx_c, "agents")
                            .ok_or_else(|| RpcFailure::new("unavailable", "agents not mounted"))?;
                        if let Some(agent) = agents.get(&sid) {
                            agent.cancel_with_options(
                                dsh_session::AgentCancelCause::User,
                                keep_inbox,
                            );
                            Ok(json!({ "sessionId": sid.as_str(), "cancelled": true }))
                        } else {
                            Ok(json!({ "sessionId": sid.as_str(), "cancelled": false }))
                        }
                    })
                });
            }

            // session/state (supports cold sessions)
            {
                let ctx_c = ctx.clone();
                let st = Arc::clone(&state);
                gateway.register_rpc("session/state", move |params| {
                    let ctx_c = ctx_c.clone();
                    let st = Arc::clone(&st);
                    Box::pin(async move {
                        let sid = SessionId::new(require_str(&params, "sessionId")?);
                        let store =
                            get_service::<SessionStore>(&ctx_c, "sessions").ok_or_else(|| {
                                RpcFailure::new("unavailable", "sessions not mounted")
                            })?;
                        let session = resolve_session(&store, &sid).await?;
                        let titles = load_titles(&ctx_c);
                        Ok(session_summary_json(&session, &st, &ctx_c, &titles))
                    })
                });
            }

            // session/events (supports cold sessions)
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("session/events", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let sid = SessionId::new(require_str(&params, "sessionId")?);
                        let after_seq = params.get("afterSeq").and_then(|v| v.as_u64());
                        let store =
                            get_service::<SessionStore>(&ctx_c, "sessions").ok_or_else(|| {
                                RpcFailure::new("unavailable", "sessions not mounted")
                            })?;
                        let session = resolve_session(&store, &sid).await?;
                        let events: Vec<_> = session
                            .snapshot_events()
                            .into_iter()
                            .filter(|e| after_seq.map(|a| e.seq.as_u64() > a).unwrap_or(true))
                            .collect();
                        Ok(json!({
                            "sessionId": sid.as_str(),
                            "events": events,
                            "nextSeq": session.seq(),
                        }))
                    })
                });
            }

            // session/projections (supports cold sessions)
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("session/projections", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let sid = SessionId::new(require_str(&params, "sessionId")?);
                        let cache = get_service::<SessionProjectionCacheService>(
                            &ctx_c,
                            "sessionProjectionCache",
                        );
                        if let Some(p) = cache.and_then(|c| c.get(sid.as_str())) {
                            return Ok(serde_json::to_value(p).unwrap_or(Value::Null));
                        }
                        let store =
                            get_service::<SessionStore>(&ctx_c, "sessions").ok_or_else(|| {
                                RpcFailure::new("unavailable", "sessions not mounted")
                            })?;
                        let session = resolve_session(&store, &sid).await?;
                        let titles = load_titles(&ctx_c);
                        Ok(json!({
                            "sessionId": sid.as_str(),
                            "title": resolve_session_title(&session, &titles, None),
                            "eventCount": session.seq(),
                            "todos": fold_session_todos(&session),
                        }))
                    })
                });
            }

            // stream: session/follow (supports cold sessions + Lagged gap-free resync)
            {
                let ctx_c = ctx.clone();
                let tx = stream_tx.clone();
                let st = Arc::clone(&state);
                gateway.register_stream("session/follow", move |params, out_tx, cancel| {
                    let ctx_c = ctx_c.clone();
                    let mut rx = tx.subscribe();
                    let st = Arc::clone(&st);
                    Box::pin(async move {
                        let sid_str = crate::web_timeline::session_id(&params)?;
                        let sid = SessionId::new(sid_str.clone());
                        let after_seq = params.get("afterSeq").and_then(|v| v.as_u64());
                        let store = get_service::<SessionStore>(&ctx_c, "sessions")
                            .ok_or_else(|| RpcFailure::new("unavailable", "sessions not mounted"))?;
                        let session = resolve_session(&store, &sid).await?;

                        let mut high_water: Option<SessionSeq> = None;
                        let browser = params.get("address").is_some();
                        let opted_in = params["assistantStream"] == true;
                        let snapshot = session.snapshot_events();
                        let mut last_revision = 0;
                        if browser {
                            let cursor = snapshot.last().map_or(-1, |event| event.seq.as_u64() as i64);
                            let (records, has_more) = log_page(&snapshot, &params);
                            let mut opening = json!({
                                "type": "snapshot",
                                "header": session.header(),
                                "cursor": cursor,
                                "records": records,
                                "hasMore": has_more,
                                "projections": { "asOfSeq": cursor, "values": {} },
                            });
                            if opted_in {
                                let (revision, stream) = st.browser_streams.snapshot(&sid_str);
                                last_revision = revision;
                                opening["assistantStream"] = stream;
                            }
                            high_water = snapshot.last().map(|event| event.seq);
                            let _ = out_tx.send(opening);
                        } else {
                            for ev in snapshot {
                                if after_seq.map(|a| ev.seq.as_u64() > a).unwrap_or(true) {
                                    high_water = Some(ev.seq);
                                    let _ = out_tx.send(json!({
                                        "kind": "event",
                                        "sessionId": sid_str,
                                        "event": ev,
                                    }));
                                }
                            }
                        }

                        loop {
                            tokio::select! {
                                _ = cancel.cancelled() => break,
                                msg = rx.recv() => {
                                    match msg {
                                        Ok(SessionStreamPayload::Event { session_id, event }) if session_id == sid_str => {
                                            if high_water.map(|hw| event.seq > hw).unwrap_or(true) {
                                                high_water = Some(event.seq);
                                                if out_tx.send(json!({
                                                    "type": "event",
                                                    "kind": "event",
                                                    "sessionId": session_id,
                                                    "event": event,
                                                })).is_err() {
                                                    break;
                                                }
                                            }
                                        }
                                        Ok(SessionStreamPayload::Status { session_id, status }) if session_id == sid_str && !browser => {
                                            if out_tx.send(json!({
                                                "kind": "status",
                                                "sessionId": session_id,
                                                "status": status,
                                            })).is_err() {
                                                break;
                                            }
                                        }
                                        Ok(SessionStreamPayload::AssistantStream { session_id, frame, browser_frame }) if session_id == sid_str => {
                                            let mut frame = frame;
                                            if browser {
                                                let revision = browser_frame["revision"].as_u64().unwrap_or(0);
                                                if !opted_in || revision <= last_revision {
                                                    continue;
                                                }
                                                last_revision = revision;
                                                frame = browser_frame;
                                            }
                                            if out_tx.send(json!({
                                                "type": "assistant-stream",
                                                "kind": "assistant-stream",
                                                "sessionId": session_id,
                                                "frame": frame,
                                            })).is_err() {
                                                break;
                                            }
                                        }
                                        Ok(_) => {}
                                        Err(broadcast::error::RecvError::Lagged(skipped)) => {
                                            tracing::warn!("session/follow lagged by {skipped} frames for {sid_str}; resyncing from session log");
                                            for ev in session.snapshot_events() {
                                                if high_water.map(|hw| ev.seq > hw).unwrap_or(true) {
                                                    high_water = Some(ev.seq);
                                                    if out_tx.send(json!({
                                                        "type": "event",
                                                        "kind": "event",
                                                        "sessionId": sid_str,
                                                        "event": ev,
                                                    })).is_err() {
                                                        break;
                                                    }
                                                }
                                            }
                                        }
                                        Err(broadcast::error::RecvError::Closed) => break,
                                    }
                                }
                            }
                        }
                        Ok(())
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("session/page", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let id = SessionId::new(crate::web_timeline::session_id(&params)?);
                        let store = ctx_c.get::<SessionStore>().ok_or_else(|| {
                            RpcFailure::new("unavailable", "sessions not mounted")
                        })?;
                        let session = resolve_session(&store, &id).await?;
                        let (records, has_more) = log_page(&session.snapshot_events(), &params);
                        Ok(json!({ "records": records, "hasMore": has_more }))
                    })
                });
            }

            // session/attachment
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("session/attachment", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let id = require_str(&params, "id")?;
                        let store =
                            get_service::<dsh_attachment::AttachmentStore>(&ctx_c, "attachments")
                                .ok_or_else(|| {
                                RpcFailure::new("unavailable", "attachments not mounted")
                            })?;
                        let mime = params
                            .get("mimeType")
                            .and_then(|v| v.as_str())
                            .unwrap_or("application/octet-stream");
                        let bytes = store
                            .read_blob(&id)
                            .map_err(|e| RpcFailure::new("not_found", e.to_string()))?;
                        let b64 = base64::Engine::encode(
                            &base64::engine::general_purpose::STANDARD,
                            &bytes,
                        );
                        Ok(json!({ "id": id, "data": b64, "mimeType": mime }))
                    })
                });
            }

            // session/answer
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("session/answer", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let id = params
                            .get("questionId")
                            .or_else(|| params.get("id"))
                            .and_then(|v| v.as_str())
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .ok_or_else(|| RpcFailure::new("invalid_params", "missing questionId"))?
                            .to_string();
                        let answers: Vec<dsh_interaction::UserQuestionAnswer> =
                            if let Some(arr) = params.get("answers") {
                                serde_json::from_value(arr.clone())
                                    .map_err(|e| RpcFailure::new("invalid_params", e.to_string()))?
                            } else if let Some(single) = params.get("answer") {
                                vec![serde_json::from_value(single.clone()).map_err(|e| {
                                    RpcFailure::new("invalid_params", e.to_string())
                                })?]
                            } else {
                                Vec::new()
                            };
                        let uq = get_service::<dsh_interaction::UserQuestionsService>(
                            &ctx_c,
                            "userQuestions",
                        )
                        .ok_or_else(|| {
                            RpcFailure::new("unavailable", "userQuestions not mounted")
                        })?;
                        let resolved = uq.answer(&id, answers);
                        Ok(json!({ "questionId": id, "resolved": resolved }))
                    })
                });
            }

            // session/control stream (baseline + live projection frames)
            {
                let ctx_c = ctx.clone();
                gateway.register_stream("session/control", move |_params, out_tx, cancel| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let store =
                            get_service::<SessionStore>(&ctx_c, "sessions").ok_or_else(|| {
                                RpcFailure::new("unavailable", "sessions not mounted")
                            })?;
                        let ra =
                            get_service::<dsh_gateway::RemoteAccessService>(&ctx_c, "remoteAccess");
                        let proj_reg =
                            get_service::<SessionProjectionRegistry>(&ctx_c, "sessionProjections");
                        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Value>();
                        let ra_c = ra.clone();
                        let disposer = ctx_c.on_emit(
                            "session-projection/changed",
                            move |n: &ProjectionChangeNotification| {
                                let sid = n.session_id.as_str();
                                if let Some(ref access) = ra_c
                                    && !access.allows(&dsh_gateway::RemoteAccessResource::Session {
                                        id: sid.to_string(),
                                    })
                                {
                                    return;
                                }
                                let _ = tx.send(json!({
                                    "type": "projection",
                                    "sessionId": sid,
                                    "seq": n.seq,
                                    "changes": { n.key.clone(): n.value.clone() },
                                }));
                            },
                        );

                        let mut projections = serde_json::Map::new();
                        for sess in store.list() {
                            let sid = sess.id().as_str().to_string();
                            if let Some(ref access) = ra
                                && !access.allows(&dsh_gateway::RemoteAccessResource::Session {
                                    id: sid.clone(),
                                })
                            {
                                continue;
                            }
                            let block = if let Some(ref reg) = proj_reg {
                                let snap = reg.snapshot(&sess, None);
                                json!({ "asOfSeq": snap.as_of_seq, "values": snap.values })
                            } else {
                                json!({ "asOfSeq": sess.seq(), "values": {} })
                            };
                            projections.insert(sid, block);
                        }
                        if out_tx
                            .send(json!({
                                "type": "baseline",
                                "value": { "projections": projections },
                            }))
                            .is_err()
                        {
                            disposer.dispose();
                            return Ok(());
                        }

                        loop {
                            tokio::select! {
                                _ = cancel.cancelled() => break,
                                msg = rx.recv() => {
                                    match msg {
                                        Some(frame) => {
                                            if out_tx.send(frame).is_err() {
                                                break;
                                            }
                                        }
                                        None => break,
                                    }
                                }
                            }
                        }
                        disposer.dispose();
                        Ok(())
                    })
                });
            }

            // sessionStatus/follow & sessionStatus/mark
            {
                let ctx_c = ctx.clone();
                let st = Arc::clone(&state);
                gateway.register_stream("sessionStatus/follow", move |_params, out_tx, cancel| {
                    let ctx_c = ctx_c.clone();
                    let st = Arc::clone(&st);
                    Box::pin(async move {
                        let ra =
                            get_service::<dsh_gateway::RemoteAccessService>(&ctx_c, "remoteAccess");
                        let mut rx = st.status_tx.subscribe();
                        let items: Vec<Value> = st
                            .read_statuses
                            .read()
                            .iter()
                            .filter(|(sid, _)| {
                                ra.as_ref().is_none_or(|a| {
                                    a.allows(&dsh_gateway::RemoteAccessResource::Session {
                                        id: (*sid).clone(),
                                    })
                                })
                            })
                            .map(|(sid, rec)| rec.view(sid))
                            .collect();
                        if out_tx
                            .send(json!({ "type": "baseline", "items": items }))
                            .is_err()
                        {
                            return Ok(());
                        }
                        loop {
                            tokio::select! {
                                _ = cancel.cancelled() => break,
                                msg = rx.recv() => {
                                    match msg {
                                        Ok(frame) => {
                                            if out_tx.send(frame).is_err() {
                                                break;
                                            }
                                        }
                                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                                        Err(broadcast::error::RecvError::Closed) => break,
                                    }
                                }
                            }
                        }
                        Ok(())
                    })
                });
            }

            {
                let st = Arc::clone(&state);
                gateway.register_rpc("sessionStatus/mark", move |params| {
                    let st = Arc::clone(&st);
                    Box::pin(async move {
                        let args = params.get("args").and_then(|v| v.as_array());
                        let sid = params
                            .get("sessionId")
                            .or_else(|| args.and_then(|a| a.first()))
                            .and_then(|v| v.as_str())
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .ok_or_else(|| RpcFailure::new("invalid_params", "missing sessionId"))?
                            .to_string();
                        let action = params
                            .get("action")
                            .or_else(|| args.and_then(|a| a.get(1)))
                            .and_then(|v| v.as_str())
                            .unwrap_or("read");
                        let view = {
                            let mut guard = st.read_statuses.write();
                            let rec = guard.entry(sid.clone()).or_default();
                            if action == "unread" {
                                rec.manual_unread = true;
                            } else {
                                rec.manual_unread = false;
                                rec.read_turn = rec.completed_turn;
                            }
                            rec.view(&sid)
                        };
                        let _ = st
                            .status_tx
                            .send(json!({ "type": "changed", "state": view }));
                        Ok(Value::Null)
                    })
                });
            }

            // Peripheral session/* endpoints aligned with @deepseek-ai/dsh-api-session-controller
            {
                gateway.register_rpc("session/initializeDefaultModel", move |_| {
                    Box::pin(async move { Ok(Value::Null) })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("session/canOpenWorkspacePath", move |_| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let has_opener =
                            get_service::<OpenInAppService>(&ctx_c, "openInApp").is_some();
                        Ok(Value::Bool(
                            has_opener
                                || cfg!(any(
                                    target_os = "windows",
                                    target_os = "macos",
                                    target_os = "linux"
                                )),
                        ))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("session/openWorkspacePath", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let raw_path = params
                            .get("path")
                            .or_else(|| params.pointer("/request/path"))
                            .and_then(|v| v.as_str())
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .ok_or_else(|| {
                                RpcFailure::new(
                                    "gateway/bad-request",
                                    "A non-empty file path is required",
                                )
                            })?;
                        let root =
                            get_service::<WorkingDirectoryService>(&ctx_c, "workingDirectory")
                                .map(|w| w.fallback_root())
                                .unwrap_or_else(|| std::env::current_dir().unwrap_or_default());
                        let norm = lexical_normalize(Path::new(raw_path));
                        if norm.as_os_str().is_empty() || !norm.exists() {
                            return Err(RpcFailure::new(
                                "gateway/bad-request",
                                "Path has no verified Host path",
                            ));
                        }
                        let _ = root;
                        Ok(json!({ "opened": false }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("session/workspacePathApplications", move |_| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let apps: Vec<Value> = get_service::<OpenInAppService>(&ctx_c, "openInApp")
                            .map(|svc| {
                                svc.probe_all()
                                    .into_iter()
                                    .map(|(id, app)| {
                                        json!({
                                            "id": id,
                                            "name": app.label,
                                            "label": app.label,
                                            "command": app.command,
                                            "available": true,
                                        })
                                    })
                                    .collect()
                            })
                            .unwrap_or_default();
                        Ok(Value::Array(apps))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("session/updateQueue", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let sid = SessionId::new(require_str(&params, "sessionId")?);
                        let store =
                            get_service::<SessionStore>(&ctx_c, "sessions").ok_or_else(|| {
                                RpcFailure::new("unavailable", "sessions not mounted")
                            })?;
                        let _ = resolve_session(&store, &sid).await?;
                        Ok(json!({ "sessionId": sid.as_str(), "queue": [] }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                let st = Arc::clone(&state);
                gateway.register_rpc("session/wait", move |params| {
                    let ctx_c = ctx_c.clone();
                    let st = Arc::clone(&st);
                    Box::pin(async move {
                        let sid = SessionId::new(require_str(&params, "sessionId")?);
                        let store = get_service::<SessionStore>(&ctx_c, "sessions")
                            .ok_or_else(|| RpcFailure::new("unavailable", "sessions not mounted"))?;
                        let session = resolve_session(&store, &sid).await?;
                        let timeout_ms = params
                            .get("timeoutMs")
                            .and_then(|v| v.as_u64())
                            .unwrap_or(5_000)
                            .min(30_000);
                        let agent_opt = get_service::<AgentRegistry>(&ctx_c, "agents")
                            .and_then(|agents| agents.get(&sid));
                        let reason = if let Some(agent) = agent_opt {
                            if tokio::time::timeout(Duration::from_millis(timeout_ms), agent.when_idle())
                                .await
                                .is_ok()
                            {
                                "idle"
                            } else {
                                "timeout"
                            }
                        } else {
                            "idle"
                        };
                        let titles = load_titles(&ctx_c);
                        let state_val = session_summary_json(&session, &st, &ctx_c, &titles);
                        let (records, has_more) = log_page(&session.snapshot_events(), &params);
                        Ok(json!({
                            "reason": reason,
                            "state": {
                                "cursor": session.seq(),
                                "active": false,
                                "running": state_val.get("status").and_then(|v| v.as_str()) == Some("running"),
                                "queue": [],
                                "pendingInput": [],
                                "summary": state_val,
                            },
                            "output": {
                                "records": records,
                                "hasMore": has_more,
                            },
                        }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                let tx = stream_tx.clone();
                gateway.register_stream("session/observeEvent", move |params, out_tx, cancel| {
                    let ctx_c = ctx_c.clone();
                    let mut rx = tx.subscribe();
                    Box::pin(async move {
                        let sid_str = crate::web_timeline::session_id(&params)?;
                        let sid = SessionId::new(sid_str.clone());
                        let store = get_service::<SessionStore>(&ctx_c, "sessions")
                            .ok_or_else(|| RpcFailure::new("unavailable", "sessions not mounted"))?;
                        let session = resolve_session(&store, &sid).await?;
                        if out_tx
                            .send(json!({ "type": "ready", "seq": session.seq() }))
                            .is_err()
                        {
                            return Ok(());
                        }
                        loop {
                            tokio::select! {
                                _ = cancel.cancelled() => break,
                                msg = rx.recv() => {
                                    match msg {
                                        Ok(SessionStreamPayload::Event { session_id, event }) if session_id == sid_str => {
                                            if out_tx.send(json!({ "type": "event", "event": event })).is_err() {
                                                break;
                                            }
                                        }
                                        Ok(_) => {}
                                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                                        Err(broadcast::error::RecvError::Closed) => break,
                                    }
                                }
                            }
                        }
                        Ok(())
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_stream(
                    "session/observeProjections",
                    move |params, out_tx, cancel| {
                        let ctx_c = ctx_c.clone();
                        Box::pin(async move {
                            let sid_str = crate::web_timeline::session_id(&params)?;
                            let sid = SessionId::new(sid_str.clone());
                            let store = get_service::<SessionStore>(&ctx_c, "sessions")
                                .ok_or_else(|| {
                                    RpcFailure::new("unavailable", "sessions not mounted")
                                })?;
                            let session = resolve_session(&store, &sid).await?;
                            let proj_reg = get_service::<SessionProjectionRegistry>(
                                &ctx_c,
                                "sessionProjections",
                            );
                            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Value>();
                            let target_sid = sid_str.clone();
                            let disposer = ctx_c.on_emit(
                                "session-projection/changed",
                                move |n: &ProjectionChangeNotification| {
                                    if n.session_id.as_str() == target_sid {
                                        let _ = tx.send(json!({
                                            "type": "projection",
                                            "sessionId": target_sid,
                                            "seq": n.seq,
                                            "changes": { n.key.clone(): n.value.clone() },
                                        }));
                                    }
                                },
                            );
                            let baseline = if let Some(ref reg) = proj_reg {
                                let snap = reg.snapshot(&session, None);
                                json!({ "type": "baseline", "asOfSeq": snap.as_of_seq, "values": snap.values })
                            } else {
                                json!({ "type": "baseline", "asOfSeq": session.seq(), "values": {} })
                            };
                            if out_tx.send(baseline).is_err() {
                                disposer.dispose();
                                return Ok(());
                            }
                            loop {
                                tokio::select! {
                                    _ = cancel.cancelled() => break,
                                    msg = rx.recv() => {
                                        match msg {
                                            Some(frame) => {
                                                if out_tx.send(frame).is_err() {
                                                    break;
                                                }
                                            }
                                            None => break,
                                        }
                                    }
                                }
                            }
                            disposer.dispose();
                            Ok(())
                        })
                    },
                );
            }

            {
                let ctx_c = ctx.clone();
                let tx = stream_tx.clone();
                let st = Arc::clone(&state);
                gateway.register_stream("session/observeState", move |params, out_tx, cancel| {
                    let ctx_c = ctx_c.clone();
                    let mut rx = tx.subscribe();
                    let st = Arc::clone(&st);
                    Box::pin(async move {
                        let sid_str = crate::web_timeline::session_id(&params)?;
                        let sid = SessionId::new(sid_str.clone());
                        let store = get_service::<SessionStore>(&ctx_c, "sessions")
                            .ok_or_else(|| RpcFailure::new("unavailable", "sessions not mounted"))?;
                        let session = resolve_session(&store, &sid).await?;
                        let state_payload = |sess: &Session, status_override: Option<AgentStatus>| {
                            let titles = load_titles(&ctx_c);
                            let summary = session_summary_json(sess, &st, &ctx_c, &titles);
                            let running = status_override
                                .map(|s| s != AgentStatus::Idle)
                                .unwrap_or_else(|| {
                                    summary.get("status").and_then(|v| v.as_str())
                                        == Some("running")
                                });
                            json!({
                                "cursor": sess.seq(),
                                "active": true,
                                "running": running,
                                "queue": [],
                                "pendingInput": [],
                            })
                        };
                        if out_tx.send(state_payload(&session, None)).is_err() {
                            return Ok(());
                        }
                        loop {
                            tokio::select! {
                                _ = cancel.cancelled() => break,
                                msg = rx.recv() => {
                                    match msg {
                                        Ok(SessionStreamPayload::Status { session_id, status }) if session_id == sid_str => {
                                            if out_tx.send(state_payload(&session, Some(status))).is_err() {
                                                break;
                                            }
                                        }
                                        Ok(SessionStreamPayload::Event { session_id, .. }) if session_id == sid_str => {
                                            if out_tx.send(state_payload(&session, None)).is_err() {
                                                break;
                                            }
                                        }
                                        Ok(_) => {}
                                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                                        Err(broadcast::error::RecvError::Closed) => break,
                                    }
                                }
                            }
                        }
                        Ok(())
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                let st = Arc::clone(&state);
                gateway.register_rpc("sessionReferenceResolver/candidates", move |params| {
                    let ctx_c = ctx_c.clone();
                    let st = Arc::clone(&st);
                    Box::pin(async move {
                        let query = params
                            .get("query")
                            .or_else(|| params.get("args").and_then(|a| a.get(0)))
                            .and_then(|v| v.as_str())
                            .unwrap_or("")
                            .trim()
                            .to_lowercase();
                        let store =
                            get_service::<SessionStore>(&ctx_c, "sessions").ok_or_else(|| {
                                RpcFailure::new("unavailable", "sessions not mounted")
                            })?;
                        let ra =
                            get_service::<dsh_gateway::RemoteAccessService>(&ctx_c, "remoteAccess");
                        let titles = load_titles(&ctx_c);
                        let mut seen = HashSet::new();
                        let mut items = Vec::new();
                        for s in store.list() {
                            seen.insert(s.id().as_str().to_string());
                            let summary = session_summary_json(&s, &st, &ctx_c, &titles);
                            if session_summary_allowed(ra.as_deref(), &summary) {
                                items.push(summary);
                            }
                        }
                        if let Ok(headers) = store.list_persisted_headers().await {
                            for hdr in headers {
                                if seen.insert(hdr.id.as_str().to_string()) {
                                    let summary = cold_header_summary_json(&hdr, &ctx_c, &titles);
                                    if session_summary_allowed(ra.as_deref(), &summary) {
                                        items.push(summary);
                                    }
                                }
                            }
                        }
                        let filtered: Vec<Value> = items
                            .into_iter()
                            .filter(|v| {
                                if query.is_empty() {
                                    return true;
                                }
                                let title = v
                                    .get("title")
                                    .and_then(|x| x.as_str())
                                    .unwrap_or("")
                                    .to_lowercase();
                                let id = v
                                    .get("sessionId")
                                    .and_then(|x| x.as_str())
                                    .unwrap_or("")
                                    .to_lowercase();
                                title.contains(&query) || id.contains(&query)
                            })
                            .take(20)
                            .collect();
                        Ok(Value::Array(filtered))
                    })
                });
            }

            Ok(())
        })
    }
}

fn session_summary_allowed(ra: Option<&dsh_gateway::RemoteAccessService>, summary: &Value) -> bool {
    let Some(ra) = ra else {
        return true;
    };
    if let Some(ws_id) = summary.get("workspaceId").and_then(|v| v.as_str())
        && ra.allows(&dsh_gateway::RemoteAccessResource::Workspace {
            id: ws_id.to_string(),
        })
    {
        return true;
    }
    if let Some(sid) = summary.get("sessionId").and_then(|v| v.as_str())
        && ra.allows(&dsh_gateway::RemoteAccessResource::Session {
            id: sid.to_string(),
        })
    {
        return true;
    }
    ra.allows(&dsh_gateway::RemoteAccessResource::Global)
}
