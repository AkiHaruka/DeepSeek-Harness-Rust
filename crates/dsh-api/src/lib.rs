//! Typert RPC and Stream controllers (`session/*`, `workspace/*`,
//! `settings/*`, `jobs/*`, `workspace-files/*`) bridged to `dsh-gateway`.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use dsh_agent::{
    AgentAssistantStreamEvent, AgentDefaultModelService, AgentErrorEvent, AgentRegistry,
    AgentStatus, AgentStatusEvent, AssistantStreamFrame, ModelSelection,
};
use dsh_context::{fold_session_todos, PlanModeController};
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::{RpcFailure, TypertGatewayService};
use dsh_llm::{create_user_message, ContentBlock, LlmRuntime, MessageSource};
use dsh_sandbox::{lexical_normalize, WorkingDirectoryService};
use dsh_session::{
    Session, SessionCreatedEvent, SessionEventData, SessionEventNotification, SessionHeaderMeta,
    SessionStore,
};
use dsh_storage::{SessionProjectionCacheService, StorageJsonService, WorkspaceRegistryService};
use dsh_subprocess::{JobStatus, JobsService};
use dsh_util::{random_uuid, SessionId, SessionSeq};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::broadcast;

trait ContextExt {
    fn get_named_as<T: Send + Sync + 'static>(&self, name: &str) -> Option<Arc<T>>;
}

impl ContextExt for Context {
    fn get_named_as<T: Send + Sync + 'static>(&self, name: &str) -> Option<Arc<T>> {
        self.get_named(name).and_then(|any| any.downcast::<T>().ok())
    }
}

const SETTINGS_DOMAIN: &str = "settings";
const SESSION_TITLES_DOMAIN: &str = "session-titles";
const MAX_READ_BYTES: usize = 256 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct StoredSettings {
    revision: u64,
    #[serde(default)]
    values: serde_json::Map<String, Value>,
}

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
    },
}

#[derive(Default)]
struct SessionControllerState {
    selected_models: RwLock<HashMap<SessionId, ModelSelection>>,
}

fn require_gateway(ctx: &Context) -> anyhow::Result<Arc<TypertGatewayService>> {
    ctx.get_named_as::<TypertGatewayService>("typertGateway")
        .ok_or_else(|| anyhow::anyhow!("typertGateway service not mounted (mount api-gateway first)"))
}

fn require_str(params: &Value, key: &str) -> Result<String, RpcFailure> {
    params
        .get(key)
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| RpcFailure::new("invalid_params", format!("missing non-empty field {key:?}")))
}

fn serialize_stream_frame(frame: &AssistantStreamFrame) -> Value {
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
    format!("Session {}", &session.id().as_str()[..session.id().as_str().len().min(8)])
}

fn session_summary_json(
    session: &Session,
    state: &SessionControllerState,
    ctx: &Context,
    titles: &HashMap<String, String>,
) -> Value {
    let agents = ctx.get_named_as::<AgentRegistry>("agents");
    let default_model = ctx.get_named_as::<AgentDefaultModelService>("agentDefaultModel");
    let cache = ctx.get_named_as::<SessionProjectionCacheService>("sessionProjectionCache");
    let plan_mode = ctx.get_named_as::<PlanModeController>("planMode");
    let workspaces = ctx.get_named_as::<WorkspaceRegistryService>("workspaceRegistry");

    let status = agents
        .as_ref()
        .and_then(|a| a.get(session.id()))
        .map(|a| a.status())
        .unwrap_or(AgentStatus::Idle);

    let model = state
        .selected_models
        .read()
        .get(session.id())
        .cloned()
        .or_else(|| default_model.map(|d| d.selection.clone()));

    let mut archived = false;
    let mut pinned = false;
    let mut workspace_id: Option<String> = None;
    if let Some(ref ws_reg) = workspaces {
        for ws in ws_reg.list() {
            if let Some(cwd) = session.header().cwd.as_deref()
                && ws.path == cwd
            {
                workspace_id = Some(ws.id.clone());
            }
            if ws.archived_session_ids.iter().any(|s| s == session.id().as_str()) {
                archived = true;
                workspace_id = Some(ws.id.clone());
            }
            if ws.pinned_session_ids.iter().any(|s| s == session.id().as_str()) {
                pinned = true;
                workspace_id = Some(ws.id.clone());
            }
        }
    }

    let todos = fold_session_todos(session);
    json!({
        "sessionId": session.id().as_str(),
        "createdAt": session.header().created_at,
        "cwd": session.header().cwd,
        "parentSession": session.header().parent_session.as_ref().map(|p| p.as_str()),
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

fn load_titles(ctx: &Context) -> HashMap<String, String> {
    ctx.get_named_as::<StorageJsonService>("storage")
        .and_then(|s| s.read_domain::<SessionTitlesStore>(SESSION_TITLES_DOMAIN).ok().flatten())
        .map(|t| t.titles)
        .unwrap_or_default()
}

pub struct SessionControllerPlugin;

impl Plugin for SessionControllerPlugin {
    fn name(&self) -> &'static str {
        "session-controller"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        _config: Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let gateway = require_gateway(ctx)?;
            let state = Arc::new(SessionControllerState::default());
            let (stream_tx, _) = broadcast::channel::<SessionStreamPayload>(512);

            // Bridge internal Cordis events to Typert `$events` and `session/follow`.
            {
                let gw = Arc::clone(&gateway);
                ctx.on_emit("session/created", move |ev: &SessionCreatedEvent| {
                    gw.emit_remote_event(
                        "session/created",
                        json!({
                            "sessionId": ev.session.id().as_str(),
                            "createdAt": ev.session.header().created_at,
                            "cwd": ev.session.header().cwd,
                        }),
                    );
                });
            }
            {
                let gw = Arc::clone(&gateway);
                let tx = stream_tx.clone();
                ctx.on_emit("session/event", move |ev: &SessionEventNotification| {
                    let sid = ev.session.id().as_str().to_string();
                    gw.emit_remote_event(
                        "session/event",
                        json!({
                            "sessionId": sid,
                            "event": ev.event,
                        }),
                    );
                    let _ = tx.send(SessionStreamPayload::Event {
                        session_id: sid,
                        event: Box::new(ev.event.clone()),
                    });
                });
            }
            {
                let gw = Arc::clone(&gateway);
                let tx = stream_tx.clone();
                ctx.on_emit("agent/status", move |ev: &AgentStatusEvent| {
                    let sid = ev.agent.id().as_str().to_string();
                    gw.emit_remote_event(
                        "agent/status",
                        json!({
                            "sessionId": sid,
                            "status": ev.status,
                        }),
                    );
                    let _ = tx.send(SessionStreamPayload::Status {
                        session_id: sid,
                        status: ev.status,
                    });
                });
            }
            {
                let gw = Arc::clone(&gateway);
                let tx = stream_tx.clone();
                ctx.on_emit("agent/assistant-stream", move |ev: &AgentAssistantStreamEvent| {
                    let sid = ev.agent.id().as_str().to_string();
                    let frame = serialize_stream_frame(&ev.frame);
                    gw.emit_remote_event(
                        "agent/assistant-stream",
                        json!({
                            "sessionId": sid,
                            "frame": frame,
                        }),
                    );
                    let _ = tx.send(SessionStreamPayload::AssistantStream {
                        session_id: sid,
                        frame,
                    });
                });
            }
            {
                let gw = Arc::clone(&gateway);
                ctx.on_emit("agent/error", move |ev: &AgentErrorEvent| {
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
            }

            // session/list
            {
                let ctx_c = ctx.clone();
                let st = Arc::clone(&state);
                gateway.register_rpc("session/list", move |_params| {
                    let ctx_c = ctx_c.clone();
                    let st = Arc::clone(&st);
                    Box::pin(async move {
                        let store = ctx_c
                            .get_named_as::<SessionStore>("sessions")
                            .ok_or_else(|| RpcFailure::new("unavailable", "sessions not mounted"))?;
                        let titles = load_titles(&ctx_c);
                        let list: Vec<Value> = store
                            .list()
                            .into_iter()
                            .map(|s| session_summary_json(&s, &st, &ctx_c, &titles))
                            .collect();
                        Ok(json!({ "sessions": list }))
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
                        let store = ctx_c
                            .get_named_as::<SessionStore>("sessions")
                            .ok_or_else(|| RpcFailure::new("unavailable", "sessions not mounted"))?;
                        let titles = load_titles(&ctx_c);
                        let matches: Vec<Value> = store
                            .list()
                            .into_iter()
                            .map(|s| session_summary_json(&s, &st, &ctx_c, &titles))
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
                                title.contains(&query) || id.contains(&query) || cwd.contains(&query)
                            })
                            .collect();
                        Ok(json!({ "sessions": matches }))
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
                        let store = ctx_c
                            .get_named_as::<SessionStore>("sessions")
                            .ok_or_else(|| RpcFailure::new("unavailable", "sessions not mounted"))?;
                        let agents = ctx_c.get_named_as::<AgentRegistry>("agents");
                        let default_model = ctx_c.get_named_as::<AgentDefaultModelService>("agentDefaultModel");
                        let ws_reg = ctx_c.get_named_as::<WorkspaceRegistryService>("workspaceRegistry");
                        let wd = ctx_c.get_named_as::<WorkingDirectoryService>("workingDirectory");

                        let cwd = if let Some(c) = params.get("cwd").and_then(|v| v.as_str()) {
                            Some(c.to_string())
                        } else if let Some(ws_id) = params.get("workspaceId").and_then(|v| v.as_str()) {
                            ws_reg
                                .as_ref()
                                .and_then(|r| r.get(ws_id))
                                .map(|w| w.path)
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
                                    origin: Some("web".to_string()),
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

                        st.selected_models.write().insert(sid.clone(), selection.clone());
                        if let Some(ref reg) = agents {
                            let _ = reg.create(Arc::clone(&session), selection).await;
                        }

                        if let Some(title) = params.get("title").and_then(|v| v.as_str())
                            && let Some(storage) = ctx_c.get_named_as::<StorageJsonService>("storage")
                        {
                            let mut store_titles = storage
                                .read_domain::<SessionTitlesStore>(SESSION_TITLES_DOMAIN)
                                .ok()
                                .flatten()
                                .unwrap_or_default();
                            store_titles.titles.insert(sid.as_str().to_string(), title.to_string());
                            let _ = storage.write_domain(SESSION_TITLES_DOMAIN, &store_titles);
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
                        let storage = ctx_c
                            .get_named_as::<StorageJsonService>("storage")
                            .ok_or_else(|| RpcFailure::new("unavailable", "storage not mounted"))?;
                        let mut store_titles = storage
                            .read_domain::<SessionTitlesStore>(SESSION_TITLES_DOMAIN)
                            .map_err(|e| RpcFailure::new("storage_error", e.to_string()))?
                            .unwrap_or_default();
                        store_titles.titles.insert(sid.clone(), title.clone());
                        storage
                            .write_domain(SESSION_TITLES_DOMAIN, &store_titles)
                            .map_err(|e| RpcFailure::new("storage_error", e.to_string()))?;
                        gw.emit_remote_event(
                            "session/renamed",
                            json!({ "sessionId": sid, "title": title }),
                        );
                        Ok(json!({ "sessionId": sid, "title": title }))
                    })
                });
            }

            // session/fork
            {
                let ctx_c = ctx.clone();
                let st = Arc::clone(&state);
                gateway.register_rpc("session/fork", move |params| {
                    let ctx_c = ctx_c.clone();
                    let st = Arc::clone(&st);
                    Box::pin(async move {
                        let sid = SessionId::new(require_str(&params, "sessionId")?);
                        let store = ctx_c
                            .get_named_as::<SessionStore>("sessions")
                            .ok_or_else(|| RpcFailure::new("unavailable", "sessions not mounted"))?;
                        let source = store
                            .get(&sid)
                            .ok_or_else(|| RpcFailure::new("not_found", "session not found"))?;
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
                                    origin: Some("web-fork".to_string()),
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
                        let default_provider = ctx_c
                            .get_named_as::<AgentDefaultModelService>("agentDefaultModel")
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
                        st.selected_models.write().insert(sid.clone(), selection.clone());
                        gw.emit_remote_event(
                            "session/model-selected",
                            json!({ "sessionId": sid.as_str(), "model": selection }),
                        );
                        Ok(json!({ "sessionId": sid.as_str(), "model": selection }))
                    })
                });
            }

            // session/modelCatalog
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("session/modelCatalog", move |_params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let llm = ctx_c.get_named_as::<LlmRuntime>("llm");
                        let default_model = ctx_c
                            .get_named_as::<AgentDefaultModelService>("agentDefaultModel")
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
                        let prompt = params
                            .get("prompt")
                            .or_else(|| params.get("text"))
                            .and_then(|v| v.as_str())
                            .map(|s| s.to_string())
                            .ok_or_else(|| RpcFailure::new("invalid_params", "missing prompt text"))?;

                        let store = ctx_c
                            .get_named_as::<SessionStore>("sessions")
                            .ok_or_else(|| RpcFailure::new("unavailable", "sessions not mounted"))?;
                        let agents = ctx_c
                            .get_named_as::<AgentRegistry>("agents")
                            .ok_or_else(|| RpcFailure::new("unavailable", "agents not mounted"))?;

                        let session = match store.get(&sid) {
                            Some(s) => s,
                            None => store
                                .resume(&sid, None)
                                .await
                                .map_err(|e| RpcFailure::new("not_found", e.to_string()))?,
                        };

                        let agent = match agents.get(&sid) {
                            Some(a) => a,
                            None => {
                                let selection = st
                                    .selected_models
                                    .read()
                                    .get(&sid)
                                    .cloned()
                                    .or_else(|| {
                                        ctx_c
                                            .get_named_as::<AgentDefaultModelService>("agentDefaultModel")
                                            .map(|d| d.selection.clone())
                                    })
                                    .unwrap_or(ModelSelection {
                                        provider: "deepseek-official".to_string(),
                                        model: "deepseek-flash".to_string(),
                                        reasoning_effort: None,
                                    });
                                agents
                                    .create(session, selection)
                                    .await
                                    .map_err(|e| RpcFailure::new("agent_create_failed", e.to_string()))?
                            }
                        };

                        let msg = create_user_message(
                            vec![ContentBlock::Text { text: prompt }],
                            MessageSource::User,
                        );
                        let target = params
                            .get("target")
                            .and_then(|v| v.as_str())
                            .unwrap_or("next-turn");
                        if target == "next-step" {
                            agent.steer(msg);
                        } else {
                            agent.followup(msg);
                        }

                        Ok(json!({
                            "sessionId": sid_str,
                            "status": "accepted",
                        }))
                    })
                });
            }

            // session/cancel
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("session/cancel", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let sid = SessionId::new(require_str(&params, "sessionId")?);
                        let keep_inbox = params
                            .get("keepInbox")
                            .and_then(|v| v.as_bool())
                            .unwrap_or(false);
                        let agents = ctx_c
                            .get_named_as::<AgentRegistry>("agents")
                            .ok_or_else(|| RpcFailure::new("unavailable", "agents not mounted"))?;
                        if let Some(agent) = agents.get(&sid) {
                            agent.cancel_with_options(dsh_session::AgentCancelCause::User, keep_inbox);
                            Ok(json!({ "sessionId": sid.as_str(), "cancelled": true }))
                        } else {
                            Ok(json!({ "sessionId": sid.as_str(), "cancelled": false }))
                        }
                    })
                });
            }

            // session/state
            {
                let ctx_c = ctx.clone();
                let st = Arc::clone(&state);
                gateway.register_rpc("session/state", move |params| {
                    let ctx_c = ctx_c.clone();
                    let st = Arc::clone(&st);
                    Box::pin(async move {
                        let sid = SessionId::new(require_str(&params, "sessionId")?);
                        let store = ctx_c
                            .get_named_as::<SessionStore>("sessions")
                            .ok_or_else(|| RpcFailure::new("unavailable", "sessions not mounted"))?;
                        let session = store
                            .get(&sid)
                            .ok_or_else(|| RpcFailure::new("not_found", "session not found"))?;
                        let titles = load_titles(&ctx_c);
                        Ok(session_summary_json(&session, &st, &ctx_c, &titles))
                    })
                });
            }

            // session/events
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("session/events", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let sid = SessionId::new(require_str(&params, "sessionId")?);
                        let after_seq = params.get("afterSeq").and_then(|v| v.as_u64());
                        let store = ctx_c
                            .get_named_as::<SessionStore>("sessions")
                            .ok_or_else(|| RpcFailure::new("unavailable", "sessions not mounted"))?;
                        let session = store
                            .get(&sid)
                            .ok_or_else(|| RpcFailure::new("not_found", "session not found"))?;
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

            // session/projections
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("session/projections", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let sid = SessionId::new(require_str(&params, "sessionId")?);
                        let cache = ctx_c.get_named_as::<SessionProjectionCacheService>("sessionProjectionCache");
                        if let Some(p) = cache.and_then(|c| c.get(sid.as_str())) {
                            return Ok(serde_json::to_value(p).unwrap_or(Value::Null));
                        }
                        let store = ctx_c
                            .get_named_as::<SessionStore>("sessions")
                            .ok_or_else(|| RpcFailure::new("unavailable", "sessions not mounted"))?;
                        let session = store
                            .get(&sid)
                            .ok_or_else(|| RpcFailure::new("not_found", "session not found"))?;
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

            // stream: session/follow
            {
                let ctx_c = ctx.clone();
                let tx = stream_tx.clone();
                gateway.register_stream("session/follow", move |params, out_tx, cancel| {
                    let ctx_c = ctx_c.clone();
                    let mut rx = tx.subscribe();
                    Box::pin(async move {
                        let sid_str = require_str(&params, "sessionId")?;
                        let sid = SessionId::new(sid_str.clone());
                        let after_seq = params.get("afterSeq").and_then(|v| v.as_u64());
                        let store = ctx_c
                            .get_named_as::<SessionStore>("sessions")
                            .ok_or_else(|| RpcFailure::new("unavailable", "sessions not mounted"))?;
                        let session = store
                            .get(&sid)
                            .ok_or_else(|| RpcFailure::new("not_found", "session not found"))?;

                        let mut high_water: Option<SessionSeq> = None;
                        for ev in session.snapshot_events() {
                            if after_seq.map(|a| ev.seq.as_u64() > a).unwrap_or(true) {
                                high_water = Some(ev.seq);
                                let _ = out_tx.send(json!({
                                    "kind": "event",
                                    "sessionId": sid_str,
                                    "event": ev,
                                }));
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
                                                    "kind": "event",
                                                    "sessionId": session_id,
                                                    "event": event,
                                                })).is_err() {
                                                    break;
                                                }
                                            }
                                        }
                                        Ok(SessionStreamPayload::Status { session_id, status }) if session_id == sid_str => {
                                            if out_tx.send(json!({
                                                "kind": "status",
                                                "sessionId": session_id,
                                                "status": status,
                                            })).is_err() {
                                                break;
                                            }
                                        }
                                        Ok(SessionStreamPayload::AssistantStream { session_id, frame }) if session_id == sid_str => {
                                            if out_tx.send(json!({
                                                "kind": "assistant-stream",
                                                "sessionId": session_id,
                                                "frame": frame,
                                            })).is_err() {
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

            Ok(())
        })
    }
}

pub struct WorkspaceControllerPlugin;

impl Plugin for WorkspaceControllerPlugin {
    fn name(&self) -> &'static str {
        "workspace-controller"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        _config: Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let gateway = require_gateway(ctx)?;
            let (ws_tx, _) = broadcast::channel::<()>(64);
            {
                let gw = Arc::clone(&gateway);
                let tx = ws_tx.clone();
                ctx.on_emit("workspace/updated", move |_: &()| {
                    gw.emit_remote_event("workspace/updated", json!({}));
                    let _ = tx.send(());
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("workspace/list", move |_| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let reg = ctx_c
                            .get_named_as::<WorkspaceRegistryService>("workspaceRegistry")
                            .ok_or_else(|| RpcFailure::new("unavailable", "workspaceRegistry not mounted"))?;
                        Ok(json!({ "workspaces": reg.list() }))
                    })
                });
            }
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("workspace/create", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let path = require_str(&params, "path")?;
                        let title = params
                            .get("title")
                            .and_then(|v| v.as_str())
                            .map(|s| s.to_string());
                        let reg = ctx_c
                            .get_named_as::<WorkspaceRegistryService>("workspaceRegistry")
                            .ok_or_else(|| RpcFailure::new("unavailable", "workspaceRegistry not mounted"))?;
                        let (ws, created) = reg
                            .create(&path, title.as_deref())
                            .map_err(|e| RpcFailure::new("workspace_create_failed", e.to_string()))?;
                        Ok(json!({ "workspace": ws, "created": created }))
                    })
                });
            }
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("workspace/initializeDefault", move |_| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let reg = ctx_c
                            .get_named_as::<WorkspaceRegistryService>("workspaceRegistry")
                            .ok_or_else(|| RpcFailure::new("unavailable", "workspaceRegistry not mounted"))?;
                        let ws = reg
                            .initialize_default()
                            .map_err(|e| RpcFailure::new("workspace_init_failed", e.to_string()))?;
                        Ok(serde_json::to_value(ws).unwrap_or(Value::Null))
                    })
                });
            }
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("workspace/rename", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let id = require_str(&params, "id")?;
                        let title = require_str(&params, "title")?;
                        let reg = ctx_c
                            .get_named_as::<WorkspaceRegistryService>("workspaceRegistry")
                            .ok_or_else(|| RpcFailure::new("unavailable", "workspaceRegistry not mounted"))?;
                        let ws = reg
                            .rename(&id, &title)
                            .map_err(|e| RpcFailure::new("workspace_rename_failed", e.to_string()))?;
                        Ok(serde_json::to_value(ws).unwrap_or(Value::Null))
                    })
                });
            }
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("workspace/delete", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let id = require_str(&params, "id")?;
                        let reg = ctx_c
                            .get_named_as::<WorkspaceRegistryService>("workspaceRegistry")
                            .ok_or_else(|| RpcFailure::new("unavailable", "workspaceRegistry not mounted"))?;
                        let deleted = reg
                            .delete(&id)
                            .map_err(|e| RpcFailure::new("workspace_delete_failed", e.to_string()))?;
                        Ok(json!({ "deleted": deleted }))
                    })
                });
            }
            for (endpoint, archived) in [
                ("workspace/archiveSession", true),
                ("workspace/unarchiveSession", false),
            ] {
                let ctx_c = ctx.clone();
                gateway.register_rpc(endpoint, move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let ws_id = require_str(&params, "workspaceId")?;
                        let sid = require_str(&params, "sessionId")?;
                        let reg = ctx_c
                            .get_named_as::<WorkspaceRegistryService>("workspaceRegistry")
                            .ok_or_else(|| RpcFailure::new("unavailable", "workspaceRegistry not mounted"))?;
                        let ws = reg
                            .set_session_archived(&ws_id, &sid, archived)
                            .map_err(|e| RpcFailure::new("workspace_update_failed", e.to_string()))?;
                        Ok(serde_json::to_value(ws).unwrap_or(Value::Null))
                    })
                });
            }
            for (endpoint, pinned) in [
                ("workspace/pinSession", true),
                ("workspace/unpinSession", false),
            ] {
                let ctx_c = ctx.clone();
                gateway.register_rpc(endpoint, move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let ws_id = require_str(&params, "workspaceId")?;
                        let sid = require_str(&params, "sessionId")?;
                        let reg = ctx_c
                            .get_named_as::<WorkspaceRegistryService>("workspaceRegistry")
                            .ok_or_else(|| RpcFailure::new("unavailable", "workspaceRegistry not mounted"))?;
                        let ws = reg
                            .set_session_pinned(&ws_id, &sid, pinned)
                            .map_err(|e| RpcFailure::new("workspace_update_failed", e.to_string()))?;
                        Ok(serde_json::to_value(ws).unwrap_or(Value::Null))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                let tx = ws_tx.clone();
                gateway.register_stream("workspace/follow", move |_params, out_tx, cancel| {
                    let ctx_c = ctx_c.clone();
                    let mut rx = tx.subscribe();
                    Box::pin(async move {
                        let reg = ctx_c
                            .get_named_as::<WorkspaceRegistryService>("workspaceRegistry")
                            .ok_or_else(|| RpcFailure::new("unavailable", "workspaceRegistry not mounted"))?;
                        let _ = out_tx.send(json!({ "workspaces": reg.list() }));
                        loop {
                            tokio::select! {
                                _ = cancel.cancelled() => break,
                                msg = rx.recv() => {
                                    match msg {
                                        Ok(()) => {
                                            if out_tx.send(json!({ "workspaces": reg.list() })).is_err() {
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

            Ok(())
        })
    }
}

fn describe_settings(stored: &StoredSettings) -> Value {
    let mut redacted_values = serde_json::Map::new();
    for (k, v) in &stored.values {
        let lower = k.to_lowercase();
        if lower.contains("key") || lower.contains("secret") || lower.contains("token") {
            let is_set = match v {
                Value::String(s) => !s.is_empty(),
                Value::Bool(b) => *b,
                _ => !v.is_null(),
            };
            redacted_values.insert(k.clone(), json!({ "set": is_set }));
        } else {
            redacted_values.insert(k.clone(), v.clone());
        }
    }

    let mut env_status = BTreeMap::new();
    for var in ["DEEPSEEK_API_KEY", "DEEPSEEK_BASE_URL"] {
        let present = std::env::var(var).map(|s| !s.is_empty()).unwrap_or(false);
        env_status.insert(var, json!({ "set": present }));
    }

    json!({
        "revision": stored.revision,
        "values": redacted_values,
        "secrets": env_status,
    })
}

pub struct SettingsControllerPlugin;

impl Plugin for SettingsControllerPlugin {
    fn name(&self) -> &'static str {
        "settings-controller"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        _config: Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let gateway = require_gateway(ctx)?;
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("settings/describe", move |_| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let storage = ctx_c
                            .get_named_as::<StorageJsonService>("storage")
                            .ok_or_else(|| RpcFailure::new("unavailable", "storage not mounted"))?;
                        let stored = storage
                            .read_domain::<StoredSettings>(SETTINGS_DOMAIN)
                            .map_err(|e| RpcFailure::new("storage_error", e.to_string()))?
                            .unwrap_or_default();
                        Ok(describe_settings(&stored))
                    })
                });
            }
            {
                let ctx_c = ctx.clone();
                let gw = Arc::clone(&gateway);
                gateway.register_rpc("settings/update", move |params| {
                    let ctx_c = ctx_c.clone();
                    let gw = Arc::clone(&gw);
                    Box::pin(async move {
                        let storage = ctx_c
                            .get_named_as::<StorageJsonService>("storage")
                            .ok_or_else(|| RpcFailure::new("unavailable", "storage not mounted"))?;
                        let mut stored = storage
                            .read_domain::<StoredSettings>(SETTINGS_DOMAIN)
                            .map_err(|e| RpcFailure::new("storage_error", e.to_string()))?
                            .unwrap_or_default();
                        if let Some(expected) = params.get("expectedRevision").and_then(|v| v.as_u64())
                            && expected != stored.revision
                        {
                            return Err(RpcFailure::new(
                                "conflict",
                                format!(
                                    "settings revision mismatch: expected {expected}, current {}",
                                    stored.revision
                                ),
                            ));
                        }
                        if let Some(values) = params.get("values").and_then(|v| v.as_object()) {
                            for (k, v) in values {
                                if v.is_null() {
                                    stored.values.remove(k);
                                } else {
                                    stored.values.insert(k.clone(), v.clone());
                                }
                            }
                        }
                        stored.revision += 1;
                        storage
                            .write_domain(SETTINGS_DOMAIN, &stored)
                            .map_err(|e| RpcFailure::new("storage_error", e.to_string()))?;
                        let described = describe_settings(&stored);
                        gw.emit_remote_event("settings/updated", described.clone());
                        Ok(described)
                    })
                });
            }
            Ok(())
        })
    }
}

pub struct JobControllerPlugin;

impl Plugin for JobControllerPlugin {
    fn name(&self) -> &'static str {
        "job-controller"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        _config: Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let gateway = require_gateway(ctx)?;
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("jobs/list", move |_| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let jobs = ctx_c
                            .get_named_as::<JobsService>("jobs")
                            .ok_or_else(|| RpcFailure::new("unavailable", "jobs not mounted"))?;
                        Ok(json!({ "jobs": jobs.list() }))
                    })
                });
            }
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("jobs/kill", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let id = require_str(&params, "id")?;
                        let jobs = ctx_c
                            .get_named_as::<JobsService>("jobs")
                            .ok_or_else(|| RpcFailure::new("unavailable", "jobs not mounted"))?;
                        Ok(json!({ "id": id, "killed": jobs.kill(&id) }))
                    })
                });
            }
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("jobs/output", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let id = require_str(&params, "id")?;
                        let jobs = ctx_c
                            .get_named_as::<JobsService>("jobs")
                            .ok_or_else(|| RpcFailure::new("unavailable", "jobs not mounted"))?;
                        let output = jobs
                            .snapshot_output(&id)
                            .ok_or_else(|| RpcFailure::new("not_found", "job not found"))?;
                        Ok(json!({ "id": id, "output": output }))
                    })
                });
            }
            {
                let ctx_c = ctx.clone();
                gateway.register_stream("jobs/follow", move |params, out_tx, cancel| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let id = require_str(&params, "id")?;
                        let jobs = ctx_c
                            .get_named_as::<JobsService>("jobs")
                            .ok_or_else(|| RpcFailure::new("unavailable", "jobs not mounted"))?;
                        let mut interval = tokio::time::interval(Duration::from_millis(200));
                        loop {
                            tokio::select! {
                                _ = cancel.cancelled() => break,
                                _ = interval.tick() => {
                                    match jobs.read_delta(&id) {
                                        Some((summary, delta)) => {
                                            if !delta.is_empty()
                                                && out_tx.send(json!({
                                                    "id": id,
                                                    "summary": summary,
                                                    "delta": delta,
                                                })).is_err()
                                            {
                                                break;
                                            }
                                            if summary.status != JobStatus::Running {
                                                let _ = out_tx.send(json!({
                                                    "id": id,
                                                    "summary": summary,
                                                    "done": true,
                                                }));
                                                break;
                                            }
                                        }
                                        None => break,
                                    }
                                }
                            }
                        }
                        Ok(())
                    })
                });
            }
            Ok(())
        })
    }
}

fn resolve_workspace_root(ctx: &Context, params: &Value) -> Result<PathBuf, RpcFailure> {
    if let Some(ws_id) = params.get("workspaceId").and_then(|v| v.as_str())
        && let Some(reg) = ctx.get_named_as::<WorkspaceRegistryService>("workspaceRegistry")
        && let Some(ws) = reg.get(ws_id)
    {
        return Ok(lexical_normalize(Path::new(&ws.path)));
    }
    if let Some(wd) = ctx.get_named_as::<WorkingDirectoryService>("workingDirectory") {
        return Ok(lexical_normalize(&wd.fallback_root()));
    }
    std::env::current_dir()
        .map(|p| lexical_normalize(&p))
        .map_err(|e| RpcFailure::new("io_error", e.to_string()))
}

fn resolve_under_root(root: &Path, rel: &str) -> Result<PathBuf, RpcFailure> {
    let trimmed = rel.trim_start_matches(['/', '\\']);
    let candidate = lexical_normalize(&root.join(trimmed));
    if !candidate.starts_with(root) {
        return Err(RpcFailure::new(
            "forbidden",
            "path escapes workspace root",
        ));
    }
    Ok(candidate)
}

pub struct WorkspaceFilesPlugin;

impl Plugin for WorkspaceFilesPlugin {
    fn name(&self) -> &'static str {
        "workspace-files"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        _config: Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let gateway = require_gateway(ctx)?;
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("workspace-files/list", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let root = resolve_workspace_root(&ctx_c, &params)?;
                        let rel = params.get("path").and_then(|v| v.as_str()).unwrap_or("");
                        let dir = resolve_under_root(&root, rel)?;
                        let mut entries = Vec::new();
                        let read_dir = std::fs::read_dir(&dir)
                            .map_err(|e| RpcFailure::new("io_error", e.to_string()))?;
                        for entry in read_dir.flatten() {
                            let name = entry.file_name().to_string_lossy().into_owned();
                            if name == ".git" || name == "node_modules" || name == "target" {
                                continue;
                            }
                            let is_dir = entry.file_type().map(|t| t.is_dir()).unwrap_or(false);
                            let rel_path = entry
                                .path()
                                .strip_prefix(&root)
                                .map(|p| p.to_string_lossy().replace('\\', "/"))
                                .unwrap_or_else(|_| name.clone());
                            entries.push(json!({
                                "name": name,
                                "path": rel_path,
                                "isDir": is_dir,
                            }));
                        }
                        entries.sort_by(|a, b| {
                            a.get("name")
                                .and_then(|v| v.as_str())
                                .cmp(&b.get("name").and_then(|v| v.as_str()))
                        });
                        Ok(json!({
                            "root": root.to_string_lossy(),
                            "entries": entries,
                        }))
                    })
                });
            }
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("workspace-files/read", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let root = resolve_workspace_root(&ctx_c, &params)?;
                        let rel = require_str(&params, "path")?;
                        let file_path = resolve_under_root(&root, &rel)?;
                        let bytes = std::fs::read(&file_path)
                            .map_err(|e| RpcFailure::new("io_error", e.to_string()))?;
                        let truncated = bytes.len() > MAX_READ_BYTES;
                        let slice = if truncated {
                            &bytes[..MAX_READ_BYTES]
                        } else {
                            &bytes[..]
                        };
                        let content = String::from_utf8_lossy(slice).into_owned();
                        Ok(json!({
                            "path": rel,
                            "size": bytes.len(),
                            "truncated": truncated,
                            "content": content,
                        }))
                    })
                });
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::response::IntoResponse;
    use axum::routing::post;
    use axum::{body::Body, http::header, Router};
    use dsh_agent::{AgentDefaultModelPlugin, AgentPlugin};
    use dsh_agent_loop::AgentLoopPlugin;
    use dsh_gateway::{ApiGatewayPlugin, WebServerHandle, WebServerPlugin};
    use dsh_llm::{
        runtime::ChunkStream, types::ContentBlockType, FinishReason, GenerateOptions, LlmAdapter,
        LlmError, LlmModelInfo, LlmProviderInfo, LlmResolvedModelInfo, StreamChunk,
    };
    use dsh_sandbox::WorkingDirectoryPlugin;
    use dsh_session::SessionPlugin;
    use dsh_storage::{
        SessionProjectionCachePlugin, StorageJsonPlugin, StoragePlugin, WorkspacePlugin,
    };
    use dsh_subprocess::JobsLocalPlugin;
    use futures::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message as WsMsg;

    struct MockHttpSseAdapter {
        base_url: String,
    }

    impl LlmAdapter for MockHttpSseAdapter {
        fn info(&self) -> LlmProviderInfo {
            LlmProviderInfo {
                id: "mock".to_string(),
                name: "Mock SSE".to_string(),
            }
        }

        fn list_models<'a>(&'a self) -> BoxFuture<'a, Result<Vec<LlmModelInfo>, LlmError>> {
            Box::pin(async move {
                Ok(vec![LlmModelInfo {
                    provider: "mock".to_string(),
                    id: "mock-model".to_string(),
                    name: "Mock Model".to_string(),
                    description: None,
                    input_modalities: None,
                }])
            })
        }

        fn resolve_model<'a>(
            &'a self,
            model: &'a str,
        ) -> BoxFuture<'a, Result<LlmResolvedModelInfo, LlmError>> {
            Box::pin(async move {
                Ok(LlmResolvedModelInfo {
                    provider: "mock".to_string(),
                    id: model.to_string(),
                    name: model.to_string(),
                    context: None,
                    default_max_tokens: None,
                    system_prompt_update: None,
                    tool_update: None,
                })
            })
        }

        fn stream<'a>(&'a self, _options: GenerateOptions) -> BoxFuture<'a, Result<ChunkStream, LlmError>> {
            let url = format!("{}/chat/completions", self.base_url);
            Box::pin(async move {
                let body = reqwest::Client::new()
                    .post(&url)
                    .json(&json!({ "stream": true }))
                    .send()
                    .await
                    .map_err(|e| LlmError::new(e.to_string(), "HTTP_ERROR"))?
                    .text()
                    .await
                    .map_err(|e| LlmError::new(e.to_string(), "HTTP_ERROR"))?;
                let mut text = String::new();
                for line in body.lines() {
                    if let Some(data) = line.strip_prefix("data: ")
                        && data != "[DONE]"
                        && let Ok(v) = serde_json::from_str::<Value>(data)
                        && let Some(delta) = v["choices"][0]["delta"]["content"].as_str()
                    {
                        text.push_str(delta);
                    }
                }
                let chunks: Vec<Result<StreamChunk, LlmError>> = vec![
                    Ok(StreamChunk::BlockStart {
                        index: 0,
                        block_type: ContentBlockType::Text,
                    }),
                    Ok(StreamChunk::TextDelta { index: 0, text: text.clone() }),
                    Ok(StreamChunk::BlockEnd {
                        index: 0,
                        block: ContentBlock::Text { text },
                    }),
                    Ok(StreamChunk::Finish {
                        reason: FinishReason::Stop,
                        replay_state: None,
                    }),
                ];
                Ok(Box::pin(futures::stream::iter(chunks)) as ChunkStream)
            })
        }
    }

    async fn spawn_mock_sse_server() -> String {
        let app = Router::new().route(
            "/v1/chat/completions",
            post(|| async {
                let sse = concat!(
                    "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"Hello from mock web!\"}}]}\n\n",
                    "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":4,\"total_tokens\":9}}\n\n",
                    "data: [DONE]\n\n"
                );
                (
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    Body::from(sse),
                )
                    .into_response()
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}/v1")
    }

    #[tokio::test]
    async fn gateway_and_api_controllers_end_to_end() {
        let dir = tempfile::tempdir().unwrap();
        let ws_dir = dir.path().join("workspace");
        std::fs::create_dir_all(&ws_dir).unwrap();
        std::fs::write(ws_dir.join("README.md"), "# Hello DSH").unwrap();

        let mock_base_url = spawn_mock_sse_server().await;

        let ctx = Context::root();
        StoragePlugin.apply(&ctx, json!({ "root": dir.path().join("storage") })).await.unwrap();
        StorageJsonPlugin.apply(&ctx, json!({})).await.unwrap();
        WorkspacePlugin.apply(&ctx, json!({})).await.unwrap();
        SessionProjectionCachePlugin.apply(&ctx, json!({})).await.unwrap();
        WorkingDirectoryPlugin
            .apply(&ctx, json!({ "fallbackRoot": ws_dir }))
            .await
            .unwrap();
        JobsLocalPlugin.apply(&ctx, json!({})).await.unwrap();
        let llm = LlmRuntime::new(ctx.clone());
        let _disposer = llm
            .register_adapter(Arc::new(MockHttpSseAdapter {
                base_url: mock_base_url,
            }))
            .unwrap();
        SessionPlugin.apply(&ctx, json!({})).await.unwrap();
        AgentPlugin.apply(&ctx, json!({})).await.unwrap();
        AgentDefaultModelPlugin
            .apply(&ctx, json!({ "provider": "mock", "model": "mock-model" }))
            .await
            .unwrap();
        AgentLoopPlugin.apply(&ctx, json!({})).await.unwrap();
        ApiGatewayPlugin.apply(&ctx, json!({})).await.unwrap();
        WebServerPlugin
            .apply(&ctx, json!({ "host": "127.0.0.1", "port": 0 }))
            .await
            .unwrap();
        SessionControllerPlugin.apply(&ctx, json!({})).await.unwrap();
        WorkspaceControllerPlugin.apply(&ctx, json!({})).await.unwrap();
        SettingsControllerPlugin.apply(&ctx, json!({})).await.unwrap();
        JobControllerPlugin.apply(&ctx, json!({})).await.unwrap();
        WorkspaceFilesPlugin.apply(&ctx, json!({})).await.unwrap();

        let handle = ctx.get_named_as::<WebServerHandle>("webServer").unwrap();
        let addr = handle.bound_addr();
        let base_http = handle.base_url();
        let launch_token = handle.launch_token().to_string();

        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();

        // 1. Exchange launch token for cookie and Bearer token.
        let auth_res = client
            .get(format!("{base_http}/?token={launch_token}"))
            .send()
            .await
            .unwrap();
        let cookie = auth_res
            .headers()
            .get(reqwest::header::SET_COOKIE)
            .unwrap()
            .to_str()
            .unwrap()
            .split(';')
            .next()
            .unwrap()
            .to_string();

        let conn_res = client
            .post(format!("{base_http}/connect"))
            .header(reqwest::header::COOKIE, &cookie)
            .json(&json!({ "token": launch_token }))
            .send()
            .await
            .unwrap();
        assert_eq!(conn_res.status(), 200);
        let conn_json: Value = conn_res.json().await.unwrap();
        let bearer = conn_json["token"].as_str().unwrap().to_string();

        // 2. Create workspace & session via /api/* RPC.
        let ws_res: Value = client
            .post(format!("{base_http}/api/workspace/create"))
            .bearer_auth(&bearer)
            .json(&json!({
                "type": "client-request",
                "rpcId": "ws-1",
                "method": "workspace/create",
                "payload": { "path": ws_dir.to_string_lossy(), "title": "My Workspace" }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(ws_res["result"]["ok"], true);
        let ws_id = ws_res["result"]["value"]["workspace"]["id"]
            .as_str()
            .unwrap()
            .to_string();

        let sess_res: Value = client
            .post(format!("{base_http}/api/session/create"))
            .bearer_auth(&bearer)
            .json(&json!({
                "type": "client-request",
                "rpcId": "sc-1",
                "method": "session/create",
                "payload": { "title": "E2E Chat" }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(sess_res["result"]["ok"], true);
        let sid = sess_res["result"]["value"]["sessionId"]
            .as_str()
            .unwrap()
            .to_string();

        // 3. Connect WS /api/remote.mux and open `session/follow`.
        let ws_url = format!("ws://{addr}/api/remote.mux");
        let req = tokio_tungstenite::tungstenite::http::Request::builder()
            .uri(&ws_url)
            .header("Host", addr.to_string())
            .header("Origin", format!("http://{addr}"))
            .header("Cookie", &cookie)
            .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
            .header("Sec-WebSocket-Version", "13")
            .header("Connection", "Upgrade")
            .header("Upgrade", "websocket")
            .body(())
            .unwrap();
        let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
        ws.send(WsMsg::Text(
            json!({
                "type": "open",
                "streamId": "follow-1",
                "endpoint": "session/follow",
                "payload": { "sessionId": sid }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();

        // 4. Send `session/prompt` and verify streamed assistant text arrives via WS mux.
        let prompt_res: Value = client
            .post(format!("{base_http}/api/session/prompt"))
            .bearer_auth(&bearer)
            .json(&json!({
                "type": "client-request",
                "rpcId": "pr-1",
                "method": "session/prompt",
                "payload": { "sessionId": sid, "prompt": "Say hi" }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(prompt_res["result"]["ok"], true);

        let mut saw_assistant_chunk = false;
        let mut saw_assistant_event = false;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while tokio::time::Instant::now() < deadline {
            if let Ok(Some(Ok(WsMsg::Text(txt)))) =
                tokio::time::timeout(Duration::from_millis(500), ws.next()).await
            {
                let v: Value = serde_json::from_str(&txt).unwrap();
                if v.get("type").and_then(|x| x.as_str()) == Some("item") {
                    let data = &v["value"];
                    if data.get("kind").and_then(|x| x.as_str()) == Some("assistant-stream") {
                        saw_assistant_chunk = true;
                    }
                    if data.get("kind").and_then(|x| x.as_str()) == Some("event")
                        && data["event"]["type"].as_str() == Some("assistant/message")
                    {
                        saw_assistant_event = true;
                        break;
                    }
                }
            }
        }
        assert!(saw_assistant_chunk, "expected streamed assistant chunks on WS mux");
        assert!(saw_assistant_event, "expected committed assistant/message on WS mux");

        // 5. Verify settings & workspace-files RPCs.
        let settings_desc: Value = client
            .post(format!("{base_http}/api/settings/describe"))
            .bearer_auth(&bearer)
            .json(&json!({
                "type": "client-request",
                "rpcId": "sd-1",
                "method": "settings/describe",
                "payload": {}
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(settings_desc["result"]["value"]["revision"].as_u64(), Some(0));

        let files_res: Value = client
            .post(format!("{base_http}/api/workspace-files/list"))
            .bearer_auth(&bearer)
            .json(&json!({
                "type": "client-request",
                "rpcId": "wf-1",
                "method": "workspace-files/list",
                "payload": { "workspaceId": ws_id }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(files_res["result"]["value"]["entries"][0]["name"], "README.md");

        ctx.dispose();
    }
}
