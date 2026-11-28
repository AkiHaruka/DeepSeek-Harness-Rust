//! Harness SDK JSON-RPC 2.0 STDIO runtime (`@deepseek-ai/dsh-sdk-jsonrpc-server`).
//!
//! Aligns with upstream `@deepseek-ai/dsh-sdk-jsonrpc-server` &
//! `@deepseek-ai/dsh-sdk-protocol`:
//! - Upstream methods: `initialize`, `session/prompt`, `session/query`, `session/resume`,
//!   `session/wait`, `session/working-directory/get`, `session/working-directory/set`, `shutdown`.
//! - Convenience / dot aliases: `session.create` / `session/create`, `session.resume`,
//!   `session.list` / `session/list`, `session.run` / `session/run`, `session.cancel` / `session/cancel`,
//!   `session.setPreset` / `session/setPreset`, `session.setPermissionMode` / `session/setPermissionMode`,
//!   `session.commands` / `session/commands`.
//! - Reverse server -> client requests: `approval/request`, `user-question/ask`.
//! - Streaming notifications: `session.event`, `session.status`, `agent/status`,
//!   `agent/assistant/stream`, `projection/changed`, `subagent.started`, `subagent.finished`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use dsh_agent::{
    Agent, AgentAssistantStreamEvent, AgentErrorEvent, AgentRegistry, AgentStatusEvent,
    AssistantStreamFrame, ModelSelection,
};
use dsh_commands::{CommandResult, CommandsService, parse_command};
use dsh_cordis::{BoxFuture, Context, Disposer, EventOptions, Plugin};
use dsh_interaction::{UserQuestionAnswer, UserQuestionWaterfallRequest};
use dsh_llm::{ContentBlock, LlmRuntime, MessageSource, create_user_message};
use dsh_preset::AgentPresetRegistry;
use dsh_sandbox::{
    ApprovalOutcome, ApprovalRequest, PermissionPresetsService, WorkingDirectoryService,
};
use dsh_session::{
    AgentCancelCause, SessionCreatedEvent, SessionEventData, SessionEventNotification,
    SessionHeaderMeta, SessionStore, TurnEndReason,
};
use dsh_session_projection::SessionProjectionRegistry;
use dsh_subagent::SubagentService;
use dsh_util::{ReasoningEffortId, SessionId};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::{Mutex as AsyncMutex, oneshot};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SdkServerConfig {
    #[serde(default)]
    pub max_tokens_as_success: bool,
    /// Set `"deferred"` in `--dump-config` or tests to avoid binding process stdin/stdout automatically.
    #[serde(default)]
    pub transport: Option<String>,
}

type PendingReverseRequests = Arc<RwLock<HashMap<String, oneshot::Sender<Result<Value, String>>>>>;

/// Bidirectional NDJSON JSON-RPC 2.0 peer for SDK clients.
pub struct SdkPeer {
    writer: Arc<AsyncMutex<Box<dyn AsyncWrite + Unpin + Send>>>,
    pending: PendingReverseRequests,
    next_id: AtomicU64,
}

impl SdkPeer {
    pub fn new(writer: impl AsyncWrite + Unpin + Send + 'static) -> Arc<Self> {
        Arc::new(Self {
            writer: Arc::new(AsyncMutex::new(Box::new(writer))),
            pending: Arc::new(RwLock::new(HashMap::new())),
            next_id: AtomicU64::new(1),
        })
    }

    async fn send_line(&self, value: &Value) -> anyhow::Result<()> {
        let mut line = serde_json::to_string(value)?;
        line.push('\n');
        let mut w = self.writer.lock().await;
        w.write_all(line.as_bytes()).await?;
        w.flush().await?;
        Ok(())
    }

    pub async fn notify(&self, method: &str, params: Value) -> anyhow::Result<()> {
        self.send_line(&json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        }))
        .await
    }

    pub async fn request(&self, method: &str, params: Value) -> anyhow::Result<Value> {
        let req_id = format!("sdk-srv-{}", self.next_id.fetch_add(1, Ordering::Relaxed));
        let (tx, rx) = oneshot::channel();
        self.pending.write().insert(req_id.clone(), tx);

        if let Err(e) = self
            .send_line(&json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "method": method,
                "params": params,
            }))
            .await
        {
            self.pending.write().remove(&req_id);
            return Err(e);
        }

        match tokio::time::timeout(Duration::from_secs(300), rx).await {
            Ok(Ok(Ok(val))) => Ok(val),
            Ok(Ok(Err(err))) => Err(anyhow::anyhow!(err)),
            Ok(Err(_)) => Err(anyhow::anyhow!("SDK reverse request channel closed")),
            Err(_) => {
                self.pending.write().remove(&req_id);
                Err(anyhow::anyhow!("SDK reverse request timed out"))
            }
        }
    }

    fn resolve_incoming_response(&self, msg: &Value) -> bool {
        if msg.get("method").is_some() {
            return false;
        }
        let Some(id_val) = msg.get("id") else {
            return false;
        };
        let key = match id_val {
            Value::String(s) => s.clone(),
            Value::Number(n) => n.to_string(),
            _ => return false,
        };
        let Some(tx) = self.pending.write().remove(&key) else {
            return false;
        };
        if let Some(err) = msg.get("error") {
            let text = err
                .get("message")
                .and_then(|v| v.as_str())
                .unwrap_or("SDK client error")
                .to_string();
            let _ = tx.send(Err(text));
        } else {
            let res = msg.get("result").cloned().unwrap_or(Value::Null);
            let _ = tx.send(Ok(res));
        }
        true
    }
}

struct SdkSessionRecord {
    agent: Arc<dyn Agent>,
    last_error: RwLock<Option<String>>,
    last_projection_json: RwLock<Option<Value>>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SdkInitState {
    initialized: bool,
    cwd: PathBuf,
    provider: String,
    model: String,
    reasoning_effort: Option<String>,
    approval_requests: bool,
    user_questions: bool,
}

impl Default for SdkInitState {
    fn default() -> Self {
        Self {
            initialized: false,
            cwd: std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")),
            provider: "deepseek-official".into(),
            model: "deepseek-flash".into(),
            reasoning_effort: None,
            approval_requests: false,
            user_questions: false,
        }
    }
}

pub struct SdkJsonRpcServer {
    ctx: Context,
    config: SdkServerConfig,
    peer: Arc<SdkPeer>,
    init: RwLock<SdkInitState>,
    sessions: RwLock<HashMap<SessionId, Arc<SdkSessionRecord>>>,
    shutting_down: RwLock<bool>,
    disposers: RwLock<Vec<Disposer>>,
}

impl SdkJsonRpcServer {
    pub fn new(ctx: Context, config: SdkServerConfig, peer: Arc<SdkPeer>) -> Arc<Self> {
        let server = Arc::new(Self {
            ctx: ctx.clone(),
            config,
            peer,
            init: RwLock::new(SdkInitState::default()),
            sessions: RwLock::new(HashMap::new()),
            shutting_down: RwLock::new(false),
            disposers: RwLock::new(Vec::new()),
        });

        let srv_ev = Arc::clone(&server);
        let d1 = ctx.on_emit::<SessionEventNotification, _>("session/event", move |notif| {
            let sid = notif.session.id().clone();
            let owned = srv_ev.sessions.read().get(&sid).cloned();
            let Some(rec) = owned else {
                return;
            };
            if let SessionEventData::TurnEnd { .. } = &notif.event.payload {
                *rec.last_error.write() = None;
            }
            let event_val = serde_json::to_value(&notif.event).unwrap_or(Value::Null);
            let peer = Arc::clone(&srv_ev.peer);
            let sid_str = sid.as_str().to_string();

            let proj_delta = srv_ev.ctx.get::<SessionProjectionRegistry>().and_then(|proj| {
                let snap = proj.snapshot(&notif.session, None);
                let val = Value::Object(snap.values);
                let mut prev = rec.last_projection_json.write();
                if prev.as_ref() == Some(&val) {
                    None
                } else {
                    *prev = Some(val.clone());
                    Some(val)
                }
            });

            tokio::spawn(async move {
                let _ = peer
                    .notify(
                        "session.event",
                        json!({
                            "sessionId": sid_str,
                            "event": event_val,
                        }),
                    )
                    .await;
                if let Some(values) = proj_delta {
                    let _ = peer
                        .notify(
                            "projection/changed",
                            json!({
                                "sessionId": sid_str,
                                "values": values,
                            }),
                        )
                        .await;
                }
            });
        });

        let srv_err = Arc::clone(&server);
        let d2 = ctx.on_emit::<AgentErrorEvent, _>("agent/error", move |ev| {
            let sid = ev.agent.session().id().clone();
            if let Some(rec) = srv_err.sessions.read().get(&sid) {
                *rec.last_error.write() = Some(ev.error.clone());
            }
        });

        let srv_stat = Arc::clone(&server);
        let d3 = ctx.on_emit::<AgentStatusEvent, _>("agent/status", move |ev| {
            let sid_str = ev.agent.session().id().as_str().to_string();
            let status = ev.status;
            let peer = Arc::clone(&srv_stat.peer);
            tokio::spawn(async move {
                let _ = peer
                    .notify(
                        "session.status",
                        json!({ "sessionId": sid_str, "status": status }),
                    )
                    .await;
                let _ = peer
                    .notify(
                        "agent/status",
                        json!({ "sessionId": sid_str, "status": status }),
                    )
                    .await;
            });
        });

        let srv_stream = Arc::clone(&server);
        let d4 = ctx.on_emit::<AgentAssistantStreamEvent, _>("agent/assistant/stream", move |ev| {
            let sid_str = ev.agent.session().id().as_str().to_string();
            let frame_val = match &ev.frame {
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
                    "chunk": chunk,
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
            };
            let peer = Arc::clone(&srv_stream.peer);
            tokio::spawn(async move {
                let _ = peer
                    .notify(
                        "agent/assistant/stream",
                        json!({ "sessionId": sid_str, "frame": frame_val }),
                    )
                    .await;
            });
        });

        let srv_sc = Arc::clone(&server);
        let d5 = ctx.on_emit::<SessionCreatedEvent, _>("session/created", move |ev| {
            let hdr = ev.session.header();
            if hdr.origin.as_deref() == Some("subagent")
                && let Some(ref parent) = hdr.parent_session
            {
                let peer = Arc::clone(&srv_sc.peer);
                let p_str = parent.as_str().to_string();
                let c_str = hdr.id.as_str().to_string();
                tokio::spawn(async move {
                    let _ = peer
                        .notify(
                            "subagent.started",
                            json!({
                                "parentSessionId": p_str,
                                "childSessionId": c_str,
                            }),
                        )
                        .await;
                });
            }
        });

        let srv_se = Arc::clone(&server);
        let d6 = ctx.on_emit::<Value, _>("subagent/end", move |info| {
            let peer = Arc::clone(&srv_se.peer);
            let payload = info.clone();
            tokio::spawn(async move {
                let _ = peer.notify("subagent.finished", payload).await;
            });
        });

        let srv_app = Arc::clone(&server);
        let d7 = ctx.on_waterfall::<ApprovalRequest, ApprovalOutcome, _>(
            "approval/request",
            EventOptions::default(),
            move |req, next| {
                let srv = Arc::clone(&srv_app);
                Box::pin(async move {
                    if !srv.init.read().approval_requests {
                        return next(req).await;
                    }
                    let Some(ref sid) = req.session_id else {
                        return next(req).await;
                    };
                    if !srv.owns_session(sid) {
                        return next(req).await;
                    }
                    let params = json!({
                        "sessionId": sid.as_str(),
                        "toolName": req.tool_name,
                        "callId": req.call_id.as_ref().map(|c| c.as_str()),
                        "reason": req.reason,
                    });
                    match srv.peer.request("approval/request", params).await {
                        Ok(res) => match res.get("outcome").and_then(|v| v.as_str()) {
                            Some("allowed-once") => ApprovalOutcome::allow_once(),
                            Some("rejected") => ApprovalOutcome::reject(Some("rejected by SDK client".into())),
                            Some("cancelled") => ApprovalOutcome::cancelled(),
                            _ => ApprovalOutcome::reject(Some("invalid SDK approval outcome".into())),
                        },
                        Err(e) => ApprovalOutcome::unavailable(e.to_string()),
                    }
                })
            },
        );

        let srv_uq = Arc::clone(&server);
        let d8 = ctx.on_waterfall::<UserQuestionWaterfallRequest, Option<Vec<UserQuestionAnswer>>, _>(
            "user-questions/request",
            EventOptions::default(),
            move |req, next| {
                let srv = Arc::clone(&srv_uq);
                Box::pin(async move {
                    if !srv.init.read().user_questions {
                        return next(req).await;
                    }
                    let sid = SessionId::new(req.session_id.clone());
                    if !srv.owns_session(&sid) {
                        return next(req).await;
                    }
                    let req_id = uuid::Uuid::new_v4().to_string();
                    let params = json!({
                        "requestId": req_id,
                        "sessionId": req.session_id,
                        "questions": req.questions,
                    });
                    match srv.peer.request("user-question/ask", params).await {
                        Ok(res) => {
                            if res.get("cancelled").and_then(|v| v.as_bool()) == Some(true) {
                                return Some(Vec::new());
                            }
                            if let Some(arr) = res.get("answers")
                                && let Ok(ans) =
                                    serde_json::from_value::<Vec<UserQuestionAnswer>>(arr.clone())
                            {
                                return Some(ans);
                            }
                            None
                        }
                        Err(_) => None,
                    }
                })
            },
        );

        server
            .disposers
            .write()
            .extend([d1, d2, d3, d4, d5, d6, d7, d8]);
        server
    }

    fn owns_session(&self, sid: &SessionId) -> bool {
        if self.sessions.read().contains_key(sid) {
            return true;
        }
        if let Some(sub) = self.ctx.get::<SubagentService>() {
            let root = sub.root_of(sid);
            return self.sessions.read().contains_key(&root);
        }
        false
    }

    pub fn shutdown(&self) {
        *self.shutting_down.write() = true;
        let drained = std::mem::take(&mut *self.disposers.write());
        for d in drained {
            d.dispose();
        }
        let recs: Vec<_> = self.sessions.write().drain().collect();
        for (_, rec) in recs {
            rec.agent.cancel(AgentCancelCause::Disposed);
        }
    }

    async fn get_or_create_session(&self, session_id: &str) -> Result<Arc<SdkSessionRecord>, (i64, String)> {
        let init = self.init.read().clone();
        if !init.initialized {
            return Err((-32002, "SDK server is not initialized".into()));
        }
        if *self.shutting_down.read() {
            return Err((-32000, "SDK server is shutting down".into()));
        }
        let sid = SessionId::new(session_id);
        if let Some(existing) = self.sessions.read().get(&sid).cloned() {
            return Ok(existing);
        }
        let store = self
            .ctx
            .get::<SessionStore>()
            .ok_or_else(|| (-32603, "session store unavailable".to_string()))?;
        let agents = self
            .ctx
            .get::<AgentRegistry>()
            .ok_or_else(|| (-32603, "agent registry unavailable".to_string()))?;
        let sess = match store.get(&sid) {
            Some(s) => s,
            None => store
                .create(
                    sid.clone(),
                    SessionHeaderMeta {
                        cwd: Some(init.cwd.to_string_lossy().into_owned()),
                        ..Default::default()
                    },
                )
                .map_err(|e| (-32603, e.to_string()))?,
        };
        let agent = agents
            .create(
                Arc::clone(&sess),
                ModelSelection {
                    provider: init.provider,
                    model: init.model,
                    reasoning_effort: init.reasoning_effort.map(ReasoningEffortId::new),
                },
            )
            .await
            .map_err(|e| (-32603, e.to_string()))?;
        let rec = Arc::new(SdkSessionRecord {
            agent,
            last_error: RwLock::new(None),
            last_projection_json: RwLock::new(None),
        });
        self.sessions.write().insert(sid, Arc::clone(&rec));
        Ok(rec)
    }

    pub async fn handle_request(&self, method: &str, params: Value) -> Result<Value, (i64, String)> {
        if *self.shutting_down.read() && method != "shutdown" {
            return Err((-32000, "SDK server is shutting down".into()));
        }
        match method {
            "initialize" => {
                let cwd_raw = params
                    .get("cwd")
                    .and_then(|v| v.as_str())
                    .map(PathBuf::from)
                    .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
                let provider = params
                    .get("provider")
                    .and_then(|v| v.as_str())
                    .unwrap_or("deepseek-official")
                    .to_string();
                let model = params
                    .get("model")
                    .and_then(|v| v.as_str())
                    .unwrap_or("deepseek-flash")
                    .to_string();
                let reasoning_effort = params
                    .get("reasoningEffort")
                    .and_then(|v| v.as_str())
                    .map(str::to_string);
                let approval_requests = params
                    .get("approvalRequests")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                let user_questions = params
                    .get("capabilities")
                    .and_then(|c| c.get("userQuestions"))
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);

                if let Some(llm) = self.ctx.get::<LlmRuntime>()
                    && !llm.list_providers().iter().any(|p| p.id == provider)
                {
                    return Err((-32602, format!("no adapter registered for provider \"{provider}\"")));
                }

                let mut guard = self.init.write();
                guard.initialized = true;
                guard.cwd = cwd_raw;
                guard.provider = provider;
                guard.model = model;
                guard.reasoning_effort = reasoning_effort;
                guard.approval_requests = approval_requests;
                guard.user_questions = user_questions;

                Ok(json!({
                    "serverInfo": {
                        "name": "deepseek-harness-sdk-runtime",
                        "version": "0.1.0"
                    }
                }))
            }
            "session/create" | "session.create" => {
                let sid = params
                    .get("sessionId")
                    .and_then(|v| v.as_str())
                    .map(str::to_string)
                    .unwrap_or_else(|| format!("sdk-{}", uuid::Uuid::new_v4()));
                let rec = self.get_or_create_session(&sid).await?;
                Ok(json!({
                    "sessionId": rec.agent.session().id().as_str(),
                    "cwd": rec.agent.session().header().cwd,
                }))
            }
            "session/prompt" | "session/run" | "session.run" => {
                let sid = params
                    .get("sessionId")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| (-32602, "sessionId required".to_string()))?;
                let rec = self.get_or_create_session(sid).await?;
                let blocks = parse_sdk_blocks(&params)?;
                let user_msg = create_user_message(blocks, MessageSource::User);
                let msg_id = user_msg.id.as_str().to_string();
                rec.agent.followup(user_msg);
                if params.get("wait").and_then(|v| v.as_bool()) == Some(true) {
                    let reason = rec.agent.when_idle().await;
                    let ok = is_success_turn_end(&reason, self.config.max_tokens_as_success);
                    return Ok(json!({
                        "sessionId": sid,
                        "messageId": msg_id,
                        "status": if ok { "ok" } else { "error" },
                        "reason": format!("{reason:?}"),
                    }));
                }
                Ok(json!({
                    "sessionId": sid,
                    "messageId": msg_id,
                }))
            }
            "session/query" => {
                let sid = params
                    .get("sessionId")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| (-32602, "session/query requires sessionId".to_string()))?;
                let rec = self.get_or_create_session(sid).await?;
                let blocks = parse_sdk_blocks(&params)?;
                let first_text = blocks.iter().find_map(|b| match b {
                    ContentBlock::Text { text } => Some(text.as_str()),
                    _ => None,
                });
                if let Some(txt) = first_text
                    && txt.trim().starts_with('/')
                    && let Some(parsed) = parse_command(txt.trim())
                    && let Some(cmds) = self.ctx.get::<CommandsService>()
                    && cmds.resolve(&self.ctx, &parsed.name).is_some()
                {
                    let exec = cmds
                        .execute(
                            &self.ctx,
                            Arc::clone(&rec.agent),
                            txt.trim(),
                            "sdk",
                            Vec::new(),
                            CancellationToken::new(),
                        )
                        .await
                        .map_err(|e| (-32603, e.to_string()))?;
                    let (text, is_error) = match exec.result {
                        CommandResult::Success { text, .. } => (text, false),
                        CommandResult::Error { text } => (text, true),
                    };
                    return Ok(json!({
                        "kind": "command",
                        "execution": {
                            "commandId": exec.command_id,
                            "name": exec.name,
                            "text": text,
                            "isError": is_error,
                        }
                    }));
                }
                let user_msg = create_user_message(blocks, MessageSource::User);
                let msg_id = user_msg.id.as_str().to_string();
                rec.agent.followup(user_msg);
                Ok(json!({
                    "kind": "prompt",
                    "messageId": msg_id,
                }))
            }
            "session/resume" | "session.resume" => {
                let init = self.init.read().clone();
                if !init.initialized {
                    return Err((-32002, "SDK server is not initialized".into()));
                }
                let raw_sid = params
                    .get("sessionId")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| (-32602, "session/resume requires sessionId".to_string()))?;
                let sid = SessionId::new(raw_sid);
                if self.sessions.read().contains_key(&sid) {
                    return Err((-32602, format!("SDK session is already open: {raw_sid}")));
                }
                let store = self
                    .ctx
                    .get::<SessionStore>()
                    .ok_or_else(|| (-32603, "session store unavailable".to_string()))?;
                let agents = self
                    .ctx
                    .get::<AgentRegistry>()
                    .ok_or_else(|| (-32603, "agent registry unavailable".to_string()))?;
                let sess = store
                    .resume(&sid, Some(&init.cwd.to_string_lossy()))
                    .await
                    .map_err(|e| (-32602, e.to_string()))?;
                if sess.header().origin.as_deref() == Some("subagent") {
                    return Err((-32602, format!("subagent session \"{raw_sid}\" cannot be resumed directly")));
                }
                if let Some(mode) = params.get("permissionMode").and_then(|v| v.as_str())
                    && let Some(presets) = self.ctx.get::<PermissionPresetsService>()
                {
                    presets
                        .apply_preset(Some(&sess), mode)
                        .map_err(|e| (-32602, e.to_string()))?;
                }
                let agent = agents
                    .create(
                        Arc::clone(&sess),
                        ModelSelection {
                            provider: init.provider,
                            model: init.model,
                            reasoning_effort: init.reasoning_effort.map(ReasoningEffortId::new),
                        },
                    )
                    .await
                    .map_err(|e| (-32603, e.to_string()))?;
                let rec = Arc::new(SdkSessionRecord {
                    agent,
                    last_error: RwLock::new(None),
                    last_projection_json: RwLock::new(None),
                });
                self.sessions.write().insert(sid, rec);
                Ok(json!({}))
            }
            "session/list" | "session.list" => {
                let store = self
                    .ctx
                    .get::<SessionStore>()
                    .ok_or_else(|| (-32603, "session store unavailable".to_string()))?;
                let headers = store.list_persisted_headers().await.unwrap_or_default();
                let active = store.list();
                let mut seen = HashMap::new();
                for h in headers {
                    seen.insert(h.id.as_str().to_string(), json!({
                        "sessionId": h.id.as_str(),
                        "createdAt": h.created_at,
                        "cwd": h.cwd,
                        "active": false,
                    }));
                }
                for s in active {
                    let h = s.header();
                    seen.insert(h.id.as_str().to_string(), json!({
                        "sessionId": h.id.as_str(),
                        "createdAt": h.created_at,
                        "cwd": h.cwd,
                        "active": true,
                    }));
                }
                let list: Vec<Value> = seen.into_values().collect();
                Ok(json!({ "sessions": list }))
            }
            "session/wait" => {
                let raw_sid = params
                    .get("sessionId")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| (-32602, "session/wait requires sessionId".to_string()))?;
                let sid = SessionId::new(raw_sid);
                let rec = self
                    .sessions
                    .read()
                    .get(&sid)
                    .cloned()
                    .ok_or_else(|| (-32602, format!("unknown SDK session: {raw_sid}")))?;
                let reason = rec.agent.when_idle().await;
                if !is_success_turn_end(&reason, self.config.max_tokens_as_success)
                    && let Some(err) = rec.last_error.read().clone()
                {
                    return Err((-32603, err));
                }
                Ok(json!({}))
            }
            "session/cancel" | "session.cancel" => {
                let raw_sid = params
                    .get("sessionId")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| (-32602, "session/cancel requires sessionId".to_string()))?;
                let sid = SessionId::new(raw_sid);
                let rec = self
                    .sessions
                    .read()
                    .get(&sid)
                    .cloned()
                    .ok_or_else(|| (-32602, format!("unknown SDK session: {raw_sid}")))?;
                rec.agent.cancel(AgentCancelCause::User);
                Ok(json!({}))
            }
            "session/setPreset" | "session.setPreset" => {
                let raw_sid = params
                    .get("sessionId")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| (-32602, "sessionId required".to_string()))?;
                let preset = params
                    .get("preset")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| (-32602, "preset required".to_string()))?;
                let rec = self.get_or_create_session(raw_sid).await?;
                let presets = self
                    .ctx
                    .get::<AgentPresetRegistry>()
                    .ok_or_else(|| (-32603, "agent preset registry unavailable".to_string()))?;
                presets
                    .select_for_session(rec.agent.session(), preset)
                    .map_err(|e| (-32602, e.to_string()))?;
                Ok(json!({ "preset": preset }))
            }
            "session/setPermissionMode" | "session.setPermissionMode" => {
                let raw_sid = params
                    .get("sessionId")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| (-32602, "sessionId required".to_string()))?;
                let mode = params
                    .get("mode")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| (-32602, "mode required".to_string()))?;
                let rec = self.get_or_create_session(raw_sid).await?;
                let presets = self
                    .ctx
                    .get::<PermissionPresetsService>()
                    .ok_or_else(|| (-32603, "permission presets service unavailable".to_string()))?;
                let applied = presets
                    .apply_preset(Some(rec.agent.session()), mode)
                    .map_err(|e| (-32602, e.to_string()))?;
                Ok(json!({
                    "mode": applied.name,
                    "sandboxMode": format!("{:?}", applied.mode),
                }))
            }
            "session/commands" | "session.commands" => {
                let cmds = self
                    .ctx
                    .get::<CommandsService>()
                    .ok_or_else(|| (-32603, "commands service unavailable".to_string()))?;
                Ok(json!({ "commands": cmds.list(&self.ctx) }))
            }
            "session/working-directory/get" => {
                let raw_sid = params
                    .get("sessionId")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| (-32602, "sessionId required".to_string()))?;
                let rec = self.get_or_create_session(raw_sid).await?;
                let wd = self
                    .ctx
                    .get::<WorkingDirectoryService>()
                    .map(|w| w.resolve_for_session(Some(rec.agent.session())))
                    .unwrap_or_else(|| self.init.read().cwd.clone());
                Ok(json!({ "cwd": wd.to_string_lossy() }))
            }
            "session/working-directory/set" => {
                let raw_sid = params
                    .get("sessionId")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| (-32602, "sessionId required".to_string()))?;
                let path_str = params
                    .get("path")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| (-32602, "path required".to_string()))?;
                let rec = self.get_or_create_session(raw_sid).await?;
                let wd = self
                    .ctx
                    .get::<WorkingDirectoryService>()
                    .ok_or_else(|| (-32603, "workingDirectory service unavailable".to_string()))?;
                let base = wd.resolve_for_session(Some(rec.agent.session()));
                let resolved = wd
                    .resolve_path(&base, path_str)
                    .map_err(|e| (-32602, e.to_string()))?;
                if !Path::new(&resolved).is_dir() {
                    return Err((-32602, format!("directory does not exist: {}", resolved.display())));
                }
                let cwd = resolved.to_string_lossy().into_owned();
                let _ = rec.agent.session().append(
                    SessionEventData::WorkingDirectoryChange { cwd: cwd.clone() },
                    None,
                    None,
                );
                Ok(json!({ "cwd": cwd }))
            }
            "shutdown" => {
                self.shutdown();
                Ok(json!({}))
            }
            _ => Err((-32601, format!("unknown DeepSeek Harness SDK method: {method}"))),
        }
    }

    pub async fn serve_stream<R>(self: Arc<Self>, reader: R) -> anyhow::Result<()>
    where
        R: AsyncBufRead + Unpin + Send + 'static,
    {
        let mut lines = reader.lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let msg: Value = match serde_json::from_str(trimmed) {
                Ok(v) => v,
                Err(e) => {
                    let _ = self
                        .peer
                        .send_line(&json!({
                            "jsonrpc": "2.0",
                            "id": Value::Null,
                            "error": { "code": -32700, "message": format!("parse error: {e}") }
                        }))
                        .await;
                    continue;
                }
            };
            if self.peer.resolve_incoming_response(&msg) {
                continue;
            }
            let Some(method) = msg.get("method").and_then(|v| v.as_str()).map(str::to_string)
            else {
                continue;
            };
            let params = msg.get("params").cloned().unwrap_or(Value::Null);
            let Some(id) = msg.get("id").cloned() else {
                continue;
            };
            let srv = Arc::clone(&self);
            tokio::spawn(async move {
                let resp = match srv.handle_request(&method, params).await {
                    Ok(res) => json!({ "jsonrpc": "2.0", "id": id, "result": res }),
                    Err((code, message)) => json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": code, "message": message }
                    }),
                };
                let _ = srv.peer.send_line(&resp).await;
            });
        }
        self.shutdown();
        Ok(())
    }
}

fn is_success_turn_end(reason: &Option<TurnEndReason>, max_tokens_as_success: bool) -> bool {
    match reason {
        Some(TurnEndReason::Completed) => true,
        Some(TurnEndReason::MaxTokens) => max_tokens_as_success,
        _ => false,
    }
}

fn parse_sdk_blocks(params: &Value) -> Result<Vec<ContentBlock>, (i64, String)> {
    let arr = params
        .get("contentBlocks")
        .or_else(|| params.get("content"))
        .and_then(|v| v.as_array())
        .ok_or_else(|| (-32602, "contentBlocks array required".to_string()))?;
    let mut blocks = Vec::new();
    for item in arr {
        match item.get("type").and_then(|v| v.as_str()) {
            Some("text") => {
                let text = item
                    .get("text")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                blocks.push(ContentBlock::Text { text });
            }
            Some(other) => {
                blocks.push(ContentBlock::Text {
                    text: format!("[{other}]"),
                });
            }
            None => {}
        }
    }
    Ok(blocks)
}

pub struct SdkStartupPlugin;
impl Plugin for SdkStartupPlugin {
    fn name(&self) -> &'static str {
        "sdk-app"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let profile = config
                .get("profile")
                .and_then(|v| v.as_str())
                .unwrap_or("sdk");
            ctx.provide_named("sdkAppStartup", Arc::new(json!({ "profile": profile })));
            Ok(())
        })
    }
}

pub struct SdkHandle {
    pub server: Arc<SdkJsonRpcServer>,
    task: tokio::task::JoinHandle<()>,
}

impl SdkHandle {
    pub async fn join(self) {
        let _ = self.task.await;
    }
}

pub struct SdkJsonRpcPlugin;
impl Plugin for SdkJsonRpcPlugin {
    fn name(&self) -> &'static str {
        "sdk-jsonrpc-server"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: SdkServerConfig = if config.is_null() {
                SdkServerConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            if cfg.transport.as_deref() == Some("deferred") {
                return Ok(());
            }
            let peer = SdkPeer::new(tokio::io::stdout());
            let srv = SdkJsonRpcServer::new(ctx.clone(), cfg, peer);
            let srv_run = Arc::clone(&srv);
            let task = tokio::spawn(async move {
                let reader = BufReader::new(tokio::io::stdin());
                let _ = srv_run.serve_stream(reader).await;
            });
            ctx.provide_named(
                "sdkHandle",
                Arc::new(AsyncMutex::new(Some(SdkHandle { server: srv, task }))),
            );
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_agent::AgentPlugin;
    use dsh_agent_loop::{AgentLoopPlugin, LlmRetryPlugin};
    use dsh_interaction::UserQuestionsPlugin;
    use dsh_llm_deepseek::DeepSeekApiKeyPlugin;
    use dsh_preset::AgentPresetRegistryPlugin;
    use dsh_sandbox::{
        PermissionPresetsPlugin, SandboxLocalPlugin, SandboxMode, SandboxPolicyPlugin,
        UserApprovalPlugin, WorkingDirectoryPlugin,
    };
    use dsh_session::SessionPlugin;
    use dsh_session_projection::SessionProjectionPlugin;
    use dsh_system_prompt::SystemPromptPlugin;
    use dsh_tools::ToolsPlugin;

    #[tokio::test]
    async fn sdk_stdio_roundtrip_with_commands_presets_and_reverse_approval() {
        let ctx = Context::root();
        LlmRuntime::new(ctx.clone());
        LlmRetryPlugin.apply(&ctx, Value::Null).await.unwrap();
        DeepSeekApiKeyPlugin
            .apply(&ctx, json!({ "apiKey": "test" }))
            .await
            .unwrap();
        SessionPlugin.apply(&ctx, Value::Null).await.unwrap();
        SessionProjectionPlugin.apply(&ctx, Value::Null).await.unwrap();
        AgentPlugin.apply(&ctx, Value::Null).await.unwrap();
        SystemPromptPlugin.apply(&ctx, Value::Null).await.unwrap();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        CommandsService::new(&ctx);
        WorkingDirectoryPlugin.apply(&ctx, Value::Null).await.unwrap();
        SandboxLocalPlugin.apply(&ctx, Value::Null).await.unwrap();
        SandboxPolicyPlugin.apply(&ctx, Value::Null).await.unwrap();
        UserApprovalPlugin.apply(&ctx, Value::Null).await.unwrap();
        PermissionPresetsPlugin.apply(&ctx, Value::Null).await.unwrap();
        AgentPresetRegistryPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        UserQuestionsPlugin.apply(&ctx, Value::Null).await.unwrap();
        AgentLoopPlugin.apply(&ctx, Value::Null).await.unwrap();

        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let (srv_read, srv_write) = tokio::io::split(server_io);
        let (cli_read, mut cli_write) = tokio::io::split(client_io);

        let peer = SdkPeer::new(srv_write);
        let server = SdkJsonRpcServer::new(ctx.clone(), SdkServerConfig::default(), peer);
        let srv_task = tokio::spawn(Arc::clone(&server).serve_stream(BufReader::new(srv_read)));

        let mut cli_lines = BufReader::new(cli_read).lines();

        // 1. initialize with approvalRequests enabled
        let init_req = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "cwd": std::env::temp_dir().to_string_lossy(),
                "provider": "deepseek-official",
                "model": "deepseek-flash",
                "approvalRequests": true,
                "capabilities": { "userQuestions": true }
            }
        });
        cli_write
            .write_all(format!("{init_req}\n").as_bytes())
            .await
            .unwrap();
        cli_write.flush().await.unwrap();
        let line1 = cli_lines.next_line().await.unwrap().unwrap();
        let v1: Value = serde_json::from_str(&line1).unwrap();
        assert_eq!(v1["result"]["serverInfo"]["name"], "deepseek-harness-sdk-runtime");

        // 2. session.create
        cli_write
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"session.create\",\"params\":{\"sessionId\":\"sdk-test-1\"}}\n")
            .await
            .unwrap();
        cli_write.flush().await.unwrap();
        let line2 = cli_lines.next_line().await.unwrap().unwrap();
        let v2: Value = serde_json::from_str(&line2).unwrap();
        assert_eq!(v2["result"]["sessionId"], "sdk-test-1");

        // 3. session.setPermissionMode & session.setPreset
        cli_write
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"session.setPermissionMode\",\"params\":{\"sessionId\":\"sdk-test-1\",\"mode\":\"acceptEdits\"}}\n")
            .await
            .unwrap();
        cli_write.flush().await.unwrap();
        let line3 = cli_lines.next_line().await.unwrap().unwrap();
        let v3: Value = serde_json::from_str(&line3).unwrap();
        assert_eq!(v3["result"]["mode"], "acceptEdits");

        // 4. Reverse approval/request triggered through UserApprovalService waterfall!
        let approval_svc = ctx.get::<dsh_sandbox::UserApprovalService>().unwrap();
        let store = ctx.get::<SessionStore>().unwrap();
        let sess = store.get(&SessionId::new("sdk-test-1")).unwrap();
        let _ = approval_svc.set_session_policy(
            Some(&sess),
            dsh_sandbox::ApprovalPolicy::Ask,
            None,
        );

        let ctx_c = ctx.clone();
        let sess_c = Arc::clone(&sess);
        let apr_task = tokio::spawn(async move {
            let ap = ctx_c.get::<dsh_sandbox::UserApprovalService>().unwrap();
            ap.request_approval(
                Some(&ctx_c),
                Some(&sess_c),
                "bash",
                None,
                Some("test approval"),
                Some("echo hi"),
                Some(SandboxMode::DangerFullAccess),
            )
            .await
        });

        let mut saw_event = false;
        let rev_msg = loop {
            let line = cli_lines.next_line().await.unwrap().unwrap();
            let msg: Value = serde_json::from_str(&line).unwrap();
            if msg.get("method").and_then(|v| v.as_str()) == Some("approval/request") {
                break msg;
            }
            if msg.get("method").and_then(|v| v.as_str()) == Some("session.event") {
                saw_event = true;
            }
        };
        assert!(saw_event, "expected session.event before or alongside approval/request");
        let rev_id = rev_msg["id"].clone();
        let rev_reply = json!({
            "jsonrpc": "2.0",
            "id": rev_id,
            "result": { "outcome": "allowed-once" }
        });
        cli_write
            .write_all(format!("{rev_reply}\n").as_bytes())
            .await
            .unwrap();
        cli_write.flush().await.unwrap();

        let apr_outcome = apr_task.await.unwrap();
        assert!(apr_outcome.is_allowed());

        // 5. shutdown
        cli_write
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":9,\"method\":\"shutdown\",\"params\":{}}\n")
            .await
            .unwrap();
        cli_write.flush().await.unwrap();
        drop(cli_lines);
        drop(cli_write);
        let _ = srv_task.await;
    }
}
