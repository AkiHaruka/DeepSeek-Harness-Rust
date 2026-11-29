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

mod prompt;
mod query_activity;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use dsh_agent::{
    Agent, AgentAssistantStreamEvent, AgentErrorEvent, AgentRegistry, AgentStatus,
    AgentStatusEvent, AssistantStreamFrame, ModelSelection,
};
use dsh_boot::LoaderService;
use dsh_commands::{CommandResult, CommandsService, parse_command};
use dsh_cordis::{BoxFuture, Context, Disposer, EventOptions, Plugin};
use dsh_interaction::{UserQuestionAnswer, UserQuestionWaterfallRequest};
use dsh_llm::{ContentBlock, LlmRuntime, MessageSource, create_user_message};
use prompt::{PromptInput, resolve_time_zone};
use query_activity::QueryActivity;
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
use tokio::sync::{Mutex as AsyncMutex, oneshot, watch};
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

type SharedSessionCreation = watch::Receiver<Option<Result<Arc<SdkSessionRecord>, (i64, String)>>>;

struct SdkSessionRecord {
    agent: Arc<dyn Agent>,
    last_error: RwLock<Option<(u64, String)>>,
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
    max_tokens: Option<u64>,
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
            max_tokens: None,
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
    init_tx: watch::Sender<bool>,
    init_rx: watch::Receiver<bool>,
    sessions: RwLock<HashMap<SessionId, Arc<SdkSessionRecord>>>,
    session_creations: AsyncMutex<HashMap<SessionId, SharedSessionCreation>>,
    scheduled_sessions: AsyncMutex<HashMap<SessionId, SharedSessionCreation>>,
    active_queries: RwLock<Vec<Arc<QueryActivity>>>,
    shutting_down: RwLock<bool>,
    shutdown_lock: AsyncMutex<()>,
    disposers: RwLock<Vec<Disposer>>,
}

impl SdkJsonRpcServer {
    pub fn new(ctx: Context, config: SdkServerConfig, peer: Arc<SdkPeer>) -> Arc<Self> {
        let (init_tx, init_rx) = watch::channel(false);
        let server = Arc::new(Self {
            ctx: ctx.clone(),
            config,
            peer,
            init: RwLock::new(SdkInitState::default()),
            init_tx,
            init_rx,
            sessions: RwLock::new(HashMap::new()),
            session_creations: AsyncMutex::new(HashMap::new()),
            scheduled_sessions: AsyncMutex::new(HashMap::new()),
            active_queries: RwLock::new(Vec::new()),
            shutting_down: RwLock::new(false),
            shutdown_lock: AsyncMutex::new(()),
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
                let mut err_guard = rec.last_error.write();
                if err_guard
                    .as_ref()
                    .is_some_and(|(at_seq, _)| notif.event.seq.0 >= *at_seq)
                {
                    *err_guard = None;
                }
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
                *rec.last_error.write() = Some((ev.agent.session().seq(), ev.error.clone()));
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

        let srv_sched = Arc::clone(&server);
        let d9 = ctx.on_waterfall::<SessionId, anyhow::Result<Arc<dyn Agent>>, _>(
            "schedule/resolve-agent",
            EventOptions::default(),
            move |sid, _next| {
                let srv = Arc::clone(&srv_sched);
                Box::pin(async move { srv.resolve_scheduled_agent(sid).await })
            },
        );

        server
            .disposers
            .write()
            .extend([d1, d2, d3, d4, d5, d6, d7, d8, d9]);
        server
    }

    async fn wait_for_initialization(&self) {
        let mut rx = self.init_rx.clone();
        while !*rx.borrow_and_update() {
            if rx.changed().await.is_err() {
                break;
            }
        }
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

    fn assert_live_agent(&self, rec: &SdkSessionRecord, session_id: &str) -> Result<(), (i64, String)> {
        if let Some(agents) = self.ctx.get::<AgentRegistry>()
            && agents.get(rec.agent.id()).is_some_and(|a| Arc::ptr_eq(&a, &rec.agent))
        {
            return Ok(());
        }
        Err((
            -32000,
            format!("session agent was disposed outside the server: {session_id}"),
        ))
    }

    pub async fn shutdown(&self) {
        let _guard = self.shutdown_lock.lock().await;
        *self.shutting_down.write() = true;
        let _ = self.init_tx.send(true);
        let queries = std::mem::take(&mut *self.active_queries.write());
        for q in queries {
            q.close();
        }
        let drained = std::mem::take(&mut *self.disposers.write());
        for d in drained {
            d.dispose();
        }
        self.scheduled_sessions.lock().await.clear();
        let recs: Vec<_> = self.sessions.write().drain().collect();
        let roots: Vec<Arc<dyn Agent>> = recs.iter().map(|(_, r)| Arc::clone(&r.agent)).collect();
        if let Some(subagents) = self.ctx.get::<SubagentService>() {
            subagents.drain_descendants(&roots).await;
        }
        let agents = self.ctx.get::<AgentRegistry>();
        for (_, rec) in recs {
            if let Some(ref reg) = agents {
                if !reg.dispose_and_wait(rec.agent.id()).await {
                    rec.agent.cancel(AgentCancelCause::Disposed);
                    let _ = rec.agent.when_idle().await;
                }
            } else {
                rec.agent.cancel(AgentCancelCause::Disposed);
                let _ = rec.agent.when_idle().await;
            }
        }
    }

    async fn resolve_scheduled_agent(&self, sid: SessionId) -> anyhow::Result<Arc<dyn Agent>> {
        self.wait_for_initialization().await;
        if *self.shutting_down.read() {
            anyhow::bail!("SDK server is shutting down");
        }
        if let Some(rec) = self.sessions.read().get(&sid).cloned() {
            self.assert_live_agent(&rec, sid.as_str())
                .map_err(|(_, msg)| anyhow::anyhow!(msg))?;
            return Ok(Arc::clone(&rec.agent));
        }
        let pending = { self.session_creations.lock().await.get(&sid).cloned() };
        if let Some(rx) = pending {
            let rec = await_shared_creation(rx)
                .await
                .map_err(|(_, msg)| anyhow::anyhow!(msg))?;
            self.assert_live_agent(&rec, sid.as_str())
                .map_err(|(_, msg)| anyhow::anyhow!(msg))?;
            return Ok(Arc::clone(&rec.agent));
        }
        let rx = self.open_session_shared(&sid, true, None).await;
        self.scheduled_sessions.lock().await.insert(sid.clone(), rx.clone());
        match await_shared_creation(rx).await {
            Ok(rec) => Ok(Arc::clone(&rec.agent)),
            Err((_, msg)) => {
                self.scheduled_sessions.lock().await.remove(&sid);
                anyhow::bail!(msg);
            }
        }
    }

    async fn open_session_shared(
        &self,
        sid: &SessionId,
        resume: bool,
        permission_mode: Option<String>,
    ) -> SharedSessionCreation {
        let (tx, rx) = watch::channel(None);
        {
            let mut creations = self.session_creations.lock().await;
            if let Some(existing) = creations.get(sid) {
                return existing.clone();
            }
            creations.insert(sid.clone(), rx.clone());
        }
        let res = self.create_session_inner(sid, resume, permission_mode).await;
        self.session_creations.lock().await.remove(sid);
        let _ = tx.send(Some(res));
        rx
    }

    async fn create_session_inner(
        &self,
        sid: &SessionId,
        resume: bool,
        permission_mode: Option<String>,
    ) -> Result<Arc<SdkSessionRecord>, (i64, String)> {
        let init = self.init.read().clone();
        let store = self
            .ctx
            .get::<SessionStore>()
            .ok_or_else(|| (-32603, "session store unavailable".to_string()))?;
        let agents = self
            .ctx
            .get::<AgentRegistry>()
            .ok_or_else(|| (-32603, "agent registry unavailable".to_string()))?;

        if let Some(ref mode) = permission_mode {
            let presets = self.ctx.get::<PermissionPresetsService>().ok_or_else(|| {
                (
                    -32603,
                    "session/resume permissionMode requires the permission-presets service"
                        .to_string(),
                )
            })?;
            let _ = presets
                .get(mode)
                .ok_or_else(|| (-32602, format!("unknown permission preset {mode:?}")))?;
        }

        let sess = if resume {
            let s = store
                .resume(sid, Some(&init.cwd.to_string_lossy()))
                .await
                .map_err(|e| (-32602, e.to_string()))?;
            if s.header().origin.as_deref() == Some("subagent") {
                return Err((
                    -32602,
                    format!(
                        "subagent session \"{}\" cannot be resumed directly; resume its root session instead",
                        sid.as_str()
                    ),
                ));
            }
            if let Some(ref mode) = permission_mode
                && let Some(presets) = self.ctx.get::<PermissionPresetsService>()
            {
                presets
                    .apply_preset(Some(&s), mode)
                    .map_err(|e| (-32602, e.to_string()))?;
            }
            s
        } else {
            match store.get(sid) {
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
            }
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
        self.sessions.write().insert(sid.clone(), Arc::clone(&rec));
        Ok(rec)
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
        self.scheduled_sessions.lock().await.remove(&sid);
        if let Some(existing) = self.sessions.read().get(&sid).cloned() {
            return Ok(existing);
        }
        let pending = { self.session_creations.lock().await.get(&sid).cloned() };
        if let Some(pending) = pending {
            return await_shared_creation(pending).await;
        }
        let rx = self.open_session_shared(&sid, false, None).await;
        await_shared_creation(rx).await
    }

    pub async fn handle_request(&self, method: &str, params: Value) -> Result<Value, (i64, String)> {
        if *self.shutting_down.read() && method != "shutdown" {
            return Err((-32000, "SDK server is shutting down".into()));
        }
        match method {
            "initialize" => {
                if let Some(loader) = self.ctx.get::<LoaderService>() {
                    loader.wait().await;
                }
                if let Some(val) = params.get("approvalRequests")
                    && !val.is_boolean()
                {
                    return Err((-32602, "initialize approvalRequests must be a boolean".into()));
                }
                let reasoning_effort = match params.get("reasoningEffort") {
                    Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
                    Some(_) => {
                        return Err((
                            -32602,
                            "initialize reasoningEffort must be a non-empty string".into(),
                        ));
                    }
                    None => None,
                };
                let max_tokens = match params.get("maxTokens") {
                    Some(v) => match v.as_u64() {
                        Some(n) if n > 0 => Some(n),
                        _ => {
                            return Err((
                                -32602,
                                "initialize maxTokens must be a positive safe integer".into(),
                            ));
                        }
                    },
                    None => None,
                };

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

                {
                    let mut guard = self.init.write();
                    guard.initialized = true;
                    guard.cwd = cwd_raw;
                    guard.provider = provider;
                    guard.model = model;
                    guard.reasoning_effort = reasoning_effort;
                    guard.max_tokens = max_tokens;
                    guard.approval_requests = approval_requests;
                    guard.user_questions = user_questions;
                }
                let _ = self.init_tx.send(true);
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
            "session/prompt" | "session.prompt" | "session/run" | "session.run" => {
                let input = PromptInput::parse(&params)?;
                let sid = input.session_id.clone();
                let rec = self.get_or_create_session(&sid).await?;
                self.assert_live_agent(&rec, &sid)?;
                let source = MessageSource::user_in_time_zone(input.time_zone.clone());
                let blocks = input.admit(&self.ctx).await?;
                self.assert_live_agent(&rec, &sid)?;
                let user_msg = create_user_message(blocks, source);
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
                if let Some(obj) = params.as_object()
                    && obj.keys().any(|k| {
                        !matches!(
                            k.as_str(),
                            "sessionId" | "contentBlocks" | "content" | "timeZone"
                        )
                    })
                {
                    return Err((
                        -32602,
                        "session/query requires a non-empty sessionId and contentBlocks, with an optional timeZone".into(),
                    ));
                }
                if params.get("timeZone").is_some() {
                    let _ = resolve_time_zone(params.get("timeZone"), false)?;
                }
                let input = PromptInput::parse(&params)?;
                let sid = input.session_id.clone();
                let rec = self.get_or_create_session(&sid).await?;
                self.assert_live_agent(&rec, &sid)?;
                let source = MessageSource::user_in_time_zone(input.time_zone.clone());
                let command = input.command_line().map(str::to_owned);
                let blocks = input.admit(&self.ctx).await?;
                self.assert_live_agent(&rec, &sid)?;
                if let Some(line) = command
                    && let Some(parsed) = parse_command(&line)
                    && let Some(cmds) = self.ctx.get::<CommandsService>()
                    && cmds.resolve(&self.ctx, &parsed.name).is_some()
                {
                    let activity =
                        QueryActivity::start(&self.ctx, Arc::clone(&rec.agent), Arc::clone(&self.peer));
                    self.active_queries.write().push(Arc::clone(&activity));
                    let exec_res = cmds
                        .execute(
                            &self.ctx,
                            Arc::clone(&rec.agent),
                            &line,
                            "sdk",
                            blocks
                                .into_iter()
                                .filter(|block| matches!(block, ContentBlock::Image { .. }))
                                .collect(),
                            CancellationToken::new(),
                        )
                        .await;
                    let exec = match exec_res {
                        Ok(exec) => exec,
                        Err(e) => {
                            activity.close();
                            return Err((-32603, e.to_string()));
                        }
                    };
                    activity.accept(exec.command_id.clone(), &exec.result);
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
                let user_msg = create_user_message(blocks, source);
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
                if *self.shutting_down.read() {
                    return Err((-32000, "SDK server is shutting down".into()));
                }
                let Some(obj) = params.as_object() else {
                    return Err((-32602, "session/resume requires params object".into()));
                };
                if let Some(unknown) = obj
                    .keys()
                    .find(|k| !matches!(k.as_str(), "sessionId" | "permissionMode"))
                {
                    return Err((
                        -32602,
                        format!(
                            "unknown session/resume parameter {unknown:?}; expected sessionId and optional permissionMode"
                        ),
                    ));
                }
                let raw_sid = obj
                    .get("sessionId")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        (
                            -32602,
                            "session/resume requires a non-empty sessionId string".to_string(),
                        )
                    })?;
                let permission_mode = match obj.get("permissionMode") {
                    Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
                    Some(_) => {
                        return Err((
                            -32602,
                            "session/resume permissionMode must be a non-empty string".into(),
                        ));
                    }
                    None => None,
                };
                let sid = SessionId::new(raw_sid);

                let scheduled = { self.scheduled_sessions.lock().await.get(&sid).cloned() };
                if let Some(scheduled) = scheduled {
                    if permission_mode.is_some() {
                        return Err((
                            -32602,
                            "cannot override permissions of a session already restored by a reminder; use /permission".into(),
                        ));
                    }
                    self.scheduled_sessions.lock().await.remove(&sid);
                    let rec = await_shared_creation(scheduled).await?;
                    self.assert_live_agent(&rec, raw_sid)?;
                    return Ok(json!({}));
                }

                if self.sessions.read().contains_key(&sid)
                    || self.session_creations.lock().await.contains_key(&sid)
                {
                    return Err((
                        -32602,
                        format!("SDK session is already open or opening: {raw_sid}"),
                    ));
                }
                let rx = self.open_session_shared(&sid, true, permission_mode).await;
                let _ = await_shared_creation(rx).await?;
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
                if !self.init.read().initialized {
                    return Err((-32002, "SDK server is not initialized".into()));
                }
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
                let subagents = self.ctx.get::<SubagentService>();
                let reason = loop {
                    self.assert_live_agent(&rec, raw_sid)?;
                    let r = rec.agent.when_idle().await;
                    let idle_seq = rec.agent.session().seq();
                    let children_busy = match subagents {
                        Some(ref sub) => sub.wait_for_tree_work(&rec.agent).await,
                        None => false,
                    };
                    self.assert_live_agent(&rec, raw_sid)?;
                    if !children_busy
                        && rec.agent.status() == AgentStatus::Idle
                        && rec.agent.session().seq() == idle_seq
                    {
                        break r;
                    }
                };
                if !is_success_turn_end(&reason, self.config.max_tokens_as_success)
                    && let Some((_, err)) = rec.last_error.read().clone()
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
                self.shutdown().await;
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
        self.shutdown().await;
        Ok(())
    }
}

async fn await_shared_creation(
    mut rx: SharedSessionCreation,
) -> Result<Arc<SdkSessionRecord>, (i64, String)> {
    loop {
        if let Some(res) = rx.borrow_and_update().clone() {
            return res;
        }
        if rx.changed().await.is_err() {
            return Err((-32603, "session creation task dropped".to_string()));
        }
    }
}

fn is_success_turn_end(reason: &Option<TurnEndReason>, max_tokens_as_success: bool) -> bool {
    match reason {
        Some(TurnEndReason::Completed) => true,
        Some(TurnEndReason::MaxTokens) => max_tokens_as_success,
        _ => false,
    }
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
}

impl SdkHandle {
    pub async fn join(self) -> anyhow::Result<()> {
        self.server.serve_stream(BufReader::new(tokio::io::stdin())).await
    }
}

pub struct SdkJsonRpcPlugin;
impl Plugin for SdkJsonRpcPlugin {
    fn name(&self) -> &'static str {
        "sdk-jsonrpc-server"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["agents", "workingDirectory"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: SdkServerConfig = if config.is_null() {
                SdkServerConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            if cfg.transport.as_deref() == Some("deferred") {
                ctx.provide_named("sdkSessionActivation", Arc::new(json!({ "ready": true })));
                return Ok(());
            }
            let peer = SdkPeer::new(tokio::io::stdout());
            let srv = SdkJsonRpcServer::new(ctx.clone(), cfg, peer);
            ctx.provide_named(
                "sdkHandle",
                Arc::new(AsyncMutex::new(Some(SdkHandle { server: srv }))),
            );
            ctx.provide_named("sdkSessionActivation", Arc::new(json!({ "ready": true })));
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_agent::{AgentFactory, AgentPlugin, InboxTarget};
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
    use dsh_subagent::SubagentSpawnInProcessPlugin;
    use dsh_llm::UserMessage;
    use dsh_session::TurnEndReason;
    use std::sync::{Mutex, Weak};

    struct ShutdownTestAgent {
        session: Arc<dsh_session::Session>,
        kind: &'static str,
        server: Arc<Mutex<Option<Weak<SdkJsonRpcServer>>>>,
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    impl Agent for ShutdownTestAgent {
        fn id(&self) -> &SessionId {
            self.session.id()
        }

        fn session(&self) -> &Arc<dsh_session::Session> {
            &self.session
        }

        fn status(&self) -> AgentStatus {
            AgentStatus::Idle
        }

        fn send(&self, _message: UserMessage, _target: InboxTarget, _wakeup: bool) {}

        fn cancel_with_options(&self, _cause: AgentCancelCause, _keep_inbox: bool) {
            if self.kind == "child" {
                let mut events = self.events.lock().unwrap();
                if !events.contains(&"drain-child") {
                    let server = self.server.lock().unwrap().as_ref().unwrap().upgrade().unwrap();
                    assert!(server.sessions.read().is_empty());
                    events.extend(["sessions-cleared", "drain-child"]);
                }
            } else {
                self.events.lock().unwrap().push("release-root");
            }
        }

        fn when_idle<'a>(&'a self) -> dsh_cordis::BoxFuture<'a, Option<TurnEndReason>> {
            Box::pin(async { None })
        }
    }

    struct ShutdownTestAgentFactory {
        server: Arc<Mutex<Option<Weak<SdkJsonRpcServer>>>>,
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    impl AgentFactory for ShutdownTestAgentFactory {
        fn create<'a>(
            &'a self,
            session: Arc<dsh_session::Session>,
            _selection: ModelSelection,
        ) -> dsh_cordis::BoxFuture<'a, anyhow::Result<Arc<dyn Agent>>> {
            let kind = if session.id().as_str() == "shutdown-root" { "root" } else { "child" };
            Box::pin(async move {
                Ok(Arc::new(ShutdownTestAgent {
                    session,
                    kind,
                    server: Arc::clone(&self.server),
                    events: Arc::clone(&self.events),
                }) as Arc<dyn Agent>)
            })
        }
    }

    #[tokio::test]
    async fn shutdown_drains_descendants_after_clearing_sessions_before_releasing_root() {
        let ctx = Context::root();
        let store = SessionStore::new(ctx.clone());
        let agents = AgentRegistry::new(ctx.clone());
        let server_ref = Arc::new(Mutex::new(None));
        let events = Arc::new(Mutex::new(Vec::new()));
        agents.set_factory(Arc::new(ShutdownTestAgentFactory {
            server: Arc::clone(&server_ref),
            events: Arc::clone(&events),
        }));

        let root_session = store
            .create(SessionId::new("shutdown-root"), SessionHeaderMeta::default())
            .unwrap();
        let root = agents
            .create(
                root_session,
                ModelSelection {
                    provider: "test".into(),
                    model: "test".into(),
                    reasoning_effort: None,
                },
            )
            .await
            .unwrap();
        let peer = SdkPeer::new(tokio::io::sink());
        let server = SdkJsonRpcServer::new(ctx.clone(), SdkServerConfig::default(), peer);
        *server_ref.lock().unwrap() = Some(Arc::downgrade(&server));
        server.sessions.write().insert(
            root.id().clone(),
            Arc::new(SdkSessionRecord {
                agent: Arc::clone(&root),
                last_error: RwLock::new(None),
                last_projection_json: RwLock::new(None),
            }),
        );

        let subagents = SubagentService::new(&ctx);
        SubagentSpawnInProcessPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        subagents
            .start_activation(dsh_subagent::SubagentActivationSpec {
                parent_session_id: root.id().clone(),
                provider: "spawn".into(),
                prompt: "test".into(),
                description: "test child".into(),
                name: Some("test-child".into()),
                max_depth: 2,
                model_override: None,
                agent_preset: None,
                delivery: dsh_subagent::SubagentDeliveryTarget::Parent,
            })
            .await
            .unwrap();

        server.shutdown().await;
        assert_eq!(
            *events.lock().unwrap(),
            ["sessions-cleared", "drain-child", "release-root"]
        );
        assert!(server.sessions.read().is_empty());
    }

    #[tokio::test]
    async fn sdk_stdio_roundtrip_with_commands_presets_and_reverse_approval() {
        let ctx = Context::root();
        LlmRuntime::new(ctx.clone());
        DeepSeekApiKeyPlugin
            .apply(&ctx, json!({ "apiKey": "test" }))
            .await
            .unwrap();
        SessionPlugin.apply(&ctx, Value::Null).await.unwrap();
        SessionProjectionPlugin.apply(&ctx, Value::Null).await.unwrap();
        LlmRetryPlugin.apply(&ctx, Value::Null).await.unwrap();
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
                None,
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

    #[tokio::test]
    async fn time_zone_canonicalizes_aliases_and_rejects_invalid_values() {
        assert_eq!(prompt::known_time_zone("UTC").as_deref(), Some("UTC"));
        assert_eq!(prompt::known_time_zone("Etc/UTC").as_deref(), Some("UTC"));
        assert_eq!(
            prompt::known_time_zone("US/Eastern").as_deref(),
            Some("America/New_York")
        );
        assert_eq!(
            prompt::known_time_zone("Asia/Chongqing").as_deref(),
            Some("Asia/Shanghai")
        );
        for bad in ["", " UTC", "CST", "+08:00", "Not/A_Real_Zone", "Etc/Unknown"] {
            assert!(
                prompt::known_time_zone(bad).is_none(),
                "expected invalid timezone {bad:?} to be rejected"
            );
        }
    }

    #[tokio::test]
    async fn sdk_activation_schedule_waterfall_query_completed_and_shutdown() {
        let ctx = Context::root();
        LlmRuntime::new(ctx.clone());
        DeepSeekApiKeyPlugin
            .apply(&ctx, json!({ "apiKey": "test" }))
            .await
            .unwrap();
        SessionPlugin.apply(&ctx, Value::Null).await.unwrap();
        SessionProjectionPlugin.apply(&ctx, Value::Null).await.unwrap();
        LlmRetryPlugin.apply(&ctx, Value::Null).await.unwrap();
        AgentPlugin.apply(&ctx, Value::Null).await.unwrap();
        SystemPromptPlugin.apply(&ctx, Value::Null).await.unwrap();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        let cmds = CommandsService::new(&ctx);
        WorkingDirectoryPlugin.apply(&ctx, Value::Null).await.unwrap();
        SandboxLocalPlugin.apply(&ctx, Value::Null).await.unwrap();
        SandboxPolicyPlugin.apply(&ctx, Value::Null).await.unwrap();
        UserApprovalPlugin.apply(&ctx, Value::Null).await.unwrap();
        PermissionPresetsPlugin.apply(&ctx, Value::Null).await.unwrap();
        AgentPresetRegistryPlugin.apply(&ctx, Value::Null).await.unwrap();
        UserQuestionsPlugin.apply(&ctx, Value::Null).await.unwrap();
        AgentLoopPlugin.apply(&ctx, Value::Null).await.unwrap();

        cmds.register(
            &ctx,
            dsh_commands::CommandDefinition {
                definition_id: Some("test-ping".into()),
                name: "ping".into(),
                description: "state command".into(),
                input_hint: None,
                record_input: false,
                handler: Arc::new(|_| Box::pin(async { CommandResult::ok("pong") })),
            },
        )
        .unwrap();

        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let (srv_read, srv_write) = tokio::io::split(server_io);
        let (cli_read, mut cli_write) = tokio::io::split(client_io);

        let peer = SdkPeer::new(srv_write);
        let server = SdkJsonRpcServer::new(ctx.clone(), SdkServerConfig::default(), peer);
        let srv_task = tokio::spawn(Arc::clone(&server).serve_stream(BufReader::new(srv_read)));
        let mut cli_lines = BufReader::new(cli_read).lines();

        // Pre-seed a saved session so schedule/resolve-agent can resume it after initialize.
        let store = ctx.get::<SessionStore>().unwrap();
        let saved_id = SessionId::new("sched-saved");
        let saved = store.create(saved_id.clone(), SessionHeaderMeta::default()).unwrap();
        saved
            .append(
                dsh_session::SessionEventData::UserMessage(dsh_llm::create_user_message(
                    vec![ContentBlock::Text {
                        text: "earlier".into(),
                    }],
                    MessageSource::User,
                )),
                Some(dsh_session::SurfaceOp::append()),
                None,
            )
            .unwrap();
        store.flush(&saved_id).await.unwrap();

        // Fire schedule/resolve-agent BEFORE initialize: it must wait on initialization barrier.
        let ctx_w = ctx.clone();
        let sid_w = saved_id.clone();
        let sched_task = tokio::spawn(async move {
            ctx_w
                .waterfall::<SessionId, anyhow::Result<Arc<dyn Agent>>, _>(
                    "schedule/resolve-agent",
                    sid_w,
                    |_| Box::pin(async { Err(anyhow::anyhow!("fallback unused")) }),
                )
                .await
        });
        tokio::task::yield_now().await;
        assert!(!sched_task.is_finished(), "schedule waterfall must block until initialize");

        // Now initialize via RPC.
        let init_req = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "cwd": std::env::temp_dir().to_string_lossy(),
                "provider": "deepseek-official",
                "model": "deepseek-flash",
            }
        });
        cli_write
            .write_all(format!("{init_req}\n").as_bytes())
            .await
            .unwrap();
        cli_write.flush().await.unwrap();
        let line1 = tokio::time::timeout(Duration::from_secs(3), cli_lines.next_line())
            .await
            .expect("timeout waiting for initialize response")
            .unwrap()
            .unwrap();
        let v1: Value = serde_json::from_str(&line1).unwrap();
        assert_eq!(v1["result"]["serverInfo"]["name"], "deepseek-harness-sdk-runtime");

        let resolved_agent = tokio::time::timeout(Duration::from_secs(3), sched_task)
            .await
            .expect("timeout waiting for sched_task")
            .unwrap()
            .unwrap();
        assert_eq!(resolved_agent.id().as_str(), "sched-saved");

        // session/resume on the scheduled session rejects permissionMode override, then succeeds without it.
        cli_write
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"session/resume\",\"params\":{\"sessionId\":\"sched-saved\",\"permissionMode\":\"acceptEdits\"}}\n")
            .await
            .unwrap();
        cli_write.flush().await.unwrap();
        let v2_line = tokio::time::timeout(Duration::from_secs(3), cli_lines.next_line())
            .await
            .expect("timeout waiting for v2 resume reject")
            .unwrap()
            .unwrap();
        let v2: Value = serde_json::from_str(&v2_line).unwrap();
        assert!(v2["error"]["message"].as_str().unwrap().contains("cannot override permissions"));

        cli_write
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"session/resume\",\"params\":{\"sessionId\":\"sched-saved\"}}\n")
            .await
            .unwrap();
        cli_write.flush().await.unwrap();
        let v3_line = tokio::time::timeout(Duration::from_secs(3), cli_lines.next_line())
            .await
            .expect("timeout waiting for v3 resume ok")
            .unwrap()
            .unwrap();
        let v3: Value = serde_json::from_str(&v3_line).unwrap();
        assert!(v3["result"].is_object());

        // session/query running /ping emits session.query.completed with matching commandId.
        cli_write
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"session/query\",\"params\":{\"sessionId\":\"sched-saved\",\"contentBlocks\":[{\"type\":\"text\",\"text\":\"/ping\"}]}}\n")
            .await
            .unwrap();
        cli_write.flush().await.unwrap();

        let mut query_resp: Option<Value> = None;
        let mut completed_notif: Option<Value> = None;
        while query_resp.is_none() || completed_notif.is_none() {
            let line = tokio::time::timeout(Duration::from_secs(3), cli_lines.next_line())
                .await
                .expect("timeout waiting for query_resp / session.query.completed")
                .unwrap()
                .unwrap();
            let v: Value = serde_json::from_str(&line).unwrap();
            if v.get("id") == Some(&json!(4)) {
                query_resp = Some(v);
            } else if v.get("method").and_then(|m| m.as_str()) == Some("session.query.completed") {
                completed_notif = Some(v);
            }
        }
        let q_res = &query_resp.unwrap()["result"];
        let c_params = &completed_notif.unwrap()["params"];
        assert_eq!(q_res["kind"], "command");
        assert_eq!(q_res["execution"]["commandId"], c_params["commandId"]);
        assert_eq!(c_params["finishReason"], "completed");
        assert_eq!(c_params["finalResponse"], "pong");

        // Unrelated agent must survive SDK shutdown while SDK-owned agent is disposed.
        let outside_sess = store.create(SessionId::new("outside-agent"), SessionHeaderMeta::default()).unwrap();
        let agents = ctx.get::<AgentRegistry>().unwrap();
        let _outside = agents
            .create(
                outside_sess,
                ModelSelection {
                    provider: "deepseek-official".into(),
                    model: "deepseek-flash".into(),
                    reasoning_effort: None,
                },
            )
            .await
            .unwrap();

        cli_write
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":5,\"method\":\"shutdown\",\"params\":{}}\n")
            .await
            .unwrap();
        cli_write.flush().await.unwrap();
        loop {
            let line = tokio::time::timeout(Duration::from_secs(3), cli_lines.next_line())
                .await
                .expect("timeout waiting for shutdown response")
                .unwrap()
                .unwrap();
            let v: Value = serde_json::from_str(&line).unwrap();
            if v.get("id") == Some(&json!(5)) {
                assert!(v["result"].is_object());
                break;
            }
        }
        assert!(agents.get(&saved_id).is_none());
        assert!(agents.get(&SessionId::new("outside-agent")).is_some());

        drop(cli_lines);
        drop(cli_write);
        let _ = tokio::time::timeout(Duration::from_secs(3), srv_task)
            .await
            .expect("timeout waiting for srv_task exit");
    }
}
