//! Automation-only Agent Client Protocol (`dsh-acp`) JSON-RPC 2.0 STDIO bridge.
//!
//! Aligns with `@deepseek-ai/dsh-acp`:
//! - Methods: `initialize`, `authenticate`, `session/new` (`newSession`),
//!   `session/resume` (`resumeSession`), `session/list` (`listSessions`),
//!   `session/close` (`closeSession`), `session/setConfigOption` / `session/set_config_option`,
//!   `session/prompt` (`prompt`), `session/cancel` (`cancel`).
//! - Server -> Client notifications: `session/update` (`agent_thought_chunk`,
//!   `agent_message_chunk`, `tool_call`, `tool_call_update`).
//! - Server -> Client reverse permission requests: `session/requestPermission`
//!   wired via Cordis `"approval/request"` waterfall.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use base64::Engine as _;
use dsh_agent::{
    Agent, AgentErrorEvent, AgentRegistry, AgentStatus, AgentStatusEvent, ModelSelection,
};
use dsh_cordis::{BoxFuture, Context, Disposer, EventOptions, Plugin};
use dsh_llm::{ContentBlock, LlmRuntime, MessageSource, create_user_message, extract_text_content};
use dsh_sandbox::{ApprovalOutcome, ApprovalRequest};
use dsh_session::{
    AgentCancelCause, ModelSelectionRecord, SessionEvent, SessionEventData,
    SessionEventNotification, SessionHeaderMeta, SessionStore, TurnEndReason,
};
use dsh_util::SessionId;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::{Mutex as AsyncMutex, oneshot};

pub const ACP_PROTOCOL_VERSION: u32 = 1;
const DEFAULT_PAGE_SIZE: usize = 100;

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcpConfig {
    #[serde(default = "default_provider")]
    pub provider: String,
    #[serde(default = "default_model")]
    pub model: String,
    #[serde(default = "default_page_size")]
    pub session_list_page_size: usize,
    /// Set to `"deferred"` in `--dump-config` or tests to skip spawning OS stdio tasks automatically.
    #[serde(default)]
    pub transport: Option<String>,
}

fn default_provider() -> String {
    "deepseek-official".into()
}
fn default_model() -> String {
    "deepseek-flash".into()
}
fn default_page_size() -> usize {
    DEFAULT_PAGE_SIZE
}

impl Default for AcpConfig {
    fn default() -> Self {
        Self {
            provider: default_provider(),
            model: default_model(),
            session_list_page_size: default_page_size(),
            transport: None,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AcpConfigOptionValue {
    pub value: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AcpConfigOption {
    pub id: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub category: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub current_value: String,
    pub options: Vec<AcpConfigOptionValue>,
}

type PendingReverseRequests = Arc<RwLock<HashMap<String, oneshot::Sender<Result<Value, String>>>>>;

/// Bidirectional NDJSON JSON-RPC 2.0 peer for ACP.
pub struct AcpPeer {
    writer: Arc<AsyncMutex<Box<dyn AsyncWrite + Unpin + Send>>>,
    pending: PendingReverseRequests,
    next_id: AtomicU64,
}

impl AcpPeer {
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
        let req_id = format!("acp-srv-{}", self.next_id.fetch_add(1, Ordering::Relaxed));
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
            Ok(Err(_)) => Err(anyhow::anyhow!("ACP reverse request channel closed")),
            Err(_) => {
                self.pending.write().remove(&req_id);
                Err(anyhow::anyhow!("ACP reverse request timed out"))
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
                .unwrap_or("ACP client error")
                .to_string();
            let _ = tx.send(Err(text));
        } else {
            let res = msg.get("result").cloned().unwrap_or(Value::Null);
            let _ = tx.send(Ok(res));
        }
        true
    }
}

struct AcpSessionState {
    agent: Arc<dyn Agent>,
    last_error: RwLock<Option<String>>,
}

pub struct AcpServer {
    ctx: Context,
    config: AcpConfig,
    peer: Arc<AcpPeer>,
    sessions: RwLock<HashMap<SessionId, Arc<AcpSessionState>>>,
    closed: RwLock<bool>,
    disposers: RwLock<Vec<Disposer>>,
}

pub fn turn_end_to_stop_reason(reason: &TurnEndReason) -> &'static str {
    match reason {
        TurnEndReason::Completed => "end_turn",
        TurnEndReason::MaxTokens => "max_tokens",
        TurnEndReason::Aborted { .. } => "end_turn",
        TurnEndReason::Interrupted => "cancelled",
        TurnEndReason::Blocked | TurnEndReason::Error { .. } | TurnEndReason::Forked => "end_turn",
    }
}

impl AcpServer {
    pub fn new(ctx: Context, config: AcpConfig, peer: Arc<AcpPeer>) -> Arc<Self> {
        let server = Arc::new(Self {
            ctx: ctx.clone(),
            config,
            peer,
            sessions: RwLock::new(HashMap::new()),
            closed: RwLock::new(false),
            disposers: RwLock::new(Vec::new()),
        });

        let srv_ev = Arc::clone(&server);
        let d1 = ctx.on_emit::<SessionEventNotification, _>("session/event", move |notif| {
            let sid = notif.session.id().clone();
            let owned = srv_ev
                .sessions
                .read()
                .get(&sid)
                .is_some_and(|st| st.agent.id() == notif.session.id());
            if !owned {
                return;
            }
            let updates = translate_session_event(&notif.event);
            if updates.is_empty() {
                return;
            }
            let peer = Arc::clone(&srv_ev.peer);
            let sid_str = sid.as_str().to_string();
            tokio::spawn(async move {
                for update in updates {
                    let _ = peer
                        .notify(
                            "session/update",
                            json!({
                                "sessionId": sid_str,
                                "update": update,
                            }),
                        )
                        .await;
                }
            });
        });

        let srv_err = Arc::clone(&server);
        let d2 = ctx.on_emit::<AgentErrorEvent, _>("agent/error", move |ev| {
            let sid = ev.agent.session().id().clone();
            if let Some(st) = srv_err.sessions.read().get(&sid) {
                *st.last_error.write() = Some(ev.error.clone());
            }
        });

        let srv_stat = Arc::clone(&server);
        let d3 = ctx.on_emit::<AgentStatusEvent, _>("agent/status", move |ev| {
            let _ = (ev.status, &srv_stat);
        });

        let srv_app = Arc::clone(&server);
        let d4 = ctx.on_waterfall::<ApprovalRequest, ApprovalOutcome, _>(
            "approval/request",
            EventOptions::default(),
            move |req, next| {
                let srv = Arc::clone(&srv_app);
                Box::pin(async move {
                    let Some(sid) = req.session_id.clone() else {
                        return next(req).await;
                    };
                    if !srv.sessions.read().contains_key(&sid) {
                        return next(req).await;
                    }
                    let call_id = req
                        .call_id
                        .as_ref()
                        .map(|c| c.as_str().to_string())
                        .unwrap_or_else(|| format!("perm-{}", uuid::Uuid::new_v4()));
                    let params = json!({
                        "sessionId": sid.as_str(),
                        "toolCall": {
                            "toolCallId": call_id,
                            "title": req.tool_name,
                        },
                        "options": [
                            { "optionId": "allow-once", "name": "Allow once", "kind": "allow_once" },
                            { "optionId": "reject-once", "name": "Reject", "kind": "reject_once" }
                        ]
                    });
                    match srv.peer.request("session/requestPermission", params).await {
                        Ok(res) => {
                            let outcome = res.get("outcome").unwrap_or(&res);
                            if outcome.get("outcome").and_then(|v| v.as_str()) == Some("cancelled") {
                                ApprovalOutcome::cancelled()
                            } else if outcome.get("optionId").and_then(|v| v.as_str())
                                == Some("allow-once")
                            {
                                ApprovalOutcome::allow_once()
                            } else {
                                ApprovalOutcome::reject(Some("rejected by ACP client".into()))
                            }
                        }
                        Err(e) => ApprovalOutcome::unavailable(e.to_string()),
                    }
                })
            },
        );

        server.disposers.write().extend([d1, d2, d3, d4]);
        server
    }

    pub fn shutdown(&self) {
        *self.closed.write() = true;
        let drained = std::mem::take(&mut *self.disposers.write());
        for d in drained {
            d.dispose();
        }
        let entries: Vec<_> = self.sessions.write().drain().collect();
        for (_, st) in entries {
            st.agent.cancel(AgentCancelCause::Disposed);
        }
    }

    async fn build_config_options(&self, selection: &ModelSelection) -> Vec<AcpConfigOption> {
        let mut choices = Vec::new();
        if let Some(llm) = self.ctx.get::<LlmRuntime>() {
            for p in llm.list_providers() {
                if let Some(adapter) = llm.get_adapter(&p.id)
                    && let Ok(models) = adapter.list_models().await
                {
                    for m in models {
                        choices.push(AcpConfigOptionValue {
                            value: format!("{}/{}", p.id, m.id),
                            name: format!("{} / {}", p.name, m.name),
                            description: m.description,
                        });
                    }
                }
            }
        }
        let cur = format!("{}/{}", selection.provider, selection.model);
        if !choices.iter().any(|c| c.value == cur) {
            choices.push(AcpConfigOptionValue {
                value: cur.clone(),
                name: cur.clone(),
                description: None,
            });
        }
        vec![AcpConfigOption {
            id: "model".into(),
            name: "Model".into(),
            description: Some("Model selection for this session".into()),
            category: "model".into(),
            kind: "select".into(),
            current_value: cur,
            options: choices,
        }]
    }

    fn validate_cwd(cwd: &str) -> Result<(), (i64, String)> {
        if !Path::new(cwd).is_absolute() {
            return Err((-32602, format!("cwd must be an absolute path: {cwd}")));
        }
        Ok(())
    }

    pub async fn handle_request(
        &self,
        method: &str,
        params: Value,
    ) -> Result<Value, (i64, String)> {
        if *self.closed.read() {
            return Err((-32603, "the ACP bridge has been disposed".into()));
        }
        match method {
            "initialize" => Ok(json!({
                "protocolVersion": ACP_PROTOCOL_VERSION,
                "agentInfo": {
                    "name": "deepseek-harness-acp",
                    "version": "0.1.0"
                },
                "agentCapabilities": {
                    "mcpCapabilities": { "http": true },
                    "promptCapabilities": {
                        "image": true,
                        "audio": false,
                        "embeddedContext": false
                    },
                    "sessionCapabilities": {
                        "close": {},
                        "list": {},
                        "resume": {}
                    }
                },
                "authMethods": []
            })),
            "authenticate" => Ok(json!({})),
            "session/new" | "newSession" => {
                let cwd = params
                    .get("cwd")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| (-32602, "session/new requires cwd".to_string()))?;
                Self::validate_cwd(cwd)?;
                if params
                    .get("additionalDirectories")
                    .and_then(|v| v.as_array())
                    .is_some_and(|a| !a.is_empty())
                {
                    return Err((-32602, "additionalDirectories is not supported".into()));
                }
                let canonical_cwd = std::fs::canonicalize(cwd)
                    .map(|p| p.to_string_lossy().into_owned())
                    .unwrap_or_else(|_| cwd.to_string());

                let sid = SessionId::new(format!("acp-{}", uuid::Uuid::new_v4()));
                let store = self
                    .ctx
                    .get::<SessionStore>()
                    .ok_or_else(|| (-32603, "session store unavailable".to_string()))?;
                let agents = self
                    .ctx
                    .get::<AgentRegistry>()
                    .ok_or_else(|| (-32603, "agent registry unavailable".to_string()))?;
                let sess = store
                    .create(
                        sid.clone(),
                        SessionHeaderMeta {
                            cwd: Some(canonical_cwd),
                            ..Default::default()
                        },
                    )
                    .map_err(|e| (-32603, e.to_string()))?;
                let sel = ModelSelection {
                    provider: self.config.provider.clone(),
                    model: self.config.model.clone(),
                    reasoning_effort: None,
                };
                let agent = agents
                    .create(Arc::clone(&sess), sel.clone())
                    .await
                    .map_err(|e| (-32603, e.to_string()))?;
                let _ = store.flush(&sid).await;
                let opts = self.build_config_options(&sel).await;
                self.sessions.write().insert(
                    sid.clone(),
                    Arc::new(AcpSessionState {
                        agent,
                        last_error: RwLock::new(None),
                    }),
                );
                Ok(json!({
                    "sessionId": sid.as_str(),
                    "configOptions": opts,
                }))
            }
            "session/resume" | "resumeSession" => {
                let raw_sid = params
                    .get("sessionId")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| (-32602, "session/resume requires sessionId".to_string()))?;
                let cwd = params
                    .get("cwd")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| (-32602, "session/resume requires cwd".to_string()))?;
                Self::validate_cwd(cwd)?;
                let sid = SessionId::new(raw_sid);
                if self.sessions.read().contains_key(&sid) {
                    return Err((-32602, format!("session is already active: {raw_sid}")));
                }
                let store = self
                    .ctx
                    .get::<SessionStore>()
                    .ok_or_else(|| (-32603, "session store unavailable".to_string()))?;
                let agents = self
                    .ctx
                    .get::<AgentRegistry>()
                    .ok_or_else(|| (-32603, "agent registry unavailable".to_string()))?;
                let canonical_cwd = std::fs::canonicalize(cwd)
                    .map(|path| path.to_string_lossy().into_owned())
                    .unwrap_or_else(|_| cwd.to_owned());
                let sess = store
                    .resume(&sid, Some(&canonical_cwd))
                    .await
                    .map_err(|e| (-32602, format!("session is not resumable: {e}")))?;
                if sess.header().origin.as_deref() == Some("subagent") {
                    return Err((-32602, format!("session is not resumable: {raw_sid}")));
                }
                if let Some(ref scwd) = sess.header().cwd
                    && !same_directory(scwd, cwd)
                {
                    return Err((-32602, format!("session cwd does not match: {cwd}")));
                }
                let sel = sess
                    .latest_model_selection()
                    .map(|r| ModelSelection {
                        provider: r.provider,
                        model: r.model,
                        reasoning_effort: r.reasoning_effort,
                    })
                    .or_else(|| {
                        sess.latest_request_context().map(|r| ModelSelection {
                            provider: r.provider,
                            model: r.model,
                            reasoning_effort: None,
                        })
                    })
                    .unwrap_or_else(|| ModelSelection {
                        provider: self.config.provider.clone(),
                        model: self.config.model.clone(),
                        reasoning_effort: None,
                    });
                let agent = agents
                    .create(Arc::clone(&sess), sel.clone())
                    .await
                    .map_err(|e| (-32603, e.to_string()))?;
                let opts = self.build_config_options(&sel).await;
                self.sessions.write().insert(
                    sid,
                    Arc::new(AcpSessionState {
                        agent,
                        last_error: RwLock::new(None),
                    }),
                );
                Ok(json!({ "configOptions": opts }))
            }
            "session/list" | "listSessions" => {
                let cwd_filter = params.get("cwd").and_then(|v| v.as_str());
                if let Some(c) = cwd_filter {
                    Self::validate_cwd(c)?;
                }
                let cursor = match params.get("cursor").and_then(|v| v.as_str()) {
                    Some(c) => Some(decode_cursor(c).map_err(|e| (-32602, e))?),
                    None => None,
                };
                let store = self
                    .ctx
                    .get::<SessionStore>()
                    .ok_or_else(|| (-32603, "session store unavailable".to_string()))?;
                let mut headers = store.list_persisted_headers().await.unwrap_or_default();
                for s in store.list() {
                    let h = s.header().clone();
                    if !headers.iter().any(|x| x.id == h.id) {
                        headers.push(h);
                    }
                }
                headers.retain(|h| h.origin.as_deref() != Some("subagent"));
                if let Some(filter) = cwd_filter {
                    headers.retain(|h| h.cwd.as_deref().is_some_and(|c| same_directory(c, filter)));
                }
                headers.sort_by(|a, b| {
                    b.created_at
                        .cmp(&a.created_at)
                        .then_with(|| a.id.as_str().cmp(b.id.as_str()))
                });
                if let Some((cur_ts, ref cur_id)) = cursor {
                    headers.retain(|h| {
                        h.created_at < cur_ts
                            || (h.created_at == cur_ts && h.id.as_str() > cur_id.as_str())
                    });
                }
                let page_size = self.config.session_list_page_size.max(1);
                let next_cursor = if headers.len() > page_size {
                    let last = &headers[page_size - 1];
                    Some(encode_cursor(last.created_at, last.id.as_str()))
                } else {
                    None
                };
                headers.truncate(page_size);
                let items: Vec<Value> = headers
                    .into_iter()
                    .map(|h| {
                        json!({
                            "sessionId": h.id.as_str(),
                            "cwd": h.cwd,
                            "updatedAt": h.created_at,
                        })
                    })
                    .collect();
                let mut out = json!({ "sessions": items });
                if let Some(nc) = next_cursor {
                    out["nextCursor"] = Value::String(nc);
                }
                Ok(out)
            }
            "session/close" | "closeSession" => {
                let raw_sid = params
                    .get("sessionId")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| (-32602, "session/close requires sessionId".to_string()))?;
                let sid = SessionId::new(raw_sid);
                let st = self
                    .sessions
                    .write()
                    .remove(&sid)
                    .ok_or_else(|| (-32602, format!("unknown session: {raw_sid}")))?;
                st.agent.cancel(AgentCancelCause::Disposed);
                let _ = st.agent.when_idle().await;
                Ok(json!({}))
            }
            "session/setConfigOption" | "session/set_config_option" => {
                let raw_sid = params
                    .get("sessionId")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| (-32602, "sessionId required".to_string()))?;
                let config_id = params
                    .get("configId")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| (-32602, "configId required".to_string()))?;
                let value = params
                    .get("value")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| (-32602, "value must be a string".to_string()))?;
                let sid = SessionId::new(raw_sid);
                let st = self
                    .sessions
                    .read()
                    .get(&sid)
                    .cloned()
                    .ok_or_else(|| (-32602, format!("unknown session: {raw_sid}")))?;
                if config_id != "model" {
                    return Err((
                        -32602,
                        format!("unknown session config option: {config_id}"),
                    ));
                }
                let Some((prov, model)) = value.split_once('/') else {
                    return Err((-32602, format!("invalid model option: {value}")));
                };
                let next_sel = ModelSelection {
                    provider: prov.to_string(),
                    model: model.to_string(),
                    reasoning_effort: None,
                };
                let llm = self
                    .ctx
                    .get::<LlmRuntime>()
                    .ok_or_else(|| (-32603, "llm service unavailable".to_owned()))?;
                let adapter = llm
                    .get_adapter(prov)
                    .ok_or_else(|| (-32602, format!("unknown model provider: {prov}")))?;
                if !adapter
                    .list_models()
                    .await
                    .map_err(|err| (-32603, err.to_string()))?
                    .iter()
                    .any(|candidate| candidate.id == model)
                {
                    return Err((-32602, format!("unknown model: {value}")));
                }
                st.agent
                    .select_model(next_sel.clone())
                    .map_err(|err| (-32602, err.to_string()))?;
                st.agent
                    .session()
                    .append(
                        SessionEventData::ModelSelection(ModelSelectionRecord {
                            provider: next_sel.provider.clone(),
                            model: next_sel.model.clone(),
                            reasoning_effort: next_sel.reasoning_effort.clone(),
                        }),
                        None,
                        None,
                    )
                    .map_err(|err| (-32603, err.to_string()))?;
                if let Some(store) = self.ctx.get::<SessionStore>() {
                    store
                        .flush(&sid)
                        .await
                        .map_err(|err| (-32603, err.to_string()))?;
                }
                let opts = self.build_config_options(&next_sel).await;
                Ok(json!({ "configOptions": opts }))
            }
            "session/prompt" | "prompt" => {
                let raw_sid = params
                    .get("sessionId")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| (-32602, "session/prompt requires sessionId".to_string()))?;
                let sid = SessionId::new(raw_sid);
                let st = self
                    .sessions
                    .read()
                    .get(&sid)
                    .cloned()
                    .ok_or_else(|| (-32602, format!("unknown session: {raw_sid}")))?;
                if !matches!(st.agent.status(), AgentStatus::Idle) {
                    return Err((-32602, "session already has a prompt in flight".into()));
                }
                let prompt_blocks = parse_acp_prompt(&params)?;
                *st.last_error.write() = None;
                st.agent
                    .followup(create_user_message(prompt_blocks, MessageSource::User));
                let reason = st.agent.when_idle().await;
                let stop_reason = reason
                    .as_ref()
                    .map(turn_end_to_stop_reason)
                    .unwrap_or("end_turn");
                if let Some(err) = st.last_error.read().clone()
                    && matches!(reason, Some(TurnEndReason::Error { .. }))
                {
                    return Err((-32603, err));
                }
                Ok(json!({ "stopReason": stop_reason }))
            }
            _ => Err((-32601, format!("method not found: {method}"))),
        }
    }

    pub fn handle_notification(&self, method: &str, params: Value) {
        if matches!(method, "session/cancel" | "cancel")
            && let Some(raw_sid) = params.get("sessionId").and_then(|v| v.as_str())
        {
            let sid = SessionId::new(raw_sid);
            if let Some(st) = self.sessions.read().get(&sid) {
                st.agent.cancel(AgentCancelCause::User);
            }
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
            let Some(method) = msg
                .get("method")
                .and_then(|v| v.as_str())
                .map(str::to_string)
            else {
                continue;
            };
            let params = msg.get("params").cloned().unwrap_or(Value::Null);
            let Some(id) = msg.get("id").cloned() else {
                self.handle_notification(&method, params);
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

fn parse_acp_prompt(params: &Value) -> Result<Vec<ContentBlock>, (i64, String)> {
    let raw = params
        .get("prompt")
        .or_else(|| params.get("content"))
        .and_then(|v| v.as_array())
        .ok_or_else(|| (-32602, "prompt array required".to_string()))?;
    let mut blocks = Vec::new();
    for item in raw {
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

fn translate_session_event(event: &SessionEvent) -> Vec<Value> {
    let mut out = Vec::new();
    match &event.payload {
        SessionEventData::AssistantMessage { message, .. } => {
            let mid = message.id.as_str();
            for block in &message.content {
                match block {
                    ContentBlock::Reasoning { text, .. } if !text.is_empty() => {
                        out.push(json!({
                            "sessionUpdate": "agent_thought_chunk",
                            "messageId": mid,
                            "content": { "type": "text", "text": text }
                        }));
                    }
                    ContentBlock::Text { text } => {
                        out.push(json!({
                            "sessionUpdate": "agent_message_chunk",
                            "messageId": mid,
                            "content": { "type": "text", "text": text }
                        }));
                    }
                    _ => {}
                }
            }
        }
        SessionEventData::ToolCall {
            call_id,
            name,
            arguments,
            ..
        } => {
            let raw_input: Value = serde_json::from_str(arguments)
                .unwrap_or_else(|_| Value::String(arguments.clone()));
            out.push(json!({
                "sessionUpdate": "tool_call",
                "toolCallId": call_id.as_str(),
                "title": name,
                "kind": "other",
                "status": "in_progress",
                "rawInput": raw_input,
            }));
        }
        SessionEventData::ToolResult { message, .. } => {
            let txt = extract_text_content(&message.content, "\n", false);
            out.push(json!({
                "sessionUpdate": "tool_call_update",
                "toolCallId": message.tool_call_id.as_str(),
                "status": if message.is_error == Some(true) { "failed" } else { "completed" },
                "content": [{
                    "type": "content",
                    "content": { "type": "text", "text": txt }
                }]
            }));
        }
        _ => {}
    }
    out
}

fn encode_cursor(created_at: u64, session_id: &str) -> String {
    let bytes = serde_json::to_vec(&(created_at, session_id)).unwrap_or_default();
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

fn decode_cursor(raw: &str) -> Result<(u64, String), String> {
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(raw)
        .map_err(|_| "session/list cursor is invalid".to_string())?;
    let (ts, id): (u64, String) =
        serde_json::from_slice(&bytes).map_err(|_| "session/list cursor is invalid".to_string())?;
    if id.is_empty() || encode_cursor(ts, &id) != raw {
        return Err("session/list cursor is invalid".into());
    }
    Ok((ts, id))
}

fn same_directory(left: &str, right: &str) -> bool {
    let lp = PathBuf::from(left);
    let rp = PathBuf::from(right);
    match (std::fs::canonicalize(&lp), std::fs::canonicalize(&rp)) {
        (Ok(a), Ok(b)) => a == b,
        _ => lp == rp,
    }
}

pub struct AcpStartupPlugin;
impl Plugin for AcpStartupPlugin {
    fn name(&self) -> &'static str {
        "acp-app"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            ctx.provide_named("acpAppStartup", Arc::new(json!({ "profile": "acp" })));
            Ok(())
        })
    }
}

pub struct AcpHandle {
    pub server: Arc<AcpServer>,
}

impl AcpHandle {
    pub async fn join(self) -> anyhow::Result<()> {
        self.server
            .serve_stream(BufReader::new(tokio::io::stdin()))
            .await
    }
}

pub struct AcpPlugin;
impl Plugin for AcpPlugin {
    fn name(&self) -> &'static str {
        "acp"
    }
    fn inject(&self) -> &'static [&'static str] {
        &["agents", "llm", "sessions"]
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: AcpConfig = if config.is_null() {
                AcpConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            if cfg.transport.as_deref() == Some("deferred") {
                return Ok(());
            }
            let peer = AcpPeer::new(tokio::io::stdout());
            let srv = AcpServer::new(ctx.clone(), cfg, peer);
            ctx.provide_named(
                "acpHandle",
                Arc::new(AsyncMutex::new(Some(AcpHandle { server: srv }))),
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
    use dsh_llm_deepseek::DeepSeekApiKeyPlugin;
    use dsh_sandbox::{SandboxLocalPlugin, SandboxPolicyPlugin, UserApprovalPlugin};
    use dsh_session::SessionPlugin;
    use dsh_session_projection::SessionProjectionPlugin;
    use dsh_system_prompt::SystemPromptPlugin;
    use dsh_tools::ToolsPlugin;

    #[tokio::test]
    async fn acp_roundtrip_over_duplex_stdio_stream() {
        let ctx = Context::root();
        LlmRuntime::new(ctx.clone());
        SessionProjectionPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        LlmRetryPlugin.apply(&ctx, Value::Null).await.unwrap();
        DeepSeekApiKeyPlugin
            .apply(&ctx, json!({ "apiKey": "test" }))
            .await
            .unwrap();
        SessionPlugin.apply(&ctx, Value::Null).await.unwrap();
        AgentPlugin.apply(&ctx, Value::Null).await.unwrap();
        SystemPromptPlugin.apply(&ctx, Value::Null).await.unwrap();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        SandboxLocalPlugin.apply(&ctx, Value::Null).await.unwrap();
        SandboxPolicyPlugin.apply(&ctx, Value::Null).await.unwrap();
        UserApprovalPlugin.apply(&ctx, Value::Null).await.unwrap();
        AgentLoopPlugin.apply(&ctx, Value::Null).await.unwrap();

        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let (srv_read, srv_write) = tokio::io::split(server_io);
        let (cli_read, mut cli_write) = tokio::io::split(client_io);

        let peer = AcpPeer::new(srv_write);
        let server = AcpServer::new(ctx.clone(), AcpConfig::default(), peer);
        let srv_task = tokio::spawn(Arc::clone(&server).serve_stream(BufReader::new(srv_read)));

        let mut cli_lines = BufReader::new(cli_read).lines();

        cli_write
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{}}\n")
            .await
            .unwrap();
        cli_write.flush().await.unwrap();
        let line1 = cli_lines.next_line().await.unwrap().unwrap();
        let v1: Value = serde_json::from_str(&line1).unwrap();
        assert_eq!(v1["result"]["agentInfo"]["name"], "deepseek-harness-acp");

        let cwd = std::env::temp_dir().to_string_lossy().into_owned();
        let new_req = json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "session/new",
            "params": { "cwd": cwd }
        });
        cli_write
            .write_all(format!("{new_req}\n").as_bytes())
            .await
            .unwrap();
        cli_write.flush().await.unwrap();
        let line2 = cli_lines.next_line().await.unwrap().unwrap();
        let v2: Value = serde_json::from_str(&line2).unwrap();
        let sid = v2["result"]["sessionId"].as_str().unwrap().to_string();
        assert!(sid.starts_with("acp-"));

        let list_req = json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "session/list",
            "params": {}
        });
        cli_write
            .write_all(format!("{list_req}\n").as_bytes())
            .await
            .unwrap();
        cli_write.flush().await.unwrap();
        let line3 = cli_lines.next_line().await.unwrap().unwrap();
        let v3: Value = serde_json::from_str(&line3).unwrap();
        assert!(
            v3["result"]["sessions"]
                .as_array()
                .unwrap()
                .iter()
                .any(|s| s["sessionId"] == sid)
        );

        drop(cli_lines);
        drop(cli_write);
        let _ = srv_task.await;
    }
}
