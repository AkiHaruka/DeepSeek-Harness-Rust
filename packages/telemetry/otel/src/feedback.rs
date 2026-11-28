//! Session-level (`/feedback`) and per-message (`feedback/message-put` / `feedback/message-delete`)
//! human feedback recording aligned with `@deepseek-ai/dsh-command-feedback` and
//! `@deepseek-ai/dsh-message-feedback`.

use std::collections::HashMap;
use std::sync::Arc;

use dsh_commands::{CommandDefinition, CommandInvocation, CommandResult, CommandsService};
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::{RpcFailure, TypertGatewayService};
use dsh_session::{Session, SessionEventData, SessionStore};
use dsh_util::{now_millis, random_uuid, SessionId};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub const DEFAULT_MAX_NOTE_BYTES: usize = 8192;

pub const FEEDBACK_CATEGORIES: &[&str] = &[
    "task-result",
    "instruction-following",
    "product-interaction",
    "service-stability",
    "resource-cost",
    "security-privacy-permission",
    "other",
];

pub fn is_valid_feedback_category(cat: &str) -> bool {
    FEEDBACK_CATEGORIES.contains(&cat)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct FeedbackRecord {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub category: Option<String>,
}

/// Append a log-only `feedback/record` event to a live `Session`.
pub fn record_feedback(session: &Arc<Session>, entry: FeedbackRecord) -> anyhow::Result<()> {
    if let Some(ref cat) = entry.category
        && !is_valid_feedback_category(cat)
    {
        anyhow::bail!("invalid feedback category {cat:?}");
    }
    let trimmed = entry
        .text
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let mut data = serde_json::Map::new();
    if let Some(t) = trimmed {
        data.insert("text".into(), Value::String(t));
    }
    if let Some(c) = entry.category {
        data.insert("category".into(), Value::String(c));
    }
    session
        .append(
            SessionEventData::KnownOpaque {
                event_type: "feedback/record".to_string(),
                data: Value::Object(data),
            },
            None,
            None,
        )
        .map(|_| ())
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionFeedbackRecordRequest {
    pub session_id: String,
    pub text: Option<String>,
    pub category: Option<String>,
}

/// Host service (`ctx.sessionFeedback`) for UI/RPC session-level remarks.
pub struct SessionFeedbackService {
    ctx: Context,
}

impl SessionFeedbackService {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let svc = Arc::new(Self { ctx: ctx.clone() });
        ctx.provide_named("sessionFeedback", Arc::clone(&svc));
        svc
    }

    pub fn record(&self, req: SessionFeedbackRecordRequest) -> Result<Value, String> {
        let Some(store) = self.ctx.get::<SessionStore>() else {
            return Err("sessions store not available".into());
        };
        let sid = SessionId::new(req.session_id.clone());
        let Some(session) = store.get(&sid) else {
            return Ok(json!({
                "ok": false,
                "error": { "code": "session-not-found", "sessionId": req.session_id }
            }));
        };
        record_feedback(
            &session,
            FeedbackRecord {
                text: req.text,
                category: req.category,
            },
        )
        .map_err(|e| e.to_string())?;
        Ok(json!({ "ok": true, "value": { "recorded": true } }))
    }
}

pub struct CommandFeedbackPlugin;

impl Plugin for CommandFeedbackPlugin {
    fn name(&self) -> &'static str {
        "command-feedback"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["commands"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let svc = SessionFeedbackService::new(ctx);
            if let Some(gw) = ctx.get::<TypertGatewayService>() {
                for endpoint in ["feedback/record", "sessionFeedback/record"] {
                    let s = Arc::clone(&svc);
                    gw.register_rpc(endpoint, move |payload| {
                        let s = Arc::clone(&s);
                        Box::pin(async move {
                            let req: SessionFeedbackRecordRequest = serde_json::from_value(payload)
                                .map_err(|e| {
                                    RpcFailure::new("feedback/invalid-params", e.to_string())
                                })?;
                            s.record(req)
                                .map_err(|e| RpcFailure::new("feedback/invalid-category", e))
                        })
                    });
                }
            }

            let cmds = ctx
                .get::<CommandsService>()
                .ok_or_else(|| anyhow::anyhow!("commands service not available"))?;
            let disposer = cmds.register(
                ctx,
                CommandDefinition {
                    definition_id: Some("@deepseek-ai/dsh-command-feedback".to_string()),
                    name: "feedback".to_string(),
                    description: "Record feedback about this session".to_string(),
                    input_hint: Some("<text>".to_string()),
                    record_input: false,
                    handler: Arc::new(move |inv: CommandInvocation| {
                        Box::pin(async move {
                            let text = inv.raw_input.trim();
                            if text.is_empty() {
                                return CommandResult::err(
                                    "Feedback text is required. Usage: /feedback <text>",
                                );
                            }
                            let session = inv.agent.session();
                            if let Err(err) = record_feedback(
                                session,
                                FeedbackRecord {
                                    text: Some(text.to_string()),
                                    category: None,
                                },
                            ) {
                                return CommandResult::err(format!("Failed to record feedback: {err}"));
                            }
                            CommandResult::ok(format!(
                                "Feedback recorded for session {}",
                                session.id().as_str()
                            ))
                        })
                    }),
                },
            )?;
            ctx.fiber().add_disposer(disposer);
            Ok(())
        })
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum MessageFeedbackRating {
    Positive,
    Negative,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MessageFeedbackItem {
    pub message_id: String,
    pub rating: MessageFeedbackRating,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub category: Option<String>,
    pub version: String,
    pub created_at: u64,
    pub updated_at: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageFeedbackPutRequest {
    pub session_id: String,
    pub message_id: String,
    pub rating: MessageFeedbackRating,
    pub note: Option<String>,
    pub category: Option<String>,
    pub if_version: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageFeedbackDeleteRequest {
    pub session_id: String,
    pub message_id: String,
    pub if_version: String,
}

/// Fold current per-message feedback items from a session event log.
pub fn fold_message_feedback(session: &Session) -> Vec<MessageFeedbackItem> {
    let events = session.snapshot_events();
    let mut order: Vec<String> = Vec::new();
    let mut items: HashMap<String, MessageFeedbackItem> = HashMap::new();

    for ev in &events {
        match ev.event_type() {
            "feedback/message-put" => {
                if let SessionEventData::KnownOpaque { ref data, .. } = ev.payload
                    && let Some(raw_item) = data.get("item")
                    && let Ok(item) = serde_json::from_value::<MessageFeedbackItem>(raw_item.clone())
                {
                    if !items.contains_key(&item.message_id) {
                        order.push(item.message_id.clone());
                    }
                    items.insert(item.message_id.clone(), item);
                }
            }
            "feedback/message-delete" => {
                if let SessionEventData::KnownOpaque { ref data, .. } = ev.payload
                    && let Some(mid) = data.get("messageId").and_then(|v| v.as_str())
                {
                    items.remove(mid);
                }
            }
            _ => {}
        }
    }

    order
        .into_iter()
        .filter_map(|mid| items.remove(&mid))
        .collect()
}

pub struct MessageFeedbackService {
    ctx: Context,
    max_note_bytes: usize,
    write_lock: Mutex<()>,
}

impl MessageFeedbackService {
    pub fn new(ctx: &Context, max_note_bytes: usize) -> Arc<Self> {
        let svc = Arc::new(Self {
            ctx: ctx.clone(),
            max_note_bytes,
            write_lock: Mutex::new(()),
        });
        ctx.provide_named("messageFeedback", Arc::clone(&svc));
        svc
    }

    pub fn list(&self, session_id: &str) -> Result<Value, String> {
        let Some(store) = self.ctx.get::<SessionStore>() else {
            return Err("sessions store not available".into());
        };
        let sid = SessionId::new(session_id.to_string());
        let Some(session) = store.get(&sid) else {
            return Ok(json!({
                "ok": false,
                "error": { "code": "session-not-found", "sessionId": session_id }
            }));
        };
        let items = fold_message_feedback(&session);
        Ok(json!({ "ok": true, "value": { "items": items } }))
    }

    pub fn put(&self, req: MessageFeedbackPutRequest) -> Result<Value, String> {
        if let Some(ref cat) = req.category
            && !is_valid_feedback_category(cat)
        {
            return Err(format!("invalid feedback category {cat:?}"));
        }
        if let Some(ref note) = req.note {
            if note.trim().is_empty() {
                return Ok(json!({
                    "ok": false,
                    "error": { "code": "note-blank" }
                }));
            }
            if note.len() > self.max_note_bytes {
                return Ok(json!({
                    "ok": false,
                    "error": { "code": "note-too-large", "maxBytes": self.max_note_bytes }
                }));
            }
        }

        let _guard = self.write_lock.lock();
        let Some(store) = self.ctx.get::<SessionStore>() else {
            return Err("sessions store not available".into());
        };
        let sid = SessionId::new(req.session_id.clone());
        let Some(session) = store.get(&sid) else {
            return Ok(json!({
                "ok": false,
                "error": { "code": "session-not-found", "sessionId": req.session_id }
            }));
        };

        let existing = fold_message_feedback(&session)
            .into_iter()
            .find(|it| it.message_id == req.message_id);
        match (&existing, &req.if_version) {
            (Some(cur), Some(expected)) if &cur.version != expected => {
                return Ok(json!({
                    "ok": false,
                    "error": { "code": "version-conflict", "currentVersion": cur.version }
                }));
            }
            (Some(cur), None) => {
                return Ok(json!({
                    "ok": false,
                    "error": { "code": "version-conflict", "currentVersion": cur.version }
                }));
            }
            (None, Some(_)) => {
                return Ok(json!({
                    "ok": false,
                    "error": { "code": "version-conflict", "currentVersion": Value::Null }
                }));
            }
            _ => {}
        }

        let now = now_millis();
        let item = MessageFeedbackItem {
            message_id: req.message_id,
            rating: req.rating,
            note: req.note,
            category: req.category,
            version: random_uuid(),
            created_at: existing.map(|e| e.created_at).unwrap_or(now),
            updated_at: now,
        };
        session
            .append(
                SessionEventData::KnownOpaque {
                    event_type: "feedback/message-put".to_string(),
                    data: json!({
                        "sessionId": req.session_id,
                        "item": item,
                    }),
                },
                None,
                None,
            )
            .map_err(|e| e.to_string())?;
        Ok(json!({ "ok": true, "value": { "item": item } }))
    }

    pub fn delete(&self, req: MessageFeedbackDeleteRequest) -> Result<Value, String> {
        let _guard = self.write_lock.lock();
        let Some(store) = self.ctx.get::<SessionStore>() else {
            return Err("sessions store not available".into());
        };
        let sid = SessionId::new(req.session_id.clone());
        let Some(session) = store.get(&sid) else {
            return Ok(json!({
                "ok": false,
                "error": { "code": "session-not-found", "sessionId": req.session_id }
            }));
        };
        let existing = fold_message_feedback(&session)
            .into_iter()
            .find(|it| it.message_id == req.message_id);
        if let Some(cur) = existing {
            if cur.version != req.if_version {
                return Ok(json!({
                    "ok": false,
                    "error": { "code": "version-conflict", "currentVersion": cur.version }
                }));
            }
            session
                .append(
                    SessionEventData::KnownOpaque {
                        event_type: "feedback/message-delete".to_string(),
                        data: json!({
                            "sessionId": req.session_id,
                            "messageId": req.message_id,
                        }),
                    },
                    None,
                    None,
                )
                .map_err(|e| e.to_string())?;
        }
        Ok(json!({ "ok": true, "value": { "deleted": true } }))
    }
}

pub struct MessageFeedbackPlugin;

impl Plugin for MessageFeedbackPlugin {
    fn name(&self) -> &'static str {
        "message-feedback"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["sessions"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let max_note_bytes = config
                .get("maxNoteBytes")
                .and_then(|v| v.as_u64())
                .map(|n| n as usize)
                .filter(|n| *n > 0)
                .unwrap_or(DEFAULT_MAX_NOTE_BYTES);
            let svc = MessageFeedbackService::new(ctx, max_note_bytes);
            if let Some(gw) = ctx.get::<TypertGatewayService>() {
                let s1 = Arc::clone(&svc);
                gw.register_rpc("messageFeedback/list", move |payload| {
                    let s1 = Arc::clone(&s1);
                    Box::pin(async move {
                        let sid = payload
                            .get("sessionId")
                            .and_then(|v| v.as_str())
                            .ok_or_else(|| RpcFailure::new("feedback/invalid-params", "missing sessionId"))?
                            .to_string();
                        s1.list(&sid)
                            .map_err(|e| RpcFailure::new("feedback/error", e))
                    })
                });
                let s2 = Arc::clone(&svc);
                gw.register_rpc("messageFeedback/put", move |payload| {
                    let s2 = Arc::clone(&s2);
                    Box::pin(async move {
                        let req: MessageFeedbackPutRequest = serde_json::from_value(payload)
                            .map_err(|e| RpcFailure::new("feedback/invalid-params", e.to_string()))?;
                        s2.put(req)
                            .map_err(|e| RpcFailure::new("feedback/error", e))
                    })
                });
                let s3 = Arc::clone(&svc);
                gw.register_rpc("messageFeedback/delete", move |payload| {
                    let s3 = Arc::clone(&s3);
                    Box::pin(async move {
                        let req: MessageFeedbackDeleteRequest = serde_json::from_value(payload)
                            .map_err(|e| RpcFailure::new("feedback/invalid-params", e.to_string()))?;
                        s3.delete(req)
                            .map_err(|e| RpcFailure::new("feedback/error", e))
                    })
                });
            }
            Ok(())
        })
    }
}
