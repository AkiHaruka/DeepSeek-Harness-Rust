//! Centralized Cordis -> Typert `$events` bridge (`@deepseek-ai/dsh-api-remotes`).

use std::sync::Arc;

use dsh_agent::{
    AgentAssistantStreamEvent, AgentErrorEvent, AgentStatusEvent,
};
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_session::{SessionCreatedEvent, SessionEventNotification, SessionStore};
use dsh_storage::WorkspaceRegistryService;
use serde_json::{Value, json};

use crate::session::serialize_stream_frame;
use crate::{get_service, require_gateway};

/// Central allowlist of Cordis host events forwarded onto Typert `$events`.
pub const API_REMOTE_FORWARDED_EVENTS: &[&str] = &[
    "session/created",
    "session/event",
    "session/updated",
    "session/deleted",
    "agent/status",
    "agent/error",
    "agent/assistant-stream",
    "agent/question",
    "permission/requested",
    "worktree/created",
    "worktree/entered",
    "forge-session/binding",
    "forge/review-changed",
    "hook/invoked",
    "hook/result",
    "settings/updated",
    "settings/document-updated",
    "credentials/reference-updated",
    "credentials/record-updated",
    "agent-preset/selected",
    "permission-presets/catalog-changed",
    "web/providers-changed",
    "llm/adapters-updated",
    "llm/models-updated",
    "goal/changed",
    "goal/activation-changed",
    "workspace/updated",
    "mcp/updated",
    "terminal/updated",
];

fn lookup_workspace_id(ctx: &Context, session_id: &str, cwd: Option<&str>) -> Option<String> {
    let ws_reg = get_service::<WorkspaceRegistryService>(ctx, "workspaceRegistry")?;
    let resolved_cwd = cwd.map(str::to_string).or_else(|| {
        get_service::<SessionStore>(ctx, "sessions")
            .and_then(|s| s.get(&dsh_util::SessionId::new(session_id)))
            .and_then(|s| s.header().cwd.clone())
    });
    for ws in ws_reg.list() {
        if ws.archived_session_ids.iter().any(|id| id == session_id)
            || ws.pinned_session_ids.iter().any(|id| id == session_id)
        {
            return Some(ws.id);
        }
        if let Some(ref c) = resolved_cwd
            && &ws.path == c
        {
            return Some(ws.id);
        }
    }
    None
}

fn enrich_workspace_id(ctx: &Context, payload: &mut Value) {
    let Some(obj) = payload.as_object_mut() else {
        return;
    };
    if obj
        .get("workspaceId")
        .and_then(|v| v.as_str())
        .is_some_and(|s| !s.trim().is_empty())
    {
        return;
    }
    let sid = obj
        .get("sessionId")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let cwd = obj.get("cwd").and_then(|v| v.as_str()).map(str::to_string);
    if let Some(sid) = sid
        && let Some(ws_id) = lookup_workspace_id(ctx, &sid, cwd.as_deref())
    {
        obj.insert("workspaceId".to_string(), Value::String(ws_id));
    }
}

pub struct ApiRemotesPlugin;

impl Plugin for ApiRemotesPlugin {
    fn name(&self) -> &'static str {
        "api-remotes"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        _config: Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let gateway = require_gateway(ctx)?;
            ctx.provide_named("apiRemotes", Arc::new(()));

            {
                let gw = Arc::clone(&gateway);
                let ctx_c = ctx.clone();
                let d = ctx.on_emit("session/created", move |ev: &SessionCreatedEvent| {
                    let mut args = json!({
                        "sessionId": ev.session.id().as_str(),
                        "createdAt": ev.session.header().created_at,
                        "cwd": ev.session.header().cwd,
                    });
                    enrich_workspace_id(&ctx_c, &mut args);
                    gw.emit_remote_event("session/created", args);
                });
                ctx.fiber().add_disposer(d);
            }
            {
                let gw = Arc::clone(&gateway);
                let ctx_c = ctx.clone();
                let d = ctx.on_emit("session/event", move |ev: &SessionEventNotification| {
                    let sid = ev.session.id().as_str().to_string();
                    let mut args = json!({
                        "sessionId": sid,
                        "event": ev.event,
                    });
                    enrich_workspace_id(&ctx_c, &mut args);
                    gw.emit_remote_event("session/event", args);
                });
                ctx.fiber().add_disposer(d);
            }
            {
                let gw = Arc::clone(&gateway);
                let ctx_c = ctx.clone();
                let d = ctx.on_emit("agent/status", move |ev: &AgentStatusEvent| {
                    let sid = ev.agent.id().as_str().to_string();
                    let mut args = json!({
                        "sessionId": sid,
                        "status": ev.status,
                    });
                    enrich_workspace_id(&ctx_c, &mut args);
                    gw.emit_remote_event("agent/status", args);
                });
                ctx.fiber().add_disposer(d);
            }
            {
                let gw = Arc::clone(&gateway);
                let ctx_c = ctx.clone();
                let d = ctx.on_emit(
                    "agent/assistant-stream",
                    move |ev: &AgentAssistantStreamEvent| {
                        let sid = ev.agent.id().as_str().to_string();
                        let frame = serialize_stream_frame(&ev.frame);
                        let mut args = json!({
                            "sessionId": sid,
                            "frame": frame,
                        });
                        enrich_workspace_id(&ctx_c, &mut args);
                        gw.emit_remote_event("agent/assistant-stream", args);
                    },
                );
                ctx.fiber().add_disposer(d);
            }
            {
                let gw = Arc::clone(&gateway);
                let ctx_c = ctx.clone();
                let d = ctx.on_emit("agent/error", move |ev: &AgentErrorEvent| {
                    let mut args = json!({
                        "sessionId": ev.agent.id().as_str(),
                        "turn": ev.turn,
                        "step": ev.step,
                        "error": ev.error,
                    });
                    enrich_workspace_id(&ctx_c, &mut args);
                    gw.emit_remote_event("agent/error", args);
                });
                ctx.fiber().add_disposer(d);
            }

            // Forward remaining structured JSON host events on the allowlist.
            for &event_name in API_REMOTE_FORWARDED_EVENTS {
                if matches!(
                    event_name,
                    "session/created"
                        | "session/event"
                        | "agent/status"
                        | "agent/assistant-stream"
                        | "agent/error"
                ) {
                    continue;
                }
                let gw = Arc::clone(&gateway);
                let ctx_c = ctx.clone();
                let name_owned = event_name.to_string();
                let d = ctx.on_emit(event_name, move |ev: &Value| {
                    let mut args = ev.clone();
                    enrich_workspace_id(&ctx_c, &mut args);
                    gw.emit_remote_event(&name_owned, args);
                });
                ctx.fiber().add_disposer(d);
            }

            crate::peripherals::register_peripherals(ctx, &gateway);

            Ok(())
        })
    }
}
