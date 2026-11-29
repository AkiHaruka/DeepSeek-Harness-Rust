use std::{collections::BTreeSet, sync::Arc};

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::{RemoteAccessResource, RemoteAccessService, RpcFailure};
use dsh_session::SessionStore;
use dsh_storage::{WorkspaceRecord, WorkspaceRegistryService};
use serde_json::{Value, json};
use tokio::sync::broadcast;

use crate::{get_service, require_gateway, require_str};

fn require_workspace_id(params: &Value) -> Result<String, RpcFailure> {
    params
        .get("workspaceId")
        .or_else(|| params.get("id"))
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| RpcFailure::new("invalid_params", "missing non-empty workspaceId"))
}

fn workspace_view(workspace: &WorkspaceRecord, session_ids: Vec<String>) -> Value {
    let iso = |ms: u64| {
        i64::try_from(ms)
            .ok()
            .and_then(chrono::DateTime::from_timestamp_millis)
            .map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
    };
    json!({
        "workspaceId": workspace.id,
        "id": workspace.id,
        "path": workspace.path,
        "title": workspace.title,
        "sessionIds": session_ids,
        "createdAt": iso(workspace.created_at),
        "updatedAt": iso(workspace.updated_at),
    })
}

async fn workspace_snapshot(
    ctx: &Context,
    registry: &WorkspaceRegistryService,
    kind: &str,
) -> Value {
    let access = ctx.get::<RemoteAccessService>();
    let workspaces: Vec<_> = registry
        .list()
        .into_iter()
        .filter(|workspace| {
            access.as_ref().is_none_or(|access| {
                access.allows(&RemoteAccessResource::Workspace {
                    id: workspace.id.clone(),
                })
            })
        })
        .collect();
    let mut sessions = Vec::new();
    if let Some(store) = ctx.get::<SessionStore>() {
        sessions.extend(store.list().iter().map(|session| session.header().clone()));
        match store.list_persisted_headers().await {
            Ok(headers) => sessions.extend(headers),
            Err(error) => {
                tracing::warn!("workspace snapshot could not read persisted sessions: {error}")
            }
        }
    }
    let allows_session = |id: &str| {
        access.as_ref().is_none_or(|access| {
            access.allows(&RemoteAccessResource::Session { id: id.to_owned() })
        })
    };
    let items: Vec<_> = workspaces
        .iter()
        .map(|workspace| {
            let ids: BTreeSet<_> = sessions
                .iter()
                .filter(|session| {
                    session.cwd.as_deref() == Some(workspace.path.as_str())
                        && allows_session(session.id.as_str())
                })
                .map(|session| session.id.as_str().to_owned())
                .collect();
            let mut ordered = Vec::new();
            for sid in &workspace.session_order {
                if ids.contains(sid) && !ordered.contains(sid) {
                    ordered.push(sid.clone());
                }
            }
            for sid in ids {
                if !ordered.contains(&sid) {
                    ordered.push(sid);
                }
            }
            workspace_view(workspace, ordered)
        })
        .collect();
    let archived: BTreeSet<_> = workspaces
        .iter()
        .flat_map(|workspace| workspace.archived_session_ids.iter())
        .filter(|id| allows_session(id))
        .collect();
    let pinned: BTreeSet<_> = workspaces
        .iter()
        .flat_map(|workspace| workspace.pinned_session_ids.iter())
        .filter(|id| allows_session(id))
        .collect();
    json!({
        "type": kind,
        "workspaces": workspaces,
        "value": { "items": items, "archivedSessionIds": archived, "pinnedSessionIds": pinned },
    })
}

pub struct WorkspaceControllerPlugin;

impl Plugin for WorkspaceControllerPlugin {
    fn name(&self) -> &'static str {
        "workspace-controller"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let gateway = require_gateway(ctx)?;
            let (ws_tx, _) = broadcast::channel::<()>(64);
            {
                let gw = Arc::clone(&gateway);
                let tx = ws_tx.clone();
                let d = ctx.on_emit("workspace/updated", move |_: &()| {
                    gw.emit_remote_event("workspace/updated", json!({}));
                    let _ = tx.send(());
                });
                ctx.fiber().add_disposer(d);
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("workspace/list", move |_| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let reg =
                            get_service::<WorkspaceRegistryService>(&ctx_c, "workspaceRegistry")
                                .ok_or_else(|| {
                                    RpcFailure::new("unavailable", "workspaceRegistry not mounted")
                                })?;
                        let ra =
                            get_service::<dsh_gateway::RemoteAccessService>(&ctx_c, "remoteAccess");
                        let list: Vec<_> = reg
                            .list()
                            .into_iter()
                            .filter(|ws| {
                                ra.as_ref().is_none_or(|r| {
                                    r.allows(&dsh_gateway::RemoteAccessResource::Workspace {
                                        id: ws.id.clone(),
                                    })
                                })
                            })
                            .collect();
                        Ok(json!({ "workspaces": list }))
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
                        let reg = get_service::<WorkspaceRegistryService>(&ctx_c, "workspaceRegistry")
                            .ok_or_else(|| RpcFailure::new("unavailable", "workspaceRegistry not mounted"))?;
                        let (ws, created) = reg
                            .create(&path, title.as_deref())
                            .map_err(|e| RpcFailure::new("workspace_create_failed", e.to_string()))?;
                        Ok(json!({ "workspace": workspace_view(&ws, Vec::new()), "created": created }))
                    })
                });
            }
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("workspace/initializeDefault", move |_| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let reg =
                            get_service::<WorkspaceRegistryService>(&ctx_c, "workspaceRegistry")
                                .ok_or_else(|| {
                                    RpcFailure::new("unavailable", "workspaceRegistry not mounted")
                                })?;
                        let ws = reg
                            .initialize_default()
                            .map_err(|e| RpcFailure::new("workspace_init_failed", e.to_string()))?;
                        Ok(json!({ "workspace": workspace_view(&ws, Vec::new()) }))
                    })
                });
            }
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("workspace/rename", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let id = require_workspace_id(&params)?;
                        let title = require_str(&params, "title")?;
                        let reg =
                            get_service::<WorkspaceRegistryService>(&ctx_c, "workspaceRegistry")
                                .ok_or_else(|| {
                                    RpcFailure::new("unavailable", "workspaceRegistry not mounted")
                                })?;
                        let ws = reg.rename(&id, &title).map_err(|e| {
                            RpcFailure::new("workspace_rename_failed", e.to_string())
                        })?;
                        Ok(json!({ "workspace": ws }))
                    })
                });
            }
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("workspace/delete", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let id = require_workspace_id(&params)?;
                        let reg =
                            get_service::<WorkspaceRegistryService>(&ctx_c, "workspaceRegistry")
                                .ok_or_else(|| {
                                    RpcFailure::new("unavailable", "workspaceRegistry not mounted")
                                })?;
                        let deleted = reg.delete(&id).map_err(|e| {
                            RpcFailure::new("workspace_delete_failed", e.to_string())
                        })?;
                        Ok(json!({ "deleted": deleted }))
                    })
                });
            }
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("workspace/insertBefore", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let id = require_workspace_id(&params)?;
                        let before_id = params.get("beforeWorkspaceId").and_then(|v| v.as_str());
                        let reg =
                            get_service::<WorkspaceRegistryService>(&ctx_c, "workspaceRegistry")
                                .ok_or_else(|| {
                                    RpcFailure::new("unavailable", "workspaceRegistry not mounted")
                                })?;
                        let order = reg.insert_before(&id, before_id).map_err(|e| {
                            RpcFailure::new("workspace_move_invalid", e.to_string())
                        })?;
                        Ok(json!({ "workspaceIds": order }))
                    })
                });
            }
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("workspace/insertSessionBefore", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let ws_id = require_workspace_id(&params)?;
                        let sid = require_str(&params, "sessionId")?;
                        let before_sid = params.get("beforeSessionId").and_then(|v| v.as_str());
                        let reg =
                            get_service::<WorkspaceRegistryService>(&ctx_c, "workspaceRegistry")
                                .ok_or_else(|| {
                                    RpcFailure::new("unavailable", "workspaceRegistry not mounted")
                                })?;
                        let ws = reg
                            .insert_session_before(&ws_id, &sid, before_sid)
                            .map_err(|e| {
                                RpcFailure::new("workspace_move_invalid", e.to_string())
                            })?;
                        Ok(json!({ "workspace": ws, "sessionOrder": ws.session_order }))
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
                        let ws_id = require_workspace_id(&params)?;
                        let sid = require_str(&params, "sessionId")?;
                        let reg = get_service::<WorkspaceRegistryService>(&ctx_c, "workspaceRegistry")
                            .ok_or_else(|| RpcFailure::new("unavailable", "workspaceRegistry not mounted"))?;
                        let ws = reg
                            .set_session_archived(&ws_id, &sid, archived)
                            .map_err(|e| RpcFailure::new("workspace_update_failed", e.to_string()))?;
                        Ok(json!({ "workspace": ws, "archivedSessionIds": ws.archived_session_ids }))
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
                        let ws_id = require_workspace_id(&params)?;
                        let sid = require_str(&params, "sessionId")?;
                        let reg =
                            get_service::<WorkspaceRegistryService>(&ctx_c, "workspaceRegistry")
                                .ok_or_else(|| {
                                    RpcFailure::new("unavailable", "workspaceRegistry not mounted")
                                })?;
                        let ws = reg.set_session_pinned(&ws_id, &sid, pinned).map_err(|e| {
                            RpcFailure::new("workspace_update_failed", e.to_string())
                        })?;
                        Ok(json!({ "workspace": ws, "pinnedSessionIds": ws.pinned_session_ids }))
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
                        let reg = get_service::<WorkspaceRegistryService>(&ctx_c, "workspaceRegistry")
                            .ok_or_else(|| RpcFailure::new("unavailable", "workspaceRegistry not mounted"))?;
                        let _ = out_tx.send(workspace_snapshot(&ctx_c, &reg, "baseline").await);
                        loop {
                            tokio::select! {
                                _ = cancel.cancelled() => break,
                                msg = rx.recv() => {
                                    match msg {
                                        Ok(()) | Err(broadcast::error::RecvError::Lagged(_)) => {
                                            if out_tx.send(workspace_snapshot(&ctx_c, &reg, "replace").await).is_err() {
                                                break;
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

            Ok(())
        })
    }
}
