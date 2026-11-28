use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::RpcFailure;
use dsh_storage::WorkspaceRegistryService;
use serde_json::{json, Value};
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
                        let reg = get_service::<WorkspaceRegistryService>(&ctx_c, "workspaceRegistry")
                            .ok_or_else(|| RpcFailure::new("unavailable", "workspaceRegistry not mounted"))?;
                        let ra = get_service::<dsh_gateway::RemoteAccessService>(&ctx_c, "remoteAccess");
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
                        Ok(json!({ "workspace": ws, "created": created }))
                    })
                });
            }
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("workspace/initializeDefault", move |_| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let reg = get_service::<WorkspaceRegistryService>(&ctx_c, "workspaceRegistry")
                            .ok_or_else(|| RpcFailure::new("unavailable", "workspaceRegistry not mounted"))?;
                        let ws = reg
                            .initialize_default()
                            .map_err(|e| RpcFailure::new("workspace_init_failed", e.to_string()))?;
                        Ok(json!({ "workspace": ws }))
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
                        let reg = get_service::<WorkspaceRegistryService>(&ctx_c, "workspaceRegistry")
                            .ok_or_else(|| RpcFailure::new("unavailable", "workspaceRegistry not mounted"))?;
                        let ws = reg
                            .rename(&id, &title)
                            .map_err(|e| RpcFailure::new("workspace_rename_failed", e.to_string()))?;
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
                        let reg = get_service::<WorkspaceRegistryService>(&ctx_c, "workspaceRegistry")
                            .ok_or_else(|| RpcFailure::new("unavailable", "workspaceRegistry not mounted"))?;
                        let deleted = reg
                            .delete(&id)
                            .map_err(|e| RpcFailure::new("workspace_delete_failed", e.to_string()))?;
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
                        let reg = get_service::<WorkspaceRegistryService>(&ctx_c, "workspaceRegistry")
                            .ok_or_else(|| RpcFailure::new("unavailable", "workspaceRegistry not mounted"))?;
                        let order = reg
                            .insert_before(&id, before_id)
                            .map_err(|e| RpcFailure::new("workspace_move_invalid", e.to_string()))?;
                        Ok(json!({ "workspaceIds": order }))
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
                        let reg = get_service::<WorkspaceRegistryService>(&ctx_c, "workspaceRegistry")
                            .ok_or_else(|| RpcFailure::new("unavailable", "workspaceRegistry not mounted"))?;
                        let ws = reg
                            .set_session_pinned(&ws_id, &sid, pinned)
                            .map_err(|e| RpcFailure::new("workspace_update_failed", e.to_string()))?;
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
                        let _ = out_tx.send(json!({ "type": "baseline", "workspaces": reg.list() }));
                        loop {
                            tokio::select! {
                                _ = cancel.cancelled() => break,
                                msg = rx.recv() => {
                                    match msg {
                                        Ok(()) => {
                                            if out_tx.send(json!({ "type": "replace", "workspaces": reg.list() })).is_err() {
                                                break;
                                            }
                                        }
                                        Err(broadcast::error::RecvError::Lagged(_)) => {
                                            if out_tx.send(json!({ "type": "replace", "workspaces": reg.list() })).is_err() {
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
