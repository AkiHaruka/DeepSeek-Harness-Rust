use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::RpcFailure;
use dsh_terminal::{CreateTerminalOptions, TerminalEvent, TerminalSessionService};
use serde_json::{Value, json};

use crate::{get_service, require_gateway, require_str};

pub struct TerminalControllerPlugin;

impl Plugin for TerminalControllerPlugin {
    fn name(&self) -> &'static str {
        "api-terminal-controller"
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
                gateway.register_rpc("terminal/list", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let terminals = get_service::<TerminalSessionService>(&ctx_c, "terminals")
                            .ok_or_else(|| RpcFailure::new("unavailable", "terminals not mounted"))?;
                        let sid = params.get("sessionId").and_then(|v| v.as_str());
                        let list = terminals.list(sid);
                        Ok(json!({ "terminals": list }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("terminal/create", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let terminals = get_service::<TerminalSessionService>(&ctx_c, "terminals")
                            .ok_or_else(|| RpcFailure::new("unavailable", "terminals not mounted"))?;
                        let opts: CreateTerminalOptions =
                            serde_json::from_value(params).unwrap_or_default();
                        let info = terminals
                            .create(opts)
                            .map_err(|e| RpcFailure::new("terminal_create_failed", e.to_string()))?;
                        Ok(json!({ "terminal": info }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("terminal/write", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let terminals = get_service::<TerminalSessionService>(&ctx_c, "terminals")
                            .ok_or_else(|| RpcFailure::new("unavailable", "terminals not mounted"))?;
                        let id = require_str(&params, "id")?;
                        let data = params
                            .get("data")
                            .and_then(|v| v.as_str())
                            .ok_or_else(|| RpcFailure::new("invalid_params", "missing data"))?;
                        terminals
                            .write(&id, data)
                            .map_err(|e| RpcFailure::new("terminal_write_failed", e.to_string()))?;
                        Ok(json!({ "ok": true }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("terminal/resize", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let terminals = get_service::<TerminalSessionService>(&ctx_c, "terminals")
                            .ok_or_else(|| RpcFailure::new("unavailable", "terminals not mounted"))?;
                        let id = require_str(&params, "id")?;
                        let cols = params
                            .get("cols")
                            .and_then(|v| v.as_u64())
                            .unwrap_or(80) as u16;
                        let rows = params
                            .get("rows")
                            .and_then(|v| v.as_u64())
                            .unwrap_or(24) as u16;
                        terminals
                            .resize(&id, cols, rows)
                            .map_err(|e| RpcFailure::new("terminal_resize_failed", e.to_string()))?;
                        Ok(json!({ "ok": true }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("terminal/close", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let terminals = get_service::<TerminalSessionService>(&ctx_c, "terminals")
                            .ok_or_else(|| RpcFailure::new("unavailable", "terminals not mounted"))?;
                        let id = require_str(&params, "id")?;
                        let closed = terminals
                            .close(&id)
                            .map_err(|e| RpcFailure::new("terminal_close_failed", e.to_string()))?;
                        Ok(json!({ "closed": closed }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("terminal/scrollback", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let terminals = get_service::<TerminalSessionService>(&ctx_c, "terminals")
                            .ok_or_else(|| RpcFailure::new("unavailable", "terminals not mounted"))?;
                        let id = require_str(&params, "id")?;
                        let data = terminals.scrollback(&id).ok_or_else(|| {
                            RpcFailure::new("not_found", format!("terminal not found: {id}"))
                        })?;
                        Ok(json!({ "data": data }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_stream("terminal/attach", move |params, out, cancel| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let terminals = get_service::<TerminalSessionService>(&ctx_c, "terminals")
                            .ok_or_else(|| RpcFailure::new("unavailable", "terminals not mounted"))?;
                        let id = require_str(&params, "id")?;
                        let Some(mut rx) = terminals.subscribe(&id) else {
                            return Err(RpcFailure::new(
                                "not_found",
                                format!("terminal not found: {id}"),
                            ));
                        };
                        if let Some(sb) = terminals.scrollback(&id)
                            && !sb.is_empty()
                        {
                            let _ = out.send(json!({
                                "type": "scrollback",
                                "id": id,
                                "data": sb,
                            }));
                        }
                        loop {
                            tokio::select! {
                                _ = cancel.cancelled() => break,
                                msg = rx.recv() => {
                                    match msg {
                                        Ok(ev) => {
                                            let is_exit = matches!(ev, TerminalEvent::Exit { .. });
                                            if let Ok(val) = serde_json::to_value(&ev)
                                                && out.send(val).is_err()
                                            {
                                                break;
                                            }
                                            if is_exit {
                                                break;
                                            }
                                        }
                                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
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
