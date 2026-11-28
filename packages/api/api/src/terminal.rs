use std::time::Duration;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::RpcFailure;
use dsh_sandbox::WorkingDirectoryService;
use dsh_session::SessionStore;
use dsh_terminal::{CreateTerminalOptions, TerminalEvent, TerminalInfo, TerminalSessionService};
use dsh_util::SessionId;
use serde_json::{Value, json};

use crate::{get_service, require_gateway, require_str};

fn web_terminal_info(info: &TerminalInfo) -> Value {
    let shell_name = std::path::Path::new(&info.shell)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(&info.shell);
    json!({
        "id": info.id,
        "title": info.title.as_deref().unwrap_or(shell_name),
        "shell": {
            "path": info.shell,
            "args": [],
            "name": shell_name,
        },
        "cwd": info.cwd,
        "cols": info.cols,
        "rows": info.rows,
        "state": if info.exited { "exited" } else { "running" },
        "exitCode": info.exit_code,
        "origin": "user",
        "control": "user",
    })
}

fn discovered_shells() -> Vec<Value> {
    #[cfg(windows)]
    {
        let mut out = Vec::new();
        let comspec = std::env::var("COMSPEC").unwrap_or_else(|_| "cmd.exe".to_string());
        out.push(json!({ "path": "pwsh.exe", "args": ["-NoLogo"], "name": "PowerShell" }));
        out.push(json!({ "path": comspec, "args": [], "name": "Command Prompt" }));
        out
    }
    #[cfg(not(windows))]
    {
        let mut out = Vec::new();
        if let Ok(shell) = std::env::var("SHELL")
            && !shell.trim().is_empty()
        {
            let name = std::path::Path::new(&shell)
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("shell");
            out.push(json!({ "path": shell, "args": [], "name": name }));
        }
        out.push(json!({ "path": "/bin/sh", "args": [], "name": "sh" }));
        out
    }
}

pub struct TerminalControllerPlugin;

impl Plugin for TerminalControllerPlugin {
    fn name(&self) -> &'static str {
        "api-terminal-controller"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let gateway = require_gateway(ctx)?;

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("terminal/list", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let terminals = get_service::<TerminalSessionService>(&ctx_c, "terminals")
                            .ok_or_else(|| {
                                RpcFailure::new("unavailable", "terminals not mounted")
                            })?;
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
                            .ok_or_else(|| {
                                RpcFailure::new("unavailable", "terminals not mounted")
                            })?;
                        let opts: CreateTerminalOptions =
                            serde_json::from_value(params).unwrap_or_default();
                        let info = terminals.create(opts).map_err(|e| {
                            RpcFailure::new("terminal_create_failed", e.to_string())
                        })?;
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
                            .ok_or_else(|| {
                                RpcFailure::new("unavailable", "terminals not mounted")
                            })?;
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
                            .ok_or_else(|| {
                                RpcFailure::new("unavailable", "terminals not mounted")
                            })?;
                        let id = require_str(&params, "id")?;
                        let cols = params.get("cols").and_then(|v| v.as_u64()).unwrap_or(80) as u16;
                        let rows = params.get("rows").and_then(|v| v.as_u64()).unwrap_or(24) as u16;
                        terminals.resize(&id, cols, rows).map_err(|e| {
                            RpcFailure::new("terminal_resize_failed", e.to_string())
                        })?;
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
                            .ok_or_else(|| {
                                RpcFailure::new("unavailable", "terminals not mounted")
                            })?;
                        let id = require_str(&params, "id")?;
                        let closed = terminals
                            .close(&id)
                            .await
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
                            .ok_or_else(|| {
                                RpcFailure::new("unavailable", "terminals not mounted")
                            })?;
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

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("terminal/shells", move |_params| {
                    let _ctx_c = ctx_c.clone();
                    Box::pin(async move { Ok(Value::Array(discovered_shells())) })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("terminal/environment", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let sid = params
                            .get("sessionId")
                            .or_else(|| params.get("args").and_then(|a| a.get(0)))
                            .and_then(|v| v.as_str());
                        let cwd = sid
                            .and_then(|id| {
                                get_service::<SessionStore>(&ctx_c, "sessions")
                                    .and_then(|s| s.get(&SessionId::new(id.to_string())))
                            })
                            .and_then(|s| s.header().cwd.clone())
                            .or_else(|| {
                                get_service::<WorkingDirectoryService>(&ctx_c, "workingDirectory")
                                    .map(|wd| wd.fallback_root().to_string_lossy().into_owned())
                            })
                            .unwrap_or_else(|| {
                                std::env::current_dir()
                                    .unwrap_or_default()
                                    .to_string_lossy()
                                    .into_owned()
                            });
                        Ok(json!({
                            "cwd": cwd,
                            "maxInputBytes": 65_536,
                            "maxBufferedBytes": 1_048_576,
                            "maxCols": 500,
                            "maxRows": 200,
                            "scrollback": 10_000,
                        }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("terminal/retain", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let terminals = get_service::<TerminalSessionService>(&ctx_c, "terminals")
                            .ok_or_else(|| {
                                RpcFailure::new("unavailable", "terminals not mounted")
                            })?;
                        let id = params
                            .get("id")
                            .or_else(|| params.get("args").and_then(|a| a.get(1)))
                            .or_else(|| params.get("args").and_then(|a| a.get(0)))
                            .and_then(|v| v.as_str())
                            .map(str::to_string)
                            .ok_or_else(|| RpcFailure::new("invalid_params", "missing id"))?;
                        Ok(json!({ "retained": terminals.get(&id).is_some() }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("terminal/rename", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let terminals = get_service::<TerminalSessionService>(&ctx_c, "terminals")
                            .ok_or_else(|| {
                                RpcFailure::new("unavailable", "terminals not mounted")
                            })?;
                        let id = params
                            .get("id")
                            .or_else(|| params.get("args").and_then(|a| a.get(1)))
                            .or_else(|| params.get("args").and_then(|a| a.get(0)))
                            .and_then(|v| v.as_str())
                            .map(str::to_string)
                            .ok_or_else(|| RpcFailure::new("invalid_params", "missing id"))?;
                        let title = params
                            .get("title")
                            .or_else(|| params.get("args").and_then(|a| a.get(2)))
                            .and_then(|v| v.as_str())
                            .map(str::to_string)
                            .ok_or_else(|| RpcFailure::new("invalid_params", "missing title"))?;
                        let info = terminals.rename(&id, &title).map_err(|e| {
                            RpcFailure::new("terminal_rename_failed", e.to_string())
                        })?;
                        Ok(web_terminal_info(&info))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_stream("terminal/watch", move |params, out_tx, cancel| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let terminals = get_service::<TerminalSessionService>(&ctx_c, "terminals")
                            .ok_or_else(|| {
                                RpcFailure::new("unavailable", "terminals not mounted")
                            })?;
                        let sid = params
                            .get("sessionId")
                            .or_else(|| params.get("args").and_then(|a| a.get(0)))
                            .and_then(|v| v.as_str())
                            .map(ToString::to_string);
                        let snapshot = |ts: &TerminalSessionService| -> Value {
                            let list: Vec<Value> = ts
                                .list(sid.as_deref())
                                .iter()
                                .map(web_terminal_info)
                                .collect();
                            Value::Array(list)
                        };
                        let mut last = snapshot(&terminals);
                        if out_tx.send(last.clone()).is_err() {
                            return Ok(());
                        }
                        let mut interval = tokio::time::interval(Duration::from_millis(300));
                        loop {
                            tokio::select! {
                                _ = cancel.cancelled() => break,
                                _ = interval.tick() => {
                                    let next = snapshot(&terminals);
                                    if next != last {
                                        last = next.clone();
                                        if out_tx.send(next).is_err() {
                                            break;
                                        }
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
