use std::time::Duration;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::RpcFailure;
use dsh_mcp::McpManagerService;
use serde_json::{Value, json};

use crate::{get_service, require_gateway};

fn extract_name_param(params: &Value) -> Result<String, RpcFailure> {
    params
        .get("name")
        .or_else(|| params.get("args").and_then(|a| a.get(0)))
        .or_else(|| params.as_array().and_then(|a| a.first()))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .ok_or_else(|| RpcFailure::new("invalid_params", "missing non-empty server name"))
}

fn extract_attempt_id_param(params: &Value) -> Result<String, RpcFailure> {
    params
        .get("id")
        .or_else(|| params.get("args").and_then(|args| args.get(1)))
        .or_else(|| params.as_array().and_then(|args| args.get(1)))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(ToString::to_string)
        .ok_or_else(|| RpcFailure::new("invalid_params", "missing non-empty authorization id"))
}

pub struct McpControllerPlugin;

impl Plugin for McpControllerPlugin {
    fn name(&self) -> &'static str {
        "api-mcp-controller"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let gateway = require_gateway(ctx)?;

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("mcp/list", move |_params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let mgr = get_service::<McpManagerService>(&ctx_c, "mcpManager")
                            .ok_or_else(|| {
                                RpcFailure::new("unavailable", "mcpManager not mounted")
                            })?;
                        let servers = mgr.list_servers().await;
                        Ok(json!({ "servers": servers }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("mcp/reconnect", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let mgr = get_service::<McpManagerService>(&ctx_c, "mcpManager")
                            .ok_or_else(|| {
                                RpcFailure::new("unavailable", "mcpManager not mounted")
                            })?;
                        let name = extract_name_param(&params)?;
                        let server = mgr
                            .reconnect_server(&name)
                            .await
                            .map_err(|e| RpcFailure::new("mcp_reconnect_failed", e.to_string()))?;
                        Ok(json!({ "server": server }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("mcp/loadTools", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let mgr = get_service::<McpManagerService>(&ctx_c, "mcpManager")
                            .ok_or_else(|| {
                                RpcFailure::new("unavailable", "mcpManager not mounted")
                            })?;
                        let name = extract_name_param(&params)?;
                        let tools = mgr
                            .load_server_tools(&name)
                            .await
                            .map_err(|e| RpcFailure::new("mcp_load_failed", e.to_string()))?;
                        Ok(json!({ "tools": tools }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("mcpManager/restart", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let mgr = get_service::<McpManagerService>(&ctx_c, "mcpManager")
                            .ok_or_else(|| {
                                RpcFailure::new("unavailable", "mcpManager not mounted")
                            })?;
                        let name = extract_name_param(&params)?;
                        let _ = mgr
                            .reconnect_server(&name)
                            .await
                            .map_err(|e| RpcFailure::new("mcp_reconnect_failed", e.to_string()))?;
                        Ok(Value::Null)
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("mcpManager/startAuthorization", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let mgr = get_service::<McpManagerService>(&ctx_c, "mcpManager")
                            .ok_or_else(|| {
                                RpcFailure::new("unavailable", "mcpManager not mounted")
                            })?;
                        let name = extract_name_param(&params)?;
                        let attempt = mgr.start_authorization(&name).await.map_err(|error| {
                            RpcFailure::new("mcp_authorization_failed", error.to_string())
                        })?;
                        serde_json::to_value(attempt).map_err(|error| {
                            RpcFailure::new("mcp_authorization_failed", error.to_string())
                        })
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("mcpManager/cancelAuthorization", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let mgr = get_service::<McpManagerService>(&ctx_c, "mcpManager")
                            .ok_or_else(|| {
                                RpcFailure::new("unavailable", "mcpManager not mounted")
                            })?;
                        let name = extract_name_param(&params)?;
                        let id = extract_attempt_id_param(&params)?;
                        mgr.cancel_authorization(&name, &id)
                            .await
                            .map_err(|error| {
                                RpcFailure::new("mcp_authorization_failed", error.to_string())
                            })?;
                        Ok(Value::Null)
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("mcpManager/signOut", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let mgr = get_service::<McpManagerService>(&ctx_c, "mcpManager")
                            .ok_or_else(|| {
                                RpcFailure::new("unavailable", "mcpManager not mounted")
                            })?;
                        let name = extract_name_param(&params)?;
                        mgr.sign_out(&name).await.map_err(|error| {
                            RpcFailure::new("mcp_sign_out_failed", error.to_string())
                        })?;
                        Ok(Value::Null)
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("mcpManager/probe", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let mgr = get_service::<McpManagerService>(&ctx_c, "mcpManager")
                            .ok_or_else(|| {
                                RpcFailure::new("unavailable", "mcpManager not mounted")
                            })?;
                        let name = extract_name_param(&params)?;
                        let server = mgr
                            .reconnect_server(&name)
                            .await
                            .map_err(|e| RpcFailure::new("mcp_probe_failed", e.to_string()))?;
                        let tools = mgr.load_server_tools(&name).await.unwrap_or_default();
                        Ok(json!({
                            "ok": true,
                            "name": name,
                            "server": server,
                            "tools": tools,
                        }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_stream("mcpManager/watch", move |_params, out_tx, cancel| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let mgr = get_service::<McpManagerService>(&ctx_c, "mcpManager")
                            .ok_or_else(|| {
                                RpcFailure::new("unavailable", "mcpManager not mounted")
                            })?;
                        let mut last = serde_json::to_value(mgr.list_servers().await)
                            .unwrap_or_else(|_| json!([]));
                        if out_tx.send(last.clone()).is_err() {
                            return Ok(());
                        }
                        let mut interval = tokio::time::interval(Duration::from_millis(500));
                        loop {
                            tokio::select! {
                                _ = cancel.cancelled() => break,
                                _ = interval.tick() => {
                                    let next = serde_json::to_value(mgr.list_servers().await)
                                        .unwrap_or_else(|_| json!([]));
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

#[cfg(test)]
mod oauth_rpc_tests {
    use super::{extract_attempt_id_param, extract_name_param};
    use serde_json::json;

    #[test]
    fn extracts_oauth_rpc_parameters_from_object_and_positional_forms() {
        let params = json!({ "name": " fixture ", "id": " attempt-1 " });
        assert_eq!(extract_name_param(&params).unwrap(), "fixture");
        assert_eq!(extract_attempt_id_param(&params).unwrap(), "attempt-1");

        let params = json!({ "args": ["fixture", "attempt-2"] });
        assert_eq!(extract_name_param(&params).unwrap(), "fixture");
        assert_eq!(extract_attempt_id_param(&params).unwrap(), "attempt-2");

        let params = json!(["fixture", "attempt-3"]);
        assert_eq!(extract_name_param(&params).unwrap(), "fixture");
        assert_eq!(extract_attempt_id_param(&params).unwrap(), "attempt-3");
    }
}
