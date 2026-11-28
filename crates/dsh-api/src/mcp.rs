use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::RpcFailure;
use dsh_mcp::McpManagerService;
use serde_json::{Value, json};

use crate::{get_service, require_gateway, require_str};

pub struct McpControllerPlugin;

impl Plugin for McpControllerPlugin {
    fn name(&self) -> &'static str {
        "api-mcp-controller"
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
                gateway.register_rpc("mcp/list", move |_params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let mgr = get_service::<McpManagerService>(&ctx_c, "mcpManager")
                            .ok_or_else(|| RpcFailure::new("unavailable", "mcpManager not mounted"))?;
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
                            .ok_or_else(|| RpcFailure::new("unavailable", "mcpManager not mounted"))?;
                        let name = require_str(&params, "name")?;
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
                            .ok_or_else(|| RpcFailure::new("unavailable", "mcpManager not mounted"))?;
                        let name = require_str(&params, "name")?;
                        let tools = mgr
                            .load_server_tools(&name)
                            .await
                            .map_err(|e| RpcFailure::new("mcp_load_failed", e.to_string()))?;
                        Ok(json!({ "tools": tools }))
                    })
                });
            }

            Ok(())
        })
    }
}
