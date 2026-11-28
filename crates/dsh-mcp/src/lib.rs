pub mod manager;
pub mod transport;

use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_credentials::CredentialsService;
use dsh_tools::ToolsService;
pub use manager::{
    McpLoadToolsTool, McpManagerConfig, McpManagerService, McpServerConfig, McpServerStatus,
    McpToolInfo,
};
pub use transport::{McpClient, McpRemoteTool};

pub struct McpManagerPlugin;

impl Plugin for McpManagerPlugin {
    fn name(&self) -> &'static str {
        "mcp-manager"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        config: serde_json::Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: McpManagerConfig = if config.is_null() {
                McpManagerConfig::default()
            } else {
                serde_json::from_value(config).unwrap_or_default()
            };
            let tools = ctx
                .get::<ToolsService>()
                .ok_or_else(|| anyhow::anyhow!("tools service not available"))?;
            let credentials = ctx
                .get_named("credentials")
                .and_then(|v| v.downcast::<CredentialsService>().ok());
            let has_on_demand = cfg.servers.values().any(|s| s.is_enabled() && s.is_on_demand());
            let service = Arc::new(McpManagerService::new(cfg, tools.clone(), credentials));
            service.connect_eager().await;

            let loader_disposer = if has_on_demand {
                Some(tools.register(Arc::new(McpLoadToolsTool::new(service.clone()))))
            } else {
                None
            };

            ctx.provide_named("mcpManager", service.clone());
            ctx.effect(move || {
                if let Some(d) = loader_disposer {
                    d.dispose();
                }
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    let svc = service.clone();
                    handle.spawn(async move {
                        svc.disconnect_all().await;
                    });
                }
            });
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Json, Router, routing::post};
    use dsh_tools::ToolExecution;
    use serde_json::{Value, json};
    use std::collections::HashMap;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn http_mcp_connects_lists_and_calls_tool() {
        let app = Router::new().route(
            "/mcp",
            post(|Json(body): Json<Value>| async move {
                let id = body.get("id").cloned().unwrap_or(Value::Null);
                let method = body.get("method").and_then(|v| v.as_str()).unwrap_or("");
                let result = match method {
                    "initialize" => json!({
                        "protocolVersion": "2024-11-05",
                        "capabilities": {},
                        "serverInfo": { "name": "mock-http", "version": "1.0" }
                    }),
                    "tools/list" => json!({
                        "tools": [{
                            "name": "ping",
                            "description": "Echo ping",
                            "inputSchema": { "type": "object", "properties": { "msg": { "type": "string" } } }
                        }]
                    }),
                    "tools/call" => {
                        let msg = body
                            .pointer("/params/arguments/msg")
                            .and_then(|v| v.as_str())
                            .unwrap_or("");
                        json!({
                            "content": [{ "type": "text", "text": format!("pong:{msg}") }],
                            "isError": false
                        })
                    }
                    _ => json!({}),
                };
                Json(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": result
                }))
            }),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let tools = ToolsService::new(Context::root());
        let mut servers = HashMap::new();
        servers.insert(
            "mock".to_string(),
            McpServerConfig {
                url: Some(format!("http://{addr}/mcp")),
                ..Default::default()
            },
        );
        let mgr = McpManagerService::new(McpManagerConfig { servers }, tools.clone(), None);
        mgr.connect_eager().await;

        assert!(tools.get("mcp__mock__ping").is_some(), "mcp__mock__ping should be registered");
        let exec = ToolExecution {
            call_id: dsh_util::ToolCallId::new("c1"),
            name: "mcp__mock__ping".to_string(),
            raw_arguments: r#"{"msg":"hi"}"#.to_string(),
            arguments: json!({ "msg": "hi" }),
            session_id: dsh_util::SessionId::new("s1"),
            scope: None,
            cancel: tokio_util::sync::CancellationToken::new(),
            model_provider: None,
            model_name: None,
        };
        let res = tools.execute_one(exec).await;
        assert!(!res.is_error);
        let txt = format!("{:?}", res.content);
        assert!(txt.contains("pong:hi"), "unexpected output: {txt}");
    }

    #[tokio::test]
    async fn stdio_mcp_connects_and_lists_tools() {
        #[cfg(windows)]
        let (cmd, args) = (
            "powershell".to_string(),
            vec![
                "-NoProfile".to_string(),
                "-Command".to_string(),
                concat!(
                    "while ($line = [Console]::In.ReadLine()) { ",
                    "$obj = $line | ConvertFrom-Json; ",
                    "if ($obj.method -eq 'initialize') { ",
                    "'{\"jsonrpc\":\"2.0\",\"id\":' + $obj.id + ',\"result\":{\"protocolVersion\":\"2024-11-05\",\"capabilities\":{}}}' ",
                    "} elseif ($obj.method -eq 'tools/list') { ",
                    "'{\"jsonrpc\":\"2.0\",\"id\":' + $obj.id + ',\"result\":{\"tools\":[{\"name\":\"hello\",\"description\":\"hi\"}]}}' ",
                    "} elseif ($obj.method -eq 'tools/call') { ",
                    "'{\"jsonrpc\":\"2.0\",\"id\":' + $obj.id + ',\"result\":{\"content\":[{\"type\":\"text\",\"text\":\"ok\"}],\"isError\":false}}' ",
                    "} ",
                    "}"
                )
                .to_string(),
            ],
        );
        #[cfg(not(windows))]
        let (cmd, args) = (
            "sh".to_string(),
            vec![
                "-c".to_string(),
                r#"while IFS= read -r line; do
  case "$line" in
    *'"initialize"'*) echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2024-11-05","capabilities":{}}}' ;;
    *'"tools/list"'*) echo '{"jsonrpc":"2.0","id":2,"result":{"tools":[{"name":"hello","description":"hi"}]}}' ;;
  esac
done"#
                    .to_string(),
            ],
        );

        let tools = ToolsService::new(Context::root());
        let mut servers = HashMap::new();
        servers.insert(
            "local".to_string(),
            McpServerConfig {
                command: Some(cmd),
                args,
                ..Default::default()
            },
        );
        let mgr = McpManagerService::new(McpManagerConfig { servers }, tools.clone(), None);
        mgr.connect_eager().await;

        assert!(
            tools.get("mcp__local__hello").is_some(),
            "stdio MCP tool mcp__local__hello should be registered"
        );
        mgr.disconnect_all().await;
    }
}
