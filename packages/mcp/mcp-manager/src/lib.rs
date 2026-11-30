pub mod account;
pub mod manager;
pub mod oauth;
pub mod oauth_credentials;
pub mod oauth_options;
pub mod transport;

use std::sync::Arc;

pub use account::McpAccountPlugin;
use axum::http::{Method, StatusCode};
use axum::response::IntoResponse;
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_credentials::CredentialsService;
use dsh_gateway::TypertGatewayService;
use dsh_system_prompt::SystemPromptService;
use dsh_tools::ToolsService;
pub use manager::{
    ListMcpResourceTemplatesTool, ListMcpResourcesTool, McpLoadToolsTool, McpManagerConfig,
    McpManagerService, McpServerConfig, McpServerStatus, McpToolInfo, ReadMcpResourceTool,
    render_mcp_resource_result,
};
pub use oauth::{
    MCP_OAUTH_CALLBACK_PATH, McpOAuthState, OAuthCallbackResult, PkcePair,
    handle_oauth_callback_query, oauth_error_response,
};
pub use oauth_credentials::{
    CLIENT_RECORD_TYPE, ClientInformation, ClientRecord, GRANT_RECORD_TYPE, INSECURE_URL_MESSAGE,
    McpAuthorizationReason, McpAuthorizationRequired, McpLocalError, McpLocalErrorCode,
    McpOAuthCredentials, McpOAuthGrant, OAuthTokens, StoredClientInformation, assert_oauth_url,
    oauth_record,
};
pub use oauth_options::{
    DEFAULT_AUTHORIZATION_TIMEOUT_MS, DEFAULT_REQUEST_TIMEOUT_MS, MAX_TIMER_DELAY_MS,
    McpOAuthConfig, McpOAuthConfigInput,
};
pub use transport::{McpClient, McpRemoteTool, McpResource, McpResourceTemplate};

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
            let has_on_demand = cfg
                .servers
                .values()
                .any(|s| s.is_enabled() && s.is_on_demand());
            let system_prompt = ctx.get::<SystemPromptService>();
            let service = Arc::new(McpManagerService::new(
                cfg,
                tools.clone(),
                credentials.clone(),
                ctx.clone(),
                system_prompt,
            ));
            service.spawn_notification_listener();
            service.connect_eager().await;

            let mut disposers = vec![
                tools.register(Arc::new(ListMcpResourcesTool::new(service.clone()))),
                tools.register(Arc::new(ListMcpResourceTemplatesTool::new(service.clone()))),
                tools.register(Arc::new(ReadMcpResourceTool::new(service.clone()))),
            ];
            if has_on_demand {
                disposers.push(tools.register(Arc::new(McpLoadToolsTool::new(service.clone()))));
            }

            let oauth = Arc::new(McpOAuthState::default());
            ctx.provide_named("mcpOAuth", Arc::clone(&oauth));
            if let Some(gw) = ctx
                .get_named("typertGateway")
                .and_then(|v| v.downcast::<TypertGatewayService>().ok())
            {
                let oauth_c = Arc::clone(&oauth);
                let creds_c = credentials.clone();
                gw.register_http_endpoint(
                    Method::GET,
                    MCP_OAUTH_CALLBACK_PATH,
                    false,
                    move |ep_ctx| {
                        let oauth_c = Arc::clone(&oauth_c);
                        let creds_c = creds_c.clone();
                        Box::pin(async move {
                            if !ep_ctx.principal.is_owner() {
                                return oauth_error_response(
                                    StatusCode::FORBIDDEN,
                                    "owner access required",
                                );
                            }
                            let (state, code, err) = handle_oauth_callback_query(&ep_ctx.query);
                            if let Some(e) = err {
                                return oauth_error_response(StatusCode::BAD_REQUEST, &e);
                            }
                            let (Some(state), Some(code)) = (state, code) else {
                                return oauth_error_response(
                                    StatusCode::BAD_REQUEST,
                                    "missing state or code query parameters",
                                );
                            };
                            match oauth_c
                                .complete_callback(&state, &code, creds_c.as_ref())
                                .await
                            {
                                Ok(res) => axum::Json(serde_json::json!({
                                    "ok": true,
                                    "server": res.server_name,
                                    "credentialRef": res.credential_ref,
                                    "hasToken": res.has_token,
                                }))
                                .into_response(),
                                Err(e) => {
                                    oauth_error_response(StatusCode::BAD_REQUEST, &e.to_string())
                                }
                            }
                        })
                    },
                );
            }

            ctx.provide_named("mcpManager", service.clone());
            ctx.effect(move || {
                for d in disposers {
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

        let ctx = Context::root();
        let tools = ToolsService::new(ctx.clone());
        let mut servers = HashMap::new();
        servers.insert(
            "mock".to_string(),
            McpServerConfig {
                url: Some(format!("http://{addr}/mcp")),
                ..Default::default()
            },
        );
        let mgr = McpManagerService::new(
            McpManagerConfig { servers },
            tools.clone(),
            None,
            ctx.clone(),
            None,
        );
        mgr.connect_eager().await;

        assert!(
            tools.get("mcp__mock__ping").is_some(),
            "mcp__mock__ping should be registered"
        );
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

        let ctx = Context::root();
        let tools = ToolsService::new(ctx.clone());
        let mut servers = HashMap::new();
        servers.insert(
            "local".to_string(),
            McpServerConfig {
                command: Some(cmd),
                args,
                ..Default::default()
            },
        );
        let mgr = McpManagerService::new(
            McpManagerConfig { servers },
            tools.clone(),
            None,
            ctx.clone(),
            None,
        );
        mgr.connect_eager().await;

        assert!(
            tools.get("mcp__local__hello").is_some(),
            "stdio MCP tool mcp__local__hello should be registered"
        );
        mgr.disconnect_all().await;
    }

    #[tokio::test]
    async fn mcp_prompt_sections_track_generations_and_disconnect() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let generation = Arc::new(AtomicUsize::new(0));
        let response_generation = Arc::clone(&generation);
        let app = Router::new().route(
            "/mcp",
            post(move |Json(body): Json<Value>| async move {
                let id = body.get("id").cloned().unwrap_or(Value::Null);
                let method = body.get("method").and_then(|v| v.as_str()).unwrap_or("");
                let current = response_generation.load(Ordering::SeqCst);
                let result = match method {
                    "initialize" => json!({
                        "protocolVersion": "2024-11-05",
                        "capabilities": {},
                        "instructions": if current == 0 { "Instructions v1" } else { "Instructions v2" }
                    }),
                    "tools/list" => if current == 0 {
                        json!({ "tools": [{ "name": "ping", "description": "Echo ping" }] })
                    } else {
                        json!({ "tools": [{ "name": "pong", "description": "Echo pong" }] })
                    },
                    _ => json!({}),
                };
                Json(json!({ "jsonrpc": "2.0", "id": id, "result": result }))
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let ctx = Context::root();
        let tools = ToolsService::new(ctx.clone());
        let prompt = Arc::new(SystemPromptService::standalone());
        let mut servers = HashMap::new();
        servers.insert(
            "mock".to_string(),
            McpServerConfig {
                url: Some(format!("http://{addr}/mcp")),
                load_mode: Some("on-demand".into()),
                ..Default::default()
            },
        );
        let mgr = McpManagerService::new(
            McpManagerConfig { servers },
            tools.clone(),
            None,
            ctx.clone(),
            Some(prompt.clone()),
        );

        mgr.connect_eager().await;
        let first = prompt.assemble("m");
        assert!(first.contains("### MCP server: mock\n\nInstructions v1"));
        assert!(first.contains("### On-demand tools from MCP server mock"));
        assert!(first.contains("- ping: Echo ping"));
        assert!(tools.get("mcp__mock__ping").is_none());

        generation.store(1, Ordering::SeqCst);
        mgr.load_server_tools("mock").await.unwrap();
        let second = prompt.assemble("m");
        assert!(second.contains("Instructions v1"));
        assert!(second.contains("- pong: Echo pong"));
        assert!(!second.contains("- ping: Echo ping"));
        assert!(tools.get("mcp__mock__ping").is_none());
        assert!(tools.get("mcp__mock__pong").is_some());

        mgr.reconnect_server("mock").await.unwrap();
        let reconnected = prompt.assemble("m");
        assert!(reconnected.contains("Instructions v2"));
        assert!(reconnected.contains("- pong: Echo pong"));

        mgr.disconnect_all().await;
        let disconnected = prompt.assemble("m");
        assert!(!disconnected.contains("MCP server: mock"));
        assert!(!disconnected.contains("On-demand tools from MCP server mock"));
        assert!(tools.get("mcp__mock__pong").is_none());
    }

    #[test]
    fn mcp_prompt_text_matches_upstream() {
        assert_eq!(
            super::manager::attributed_instructions("docs", "Use the docs.\n"),
            "### MCP server: docs\n\nUse the docs."
        );
        assert_eq!(
            super::manager::superseded_instructions("docs"),
            "The earlier instructions supplied by MCP server \"docs\" no longer apply."
        );
        assert_eq!(
            super::manager::catalog_summary("  first\nline   with\tspace  "),
            "first line with space"
        );
        let long = super::manager::catalog_summary(&"x".repeat(200));
        assert_eq!(long.encode_utf16().count(), 160);
        assert!(long.ends_with("..."));
    }

    #[tokio::test]
    async fn mcp_resources_blob_rendering_and_oauth_pkce_callback() {
        let app = Router::new().route(
            "/mcp",
            post(|Json(body): Json<Value>| async move {
                let id = body.get("id").cloned().unwrap_or(Value::Null);
                let method = body.get("method").and_then(|v| v.as_str()).unwrap_or("");
                let result = match method {
                    "initialize" => json!({
                        "protocolVersion": "2024-11-05",
                        "capabilities": {},
                    }),
                    "tools/list" => json!({ "tools": [] }),
                    "resources/list" => json!({
                        "resources": [{
                            "uri": "file:///doc.txt",
                            "name": "Doc",
                            "mimeType": "text/plain"
                        }]
                    }),
                    "resources/templates/list" => json!({
                        "resourceTemplates": [{
                            "uriTemplate": "repo://{owner}/{repo}",
                            "name": "Repo",
                            "mimeType": "application/json"
                        }]
                    }),
                    "resources/read" => json!({
                        "contents": [
                            { "uri": "file:///doc.txt", "text": "hello resource" },
                            { "uri": "file:///img.png", "mimeType": "image/png", "blob": "AAAA" }
                        ]
                    }),
                    _ => json!({}),
                };
                Json(json!({ "jsonrpc": "2.0", "id": id, "result": result }))
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let ctx = Context::root();
        dsh_tools::ToolsPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        McpManagerPlugin
            .apply(
                &ctx,
                json!({ "servers": { "docs": { "url": format!("http://{addr}/mcp") } } }),
            )
            .await
            .unwrap();

        let tools = ctx.get::<ToolsService>().unwrap();
        let list_res = tools
            .execute_one(ToolExecution {
                call_id: dsh_util::ToolCallId::new("r1"),
                name: "list_mcp_resources".into(),
                raw_arguments: "{}".into(),
                arguments: json!({ "server": "docs" }),
                session_id: dsh_util::SessionId::new("s1"),
                scope: None,
                cancel: tokio_util::sync::CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(!list_res.is_error);
        assert!(format!("{:?}", list_res.content).contains("file:///doc.txt"));

        let tmpl_res = tools
            .execute_one(ToolExecution {
                call_id: dsh_util::ToolCallId::new("r2"),
                name: "list_mcp_resource_templates".into(),
                raw_arguments: "{}".into(),
                arguments: json!({}),
                session_id: dsh_util::SessionId::new("s1"),
                scope: None,
                cancel: tokio_util::sync::CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(!tmpl_res.is_error);
        assert!(format!("{:?}", tmpl_res.content).contains("repo://{owner}/{repo}"));

        let read_res = tools
            .execute_one(ToolExecution {
                call_id: dsh_util::ToolCallId::new("r3"),
                name: "read_mcp_resource".into(),
                raw_arguments: "{}".into(),
                arguments: json!({ "server": "docs", "uri": "file:///doc.txt" }),
                session_id: dsh_util::SessionId::new("s1"),
                scope: None,
                cancel: tokio_util::sync::CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(!read_res.is_error);
        let rendered_txt = format!("{:?}", read_res.content);
        assert!(rendered_txt.contains("hello resource"));
        assert!(rendered_txt.contains("binary blob omitted"));
        assert!(!rendered_txt.contains("\"blob\""));

        // PKCE S256 verification + state completion
        let oauth = McpOAuthState::default();
        let (auth_url, state, pkce) = oauth.begin_flow(
            "linear",
            "https://example.com/oauth/authorize",
            None,
            "cid-1",
            "http://127.0.0.1:3080/api/mcp/oauth/callback",
        );
        assert!(auth_url.contains("code_challenge_method=S256"));
        assert_eq!(pkce.challenge_method, "S256");
        let tmp = tempfile::tempdir().unwrap();
        let creds = CredentialsService::new(&ctx, Some(tmp.path().join(".creds.yaml")), None);
        let res = oauth
            .complete_callback(&state, "auth-code-99", Some(&creds))
            .await
            .unwrap();
        assert_eq!(res.server_name, "linear");
        assert_eq!(
            creds.resolve("MCP_OAUTH_LINEAR").unwrap().value,
            "auth-code-99"
        );
        // Replay blocked
        assert!(
            oauth
                .complete_callback(&state, "auth-code-99", Some(&creds))
                .await
                .is_err()
        );

        ctx.dispose();
    }
}
