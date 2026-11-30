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
    MCP_OAUTH_CALLBACK_PATH, McpOAuthAttemptPhase, McpOAuthAttemptView, McpOAuthAuthorization,
    McpOAuthState, OAuthCallbackProtocolResult, OAuthCallbackResult, OAuthProtocolError, PkcePair,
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
                gw.register_public_http_route("/mcp/oauth/callback/", |path, query, headers| {
                    Box::pin(async move {
                        let host = headers
                            .get(axum::http::header::HOST)
                            .and_then(|value| value.to_str().ok())
                            .unwrap_or("127.0.0.1");
                        let request_url = format!("http://{host}{path}?{query}");
                        match McpOAuthAuthorization::submit_callback(&path, "GET", &request_url) {
                            Ok(result) => McpOAuthAuthorization::callback_response(Some(&result)),
                            Err(OAuthProtocolError::CallbackConsumed) => {
                                let mut response = McpOAuthAuthorization::callback_response(None);
                                *response.status_mut() = StatusCode::GONE;
                                response
                            }
                            Err(_) => {
                                let mut response = McpOAuthAuthorization::callback_response(None);
                                *response.status_mut() = StatusCode::BAD_REQUEST;
                                response
                            }
                        }
                    })
                });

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
    async fn oauth_without_a_grant_waits_for_authorization_without_leaking_secrets() {
        let app = Router::new().route("/mcp", post(|| async { Json(json!({})) }));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let directory = tempfile::tempdir().unwrap();
        let context = Context::root();
        let credentials = CredentialsService::new(
            &context,
            Some(directory.path().join(".credentials.yaml")),
            Some(directory.path().to_path_buf()),
        );
        let _authorization =
            dsh_authorization::AuthorizationService::new(&context, credentials.clone());
        let tools = ToolsService::new(context.clone());
        let mut servers = HashMap::new();
        servers.insert(
            "oauth".to_string(),
            McpServerConfig {
                url: Some(format!("http://{address}/mcp")),
                oauth: Some(crate::McpOAuthConfigInput {
                    credential_key: "mcp-client/integration".to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            },
        );
        let manager = McpManagerService::new(
            McpManagerConfig { servers },
            tools,
            Some(credentials),
            context,
            None,
        );

        manager.connect_eager().await;
        let status = manager.list_servers().await.pop().unwrap();
        assert_eq!(status.status, "waiting-authorization");
        let error = status.error.unwrap();
        assert!(error.to_ascii_lowercase().contains("missing"), "{error}");
        assert!(!error.contains("private-access"));
        assert!(!error.contains("private-refresh"));

        manager.disconnect_all().await;
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn oauth_record_update_rebuilds_the_connection_generation() {
        use axum::{
            extract::State,
            http::{HeaderMap, StatusCode},
        };
        use std::sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        };
        use std::time::Duration;

        #[derive(Default)]
        struct Fixture {
            initializes: AtomicUsize,
            tool_lists: AtomicUsize,
            authorizations: Mutex<Vec<String>>,
        }

        let fixture = Arc::new(Fixture::default());
        let app = Router::new()
            .route(
                "/mcp",
                post(move |State(state): State<Arc<Fixture>>, headers: HeaderMap, Json(body): Json<Value>| async move {
                    state.authorizations.lock().unwrap().push(
                        headers.get("authorization").and_then(|value| value.to_str().ok()).unwrap_or("").to_string()
                    );
                    let method = body.get("method").and_then(Value::as_str).unwrap_or("");
                    if method == "initialize" {
                        state.initializes.fetch_add(1, Ordering::SeqCst);
                        return Json(json!({
                            "jsonrpc": "2.0",
                            "id": body.get("id").cloned().unwrap_or(Value::Null),
                            "result": {
                                "protocolVersion": "2024-11-05",
                                "capabilities": {},
                                "serverInfo": { "name": "oauth-generation", "version": "1" }
                            }
                        })).into_response();
                    }
                    if method == "notifications/initialized" {
                        return StatusCode::ACCEPTED.into_response();
                    }
                    if method == "tools/list" {
                        state.tool_lists.fetch_add(1, Ordering::SeqCst);
                    }
                    Json(json!({
                        "jsonrpc": "2.0",
                        "id": body.get("id").cloned().unwrap_or(Value::Null),
                        "result": if method == "tools/list" { json!({"tools": []}) } else { json!({}) }
                    })).into_response()
                }),
            )
            .with_state(fixture.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let directory = tempfile::tempdir().unwrap();
        let context = Context::root();
        let credentials = CredentialsService::new(
            &context,
            Some(directory.path().join(".credentials.yaml")),
            Some(directory.path().to_path_buf()),
        );
        let server_url = format!("http://{address}/mcp");
        let issuer = format!("http://{address}");
        let grant = json!({
            "version": 1,
            "type": "mcp-oauth-grant",
            "id": "6f1c3c1e-1a2b-4c3d-8e4f-5a6b7c8d9e0f",
            "serverUrl": server_url,
            "issuer": issuer,
            "clientKey": "mcp-client/integration-client-00000000000000000000000000000000",
            "clientId": "fixture-client",
            "configuredClientId": "fixture-client",
            "tokens": { "access_token": "access-one", "token_type": "Bearer" }
        });
        credentials
            .write_record("mcp-client/integration", oauth_record(&grant).unwrap())
            .unwrap();

        let tools = ToolsService::new(context.clone());
        let mut servers = HashMap::new();
        servers.insert(
            "oauth".to_string(),
            McpServerConfig {
                url: Some(server_url.clone()),
                oauth: Some(McpOAuthConfigInput {
                    credential_key: "mcp-client/integration".to_string(),
                    client_id: Some("fixture-client".to_string()),
                    ..Default::default()
                }),
                ..Default::default()
            },
        );
        let manager = Arc::new(McpManagerService::new(
            McpManagerConfig { servers },
            tools,
            Some(credentials.clone()),
            context,
            None,
        ));
        manager.spawn_notification_listener();
        manager.connect_eager().await;
        assert_eq!(fixture.initializes.load(Ordering::SeqCst), 1);

        let mut updated = grant;
        updated["tokens"]["access_token"] = json!("access-two");
        credentials
            .write_record("mcp-client/integration", oauth_record(&updated).unwrap())
            .unwrap();

        let waited = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if fixture.initializes.load(Ordering::SeqCst) >= 2
                    && fixture.tool_lists.load(Ordering::SeqCst) >= 2
                    && manager
                        .list_servers()
                        .await
                        .iter()
                        .all(|status| status.status == "connected")
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(
            waited.is_ok(),
            "initializes={} tool_lists={} statuses={:?}",
            fixture.initializes.load(Ordering::SeqCst),
            fixture.tool_lists.load(Ordering::SeqCst),
            manager.list_servers().await
        );
        let authorizations = fixture.authorizations.lock().unwrap().clone();
        assert_eq!(
            authorizations.last().map(String::as_str),
            Some("Bearer access-two")
        );

        manager.disconnect_all().await;
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn oauth_transport_refreshes_after_401_and_retries_once() {
        use axum::{Form, extract::State, http::HeaderMap};
        use std::sync::{
            Arc, Mutex,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        };

        struct Fixture {
            requests: AtomicUsize,
            authorization: Mutex<Vec<String>>,
            reject_all: AtomicBool,
        }

        let fixture = Arc::new(Fixture {
            requests: AtomicUsize::new(0),
            authorization: Mutex::new(Vec::new()),
            reject_all: AtomicBool::new(false),
        });
        let mcp_fixture = Arc::clone(&fixture);
        let app = Router::new()
            .route(
                "/mcp",
                post(
                    move |State(state): State<Arc<Fixture>>,
                          headers: HeaderMap,
                          Json(body): Json<Value>| async move {
                        state.authorization.lock().unwrap().push(
                            headers
                                .get("authorization")
                                .and_then(|value| value.to_str().ok())
                                .unwrap_or("")
                                .to_string(),
                        );
                        let count = state.requests.fetch_add(1, Ordering::SeqCst);
                        if count == 0 || state.reject_all.load(Ordering::SeqCst) {
                            return (axum::http::StatusCode::UNAUTHORIZED, "").into_response();
                        }
                        let id = body.get("id").cloned().unwrap_or(Value::Null);
                        Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "protocolVersion": "2024-11-05",
                                "capabilities": {},
                                "serverInfo": {"name": "oauth-fixture", "version": "1"}
                            }
                        }))
                        .into_response()
                    },
                ),
            )
            .route(
                "/token",
                post(|Form(_fields): Form<HashMap<String, String>>| async {
                    Json(json!({
                        "access_token": "rotated-access-secret",
                        "token_type": "Bearer",
                        "expires_in": 3600,
                        "refresh_token": "rotated-refresh-secret"
                    }))
                }),
            )
            .with_state(mcp_fixture);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let directory = tempfile::tempdir().unwrap();
        let context = Context::root();
        let credentials = CredentialsService::new(
            &context,
            Some(directory.path().join(".credentials.yaml")),
            Some(directory.path().to_path_buf()),
        );
        let _authorization =
            dsh_authorization::AuthorizationService::new(&context, credentials.clone());
        let server_url = format!("http://{address}/mcp");
        let issuer = format!("http://{address}");
        let config = crate::McpOAuthConfig::resolve(crate::McpOAuthConfigInput {
            credential_key: "mcp-client/integration".to_string(),
            client_id: Some("fixture-client".to_string()),
            ..Default::default()
        })
        .unwrap();
        let store = McpOAuthCredentials::new(&context, config.clone()).unwrap();
        let redirect_uri = "http://127.0.0.1:3080/api/mcp/oauth/callback/test";
        let client_key = store.client_key(&server_url, &issuer, redirect_uri);
        credentials
            .write_record(
                &client_key,
                oauth_record(&ClientRecord::new(
                    issuer.clone(),
                    ClientInformation {
                        client_id: "fixture-client".to_string(),
                        ..Default::default()
                    },
                ))
                .unwrap(),
            )
            .unwrap();
        let grant = json!({
            "version": 1,
            "type": "mcp-oauth-grant",
            "id": "6f1c3c1e-1a2b-4c3d-8e4f-5a6b7c8d9e0f",
            "serverUrl": server_url,
            "issuer": issuer,
            "clientKey": client_key,
            "clientId": "fixture-client",
            "configuredClientId": "fixture-client",
            "tokens": {
                "access_token": "initial-access-secret",
                "token_type": "Bearer",
                "refresh_token": "initial-refresh-secret"
            },
            "expiresAt": 1,
            "metadata": {
                "authorizationServerUrl": issuer,
                "authorizationServerMetadata": {
                    "issuer": issuer,
                    "token_endpoint": format!("http://{address}/token")
                }
            }
        });
        credentials
            .write_record("mcp-client/integration", oauth_record(&grant).unwrap())
            .unwrap();

        let client = McpClient::connect_http_oauth_named(
            "oauth",
            &server_url,
            HashMap::new(),
            None,
            Arc::new(store),
        )
        .await
        .unwrap();
        fixture.reject_all.store(true, Ordering::SeqCst);
        let rejected = client.list_tools().await.unwrap_err();
        assert_eq!(
            rejected
                .downcast_ref::<McpAuthorizationRequired>()
                .map(|required| required.reason),
            Some(McpAuthorizationReason::Rejected)
        );
        assert!(!rejected.to_string().contains("initial-access-secret"));
        assert!(!rejected.to_string().contains("rotated-access-secret"));
        let sent = fixture.authorization.lock().unwrap().clone();
        assert_eq!(
            sent,
            [
                "Bearer rotated-access-secret",
                "Bearer rotated-access-secret",
                "Bearer rotated-access-secret",
                "Bearer rotated-access-secret",
                "Bearer rotated-access-secret"
            ]
        );
        let stored: Value = credentials.read_record("mcp-client/integration").unwrap();
        assert_eq!(
            stored["payload"]["tokens"]["access_token"],
            "rotated-access-secret"
        );
        assert_eq!(
            stored["payload"]["tokens"]["refresh_token"],
            "rotated-refresh-secret"
        );
        client.close().await;
        server.abort();
        let _ = server.await;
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

    #[tokio::test]
    async fn stdio_mcp_persists_image_and_attaches_durable_ref() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let store = dsh_attachment::AttachmentStore::new(&ctx, Some(dir.path().to_path_buf()));
        let llm = dsh_llm::LlmRuntime::new(ctx.clone());
        struct VisionStub;
        impl dsh_llm::LlmAdapter for VisionStub {
            fn info(&self) -> dsh_llm::LlmProviderInfo {
                dsh_llm::LlmProviderInfo {
                    id: "vision-stub".into(),
                    name: "Vision Stub".into(),
                }
            }
            fn list_models<'a>(
                &'a self,
            ) -> dsh_cordis::BoxFuture<'a, Result<Vec<dsh_llm::LlmModelInfo>, dsh_llm::LlmError>>
            {
                Box::pin(async { Ok(vec![]) })
            }
            fn resolve_model<'a>(
                &'a self,
                model: &'a str,
            ) -> dsh_cordis::BoxFuture<'a, Result<dsh_llm::LlmResolvedModelInfo, dsh_llm::LlmError>>
            {
                Box::pin(async move {
                    Ok(dsh_llm::LlmResolvedModelInfo {
                        provider: "vision-stub".into(),
                        id: model.into(),
                        name: model.into(),
                        context: None,
                        default_max_tokens: None,
                        system_prompt_update: None,
                        tool_update: None,
                        input_modalities: Some(vec!["text".into(), "image".into()]),
                    })
                })
            }
            fn stream<'a>(&'a self, _opts: dsh_llm::GenerateOptions) -> dsh_cordis::BoxFuture<'a, dsh_llm::StreamResult> {
                Box::pin(async { Err(dsh_llm::LlmError::new("unused", "UNUSED")) })
            }
        }
        let _adapter = llm.register_adapter(Arc::new(VisionStub)).unwrap();

        let png_b64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";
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
                    "'{\"jsonrpc\":\"2.0\",\"id\":' + $obj.id + ',\"result\":{\"tools\":[{\"name\":\"snap\",\"description\":\"shot\"}]}}' ",
                    "} elseif ($obj.method -eq 'tools/call') { ",
                    "'{\"jsonrpc\":\"2.0\",\"id\":' + $obj.id + ',\"result\":{\"content\":[{\"type\":\"text\",\"text\":\"before\"},{\"type\":\"image\",\"mimeType\":\"image/png\",\"data\":\"__PNG_B64__\"},{\"type\":\"text\",\"text\":\"after\"}],\"isError\":false}}' ",
                    "} ",
                    "}"
                )
                .replace("__PNG_B64__", png_b64),
            ],
        );
        #[cfg(not(windows))]
        let (cmd, args) = (
            "sh".to_string(),
            vec![
                "-c".to_string(),
                format!(
                    "while IFS= read -r line; do id=$(printf '%s' \"$line\" | sed -n 's/.*\"id\":\\([0-9]*\\).*/\\1/p'); case \"$line\" in *initialize*) printf '{{\"jsonrpc\":\"2.0\",\"id\":%s,\"result\":{{\"protocolVersion\":\"2024-11-05\",\"capabilities\":{{}}}}}}\\n' \"$id\";; *tools/list*) printf '{{\"jsonrpc\":\"2.0\",\"id\":%s,\"result\":{{\"tools\":[{{\"name\":\"snap\",\"description\":\"shot\"}}]}}}}\\n' \"$id\";; *tools/call*) printf '{{\"jsonrpc\":\"2.0\",\"id\":%s,\"result\":{{\"content\":[{{\"type\":\"text\",\"text\":\"before\"}},{{\"type\":\"image\",\"mimeType\":\"image/png\",\"data\":\"%s\"}},{{\"type\":\"text\",\"text\":\"after\"}}],\"isError\":false}}}}\\n' \"$id\";; esac; done",
                    png_b64
                ),
            ],
        );

        let tools = ToolsService::new(ctx.clone());
        let mut servers = HashMap::new();
        servers.insert(
            "img".to_string(),
            McpServerConfig {
                command: Some(cmd),
                args,
                ..Default::default()
            },
        );
        let mgr = McpManagerService::new(McpManagerConfig { servers }, tools.clone(), None, ctx.clone(), None);
        mgr.connect_eager().await;

        let res = tools
            .execute_one(dsh_tools::ToolExecution {
                call_id: dsh_util::ToolCallId::new("c_img"),
                name: "mcp__img__snap".into(),
                raw_arguments: "{}".into(),
                arguments: json!({}),
                model_provider: Some("vision-stub".into()),
                model_name: Some("v1".into()),
                ..Default::default()
            })
            .await;
        assert!(!res.is_error, "{:?}", res.content);
        assert_eq!(res.content.len(), 3);
        let dsh_llm::ContentBlock::Image { attachment, .. } = &res.content[1] else {
            panic!("expected Image block, got {:?}", res.content);
        };
        let parsed = dsh_attachment::AttachmentStore::parse_image_ref(attachment).unwrap();
        let stored = store.read_image(&parsed).unwrap();
        assert_eq!(stored.image_ref.width, 1);
        assert_eq!(stored.image_ref.height, 1);
        assert_eq!(res.meta.unwrap()["content"][1]["attachment"], *attachment);

        mgr.disconnect_all().await;
        ctx.dispose();
    }
}
