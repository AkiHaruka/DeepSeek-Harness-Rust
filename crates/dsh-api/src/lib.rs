//! Typert RPC and Stream controllers (`session/*`, `workspace/*`,
//! `settings/*`, `job/*`, `workspaceFiles/*`) bridged to `dsh-gateway`.

pub mod credentials;
pub mod job;
pub mod mcp;
pub mod schedule;
pub mod session;
pub mod settings;
pub mod terminal;
pub mod upload;
pub mod workspace;
pub mod workspace_files;

use std::sync::Arc;

use dsh_cordis::Context;
use dsh_gateway::{RpcFailure, TypertGatewayService};
use serde_json::Value;

pub use credentials::CredentialsControllerPlugin;
pub use job::JobControllerPlugin;
pub use mcp::McpControllerPlugin;
pub use schedule::ScheduleControllerPlugin;
pub use session::SessionControllerPlugin;
pub use settings::SettingsControllerPlugin;
pub use terminal::TerminalControllerPlugin;
pub use upload::UploadControllerPlugin;
pub use workspace::WorkspaceControllerPlugin;
pub use workspace_files::WorkspaceFilesPlugin;

pub(crate) fn get_service<T: Send + Sync + 'static>(ctx: &Context, name: &str) -> Option<Arc<T>> {
    ctx.get_named(name).and_then(|any| any.downcast::<T>().ok())
}

pub(crate) fn require_gateway(ctx: &Context) -> anyhow::Result<Arc<TypertGatewayService>> {
    get_service::<TypertGatewayService>(ctx, "typertGateway")
        .ok_or_else(|| anyhow::anyhow!("typertGateway service not mounted (mount api-gateway first)"))
}

pub(crate) fn require_str(params: &Value, key: &str) -> Result<String, RpcFailure> {
    params
        .get(key)
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| RpcFailure::new("invalid_params", format!("missing non-empty field {key:?}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::response::IntoResponse;
    use axum::routing::post;
    use axum::{body::Body, http::header, Router};
    use dsh_agent::{AgentDefaultModelPlugin, AgentPlugin};
    use dsh_agent_loop::AgentLoopPlugin;
    use dsh_cordis::{BoxFuture, Plugin};
    use dsh_gateway::{ApiGatewayPlugin, WebServerHandle, WebServerPlugin};
    use dsh_llm::{
        runtime::ChunkStream, types::ContentBlockType, ContentBlock, FinishReason, GenerateOptions,
        LlmAdapter, LlmError, LlmModelInfo, LlmProviderInfo, LlmResolvedModelInfo, LlmRuntime,
        StreamChunk,
    };
    use dsh_sandbox::WorkingDirectoryPlugin;
    use dsh_session::{SessionPlugin, SessionStore};
    use dsh_session_persistence_jsonl::JsonlPersistencePlugin;
    use dsh_storage::{
        SessionProjectionCachePlugin, StorageJsonPlugin, StoragePlugin, WorkspacePlugin,
    };
    use dsh_subprocess::JobsLocalPlugin;
    use dsh_util::SessionId;
    use futures::{SinkExt, StreamExt};
    use serde_json::json;
    use std::time::Duration;
    use tokio_tungstenite::tungstenite::Message as WsMsg;

    struct MockHttpSseAdapter {
        base_url: String,
    }

    impl LlmAdapter for MockHttpSseAdapter {
        fn info(&self) -> LlmProviderInfo {
            LlmProviderInfo {
                id: "mock".to_string(),
                name: "Mock SSE".to_string(),
            }
        }

        fn list_models<'a>(&'a self) -> BoxFuture<'a, Result<Vec<LlmModelInfo>, LlmError>> {
            Box::pin(async move {
                Ok(vec![LlmModelInfo {
                    provider: "mock".to_string(),
                    id: "mock-model".to_string(),
                    name: "Mock Model".to_string(),
                    description: None,
                    input_modalities: None,
                }])
            })
        }

        fn resolve_model<'a>(
            &'a self,
            model: &'a str,
        ) -> BoxFuture<'a, Result<LlmResolvedModelInfo, LlmError>> {
            Box::pin(async move {
                Ok(LlmResolvedModelInfo {
                    provider: "mock".to_string(),
                    id: model.to_string(),
                    name: model.to_string(),
                    context: None,
                    default_max_tokens: None,
                    system_prompt_update: None,
                    tool_update: None,
                })
            })
        }

        fn stream<'a>(&'a self, _options: GenerateOptions) -> BoxFuture<'a, Result<ChunkStream, LlmError>> {
            let url = format!("{}/chat/completions", self.base_url);
            Box::pin(async move {
                let body = reqwest::Client::new()
                    .post(&url)
                    .json(&json!({ "stream": true }))
                    .send()
                    .await
                    .map_err(|e| LlmError::new(e.to_string(), "HTTP_ERROR"))?
                    .text()
                    .await
                    .map_err(|e| LlmError::new(e.to_string(), "HTTP_ERROR"))?;
                let mut text = String::new();
                for line in body.lines() {
                    if let Some(data) = line.strip_prefix("data: ")
                        && data != "[DONE]"
                        && let Ok(v) = serde_json::from_str::<Value>(data)
                        && let Some(delta) = v["choices"][0]["delta"]["content"].as_str()
                    {
                        text.push_str(delta);
                    }
                }
                let chunks: Vec<Result<StreamChunk, LlmError>> = vec![
                    Ok(StreamChunk::BlockStart {
                        index: 0,
                        block_type: ContentBlockType::Text,
                    }),
                    Ok(StreamChunk::TextDelta { index: 0, text: text.clone() }),
                    Ok(StreamChunk::BlockEnd {
                        index: 0,
                        block: ContentBlock::Text { text },
                    }),
                    Ok(StreamChunk::Finish {
                        reason: FinishReason::Stop,
                        replay_state: None,
                    }),
                ];
                Ok(Box::pin(futures::stream::iter(chunks)) as ChunkStream)
            })
        }
    }

    async fn spawn_mock_sse_server() -> String {
        let app = Router::new().route(
            "/v1/chat/completions",
            post(|| async {
                let sse = concat!(
                    "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"Hello from mock web!\"}}]}\n\n",
                    "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":4,\"total_tokens\":9}}\n\n",
                    "data: [DONE]\n\n"
                );
                (
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    Body::from(sse),
                )
                    .into_response()
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}/v1")
    }

    async fn rpc_call(
        client: &reqwest::Client,
        base_http: &str,
        bearer: &str,
        id: &str,
        method: &str,
        payload: Value,
    ) -> Value {
        client
            .post(format!("{base_http}/api/{method}"))
            .bearer_auth(bearer)
            .json(&json!({
                "type": "client-request",
                "rpcId": id,
                "method": method,
                "payload": payload,
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    async fn mount_web_stack(
        storage_root: &std::path::Path,
        sessions_root: &std::path::Path,
        ws_dir: &std::path::Path,
        mock_base_url: String,
    ) -> Context {
        let ctx = Context::root();
        StoragePlugin.apply(&ctx, json!({})).await.unwrap();
        StorageJsonPlugin
            .apply(&ctx, json!({ "root": storage_root }))
            .await
            .unwrap();
        WorkspacePlugin.apply(&ctx, json!({})).await.unwrap();
        SessionProjectionCachePlugin.apply(&ctx, json!({})).await.unwrap();
        WorkingDirectoryPlugin
            .apply(&ctx, json!({ "fallbackRoot": ws_dir }))
            .await
            .unwrap();
        JobsLocalPlugin.apply(&ctx, json!({})).await.unwrap();
        let llm = LlmRuntime::new(ctx.clone());
        let _disposer = llm
            .register_adapter(Arc::new(MockHttpSseAdapter {
                base_url: mock_base_url,
            }))
            .unwrap();
        SessionPlugin.apply(&ctx, json!({})).await.unwrap();
        JsonlPersistencePlugin
            .apply(
                &ctx,
                json!({
                    "root": sessions_root,
                    "compression": "zstd"
                }),
            )
            .await
            .unwrap();
        AgentPlugin.apply(&ctx, json!({})).await.unwrap();
        AgentDefaultModelPlugin
            .apply(&ctx, json!({ "provider": "mock", "model": "mock-model" }))
            .await
            .unwrap();
        AgentLoopPlugin.apply(&ctx, json!({})).await.unwrap();
        ApiGatewayPlugin.apply(&ctx, json!({})).await.unwrap();
        WebServerPlugin
            .apply(&ctx, json!({ "host": "127.0.0.1", "port": 0 }))
            .await
            .unwrap();
        SessionControllerPlugin.apply(&ctx, json!({})).await.unwrap();
        WorkspaceControllerPlugin.apply(&ctx, json!({})).await.unwrap();
        SettingsControllerPlugin.apply(&ctx, json!({})).await.unwrap();
        JobControllerPlugin.apply(&ctx, json!({})).await.unwrap();
        WorkspaceFilesPlugin.apply(&ctx, json!({})).await.unwrap();
        ctx
    }

    #[tokio::test]
    async fn gateway_and_api_controllers_end_to_end() {
        let dir = tempfile::tempdir().unwrap();
        let ws_dir = dir.path().join("workspace");
        let outside_dir = dir.path().join("outside");
        let storage_root = dir.path().join("storage");
        let sessions_root = dir.path().join("sessions");
        std::fs::create_dir_all(&ws_dir).unwrap();
        std::fs::create_dir_all(&outside_dir).unwrap();
        std::fs::write(ws_dir.join("README.md"), "# Hello DSH").unwrap();
        std::fs::write(ws_dir.join("bin.dat"), b"\x00\x01\x02").unwrap();
        std::fs::write(outside_dir.join("secret.txt"), "top-secret").unwrap();

        let mock_base_url = spawn_mock_sse_server().await;
        let ctx = mount_web_stack(&storage_root, &sessions_root, &ws_dir, mock_base_url.clone()).await;

        let handle = get_service::<WebServerHandle>(&ctx, "webServer").unwrap();
        let addr = handle.bound_addr();
        let base_http = handle.base_url();
        let launch_token = handle.launch_token().to_string();

        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();

        let auth_res = client
            .get(format!("{base_http}/?token={launch_token}"))
            .send()
            .await
            .unwrap();
        let cookie = auth_res
            .headers()
            .get(reqwest::header::SET_COOKIE)
            .unwrap()
            .to_str()
            .unwrap()
            .split(';')
            .next()
            .unwrap()
            .to_string();

        let conn_res = client
            .post(format!("{base_http}/connect"))
            .header(reqwest::header::COOKIE, &cookie)
            .send()
            .await
            .unwrap();
        assert_eq!(conn_res.status(), 200);
        let conn_json: Value = conn_res.json().await.unwrap();
        let bearer = conn_json["token"].as_str().unwrap().to_string();

        // 1. Workspace CRUD & pin/archive
        let ws_res = rpc_call(
            &client,
            &base_http,
            &bearer,
            "ws-1",
            "workspace/create",
            json!({ "path": ws_dir.to_string_lossy(), "title": "My Workspace" }),
        )
        .await;
        assert_eq!(ws_res["result"]["ok"], true);
        let ws_id = ws_res["result"]["value"]["workspace"]["id"]
            .as_str()
            .unwrap()
            .to_string();

        let ws_ren = rpc_call(
            &client,
            &base_http,
            &bearer,
            "ws-2",
            "workspace/rename",
            json!({ "workspaceId": ws_id, "title": "Renamed WS" }),
        )
        .await;
        assert_eq!(ws_ren["result"]["value"]["workspace"]["title"], "Renamed WS");

        // 2. Session create + WS follow + prompt streaming
        let sess_res = rpc_call(
            &client,
            &base_http,
            &bearer,
            "sc-1",
            "session/create",
            json!({ "title": "E2E Chat", "workspaceId": ws_id }),
        )
        .await;
        assert_eq!(sess_res["result"]["ok"], true);
        let sid = sess_res["result"]["value"]["sessionId"]
            .as_str()
            .unwrap()
            .to_string();

        let ws_url = format!("ws://{addr}/api/remote.mux");
        let req = tokio_tungstenite::tungstenite::http::Request::builder()
            .uri(&ws_url)
            .header("Host", addr.to_string())
            .header("Origin", format!("http://{addr}"))
            .header("Cookie", &cookie)
            .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
            .header("Sec-WebSocket-Version", "13")
            .header("Connection", "Upgrade")
            .header("Upgrade", "websocket")
            .body(())
            .unwrap();
        let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
        ws.send(WsMsg::Text(
            json!({
                "type": "open",
                "streamId": "follow-1",
                "endpoint": "session/follow",
                "payload": { "sessionId": sid }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();

        let prompt_res = rpc_call(
            &client,
            &base_http,
            &bearer,
            "pr-1",
            "session/prompt",
            json!({ "sessionId": sid, "content": [{ "type": "text", "text": "Say hi" }] }),
        )
        .await;
        assert_eq!(prompt_res["result"]["ok"], true);

        let mut saw_assistant_chunk = false;
        let mut saw_assistant_event = false;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while tokio::time::Instant::now() < deadline {
            if let Ok(Some(Ok(WsMsg::Text(txt)))) =
                tokio::time::timeout(Duration::from_millis(500), ws.next()).await
            {
                let v: Value = serde_json::from_str(&txt).unwrap();
                if v.get("type").and_then(|x| x.as_str()) == Some("item") {
                    let data = &v["value"];
                    if data.get("kind").and_then(|x| x.as_str()) == Some("assistant-stream") {
                        saw_assistant_chunk = true;
                    }
                    if data.get("kind").and_then(|x| x.as_str()) == Some("event")
                        && data["event"]["type"].as_str() == Some("assistant/message")
                    {
                        saw_assistant_event = true;
                        break;
                    }
                }
            }
        }
        assert!(saw_assistant_chunk);
        assert!(saw_assistant_event);

        // Flush JSONL before simulating restart
        get_service::<SessionStore>(&ctx, "sessions")
            .unwrap()
            .flush(&SessionId::new(sid.clone()))
            .await
            .unwrap();

        // 3. Settings concurrent expectedRevision race check (1 succeeds, 1 conflicts)
        let (r1, r2) = tokio::join!(
            rpc_call(
                &client,
                &base_http,
                &bearer,
                "set-1",
                "settings/update",
                json!({ "expectedRevision": 0, "values": { "theme": "dark", "apiKey": "secret123" } })
            ),
            rpc_call(
                &client,
                &base_http,
                &bearer,
                "set-2",
                "settings/update",
                json!({ "expectedRevision": 0, "values": { "theme": "light" } })
            ),
        );
        let ok_count = [r1["result"]["ok"].as_bool(), r2["result"]["ok"].as_bool()]
            .into_iter()
            .filter(|x| *x == Some(true))
            .count();
        assert_eq!(ok_count, 1, "exactly one concurrent expectedRevision=0 update must win");

        let settings_desc = rpc_call(
            &client,
            &base_http,
            &bearer,
            "sd-1",
            "settings/describe",
            json!({}),
        )
        .await;
        assert_eq!(settings_desc["result"]["value"]["revision"].as_u64(), Some(1));
        if settings_desc["result"]["value"]["values"].get("apiKey").is_some() {
            assert_eq!(settings_desc["result"]["value"]["values"]["apiKey"]["set"], true);
        }

        // 4. workspaceFiles/* checks (list, stat, NUL rejection, traversal)
        let files_res = rpc_call(
            &client,
            &base_http,
            &bearer,
            "wf-1",
            "workspaceFiles/list",
            json!({ "workspaceId": ws_id }),
        )
        .await;
        assert_eq!(files_res["result"]["ok"], true);
        let names: Vec<_> = files_res["result"]["value"]["entries"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|e| e["name"].as_str())
            .collect();
        assert!(names.contains(&"README.md"));

        let bin_res = rpc_call(
            &client,
            &base_http,
            &bearer,
            "wf-2",
            "workspaceFiles/read",
            json!({ "workspaceId": ws_id, "path": "bin.dat" }),
        )
        .await;
        assert_eq!(bin_res["result"]["ok"], false);
        assert_eq!(bin_res["result"]["error"]["code"], "workspace-file/not-text");

        let trav_res = rpc_call(
            &client,
            &base_http,
            &bearer,
            "wf-3",
            "workspaceFiles/read",
            json!({ "workspaceId": ws_id, "path": "../outside/secret.txt" }),
        )
        .await;
        assert_eq!(trav_res["result"]["ok"], false);
        assert_eq!(trav_res["result"]["error"]["code"], "forbidden");

        let job_list = rpc_call(&client, &base_http, &bearer, "jb-1", "job/list", json!({})).await;
        assert_eq!(job_list["result"]["ok"], true);

        // Shut down first instance cleanly
        drop(ws);
        ctx.dispose();
        handle.shutdown().await;

        // 5. Simulate process restart: new Context, cold session listing & event recovery!
        let ctx2 = mount_web_stack(&storage_root, &sessions_root, &ws_dir, mock_base_url).await;
        let handle2 = get_service::<WebServerHandle>(&ctx2, "webServer").unwrap();
        let base2 = handle2.base_url();
        let conn2: Value = client
            .post(format!("{base2}/connect"))
            .json(&json!({ "token": handle2.launch_token() }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let bearer2 = conn2["token"].as_str().unwrap().to_string();

        let list2 = rpc_call(&client, &base2, &bearer2, "ls-2", "session/list", json!({})).await;
        let items = list2["result"]["value"]["items"].as_array().unwrap();
        assert!(items.iter().any(|s| s["sessionId"] == sid));

        let evs2 = rpc_call(
            &client,
            &base2,
            &bearer2,
            "ev-2",
            "session/events",
            json!({ "sessionId": sid }),
        )
        .await;
        assert_eq!(evs2["result"]["ok"], true, "evs2={evs2}");
        assert!(evs2["result"]["value"]["events"].as_array().unwrap().len() >= 2);

        ctx2.dispose();
        handle2.shutdown().await;
    }
}
