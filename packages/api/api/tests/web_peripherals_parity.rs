use std::sync::Arc;
use std::time::Duration;

use dsh_account::{DeepSeekAccountConfig, DeepSeekAccountPlugin};
use dsh_agent::{AgentDefaultModelPlugin, AgentPlugin};
use dsh_agent_loop::AgentLoopPlugin;
use dsh_api::{
    ApiRemotesPlugin, CredentialsControllerPlugin, McpControllerPlugin, ScheduleControllerPlugin,
    SessionControllerPlugin, SettingsControllerPlugin, TerminalControllerPlugin,
    UploadControllerPlugin, WebPeripheralsPlugin, WorkspaceControllerPlugin, WorkspaceFilesPlugin,
};
use dsh_attachment::{AttachmentLocalPlugin, FileUploadPlugin};
use dsh_boot::ConfigEditorPlugin;
use dsh_commands::{CommandDefinition, CommandResult, CommandsPlugin, CommandsService};
use dsh_connectors::CliAccountsPlugin;
use dsh_context::FileReferenceLocalPlugin;
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_credentials::CredentialsLocalPlugin;
use dsh_gateway::{ApiGatewayPlugin, WebServerHandle, WebServerPlugin};
use dsh_goal::GoalPlugin;
use dsh_host::{DirectoryPickerPlugin, OpenInAppPlugin, PluginInventoryPlugin};
use dsh_interaction::UserQuestionsPlugin;
use dsh_llm::{
    FinishReason, GenerateOptions, LlmAdapter, LlmError, LlmModelInfo, LlmProviderInfo,
    LlmResolvedModelInfo, LlmRuntime, StreamChunk, runtime::ChunkStream,
};
use dsh_mcp::McpManagerPlugin;
use dsh_plugin_runtime::PluginRuntimePlugin;
use dsh_preset::AgentPresetRegistryPlugin;
use dsh_sandbox::{PermissionPresetsPlugin, SandboxPolicyPlugin, WorkingDirectoryPlugin};
use dsh_schedule::SchedulePlugin;
use dsh_scope::ScopePlugin;
use dsh_session::{SessionEventData, SessionPlugin, SessionStore, TurnEndReason};
use dsh_session_persistence_jsonl::JsonlPersistencePlugin;
use dsh_session_projection::SessionProjectionPlugin;
use dsh_settings::SettingsFormsPlugin;
use dsh_skill::SkillFilesystemPlugin;
use dsh_storage::{
    SessionProjectionCachePlugin, StorageJsonPlugin, StoragePlugin, WorkspacePlugin,
};
use dsh_telemetry::CommandFeedbackPlugin;
use dsh_terminal::TerminalPlugin;
use dsh_tools::ToolsPlugin;
use dsh_util::SessionId;
use dsh_web::{WebFetchHttpPlugin, WebPlugin, WebSearchDeepSeekPlugin};
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::{Message as WsMsg, client::IntoClientRequest};

struct StubAdapter;

impl LlmAdapter for StubAdapter {
    fn info(&self) -> LlmProviderInfo {
        LlmProviderInfo {
            id: "stub".into(),
            name: "Stub LLM".into(),
        }
    }

    fn list_models<'a>(&'a self) -> BoxFuture<'a, Result<Vec<LlmModelInfo>, LlmError>> {
        Box::pin(async move {
            Ok(vec![LlmModelInfo {
                provider: "stub".into(),
                id: "stub-flash".into(),
                name: "Stub Flash".into(),
                description: None,
                input_modalities: Some(vec!["text".into()]),
            }])
        })
    }

    fn resolve_model<'a>(
        &'a self,
        model: &'a str,
    ) -> BoxFuture<'a, Result<LlmResolvedModelInfo, LlmError>> {
        Box::pin(async move {
            Ok(LlmResolvedModelInfo {
                provider: "stub".into(),
                id: model.into(),
                name: model.into(),
                context: None,
                default_max_tokens: None,
                system_prompt_update: None,
                tool_update: None,
                input_modalities: None,
            })
        })
    }

    fn stream<'a>(
        &'a self,
        _options: GenerateOptions,
    ) -> BoxFuture<'a, Result<ChunkStream, LlmError>> {
        Box::pin(async move {
            let chunks = vec![
                Ok(StreamChunk::TextDelta {
                    index: 0,
                    text: "ok".into(),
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

async fn rpc(
    http: &reqwest::Client,
    base: &str,
    bearer: &str,
    rpc_id: &str,
    method: &str,
    payload: Value,
) -> Value {
    http.post(format!("{base}/api/{method}"))
        .bearer_auth(bearer)
        .json(&json!({
            "type": "client-request",
            "rpcId": rpc_id,
            "method": method,
            "payload": payload,
        }))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap()
}

async fn ws_next_json(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
) -> Value {
    let deadline = tokio::time::sleep(Duration::from_secs(3));
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            _ = &mut deadline => panic!("timed out waiting for mux WS frame"),
            msg = ws.next() => {
                match msg.unwrap().unwrap() {
                    WsMsg::Text(t) => return serde_json::from_str(&t).unwrap(),
                    WsMsg::Ping(_) | WsMsg::Pong(_) => continue,
                    other => panic!("unexpected ws message: {other:?}"),
                }
            }
        }
    }
}

#[tokio::test]
async fn web_peripheral_rpcs_and_streams_full_parity() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let ws_dir = root.join("workspace");
    let storage_dir = root.join("storage");
    let sessions_dir = root.join("sessions");
    let creds_file = root.join("credentials.json");
    let skills_dir = ws_dir.join("skills");
    std::fs::create_dir_all(&skills_dir).unwrap();
    std::fs::write(ws_dir.join("hello.rs"), "fn main() {}\n").unwrap();
    std::fs::create_dir_all(ws_dir.join("sub")).unwrap();
    std::fs::write(ws_dir.join("sub/helper.ts"), "export const x = 1;\n").unwrap();
    std::fs::write(ws_dir.join(".hidden.txt"), "hidden\n").unwrap();
    std::fs::create_dir_all(skills_dir.join("demo-skill")).unwrap();
    std::fs::write(
        skills_dir.join("demo-skill").join("SKILL.md"),
        "---\nname: demo-skill\ndescription: Demo skill\n---\nUse demo.\n",
    )
    .unwrap();

    let ctx = Context::root();
    let llm = LlmRuntime::new(ctx.clone());
    llm.register_adapter(Arc::new(StubAdapter)).unwrap();

    ScopePlugin.apply(&ctx, json!({})).await.unwrap();
    SessionPlugin.apply(&ctx, json!({})).await.unwrap();
    SessionProjectionPlugin
        .apply(&ctx, json!({}))
        .await
        .unwrap();
    CommandsPlugin.apply(&ctx, json!({})).await.unwrap();
    ToolsPlugin.apply(&ctx, json!({})).await.unwrap();
    AgentPlugin.apply(&ctx, json!({})).await.unwrap();
    AgentDefaultModelPlugin
        .apply(&ctx, json!({ "provider": "stub", "model": "stub-flash" }))
        .await
        .unwrap();
    JsonlPersistencePlugin
        .apply(&ctx, json!({ "root": sessions_dir.to_string_lossy() }))
        .await
        .unwrap();
    StoragePlugin.apply(&ctx, json!({})).await.unwrap();
    StorageJsonPlugin
        .apply(&ctx, json!({ "root": storage_dir.to_string_lossy() }))
        .await
        .unwrap();
    WorkspacePlugin.apply(&ctx, json!({})).await.unwrap();
    SessionProjectionCachePlugin
        .apply(&ctx, json!({}))
        .await
        .unwrap();
    WorkingDirectoryPlugin
        .apply(&ctx, json!({ "fallbackRoot": ws_dir.to_string_lossy() }))
        .await
        .unwrap();
    SandboxPolicyPlugin.apply(&ctx, json!({})).await.unwrap();
    PermissionPresetsPlugin
        .apply(&ctx, json!({}))
        .await
        .unwrap();
    AgentPresetRegistryPlugin
        .apply(&ctx, json!({}))
        .await
        .unwrap();
    GoalPlugin.apply(&ctx, json!({})).await.unwrap();
    UserQuestionsPlugin.apply(&ctx, json!({})).await.unwrap();
    CredentialsLocalPlugin
        .apply(
            &ctx,
            json!({
                "path": creds_file.to_string_lossy(),
                "dshHome": root.to_string_lossy(),
            }),
        )
        .await
        .unwrap();
    AttachmentLocalPlugin
        .apply(
            &ctx,
            json!({ "root": root.join("attachments").to_string_lossy() }),
        )
        .await
        .unwrap();
    FileUploadPlugin.apply(&ctx, json!({})).await.unwrap();
    SkillFilesystemPlugin
        .apply(&ctx, json!({ "extraDirs": [skills_dir.to_string_lossy()] }))
        .await
        .unwrap();
    WebPlugin.apply(&ctx, json!({})).await.unwrap();
    WebFetchHttpPlugin.apply(&ctx, json!({})).await.unwrap();
    WebSearchDeepSeekPlugin
        .apply(&ctx, json!({ "apiKey": "test-web-key" }))
        .await
        .unwrap();
    SchedulePlugin
        .apply(
            &ctx,
            json!({ "storagePath": root.join("schedules.json").to_string_lossy() }),
        )
        .await
        .unwrap();
    TerminalPlugin.apply(&ctx, json!({})).await.unwrap();
    McpManagerPlugin
        .apply(&ctx, json!({ "servers": {} }))
        .await
        .unwrap();
    CliAccountsPlugin.apply(&ctx, json!({})).await.unwrap();
    ConfigEditorPlugin
        .apply(
            &ctx,
            json!({ "patchPath": root.join("user.cordis.patch.yml").to_string_lossy() }),
        )
        .await
        .unwrap();
    // Record two schema-bearing entries so Settings forms have real namespaces.
    let editor = ctx.get::<dsh_boot::ConfigEditorService>().unwrap();
    editor.record_entry(
        "llm-deepseek".into(),
        Some("@deepseek-ai/dsh-llm-deepseek".into()),
        json!({ "model": "deepseek-flash" }),
        Some(json!({
            "type": "object",
            "dict": { "model": { "type": "string" } }
        })),
        &["model"],
    );
    editor.record_entry(
        "agent-preset-registry".into(),
        Some("@deepseek-ai/dsh-agent-preset-registry".into()),
        json!({ "default": "standard" }),
        Some(json!({
            "type": "object",
            "dict": { "selectedDefault": { "type": "string" } }
        })),
        &["selectedDefault"],
    );
    struct FixtureLiveApply;
    impl dsh_boot::ConfigLiveApply for FixtureLiveApply {
        fn apply(&self, _config: &serde_json::Value) -> anyhow::Result<()> {
            Ok(())
        }
    }
    let _deepseek_live = editor.register_live_apply("llm-deepseek", Arc::new(FixtureLiveApply));
    let _preset_live =
        editor.register_live_apply("agent-preset-registry", Arc::new(FixtureLiveApply));
    SettingsFormsPlugin.apply(&ctx, json!({})).await.unwrap();
    AgentLoopPlugin.apply(&ctx, json!({})).await.unwrap();

    ApiGatewayPlugin.apply(&ctx, json!({})).await.unwrap();
    WebServerPlugin
        .apply(&ctx, json!({ "host": "127.0.0.1", "port": 0 }))
        .await
        .unwrap();
    ApiRemotesPlugin.apply(&ctx, json!({})).await.unwrap();
    WebPeripheralsPlugin.apply(&ctx, json!({})).await.unwrap();
    SessionControllerPlugin
        .apply(&ctx, json!({}))
        .await
        .unwrap();
    WorkspaceControllerPlugin
        .apply(&ctx, json!({}))
        .await
        .unwrap();
    SettingsControllerPlugin
        .apply(&ctx, json!({}))
        .await
        .unwrap();
    CredentialsControllerPlugin
        .apply(&ctx, json!({}))
        .await
        .unwrap();
    WorkspaceFilesPlugin.apply(&ctx, json!({})).await.unwrap();
    TerminalControllerPlugin
        .apply(&ctx, json!({}))
        .await
        .unwrap();
    McpControllerPlugin.apply(&ctx, json!({})).await.unwrap();
    ScheduleControllerPlugin
        .apply(&ctx, json!({}))
        .await
        .unwrap();
    UploadControllerPlugin.apply(&ctx, json!({})).await.unwrap();
    DirectoryPickerPlugin.apply(&ctx, json!({})).await.unwrap();
    OpenInAppPlugin.apply(&ctx, json!({})).await.unwrap();
    PluginInventoryPlugin.apply(&ctx, json!({})).await.unwrap();
    PluginRuntimePlugin.apply(&ctx, json!({})).await.unwrap();
    FileReferenceLocalPlugin
        .apply(&ctx, json!({}))
        .await
        .unwrap();
    CommandFeedbackPlugin.apply(&ctx, json!({})).await.unwrap();
    let _ = DeepSeekAccountConfig::default();
    DeepSeekAccountPlugin
        .apply(
            &ctx,
            json!({
                "platformOrigin": "http://127.0.0.1:9999",
                "harnessOrigin": "http://127.0.0.1:9999",
                "inferenceOrigin": "http://127.0.0.1:9999",
                "allowLoopbackHttp": true,
            }),
        )
        .await
        .unwrap();

    // Register a custom test slash command
    let cmds = ctx.get::<CommandsService>().unwrap();
    let _cmd_d = cmds
        .register(
            &ctx,
            CommandDefinition {
                definition_id: Some("cmd:ping".into()),
                name: "ping".into(),
                description: "Ping command".into(),
                input_hint: None,
                record_input: false,
                handler: Arc::new(|_| Box::pin(async { CommandResult::ok("pong") })),
            },
        )
        .unwrap();

    let handle = ctx.get::<WebServerHandle>().unwrap();
    let base = handle.base_url();
    let http = reqwest::Client::new();
    let auth: Value = http
        .post(format!("{base}/connect"))
        .json(&json!({ "token": handle.launch_token() }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let bearer = auth["token"].as_str().unwrap().to_string();

    // Connect WS mux & subscribe to $events + all peripheral streams
    let ws_url = format!("ws://{}/api/remote.mux", handle.bound_addr());
    let mut ws_req = ws_url.into_client_request().unwrap();
    ws_req
        .headers_mut()
        .insert("Authorization", format!("Bearer {bearer}").parse().unwrap());
    let (mut ws, _) = tokio_tungstenite::connect_async(ws_req).await.unwrap();

    ws.send(WsMsg::Text(
        json!({ "type": "open", "streamId": "ev", "endpoint": "$events", "payload": {} })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let ready = ws_next_json(&mut ws).await;
    assert_eq!(ready["type"], "item");
    assert_eq!(ready["value"]["type"], "ready");

    // 1. Settings multi-namespace, mutate & openSettingsDocument
    let sd = rpc(&http, &base, &bearer, "s1", "settings/describe", json!({})).await;
    assert_eq!(sd["result"]["ok"], true);
    assert_eq!(sd["result"]["value"]["writable"], true);
    assert_eq!(sd["result"]["value"]["hasDocument"], true);
    assert!(
        sd["result"]["value"]["namespaces"]
            .as_array()
            .unwrap()
            .len()
            >= 2
    );

    let sm = rpc(
        &http,
        &base,
        &bearer,
        "s2",
        "settings/mutate",
        json!({
            "args": [
                "llm-deepseek",
                [{ "op": "set", "path": ["model"], "value": "deepseek-reasoner" }],
                1
            ]
        }),
    )
    .await;
    assert_eq!(sm["result"]["ok"], true, "settings/mutate failed: {sm}");
    assert_eq!(sm["result"]["value"]["value"]["model"], "deepseek-reasoner");

    let sm_conflict = rpc(
        &http,
        &base,
        &bearer,
        "s3",
        "settings/mutate",
        json!({
            "args": [
                "llm-deepseek",
                [{ "op": "set", "path": ["model"], "value": "other" }],
                0
            ]
        }),
    )
    .await;
    assert_eq!(sm_conflict["result"]["ok"], false);
    assert_eq!(sm_conflict["result"]["error"]["code"], "settings/conflict");

    let open_doc = rpc(
        &http,
        &base,
        &bearer,
        "s4",
        "settings/openSettingsDocument",
        json!({}),
    )
    .await;
    assert_eq!(open_doc["result"]["value"]["opened"], true);

    // 2. Credentials batched describe + set/unset
    let cs = rpc(
        &http,
        &base,
        &bearer,
        "c1",
        "credentials/set",
        json!({ "args": ["TEST_WEB_KEY", "secret-val"] }),
    )
    .await;
    assert_eq!(cs["result"]["ok"], true);
    let cd = rpc(
        &http,
        &base,
        &bearer,
        "c2",
        "credentials/describe",
        json!({ "args": [["TEST_WEB_KEY", "UNSET_KEY"]] }),
    )
    .await;
    assert_eq!(cd["result"]["ok"], true);
    assert_eq!(cd["result"]["value"]["TEST_WEB_KEY"]["configured"], true);
    assert_eq!(cd["result"]["value"]["UNSET_KEY"]["configured"], false);

    // 3. Account state, balance/profile when signed out, & account/watch stream
    let ac = rpc(&http, &base, &bearer, "a1", "account/getState", json!({})).await;
    assert_eq!(ac["result"]["value"]["status"], "signed-out");
    let ap = rpc(&http, &base, &bearer, "a2", "account/getProfile", json!({})).await;
    assert_eq!(ap["result"]["ok"], true);
    assert_eq!(ap["result"]["value"], Value::Null);
    let ah = rpc(
        &http,
        &base,
        &bearer,
        "a3",
        "account/hasRunningAccountTasks",
        json!({}),
    )
    .await;
    assert_eq!(ah["result"]["value"], false);

    ws.send(WsMsg::Text(
        json!({ "type": "open", "streamId": "aw", "endpoint": "account/watch", "payload": {} })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let aw_msg = loop {
        let f = ws_next_json(&mut ws).await;
        if f["streamId"] == "aw" {
            break f;
        }
    };
    assert_eq!(aw_msg["value"]["type"], "snapshot");
    assert_eq!(aw_msg["value"]["state"]["status"], "signed-out");

    // 4. Web & LLM & Presets & Workspace & Session peripheral controls
    let wp = rpc(&http, &base, &bearer, "w1", "web/listProviders", json!({})).await;
    assert_eq!(wp["result"]["value"]["search"].as_array().unwrap().len(), 1);
    assert_eq!(wp["result"]["value"]["fetch"].as_array().unwrap().len(), 1);

    let lp = rpc(&http, &base, &bearer, "l1", "llm/listProviders", json!({})).await;
    assert_eq!(lp["result"]["value"].as_array().unwrap()[0]["id"], "stub");
    let lcp = rpc(
        &http,
        &base,
        &bearer,
        "l2",
        "llm/listConfigurableProviders",
        json!({}),
    )
    .await;
    assert_eq!(lcp["result"]["ok"], true);
    let ldm = rpc(
        &http,
        &base,
        &bearer,
        "l3",
        "llm/discoverModels",
        json!({ "args": ["llm", { "provider": "stub" }] }),
    )
    .await;
    assert_eq!(ldm["result"]["value"][0]["id"], "stub-flash");

    let ws_init = rpc(
        &http,
        &base,
        &bearer,
        "ws0",
        "workspace/initializeDefault",
        json!({}),
    )
    .await;
    assert_eq!(ws_init["result"]["ok"], true);
    let ws_cr = rpc(
        &http,
        &base,
        &bearer,
        "ws0b",
        "workspace/create",
        json!({ "path": ws_dir.to_string_lossy(), "title": "Test WS" }),
    )
    .await;
    let ws_id = ws_cr["result"]["value"]["workspace"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    let c1 = rpc(
        &http,
        &base,
        &bearer,
        "sc1",
        "session/create",
        json!({ "cwd": ws_dir.to_string_lossy() }),
    )
    .await;
    let s1 = c1["result"]["value"]["sessionId"]
        .as_str()
        .unwrap()
        .to_string();
    let c2 = rpc(
        &http,
        &base,
        &bearer,
        "sc2",
        "session/create",
        json!({ "cwd": ws_dir.to_string_lossy() }),
    )
    .await;
    let s2 = c2["result"]["value"]["sessionId"]
        .as_str()
        .unwrap()
        .to_string();

    let isb = rpc(
        &http,
        &base,
        &bearer,
        "ws1",
        "workspace/insertSessionBefore",
        json!({ "workspaceId": ws_id, "sessionId": s2, "beforeSessionId": s1 }),
    )
    .await;
    assert_eq!(isb["result"]["ok"], true);
    assert_eq!(isb["result"]["value"]["sessionOrder"], json!([s2, s1]));

    // Permission presets & Agent presets
    let pcat = rpc(
        &http,
        &base,
        &bearer,
        "p1",
        "permissionPresets/catalog",
        json!({}),
    )
    .await;
    assert!(
        !pcat["result"]["value"]["options"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let pset = rpc(
        &http,
        &base,
        &bearer,
        "p2",
        "permissionPresets/set",
        json!({ "sessionId": s1, "preset": "read-only" }),
    )
    .await;
    assert_eq!(pset["result"]["value"]["currentValue"], "read-only");

    let alist = rpc(&http, &base, &bearer, "ap1", "agentPresets/list", json!({})).await;
    assert!(
        !alist["result"]["value"]["presets"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let aread = rpc(
        &http,
        &base,
        &bearer,
        "ap2",
        "agentPresets/read",
        json!({ "agentPreset": "standard" }),
    )
    .await;
    assert_eq!(aread["result"]["value"]["id"], "standard");
    let asel = rpc(
        &http,
        &base,
        &bearer,
        "ap3",
        "agentPresets/select",
        json!({ "args": [s1, "standard"] }),
    )
    .await;
    assert_eq!(asel["result"]["value"], "standard");

    // 5. Commands, Skills, FileReferences alias, SessionFeedback alias, Goals
    let clist = rpc(
        &http,
        &base,
        &bearer,
        "cmd1",
        "commands/list",
        json!({ "sessionId": s1 }),
    )
    .await;
    assert!(
        clist["result"]["value"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["name"] == "ping")
    );
    let cexec = rpc(
        &http,
        &base,
        &bearer,
        "cmd2",
        "commands/execute",
        json!({ "args": [s1, "/ping", []] }),
    )
    .await;
    assert_eq!(cexec["result"]["value"]["name"], "ping");
    assert_eq!(cexec["result"]["value"]["result"]["text"], "pong");

    let sk = rpc(&http, &base, &bearer, "sk1", "skills/list", json!({})).await;
    assert!(
        sk["result"]["value"]["skills"]
            .as_array()
            .unwrap()
            .iter()
            .any(|x| x["name"] == "demo-skill")
    );

    let fr = rpc(
        &http,
        &base,
        &bearer,
        "fr1",
        "fileReferences/list",
        json!({ "query": "helper", "sessionId": s1 }),
    )
    .await;
    assert_eq!(fr["result"]["ok"], true);
    assert!(
        !fr["result"]["value"]["candidates"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    let fb = rpc(
        &http,
        &base,
        &bearer,
        "fb1",
        "sessionFeedback/record",
        json!({ "sessionId": s1, "text": "great response", "category": "task-result" }),
    )
    .await;
    assert_eq!(fb["result"]["ok"], true);

    let gc = rpc(
        &http,
        &base,
        &bearer,
        "g1",
        "goals/create",
        json!({ "sessionId": s1, "request": { "objective": "Ship parity", "maxGoalRounds": 3 } }),
    )
    .await;
    assert_eq!(gc["result"]["ok"], true);
    let gref = gc["result"]["value"]["ref"].clone();
    let gg = rpc(
        &http,
        &base,
        &bearer,
        "g2",
        "goals/get",
        json!({ "sessionId": s1 }),
    )
    .await;
    assert_eq!(gg["result"]["value"]["objective"], "Ship parity");
    let gp = rpc(
        &http,
        &base,
        &bearer,
        "g3",
        "goals/pause",
        json!({ "args": [s1, gref] }),
    )
    .await;
    assert_eq!(gp["result"]["value"]["phase"], "paused");
    let gp_ref =
        json!({ "id": gp["result"]["value"]["id"], "revision": gp["result"]["value"]["revision"] });
    let gclr = rpc(
        &http,
        &base,
        &bearer,
        "g4",
        "goals/clear",
        json!({ "args": [s1, gp_ref] }),
    )
    .await;
    assert_eq!(gclr["result"]["ok"], true);

    // 6. workspaceFiles/search & directoryPicker/{list, createDirectory}
    let wf = rpc(
        &http,
        &base,
        &bearer,
        "wfs1",
        "workspaceFiles/search",
        json!({
            "workspaceId": ws_id,
            "query": "helper",
            "excludedPaths": [],
            "includeHidden": false,
            "respectIgnore": true
        }),
    )
    .await;
    assert_eq!(wf["result"]["ok"], true);
    assert!(
        wf["result"]["value"]["matches"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["path"] == "sub/helper.ts")
    );

    let dp_list = rpc(
        &http,
        &base,
        &bearer,
        "dp1",
        "directoryPicker/list",
        json!({ "args": [ws_dir.to_string_lossy()] }),
    )
    .await;
    assert_eq!(dp_list["result"]["ok"], true);
    assert!(
        !dp_list["result"]["value"]["entries"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    let dp_mk = rpc(
        &http,
        &base,
        &bearer,
        "dp2",
        "directoryPicker/createDirectory",
        json!({ "args": [ws_dir.to_string_lossy(), "created-sub"] }),
    )
    .await;
    assert_eq!(dp_mk["result"]["ok"], true);
    assert!(ws_dir.join("created-sub").is_dir());

    // 7. Schedule catalog, view, edit, history, deliveryLimits, deleteInactive
    let sch_cr = rpc(
        &http,
        &base,
        &bearer,
        "sch1",
        "schedule/create",
        json!({
            "name": "nightly",
            "sessionId": s1,
            "prompt": "check status",
            "spec": { "kind": "interval", "everyMs": 60_000 }
        }),
    )
    .await;
    let sch_id = sch_cr["result"]["value"]["schedule"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let sch_cat = rpc(&http, &base, &bearer, "sch2", "schedule/catalog", json!({})).await;
    assert_eq!(
        sch_cat["result"]["value"].as_array().unwrap()[0]["status"],
        "active"
    );
    let sch_ed = rpc(
        &http,
        &base,
        &bearer,
        "sch3",
        "schedule/edit",
        json!({ "id": sch_id, "active": false }),
    )
    .await;
    assert_eq!(sch_ed["result"]["value"]["status"], "paused");
    let sch_lim = rpc(
        &http,
        &base,
        &bearer,
        "sch4",
        "schedule/deliveryLimits",
        json!({}),
    )
    .await;
    assert_eq!(sch_lim["result"]["value"]["newSessionIntervalSeconds"], 60);
    let sch_del = rpc(
        &http,
        &base,
        &bearer,
        "sch5",
        "schedule/deleteInactive",
        json!({}),
    )
    .await;
    assert_eq!(sch_del["result"]["value"]["deleted"], 1);

    // 8. session/control, sessionStatus/{follow,mark}, session/wait, terminal/{shells,environment,watch}, mcpManager/watch, pluginEvents/follow, boot helpers
    ws.send(WsMsg::Text(
        json!({ "type": "open", "streamId": "sc", "endpoint": "session/control", "payload": {} })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    ws.send(WsMsg::Text(
        json!({ "type": "open", "streamId": "ss", "endpoint": "sessionStatus/follow", "payload": {} })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    ws.send(WsMsg::Text(
        json!({ "type": "open", "streamId": "pe", "endpoint": "pluginEvents/follow", "payload": {} })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    ws.send(WsMsg::Text(
        json!({ "type": "open", "streamId": "tw", "endpoint": "terminal/watch", "payload": {} })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    ws.send(WsMsg::Text(
        json!({ "type": "open", "streamId": "cw", "endpoint": "connectorAccounts/watch", "payload": {} })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    ws.send(WsMsg::Text(
        json!({ "type": "open", "streamId": "mw", "endpoint": "mcpManager/watch", "payload": {} })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();

    let mut got_streams = std::collections::HashSet::new();
    while got_streams.len() < 6 {
        let f = ws_next_json(&mut ws).await;
        if f["type"] == "item" {
            let sid = f["streamId"].as_str().unwrap().to_string();
            if ["sc", "ss", "pe", "tw", "cw", "mw"].contains(&sid.as_str()) {
                got_streams.insert(sid);
            }
        }
    }

    // Trigger sessionStatus/mark & verify live sessionStatus/follow delta
    let mark = rpc(
        &http,
        &base,
        &bearer,
        "ssm1",
        "sessionStatus/mark",
        json!({ "args": [s1, "unread"] }),
    )
    .await;
    assert_eq!(mark["result"]["ok"], true);
    let ss_delta = loop {
        let f = ws_next_json(&mut ws).await;
        if f["streamId"] == "ss" && f["value"]["type"] == "changed" {
            break f;
        }
    };
    assert_eq!(ss_delta["value"]["state"]["manualUnread"], true);

    // Verify TurnStart/TurnEnd or session/wait + session/{canOpenWorkspacePath, workspacePathApplications, updateQueue}
    let store = ctx.get::<SessionStore>().unwrap();
    let sess_obj = store.get(&SessionId::new(s1.clone())).unwrap();
    sess_obj
        .append(
            SessionEventData::TurnEnd {
                turn: 1,
                reason: TurnEndReason::Completed,
            },
            None,
            None,
        )
        .unwrap();
    let wait_res = rpc(
        &http,
        &base,
        &bearer,
        "sw1",
        "session/wait",
        json!({ "sessionId": s1, "timeoutMs": 500 }),
    )
    .await;
    assert_eq!(wait_res["result"]["value"]["reason"], "idle");

    // Terminal create -> rename -> retain -> close & observeEvent/observeProjections/observeState & schedule view/history/run
    let t_cr = rpc(
        &http,
        &base,
        &bearer,
        "tc1",
        "terminal/create",
        json!({ "sessionId": s1, "cols": 80, "rows": 24 }),
    )
    .await;
    assert_eq!(t_cr["result"]["ok"], true);
    let tid = t_cr["result"]["value"]["terminal"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let t_ren = rpc(
        &http,
        &base,
        &bearer,
        "tc2",
        "terminal/rename",
        json!({ "args": [s1, tid, "Build Shell"] }),
    )
    .await;
    assert_eq!(t_ren["result"]["ok"], true);
    assert_eq!(t_ren["result"]["value"]["title"], "Build Shell");
    let t_ret = rpc(
        &http,
        &base,
        &bearer,
        "tc3",
        "terminal/retain",
        json!({ "args": [s1, tid] }),
    )
    .await;
    assert_eq!(t_ret["result"]["value"]["retained"], true);
    let t_cls = rpc(
        &http,
        &base,
        &bearer,
        "tc4",
        "terminal/close",
        json!({ "id": tid }),
    )
    .await;
    assert_eq!(t_cls["result"]["value"]["closed"], true);

    ws.send(WsMsg::Text(
        json!({ "type": "open", "streamId": "oe", "endpoint": "session/observeEvent", "payload": { "sessionId": s1 } })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    ws.send(WsMsg::Text(
        json!({ "type": "open", "streamId": "op", "endpoint": "session/observeProjections", "payload": { "sessionId": s1 } })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    ws.send(WsMsg::Text(
        json!({ "type": "open", "streamId": "os", "endpoint": "session/observeState", "payload": { "sessionId": s1 } })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let mut obs_streams = std::collections::HashSet::new();
    while obs_streams.len() < 3 {
        let f = ws_next_json(&mut ws).await;
        if f["type"] == "item" {
            let id = f["streamId"].as_str().unwrap().to_string();
            if ["oe", "op", "os"].contains(&id.as_str()) {
                obs_streams.insert(id);
            }
        }
    }

    for (method, payload) in [
        ("session/initializeDefaultModel", json!({})),
        ("session/canOpenWorkspacePath", json!({})),
        (
            "session/workspacePathApplications",
            json!({ "path": ws_dir.to_string_lossy() }),
        ),
        (
            "session/updateQueue",
            json!({ "sessionId": s1, "itemId": "q1", "action": "cancel" }),
        ),
        (
            "sessionReferenceResolver/candidates",
            json!({ "query": "" }),
        ),
        (
            "userQuestions/answer",
            json!({ "args": [s1, "missing-q", []] }),
        ),
        ("schedule/view", json!({ "id": "missing-sch" })),
        ("schedule/history", json!({ "id": "missing-sch" })),
        ("schedule/run", json!({ "id": "missing-sch" })),
        ("terminal/shells", json!({})),
        ("terminal/environment", json!({ "sessionId": s1 })),
        ("pluginManager/listBundles", json!({})),
        ("pluginManager/listPlugins", json!({})),
        ("pluginManager/registries", json!({})),
        ("pluginManager/listVersionExemptions", json!({})),
        ("pluginMarket/listIndexes", json!({})),
        ("pluginMarket/search", json!({})),
        ("remoteConnection/status", json!({})),
        ("remoteConnection/loginUrl", json!({})),
        ("dynamicCordisRunner/syncInspectManifest", json!({})),
        ("dynamicCordisRunner/inventory", json!({})),
        ("productAnalytics/enabled", json!({})),
    ] {
        let r = rpc(&http, &base, &bearer, method, method, payload).await;
        assert_eq!(r["result"]["ok"], true, "expected ok for {method}, got {r}");
    }

    handle.shutdown().await;
    ctx.dispose();
}
