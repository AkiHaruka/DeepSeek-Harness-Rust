use super::*;
use dsh_cordis::Plugin;
use dsh_tools::ToolsPlugin;
use dsh_util::SessionId;
use tokio::time::{Duration, sleep};

fn execution(name: &str, arguments: Value) -> ToolExecution {
    ToolExecution {
        call_id: dsh_util::ToolCallId::new("call-1"),
        name: name.into(),
        raw_arguments: arguments.to_string(),
        arguments,
        session_id: SessionId::new("session-1"),
        scope: None,
        cancel: CancellationToken::new(),
        model_provider: None,
        model_name: None,
    }
}

#[tokio::test]
async fn host_half_registers_tool_service_handler_and_effect_cleanup() {
    let ctx = Context::root();
    ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
    let run = HostRun::start(
        ctx.clone(),
        "fixture-1".into(),
        "pkg-1".into(),
        "run-1".into(),
        "session-1".into(),
        include_str!("tests/fixtures/success.js").into(),
        1000,
    )
    .await
    .unwrap();

    assert!(ctx.has_service("fixtureService"));
    let tools = ctx.get::<ToolsService>().unwrap();
    assert!(
        tools
            .schemas()
            .iter()
            .any(|schema| schema.name == "dynamic_echo")
    );
    let result = tools
        .get("dynamic_echo")
        .unwrap()
        .execute(&execution("dynamic_echo", json!({ "value": "ok" })))
        .await;
    let text = dsh_llm::extract_text_content(&result.content, "\n", true);
    assert!(!result.is_error, "{text}");
    assert_eq!(text, "echo:ok");
    assert_eq!(
        run.invoke("ping", json!({})).await.unwrap(),
        json!({ "pong": true })
    );
    run.invoke("cleanup", json!({})).await.unwrap();
    assert!(ctx.has_service("fixtureCleaned"));

    run.dispose_async().await;
    assert!(!ctx.has_service("fixtureService"));
    assert!(
        !tools
            .schemas()
            .iter()
            .any(|schema| schema.name == "dynamic_echo")
    );
}

#[tokio::test]
async fn missing_inject_parks_then_activates_on_service_registration() {
    let ctx = Context::root();
    let run = HostRun::start(
        ctx.clone(),
        "fixture-1".into(),
        "pkg-1".into(),
        "run-1".into(),
        "session-1".into(),
        include_str!("tests/fixtures/waiting.js").into(),
        1000,
    )
    .await
    .unwrap();
    assert_eq!(run.waiting_for(), vec!["lateService"]);
    assert!(!ctx.has_service("fixtureActivated"));
    ctx.provide_named("lateService", Arc::new(json!({ "ready": true })));
    for _ in 0..100 {
        if ctx.has_service("fixtureActivated") {
            break;
        }
        sleep(Duration::from_millis(10)).await;
    }
    assert!(ctx.has_service("fixtureActivated"));
    assert!(run.waiting_for().is_empty());
    run.dispose_async().await;
}

#[tokio::test]
async fn declared_core_services_use_real_adapters() {
    let ctx = Context::root();
    dsh_commands::CommandsPlugin
        .apply(&ctx, Value::Null)
        .await
        .unwrap();
    dsh_system_prompt::SystemPromptService::new(ctx.clone(), Default::default());
    dsh_preset::AgentPresetRegistry::new(&ctx, Default::default());
    dsh_sandbox::PermissionPresetsService::new(&ctx, Default::default());
    let run = HostRun::start(
        ctx.clone(),
        "fixture-1".into(),
        "pkg-1".into(),
        "run-1".into(),
        "session-1".into(),
        include_str!("tests/fixtures/adapters.js").into(),
        1000,
    )
    .await
    .unwrap();
    let value = ctx
        .get_named("fixtureAdapters")
        .unwrap()
        .downcast::<Value>()
        .unwrap();
    assert!(
        value["prompt"]
            .as_str()
            .is_some_and(|prompt| !prompt.is_empty())
    );
    assert!(value["preset"].as_str().is_some());
    assert!(value["permission"].is_null());
    assert!(value["commandCount"].as_u64().is_some());
    run.dispose_async().await;
}

#[tokio::test]
async fn debounce_coalesces_calls_and_disposes_with_host_run() {
    let ctx = Context::root();
    ctx.provide_named("timer", Arc::new(()));
    let run = HostRun::start(
        ctx.clone(),
        "fixture-1".into(),
        "pkg-1".into(),
        "run-1".into(),
        "session-1".into(),
        include_str!("tests/fixtures/timer.js").into(),
        1000,
    )
    .await
    .unwrap();
    run.invoke("fire", json!({})).await.unwrap();
    assert!(!ctx.has_service("timerDebounced"));
    for _ in 0..100 {
        if ctx.has_service("timerDebounced") {
            break;
        }
        sleep(Duration::from_millis(5)).await;
    }
    let service = ctx
        .get_named("timerDebounced")
        .unwrap()
        .downcast::<Value>()
        .unwrap();
    assert_eq!(service["count"], 1);
    run.dispose_async().await;
}

/// Every status string this host emits must exist in the upstream wire union, so a
/// renamed or invented status fails here instead of in a browser client.
#[test]
fn emitted_statuses_and_error_kinds_exist_in_the_upstream_wire_types() {
    const UPSTREAM_TYPES: &str = include_str!(
        "../../../../../deepseek-harness/packages/extensions/cordis-host-runner/src/types.ts"
    );
    for status in [
        "awaiting-approval",
        "starting-host",
        "client-pending",
        "running",
        "waiting",
        "rejected",
        "failed",
        "cancelled",
        "stopped",
    ] {
        assert!(
            UPSTREAM_TYPES.contains(&format!("'{status}'")),
            "status {status:?} is not declared in the upstream CordisRunStatus union"
        );
    }
    for reason in [
        "provider-missing",
        "method-missing",
        "invalid-input",
        "provider-error",
        "cancelled",
    ] {
        assert!(
            UPSTREAM_TYPES.contains(&format!("'{reason}'")),
            "inspect reason {reason:?} is not declared upstream"
        );
    }
    for outcome in ["approved", "completed", "rejected", "cancelled", "failed"] {
        assert!(
            UPSTREAM_TYPES.contains(&format!("'{outcome}'")),
            "run outcome {outcome:?} is not declared upstream"
        );
    }
}

#[test]
fn snapshot_and_inventory_return_row_arrays_like_upstream() {
    // Upstream snapshot(agent) / inventory() return row arrays; a Client that maps
    // over them must never receive an object wrapper. Pinning the signatures keeps
    // that contract checked at compile time without a fixture.
    let _inventory: fn(
        &crate::DynamicCordisRunnerService,
    ) -> Vec<crate::DynamicCordisInventoryRow> = crate::DynamicCordisRunnerService::inventory;
    let _snapshot: fn(&crate::DynamicCordisRunnerService, &str) -> Vec<Value> =
        crate::DynamicCordisRunnerService::snapshot;
}

#[tokio::test]
async fn data_services_expose_a_read_only_view_and_absent_services_are_undefined() {
    let ctx = Context::root();
    ctx.provide_named("demoData", Arc::new(json!({ "a": 1, "b": 2 })));
    let run = HostRun::start(
        ctx.clone(),
        "fixture-1".into(),
        "pkg-1".into(),
        "run-1".into(),
        "session-1".into(),
        include_str!("tests/fixtures/data_view.js").into(),
        1000,
    )
    .await
    .unwrap();
    let view = ctx
        .get_named("fixtureDataView")
        .unwrap()
        .downcast::<Value>()
        .unwrap();
    assert_eq!(view["missingIsUndefined"], json!(true));
    assert_eq!(view["value"], json!({ "a": 1, "b": 2 }));
    assert_eq!(view["got"], json!(1));
    assert_eq!(view["has"], json!(true));
    assert_eq!(view["keys"], json!(["a", "b"]));
    assert_eq!(view["list"], json!([]));
    let rejected = view["rejected"].as_str().unwrap();
    assert!(
        rejected.contains("demoData.rename is not exposed"),
        "unexpected rejection: {rejected}"
    );
    run.dispose_async().await;
}

#[tokio::test]
async fn failed_apply_rolls_back_partial_registrations_and_guard_denies_internals() {
    let ctx = Context::root();
    let error = HostRun::start(
        ctx.clone(),
        "fixture-1".into(),
        "pkg-1".into(),
        "run-1".into(),
        "session-1".into(),
        include_str!("tests/fixtures/failure.js").into(),
        1000,
    )
    .await
    .err()
    .unwrap();
    assert!(error.to_string().contains("boom"));
    assert!(!ctx.has_service("partialService"));

    let error = HostRun::start(
        ctx.clone(),
        "fixture-2".into(),
        "pkg-2".into(),
        "run-2".into(),
        "session-1".into(),
        include_str!("tests/fixtures/guard.js").into(),
        1000,
    )
    .await
    .err()
    .unwrap();
    assert!(error.to_string().contains("sandbox ctx does not expose"));
}

#[tokio::test]
async fn host_bridges_llm_storage_workspaces_skills_credentials_and_system_prompt_sections() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = Context::root();
    let _llm = LlmRuntime::new(ctx.clone());
    let _storage = dsh_storage::StorageJsonService::new(&ctx, Some(dir.path().to_path_buf()));
    let _workspaces = dsh_storage::WorkspaceRegistryService::new(&ctx);
    let skills = std::sync::Arc::new(dsh_skill::SkillService::new(vec![]));
    ctx.provide_named("skills", skills);
    let _creds = dsh_credentials::CredentialsService::new(
        &ctx,
        Some(dir.path().join(".credentials.yaml")),
        Some(dir.path().to_path_buf()),
    );
    let sys_prompt = SystemPromptService::new(ctx.clone(), Default::default());

    let code = r#"
        return {
            inject: ['llm', 'storage', 'workspaceRegistry', 'skills', 'credentials', 'systemPrompt'],
            apply(ctx) {
                ctx.storage.writeRecord('demo', 'k1', { ok: true });
                const readBack = ctx.storage.readRecord('demo', 'k1');
                ctx.systemPrompt.addSection({ name: 'dyn-sec', text: 'hello-from-js', order: 50 });
                ctx.provide('probed', {
                    providers: ctx.llm.listProviders(),
                    stored: readBack,
                    workspaces: ctx.workspaceRegistry.list(),
                    skills: ctx.skills.list(),
                    hasCred: ctx.credentials.has('missing/id'),
                    assembled: ctx.systemPrompt.assemble('model'),
                });
            }
        };
    "#;
    let run = HostRun::start(
        ctx.clone(),
        "bridge-test".into(),
        "pkg-bridge".into(),
        "run-bridge".into(),
        "session-bridge".into(),
        code.into(),
        2000,
    )
    .await
    .unwrap();
    let probed = ctx
        .get_named("probed")
        .and_then(|v| v.downcast::<Value>().ok())
        .unwrap();
    assert_eq!(probed["stored"], json!({ "ok": true }));
    assert_eq!(probed["hasCred"], json!(false));
    assert!(
        probed["assembled"]
            .as_str()
            .unwrap()
            .contains("hello-from-js")
    );
    run.dispose_async().await;
    assert!(!sys_prompt.assemble("model").contains("hello-from-js"));
}

#[tokio::test]
async fn host_bridges_sessions_fs_and_attachments() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = Context::root();
    let sessions = dsh_session::SessionStore::new(ctx.clone());
    sessions
        .create(
            dsh_util::SessionId::new("s-dyn"),
            dsh_session::SessionHeaderMeta {
                cwd: Some(dir.path().to_string_lossy().into_owned()),
                ..Default::default()
            },
        )
        .unwrap();
    let _fs = dsh_fs::FsLocalService::new(&ctx);
    let _att = dsh_attachment::AttachmentStore::new(&ctx, Some(dir.path().to_path_buf()));

    let code = r#"
        return {
            inject: ['sessions', 'fs', 'attachments'],
            apply(ctx) {
                ctx.provide('probed2', {
                    sessions: ctx.sessions.list(),
                    one: ctx.sessions.get('s-dyn'),
                    cwd: ctx.fs.resolveCwd('s-dyn'),
                    limits: ctx.attachments.imageLimits(),
                });
            }
        };
    "#;
    let run = HostRun::start(
        ctx.clone(),
        "bridge-test-2".into(),
        "pkg-bridge-2".into(),
        "run-bridge-2".into(),
        "s-dyn".into(),
        code.into(),
        2000,
    )
    .await
    .unwrap();
    let probed = ctx
        .get_named("probed2")
        .and_then(|v| v.downcast::<Value>().ok())
        .unwrap();
    assert_eq!(probed["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(probed["one"]["id"], "s-dyn");
    assert!(!probed["cwd"].as_str().unwrap().is_empty());
    assert_eq!(probed["limits"]["maxImagesPerMessage"], 20);
    run.dispose_async().await;
}

#[tokio::test]
async fn host_async_bridge_drives_mcp_manager_sessions_and_tools_execute() {
    let ctx = Context::root();
    let tools = dsh_tools::ToolsService::new(ctx.clone());
    let sessions = dsh_session::SessionStore::new(ctx.clone());
    sessions
        .create(
            dsh_util::SessionId::new("s-async"),
            dsh_session::SessionHeaderMeta::default(),
        )
        .unwrap();
    let mcp = std::sync::Arc::new(dsh_mcp::McpManagerService::new(
        dsh_mcp::McpManagerConfig::default(),
        tools.clone(),
        None,
        ctx.clone(),
        None,
    ));
    ctx.provide_named("mcpManager", mcp);

    struct RustEchoTool;
    impl dsh_tools::ToolDefinition for RustEchoTool {
        fn schema(&self) -> dsh_llm::ToolSchema {
            dsh_llm::ToolSchema {
                name: "rust_echo".into(),
                description: "Echo from Rust".into(),
                parameters: json!({ "type": "object", "properties": { "msg": { "type": "string" } } }),
                output: None,
                defer_loading: None,
            }
        }
        fn execute<'a>(
            &'a self,
            exec: &'a dsh_tools::ToolExecution,
        ) -> dsh_cordis::BoxFuture<'a, dsh_tools::ToolExecutionResult> {
            Box::pin(async move {
                let msg = exec
                    .arguments
                    .get("msg")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                dsh_tools::ToolExecutionResult::ok_text(exec.call_id.clone(), format!("echo:{msg}"))
            })
        }
    }
    let _rust_tool_guard = tools.register(std::sync::Arc::new(RustEchoTool));

    let code = r#"
        return {
            inject: ['mcpManager', 'sessions', 'tools'],
            apply(ctx) {
                ctx.on('custom/async-probe', async () => {
                    const servers = await ctx.mcpManager.listServers();
                    await ctx.sessions.flush('s-async');
                    const execRes = await ctx.tools.execute('rust_echo', { msg: 'async-ok' }, 's-async');
                    ctx.provide('asyncProbed', { servers, execRes });
                });
            }
        };
    "#;
    let run = HostRun::start(
        ctx.clone(),
        "async-bridge-test".into(),
        "pkg-async".into(),
        "run-async".into(),
        "s-async".into(),
        code.into(),
        2000,
    )
    .await
    .unwrap();
    ctx.emit("custom/async-probe", &json!({}));
    for _ in 0..40 {
        if ctx.has_service("asyncProbed") {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    let probed = ctx
        .get_named("asyncProbed")
        .and_then(|v| v.downcast::<Value>().ok())
        .unwrap();
    assert_eq!(probed["servers"], json!([]));
    assert_eq!(probed["execRes"]["isError"], json!(false));
    assert_eq!(
        probed["execRes"]["content"][0]["text"],
        json!("echo:async-ok")
    );
    run.dispose_async().await;
}
