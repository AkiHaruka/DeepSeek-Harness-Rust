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
