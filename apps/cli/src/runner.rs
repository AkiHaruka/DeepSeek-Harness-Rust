use std::sync::Arc;
use std::time::Duration;

use dsh_acp::AcpHandle;
use dsh_agent::AgentRegistry;
use dsh_boot::{
    compose_profile_entries, compose_profile_entries_from_files, resolve_entries_for_dump,
};
use dsh_cordis::{Context, Disposer};
use dsh_gateway::{ReadinessHook, WebServerHandle};
use dsh_preset::AgentPresetRegistry;
use dsh_sandbox::SandboxMode;
use dsh_sdk::SdkHandle;
use dsh_session::{ResidencyConfig, SessionStore};
use serde_json::{json, Map, Value};

use crate::args::CliArgs;
use crate::profiles::{
    ACP_PATCH_YAML, BASE_PATCH_YAML, HEADLESS_PATCH_YAML, SDK_MINIMAL_PATCH_YAML, SDK_PATCH_YAML,
    WEB_PATCH_YAML,
};
use crate::registry::build_plugin_registry;

pub(crate) async fn async_main(cli: CliArgs) -> anyhow::Result<()> {
    let ctx = Context::root();

    let mut startup = Map::new();
    startup.insert(
        "task".into(),
        cli.task.clone().map(Value::String).unwrap_or(Value::Null),
    );
    startup.insert(
        "sessionId".into(),
        cli.session_id
            .clone()
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    startup.insert("json".into(), Value::Bool(cli.json));
    startup.insert(
        "additionalWritableRoots".into(),
        Value::Array(cli.add_dirs.iter().cloned().map(Value::String).collect()),
    );
    ctx.provide_named("headlessStartup", Arc::new(startup));
    let mut profile_context = Map::new();
    profile_context.insert("name".into(), Value::String(cli.profile.clone()));
    ctx.provide_named("profileContext", Arc::new(profile_context));

    let mut web_startup = Map::new();
    web_startup.insert(
        "host".into(),
        cli.host.clone().map(Value::String).unwrap_or(Value::Null),
    );
    web_startup.insert(
        "port".into(),
        cli.port
            .map(|p| Value::Number(p.into()))
            .unwrap_or(Value::Null),
    );
    web_startup.insert(
        "trustedHosts".into(),
        if cli.trusted_hosts.is_empty() {
            Value::Null
        } else {
            json!(cli.trusted_hosts)
        },
    );
    web_startup.insert("openBrowser".into(), Value::Bool(cli.open_browser));
    ctx.provide_named("webStartup", Arc::new(web_startup));

    let is_web = cli.profile == "web";
    let is_sdk = cli.profile == "sdk" || cli.profile == "sdk-minimal";
    let is_acp = cli.profile == "acp";

    let extra_refs: Vec<&std::path::Path> = cli.patch_files.iter().map(|p| p.as_path()).collect();
    let mut entries = if !cli.bundle_files.is_empty() {
        let bundles: Vec<_> = cli.bundle_files.iter().map(|file| file.as_path()).collect();
        compose_profile_entries_from_files(&bundles, &cli.profile, &extra_refs)?
    } else {
        let layers: &[&str] = match cli.profile.as_str() {
            "sdk-minimal" => &[SDK_MINIMAL_PATCH_YAML],
            "sdk" => &[BASE_PATCH_YAML, SDK_PATCH_YAML],
            "acp" => &[BASE_PATCH_YAML, ACP_PATCH_YAML],
            "web" => &[BASE_PATCH_YAML, WEB_PATCH_YAML],
            _ => &[BASE_PATCH_YAML, HEADLESS_PATCH_YAML],
        };
        compose_profile_entries(layers, &cli.profile, &extra_refs)?
    };

    if is_web {
        for e in &mut entries {
            if e.id.as_deref() == Some("webserver")
                && let Some(obj) = e.config.as_object_mut()
            {
                if let Some(ref h) = cli.host {
                    obj.insert("host".into(), json!(h));
                }
                if let Some(p) = cli.port {
                    obj.insert("port".into(), json!(p));
                }
                if !cli.trusted_hosts.is_empty() {
                    obj.insert("trustedHosts".into(), json!(cli.trusted_hosts));
                }
                if cli.allow_wildcard_bind {
                    obj.insert("allowWildcardBind".into(), Value::Bool(true));
                }
                if let Some(ref dist) = cli.frontend_dist {
                    obj.insert("frontendDist".into(), json!(dist.to_string_lossy()));
                }
                if let Some(ref pkg_root) = cli.client_packages_root {
                    obj.insert(
                        "clientPackagesRoot".into(),
                        json!(pkg_root.to_string_lossy()),
                    );
                }
                if let Some(ref graph) = cli.client_boot_graph {
                    obj.insert("clientBootGraph".into(), json!(graph.to_string_lossy()));
                }
            }
        }
    }

    if let Some(ref model_override) = cli.model {
        for e in &mut entries {
            if e.id.as_deref() == Some("agent-default-model")
                && let Some(obj) = e.config.as_object_mut()
            {
                obj.insert("model".into(), json!(model_override));
            }
        }
    }

    if let Some(perm_mode) = cli.permission_mode {
        for e in &mut entries {
            if e.id.as_deref() == Some("sandbox-policy")
                && let Some(obj) = e.config.as_object_mut()
            {
                obj.insert("mode".into(), json!(perm_mode.as_str()));
            }
            if e.id.as_deref() == Some("approval")
                && let Some(obj) = e.config.as_object_mut()
            {
                let pol = if perm_mode == SandboxMode::DangerFullAccess {
                    "never"
                } else {
                    "ask"
                };
                obj.insert("policy".into(), json!(pol));
            }
        }
    }

    if cli.dump_config {
        let dumped = resolve_entries_for_dump(&entries, &ctx)?;
        println!("{}", serde_json::to_string_pretty(&dumped)?);
        return Ok(());
    }

    if cli.profile == "headless" && cli.task.is_none() {
        anyhow::bail!(
            "no task provided (pass a prompt argument or pipe via stdin; use --help for usage)"
        );
    }

    async_main_continue(ctx, entries, cli, is_web, is_sdk, is_acp).await
}

async fn async_main_continue(
    ctx: Context,
    entries: Vec<dsh_boot::EntryOptions>,
    cli: CliArgs,
    is_web: bool,
    is_sdk: bool,
    is_acp: bool,
) -> anyhow::Result<()> {
    let registry = build_plugin_registry();
    let mounted = match registry.mount_entries(&ctx, &entries).await {
        Ok(mounted) => mounted,
        Err(error) => {
            ctx.dispose();
            return Err(error);
        }
    };
    if cli.profile == "headless" && !mounted.iter().any(|name| name == "headless-runner") {
        ctx.dispose();
        anyhow::bail!("Headless runner did not mount");
    }
    if let Some(preset_reg) = ctx.get::<AgentPresetRegistry>() {
        preset_reg.set_plugin_registry(Arc::new(build_plugin_registry()));
    }
    let result = run_mounted_profile(&ctx, &cli, is_web, is_sdk, is_acp).await;
    ctx.dispose();
    result
}

async fn run_mounted_profile(
    ctx: &Context,
    cli: &CliArgs,
    is_web: bool,
    is_sdk: bool,
    is_acp: bool,
) -> anyhow::Result<()> {
    if is_sdk {
        let handle_lock = ctx
            .get_named("sdkHandle")
            .and_then(|any| any.downcast::<tokio::sync::Mutex<Option<SdkHandle>>>().ok())
            .ok_or_else(|| anyhow::anyhow!("SDK stdio service did not mount for profile {}", cli.profile))?;
        let handle = handle_lock.lock().await.take()
            .ok_or_else(|| anyhow::anyhow!("SDK stdio service has no active handle"))?;
        handle.join().await?;
    } else if is_acp {
        let handle_lock = ctx
            .get_named("acpHandle")
            .and_then(|any| any.downcast::<tokio::sync::Mutex<Option<AcpHandle>>>().ok())
            .ok_or_else(|| anyhow::anyhow!("ACP stdio service did not mount"))?;
        let handle = handle_lock.lock().await.take()
            .ok_or_else(|| anyhow::anyhow!("ACP stdio service has no active handle"))?;
        handle.join().await?;
    } else if is_web {
        if let Some(store) = ctx.get::<SessionStore>() {
            let reaper_disp = store.spawn_reaper(ResidencyConfig::from_env());
            ctx.fiber().add_disposer(reaper_disp);
            let maint_disp = spawn_sqlite_maintenance(ctx);
            ctx.fiber().add_disposer(maint_disp);
        }
        register_web_readiness_hook(ctx);

        let handle = ctx
            .get_named("webServer")
            .and_then(|any| any.downcast::<WebServerHandle>().ok())
            .ok_or_else(|| anyhow::anyhow!("webServer failed to mount in web profile"))?;
        let has_fixed_token = std::env::var("DSH_WEB_TOKEN")
            .ok()
            .is_some_and(|v| !v.trim().is_empty())
            || std::env::var("DSH_WEB_TOKEN_FILE")
                .ok()
                .is_some_and(|v| !v.trim().is_empty());
        if has_fixed_token {
            println!("dsh web listening at {}", handle.base_url());
        } else {
            let url = handle.authenticated_url();
            println!("dsh web listening at {url}");
            if cli.open_browser {
                #[cfg(target_os = "windows")]
                let _ = std::process::Command::new("cmd")
                    .args(["/C", "start", "", &url])
                    .spawn();
                #[cfg(target_os = "macos")]
                let _ = std::process::Command::new("open").arg(&url).spawn();
                #[cfg(all(unix, not(target_os = "macos")))]
                let _ = std::process::Command::new("xdg-open").arg(&url).spawn();
            }
        }
        wait_for_shutdown_signal().await?;
        graceful_drain_web(ctx, &handle).await;
    }
    Ok(())
}

fn register_web_readiness_hook(ctx: &Context) {
    let ctx_check = ctx.clone();
    let hook: ReadinessHook = Arc::new(move || {
        let store = ctx_check
            .get::<SessionStore>()
            .ok_or_else(|| "session store not mounted".to_string())?;
        if let Some(backend) = store.persistence() {
            backend.check_ready().map_err(|e| e.to_string())?;
        }
        let active_agents = ctx_check
            .get::<AgentRegistry>()
            .map(|r| r.active_count())
            .unwrap_or(0);
        Ok(json!({
            "residentSessions": store.resident_count(),
            "activeAgents": active_agents,
        }))
    });
    ctx.provide_named("readinessCheck", Arc::new(hook));
}

fn spawn_sqlite_maintenance(ctx: &Context) -> Disposer {
    let interval_secs = std::env::var("DSH_SQLITE_MAINTAIN_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(1800);
    if interval_secs == 0 {
        return Disposer::new(|| {});
    }
    let stopped = Arc::new((
        std::sync::atomic::AtomicBool::new(false),
        tokio::sync::Notify::new(),
    ));
    let stopped_task = Arc::clone(&stopped);
    let ctx_maint = ctx.clone();
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(interval_secs));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await;
        loop {
            tokio::select! {
                _ = stopped_task.1.notified(), if stopped_task.0.load(std::sync::atomic::Ordering::Acquire) => break,
                _ = ticker.tick() => {
                    if stopped_task.0.load(std::sync::atomic::Ordering::Acquire) {
                        break;
                    }
                    if let Some(store) = ctx_maint.get::<SessionStore>()
                        && let Some(backend) = store.persistence()
                        && let Err(e) = backend.maintain()
                    {
                        tracing_or_log_maint_err(&e);
                    }
                }
            }
        }
    });
    Disposer::new(move || {
        stopped.0.store(true, std::sync::atomic::Ordering::Release);
        stopped.1.notify_waiters();
    })
}

async fn wait_for_shutdown_signal() -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate())?;
        tokio::select! {
            res = tokio::signal::ctrl_c() => { res?; }
            _ = sigterm.recv() => {}
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await?;
        Ok(())
    }
}

async fn graceful_drain_web(ctx: &Context, handle: &WebServerHandle) {
    handle.begin_drain();
    let drain_secs = std::env::var("DSH_DRAIN_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(25);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(drain_secs);
    if let Some(agents) = ctx.get::<AgentRegistry>() {
        while agents.active_count() > 0 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    if let Some(store) = ctx.get::<SessionStore>() {
        for sess in store.list() {
            let _ = store.flush(sess.id()).await;
        }
        if let Some(backend) = store.persistence() {
            let _ = backend.maintain();
        }
    }
    handle.shutdown().await;
}

fn tracing_or_log_maint_err(err: &anyhow::Error) {
    eprintln!("sqlite maintenance failed: {err}");
}

