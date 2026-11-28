use std::sync::Arc;

use dsh_acp::AcpHandle;
use dsh_boot::{
    compose_profile_entries, compose_profile_entries_from_files, resolve_entries_for_dump,
};
use dsh_cordis::Context;
use dsh_gateway::WebServerHandle;
use dsh_preset::AgentPresetRegistry;
use dsh_sandbox::SandboxMode;
use dsh_sdk::SdkHandle;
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
        let handle = ctx
            .get_named("webServer")
            .and_then(|any| any.downcast::<WebServerHandle>().ok())
            .ok_or_else(|| anyhow::anyhow!("webServer failed to mount in web profile"))?;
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
        tokio::signal::ctrl_c().await?;
        handle.shutdown().await;
    }
    Ok(())
}

