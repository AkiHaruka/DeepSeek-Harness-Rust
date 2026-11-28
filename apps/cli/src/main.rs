//! Unified `dsh` CLI binary aligned with upstream DeepSeek Harness (`4b399c39a6`).

mod args;
mod profiles;
mod registry;
mod runner;

use crate::args::{load_dotenv_single_threaded, parse_args, HELP_TEXT};
use crate::runner::async_main;

fn main() -> anyhow::Result<()> {
    // Load `.env` strictly before starting the multi-threaded Tokio runtime.
    unsafe {
        load_dotenv_single_threaded();
    }

    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();

    let cli = parse_args()?;
    if cli.help {
        println!("{HELP_TEXT}");
        return Ok(());
    }

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    rt.block_on(async_main(cli))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use dsh_boot::{compose_profile_entries, compose_profile_entries_from_files, resolve_entries_for_dump};
    use dsh_cordis::Context;
    use dsh_gateway::WebServerHandle;
    use serde_json::{json, Map, Value};
    use crate::profiles::*;
    use crate::registry::build_plugin_registry;

    #[test]
    fn sdk_sdk_minimal_and_acp_profiles_resolve_for_dump_config() {
        let ctx = Context::root();
        let mut startup = Map::new();
        startup.insert("task".into(), Value::Null);
        startup.insert("sessionId".into(), Value::Null);
        startup.insert("json".into(), Value::Bool(false));
        startup.insert("additionalWritableRoots".into(), Value::Array(Vec::new()));
        ctx.provide_named("headlessStartup", Arc::new(startup));

        for (profile, base_slices) in [
            ("headless", vec![BASE_PATCH_YAML, HEADLESS_PATCH_YAML]),
            ("sdk", vec![BASE_PATCH_YAML, SDK_PATCH_YAML]),
            ("sdk-minimal", vec![SDK_MINIMAL_PATCH_YAML]),
            ("acp", vec![BASE_PATCH_YAML, ACP_PATCH_YAML]),
        ] {
            let entries = compose_profile_entries(&base_slices, profile, &[]).unwrap();
            let dumped = resolve_entries_for_dump(&entries, &ctx).unwrap();
            assert!(
                dumped.as_array().is_some_and(|a| !a.is_empty()),
                "profile {profile} dumped empty"
            );
        }
    }

    #[tokio::test]
    async fn web_profile_mounts_webserver_and_serves_rpc() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();

        let mut startup = Map::new();
        startup.insert("task".into(), Value::Null);
        startup.insert("sessionId".into(), Value::Null);
        startup.insert("json".into(), Value::Bool(false));
        startup.insert("additionalWritableRoots".into(), Value::Array(Vec::new()));
        ctx.provide_named("headlessStartup", Arc::new(startup));

        let mut web_startup = Map::new();
        web_startup.insert("host".into(), Value::String("127.0.0.1".into()));
        web_startup.insert("port".into(), Value::Number(0.into()));
        web_startup.insert("trustedHosts".into(), Value::Array(Vec::new()));
        web_startup.insert("openBrowser".into(), Value::Bool(false));
        ctx.provide_named("webStartup", Arc::new(web_startup));

        let mut entries =
            compose_profile_entries(&[BASE_PATCH_YAML, WEB_PATCH_YAML], "web", &[]).unwrap();
        for e in &mut entries {
            if e.id.as_deref() == Some("credentials-local") {
                e.config = json!({ "path": dir.path().join(".credentials.yaml").to_string_lossy() });
            } else if e.id.as_deref() == Some("storage-json") {
                e.config = json!({ "root": dir.path().join("storages").to_string_lossy() });
            } else if e.id.as_deref() == Some("storage-sqlite") {
                e.config = json!({ "path": dir.path().join("storages").join("kv.sqlite").to_string_lossy() });
            } else if e.id.as_deref() == Some("session-persistence-jsonl") {
                e.config = json!({ "root": dir.path().join("sessions").to_string_lossy() });
            } else if e.id.as_deref() == Some("session-query-sqlite") {
                e.config = json!({
                    "path": dir.path().join("indexes").join("session-query.sqlite").to_string_lossy(),
                    "openAt": "first-search"
                });
            } else if e.id.as_deref() == Some("config-editor") {
                e.config = json!({
                    "patchPath": dir.path().join("cordis.patch.yml").to_string_lossy(),
                });
            } else if e.id.as_deref() == Some("plugin-runtime") {
                e.config = json!({
                    "pluginDirs": [],
                    "requireTrust": true,
                    "watch": false
                });
            }
        }

        let registry = build_plugin_registry();
        registry.mount_entries(&ctx, &entries).await.unwrap();

        let handle = ctx
            .get_named("webServer")
            .and_then(|any| any.downcast::<WebServerHandle>().ok())
            .expect("webServer must be mounted by WEB_PATCH_YAML");

        let client = reqwest::Client::new();
        let conn: Value = client
            .post(format!("{}/connect", handle.base_url()))
            .json(&json!({ "token": handle.launch_token() }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let bearer = conn["token"].as_str().unwrap();

        let list_res: Value = client
            .post(format!("{}/api/session/list", handle.base_url()))
            .bearer_auth(bearer)
            .json(&json!({
                "type": "client-request",
                "rpcId": "cli-smoke-1",
                "method": "session/list",
                "payload": {}
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(list_res["result"]["ok"], true);

        let inv_res: Value = client
            .post(format!("{}/api/pluginInventory/list", handle.base_url()))
            .bearer_auth(bearer)
            .json(&json!({
                "type": "client-request",
                "rpcId": "cli-smoke-inv",
                "method": "pluginInventory/list",
                "payload": {}
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(inv_res["result"]["ok"], true);
        assert_eq!(inv_res["result"]["value"]["managementAvailable"], true);

        let apps_res = client
            .get(format!("{}/api/open-in-app/apps", handle.base_url()))
            .bearer_auth(bearer)
            .send()
            .await
            .unwrap();
        assert_eq!(apps_res.status(), 200);

        ctx.dispose();
        handle.shutdown().await;
    }

    #[tokio::test]
    async fn mounts_unmodified_upstream_sdk_app_and_sdk_minimal_bundles() {
        let upstream = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../..")
            .join("deepseek-harness/packages/bundle");
        let base_patch = upstream.join("base/cordis.patch.yml");
        let sdk_app_patch = upstream.join("sdk-app/cordis.patch.yml");
        let sdk_minimal_patch = upstream.join("sdk-minimal/cordis.patch.yml");
        if !base_patch.exists() || !sdk_app_patch.exists() || !sdk_minimal_patch.exists() {
            return;
        }

        for (profile, bundles) in [
            ("sdk", vec![base_patch.as_path(), sdk_app_patch.as_path()]),
            ("sdk-minimal", vec![sdk_minimal_patch.as_path()]),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let ctx = Context::root();
            let mut startup = Map::new();
            startup.insert("task".into(), Value::Null);
            startup.insert("sessionId".into(), Value::Null);
            startup.insert("json".into(), Value::Bool(false));
            startup.insert("additionalWritableRoots".into(), Value::Array(Vec::new()));
            ctx.provide_named("headlessStartup", Arc::new(startup));

            let mut entries = compose_profile_entries_from_files(&bundles, profile, &[]).unwrap();
            for e in &mut entries {
                if matches!(
                    e.id.as_deref(),
                    Some("session-persistence-jsonl") | Some("sessions")
                ) {
                    e.config = json!({ "root": dir.path().join("sessions").to_string_lossy() });
                } else if e.id.as_deref() == Some("credentials-local") {
                    e.config = json!({ "path": dir.path().join(".credentials.yaml").to_string_lossy() });
                } else if e.id.as_deref() == Some("sdk-jsonrpc-server") {
                    e.config = json!({ "transport": "deferred" });
                }
            }
            let registry = build_plugin_registry();
            let mounted = registry.mount_entries(&ctx, &entries).await.unwrap();
            assert!(mounted.iter().any(|n| n == "sdk-jsonrpc-server"), "profile {profile} did not mount sdk-jsonrpc-server");
            assert!(ctx.has_service("loader"), "profile {profile} missing loader service");
            assert!(ctx.has_service("sdkSessionActivation"), "profile {profile} missing sdkSessionActivation");
            if profile == "sdk" {
                assert!(ctx.has_service("schedules"), "sdk-app profile failed to mount schedule after sdkSessionActivation");
            }
            ctx.dispose();
        }
    }
}
