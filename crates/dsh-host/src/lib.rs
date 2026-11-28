#![forbid(unsafe_code)]
//! Host Desktop / Local BFF integrations (`open-in-app`, `directory-picker-native`, `plugin-inventory`).

pub mod directory_picker;
pub mod open_in_app;
pub mod plugin_inventory;

pub use directory_picker::{
    DirectoryBrowseResult, DirectoryEntry, DirectoryPickerConfig, DirectoryPickerPlugin,
    DirectoryPickerService,
};
pub use open_in_app::{
    OPEN_IN_APP_APPS_PATH, OPEN_IN_APP_ICON_PREFIX, OPEN_IN_APP_OPEN_PATH, OpenInAppConfig,
    OpenInAppEntry, OpenInAppPlugin, OpenInAppService,
};
pub use plugin_inventory::{PluginInventoryPlugin, PluginInventoryService, PluginInventorySnapshot};

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;
    use dsh_boot::ConfigEditorPlugin;
    use dsh_cordis::{Context, Plugin};
    use dsh_gateway::{
        ApiGatewayPlugin, PeerPrincipal, RemoteAccessPlugin, RemoteAccessService,
        TypertGatewayService, WebServerHandle, WebServerPlugin,
    };
    use dsh_plugin_runtime::PluginRuntimePlugin;
    use dsh_storage::{StorageJsonPlugin, StoragePlugin};
    use dsh_tools::ToolsPlugin;
    use serde_json::{Value, json};
    use std::sync::Arc;

    #[tokio::test]
    async fn open_in_app_directory_picker_and_plugin_inventory_work_for_owner_and_block_peers() {
        let tmp = tempfile::tempdir().unwrap();
        let bin_dir = tmp.path().join("bin");
        let work_dir = tmp.path().join("project");
        let storage_root = tmp.path().join("storage");
        std::fs::create_dir_all(&bin_dir).unwrap();
        std::fs::create_dir_all(&work_dir).unwrap();
        std::fs::create_dir_all(work_dir.join("sub")).unwrap();

        // Create a dummy executable for `code`
        #[cfg(windows)]
        let fake_code = bin_dir.join("code.cmd");
        #[cfg(windows)]
        std::fs::write(&fake_code, "@echo off\r\nexit /b 0\r\n").unwrap();
        #[cfg(not(windows))]
        let fake_code = bin_dir.join("code");
        #[cfg(not(windows))]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::write(&fake_code, "#!/bin/sh\nexit 0\n").unwrap();
            std::fs::set_permissions(&fake_code, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        let ctx = Context::root();
        StoragePlugin
            .apply(&ctx, json!({ "root": storage_root }))
            .await
            .unwrap();
        StorageJsonPlugin
            .apply(&ctx, json!({ "root": storage_root }))
            .await
            .unwrap();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        ApiGatewayPlugin.apply(&ctx, Value::Null).await.unwrap();
        RemoteAccessPlugin.apply(&ctx, Value::Null).await.unwrap();
        WebServerPlugin
            .apply(&ctx, json!({ "host": "127.0.0.1", "port": 0 }))
            .await
            .unwrap();

        let patch_path = tmp.path().join("cordis.patch.yml");
        ConfigEditorPlugin
            .apply(&ctx, json!({ "patchPath": patch_path }))
            .await
            .unwrap();
        PluginRuntimePlugin
            .apply(&ctx, json!({ "pluginDirs": [tmp.path().join("plugins")], "watch": false }))
            .await
            .unwrap();
        OpenInAppPlugin
            .apply(
                &ctx,
                json!({
                    "searchDirs": [bin_dir],
                    "allowWhenSsh": true
                }),
            )
            .await
            .unwrap();
        DirectoryPickerPlugin
            .apply(&ctx, json!({ "defaultRoot": work_dir }))
            .await
            .unwrap();
        PluginInventoryPlugin
            .apply(
                &ctx,
                json!({
                    "baseEntries": [{ "id": "p1", "name": "core" }]
                }),
            )
            .await
            .unwrap();

        let handle = ctx
            .get_named("webServer")
            .and_then(|v| v.downcast::<WebServerHandle>().ok())
            .unwrap();
        let base = handle.base_url();
        let client = reqwest::Client::new();
        let conn: Value = client
            .post(format!("{base}/connect"))
            .json(&json!({ "token": handle.launch_token() }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let owner_bearer = conn["token"].as_str().unwrap().to_string();

        // Owner sees vscode + icon
        let apps_resp = client
            .get(format!("{base}{OPEN_IN_APP_APPS_PATH}"))
            .header(reqwest::header::AUTHORIZATION, format!("Bearer {owner_bearer}"))
            .send()
            .await
            .unwrap();
        assert_eq!(apps_resp.status(), StatusCode::OK);
        let apps_json: Value = apps_resp.json().await.unwrap();
        assert!(
            apps_json["apps"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v == "vscode")
        );

        let icon_resp = client
            .get(format!("{base}{OPEN_IN_APP_ICON_PREFIX}vscode"))
            .header(reqwest::header::AUTHORIZATION, format!("Bearer {owner_bearer}"))
            .send()
            .await
            .unwrap();
        assert_eq!(icon_resp.status(), StatusCode::OK);
        assert!(icon_resp.text().await.unwrap().contains("<svg"));

        // Owner open rejects relative path & missing dir, accepts valid dir
        let bad_rel = client
            .post(format!("{base}{OPEN_IN_APP_OPEN_PATH}"))
            .header(reqwest::header::AUTHORIZATION, format!("Bearer {owner_bearer}"))
            .json(&json!({ "app": "vscode", "path": "relative/path" }))
            .send()
            .await
            .unwrap();
        assert_eq!(bad_rel.status(), StatusCode::BAD_REQUEST);

        let missing = client
            .post(format!("{base}{OPEN_IN_APP_OPEN_PATH}"))
            .header(reqwest::header::AUTHORIZATION, format!("Bearer {owner_bearer}"))
            .json(&json!({ "app": "vscode", "path": work_dir.join("missing") }))
            .send()
            .await
            .unwrap();
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);

        let ok_open = client
            .post(format!("{base}{OPEN_IN_APP_OPEN_PATH}"))
            .header(reqwest::header::AUTHORIZATION, format!("Bearer {owner_bearer}"))
            .json(&json!({ "app": "vscode", "path": work_dir }))
            .send()
            .await
            .unwrap();
        assert_eq!(ok_open.status(), StatusCode::OK);

        // Peer is blocked (403 Forbidden) from open-in-app HTTP routes
        let ra = ctx
            .get_named("remoteAccess")
            .and_then(|v| v.downcast::<RemoteAccessService>().ok())
            .unwrap();
        let peer_tok = ra.issue_peer_token(PeerPrincipal::peer("guest", "p-host"));
        let peer_apps = client
            .get(format!("{base}{OPEN_IN_APP_APPS_PATH}"))
            .header(reqwest::header::AUTHORIZATION, format!("Bearer {peer_tok}"))
            .send()
            .await
            .unwrap();
        assert_eq!(peer_apps.status(), StatusCode::FORBIDDEN);

        // Directory picker + plugin inventory RPCs
        let gw = ctx
            .get_named("typertGateway")
            .and_then(|v| v.downcast::<TypertGatewayService>().ok())
            .unwrap();
        let browse = (gw.get_rpc("directoryPicker/browse").unwrap())(json!({})).await.unwrap();
        assert_eq!(browse["entries"][0]["name"], "sub");

        let inv = (gw.get_rpc("pluginInventory/list").unwrap())(json!({})).await.unwrap();
        assert_eq!(inv["managementAvailable"], true);
        assert_eq!(inv["runtimeEntries"][0]["id"], "p1");

        let _ = Arc::strong_count(&ra);
        ctx.dispose();
        handle.shutdown().await;
    }
}
