//! Live plugin inventory aggregator (`@deepseek-ai/dsh-host-plugin-inventory`).

use std::sync::Arc;

use dsh_boot::config_editor::ManagedPatchRow;
use dsh_boot::{ConfigEditorService, EntryOptions};
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::{RemoteAccessService, RpcFailure, TypertGatewayService};
use dsh_plugin_runtime::{ManagedPluginView, PluginRuntimeService};
use parking_lot::RwLock;
use serde::Serialize;
use serde_json::Value;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginInventorySnapshot {
    pub runtime_entries: Vec<ManagedPatchRow>,
    pub external_plugins: Vec<ManagedPluginView>,
    pub management_available: bool,
}

pub struct PluginInventoryService {
    ctx: Context,
    base_entries: RwLock<Vec<EntryOptions>>,
}

impl PluginInventoryService {
    pub fn new(ctx: &Context, base_entries: Vec<EntryOptions>) -> Arc<Self> {
        let svc = Arc::new(Self {
            ctx: ctx.clone(),
            base_entries: RwLock::new(base_entries),
        });
        ctx.provide_named("pluginInventory", Arc::clone(&svc));
        svc
    }

    pub fn set_base_entries(&self, entries: Vec<EntryOptions>) {
        *self.base_entries.write() = entries;
    }

    pub fn snapshot(&self) -> PluginInventorySnapshot {
        let cfg_editor = self
            .ctx
            .get_named("configEditor")
            .and_then(|v| v.downcast::<ConfigEditorService>().ok());
        let plugin_rt = self
            .ctx
            .get_named("pluginRuntime")
            .and_then(|v| v.downcast::<PluginRuntimeService>().ok());

        let base = self.base_entries.read().clone();
        let runtime_entries = cfg_editor
            .as_ref()
            .and_then(|ce| ce.list_effective_rows(&base).ok())
            .unwrap_or_default();
        let external_plugins = plugin_rt
            .as_ref()
            .map(|rt| rt.list_plugins())
            .unwrap_or_default();
        let management_available = cfg_editor.is_some() || plugin_rt.is_some();

        PluginInventorySnapshot {
            runtime_entries,
            external_plugins,
            management_available,
        }
    }
}

pub struct PluginInventoryPlugin;

impl Plugin for PluginInventoryPlugin {
    fn name(&self) -> &'static str {
        "plugin-inventory"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let base: Vec<EntryOptions> = config
                .get("baseEntries")
                .and_then(|v| serde_json::from_value(v.clone()).ok())
                .unwrap_or_default();
            let svc = PluginInventoryService::new(ctx, base);

            if let Some(gw) = ctx
                .get_named("typertGateway")
                .and_then(|v| v.downcast::<TypertGatewayService>().ok())
            {
                let svc_c = Arc::clone(&svc);
                let ctx_c = ctx.clone();
                gw.register_rpc("pluginInventory/list", move |_| {
                    let svc_c = Arc::clone(&svc_c);
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        if let Some(ra) = ctx_c
                            .get_named("remoteAccess")
                            .and_then(|v| v.downcast::<RemoteAccessService>().ok())
                            && !ra.current_is_owner()
                        {
                            return Err(RpcFailure::new("forbidden", "owner access required"));
                        }
                        serde_json::to_value(svc_c.snapshot())
                            .map_err(|e| RpcFailure::new("internal", e.to_string()))
                    })
                });
            }

            Ok(())
        })
    }
}
