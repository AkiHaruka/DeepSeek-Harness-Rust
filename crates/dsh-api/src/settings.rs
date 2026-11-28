use std::collections::BTreeMap;
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::RpcFailure;
use dsh_storage::StorageJsonService;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::{get_service, require_gateway};

const SETTINGS_DOMAIN: &str = "settings";

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct StoredSettings {
    revision: u64,
    #[serde(default)]
    values: serde_json::Map<String, Value>,
}

fn describe_settings(stored: &StoredSettings) -> Value {
    let mut redacted_values = serde_json::Map::new();
    for (k, v) in &stored.values {
        let lower = k.to_lowercase();
        if lower.contains("key") || lower.contains("secret") || lower.contains("token") {
            let is_set = match v {
                Value::String(s) => !s.is_empty(),
                Value::Bool(b) => *b,
                _ => !v.is_null(),
            };
            redacted_values.insert(k.clone(), json!({ "set": is_set }));
        } else {
            redacted_values.insert(k.clone(), v.clone());
        }
    }

    let mut env_status = BTreeMap::new();
    for var in ["DEEPSEEK_API_KEY", "DEEPSEEK_BASE_URL"] {
        let present = std::env::var(var).map(|s| !s.is_empty()).unwrap_or(false);
        env_status.insert(var, json!({ "set": present }));
    }

    json!({
        "revision": stored.revision,
        "values": redacted_values,
        "secrets": env_status,
    })
}

pub struct SettingsControllerPlugin;

impl Plugin for SettingsControllerPlugin {
    fn name(&self) -> &'static str {
        "settings-controller"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        _config: Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let gateway = require_gateway(ctx)?;
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("settings/describe", move |_| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let storage = get_service::<StorageJsonService>(&ctx_c, "storage")
                            .ok_or_else(|| RpcFailure::new("unavailable", "storage not mounted"))?;
                        let stored = storage
                            .read_domain::<StoredSettings>(SETTINGS_DOMAIN)
                            .map_err(|e| RpcFailure::new("storage_error", e.to_string()))?
                            .unwrap_or_default();
                        Ok(describe_settings(&stored))
                    })
                });
            }

            for (endpoint, replace_mode) in [("settings/update", false), ("settings/replace", true)] {
                let ctx_c = ctx.clone();
                let gw = Arc::clone(&gateway);
                gateway.register_rpc(endpoint, move |params| {
                    let ctx_c = ctx_c.clone();
                    let gw = Arc::clone(&gw);
                    Box::pin(async move {
                        let storage = get_service::<StorageJsonService>(&ctx_c, "storage")
                            .ok_or_else(|| RpcFailure::new("unavailable", "storage not mounted"))?;
                        let expected = params.get("expectedRevision").and_then(|v| v.as_u64());
                        let patch_obj = params
                            .get("values")
                            .or_else(|| params.get("patch"))
                            .or_else(|| params.get("section"))
                            .and_then(|v| v.as_object())
                            .cloned();

                        let outcome: Result<Value, RpcFailure> = storage
                            .modify_domain::<StoredSettings, _, Result<Value, RpcFailure>>(
                                SETTINGS_DOMAIN,
                                |stored| {
                                    if let Some(exp) = expected
                                        && exp != stored.revision
                                    {
                                        return Ok(Err(RpcFailure::new(
                                            "settings/conflict",
                                            format!(
                                                "settings revision mismatch: expected {exp}, current {}",
                                                stored.revision
                                            ),
                                        )));
                                    }
                                    if replace_mode {
                                        stored.values = patch_obj.unwrap_or_default();
                                    } else if let Some(values) = patch_obj {
                                        for (k, v) in values {
                                            if v.is_null() {
                                                stored.values.remove(&k);
                                            } else {
                                                stored.values.insert(k, v);
                                            }
                                        }
                                    }
                                    stored.revision += 1;
                                    Ok(Ok(describe_settings(stored)))
                                },
                            )
                            .map_err(|e| RpcFailure::new("storage_error", e.to_string()))?;

                        let described = outcome?;
                        gw.emit_remote_event("settings/updated", described.clone());
                        Ok(described)
                    })
                });
            }
            Ok(())
        })
    }
}
