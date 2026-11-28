//! Settings forms Remote controller aligned with the upstream Settings wire contract.

use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::RpcFailure;
use dsh_settings::{SettingsConflictError, SettingsForms, SettingsPathOpView};
use serde_json::{Value, json};

use crate::{get_service, require_gateway};

/// Settings RPC controller.
pub struct SettingsControllerPlugin;

impl Plugin for SettingsControllerPlugin {
    fn name(&self) -> &'static str {
        "settings-controller"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let gateway = require_gateway(ctx)?;
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("settings/describe", move |_| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let settings = settings_service(&ctx_c)?;
                        let described = settings.describe().map_err(settings_error)?;
                        Ok(serde_json::to_value(described).unwrap_or(Value::Null))
                    })
                });
            }
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("settings/update", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let (ns, patch, revision) = parse_write(&params, "patch")?;
                        let patch = patch.as_object().cloned().ok_or_else(|| {
                            RpcFailure::new(
                                "gateway/bad-request",
                                "settings patch must be an object",
                            )
                        })?;
                        let settings = settings_service(&ctx_c)?;
                        let view = settings
                            .update(&ns, patch, revision)
                            .map_err(|error| settings_error_for(&ns, error))?;
                        Ok(serde_json::to_value(view).unwrap_or(Value::Null))
                    })
                });
            }
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("settings/replace", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let (ns, section, revision) = parse_write(&params, "section")?;
                        let section = section.as_object().cloned().ok_or_else(|| {
                            RpcFailure::new(
                                "gateway/bad-request",
                                "settings section must be an object",
                            )
                        })?;
                        let settings = settings_service(&ctx_c)?;
                        let view = settings
                            .replace(&ns, section, revision)
                            .map_err(|error| settings_error_for(&ns, error))?;
                        Ok(serde_json::to_value(view).unwrap_or(Value::Null))
                    })
                });
            }
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("settings/mutate", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let (ns, raw_ops, revision) = parse_write(&params, "ops")?;
                        let ops: Vec<SettingsPathOpView> = serde_json::from_value(raw_ops)
                            .map_err(|error| {
                                RpcFailure::new(
                                    "gateway/bad-request",
                                    format!("invalid settings path ops: {error}"),
                                )
                            })?;
                        let settings = settings_service(&ctx_c)?;
                        let view = settings
                            .mutate(&ns, ops, revision)
                            .map_err(|error| settings_error_for(&ns, error))?;
                        Ok(serde_json::to_value(view).unwrap_or(Value::Null))
                    })
                });
            }
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("settings/openSettingsDocument", move |_| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let settings = settings_service(&ctx_c)?;
                        let path = settings.prepare_document();
                        open_native_document(&path).map_err(|error| {
                            RpcFailure::new(
                                "settings/open-failed",
                                format!("open settings document: {error}"),
                            )
                        })?;
                        Ok(json!({ "opened": true }))
                    })
                });
            }
            Ok(())
        })
    }
}

fn settings_service(ctx: &Context) -> Result<Arc<SettingsForms>, RpcFailure> {
    get_service::<SettingsForms>(ctx, "settings")
        .ok_or_else(|| RpcFailure::new("unavailable", "settings service not mounted"))
}

fn settings_error(error: anyhow::Error) -> RpcFailure {
    RpcFailure::new("settings/rejected", error.to_string())
}

fn settings_error_for(ns: &str, error: anyhow::Error) -> RpcFailure {
    if let Some(conflict) = error.downcast_ref::<SettingsConflictError>() {
        return RpcFailure {
            details: json!({
                "ns": conflict.ns,
                "expected": conflict.expected,
                "actual": conflict.actual,
            }),
            ..RpcFailure::new("settings/conflict", conflict.to_string())
        };
    }
    RpcFailure {
        details: json!({ "ns": ns }),
        ..RpcFailure::new("settings/rejected", error.to_string())
    }
}

fn parse_write(params: &Value, field: &str) -> Result<(String, Value, Option<u64>), RpcFailure> {
    let args = params.get("args").and_then(Value::as_array);
    let value_at = |index: usize, keys: &[&str]| -> Option<&Value> {
        args.and_then(|args| args.get(index))
            .or_else(|| keys.iter().find_map(|key| params.get(*key)))
    };
    let ns = value_at(0, &["ns", "namespace"])
        .and_then(Value::as_str)
        .filter(|ns| !ns.is_empty())
        .ok_or_else(|| RpcFailure::new("gateway/bad-request", "missing settings namespace"))?
        .to_string();
    let raw = value_at(1, &[field]).ok_or_else(|| {
        RpcFailure::new("gateway/bad-request", format!("missing settings {field}"))
    })?;
    let value = match (field, raw) {
        ("patch" | "section", Value::Object(_)) => raw.clone(),
        ("ops", Value::Array(_)) => raw.clone(),
        _ => {
            return Err(RpcFailure::new(
                "gateway/bad-request",
                format!("invalid settings {field}"),
            ));
        }
    };
    let revision = value_at(2, &["expectedRevision"]).and_then(|value| value.as_u64());
    Ok((ns, value, revision))
}

fn open_native_document(path: &str) -> std::io::Result<()> {
    #[cfg(windows)]
    {
        std::process::Command::new("cmd")
            .args(["/C", "start", "", path])
            .spawn()
            .map(|_| ())
    }
    #[cfg(target_os = "macos")]
    {
        std::process::Command::new("open")
            .arg(path)
            .spawn()
            .map(|_| ())
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        std::process::Command::new("xdg-open")
            .arg(path)
            .spawn()
            .map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_upstream_args_and_object_compatibility() {
        let (ns, patch, revision) = parse_write(
            &json!({ "args": ["llm-deepseek", { "baseURL": "https://example.test" }, 4] }),
            "patch",
        )
        .unwrap();
        assert_eq!(ns, "llm-deepseek");
        assert_eq!(patch["baseURL"], "https://example.test");
        assert_eq!(revision, Some(4));

        let (ns, ops, revision) = parse_write(
            &json!({ "ns": "fixture", "ops": [{ "op": "unset", "path": [] }] }),
            "ops",
        )
        .unwrap();
        assert_eq!(ns, "fixture");
        assert_eq!(ops.as_array().unwrap().len(), 1);
        assert_eq!(revision, None);
    }
}
