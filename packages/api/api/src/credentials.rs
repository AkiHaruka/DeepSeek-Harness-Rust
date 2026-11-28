use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_credentials::CredentialsService;
use dsh_gateway::RpcFailure;
use serde_json::{Map, Value, json};

use crate::{get_service, require_gateway};

const MAX_DESCRIBE_REFS: usize = 64;

fn is_valid_credential_ref(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn extract_str_arg(params: &Value, idx: usize, keys: &[&str]) -> Option<String> {
    for k in keys {
        if let Some(s) = params.get(*k).and_then(|v| v.as_str()) {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    params
        .get("args")
        .and_then(|a| a.get(idx))
        .or_else(|| params.as_array().and_then(|a| a.get(idx)))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

pub struct CredentialsControllerPlugin;

impl Plugin for CredentialsControllerPlugin {
    fn name(&self) -> &'static str {
        "api-credentials-controller"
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
                gateway.register_rpc("credentials/list", move |_| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let creds = get_service::<CredentialsService>(&ctx_c, "credentials")
                            .ok_or_else(|| {
                                RpcFailure::new("unavailable", "credentials not mounted")
                            })?;
                        let records = creds.list_records();
                        Ok(json!({ "records": records }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("credentials/describe", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let creds = get_service::<CredentialsService>(&ctx_c, "credentials")
                            .ok_or_else(|| {
                                RpcFailure::new("unavailable", "credentials not mounted")
                            })?;
                        let batch_val = params
                            .get("refs")
                            .or_else(|| params.get("args").and_then(|a| a.get(0)))
                            .or_else(|| params.as_array().and_then(|a| a.first()));
                        if let Some(arr) = batch_val.and_then(|v| v.as_array()) {
                            if arr.len() > MAX_DESCRIBE_REFS {
                                return Err(RpcFailure::new(
                                    "gateway/bad-request",
                                    format!("too many credential refs (max {MAX_DESCRIBE_REFS})"),
                                ));
                            }
                            let mut out = Map::new();
                            for item in arr {
                                let name = item.as_str().ok_or_else(|| {
                                    RpcFailure::new(
                                        "gateway/bad-request",
                                        "credential ref must be a string",
                                    )
                                })?;
                                if !is_valid_credential_ref(name) {
                                    return Err(RpcFailure::new(
                                        "gateway/bad-request",
                                        format!("invalid credential ref name {name:?}"),
                                    ));
                                }
                                let info = creds.describe(name);
                                let mut obj = serde_json::to_value(&info).unwrap_or(Value::Null);
                                if let Some(m) = obj.as_object_mut() {
                                    m.insert("exists".into(), json!(info.configured));
                                }
                                out.insert(name.to_string(), obj);
                            }
                            return Ok(Value::Object(out));
                        }
                        let key = extract_str_arg(&params, 0, &["key", "ref"]).ok_or_else(|| {
                            RpcFailure::new("invalid_params", "missing key or refs")
                        })?;
                        if !is_valid_credential_ref(&key) {
                            return Err(RpcFailure::new(
                                "gateway/bad-request",
                                format!("invalid credential ref name {key:?}"),
                            ));
                        }
                        Ok(json!({ "info": creds.describe(&key) }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                let gw = Arc::clone(&gateway);
                gateway.register_rpc("credentials/set", move |params| {
                    let ctx_c = ctx_c.clone();
                    let gw = Arc::clone(&gw);
                    Box::pin(async move {
                        let creds = get_service::<CredentialsService>(&ctx_c, "credentials")
                            .ok_or_else(|| {
                                RpcFailure::new("unavailable", "credentials not mounted")
                            })?;
                        let key = extract_str_arg(&params, 0, &["key", "ref"]).ok_or_else(|| {
                            RpcFailure::new("invalid_params", "missing key/ref")
                        })?;
                        if !is_valid_credential_ref(&key) {
                            return Err(RpcFailure::new(
                                "gateway/bad-request",
                                format!("invalid credential ref name {key:?}"),
                            ));
                        }
                        let value = extract_str_arg(&params, 1, &["value"])
                            .ok_or_else(|| RpcFailure::new("invalid_params", "missing value"))?;
                        creds
                            .set_ref(&key, &value)
                            .map_err(|e| RpcFailure::new("credentials_error", e.to_string()))?;
                        gw.emit_remote_event("credentials/reference-updated", json!([key]));
                        Ok(json!({ "ok": true }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                let gw = Arc::clone(&gateway);
                gateway.register_rpc("credentials/unset", move |params| {
                    let ctx_c = ctx_c.clone();
                    let gw = Arc::clone(&gw);
                    Box::pin(async move {
                        let creds = get_service::<CredentialsService>(&ctx_c, "credentials")
                            .ok_or_else(|| {
                                RpcFailure::new("unavailable", "credentials not mounted")
                            })?;
                        let key = extract_str_arg(&params, 0, &["key", "ref"]).ok_or_else(|| {
                            RpcFailure::new("invalid_params", "missing key/ref")
                        })?;
                        if !is_valid_credential_ref(&key) {
                            return Err(RpcFailure::new(
                                "gateway/bad-request",
                                format!("invalid credential ref name {key:?}"),
                            ));
                        }
                        let removed = creds
                            .unset_ref(&key)
                            .map_err(|e| RpcFailure::new("credentials_error", e.to_string()))?;
                        gw.emit_remote_event("credentials/reference-updated", json!([key]));
                        Ok(json!({ "removed": removed }))
                    })
                });
            }

            Ok(())
        })
    }
}
