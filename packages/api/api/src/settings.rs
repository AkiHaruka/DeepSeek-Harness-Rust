use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use dsh_boot::ConfigEditorService;
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::RpcFailure;
use dsh_storage::StorageJsonService;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::{get_service, require_gateway};

const SETTINGS_DOMAIN: &str = "settings";
const DEFAULT_SETTINGS_NS: &str = "settings";
const BUILTIN_NAMESPACES: &[&str] = &[
    "settings",
    "llm",
    "llm-deepseek",
    "agent-preset-registry",
    "permission-presets",
    "web",
    "schedule",
    "telemetry",
];

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct StoredNamespace {
    #[serde(default)]
    revision: u64,
    #[serde(default)]
    values: Map<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct StoredSettings {
    revision: u64,
    #[serde(default)]
    values: Map<String, Value>,
    #[serde(default)]
    namespaces: BTreeMap<String, StoredNamespace>,
}

fn is_secret_key(k: &str) -> bool {
    let lower = k.to_ascii_lowercase();
    lower.contains("key")
        || lower.contains("secret")
        || lower.contains("token")
        || lower.contains("password")
}

fn redact_map(map: &Map<String, Value>) -> Map<String, Value> {
    let mut out = Map::new();
    for (k, v) in map {
        if is_secret_key(k) {
            let is_set = match v {
                Value::String(s) => !s.is_empty(),
                Value::Bool(b) => *b,
                _ => !v.is_null(),
            };
            out.insert(k.clone(), json!({ "set": is_set }));
        } else if let Some(obj) = v.as_object() {
            out.insert(k.clone(), Value::Object(redact_map(obj)));
        } else {
            out.insert(k.clone(), v.clone());
        }
    }
    out
}

fn namespace_view(
    ns: &str,
    revision: u64,
    user_map: &Map<String, Value>,
    base_map: &Map<String, Value>,
) -> Value {
    let mut merged = base_map.clone();
    for (k, v) in user_map {
        merged.insert(k.clone(), v.clone());
    }
    json!({
        "autoGenerate": true,
        "ns": ns,
        "schema": { "type": "object", "properties": {} },
        "value": redact_map(&merged),
        "base": redact_map(base_map),
        "user": redact_map(user_map),
        "applies": "live",
        "secrets": [],
        "revision": revision,
    })
}

fn describe_settings(ctx: &Context, stored: &StoredSettings) -> Value {
    let mut ns_names: BTreeSet<String> = BUILTIN_NAMESPACES
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    for k in stored.namespaces.keys() {
        ns_names.insert(k.clone());
    }
    let cfg_editor = get_service::<ConfigEditorService>(ctx, "configEditor");
    let mut ns_views = Vec::new();
    for ns in ns_names {
        let user_entry = stored.namespaces.get(&ns);
        let user_map = if ns == DEFAULT_SETTINGS_NS {
            user_entry
                .map(|n| n.values.clone())
                .filter(|m| !m.is_empty())
                .unwrap_or_else(|| stored.values.clone())
        } else {
            user_entry.map(|n| n.values.clone()).unwrap_or_default()
        };
        let rev = user_entry
            .map(|n| n.revision)
            .filter(|&r| r > 0)
            .unwrap_or(stored.revision);
        ns_views.push(namespace_view(&ns, rev, &user_map, &Map::new()));
    }

    let mut env_status = BTreeMap::new();
    for var in ["DEEPSEEK_API_KEY", "DEEPSEEK_BASE_URL"] {
        let present = std::env::var(var).map(|s| !s.is_empty()).unwrap_or(false);
        env_status.insert(var, json!({ "set": present }));
    }

    json!({
        "writable": true,
        "hasDocument": cfg_editor.is_some(),
        "namespaces": ns_views,
        "revision": stored.revision,
        "values": redact_map(&stored.values),
        "secrets": env_status,
    })
}

fn apply_path_mutation(root: &mut Map<String, Value>, op: &Value) -> Result<(), RpcFailure> {
    let kind = op
        .get("kind")
        .or_else(|| op.get("op"))
        .and_then(|v| v.as_str())
        .unwrap_or("set");
    let path: Vec<String> = if let Some(arr) = op.get("path").and_then(|v| v.as_array()) {
        arr.iter()
            .filter_map(|v| v.as_str().map(ToString::to_string))
            .collect()
    } else if let Some(s) = op.get("path").and_then(|v| v.as_str()) {
        s.split('.')
            .filter(|seg| !seg.is_empty())
            .map(ToString::to_string)
            .collect()
    } else {
        Vec::new()
    };
    if path.is_empty() {
        return Err(RpcFailure::new(
            "gateway/bad-request",
            "settings/mutate op requires non-empty path",
        ));
    }
    let last_idx = path.len() - 1;
    let mut cur = root;
    for seg in &path[..last_idx] {
        let entry = cur
            .entry(seg.clone())
            .or_insert_with(|| Value::Object(Map::new()));
        if !entry.is_object() {
            *entry = Value::Object(Map::new());
        }
        cur = entry
            .as_object_mut()
            .ok_or_else(|| RpcFailure::new("gateway/bad-request", "invalid object path"))?;
    }
    let leaf = &path[last_idx];
    match kind {
        "unset" | "delete" | "remove" => {
            cur.remove(leaf);
        }
        "set" => {
            let val = op.get("value").cloned().unwrap_or(Value::Null);
            if val.is_null() {
                cur.remove(leaf);
            } else {
                cur.insert(leaf.clone(), val);
            }
        }
        other => {
            return Err(RpcFailure::new(
                "gateway/bad-request",
                format!("unsupported settings/mutate op kind {other:?}"),
            ));
        }
    }
    Ok(())
}

fn resolve_settings_args(params: &Value) -> (String, Option<Value>, Option<u64>) {
    if let Some(arr) = params
        .get("args")
        .and_then(|v| v.as_array())
        .or_else(|| params.as_array())
    {
        let ns = arr
            .first()
            .and_then(|v| v.as_str())
            .map(ToString::to_string)
            .unwrap_or_else(|| DEFAULT_SETTINGS_NS.to_string());
        let body = arr.get(1).cloned();
        let rev = arr.get(2).and_then(|v| v.as_u64());
        return (ns, body, rev);
    }
    let ns = params
        .get("ns")
        .and_then(|v| v.as_str())
        .map(ToString::to_string)
        .unwrap_or_else(|| DEFAULT_SETTINGS_NS.to_string());
    let body = params
        .get("ops")
        .or_else(|| params.get("values"))
        .or_else(|| params.get("patch"))
        .or_else(|| params.get("section"))
        .cloned();
    let expected = params.get("expectedRevision").and_then(|v| v.as_u64());
    (ns, body, expected)
}

#[derive(Clone, Copy)]
enum WriteMode {
    Update,
    Replace,
    Mutate,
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
                        Ok(describe_settings(&ctx_c, &stored))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("settings/openSettingsDocument", move |_| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        if let Some(storage) = get_service::<StorageJsonService>(&ctx_c, "storage")
                        {
                            let _ = storage.modify_domain::<StoredSettings, _, ()>(
                                SETTINGS_DOMAIN,
                                |_| Ok(()),
                            );
                        }
                        Ok(json!({ "opened": true }))
                    })
                });
            }

            for (endpoint, mode) in [
                ("settings/update", WriteMode::Update),
                ("settings/replace", WriteMode::Replace),
                ("settings/mutate", WriteMode::Mutate),
            ] {
                let ctx_c = ctx.clone();
                let gw = Arc::clone(&gateway);
                gateway.register_rpc(endpoint, move |params| {
                    let ctx_c = ctx_c.clone();
                    let gw = Arc::clone(&gw);
                    Box::pin(async move {
                        let storage = get_service::<StorageJsonService>(&ctx_c, "storage")
                            .ok_or_else(|| RpcFailure::new("unavailable", "storage not mounted"))?;
                        let (ns, payload_opt, expected) = resolve_settings_args(&params);

                        let outcome: Result<(Value, u64, Value), RpcFailure> = storage
                            .modify_domain::<StoredSettings, _, Result<(Value, u64, Value), RpcFailure>>(
                                SETTINGS_DOMAIN,
                                |stored| {
                                    let cur_rev = stored
                                        .namespaces
                                        .get(&ns)
                                        .map(|n| n.revision)
                                        .filter(|&r| r > 0)
                                        .unwrap_or(stored.revision);
                                    if let Some(exp) = expected
                                        && exp != cur_rev
                                        && exp != stored.revision
                                    {
                                        return Ok(Err(RpcFailure::new(
                                            "settings/conflict",
                                            format!(
                                                "settings revision mismatch: expected {exp}, current {cur_rev}"
                                            ),
                                        )));
                                    }

                                    let mut target = if ns == DEFAULT_SETTINGS_NS {
                                        stored
                                            .namespaces
                                            .get(&ns)
                                            .map(|n| n.values.clone())
                                            .filter(|m| !m.is_empty())
                                            .unwrap_or_else(|| stored.values.clone())
                                    } else {
                                        stored
                                            .namespaces
                                            .get(&ns)
                                            .map(|n| n.values.clone())
                                            .unwrap_or_default()
                                    };

                                    match mode {
                                        WriteMode::Replace => {
                                            target = payload_opt
                                                .and_then(|v| v.as_object().cloned())
                                                .unwrap_or_default();
                                        }
                                        WriteMode::Update => {
                                            if let Some(values) =
                                                payload_opt.and_then(|v| v.as_object().cloned())
                                            {
                                                for (k, v) in values {
                                                    if v.is_null() {
                                                        target.remove(&k);
                                                    } else {
                                                        target.insert(k, v);
                                                    }
                                                }
                                            }
                                        }
                                        WriteMode::Mutate => {
                                            let ops = payload_opt
                                                .and_then(|v| v.as_array().cloned())
                                                .ok_or_else(|| {
                                                    RpcFailure::new(
                                                        "gateway/bad-request",
                                                        "settings/mutate requires ops array",
                                                    )
                                                });
                                            match ops {
                                                Ok(list) => {
                                                    for op in list {
                                                        if let Err(e) =
                                                            apply_path_mutation(&mut target, &op)
                                                        {
                                                            return Ok(Err(e));
                                                        }
                                                    }
                                                }
                                                Err(e) => return Ok(Err(e)),
                                            }
                                        }
                                    }

                                    stored.revision += 1;
                                    let ns_rev = cur_rev + 1;
                                    if ns == DEFAULT_SETTINGS_NS {
                                        stored.values = target.clone();
                                    }
                                    stored.namespaces.insert(
                                        ns.clone(),
                                        StoredNamespace {
                                            revision: ns_rev,
                                            values: target.clone(),
                                        },
                                    );
                                    let full = describe_settings(&ctx_c, stored);
                                    let view = namespace_view(&ns, ns_rev, &target, &Map::new());
                                    Ok(Ok((full, ns_rev, view)))
                                },
                            )
                            .map_err(|e| RpcFailure::new("storage_error", e.to_string()))?;

                        let (described, ns_rev, ns_view) = outcome?;
                        gw.emit_remote_event("settings/updated", described.clone());
                        gw.emit_remote_event(
                            "settings/document-updated",
                            json!([ns, ns_rev]),
                        );
                        let mut reply = described;
                        if let Some(obj) = reply.as_object_mut()
                            && let Some(ns_obj) = ns_view.as_object()
                        {
                            for (k, v) in ns_obj {
                                if !obj.contains_key(k) {
                                    obj.insert(k.clone(), v.clone());
                                }
                            }
                        }
                        Ok(reply)
                    })
                });
            }
            Ok(())
        })
    }
}
