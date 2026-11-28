//! Owner-only directory browser & native picker seam (`@deepseek-ai/dsh-host-directory-picker-native`).

use std::path::{Path, PathBuf};
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::{RemoteAccessService, RpcFailure, TypertGatewayService};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct DirectoryPickerConfig {
    #[serde(default)]
    pub default_root: Option<PathBuf>,
    #[serde(default)]
    pub picker_command: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DirectoryEntry {
    pub name: String,
    pub path: String,
    pub is_dir: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DirectoryBrowseResult {
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
    pub entries: Vec<DirectoryEntry>,
}

pub struct DirectoryPickerService {
    default_root: PathBuf,
    picker_command: Option<Vec<String>>,
}

impl DirectoryPickerService {
    pub fn new(ctx: &Context, cfg: DirectoryPickerConfig) -> Arc<Self> {
        let default_root = cfg
            .default_root
            .or_else(dirs::home_dir)
            .or_else(|| std::env::current_dir().ok())
            .unwrap_or_else(|| PathBuf::from("."));
        let svc = Arc::new(Self {
            default_root,
            picker_command: cfg.picker_command,
        });
        ctx.provide_named("directoryPicker", Arc::clone(&svc));
        svc
    }

    pub fn browse(&self, path: Option<&str>, show_hidden: bool) -> Result<DirectoryBrowseResult, RpcFailure> {
        let raw = path
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| self.default_root.clone());
        let raw_str = raw.to_string_lossy();
        if raw_str.contains('\0') {
            return Err(RpcFailure::new("bad-request", "invalid NUL byte in path"));
        }
        let canon = std::fs::canonicalize(&raw)
            .map_err(|e| RpcFailure::new("not-found", format!("cannot open directory: {e}")))?;
        if !canon.is_dir() {
            return Err(RpcFailure::new("not-found", "path is not a directory"));
        }
        let read = std::fs::read_dir(&canon)
            .map_err(|e| RpcFailure::new("io_error", format!("failed to list directory: {e}")))?;
        let mut entries = Vec::new();
        for item in read.flatten() {
            let name = item.file_name().to_string_lossy().into_owned();
            if !show_hidden && name.starts_with('.') {
                continue;
            }
            let is_dir = item.file_type().map(|t| t.is_dir()).unwrap_or(false);
            if !is_dir {
                continue;
            }
            entries.push(DirectoryEntry {
                name,
                path: item.path().to_string_lossy().into_owned(),
                is_dir: true,
            });
        }
        entries.sort_by_key(|a| a.name.to_lowercase());
        let parent = canon
            .parent()
            .filter(|p| p != &Path::new(""))
            .map(|p| p.to_string_lossy().into_owned());
        Ok(DirectoryBrowseResult {
            path: canon.to_string_lossy().into_owned(),
            parent,
            entries,
        })
    }

    pub fn pick_home(&self) -> PathBuf {
        dirs::home_dir().unwrap_or_else(|| self.default_root.clone())
    }

    pub fn create_directory(&self, parent_path: &str, name: &str) -> Result<String, RpcFailure> {
        let trimmed_parent = parent_path.trim();
        let trimmed_name = name.trim();
        if trimmed_parent.is_empty()
            || trimmed_parent.contains('\0')
            || trimmed_name.is_empty()
            || trimmed_name.contains('\0')
            || trimmed_name.contains('/')
            || trimmed_name.contains('\\')
            || trimmed_name == "."
            || trimmed_name == ".."
        {
            return Err(RpcFailure::new(
                "gateway/bad-request",
                "invalid directory name or parent path",
            ));
        }
        let parent_canon = std::fs::canonicalize(trimmed_parent)
            .map_err(|e| RpcFailure::new("not-found", format!("cannot open parent directory: {e}")))?;
        if !parent_canon.is_dir() {
            return Err(RpcFailure::new("not-found", "parent path is not a directory"));
        }
        let target = parent_canon.join(trimmed_name);
        std::fs::create_dir(&target)
            .map_err(|e| RpcFailure::new("io_error", format!("failed to create directory: {e}")))?;
        let canon = std::fs::canonicalize(&target).unwrap_or(target);
        Ok(canon.to_string_lossy().into_owned())
    }

    pub fn list_upstream(&self, path: Option<&str>, show_hidden: bool) -> Result<Value, RpcFailure> {
        let res = self.browse(path, show_hidden)?;
        let cur = PathBuf::from(&res.path);
        let mut crumbs = Vec::new();
        let mut acc = PathBuf::new();
        for comp in cur.components() {
            acc.push(comp);
            let cname = comp.as_os_str().to_string_lossy().into_owned();
            crumbs.push(json!({
                "name": if cname.is_empty() { acc.to_string_lossy().into_owned() } else { cname },
                "path": acc.to_string_lossy().into_owned(),
                "isDir": true,
                "hidden": false,
            }));
        }
        Ok(json!({
            "path": res.path,
            "parent": res.parent,
            "home": self.pick_home().to_string_lossy().into_owned(),
            "crumbs": crumbs,
            "entries": res.entries,
            "truncated": false,
        }))
    }

    pub async fn pick(&self, initial_dir: Option<&str>) -> Result<Value, RpcFailure> {
        let Some(cmd_parts) = self.picker_command.as_ref().filter(|p| !p.is_empty()) else {
            return Ok(json!({ "supported": false, "cancelled": false }));
        };
        let mut cmd = tokio::process::Command::new(&cmd_parts[0]);
        if cmd_parts.len() > 1 {
            cmd.args(&cmd_parts[1..]);
        }
        if let Some(dir) = initial_dir.filter(|s| !s.trim().is_empty()) {
            cmd.current_dir(dir);
        }
        let out = cmd
            .output()
            .await
            .map_err(|e| RpcFailure::new("picker-failed", e.to_string()))?;
        if !out.status.success() {
            return Ok(json!({ "supported": true, "cancelled": true }));
        }
        let chosen = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if chosen.is_empty() {
            return Ok(json!({ "supported": true, "cancelled": true }));
        }
        let canon = std::fs::canonicalize(&chosen)
            .map_err(|e| RpcFailure::new("not-found", e.to_string()))?;
        if !canon.is_dir() {
            return Err(RpcFailure::new("bad-request", "picked path is not a directory"));
        }
        Ok(json!({
            "supported": true,
            "cancelled": false,
            "path": canon.to_string_lossy(),
        }))
    }
}

fn ensure_owner(ctx: &Context) -> Result<(), RpcFailure> {
    if let Some(ra) = ctx
        .get_named("remoteAccess")
        .and_then(|v| v.downcast::<RemoteAccessService>().ok())
        && !ra.current_is_owner()
    {
        return Err(RpcFailure::new("forbidden", "owner access required"));
    }
    Ok(())
}

pub struct DirectoryPickerPlugin;

impl Plugin for DirectoryPickerPlugin {
    fn name(&self) -> &'static str {
        "directory-picker-native"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: DirectoryPickerConfig = if config.is_null() {
                DirectoryPickerConfig::default()
            } else {
                serde_json::from_value(config).unwrap_or_default()
            };
            let svc = DirectoryPickerService::new(ctx, cfg);

            if let Some(gw) = ctx
                .get_named("typertGateway")
                .and_then(|v| v.downcast::<TypertGatewayService>().ok())
            {
                let svc_c = Arc::clone(&svc);
                let ctx_c = ctx.clone();
                gw.register_rpc("directoryPicker/browse", move |params| {
                    let svc_c = Arc::clone(&svc_c);
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        ensure_owner(&ctx_c)?;
                        let path = params.get("path").and_then(|v| v.as_str());
                        let show_hidden = params
                            .get("showHidden")
                            .and_then(|v| v.as_bool())
                            .unwrap_or(false);
                        let res = svc_c.browse(path, show_hidden)?;
                        serde_json::to_value(res).map_err(|e| RpcFailure::new("internal", e.to_string()))
                    })
                });

                let svc_c = Arc::clone(&svc);
                let ctx_c = ctx.clone();
                gw.register_rpc("directoryPicker/list", move |params| {
                    let svc_c = Arc::clone(&svc_c);
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        ensure_owner(&ctx_c)?;
                        let path = params
                            .get("path")
                            .or_else(|| params.get("args").and_then(|a| a.get(0)))
                            .and_then(|v| v.as_str());
                        let show_hidden = params
                            .get("showHidden")
                            .and_then(|v| v.as_bool())
                            .unwrap_or(false);
                        svc_c.list_upstream(path, show_hidden)
                    })
                });

                let svc_c = Arc::clone(&svc);
                let ctx_c = ctx.clone();
                gw.register_rpc("directoryPicker/createDirectory", move |params| {
                    let svc_c = Arc::clone(&svc_c);
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        ensure_owner(&ctx_c)?;
                        let path = params
                            .get("path")
                            .or_else(|| params.get("args").and_then(|a| a.get(0)))
                            .and_then(|v| v.as_str())
                            .ok_or_else(|| RpcFailure::new("gateway/bad-request", "missing path"))?;
                        let name = params
                            .get("name")
                            .or_else(|| params.get("args").and_then(|a| a.get(1)))
                            .and_then(|v| v.as_str())
                            .ok_or_else(|| RpcFailure::new("gateway/bad-request", "missing directory name"))?;
                        let created = svc_c.create_directory(path, name)?;
                        Ok(Value::String(created))
                    })
                });

                let svc_c = Arc::clone(&svc);
                let ctx_c = ctx.clone();
                gw.register_rpc("directoryPicker/pick", move |params| {
                    let svc_c = Arc::clone(&svc_c);
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        ensure_owner(&ctx_c)?;
                        let initial = params.get("initialDir").and_then(|v| v.as_str());
                        svc_c.pick(initial).await
                    })
                });
            }

            Ok(())
        })
    }
}
