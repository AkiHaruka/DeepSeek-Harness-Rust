use std::path::{Path, PathBuf};

use base64::Engine;
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::RpcFailure;
use dsh_sandbox::{lexical_normalize, WorkingDirectoryService};
use dsh_storage::WorkspaceRegistryService;
use serde_json::{json, Value};

use crate::{get_service, require_gateway, require_str};

const MAX_READ_BYTES: usize = 256 * 1024;

fn resolve_workspace_root(ctx: &Context, params: &Value) -> Result<PathBuf, RpcFailure> {
    if let Some(ws_id) = params.get("workspaceId").and_then(|v| v.as_str())
        && let Some(reg) = get_service::<WorkspaceRegistryService>(ctx, "workspaceRegistry")
        && let Some(ws) = reg.get(ws_id)
    {
        return Ok(lexical_normalize(Path::new(&ws.path)));
    }
    if let Some(wd) = get_service::<WorkingDirectoryService>(ctx, "workingDirectory") {
        return Ok(lexical_normalize(&wd.fallback_root()));
    }
    std::env::current_dir()
        .map(|p| lexical_normalize(&p))
        .map_err(|e| RpcFailure::new("io_error", e.to_string()))
}

fn resolve_under_root_secure(root: &Path, rel: &str) -> Result<PathBuf, RpcFailure> {
    if rel.contains('\0') {
        return Err(RpcFailure::new("forbidden", "invalid NUL byte in path"));
    }
    let trimmed = rel.trim_start_matches(['/', '\\']);
    let candidate = lexical_normalize(&root.join(trimmed));
    if !candidate.starts_with(root) {
        return Err(RpcFailure::new("forbidden", "path escapes workspace root"));
    }
    let canon_root = std::fs::canonicalize(root)
        .map_err(|e| RpcFailure::new("io_error", e.to_string()))?;
    if candidate.exists() || std::fs::symlink_metadata(&candidate).is_ok() {
        let canon_target = std::fs::canonicalize(&candidate)
            .map_err(|e| RpcFailure::new("io_error", e.to_string()))?;
        if !canon_target.starts_with(&canon_root) {
            return Err(RpcFailure::new(
                "forbidden",
                "symlink escapes workspace root",
            ));
        }
        return Ok(canon_target);
    }
    Ok(candidate)
}

pub struct WorkspaceFilesPlugin;

impl Plugin for WorkspaceFilesPlugin {
    fn name(&self) -> &'static str {
        "workspace-files"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        _config: Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let gateway = require_gateway(ctx)?;
            for endpoint in ["workspaceFiles/list", "workspace-files/list"] {
                let ctx_c = ctx.clone();
                gateway.register_rpc(endpoint, move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let root = resolve_workspace_root(&ctx_c, &params)?;
                        let rel = params.get("path").and_then(|v| v.as_str()).unwrap_or("");
                        let dir = resolve_under_root_secure(&root, rel)?;
                        let canon_root = std::fs::canonicalize(&root).unwrap_or(root.clone());
                        let mut entries = Vec::new();
                        let read_dir = std::fs::read_dir(&dir)
                            .map_err(|e| RpcFailure::new("io_error", e.to_string()))?;
                        for entry in read_dir.flatten() {
                            let name = entry.file_name().to_string_lossy().into_owned();
                            if name == ".git" || name == "node_modules" || name == "target" {
                                continue;
                            }
                            let is_dir = entry.file_type().map(|t| t.is_dir()).unwrap_or(false);
                            let rel_path = entry
                                .path()
                                .strip_prefix(&canon_root)
                                .map(|p| p.to_string_lossy().replace('\\', "/"))
                                .unwrap_or_else(|_| name.clone());
                            entries.push(json!({
                                "name": name,
                                "path": rel_path,
                                "type": if is_dir { "directory" } else { "file" },
                                "isDir": is_dir,
                            }));
                        }
                        entries.sort_by(|a, b| {
                            a.get("name")
                                .and_then(|v| v.as_str())
                                .cmp(&b.get("name").and_then(|v| v.as_str()))
                        });
                        Ok(json!({
                            "root": root.to_string_lossy(),
                            "entries": entries,
                            "truncated": false,
                        }))
                    })
                });
            }

            for endpoint in ["workspaceFiles/read", "workspace-files/read"] {
                let ctx_c = ctx.clone();
                gateway.register_rpc(endpoint, move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let root = resolve_workspace_root(&ctx_c, &params)?;
                        let rel = require_str(&params, "path")?;
                        let file_path = resolve_under_root_secure(&root, &rel)?;
                        let bytes = std::fs::read(&file_path)
                            .map_err(|e| RpcFailure::new("io_error", e.to_string()))?;
                        let truncated = bytes.len() > MAX_READ_BYTES;
                        let slice = if truncated {
                            &bytes[..MAX_READ_BYTES]
                        } else {
                            &bytes[..]
                        };
                        if slice.contains(&0) {
                            return Err(RpcFailure::new(
                                "workspace-file/not-text",
                                format!("{rel:?} contains NUL bytes"),
                            ));
                        }
                        let content = String::from_utf8(slice.to_vec()).map_err(|_| {
                            RpcFailure::new(
                                "workspace-file/not-text",
                                format!("{rel:?} is not valid UTF-8 text"),
                            )
                        })?;
                        Ok(json!({
                            "path": rel,
                            "size": bytes.len(),
                            "truncated": truncated,
                            "content": content,
                            "text": content,
                        }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("workspaceFiles/stat", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let root = resolve_workspace_root(&ctx_c, &params)?;
                        let rel = require_str(&params, "path")?;
                        let file_path = resolve_under_root_secure(&root, &rel)?;
                        let meta = std::fs::metadata(&file_path)
                            .map_err(|e| RpcFailure::new("workspace-file/not-found", e.to_string()))?;
                        Ok(json!({
                            "absolutePath": file_path.to_string_lossy(),
                            "bytes": meta.len(),
                            "isDir": meta.is_dir(),
                        }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("workspaceFiles/readBytes", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let root = resolve_workspace_root(&ctx_c, &params)?;
                        let rel = require_str(&params, "path")?;
                        let file_path = resolve_under_root_secure(&root, &rel)?;
                        let bytes = std::fs::read(&file_path)
                            .map_err(|e| RpcFailure::new("io_error", e.to_string()))?;
                        if bytes.len() > MAX_READ_BYTES {
                            return Err(RpcFailure::new(
                                "workspace-file/too-large",
                                format!("{rel:?} exceeds {MAX_READ_BYTES} bytes"),
                            ));
                        }
                        let b64 = base64::engine::general_purpose::STANDARD.encode(&bytes);
                        Ok(json!({
                            "path": rel,
                            "size": bytes.len(),
                            "dataBase64": b64,
                            "eof": true,
                        }))
                    })
                });
            }

            Ok(())
        })
    }
}
