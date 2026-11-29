use std::collections::{BTreeSet, HashMap};
use std::io::SeekFrom;
use std::path::{Path, PathBuf};

use axum::body::{Body, Bytes};
use axum::http::{Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use base64::Engine;
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::{RemoteAccessResource, RemoteAccessService, RpcFailure};
use dsh_sandbox::{WorkingDirectoryService, lexical_normalize};
use dsh_storage::WorkspaceRegistryService;
use futures::stream;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use crate::{get_service, require_gateway, require_str};

const MAX_READ_BYTES: usize = 256 * 1024;
const STREAM_CHUNK_BYTES: usize = 64 * 1024;

pub const WORKSPACE_FILE_DOWNLOAD_PATH: &str = "/api/workspace-files/download";
pub const WORKSPACE_FILE_UPLOAD_PATH: &str = "/api/workspace-files/upload";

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
    let canon_root =
        std::fs::canonicalize(root).map_err(|e| RpcFailure::new("io_error", e.to_string()))?;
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

fn resolve_under_root_for_write(root: &Path, rel: &str) -> Result<PathBuf, RpcFailure> {
    if rel.trim().is_empty() {
        return Err(RpcFailure::new(
            "invalid_params",
            "missing destination path",
        ));
    }
    let candidate = resolve_under_root_secure(root, rel)?;
    let canon_root =
        std::fs::canonicalize(root).map_err(|e| RpcFailure::new("io_error", e.to_string()))?;
    // Ensure the deepest existing ancestor does not escape root via a directory symlink.
    let mut probe = candidate.as_path();
    while !probe.exists() {
        let Some(parent) = probe.parent() else { break };
        probe = parent;
    }
    if probe.exists() {
        let canon_ancestor =
            std::fs::canonicalize(probe).map_err(|e| RpcFailure::new("io_error", e.to_string()))?;
        if !canon_ancestor.starts_with(&canon_root) {
            return Err(RpcFailure::new(
                "forbidden",
                "ancestor symlink escapes workspace root",
            ));
        }
    }
    Ok(candidate)
}

fn check_workspace_access(ctx: &Context, workspace_id: Option<&str>) -> Option<Response> {
    let ra = get_service::<RemoteAccessService>(ctx, "remoteAccess")?;
    let resource = match workspace_id.filter(|s| !s.trim().is_empty()) {
        Some(id) => RemoteAccessResource::Workspace {
            id: id.trim().to_string(),
        },
        None => RemoteAccessResource::Global,
    };
    if ra.allows(&resource) {
        return None;
    }
    Some(
        (
            StatusCode::FORBIDDEN,
            axum::Json(json!({
                "ok": false,
                "error": { "code": "remote-access/denied", "message": "forbidden" }
            })),
        )
            .into_response(),
    )
}

fn rpc_err_response(err: RpcFailure) -> Response {
    let status = match err.code.as_str() {
        "forbidden" | "remote-access/denied" => StatusCode::FORBIDDEN,
        "workspace-file/not-found" | "not_found" => StatusCode::NOT_FOUND,
        "invalid_params" => StatusCode::BAD_REQUEST,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (
        status,
        axum::Json(json!({ "ok": false, "error": { "code": err.code, "message": err.message } })),
    )
        .into_response()
}

fn percent_decode_str(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
        } else if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(h), Some(l)) = (
                (bytes[i + 1] as char).to_digit(16),
                (bytes[i + 2] as char).to_digit(16),
            )
        {
            out.push(((h << 4) | l) as u8);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn parse_query_map(raw: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for pair in raw.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        map.insert(percent_decode_str(k), percent_decode_str(v));
    }
    map
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParsedRange {
    Bounds(u64, u64),
    Invalid,
}

fn parse_http_range(header_val: &str, total: u64) -> ParsedRange {
    let Some(spec) = header_val.trim().strip_prefix("bytes=") else {
        return ParsedRange::Invalid;
    };
    if spec.contains(',') || total == 0 {
        return ParsedRange::Invalid;
    }
    let Some((start_s, end_s)) = spec.trim().split_once('-') else {
        return ParsedRange::Invalid;
    };
    if start_s.is_empty() {
        let Ok(suffix) = end_s.parse::<u64>() else {
            return ParsedRange::Invalid;
        };
        if suffix == 0 {
            return ParsedRange::Invalid;
        }
        let start = total.saturating_sub(suffix);
        return ParsedRange::Bounds(start, total - 1);
    }
    let Ok(start) = start_s.parse::<u64>() else {
        return ParsedRange::Invalid;
    };
    if start >= total {
        return ParsedRange::Invalid;
    }
    if end_s.is_empty() {
        return ParsedRange::Bounds(start, total - 1);
    }
    let Ok(end) = end_s.parse::<u64>() else {
        return ParsedRange::Invalid;
    };
    if end < start {
        return ParsedRange::Invalid;
    }
    ParsedRange::Bounds(start, end.min(total - 1))
}

fn extract_multipart_boundary(content_type: &str) -> Option<String> {
    let lower = content_type.to_ascii_lowercase();
    if !lower.starts_with("multipart/") {
        return None;
    }
    for part in content_type.split(';').skip(1) {
        let trimmed = part.trim();
        if let Some((k, v)) = trimmed.split_once('=')
            && k.trim().eq_ignore_ascii_case("boundary")
        {
            let b = v.trim().trim_matches('"');
            if !b.is_empty() {
                return Some(b.to_string());
            }
        }
    }
    None
}

fn find_subslice(haystack: &[u8], needle: &[u8], from: usize) -> Option<usize> {
    if needle.is_empty() || from + needle.len() > haystack.len() {
        return None;
    }
    haystack[from..]
        .windows(needle.len())
        .position(|w| w == needle)
        .map(|pos| from + pos)
}

fn parse_multipart_upload(body: &[u8], boundary: &str) -> Option<(Option<String>, Vec<u8>)> {
    let delim = format!("--{boundary}").into_bytes();
    let mut pos = find_subslice(body, &delim, 0)?;
    pos += delim.len();
    let mut part_path: Option<String> = None;
    let mut file_bytes: Option<Vec<u8>> = None;

    while pos < body.len() {
        if body[pos..].starts_with(b"--") {
            break;
        }
        if body[pos..].starts_with(b"\r\n") {
            pos += 2;
        } else if body[pos..].starts_with(b"\n") {
            pos += 1;
        }
        let header_end = find_subslice(body, b"\r\n\r\n", pos)
            .map(|i| (i, i + 4))
            .or_else(|| find_subslice(body, b"\n\n", pos).map(|i| (i, i + 2)))?;
        let hdr_str = std::str::from_utf8(&body[pos..header_end.0]).ok()?;
        let next_delim = find_subslice(body, &delim, header_end.1)?;
        let mut content_end = next_delim;
        if content_end >= 2 && &body[content_end - 2..content_end] == b"\r\n" {
            content_end -= 2;
        } else if content_end >= 1 && body[content_end - 1] == b'\n' {
            content_end -= 1;
        }
        let content = &body[header_end.1..content_end];

        let mut field_name = None;
        let mut filename = None;
        for line in hdr_str.lines() {
            if let Some((k, v)) = line.split_once(':')
                && k.trim().eq_ignore_ascii_case("content-disposition")
            {
                for param in v.split(';') {
                    if let Some((pk, pv)) = param.trim().split_once('=') {
                        let key = pk.trim().to_ascii_lowercase();
                        let val = pv.trim().trim_matches('"').to_string();
                        if key == "name" {
                            field_name = Some(val);
                        } else if key == "filename" {
                            filename = Some(val);
                        }
                    }
                }
            }
        }

        if field_name.as_deref() == Some("path") {
            part_path = Some(String::from_utf8_lossy(content).trim().to_string());
        } else if field_name.as_deref() == Some("file") || filename.is_some() {
            if part_path.is_none() {
                part_path = filename;
            }
            file_bytes = Some(content.to_vec());
        }

        pos = next_delim + delim.len();
    }

    file_bytes.map(|bytes| (part_path, bytes))
}

fn stream_file_range(file: tokio::fs::File, remaining: u64) -> Body {
    let reader = file.take(remaining);
    let byte_stream = stream::unfold(Some(reader), |state| async move {
        let mut r = state?;
        let mut buf = vec![0u8; STREAM_CHUNK_BYTES];
        match r.read(&mut buf).await {
            Ok(0) | Err(_) => None,
            Ok(n) => {
                buf.truncate(n);
                Some((Ok::<Bytes, std::io::Error>(Bytes::from(buf)), Some(r)))
            }
        }
    });
    Body::from_stream(byte_stream)
}

pub struct WorkspaceFilesPlugin;

impl Plugin for WorkspaceFilesPlugin {
    fn name(&self) -> &'static str {
        "workspace-files"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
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
                        let meta = std::fs::metadata(&file_path).map_err(|e| {
                            RpcFailure::new("workspace-file/not-found", e.to_string())
                        })?;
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

            // workspaceFiles/search (aligned with @deepseek-ai/dsh-api-workspace-files)
            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("workspaceFiles/search", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let args = params
                            .get("args")
                            .and_then(|v| v.as_array())
                            .or_else(|| params.as_array());
                        let scope_val = args
                            .and_then(|a| a.first())
                            .or_else(|| params.get("workspaceFileScope"))
                            .unwrap_or(&params);
                        let req_val = args.and_then(|a| a.get(1)).unwrap_or(&params);

                        let ws_id = scope_val
                            .get("workspaceId")
                            .or_else(|| params.get("workspaceId"))
                            .and_then(|v| v.as_str());
                        if let Some(_denied) = check_workspace_access(&ctx_c, ws_id) {
                            return Err(RpcFailure::new(
                                "remote-access/denied",
                                "workspace access denied",
                            ));
                        }
                        let root = if let Some(wr) =
                            scope_val.get("workspaceRoot").and_then(|v| v.as_str())
                        {
                            lexical_normalize(Path::new(wr))
                        } else {
                            resolve_workspace_root(&ctx_c, scope_val)?
                        };
                        let raw_query = req_val
                            .get("query")
                            .and_then(|v| v.as_str())
                            .unwrap_or("")
                            .trim()
                            .to_string();
                        if raw_query.is_empty() {
                            return Err(RpcFailure::new(
                                "gateway/bad-request",
                                "search query must not be empty",
                            ));
                        }
                        let include_hidden = req_val
                            .get("includeHidden")
                            .and_then(|v| v.as_bool())
                            .unwrap_or(false);
                        let respect_ignore = req_val
                            .get("respectIgnore")
                            .and_then(|v| v.as_bool())
                            .unwrap_or(true);
                        let excluded: Vec<String> = req_val
                            .get("excludedPaths")
                            .and_then(|v| v.as_array())
                            .map(|a| {
                                a.iter()
                                    .filter_map(|x| x.as_str().map(|s| s.replace('\\', "/")))
                                    .collect()
                            })
                            .unwrap_or_default();

                        let search_res = tokio::task::spawn_blocking(move || {
                            search_workspace_files(
                                &root,
                                &raw_query,
                                &excluded,
                                include_hidden,
                                respect_ignore,
                            )
                        })
                        .await
                        .map_err(|e| RpcFailure::new("gateway/internal", e.to_string()))?;
                        Ok(search_res)
                    })
                });
            }

            // HTTP binary streaming download with Range support (no 256 KiB cap)
            {
                let ctx_c = ctx.clone();
                gateway.register_http_endpoint(
                    Method::GET,
                    WORKSPACE_FILE_DOWNLOAD_PATH,
                    false,
                    move |ep_ctx| {
                        let ctx_c = ctx_c.clone();
                        Box::pin(async move {
                            let q = parse_query_map(&ep_ctx.query);
                            let ws_id = q.get("workspaceId").map(String::as_str);
                            if let Some(resp) = check_workspace_access(&ctx_c, ws_id) {
                                return resp;
                            }
                            let Some(rel) = q.get("path").filter(|s| !s.trim().is_empty()) else {
                                return rpc_err_response(RpcFailure::new(
                                    "invalid_params",
                                    "missing path query parameter",
                                ));
                            };
                            let params = json!({ "workspaceId": ws_id });
                            let root = match resolve_workspace_root(&ctx_c, &params) {
                                Ok(r) => r,
                                Err(e) => return rpc_err_response(e),
                            };
                            let file_path = match resolve_under_root_secure(&root, rel) {
                                Ok(p) => p,
                                Err(e) => return rpc_err_response(e),
                            };
                            let mut file = match tokio::fs::File::open(&file_path).await {
                                Ok(f) => f,
                                Err(e) => {
                                    return rpc_err_response(RpcFailure::new(
                                        "workspace-file/not-found",
                                        e.to_string(),
                                    ));
                                }
                            };
                            let total = match file.metadata().await {
                                Ok(m) => m.len(),
                                Err(e) => {
                                    return rpc_err_response(RpcFailure::new(
                                        "io_error",
                                        e.to_string(),
                                    ));
                                }
                            };
                            if let Some(range_hdr) = ep_ctx
                                .headers
                                .get(header::RANGE)
                                .and_then(|v| v.to_str().ok())
                            {
                                match parse_http_range(range_hdr, total) {
                                    ParsedRange::Invalid => {
                                        return Response::builder()
                                            .status(StatusCode::RANGE_NOT_SATISFIABLE)
                                            .header(
                                                header::CONTENT_RANGE,
                                                format!("bytes */{total}"),
                                            )
                                            .body(Body::empty())
                                            .unwrap();
                                    }
                                    ParsedRange::Bounds(start, end) => {
                                        if file.seek(SeekFrom::Start(start)).await.is_err() {
                                            return StatusCode::INTERNAL_SERVER_ERROR
                                                .into_response();
                                        }
                                        let len = end - start + 1;
                                        return Response::builder()
                                            .status(StatusCode::PARTIAL_CONTENT)
                                            .header(
                                                header::CONTENT_TYPE,
                                                "application/octet-stream",
                                            )
                                            .header(header::ACCEPT_RANGES, "bytes")
                                            .header(
                                                header::CONTENT_RANGE,
                                                format!("bytes {start}-{end}/{total}"),
                                            )
                                            .header(header::CONTENT_LENGTH, len.to_string())
                                            .header(header::CACHE_CONTROL, "no-store")
                                            .body(stream_file_range(file, len))
                                            .unwrap();
                                    }
                                }
                            }
                            Response::builder()
                                .status(StatusCode::OK)
                                .header(header::CONTENT_TYPE, "application/octet-stream")
                                .header(header::ACCEPT_RANGES, "bytes")
                                .header(header::CONTENT_LENGTH, total.to_string())
                                .header(header::CACHE_CONTROL, "no-store")
                                .body(stream_file_range(file, total))
                                .unwrap()
                        })
                    },
                );
            }

            // HTTP binary streaming upload (supports raw octet-stream & multipart/form-data)
            {
                let ctx_c = ctx.clone();
                gateway.register_http_endpoint(
                    Method::POST,
                    WORKSPACE_FILE_UPLOAD_PATH,
                    false,
                    move |ep_ctx| {
                        let ctx_c = ctx_c.clone();
                        Box::pin(async move {
                            let q = parse_query_map(&ep_ctx.query);
                            let ws_id = q.get("workspaceId").map(String::as_str);
                            if let Some(resp) = check_workspace_access(&ctx_c, ws_id) {
                                return resp;
                            }
                            let ctype = ep_ctx
                                .headers
                                .get(header::CONTENT_TYPE)
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("");
                            let (part_path, data) = if let Some(boundary) =
                                extract_multipart_boundary(ctype)
                            {
                                let Some(parsed) = parse_multipart_upload(&ep_ctx.body, &boundary)
                                else {
                                    return rpc_err_response(RpcFailure::new(
                                        "invalid_params",
                                        "invalid multipart/form-data payload",
                                    ));
                                };
                                parsed
                            } else {
                                (None, ep_ctx.body.to_vec())
                            };
                            let Some(rel) = q
                                .get("path")
                                .cloned()
                                .or(part_path)
                                .filter(|s| !s.trim().is_empty())
                            else {
                                return rpc_err_response(RpcFailure::new(
                                    "invalid_params",
                                    "missing target file path",
                                ));
                            };
                            let params = json!({ "workspaceId": ws_id });
                            let root = match resolve_workspace_root(&ctx_c, &params) {
                                Ok(r) => r,
                                Err(e) => return rpc_err_response(e),
                            };
                            let dest = match resolve_under_root_for_write(&root, &rel) {
                                Ok(p) => p,
                                Err(e) => return rpc_err_response(e),
                            };
                            if let Some(parent) = dest.parent()
                                && let Err(e) = tokio::fs::create_dir_all(parent).await
                            {
                                return rpc_err_response(RpcFailure::new(
                                    "io_error",
                                    e.to_string(),
                                ));
                            }
                            let len = data.len();
                            if let Err(e) = tokio::fs::write(&dest, &data).await {
                                return rpc_err_response(RpcFailure::new(
                                    "io_error",
                                    e.to_string(),
                                ));
                            }
                            axum::Json(json!({ "ok": true, "path": rel, "bytes": len }))
                                .into_response()
                        })
                    },
                );
            }

            Ok(())
        })
    }
}

fn search_workspace_files(
    root: &Path,
    query: &str,
    excluded: &[String],
    include_hidden: bool,
    respect_ignore: bool,
) -> Value {
    const MAX_MATCHES: usize = 200;
    const MAX_SCANNED_FILES: usize = 50_000;
    let q_lower = query.to_ascii_lowercase();
    let match_full_path = q_lower.contains('/');
    let walk_root = std::fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf());
    let mut builder = ignore::WalkBuilder::new(&walk_root);
    builder
        .hidden(!include_hidden)
        .git_ignore(respect_ignore)
        .git_global(respect_ignore)
        .git_exclude(respect_ignore)
        .ignore(respect_ignore);
    let mut scanned = 0usize;
    let mut incomplete = false;
    let mut file_hits: BTreeSet<String> = BTreeSet::new();
    let mut dir_hits: BTreeSet<String> = BTreeSet::new();

    for entry_res in builder.build() {
        let Ok(entry) = entry_res else {
            incomplete = true;
            continue;
        };
        let path = entry.path();
        if path == walk_root || path == root {
            continue;
        }
        let Ok(rel_os) = path
            .strip_prefix(&walk_root)
            .or_else(|_| path.strip_prefix(root))
        else {
            continue;
        };
        let rel = rel_os.to_string_lossy().replace('\\', "/");
        if rel == ".git" || rel.starts_with(".git/") {
            continue;
        }
        let name = rel.rsplit('/').next().unwrap_or(&rel);
        if excluded.iter().any(|ex| {
            let ex = ex.trim_matches('/');
            if ex.contains('/') {
                rel == ex || rel.starts_with(&format!("{ex}/"))
            } else {
                name == ex
            }
        }) {
            continue;
        }
        scanned += 1;
        if scanned > MAX_SCANNED_FILES {
            incomplete = true;
            break;
        }
        let hay = if match_full_path {
            rel.to_ascii_lowercase()
        } else {
            name.to_ascii_lowercase()
        };
        if hay.contains(&q_lower) {
            let is_dir = entry.file_type().is_some_and(|t| t.is_dir());
            if is_dir {
                dir_hits.insert(rel);
            } else {
                file_hits.insert(rel.clone());
                let mut cur = rel.as_str();
                while let Some((parent, _)) = cur.rsplit_once('/') {
                    dir_hits.insert(parent.to_string());
                    cur = parent;
                }
            }
        }
    }

    let mut all: Vec<(usize, String, &'static str)> = Vec::new();
    for d in dir_hits {
        let depth = d.matches('/').count();
        all.push((depth, d, "directory"));
    }
    for f in file_hits {
        let depth = f.matches('/').count();
        all.push((depth, f, "file"));
    }
    all.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    let truncated = all.len() > MAX_MATCHES;
    if truncated {
        all.truncate(MAX_MATCHES);
    }
    let matches: Vec<Value> = all
        .into_iter()
        .map(|(_, path, kind)| json!({ "path": path, "kind": kind }))
        .collect();
    json!({
        "matches": matches,
        "truncated": truncated,
        "incomplete": incomplete,
    })
}
