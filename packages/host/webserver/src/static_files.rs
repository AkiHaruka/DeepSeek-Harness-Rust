use std::collections::HashMap;
use std::path::{Component, Path, PathBuf};

use axum::body::Body;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::Response;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::Serialize;
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WebBootEntry {
    pub id: String,
    pub url: String,
    pub rev: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub inject: Vec<String>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub immediately: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WebBootGraph {
    pub rev: String,
    pub entries: Vec<WebBootEntry>,
    pub batches: Vec<serde_json::Value>,
}

impl Default for WebBootGraph {
    fn default() -> Self {
        Self {
            rev: "dsh-rs-0".into(),
            entries: Vec::new(),
            batches: Vec::new(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ClientPackageAssetRoot {
    pub pkg_dir: PathBuf,
    pub client_entry: PathBuf,
    pub rev: String,
}

#[derive(Debug, Clone, Default)]
pub struct ClientPackagesIndex {
    pub boot_graph: WebBootGraph,
    pub packages: HashMap<String, ClientPackageAssetRoot>,
}

fn resolve_client_entry(val: &serde_json::Value) -> String {
    if let Some(s) = val.pointer("/exports/.~1client").and_then(|v| v.as_str()) {
        return s.to_string();
    }
    if let Some(s) = val
        .pointer("/exports/.~1client/browser")
        .and_then(|v| v.as_str())
    {
        return s.to_string();
    }
    if let Some(s) = val
        .pointer("/exports/.~1client/default")
        .and_then(|v| v.as_str())
    {
        return s.to_string();
    }
    "lib/client.js".to_string()
}

pub fn scan_client_packages(packages_root: Option<&Path>) -> ClientPackagesIndex {
    let Some(root) = packages_root else {
        return ClientPackagesIndex::default();
    };
    if !root.is_dir() {
        return ClientPackagesIndex::default();
    }
    let mut entries = Vec::new();
    let mut packages = HashMap::new();
    if let Ok(read_dir) = std::fs::read_dir(root) {
        let mut dirs = Vec::new();
        for entry in read_dir.flatten() {
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            if path.join("package.json").is_file() {
                dirs.push(path);
            } else if let Ok(children) = std::fs::read_dir(&path) {
                dirs.extend(children.flatten().map(|child| child.path()).filter(|path| path.is_dir()));
            }
        }
        dirs.sort();
        for pkg_dir in dirs {
            let pkg_json = pkg_dir.join("package.json");
            if !pkg_json.is_file() {
                continue;
            }
            let Ok(raw) = std::fs::read_to_string(&pkg_json) else {
                continue;
            };
            let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw) else {
                continue;
            };
            let Some(dsh_client) = val.pointer("/dsh/client") else {
                continue;
            };
            let Some(id) = val.get("name").and_then(|v| v.as_str()) else {
                continue;
            };
            let rel_client = resolve_client_entry(&val);
            let client_js = pkg_dir.join(rel_client.trim_start_matches("./"));
            if !client_js.is_file() {
                continue;
            }
            let rev = std::fs::metadata(&client_js)
                .and_then(|m| m.modified())
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|d| d.as_secs().to_string())
                .unwrap_or_else(|| "1".into());
            let inject = dsh_client
                .get("inject")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|x| x.as_str().map(ToString::to_string))
                        .collect()
                })
                .unwrap_or_default();
            let immediately = dsh_client
                .get("immediately")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            entries.push(WebBootEntry {
                id: id.to_string(),
                url: format!("/plugins/{id}/client.js?rev={rev}"),
                rev: rev.clone(),
                inject,
                immediately,
            });
            packages.insert(
                id.to_string(),
                ClientPackageAssetRoot {
                    pkg_dir,
                    client_entry: client_js,
                    rev,
                },
            );
        }
    }
    entries.sort_by(|a, b| a.id.cmp(&b.id));
    ClientPackagesIndex {
        boot_graph: WebBootGraph {
            rev: format!("dsh-rs-{}", entries.len()),
            entries,
            batches: Vec::new(),
        },
        packages,
    }
}

fn has_traversal_markers(rel: &str) -> bool {
    if rel.contains('\0') || rel.to_ascii_lowercase().contains("%2e%2e") || rel.contains('\\') {
        return true;
    }
    for comp in Path::new(rel).components() {
        if matches!(
            comp,
            Component::ParentDir | Component::RootDir | Component::Prefix(_)
        ) {
            return true;
        }
    }
    false
}

fn is_contained_canonical(root: &Path, target: &Path) -> bool {
    let Ok(canon_root) = std::fs::canonicalize(root) else {
        return false;
    };
    if let Ok(canon_target) = std::fs::canonicalize(target) {
        return canon_target.starts_with(&canon_root);
    }
    if let Some(parent) = target.parent()
        && let Ok(canon_parent) = std::fs::canonicalize(parent)
    {
        return canon_parent.starts_with(&canon_root);
    }
    true
}

pub fn serve_plugin_asset(
    index: &ClientPackagesIndex,
    rest: &str,
    query: &HashMap<String, String>,
    headers: &HeaderMap,
) -> Response {
    let clean = rest.trim_start_matches('/');
    if has_traversal_markers(clean) {
        return forbidden_response();
    }
    let (pkg_name, subpath) = if clean.starts_with('@') {
        let mut parts = clean.splitn(3, '/');
        let (Some(scope), Some(name), Some(sub)) = (parts.next(), parts.next(), parts.next()) else {
            return not_found_response();
        };
        (format!("{scope}/{name}"), sub)
    } else {
        let Some((name, sub)) = clean.split_once('/') else {
            return not_found_response();
        };
        (name.to_string(), sub)
    };
    let Some(pkg) = index.packages.get(&pkg_name) else {
        return not_found_response();
    };
    let target = if subpath == "client.js" {
        pkg.client_entry.clone()
    } else if let Some(asset_rel) = subpath.strip_prefix("assets/") {
        pkg.pkg_dir.join("lib").join("assets").join(asset_rel)
    } else if let Some(client_dir) = pkg.client_entry.parent() {
        client_dir.join(subpath)
    } else {
        return not_found_response();
    };
    if !is_contained_canonical(&pkg.pkg_dir, &target) {
        return forbidden_response();
    }
    let Ok(bytes) = std::fs::read(&target) else {
        return not_found_response();
    };
    let cache_ctrl = if query.get("rev").is_some_and(|r| r == &pkg.rev) {
        "public, max-age=31536000, immutable"
    } else {
        "no-cache"
    };
    serve_bytes_with_etag(&target, bytes, headers, cache_ctrl)
}

pub fn serve_static_path(
    dist_root: &Path,
    rel_path: &str,
    headers: &HeaderMap,
    boot_graph: &WebBootGraph,
    is_index: bool,
) -> Response {
    serve_frontend_path(dist_root, rel_path, headers, boot_graph, is_index, None)
}

pub(crate) fn serve_frontend_path(
    dist_root: &Path,
    rel_path: &str,
    headers: &HeaderMap,
    boot_graph: &WebBootGraph,
    is_index: bool,
    upstream_head: Option<&str>,
) -> Response {
    let clean_rel = rel_path.trim_start_matches('/');
    if has_traversal_markers(clean_rel) {
        return forbidden_response();
    }

    let target: PathBuf = if is_index || clean_rel.is_empty() {
        dist_root.join("index.html")
    } else {
        dist_root.join(clean_rel)
    };
    if !is_contained_canonical(dist_root, &target) {
        return forbidden_response();
    }

    let Ok(bytes) = std::fs::read(&target) else {
        return not_found_response();
    };

    if is_index || clean_rel.is_empty() {
        let html = String::from_utf8_lossy(&bytes);
        let boot_json = serde_json::to_string(boot_graph).unwrap_or_else(|_| "{}".into());
        let inject = format!(
            "<base href=\"./\"><script>window.__DSH_BOOT__={boot_json};</script>"
        );
        let rendered = inject_into_head(&html, upstream_head.unwrap_or(&inject));
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
            .header(header::CACHE_CONTROL, "no-store")
            .header("referrer-policy", "no-referrer")
            .header("x-content-type-options", "nosniff")
            .body(Body::from(rendered))
            .unwrap();
    }

    serve_bytes_with_etag(&target, bytes, headers, "no-cache")
}

fn inject_into_head(html: &str, inject: &str) -> String {
    let lower = html.to_ascii_lowercase();
    if let Some(start) = lower.find("<head")
        && let Some(rel_end) = lower[start..].find('>')
    {
        let insert_at = start + rel_end + 1;
        return format!("{}{}{}", &html[..insert_at], inject, &html[insert_at..]);
    }
    format!("{inject}{html}")
}

pub(crate) fn serve_bytes_with_etag(
    target: &Path,
    bytes: Vec<u8>,
    headers: &HeaderMap,
    cache_control: &str,
) -> Response {
    let digest = Sha256::digest(&bytes);
    let etag = format!("W/\"{}\"", URL_SAFE_NO_PAD.encode(digest));
    if headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
        == Some(etag.as_str())
    {
        return Response::builder()
            .status(StatusCode::NOT_MODIFIED)
            .header(header::ETAG, etag)
            .header(header::CACHE_CONTROL, cache_control)
            .body(Body::empty())
            .unwrap();
    }

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, mime_for_path(target))
        .header(header::ETAG, etag)
        .header(header::CACHE_CONTROL, cache_control)
        .header("x-content-type-options", "nosniff")
        .body(Body::from(bytes))
        .unwrap()
}

fn forbidden_response() -> Response {
    Response::builder()
        .status(StatusCode::FORBIDDEN)
        .body(Body::empty())
        .unwrap()
}

fn not_found_response() -> Response {
    Response::builder()
        .status(StatusCode::NOT_FOUND)
        .body(Body::empty())
        .unwrap()
}

fn mime_for_path(path: &Path) -> &'static str {
    match path.extension().and_then(|e| e.to_str()) {
        Some("html") => "text/html; charset=utf-8",
        Some("js" | "mjs") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("png") => "image/png",
        Some("svg") => "image/svg+xml",
        Some("webp") => "image/webp",
        Some("jpg" | "jpeg") => "image/jpeg",
        Some("json" | "map") => "application/json",
        Some("webmanifest") => "application/manifest+json",
        Some("gz") => "application/gzip",
        _ => "application/octet-stream",
    }
}
