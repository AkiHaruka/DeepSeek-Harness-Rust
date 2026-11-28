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

pub fn scan_client_packages(packages_root: Option<&Path>) -> WebBootGraph {
    let Some(root) = packages_root else {
        return WebBootGraph::default();
    };
    if !root.is_dir() {
        return WebBootGraph::default();
    }
    let mut entries = Vec::new();
    if let Ok(read_dir) = std::fs::read_dir(root) {
        for dir_ent in read_dir.flatten() {
            let pkg_dir = dir_ent.path();
            let pkg_json = pkg_dir.join("package.json");
            let client_js = pkg_dir.join("lib").join("client.js");
            if !pkg_json.is_file() || !client_js.is_file() {
                continue;
            }
            if let Ok(raw) = std::fs::read_to_string(&pkg_json)
                && let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw)
                && val.pointer("/dsh/client").is_some()
                && let Some(id) = val.get("name").and_then(|v| v.as_str())
            {
                let rev = std::fs::metadata(&client_js)
                    .and_then(|m| m.modified())
                    .ok()
                    .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                    .map(|d| d.as_secs().to_string())
                    .unwrap_or_else(|| "1".into());
                entries.push(WebBootEntry {
                    id: id.to_string(),
                    url: format!("/plugins/{id}/client.js?rev={rev}"),
                    rev,
                    inject: Vec::new(),
                    immediately: false,
                });
            }
        }
    }
    entries.sort_by(|a, b| a.id.cmp(&b.id));
    WebBootGraph {
        rev: format!("dsh-rs-{}", entries.len()),
        entries,
        batches: Vec::new(),
    }
}

pub fn serve_static_path(
    dist_root: &Path,
    rel_path: &str,
    headers: &HeaderMap,
    boot_graph: &WebBootGraph,
    is_index: bool,
) -> Response {
    let clean_rel = rel_path.trim_start_matches('/');
    if clean_rel.contains('\0')
        || clean_rel.to_ascii_lowercase().contains("%2e%2e")
        || clean_rel.contains('\\')
    {
        return Response::builder()
            .status(StatusCode::FORBIDDEN)
            .body(Body::empty())
            .unwrap();
    }
    let rel_p = Path::new(clean_rel);
    for comp in rel_p.components() {
        if matches!(comp, Component::ParentDir | Component::RootDir | Component::Prefix(_)) {
            return Response::builder()
                .status(StatusCode::FORBIDDEN)
                .body(Body::empty())
                .unwrap();
        }
    }

    let target: PathBuf = if is_index || clean_rel.is_empty() {
        dist_root.join("index.html")
    } else {
        dist_root.join(rel_p)
    };
    if let (Ok(canon_root), Ok(canon_target)) =
        (std::fs::canonicalize(dist_root), std::fs::canonicalize(&target))
        && !canon_target.starts_with(&canon_root)
    {
        return Response::builder()
            .status(StatusCode::FORBIDDEN)
            .body(Body::empty())
            .unwrap();
    }

    let Ok(bytes) = std::fs::read(&target) else {
        return Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Body::empty())
            .unwrap();
    };

    if is_index || clean_rel.is_empty() {
        let html = String::from_utf8_lossy(&bytes);
        let boot_json = serde_json::to_string(boot_graph).unwrap_or_else(|_| "{}".into());
        let inject = format!(
            "<base href=\"./\"><script>window.__DSH_BOOT__={boot_json};</script>"
        );
        let rendered = if let Some(idx) = html.find("<head>") {
            format!("{}<head>{}{}", &html[..idx], inject, &html[idx + 6..])
        } else {
            format!("{inject}{html}")
        };
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
            .body(Body::from(rendered))
            .unwrap();
    }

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
            .header(header::CACHE_CONTROL, "no-cache")
            .body(Body::empty())
            .unwrap();
    }

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, mime_for_path(&target))
        .header(header::ETAG, etag)
        .header(header::CACHE_CONTROL, "no-cache")
        .body(Body::from(bytes))
        .unwrap()
}

fn mime_for_path(path: &Path) -> &'static str {
    match path.extension().and_then(|e| e.to_str()) {
        Some("html") => "text/html; charset=utf-8",
        Some("js" | "mjs") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("png") => "image/png",
        Some("svg") => "image/svg+xml",
        Some("json" | "map") => "application/json",
        Some("webmanifest") => "application/manifest+json",
        Some("gz") => "application/gzip",
        _ => "application/octet-stream",
    }
}
