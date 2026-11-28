//! Native host open-in-app integration (`@deepseek-ai/dsh-host-open-in-app`).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::http::{Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::{HttpEndpointContext, RemoteAccessService, RpcFailure, TypertGatewayService};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::process::Command;

pub const OPEN_IN_APP_APPS_PATH: &str = "/api/open-in-app/apps";
pub const OPEN_IN_APP_ICON_PREFIX: &str = "/api/open-in-app/icon/";
pub const OPEN_IN_APP_OPEN_PATH: &str = "/api/open-in-app/open";

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenInAppConfig {
    #[serde(default = "default_probe_timeout_ms")]
    pub probe_timeout_ms: u64,
    #[serde(default)]
    pub search_dirs: Vec<PathBuf>,
    #[serde(default)]
    pub allow_when_ssh: bool,
}

fn default_probe_timeout_ms() -> u64 {
    2000
}

impl Default for OpenInAppConfig {
    fn default() -> Self {
        Self {
            probe_timeout_ms: default_probe_timeout_ms(),
            search_dirs: Vec::new(),
            allow_when_ssh: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenInAppEntry {
    pub id: String,
    pub label: String,
    pub command: String,
    pub executable: PathBuf,
}

struct CatalogDef {
    id: &'static str,
    label: &'static str,
    candidates: &'static [&'static str],
    color: &'static str,
    glyph: &'static str,
}

const APP_CATALOG: &[CatalogDef] = &[
    CatalogDef {
        id: "vscode",
        label: "Visual Studio Code",
        candidates: &["code", "code.cmd"],
        color: "#007ACC",
        glyph: "VS",
    },
    CatalogDef {
        id: "cursor",
        label: "Cursor",
        candidates: &["cursor", "cursor.cmd"],
        color: "#111827",
        glyph: "CU",
    },
    CatalogDef {
        id: "windsurf",
        label: "Windsurf",
        candidates: &["windsurf", "windsurf.cmd"],
        color: "#0D9488",
        glyph: "WS",
    },
    CatalogDef {
        id: "zed",
        label: "Zed",
        candidates: &["zed"],
        color: "#2563EB",
        glyph: "ZD",
    },
    CatalogDef {
        id: "terminal",
        label: "Terminal",
        #[cfg(windows)]
        candidates: &["wt.exe", "pwsh.exe", "powershell.exe"],
        #[cfg(not(windows))]
        candidates: &["x-terminal-emulator", "kitty", "alacritty", "open"],
        color: "#1E293B",
        glyph: ">_",
    },
    CatalogDef {
        id: "file-manager",
        label: "File Manager",
        #[cfg(windows)]
        candidates: &["explorer.exe"],
        #[cfg(target_os = "macos")]
        candidates: &["open"],
        #[cfg(all(unix, not(target_os = "macos")))]
        candidates: &["xdg-open"],
        color: "#D97706",
        glyph: "FM",
    },
];

fn launched_via_ssh() -> bool {
    ["SSH_CONNECTION", "SSH_CLIENT", "SSH_TTY"]
        .iter()
        .any(|k| std::env::var_os(k).is_some_and(|v| !v.is_empty()))
}

fn resolve_executable(candidates: &[&str], extra_dirs: &[PathBuf]) -> Option<(String, PathBuf)> {
    let mut dirs: Vec<PathBuf> = extra_dirs.to_vec();
    if let Some(path_os) = std::env::var_os("PATH") {
        dirs.extend(std::env::split_paths(&path_os));
    }
    for cand in candidates {
        for dir in &dirs {
            let p = dir.join(cand);
            if p.is_file() {
                return Some(((*cand).to_string(), p));
            }
            #[cfg(windows)]
            if Path::new(cand).extension().is_none() {
                for ext in ["exe", "cmd", "bat"] {
                    let pe = dir.join(format!("{cand}.{ext}"));
                    if pe.is_file() {
                        return Some(((*cand).to_string(), pe));
                    }
                }
            }
        }
    }
    None
}

pub struct OpenInAppService {
    cfg: OpenInAppConfig,
    resolved: RwLock<Option<HashMap<String, OpenInAppEntry>>>,
}

impl OpenInAppService {
    pub fn new(ctx: &Context, cfg: OpenInAppConfig) -> Arc<Self> {
        let svc = Arc::new(Self {
            cfg,
            resolved: RwLock::new(None),
        });
        ctx.provide_named("openInApp", Arc::clone(&svc));
        svc
    }

    pub fn probe_all(&self) -> HashMap<String, OpenInAppEntry> {
        if let Some(cached) = self.resolved.read().as_ref() {
            return cached.clone();
        }
        let fresh = self.compute_catalog();
        *self.resolved.write() = Some(fresh.clone());
        fresh
    }

    pub fn refresh(&self) -> HashMap<String, OpenInAppEntry> {
        let fresh = self.compute_catalog();
        *self.resolved.write() = Some(fresh.clone());
        fresh
    }

    fn compute_catalog(&self) -> HashMap<String, OpenInAppEntry> {
        let mut out = HashMap::new();
        if launched_via_ssh() && !self.cfg.allow_when_ssh {
            return out;
        }
        for def in APP_CATALOG {
            if let Some((command, executable)) =
                resolve_executable(def.candidates, &self.cfg.search_dirs)
            {
                out.insert(
                    def.id.to_string(),
                    OpenInAppEntry {
                        id: def.id.to_string(),
                        label: def.label.to_string(),
                        command,
                        executable,
                    },
                );
            }
        }
        out
    }

    pub fn icon_svg(&self, id: &str) -> Option<(String, Vec<u8>)> {
        let map = self.probe_all();
        if !map.contains_key(id) {
            return None;
        }
        let def = APP_CATALOG.iter().find(|d| d.id == id)?;
        let svg = format!(
            "<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"64\" height=\"64\" viewBox=\"0 0 64 64\"><rect width=\"64\" height=\"64\" rx=\"14\" fill=\"{}\"/><text x=\"32\" y=\"40\" text-anchor=\"middle\" font-family=\"ui-sans-serif,system-ui,sans-serif\" font-size=\"22\" font-weight=\"700\" fill=\"#ffffff\">{}</text></svg>",
            def.color, def.glyph
        );
        Some(("image/svg+xml".to_string(), svg.into_bytes()))
    }

    pub async fn launch(&self, app_id: &str, raw_path: &str) -> Result<(), (StatusCode, &'static str, String)> {
        if raw_path.trim().is_empty() || raw_path.contains('\0') {
            return Err((
                StatusCode::BAD_REQUEST,
                "bad-request",
                "path must be a non-empty directory path".to_string(),
            ));
        }
        let path_ref = Path::new(raw_path);
        if !path_ref.is_absolute() {
            return Err((
                StatusCode::BAD_REQUEST,
                "bad-request",
                "path must be an absolute directory path".to_string(),
            ));
        }
        let mut entry = self.probe_all().get(app_id).cloned();
        if entry.is_none() {
            entry = self.refresh().get(app_id).cloned();
        }
        let Some(mut app) = entry else {
            return Err((
                StatusCode::BAD_REQUEST,
                "bad-request",
                format!("unknown or unavailable app: {app_id}"),
            ));
        };
        let Ok(canon) = std::fs::canonicalize(path_ref) else {
            return Err((
                StatusCode::NOT_FOUND,
                "not-found",
                format!("directory does not exist: {raw_path}"),
            ));
        };
        if !canon.is_dir() {
            return Err((
                StatusCode::NOT_FOUND,
                "not-found",
                format!("directory does not exist: {raw_path}"),
            ));
        }
        if !app.executable.is_file() {
            let refreshed = self.refresh();
            let Some(next) = refreshed.get(app_id).cloned() else {
                return Err((
                    StatusCode::BAD_GATEWAY,
                    "launch-failed",
                    format!("app {app_id} executable no longer available"),
                ));
            };
            app = next;
        }
        let mut cmd = Command::new(&app.executable);
        cmd.arg(&canon);
        let timeout_ms = self.cfg.probe_timeout_ms.max(200);
        match tokio::time::timeout(Duration::from_millis(timeout_ms), async {
            let child = cmd.spawn()?;
            Ok::<_, std::io::Error>(child.id())
        })
        .await
        {
            Ok(Ok(_pid)) => Ok(()),
            Ok(Err(e)) => Err((
                StatusCode::BAD_GATEWAY,
                "launch-failed",
                format!("failed to launch {}: {e}", app.id),
            )),
            Err(_) => Err((
                StatusCode::BAD_GATEWAY,
                "launch-failed",
                format!("timed out launching {}", app.id),
            )),
        }
    }
}

fn require_owner_http(ctx: &HttpEndpointContext) -> Option<Response> {
    if !ctx.principal.is_owner() {
        return Some(
            (
                StatusCode::FORBIDDEN,
                axum::Json(json!({ "code": "forbidden", "message": "owner access required" })),
            )
                .into_response(),
        );
    }
    None
}

pub struct OpenInAppPlugin;

impl Plugin for OpenInAppPlugin {
    fn name(&self) -> &'static str {
        "open-in-app"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: OpenInAppConfig = if config.is_null() {
                OpenInAppConfig::default()
            } else {
                serde_json::from_value(config).unwrap_or_default()
            };
            let svc = OpenInAppService::new(ctx, cfg);

            if let Some(gw) = ctx
                .get_named("typertGateway")
                .and_then(|v| v.downcast::<TypertGatewayService>().ok())
            {
                let svc_c = Arc::clone(&svc);
                gw.register_http_endpoint(Method::GET, OPEN_IN_APP_APPS_PATH, false, move |ep_ctx| {
                    let svc_c = Arc::clone(&svc_c);
                    Box::pin(async move {
                        if let Some(resp) = require_owner_http(&ep_ctx) {
                            return resp;
                        }
                        let mut keys: Vec<String> = svc_c.probe_all().into_keys().collect();
                        keys.sort();
                        axum::Json(json!({ "apps": keys })).into_response()
                    })
                });

                let svc_c = Arc::clone(&svc);
                gw.register_http_endpoint(Method::GET, OPEN_IN_APP_ICON_PREFIX, true, move |ep_ctx| {
                    let svc_c = Arc::clone(&svc_c);
                    Box::pin(async move {
                        if let Some(resp) = require_owner_http(&ep_ctx) {
                            return resp;
                        }
                        let id = ep_ctx
                            .path
                            .strip_prefix(OPEN_IN_APP_ICON_PREFIX)
                            .unwrap_or("")
                            .trim_matches('/');
                        let Some((mime, bytes)) = svc_c.icon_svg(id) else {
                            return (
                                StatusCode::NOT_FOUND,
                                axum::Json(json!({ "code": "not-found", "message": format!("no icon for {id}") })),
                            )
                                .into_response();
                        };
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(header::CONTENT_TYPE, mime)
                            .header(header::CACHE_CONTROL, "public, max-age=3600")
                            .body(axum::body::Body::from(bytes))
                            .unwrap()
                    })
                });

                let svc_c = Arc::clone(&svc);
                gw.register_http_endpoint(Method::POST, OPEN_IN_APP_OPEN_PATH, false, move |ep_ctx| {
                    let svc_c = Arc::clone(&svc_c);
                    Box::pin(async move {
                        if let Some(resp) = require_owner_http(&ep_ctx) {
                            return resp;
                        }
                        let essence = ep_ctx
                            .headers
                            .get(header::CONTENT_TYPE)
                            .and_then(|v| v.to_str().ok())
                            .and_then(|s| s.split(';').next())
                            .map(|s| s.trim().to_ascii_lowercase())
                            .unwrap_or_default();
                        if essence != "application/json" {
                            return (
                                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                                axum::Json(json!({ "code": "unsupported-media-type", "message": "content-type must be application/json" })),
                            )
                                .into_response();
                        }
                        let Ok(val) = serde_json::from_slice::<Value>(&ep_ctx.body) else {
                            return (
                                StatusCode::BAD_REQUEST,
                                axum::Json(json!({ "code": "bad-request", "message": "invalid JSON body" })),
                            )
                                .into_response();
                        };
                        let (Some(app), Some(path)) = (
                            val.get("app").and_then(|v| v.as_str()),
                            val.get("path").and_then(|v| v.as_str()),
                        ) else {
                            return (
                                StatusCode::BAD_REQUEST,
                                axum::Json(json!({ "code": "bad-request", "message": "request body must be JSON with string \"app\" and \"path\"" })),
                            )
                                .into_response();
                        };
                        match svc_c.launch(app, path).await {
                            Ok(()) => axum::Json(json!({ "ok": true })).into_response(),
                            Err((status, code, message)) => (
                                status,
                                axum::Json(json!({ "code": code, "message": message })),
                            )
                                .into_response(),
                        }
                    })
                });

                let svc_c = Arc::clone(&svc);
                let ctx_c = ctx.clone();
                gw.register_rpc("host/openInApp/apps", move |_| {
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
                        let mut apps: Vec<_> = svc_c.probe_all().into_values().collect();
                        apps.sort_by(|a, b| a.id.cmp(&b.id));
                        Ok(json!({ "apps": apps }))
                    })
                });

                let svc_c = Arc::clone(&svc);
                let ctx_c = ctx.clone();
                gw.register_rpc("host/openInApp/open", move |params| {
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
                        let Some(app) = params.get("app").and_then(|v| v.as_str()) else {
                            return Err(RpcFailure::new("bad-request", "missing app"));
                        };
                        let Some(path) = params.get("path").and_then(|v| v.as_str()) else {
                            return Err(RpcFailure::new("bad-request", "missing path"));
                        };
                        svc_c
                            .launch(app, path)
                            .await
                            .map(|()| json!({ "ok": true }))
                            .map_err(|(_, code, msg)| RpcFailure::new(code, msg))
                    })
                });
            }

            Ok(())
        })
    }
}
