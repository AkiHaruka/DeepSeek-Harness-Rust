//! HTTP/WebSocket Web Gateway (`dsh-gateway`), aligned with
//! `@deepseek-ai/dsh-host-webserver`, `@deepseek-ai/dsh-client-connection`,
//! `@deepseek-ai/dsh-host-authentication-token`, `@deepseek-ai/dsh-api-gateway`,
//! and `@deepseek-ai/dsh-host-frontend-static`.

pub mod auth;
pub mod mux;
pub mod rpc;
pub mod static_files;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::ws::WebSocketUpgrade;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{HeaderMap, StatusCode, Uri, header};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{any, get, post};
use dsh_cordis::{BoxFuture, Context, Plugin};
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tower_http::compression::CompressionLayer;

pub use auth::{BrowserAuthService, HostOriginTrustPolicy};
pub use rpc::{ClientRequest, RpcFailure, ServerResponse, TypertGatewayService};
pub use static_files::{WebBootGraph, scan_client_packages};

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WebServerConfig {
    #[serde(default = "default_host")]
    pub host: String,
    #[serde(default = "default_port")]
    pub port: u16,
    #[serde(default)]
    pub trusted_hosts: Vec<String>,
    #[serde(default)]
    pub frontend_dist: Option<String>,
    #[serde(default)]
    pub client_packages_root: Option<String>,
    #[serde(default = "default_heartbeat_ms")]
    pub websocket_heartbeat_interval_ms: u64,
}

fn default_host() -> String {
    "127.0.0.1".into()
}
fn default_port() -> u16 {
    3080
}
fn default_heartbeat_ms() -> u64 {
    2000
}

impl Default for WebServerConfig {
    fn default() -> Self {
        Self {
            host: default_host(),
            port: default_port(),
            trusted_hosts: Vec::new(),
            frontend_dist: None,
            client_packages_root: None,
            websocket_heartbeat_interval_ms: default_heartbeat_ms(),
        }
    }
}

#[derive(Clone)]
struct GatewayState {
    auth: Arc<BrowserAuthService>,
    trust: Arc<HostOriginTrustPolicy>,
    gateway: Arc<TypertGatewayService>,
    frontend_dist: Option<PathBuf>,
    client_packages_root: Option<PathBuf>,
    boot_graph: WebBootGraph,
    heartbeat_ms: u64,
}

/// Live HTTP + WebSocket server handle (`ctx.webServer`).
pub struct WebServerHandle {
    addr: SocketAddr,
    auth: Arc<BrowserAuthService>,
    shutdown: CancellationToken,
    join: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl WebServerHandle {
    pub fn bound_addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn authenticated_url(&self) -> String {
        format!("http://{}/?token={}", self.addr, self.auth.launch_token())
    }

    pub fn launch_token(&self) -> &str {
        self.auth.launch_token()
    }

    pub async fn shutdown(&self) {
        self.shutdown.cancel();
        let handle = self.join.lock().take();
        if let Some(h) = handle {
            let _ = h.await;
        }
    }
}

pub async fn start_webserver(
    ctx: &Context,
    cfg: WebServerConfig,
) -> anyhow::Result<Arc<WebServerHandle>> {
    let gateway = ctx
        .get::<TypertGatewayService>()
        .unwrap_or_else(|| TypertGatewayService::new(ctx));
    let auth = Arc::new(BrowserAuthService::new());
    let trust = Arc::new(HostOriginTrustPolicy::new(
        cfg.host.clone(),
        cfg.trusted_hosts.clone(),
    ));
    let frontend_dist = cfg.frontend_dist.map(PathBuf::from);
    let client_packages_root = cfg.client_packages_root.map(PathBuf::from);
    let boot_graph = scan_client_packages(client_packages_root.as_deref());

    let state = GatewayState {
        auth: Arc::clone(&auth),
        trust,
        gateway,
        frontend_dist,
        client_packages_root,
        boot_graph,
        heartbeat_ms: cfg.websocket_heartbeat_interval_ms,
    };

    let app = Router::new()
        .route("/connect", post(handle_connect))
        .route("/api/remote.mux", get(handle_ws_mux))
        .route("/api/{*endpoint}", post(handle_api_rpc))
        .route("/plugins/{*rest}", get(handle_plugin_asset))
        .route("/", get(handle_root))
        .fallback(any(handle_fallback))
        .layer(CompressionLayer::new())
        .with_state(state);

    let bind_addr = format!("{}:{}", cfg.host, cfg.port);
    let listener = TcpListener::bind(&bind_addr).await?;
    let addr = listener.local_addr()?;
    let shutdown = CancellationToken::new();
    let sd_clone = shutdown.clone();

    let join = tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                sd_clone.cancelled().await;
            })
            .await;
    });

    let handle = Arc::new(WebServerHandle {
        addr,
        auth,
        shutdown,
        join: Mutex::new(Some(join)),
    });
    ctx.provide_named("webServer", Arc::clone(&handle));
    Ok(handle)
}

async fn handle_root(
    State(st): State<GatewayState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    if !st.trust.is_trusted_request(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if let Some(tok) = q.get("token") {
        if !st.auth.verify_launch_token(tok) {
            return (StatusCode::UNAUTHORIZED, "invalid launch token").into_response();
        }
        let host = headers
            .get("host")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("127.0.0.1");
        let val = st.auth.sign_cookie_value(host);
        let cookie = format!(
            "{}={}; Path=/; HttpOnly; SameSite=Lax; Max-Age={}",
            st.auth.cookie_name(),
            val,
            30 * 24 * 60 * 60
        );
        return Response::builder()
            .status(StatusCode::FOUND)
            .header(header::SET_COOKIE, cookie)
            .header(header::LOCATION, "/")
            .body(Body::empty())
            .unwrap();
    }
    if !st.auth.is_authenticated(&headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized").into_response();
    }
    if let Some(ref dist) = st.frontend_dist {
        return static_files::serve_static_path(dist, "", &headers, &st.boot_graph, true);
    }
    axum::Json(json!({
        "status": "ok",
        "backend": "dsh-rs",
        "boot": st.boot_graph,
    }))
    .into_response()
}

async fn handle_connect(
    State(st): State<GatewayState>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    if !st.trust.is_trusted_request(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let Some(tok) = body.get("token").and_then(|v| v.as_str()) else {
        return (StatusCode::BAD_REQUEST, "missing token").into_response();
    };
    if !st.auth.verify_launch_token(tok) {
        return (StatusCode::UNAUTHORIZED, "invalid token").into_response();
    }
    let api_token = st.auth.issue_api_token();
    axum::Json(json!({ "token": api_token })).into_response()
}

async fn handle_api_rpc(
    State(st): State<GatewayState>,
    headers: HeaderMap,
    AxumPath(endpoint): AxumPath<String>,
    axum::Json(req): axum::Json<ClientRequest>,
) -> Response {
    if !st.trust.is_trusted_request(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if !st.auth.is_authenticated(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if req.kind != "client-request" || req.method != endpoint {
        return axum::Json(ServerResponse::err(
            req.rpc_id,
            RpcFailure::new(
                "gateway/bad-request",
                format!("method {:?} does not match endpoint {:?}", req.method, endpoint),
            ),
        ))
        .into_response();
    }
    let Some(handler) = st.gateway.get_rpc(&endpoint) else {
        return (
            StatusCode::NOT_FOUND,
            axum::Json(ServerResponse::err(
                req.rpc_id,
                RpcFailure::new("gateway/not-found", format!("unknown endpoint {endpoint:?}")),
            )),
        )
            .into_response();
    };
    match handler(req.payload).await {
        Ok(val) => axum::Json(ServerResponse::ok(req.rpc_id, val)).into_response(),
        Err(err) => axum::Json(ServerResponse::err(req.rpc_id, err)).into_response(),
    }
}

async fn handle_ws_mux(
    State(st): State<GatewayState>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    if !st.trust.is_trusted_request(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if !st.auth.is_authenticated(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let gw = Arc::clone(&st.gateway);
    let hb = st.heartbeat_ms;
    ws.on_upgrade(move |socket| mux::handle_mux_socket(socket, gw, hb))
}

async fn handle_plugin_asset(
    State(st): State<GatewayState>,
    headers: HeaderMap,
    AxumPath(rest): AxumPath<String>,
) -> Response {
    if !st.trust.is_trusted_request(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let Some(ref root) = st.client_packages_root else {
        return StatusCode::NOT_FOUND.into_response();
    };
    static_files::serve_static_path(root, &rest, &headers, &st.boot_graph, false)
}

async fn handle_fallback(
    State(st): State<GatewayState>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    if !st.trust.is_trusted_request(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let Some(ref dist) = st.frontend_dist else {
        return Redirect::to("/").into_response();
    };
    static_files::serve_static_path(dist, uri.path(), &headers, &st.boot_graph, false)
}

// ── Plugins ─────────────────────────────────────────────────────────────────

pub struct ApiGatewayPlugin;
impl Plugin for ApiGatewayPlugin {
    fn name(&self) -> &'static str {
        "api-gateway"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            TypertGatewayService::new(ctx);
            Ok(())
        })
    }
}

pub struct WebServerPlugin;
impl Plugin for WebServerPlugin {
    fn name(&self) -> &'static str {
        "host-webserver"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: WebServerConfig = if config.is_null() {
                WebServerConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            start_webserver(ctx, cfg).await?;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    use tokio_tungstenite::tungstenite::http::HeaderValue;

    #[tokio::test]
    async fn gateway_enforces_auth_origin_rpc_ws_mux_and_static_bounds() {
        let dir = std::env::temp_dir().join(format!("dsh_gw_test_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("index.html"), "<html><head></head><body>hi</body></html>").unwrap();
        std::fs::write(dir.join("app.js"), "console.log(1);").unwrap();

        let ctx = Context::root();
        let gw = TypertGatewayService::new(&ctx);
        gw.register_rpc("ping/echo", |payload| {
            Box::pin(async move { Ok(json!({ "echo": payload })) })
        });
        let handle = start_webserver(
            &ctx,
            WebServerConfig {
                host: "127.0.0.1".into(),
                port: 0,
                trusted_hosts: Vec::new(),
                frontend_dist: Some(dir.to_string_lossy().into_owned()),
                client_packages_root: None,
                websocket_heartbeat_interval_ms: 2000,
            },
        )
        .await
        .unwrap();

        let base = handle.base_url();
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();

        // 1. Untrusted Origin rejected with 403.
        let evil = client
            .post(format!("{base}/api/ping/echo"))
            .header("Origin", "http://evil.example.com")
            .json(&json!({ "type": "client-request", "rpcId": "r0", "method": "ping/echo", "payload": {} }))
            .send()
            .await
            .unwrap();
        assert_eq!(evil.status(), StatusCode::FORBIDDEN);

        // 2. Unauthenticated RPC rejected with 401.
        let unauth = client
            .post(format!("{base}/api/ping/echo"))
            .json(&json!({ "type": "client-request", "rpcId": "r1", "method": "ping/echo", "payload": {} }))
            .send()
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

        // 3. Exchange launch token via /connect for Bearer token.
        let conn = client
            .post(format!("{base}/connect"))
            .json(&json!({ "token": handle.launch_token() }))
            .send()
            .await
            .unwrap();
        assert_eq!(conn.status(), StatusCode::OK);
        let conn_json: Value = conn.json().await.unwrap();
        let bearer = conn_json["token"].as_str().unwrap().to_string();

        // 4. Authenticated unary RPC succeeds with ServerResponse envelope.
        let rpc_res = client
            .post(format!("{base}/api/ping/echo"))
            .bearer_auth(&bearer)
            .json(&json!({ "type": "client-request", "rpcId": "r2", "method": "ping/echo", "payload": { "x": 42 } }))
            .send()
            .await
            .unwrap();
        assert_eq!(rpc_res.status(), StatusCode::OK);
        let body: Value = rpc_res.json().await.unwrap();
        assert_eq!(body["type"], "server-response");
        assert_eq!(body["rpcId"], "r2");
        assert_eq!(body["result"]["ok"], true);
        assert_eq!(body["result"]["value"]["echo"]["x"], 42);

        // 5. Static ETag + 304 + traversal 403.
        let js1 = client.get(format!("{base}/app.js")).send().await.unwrap();
        assert_eq!(js1.status(), StatusCode::OK);
        let etag = js1.headers().get("etag").unwrap().to_str().unwrap().to_string();
        let js2 = client
            .get(format!("{base}/app.js"))
            .header("If-None-Match", etag)
            .send()
            .await
            .unwrap();
        assert_eq!(js2.status(), StatusCode::NOT_MODIFIED);

        let trav = client
            .get(format!("{base}/..%5cCargo.toml"))
            .send()
            .await
            .unwrap();
        assert!(trav.status() == StatusCode::FORBIDDEN || trav.status() == StatusCode::NOT_FOUND);
        let direct_trav = static_files::serve_static_path(
            &dir,
            "../Cargo.toml",
            &HeaderMap::new(),
            &static_files::WebBootGraph::default(),
            false,
        );
        assert_eq!(direct_trav.status(), StatusCode::FORBIDDEN);

        // 6. WebSocket /api/remote.mux $events stream ready frame + cancel.
        let ws_url = format!("ws://{}/api/remote.mux", handle.bound_addr());
        let mut req = ws_url.into_client_request().unwrap();
        req.headers_mut().insert(
            "Authorization",
            HeaderValue::from_str(&format!("Bearer {bearer}")).unwrap(),
        );
        let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            json!({ "type": "open", "streamId": "s1", "endpoint": "$events", "payload": {} })
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
        let first = ws.next().await.unwrap().unwrap();
        let txt = first.into_text().unwrap();
        let frame: Value = serde_json::from_str(&txt).unwrap();
        assert_eq!(frame["type"], "item");
        assert_eq!(frame["streamId"], "s1");
        assert_eq!(frame["value"]["type"], "ready");

        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            json!({ "type": "cancel", "streamId": "s1" }).to_string().into(),
        ))
        .await
        .unwrap();

        handle.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}
