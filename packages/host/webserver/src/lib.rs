//! HTTP/WebSocket Web Gateway (`dsh-gateway`), aligned with
//! `@deepseek-ai/dsh-host-webserver`, `@deepseek-ai/dsh-client-connection`,
//! `@deepseek-ai/dsh-host-authentication-token`, `@deepseek-ai/dsh-api-gateway`,
//! and `@deepseek-ai/dsh-host-frontend-static`.

pub mod auth;
pub mod mux;
pub mod remote_access;
pub mod rpc;
pub mod static_files;
mod upstream_boot;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::ws::WebSocketUpgrade;
use axum::extract::{DefaultBodyLimit, Path as AxumPath, Query, State};
use axum::http::{HeaderMap, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_storage::StorageJsonService;
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tower_http::compression::CompressionLayer;

pub use auth::{
    BrowserAuthService, HostOriginTrustPolicy, validate_bind_host,
    validate_bind_host_with_options, validate_trusted_host,
};
pub use remote_access::{
    PeerPrincipal, RemoteAccessBinding, RemoteAccessConditionFn, RemoteAccessConditionInput,
    RemoteAccessDecision, RemoteAccessFrame, RemoteAccessGrant, RemoteAccessPlugin,
    RemoteAccessPolicy, RemoteAccessRequest, RemoteAccessResource, RemoteAccessRole,
    RemoteAccessService,
};
pub use rpc::{
    ClientRequest, HttpEndpointContext, HttpEndpointHandlerFn, RpcFailure, ServerResponse,
    StreamingHttpEndpointContext, TypertGatewayService,
};
pub use static_files::{ClientPackagesIndex, WebBootGraph, scan_client_packages};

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
    pub allow_wildcard_bind: bool,
    #[serde(default)]
    pub frontend_dist: Option<String>,
    #[serde(default)]
    pub client_packages_root: Option<String>,
    #[serde(default)]
    pub client_boot_graph: Option<String>,
    #[serde(default = "default_heartbeat_ms")]
    pub websocket_heartbeat_interval_ms: u64,
    #[serde(default = "default_cookie_max_age_days")]
    pub cookie_max_age_days: u64,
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
fn default_cookie_max_age_days() -> u64 {
    30
}

impl Default for WebServerConfig {
    fn default() -> Self {
        Self {
            host: default_host(),
            port: default_port(),
            trusted_hosts: Vec::new(),
            allow_wildcard_bind: false,
            frontend_dist: None,
            client_packages_root: None,
            client_boot_graph: None,
            websocket_heartbeat_interval_ms: default_heartbeat_ms(),
            cookie_max_age_days: default_cookie_max_age_days(),
        }
    }
}

pub type ReadinessHook = Arc<dyn Fn() -> Result<Value, String> + Send + Sync>;

#[derive(Clone)]
struct GatewayState {
    ctx: Context,
    auth: Arc<BrowserAuthService>,
    trust: Arc<HostOriginTrustPolicy>,
    gateway: Arc<TypertGatewayService>,
    frontend_dist: Option<PathBuf>,
    packages_index: ClientPackagesIndex,
    upstream_boot: Option<Arc<upstream_boot::UpstreamBoot>>,
    heartbeat_ms: u64,
    draining: Arc<AtomicBool>,
}

/// Live HTTP + WebSocket server handle (`ctx.webServer`).
pub struct WebServerHandle {
    addr: SocketAddr,
    auth: Arc<BrowserAuthService>,
    draining: Arc<AtomicBool>,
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

    pub fn begin_drain(&self) {
        self.draining.store(true, Ordering::Release);
    }

    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Acquire)
    }

    pub async fn shutdown(&self) {
        self.begin_drain();
        self.shutdown.cancel();
        let handle = self.join.lock().take();
        if let Some(h) = handle {
            let _ = tokio::time::timeout(Duration::from_secs(5), h).await;
        }
    }
}

pub async fn start_webserver(
    ctx: &Context,
    cfg: WebServerConfig,
) -> anyhow::Result<Arc<WebServerHandle>> {
    let allow_wildcard = cfg.allow_wildcard_bind
        || std::env::var("DSH_ALLOW_WILDCARD_BIND")
            .ok()
            .is_some_and(|v| matches!(v.trim(), "1" | "true" | "TRUE"));
    validate_bind_host_with_options(&cfg.host, allow_wildcard, &cfg.trusted_hosts)?;
    for entry in &cfg.trusted_hosts {
        validate_trusted_host(entry)?;
    }

    let gateway = ctx
        .get::<TypertGatewayService>()
        .unwrap_or_else(|| TypertGatewayService::new(ctx));
    let storage = ctx.get::<StorageJsonService>();
    let auth = Arc::new(BrowserAuthService::with_storage(
        storage.as_deref(),
        cfg.cookie_max_age_days,
    ));
    let trust = Arc::new(HostOriginTrustPolicy::new(
        cfg.host.clone(),
        cfg.trusted_hosts.clone(),
    ));
    let frontend_dist = cfg.frontend_dist.map(PathBuf::from);
    let client_packages_root = cfg.client_packages_root.map(PathBuf::from);
    let packages_index = scan_client_packages(client_packages_root.as_deref());
    let upstream_boot = cfg
        .client_boot_graph
        .as_deref()
        .map(|path| {
            upstream_boot::UpstreamBoot::load(std::path::Path::new(path), &packages_index)
                .map(Arc::new)
        })
        .transpose()?;

    let draining = Arc::new(AtomicBool::new(false));
    let state = GatewayState {
        ctx: ctx.clone(),
        auth: Arc::clone(&auth),
        trust,
        gateway,
        frontend_dist,
        packages_index,
        upstream_boot,
        heartbeat_ms: cfg.websocket_heartbeat_interval_ms,
        draining: Arc::clone(&draining),
    };

    let app = Router::new()
        .route("/healthz", get(handle_healthz))
        .route("/readyz", get(handle_readyz))
        .route(
            "/connect",
            get(handle_connect_get).post(handle_connect_post),
        )
        .route("/api/remote.mux", get(handle_ws_mux))
        .route(
            "/mcp/oauth/callback/{key}",
            get(handle_public_oauth_callback),
        )
        .route("/api/file-upload", post(handle_file_upload_route))
        .route("/api/session.export", get(handle_session_export_route))
        .route("/api/session.markdown", get(handle_session_markdown_route))
        .route(
            "/api/{*endpoint}",
            get(handle_api_get)
                .post(handle_api_rpc)
                .layer(DefaultBodyLimit::disable()),
        )
        .route("/plugins/{*rest}", get(handle_plugin_asset))
        .route("/plugins/", get(handle_plugin_batch))
        .route("/", get(handle_root))
        .fallback(any(handle_fallback))
        .layer(DefaultBodyLimit::max(64 * 1024 * 1024))
        .layer(CompressionLayer::new())
        .with_state(state);

    let bind_addr = format!("{}:{}", cfg.host, cfg.port);
    let listener = TcpListener::bind(&bind_addr).await?;
    let addr = listener.local_addr()?;
    let shutdown = CancellationToken::new();
    let sd_clone = shutdown.clone();
    let sd_effect = shutdown.clone();

    let join = tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                sd_clone.cancelled().await;
            })
            .await;
    });

    ctx.effect(move || {
        sd_effect.cancel();
    });

    let handle = Arc::new(WebServerHandle {
        addr,
        auth,
        draining,
        shutdown,
        join: Mutex::new(Some(join)),
    });
    ctx.provide_named("webServer", Arc::clone(&handle));
    Ok(handle)
}

async fn handle_healthz() -> Response {
    (
        StatusCode::OK,
        axum::Json(json!({ "status": "ok" })),
    )
        .into_response()
}

async fn handle_readyz(State(st): State<GatewayState>) -> Response {
    if st.draining.load(Ordering::Acquire) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            axum::Json(json!({ "status": "draining" })),
        )
            .into_response();
    }
    if let Some(hook) = st
        .ctx
        .get_named("readinessCheck")
        .and_then(|any| any.downcast::<ReadinessHook>().ok())
    {
        match hook() {
            Ok(details) => {
                return (
                    StatusCode::OK,
                    axum::Json(json!({ "status": "ready", "details": details })),
                )
                    .into_response();
            }
            Err(reason) => {
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    axum::Json(json!({ "status": "not_ready", "reason": reason })),
                )
                    .into_response();
            }
        }
    }
    (
        StatusCode::OK,
        axum::Json(json!({ "status": "ready" })),
    )
        .into_response()
}

async fn handle_public_oauth_callback(
    State(st): State<GatewayState>,
    headers: HeaderMap,
    uri: Uri,
    axum::extract::Path(key): axum::extract::Path<String>,
) -> Response {
    let path = format!("/mcp/oauth/callback/{key}");
    let Some(handler) = st.gateway.match_public_http_route(&path) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    handler(path, uri.query().unwrap_or_default().to_string(), headers).await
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
            "{}={}; Path=/; HttpOnly; SameSite=Strict; Max-Age={}",
            st.auth.cookie_name(),
            val,
            st.auth.max_age_seconds()
        );
        return Response::builder()
            .status(StatusCode::SEE_OTHER)
            .header(header::SET_COOKIE, cookie)
            .header(header::LOCATION, "./")
            .header(header::CACHE_CONTROL, "no-store")
            .header("referrer-policy", "no-referrer")
            .body(Body::empty())
            .unwrap();
    }
    if !st.auth.is_authenticated(&headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized").into_response();
    }
    if let Some(ref dist) = st.frontend_dist {
        return static_files::serve_frontend_path(
            dist,
            "",
            &headers,
            &st.packages_index.boot_graph,
            true,
            st.upstream_boot.as_ref().map(|boot| boot.head.as_str()),
        );
    }
    axum::Json(json!({
        "status": "ok",
        "backend": "dsh-rs",
        "boot": st.packages_index.boot_graph,
    }))
    .into_response()
}

async fn handle_connect_get(
    State(st): State<GatewayState>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    if !st.trust.is_trusted_request(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let Some(tok) = q.get("token") else {
        return (StatusCode::UNAUTHORIZED, "missing launch token").into_response();
    };
    if !st.auth.verify_launch_token(tok) {
        return (StatusCode::UNAUTHORIZED, "invalid launch token").into_response();
    }
    let host = headers
        .get("host")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("127.0.0.1");
    let val = st.auth.sign_cookie_value(host);
    let cookie = format!(
        "{}={}; Path=/; HttpOnly; SameSite=Strict; Max-Age={}",
        st.auth.cookie_name(),
        val,
        st.auth.max_age_seconds()
    );
    Response::builder()
        .status(StatusCode::FOUND)
        .header(header::SET_COOKIE, cookie)
        .header(header::LOCATION, "./api/remote.mux")
        .header(header::CACHE_CONTROL, "no-store")
        .header("referrer-policy", "no-referrer")
        .body(Body::empty())
        .unwrap()
}

async fn handle_connect_post(
    State(st): State<GatewayState>,
    headers: HeaderMap,
    body: Option<axum::Json<Value>>,
) -> Response {
    if !st.trust.is_trusted_request(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let body_tok = body
        .as_ref()
        .and_then(|b| b.get("token"))
        .and_then(|v| v.as_str());
    let authorized = if let Some(tok) = body_tok {
        st.auth.verify_launch_token(tok)
    } else {
        st.auth.is_authenticated(&headers)
    };
    if !authorized {
        return (StatusCode::UNAUTHORIZED, "unauthorized").into_response();
    }
    let api_token = st.auth.issue_api_token();
    axum::Json(json!({ "token": api_token })).into_response()
}

async fn handle_file_upload_route(
    State(st): State<GatewayState>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    if !st.trust.is_trusted_request(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if !st.auth.is_authenticated(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some(handler) = st.gateway.get_http_route("/api/file-upload") else {
        return StatusCode::NOT_FOUND.into_response();
    };
    handler(headers, body).await
}

async fn handle_registered_get_route(
    path: &'static str,
    st: &GatewayState,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    if !st.trust.is_trusted_request(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if !st.auth.is_authenticated(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some(handler) = st.gateway.get_http_route(path) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let query_bytes = axum::body::Bytes::from(uri.query().unwrap_or("").as_bytes().to_vec());
    handler(headers, query_bytes).await
}

async fn handle_session_export_route(
    State(st): State<GatewayState>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    handle_registered_get_route("/api/session.export", &st, headers, uri).await
}

async fn handle_session_markdown_route(
    State(st): State<GatewayState>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    handle_registered_get_route("/api/session.markdown", &st, headers, uri).await
}

fn resolve_principal(
    st: &GatewayState,
    headers: &HeaderMap,
    query: Option<&str>,
) -> Option<PeerPrincipal> {
    if st.auth.is_authenticated(headers) {
        return Some(PeerPrincipal::Owner);
    }
    st.gateway
        .remote_access()
        .and_then(|ra| ra.authenticate_peer(headers, query))
}

async fn handle_api_get(
    State(st): State<GatewayState>,
    headers: HeaderMap,
    uri: Uri,
    AxumPath(endpoint): AxumPath<String>,
) -> Response {
    if !st.trust.is_trusted_request(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let query = uri.query().unwrap_or("").to_string();
    let full_path = format!("/api/{endpoint}");
    if let Some(ep_handler) = st.gateway.match_http_endpoint(&Method::GET, &full_path) {
        let Some(principal) = resolve_principal(&st, &headers, Some(&query)) else {
            return StatusCode::UNAUTHORIZED.into_response();
        };
        let ep_ctx = HttpEndpointContext {
            principal: principal.clone(),
            method: Method::GET,
            path: full_path,
            query,
            headers,
            body: axum::body::Bytes::new(),
        };
        return remote_access::with_invocation(principal, endpoint, ep_handler(ep_ctx)).await;
    }
    if let Some(handler) = st.gateway.get_http_route(&full_path) {
        let Some(principal) = resolve_principal(&st, &headers, Some(&query)) else {
            return StatusCode::UNAUTHORIZED.into_response();
        };
        if !principal.is_owner() {
            return StatusCode::FORBIDDEN.into_response();
        }
        let query_bytes = axum::body::Bytes::from(query.into_bytes());
        return handler(headers, query_bytes).await;
    }
    StatusCode::NOT_FOUND.into_response()
}

async fn handle_api_rpc(
    State(st): State<GatewayState>,
    headers: HeaderMap,
    uri: Uri,
    AxumPath(endpoint): AxumPath<String>,
    body: Body,
) -> Response {
    if !st.trust.is_trusted_request(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let query = uri.query().unwrap_or("").to_string();
    let Some(principal) = resolve_principal(&st, &headers, Some(&query)) else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let full_path = format!("/api/{endpoint}");
    if let Some(ep_handler) = st
        .gateway
        .match_streaming_http_endpoint(&Method::POST, &full_path)
    {
        let ep_ctx = StreamingHttpEndpointContext {
            principal: principal.clone(),
            method: Method::POST,
            path: full_path,
            query,
            headers,
            body,
        };
        return remote_access::with_invocation(principal, endpoint, ep_handler(ep_ctx)).await;
    }

    let body = match axum::body::to_bytes(body, 64 * 1024 * 1024).await {
        Ok(b) => b,
        Err(_) => {
            return (
                StatusCode::PAYLOAD_TOO_LARGE,
                axum::Json(json!({ "ok": false, "error": "request body exceeds 64 MiB limit" })),
            )
                .into_response();
        }
    };

    if let Some(ep_handler) = st.gateway.match_http_endpoint(&Method::POST, &full_path) {
        let ep_ctx = HttpEndpointContext {
            principal: principal.clone(),
            method: Method::POST,
            path: full_path,
            query,
            headers,
            body,
        };
        return remote_access::with_invocation(principal, endpoint, ep_handler(ep_ctx)).await;
    }

    let Ok(req) = serde_json::from_slice::<ClientRequest>(&body) else {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({ "ok": false, "error": "invalid client-request JSON" })),
        )
            .into_response();
    };
    if req.kind != "client-request" || req.method != endpoint {
        return axum::Json(ServerResponse::err(
            req.rpc_id,
            RpcFailure::new(
                "gateway/bad-request",
                format!(
                    "method {:?} does not match endpoint {:?}",
                    req.method, endpoint
                ),
            ),
        ))
        .into_response();
    }
    let payload = rpc::controller_payload(req.payload);
    if let Some(ra) = st.gateway.remote_access()
        && let RemoteAccessDecision::Deny { reason } =
            ra.decide_rpc(&principal, &endpoint, &payload)
    {
        return (
            StatusCode::FORBIDDEN,
            axum::Json(ServerResponse::err(
                req.rpc_id,
                RpcFailure::new("remote-access/denied", reason),
            )),
        )
            .into_response();
    }
    let Some(handler) = st.gateway.get_rpc(&endpoint) else {
        return (
            StatusCode::NOT_FOUND,
            axum::Json(ServerResponse::err(
                req.rpc_id,
                RpcFailure::new(
                    "gateway/not-found",
                    format!("unknown endpoint {endpoint:?}"),
                ),
            )),
        )
            .into_response();
    };
    let res = remote_access::with_invocation(principal, endpoint, handler(payload)).await;
    match res {
        Ok(val) => axum::Json(ServerResponse::ok(req.rpc_id, val)).into_response(),
        Err(err) => axum::Json(ServerResponse::err(req.rpc_id, err)).into_response(),
    }
}

async fn handle_ws_mux(
    State(st): State<GatewayState>,
    headers: HeaderMap,
    uri: Uri,
    ws: WebSocketUpgrade,
) -> Response {
    if !st.trust.is_trusted_request(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let Some(principal) = resolve_principal(&st, &headers, uri.query()) else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let gw = Arc::clone(&st.gateway);
    let hb = st.heartbeat_ms;
    ws.on_upgrade(move |socket| mux::handle_mux_socket_for_principal(socket, gw, hb, principal))
}

async fn handle_plugin_asset(
    State(st): State<GatewayState>,
    headers: HeaderMap,
    AxumPath(rest): AxumPath<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    if !st.trust.is_trusted_request(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    static_files::serve_plugin_asset(&st.packages_index, &rest, &query, &headers)
}

async fn handle_plugin_batch(
    State(st): State<GatewayState>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    if !st.trust.is_trusted_request(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if !st.auth.is_authenticated(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let (Some(boot), Some(query)) = (st.upstream_boot, uri.query()) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    boot.serve_batch(query, &headers)
}

async fn handle_fallback(State(st): State<GatewayState>, headers: HeaderMap, uri: Uri) -> Response {
    if !st.trust.is_trusted_request(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let Some(ref dist) = st.frontend_dist else {
        return StatusCode::NOT_FOUND.into_response();
    };
    static_files::serve_static_path(
        dist,
        uri.path(),
        &headers,
        &st.packages_index.boot_graph,
        false,
    )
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
    async fn public_oauth_callback_bypasses_cookie_auth_but_api_does_not() {
        let context = Context::root();
        let gateway = TypertGatewayService::new(&context);
        gateway.register_public_http_route(
            "/mcp/oauth/callback/",
            |_path, query, _headers| {
                Box::pin(async move {
                    (StatusCode::OK, format!("callback:{query}")).into_response()
                })
            },
        );
        gateway.register_rpc("ping/echo", |payload| {
            Box::pin(async move { Ok(payload) })
        });
        let handle = start_webserver(
            &context,
            WebServerConfig {
                host: "127.0.0.1".into(),
                port: 0,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let client = reqwest::Client::new();

        let callback = client
            .get(format!(
                "{}/mcp/oauth/callback/test-key?code=one-time&state=opaque",
                handle.base_url()
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(callback.status(), StatusCode::OK);
        assert_eq!(
            callback.text().await.unwrap(),
            "callback:code=one-time&state=opaque"
        );

        let api = client
            .post(format!("{}/api/ping/echo", handle.base_url()))
            .json(&json!({
                "type": "client-request",
                "rpcId": "unauthenticated",
                "method": "ping/echo",
                "payload": {}
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(api.status(), StatusCode::UNAUTHORIZED);

        context.dispose();
        handle.shutdown().await;
    }

    #[tokio::test]
    async fn gateway_enforces_auth_origin_rpc_ws_mux_and_static_bounds() {
        let dir = std::env::temp_dir().join(format!("dsh_gw_test_{}", uuid::Uuid::new_v4()));
        let dist_dir = dir.join("dist");
        let pkgs_dir = dir.join("packages");
        let demo_pkg = pkgs_dir.join("client-demo");
        std::fs::create_dir_all(&dist_dir).unwrap();
        std::fs::create_dir_all(demo_pkg.join("lib").join("assets")).unwrap();
        std::fs::write(
            dist_dir.join("index.html"),
            "<html><head lang=\"en\"></head><body>hi</body></html>",
        )
        .unwrap();
        std::fs::write(dist_dir.join("app.js"), "console.log(1);").unwrap();
        std::fs::write(
            demo_pkg.join("package.json"),
            r#"{"name":"@deepseek-ai/dsh-client-demo","dsh":{"client":{"immediately":true,"inject":["connection"]}}}"#,
        )
        .unwrap();
        std::fs::write(demo_pkg.join("lib").join("client.js"), "export default {};").unwrap();
        std::fs::write(
            demo_pkg.join("lib").join("assets").join("logo.svg"),
            "<svg></svg>",
        )
        .unwrap();

        let ctx = Context::root();
        // Wildcard bind rejected
        assert!(
            start_webserver(
                &ctx,
                WebServerConfig {
                    host: "0.0.0.0".into(),
                    port: 0,
                    ..Default::default()
                }
            )
            .await
            .is_err()
        );

        let gw = TypertGatewayService::new(&ctx);
        gw.register_rpc("ping/echo", |payload| {
            Box::pin(async move { Ok(json!({ "echo": payload })) })
        });
        gw.register_stream("burst/items", |_payload, out, _cancel| {
            Box::pin(async move {
                for i in 0..20 {
                    let _ = out.send(json!({ "seq": i }));
                }
                Ok(())
            })
        });
        let handle = start_webserver(
            &ctx,
            WebServerConfig {
                host: "127.0.0.1".into(),
                port: 0,
                trusted_hosts: Vec::new(),
                allow_wildcard_bind: false,
                frontend_dist: Some(dist_dir.to_string_lossy().into_owned()),
                client_packages_root: Some(pkgs_dir.to_string_lossy().into_owned()),
                client_boot_graph: None,
                websocket_heartbeat_interval_ms: 2000,
                cookie_max_age_days: 30,
            },
        )
        .await
        .unwrap();

        let base = handle.base_url();
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();

        // 1. Untrusted Origin, cross-port Origin, opaque "null", and Sec-Fetch-Site: cross-site rejected with 403.
        for (hdr_k, hdr_v) in [
            ("Origin", "http://evil.example.com"),
            ("Origin", "http://127.0.0.1:9999"),
            ("Origin", "null"),
            ("Sec-Fetch-Site", "cross-site"),
        ] {
            let evil = client
                .post(format!("{base}/api/ping/echo"))
                .header(hdr_k, hdr_v)
                .json(&json!({ "type": "client-request", "rpcId": "r0", "method": "ping/echo", "payload": {} }))
                .send()
                .await
                .unwrap();
            assert_eq!(
                evil.status(),
                StatusCode::FORBIDDEN,
                "expected 403 for {hdr_k}: {hdr_v}"
            );
        }

        // 2. Unauthenticated RPC rejected with 401.
        let unauth = client
            .post(format!("{base}/api/ping/echo"))
            .json(&json!({ "type": "client-request", "rpcId": "r1", "method": "ping/echo", "payload": {} }))
            .send()
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

        // 3. GET /?token= mints cookie and 303 redirects to ./; POST /connect with cookie mints Bearer token.
        let root_auth = client.get(handle.authenticated_url()).send().await.unwrap();
        assert_eq!(root_auth.status(), StatusCode::SEE_OTHER);
        let cookie = root_auth
            .headers()
            .get(header::SET_COOKIE)
            .unwrap()
            .to_str()
            .unwrap()
            .split(';')
            .next()
            .unwrap()
            .to_string();

        let index_res = client
            .get(format!("{base}/"))
            .header(header::COOKIE, &cookie)
            .send()
            .await
            .unwrap();
        assert_eq!(index_res.status(), StatusCode::OK);
        let index_html = index_res.text().await.unwrap();
        assert!(index_html.contains("window.__DSH_BOOT__="));
        assert!(index_html.contains("@deepseek-ai/dsh-client-demo"));

        let conn = client
            .post(format!("{base}/connect"))
            .header(header::COOKIE, &cookie)
            .send()
            .await
            .unwrap();
        assert_eq!(conn.status(), StatusCode::OK);
        let conn_json: Value = conn.json().await.unwrap();
        let bearer = conn_json["token"].as_str().unwrap().to_string();

        // GET /connect?token=... sets cookie and redirects to ./api/remote.mux
        let get_conn = client
            .get(format!("{base}/connect?token={}", handle.launch_token()))
            .send()
            .await
            .unwrap();
        assert_eq!(get_conn.status(), StatusCode::FOUND);
        assert_eq!(
            get_conn.headers().get(header::LOCATION).unwrap(),
            "./api/remote.mux"
        );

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

        // 5. Static ETag + 304 + plugin assets + traversal 403.
        let js1 = client.get(format!("{base}/app.js")).send().await.unwrap();
        assert_eq!(js1.status(), StatusCode::OK);
        let etag = js1
            .headers()
            .get("etag")
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let js2 = client
            .get(format!("{base}/app.js"))
            .header("If-None-Match", etag)
            .send()
            .await
            .unwrap();
        assert_eq!(js2.status(), StatusCode::NOT_MODIFIED);

        let plug_js = client
            .get(format!(
                "{base}/plugins/@deepseek-ai/dsh-client-demo/client.js"
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(plug_js.status(), StatusCode::OK);
        assert!(plug_js.text().await.unwrap().contains("export default"));

        let plug_asset = client
            .get(format!(
                "{base}/plugins/@deepseek-ai/dsh-client-demo/assets/logo.svg"
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(plug_asset.status(), StatusCode::OK);

        let direct_trav = static_files::serve_static_path(
            &dist_dir,
            "../Cargo.toml",
            &HeaderMap::new(),
            &static_files::WebBootGraph::default(),
            false,
        );
        assert_eq!(direct_trav.status(), StatusCode::FORBIDDEN);

        // 6. WebSocket /api/remote.mux burst ordering (all 20 items arrive BEFORE End).
        let ws_url = format!("ws://{}/api/remote.mux", handle.bound_addr());
        let mut req = ws_url.into_client_request().unwrap();
        req.headers_mut().insert(
            "Authorization",
            HeaderValue::from_str(&format!("Bearer {bearer}")).unwrap(),
        );
        let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            json!({ "type": "open", "streamId": "b1", "endpoint": "burst/items", "payload": {} })
                .to_string()
                .into(),
        ))
        .await
        .unwrap();

        let mut received = Vec::new();
        while let Some(Ok(msg)) = ws.next().await {
            if let tokio_tungstenite::tungstenite::Message::Text(txt) = msg {
                let frame: Value = serde_json::from_str(&txt).unwrap();
                if frame["type"] == "item" {
                    received.push(frame["value"]["seq"].as_u64().unwrap());
                } else if frame["type"] == "end" {
                    break;
                }
            }
        }
        assert_eq!(received, (0..20).collect::<Vec<u64>>());

        ctx.dispose();
        handle.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn healthz_readyz_drain_and_wildcard_bind_validation() {
        // Wildcard bind rejected by default or without trustedHosts.
        assert!(validate_bind_host_with_options("0.0.0.0", false, &["localhost:3080".into()]).is_err());
        assert!(validate_bind_host_with_options("0.0.0.0", true, &[]).is_err());
        assert!(validate_bind_host_with_options("0.0.0.0", true, &["localhost:3080".into()]).is_ok());

        let ctx = Context::root();
        let hook: ReadinessHook = Arc::new(|| Ok(json!({ "residentSessions": 0 })));
        ctx.provide_named("readinessCheck", Arc::new(hook));
        let handle = start_webserver(
            &ctx,
            WebServerConfig {
                host: "127.0.0.1".into(),
                port: 0,
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let client = reqwest::Client::new();
        let h = client
            .get(format!("{}/healthz", handle.base_url()))
            .send()
            .await
            .unwrap();
        assert_eq!(h.status(), reqwest::StatusCode::OK);

        let r1 = client
            .get(format!("{}/readyz", handle.base_url()))
            .send()
            .await
            .unwrap();
        assert_eq!(r1.status(), reqwest::StatusCode::OK);

        handle.begin_drain();
        let r2 = client
            .get(format!("{}/readyz", handle.base_url()))
            .send()
            .await
            .unwrap();
        assert_eq!(r2.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);

        ctx.dispose();
        handle.shutdown().await;
    }
}
