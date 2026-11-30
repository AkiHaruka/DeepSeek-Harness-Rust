use std::collections::HashMap;
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{broadcast, mpsc};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientRequest {
    #[serde(rename = "type")]
    pub kind: String,
    pub rpc_id: String,
    pub method: String,
    #[serde(default)]
    pub payload: Value,
}

/// Translate generated Typert arguments into the input used by Rust controllers.
pub(crate) fn controller_payload(payload: Value) -> Value {
    let Value::Object(mut envelope) = payload else {
        return payload;
    };
    if envelope.len() != 1 {
        return Value::Object(envelope);
    }
    match envelope.remove("args") {
        Some(Value::Object(mut args)) if args.len() == 1 && args.contains_key("request") => {
            args.remove("request").unwrap_or(Value::Null)
        }
        Some(args @ Value::Object(_)) => args,
        Some(other) => {
            envelope.insert("args".into(), other);
            Value::Object(envelope)
        }
        None => Value::Object(envelope),
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RpcFailure {
    pub code: String,
    pub message: String,
    pub details: Value,
}

impl RpcFailure {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            details: json!({}),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(untagged)]
pub enum ConnectionRpcResult {
    Ok { ok: bool, value: Value },
    Err { ok: bool, error: RpcFailure },
}

impl ConnectionRpcResult {
    pub fn ok(value: Value) -> Self {
        Self::Ok { ok: true, value }
    }

    pub fn err(error: RpcFailure) -> Self {
        Self::Err { ok: false, error }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerResponse {
    #[serde(rename = "type")]
    pub kind: &'static str,
    pub rpc_id: String,
    pub result: ConnectionRpcResult,
}

impl ServerResponse {
    pub fn ok(rpc_id: impl Into<String>, value: Value) -> Self {
        Self {
            kind: "server-response",
            rpc_id: rpc_id.into(),
            result: ConnectionRpcResult::ok(value),
        }
    }

    pub fn err(rpc_id: impl Into<String>, error: RpcFailure) -> Self {
        Self {
            kind: "server-response",
            rpc_id: rpc_id.into(),
            result: ConnectionRpcResult::err(error),
        }
    }
}

pub type RpcHandlerFn =
    Arc<dyn Fn(Value) -> BoxFuture<'static, Result<Value, RpcFailure>> + Send + Sync>;

pub type StreamOpenerFn = Arc<
    dyn Fn(
            Value,
            mpsc::UnboundedSender<Value>,
            CancellationToken,
        ) -> BoxFuture<'static, Result<(), RpcFailure>>
        + Send
        + Sync,
>;

pub type HttpRouteHandlerFn = Arc<
    dyn Fn(axum::http::HeaderMap, axum::body::Bytes) -> BoxFuture<'static, axum::response::Response>
        + Send
        + Sync,
>;

/// Unauthenticated route used only by browser redirect callbacks. The handler
/// receives the exact path, raw query and headers so it can validate the
/// redirect authority itself before admitting the response.
pub type PublicHttpRouteHandlerFn = Arc<
    dyn Fn(String, String, axum::http::HeaderMap) -> BoxFuture<'static, axum::response::Response>
        + Send
        + Sync,
>;

#[derive(Debug, Clone)]
pub struct HttpEndpointContext {
    pub principal: crate::remote_access::PeerPrincipal,
    pub method: axum::http::Method,
    pub path: String,
    pub query: String,
    pub headers: axum::http::HeaderMap,
    pub body: axum::body::Bytes,
}

pub type HttpEndpointHandlerFn =
    Arc<dyn Fn(HttpEndpointContext) -> BoxFuture<'static, axum::response::Response> + Send + Sync>;

#[derive(Debug)]
pub struct StreamingHttpEndpointContext {
    pub principal: crate::remote_access::PeerPrincipal,
    pub method: axum::http::Method,
    pub path: String,
    pub query: String,
    pub headers: axum::http::HeaderMap,
    pub body: axum::body::Body,
}

pub type StreamingHttpEndpointHandlerFn = Arc<
    dyn Fn(StreamingHttpEndpointContext) -> BoxFuture<'static, axum::response::Response>
        + Send
        + Sync,
>;

struct RegisteredHttpEndpoint {
    method: axum::http::Method,
    path: String,
    prefix: bool,
    handler: HttpEndpointHandlerFn,
}

struct RegisteredStreamingHttpEndpoint {
    method: axum::http::Method,
    path: String,
    prefix: bool,
    handler: StreamingHttpEndpointHandlerFn,
}

/// Typert Remote Gateway registry (`ctx.typertGateway`).
pub struct TypertGatewayService {
    rpc_handlers: RwLock<HashMap<String, RpcHandlerFn>>,
    stream_openers: RwLock<HashMap<String, StreamOpenerFn>>,
    http_routes: RwLock<HashMap<String, HttpRouteHandlerFn>>,
    public_http_routes: RwLock<HashMap<String, PublicHttpRouteHandlerFn>>,
    http_endpoints: RwLock<Vec<RegisteredHttpEndpoint>>,
    streaming_http_endpoints: RwLock<Vec<RegisteredStreamingHttpEndpoint>>,
    remote_access: RwLock<Option<Arc<crate::remote_access::RemoteAccessService>>>,
    events_tx: broadcast::Sender<Value>,
}

impl TypertGatewayService {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let (events_tx, _) = broadcast::channel(512);
        let svc = Arc::new(Self {
            rpc_handlers: RwLock::new(HashMap::new()),
            stream_openers: RwLock::new(HashMap::new()),
            http_routes: RwLock::new(HashMap::new()),
            public_http_routes: RwLock::new(HashMap::new()),
            http_endpoints: RwLock::new(Vec::new()),
            streaming_http_endpoints: RwLock::new(Vec::new()),
            remote_access: RwLock::new(None),
            events_tx,
        });
        svc.register_builtin_events();
        ctx.provide_named("typertGateway", Arc::clone(&svc));
        if let Some(ra) = ctx.get_named("remoteAccess").and_then(|v| {
            v.downcast::<crate::remote_access::RemoteAccessService>()
                .ok()
        }) {
            ra.bind_gateway(&svc);
        }
        svc
    }

    pub fn set_remote_access(&self, ra: Option<Arc<crate::remote_access::RemoteAccessService>>) {
        *self.remote_access.write() = ra;
    }

    pub fn remote_access(&self) -> Option<Arc<crate::remote_access::RemoteAccessService>> {
        self.remote_access.read().clone()
    }

    fn register_builtin_events(self: &Arc<Self>) {
        let tx_ref = self.events_tx.clone();
        self.register_stream("$events", move |_payload, out, cancel| {
            let mut rx = tx_ref.subscribe();
            Box::pin(async move {
                let home = dsh_util::dsh_home_path(&[]).to_string_lossy().into_owned();
                let ready = json!({
                    "type": "ready",
                    "clientId": dsh_util::random_uuid(),
                    "host": { "home": home },
                });
                if out.send(ready).is_err() {
                    return Ok(());
                }
                loop {
                    tokio::select! {
                        _ = cancel.cancelled() => break,
                        msg = rx.recv() => {
                            match msg {
                                Ok(v) => {
                                    if out.send(v).is_err() {
                                        break;
                                    }
                                }
                                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                                Err(broadcast::error::RecvError::Closed) => break,
                            }
                        }
                    }
                }
                Ok(())
            })
        });

        self.register_rpc("$events/result", |_payload| {
            Box::pin(async move { Ok(json!({ "accepted": true })) })
        });
    }

    /// Whether at least one remote event subscriber is currently connected.
    pub fn has_live_clients(&self) -> bool {
        self.events_tx.receiver_count() > 0
    }

    pub fn emit_remote_event(&self, event: &str, args: Value) {
        let _ = self.events_tx.send(json!({
            "type": "emit",
            "event": event,
            "args": args,
        }));
    }

    pub fn register_rpc<F>(&self, endpoint: impl Into<String>, handler: F)
    where
        F: Fn(Value) -> BoxFuture<'static, Result<Value, RpcFailure>> + Send + Sync + 'static,
    {
        self.rpc_handlers
            .write()
            .insert(endpoint.into(), Arc::new(handler));
    }

    pub fn register_stream<F>(&self, endpoint: impl Into<String>, opener: F)
    where
        F: Fn(
                Value,
                mpsc::UnboundedSender<Value>,
                CancellationToken,
            ) -> BoxFuture<'static, Result<(), RpcFailure>>
            + Send
            + Sync
            + 'static,
    {
        self.stream_openers
            .write()
            .insert(endpoint.into(), Arc::new(opener));
    }

    pub fn get_rpc(&self, endpoint: &str) -> Option<RpcHandlerFn> {
        self.rpc_handlers.read().get(endpoint).cloned()
    }

    pub fn get_stream(&self, endpoint: &str) -> Option<StreamOpenerFn> {
        self.stream_openers.read().get(endpoint).cloned()
    }

    pub fn register_http_route<F>(&self, path: impl Into<String>, handler: F)
    where
        F: Fn(
                axum::http::HeaderMap,
                axum::body::Bytes,
            ) -> BoxFuture<'static, axum::response::Response>
            + Send
            + Sync
            + 'static,
    {
        self.http_routes
            .write()
            .insert(path.into(), Arc::new(handler));
    }

    /// Register an unauthenticated GET route. The longest matching prefix
    /// wins, and registration replaces the previous handler for that prefix.
    pub fn register_public_http_route<F>(&self, path: impl Into<String>, handler: F)
    where
        F: Fn(
                String,
                String,
                axum::http::HeaderMap,
            ) -> BoxFuture<'static, axum::response::Response>
            + Send
            + Sync
            + 'static,
    {
        self.public_http_routes
            .write()
            .insert(path.into(), Arc::new(handler));
    }

    pub fn match_public_http_route(&self, path: &str) -> Option<PublicHttpRouteHandlerFn> {
        self.public_http_routes
            .read()
            .iter()
            .filter(|(prefix, _)| path.starts_with(prefix.as_str()))
            .max_by_key(|(prefix, _)| prefix.len())
            .map(|(_, handler)| Arc::clone(handler))
    }

    pub fn get_http_route(&self, path: &str) -> Option<HttpRouteHandlerFn> {
        self.http_routes.read().get(path).cloned()
    }

    pub fn register_http_endpoint<F>(
        &self,
        method: axum::http::Method,
        path: impl Into<String>,
        prefix: bool,
        handler: F,
    ) where
        F: Fn(HttpEndpointContext) -> BoxFuture<'static, axum::response::Response>
            + Send
            + Sync
            + 'static,
    {
        let path = path.into();
        let mut endpoints = self.http_endpoints.write();
        endpoints.retain(|e| !(e.method == method && e.path == path && e.prefix == prefix));
        endpoints.push(RegisteredHttpEndpoint {
            method,
            path,
            prefix,
            handler: Arc::new(handler),
        });
    }

    pub fn match_http_endpoint(
        &self,
        method: &axum::http::Method,
        path: &str,
    ) -> Option<HttpEndpointHandlerFn> {
        let endpoints = self.http_endpoints.read();
        if let Some(exact) = endpoints
            .iter()
            .find(|e| e.method == *method && !e.prefix && e.path == path)
        {
            return Some(Arc::clone(&exact.handler));
        }
        endpoints
            .iter()
            .filter(|e| e.method == *method && e.prefix && path.starts_with(&e.path))
            .max_by_key(|e| e.path.len())
            .map(|e| Arc::clone(&e.handler))
    }

    /// Register a raw streaming HTTP endpoint whose request body is NOT pre-buffered in RAM.
    pub fn register_streaming_http_endpoint<F>(
        &self,
        method: axum::http::Method,
        path: impl Into<String>,
        prefix: bool,
        handler: F,
    ) where
        F: Fn(StreamingHttpEndpointContext) -> BoxFuture<'static, axum::response::Response>
            + Send
            + Sync
            + 'static,
    {
        let path = path.into();
        let mut endpoints = self.streaming_http_endpoints.write();
        endpoints.retain(|e| !(e.method == method && e.prefix == prefix && e.path == path));
        endpoints.push(RegisteredStreamingHttpEndpoint {
            method,
            path,
            prefix,
            handler: Arc::new(handler),
        });
    }

    pub fn match_streaming_http_endpoint(
        &self,
        method: &axum::http::Method,
        path: &str,
    ) -> Option<StreamingHttpEndpointHandlerFn> {
        let endpoints = self.streaming_http_endpoints.read();
        if let Some(exact) = endpoints
            .iter()
            .find(|e| e.method == *method && !e.prefix && e.path == path)
        {
            return Some(Arc::clone(&exact.handler));
        }
        endpoints
            .iter()
            .filter(|e| e.method == *method && e.prefix && path.starts_with(&e.path))
            .max_by_key(|e| e.path.len())
            .map(|e| Arc::clone(&e.handler))
    }
}
