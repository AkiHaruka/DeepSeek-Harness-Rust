//! Host inspect registry and Client query bridge.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use dsh_gateway::TypertGatewayService;
use parking_lot::Mutex;
use serde_json::{Value, json};
use tokio::sync::oneshot;

use crate::types::*;

#[derive(Debug, Clone)]
pub struct InspectError {
    pub code: &'static str,
    pub message: String,
}

impl std::fmt::Display for InspectError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}
impl std::error::Error for InspectError {}

pub type InspectQuery = Arc<
    dyn Fn(String, Option<Value>, String) -> BoxFuture<'static, Result<Value, InspectError>>
        + Send
        + Sync,
>;

#[derive(Clone)]
pub struct HostCordisInspectProviderRegistration {
    pub manifest: CordisInspectProviderManifest,
    pub query: InspectQuery,
}

struct StoredProvider {
    order: u64,
    registration: HostCordisInspectProviderRegistration,
    token: Arc<()>,
}

struct PendingClientQuery {
    request: CordisInspectQueryRequest,
    method: CordisInspectMethodManifest,
    failure: Option<String>,
    settle: oneshot::Sender<CordisInspectQueryResolution>,
}

pub struct CordisInspectRegistryService {
    gateway: Arc<TypertGatewayService>,
    providers: Mutex<HashMap<String, StoredProvider>>,
    pending: Mutex<HashMap<String, PendingClientQuery>>,
    client_manifest: Mutex<Option<Vec<CordisInspectProviderManifest>>>,
    next_request: AtomicU64,
    next_provider_order: AtomicU64,
    timeout_ms: u64,
}

impl CordisInspectRegistryService {
    pub fn new(gateway: Arc<TypertGatewayService>, timeout_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            gateway,
            providers: Mutex::new(HashMap::new()),
            pending: Mutex::new(HashMap::new()),
            client_manifest: Mutex::new(None),
            next_request: AtomicU64::new(1),
            next_provider_order: AtomicU64::new(0),
            timeout_ms,
        })
    }

    pub fn register(
        self: &Arc<Self>,
        registration: HostCordisInspectProviderRegistration,
    ) -> anyhow::Result<Disposer> {
        let manifest = validate_manifest(registration.manifest)?;
        let id = manifest.id.clone();
        if self.providers.lock().contains_key(&id) {
            anyhow::bail!("Host Cordis inspect provider \"{id}\" is already registered");
        }
        let weak = Arc::downgrade(self);
        let remove_id = id.clone();
        let token = Arc::new(());
        let order = self.next_provider_order.fetch_add(1, Ordering::Relaxed);
        self.providers.lock().insert(
            id.clone(),
            StoredProvider {
                order,
                registration: HostCordisInspectProviderRegistration {
                    manifest,
                    query: registration.query,
                },
                token: Arc::clone(&token),
            },
        );
        Ok(Disposer::new(move || {
            if let Some(service) = weak.upgrade() {
                let mut providers = service.providers.lock();
                if providers
                    .get(&remove_id)
                    .is_some_and(|stored| Arc::ptr_eq(&stored.token, &token))
                {
                    providers.remove(&remove_id);
                }
            }
        }))
    }

    pub fn sync_client_manifest(
        &self,
        providers: Vec<CordisInspectProviderManifest>,
    ) -> anyhow::Result<()> {
        let mut ids = HashMap::new();
        let mut validated = Vec::new();
        for provider in providers {
            let provider = validate_manifest(provider)?;
            if ids.insert(provider.id.clone(), ()).is_some() {
                anyhow::bail!(
                    "Client Cordis inspect manifest repeats provider \"{}\"",
                    provider.id
                );
            }
            validated.push(provider);
        }
        *self.client_manifest.lock() = Some(validated);
        Ok(())
    }

    pub fn list(&self) -> Vec<CordisInspectProviderView> {
        let mut out = Vec::new();
        let providers = self.providers.lock();
        let mut hosts: Vec<_> = providers.values().collect();
        hosts.sort_by_key(|provider| provider.order);
        for provider in hosts {
            out.push(CordisInspectProviderView {
                platform: CordisInspectPlatform::Host,
                manifest: provider.registration.manifest.clone(),
            });
        }
        if let Some(manifest) = self.client_manifest.lock().as_ref() {
            for provider in manifest {
                out.push(CordisInspectProviderView {
                    platform: CordisInspectPlatform::Client,
                    manifest: provider.clone(),
                });
            }
        }
        out
    }

    pub async fn query(
        &self,
        platform: CordisInspectPlatform,
        provider: &str,
        method: &str,
        input: Option<Value>,
        agent_id: &str,
    ) -> Result<Value, InspectError> {
        match platform {
            CordisInspectPlatform::Host => self.query_host(provider, method, input, agent_id).await,
            CordisInspectPlatform::Client => {
                self.query_client(provider, method, input, agent_id).await
            }
        }
    }

    async fn query_host(
        &self,
        provider_id: &str,
        method_name: &str,
        input: Option<Value>,
        agent_id: &str,
    ) -> Result<Value, InspectError> {
        let registration = self
            .providers
            .lock()
            .get(provider_id)
            .map(|stored| stored.registration.clone())
            .ok_or_else(|| InspectError {
                code: "INSPECT_PROVIDER_NOT_FOUND",
                message: format!(
                    "Host Cordis inspect provider \"{provider_id}\" is not registered"
                ),
            })?;
        let method = find_method(&registration.manifest, method_name)?;
        validate_input("Host", provider_id, &method, input.as_ref())?;
        let data =
            (registration.query)(method_name.to_string(), input, agent_id.to_string()).await?;
        validate_output("Host", provider_id, &method, &data)?;
        Ok(data)
    }

    async fn query_client(
        &self,
        provider_id: &str,
        method_name: &str,
        input: Option<Value>,
        agent_id: &str,
    ) -> Result<Value, InspectError> {
        let provider = self
            .client_manifest
            .lock()
            .as_ref()
            .and_then(|providers| {
                providers
                    .iter()
                    .find(|provider| provider.id == provider_id)
                    .cloned()
            })
            .ok_or_else(|| InspectError {
                code: "INSPECT_PROVIDER_NOT_FOUND",
                message: format!(
                    "Client Cordis inspect provider \"{provider_id}\" is not registered"
                ),
            })?;
        let method = find_method(&provider, method_name)?;
        validate_input("Client", provider_id, &method, input.as_ref())?;
        if !self.gateway.has_live_clients() {
            return Err(InspectError {
                code: "INSPECT_CLIENT_UNAVAILABLE",
                message: format!(
                    "Client inspect query {provider_id}.{method_name} has no connected Harness page. Open or reconnect the Harness page, then retry."
                ),
            });
        }
        let request_id = format!(
            "inspect-{}",
            self.next_request.fetch_add(1, Ordering::Relaxed)
        );
        let request = CordisInspectQueryRequest {
            request_id: request_id.clone(),
            agent_id: agent_id.to_string(),
            provider: provider_id.to_string(),
            method: method_name.to_string(),
            input,
        };
        let (tx, rx) = oneshot::channel();
        self.pending.lock().insert(
            request_id.clone(),
            PendingClientQuery {
                request: request.clone(),
                method: method.clone(),
                failure: None,
                settle: tx,
            },
        );
        self.gateway.emit_remote_event(
            "cordis/inspect-query",
            serde_json::to_value(&request).unwrap_or(Value::Null),
        );
        let resolution = tokio::time::timeout(Duration::from_millis(self.timeout_ms), rx).await;
        let resolution = match resolution {
            Ok(Ok(resolution)) => resolution,
            _ => {
                let failure = self
                    .pending
                    .lock()
                    .remove(&request_id)
                    .and_then(|pending| pending.failure);
                let detail = failure
                    .map(|failure| format!("Client failure: {failure}"))
                    .unwrap_or_else(|| {
                        "Open or reconnect the Harness page, then retry.".to_string()
                    });
                return Err(InspectError {
                    code: "INSPECT_TIMEOUT",
                    message: format!(
                        "Client inspect query {provider_id}.{method_name} timed out after {}ms. {detail}",
                        self.timeout_ms
                    ),
                });
            }
        };
        self.pending.lock().remove(&request_id);
        self.gateway.emit_remote_event(
            "cordis/inspect-query-resolved",
            json!({ "requestId": request_id }),
        );
        match resolution {
            CordisInspectQueryResolution::Ok { data, .. } => Ok(data),
            CordisInspectQueryResolution::Failed { message, .. } => Err(InspectError {
                code: "INSPECT_CLIENT_UNAVAILABLE",
                message,
            }),
        }
    }

    pub fn resolve_client_query(
        &self,
        agent_id: &str,
        request_id: &str,
        resolution: CordisInspectQueryResolution,
    ) -> CordisInspectResolveAck {
        let mut pending = self.pending.lock();
        let Some(query) = pending.get_mut(request_id) else {
            return CordisInspectResolveAck { accepted: false };
        };
        if query.request.agent_id != agent_id {
            return CordisInspectResolveAck { accepted: false };
        }
        match &resolution {
            CordisInspectQueryResolution::Failed {
                reason, message, ..
            } => {
                query
                    .failure
                    .get_or_insert_with(|| format!("{reason}: {message}"));
                return CordisInspectResolveAck { accepted: false };
            }
            CordisInspectQueryResolution::Ok { data, .. } => {
                if let Err(error) =
                    validate_output("Client", &query.request.provider, &query.method, data)
                {
                    query.failure.get_or_insert_with(|| error.message.clone());
                    return CordisInspectResolveAck { accepted: false };
                }
            }
        }
        let Some(query) = pending.remove(request_id) else {
            return CordisInspectResolveAck { accepted: false };
        };
        let _ = query.settle.send(resolution);
        CordisInspectResolveAck { accepted: true }
    }

    pub fn dispose(&self) {
        let pending = std::mem::take(&mut *self.pending.lock());
        for (_, query) in pending {
            let _ = query.settle.send(CordisInspectQueryResolution::Failed {
                ok: false,
                reason: "cancelled".into(),
                message: "Client inspect registry was disposed".into(),
            });
        }
    }
}

fn validate_manifest(
    mut manifest: CordisInspectProviderManifest,
) -> anyhow::Result<CordisInspectProviderManifest> {
    if manifest.id.trim().is_empty() {
        anyhow::bail!("Cordis inspect provider id must not be empty");
    }
    if manifest.description.trim().is_empty() {
        anyhow::bail!(
            "Cordis inspect provider \"{}\" needs a description",
            manifest.id
        );
    }
    let mut names = HashMap::new();
    for method in &mut manifest.methods {
        if method.name.trim().is_empty() {
            anyhow::bail!(
                "Cordis inspect provider \"{}\" has an empty method name",
                manifest.id
            );
        }
        if names.insert(method.name.clone(), ()).is_some() {
            anyhow::bail!(
                "Cordis inspect provider \"{}\" repeats method \"{}\"",
                manifest.id,
                method.name
            );
        }
        if method.description.trim().is_empty() {
            anyhow::bail!(
                "Cordis inspect method {}.{} needs a description",
                manifest.id,
                method.name
            );
        }
    }
    Ok(manifest)
}

fn find_method(
    manifest: &CordisInspectProviderManifest,
    name: &str,
) -> Result<CordisInspectMethodManifest, InspectError> {
    manifest
        .methods
        .iter()
        .find(|method| method.name == name)
        .cloned()
        .ok_or_else(|| InspectError {
            code: "INSPECT_METHOD_NOT_FOUND",
            message: format!(
                "Cordis inspect provider \"{}\" has no method \"{name}\"",
                manifest.id
            ),
        })
}

fn validate_input(
    platform: &str,
    provider: &str,
    method: &CordisInspectMethodManifest,
    input: Option<&Value>,
) -> Result<(), InspectError> {
    let empty = json!({});
    let value = input.unwrap_or(&empty);
    if let Some(violation) = validate_schema(&method.input_schema, value, "input") {
        return Err(InspectError {
            code: "INSPECT_INVALID_INPUT",
            message: format!(
                "{platform} Cordis inspect {provider}.{} rejected input: {violation}",
                method.name
            ),
        });
    }
    Ok(())
}

fn validate_output(
    platform: &str,
    provider: &str,
    method: &CordisInspectMethodManifest,
    data: &Value,
) -> Result<Value, InspectError> {
    if let Some(violation) = validate_schema(&method.output_schema, data, "output") {
        return Err(InspectError {
            code: "INSPECT_INVALID_OUTPUT",
            message: format!(
                "{platform} Cordis inspect {provider}.{} returned invalid output: {violation}",
                method.name
            ),
        });
    }
    Ok(data.clone())
}

fn validate_schema(schema: &Value, value: &Value, path: &str) -> Option<String> {
    let expected = schema.get("type").and_then(Value::as_str);
    let matches = match expected {
        Some("object") => value.is_object(),
        Some("array") => value.is_array(),
        Some("string") => value.is_string(),
        Some("number") => value.as_f64().is_some(),
        Some("integer") => value.as_i64().is_some() || value.as_u64().is_some(),
        Some("boolean") => value.is_boolean(),
        Some("null") => value.is_null(),
        _ => true,
    };
    if !matches {
        return Some(format!(
            "{path} must be {}",
            expected.unwrap_or("valid JSON")
        ));
    }
    if let Some(object) = value.as_object() {
        if let Some(required) = schema.get("required").and_then(Value::as_array) {
            for key in required.iter().filter_map(Value::as_str) {
                if !object.contains_key(key) {
                    return Some(format!("{path}.{key} is required"));
                }
            }
        }
        if let Some(properties) = schema.get("properties").and_then(Value::as_object) {
            for (key, child) in properties {
                if let Some(value) = object.get(key)
                    && let Some(violation) = validate_schema(child, value, &format!("{path}.{key}"))
                {
                    return Some(violation);
                }
            }
        }
        if schema.get("additionalProperties").and_then(Value::as_bool) == Some(false)
            && let Some(properties) = schema.get("properties").and_then(Value::as_object)
        {
            for key in object.keys() {
                if !properties.contains_key(key) {
                    return Some(format!("{path}.{key} is not allowed"));
                }
            }
        }
    }
    if let Some(values) = value.as_array()
        && let Some(items) = schema.get("items")
    {
        for (index, value) in values.iter().enumerate() {
            if let Some(violation) = validate_schema(items, value, &format!("{path}.{index}")) {
                return Some(violation);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_cordis::Plugin;
    use dsh_gateway::ApiGatewayPlugin;

    fn manifest(id: &str) -> CordisInspectProviderManifest {
        CordisInspectProviderManifest {
            id: id.into(),
            description: "fixture".into(),
            methods: vec![CordisInspectMethodManifest {
                name: "echo".into(),
                description: "echo input".into(),
                input_schema: json!({ "type": "object", "properties": { "value": { "type": "string" } }, "required": ["value"], "additionalProperties": false }),
                output_schema: json!({ "type": "object", "properties": { "value": { "type": "string" } }, "required": ["value"], "additionalProperties": false }),
            }],
        }
    }

    #[tokio::test]
    async fn host_provider_queries_validate_and_dispose() {
        let ctx = Context::root();
        ApiGatewayPlugin.apply(&ctx, Value::Null).await.unwrap();
        let gateway = ctx.get::<TypertGatewayService>().unwrap();
        let registry = CordisInspectRegistryService::new(gateway, 100);
        let disposer = registry
            .register(HostCordisInspectProviderRegistration {
                manifest: manifest("Fixture"),
                query: Arc::new(|_method, input, _agent| {
                    Box::pin(async move {
                        Ok(json!({ "value": input.unwrap_or(Value::Null)["value"].clone() }))
                    })
                }),
            })
            .unwrap();
        assert_eq!(registry.list()[0].manifest.id, "Fixture");
        let value = registry
            .query(
                CordisInspectPlatform::Host,
                "Fixture",
                "echo",
                Some(json!({ "value": "ok" })),
                "agent-1",
            )
            .await
            .unwrap();
        assert_eq!(value, json!({ "value": "ok" }));
        let error = registry
            .query(
                CordisInspectPlatform::Host,
                "Fixture",
                "echo",
                Some(json!({ "value": 1 })),
                "agent-1",
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, "INSPECT_INVALID_INPUT");
        disposer.dispose();
        assert!(registry.list().is_empty());
    }

    #[tokio::test]
    async fn client_manifest_rejects_duplicate_provider_ids() {
        let ctx = Context::root();
        ApiGatewayPlugin.apply(&ctx, Value::Null).await.unwrap();
        let gateway = ctx.get::<TypertGatewayService>().unwrap();
        let registry = CordisInspectRegistryService::new(gateway, 100);
        registry
            .sync_client_manifest(vec![manifest("Client")])
            .unwrap();
        let error = registry
            .sync_client_manifest(vec![manifest("Client"), manifest("Client")])
            .unwrap_err();
        assert!(error.to_string().contains("repeats provider"));
    }
}

/// Plugin publishing the inspect registry.
#[allow(clippy::items_after_test_module)]
pub struct CordisInspectPlugin;

impl Plugin for CordisInspectPlugin {
    fn name(&self) -> &'static str {
        "cordis-inspect"
    }
    fn inject(&self) -> &'static [&'static str] {
        &["typertGateway"]
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let gateway = ctx
                .get::<TypertGatewayService>()
                .ok_or_else(|| anyhow::anyhow!("typertGateway service not available"))?;
            let service = CordisInspectRegistryService::new(gateway, 10_000);
            let weak = Arc::downgrade(&service);
            ctx.provide_named("cordisInspect", service);
            ctx.effect(move || {
                if let Some(service) = weak.upgrade() {
                    service.dispose();
                }
            });
            Ok(())
        })
    }
}
