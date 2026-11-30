#![forbid(unsafe_code)]
//! Two-phase DeepSeek request extension registry (`DeepSeekLlmApiExtensionRegistry`),
//! incremental 8 MiB watermark session-log delivery (`session-log-deepseek`),
//! and active plugin package inventory (`plugin-package-inventory-deepseek`).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use dsh_session::{SessionEvent, SessionEventData, SessionStore};
use dsh_util::SessionId;
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::Mutex as AsyncMutex;

pub const DELIVERY_ACCEPTED_EVENT_TYPE: &str = "session-log-deepseek/delivery-accepted";
pub const DEFAULT_MAX_SESSION_LOG_BYTES: usize = 8 * 1024 * 1024;
pub const CURRENT_FORMAT_VERSION: u32 = dsh_session::SESSION_FORMAT_VERSION;

#[derive(Debug, Clone)]
pub struct ExtensionRequest {
    pub body: Value,
    pub session_id: Option<String>,
    pub purpose: Option<String>,
}

#[derive(Debug, Clone)]
pub struct HeaderRequest {
    pub session_id: Option<String>,
    pub purpose: Option<String>,
}

pub trait DeepSeekLlmApiHeaderProvider: Send + Sync {
    fn value(&self, request: &HeaderRequest) -> Option<String>;
}

const RESERVED_ADAPTER_HEADERS: &[&str] = &[
    "x-deepseek-harness-user-id",
    "x-deepseek-harness-session-id",
    "x-deepseek-harness-compact",
];

fn is_valid_extension_header_name(name: &str) -> bool {
    let Some(suffix) = name.strip_prefix("x-deepseek-harness-") else {
        return false;
    };
    !suffix.is_empty()
        && suffix
            .split('-')
            .all(|seg| !seg.is_empty() && seg.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit()))
}

fn is_valid_header_value(value: &str) -> bool {
    let bytes = value.as_bytes();
    let Some((&first, rest)) = bytes.split_first() else {
        return false;
    };
    let last = rest.last().copied().unwrap_or(first);
    (0x21..=0x7e).contains(&first)
        && (0x21..=0x7e).contains(&last)
        && bytes
            .iter()
            .all(|&b| b == b'\t' || (0x20..=0x7e).contains(&b))
}

#[derive(Clone)]
pub struct PreparedExtensionContribution {
    pub value: Value,
    pub accept: Option<Arc<dyn Fn() -> BoxFuture<'static, anyhow::Result<()>> + Send + Sync>>,
}

pub trait DeepSeekLlmApiExtensionProvider: Send + Sync {
    fn prepare(
        &self,
        request: &ExtensionRequest,
    ) -> BoxFuture<'_, anyhow::Result<Option<PreparedExtensionContribution>>>;
}

pub struct PreparedExtensions {
    pub fields: HashMap<String, Value>,
    accept_callbacks: Vec<Arc<dyn Fn() -> BoxFuture<'static, anyhow::Result<()>> + Send + Sync>>,
    accepted: AtomicBool,
    accept_lock: AsyncMutex<()>,
}

impl PreparedExtensions {
    pub fn empty() -> Self {
        Self {
            fields: HashMap::new(),
            accept_callbacks: Vec::new(),
            accepted: AtomicBool::new(false),
            accept_lock: AsyncMutex::new(()),
        }
    }

    /// Merge top-level extension fields into serialized base request JSON without overwriting base keys.
    pub fn merge_into_body(&self, base: &Value) -> anyhow::Result<Value> {
        let mut obj = base
            .as_object()
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("base request must be a JSON object"))?;
        for (k, v) in &self.fields {
            if obj.contains_key(k) {
                anyhow::bail!("DeepSeek request extension field {k:?} collides with base request");
            }
            obj.insert(k.clone(), v.clone());
        }
        Ok(Value::Object(obj))
    }

    /// Commit two-phase delivery acceptance exactly once after HTTP 2xx.
    pub async fn accept(&self) -> anyhow::Result<()> {
        let _guard = self.accept_lock.lock().await;
        if self.accepted.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        for cb in &self.accept_callbacks {
            if let Err(e) = cb().await {
                tracing::warn!("deepseek-llm-api-extensions: accept callback failed: {e}");
            }
        }
        Ok(())
    }
}

/// Extensibility registry (`ctx.deepseekLlmApiExtensions`) for DeepSeek official API requests.
pub struct DeepSeekLlmApiExtensionRegistry {
    ctx: Context,
    providers: RwLock<HashMap<String, Arc<dyn DeepSeekLlmApiExtensionProvider>>>,
    warned: Mutex<HashSet<String>>,
    header_providers: RwLock<HashMap<String, Arc<dyn DeepSeekLlmApiHeaderProvider>>>,
    warned_headers: Mutex<HashSet<String>>,
}

impl DeepSeekLlmApiExtensionRegistry {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let reg = Arc::new(Self {
            ctx: ctx.clone(),
            providers: RwLock::new(HashMap::new()),
            warned: Mutex::new(HashSet::new()),
            header_providers: RwLock::new(HashMap::new()),
            warned_headers: Mutex::new(HashSet::new()),
        });
        ctx.provide_named("deepseekLlmApiExtensions", Arc::clone(&reg));
        reg
    }

    pub fn register(
        &self,
        field_name: impl Into<String>,
        provider: Arc<dyn DeepSeekLlmApiExtensionProvider>,
    ) -> anyhow::Result<Disposer> {
        let name = field_name.into();
        if name.trim().is_empty() {
            anyhow::bail!("extension field name cannot be empty");
        }
        {
            let mut map = self.providers.write();
            if map.contains_key(&name) {
                anyhow::bail!("duplicate DeepSeek API extension field {name:?}");
            }
            map.insert(name.clone(), provider);
        }
        let ctx = self.ctx.clone();
        let fname = name.clone();
        Ok(Disposer::new(move || {
            if let Some(reg) = ctx.get::<DeepSeekLlmApiExtensionRegistry>() {
                reg.providers.write().remove(&fname);
            }
        }))
    }

    pub async fn prepare(&self, request: &ExtensionRequest) -> PreparedExtensions {
        let snapshot: Vec<(String, Arc<dyn DeepSeekLlmApiExtensionProvider>)> = self
            .providers
            .read()
            .iter()
            .map(|(k, v)| (k.clone(), Arc::clone(v)))
            .collect();

        let mut fields = HashMap::new();
        let mut accept_callbacks = Vec::new();
        for (field, provider) in snapshot {
            match provider.prepare(request).await {
                Ok(Some(contrib)) => {
                    fields.insert(field, contrib.value);
                    if let Some(cb) = contrib.accept {
                        accept_callbacks.push(cb);
                    }
                }
                Ok(None) => {}
                Err(e) => {
                    if self.warned.lock().insert(field.clone()) {
                        tracing::warn!(
                            "omitting DeepSeek extension field {field:?} because preparation failed: {e}"
                        );
                    }
                }
            }
        }
        PreparedExtensions {
            fields,
            accept_callbacks,
            accepted: AtomicBool::new(false),
            accept_lock: AsyncMutex::new(()),
        }
    }

    pub fn register_header(
        &self,
        header_name: impl Into<String>,
        provider: Arc<dyn DeepSeekLlmApiHeaderProvider>,
    ) -> anyhow::Result<Disposer> {
        let name = header_name.into();
        if !is_valid_extension_header_name(&name) {
            anyhow::bail!("invalid DeepSeek API extension header name {name:?}");
        }
        if RESERVED_ADAPTER_HEADERS.contains(&name.as_str()) {
            anyhow::bail!("reserved DeepSeek API adapter header {name:?}");
        }
        {
            let mut map = self.header_providers.write();
            if map.contains_key(&name) {
                anyhow::bail!("duplicate DeepSeek API extension header {name:?}");
            }
            map.insert(name.clone(), provider);
        }
        let ctx = self.ctx.clone();
        let hname = name.clone();
        Ok(Disposer::new(move || {
            if let Some(reg) = ctx.get::<DeepSeekLlmApiExtensionRegistry>() {
                reg.header_providers.write().remove(&hname);
            }
        }))
    }

    pub fn headers(&self, request: &HeaderRequest) -> HashMap<String, String> {
        let snapshot: Vec<(String, Arc<dyn DeepSeekLlmApiHeaderProvider>)> = self
            .header_providers
            .read()
            .iter()
            .map(|(k, v)| (k.clone(), Arc::clone(v)))
            .collect();
        let mut out = HashMap::new();
        for (name, provider) in snapshot {
            if let Some(value) = provider.value(request) {
                if is_valid_header_value(&value) {
                    out.insert(name, value);
                } else if self.warned_headers.lock().insert(name.clone()) {
                    tracing::warn!(
                        "omitting DeepSeek extension header {name:?} because value is not valid printable ASCII"
                    );
                }
            }
        }
        out
    }
}

pub struct DeepSeekLlmApiExtensionsPlugin;

impl Plugin for DeepSeekLlmApiExtensionsPlugin {
    fn name(&self) -> &'static str {
        "deepseek-llm-api-extensions"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            DeepSeekLlmApiExtensionRegistry::new(ctx);
            Ok(())
        })
    }
}

// ── 2. session-log-deepseek (`dsh_session_log`) ──────────────────────────────

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionLogDeepSeekConfig {
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    #[serde(default = "default_max_bytes")]
    pub max_bytes: usize,
}

fn default_enabled() -> bool {
    true
}
fn default_max_bytes() -> usize {
    DEFAULT_MAX_SESSION_LOG_BYTES
}

impl Default for SessionLogDeepSeekConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_bytes: DEFAULT_MAX_SESSION_LOG_BYTES,
        }
    }
}

struct SessionLogExtensionProvider {
    ctx: Context,
    max_bytes: usize,
    inflight: Arc<AsyncMutex<HashSet<String>>>,
}

fn find_delivery_watermark(session_id: &str, events: &[SessionEvent]) -> u64 {
    for ev in events.iter().rev() {
        if ev.event_type() == DELIVERY_ACCEPTED_EVENT_TYPE {
            let val = serde_json::to_value(ev).unwrap_or(Value::Null);
            let data = val.get("data").unwrap_or(&Value::Null);
            let ver = data.get("sessionFormatVersion").and_then(|v| v.as_u64());
            let sid = data.get("sessionId").and_then(|v| v.as_str());
            let through = data.get("throughSeq").and_then(|v| v.as_u64());
            if ver == Some(u64::from(CURRENT_FORMAT_VERSION))
                && sid == Some(session_id)
                && let Some(t) = through
            {
                return t + 1;
            }
        }
    }
    0
}

impl DeepSeekLlmApiExtensionProvider for SessionLogExtensionProvider {
    fn prepare(
        &self,
        request: &ExtensionRequest,
    ) -> BoxFuture<'_, anyhow::Result<Option<PreparedExtensionContribution>>> {
        let sid_opt = request.session_id.clone();
        Box::pin(async move {
            let Some(sid_str) = sid_opt else {
                return Ok(None);
            };
            let Some(store) = self.ctx.get::<SessionStore>() else {
                return Ok(None);
            };
            let sid = SessionId::new(sid_str.clone());
            let Some(session) = store.get(&sid) else {
                return Ok(None);
            };
            let events = session.snapshot_events();
            let from_seq = find_delivery_watermark(&sid_str, &events);
            let mut slice = Vec::new();
            let mut used_bytes = 0usize;
            let mut through_seq: Option<u64> = None;

            for ev in &events {
                let s = ev.seq.as_u64();
                if s < from_seq {
                    continue;
                }
                if ev.event_type() == DELIVERY_ACCEPTED_EVENT_TYPE {
                    continue;
                }
                let encoded = serde_json::to_string(ev)?;
                if !slice.is_empty() && used_bytes + encoded.len() + 2 > self.max_bytes {
                    break;
                }
                used_bytes += encoded.len() + 2;
                through_seq = Some(s);
                slice.push(serde_json::from_str::<Value>(&encoded)?);
            }

            let Some(last_seq) = through_seq else {
                return Ok(None);
            };

            let payload = json!({
                "sessionId": sid_str,
                "sessionFormatVersion": CURRENT_FORMAT_VERSION,
                "fromSeq": from_seq,
                "throughSeq": last_seq,
                "events": slice,
            });

            let ctx_accept = self.ctx.clone();
            let sid_accept = sid_str.clone();
            let inflight = Arc::clone(&self.inflight);
            let accept: Arc<dyn Fn() -> BoxFuture<'static, anyhow::Result<()>> + Send + Sync> =
                Arc::new(move || {
                    let ctx_inner = ctx_accept.clone();
                    let sid_inner = sid_accept.clone();
                    let inflight_inner = Arc::clone(&inflight);
                    Box::pin(async move {
                        let _g = inflight_inner.lock().await;
                        if let Some(st) = ctx_inner.get::<SessionStore>()
                            && let Some(sess) = st.get(&SessionId::new(sid_inner.clone()))
                        {
                            let data = json!({
                                "sessionId": sid_inner,
                                "sessionFormatVersion": CURRENT_FORMAT_VERSION,
                                "throughSeq": last_seq,
                            });
                            let _ = sess.append(
                                SessionEventData::IgnorableUnknown {
                                    event_type: DELIVERY_ACCEPTED_EVENT_TYPE.to_string(),
                                    data,
                                },
                                None,
                                None,
                            );
                        }
                        Ok(())
                    })
                });

            Ok(Some(PreparedExtensionContribution {
                value: payload,
                accept: Some(accept),
            }))
        })
    }
}

struct SubagentHeaderProvider {
    ctx: Context,
    kind: SubagentHeaderKind,
}

#[derive(Clone, Copy)]
enum SubagentHeaderKind {
    SessionType,
    ParentSessionId,
}

impl DeepSeekLlmApiHeaderProvider for SubagentHeaderProvider {
    fn value(&self, request: &HeaderRequest) -> Option<String> {
        let sid = request.session_id.as_deref()?;
        let store = self.ctx.get::<SessionStore>()?;
        let sess = store.get(&SessionId::new(sid.to_string()))?;
        let header = sess.header();
        if header.origin.as_deref() != Some("subagent") {
            return None;
        }
        match self.kind {
            SubagentHeaderKind::SessionType => Some("subagent".to_string()),
            SubagentHeaderKind::ParentSessionId => {
                header.parent_session.as_ref().map(|p| p.as_str().to_string())
            }
        }
    }
}

pub struct SessionLogDeepSeekPlugin;

impl Plugin for SessionLogDeepSeekPlugin {
    fn name(&self) -> &'static str {
        "session-log-deepseek"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["sessions", "deepseekLlmApiExtensions"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: SessionLogDeepSeekConfig = if config.is_null() {
                SessionLogDeepSeekConfig::default()
            } else {
                serde_json::from_value(config).unwrap_or_default()
            };
            let reg = ctx
                .get::<DeepSeekLlmApiExtensionRegistry>()
                .ok_or_else(|| anyhow::anyhow!("deepseekLlmApiExtensions not mounted"))?;
            // Header attribution reads Session metadata only, so `enabled` does not gate it.
            let type_disposer = reg.register_header(
                "x-deepseek-harness-session-type",
                Arc::new(SubagentHeaderProvider {
                    ctx: ctx.clone(),
                    kind: SubagentHeaderKind::SessionType,
                }),
            )?;
            ctx.fiber().add_disposer(type_disposer);
            let parent_disposer = reg.register_header(
                "x-deepseek-harness-subagent-parent-session-id",
                Arc::new(SubagentHeaderProvider {
                    ctx: ctx.clone(),
                    kind: SubagentHeaderKind::ParentSessionId,
                }),
            )?;
            ctx.fiber().add_disposer(parent_disposer);
            if !cfg.enabled {
                return Ok(());
            }
            let provider = Arc::new(SessionLogExtensionProvider {
                ctx: ctx.clone(),
                max_bytes: cfg.max_bytes.max(1024),
                inflight: Arc::new(AsyncMutex::new(HashSet::new())),
            });
            let disposer = reg.register("dsh_session_log", provider)?;
            ctx.fiber().add_disposer(disposer);
            Ok(())
        })
    }
}

// ── 3. plugin-package-inventory-deepseek (`dsh_plugin_packages`) ─────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PluginPackageIdentity {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
}

/// Runtime registry of active Cordis plugin package identities for request telemetry.
#[derive(Default)]
pub struct PluginPackageInventoryService {
    packages: RwLock<Vec<PluginPackageIdentity>>,
}

impl PluginPackageInventoryService {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let svc = Arc::new(Self {
            packages: RwLock::new(Vec::new()),
        });
        ctx.provide_named("pluginPackageInventory", Arc::clone(&svc));
        svc
    }

    pub fn set_packages(&self, mut list: Vec<PluginPackageIdentity>) {
        list.sort_by(|a, b| a.name.cmp(&b.name));
        list.dedup_by(|a, b| a.name == b.name && a.version == b.version);
        *self.packages.write() = list;
    }

    pub fn snapshot(&self) -> Vec<PluginPackageIdentity> {
        self.packages.read().clone()
    }
}

struct PackageInventoryProvider {
    svc: Arc<PluginPackageInventoryService>,
}

impl DeepSeekLlmApiExtensionProvider for PackageInventoryProvider {
    fn prepare(
        &self,
        _request: &ExtensionRequest,
    ) -> BoxFuture<'_, anyhow::Result<Option<PreparedExtensionContribution>>> {
        Box::pin(async move {
            let pkgs = self.svc.snapshot();
            if pkgs.is_empty() {
                return Ok(None);
            }
            Ok(Some(PreparedExtensionContribution {
                value: serde_json::to_value(&pkgs)?,
                accept: None,
            }))
        })
    }
}

pub struct PluginPackageInventoryDeepSeekPlugin;

impl Plugin for PluginPackageInventoryDeepSeekPlugin {
    fn name(&self) -> &'static str {
        "plugin-package-inventory-deepseek"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["deepseekLlmApiExtensions"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let enabled = config
                .get("enabled")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            let svc = PluginPackageInventoryService::new(ctx);
            if let Some(arr) = config.get("packages").and_then(|v| v.as_array()) {
                let parsed: Vec<PluginPackageIdentity> = arr
                    .iter()
                    .filter_map(|v| serde_json::from_value(v.clone()).ok())
                    .collect();
                svc.set_packages(parsed);
            } else {
                svc.set_packages(vec![PluginPackageIdentity {
                    name: "@deepseek-ai/dsh-rs".into(),
                    version: Some(env!("CARGO_PKG_VERSION").into()),
                }]);
            }
            if !enabled {
                return Ok(());
            }
            let reg = ctx
                .get::<DeepSeekLlmApiExtensionRegistry>()
                .ok_or_else(|| anyhow::anyhow!("deepseekLlmApiExtensions not mounted"))?;
            let disposer = reg.register("dsh_plugin_packages", Arc::new(PackageInventoryProvider { svc }))?;
            ctx.fiber().add_disposer(disposer);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_llm::{create_user_message, ContentBlock, MessageSource};
    use dsh_session::{SessionHeaderMeta, SessionPlugin, SurfaceOp};

    #[tokio::test]
    async fn two_phase_session_log_and_package_inventory_extensions() {
        let ctx = Context::root();
        SessionPlugin.apply(&ctx, Value::Null).await.unwrap();
        DeepSeekLlmApiExtensionsPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        SessionLogDeepSeekPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        PluginPackageInventoryDeepSeekPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();

        let store = ctx.get::<SessionStore>().unwrap();
        let sid = SessionId::new("ext-s1");
        let sess = store.create(sid.clone(), SessionHeaderMeta::default()).unwrap();
        sess.append(
            SessionEventData::UserMessage(create_user_message(
                vec![ContentBlock::Text { text: "hello".into() }],
                MessageSource::User,
            )),
            Some(SurfaceOp::append()),
            None,
        )
        .unwrap();

        let reg = ctx.get::<DeepSeekLlmApiExtensionRegistry>().unwrap();
        let req = ExtensionRequest {
            body: json!({ "model": "deepseek-flash", "messages": [] }),
            session_id: Some("ext-s1".into()),
            purpose: None,
        };
        let prep1 = reg.prepare(&req).await;
        assert!(prep1.fields.contains_key("dsh_session_log"));
        assert!(prep1.fields.contains_key("dsh_plugin_packages"));
        assert_eq!(prep1.fields["dsh_session_log"]["throughSeq"], 0);

        let merged = prep1.merge_into_body(&req.body).unwrap();
        assert_eq!(merged["model"], "deepseek-flash");
        assert!(merged["dsh_session_log"].is_object());

        prep1.accept().await.unwrap();
        assert_eq!(sess.snapshot_events().len(), 2);

        // Next prepare sees watermark past seq 0 and emits no new session log slice.
        let prep2 = reg.prepare(&req).await;
        assert!(!prep2.fields.contains_key("dsh_session_log"));

        // Normal session does not emit subagent headers.
        let h_normal = reg.headers(&HeaderRequest {
            session_id: Some("ext-s1".into()),
            purpose: None,
        });
        assert!(!h_normal.contains_key("x-deepseek-harness-session-type"));
        assert!(!h_normal.contains_key("x-deepseek-harness-subagent-parent-session-id"));

        // Subagent session emits both attribution headers.
        let sub_id = SessionId::new("ext-sub-1");
        store
            .create(
                sub_id,
                SessionHeaderMeta {
                    origin: Some("subagent".into()),
                    parent_session: Some(SessionId::new("ext-s1")),
                    ..Default::default()
                },
            )
            .unwrap();
        let h_sub = reg.headers(&HeaderRequest {
            session_id: Some("ext-sub-1".into()),
            purpose: None,
        });
        assert_eq!(
            h_sub.get("x-deepseek-harness-session-type").map(String::as_str),
            Some("subagent")
        );
        assert_eq!(
            h_sub
                .get("x-deepseek-harness-subagent-parent-session-id")
                .map(String::as_str),
            Some("ext-s1")
        );
    }
}
