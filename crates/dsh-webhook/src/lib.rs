#![forbid(unsafe_code)]
//! Inbound HTTP webhook runtime (`WebhookPlugin`, `WebhookGithubPlugin`) with constant-time
//! GitHub `X-Hub-Signature-256` HMAC-SHA256 verification, frozen delivery snapshots,
//! rule dispatch into Workspace-backed Sessions, and graceful shutdown drain.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use dsh_agent::AgentRegistry;
use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use dsh_credentials::CredentialsService;
use dsh_gateway::TypertGatewayService;
use dsh_llm::{ContentBlock, MessageSource, create_user_message};
use dsh_session::{SessionEventData, SessionHeaderMeta, SessionStore};
use dsh_storage::WorkspaceRegistryService;
use dsh_util::SessionId;
use hmac::{Hmac, Mac};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::Sha256;
use subtle::ConstantTimeEq;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VerifiedWebhookDelivery {
    pub source: String,
    pub delivery_id: String,
    pub event_name: String,
    pub payload: Value,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WebhookSessionRequest {
    pub workspace_path: String,
    pub title: String,
    pub prompt: String,
    #[serde(default = "default_preset")]
    pub agent_preset: String,
    #[serde(default = "default_perm")]
    pub permission_preset: String,
}

fn default_preset() -> String {
    "standard".to_string()
}
fn default_perm() -> String {
    "default".to_string()
}

pub type WebhookRuleFn = Arc<
    dyn Fn(VerifiedWebhookDelivery) -> BoxFuture<'static, anyhow::Result<Option<WebhookSessionRequest>>>
        + Send
        + Sync,
>;

/// Constant-time GitHub `sha256=<hex>` signature verification using HMAC-SHA256.
pub fn verify_github_signature_256(secret: &str, body: &[u8], header_value: &str) -> bool {
    let Some(sig_hex) = header_value.trim().strip_prefix("sha256=") else {
        return false;
    };
    let sig_norm = sig_hex.to_ascii_lowercase();
    let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(secret.as_bytes()) else {
        return false;
    };
    mac.update(body);
    let digest = mac.finalize().into_bytes();
    let mut expected_hex = String::with_capacity(digest.len() * 2);
    for b in digest {
        expected_hex.push_str(&format!("{b:02x}"));
    }
    if sig_norm.len() != expected_hex.len() {
        return false;
    }
    bool::from(sig_norm.as_bytes().ct_eq(expected_hex.as_bytes()))
}

struct RegisteredRule {
    id: String,
    handler: WebhookRuleFn,
}

pub struct WebhookRuntimeService {
    ctx: Context,
    rules: RwLock<HashMap<String, RegisteredRule>>,
    in_flight: Mutex<Vec<JoinHandle<()>>>,
    draining: AtomicBool,
    cancel: CancellationToken,
}

impl WebhookRuntimeService {
    pub fn new(ctx: Context) -> Arc<Self> {
        Arc::new(Self {
            ctx,
            rules: RwLock::new(HashMap::new()),
            in_flight: Mutex::new(Vec::new()),
            draining: AtomicBool::new(false),
            cancel: CancellationToken::new(),
        })
    }

    pub fn register_rule(&self, id: impl Into<String>, handler: WebhookRuleFn) -> Disposer {
        let id = id.into();
        self.rules.write().insert(
            id.clone(),
            RegisteredRule {
                id: id.clone(),
                handler,
            },
        );
        let ctx_c = self.ctx.clone();
        Disposer::new(move || {
            if let Some(svc) = ctx_c.get::<WebhookRuntimeService>() {
                svc.rules.write().remove(&id);
            }
        })
    }

    /// Deep-clone & freeze the verified delivery snapshot and dispatch to all matching rules.
    pub fn dispatch_verified(self: &Arc<Self>, delivery: VerifiedWebhookDelivery) -> usize {
        if self.draining.load(Ordering::Acquire) {
            return 0;
        }
        let frozen_json_bytes = serde_json::to_vec(&delivery.payload).unwrap_or_default();
        let frozen_payload: Value =
            serde_json::from_slice(&frozen_json_bytes).unwrap_or(Value::Null);

        let rules: Vec<(String, WebhookRuleFn)> = self
            .rules
            .read()
            .values()
            .map(|r| (r.id.clone(), Arc::clone(&r.handler)))
            .collect();
        let dispatched = rules.len();
        if dispatched == 0 {
            return 0;
        }

        for (rule_id, handler) in rules {
            let deliv = VerifiedWebhookDelivery {
                source: delivery.source.clone(),
                delivery_id: delivery.delivery_id.clone(),
                event_name: delivery.event_name.clone(),
                payload: frozen_payload.clone(),
            };
            let svc = Arc::clone(self);
            let cancel = self.cancel.child_token();
            let handle = tokio::spawn(async move {
                tokio::select! {
                    _ = cancel.cancelled() => {}
                    res = handler(deliv.clone()) => {
                        if let Ok(Some(req)) = res
                            && let Err(err) = svc.spawn_session(&rule_id, &deliv, req).await
                        {
                            tracing::warn!(rule = %rule_id, "webhook session launch failed: {err}");
                        }
                    }
                }
            });
            let mut pool = self.in_flight.lock();
            pool.retain(|h| !h.is_finished());
            pool.push(handle);
        }
        dispatched
    }

    async fn spawn_session(
        &self,
        rule_id: &str,
        delivery: &VerifiedWebhookDelivery,
        req: WebhookSessionRequest,
    ) -> anyhow::Result<SessionId> {
        let ws_path = Path::new(&req.workspace_path);
        if !ws_path.is_absolute() {
            anyhow::bail!("webhook workspacePath must be absolute: {:?}", req.workspace_path);
        }
        if let Some(ws_reg) = self.ctx.get::<WorkspaceRegistryService>() {
            let _ = ws_reg.create(&req.workspace_path, Some(&req.title))?;
        }
        let store = self
            .ctx
            .get::<SessionStore>()
            .ok_or_else(|| anyhow::anyhow!("SessionStore unavailable"))?;
        let sid = SessionId::new(format!("wh-{}", dsh_util::random_uuid()));
        let sess = store.create(
            sid.clone(),
            SessionHeaderMeta {
                agent_preset: Some(req.agent_preset.clone()),
                ..Default::default()
            },
        )?;
        let _ = sess.append(
            SessionEventData::KnownOpaque {
                event_type: "session/title".to_string(),
                data: json!({ "title": req.title }),
            },
            None,
            None,
        );
        let msg = create_user_message(
            vec![ContentBlock::Text { text: req.prompt }],
            MessageSource::Other(json!({
                "kind": "webhook",
                "ruleId": rule_id,
                "source": delivery.source,
                "deliveryId": delivery.delivery_id,
                "eventName": delivery.event_name,
            })),
        );
        let _ = sess.append(SessionEventData::UserMessage(msg), None, None);

        if let Some(agents) = self.ctx.get::<AgentRegistry>() {
            let _ = agents.get(&sid);
        }
        Ok(sid)
    }

    /// Prevent new deliveries and wait for all active webhook tasks to settle.
    pub async fn shutdown(&self) {
        self.draining.store(true, Ordering::Release);
        let handles = {
            let mut guard = self.in_flight.lock();
            std::mem::take(&mut *guard)
        };
        for h in handles {
            let _ = h.await;
        }
        self.cancel.cancel();
    }
}

pub struct WebhookPlugin;
impl Plugin for WebhookPlugin {
    fn name(&self) -> &'static str {
        "webhook"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let svc = WebhookRuntimeService::new(ctx.clone());
            ctx.provide_named("webhookRuntime", Arc::clone(&svc));
            ctx.effect(move || {
                svc.draining.store(true, Ordering::Release);
                svc.cancel.cancel();
            });
            Ok(())
        })
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WebhookGithubConfig {
    pub source: Option<String>,
    pub path: Option<String>,
    pub secret_env: Option<String>,
    #[serde(default = "default_max_body")]
    pub max_body_bytes: usize,
}

fn default_max_body() -> usize {
    1_048_576
}

fn text_response(status: StatusCode, body: &str) -> Response {
    (status, body.to_string()).into_response()
}

pub async fn handle_github_webhook_request(
    ctx: &Context,
    source: &str,
    secret_env: &str,
    max_body_bytes: usize,
    headers: &HeaderMap,
    body: &[u8],
) -> Response {
    if body.len() > max_body_bytes {
        return text_response(StatusCode::PAYLOAD_TOO_LARGE, "payload exceeds maxBodyBytes");
    }
    let Some(sig) = headers
        .get("x-hub-signature-256")
        .and_then(|v| v.to_str().ok())
    else {
        return text_response(StatusCode::BAD_REQUEST, "missing x-hub-signature-256 header");
    };
    let Some(delivery_id) = headers
        .get("x-github-delivery")
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.trim().is_empty())
    else {
        return text_response(StatusCode::BAD_REQUEST, "missing x-github-delivery header");
    };
    let Some(event_name) = headers
        .get("x-github-event")
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.trim().is_empty())
    else {
        return text_response(StatusCode::BAD_REQUEST, "missing x-github-event header");
    };

    let secret = ctx
        .get::<CredentialsService>()
        .and_then(|c| c.resolve(secret_env))
        .map(|r| r.value)
        .unwrap_or_default();
    if secret.is_empty() {
        return text_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "GitHub webhook secret unavailable",
        );
    }

    if !verify_github_signature_256(&secret, body, sig) {
        return text_response(StatusCode::UNAUTHORIZED, "invalid webhook signature");
    }

    let Ok(payload) = serde_json::from_slice::<Value>(body) else {
        return text_response(StatusCode::BAD_REQUEST, "request body is not valid JSON");
    };
    if !payload.is_object() {
        return text_response(
            StatusCode::BAD_REQUEST,
            "GitHub webhook payload must be a JSON object",
        );
    }

    let Some(rt) = ctx.get::<WebhookRuntimeService>() else {
        return text_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "WebhookRuntimeService unavailable",
        );
    };

    rt.dispatch_verified(VerifiedWebhookDelivery {
        source: source.to_string(),
        delivery_id: delivery_id.to_string(),
        event_name: event_name.to_string(),
        payload,
    });

    (StatusCode::ACCEPTED, "accepted").into_response()
}

pub struct WebhookGithubPlugin;
impl Plugin for WebhookGithubPlugin {
    fn name(&self) -> &'static str {
        "webhook-github"
    }
    fn inject(&self) -> &'static [&'static str] {
        &["webhookRuntime", "credentials"]
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: WebhookGithubConfig = if config.is_null() {
                WebhookGithubConfig {
                    source: None,
                    path: None,
                    secret_env: None,
                    max_body_bytes: default_max_body(),
                }
            } else {
                serde_json::from_value(config).unwrap_or(WebhookGithubConfig {
                    source: None,
                    path: None,
                    secret_env: None,
                    max_body_bytes: default_max_body(),
                })
            };
            let Some(path) = cfg.path.filter(|p| p.starts_with('/') && p.len() > 1) else {
                return Ok(());
            };
            let source = cfg.source.unwrap_or_else(|| "github".to_string());
            let secret_env = cfg
                .secret_env
                .unwrap_or_else(|| "GITHUB_WEBHOOK_SECRET".to_string());
            let max_bytes = cfg.max_body_bytes.max(1);
            if let Some(gw) = ctx.get::<TypertGatewayService>() {
                let ctx_c = ctx.clone();
                gw.register_http_route(path, move |headers, bytes| {
                    let c = ctx_c.clone();
                    let src = source.clone();
                    let senv = secret_env.clone();
                    Box::pin(async move {
                        handle_github_webhook_request(&c, &src, &senv, max_bytes, &headers, &bytes)
                            .await
                    })
                });
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_credentials::CredentialsLocalPlugin;
    use dsh_session::SessionPlugin;
    use dsh_storage::{StorageJsonPlugin, StoragePlugin, WorkspacePlugin};
    use std::sync::atomic::{AtomicUsize, Ordering as AOrd};

    fn sign_sha256(secret: &str, body: &[u8]) -> String {
        let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).unwrap();
        mac.update(body);
        let digest = mac.finalize().into_bytes();
        let mut hex = String::from("sha256=");
        for b in digest {
            hex.push_str(&format!("{b:02x}"));
        }
        hex
    }

    #[tokio::test]
    async fn github_webhook_hmac_verification_session_spawn_and_drain() {
        let tmp = tempfile::tempdir().unwrap();
        let creds_file = tmp.path().join(".credentials.yaml");
        std::fs::write(&creds_file, "refs:\n  WH_SECRET: \"topsecret123\"\n").unwrap();

        let ws_dir = tmp.path().join("repo");
        std::fs::create_dir_all(&ws_dir).unwrap();

        let ctx = Context::root();
        CredentialsLocalPlugin
            .apply(&ctx, json!({ "path": creds_file }))
            .await
            .unwrap();
        StoragePlugin
            .apply(&ctx, json!({ "root": tmp.path().join("store") }))
            .await
            .unwrap();
        StorageJsonPlugin
            .apply(&ctx, json!({ "root": tmp.path().join("store") }))
            .await
            .unwrap();
        WorkspacePlugin.apply(&ctx, Value::Null).await.unwrap();
        SessionPlugin.apply(&ctx, Value::Null).await.unwrap();
        WebhookPlugin.apply(&ctx, Value::Null).await.unwrap();

        let rt = ctx.get::<WebhookRuntimeService>().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_c = Arc::clone(&hits);
        let ws_str = ws_dir.to_string_lossy().into_owned();
        rt.register_rule(
            "pr-review",
            Arc::new(move |deliv| {
                let h = Arc::clone(&hits_c);
                let ws = ws_str.clone();
                Box::pin(async move {
                    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                    h.fetch_add(1, AOrd::SeqCst);
                    Ok(Some(WebhookSessionRequest {
                        workspace_path: ws,
                        title: format!("Review {}", deliv.delivery_id),
                        prompt: "Please inspect webhook event".into(),
                        agent_preset: "standard".into(),
                        permission_preset: "default".into(),
                    }))
                })
            }),
        );

        let body = br#"{"action":"opened","number":7}"#;
        let mut bad_hdrs = HeaderMap::new();
        bad_hdrs.insert("x-hub-signature-256", "sha256=deadbeef".parse().unwrap());
        bad_hdrs.insert("x-github-delivery", "deliv-1".parse().unwrap());
        bad_hdrs.insert("x-github-event", "pull_request".parse().unwrap());

        let resp_bad =
            handle_github_webhook_request(&ctx, "gh", "WH_SECRET", 65536, &bad_hdrs, body).await;
        assert_eq!(resp_bad.status(), StatusCode::UNAUTHORIZED);

        let mut ok_hdrs = HeaderMap::new();
        ok_hdrs.insert(
            "x-hub-signature-256",
            sign_sha256("topsecret123", body).parse().unwrap(),
        );
        ok_hdrs.insert("x-github-delivery", "deliv-2".parse().unwrap());
        ok_hdrs.insert("x-github-event", "pull_request".parse().unwrap());

        let resp_ok =
            handle_github_webhook_request(&ctx, "gh", "WH_SECRET", 65536, &ok_hdrs, body).await;
        assert_eq!(resp_ok.status(), StatusCode::ACCEPTED);

        rt.shutdown().await;
        assert_eq!(hits.load(AOrd::SeqCst), 1);
        let store = ctx.get::<SessionStore>().unwrap();
        assert_eq!(store.list().len(), 1);
    }
}
