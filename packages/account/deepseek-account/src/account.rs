//! DeepSeek platform account login, stored grant management, and credential revocation
//! (`ctx.deepseekAccount`) aligned with `@deepseek-ai/dsh-account`.

use std::collections::HashMap;
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_credentials::CredentialsService;
use dsh_gateway::{RpcFailure, TypertGatewayService};
use dsh_util::now_millis;
use parking_lot::RwLock;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;
use url::Url;

pub const ACCOUNT_TOKEN_HEADER: &str = "x-dsh-auth-token";
// Record keys use the harness' `<scope>/<id>` grammar
// (`@deepseek-ai/dsh-credentials-local` rejects a key without the slash as a
// malformed credential key at boot), so the separator is a slash, not a colon.
const GRANT_RECORD_KEY: &str = "deepseek-account-platform/default";
const DEVICE_RECORD_KEY: &str = "deepseek-account-platform/device";

/// A credential record is a tagged mapping — `{ kind: grant, payload: {...} }` —
/// and the harness rejects anything else at boot. Records written by older
/// builds carried the payload bare, so reads accept both shapes while every
/// write emits the tagged one.
fn record_payload(value: &Value) -> &Value {
    value.get("payload").unwrap_or(value)
}

fn tagged_grant(payload: Value) -> Value {
    json!({ "kind": "grant", "payload": payload })
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeepSeekAccountConfig {
    #[serde(default = "default_platform_origin")]
    pub platform_origin: String,
    #[serde(default = "default_harness_origin")]
    pub harness_origin: String,
    #[serde(default = "default_inference_origin")]
    pub inference_origin: String,
    #[serde(default)]
    pub allow_loopback_http: bool,
    #[serde(default)]
    pub request_timeout_ms: Option<u64>,
}

fn default_platform_origin() -> String {
    "https://platform.deepseek.com".into()
}
fn default_harness_origin() -> String {
    "https://harness.deepseek.com".into()
}
fn default_inference_origin() -> String {
    "https://api.deepseek.com".into()
}

impl Default for DeepSeekAccountConfig {
    fn default() -> Self {
        Self {
            platform_origin: default_platform_origin(),
            harness_origin: default_harness_origin(),
            inference_origin: default_inference_origin(),
            allow_loopback_http: false,
            request_timeout_ms: Some(30_000),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredAccountGrant {
    pub version: u32,
    pub token: String,
    pub issuer: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AccountStatus {
    SignedOut,
    CredentialStored,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SignInPhase {
    Initializing,
    WaitingBrowser,
    Exchanging,
    Committing,
    Succeeded,
    Cancelled,
    Expired,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SignInAttemptView {
    pub id: String,
    pub phase: SignInPhase,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub authorize_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountLinks {
    pub usage_url: String,
    pub top_up_url: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountView {
    pub status: AccountStatus,
    pub links: AccountLinks,
    pub attempt: Option<SignInAttemptView>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountProfile {
    pub id: Option<String>,
    pub name: Option<String>,
    pub contact: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avatar_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountWallet {
    pub currency: String,
    pub balance: String,
}

#[derive(Clone)]
pub struct AccountRequestCredential {
    pub headers: HashMap<String, String>,
    pub revoked: CancellationToken,
    pub reject: Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>,
}

pub fn validate_origin(raw: &str, allow_loopback_http: bool, field: &str) -> anyhow::Result<String> {
    let url = Url::parse(raw)?;
    let host = url.host_str().unwrap_or("");
    let is_loopback = matches!(host, "localhost" | "127.0.0.1" | "::1" | "[::1]");
    let ok_scheme = url.scheme() == "https"
        || (allow_loopback_http && is_loopback && url.scheme() == "http");
    if !url.username().is_empty()
        || url.password().is_some()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
        || !ok_scheme
    {
        anyhow::bail!(
            "account: {field} must be an HTTPS origin or explicitly enabled loopback HTTP origin"
        );
    }
    Ok(url.origin().ascii_serialization())
}

struct AccountInner {
    grant: Option<StoredAccountGrant>,
    attempt: Option<SignInAttemptView>,
    active_revocations: Vec<CancellationToken>,
}

/// DeepSeek account authentication service (`ctx.deepseekAccount`).
pub struct DeepSeekAccountService {
    ctx: Context,
    platform_origin: String,
    harness_origin: String,
    inference_origin: String,
    request_timeout_ms: u64,
    #[allow(dead_code)]
    device_id: String,
    client: Client,
    state: RwLock<AccountInner>,
}

impl DeepSeekAccountService {
    pub fn new(ctx: &Context, cfg: DeepSeekAccountConfig) -> anyhow::Result<Arc<Self>> {
        let platform_origin = validate_origin(
            &cfg.platform_origin,
            cfg.allow_loopback_http,
            "platformOrigin",
        )?;
        let harness_origin = validate_origin(
            &cfg.harness_origin,
            cfg.allow_loopback_http,
            "harnessOrigin",
        )?;
        let inference_origin = validate_origin(
            &cfg.inference_origin,
            cfg.allow_loopback_http,
            "inferenceOrigin",
        )?;

        let creds = ctx.get::<CredentialsService>();
        let loaded_grant = creds
            .as_ref()
            .and_then(|c| c.read_record(GRANT_RECORD_KEY))
            .and_then(|v| serde_json::from_value::<StoredAccountGrant>(record_payload(&v).clone()).ok())
            .filter(|g| g.version == 1 && !g.token.trim().is_empty());

        let device_id = creds
            .as_ref()
            .and_then(|c| c.read_record(DEVICE_RECORD_KEY))
            .and_then(|v| {
                record_payload(&v)
                    .get("id")
                    .and_then(|s| s.as_str())
                    .map(ToString::to_string)
            })
            .unwrap_or_else(|| {
                let id = uuid::Uuid::new_v4().to_string();
                if let Some(ref c) = creds {
                    let _ = c.write_record(DEVICE_RECORD_KEY, tagged_grant(json!({ "id": id })));
                }
                id
            });

        let svc = Arc::new(Self {
            ctx: ctx.clone(),
            platform_origin,
            harness_origin,
            inference_origin,
            request_timeout_ms: cfg.request_timeout_ms.unwrap_or(30_000),
            device_id,
            client: Client::new(),
            state: RwLock::new(AccountInner {
                grant: loaded_grant,
                attempt: None,
                active_revocations: Vec::new(),
            }),
        });
        ctx.provide_named("deepseekAccount", Arc::clone(&svc));
        Ok(svc)
    }

    pub fn view(&self) -> AccountView {
        let st = self.state.read();
        AccountView {
            status: if st.grant.is_some() {
                AccountStatus::CredentialStored
            } else {
                AccountStatus::SignedOut
            },
            links: AccountLinks {
                usage_url: format!("{}/usage", self.platform_origin),
                top_up_url: format!("{}/top_up", self.platform_origin),
            },
            attempt: st.attempt.clone(),
        }
    }

    /// Store a validated platform account token locally (persisted in `CredentialsService` if mounted).
    pub fn store_grant(&self, token: String, issuer: Option<String>) -> anyhow::Result<()> {
        if token.trim().is_empty() {
            anyhow::bail!("account token must not be empty");
        }
        let grant = StoredAccountGrant {
            version: 1,
            token,
            issuer: issuer.unwrap_or_else(|| self.platform_origin.clone()),
        };
        if let Some(creds) = self.ctx.get::<CredentialsService>() {
            creds.write_record(GRANT_RECORD_KEY, tagged_grant(serde_json::to_value(&grant)?))?;
        }
        {
            let mut st = self.state.write();
            st.grant = Some(grant);
            st.attempt = None;
        }
        self.ctx.emit("deepseek-account/updated", &self.view());
        Ok(())
    }

    /// Begin a platform authorization session against `<platformOrigin>/auth-api/v0/dsh/init`.
    pub async fn start_sign_in(&self, locale: Option<&str>) -> anyhow::Result<SignInAttemptView> {
        let attempt_id = uuid::Uuid::new_v4().to_string();
        let initial = SignInAttemptView {
            id: attempt_id.clone(),
            phase: SignInPhase::Initializing,
            authorize_url: None,
            expires_at: None,
            error_code: None,
        };
        self.state.write().attempt = Some(initial.clone());

        let init_url = format!("{}/auth-api/v0/dsh/init", self.platform_origin);
        let resp = self
            .client
            .post(&init_url)
            .timeout(std::time::Duration::from_millis(self.request_timeout_ms))
            .json(&json!({ "locale": locale.unwrap_or("en_US"), "deviceId": self.device_id }))
            .send()
            .await;

        match resp {
            Ok(r) if r.status().is_success() => {
                let raw: Value = r.json().await.unwrap_or(Value::Null);
                let biz = raw.get("data").and_then(|d| d.get("biz_data")).unwrap_or(&raw);
                let auth_url = biz
                    .get("authorize_url")
                    .and_then(|v| v.as_str())
                    .map(ToString::to_string);
                let ttl_ms = biz
                    .get("expires_in")
                    .and_then(|v| v.as_u64())
                    .map(|s| now_millis() + s * 1000);
                let waiting = SignInAttemptView {
                    id: attempt_id,
                    phase: SignInPhase::WaitingBrowser,
                    authorize_url: auth_url,
                    expires_at: ttl_ms,
                    error_code: None,
                };
                self.state.write().attempt = Some(waiting.clone());
                self.ctx.emit("deepseek-account/updated", &self.view());
                Ok(waiting)
            }
            _ => {
                let failed = SignInAttemptView {
                    id: attempt_id,
                    phase: SignInPhase::Failed,
                    authorize_url: None,
                    expires_at: None,
                    error_code: Some("network".into()),
                };
                self.state.write().attempt = Some(failed.clone());
                self.ctx.emit("deepseek-account/updated", &self.view());
                anyhow::bail!("platform sign-in initialization failed");
            }
        }
    }

    pub fn sign_out(&self) -> anyhow::Result<()> {
        let revocations = {
            let mut st = self.state.write();
            st.grant = None;
            st.attempt = None;
            std::mem::take(&mut st.active_revocations)
        };
        if let Some(creds) = self.ctx.get::<CredentialsService>() {
            let _ = creds.remove_record(GRANT_RECORD_KEY);
        }
        for tok in revocations {
            tok.cancel();
        }
        self.ctx.emit("deepseek-account/signed-out", &());
        self.ctx.emit("deepseek-account/updated", &self.view());
        Ok(())
    }

    pub fn cancel_sign_in(&self) -> AccountView {
        let mut changed = false;
        {
            let mut st = self.state.write();
            if let Some(ref mut att) = st.attempt {
                att.phase = SignInPhase::Cancelled;
                st.attempt = None;
                changed = true;
            }
        }
        let view = self.view();
        if changed {
            self.ctx.emit("deepseek-account/updated", &view);
        }
        view
    }

    pub fn has_running_tasks(&self) -> bool {
        self.state.read().attempt.is_some()
    }

    pub fn is_signed_in(&self) -> bool {
        self.state.read().grant.is_some()
    }

    /// Issue an endpoint-scoped credential (`x-dsh-auth-token`) when the destination origin is trusted.
    pub fn resolve_request_credential(&self, endpoint: &str) -> Option<AccountRequestCredential> {
        let url = Url::parse(endpoint).ok()?;
        let origin = url.origin().ascii_serialization();
        if origin != self.inference_origin
            && origin != self.harness_origin
            && origin != self.platform_origin
        {
            return None;
        }
        if !url.username().is_empty() || url.password().is_some() {
            return None;
        }

        let token = {
            let st = self.state.read();
            st.grant.as_ref()?.token.clone()
        };

        let cancel = CancellationToken::new();
        self.state.write().active_revocations.push(cancel.clone());

        let mut headers = HashMap::new();
        headers.insert(ACCOUNT_TOKEN_HEADER.to_string(), token);

        let ctx_c = self.ctx.clone();
        let reject: Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync> = Arc::new(move || {
            let ctx_inner = ctx_c.clone();
            Box::pin(async move {
                if let Some(svc) = ctx_inner.get::<DeepSeekAccountService>() {
                    let _ = svc.sign_out();
                }
            })
        });

        Some(AccountRequestCredential {
            headers,
            revoked: cancel,
            reject,
        })
    }

    pub async fn fetch_profile(&self) -> anyhow::Result<AccountProfile> {
        let cred = self
            .resolve_request_credential(&format!("{}/api/v0/users/current", self.platform_origin))
            .ok_or_else(|| anyhow::anyhow!("not signed in"))?;
        let url = format!("{}/api/v0/users/current", self.platform_origin);
        let mut req = self
            .client
            .get(&url)
            .timeout(std::time::Duration::from_millis(self.request_timeout_ms));
        for (k, v) in cred.headers {
            req = req.header(k, v);
        }
        let resp = req.send().await?;
        if resp.status().as_u16() == 401 {
            (cred.reject)().await;
            anyhow::bail!("account credential rejected (401)");
        }
        let raw: Value = resp.json().await?;
        let biz = raw.get("data").and_then(|d| d.get("biz_data")).unwrap_or(&raw);
        Ok(AccountProfile {
            id: biz.get("id").and_then(|v| v.as_str()).map(ToString::to_string),
            name: biz.get("name").and_then(|v| v.as_str()).map(ToString::to_string),
            contact: biz.get("email").or_else(|| biz.get("mobile")).and_then(|v| v.as_str()).map(ToString::to_string),
            avatar_url: biz.get("avatar_url").and_then(|v| v.as_str()).map(ToString::to_string),
        })
    }

    pub async fn fetch_balance(&self) -> anyhow::Result<Vec<AccountWallet>> {
        let cred = self
            .resolve_request_credential(&format!("{}/api/v0/users/balance", self.platform_origin))
            .ok_or_else(|| anyhow::anyhow!("not signed in"))?;
        let url = format!("{}/api/v0/users/balance", self.platform_origin);
        let mut req = self
            .client
            .get(&url)
            .timeout(std::time::Duration::from_millis(self.request_timeout_ms));
        for (k, v) in cred.headers {
            req = req.header(k, v);
        }
        let resp = req.send().await?;
        if resp.status().as_u16() == 401 {
            (cred.reject)().await;
            anyhow::bail!("account credential rejected (401)");
        }
        let raw: Value = resp.json().await?;
        let mut wallets = Vec::new();
        if let Some(arr) = raw
            .get("data")
            .and_then(|d| d.get("biz_data"))
            .and_then(|b| b.get("balance_infos"))
            .and_then(|v| v.as_array())
        {
            for item in arr {
                let currency = item
                    .get("currency")
                    .and_then(|v| v.as_str())
                    .unwrap_or("USD")
                    .to_string();
                let balance = item
                    .get("total_balance")
                    .and_then(|v| v.as_str())
                    .unwrap_or("0")
                    .to_string();
                wallets.push(AccountWallet { currency, balance });
            }
        }
        Ok(wallets)
    }
}

pub struct DeepSeekAccountPlugin;

impl Plugin for DeepSeekAccountPlugin {
    fn name(&self) -> &'static str {
        "deepseek-account"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: DeepSeekAccountConfig = if config.is_null() {
                DeepSeekAccountConfig::default()
            } else {
                serde_json::from_value(config).unwrap_or_default()
            };
            let svc = DeepSeekAccountService::new(ctx, cfg)?;
            if let Some(gw) = ctx.get::<TypertGatewayService>() {
                for endpoint in ["account/view", "account/getState"] {
                    let s1 = Arc::clone(&svc);
                    gw.register_rpc(endpoint, move |_| {
                        let s1 = Arc::clone(&s1);
                        Box::pin(async move { Ok(serde_json::to_value(s1.view()).unwrap_or(Value::Null)) })
                    });
                }
                let s2 = Arc::clone(&svc);
                gw.register_rpc("account/signOut", move |_| {
                    let s2 = Arc::clone(&s2);
                    Box::pin(async move {
                        s2.sign_out()
                            .map_err(|e| RpcFailure::new("account/sign-out-failed", e.to_string()))?;
                        Ok(serde_json::to_value(s2.view()).unwrap_or_else(|_| json!({ "ok": true })))
                    })
                });
                let s3 = Arc::clone(&svc);
                gw.register_rpc("account/profile", move |_| {
                    let s3 = Arc::clone(&s3);
                    Box::pin(async move {
                        let p = s3
                            .fetch_profile()
                            .await
                            .map_err(|e| RpcFailure::new("account/profile-failed", e.to_string()))?;
                        Ok(serde_json::to_value(p).unwrap_or(Value::Null))
                    })
                });
                let s3b = Arc::clone(&svc);
                gw.register_rpc("account/getProfile", move |_| {
                    let s3b = Arc::clone(&s3b);
                    Box::pin(async move {
                        if !s3b.is_signed_in() {
                            return Ok(Value::Null);
                        }
                        let p = s3b
                            .fetch_profile()
                            .await
                            .map_err(|e| RpcFailure::new("account/profile-failed", e.to_string()))?;
                        Ok(serde_json::to_value(p).unwrap_or(Value::Null))
                    })
                });
                let s4 = Arc::clone(&svc);
                gw.register_rpc("account/balance", move |_| {
                    let s4 = Arc::clone(&s4);
                    Box::pin(async move {
                        let b = s4
                            .fetch_balance()
                            .await
                            .map_err(|e| RpcFailure::new("account/balance-failed", e.to_string()))?;
                        Ok(serde_json::to_value(b).unwrap_or(Value::Null))
                    })
                });
                let s4b = Arc::clone(&svc);
                gw.register_rpc("account/getBalance", move |_| {
                    let s4b = Arc::clone(&s4b);
                    Box::pin(async move {
                        if !s4b.is_signed_in() {
                            return Ok(Value::Null);
                        }
                        let b = s4b
                            .fetch_balance()
                            .await
                            .map_err(|e| RpcFailure::new("account/balance-failed", e.to_string()))?;
                        Ok(serde_json::to_value(b).unwrap_or(Value::Null))
                    })
                });
                gw.register_rpc("account/getNotifications", move |_| {
                    Box::pin(async move { Ok(Value::Null) })
                });
                gw.register_rpc("account/getNotificationContent", move |_| {
                    Box::pin(async move { Ok(Value::Null) })
                });
                gw.register_rpc("account/reportNotificationEvent", move |_| {
                    Box::pin(async move { Ok(json!(true)) })
                });
                let s5 = Arc::clone(&svc);
                gw.register_rpc("account/startSignIn", move |params| {
                    let s5 = Arc::clone(&s5);
                    Box::pin(async move {
                        let locale = params
                            .get("locale")
                            .or_else(|| {
                                params
                                    .get("args")
                                    .and_then(|a| a.get(0))
                                    .and_then(|c| c.get("locale"))
                            })
                            .and_then(|v| v.as_str())
                            .map(ToString::to_string);
                        let attempt = s5
                            .start_sign_in(locale.as_deref())
                            .await
                            .map_err(|e| RpcFailure::new("account/sign-in-failed", e.to_string()))?;
                        Ok(serde_json::to_value(attempt).unwrap_or(Value::Null))
                    })
                });
                let s6 = Arc::clone(&svc);
                gw.register_rpc("account/cancelSignIn", move |_| {
                    let s6 = Arc::clone(&s6);
                    Box::pin(async move {
                        Ok(serde_json::to_value(s6.cancel_sign_in()).unwrap_or(Value::Null))
                    })
                });
                let s7 = Arc::clone(&svc);
                gw.register_rpc("account/hasRunningAccountTasks", move |_| {
                    let s7 = Arc::clone(&s7);
                    Box::pin(async move { Ok(json!(s7.has_running_tasks())) })
                });

                let ctx_w = ctx.clone();
                let s_w = Arc::clone(&svc);
                gw.register_stream("account/watch", move |_params, out_tx, cancel| {
                    let ctx_w = ctx_w.clone();
                    let s_w = Arc::clone(&s_w);
                    Box::pin(async move {
                        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<AccountView>();
                        let disposer = ctx_w.on_emit("deepseek-account/updated", move |view: &AccountView| {
                            let _ = tx.send(view.clone());
                        });
                        let _ = out_tx.send(json!({
                            "type": "snapshot",
                            "state": s_w.view(),
                        }));
                        loop {
                            tokio::select! {
                                _ = cancel.cancelled() => break,
                                msg = rx.recv() => {
                                    match msg {
                                        Some(view) => {
                                            if out_tx.send(json!({
                                                "type": "snapshot",
                                                "state": view,
                                            })).is_err() {
                                                break;
                                            }
                                        }
                                        None => break,
                                    }
                                }
                            }
                        }
                        disposer.dispose();
                        Ok(())
                    })
                });

                let ctx_e = ctx.clone();
                gw.register_stream("account/watchExpiry", move |_params, out_tx, cancel| {
                    let ctx_e = ctx_e.clone();
                    Box::pin(async move {
                        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<()>();
                        let disposer = ctx_e.on_emit("deepseek-account/signed-out", move |_: &()| {
                            let _ = tx.send(());
                        });
                        loop {
                            tokio::select! {
                                _ = cancel.cancelled() => break,
                                msg = rx.recv() => {
                                    match msg {
                                        Some(()) => {
                                            if out_tx.send(json!("session-expired")).is_err() {
                                                break;
                                            }
                                        }
                                        None => break,
                                    }
                                }
                            }
                        }
                        disposer.dispose();
                        Ok(())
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

    /// The harness reads `records` strictly: each entry must be a tagged
    /// mapping with a `kind`, so a bare payload (what older builds wrote)
    /// would fail boot. Writes must emit the tagged shape while reads keep
    /// tolerating the legacy one.
    #[test]
    fn records_use_the_harness_tagged_shape() {
        let payload = json!({ "version": 1, "token": "tok", "issuer": "https://example.test" });
        let record = tagged_grant(payload.clone());
        assert_eq!(record["kind"], json!("grant"));
        assert_eq!(record["payload"], payload);
        assert_eq!(record_payload(&record), &payload);
        assert_eq!(record_payload(&payload), &payload, "legacy bare payload must still read");
    }

    #[test]
    fn record_keys_use_the_scope_slash_id_grammar() {
        for key in [GRANT_RECORD_KEY, DEVICE_RECORD_KEY] {
            assert!(
                key.split('/').count() == 2 && !key.contains(':'),
                "{key} must be `<scope>/<id>`"
            );
        }
    }
}
