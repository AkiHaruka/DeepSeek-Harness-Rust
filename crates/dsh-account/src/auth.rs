//! Shared DeepSeek credential routing (`ctx.deepseekAuth`) aligned with `@deepseek-ai/dsh-deepseek-auth`.

use std::collections::HashMap;
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use dsh_credentials::CredentialsService;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::account::DeepSeekAccountService;

pub const DEEPSEEK_API_KEY_ENV: &str = "DEEPSEEK_API_KEY";
pub const DEEPSEEK_BASE_URL_ENV: &str = "DEEPSEEK_BASE_URL";
pub const OFFICIAL_BASE_URL: &str = "https://api.deepseek.com";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DeepSeekAuthKind {
    ApiKey,
    Account,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DeepSeekAuthBilling {
    #[default]
    Auto,
    ApiKey,
    Account,
}

#[derive(Debug, Error, Clone)]
#[error("{message}")]
pub struct DeepSeekAuthError {
    pub code: &'static str,
    pub message: String,
}

impl DeepSeekAuthError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct DeepSeekAuthConnection {
    pub base_url: String,
    pub reference: Option<String>,
    pub owner: Option<String>,
}

#[derive(Debug, Clone)]
pub enum AuthDestination {
    Url(String),
    Path(String),
}

#[derive(Debug, Clone)]
pub struct DeepSeekAuthRequest {
    pub consumer: String,
    pub route: Option<String>,
    pub accepts: Vec<DeepSeekAuthKind>,
    pub billing: DeepSeekAuthBilling,
    pub destination: AuthDestination,
    pub api_key_headers: Vec<String>,
    pub connections: HashMap<DeepSeekAuthKind, DeepSeekAuthConnection>,
}

#[derive(Clone)]
pub struct DeepSeekAuthorization {
    pub kind: DeepSeekAuthKind,
    pub endpoint: String,
    pub reference: Option<String>,
    pub headers: HashMap<String, String>,
    pub revoked: Option<CancellationToken>,
    pub reject: Option<Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>>,
}

type ConnectionFn = Arc<dyn Fn() -> DeepSeekAuthConnection + Send + Sync>;

struct ConnectedRoute {
    route: String,
    connection: ConnectionFn,
}

pub fn normalize_api_key(raw: &str) -> Result<String, &'static str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("empty");
    }
    if trimmed
        .bytes()
        .any(|b| !(0x21..=0x7e).contains(&b))
    {
        return Err("invalid characters");
    }
    Ok(trimmed.to_string())
}

/// DeepSeek authentication & billing router (`ctx.deepseekAuth`).
pub struct DeepSeekAuthService {
    ctx: Context,
    connections: RwLock<HashMap<DeepSeekAuthKind, ConnectedRoute>>,
}

impl DeepSeekAuthService {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let svc = Arc::new(Self {
            ctx: ctx.clone(),
            connections: RwLock::new(HashMap::new()),
        });
        ctx.provide_named("deepseekAuth", Arc::clone(&svc));
        svc
    }

    pub fn connect(
        &self,
        kind: DeepSeekAuthKind,
        route: impl Into<String>,
        connection: ConnectionFn,
    ) -> Result<Disposer, DeepSeekAuthError> {
        let mut map = self.connections.write();
        if map.contains_key(&kind) {
            return Err(DeepSeekAuthError::new(
                "DUPLICATE_CONNECTION",
                format!("deepseek-auth: {kind:?} deployment is already connected"),
            ));
        }
        map.insert(
            kind,
            ConnectedRoute {
                route: route.into(),
                connection,
            },
        );
        let ctx = self.ctx.clone();
        Ok(Disposer::new(move || {
            if let Some(auth) = ctx.get::<DeepSeekAuthService>() {
                auth.connections.write().remove(&kind);
            }
        }))
    }

    pub fn route_kind(&self, route: Option<&str>) -> Option<DeepSeekAuthKind> {
        let r = route?;
        self.connections
            .read()
            .iter()
            .find(|(_, conn)| conn.route == r)
            .map(|(k, _)| *k)
    }

    fn default_connection(&self, kind: DeepSeekAuthKind) -> DeepSeekAuthConnection {
        let base_url = if kind == DeepSeekAuthKind::Account {
            std::env::var(DEEPSEEK_BASE_URL_ENV)
                .ok()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| OFFICIAL_BASE_URL.to_string())
        } else {
            OFFICIAL_BASE_URL.to_string()
        };
        DeepSeekAuthConnection {
            base_url,
            reference: None,
            owner: None,
        }
    }

    fn order(&self, req: &DeepSeekAuthRequest) -> Vec<DeepSeekAuthKind> {
        match req.billing {
            DeepSeekAuthBilling::ApiKey => vec![DeepSeekAuthKind::ApiKey],
            DeepSeekAuthBilling::Account => vec![DeepSeekAuthKind::Account],
            DeepSeekAuthBilling::Auto => match self.route_kind(req.route.as_deref()) {
                Some(DeepSeekAuthKind::Account) => {
                    vec![DeepSeekAuthKind::Account, DeepSeekAuthKind::ApiKey]
                }
                Some(DeepSeekAuthKind::ApiKey) => vec![DeepSeekAuthKind::ApiKey],
                None => vec![DeepSeekAuthKind::ApiKey, DeepSeekAuthKind::Account],
            },
        }
    }

    fn resolve_endpoint(
        connection: &DeepSeekAuthConnection,
        dest: &AuthDestination,
    ) -> Result<Option<String>, DeepSeekAuthError> {
        let deployment = Url::parse(&connection.base_url).map_err(|e| {
            DeepSeekAuthError::new("UNRESOLVED_CONNECTION", format!("invalid baseURL: {e}"))
        })?;
        match dest {
            AuthDestination::Path(p) => {
                let mut u = deployment.clone();
                u.set_path(p);
                u.set_query(None);
                u.set_fragment(None);
                Ok(Some(u.to_string()))
            }
            AuthDestination::Url(raw_url) => {
                let target = Url::parse(raw_url).map_err(|e| {
                    DeepSeekAuthError::new("UNRESOLVED_CONNECTION", format!("invalid url: {e}"))
                })?;
                if target.origin() != deployment.origin()
                    || !target.username().is_empty()
                    || target.password().is_some()
                {
                    return Ok(None);
                }
                Ok(Some(raw_url.clone()))
            }
        }
    }

    fn resolve_raw_ref(&self, reference: &str) -> Option<String> {
        if let Some(creds) = self.ctx.get::<CredentialsService>()
            && let Some(r) = creds.resolve(reference)
        {
            return Some(r.value);
        }
        std::env::var(reference).ok()
    }

    pub async fn authorize(
        &self,
        req: &DeepSeekAuthRequest,
    ) -> Result<Option<DeepSeekAuthorization>, DeepSeekAuthError> {
        for kind in self.order(req) {
            if !req.accepts.contains(&kind) {
                continue;
            }
            let conn = req
                .connections
                .get(&kind)
                .cloned()
                .or_else(|| self.connections.read().get(&kind).map(|c| (c.connection)()))
                .unwrap_or_else(|| self.default_connection(kind));

            let Some(endpoint) = Self::resolve_endpoint(&conn, &req.destination)? else {
                continue;
            };

            match kind {
                DeepSeekAuthKind::ApiKey => {
                    let ref_name = conn
                        .reference
                        .clone()
                        .unwrap_or_else(|| DEEPSEEK_API_KEY_ENV.to_string());
                    let Some(raw) = self.resolve_raw_ref(&ref_name) else {
                        continue;
                    };
                    let val = normalize_api_key(&raw).map_err(|reason| {
                        let owner = conn.owner.as_deref().unwrap_or(&req.consumer);
                        DeepSeekAuthError::new(
                            "INVALID_CREDENTIAL",
                            format!("{owner}: credential {ref_name:?} is unusable ({reason})"),
                        )
                    })?;
                    let mut headers = HashMap::new();
                    let target_headers = if req.api_key_headers.is_empty() {
                        vec!["authorization".to_string()]
                    } else {
                        req.api_key_headers.clone()
                    };
                    for h in target_headers {
                        let hv = if h.eq_ignore_ascii_case("authorization") {
                            format!("Bearer {val}")
                        } else {
                            val.clone()
                        };
                        headers.insert(h, hv);
                    }
                    return Ok(Some(DeepSeekAuthorization {
                        kind,
                        endpoint,
                        reference: Some(ref_name),
                        headers,
                        revoked: None,
                        reject: None,
                    }));
                }
                DeepSeekAuthKind::Account => {
                    let Some(acct) = self.ctx.get::<DeepSeekAccountService>() else {
                        continue;
                    };
                    if let Some(cred) = acct.resolve_request_credential(&endpoint) {
                        return Ok(Some(DeepSeekAuthorization {
                            kind,
                            endpoint,
                            reference: None,
                            headers: cred.headers,
                            revoked: Some(cred.revoked),
                            reject: Some(cred.reject),
                        }));
                    }
                }
            }
        }
        Ok(None)
    }
}

pub struct DeepSeekAuthPlugin;

impl Plugin for DeepSeekAuthPlugin {
    fn name(&self) -> &'static str {
        "deepseek-auth"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            DeepSeekAuthService::new(ctx);
            Ok(())
        })
    }
}
