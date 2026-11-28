//! Principal-scoped remote access policy engine (`@deepseek-ai/dsh-api-remote-access`).

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::Arc;

use axum::http::HeaderMap;
use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::{RpcFailure, TypertGatewayService};

pub const FOLLOW_ACTION: &str = "remoteAccess/follow";
pub const SNAPSHOT_ACTION: &str = "remoteAccess/snapshot";
pub const EVENTS_STREAM_ACTION: &str = "$events";
pub const EVENTS_RESULT_ACTION: &str = "$events/result";
pub const REMOTE_ACCESS_SNAPSHOT_KEY: &str = "__DSH_REMOTE_ACCESS__";

tokio::task_local! {
    static INVOCATION_SCOPE: (PeerPrincipal, String);
}

/// Execute `fut` with the calling principal and RPC/stream action bound in task-local storage
/// so handlers can call [`RemoteAccessService::allows`].
pub async fn with_invocation<F, T>(principal: PeerPrincipal, action: String, fut: F) -> T
where
    F: Future<Output = T>,
{
    INVOCATION_SCOPE.scope((principal, action), fut).await
}

/// Current task-local invocation `(principal, action)`, if running inside a Gateway call or stream.
pub fn current_invocation() -> Option<(PeerPrincipal, String)> {
    INVOCATION_SCOPE.try_with(Clone::clone).ok()
}

/// Caller identity resolved by the Gateway on HTTP/WebSocket requests.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum PeerPrincipal {
    Owner,
    Peer {
        #[serde(rename = "peerKind")]
        peer_kind: String,
        id: String,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        meta: BTreeMap<String, String>,
    },
}

impl PeerPrincipal {
    pub fn peer(peer_kind: impl Into<String>, id: impl Into<String>) -> Self {
        Self::Peer {
            peer_kind: peer_kind.into(),
            id: id.into(),
            meta: BTreeMap::new(),
        }
    }

    pub fn is_owner(&self) -> bool {
        matches!(self, Self::Owner)
    }

    pub fn kind_name(&self) -> &str {
        match self {
            Self::Owner => "owner",
            Self::Peer { peer_kind, .. } => peer_kind.as_str(),
        }
    }

    pub fn canonical_key(&self) -> String {
        match self {
            Self::Owner => "owner".to_string(),
            Self::Peer {
                peer_kind,
                id,
                meta,
            } => {
                let mut out = format!("{peer_kind}:{id}");
                for (k, v) in meta {
                    out.push('|');
                    out.push_str(k);
                    out.push('=');
                    out.push_str(v);
                }
                out
            }
        }
    }
}

/// Protected resource targeted by an RPC, HTTP route, or `$events` notification.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum RemoteAccessResource {
    Global,
    Workspace { id: String },
    Session { id: String },
    Custom {
        #[serde(rename = "resourceKind")]
        kind: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteAccessRole {
    pub actions: Vec<String>,
}

impl RemoteAccessRole {
    pub fn new(actions: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            actions: actions.into_iter().map(Into::into).collect(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct RemoteAccessConditionInput<'a> {
    pub action: &'a str,
    pub resource: &'a RemoteAccessResource,
    pub args: Option<&'a Value>,
}

pub type RemoteAccessConditionFn =
    Arc<dyn Fn(&RemoteAccessConditionInput<'_>) -> RemoteAccessDecision + Send + Sync>;

#[derive(Clone)]
pub struct RemoteAccessBinding {
    pub resource: RemoteAccessResource,
    pub role: RemoteAccessRole,
    pub condition: Option<RemoteAccessConditionFn>,
}

impl RemoteAccessBinding {
    pub fn new(resource: RemoteAccessResource, role: RemoteAccessRole) -> Self {
        Self {
            resource,
            role,
            condition: None,
        }
    }

    pub fn with_condition<F>(mut self, f: F) -> Self
    where
        F: Fn(&RemoteAccessConditionInput<'_>) -> RemoteAccessDecision + Send + Sync + 'static,
    {
        self.condition = Some(Arc::new(f));
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum RemoteAccessDecision {
    Allow,
    Deny { reason: String },
}

impl RemoteAccessDecision {
    pub fn allow() -> Self {
        Self::Allow
    }

    pub fn deny(reason: impl Into<String>) -> Self {
        Self::Deny {
            reason: reason.into(),
        }
    }

    pub fn is_allowed(&self) -> bool {
        matches!(self, Self::Allow)
    }
}

#[derive(Debug, Clone)]
pub struct RemoteAccessRequest<'a> {
    pub principal: &'a PeerPrincipal,
    pub action: &'a str,
    pub resources: &'a [RemoteAccessResource],
    pub args: Option<&'a Value>,
}

pub trait RemoteAccessPolicy: Send + Sync {
    fn bindings(&self, principal: &PeerPrincipal) -> anyhow::Result<Vec<RemoteAccessBinding>>;
    fn explain(&self, _request: &RemoteAccessRequest<'_>) -> Option<String> {
        None
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteAccessGrant {
    pub resource: RemoteAccessResource,
    pub actions: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum RemoteAccessFrame {
    Baseline {
        owner: bool,
        grants: Vec<RemoteAccessGrant>,
    },
    Upsert {
        grant: RemoteAccessGrant,
    },
    Remove {
        resource: RemoteAccessResource,
    },
}

pub type ResourceExtractorFn =
    Arc<dyn Fn(&str, &Value) -> Vec<RemoteAccessResource> + Send + Sync>;

struct IssuedPeerToken {
    sha256: [u8; 32],
    principal: PeerPrincipal,
}

/// Centralized authorization & per-Peer snapshot service (`ctx.remoteAccess`).
pub struct RemoteAccessService {
    policies: Arc<RwLock<HashMap<String, Arc<dyn RemoteAccessPolicy>>>>,
    extractors: RwLock<HashMap<String, ResourceExtractorFn>>,
    peer_tokens: RwLock<Vec<IssuedPeerToken>>,
    reported_failures: Arc<RwLock<std::collections::HashSet<String>>>,
    invalidate_notify: Arc<Notify>,
    lifetime: CancellationToken,
}

impl RemoteAccessService {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let svc = Arc::new(Self {
            policies: Arc::new(RwLock::new(HashMap::new())),
            extractors: RwLock::new(HashMap::new()),
            peer_tokens: RwLock::new(Vec::new()),
            reported_failures: Arc::new(RwLock::new(std::collections::HashSet::new())),
            invalidate_notify: Arc::new(Notify::new()),
            lifetime: CancellationToken::new(),
        });
        ctx.provide_named("remoteAccess", Arc::clone(&svc));
        if let Some(gw) = ctx
            .get_named("typertGateway")
            .and_then(|v| v.downcast::<TypertGatewayService>().ok())
        {
            svc.bind_gateway(&gw);
        }
        let lifetime = svc.lifetime.clone();
        ctx.effect(move || lifetime.cancel());
        svc
    }

    pub fn bind_gateway(self: &Arc<Self>, gateway: &Arc<TypertGatewayService>) {
        gateway.set_remote_access(Some(Arc::clone(self)));

        let this = Arc::clone(self);
        gateway.register_rpc(SNAPSHOT_ACTION, move |_params| {
            let this = Arc::clone(&this);
            Box::pin(async move {
                let principal = current_invocation()
                    .map(|(p, _)| p)
                    .unwrap_or(PeerPrincipal::Owner);
                serde_json::to_value(this.snapshot_for(&principal))
                    .map_err(|e| RpcFailure::new("internal", e.to_string()))
            })
        });

        let this = Arc::clone(self);
        gateway.register_stream(FOLLOW_ACTION, move |_payload, out, cancel| {
            let this = Arc::clone(&this);
            Box::pin(async move {
                let principal = current_invocation()
                    .map(|(p, _)| p)
                    .unwrap_or(PeerPrincipal::Owner);
                if principal.is_owner() {
                    let frame = this.snapshot_for(&PeerPrincipal::Owner);
                    if let Ok(v) = serde_json::to_value(&frame) {
                        let _ = out.send(v);
                    }
                    tokio::select! {
                        _ = cancel.cancelled() => {}
                        _ = this.lifetime.cancelled() => {}
                    }
                    return Ok(());
                }

                let mut sent = this.grants_for(&principal);
                let baseline = RemoteAccessFrame::Baseline {
                    owner: false,
                    grants: sent.clone(),
                };
                if let Ok(v) = serde_json::to_value(&baseline)
                    && out.send(v).is_err()
                {
                    return Ok(());
                }

                loop {
                    tokio::select! {
                        _ = cancel.cancelled() => break,
                        _ = this.lifetime.cancelled() => break,
                        _ = this.invalidate_notify.notified() => {
                            let next = this.grants_for(&principal);
                            for grant in &next {
                                let prev = sent.iter().find(|o| o.resource == grant.resource);
                                if prev.is_none_or(|o| o.actions != grant.actions)
                                    && let Ok(v) = serde_json::to_value(RemoteAccessFrame::Upsert {
                                        grant: grant.clone(),
                                    })
                                    && out.send(v).is_err()
                                {
                                    return Ok(());
                                }
                            }
                            for old in &sent {
                                if !next.iter().any(|n| n.resource == old.resource)
                                    && let Ok(v) = serde_json::to_value(RemoteAccessFrame::Remove {
                                        resource: old.resource.clone(),
                                    })
                                    && out.send(v).is_err()
                                {
                                    return Ok(());
                                }
                            }
                            sent = next;
                        }
                    }
                }
                Ok(())
            })
        });
    }

    pub fn register_policy(
        &self,
        peer_kind: impl Into<String>,
        policy: Arc<dyn RemoteAccessPolicy>,
    ) -> anyhow::Result<Disposer> {
        let kind = peer_kind.into();
        if kind == "owner" {
            anyhow::bail!("remote access policy kind cannot be 'owner'");
        }
        {
            let mut guard = self.policies.write();
            if guard.contains_key(&kind) {
                anyhow::bail!("remote access: principal kind {kind:?} already has a policy");
            }
            guard.insert(kind.clone(), policy);
        }
        self.invalidate();
        let policies = Arc::clone(&self.policies);
        let notify = Arc::clone(&self.invalidate_notify);
        let reported = Arc::clone(&self.reported_failures);
        Ok(Disposer::new(move || {
            policies.write().remove(&kind);
            reported.write().clear();
            notify.notify_waiters();
        }))
    }

    /// Remove a previously registered policy by `peer_kind` and notify followers.
    pub fn unregister_policy(&self, peer_kind: &str) {
        self.policies.write().remove(peer_kind);
        self.invalidate();
    }

    pub fn register_resource_extractor(
        &self,
        action: impl Into<String>,
        extractor: ResourceExtractorFn,
    ) {
        self.extractors.write().insert(action.into(), extractor);
    }

    pub fn invalidate(&self) {
        self.reported_failures.write().clear();
        self.invalidate_notify.notify_waiters();
    }

    pub fn issue_peer_token(&self, principal: PeerPrincipal) -> String {
        let token = format!("dshp_{}", dsh_util::random_uuid().replace('-', ""));
        let sha = sha256_bytes(token.as_bytes());
        self.peer_tokens.write().push(IssuedPeerToken {
            sha256: sha,
            principal,
        });
        token
    }

    pub fn revoke_peer_token(&self, token: &str) {
        let sha = sha256_bytes(token.as_bytes());
        self.peer_tokens
            .write()
            .retain(|entry| !bool::from(entry.sha256.ct_eq(&sha)));
    }

    pub fn authenticate_peer(
        &self,
        headers: &HeaderMap,
        query: Option<&str>,
    ) -> Option<PeerPrincipal> {
        let candidate = extract_bearer_or_peer_header(headers)
            .or_else(|| query.and_then(extract_query_token))?;
        let candidate_hash = sha256_bytes(candidate.as_bytes());
        let tokens = self.peer_tokens.read();
        for entry in tokens.iter() {
            if bool::from(entry.sha256.ct_eq(&candidate_hash)) {
                return Some(entry.principal.clone());
            }
        }
        None
    }

    pub fn extract_resources(&self, action: &str, payload: &Value) -> Vec<RemoteAccessResource> {
        if let Some(ext) = self.extractors.read().get(action).cloned() {
            return ext(action, payload);
        }
        default_extract_resources(action, payload)
    }

    pub fn decide_rpc(
        &self,
        principal: &PeerPrincipal,
        action: &str,
        payload: &Value,
    ) -> RemoteAccessDecision {
        if principal.is_owner()
            || action == FOLLOW_ACTION
            || action == SNAPSHOT_ACTION
            || action == EVENTS_STREAM_ACTION
            || action == EVENTS_RESULT_ACTION
        {
            return RemoteAccessDecision::Allow;
        }
        let resources = self.extract_resources(action, payload);
        self.decide(&RemoteAccessRequest {
            principal,
            action,
            resources: &resources,
            args: Some(payload),
        })
    }

    pub fn decide_event(
        &self,
        principal: &PeerPrincipal,
        event_name: &str,
        args: &Value,
    ) -> RemoteAccessDecision {
        if principal.is_owner() {
            return RemoteAccessDecision::Allow;
        }
        let action = format!("event:{event_name}");
        let mut resources = self.extract_resources(&action, args);
        if resources.is_empty() {
            resources = default_extract_resources(event_name, args);
        }
        self.decide(&RemoteAccessRequest {
            principal,
            action: &action,
            resources: &resources,
            args: Some(args),
        })
    }

    pub fn decide(&self, request: &RemoteAccessRequest<'_>) -> RemoteAccessDecision {
        if request.principal.is_owner()
            || request.action == FOLLOW_ACTION
            || request.action == SNAPSHOT_ACTION
            || request.action == EVENTS_STREAM_ACTION
            || request.action == EVENTS_RESULT_ACTION
        {
            return RemoteAccessDecision::Allow;
        }
        let kind = request.principal.kind_name();
        let Some(policy) = self.policies.read().get(kind).cloned() else {
            return RemoteAccessDecision::deny("no-allow");
        };
        let bindings = match policy.bindings(request.principal) {
            Ok(b) => b,
            Err(err) => {
                self.report_failure(kind, &format!("list bindings: {err}"));
                return RemoteAccessDecision::deny("policy-failed");
            }
        };

        for resource in request.resources {
            match self.evaluate_one(kind, &bindings, request.action, resource, request.args) {
                EvalResult::Allow => continue,
                EvalResult::Failed => return RemoteAccessDecision::deny("policy-failed"),
                EvalResult::Refuse(Some(reason)) => return RemoteAccessDecision::deny(reason),
                EvalResult::Refuse(None) => {
                    return match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        policy.explain(request)
                    })) {
                        Ok(Some(r)) => RemoteAccessDecision::deny(r),
                        Ok(None) => RemoteAccessDecision::deny("no-allow"),
                        Err(_) => {
                            self.report_failure(kind, "explain a refusal");
                            RemoteAccessDecision::deny("policy-failed")
                        }
                    };
                }
            }
        }
        RemoteAccessDecision::Allow
    }

    /// Filter items inside a Remote handler using the active task-local invocation principal.
    pub fn allows(&self, resource: &RemoteAccessResource) -> bool {
        let Some((principal, action)) = current_invocation() else {
            return true;
        };
        if principal.is_owner() {
            return true;
        }
        let kind = principal.kind_name();
        let Some(policy) = self.policies.read().get(kind).cloned() else {
            return false;
        };
        let Ok(bindings) = policy.bindings(&principal) else {
            self.report_failure(kind, "list bindings for item filter");
            return false;
        };
        matches!(
            self.evaluate_one(kind, &bindings, &action, resource, None),
            EvalResult::Allow
        )
    }

    /// Convenience helper checking whether the current invocation caller is Owner.
    pub fn current_is_owner(&self) -> bool {
        current_invocation().is_none_or(|(p, _)| p.is_owner())
    }

    pub fn snapshot_for(&self, principal: &PeerPrincipal) -> RemoteAccessFrame {
        if principal.is_owner() {
            return RemoteAccessFrame::Baseline {
                owner: true,
                grants: Vec::new(),
            };
        }
        RemoteAccessFrame::Baseline {
            owner: false,
            grants: self.grants_for(principal),
        }
    }

    fn grants_for(&self, principal: &PeerPrincipal) -> Vec<RemoteAccessGrant> {
        let kind = principal.kind_name();
        let Some(policy) = self.policies.read().get(kind).cloned() else {
            return Vec::new();
        };
        let Ok(bindings) = policy.bindings(principal) else {
            self.report_failure(kind, "list bindings for snapshot");
            return Vec::new();
        };

        let mut seen: Vec<RemoteAccessResource> = Vec::new();
        let mut grants = Vec::new();
        for binding in &bindings {
            if seen.iter().any(|r| r == &binding.resource) {
                continue;
            }
            seen.push(binding.resource.clone());
            let mut candidates: Vec<String> = Vec::new();
            for b in &bindings {
                if b.resource != binding.resource {
                    continue;
                }
                for act in &b.role.actions {
                    if !act.starts_with("event:") && !candidates.contains(act) {
                        candidates.push(act.clone());
                    }
                }
            }
            candidates.sort();
            let allowed: Vec<String> = candidates
                .into_iter()
                .filter(|act| {
                    matches!(
                        self.evaluate_one(kind, &bindings, act, &binding.resource, None),
                        EvalResult::Allow
                    )
                })
                .collect();
            if !allowed.is_empty() {
                grants.push(RemoteAccessGrant {
                    resource: binding.resource.clone(),
                    actions: allowed,
                });
            }
        }
        grants
    }

    fn evaluate_one(
        &self,
        kind: &str,
        bindings: &[RemoteAccessBinding],
        action: &str,
        resource: &RemoteAccessResource,
        args: Option<&Value>,
    ) -> EvalResult {
        let mut first_refusal: Option<String> = None;
        for b in bindings {
            if &b.resource != resource || !b.role.actions.iter().any(|a| a == action) {
                continue;
            }
            let Some(ref cond) = b.condition else {
                return EvalResult::Allow;
            };
            let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                cond(&RemoteAccessConditionInput {
                    action,
                    resource,
                    args,
                })
            }));
            match res {
                Ok(RemoteAccessDecision::Allow) => return EvalResult::Allow,
                Ok(RemoteAccessDecision::Deny { reason }) => {
                    if first_refusal.is_none() {
                        first_refusal = Some(reason);
                    }
                }
                Err(_) => {
                    self.report_failure(kind, &format!("evaluate condition for {action}"));
                    return EvalResult::Failed;
                }
            }
        }
        EvalResult::Refuse(first_refusal)
    }

    fn report_failure(&self, kind: &str, msg: &str) {
        let mut reported = self.reported_failures.write();
        if reported.insert(kind.to_string()) {
            tracing::warn!(
                kind,
                "remote access policy failed to {msg}; further failures suppressed until invalidate"
            );
        }
    }
}

enum EvalResult {
    Allow,
    Refuse(Option<String>),
    Failed,
}

fn sha256_bytes(input: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(input);
    let digest = hasher.finalize();
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

fn extract_bearer_or_peer_header(headers: &HeaderMap) -> Option<String> {
    if let Some(raw) = headers.get("x-dsh-peer-token").and_then(|v| v.to_str().ok()) {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    let auth = headers.get("authorization").and_then(|v| v.to_str().ok())?;
    let token = auth.strip_prefix("Bearer ")?;
    let trimmed = token.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn extract_query_token(raw_query: &str) -> Option<String> {
    for pair in raw_query.split('&') {
        let mut it = pair.splitn(2, '=');
        let k = it.next()?;
        let v = it.next().unwrap_or("");
        if k == "token" && !v.trim().is_empty() {
            return Some(v.trim().to_string());
        }
    }
    None
}

fn default_extract_resources(action: &str, payload: &Value) -> Vec<RemoteAccessResource> {
    // List/search endpoints operate over collections filtered via `allows(resource)` per item,
    // UNLESS a caller explicitly scopes to a `workspaceId`.
    let clean_action = action.strip_prefix("event:").unwrap_or(action);
    if matches!(
        clean_action,
        "session/list" | "session/search" | "workspace/list" | "settings/get" | "job/list"
    ) {
        if let Some(ws_id) = payload
            .get("workspaceId")
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
        {
            return vec![RemoteAccessResource::Workspace {
                id: ws_id.trim().to_string(),
            }];
        }
        return Vec::new();
    }

    let mut out = Vec::new();
    if let Some(ws_id) = payload
        .get("workspaceId")
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty())
    {
        out.push(RemoteAccessResource::Workspace {
            id: ws_id.trim().to_string(),
        });
    } else if let Some(sid) = payload
        .get("sessionId")
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty())
    {
        out.push(RemoteAccessResource::Session {
            id: sid.trim().to_string(),
        });
    }
    if out.is_empty()
        && let Some(id) = payload
            .get("id")
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
    {
        if clean_action.starts_with("workspace") {
            out.push(RemoteAccessResource::Workspace {
                id: id.trim().to_string(),
            });
        } else if clean_action.starts_with("session") {
            out.push(RemoteAccessResource::Session {
                id: id.trim().to_string(),
            });
        }
    }
    if out.is_empty() {
        out.push(RemoteAccessResource::Global);
    }
    out
}

pub struct RemoteAccessPlugin;

impl Plugin for RemoteAccessPlugin {
    fn name(&self) -> &'static str {
        "remote-access"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        _config: Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            RemoteAccessService::new(ctx);
            Ok(())
        })
    }
}
