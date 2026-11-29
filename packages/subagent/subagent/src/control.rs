//! Hierarchical subagent tree tracking, model-facing naming (`lead`, `agent-N`),
//! async activation management, parent completion notices, and subagent control tools
//! (`list_agents`, `wait_agent`, `interrupt_agent`, `send_message`, `list_subagent_models`).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use dsh_agent::{AgentRegistry, AgentStatus, ModelSelection};
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::{ContentBlock, LlmRuntime, MessageSource, ToolSchema, create_user_message};
use dsh_session::{
    AgentCancelCause, SessionEventData, SessionHeaderMeta, SessionStore, TurnEndReason,
};
use dsh_session_projection::SessionProjectionRegistry;
use dsh_system_prompt::SystemPromptService;
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use dsh_util::{MessageId, SessionId, now_millis};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::{SubagentMode, SubagentService, ToolSubagentConfig, last_assistant_reply};

pub const ROOT_AGENT_NAME: &str = "lead";
pub const DEFAULT_MAX_ACTIVE_SUBAGENTS: usize = 8;

#[derive(Debug, Clone)]
pub struct SubagentError {
    pub code: &'static str,
    pub message: String,
}

impl SubagentError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

impl std::fmt::Display for SubagentError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{}] {}", self.code, self.message)
    }
}

impl std::error::Error for SubagentError {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubagentMemberNames {
    pub self_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubagentCapacity {
    pub running: usize,
    pub limit: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubagentDescendantEntry {
    pub id: SessionId,
    pub parent_id: SessionId,
    pub depth: u32,
    pub name: String,
    pub path: String,
    pub description: String,
    pub provider: String,
    pub mode: String,
    pub activity: String,
    pub status: String,
    pub has_children: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubagentDeliveryTarget {
    Parent,
    Caller,
}

#[derive(Debug, Clone)]
pub struct SubagentActivationSpec {
    pub parent_session_id: SessionId,
    pub provider: String,
    pub prompt: String,
    pub description: String,
    pub name: Option<String>,
    pub max_depth: u32,
    pub model_override: Option<(Option<String>, Option<String>)>,
    pub agent_preset: Option<String>,
    pub delivery: SubagentDeliveryTarget,
}

#[derive(Debug, Clone)]
pub struct SubagentActivationHandle {
    pub child_id: SessionId,
    pub name: String,
    pub message_id: MessageId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubagentWaitResult {
    pub name: String,
    pub id: String,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply: Option<String>,
    pub timed_out: bool,
}

struct ChildMeta {
    parent_id: SessionId,
    root_id: SessionId,
    name: String,
    path: String,
    description: String,
    provider: String,
    mode: String,
    settled: bool,
    last_reply: Option<String>,
}

pub struct SubagentTree {
    max_active_subagents: RwLock<usize>,
    meta: RwLock<HashMap<SessionId, ChildMeta>>,
    /// (parent_id, sibling_name) -> child_id
    sibling_names: RwLock<HashMap<(SessionId, String), SessionId>>,
    /// (root_id, full_path) -> child_id
    paths: RwLock<HashMap<(SessionId, String), SessionId>>,
    settle_notify: Notify,
    pub(crate) input_notify: Notify,
}

impl SubagentTree {
    pub fn new(ctx: &Context) -> Arc<Self> {
        if let Some(existing) = ctx.get::<Self>() {
            return existing;
        }
        let tree = Arc::new(Self {
            max_active_subagents: RwLock::new(DEFAULT_MAX_ACTIVE_SUBAGENTS),
            meta: RwLock::new(HashMap::new()),
            sibling_names: RwLock::new(HashMap::new()),
            paths: RwLock::new(HashMap::new()),
            settle_notify: Notify::new(),
            input_notify: Notify::new(),
        });
        ctx.provide_named("subagentTree", Arc::clone(&tree));
        tree
    }
}

pub fn is_valid_agent_name(name: &str) -> bool {
    if name == ROOT_AGENT_NAME || name.is_empty() || name.len() > 32 {
        return false;
    }
    let bytes = name.as_bytes();
    if !bytes[0].is_ascii_lowercase() {
        return false;
    }
    bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

impl SubagentService {
    pub(crate) fn tree(&self) -> Arc<SubagentTree> {
        SubagentTree::new(&self.ctx)
    }

    pub fn set_max_active_subagents(&self, limit: usize) {
        *self.tree().max_active_subagents.write() = limit.max(1);
    }

    pub fn max_active_subagents(&self) -> usize {
        *self.tree().max_active_subagents.read()
    }

    /// Walk up the in-memory + SessionHeader parent chain to find the tree root.
    pub fn root_of(&self, session_id: &SessionId) -> SessionId {
        if let Some(meta) = self.tree().meta.read().get(session_id) {
            return meta.root_id.clone();
        }
        let store = self.ctx.get::<SessionStore>();
        let mut cur = session_id.clone();
        let mut guard = 0;
        while guard < 64 {
            guard += 1;
            if let Some(m) = self.tree().meta.read().get(&cur) {
                return m.root_id.clone();
            }
            let Some(ref st) = store else {
                break;
            };
            let Some(sess) = st.get(&cur) else {
                break;
            };
            let Some(ref parent) = sess.header().parent_session else {
                break;
            };
            cur = parent.clone();
        }
        cur
    }

    pub fn parent_of(&self, session_id: &SessionId) -> Option<SessionId> {
        if let Some(meta) = self.tree().meta.read().get(session_id) {
            return Some(meta.parent_id.clone());
        }
        self.ctx
            .get::<SessionStore>()
            .and_then(|s| s.get(session_id))
            .and_then(|s| s.header().parent_session.clone())
    }

    pub fn ancestors_of(&self, session_id: &SessionId) -> Vec<SessionId> {
        let mut out = Vec::new();
        let mut cur = session_id.clone();
        let mut seen = HashSet::new();
        while let Some(parent) = self.parent_of(&cur) {
            if !seen.insert(parent.clone()) {
                break;
            }
            out.push(parent.clone());
            cur = parent;
        }
        out
    }

    pub fn member_names(&self, session_id: &SessionId) -> SubagentMemberNames {
        let tree = self.tree();
        let meta = tree.meta.read();
        if let Some(m) = meta.get(session_id) {
            let parent_name = if let Some(pm) = meta.get(&m.parent_id) {
                Some(pm.path.clone())
            } else {
                Some(ROOT_AGENT_NAME.to_string())
            };
            return SubagentMemberNames {
                self_name: m.path.clone(),
                parent_name,
            };
        }
        if self.parent_of(session_id).is_none() {
            return SubagentMemberNames {
                self_name: ROOT_AGENT_NAME.to_string(),
                parent_name: None,
            };
        }
        SubagentMemberNames {
            self_name: session_id.as_str().to_string(),
            parent_name: Some(ROOT_AGENT_NAME.to_string()),
        }
    }

    pub fn capacity_of(&self, root_id: &SessionId) -> SubagentCapacity {
        let tree = self.tree();
        let limit = *tree.max_active_subagents.read();
        let meta = tree.meta.read();
        let running = meta
            .iter()
            .filter(|(id, m)| {
                if &m.root_id != root_id {
                    return false;
                }
                if let Some(child) = self.children.read().get(*id) {
                    !matches!(child.status(), AgentStatus::Idle)
                } else {
                    !m.settled
                }
            })
            .count();
        SubagentCapacity { running, limit }
    }

    fn allocate_sibling_name(
        &self,
        parent_id: &SessionId,
        requested: Option<&str>,
    ) -> Result<String, SubagentError> {
        let tree = self.tree();
        let names = tree.sibling_names.read();
        match requested {
            Some(req) => {
                if !is_valid_agent_name(req) {
                    return Err(SubagentError::new(
                        "INVALID_AGENT_NAME",
                        format!(
                            "agent name {req:?} is invalid; use 1-32 lower-case letters, digits, or hyphens starting with a letter, other than \"{ROOT_AGENT_NAME}\""
                        ),
                    ));
                }
                if names.contains_key(&(parent_id.clone(), req.to_string())) {
                    return Err(SubagentError::new(
                        "DUPLICATE_AGENT_NAME",
                        format!(
                            "agent name {req:?} is already used by another subagent you created; choose another name"
                        ),
                    ));
                }
                Ok(req.to_string())
            }
            None => {
                let mut ordinal = 1usize;
                loop {
                    let cand = format!("agent-{ordinal}");
                    if !names.contains_key(&(parent_id.clone(), cand.clone())) {
                        return Ok(cand);
                    }
                    ordinal += 1;
                }
            }
        }
    }

    pub fn resolve_name(
        &self,
        caller_session_id: &SessionId,
        target: &str,
    ) -> Result<SessionId, SubagentError> {
        let root_id = self.root_of(caller_session_id);
        let trimmed = target.trim();
        if trimmed == ROOT_AGENT_NAME || trimmed == root_id.as_str() {
            return Ok(root_id);
        }
        let tree = self.tree();
        if let Some(id) = tree
            .paths
            .read()
            .get(&(root_id.clone(), trimmed.to_string()))
            .cloned()
        {
            return Ok(id);
        }
        if let Some(id) = tree
            .sibling_names
            .read()
            .get(&(caller_session_id.clone(), trimmed.to_string()))
            .cloned()
        {
            return Ok(id);
        }
        let cand_id = SessionId::new(trimmed.to_string());
        if self.children.read().contains_key(&cand_id) && self.root_of(&cand_id) == root_id {
            return Ok(cand_id);
        }
        if tree
            .meta
            .read()
            .get(&cand_id)
            .is_some_and(|m| m.root_id == root_id)
        {
            return Ok(cand_id);
        }
        Err(SubagentError::new(
            "SUBAGENT_NOT_FOUND",
            format!("no agent named \"{trimmed}\" exists in this subagent tree"),
        ))
    }

    pub fn list_descendants(&self, root_session_id: &SessionId) -> Vec<SubagentDescendantEntry> {
        let tree = self.tree();
        let meta = tree.meta.read();
        let children = self.children.read();
        let parent_has_children: HashSet<SessionId> = meta
            .values()
            .filter(|m| &m.root_id == root_session_id)
            .map(|m| m.parent_id.clone())
            .collect();

        let mut rows: Vec<SubagentDescendantEntry> = meta
            .iter()
            .filter(|(_, m)| &m.root_id == root_session_id)
            .map(|(id, m)| {
                let status_str = children
                    .get(id)
                    .map(|a| format!("{:?}", a.status()).to_lowercase())
                    .unwrap_or_else(|| "idle".to_string());
                let activity = if status_str == "idle" {
                    "inactive".to_string()
                } else {
                    "running".to_string()
                };
                SubagentDescendantEntry {
                    id: id.clone(),
                    parent_id: m.parent_id.clone(),
                    depth: self.depth_of(id),
                    name: m.name.clone(),
                    path: m.path.clone(),
                    description: m.description.clone(),
                    provider: m.provider.clone(),
                    mode: m.mode.clone(),
                    activity,
                    status: status_str,
                    has_children: parent_has_children.contains(id),
                }
            })
            .collect();
        rows.sort_by(|a, b| a.path.cmp(&b.path));
        rows
    }

    /// Check whether a root session currently has unsettled or running managed
    /// descendants, waiting for one settlement change when active.
    pub async fn wait_for_tree_work(&self, root_agent: &Arc<dyn dsh_agent::Agent>) -> bool {
        let root_id = self.root_of(root_agent.id());
        let active_children: Vec<Arc<dyn dsh_agent::Agent>> = {
            let tree = self.tree();
            let meta = tree.meta.read();
            let children = self.children.read();
            meta.iter()
                .filter(|(id, m)| {
                    m.root_id == root_id
                        && *id != root_agent.id()
                        && (!m.settled
                            || children
                                .get(*id)
                                .is_some_and(|a| !matches!(a.status(), AgentStatus::Idle)))
                })
                .filter_map(|(id, _)| children.get(id).cloned())
                .collect()
        };
        if active_children.is_empty() {
            return false;
        }
        let tree = self.tree();
        let wait_fut = async {
            tokio::select! {
                _ = tree.settle_notify.notified() => {}
                _ = active_children[0].when_idle() => {}
                _ = tokio::time::sleep(Duration::from_millis(50)) => {}
            }
        };
        wait_fut.await;
        true
    }

    /// Dispose all managed descendants owned by any root in `roots` deepest-first
    /// without disturbing unrelated subagent trees.
    pub async fn drain_descendants(&self, roots: &[Arc<dyn dsh_agent::Agent>]) {
        if roots.is_empty() {
            return;
        }
        let root_ids: HashSet<SessionId> = roots.iter().map(|a| a.session().id().clone()).collect();
        let mut descendants: Vec<(SessionId, u32)> = {
            let tree = self.tree();
            let meta = tree.meta.read();
            meta.iter()
                .filter(|(id, m)| !root_ids.contains(*id) && root_ids.contains(&m.root_id))
                .map(|(id, _)| (id.clone(), self.depth_of(id)))
                .collect()
        };
        // Dispose deeper descendants before their parent subagents.
        descendants.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

        let agents = self.ctx.get::<AgentRegistry>();
        for (child_id, _) in &descendants {
            let child = self.children.write().remove(child_id);
            let removed_from_reg = agents.as_ref().and_then(|reg| reg.dispose_agent(child_id));
            if let Some(target) = removed_from_reg.or(child) {
                target.cancel(dsh_session::AgentCancelCause::Disposed);
                let _ = target.when_idle().await;
            }
        }
        if !descendants.is_empty() {
            let tree = self.tree();
            let mut meta = tree.meta.write();
            let mut sibs = tree.sibling_names.write();
            let mut paths = tree.paths.write();
            for (child_id, _) in &descendants {
                if let Some(m) = meta.remove(child_id) {
                    sibs.remove(&(m.parent_id, m.name));
                    paths.remove(&(m.root_id, m.path));
                }
            }
            tree.settle_notify.notify_waiters();
            tree.input_notify.notify_one();
        }
    }

    pub async fn start_activation(
        &self,
        spec: SubagentActivationSpec,
    ) -> Result<SubagentActivationHandle, SubagentError> {
        let parent_depth = self.depth_of(&spec.parent_session_id);
        if parent_depth >= spec.max_depth {
            return Err(SubagentError::new(
                "MAX_DEPTH_EXCEEDED",
                format!(
                    "subagent delegation blocked: depth {} reaches maxDepth {}",
                    parent_depth, spec.max_depth
                ),
            ));
        }

        let root_id = self.root_of(&spec.parent_session_id);
        let cap = self.capacity_of(&root_id);
        if cap.running >= cap.limit {
            return Err(SubagentError::new(
                "SUBAGENT_CAPACITY_EXCEEDED",
                format!(
                    "subagent capacity reached ({}/{} active in tree)",
                    cap.running, cap.limit
                ),
            ));
        }

        let provider = self.get_provider(&spec.provider).ok_or_else(|| {
            SubagentError::new(
                "SUBAGENT_PROVIDER_NOT_FOUND",
                format!("unknown subagent provider {:?}", spec.provider),
            )
        })?;

        let sibling_name =
            self.allocate_sibling_name(&spec.parent_session_id, spec.name.as_deref())?;
        let parent_names = self.member_names(&spec.parent_session_id);
        let full_path = if parent_names.parent_name.is_none() {
            sibling_name.clone()
        } else {
            format!("{}/{}", parent_names.self_name, sibling_name)
        };

        let sessions = self.ctx.get::<SessionStore>().ok_or_else(|| {
            SubagentError::new("SUBAGENT_UNAVAILABLE", "session store unavailable")
        })?;
        let agents = self.ctx.get::<AgentRegistry>().ok_or_else(|| {
            SubagentError::new("SUBAGENT_UNAVAILABLE", "agent registry unavailable")
        })?;
        let parent_sess = sessions.get(&spec.parent_session_id).ok_or_else(|| {
            SubagentError::new("SUBAGENT_UNAVAILABLE", "parent session not found")
        })?;

        let mut selection = parent_sess
            .latest_request_context()
            .map(|r| ModelSelection {
                provider: r.provider,
                model: r.model,
                reasoning_effort: None,
            })
            .unwrap_or_else(|| ModelSelection {
                provider: "deepseek-official".into(),
                model: "deepseek-flash".into(),
                reasoning_effort: None,
            });
        if let Some((p_ov, m_ov)) = &spec.model_override {
            if let Some(p) = p_ov {
                selection.provider = p.clone();
            }
            if let Some(m) = m_ov {
                selection.model = m.clone();
            }
        }

        let child_id = SessionId::new(format!("sub-{}", uuid::Uuid::new_v4()));
        let child_meta = SessionHeaderMeta {
            cwd: parent_sess.header().cwd.clone(),
            parent_session: Some(spec.parent_session_id.clone()),
            created_at: None,
            is_seeded: provider.mode == SubagentMode::Fork,
            origin: Some("subagent".into()),
            delegation_depth: Some(parent_depth + 1),
            agent_preset: spec.agent_preset.clone(),
        };

        let child_sess = if provider.mode == SubagentMode::Fork {
            let mut seed = parent_sess.snapshot_events();
            while matches!(
                seed.last().map(|e| &e.payload),
                Some(SessionEventData::AssistantAttempt { .. })
                    | Some(SessionEventData::TurnStart { .. })
                    | Some(SessionEventData::StepStart { .. })
            ) {
                seed.pop();
            }
            sessions
                .create_with_seed(child_id.clone(), child_meta, seed)
                .map_err(|e| SubagentError::new("SUBAGENT_CREATE_FAILED", e.to_string()))?
        } else {
            sessions
                .create(child_id.clone(), child_meta)
                .map_err(|e| SubagentError::new("SUBAGENT_CREATE_FAILED", e.to_string()))?
        };

        let _ = child_sess.append(
            SessionEventData::SubagentDescriptor(json!({
                "version": 1,
                "parentSessionId": spec.parent_session_id.as_str(),
                "provider": spec.provider,
                "mode": match provider.mode {
                    SubagentMode::Spawn => "spawn",
                    SubagentMode::Fork => "fork",
                },
                "name": sibling_name,
                "path": full_path,
                "description": spec.description,
                "agentPreset": spec.agent_preset,
            })),
            None,
            None,
        );

        let mode_str = "continuable";
        let _ = parent_sess.append(
            SessionEventData::KnownOpaque {
                event_type: "subagent/catalog".into(),
                data: json!({
                    "version": 3,
                    "childId": child_id.as_str(),
                    "childCreatedAt": now_millis(),
                    "mode": mode_str,
                    "name": sibling_name,
                    "label": spec.description,
                }),
            },
            None,
            None,
        );

        self.depths
            .write()
            .insert(child_id.clone(), parent_depth + 1);
        {
            let tree = self.tree();
            tree.meta.write().insert(
                child_id.clone(),
                ChildMeta {
                    parent_id: spec.parent_session_id.clone(),
                    root_id: root_id.clone(),
                    name: sibling_name.clone(),
                    path: full_path.clone(),
                    description: spec.description.clone(),
                    provider: spec.provider.clone(),
                    mode: mode_str.to_string(),
                    settled: false,
                    last_reply: None,
                },
            );
            tree.sibling_names.write().insert(
                (spec.parent_session_id.clone(), sibling_name.clone()),
                child_id.clone(),
            );
            tree.paths
                .write()
                .insert((root_id.clone(), full_path.clone()), child_id.clone());
        }

        let child_agent = agents
            .create(child_sess, selection)
            .await
            .map_err(|e| SubagentError::new("SUBAGENT_SPAWN_FAILED", e.to_string()))?;
        self.children
            .write()
            .insert(child_id.clone(), Arc::clone(&child_agent));

        let user_msg = create_user_message(
            vec![ContentBlock::Text { text: spec.prompt }],
            MessageSource::Other(json!({
                "kind": "subagent",
                "parentSessionId": spec.parent_session_id.as_str(),
                "provider": spec.provider,
            })),
        );
        let msg_id = user_msg.id.clone();
        child_agent.followup(user_msg);

        let run_id = uuid::Uuid::new_v4().to_string();
        self.ctx.emit(
            "subagent/start",
            &subagent_run_info(
                &run_id,
                &spec.provider,
                spec.parent_session_id.as_str(),
                child_id.as_str(),
            ),
        );

        let ctx_bg = self.ctx.clone();
        let cid_bg = child_id.clone();
        let pid_bg = spec.parent_session_id.clone();
        let run_id_bg = run_id;
        let provider_bg = spec.provider.clone();
        let path_bg = full_path.clone();
        let delivery = spec.delivery;
        tokio::spawn(async move {
            let reason = child_agent.when_idle().await;
            let reply = last_assistant_reply(child_agent.session());
            if let Some(tree) = ctx_bg.get::<SubagentTree>() {
                if let Some(m) = tree.meta.write().get_mut(&cid_bg) {
                    m.settled = true;
                    m.last_reply = Some(reply.clone());
                }
                tree.settle_notify.notify_waiters();
                tree.input_notify.notify_one();
            }
            let end_event = subagent_end_event(
                &run_id_bg,
                &provider_bg,
                pid_bg.as_str(),
                cid_bg.as_str(),
                reason.as_ref(),
                &reply,
            );
            ctx_bg.emit("subagent/end", &end_event);
            if delivery == SubagentDeliveryTarget::Parent
                && let Some(agents) = ctx_bg.get::<AgentRegistry>()
                && let Some(parent_agent) = agents.get(&pid_bg)
            {
                let status_label = subagent_stop_reason(reason.as_ref());
                parent_agent.followup(create_user_message(
                    vec![ContentBlock::Text {
                        text: format!(
                            "[Subagent notification: \"{}\" ({}) finished with status {}]\n\n{}",
                            path_bg,
                            cid_bg.as_str(),
                            status_label,
                            reply
                        ),
                    }],
                    MessageSource::Other(json!({
                        "kind": "subagent",
                        "parentSessionId": cid_bg.as_str(),
                        "provider": "completion",
                    })),
                ));
            }
        });

        Ok(SubagentActivationHandle {
            child_id,
            name: full_path,
            message_id: msg_id,
        })
    }

    pub async fn wait_for_input(
        &self,
        caller_session_id: &SessionId,
        timeout_ms: u64,
        cancel: &CancellationToken,
    ) -> Result<bool, SubagentError> {
        let agents = self.ctx.get::<AgentRegistry>().ok_or_else(|| {
            SubagentError::new("WAIT_UNAVAILABLE", "wait_agent requires a live agent")
        })?;
        let agent = agents.get(caller_session_id).ok_or_else(|| {
            SubagentError::new("WAIT_UNAVAILABLE", "wait_agent requires a live agent")
        })?;
        if agent.has_pending_input() {
            return Ok(false);
        }
        let tree = self.tree();
        let settled = tree.input_notify.notified();
        tokio::select! {
            _ = cancel.cancelled() => Err(SubagentError::new("CANCELLED", "wait_agent cancelled")),
            arrived = agent.wait_for_input(Duration::from_millis(timeout_ms)) => Ok(!arrived),
            _ = settled => Ok(false),
        }
    }

    pub async fn wait_agent(
        &self,
        caller_session_id: &SessionId,
        target: &str,
        timeout_ms: Option<u64>,
        cancel: &CancellationToken,
    ) -> Result<SubagentWaitResult, SubagentError> {
        let target_id = self.resolve_name(caller_session_id, target)?;
        let tree = self.tree();
        let name = self.member_names(&target_id).self_name;

        let wait_fut = async {
            loop {
                {
                    let meta = tree.meta.read();
                    if let Some(m) = meta.get(&target_id)
                        && m.settled
                    {
                        return Ok(SubagentWaitResult {
                            name: name.clone(),
                            id: target_id.as_str().to_string(),
                            status: "idle".into(),
                            reply: m.last_reply.clone(),
                            timed_out: false,
                        });
                    }
                }
                if let Some(child) = self.children.read().get(&target_id).cloned()
                    && matches!(child.status(), AgentStatus::Idle)
                    && tree.meta.read().get(&target_id).is_none_or(|m| m.settled)
                {
                    let reply = Some(last_assistant_reply(child.session()));
                    return Ok(SubagentWaitResult {
                        name: name.clone(),
                        id: target_id.as_str().to_string(),
                        status: "idle".into(),
                        reply,
                        timed_out: false,
                    });
                }
                tokio::select! {
                    _ = cancel.cancelled() => {
                        return Err(SubagentError::new("CANCELLED", "wait_agent cancelled"));
                    }
                    _ = tree.settle_notify.notified() => {}
                    _ = tokio::time::sleep(Duration::from_millis(50)) => {}
                }
            }
        };

        if let Some(ms) = timeout_ms {
            match tokio::time::timeout(Duration::from_millis(ms), wait_fut).await {
                Ok(res) => res,
                Err(_) => {
                    let status = self
                        .children
                        .read()
                        .get(&target_id)
                        .map(|a| format!("{:?}", a.status()).to_lowercase())
                        .unwrap_or_else(|| "running".into());
                    Ok(SubagentWaitResult {
                        name,
                        id: target_id.as_str().to_string(),
                        status,
                        reply: None,
                        timed_out: true,
                    })
                }
            }
        } else {
            wait_fut.await
        }
    }

    pub fn interrupt_agent(
        &self,
        caller_session_id: &SessionId,
        target: &str,
        force_user: bool,
    ) -> Result<SessionId, SubagentError> {
        let target_id = self.resolve_name(caller_session_id, target)?;
        if !force_user {
            let ancestors = self.ancestors_of(&target_id);
            let root = self.root_of(&target_id);
            if caller_session_id != &root && !ancestors.contains(caller_session_id) {
                return Err(SubagentError::new(
                    "SUBAGENT_INTERRUPT_FORBIDDEN",
                    "only an ancestor or root agent may interrupt a subagent",
                ));
            }
        }
        let agent = self
            .children
            .read()
            .get(&target_id)
            .cloned()
            .or_else(|| {
                self.ctx
                    .get::<AgentRegistry>()
                    .and_then(|r| r.get(&target_id))
            })
            .ok_or_else(|| {
                SubagentError::new(
                    "SUBAGENT_NOT_ACTIVE",
                    format!("subagent \"{target}\" is not resident"),
                )
            })?;
        agent.cancel(if force_user {
            AgentCancelCause::User
        } else {
            AgentCancelCause::Parent
        });
        Ok(target_id)
    }

    pub async fn send_message_in_tree(
        &self,
        caller_session_id: &SessionId,
        target: &str,
        message: &str,
        wait_for_reply: bool,
    ) -> Result<(SessionId, MessageId, Option<String>), SubagentError> {
        let target_id = self.resolve_name(caller_session_id, target)?;
        if &target_id == caller_session_id {
            return Err(SubagentError::new(
                "SUBAGENT_SELF_MESSAGE",
                "agent cannot send_message to itself",
            ));
        }
        let target_agent = self
            .children
            .read()
            .get(&target_id)
            .cloned()
            .or_else(|| {
                self.ctx
                    .get::<AgentRegistry>()
                    .and_then(|r| r.get(&target_id))
            })
            .ok_or_else(|| {
                SubagentError::new(
                    "SUBAGENT_NOT_ACTIVE",
                    format!("unknown or inactive agent \"{target}\""),
                )
            })?;

        let sender_name = self.member_names(caller_session_id).self_name;
        let user_msg = create_user_message(
            vec![ContentBlock::Text {
                text: format!("[Message from agent \"{sender_name}\"]:\n{message}"),
            }],
            MessageSource::Other(json!({
                "kind": "subagent",
                "parentSessionId": caller_session_id.as_str(),
                "provider": "peer",
            })),
        );
        let msg_id = user_msg.id.clone();
        if matches!(target_agent.status(), AgentStatus::Idle) {
            target_agent.followup(user_msg);
        } else {
            target_agent.steer(user_msg);
        }

        if wait_for_reply {
            let _ = target_agent.when_idle().await;
            let reply = last_assistant_reply(target_agent.session());
            return Ok((target_id, msg_id, Some(reply)));
        }
        Ok((target_id, msg_id, None))
    }
}

fn subagent_stop_reason(reason: Option<&TurnEndReason>) -> &'static str {
    match reason {
        Some(TurnEndReason::Aborted { .. } | TurnEndReason::Interrupted) => "aborted",
        Some(TurnEndReason::Blocked) => "refusal",
        Some(TurnEndReason::Error { .. }) => "error",
        Some(TurnEndReason::MaxTokens) => "max-tokens",
        Some(TurnEndReason::Completed | TurnEndReason::Forked) | None => "completed",
    }
}

fn subagent_run_info(run_id: &str, provider: &str, parent_session_id: &str, id: &str) -> Value {
    json!({
        "runId": run_id,
        "provider": provider,
        "parentSessionId": parent_session_id,
        "id": id,
        "local": true,
    })
}

fn subagent_end_event(
    run_id: &str,
    provider: &str,
    parent_session_id: &str,
    id: &str,
    reason: Option<&TurnEndReason>,
    reply: &str,
) -> Value {
    let mut event = subagent_run_info(run_id, provider, parent_session_id, id);
    event["stopReason"] = json!(subagent_stop_reason(reason));
    if !reply.is_empty() {
        event["lastAssistantMessage"] = json!([ContentBlock::Text {
            text: reply.to_string(),
        }]);
    }
    event
}

// ── Enhanced Delegation & Control Tools ─────────────────────────────────────

pub fn register_delegation_tool(
    ctx: &Context,
    sub: Arc<SubagentService>,
    cfg: &ToolSubagentConfig,
    inherits_parent_context: bool,
) -> anyhow::Result<dsh_cordis::Disposer> {
    let tools = ctx
        .get::<ToolsService>()
        .ok_or_else(|| anyhow::anyhow!("tool-subagent requires tools service"))?;
    if cfg.model_discovery {
        register_list_subagent_models(ctx)?;
    }
    Ok(tools.register(Arc::new(EnhancedDelegationTool {
        sub,
        cfg: cfg.clone(),
        inherits_parent_context,
    })))
}

struct EnhancedDelegationTool {
    sub: Arc<SubagentService>,
    cfg: ToolSubagentConfig,
    inherits_parent_context: bool,
}

#[derive(Deserialize)]
struct DelegateArgs {
    description: String,
    #[serde(default)]
    name: Option<String>,
    prompt: String,
    #[serde(default = "default_background")]
    background: bool,
    #[serde(default)]
    agent_preset: Option<String>,
    #[serde(default)]
    provider: Option<String>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    reasoning_effort: Option<String>,
}

fn default_background() -> bool {
    true
}

impl ToolDefinition for EnhancedDelegationTool {
    fn schema(&self) -> ToolSchema {
        let wording = if self.inherits_parent_context {
            ("Delegate a task to a subagent that inherits this conversation: a child agent seeded with all completed turns so far (it does not see the current in-flight turn). Use this when the subtask builds on this conversation's context — a follow-up analysis, a review, a continuation — without consuming this conversation's context for the work itself. You receive its result, not its intermediate steps.", "The task for the subagent. It already sees this conversation's completed turns, so build on them freely and state only what is new.")
        } else {
            ("Delegate a self-contained task to a subagent (a separate agent that works in its own context) to offload focused, independent work — research, a scoped implementation, an analysis — so it does not consume this conversation's context. The subagent returns its result, not its intermediate steps.", "The complete, self-contained task for the subagent. It does not share this conversation's context, so include everything it needs.")
        };
        let mut desc = format!("{} This tool starts an independently managed subagent and immediately returns its name. If you are still online when it finishes, the runtime automatically delivers its completion notice. The notice includes the final answer unless the child sent you a message just before finishing. Use `send_message` to steer it while running or continue its conversation after it finishes.", wording.0);
        if self.cfg.model_selection && self.inherits_parent_context {
            desc.push_str(" Changing the route can prevent provider-side reuse of the inherited conversation prefix.");
        }
        let mut props = serde_json::Map::new();
        props.insert(
            "description".into(),
            json!({ "type": "string", "description": "A short (3-5 word) description of the delegated task, for display. Use the language of the user's current request." }),
        );
        props.insert(
            "name".into(),
            json!({ "type": "string", "description": "Optional short name for the subagent, unique among the subagents you create: lower-case letters, digits, and hyphens, starting with a letter, at most 32 characters; lead is reserved for the root agent. Omitted names default to agent-1, agent-2, and so on." }),
        );
        props.insert(
            "prompt".into(),
            json!({ "type": "string", "description": wording.1 }),
        );
        if self.cfg.agent_preset.is_some() {
            props.insert(
                "agent_preset".into(),
                json!({ "type": "string", "description": "Optional preset id." }),
            );
        }
        if self.cfg.model_selection {
            props.insert("provider".into(), json!({ "type": "string", "description": format!("LLM provider id for the subagent; requires `model`. Set only when the task needs a different model; omit `provider`, `model`, and `reasoning_effort` to run the subagent on {}.", self.cfg.provider) }));
            props.insert("model".into(), json!({ "type": "string", "description": "Model id within that provider; requires `provider`." }));
            props.insert("reasoning_effort".into(), json!({ "type": "string", "description": "Reasoning effort id; requires `provider` and `model`. Omit to use that model's default effort." }));
        }
        ToolSchema {
            output: None,
            defer_loading: None,
            name: self.cfg.tool_name.clone(),
            description: desc,
            parameters: json!({
                "type": "object",
                "properties": props,
                "required": ["description", "prompt"],
                "additionalProperties": false
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Ok(args) = serde_json::from_value::<DelegateArgs>(exec.arguments.clone()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "invalid subagent arguments",
                );
            };
            let _ = args.reasoning_effort;
            let model_override =
                if self.cfg.model_selection && (args.provider.is_some() || args.model.is_some()) {
                    Some((args.provider.clone(), args.model.clone()))
                } else {
                    None
                };
            let preset = args.agent_preset.or_else(|| self.cfg.agent_preset.clone());
            let description = args.description;

            if args.background {
                match self
                    .sub
                    .start_activation(SubagentActivationSpec {
                        parent_session_id: exec.session_id.clone(),
                        provider: self.cfg.provider.clone(),
                        prompt: args.prompt,
                        description,
                        name: args.name,
                        max_depth: self.cfg.max_depth,
                        model_override,
                        agent_preset: preset,
                        delivery: SubagentDeliveryTarget::Parent,
                    })
                    .await
                {
                    Ok(handle) => ToolExecutionResult::ok_text(
                        exec.call_id.clone(),
                        serde_json::to_string_pretty(&json!({
                            "kind": "activation",
                            "name": handle.name,
                        }))
                        .unwrap_or_default(),
                    ),
                    Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
                }
            } else {
                match self
                    .sub
                    .start_activation(SubagentActivationSpec {
                        parent_session_id: exec.session_id.clone(),
                        provider: self.cfg.provider.clone(),
                        prompt: args.prompt,
                        description,
                        name: args.name,
                        max_depth: self.cfg.max_depth,
                        model_override,
                        agent_preset: preset,
                        delivery: SubagentDeliveryTarget::Caller,
                    })
                    .await
                {
                    Ok(handle) => {
                        match self
                            .sub
                            .wait_agent(
                                &exec.session_id,
                                handle.child_id.as_str(),
                                None,
                                &exec.cancel,
                            )
                            .await
                        {
                            Ok(res) => ToolExecutionResult::ok_text(
                                exec.call_id.clone(),
                                format!(
                                    "[subagent name={} id={}]\n{}",
                                    handle.name,
                                    handle.child_id.as_str(),
                                    res.reply.unwrap_or_default()
                                ),
                            ),
                            Err(e) => {
                                ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string())
                            }
                        }
                    }
                    Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
                }
            }
        })
    }
}

pub fn register_control_tools(
    ctx: &Context,
    sub: Arc<SubagentService>,
    enable_interrupt: bool,
) -> anyhow::Result<()> {
    let tools = ctx
        .get::<ToolsService>()
        .ok_or_else(|| anyhow::anyhow!("tool-subagent-control requires tools service"))?;
    let agents = ctx.get::<AgentRegistry>();

    let d1 = tools.register(Arc::new(ListAgentsTool {
        sub: Arc::clone(&sub),
        agents: agents.clone(),
    }));
    let d2 = tools.register(Arc::new(WaitAgentTool {
        sub: Arc::clone(&sub),
    }));
    let d3 = tools.register(Arc::new(EnhancedSendMessageTool {
        sub: Arc::clone(&sub),
    }));
    ctx.fiber().add_disposer(d1);
    ctx.fiber().add_disposer(d2);
    ctx.fiber().add_disposer(d3);

    if enable_interrupt {
        let d4 = tools.register(Arc::new(InterruptAgentTool {
            sub: Arc::clone(&sub),
        }));
        ctx.fiber().add_disposer(d4);
    }

    if let Some(prompt) = ctx.get::<SystemPromptService>() {
        let sub_p = Arc::clone(&sub);
        let ctx_p = ctx.clone();
        let d_prompt = prompt.add_context(
            ctx,
            "subagent:identity",
            dsh_system_prompt::context_orders::SUBAGENT_DELEGATION,
            move |session_id| {
                let names = sub_p.member_names(session_id);
                let mut text = match &names.parent_name {
                    None => format!(
                        "You are the root agent. Your name is {:?}.",
                        names.self_name
                    ),
                    Some(parent) => format!(
                        "You are a subagent delegated by agent {parent:?}.\n\
                         Your name is {:?}.\n\
                         The root agent of your collaboration tree is {:?}.",
                        names.self_name, ROOT_AGENT_NAME
                    ),
                };
                if let Some(proj) = ctx_p.get::<SessionProjectionRegistry>()
                    && let Some(store) = ctx_p.get::<SessionStore>()
                    && let Some(root_sess) = store.get(&sub_p.root_of(session_id))
                {
                    match proj.view_of(&root_sess, "agentTeam") {
                        Ok(Some(view))
                            if view.get("enabled").and_then(|v| v.as_bool()) == Some(true) =>
                        {
                            text.push_str(
                                "\nAgent Teams mode is enabled on this tree; coordinate via team_task_* tools and send_message.",
                            );
                        }
                        Ok(_) => {}
                        Err(error) => eprintln!(
                            "could not include Agent Teams context because its projection view is invalid: {error}"
                        ),
                    }
                }
                Some(text)
            },
        );
        ctx.fiber().add_disposer(d_prompt);
    }

    Ok(())
}

pub fn register_list_subagent_models(ctx: &Context) -> anyhow::Result<dsh_cordis::Disposer> {
    let tools = ctx
        .get::<ToolsService>()
        .ok_or_else(|| anyhow::anyhow!("list_subagent_models requires tools service"))?;
    Ok(tools.register(Arc::new(ListSubagentModelsTool { ctx: ctx.clone() })))
}

struct ListAgentsTool {
    sub: Arc<SubagentService>,
    agents: Option<Arc<AgentRegistry>>,
}

impl ToolDefinition for ListAgentsTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "list_agents".into(),
            description: "List your entire subagent tree: the root agent and all reachable continuable descendants, including yourself. Shared capacity reports running/limit; do not spawn more agents when capacity is limited. Rows carry names, descriptions, and status. A descendant's name is its path from the root, such as reviewer/checker. You can message any other agent in the subagent tree. running means it is working; inactive means no turn is executing; it does not indicate task completion, success, or failure. corrupt, unsupported, or unavailable means this row's own descendants could not be read; the row itself is still a member you can message. While you remain active, you will be notified when a direct child finishes; there is no need to keep checking its status. Use send_message to continue the conversation.".into(),
            parameters: json!({
                "type": "object",
                "properties": {},
                "additionalProperties": false
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let root_id = self.sub.root_of(&exec.session_id);
            let root_status = self
                .agents
                .as_ref()
                .and_then(|a| a.get(&root_id))
                .map(|a| format!("{:?}", a.status()).to_lowercase())
                .unwrap_or_else(|| "idle".into());
            let mut entries = vec![json!({
                "name": ROOT_AGENT_NAME,
                "status": if root_status == "idle" || root_status == "inactive" { "inactive" } else { "running" },
                "description": "root agent",
            })];
            for child in self.sub.list_descendants(&root_id) {
                entries.push(json!({
                    "name": child.path,
                    "status": child.activity,
                    "description": child.description,
                }));
            }
            let capacity = self.sub.capacity_of(&root_id);
            ToolExecutionResult::ok_text(
                exec.call_id.clone(),
                serde_json::to_string_pretty(&json!({ "running": capacity.running, "limit": capacity.limit, "agents": entries })).unwrap_or_default(),
            )
        })
    }
}

struct WaitAgentTool {
    sub: Arc<SubagentService>,
}

#[derive(Deserialize)]
struct WaitAgentArgs {
    #[serde(default, alias = "timeoutMs")]
    timeout_ms: Option<u64>,
}

impl ToolDefinition for WaitAgentTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "wait_agent".into(),
            description: "Wait for input at your next step, including agent messages, completion notifications, and user steering. Returns immediately if new input is pending. `timedOut: false` means new input is pending. Pending input is delivered to the model after code execution finishes."
                .into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "timeout_ms": { "type": "integer", "minimum": 10000, "maximum": 3600000, "description": "Optional max wait milliseconds. Defaults to 30000." }
                },
                "additionalProperties": false
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Ok(args) = serde_json::from_value::<WaitAgentArgs>(exec.arguments.clone()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "invalid wait_agent arguments",
                );
            };
            let timeout_ms = args.timeout_ms.unwrap_or(30_000);
            if !(10_000..=3_600_000).contains(&timeout_ms) {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "timeout_ms must be between 10000 and 3600000 milliseconds",
                );
            }
            match self
                .sub
                .wait_for_input(&exec.session_id, timeout_ms, &exec.cancel)
                .await
            {
                Ok(timed_out) => ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    serde_json::to_string(&json!({ "timedOut": timed_out })).unwrap_or_default(),
                ),
                Err(e) => {
                    ToolExecutionResult::err_structured(exec.call_id.clone(), e.code, e.message)
                }
            }
        })
    }
}

struct InterruptAgentTool {
    sub: Arc<SubagentService>,
}

#[derive(Deserialize)]
struct InterruptAgentArgs {
    agent: String,
}

impl ToolDefinition for InterruptAgentTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "interrupt_agent".into(),
            description: "Interrupt a currently running descendant subagent turn.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "agent": { "type": "string", "description": "Target descendant agent name/path or session id." }
                },
                "required": ["agent"],
                "additionalProperties": false
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Ok(args) = serde_json::from_value::<InterruptAgentArgs>(exec.arguments.clone())
            else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "invalid interrupt_agent arguments",
                );
            };
            match self
                .sub
                .interrupt_agent(&exec.session_id, &args.agent, false)
            {
                Ok(id) => ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    serde_json::to_string_pretty(&json!({
                        "accepted": true,
                        "agent": args.agent,
                        "id": id.as_str(),
                    }))
                    .unwrap_or_default(),
                ),
                Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
            }
        })
    }
}

struct EnhancedSendMessageTool {
    sub: Arc<SubagentService>,
}

#[derive(Deserialize)]
struct SendMsgArgs {
    agent: String,
    message: String,
}

impl ToolDefinition for EnhancedSendMessageTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "send_message".into(),
            description: "Send a message to an agent. A working agent receives it at its next step; an idle agent starts a new turn with it. Returns delivery confirmation.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "agent": { "type": "string", "description": "The name of another agent in your subagent tree, as shown by list_agents." },
                    "message": { "type": "string", "description": "The message to deliver to the agent." }
                },
                "required": ["agent", "message"],
                "additionalProperties": false
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Ok(args) = serde_json::from_value::<SendMsgArgs>(exec.arguments.clone()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "invalid send_message arguments",
                );
            };
            match self
                .sub
                .send_message_in_tree(&exec.session_id, &args.agent, &args.message, false)
                .await
            {
                Ok((_target_id, msg_id, _reply)) => ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    serde_json::to_string_pretty(&json!({
                        "messageId": msg_id.as_str(),
                    }))
                    .unwrap_or_default(),
                ),
                Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
            }
        })
    }
}

struct ListSubagentModelsTool {
    ctx: Context,
}

#[derive(Deserialize)]
struct ListModelsArgs {
    #[serde(default)]
    provider: Option<String>,
    #[serde(default)]
    model: Option<String>,
}

impl ToolDefinition for ListSubagentModelsTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "list_subagent_models".into(),
            description: "Discover available LLM providers and models for subagents.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "provider": { "type": "string" },
                    "model": { "type": "string" }
                },
                "additionalProperties": false
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Ok(args) = serde_json::from_value::<ListModelsArgs>(exec.arguments.clone()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "invalid list_subagent_models arguments",
                );
            };
            let Some(llm) = self.ctx.get::<LlmRuntime>() else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "llm runtime service unavailable",
                );
            };
            match (args.provider, args.model) {
                (None, Some(_)) => ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "`model` requires `provider`",
                ),
                (None, None) => {
                    let providers = llm.list_providers();
                    if providers.is_empty() {
                        return ToolExecutionResult::ok_text(
                            exec.call_id.clone(),
                            "(no LLM providers)",
                        );
                    }
                    let lines: Vec<String> = providers
                        .into_iter()
                        .map(|p| format!("{} — {}", p.id, p.name))
                        .collect();
                    ToolExecutionResult::ok_text(exec.call_id.clone(), lines.join("\n"))
                }
                (Some(pid), None) => {
                    let Some(adapter) = llm.get_adapter(&pid) else {
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            format!("LLM provider \"{pid}\" not found"),
                        );
                    };
                    match adapter.list_models().await {
                        Ok(models) => {
                            if models.is_empty() {
                                return ToolExecutionResult::ok_text(
                                    exec.call_id.clone(),
                                    format!("(no advertised models for {pid})"),
                                );
                            }
                            let lines: Vec<String> = models
                                .into_iter()
                                .map(|m| {
                                    format!(
                                        "{pid}/{} — {}{}",
                                        m.id,
                                        m.name,
                                        m.description
                                            .as_deref()
                                            .map(|d| format!(": {d}"))
                                            .unwrap_or_default()
                                    )
                                })
                                .collect();
                            ToolExecutionResult::ok_text(exec.call_id.clone(), lines.join("\n"))
                        }
                        Err(e) => {
                            ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string())
                        }
                    }
                }
                (Some(pid), Some(mid)) => match llm.resolve_model(&pid, &mid).await {
                    Ok(info) => {
                        let window = info
                            .context
                            .map(|c| c.context_window.to_string())
                            .unwrap_or_else(|| "unknown".into());
                        let max_tok = info
                            .default_max_tokens
                            .map(|t| t.to_string())
                            .unwrap_or_else(|| "default".into());
                        ToolExecutionResult::ok_text(
                            exec.call_id.clone(),
                            format!(
                                "{pid}/{} — {} (contextWindow: {}, defaultMaxTokens: {})",
                                info.id, info.name, window, max_tok
                            ),
                        )
                    }
                    Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
                },
            }
        })
    }
}

pub struct ToolSubagentControlV2Plugin;

impl Plugin for ToolSubagentControlV2Plugin {
    fn name(&self) -> &'static str {
        "tool-subagent-control"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let sub = ctx.get::<SubagentService>().ok_or_else(|| {
                anyhow::anyhow!("tool-subagent-control requires subagents service")
            })?;
            let enable_interrupt = config
                .get("interrupt")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            register_control_tools(ctx, sub, enable_interrupt)?;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{SubagentPlugin, SubagentSpawnInProcessPlugin};
    use dsh_agent::{Agent, AgentPlugin, AgentStatus, InboxTarget};
    use dsh_llm::UserMessage;
    use dsh_session::SessionHeaderMeta;
    use dsh_session::{AgentCancelCause, Session, TurnEndReason};
    use dsh_tools::ToolsPlugin;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct DrainTestAgent {
        session: Arc<Session>,
        cancel_count: Arc<AtomicUsize>,
    }

    impl Agent for DrainTestAgent {
        fn id(&self) -> &SessionId {
            self.session.id()
        }

        fn session(&self) -> &Arc<Session> {
            &self.session
        }

        fn status(&self) -> AgentStatus {
            AgentStatus::Idle
        }

        fn send(&self, _message: UserMessage, _target: InboxTarget, _wakeup: bool) {}

        fn cancel_with_options(&self, _cause: AgentCancelCause, _keep_inbox: bool) {
            self.cancel_count.fetch_add(1, Ordering::SeqCst);
        }

        fn when_idle<'a>(&'a self) -> BoxFuture<'a, Option<TurnEndReason>> {
            Box::pin(async { None })
        }
    }

    #[tokio::test]
    async fn drain_descendants_cleans_each_roots_descendants_once() {
        let ctx = Context::root();
        let sessions = SessionStore::new(ctx.clone());
        let sub = SubagentService::new(&ctx);
        let tree = sub.tree();
        let mut roots = Vec::new();
        let mut descendants = Vec::new();

        for (root_name, child_name) in [("drain-root-a", "drain-child-a"), ("drain-root-b", "drain-child-b")] {
            let root_session = sessions
                .create(SessionId::new(root_name), SessionHeaderMeta::default())
                .unwrap();
            roots.push(Arc::new(DrainTestAgent {
                session: root_session,
                cancel_count: Arc::new(AtomicUsize::new(0)),
            }) as Arc<dyn Agent>);

            let child_id = SessionId::new(child_name);
            let child_session = sessions
                .create(
                    child_id.clone(),
                    SessionHeaderMeta {
                        parent_session: Some(SessionId::new(root_name)),
                        ..Default::default()
                    },
                )
                .unwrap();
            let cancel_count = Arc::new(AtomicUsize::new(0));
            let child = Arc::new(DrainTestAgent {
                session: child_session,
                cancel_count: Arc::clone(&cancel_count),
            }) as Arc<dyn Agent>;
            tree.meta.write().insert(
                child_id.clone(),
                ChildMeta {
                    parent_id: SessionId::new(root_name),
                    root_id: SessionId::new(root_name),
                    name: child_name.into(),
                    path: child_name.into(),
                    description: String::new(),
                    provider: "test".into(),
                    mode: "spawn".into(),
                    settled: false,
                    last_reply: None,
                },
            );
            tree.sibling_names.write().insert(
                (SessionId::new(root_name), child_name.into()),
                child_id.clone(),
            );
            tree.paths
                .write()
                .insert((SessionId::new(root_name), child_name.into()), child_id.clone());
            sub.children.write().insert(child_id, child);
            descendants.push(cancel_count);
        }

        sub.drain_descendants(&roots).await;
        sub.drain_descendants(&roots).await;

        assert_eq!(
            descendants
                .iter()
                .map(|count| count.load(Ordering::SeqCst))
                .collect::<Vec<_>>(),
            [1, 1]
        );
        assert!(sub.children.read().is_empty());
        assert!(tree.meta.read().is_empty());
        assert!(tree.sibling_names.read().is_empty());
        assert!(tree.paths.read().is_empty());
    }

    #[test]
    fn lifecycle_event_fields_and_stop_reasons_match_upstream_contract() {
        let start = subagent_run_info("run-1", "spawn", "parent-1", "child-1");
        let start_fields = start
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(
            start_fields,
            ["id", "local", "parentSessionId", "provider", "runId"].into()
        );
        assert_eq!(start["local"], true);

        let end = subagent_end_event("run-1", "spawn", "parent-1", "child-1", None, "");
        let end_fields = end
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(
            end_fields,
            [
                "id",
                "local",
                "parentSessionId",
                "provider",
                "runId",
                "stopReason"
            ]
            .into()
        );
        assert_eq!(end["stopReason"], "completed");

        let end_with_reply =
            subagent_end_event("run-1", "spawn", "parent-1", "child-1", None, "done");
        assert_eq!(end_with_reply["lastAssistantMessage"][0]["text"], "done");

        assert_eq!(
            subagent_stop_reason(Some(&TurnEndReason::Aborted {
                reason: dsh_session::TurnEndCancelCause::Parent,
            })),
            "aborted"
        );
        assert_eq!(
            subagent_stop_reason(Some(&TurnEndReason::Interrupted)),
            "aborted"
        );
        assert_eq!(
            subagent_stop_reason(Some(&TurnEndReason::Blocked)),
            "refusal"
        );
        assert_eq!(
            subagent_stop_reason(Some(&TurnEndReason::MaxTokens)),
            "max-tokens"
        );
        assert_eq!(
            subagent_stop_reason(Some(&TurnEndReason::Error {
                error: dsh_llm::LlmFailure {
                    message: "failed".into(),
                    code: "ERROR".into(),
                    status: None,
                    provider_retry_after_ms: None,
                    request_id: None,
                    offload_images: None,
                },
            })),
            "error"
        );
        assert_eq!(
            subagent_stop_reason(Some(&TurnEndReason::Forked)),
            "completed"
        );
    }

    #[tokio::test]
    async fn sibling_naming_validation_and_tree_resolution() {
        assert!(is_valid_agent_name("researcher"));
        assert!(is_valid_agent_name("agent-1"));
        assert!(!is_valid_agent_name("lead"));
        assert!(!is_valid_agent_name("BadName"));
        assert!(!is_valid_agent_name("1abc"));

        let ctx = Context::root();
        let store = SessionStore::new(ctx.clone());
        AgentPlugin.apply(&ctx, Value::Null).await.unwrap();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        SubagentPlugin.apply(&ctx, Value::Null).await.unwrap();
        SubagentSpawnInProcessPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();

        let sub = ctx.get::<SubagentService>().unwrap();
        let root_id = SessionId::new("root-1");
        store
            .create(root_id.clone(), SessionHeaderMeta::default())
            .unwrap();

        assert_eq!(sub.root_of(&root_id), root_id);
        assert_eq!(sub.member_names(&root_id).self_name, ROOT_AGENT_NAME);
        assert_eq!(
            sub.allocate_sibling_name(&root_id, None).unwrap(),
            "agent-1"
        );
        assert_eq!(
            sub.allocate_sibling_name(&root_id, Some("worker")).unwrap(),
            "worker"
        );
        let cap = sub.capacity_of(&root_id);
        assert_eq!(cap.running, 0);
        assert_eq!(cap.limit, DEFAULT_MAX_ACTIVE_SUBAGENTS);
    }

    #[tokio::test]
    async fn wait_agent_schema_is_inbox_only_and_validates_bounds() {
        let ctx = Context::root();
        let sub = SubagentService::new(&ctx);
        let tool = WaitAgentTool { sub };
        let schema = tool.schema();
        assert!(schema.parameters["properties"].get("agent").is_none());
        assert_eq!(
            schema.parameters["properties"]["timeout_ms"]["minimum"],
            10_000
        );
        assert_eq!(
            schema.parameters["properties"]["timeout_ms"]["maximum"],
            3_600_000
        );
        assert_eq!(schema.description, "Wait for input at your next step, including agent messages, completion notifications, and user steering. Returns immediately if new input is pending. `timedOut: false` means new input is pending. Pending input is delivered to the model after code execution finishes.");

        let exec = ToolExecution {
            call_id: dsh_util::ToolCallId::new("wait-invalid"),
            name: "wait_agent".into(),
            raw_arguments: "{}".into(),
            arguments: json!({ "timeout_ms": 9_999 }),
            session_id: SessionId::new("root-wait"),
            scope: None,
            cancel: CancellationToken::new(),
            model_provider: None,
            model_name: None,
        };
        let out = tool.execute(&exec).await;
        assert!(out.is_error);
        assert!(format!("{:?}", out.content).contains("between 10000 and 3600000"));
    }

    #[test]
    fn delegation_schema_matches_upstream_required_fields_and_configured_options() {
        let tool = EnhancedDelegationTool {
            sub: SubagentService::new(&Context::root()),
            cfg: ToolSubagentConfig {
                provider: "spawn".into(),
                tool_name: "subagent".into(),
                max_depth: 2,
                model_selection: true,
                model_discovery: false,
                agent_preset: Some("reviewer".into()),
            },
            inherits_parent_context: false,
        };
        let schema = tool.schema();
        assert_eq!(schema.parameters["required"], json!(["description", "prompt"]));
        assert_eq!(schema.parameters["additionalProperties"], false);
        let properties = &schema.parameters["properties"];
        assert!(properties.get("background").is_none());
        assert!(properties.get("agent_preset").is_some());
        assert!(properties.get("provider").is_some());
        assert_eq!(properties["prompt"]["description"], "The complete, self-contained task for the subagent. It does not share this conversation's context, so include everything it needs.");
        assert!(schema.description.contains("immediately returns its name"));
        assert!(schema.description.contains("automatically delivers its completion notice"));
        assert!(schema.description.contains("Use `send_message` to steer it"));

        let fork_tool = EnhancedDelegationTool {
            sub: SubagentService::new(&Context::root()),
            cfg: ToolSubagentConfig {
                provider: "fork".into(),
                tool_name: "subagent".into(),
                max_depth: 2,
                model_selection: true,
                model_discovery: false,
                agent_preset: None,
            },
            inherits_parent_context: true,
        };
        let fork_schema = fork_tool.schema();
        assert!(fork_schema.description.contains("Changing the route can prevent provider-side reuse of the inherited conversation prefix."));
        assert_eq!(fork_schema.parameters["properties"]["prompt"]["description"], "The task for the subagent. It already sees this conversation's completed turns, so build on them freely and state only what is new.");
    }

    #[test]
    fn send_message_schema_matches_upstream_parameters() {
        let tool = EnhancedSendMessageTool {
            sub: SubagentService::new(&Context::root()),
        };
        let schema = tool.schema();
        assert_eq!(schema.parameters["required"], json!(["agent", "message"]));
        assert_eq!(schema.parameters["additionalProperties"], false);
        assert_eq!(
            schema.parameters["properties"].as_object().unwrap().keys().cloned().collect::<std::collections::BTreeSet<_>>(),
            ["agent".to_string(), "message".to_string()].into()
        );
        assert_eq!(schema.description, "Send a message to an agent. A working agent receives it at its next step; an idle agent starts a new turn with it. Returns delivery confirmation.");
    }

    #[tokio::test]
    async fn list_agents_includes_capacity_and_projects_only_contract_fields() {
        let ctx = Context::root();
        let sessions = SessionStore::new(ctx.clone());
        let sub = SubagentService::new(&ctx);
        let session_id = SessionId::new("root-list-agents");
        sessions
            .create(session_id.clone(), SessionHeaderMeta::default())
            .unwrap();
        let tool = ListAgentsTool { sub, agents: None };
        let result = tool.execute(&ToolExecution {
            call_id: dsh_util::ToolCallId::new("list-agents"),
            name: "list_agents".into(),
            raw_arguments: "{}".into(),
            arguments: json!({}),
            session_id,
            scope: None,
            cancel: CancellationToken::new(),
            model_provider: None,
            model_name: None,
        }).await;
        assert!(!result.is_error);
        let text = match result.content.into_iter().next().unwrap() {
            dsh_llm::ContentBlock::Text { text } => text,
            other => panic!("unexpected list_agents output: {other:?}"),
        };
        let value: Value = serde_json::from_str(&text).unwrap();
        assert!(value.get("running").is_some());
        assert!(value.get("limit").is_some());
        assert_eq!(value["agents"][0]["name"], ROOT_AGENT_NAME);
        assert_eq!(value["agents"][0]["status"], "inactive");
        assert_eq!(value["agents"][0].as_object().unwrap().len(), 3);
    }
}
