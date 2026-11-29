//! Agent Teams (`agent-team`) shared task DAG, durable projection, and
//! model-facing coordination tools (`tool-agent-team`: `team_task_create`,
//! `team_task_list`, `team_task_get`, `team_task_update`).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use dsh_agent::{Agent, AgentRegistry};
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::ToolSchema;
use dsh_session::{Session, SessionEvent, SessionEventData, SessionHeader, SessionStore};
use dsh_session_projection::{ProjectionDefinition, SessionProjectionRegistry};
use dsh_subagent::{ROOT_AGENT_NAME, SubagentService};
use dsh_system_prompt::{PromptSection, SystemPromptService};
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use dsh_util::{SessionId, ToolCallId};
use indexmap::IndexMap;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Mutex;

pub const PROJECTION_TEAM: &str = "agentTeam";
pub const DEFAULT_MAX_TEAM_TASKS: usize = 200;

// ── Errors ──────────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct TeamError {
    pub code: &'static str,
    pub message: String,
}

impl TeamError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

impl std::fmt::Display for TeamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{}] {}", self.code, self.message)
    }
}

impl std::error::Error for TeamError {}

// ── Domain Types ────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TeamTaskStatus {
    Pending,
    InProgress,
    Completed,
    Deleted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TeamTaskAction {
    Claim,
    Release,
    Edit,
    SetDependencies,
    Complete,
    Reopen,
    Reassign,
    Delete,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TeamTaskSnapshot {
    pub id: String,
    pub revision: u64,
    pub subject: String,
    pub description: String,
    pub status: TeamTaskStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_name: Option<String>,
    #[serde(default)]
    pub blocked_by: Vec<String>,
    #[serde(default)]
    pub write_scopes: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TeamTaskView {
    pub id: String,
    pub revision: u64,
    pub subject: String,
    pub description: String,
    pub status: TeamTaskStatus,
    pub blocked_by: Vec<String>,
    pub write_scopes: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_name: Option<String>,
    pub ready: bool,
    pub write_scope_warnings: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TeamProjectionView {
    pub enabled: bool,
    pub tasks: Vec<TeamTaskView>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TeamProjectionState {
    inherited_event_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    enabled: Option<bool>,
    id: String,
    tasks: Vec<TeamTaskSnapshot>,
    next_task_number: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    failure: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TeamConfig {
    #[serde(default)]
    pub default_enabled: bool,
    #[serde(default = "default_max_tasks")]
    pub max_tasks: usize,
}

fn default_max_tasks() -> usize {
    DEFAULT_MAX_TEAM_TASKS
}

impl Default for TeamConfig {
    fn default() -> Self {
        Self {
            default_enabled: false,
            max_tasks: DEFAULT_MAX_TEAM_TASKS,
        }
    }
}

#[derive(Debug, Clone)]
pub struct CreateTeamTaskRequest {
    pub subject: String,
    pub description: String,
    pub blocked_by: Vec<String>,
    pub write_scopes: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct UpdateTeamTaskRequest {
    pub task_id: String,
    pub expected_revision: u64,
    pub action: TeamTaskAction,
    pub subject: Option<String>,
    pub description: Option<String>,
    pub blocked_by: Option<Vec<String>>,
    pub write_scopes: Option<Vec<String>>,
    pub owner: Option<String>,
}

// ── Graph & Validation Helpers ──────────────────────────────────────────────

fn parse_numeric_task_id(id: &str) -> Option<u64> {
    id.strip_prefix("task-")?.parse::<u64>().ok()
}

fn required_text(value: &str, field: &str, max_len: usize) -> Result<String, TeamError> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(TeamError::new(
            "TEAM_INVALID_ARGUMENT",
            format!("{field} must be non-empty"),
        ));
    }
    if trimmed.chars().count() > max_len {
        return Err(TeamError::new(
            "TEAM_INVALID_ARGUMENT",
            format!("{field} exceeds {max_len} characters"),
        ));
    }
    Ok(trimmed.to_string())
}

fn normalize_write_scope(value: &str) -> Result<String, TeamError> {
    let mut normalized = value.replace('\\', "/");
    if let Some(stripped) = normalized.strip_prefix("./") {
        normalized = stripped.to_string();
    }
    while normalized.ends_with('/') {
        normalized.pop();
    }
    let has_drive_prefix = normalized.len() >= 2
        && normalized.as_bytes()[0].is_ascii_alphabetic()
        && normalized.as_bytes()[1] == b':';
    if normalized.is_empty()
        || normalized.starts_with('/')
        || has_drive_prefix
        || normalized
            .split('/')
            .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return Err(TeamError::new(
            "TEAM_INVALID_WRITE_SCOPE",
            format!("invalid workspace-relative write scope {value:?}"),
        ));
    }
    Ok(normalized)
}

fn normalize_write_scopes(values: &[String]) -> Result<Vec<String>, TeamError> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for raw in values {
        let s = normalize_write_scope(raw)?;
        if seen.insert(s.clone()) {
            out.push(s);
        }
    }
    Ok(out)
}

fn scopes_overlap(left: &str, right: &str) -> bool {
    left == right
        || left.starts_with(&format!("{right}/"))
        || right.starts_with(&format!("{left}/"))
}

fn task_ready(tasks: &[TeamTaskSnapshot], task: &TeamTaskSnapshot) -> bool {
    task.blocked_by.iter().all(|blocker_id| {
        tasks
            .iter()
            .find(|cand| cand.id == *blocker_id)
            .is_some_and(|cand| cand.status == TeamTaskStatus::Completed)
    })
}

fn project_task_view(tasks: &[TeamTaskSnapshot], task: &TeamTaskSnapshot) -> TeamTaskView {
    let mut warnings = Vec::new();
    let mut seen_warnings = HashSet::new();
    if matches!(
        task.status,
        TeamTaskStatus::Pending | TeamTaskStatus::InProgress
    ) {
        for other in tasks {
            if other.id == task.id || other.status != TeamTaskStatus::InProgress {
                continue;
            }
            let overlaps = task
                .write_scopes
                .iter()
                .any(|l| other.write_scopes.iter().any(|r| scopes_overlap(l, r)));
            if overlaps {
                let msg = format!("write scopes overlap with {}", other.id);
                if seen_warnings.insert(msg.clone()) {
                    warnings.push(msg);
                }
            }
        }
    }
    TeamTaskView {
        id: task.id.clone(),
        revision: task.revision,
        subject: task.subject.clone(),
        description: task.description.clone(),
        status: task.status,
        blocked_by: task.blocked_by.clone(),
        write_scopes: task.write_scopes.clone(),
        owner_id: task.owner_id.clone(),
        owner_name: task.owner_name.clone(),
        ready: task.status == TeamTaskStatus::Pending && task_ready(tasks, task),
        write_scope_warnings: warnings,
    }
}

fn assert_task_graph_candidate(
    current: &[TeamTaskSnapshot],
    candidate: &TeamTaskSnapshot,
) -> Result<(), TeamError> {
    let mut tasks: IndexMap<String, TeamTaskSnapshot> =
        current.iter().map(|t| (t.id.clone(), t.clone())).collect();
    tasks.insert(candidate.id.clone(), candidate.clone());

    for task in tasks.values() {
        if task.status == TeamTaskStatus::Deleted {
            continue;
        }
        let mut seen = HashSet::new();
        for blocker_id in &task.blocked_by {
            if blocker_id == &task.id {
                return Err(TeamError::new(
                    "TEAM_TASK_DEPENDENCY_CYCLE",
                    format!("team task \"{}\" cannot block itself", task.id),
                ));
            }
            if !seen.insert(blocker_id.as_str()) {
                return Err(TeamError::new(
                    "TEAM_INVALID_ARGUMENT",
                    format!(
                        "team task \"{}\" repeats blocker \"{}\"",
                        task.id, blocker_id
                    ),
                ));
            }
            let Some(blocker) = tasks.get(blocker_id) else {
                return Err(TeamError::new(
                    "TEAM_TASK_NOT_FOUND",
                    format!(
                        "blocker task \"{}\" for \"{}\" is missing or deleted",
                        blocker_id, task.id
                    ),
                ));
            };
            if blocker.status == TeamTaskStatus::Deleted {
                return Err(TeamError::new(
                    "TEAM_TASK_NOT_FOUND",
                    format!(
                        "blocker task \"{}\" for \"{}\" is missing or deleted",
                        blocker_id, task.id
                    ),
                ));
            }
        }
    }

    let mut visiting = HashSet::new();
    let mut visited = HashSet::new();
    fn visit(
        id: &str,
        tasks: &IndexMap<String, TeamTaskSnapshot>,
        visiting: &mut HashSet<String>,
        visited: &mut HashSet<String>,
    ) -> Result<(), TeamError> {
        if visiting.contains(id) {
            return Err(TeamError::new(
                "TEAM_TASK_DEPENDENCY_CYCLE",
                format!("task dependency cycle includes \"{id}\""),
            ));
        }
        if visited.contains(id) {
            return Ok(());
        }
        let Some(task) = tasks.get(id) else {
            return Ok(());
        };
        if task.status == TeamTaskStatus::Deleted {
            return Ok(());
        }
        visiting.insert(id.to_string());
        for blocker_id in &task.blocked_by {
            visit(blocker_id, tasks, visiting, visited)?;
        }
        visiting.remove(id);
        visited.insert(id.to_string());
        Ok(())
    }

    for id in tasks.keys() {
        visit(id, &tasks, &mut visiting, &mut visited)?;
    }
    Ok(())
}

// ── Projection ──────────────────────────────────────────────────────────────

pub struct TeamProjection;

impl ProjectionDefinition for TeamProjection {
    fn key(&self) -> &'static str {
        PROJECTION_TEAM
    }

    fn init(&self, header: &SessionHeader, inherited_event_count: u64) -> Value {
        serde_json::to_value(TeamProjectionState {
            inherited_event_count,
            enabled: None,
            id: header.id.as_str().to_string(),
            tasks: Vec::new(),
            next_task_number: 1,
            failure: None,
        })
        .unwrap_or(Value::Null)
    }

    fn apply(&self, state_val: &Value, event: &SessionEvent) -> Option<Value> {
        let mut state: TeamProjectionState = serde_json::from_value(state_val.clone()).ok()?;
        match &event.payload {
            SessionEventData::TeamMode { enabled } => {
                if event.seq.as_u64() < state.inherited_event_count {
                    return None;
                }
                if state.enabled == Some(*enabled) {
                    return None;
                }
                state.enabled = Some(*enabled);
                Some(serde_json::to_value(state).ok()?)
            }
            SessionEventData::TeamTask {
                version,
                team_id,
                task,
            } => {
                if state.failure.is_some() || team_id != &state.id {
                    return None;
                }
                if *version != 2 {
                    state.failure =
                        Some(format!("unsupported Agent Teams event version {version}"));
                    return serde_json::to_value(state).ok();
                }
                let snap: TeamTaskSnapshot = match serde_json::from_value(task.clone()) {
                    Ok(s) => s,
                    Err(e) => {
                        state.failure = Some(format!(
                            "persisted Agent Teams team/task payload is invalid: {e}"
                        ));
                        return serde_json::to_value(state).ok();
                    }
                };
                if snap.owner_name.is_some() && snap.owner_id.is_none() {
                    state.failure = Some("task ownerName requires ownerId".into());
                    return serde_json::to_value(state).ok();
                }
                if let Some(pos) = state.tasks.iter().position(|t| t.id == snap.id) {
                    let prior = &state.tasks[pos];
                    if snap.revision != prior.revision + 1 {
                        state.failure = Some(format!(
                            "team task \"{}\" revision is not contiguous",
                            snap.id
                        ));
                        return serde_json::to_value(state).ok();
                    }
                    if let Err(e) = assert_task_graph_candidate(&state.tasks, &snap) {
                        state.failure = Some(e.message);
                        return serde_json::to_value(state).ok();
                    }
                    state.tasks[pos] = snap.clone();
                } else {
                    if snap.revision != 1 {
                        state.failure = Some(format!(
                            "team task \"{}\" must begin at revision 1",
                            snap.id
                        ));
                        return serde_json::to_value(state).ok();
                    }
                    if let Err(e) = assert_task_graph_candidate(&state.tasks, &snap) {
                        state.failure = Some(e.message);
                        return serde_json::to_value(state).ok();
                    }
                    state.tasks.push(snap.clone());
                }
                if let Some(n) = parse_numeric_task_id(&snap.id) {
                    state.next_task_number = state.next_task_number.max(n.saturating_add(1));
                }
                if state.enabled.is_none() {
                    state.enabled = Some(true);
                }
                Some(serde_json::to_value(state).ok()?)
            }
            _ => None,
        }
    }

    fn view(&self, state_val: &Value) -> Option<Value> {
        let state: TeamProjectionState = serde_json::from_value(state_val.clone()).ok()?;
        let view = TeamProjectionView {
            enabled: state.enabled.unwrap_or(false),
            tasks: state
                .tasks
                .iter()
                .filter(|t| t.status != TeamTaskStatus::Deleted)
                .map(|t| project_task_view(&state.tasks, t))
                .collect(),
            failure: state.failure,
        };
        serde_json::to_value(view).ok()
    }

    fn validate_view(&self, view: &Value) -> Result<(), String> {
        serde_json::from_value::<TeamProjectionView>(view.clone())
            .map(|_| ())
            .map_err(|error| error.to_string())
    }
}

// ── TeamService ─────────────────────────────────────────────────────────────

pub struct TeamService {
    ctx: Context,
    config: RwLock<TeamConfig>,
    root_locks: RwLock<HashMap<SessionId, Arc<Mutex<()>>>>,
}

impl TeamService {
    pub fn new(ctx: &Context, config: TeamConfig) -> Arc<Self> {
        let svc = Arc::new(Self {
            ctx: ctx.clone(),
            config: RwLock::new(config),
            root_locks: RwLock::new(HashMap::new()),
        });
        if let Some(proj) = ctx.get::<SessionProjectionRegistry>() {
            let _ = proj.register(Arc::new(TeamProjection));
        }
        ctx.provide_named("teams", Arc::clone(&svc));
        svc
    }

    fn root_lock(&self, root_id: &SessionId) -> Arc<Mutex<()>> {
        let mut map = self.root_locks.write();
        Arc::clone(
            map.entry(root_id.clone())
                .or_insert_with(|| Arc::new(Mutex::new(()))),
        )
    }

    fn resolve_root_id(&self, session_id: &SessionId) -> SessionId {
        if let Some(sub) = self.ctx.get::<SubagentService>() {
            return sub.root_of(session_id);
        }
        session_id.clone()
    }

    fn resolve_root_session(
        &self,
        caller_session_id: &SessionId,
    ) -> Result<(SessionId, Arc<Session>), TeamError> {
        let root_id = self.resolve_root_id(caller_session_id);
        let store = self
            .ctx
            .get::<SessionStore>()
            .ok_or_else(|| TeamError::new("TEAM_UNAVAILABLE", "session store unavailable"))?;
        let sess = store
            .get(&root_id)
            .ok_or_else(|| TeamError::new("TEAM_UNAVAILABLE", "Team Lead session is not loaded"))?;
        Ok((root_id, sess))
    }

    fn read_state(&self, root_session: &Session) -> Result<TeamProjectionState, TeamError> {
        let proj = self.ctx.get::<SessionProjectionRegistry>().ok_or_else(|| {
            TeamError::new(
                "TEAM_UNAVAILABLE",
                "session projection registry unavailable",
            )
        })?;
        let raw = proj
            .state_of(root_session, PROJECTION_TEAM)
            .ok_or_else(|| {
                TeamError::new("TEAM_UNAVAILABLE", "agentTeam projection not registered")
            })?;
        let state: TeamProjectionState = serde_json::from_value(raw).map_err(|e| {
            TeamError::new("TEAM_STATE_CORRUPT", format!("corrupt team state: {e}"))
        })?;
        if let Some(ref f) = state.failure {
            return Err(TeamError::new("TEAM_STATE_CORRUPT", f.clone()));
        }
        Ok(state)
    }

    pub fn is_enabled(&self, session_id: &SessionId) -> bool {
        let default_enabled = self.config.read().default_enabled;
        let Ok((_, root_sess)) = self.resolve_root_session(session_id) else {
            return default_enabled;
        };
        let Ok(state) = self.read_state(&root_sess) else {
            return default_enabled;
        };
        state.enabled.unwrap_or(default_enabled)
    }

    pub async fn set_enabled(
        &self,
        caller_session_id: &SessionId,
        enabled: bool,
    ) -> Result<(), TeamError> {
        let root_id = self.resolve_root_id(caller_session_id);
        if &root_id != caller_session_id {
            return Err(TeamError::new(
                "TEAM_LEAD_REQUIRED",
                "change Team mode from the root Session",
            ));
        }
        let (_, root_sess) = self.resolve_root_session(caller_session_id)?;
        let current = self.read_state(&root_sess)?;
        if current.enabled != Some(enabled) {
            root_sess
                .append(SessionEventData::TeamMode { enabled }, None, None)
                .map_err(|e| TeamError::new("TEAM_APPEND_FAILED", e.to_string()))?;
        }
        if let Some(store) = self.ctx.get::<SessionStore>() {
            store
                .flush(&root_id)
                .await
                .map_err(|e| TeamError::new("TEAM_PERSISTENCE_FAILED", e.to_string()))?;
        }
        Ok(())
    }

    fn require_enabled_state(&self, root_sess: &Session) -> Result<TeamProjectionState, TeamError> {
        let state = self.read_state(root_sess)?;
        let enabled = state
            .enabled
            .unwrap_or_else(|| self.config.read().default_enabled);
        if !enabled {
            return Err(TeamError::new(
                "TEAM_DISABLED",
                "enable Agent Teams for this Session before using the task board",
            ));
        }
        Ok(state)
    }

    fn validate_dependencies(
        &self,
        values: &[String],
        state: &TeamProjectionState,
        self_id: Option<&str>,
    ) -> Result<Vec<String>, TeamError> {
        let mut seen = HashSet::new();
        let mut out = Vec::with_capacity(values.len());
        for id in values {
            if self_id.is_some_and(|s| s == id) {
                return Err(TeamError::new(
                    "TEAM_TASK_DEPENDENCY_CYCLE",
                    "a team task cannot block itself",
                ));
            }
            if !seen.insert(id.as_str()) {
                return Err(TeamError::new(
                    "TEAM_INVALID_ARGUMENT",
                    format!("duplicate blocker \"{id}\""),
                ));
            }
            let Some(t) = state.tasks.iter().find(|t| &t.id == id) else {
                return Err(TeamError::new(
                    "TEAM_TASK_NOT_FOUND",
                    format!("blocker task \"{id}\" not found"),
                ));
            };
            if t.status == TeamTaskStatus::Deleted {
                return Err(TeamError::new(
                    "TEAM_TASK_NOT_FOUND",
                    format!("blocker task \"{id}\" not found"),
                ));
            }
            out.push(id.clone());
        }
        Ok(out)
    }

    async fn append_and_flush(
        &self,
        root_sess: &Arc<Session>,
        task: &TeamTaskSnapshot,
    ) -> Result<(), TeamError> {
        let task_val = serde_json::to_value(task)
            .map_err(|e| TeamError::new("TEAM_SERIALIZE_ERROR", e.to_string()))?;
        root_sess
            .append(
                SessionEventData::TeamTask {
                    version: 2,
                    team_id: root_sess.id().as_str().to_string(),
                    task: task_val,
                },
                None,
                None,
            )
            .map_err(|e| TeamError::new("TEAM_APPEND_FAILED", e.to_string()))?;
        if let Some(store) = self.ctx.get::<SessionStore>() {
            store.flush(root_sess.id()).await.map_err(|e| {
                TeamError::new(
                    "TEAM_TASK_PERSISTENCE_UNCONFIRMED",
                    format!(
                        "task \"{}\" revision {} is visible, but persistence was not confirmed ({}); read the task before retrying",
                        task.id, task.revision, e
                    ),
                )
            })?;
        }
        Ok(())
    }

    fn resolve_caller_display_name(&self, caller_id: &SessionId) -> String {
        if let Some(sub) = self.ctx.get::<SubagentService>() {
            return sub.member_names(caller_id).self_name;
        }
        ROOT_AGENT_NAME.to_string()
    }

    fn resolve_assignee(
        &self,
        root_id: &SessionId,
        target: &str,
    ) -> Result<(String, Option<String>), TeamError> {
        if let Some(sub) = self.ctx.get::<SubagentService>()
            && let Ok(resolved_id) = sub.resolve_name(root_id, target)
        {
            let target_root = sub.root_of(&resolved_id);
            if &target_root != root_id {
                return Err(TeamError::new(
                    "TEAM_MEMBER_NOT_FOUND",
                    format!("agent \"{target}\" is not a member of this task board's root"),
                ));
            }
            let names = sub.member_names(&resolved_id);
            let owner_name = if names.self_name == resolved_id.as_str() {
                None
            } else {
                Some(names.self_name)
            };
            return Ok((resolved_id.as_str().to_string(), owner_name));
        }
        if target == root_id.as_str() || target == ROOT_AGENT_NAME {
            return Ok((root_id.as_str().to_string(), Some(ROOT_AGENT_NAME.into())));
        }
        Err(TeamError::new(
            "TEAM_MEMBER_NOT_FOUND",
            format!("agent \"{target}\" is not a continuable member of this task board's root"),
        ))
    }

    pub async fn create_task(
        &self,
        caller_session_id: &SessionId,
        req: CreateTeamTaskRequest,
    ) -> Result<TeamTaskView, TeamError> {
        let (root_id, root_sess) = self.resolve_root_session(caller_session_id)?;
        let lock = self.root_lock(&root_id);
        let _guard = lock.lock().await;

        let state = self.require_enabled_state(&root_sess)?;
        let active_count = state
            .tasks
            .iter()
            .filter(|t| t.status != TeamTaskStatus::Deleted)
            .count();
        let max_tasks = self.config.read().max_tasks;
        if active_count >= max_tasks {
            return Err(TeamError::new(
                "TEAM_TASK_LIMIT",
                format!("Team task limit {max_tasks} reached"),
            ));
        }
        let id = format!("task-{}", state.next_task_number);
        if state.tasks.iter().any(|t| t.id == id) {
            return Err(TeamError::new(
                "TEAM_TASK_LIMIT",
                "Team task id space exhausted",
            ));
        }

        let task = TeamTaskSnapshot {
            id,
            revision: 1,
            subject: required_text(&req.subject, "subject", 200)?,
            description: required_text(&req.description, "description", 16_384)?,
            status: TeamTaskStatus::Pending,
            owner_id: None,
            owner_name: None,
            blocked_by: self.validate_dependencies(&req.blocked_by, &state, None)?,
            write_scopes: normalize_write_scopes(&req.write_scopes)?,
        };
        assert_task_graph_candidate(&state.tasks, &task)?;
        self.append_and_flush(&root_sess, &task).await?;
        Ok(project_task_view(&state.tasks, &task))
    }

    pub fn get_task(
        &self,
        caller_session_id: &SessionId,
        task_id: &str,
    ) -> Result<TeamTaskView, TeamError> {
        let (_, root_sess) = self.resolve_root_session(caller_session_id)?;
        let state = self.require_enabled_state(&root_sess)?;
        let task = state
            .tasks
            .iter()
            .find(|t| t.id == task_id)
            .ok_or_else(|| {
                TeamError::new(
                    "TEAM_TASK_NOT_FOUND",
                    format!("team task \"{task_id}\" not found"),
                )
            })?;
        Ok(project_task_view(&state.tasks, task))
    }

    pub fn list_tasks(
        &self,
        caller_session_id: &SessionId,
    ) -> Result<Vec<TeamTaskView>, TeamError> {
        let (_, root_sess) = self.resolve_root_session(caller_session_id)?;
        let state = self.require_enabled_state(&root_sess)?;
        Ok(state
            .tasks
            .iter()
            .filter(|t| t.status != TeamTaskStatus::Deleted)
            .map(|t| project_task_view(&state.tasks, t))
            .collect())
    }

    pub async fn update_task(
        &self,
        caller_session_id: &SessionId,
        req: UpdateTeamTaskRequest,
    ) -> Result<TeamTaskView, TeamError> {
        let (root_id, root_sess) = self.resolve_root_session(caller_session_id)?;
        let lock = self.root_lock(&root_id);
        let _guard = lock.lock().await;

        let state = self.require_enabled_state(&root_sess)?;
        let current = state
            .tasks
            .iter()
            .find(|t| t.id == req.task_id)
            .ok_or_else(|| {
                TeamError::new(
                    "TEAM_TASK_NOT_FOUND",
                    format!("team task \"{}\" not found", req.task_id),
                )
            })?
            .clone();
        if current.revision != req.expected_revision {
            return Err(TeamError::new(
                "TEAM_TASK_STALE_REVISION",
                format!(
                    "stale team task \"{}\" revision {}; current revision is {}",
                    current.id, req.expected_revision, current.revision
                ),
            ));
        }
        if current.status == TeamTaskStatus::Deleted {
            return Err(TeamError::new(
                "TEAM_TASK_DELETED",
                format!("team task \"{}\" is deleted", current.id),
            ));
        }

        let is_lead = caller_session_id == &root_id;
        let is_owner = current
            .owner_id
            .as_deref()
            .is_some_and(|o| o == caller_session_id.as_str());
        let authorize_owner = || -> Result<(), TeamError> {
            if !is_lead && !is_owner {
                return Err(TeamError::new(
                    "TEAM_TASK_UNAUTHORIZED",
                    "task mutation requires its owner or Team Lead",
                ));
            }
            Ok(())
        };

        let mut next = current.clone();
        match req.action {
            TeamTaskAction::Claim => {
                if current
                    .owner_id
                    .as_deref()
                    .is_some_and(|o| o != caller_session_id.as_str())
                {
                    return Err(TeamError::new(
                        "TEAM_TASK_ALREADY_CLAIMED",
                        format!("team task \"{}\" is owned by another member", current.id),
                    ));
                }
                if current.status != TeamTaskStatus::Pending {
                    return Err(TeamError::new(
                        "TEAM_TASK_BLOCKED",
                        format!(
                            "team task \"{}\" is {:?}; claim requires pending",
                            current.id, current.status
                        ),
                    ));
                }
                if !task_ready(&state.tasks, &current) {
                    return Err(TeamError::new(
                        "TEAM_TASK_BLOCKED",
                        format!(
                            "team task \"{}\" has unfinished dependencies; complete them before claiming",
                            current.id
                        ),
                    ));
                }
                let caller_name = self.resolve_caller_display_name(caller_session_id);
                next.status = TeamTaskStatus::InProgress;
                next.owner_id = Some(caller_session_id.as_str().to_string());
                next.owner_name = if caller_name == caller_session_id.as_str() {
                    None
                } else {
                    Some(caller_name)
                };
            }
            TeamTaskAction::Release => {
                authorize_owner()?;
                if current.status != TeamTaskStatus::InProgress {
                    return Err(TeamError::new(
                        "TEAM_TASK_INVALID_TRANSITION",
                        "only an in-progress task can be released",
                    ));
                }
                next.status = TeamTaskStatus::Pending;
                next.owner_id = None;
                next.owner_name = None;
            }
            TeamTaskAction::Edit => {
                authorize_owner()?;
                if req.subject.is_none() && req.description.is_none() && req.write_scopes.is_none()
                {
                    return Err(TeamError::new(
                        "TEAM_INVALID_ARGUMENT",
                        "task edit requires subject, description, or write_scopes",
                    ));
                }
                if let Some(ref s) = req.subject {
                    next.subject = required_text(s, "subject", 200)?;
                }
                if let Some(ref d) = req.description {
                    next.description = required_text(d, "description", 16_384)?;
                }
                if let Some(ref ws) = req.write_scopes {
                    next.write_scopes = normalize_write_scopes(ws)?;
                }
            }
            TeamTaskAction::SetDependencies => {
                authorize_owner()?;
                let Some(ref deps) = req.blocked_by else {
                    return Err(TeamError::new(
                        "TEAM_INVALID_ARGUMENT",
                        "set_dependencies requires blocked_by",
                    ));
                };
                next.blocked_by = self.validate_dependencies(deps, &state, Some(&current.id))?;
            }
            TeamTaskAction::Complete => {
                authorize_owner()?;
                if current.status != TeamTaskStatus::InProgress {
                    return Err(TeamError::new(
                        "TEAM_TASK_INVALID_TRANSITION",
                        "only an in-progress task can complete",
                    ));
                }
                next.status = TeamTaskStatus::Completed;
            }
            TeamTaskAction::Reopen => {
                authorize_owner()?;
                if current.status != TeamTaskStatus::Completed {
                    return Err(TeamError::new(
                        "TEAM_TASK_INVALID_TRANSITION",
                        "only a completed task can reopen",
                    ));
                }
                next.status = TeamTaskStatus::Pending;
                next.owner_id = None;
                next.owner_name = None;
            }
            TeamTaskAction::Reassign => {
                if !is_lead {
                    return Err(TeamError::new(
                        "TEAM_LEAD_REQUIRED",
                        "only the Team Lead can reassign tasks",
                    ));
                }
                if !matches!(
                    current.status,
                    TeamTaskStatus::Pending | TeamTaskStatus::InProgress
                ) {
                    return Err(TeamError::new(
                        "TEAM_TASK_INVALID_TRANSITION",
                        "only a pending or in-progress task can be reassigned",
                    ));
                }
                match req.owner {
                    None => {
                        next.status = TeamTaskStatus::Pending;
                        next.owner_id = None;
                        next.owner_name = None;
                    }
                    Some(ref target) => {
                        if !task_ready(&state.tasks, &current) {
                            return Err(TeamError::new(
                                "TEAM_TASK_BLOCKED",
                                format!("team task \"{}\" is blocked", current.id),
                            ));
                        }
                        let (owner_id, owner_name) = self.resolve_assignee(&root_id, target)?;
                        next.status = TeamTaskStatus::InProgress;
                        next.owner_id = Some(owner_id);
                        next.owner_name = owner_name;
                    }
                }
            }
            TeamTaskAction::Delete => {
                authorize_owner()?;
                if let Some(dep) = state.tasks.iter().find(|t| {
                    t.status != TeamTaskStatus::Deleted
                        && t.id != current.id
                        && t.blocked_by.iter().any(|b| b == &current.id)
                }) {
                    return Err(TeamError::new(
                        "TEAM_TASK_HAS_DEPENDENTS",
                        format!("team task \"{}\" still blocks \"{}\"", current.id, dep.id),
                    ));
                }
                next.status = TeamTaskStatus::Deleted;
            }
        }

        next.revision = current.revision + 1;
        assert_task_graph_candidate(&state.tasks, &next)?;
        self.append_and_flush(&root_sess, &next).await?;
        Ok(project_task_view(&state.tasks, &next))
    }
}

// ── Plugins & Tools ─────────────────────────────────────────────────────────

fn model_task(view: &TeamTaskView) -> Value {
    let mut value = serde_json::to_value(view).unwrap_or(Value::Null);
    if let Some(object) = value.as_object_mut() {
        object.remove("ownerId");
        let owner = object.remove("ownerName").unwrap_or(Value::Null);
        if !owner.is_null() {
            object.insert("owner".into(), owner);
        }
    }
    value
}

fn ok_task_json(call_id: ToolCallId, value: &Value) -> ToolExecutionResult {
    ToolExecutionResult::ok_text(call_id, serde_json::to_string(value).unwrap_or_default())
}

pub struct TeamPlugin;

impl Plugin for TeamPlugin {
    fn name(&self) -> &'static str {
        "agent-team"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: TeamConfig = if config.is_null() {
                TeamConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            TeamService::new(ctx, cfg);
            Ok(())
        })
    }
}

pub struct ToolAgentTeamPlugin;

impl Plugin for ToolAgentTeamPlugin {
    fn name(&self) -> &'static str {
        "tool-agent-team"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["tools", "teams"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let tools = ctx
                .get::<ToolsService>()
                .ok_or_else(|| anyhow::anyhow!("tool-agent-team requires tools service"))?;
            let teams = ctx
                .get::<TeamService>()
                .ok_or_else(|| anyhow::anyhow!("tool-agent-team requires agent-team service"))?;

            if let Some(prompt) = ctx.get::<SystemPromptService>() {
                let teams_p = Arc::clone(&teams);
                let d = prompt.add_context(
                    ctx,
                    "team:board",
                    58,
                    move |session_id| {
                        if !teams_p.is_enabled(session_id) {
                            return None;
                        }
                        Some(format!(
                            "Agent Teams shared task board is ENABLED for this session tree. \
                             Use `team_task_create`, `team_task_list`, `team_task_get`, and `team_task_update` \
                             with optimistic `expected_revision` to coordinate work and avoid overlapping `write_scopes`. \
                             Root agent `{ROOT_AGENT_NAME}` acts as Team Lead for `reassign`."
                        ))
                    },
                );
                ctx.fiber().add_disposer(d);

                let d2 = prompt.add_section(
                    ctx,
                    PromptSection {
                        name: "team:policy".into(),
                        order: dsh_system_prompt::section_orders::TEAM_POLICY,
                        text: "Agent Teams is available in this session.\n\nThe Team Lead and all teammates share the same working directory and filesystem. Edits are immediately visible to every member. Split write work into disjoint scopes, record expected write scopes on shared tasks, and use task dependencies when work must be ordered. Write-scope overlap is advisory, not a lock.\n\nUse the names returned by subagent, subagent_fork, or list_agents as owner when assigning or filtering shared tasks. The root can reassign tasks to itself or any continuable descendant; other agents claim ready tasks themselves. Shared-task workflow is list, get, claim with the current revision, perform the work, then complete. Task readiness never starts an owner. The root agent must wait for required teammates before giving the final answer.\n\nTask changes do not end wait_agent calls, add inbox messages, or start idle agents. Use send_message when another agent needs to act on a task.".into(),
                    },
                );
                ctx.fiber().add_disposer(d2);
            }

            let create_teams = Arc::clone(&teams);
            let list_teams = Arc::clone(&teams);
            let get_teams = Arc::clone(&teams);
            let update_teams = Arc::clone(&teams);
            let create_visibility = Arc::clone(&teams);
            let list_visibility = Arc::clone(&teams);
            let get_visibility = Arc::clone(&teams);
            let update_visibility = Arc::clone(&teams);
            let d1 = tools.register_when(
                Arc::new(TeamTaskCreateTool {
                    teams: create_teams,
                    ctx: ctx.clone(),
                }),
                move |session_id| create_visibility.is_enabled(session_id),
            );
            let d2 = tools.register_when(
                Arc::new(TeamTaskListTool { teams: list_teams }),
                move |session_id| list_visibility.is_enabled(session_id),
            );
            let d3 = tools.register_when(
                Arc::new(TeamTaskGetTool { teams: get_teams }),
                move |session_id| get_visibility.is_enabled(session_id),
            );
            let d4 = tools.register_when(
                Arc::new(TeamTaskUpdateTool {
                    teams: update_teams,
                }),
                move |session_id| update_visibility.is_enabled(session_id),
            );
            ctx.fiber().add_disposer(d1);
            ctx.fiber().add_disposer(d2);
            ctx.fiber().add_disposer(d3);
            ctx.fiber().add_disposer(d4);
            Ok(())
        })
    }
}

struct TeamTaskCreateTool {
    teams: Arc<TeamService>,
    ctx: Context,
}

#[derive(Deserialize)]
struct CreateTaskArgs {
    subject: String,
    description: String,
    #[serde(default, alias = "blockedBy")]
    blocked_by: Vec<String>,
    #[serde(default, alias = "writeScopes")]
    write_scopes: Vec<String>,
}

impl ToolDefinition for TeamTaskCreateTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "team_task_create".into(),
            description: "Create one unowned pending task on the shared Team task board.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "subject": { "type": "string", "description": "Short task title (max 200 chars)." },
                    "description": { "type": "string", "description": "Detailed task specification." },
                    "blocked_by": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Optional prerequisite task ids."
                    },
                    "write_scopes": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Optional workspace-relative path prefixes touched by this task."
                    }
                },
                "required": ["subject", "description"],
                "additionalProperties": false
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Ok(args) = serde_json::from_value::<CreateTaskArgs>(exec.arguments.clone()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "invalid team_task_create arguments",
                );
            };
            // Ensure caller exists in AgentRegistry if present, else fall back to session_id.
            let _ = self
                .ctx
                .get::<AgentRegistry>()
                .and_then(|r| r.get(&exec.session_id))
                .as_ref()
                .map(|a: &Arc<dyn Agent>| a.id().clone());
            match self
                .teams
                .create_task(
                    &exec.session_id,
                    CreateTeamTaskRequest {
                        subject: args.subject,
                        description: args.description,
                        blocked_by: args.blocked_by,
                        write_scopes: args.write_scopes,
                    },
                )
                .await
            {
                Ok(view) => ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    serde_json::to_string(&model_task(&view)).unwrap_or_default(),
                ),
                Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
            }
        })
    }
}

struct TeamTaskListTool {
    teams: Arc<TeamService>,
}

impl ToolDefinition for TeamTaskListTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "team_task_list".into(),
            description: "List shared tasks, including readiness, owner, revision, blockers, and write-scope warnings.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "status": { "type": "string", "enum": ["pending", "in_progress", "completed"], "description": "Optional exact status filter." },
                    "owner": { "type": "string", "description": "Optional owner agent name filter; cannot be combined with unowned." },
                    "unowned": { "type": "boolean", "description": "Filter tasks by whether they have no owner; cannot be combined with owner." },
                    "ready": { "type": "boolean", "description": "Optional readiness filter." },
                    "cursor": { "type": "integer", "description": "Zero-based result offset. Defaults to 0." },
                    "limit": { "type": "integer", "description": "Number of rows, 1 through 100. Defaults to 50." }
                },
                "additionalProperties": false
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            if exec.arguments.get("owner").is_some() && exec.arguments.get("unowned").is_some() {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "owner and unowned filters cannot be combined",
                );
            }
            let cursor = exec
                .arguments
                .get("cursor")
                .and_then(|v| v.as_u64())
                .unwrap_or(0) as usize;
            let limit = exec
                .arguments
                .get("limit")
                .and_then(|v| v.as_u64())
                .unwrap_or(50) as usize;
            if !(1..=100).contains(&limit) {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "limit must be an integer from 1 through 100",
                );
            }
            let status = exec.arguments.get("status").and_then(|v| v.as_str());
            let owner = exec.arguments.get("owner").and_then(|v| v.as_str());
            let unowned = exec.arguments.get("unowned").and_then(|v| v.as_bool());
            let ready = exec.arguments.get("ready").and_then(|v| v.as_bool());
            let tasks = match self.teams.list_tasks(&exec.session_id) {
                Ok(tasks) => tasks,
                Err(error) => {
                    return ToolExecutionResult::err_text(exec.call_id.clone(), error.to_string());
                }
            };
            let filtered = tasks
                .into_iter()
                .filter(|task| {
                    (status.is_none()
                        || matches!(
                            (status, &task.status),
                            (Some("pending"), TeamTaskStatus::Pending)
                                | (Some("in_progress"), TeamTaskStatus::InProgress)
                                | (Some("completed"), TeamTaskStatus::Completed)
                        ))
                        && (owner.is_none() || task.owner_name.as_deref() == owner)
                        && (unowned.is_none() || task.owner_id.is_none() == unowned.unwrap())
                        && (ready.is_none() || task.ready == ready.unwrap())
                })
                .collect::<Vec<_>>();
            let page = filtered
                .iter()
                .skip(cursor)
                .take(limit)
                .map(model_task)
                .collect::<Vec<_>>();
            let mut value = json!({ "tasks": page });
            if cursor + limit < filtered.len() {
                value["nextCursor"] = json!(cursor + limit);
            }
            ok_task_json(exec.call_id.clone(), &value)
        })
    }
}

struct TeamTaskGetTool {
    teams: Arc<TeamService>,
}

#[derive(Deserialize)]
struct GetTaskArgs {
    #[serde(alias = "taskId")]
    task_id: String,
}

impl ToolDefinition for TeamTaskGetTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "team_task_get".into(),
            description:
                "Read the complete latest value of one shared task before changing or executing it."
                    .into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "task_id": { "type": "string" }
                },
                "required": ["task_id"],
                "additionalProperties": false
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Ok(args) = serde_json::from_value::<GetTaskArgs>(exec.arguments.clone()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "invalid team_task_get arguments",
                );
            };
            match self.teams.get_task(&exec.session_id, &args.task_id) {
                Ok(view) => ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    serde_json::to_string(&model_task(&view)).unwrap_or_default(),
                ),
                Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
            }
        })
    }
}

struct TeamTaskUpdateTool {
    teams: Arc<TeamService>,
}

#[derive(Deserialize)]
struct UpdateTaskArgs {
    #[serde(alias = "taskId")]
    task_id: String,
    #[serde(alias = "expectedRevision")]
    expected_revision: u64,
    action: TeamTaskAction,
    #[serde(default)]
    subject: Option<String>,
    #[serde(default)]
    description: Option<String>,
    #[serde(default, alias = "blockedBy")]
    blocked_by: Option<Vec<String>>,
    #[serde(default, alias = "writeScopes")]
    write_scopes: Option<Vec<String>>,
    #[serde(default)]
    owner: Option<String>,
}

impl ToolDefinition for TeamTaskUpdateTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "team_task_update".into(),
            description: "Compare-and-set transition on a shared team task (claim, release, edit, set_dependencies, complete, reopen, reassign, delete)."
                .into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "task_id": { "type": "string" },
                    "expected_revision": { "type": "integer", "minimum": 1 },
                    "action": {
                        "type": "string",
                        "enum": ["claim", "release", "edit", "set_dependencies", "complete", "reopen", "reassign", "delete"]
                    },
                    "subject": { "type": "string" },
                    "description": { "type": "string" },
                    "blocked_by": { "type": "array", "items": { "type": "string" } },
                    "write_scopes": { "type": "array", "items": { "type": "string" } },
                    "owner": { "type": "string" }
                },
                "required": ["task_id", "expected_revision", "action"],
                "additionalProperties": false
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Ok(args) = serde_json::from_value::<UpdateTaskArgs>(exec.arguments.clone()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "invalid team_task_update arguments",
                );
            };
            match self
                .teams
                .update_task(
                    &exec.session_id,
                    UpdateTeamTaskRequest {
                        task_id: args.task_id,
                        expected_revision: args.expected_revision,
                        action: args.action,
                        subject: args.subject,
                        description: args.description,
                        blocked_by: args.blocked_by,
                        write_scopes: args.write_scopes,
                        owner: args.owner,
                    },
                )
                .await
            {
                Ok(view) => ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    serde_json::to_string(&model_task(&view)).unwrap_or_default(),
                ),
                Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_session::SessionHeaderMeta;
    use dsh_session_projection::SessionProjectionPlugin;
    use dsh_subagent::SubagentPlugin;
    use dsh_tools::ToolsPlugin;
    use dsh_util::ToolCallId;
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn team_dag_cas_write_scope_warnings_and_cycle_rejection() {
        let ctx = Context::root();
        let store = SessionStore::new(ctx.clone());
        SessionProjectionPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        SubagentPlugin.apply(&ctx, Value::Null).await.unwrap();
        TeamPlugin
            .apply(&ctx, json!({ "defaultEnabled": false, "maxTasks": 50 }))
            .await
            .unwrap();
        ToolAgentTeamPlugin.apply(&ctx, Value::Null).await.unwrap();

        let sid = SessionId::new("lead-1");
        let sess = store
            .create(sid.clone(), SessionHeaderMeta::default())
            .unwrap();
        let teams = ctx.get::<TeamService>().unwrap();
        let tools = ctx.get::<ToolsService>().unwrap();

        let team_visible = |session_id: &SessionId| {
            tools
                .schemas_for_session(session_id)
                .iter()
                .any(|schema| schema.name.starts_with("team_task_"))
        };
        let other_sid = SessionId::new("lead-2");
        store
            .create(other_sid.clone(), SessionHeaderMeta::default())
            .unwrap();
        assert!(!team_visible(&sid));
        assert!(!team_visible(&other_sid));
        teams.set_enabled(&sid, true).await.unwrap();
        assert!(team_visible(&sid));
        assert!(!team_visible(&other_sid));
        teams.set_enabled(&other_sid, true).await.unwrap();
        assert!(team_visible(&sid));
        assert!(team_visible(&other_sid));
        teams.set_enabled(&sid, false).await.unwrap();
        assert!(!team_visible(&sid));
        assert!(team_visible(&other_sid));

        let disabled_res = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("c0"),
                name: "team_task_list".into(),
                raw_arguments: "{}".into(),
                arguments: json!({}),
                session_id: sid.clone(),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(disabled_res.is_error);
        let disabled_txt = dsh_llm::extract_text_content(&disabled_res.content, "\n", false);
        assert!(disabled_txt.contains("Unknown tool"), "{disabled_txt}");

        teams.set_enabled(&other_sid, false).await.unwrap();
        assert!(!team_visible(&sid));
        assert!(!team_visible(&other_sid));
        teams.set_enabled(&sid, true).await.unwrap();
        assert!(team_visible(&sid));
        let t1 = teams
            .create_task(
                &sid,
                CreateTeamTaskRequest {
                    subject: "Build core parser".into(),
                    description: "Parse manifest files".into(),
                    blocked_by: vec![],
                    write_scopes: vec!["./crates/parser/".into()],
                },
            )
            .await
            .unwrap();
        assert_eq!(t1.id, "task-1");
        assert!(t1.ready);

        let t2 = teams
            .create_task(
                &sid,
                CreateTeamTaskRequest {
                    subject: "Add unit tests".into(),
                    description: "Test parser errors".into(),
                    blocked_by: vec!["task-1".into()],
                    write_scopes: vec!["crates/parser/tests".into()],
                },
            )
            .await
            .unwrap();
        assert_eq!(t2.id, "task-2");
        assert!(!t2.ready);

        // Cannot claim t2 while blocked by t1.
        let blocked_claim = teams
            .update_task(
                &sid,
                UpdateTeamTaskRequest {
                    task_id: "task-2".into(),
                    expected_revision: 1,
                    action: TeamTaskAction::Claim,
                    subject: None,
                    description: None,
                    blocked_by: None,
                    write_scopes: None,
                    owner: None,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(blocked_claim.code, "TEAM_TASK_BLOCKED");

        // Claim t1 -> in_progress -> complete t1 -> t2 becomes ready.
        let t1_c = teams
            .update_task(
                &sid,
                UpdateTeamTaskRequest {
                    task_id: "task-1".into(),
                    expected_revision: 1,
                    action: TeamTaskAction::Claim,
                    subject: None,
                    description: None,
                    blocked_by: None,
                    write_scopes: None,
                    owner: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(t1_c.revision, 2);

        // Stale revision rejected cleanly.
        let stale = teams
            .update_task(
                &sid,
                UpdateTeamTaskRequest {
                    task_id: "task-1".into(),
                    expected_revision: 1,
                    action: TeamTaskAction::Complete,
                    subject: None,
                    description: None,
                    blocked_by: None,
                    write_scopes: None,
                    owner: None,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(stale.code, "TEAM_TASK_STALE_REVISION");

        // While task-1 is in_progress on crates/parser, listing task-2 warns about overlap.
        let list = teams.list_tasks(&sid).unwrap();
        assert_eq!(list.len(), 2);
        assert!(
            list[1]
                .write_scope_warnings
                .iter()
                .any(|w| w.contains("task-1"))
        );

        // Cycle rejection: trying to make task-1 blocked_by task-2 while task-2 is blocked_by task-1.
        let cycle = teams
            .update_task(
                &sid,
                UpdateTeamTaskRequest {
                    task_id: "task-1".into(),
                    expected_revision: 2,
                    action: TeamTaskAction::SetDependencies,
                    subject: None,
                    description: None,
                    blocked_by: Some(vec!["task-2".into()]),
                    write_scopes: None,
                    owner: None,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(cycle.code, "TEAM_TASK_DEPENDENCY_CYCLE");

        // Complete task-1, now task-2 is ready via projection too.
        teams
            .update_task(
                &sid,
                UpdateTeamTaskRequest {
                    task_id: "task-1".into(),
                    expected_revision: 2,
                    action: TeamTaskAction::Complete,
                    subject: None,
                    description: None,
                    blocked_by: None,
                    write_scopes: None,
                    owner: None,
                },
            )
            .await
            .unwrap();

        let t2_after = teams.get_task(&sid, "task-2").unwrap();
        assert!(t2_after.ready);

        let proj = ctx.get::<SessionProjectionRegistry>().unwrap();
        let proj_view = proj
            .view_of(&sess, PROJECTION_TEAM)
            .expect("team projection view validation")
            .expect("team projection view registered");
        assert_eq!(proj_view["enabled"], Value::Bool(true));
        assert_eq!(proj_view["tasks"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn model_task_hides_owner_id_and_exposes_owner_name() {
        let view = TeamTaskView {
            id: "task-1".into(),
            revision: 1,
            subject: "Task".into(),
            description: "Details".into(),
            status: TeamTaskStatus::Pending,
            blocked_by: vec![],
            write_scopes: vec![],
            owner_id: Some("agent-1".into()),
            owner_name: Some("worker".into()),
            ready: true,
            write_scope_warnings: vec![],
        };
        let value = model_task(&view);
        assert!(value.get("ownerId").is_none());
        assert!(value.get("ownerName").is_none());
        assert_eq!(value["owner"], "worker");
    }
}
