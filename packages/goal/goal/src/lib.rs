//! Persisted same-session goals (`goals`), `/goal` slash command (`command-goal`),
//! model tools (`tool-goal`: `get_goal`, `create_goal`, `update_goal`), and automatic
//! continuation driver (`goal-round-driver`).

use std::collections::HashMap;
use std::sync::Arc;

use dsh_agent::{AgentRegistry, AgentStatus};
use dsh_commands::{CommandDefinition, CommandInvocation, CommandResult, CommandsService};
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::{ContentBlock, MessageSource, ToolSchema, create_user_message};
use dsh_session::{
    Session, SessionEvent, SessionEventData, SessionEventNotification, SessionHeader,
    SessionStore, TurnEndReason,
};
use dsh_session_projection::{ProjectionDefinition, SessionProjectionRegistry};
use dsh_system_prompt::{PromptSection, SystemPromptService};
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use dsh_util::{SessionId, now_millis};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

pub const PROJECTION_GOAL: &str = "goal";
pub const DEFAULT_MAX_GOAL_ROUNDS: u64 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GoalPhase {
    Active,
    Paused,
    Blocked,
    Complete,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GoalActivation {
    Armed,
    Disarming,
    Disarmed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GoalBlockedReason {
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GoalView {
    pub id: String,
    pub revision: u64,
    pub objective: String,
    pub phase: GoalPhase,
    pub rounds_started: u64,
    pub max_goal_rounds: u64,
    pub activation: GoalActivation,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked_reason: Option<GoalBlockedReason>,
}

#[derive(Debug, Clone)]
pub struct GoalError {
    pub code: &'static str,
    pub message: String,
}

impl std::fmt::Display for GoalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{}] {}", self.code, self.message)
    }
}

impl std::error::Error for GoalError {}

impl GoalError {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

// ── Projection ──────────────────────────────────────────────────────────────

pub struct GoalProjection;

impl ProjectionDefinition for GoalProjection {
    fn key(&self) -> &'static str {
        PROJECTION_GOAL
    }

    fn init(&self, _header: &SessionHeader, _inherited_event_count: u64) -> Value {
        Value::Null
    }

    fn apply(&self, _state: &Value, event: &SessionEvent) -> Option<Value> {
        if let SessionEventData::GoalChange(val) = &event.payload {
            let op = val.get("operation").and_then(|v| v.as_str());
            if op == Some("clear") {
                return Some(Value::Null);
            }
            if let Some(goal) = val.get("goal") {
                return Some(goal.clone());
            }
            return Some(val.clone());
        }
        None
    }
}

// ── GoalService ─────────────────────────────────────────────────────────────

pub struct GoalService {
    ctx: Context,
    locks: RwLock<HashMap<SessionId, Arc<Mutex<()>>>>,
}

impl GoalService {
    pub fn new(ctx: &Context) -> Arc<Self> {
        if let Some(proj) = ctx.get::<SessionProjectionRegistry>() {
            let _ = proj.register(Arc::new(GoalProjection));
        }
        let svc = Arc::new(Self {
            ctx: ctx.clone(),
            locks: RwLock::new(HashMap::new()),
        });
        ctx.provide_named("goals", Arc::clone(&svc));
        svc
    }

    fn session_lock(&self, sid: &SessionId) -> Arc<Mutex<()>> {
        if let Some(l) = self.locks.read().get(sid) {
            return Arc::clone(l);
        }
        let mut w = self.locks.write();
        Arc::clone(w.entry(sid.clone()).or_insert_with(|| Arc::new(Mutex::new(()))))
    }

    pub fn get(&self, session: &Session) -> Option<GoalView> {
        if let Some(proj) = self.ctx.get::<SessionProjectionRegistry>()
            && let Some(val) = proj.state_of(session, PROJECTION_GOAL)
        {
            if val.is_null() {
                return None;
            }
            if let Ok(view) = serde_json::from_value::<GoalView>(val) {
                return Some(view);
            }
        }
        let mut current: Option<GoalView> = None;
        for ev in session.snapshot_events() {
            if let SessionEventData::GoalChange(val) = &ev.payload {
                if val.get("operation").and_then(|v| v.as_str()) == Some("clear") {
                    current = None;
                } else if let Some(g) = val.get("goal")
                    && let Ok(parsed) = serde_json::from_value::<GoalView>(g.clone())
                {
                    current = Some(parsed);
                }
            }
        }
        current
    }

    fn commit(&self, session: &Arc<Session>, op: &str, goal: Option<&GoalView>) -> Result<(), GoalError> {
        let payload = match goal {
            Some(g) => json!({
                "version": 1,
                "operation": op,
                "goal": g,
                "atMs": now_millis(),
            }),
            None => json!({
                "version": 1,
                "operation": "clear",
                "atMs": now_millis(),
            }),
        };
        session
            .append(SessionEventData::GoalChange(payload.clone()), None, None)
            .map_err(|e| GoalError::new("GOAL_STATE_CORRUPT", e.to_string()))?;
        self.ctx.emit("goal/changed", &(session.id().clone(), payload));
        Ok(())
    }

    pub fn create(
        &self,
        session: &Arc<Session>,
        objective: &str,
        max_goal_rounds: Option<u64>,
    ) -> Result<GoalView, GoalError> {
        let lock = self.session_lock(session.id());
        let _g = lock.lock();
        let trimmed = objective.trim();
        if trimmed.is_empty() {
            return Err(GoalError::new("GOAL_INVALID_EDIT", "objective must be non-empty"));
        }
        let max_rounds = max_goal_rounds.unwrap_or(DEFAULT_MAX_GOAL_ROUNDS);
        if max_rounds == 0 {
            return Err(GoalError::new("GOAL_INVALID_EDIT", "max_goal_rounds must be positive"));
        }
        if let Some(existing) = self.get(session)
            && existing.phase != GoalPhase::Complete
        {
            return Err(GoalError::new(
                "GOAL_INVALID_TRANSITION",
                "an unfinished goal already exists; edit or clear it first",
            ));
        }
        let goal = GoalView {
            id: format!("goal_{}", Uuid::new_v4()),
            revision: 1,
            objective: trimmed.to_string(),
            phase: GoalPhase::Active,
            rounds_started: 0,
            max_goal_rounds: max_rounds,
            activation: GoalActivation::Armed,
            blocked_reason: None,
        };
        self.commit(session, "create", Some(&goal))?;
        Ok(goal)
    }

    fn load_checked(&self, session: &Session, goal_id: &str, revision: u64) -> Result<GoalView, GoalError> {
        let Some(cur) = self.get(session) else {
            return Err(GoalError::new("GOAL_NOT_FOUND", "no goal is currently set"));
        };
        if cur.id != goal_id || cur.revision != revision {
            return Err(GoalError::new(
                "GOAL_REVISION_MISMATCH",
                format!(
                    "expected goal {}:{} but found {}:{}",
                    cur.id, cur.revision, goal_id, revision
                ),
            ));
        }
        Ok(cur)
    }

    pub fn edit(
        &self,
        session: &Arc<Session>,
        goal_id: &str,
        revision: u64,
        objective: Option<&str>,
        max_goal_rounds: Option<u64>,
    ) -> Result<GoalView, GoalError> {
        let lock = self.session_lock(session.id());
        let _g = lock.lock();
        let mut goal = self.load_checked(session, goal_id, revision)?;
        if let Some(obj) = objective {
            let trimmed = obj.trim();
            if trimmed.is_empty() {
                return Err(GoalError::new("GOAL_INVALID_EDIT", "objective cannot be empty"));
            }
            goal.objective = trimmed.to_string();
        }
        if let Some(max) = max_goal_rounds {
            if max == 0 {
                return Err(GoalError::new("GOAL_INVALID_EDIT", "max_goal_rounds must be positive"));
            }
            goal.max_goal_rounds = max;
        }
        goal.revision += 1;
        self.commit(session, "edit", Some(&goal))?;
        Ok(goal)
    }

    pub fn pause(&self, session: &Arc<Session>, goal_id: &str, revision: u64) -> Result<GoalView, GoalError> {
        let lock = self.session_lock(session.id());
        let _g = lock.lock();
        let mut goal = self.load_checked(session, goal_id, revision)?;
        if goal.phase == GoalPhase::Complete {
            return Err(GoalError::new("GOAL_INVALID_TRANSITION", "cannot pause a completed goal"));
        }
        goal.phase = GoalPhase::Paused;
        goal.activation = GoalActivation::Disarmed;
        goal.revision += 1;
        self.commit(session, "pause", Some(&goal))?;
        Ok(goal)
    }

    pub fn resume(&self, session: &Arc<Session>, goal_id: &str, revision: u64) -> Result<GoalView, GoalError> {
        let lock = self.session_lock(session.id());
        let _g = lock.lock();
        let mut goal = self.load_checked(session, goal_id, revision)?;
        if goal.phase == GoalPhase::Complete {
            return Err(GoalError::new("GOAL_INVALID_TRANSITION", "cannot resume a completed goal"));
        }
        goal.phase = GoalPhase::Active;
        goal.activation = GoalActivation::Armed;
        goal.blocked_reason = None;
        goal.revision += 1;
        self.commit(session, "resume", Some(&goal))?;
        Ok(goal)
    }

    pub fn complete(&self, session: &Arc<Session>, goal_id: &str, revision: u64) -> Result<GoalView, GoalError> {
        let lock = self.session_lock(session.id());
        let _g = lock.lock();
        let mut goal = self.load_checked(session, goal_id, revision)?;
        goal.phase = GoalPhase::Complete;
        goal.activation = GoalActivation::Disarmed;
        goal.blocked_reason = None;
        goal.revision += 1;
        self.commit(session, "complete", Some(&goal))?;
        Ok(goal)
    }

    pub fn block(
        &self,
        session: &Arc<Session>,
        goal_id: &str,
        revision: u64,
        code: &str,
        message: &str,
    ) -> Result<GoalView, GoalError> {
        let lock = self.session_lock(session.id());
        let _g = lock.lock();
        let mut goal = self.load_checked(session, goal_id, revision)?;
        goal.phase = GoalPhase::Blocked;
        goal.activation = GoalActivation::Disarmed;
        goal.blocked_reason = Some(GoalBlockedReason {
            code: code.to_string(),
            message: message.to_string(),
        });
        goal.revision += 1;
        self.commit(session, "block", Some(&goal))?;
        Ok(goal)
    }

    pub fn clear(&self, session: &Arc<Session>, goal_id: &str, revision: u64) -> Result<(), GoalError> {
        let lock = self.session_lock(session.id());
        let _g = lock.lock();
        let _ = self.load_checked(session, goal_id, revision)?;
        self.commit(session, "clear", None)?;
        Ok(())
    }

    pub fn admit_round(&self, session: &Arc<Session>, goal_id: &str, revision: u64) -> Result<GoalView, GoalError> {
        let lock = self.session_lock(session.id());
        let _g = lock.lock();
        let mut goal = self.load_checked(session, goal_id, revision)?;
        if goal.phase != GoalPhase::Active || goal.activation != GoalActivation::Armed {
            return Err(GoalError::new(
                "GOAL_INVALID_TRANSITION",
                "goal is not active/armed for round admission",
            ));
        }
        if goal.rounds_started >= goal.max_goal_rounds {
            goal.phase = GoalPhase::Blocked;
            goal.activation = GoalActivation::Disarmed;
            goal.blocked_reason = Some(GoalBlockedReason {
                code: "max-rounds-reached".into(),
                message: format!("Reached max_goal_rounds ({})", goal.max_goal_rounds),
            });
            goal.revision += 1;
            self.commit(session, "block", Some(&goal))?;
            return Err(GoalError::new("GOAL_INVALID_TRANSITION", "max goal rounds reached"));
        }
        goal.rounds_started += 1;
        goal.revision += 1;
        self.commit(session, "admit_round", Some(&goal))?;
        Ok(goal)
    }
}

pub struct GoalPlugin;

impl Plugin for GoalPlugin {
    fn name(&self) -> &'static str {
        "goal"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            GoalService::new(ctx);
            Ok(())
        })
    }
}

// ── CommandGoalPlugin (`/goal`) ─────────────────────────────────────────────

const GOAL_CMD_USAGE: &str = "Usage: /goal [<objective>|clear|edit <objective>|pause|resume]";

pub struct CommandGoalPlugin;

impl Plugin for CommandGoalPlugin {
    fn name(&self) -> &'static str {
        "command-goal"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cmds = ctx
                .get::<CommandsService>()
                .ok_or_else(|| anyhow::anyhow!("command-goal requires commands service"))?;
            let goals = ctx
                .get::<GoalService>()
                .unwrap_or_else(|| GoalService::new(ctx));
            let d = cmds.register(
                ctx,
                CommandDefinition {
                    definition_id: Some("command:goal".into()),
                    name: "goal".into(),
                    description: "Set or view the goal for a long-running task".into(),
                    input_hint: Some("[<objective>|clear|edit <objective>|pause|resume]".into()),
                    record_input: false,
                    handler: Arc::new(move |inv| {
                        let g = Arc::clone(&goals);
                        Box::pin(async move { execute_goal_cmd(&g, inv) })
                    }),
                },
            )?;
            ctx.fiber().add_disposer(d);
            Ok(())
        })
    }
}

fn execute_goal_cmd(goals: &GoalService, inv: CommandInvocation) -> CommandResult {
    let input = inv.raw_input.trim();
    let session = inv.agent.session();
    let current = goals.get(session);
    if input.is_empty() {
        return match current {
            None => CommandResult::ok(format!("No goal is currently set.\n{GOAL_CMD_USAGE}")),
            Some(g) => render_goal_cmd("Goal", &g),
        };
    }
    let lower = input.to_ascii_lowercase();
    if lower == "clear" {
        return match current {
            None => CommandResult::ok("No goal to clear."),
            Some(g) => match goals.clear(session, &g.id, g.revision) {
                Ok(()) => CommandResult::ok("Goal cleared."),
                Err(e) => CommandResult::err(e.to_string()),
            },
        };
    }
    if lower == "pause" {
        return match current {
            None => CommandResult::err(format!("No goal is currently set; /goal pause requires one. {GOAL_CMD_USAGE}")),
            Some(g) => match goals.pause(session, &g.id, g.revision) {
                Ok(updated) => render_goal_cmd("Goal paused", &updated),
                Err(e) => CommandResult::err(e.to_string()),
            },
        };
    }
    if lower == "resume" {
        return match current {
            None => CommandResult::err(format!("No goal is currently set; /goal resume requires one. {GOAL_CMD_USAGE}")),
            Some(g) => match goals.resume(session, &g.id, g.revision) {
                Ok(updated) => render_goal_cmd("Goal resumed", &updated),
                Err(e) => CommandResult::err(e.to_string()),
            },
        };
    }
    if lower == "edit" {
        return CommandResult::err(format!("Goal editing requires a replacement objective.\n{GOAL_CMD_USAGE}"));
    }
    if input.len() > 4
        && input[..4].eq_ignore_ascii_case("edit")
        && input.as_bytes()[4].is_ascii_whitespace()
    {
        let next_obj = input[4..].trim();
        return match current {
            None => CommandResult::err(format!("No goal is currently set; /goal edit requires one. {GOAL_CMD_USAGE}")),
            Some(g) if g.phase == GoalPhase::Complete => {
                match goals.create(session, next_obj, None) {
                    Ok(created) => {
                        submit_goal_attachments(&inv);
                        render_goal_cmd("Goal created", &created)
                    }
                    Err(e) => CommandResult::err(e.to_string()),
                }
            }
            Some(g) => match goals.edit(session, &g.id, g.revision, Some(next_obj), None) {
                Ok(edited) => {
                    submit_goal_attachments(&inv);
                    render_goal_cmd("Goal updated", &edited)
                }
                Err(e) => CommandResult::err(e.to_string()),
            },
        };
    }

    if let Some(g) = current
        && g.phase != GoalPhase::Complete
    {
        return CommandResult::err(
            "A goal is already set. Use /goal edit <objective> to change it or /goal clear before replacing it.",
        );
    }
    match goals.create(session, input, None) {
        Ok(created) => {
            submit_goal_attachments(&inv);
            render_goal_cmd("Goal created", &created)
        }
        Err(e) => CommandResult::err(e.to_string()),
    }
}

fn submit_goal_attachments(inv: &CommandInvocation) {
    if inv.attachments.is_empty() {
        return;
    }
    let mut blocks = inv.attachments.clone();
    blocks.push(ContentBlock::Text {
        text: "Reference attachments for the goal objective.".into(),
    });
    inv.agent
        .followup(create_user_message(blocks, MessageSource::User));
}

fn render_goal_cmd(title: &str, g: &GoalView) -> CommandResult {
    let mut lines = vec![
        title.to_string(),
        format!("Status: {}", serde_json::to_string(&g.phase).unwrap_or_default().trim_matches('"')),
    ];
    if let Some(ref b) = g.blocked_reason {
        lines.push(format!("Blocker: {}: {}", b.code, b.message));
    }
    lines.push(format!("Objective: {}", g.objective));
    lines.push(format!("Rounds: {}/{}", g.rounds_started, g.max_goal_rounds));
    lines.push(format!(
        "Activation: {}",
        serde_json::to_string(&g.activation).unwrap_or_default().trim_matches('"')
    ));
    CommandResult::ok(lines.join("\n"))
}

// ── ToolGoalPlugin (`get_goal`, `create_goal`, `update_goal`) ───────────────

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolGoalConfig {
    #[serde(default = "default_blocked_after")]
    pub blocked_after_consecutive_rounds: u64,
}

fn default_blocked_after() -> u64 {
    3
}

impl Default for ToolGoalConfig {
    fn default() -> Self {
        Self {
            blocked_after_consecutive_rounds: 3,
        }
    }
}

pub struct ToolGoalPlugin;

impl Plugin for ToolGoalPlugin {
    fn name(&self) -> &'static str {
        "tool-goal"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["tools"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: ToolGoalConfig = if config.is_null() {
                ToolGoalConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            let tools = ctx
                .get::<ToolsService>()
                .ok_or_else(|| anyhow::anyhow!("tool-goal requires tools service"))?;
            let goals = ctx
                .get::<GoalService>()
                .unwrap_or_else(|| GoalService::new(ctx));

            let disposers = vec![
                tools.register(Arc::new(GetGoalTool {
                    ctx: ctx.clone(),
                    goals: Arc::clone(&goals),
                })),
                tools.register(Arc::new(CreateGoalTool {
                    ctx: ctx.clone(),
                    goals: Arc::clone(&goals),
                })),
                tools.register(Arc::new(UpdateGoalTool {
                    ctx: ctx.clone(),
                    goals,
                    cfg,
                })),
            ];
            ctx.effect(move || {
                for d in disposers {
                    d.dispose();
                }
            });

            if let Some(sp) = ctx.get::<SystemPromptService>() {
                sp.add_section(
                    ctx,
                    PromptSection {
                        name: "tool:goal".into(),
                        order: dsh_system_prompt::section_orders::TOOL_GOAL,
                        text: "create_goal may infer goal intent from a direct human request in any language. After session resume or fork, an active goal is disarmed: when a human asks to continue or resume in any wording or language, use update_goal action resume to rearm it. Mark complete only when the objective is actually achieved. Mark blocked only after the same blocking condition persists for at least 3 consecutive goal rounds, and report that concrete condition in blocked_reason; difficulty, uncertainty, or useful remaining work is not blocked."
                            .into(),
                    },
                );
            }
            Ok(())
        })
    }
}

fn resolve_non_subagent_session(ctx: &Context, session_id: &SessionId) -> Result<Arc<Session>, String> {
    let store = ctx
        .get::<SessionStore>()
        .ok_or_else(|| "session store unavailable".to_string())?;
    let session = store
        .get(session_id)
        .ok_or_else(|| format!("unknown session {session_id}"))?;
    if session.header().origin.as_deref() == Some("subagent") {
        return Err("subagent sessions cannot manage parent session goals".into());
    }
    Ok(session)
}

fn has_human_message_in_open_turn(session: &Session) -> bool {
    let events = session.snapshot_events();
    let mut start_idx = 0usize;
    for (idx, ev) in events.iter().enumerate().rev() {
        if matches!(ev.payload, SessionEventData::TurnStart { .. }) {
            start_idx = idx;
            break;
        }
    }
    events[start_idx..].iter().any(|ev| {
        matches!(
            &ev.payload,
            SessionEventData::UserMessage(u) if u.source.is_user()
        )
    })
}

fn render_goal_tool_json(goal: Option<&GoalView>) -> Value {
    match goal {
        None => json!({ "goal": Value::Null }),
        Some(g) => json!({
            "goal": {
                "id": g.id,
                "revision": g.revision,
                "objective": g.objective,
                "phase": g.phase,
                "roundsStarted": g.rounds_started,
                "maxGoalRounds": g.max_goal_rounds,
                "blockedReason": g.blocked_reason,
            },
            "activation": g.activation,
        }),
    }
}

struct GetGoalTool {
    ctx: Context,
    goals: Arc<GoalService>,
}

impl ToolDefinition for GetGoalTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "get_goal".into(),
            description: "Read the current session goal, including the id and revision that update_goal requires.".into(),
            parameters: json!({ "type": "object", "properties": {} }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let session = match resolve_non_subagent_session(&self.ctx, &exec.session_id) {
                Ok(s) => s,
                Err(msg) => return ToolExecutionResult::err_text(exec.call_id.clone(), msg),
            };
            let view = self.goals.get(&session);
            ToolExecutionResult::ok_text(
                exec.call_id.clone(),
                serde_json::to_string_pretty(&render_goal_tool_json(view.as_ref()))
                    .unwrap_or_default(),
            )
        })
    }
}

struct CreateGoalTool {
    ctx: Context,
    goals: Arc<GoalService>,
}

impl ToolDefinition for CreateGoalTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "create_goal".into(),
            description: "Create a persisted goal that keeps this session working across automatic continuation rounds. Use it when the direct human request is a long-running objective, even if the user did not say \"goal\"; not for single-turn work.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "objective": { "type": "string" },
                    "max_goal_rounds": { "type": "integer", "minimum": 1 }
                },
                "required": ["objective"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let session = match resolve_non_subagent_session(&self.ctx, &exec.session_id) {
                Ok(s) => s,
                Err(msg) => return ToolExecutionResult::err_text(exec.call_id.clone(), msg),
            };
            if !has_human_message_in_open_turn(&session) {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "[GOAL_TOOL_AUTHORITY_REQUIRED] create_goal requires a direct human request in the current turn.",
                );
            }
            let Some(objective) = exec.arguments.get("objective").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(exec.call_id.clone(), "objective is required");
            };
            let max_rounds = exec.arguments.get("max_goal_rounds").and_then(|v| v.as_u64());
            match self.goals.create(&session, objective, max_rounds) {
                Ok(g) => ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    serde_json::to_string_pretty(&render_goal_tool_json(Some(&g))).unwrap_or_default(),
                ),
                Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
            }
        })
    }
}

struct UpdateGoalTool {
    ctx: Context,
    goals: Arc<GoalService>,
    cfg: ToolGoalConfig,
}

impl ToolDefinition for UpdateGoalTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "update_goal".into(),
            description: "Update the current goal (edit, pause, resume, complete, or blocked).".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "goal_id": { "type": "string" },
                    "revision": { "type": "integer", "minimum": 1 },
                    "action": { "type": "string", "enum": ["edit", "pause", "resume", "complete", "blocked"] },
                    "objective": { "type": "string" },
                    "max_goal_rounds": { "type": "integer", "minimum": 1 },
                    "blocked_reason": { "type": "string" }
                },
                "required": ["goal_id", "revision", "action"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let session = match resolve_non_subagent_session(&self.ctx, &exec.session_id) {
                Ok(s) => s,
                Err(msg) => return ToolExecutionResult::err_text(exec.call_id.clone(), msg),
            };
            let Some(goal_id) = exec.arguments.get("goal_id").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(exec.call_id.clone(), "goal_id is required");
            };
            let Some(revision) = exec.arguments.get("revision").and_then(|v| v.as_u64()) else {
                return ToolExecutionResult::err_text(exec.call_id.clone(), "revision is required");
            };
            let Some(action) = exec.arguments.get("action").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(exec.call_id.clone(), "action is required");
            };

            let res = match action {
                "edit" => {
                    if !has_human_message_in_open_turn(&session) {
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            "[GOAL_TOOL_AUTHORITY_REQUIRED] edit requires direct human input.",
                        );
                    }
                    let obj = exec.arguments.get("objective").and_then(|v| v.as_str());
                    let max = exec.arguments.get("max_goal_rounds").and_then(|v| v.as_u64());
                    self.goals.edit(&session, goal_id, revision, obj, max)
                }
                "pause" => {
                    if !has_human_message_in_open_turn(&session) {
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            "[GOAL_TOOL_AUTHORITY_REQUIRED] pause requires direct human input.",
                        );
                    }
                    self.goals.pause(&session, goal_id, revision)
                }
                "resume" => {
                    if !has_human_message_in_open_turn(&session) {
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            "[GOAL_TOOL_AUTHORITY_REQUIRED] resume requires direct human input.",
                        );
                    }
                    if let Some(cur) = self.goals.get(&session)
                        && cur.id == goal_id
                        && cur.revision == revision
                        && cur.phase == GoalPhase::Paused
                    {
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            "[GOAL_TOOL_RESUME_PAUSED] the model cannot resume a paused goal; the user must resume it",
                        );
                    }
                    self.goals.resume(&session, goal_id, revision)
                }
                "complete" => self.goals.complete(&session, goal_id, revision),
                "blocked" => {
                    let Some(reason) = exec
                        .arguments
                        .get("blocked_reason")
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    else {
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            "[GOAL_TOOL_INVALID_UPDATE] blocked_reason is required with action blocked",
                        );
                    };
                    if let Some(cur) = self.goals.get(&session)
                        && cur.rounds_started < self.cfg.blocked_after_consecutive_rounds
                    {
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            format!(
                                "[GOAL_TOOL_BLOCK_THRESHOLD] blocked requires at least {} consecutive goal rounds; current round is {}",
                                self.cfg.blocked_after_consecutive_rounds, cur.rounds_started
                            ),
                        );
                    }
                    self.goals
                        .block(&session, goal_id, revision, "model-reported", reason)
                }
                other => {
                    return ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        format!("unknown update_goal action {other:?}"),
                    );
                }
            };

            match res {
                Ok(g) => ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    serde_json::to_string_pretty(&render_goal_tool_json(Some(&g))).unwrap_or_default(),
                ),
                Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
            }
        })
    }
}

// ── GoalRoundDriverPlugin ───────────────────────────────────────────────────

pub fn render_goal_round_prompt(goal: &GoalView, round: u64) -> String {
    format!(
        "<goal_round>\nObjective: {}\nRound: {}/{}\n\nContinue working toward the objective in this same session. Treat the current workspace, tool results, and durable session state as authoritative; inspect them instead of assuming earlier narration is still current. Make concrete progress and verify the result. Before claiming completion, gather evidence that the whole objective is achieved, read the current goal, and mark it complete. If work remains, leave the goal active for the next round. Follow the configured goal-tool policy before reporting a blocker.\n</goal_round>",
        serde_json::to_string(&goal.objective).unwrap_or_else(|_| goal.objective.clone()),
        round,
        goal.max_goal_rounds
    )
}

/// Automatic same-session goal continuation driver (`goal-round-driver`).
pub struct GoalRoundDriverPlugin;

impl Plugin for GoalRoundDriverPlugin {
    fn name(&self) -> &'static str {
        "goal-round-driver"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let goals = ctx
                .get::<GoalService>()
                .unwrap_or_else(|| GoalService::new(ctx));
            let ctx_c = ctx.clone();
            let d = ctx.on_emit("session/event", move |ev: &SessionEventNotification| {
                let SessionEventData::TurnEnd { reason, .. } = &ev.event.payload else {
                    return;
                };
                if !matches!(reason, TurnEndReason::Completed) {
                    return;
                }
                if ev.session.header().origin.as_deref() == Some("subagent") {
                    return;
                }
                let Some(goal) = goals.get(&ev.session) else {
                    return;
                };
                if goal.phase != GoalPhase::Active || goal.activation != GoalActivation::Armed {
                    return;
                }
                let Some(agents) = ctx_c.get::<AgentRegistry>() else {
                    return;
                };
                let Some(agent) = agents.get(ev.session.id()) else {
                    return;
                };
                if agent.status() == AgentStatus::Running {
                    return;
                }
                let session = Arc::clone(&ev.session);
                let goals_c = Arc::clone(&goals);
                tokio::spawn(async move {
                    if let Ok(admitted) =
                        goals_c.admit_round(&session, &goal.id, goal.revision)
                    {
                        let prompt = render_goal_round_prompt(&admitted, admitted.rounds_started);
                        agent.followup(create_user_message(
                            vec![ContentBlock::Text { text: prompt }],
                            MessageSource::Other("goal".into()),
                        ));
                    }
                });
            });
            ctx.fiber().add_disposer(d);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_session::SessionHeaderMeta;
    use dsh_tools::ToolsPlugin;
    use dsh_util::ToolCallId;
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn goal_tools_command_and_round_admission_work() {
        let ctx = Context::root();
        let proj = SessionProjectionRegistry::new(&ctx);
        let store = SessionStore::new(ctx.clone());
        let sid = SessionId::new("g_main");
        let sess = store.create(sid.clone(), SessionHeaderMeta::default()).unwrap();

        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        GoalPlugin.apply(&ctx, Value::Null).await.unwrap();
        ToolGoalPlugin.apply(&ctx, Value::Null).await.unwrap();

        let goals = ctx.get::<GoalService>().unwrap();
        // Open turn with human message enables create_goal.
        sess.append(SessionEventData::TurnStart { turn: 1 }, None, None)
            .unwrap();
        sess.append(
            SessionEventData::UserMessage(create_user_message(
                vec![ContentBlock::Text {
                    text: "Refactor everything cleanly".into(),
                }],
                MessageSource::User,
            )),
            Some(dsh_session::SurfaceOp::append()),
            None,
        )
        .unwrap();

        let tools = ctx.get::<ToolsService>().unwrap();
        let created = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("g1"),
                name: "create_goal".into(),
                raw_arguments: "{}".into(),
                arguments: json!({ "objective": "Refactor everything cleanly", "max_goal_rounds": 4 }),
                session_id: sid.clone(),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(!created.is_error, "{:?}", created.content);

        let cur = goals.get(&sess).unwrap();
        assert_eq!(cur.revision, 1);
        assert_eq!(cur.max_goal_rounds, 4);
        assert!(proj.state_of(&sess, PROJECTION_GOAL).is_some());

        // Block rejected before blocked_after_consecutive_rounds (3).
        let early_block = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("g2"),
                name: "update_goal".into(),
                raw_arguments: "{}".into(),
                arguments: json!({
                    "goal_id": cur.id,
                    "revision": cur.revision,
                    "action": "blocked",
                    "blocked_reason": "stuck"
                }),
                session_id: sid.clone(),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(early_block.is_error);
        assert!(format!("{:?}", early_block.content).contains("GOAL_TOOL_BLOCK_THRESHOLD"));

        // Admit rounds until round 3 -> blocked allowed -> complete!
        let g1 = goals.admit_round(&sess, &cur.id, cur.revision).unwrap();
        let g2 = goals.admit_round(&sess, &g1.id, g1.revision).unwrap();
        let g3 = goals.admit_round(&sess, &g2.id, g2.revision).unwrap();
        assert_eq!(g3.rounds_started, 3);

        let blk = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("g3"),
                name: "update_goal".into(),
                raw_arguments: "{}".into(),
                arguments: json!({
                    "goal_id": g3.id,
                    "revision": g3.revision,
                    "action": "blocked",
                    "blocked_reason": "waiting on external credential"
                }),
                session_id: sid,
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(!blk.is_error, "{:?}", blk.content);
        assert_eq!(goals.get(&sess).unwrap().phase, GoalPhase::Blocked);
    }
}
