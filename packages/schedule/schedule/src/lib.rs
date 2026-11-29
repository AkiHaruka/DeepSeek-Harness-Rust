pub mod timing;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dsh_agent::{AgentDefaultModelService, AgentRegistry};
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::{ContentBlock, MessageSource, ToolSchema, create_user_message};
use dsh_session::{SessionEventData, SessionHeaderMeta, SessionStore};
use dsh_storage::StorageJsonService;
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use dsh_util::{SessionId, ToolCallId, now_millis};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const SCHEDULE_DOMAIN: &str = "schedules";

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleSpec {
    #[serde(default)]
    pub after_ms: Option<u64>,
    #[serde(default)]
    pub at_ms: Option<u64>,
    #[serde(default)]
    pub every_ms: Option<u64>,
    #[serde(default)]
    pub daily: Option<String>,
    #[serde(default)]
    pub weekly: Option<String>,
    #[serde(default)]
    pub cron: Option<String>,
    #[serde(default)]
    pub rrule: Option<String>,
    #[serde(default)]
    pub time_zone: Option<String>,
}

impl ScheduleSpec {
    pub fn is_recurring(&self) -> bool {
        if let Some(ref rr) = self.rrule
            && let Ok(parsed) = timing::validate_rrule_input(rr)
        {
            return !parsed.is_one_shot;
        }
        self.every_ms.is_some()
            || self.daily.is_some()
            || self.weekly.is_some()
            || self.cron.is_some()
    }

    pub fn effective_time_zone(&self) -> Option<String> {
        if let Some(ref tz) = self.time_zone {
            return Some(tz.clone());
        }
        if let Some(ref rr) = self.rrule
            && let Ok(parsed) = timing::validate_rrule_input(rr)
        {
            return Some(parsed.time_zone);
        }
        None
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        let count = [
            self.after_ms.is_some(),
            self.at_ms.is_some(),
            self.every_ms.is_some(),
            self.daily.is_some(),
            self.weekly.is_some(),
            self.cron.is_some(),
            self.rrule.is_some(),
        ]
        .into_iter()
        .filter(|b| *b)
        .count();
        if count != 1 {
            anyhow::bail!(
                "exactly one schedule trigger (afterMs, atMs, everyMs, daily, weekly, cron, rrule) must be set"
            );
        }
        if let Some(ref tz) = self.time_zone {
            timing::canonicalize_time_zone(tz)?;
        }
        if let Some(ms) = self.every_ms
            && ms < 1_000
        {
            anyhow::bail!("everyMs must be at least 1000ms");
        }
        if let Some(ref d) = self.daily {
            timing::parse_hh_mm_ss(d)?;
        }
        if let Some(ref w) = self.weekly {
            timing::parse_weekly_spec(w)?;
        }
        if let Some(ref c) = self.cron {
            CronExpr::parse(c)?;
        }
        if let Some(ref rr) = self.rrule {
            timing::validate_rrule_input(rr)?;
        }
        Ok(())
    }

    pub fn next_run_after(&self, from_ms: u64) -> anyhow::Result<Option<u64>> {
        if let Some(after) = self.after_ms {
            return Ok(Some(from_ms.saturating_add(after)));
        }
        if let Some(at) = self.at_ms {
            return Ok(Some(at));
        }
        if let Some(every) = self.every_ms {
            return Ok(Some(from_ms.saturating_add(every)));
        }
        let tz = self.time_zone.as_deref();
        if let Some(ref d) = self.daily {
            return Ok(Some(timing::next_daily_tz_after_ms(d, tz, from_ms)?));
        }
        if let Some(ref w) = self.weekly {
            return Ok(Some(timing::next_weekly_tz_after_ms(w, tz, from_ms)?));
        }
        if let Some(ref c) = self.cron {
            let expr = CronExpr::parse(c)?;
            return Ok(Some(timing::next_cron_tz_after_ms(&expr, tz, from_ms)?));
        }
        if let Some(ref rr) = self.rrule {
            return timing::next_rrule_after_ms(rr, from_ms);
        }
        Ok(None)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ScheduleTarget {
    Session {
        #[serde(rename = "sessionId")]
        session_id: String,
    },
    NewOnce {
        #[serde(rename = "sessionId")]
        session_id: String,
        #[serde(default)]
        cwd: Option<String>,
        #[serde(default, rename = "agentPreset")]
        agent_preset: Option<String>,
    },
    New {
        #[serde(default)]
        cwd: Option<String>,
        #[serde(default, rename = "agentPreset")]
        agent_preset: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleJob {
    pub id: String,
    pub name: String,
    pub session_id: String,
    pub prompt: String,
    pub spec: ScheduleSpec,
    pub enabled: bool,
    pub next_run_at_ms: Option<u64>,
    pub last_run_at_ms: Option<u64>,
    pub run_count: u64,
    pub created_at_ms: u64,
    pub last_error: Option<String>,
    #[serde(default)]
    pub target: Option<ScheduleTarget>,
    #[serde(default)]
    pub updated_at_ms: u64,
    #[serde(default)]
    pub last_delivery_session_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateScheduleRequest {
    pub name: String,
    pub session_id: String,
    pub prompt: String,
    pub spec: ScheduleSpec,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PersistedSchedules {
    jobs: Vec<ScheduleJob>,
}

pub type DeliveryFn =
    Arc<dyn Fn(String, String) -> BoxFuture<'static, anyhow::Result<()>> + Send + Sync>;

pub struct ScheduleService {
    jobs: Mutex<HashMap<String, ScheduleJob>>,
    storage: Option<Arc<StorageJsonService>>,
    deliver: Option<DeliveryFn>,
    ctx: Mutex<Option<Context>>,
}

impl ScheduleService {
    pub fn new(
        storage: Option<Arc<StorageJsonService>>,
        deliver: Option<DeliveryFn>,
    ) -> anyhow::Result<Self> {
        let mut jobs = HashMap::new();
        if let Some(ref st) = storage
            && let Some(persisted) = st.read_domain::<PersistedSchedules>(SCHEDULE_DOMAIN)?
        {
            for job in persisted.jobs {
                jobs.insert(job.id.clone(), job);
            }
        }
        Ok(Self {
            jobs: Mutex::new(jobs),
            storage,
            deliver,
            ctx: Mutex::new(None),
        })
    }

    pub fn attach_ctx(&self, ctx: Context) {
        *self.ctx.lock().expect("schedule ctx lock poisoned") = Some(ctx);
    }

    fn emit_session_change(&self, target_sid: &str, payload: Value) {
        if let Some(ref ctx) = *self.ctx.lock().expect("schedule ctx lock poisoned") {
            ctx.emit("schedule/changed", &());
            if let Some(store) = ctx.get::<SessionStore>()
                && let Some(session) = store.get(&SessionId::from(target_sid))
            {
                let _ = session.append(SessionEventData::ScheduleChange(payload), None, None);
            }
        }
    }

    pub fn create(&self, req: CreateScheduleRequest) -> anyhow::Result<ScheduleJob> {
        let sid = req.session_id.clone();
        self.create_with_target(
            req.name,
            req.session_id.clone(),
            req.prompt,
            req.spec,
            Some(ScheduleTarget::Session { session_id: sid }),
        )
    }

    pub fn create_with_target(
        &self,
        title: String,
        creator_session_id: String,
        prompt: String,
        spec: ScheduleSpec,
        target: Option<ScheduleTarget>,
    ) -> anyhow::Result<ScheduleJob> {
        let trimmed_title = title.trim().to_string();
        if trimmed_title.is_empty() || trimmed_title.chars().count() > timing::MAX_TITLE_LENGTH {
            anyhow::bail!(
                "title must be non-empty and at most {} characters",
                timing::MAX_TITLE_LENGTH
            );
        }
        let trimmed_prompt = prompt.trim().to_string();
        if trimmed_prompt.is_empty() {
            anyhow::bail!("prompt must be non-empty");
        }
        spec.validate()?;
        let now = now_millis();
        let next_run_at_ms = spec.next_run_after(now)?;
        if next_run_at_ms.is_none() {
            anyhow::bail!("schedule timing has no future occurrence");
        }
        let eff_sid = match &target {
            Some(ScheduleTarget::Session { session_id }) => session_id.clone(),
            Some(ScheduleTarget::NewOnce { session_id, .. }) => session_id.clone(),
            _ => creator_session_id,
        };
        let job = ScheduleJob {
            id: Uuid::new_v4().to_string(),
            name: trimmed_title,
            session_id: eff_sid,
            prompt: trimmed_prompt,
            spec,
            enabled: true,
            next_run_at_ms,
            last_run_at_ms: None,
            run_count: 0,
            created_at_ms: now,
            last_error: None,
            target,
            updated_at_ms: now,
            last_delivery_session_id: None,
        };
        {
            let mut guard = self.jobs.lock().expect("schedule jobs lock poisoned");
            guard.insert(job.id.clone(), job.clone());
        }
        self.persist()?;
        self.emit_session_change(
            &job.session_id,
            json!({ "version": 2, "operation": "create", "id": job.id }),
        );
        Ok(job)
    }

    pub fn view(&self, id: &str) -> Option<ScheduleJob> {
        self.jobs
            .lock()
            .expect("schedule jobs lock poisoned")
            .get(id)
            .cloned()
    }

    pub fn list_filtered(
        &self,
        active: Option<bool>,
        limit: usize,
        offset: usize,
    ) -> (Vec<ScheduleJob>, usize) {
        let guard = self.jobs.lock().expect("schedule jobs lock poisoned");
        let mut all: Vec<ScheduleJob> = guard
            .values()
            .filter(|j| active.is_none_or(|a| j.enabled == a))
            .cloned()
            .collect();
        all.sort_by(|a, b| {
            b.enabled
                .cmp(&a.enabled)
                .then_with(|| {
                    a.next_run_at_ms
                        .unwrap_or(u64::MAX)
                        .cmp(&b.next_run_at_ms.unwrap_or(u64::MAX))
                })
                .then_with(|| a.created_at_ms.cmp(&b.created_at_ms))
        });
        let total = all.len();
        let slice = all.into_iter().skip(offset).take(limit).collect();
        (slice, total)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn edit_task(
        &self,
        id: &str,
        title: Option<String>,
        prompt: Option<String>,
        spec: Option<ScheduleSpec>,
        target: Option<ScheduleTarget>,
        active: Option<bool>,
        expected_updated_at: Option<&str>,
    ) -> Result<ScheduleJob, (&'static str, String)> {
        let updated_job: Option<ScheduleJob>;
        {
            let mut guard = self.jobs.lock().expect("schedule jobs lock poisoned");
            let Some(job) = guard.get_mut(id) else {
                return Err(("schedule_not_found", format!("Unknown schedule id {id:?}")));
            };
            if let Some(exp) = expected_updated_at {
                let current_iso = timing::format_utc_rfc3339(if job.updated_at_ms == 0 {
                    job.created_at_ms
                } else {
                    job.updated_at_ms
                });
                if current_iso != exp {
                    return Err((
                        "schedule_conflict",
                        format!("Schedule {id:?} changed (expected {exp}, actual {current_iso})"),
                    ));
                }
            }
            if let Some(t) = title {
                let tr = t.trim().to_string();
                if tr.is_empty() || tr.chars().count() > timing::MAX_TITLE_LENGTH {
                    return Err((
                        "invalid_prompt",
                        "title must be non-empty and at most 120 characters".into(),
                    ));
                }
                job.name = tr;
            }
            if let Some(p) = prompt {
                let tr = p.trim().to_string();
                if tr.is_empty() {
                    return Err(("invalid_prompt", "prompt must be non-empty".into()));
                }
                job.prompt = tr;
            }
            if let Some(s) = spec {
                s.validate().map_err(|e| ("invalid_rule", e.to_string()))?;
                let next = s
                    .next_run_after(now_millis())
                    .map_err(|e| ("invalid_rule", e.to_string()))?;
                if next.is_none() {
                    return Err(("not_future", "schedule has no future occurrence".into()));
                }
                job.spec = s;
                job.next_run_at_ms = next;
            }
            if let Some(tg) = target {
                match &tg {
                    ScheduleTarget::Session { session_id }
                    | ScheduleTarget::NewOnce { session_id, .. } => {
                        job.session_id = session_id.clone();
                    }
                    ScheduleTarget::New { .. } => {}
                }
                job.target = Some(tg);
            }
            if let Some(act) = active {
                if act && job.next_run_at_ms.is_none() {
                    let next = job
                        .spec
                        .next_run_after(now_millis())
                        .map_err(|e| ("invalid_rule", e.to_string()))?;
                    if next.is_none() {
                        return Err((
                            "not_future",
                            "cannot resume ended schedule without a future rrule occurrence".into(),
                        ));
                    }
                    job.next_run_at_ms = next;
                }
                job.enabled = act;
            }
            job.updated_at_ms = now_millis();
            updated_job = Some(job.clone());
        }
        self.persist()
            .map_err(|e| ("internal_error", e.to_string()))?;
        let job = updated_job.expect("updated job present");
        self.emit_session_change(
            &job.session_id,
            json!({ "version": 2, "operation": "update", "id": job.id }),
        );
        Ok(job)
    }

    pub fn list(&self, session_id: Option<&str>) -> Vec<ScheduleJob> {
        let guard = self.jobs.lock().expect("schedule jobs lock poisoned");
        let mut out: Vec<ScheduleJob> = guard
            .values()
            .filter(|j| session_id.is_none_or(|sid| j.session_id == sid))
            .cloned()
            .collect();
        out.sort_by_key(|j| j.created_at_ms);
        out
    }

    pub fn delete(&self, id: &str) -> anyhow::Result<bool> {
        let removed = {
            let mut guard = self.jobs.lock().expect("schedule jobs lock poisoned");
            guard.remove(id).is_some()
        };
        if removed {
            self.persist()?;
        }
        Ok(removed)
    }

    pub fn pause(&self, id: &str) -> anyhow::Result<ScheduleJob> {
        let job = {
            let mut guard = self.jobs.lock().expect("schedule jobs lock poisoned");
            let job = guard
                .get_mut(id)
                .ok_or_else(|| anyhow::anyhow!("schedule not found: {id}"))?;
            job.enabled = false;
            job.clone()
        };
        self.persist()?;
        Ok(job)
    }

    pub fn resume(&self, id: &str) -> anyhow::Result<ScheduleJob> {
        let now = now_millis();
        let job = {
            let mut guard = self.jobs.lock().expect("schedule jobs lock poisoned");
            let job = guard
                .get_mut(id)
                .ok_or_else(|| anyhow::anyhow!("schedule not found: {id}"))?;
            job.enabled = true;
            if job.next_run_at_ms.is_none_or(|t| t <= now) {
                job.next_run_at_ms = job.spec.next_run_after(now)?;
            }
            job.clone()
        };
        self.persist()?;
        Ok(job)
    }

    pub async fn run_due_once(&self, now_ms: u64) -> usize {
        let due: Vec<ScheduleJob> = {
            let mut guard = self.jobs.lock().expect("schedule jobs lock poisoned");
            let mut due = Vec::new();
            for job in guard.values_mut() {
                if !job.enabled {
                    continue;
                }
                let Some(next) = job.next_run_at_ms else {
                    continue;
                };
                if next <= now_ms {
                    job.last_run_at_ms = Some(now_ms);
                    job.run_count += 1;
                    if job.spec.is_recurring() {
                        job.next_run_at_ms = job.spec.next_run_after(now_ms).ok().flatten();
                    } else {
                        job.next_run_at_ms = None;
                        job.enabled = false;
                    }
                    due.push(job.clone());
                }
            }
            due
        };

        if due.is_empty() {
            return 0;
        }
        let _ = self.persist();

        let count = due.len();
        for mut job in due {
            let mut deliver_sid = job.session_id.clone();
            let mut promote_new_once_to_session = false;
            let ctx_opt = self.ctx.lock().expect("schedule ctx lock poisoned").clone();
            if let Some(ref ctx) = ctx_opt
                && let Some(store) = ctx.get::<SessionStore>()
            {
                match &job.target {
                    Some(ScheduleTarget::NewOnce {
                        session_id,
                        cwd,
                        agent_preset,
                    }) => {
                        let sid = SessionId::from(session_id.clone());
                        if store.get(&sid).is_none() {
                            let _ = store.create(
                                sid,
                                SessionHeaderMeta {
                                    cwd: cwd.clone(),
                                    agent_preset: agent_preset.clone(),
                                    origin: Some("schedule".into()),
                                    ..Default::default()
                                },
                            );
                        }
                        deliver_sid = session_id.clone();
                        promote_new_once_to_session = true;
                    }
                    Some(ScheduleTarget::New { cwd, agent_preset }) => {
                        let fresh_sid = SessionId::new(format!("sched_{}", Uuid::new_v4()));
                        let _ = store.create(
                            fresh_sid.clone(),
                            SessionHeaderMeta {
                                cwd: cwd.clone(),
                                agent_preset: agent_preset.clone(),
                                origin: Some("schedule".into()),
                                ..Default::default()
                            },
                        );
                        deliver_sid = fresh_sid.as_str().to_string();
                    }
                    _ => {}
                }
            }

            if let Some(ref deliver) = self.deliver {
                let text = format!("[Scheduled reminder: {}]\n{}", job.name, job.prompt);
                let res = deliver(deliver_sid.clone(), text).await;
                let mut guard = self.jobs.lock().expect("schedule jobs lock poisoned");
                if let Some(stored) = guard.get_mut(&job.id) {
                    stored.last_delivery_session_id = Some(deliver_sid.clone());
                    if promote_new_once_to_session {
                        stored.target = Some(ScheduleTarget::Session {
                            session_id: deliver_sid.clone(),
                        });
                    }
                    if let Err(ref err) = res {
                        stored.last_error = Some(err.to_string());
                    }
                }
                drop(guard);
                let _ = self.persist();
            } else if promote_new_once_to_session {
                let mut guard = self.jobs.lock().expect("schedule jobs lock poisoned");
                if let Some(stored) = guard.get_mut(&job.id) {
                    stored.last_delivery_session_id = Some(deliver_sid.clone());
                    stored.target = Some(ScheduleTarget::Session {
                        session_id: deliver_sid.clone(),
                    });
                }
                drop(guard);
                let _ = self.persist();
            }
            let _ = &mut job;
        }
        count
    }

    fn persist(&self) -> anyhow::Result<()> {
        let Some(ref st) = self.storage else {
            return Ok(());
        };
        let jobs: Vec<ScheduleJob> = {
            let guard = self.jobs.lock().expect("schedule jobs lock poisoned");
            guard.values().cloned().collect()
        };
        st.write_domain(SCHEDULE_DOMAIN, &PersistedSchedules { jobs })
    }
}

fn make_ctx_delivery(ctx: &Context) -> DeliveryFn {
    let ctx = ctx.clone();
    Arc::new(move |session_id: String, text: String| {
        let ctx = ctx.clone();
        Box::pin(async move {
            let sid = SessionId::from(session_id);
            let ctx_fallback = ctx.clone();
            let agent = ctx
                .waterfall::<SessionId, anyhow::Result<Arc<dyn dsh_agent::Agent>>, _>(
                    "schedule/resolve-agent",
                    sid,
                    move |target_sid| {
                        Box::pin(async move {
                            let agents = ctx_fallback
                                .get::<AgentRegistry>()
                                .ok_or_else(|| anyhow::anyhow!("agents registry not available"))?;
                            if let Some(existing) = agents.get(&target_sid) {
                                return Ok(existing);
                            }
                            let store = ctx_fallback
                                .get::<SessionStore>()
                                .ok_or_else(|| anyhow::anyhow!("session store not available"))?;
                            let session = store.resume(&target_sid, None).await?;
                            let selection = ctx_fallback
                                .get_named("agentDefaultModel")
                                .and_then(|v| v.downcast::<AgentDefaultModelService>().ok())
                                .map(|d| d.selection.clone())
                                .ok_or_else(|| anyhow::anyhow!("default model not configured"))?;
                            agents.create(session, selection).await
                        })
                    },
                )
                .await?;
            let msg = create_user_message(
                vec![ContentBlock::Text { text }],
                MessageSource::Other("schedule".into()),
            );
            agent.followup(msg);
            Ok(())
        })
    })
}

pub struct SchedulePlugin;

impl Plugin for SchedulePlugin {
    fn name(&self) -> &'static str {
        "schedule"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let storage = ctx
                .get_named("storage")
                .and_then(|v| v.downcast::<StorageJsonService>().ok())
                .or_else(|| ctx.get::<StorageJsonService>());
            let deliver = make_ctx_delivery(ctx);
            let service = Arc::new(ScheduleService::new(storage, Some(deliver))?);
            service.attach_ctx(ctx.clone());
            ctx.provide_named("schedules", service.clone());

            let cancel = CancellationToken::new();
            let ticker_cancel = cancel.clone();
            let ticker_svc = service.clone();
            if tokio::runtime::Handle::try_current().is_ok() {
                tokio::spawn(async move {
                    let mut interval = tokio::time::interval(Duration::from_secs(1));
                    loop {
                        tokio::select! {
                            _ = ticker_cancel.cancelled() => break,
                            _ = interval.tick() => {
                                let _ = ticker_svc.run_due_once(now_millis()).await;
                            }
                        }
                    }
                });
            }

            ctx.effect(move || {
                cancel.cancel();
            });
            Ok(())
        })
    }
}

pub struct ToolSchedulePlugin;

impl Plugin for ToolSchedulePlugin {
    fn name(&self) -> &'static str {
        "tool-schedule"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let tools = ctx
                .get::<ToolsService>()
                .ok_or_else(|| anyhow::anyhow!("tools service not available"))?;
            let schedules = ctx
                .get_named("schedules")
                .and_then(|v| v.downcast::<ScheduleService>().ok())
                .ok_or_else(|| anyhow::anyhow!("schedules service not available"))?;

            let disposers = vec![
                tools.register(Arc::new(ScheduleCreateTool {
                    ctx: ctx.clone(),
                    svc: schedules.clone(),
                })),
                tools.register(Arc::new(ScheduleListTool {
                    ctx: ctx.clone(),
                    svc: schedules.clone(),
                })),
                tools.register(Arc::new(ScheduleViewTool {
                    ctx: ctx.clone(),
                    svc: schedules.clone(),
                })),
                tools.register(Arc::new(ScheduleEditTool {
                    ctx: ctx.clone(),
                    svc: schedules.clone(),
                })),
            ];
            ctx.effect(move || {
                for d in disposers {
                    d.dispose();
                }
            });
            Ok(())
        })
    }
}

fn ensure_schedule_allowed(ctx: &Context, session_id: &SessionId) -> Result<(), ()> {
    if let Some(store) = ctx.get::<SessionStore>()
        && let Some(session) = store.get(session_id)
    {
        let h = session.header();
        if h.origin.as_deref() == Some("subagent") || h.delegation_depth.unwrap_or(0) > 0 {
            return Err(());
        }
    }
    Ok(())
}

fn subagent_err(call_id: ToolCallId) -> ToolExecutionResult {
    ToolExecutionResult {
        call_id,
        content: vec![ContentBlock::Text {
            text: json!({
                "code": "subagent_session",
                "message": "A delegated subagent cannot use scheduled tasks."
            })
            .to_string(),
        }],
        is_error: false,
        meta: None,
        ..ToolExecutionResult::default()
    }
}

fn schedule_error(
    call_id: ToolCallId,
    code: &str,
    message: impl Into<String>,
) -> ToolExecutionResult {
    ToolExecutionResult::ok_text(
        call_id,
        serde_json::to_string(&json!({ "code": code, "message": message.into() }))
            .unwrap_or_else(|_| "{}".to_string()),
    )
}

fn parse_target_choice(
    ctx: &Context,
    session_id: &SessionId,
    choice: &str,
) -> Result<ScheduleTarget, String> {
    let (cwd, agent_preset) = ctx
        .get::<SessionStore>()
        .and_then(|s| s.get(session_id))
        .map(|s| (s.header().cwd.clone(), s.header().agent_preset.clone()))
        .unwrap_or((None, None));
    match choice {
        "this_session" => Ok(ScheduleTarget::Session {
            session_id: session_id.as_str().to_string(),
        }),
        "new_once" => Ok(ScheduleTarget::NewOnce {
            session_id: format!("sched_{}", Uuid::new_v4()),
            cwd,
            agent_preset,
        }),
        "new" => Ok(ScheduleTarget::New { cwd, agent_preset }),
        other => Err(format!(
            "Invalid target {other:?}; expected this_session, new_once, or new"
        )),
    }
}

fn render_timing(spec: &ScheduleSpec) -> Value {
    if let Some(value) = spec.after_ms {
        return json!({ "kind": "after", "afterMs": value });
    }
    if let Some(value) = spec.at_ms {
        return json!({ "kind": "at", "atMs": value });
    }
    if let Some(value) = spec.every_ms {
        return json!({ "kind": "every", "everyMs": value });
    }
    if let Some(value) = &spec.daily {
        return json!({ "kind": "daily", "daily": value });
    }
    if let Some(value) = &spec.weekly {
        return json!({ "kind": "weekly", "weekly": value });
    }
    if let Some(value) = &spec.cron {
        return json!({ "kind": "cron", "cron": value, "timeZone": spec.time_zone });
    }
    json!({ "kind": "rrule", "rrule": spec.rrule })
}

fn render_target(job: &ScheduleJob) -> Value {
    match job.target.clone().unwrap_or(ScheduleTarget::Session {
        session_id: job.session_id.clone(),
    }) {
        ScheduleTarget::Session { session_id } => {
            json!({ "kind": "session", "sessionId": session_id })
        }
        ScheduleTarget::NewOnce {
            cwd, agent_preset, ..
        } => json!({ "kind": "new_once", "create": { "cwd": cwd, "agentPreset": agent_preset } }),
        ScheduleTarget::New { cwd, agent_preset } => {
            json!({ "kind": "new", "create": { "cwd": cwd, "agentPreset": agent_preset } })
        }
    }
}

fn render_model_task(job: &ScheduleJob) -> Value {
    let next_ms = job.next_run_at_ms.unwrap_or(job.created_at_ms);
    let tz = job.spec.effective_time_zone();
    let updated_ms = if job.updated_at_ms == 0 {
        job.created_at_ms
    } else {
        job.updated_at_ms
    };
    let status = if job.enabled {
        "active"
    } else if job.next_run_at_ms.is_none() {
        "ended"
    } else {
        "paused"
    };
    let mut obj = json!({
        "id": job.id,
        "title": job.name,
        "prompt": job.prompt,
        "timing": render_timing(&job.spec),
        "target": render_target(job),
        "status": status,
        "scheduledAt": timing::format_utc_rfc3339(next_ms),
        "scheduledAtLocal": timing::format_local_rfc3339(next_ms, tz.as_deref()),
        "updatedAt": timing::format_utc_rfc3339(updated_ms),
    });
    if let Some(last_ms) = job.last_run_at_ms {
        obj["lastDelivery"] = json!({
            "scheduledAt": timing::format_utc_rfc3339(last_ms),
            "deliveredAt": timing::format_utc_rfc3339(last_ms),
            "targetSessionId": job.last_delivery_session_id.as_deref().unwrap_or(&job.session_id),
        });
    }
    obj
}

struct ScheduleCreateTool {
    ctx: Context,
    svc: Arc<ScheduleService>,
}

impl ToolDefinition for ScheduleCreateTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "schedule_create".to_string(),
            description: "Create a scheduled task. At each occurrence of rrule, prompt is delivered to the target session as a scheduled message from the user. The result includes the task id and the next occurrence as scheduledAt in UTC and scheduledAtLocal in the zone of rrule. After downtime, only the latest missed occurrence is delivered. Delivery can repeat after a crash.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "title": { "type": "string", "description": "Short task name (max 120 chars)" },
                    "prompt": { "type": "string", "description": "Instruction delivered at each occurrence" },
                    "rrule": { "type": "string", "description": "Two-line RFC 5545 DTSTART + RRULE string" },
                    "target": { "type": "string", "enum": ["this_session", "new_once", "new"] }
                },
                "required": ["title", "prompt", "rrule", "target"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            if ensure_schedule_allowed(&self.ctx, &exec.session_id).is_err() {
                return subagent_err(exec.call_id.clone());
            }
            let Some(title) = exec
                .arguments
                .get("title")
                .and_then(|v| v.as_str())
                .filter(|value| !value.trim().is_empty())
            else {
                return schedule_error(
                    exec.call_id.clone(),
                    "invalid_prompt",
                    "title must be a non-empty string",
                );
            };
            let Some(prompt) = exec.arguments.get("prompt").and_then(|v| v.as_str()) else {
                return schedule_error(
                    exec.call_id.clone(),
                    "invalid_prompt",
                    "prompt must be a non-empty string",
                );
            };
            let Some(rrule) = exec.arguments.get("rrule").and_then(|v| v.as_str()) else {
                return schedule_error(exec.call_id.clone(), "invalid_rule", "rrule is required");
            };
            let spec = ScheduleSpec {
                rrule: Some(rrule.to_string()),
                ..ScheduleSpec::default()
            };

            let target_str = exec.arguments.get("target").and_then(|v| v.as_str());
            let Some(target_str) = target_str else {
                return schedule_error(
                    exec.call_id.clone(),
                    "invalid_selector",
                    "target is required",
                );
            };
            let target = match parse_target_choice(&self.ctx, &exec.session_id, target_str) {
                Ok(t) => t,
                Err(msg) => return schedule_error(exec.call_id.clone(), "invalid_selector", msg),
            };
            match self.svc.create_with_target(
                title.to_string(),
                exec.session_id.as_str().to_string(),
                prompt.to_string(),
                spec,
                Some(target),
            ) {
                Ok(job) => ok_json(exec.call_id.clone(), &render_model_task(&job)),
                Err(_) => schedule_error(
                    exec.call_id.clone(),
                    "internal_error",
                    "The schedule operation failed.",
                ),
            }
        })
    }
}

struct ScheduleListTool {
    ctx: Context,
    svc: Arc<ScheduleService>,
}

impl ToolDefinition for ScheduleListTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "schedule_list".to_string(),
            description: "List scheduled tasks, including tasks created from other sessions. Active tasks come first, ordered by scheduledAt.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "active": { "type": "boolean" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 500 },
                    "offset": { "type": "integer", "minimum": 0 }
                }
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            if ensure_schedule_allowed(&self.ctx, &exec.session_id).is_err() {
                return subagent_err(exec.call_id.clone());
            }
            let active = exec.arguments.get("active").and_then(|v| v.as_bool());
            let limit = exec
                .arguments
                .get("limit")
                .and_then(|v| v.as_u64())
                .unwrap_or(100)
                .clamp(1, 500) as usize;
            let offset = exec
                .arguments
                .get("offset")
                .and_then(|v| v.as_u64())
                .unwrap_or(0) as usize;
            let (jobs, total) = self.svc.list_filtered(active, limit, offset);
            let items: Vec<Value> = jobs.iter().map(render_model_task).collect();
            let shown = items.len();
            ok_json(
                exec.call_id.clone(),
                &json!({
                    "items": items,
                    "shown": shown,
                    "total": total,
                    "limit": limit,
                    "offset": offset,
                }),
            )
        })
    }
}

struct ScheduleViewTool {
    ctx: Context,
    svc: Arc<ScheduleService>,
}

impl ToolDefinition for ScheduleViewTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "schedule_view".to_string(),
            description: "View one scheduled task by id.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": { "id": { "type": "string" } },
                "required": ["id"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            if ensure_schedule_allowed(&self.ctx, &exec.session_id).is_err() {
                return subagent_err(exec.call_id.clone());
            }
            let Some(id) = exec.arguments.get("id").and_then(|v| v.as_str()) else {
                return schedule_error(exec.call_id.clone(), "invalid_selector", "id is required");
            };
            match self.svc.view(id) {
                Some(job) => ok_json(exec.call_id.clone(), &render_model_task(&job)),
                None => ok_json(
                    exec.call_id.clone(),
                    &json!({ "id": id, "code": "schedule_not_found" }),
                ),
            }
        })
    }
}

struct ScheduleEditTool {
    ctx: Context,
    svc: Arc<ScheduleService>,
}

impl ToolDefinition for ScheduleEditTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "schedule_edit".to_string(),
            description: "Update, pause, resume, or delete one scheduled task by id. Deleting does not retract queued messages.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "id": { "type": "string" },
                    "action": { "type": "string", "enum": ["update", "delete"] },
                    "title": { "type": "string" },
                    "prompt": { "type": "string" },
                    "rrule": { "type": "string" },
                    "target": { "type": "string", "enum": ["this_session", "new_once", "new"] },
                    "active": { "type": "boolean" },
                    "expectedUpdatedAt": { "type": "string" }
                },
                "required": ["id", "action"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            if ensure_schedule_allowed(&self.ctx, &exec.session_id).is_err() {
                return subagent_err(exec.call_id.clone());
            }
            let Some(id) = exec.arguments.get("id").and_then(|v| v.as_str()) else {
                return schedule_error(exec.call_id.clone(), "invalid_selector", "id is required");
            };
            let Some(action) = exec.arguments.get("action").and_then(|v| v.as_str()) else {
                return schedule_error(
                    exec.call_id.clone(),
                    "invalid_selector",
                    "action is required",
                );
            };
            let expected = exec
                .arguments
                .get("expectedUpdatedAt")
                .and_then(|v| v.as_str());

            if action == "delete" {
                match self
                    .svc
                    .edit_task(id, None, None, None, None, None, expected)
                {
                    Ok(_) => match self.svc.delete(id) {
                        Ok(true) => {
                            ok_json(exec.call_id.clone(), &json!({ "id": id, "deleted": true }))
                        }
                        Ok(false) => ok_json(
                            exec.call_id.clone(),
                            &json!({ "id": id, "code": "schedule_not_found" }),
                        ),
                        Err(e) => {
                            ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string())
                        }
                    },
                    Err((code, msg))
                        if code == "schedule_conflict" || code == "schedule_not_found" =>
                    {
                        ok_json(
                            exec.call_id.clone(),
                            &json!({ "id": id, "code": code, "message": msg }),
                        )
                    }
                    Err((_, msg)) => ToolExecutionResult::err_text(exec.call_id.clone(), msg),
                }
            } else if action == "update" {
                let title = exec
                    .arguments
                    .get("title")
                    .and_then(|v| v.as_str())
                    .map(str::to_string);
                let prompt = exec
                    .arguments
                    .get("prompt")
                    .and_then(|v| v.as_str())
                    .map(str::to_string);
                let spec = exec
                    .arguments
                    .get("rrule")
                    .and_then(|v| v.as_str())
                    .map(|rr| ScheduleSpec {
                        rrule: Some(rr.to_string()),
                        ..Default::default()
                    });
                let target = match exec.arguments.get("target").and_then(|v| v.as_str()) {
                    Some(t) => match parse_target_choice(&self.ctx, &exec.session_id, t) {
                        Ok(parsed) => Some(parsed),
                        Err(msg) => {
                            return schedule_error(exec.call_id.clone(), "invalid_selector", msg);
                        }
                    },
                    None => None,
                };
                let active = exec.arguments.get("active").and_then(|v| v.as_bool());
                if title.is_none()
                    && prompt.is_none()
                    && spec.is_none()
                    && target.is_none()
                    && active.is_none()
                {
                    return schedule_error(
                        exec.call_id.clone(),
                        "invalid_selector",
                        "update requires at least one of title, prompt, rrule, target, or active.",
                    );
                }
                match self
                    .svc
                    .edit_task(id, title, prompt, spec, target, active, expected)
                {
                    Ok(job) => ok_json(exec.call_id.clone(), &render_model_task(&job)),
                    Err((code, msg)) => ok_json(
                        exec.call_id.clone(),
                        &json!({ "id": id, "code": code, "message": msg }),
                    ),
                }
            } else {
                schedule_error(
                    exec.call_id.clone(),
                    "invalid_selector",
                    format!("Unknown action {action:?}; expected update or delete"),
                )
            }
        })
    }
}

fn ok_json<T: Serialize>(call_id: ToolCallId, value: &T) -> ToolExecutionResult {
    let text = serde_json::to_string(value).unwrap_or_else(|_| "{}".to_string());
    ToolExecutionResult::ok_text(call_id, text)
}

struct CronField {
    allowed: Vec<bool>,
}

impl CronField {
    fn parse(expr: &str, min: u32, max: u32) -> anyhow::Result<Self> {
        let mut allowed = vec![false; (max + 1) as usize];
        for part in expr.split(',') {
            let (range_part, step) = if let Some((l, r)) = part.split_once('/') {
                let s: u32 = r.parse()?;
                if s == 0 {
                    anyhow::bail!("cron step cannot be 0");
                }
                (l, s)
            } else {
                (part, 1)
            };
            let (start, end) = if range_part == "*" {
                (min, max)
            } else if let Some((a, b)) = range_part.split_once('-') {
                (a.parse()?, b.parse()?)
            } else {
                let v: u32 = range_part.parse()?;
                (v, v)
            };
            if start < min || end > max || start > end {
                anyhow::bail!("cron value out of range {min}-{max}: {part}");
            }
            let mut v = start;
            while v <= end {
                allowed[v as usize] = true;
                v += step;
            }
        }
        Ok(Self { allowed })
    }

    fn matches(&self, val: u32) -> bool {
        self.allowed.get(val as usize).copied().unwrap_or(false)
    }
}

pub struct CronExpr {
    min: CronField,
    hour: CronField,
    dom: CronField,
    mon: CronField,
    dow: CronField,
}

impl CronExpr {
    pub fn parse(expr: &str) -> anyhow::Result<Self> {
        let fields: Vec<&str> = expr.split_whitespace().collect();
        if fields.len() != 5 {
            anyhow::bail!("expected 5-field cron expression, got: {expr}");
        }
        Ok(Self {
            min: CronField::parse(fields[0], 0, 59)?,
            hour: CronField::parse(fields[1], 0, 23)?,
            dom: CronField::parse(fields[2], 1, 31)?,
            mon: CronField::parse(fields[3], 1, 12)?,
            dow: CronField::parse(fields[4], 0, 6)?,
        })
    }

    pub(crate) fn matches_ymdhms(
        &self,
        month: u32,
        day: u32,
        dow: u32,
        hour: u32,
        min: u32,
    ) -> bool {
        self.min.matches(min)
            && self.hour.matches(hour)
            && self.dom.matches(day)
            && self.mon.matches(month)
            && self.dow.matches(dow)
    }

    pub fn next_after_ms(&self, from_ms: u64) -> Option<u64> {
        let start_min = (from_ms / 60_000) + 1;
        // Search up to 366 days ahead (527,040 minutes)
        for offset in 0..527_040u64 {
            let total_min = start_min + offset;
            let minute = (total_min % 60) as u32;
            let total_hours = total_min / 60;
            let hour = (total_hours % 24) as u32;
            let days = (total_hours / 24) as i64;
            let (_year, month, day) = civil_from_days(days);
            // 1970-01-01 was Thursday (dow = 4)
            let dow = ((days + 4).rem_euclid(7)) as u32;
            if self.min.matches(minute)
                && self.hour.matches(hour)
                && self.dom.matches(day)
                && self.mon.matches(month)
                && self.dow.matches(dow)
            {
                return Some(total_min * 60_000);
            }
        }
        None
    }
}

/// Howard Hinnant's civil-from-days algorithm (days since 1970-01-01).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = y + if m <= 2 { 1 } else { 0 };
    (y, m as u32, d as u32)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn one_shot_and_recurring_schedules_fire_and_persist() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = dsh_cordis::Context::root();
        let storage = StorageJsonService::new(&ctx, Some(dir.path().to_path_buf()));

        let delivered = Arc::new(AtomicUsize::new(0));
        let delivered_c = delivered.clone();
        let deliver: DeliveryFn = Arc::new(move |_sid, _text| {
            let c = delivered_c.clone();
            Box::pin(async move {
                c.fetch_add(1, Ordering::Relaxed);
                Ok(())
            })
        });

        let svc = ScheduleService::new(Some(storage.clone()), Some(deliver.clone())).unwrap();
        let once = svc
            .create(CreateScheduleRequest {
                name: "ping".to_string(),
                session_id: "s1".to_string(),
                prompt: "check".to_string(),
                spec: ScheduleSpec {
                    after_ms: Some(100),
                    ..Default::default()
                },
            })
            .unwrap();
        let recurring = svc
            .create(CreateScheduleRequest {
                name: "beat".to_string(),
                session_id: "s1".to_string(),
                prompt: "pulse".to_string(),
                spec: ScheduleSpec {
                    every_ms: Some(1_000),
                    ..Default::default()
                },
            })
            .unwrap();

        let future = once
            .next_run_at_ms
            .unwrap()
            .max(recurring.next_run_at_ms.unwrap())
            + 10;
        let fired = svc.run_due_once(future).await;
        assert_eq!(fired, 2);
        assert_eq!(delivered.load(Ordering::Relaxed), 2);

        // Reload from storage and verify state persisted
        let reloaded = ScheduleService::new(Some(storage), Some(deliver)).unwrap();
        let jobs = reloaded.list(None);
        assert_eq!(jobs.len(), 2);
        let once_reloaded = jobs.iter().find(|j| j.id == once.id).unwrap();
        assert!(!once_reloaded.enabled);
        let rec_reloaded = jobs.iter().find(|j| j.id == recurring.id).unwrap();
        assert!(rec_reloaded.enabled);
        assert_eq!(rec_reloaded.run_count, 1);
    }

    #[test]
    fn cron_parser_computes_next_run() {
        let expr = CronExpr::parse("30 14 * * *").unwrap();
        let base_ms = 0; // 1970-01-01 00:00:00 UTC
        let next = expr.next_after_ms(base_ms).unwrap();
        assert_eq!(next, (14 * 60 + 30) * 60_000);
    }

    #[tokio::test]
    async fn rrule_iana_dst_subagent_block_and_optimistic_edit_conflict_work() {
        use dsh_tools::ToolsPlugin;

        let ctx = Context::root();
        let store = SessionStore::new(ctx.clone());
        let main_sid = SessionId::new("sched_main");
        let sub_sid = SessionId::new("sched_sub");
        store
            .create(main_sid.clone(), SessionHeaderMeta::default())
            .unwrap();
        store
            .create(
                sub_sid.clone(),
                SessionHeaderMeta {
                    origin: Some("subagent".into()),
                    delegation_depth: Some(1),
                    ..Default::default()
                },
            )
            .unwrap();

        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        SchedulePlugin.apply(&ctx, Value::Null).await.unwrap();
        ToolSchedulePlugin.apply(&ctx, Value::Null).await.unwrap();

        let tools = ctx.get::<ToolsService>().unwrap();
        // Subagent cannot invoke schedule tools.
        let sub_res = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("s1"),
                name: "schedule_list".into(),
                raw_arguments: "{}".into(),
                arguments: json!({}),
                session_id: sub_sid,
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(!sub_res.is_error);
        assert!(format!("{:?}", sub_res.content).contains("subagent_session"));

        // Create RRULE schedule with IANA timezone and optimistic edit conflict check.
        let created = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("s2"),
                name: "schedule_create".into(),
                raw_arguments: "{}".into(),
                arguments: json!({
                    "title": "Daily standup check",
                    "prompt": "Summarize sprint status",
                    "rrule": "DTSTART;TZID=Asia/Shanghai:20260101T090000\nRRULE:FREQ=DAILY;INTERVAL=1",
                    "target": "new_once"
                }),
                session_id: main_sid.clone(),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(!created.is_error, "{:?}", created.content);
        let task_val: Value = serde_json::from_str(match &created.content[0] {
            ContentBlock::Text { text } => text,
            _ => panic!("expected text"),
        })
        .unwrap();
        assert_eq!(task_val["timing"]["kind"], "rrule");
        assert!(task_val.get("spec").is_none());
        let tid = task_val["id"].as_str().unwrap().to_string();
        let updated_at = task_val["updatedAt"].as_str().unwrap().to_string();

        // Stale expectedUpdatedAt yields schedule_conflict.
        let conflict = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("s3"),
                name: "schedule_edit".into(),
                raw_arguments: "{}".into(),
                arguments: json!({
                    "id": tid,
                    "action": "update",
                    "active": false,
                    "expectedUpdatedAt": "1970-01-01T00:00:00.000Z"
                }),
                session_id: main_sid.clone(),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(format!("{:?}", conflict.content).contains("schedule_conflict"));

        // Matching expectedUpdatedAt updates cleanly.
        let updated = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("s4"),
                name: "schedule_edit".into(),
                raw_arguments: "{}".into(),
                arguments: json!({
                    "id": tid,
                    "action": "update",
                    "active": false,
                    "expectedUpdatedAt": updated_at
                }),
                session_id: main_sid,
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(!updated.is_error, "{:?}", updated.content);
        assert!(format!("{:?}", updated.content).contains("paused"));
    }
}
