use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dsh_agent::{AgentDefaultModelService, AgentRegistry};
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::{ContentBlock, MessageSource, ToolSchema, create_user_message};
use dsh_session::SessionStore;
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
}

impl ScheduleSpec {
    pub fn is_recurring(&self) -> bool {
        self.every_ms.is_some()
            || self.daily.is_some()
            || self.weekly.is_some()
            || self.cron.is_some()
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        let count = [
            self.after_ms.is_some(),
            self.at_ms.is_some(),
            self.every_ms.is_some(),
            self.daily.is_some(),
            self.weekly.is_some(),
            self.cron.is_some(),
        ]
        .into_iter()
        .filter(|b| *b)
        .count();
        if count != 1 {
            anyhow::bail!(
                "exactly one schedule trigger (afterMs, atMs, everyMs, daily, weekly, cron) must be set"
            );
        }
        if let Some(ms) = self.every_ms
            && ms < 1_000
        {
            anyhow::bail!("everyMs must be at least 1000ms");
        }
        if let Some(ref d) = self.daily {
            parse_hh_mm(d)?;
        }
        if let Some(ref w) = self.weekly {
            parse_weekly(w)?;
        }
        if let Some(ref c) = self.cron {
            CronExpr::parse(c)?;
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
        if let Some(ref d) = self.daily {
            let (hour, min) = parse_hh_mm(d)?;
            let expr = CronExpr::parse(&format!("{min} {hour} * * *"))?;
            return Ok(expr.next_after_ms(from_ms));
        }
        if let Some(ref w) = self.weekly {
            let (dow, hour, min) = parse_weekly(w)?;
            let expr = CronExpr::parse(&format!("{min} {hour} * * {dow}"))?;
            return Ok(expr.next_after_ms(from_ms));
        }
        if let Some(ref c) = self.cron {
            let expr = CronExpr::parse(c)?;
            return Ok(expr.next_after_ms(from_ms));
        }
        Ok(None)
    }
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
        })
    }

    pub fn create(&self, req: CreateScheduleRequest) -> anyhow::Result<ScheduleJob> {
        req.spec.validate()?;
        let now = now_millis();
        let next_run_at_ms = req.spec.next_run_after(now)?;
        let job = ScheduleJob {
            id: Uuid::new_v4().to_string(),
            name: req.name,
            session_id: req.session_id,
            prompt: req.prompt,
            spec: req.spec,
            enabled: true,
            next_run_at_ms,
            last_run_at_ms: None,
            run_count: 0,
            created_at_ms: now,
            last_error: None,
        };
        {
            let mut guard = self.jobs.lock().expect("schedule jobs lock poisoned");
            guard.insert(job.id.clone(), job.clone());
        }
        self.persist()?;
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
        if let Some(ref deliver) = self.deliver {
            for job in due {
                let text = format!("[Scheduled reminder: {}]\n{}", job.name, job.prompt);
                let res = deliver(job.session_id.clone(), text).await;
                if let Err(err) = res {
                    let mut guard = self.jobs.lock().expect("schedule jobs lock poisoned");
                    if let Some(stored) = guard.get_mut(&job.id) {
                        stored.last_error = Some(err.to_string());
                    }
                    let _ = self.persist();
                }
            }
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
            let agents = ctx
                .get::<AgentRegistry>()
                .ok_or_else(|| anyhow::anyhow!("agents registry not available"))?;
            let agent = if let Some(existing) = agents.get(&sid) {
                existing
            } else {
                let store = ctx
                    .get::<SessionStore>()
                    .ok_or_else(|| anyhow::anyhow!("session store not available"))?;
                let session = store.resume(&sid, None).await?;
                let selection = ctx
                    .get_named("agentDefaultModel")
                    .and_then(|v| v.downcast::<AgentDefaultModelService>().ok())
                    .map(|d| d.selection.clone())
                    .ok_or_else(|| anyhow::anyhow!("default model not configured"))?;
                agents.create(session, selection).await?
            };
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

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        _config: Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let storage = ctx
                .get_named("storage")
                .and_then(|v| v.downcast::<StorageJsonService>().ok())
                .or_else(|| ctx.get::<StorageJsonService>());
            let deliver = make_ctx_delivery(ctx);
            let service = Arc::new(ScheduleService::new(storage, Some(deliver))?);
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

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        _config: Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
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
                    svc: schedules.clone(),
                })),
                tools.register(Arc::new(ScheduleListTool {
                    svc: schedules.clone(),
                })),
                tools.register(Arc::new(ScheduleDeleteTool {
                    svc: schedules.clone(),
                })),
                tools.register(Arc::new(SchedulePauseTool {
                    svc: schedules.clone(),
                })),
                tools.register(Arc::new(ScheduleResumeTool {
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

struct ScheduleCreateTool {
    svc: Arc<ScheduleService>,
}

impl ToolDefinition for ScheduleCreateTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            defer_loading: None,
            name: "schedule_create".to_string(),
            description: "Schedule a one-shot or recurring prompt reminder for the current session."
                .to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "name": { "type": "string" },
                    "prompt": { "type": "string" },
                    "afterMs": { "type": "integer", "minimum": 1 },
                    "atMs": { "type": "integer", "minimum": 1 },
                    "everyMs": { "type": "integer", "minimum": 1000 },
                    "daily": { "type": "string", "description": "UTC HH:MM" },
                    "weekly": { "type": "string", "description": "UTC 'mon HH:MM' or '0-6 HH:MM'" },
                    "cron": { "type": "string", "description": "5-field UTC cron expression" }
                },
                "required": ["name", "prompt"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(name) = exec.arguments.get("name").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(exec.call_id.clone(), "name is required");
            };
            let Some(prompt) = exec.arguments.get("prompt").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(exec.call_id.clone(), "prompt is required");
            };
            let spec: ScheduleSpec = match serde_json::from_value(exec.arguments.clone()) {
                Ok(s) => s,
                Err(e) => {
                    return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string());
                }
            };
            match self.svc.create(CreateScheduleRequest {
                name: name.to_string(),
                session_id: exec.session_id.as_str().to_string(),
                prompt: prompt.to_string(),
                spec,
            }) {
                Ok(job) => ok_json(exec.call_id.clone(), &job),
                Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
            }
        })
    }
}

struct ScheduleListTool {
    svc: Arc<ScheduleService>,
}

impl ToolDefinition for ScheduleListTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            defer_loading: None,
            name: "schedule_list".to_string(),
            description: "List scheduled jobs.".to_string(),
            parameters: json!({ "type": "object", "properties": {} }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let jobs = self.svc.list(Some(exec.session_id.as_str()));
            ok_json(exec.call_id.clone(), &jobs)
        })
    }
}

struct ScheduleDeleteTool {
    svc: Arc<ScheduleService>,
}

impl ToolDefinition for ScheduleDeleteTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            defer_loading: None,
            name: "schedule_delete".to_string(),
            description: "Delete a scheduled job by id.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": { "id": { "type": "string" } },
                "required": ["id"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(id) = exec.arguments.get("id").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(exec.call_id.clone(), "id is required");
            };
            match self.svc.delete(id) {
                Ok(deleted) => ok_json(exec.call_id.clone(), &json!({ "deleted": deleted })),
                Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
            }
        })
    }
}

struct SchedulePauseTool {
    svc: Arc<ScheduleService>,
}

impl ToolDefinition for SchedulePauseTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            defer_loading: None,
            name: "schedule_pause".to_string(),
            description: "Pause a scheduled job by id.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": { "id": { "type": "string" } },
                "required": ["id"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(id) = exec.arguments.get("id").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(exec.call_id.clone(), "id is required");
            };
            match self.svc.pause(id) {
                Ok(job) => ok_json(exec.call_id.clone(), &job),
                Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
            }
        })
    }
}

struct ScheduleResumeTool {
    svc: Arc<ScheduleService>,
}

impl ToolDefinition for ScheduleResumeTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            defer_loading: None,
            name: "schedule_resume".to_string(),
            description: "Resume a paused scheduled job by id.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": { "id": { "type": "string" } },
                "required": ["id"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(id) = exec.arguments.get("id").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(exec.call_id.clone(), "id is required");
            };
            match self.svc.resume(id) {
                Ok(job) => ok_json(exec.call_id.clone(), &job),
                Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
            }
        })
    }
}

fn ok_json<T: Serialize>(call_id: ToolCallId, value: &T) -> ToolExecutionResult {
    let text = serde_json::to_string_pretty(value).unwrap_or_else(|_| "{}".to_string());
    ToolExecutionResult::ok_text(call_id, text)
}

fn parse_hh_mm(s: &str) -> anyhow::Result<(u32, u32)> {
    let (h, m) = s
        .trim()
        .split_once(':')
        .ok_or_else(|| anyhow::anyhow!("expected HH:MM, got {s}"))?;
    let hour: u32 = h.parse()?;
    let min: u32 = m.parse()?;
    if hour > 23 || min > 59 {
        anyhow::bail!("invalid HH:MM: {s}");
    }
    Ok((hour, min))
}

fn parse_weekly(s: &str) -> anyhow::Result<(u32, u32, u32)> {
    let mut parts = s.split_whitespace();
    let day = parts
        .next()
        .ok_or_else(|| anyhow::anyhow!("expected '<day> HH:MM', got {s}"))?;
    let hm = parts
        .next()
        .ok_or_else(|| anyhow::anyhow!("expected '<day> HH:MM', got {s}"))?;
    let dow = match day.to_ascii_lowercase().as_str() {
        "0" | "7" | "sun" | "sunday" => 0,
        "1" | "mon" | "monday" => 1,
        "2" | "tue" | "tuesday" => 2,
        "3" | "wed" | "wednesday" => 3,
        "4" | "thu" | "thursday" => 4,
        "5" | "fri" | "friday" => 5,
        "6" | "sat" | "saturday" => 6,
        _ => anyhow::bail!("invalid weekday: {day}"),
    };
    let (hour, min) = parse_hh_mm(hm)?;
    Ok((dow, hour, min))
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

        let future = once.next_run_at_ms.unwrap().max(recurring.next_run_at_ms.unwrap()) + 10;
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
}
