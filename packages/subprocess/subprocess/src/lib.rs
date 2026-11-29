//! Subprocess execution with process-tree termination, managed `DSH_*` shell
//! environment (`ctx.shellEnv`), and background job registry (`ctx.jobs` + `tool-jobs`).

pub mod capture;
pub mod job;
#[cfg(target_os = "linux")]
pub mod process_tree;

use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::pin::Pin;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::ToolSchema;
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Command;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

const MAX_JOB_BUFFER_BYTES: usize = 512 * 1024;

/// Managed shell environment (`ctx.shellEnv`).
pub struct ShellEnvService {
    vars: RwLock<HashMap<String, String>>,
}

impl ShellEnvService {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let svc = Arc::new(Self {
            vars: RwLock::new(HashMap::new()),
        });
        ctx.provide_named("shellEnv", Arc::clone(&svc));
        svc
    }

    pub fn set(&self, key: impl Into<String>, value: impl Into<String>) {
        self.vars.write().insert(key.into(), value.into());
    }

    pub fn snapshot(&self) -> HashMap<String, String> {
        self.vars.read().clone()
    }
}

/// Process-tree termination helper.
pub async fn kill_process_tree(pid: u32) {
    #[cfg(target_os = "windows")]
    {
        let _ = Command::new("taskkill")
            .args(["/PID", &pid.to_string(), "/T", "/F"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;
    }
    #[cfg(target_os = "linux")]
    {
        process_tree::terminate_process_tree(pid, Duration::from_millis(250)).await;
    }
    #[cfg(all(unix, not(target_os = "linux")))]
    {
        let _ = Command::new("kill")
            .args(["-KILL", &format!("-{pid}")])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;
    }
}

/// Subprocess spawner (`ctx.subprocess`).
pub struct SubprocessService;

impl SubprocessService {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let svc = Arc::new(Self);
        ctx.provide_named("subprocess", Arc::clone(&svc));
        svc
    }

    pub fn build_command(
        &self,
        program: &str,
        args: &[String],
        cwd: &PathBuf,
        env_overrides: &HashMap<String, String>,
    ) -> Command {
        let mut cmd = Command::new(program);
        cmd.args(args)
            .current_dir(cwd)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(unix)]
        {
            cmd.process_group(0);
        }
        for (k, v) in env_overrides {
            cmd.env(k, v);
        }
        cmd
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    Running,
    Completed,
    Killed,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct JobSummary {
    pub id: String,
    pub kind: String,
    pub command: String,
    pub cwd: String,
    pub status: JobStatus,
    pub exit_code: Option<i32>,
}

struct JobEntry {
    id: String,
    kind: String,
    command: String,
    cwd: String,
    status: Mutex<JobStatus>,
    exit_code: Mutex<Option<i32>>,
    buffer: Mutex<VecDeque<u8>>,
    read_offset: Mutex<usize>,
    total_written: Mutex<usize>,
    cancel: CancellationToken,
    done_tx: watch::Sender<bool>,
}

impl JobEntry {
    fn push_bytes(&self, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        let mut buf = self.buffer.lock();
        let mut total = self.total_written.lock();
        for &b in bytes {
            if buf.len() >= MAX_JOB_BUFFER_BYTES {
                buf.pop_front();
            }
            buf.push_back(b);
        }
        *total += bytes.len();
    }

    fn read_delta(&self) -> String {
        let buf = self.buffer.lock();
        let total = *self.total_written.lock();
        let mut cursor = self.read_offset.lock();
        let available_start = total.saturating_sub(buf.len());
        let start = (*cursor).max(available_start);
        let skip = start.saturating_sub(available_start);
        let bytes: Vec<u8> = buf.iter().skip(skip).copied().collect();
        *cursor = total;
        String::from_utf8_lossy(&bytes).into_owned()
    }

    fn snapshot_all(&self) -> String {
        let buf = self.buffer.lock();
        let bytes: Vec<u8> = buf.iter().copied().collect();
        String::from_utf8_lossy(&bytes).into_owned()
    }
}

/// Registry for foreground/background shell jobs (`ctx.jobs`).
pub struct JobsService {
    next_id: AtomicU64,
    jobs: RwLock<HashMap<String, Arc<JobEntry>>>,
}

impl JobsService {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let svc = Arc::new(Self {
            next_id: AtomicU64::new(1),
            jobs: RwLock::new(HashMap::new()),
        });
        ctx.provide_named("jobs", Arc::clone(&svc));
        svc
    }

    pub fn spawn_child(
        self: &Arc<Self>,
        kind: impl Into<String>,
        command: impl Into<String>,
        cwd: &std::path::Path,
        mut child: tokio::process::Child,
    ) -> String {
        let pid = child.id();
        let stdout = child
            .stdout
            .take()
            .map(|r| Box::pin(r) as Pin<Box<dyn AsyncRead + Send>>);
        let stderr = child
            .stderr
            .take()
            .map(|r| Box::pin(r) as Pin<Box<dyn AsyncRead + Send>>);

        let process_job = job::ProcessJob::new().ok();
        #[cfg(windows)]
        if let (Some(j), Some(h)) = (&process_job, child.raw_handle()) {
            let _ = j.assign_raw_handle(h as isize);
        }
        #[cfg(not(windows))]
        let _ = &process_job;

        let cancel_job = process_job.map(Arc::new);
        let cancel_job_kill = cancel_job.clone();
        let wait_fut: Pin<Box<dyn std::future::Future<Output = Option<i32>> + Send>> =
            Box::pin(async move {
                let code = child.wait().await.ok().and_then(|s| s.code());
                drop(cancel_job);
                code
            });

        self.spawn_managed_streams(
            kind,
            command,
            cwd,
            pid,
            stdout,
            stderr,
            wait_fut,
            Some(Box::new(move || {
                if let Some(ref j) = cancel_job_kill {
                    let _ = j.terminate(1);
                }
            })),
        )
    }

    /// Track an externally spawned process (for example via `dsh_sandbox::os::spawn_confined_command`)
    /// in the background job registry with live output capture and cancellation hooks.
    #[allow(clippy::too_many_arguments)]
    pub fn spawn_managed_streams(
        self: &Arc<Self>,
        kind: impl Into<String>,
        command: impl Into<String>,
        cwd: &std::path::Path,
        pid: Option<u32>,
        stdout: Option<Pin<Box<dyn AsyncRead + Send>>>,
        stderr: Option<Pin<Box<dyn AsyncRead + Send>>>,
        wait_fut: Pin<Box<dyn std::future::Future<Output = Option<i32>> + Send>>,
        kill_hook: Option<Box<dyn Fn() + Send + Sync>>,
    ) -> String {
        let id = format!("job_{}", self.next_id.fetch_add(1, Ordering::Relaxed));
        let cancel = CancellationToken::new();
        let (done_tx, _) = watch::channel(false);

        let entry = Arc::new(JobEntry {
            id: id.clone(),
            kind: kind.into(),
            command: command.into(),
            cwd: cwd.to_string_lossy().into_owned(),
            status: Mutex::new(JobStatus::Running),
            exit_code: Mutex::new(None),
            buffer: Mutex::new(VecDeque::new()),
            read_offset: Mutex::new(0),
            total_written: Mutex::new(0),
            cancel: cancel.clone(),
            done_tx,
        });

        self.jobs.write().insert(id.clone(), Arc::clone(&entry));

        let e_out = Arc::clone(&entry);
        let t_out = tokio::spawn(async move {
            if let Some(mut r) = stdout {
                let mut buf = [0u8; 8192];
                while let Ok(n) = r.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    e_out.push_bytes(&buf[..n]);
                }
            }
        });
        let e_err = Arc::clone(&entry);
        let t_err = tokio::spawn(async move {
            if let Some(mut r) = stderr {
                let mut buf = [0u8; 8192];
                while let Ok(n) = r.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    e_err.push_bytes(&buf[..n]);
                }
            }
        });

        tokio::spawn(async move {
            let mut wait_fut = wait_fut;
            tokio::select! {
                _ = cancel.cancelled() => {
                    if let Some(ref f) = kill_hook {
                        f();
                    }
                    if let Some(p) = pid {
                        kill_process_tree(p).await;
                    }
                    let _ = tokio::time::timeout(Duration::from_secs(2), &mut wait_fut).await;
                    let _ = t_out.await;
                    let _ = t_err.await;
                    *entry.status.lock() = JobStatus::Killed;
                    let _ = entry.done_tx.send(true);
                }
                code = &mut wait_fut => {
                    let _ = t_out.await;
                    let _ = t_err.await;
                    *entry.exit_code.lock() = code;
                    *entry.status.lock() = JobStatus::Completed;
                    let _ = entry.done_tx.send(true);
                }
            }
        });

        id
    }

    pub async fn wait_for(&self, id: &str, timeout: Duration) -> Option<JobSummary> {
        let entry = self.jobs.read().get(id).cloned()?;
        let mut rx = entry.done_tx.subscribe();
        if !*rx.borrow() {
            let _ = tokio::time::timeout(timeout, rx.changed()).await;
        }
        Some(self.summary_of(&entry))
    }

    pub fn read_delta(&self, id: &str) -> Option<(JobSummary, String)> {
        let entry = self.jobs.read().get(id).cloned()?;
        let summary = self.summary_of(&entry);
        let delta = entry.read_delta();
        Some((summary, delta))
    }

    pub fn snapshot_output(&self, id: &str) -> Option<String> {
        let entry = self.jobs.read().get(id).cloned()?;
        Some(entry.snapshot_all())
    }

    pub fn kill(&self, id: &str) -> bool {
        if let Some(entry) = self.jobs.read().get(id).cloned() {
            entry.cancel.cancel();
            true
        } else {
            false
        }
    }

    pub fn remove(&self, id: &str) -> bool {
        self.jobs.write().remove(id).is_some()
    }

    pub fn list(&self) -> Vec<JobSummary> {
        self.jobs
            .read()
            .values()
            .map(|e| self.summary_of(e))
            .collect()
    }

    fn summary_of(&self, e: &JobEntry) -> JobSummary {
        JobSummary {
            id: e.id.clone(),
            kind: e.kind.clone(),
            command: e.command.clone(),
            cwd: e.cwd.clone(),
            status: e.status.lock().clone(),
            exit_code: *e.exit_code.lock(),
        }
    }
}

pub struct SubprocessLocalPlugin;
impl Plugin for SubprocessLocalPlugin {
    fn name(&self) -> &'static str {
        "subprocess-local"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            SubprocessService::new(ctx);
            Ok(())
        })
    }
}

pub struct ShellEnvPlugin;
impl Plugin for ShellEnvPlugin {
    fn name(&self) -> &'static str {
        "shell-env"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            ShellEnvService::new(ctx);
            Ok(())
        })
    }
}

pub struct JobsLocalPlugin;
impl Plugin for JobsLocalPlugin {
    fn name(&self) -> &'static str {
        "jobs-local"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            JobsService::new(ctx);
            Ok(())
        })
    }
}

pub struct ToolJobsPlugin;
impl Plugin for ToolJobsPlugin {
    fn name(&self) -> &'static str {
        "tool-jobs"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["tools", "jobs"]
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let tools = ctx
                .get::<ToolsService>()
                .ok_or_else(|| anyhow::anyhow!("tool-jobs requires tools service"))?;
            let jobs = ctx
                .get::<JobsService>()
                .ok_or_else(|| anyhow::anyhow!("tool-jobs requires jobs service"))?;
            ctx.fiber()
                .add_disposer(tools.register(Arc::new(JobOutputTool {
                    jobs: Arc::clone(&jobs),
                })));
            ctx.fiber()
                .add_disposer(tools.register(Arc::new(JobKillTool {
                    jobs: Arc::clone(&jobs),
                })));
            ctx.fiber()
                .add_disposer(tools.register(Arc::new(JobListTool { jobs })));
            Ok(())
        })
    }
}

struct JobOutputTool {
    jobs: Arc<JobsService>,
}

impl ToolDefinition for JobOutputTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "job_output".into(),
            description:
                "Read incremental output from a background job, optionally waiting up to wait_ms."
                    .into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "job_id": { "type": "string" },
                    "wait_ms": { "type": "integer", "minimum": 0 }
                },
                "required": ["job_id"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(job_id) = exec.arguments.get("job_id").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "job_output requires `job_id`",
                );
            };
            if let Some(wait_ms) = exec.arguments.get("wait_ms").and_then(|v| v.as_u64())
                && wait_ms > 0
            {
                let _ = self
                    .jobs
                    .wait_for(job_id, Duration::from_millis(wait_ms.min(60_000)))
                    .await;
            }
            match self.jobs.read_delta(job_id) {
                Some((summary, delta)) => ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    format!(
                        "job={} status={:?} exit_code={:?}\n{}",
                        summary.id, summary.status, summary.exit_code, delta
                    ),
                ),
                None => ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    format!("Unknown job_id {job_id:?}"),
                ),
            }
        })
    }
}

struct JobKillTool {
    jobs: Arc<JobsService>,
}

impl ToolDefinition for JobKillTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "job_kill".into(),
            description: "Terminate a running background job and its process tree.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "job_id": { "type": "string" }
                },
                "required": ["job_id"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(job_id) = exec.arguments.get("job_id").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "job_kill requires `job_id`",
                );
            };
            if self.jobs.kill(job_id) {
                ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    format!("Cancellation requested for {job_id}"),
                )
            } else {
                ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    format!("Unknown job_id {job_id:?}"),
                )
            }
        })
    }
}

struct JobListTool {
    jobs: Arc<JobsService>,
}

impl ToolDefinition for JobListTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "job_list".into(),
            description: "List background shell jobs and their statuses.".into(),
            parameters: json!({
                "type": "object",
                "properties": {}
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let list = self.jobs.list();
            ToolExecutionResult::ok_text(
                exec.call_id.clone(),
                serde_json::to_string_pretty(&list).unwrap_or_else(|_| "[]".into()),
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn jobs_registry_runs_captures_output_and_completes() {
        let ctx = Context::root();
        let sub = SubprocessService::new(&ctx);
        let jobs = JobsService::new(&ctx);
        let cwd = std::env::temp_dir();

        #[cfg(target_os = "windows")]
        let (prog, args) = ("cmd", vec!["/C".into(), "echo hello_from_job".into()]);
        #[cfg(not(target_os = "windows"))]
        let (prog, args) = ("sh", vec!["-c".into(), "echo hello_from_job".into()]);

        let mut cmd = sub.build_command(prog, &args, &cwd, &HashMap::new());
        let child = cmd.spawn().unwrap();
        let id = jobs.spawn_child("test", "echo hello_from_job", &cwd, child);
        let summary = jobs.wait_for(&id, Duration::from_secs(5)).await.unwrap();
        assert_eq!(summary.status, JobStatus::Completed);
        assert_eq!(summary.exit_code, Some(0));
        let (_, delta) = jobs.read_delta(&id).unwrap();
        assert!(delta.contains("hello_from_job"), "{delta:?}");
    }

    #[tokio::test]
    async fn jobs_registry_kills_running_process_via_job_object() {
        let ctx = Context::root();
        let sub = SubprocessService::new(&ctx);
        let jobs = JobsService::new(&ctx);
        let cwd = std::env::temp_dir();

        #[cfg(target_os = "windows")]
        let (prog, args) = (
            "cmd",
            vec!["/C".into(), "ping -n 30 127.0.0.1 > NUL".into()],
        );
        #[cfg(not(target_os = "windows"))]
        let (prog, args) = ("sh", vec!["-c".into(), "sleep 30".into()]);

        let mut cmd = sub.build_command(prog, &args, &cwd, &HashMap::new());
        let child = cmd.spawn().unwrap();
        let id = jobs.spawn_child("sleep", "sleep 30", &cwd, child);
        assert!(jobs.kill(&id));
        let summary = jobs.wait_for(&id, Duration::from_secs(5)).await.unwrap();
        assert_eq!(summary.status, JobStatus::Killed);
    }
}
