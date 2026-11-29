#![forbid(unsafe_code)]
//! Git worktree session isolation (`WorktreeService`, `enter_worktree`, `exit_worktree`),
//! sanitized `GIT_NO_LAZY_FETCH=1` execution, `"worktree/created"` & `"worktree/entered"`
//! event recording, and conservative archive reclamation with `git status --porcelain` guard.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::ToolSchema;
use dsh_session::{SessionEventData, SessionStore};
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use dsh_util::SessionId;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::process::Command;

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeConfig {
    #[serde(default = "default_pool_dir")]
    pub directory: String,
    #[serde(default)]
    pub retain_on_archive: bool,
}

fn default_pool_dir() -> String {
    ".dsh/worktrees".to_string()
}

impl Default for WorktreeConfig {
    fn default() -> Self {
        Self {
            directory: default_pool_dir(),
            retain_on_archive: false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorktreeErrorCode {
    NotFound,
    NotGitRepo,
    GitFailed,
    AlreadyExists,
    InvalidState,
}

#[derive(Debug, Clone)]
pub struct WorktreeError {
    pub code: WorktreeErrorCode,
    pub message: String,
}

impl std::fmt::Display for WorktreeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for WorktreeError {}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeRecord {
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_commit: Option<String>,
    pub repository_root: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArchiveOutcome {
    Removed,
    RetainedPolicy,
    RetainedDirty,
    NotTracked,
}

/// Run a confined Git subprocess clearing inheritance hooks & disabling interactive/lazy network fetches.
pub async fn run_confined_git(dir: &Path, args: &[&str]) -> Result<(i32, String, String), WorktreeError> {
    let mut cmd = Command::new("git");
    cmd.args(args)
        .current_dir(dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_NO_LAZY_FETCH", "1")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .env_remove("GIT_OBJECT_DIRECTORY")
        .kill_on_drop(true);

    let out = cmd.output().await.map_err(|e| WorktreeError {
        code: WorktreeErrorCode::GitFailed,
        message: format!("git spawn failed: {e}"),
    })?;
    Ok((
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    ))
}

#[derive(Clone)]
struct SessionWorktreeBinding {
    record: WorktreeRecord,
    active: bool,
}

pub struct WorktreeService {
    ctx: Context,
    cfg: RwLock<WorktreeConfig>,
    bindings: RwLock<HashMap<SessionId, SessionWorktreeBinding>>,
    fallback_cwd: PathBuf,
}

impl WorktreeService {
    pub fn new(ctx: Context, cfg: WorktreeConfig) -> Arc<Self> {
        let fallback_cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
        Arc::new(Self {
            ctx,
            cfg: RwLock::new(cfg),
            bindings: RwLock::new(HashMap::new()),
            fallback_cwd,
        })
    }

    pub fn set_retain_on_archive(&self, retain: bool) {
        self.cfg.write().retain_on_archive = retain;
    }

    pub fn current_workdir(&self, session_id: &SessionId) -> Option<PathBuf> {
        let guard = self.bindings.read();
        let b = guard.get(session_id)?;
        if b.active {
            Some(PathBuf::from(&b.record.path))
        } else {
            Some(PathBuf::from(&b.record.repository_root))
        }
    }

    fn append_event(&self, session_id: &SessionId, event_type: &str, data: Value) {
        if let Some(store) = self.ctx.get::<SessionStore>()
            && let Some(sess) = store.get(session_id)
        {
            let _ = sess.append(
                SessionEventData::KnownOpaque {
                    event_type: event_type.to_string(),
                    data,
                },
                None,
                None,
            );
        }
    }

    async fn resolve_repo_root(&self, cwd: &Path) -> Result<PathBuf, WorktreeError> {
        let (code, stdout, stderr) = run_confined_git(cwd, &["rev-parse", "--show-toplevel"]).await?;
        if code != 0 {
            return Err(WorktreeError {
                code: WorktreeErrorCode::NotGitRepo,
                message: format!("not inside a Git repository: {}", stderr.trim()),
            });
        }
        Ok(PathBuf::from(stdout.trim()))
    }

    pub async fn create(
        &self,
        session_id: &SessionId,
        source_cwd: Option<&Path>,
        name: Option<&str>,
        from: Option<&str>,
    ) -> Result<WorktreeRecord, WorktreeError> {
        let cwd = source_cwd.unwrap_or(&self.fallback_cwd);
        let repo_root = self.resolve_repo_root(cwd).await?;
        let pool_rel = self.cfg.read().directory.clone();
        let pool_dir = repo_root.join(&pool_rel);

        if !pool_dir.exists() {
            std::fs::create_dir_all(&pool_dir).map_err(|e| WorktreeError {
                code: WorktreeErrorCode::GitFailed,
                message: format!("failed to create worktree pool: {e}"),
            })?;
            let gitignore = pool_dir.join(".gitignore");
            if !gitignore.exists() {
                let _ = std::fs::write(&gitignore, "*\n");
            }
        }

        let wt_name = name
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .unwrap_or_else(|| format!("wt-{}", &dsh_util::random_uuid()[..8]));
        let wt_dir = pool_dir.join(&wt_name);
        if wt_dir.exists() {
            return Err(WorktreeError {
                code: WorktreeErrorCode::AlreadyExists,
                message: format!("worktree {wt_name:?} already exists at {}", wt_dir.display()),
            });
        }

        let (_, base_stdout, _) = run_confined_git(&repo_root, &["rev-parse", from.unwrap_or("HEAD")]).await?;
        let base_commit = (!base_stdout.trim().is_empty()).then(|| base_stdout.trim().to_string());

        let wt_str = wt_dir.to_string_lossy().into_owned();
        let mut args = vec!["worktree", "add", "-b", &wt_name, &wt_str];
        if let Some(rev) = from {
            args.push(rev);
        }
        let (code, _, stderr) = run_confined_git(&repo_root, &args).await?;
        if code != 0 {
            return Err(WorktreeError {
                code: WorktreeErrorCode::GitFailed,
                message: format!("git worktree add failed: {}", stderr.trim()),
            });
        }

        let rec = WorktreeRecord {
            path: wt_str.clone(),
            branch: Some(wt_name.clone()),
            base_commit: base_commit.clone(),
            repository_root: repo_root.to_string_lossy().into_owned(),
        };

        self.bindings.write().insert(
            session_id.clone(),
            SessionWorktreeBinding {
                record: rec.clone(),
                active: true,
            },
        );

        self.append_event(
            session_id,
            "worktree/created",
            json!({
                "path": rec.path,
                "branch": rec.branch,
                "baseCommit": rec.base_commit,
                "repositoryRoot": rec.repository_root,
            }),
        );
        self.append_event(
            session_id,
            "worktree/entered",
            json!({
                "path": rec.path,
                "branch": rec.branch,
                "repositoryRoot": rec.repository_root,
            }),
        );

        Ok(rec)
    }

    pub async fn enter(
        &self,
        session_id: &SessionId,
        source_cwd: Option<&Path>,
        name: &str,
    ) -> Result<WorktreeRecord, WorktreeError> {
        let cwd = source_cwd.unwrap_or(&self.fallback_cwd);
        let repo_root = self.resolve_repo_root(cwd).await?;
        let pool_rel = self.cfg.read().directory.clone();
        let wt_dir = repo_root.join(&pool_rel).join(name);
        if !wt_dir.is_dir() {
            return Err(WorktreeError {
                code: WorktreeErrorCode::NotFound,
                message: format!("worktree {name:?} not found"),
            });
        }
        let rec = WorktreeRecord {
            path: wt_dir.to_string_lossy().into_owned(),
            branch: Some(name.to_string()),
            base_commit: None,
            repository_root: repo_root.to_string_lossy().into_owned(),
        };
        self.bindings.write().insert(
            session_id.clone(),
            SessionWorktreeBinding {
                record: rec.clone(),
                active: true,
            },
        );
        self.append_event(
            session_id,
            "worktree/entered",
            json!({
                "path": rec.path,
                "branch": rec.branch,
                "repositoryRoot": rec.repository_root,
            }),
        );
        Ok(rec)
    }

    pub fn exit(&self, session_id: &SessionId) -> Result<WorktreeRecord, WorktreeError> {
        let mut guard = self.bindings.write();
        let Some(binding) = guard.get_mut(session_id) else {
            return Err(WorktreeError {
                code: WorktreeErrorCode::InvalidState,
                message: "session is not currently inside a tracked worktree".into(),
            });
        };
        if !binding.active {
            return Err(WorktreeError {
                code: WorktreeErrorCode::InvalidState,
                message: "session already exited worktree".into(),
            });
        }
        binding.active = false;
        Ok(binding.record.clone())
    }

    /// Reclaim clean session worktree on archive unless `retainOnArchive` or dirty (`git status --porcelain`).
    pub async fn on_session_archived(&self, session_id: &SessionId) -> Result<ArchiveOutcome, WorktreeError> {
        let binding = {
            let guard = self.bindings.read();
            guard.get(session_id).cloned()
        };
        let Some(binding) = binding else {
            return Ok(ArchiveOutcome::NotTracked);
        };
        if self.cfg.read().retain_on_archive {
            return Ok(ArchiveOutcome::RetainedPolicy);
        }

        let wt_path = PathBuf::from(&binding.record.path);
        if wt_path.is_dir() {
            let (code, stdout, stderr) = run_confined_git(&wt_path, &["status", "--porcelain"]).await?;
            if code != 0 {
                return Err(WorktreeError {
                    code: WorktreeErrorCode::GitFailed,
                    message: format!("git status failed: {}", stderr.trim()),
                });
            }
            if !stdout.trim().is_empty() {
                return Ok(ArchiveOutcome::RetainedDirty);
            }
            let repo_root = PathBuf::from(&binding.record.repository_root);
            let (rm_code, _, rm_err) =
                run_confined_git(&repo_root, &["worktree", "remove", &binding.record.path]).await?;
            if rm_code != 0 {
                return Err(WorktreeError {
                    code: WorktreeErrorCode::GitFailed,
                    message: format!("git worktree remove failed: {}", rm_err.trim()),
                });
            }
        }
        self.bindings.write().remove(session_id);
        Ok(ArchiveOutcome::Removed)
    }
}

pub struct WorktreePlugin;

impl Plugin for WorktreePlugin {
    fn name(&self) -> &'static str {
        "worktree"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: WorktreeConfig = if config.is_null() {
                WorktreeConfig::default()
            } else {
                serde_json::from_value(config).unwrap_or_default()
            };
            let svc = WorktreeService::new(ctx.clone(), cfg);
            ctx.provide_named("worktrees", svc);
            Ok(())
        })
    }
}

struct EnterWorktreeTool {
    svc: Arc<WorktreeService>,
}

impl ToolDefinition for EnterWorktreeTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "enter_worktree".into(),
            description: "Enter an isolated Git worktree for this session (creates a new branch & worktree when missing).".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "name": { "type": "string", "description": "Worktree / branch name" },
                    "from": { "type": "string", "description": "Optional start revision (commit/branch/tag)" }
                }
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        let svc = Arc::clone(&self.svc);
        let sid = exec.session_id.clone();
        let name = exec
            .arguments
            .get("name")
            .and_then(|v| v.as_str())
            .map(ToString::to_string);
        let from = exec
            .arguments
            .get("from")
            .and_then(|v| v.as_str())
            .map(ToString::to_string);
        let call_id = exec.call_id.clone();

        Box::pin(async move {
            if let Some(ref n) = name
                && from.is_none()
            {
                match svc.enter(&sid, None, n).await {
                    Ok(rec) => {
                        return ToolExecutionResult::ok_text(
                            call_id,
                            json!({
                                "path": rec.path,
                                "branch": rec.branch,
                                "baseCommit": rec.base_commit,
                                "repositoryRoot": rec.repository_root,
                                "created": false
                            })
                            .to_string(),
                        );
                    }
                    Err(e) if e.code == WorktreeErrorCode::NotFound => {}
                    Err(e) => return ToolExecutionResult::err_text(call_id, e.to_string()),
                }
            }
            match svc
                .create(&sid, None, name.as_deref(), from.as_deref())
                .await
            {
                Ok(rec) => ToolExecutionResult::ok_text(
                    call_id,
                    json!({
                        "path": rec.path,
                        "branch": rec.branch,
                        "baseCommit": rec.base_commit,
                        "repositoryRoot": rec.repository_root,
                        "created": true
                    })
                    .to_string(),
                ),
                Err(e) => ToolExecutionResult::err_text(call_id, e.to_string()),
            }
        })
    }
}

struct ExitWorktreeTool {
    svc: Arc<WorktreeService>,
}

impl ToolDefinition for ExitWorktreeTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "exit_worktree".into(),
            description: "Return this session back to the source repository checkout.".into(),
            parameters: json!({ "type": "object", "properties": {} }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        let svc = Arc::clone(&self.svc);
        let sid = exec.session_id.clone();
        let call_id = exec.call_id.clone();
        Box::pin(async move {
            match svc.exit(&sid) {
                Ok(rec) => ToolExecutionResult::ok_text(
                    call_id,
                    serde_json::to_string(&rec).unwrap_or_default(),
                ),
                Err(e) => ToolExecutionResult::err_text(call_id, e.to_string()),
            }
        })
    }
}

pub struct ToolWorktreePlugin;

impl Plugin for ToolWorktreePlugin {
    fn name(&self) -> &'static str {
        "tool-worktree"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["tools", "worktrees"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let tools = ctx
                .get::<ToolsService>()
                .ok_or_else(|| anyhow::anyhow!("ToolsService unavailable"))?;
            let worktrees = ctx
                .get::<WorktreeService>()
                .ok_or_else(|| anyhow::anyhow!("WorktreeService unavailable"))?;
            let d1 = tools.register(Arc::new(EnterWorktreeTool {
                svc: Arc::clone(&worktrees),
            }));
            let d2 = tools.register(Arc::new(ExitWorktreeTool { svc: worktrees }));
            ctx.effect(move || {
                d1.dispose();
                d2.dispose();
            });
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_session::{SessionHeaderMeta, SessionPlugin};
    use std::process::Command as StdCommand;

    fn git(dir: &Path, args: &[&str]) {
        let out = StdCommand::new("git")
            .args(args)
            .current_dir(dir)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    }

    #[tokio::test]
    async fn worktree_create_exit_and_conservative_dirty_archive_guard() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path();
        git(repo, &["init"]);
        git(repo, &["config", "user.email", "test@example.com"]);
        git(repo, &["config", "user.name", "Test"]);
        std::fs::write(repo.join("README.md"), "hello\n").unwrap();
        git(repo, &["add", "."]);
        git(repo, &["commit", "-m", "init"]);

        let ctx = Context::root();
        SessionPlugin.apply(&ctx, Value::Null).await.unwrap();
        WorktreePlugin.apply(&ctx, Value::Null).await.unwrap();
        let store = ctx.get::<SessionStore>().unwrap();
        let svc = ctx.get::<WorktreeService>().unwrap();

        let s_clean = SessionId::new("wt-clean");
        let sess_clean = store
            .create(s_clean.clone(), SessionHeaderMeta::default())
            .unwrap();
        let rec_clean = svc
            .create(&s_clean, Some(repo), Some("feat-clean"), None)
            .await
            .unwrap();
        assert!(Path::new(&rec_clean.path).is_dir());
        assert_eq!(svc.exit(&s_clean).unwrap().path, rec_clean.path);
        assert_eq!(
            svc.on_session_archived(&s_clean).await.unwrap(),
            ArchiveOutcome::Removed
        );
        assert!(!Path::new(&rec_clean.path).exists());

        let events = sess_clean.snapshot_events();
        assert!(events.iter().any(|e| e.event_type() == "worktree/created"));
        assert!(events.iter().any(|e| e.event_type() == "worktree/entered"));

        // Dirty worktree MUST be retained even when retainOnArchive == false!
        let s_dirty = SessionId::new("wt-dirty");
        store
            .create(s_dirty.clone(), SessionHeaderMeta::default())
            .unwrap();
        let rec_dirty = svc
            .create(&s_dirty, Some(repo), Some("feat-dirty"), None)
            .await
            .unwrap();
        std::fs::write(Path::new(&rec_dirty.path).join("uncommitted.txt"), "wip").unwrap();
        assert_eq!(
            svc.on_session_archived(&s_dirty).await.unwrap(),
            ArchiveOutcome::RetainedDirty
        );
        assert!(Path::new(&rec_dirty.path).exists());
    }
}
