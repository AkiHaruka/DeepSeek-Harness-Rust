//! Working directory, sandbox policy, filesystem containment, and user approval
//! services aligned with `@deepseek-ai/dsh-working-directory`,
//! `@deepseek-ai/dsh-sandbox-policy`, `@deepseek-ai/dsh-fs-sandbox`,
//! `@deepseek-ai/dsh-user-approval`, and `@deepseek-ai/dsh-permission-presets`.

use std::collections::HashMap;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_session::{Session, SessionStore};
use dsh_system_prompt::SystemPromptService;
use dsh_util::SessionId;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum SandboxMode {
    #[default]
    ReadOnly,
    WorkspaceWrite,
    DangerFullAccess,
}

impl SandboxMode {
    pub fn parse_str(s: &str) -> anyhow::Result<Self> {
        match s.trim() {
            "read-only" => Ok(Self::ReadOnly),
            "workspace-write" => Ok(Self::WorkspaceWrite),
            "danger-full-access" => Ok(Self::DangerFullAccess),
            other => anyhow::bail!(
                "invalid sandbox mode {other:?}; expected read-only, workspace-write, or danger-full-access"
            ),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::ReadOnly => "read-only",
            Self::WorkspaceWrite => "workspace-write",
            Self::DangerFullAccess => "danger-full-access",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SandboxExecutionPolicy {
    pub mode: SandboxMode,
    pub workspace_root: PathBuf,
    pub additional_writable_roots: Vec<PathBuf>,
}

/// Resolves session working directories and validates execution paths.
pub struct WorkingDirectoryService {
    fallback_root: RwLock<PathBuf>,
}

impl WorkingDirectoryService {
    pub fn new(ctx: &Context, fallback_root: Option<PathBuf>) -> Arc<Self> {
        let root = fallback_root.unwrap_or_else(|| {
            std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
        });
        let svc = Arc::new(Self {
            fallback_root: RwLock::new(root),
        });
        ctx.provide_named("workingDirectory", Arc::clone(&svc));
        svc
    }

    pub fn fallback_root(&self) -> PathBuf {
        self.fallback_root.read().clone()
    }

    pub fn resolve_for_session(&self, session: Option<&Session>) -> PathBuf {
        match session.and_then(|s| s.header().cwd.as_deref()) {
            Some(cwd) => PathBuf::from(cwd),
            None => self.fallback_root(),
        }
    }

    pub fn resolve_path(&self, base: &Path, input: &str) -> anyhow::Result<PathBuf> {
        if input.contains('\0') {
            anyhow::bail!("path must not contain NUL bytes");
        }
        let candidate = Path::new(input);
        let joined = if candidate.is_absolute() {
            candidate.to_path_buf()
        } else {
            base.join(candidate)
        };
        Ok(lexical_normalize(&joined))
    }
}

pub fn lexical_normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                if !matches!(
                    out.components().next_back(),
                    Some(Component::RootDir | Component::Prefix(_))
                ) {
                    out.pop();
                }
            }
            other => out.push(other),
        }
    }
    out
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SandboxPolicyConfig {
    #[serde(default)]
    pub mode: SandboxMode,
    #[serde(default)]
    pub workspace_root: Option<String>,
    #[serde(default)]
    pub additional_writable_roots: Option<Vec<String>>,
}

impl Default for SandboxPolicyConfig {
    fn default() -> Self {
        Self {
            mode: SandboxMode::ReadOnly,
            workspace_root: None,
            additional_writable_roots: None,
        }
    }
}

/// Single owner of the deployment's sandbox fallbacks and per-session overrides.
pub struct SandboxPolicyService {
    default_mode: RwLock<SandboxMode>,
    workspace_root: RwLock<PathBuf>,
    additional_writable_roots: RwLock<Vec<PathBuf>>,
    session_overrides: RwLock<HashMap<SessionId, SandboxMode>>,
}

impl SandboxPolicyService {
    pub fn new(ctx: &Context, config: SandboxPolicyConfig) -> anyhow::Result<Arc<Self>> {
        let workspace_root = match config.workspace_root {
            Some(ref p) => {
                if p.contains('\0') || !Path::new(p).is_absolute() {
                    anyhow::bail!("sandbox-policy: workspaceRoot must be an absolute path");
                }
                PathBuf::from(p)
            }
            None => std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")),
        };
        let mut extra = Vec::new();
        if let Some(roots) = config.additional_writable_roots {
            for r in roots {
                if r.contains('\0') || !Path::new(&r).is_absolute() {
                    anyhow::bail!(
                        "sandbox-policy: writable directories must be absolute paths without NUL bytes: {r:?}"
                    );
                }
                let pb = PathBuf::from(r);
                if !extra.contains(&pb) {
                    extra.push(pb);
                }
            }
        }
        let svc = Arc::new(Self {
            default_mode: RwLock::new(config.mode),
            workspace_root: RwLock::new(workspace_root),
            additional_writable_roots: RwLock::new(extra),
            session_overrides: RwLock::new(HashMap::new()),
        });
        ctx.provide_named("sandboxPolicy", Arc::clone(&svc));
        Ok(svc)
    }

    pub fn set_session_mode(&self, session_id: &SessionId, mode: SandboxMode) {
        self.session_overrides
            .write()
            .insert(session_id.clone(), mode);
    }

    pub fn resolve(
        &self,
        session: Option<&Session>,
        explicit_override: Option<SandboxMode>,
    ) -> SandboxExecutionPolicy {
        let mode = explicit_override
            .or_else(|| {
                session.and_then(|s| self.session_overrides.read().get(s.id()).copied())
            })
            .unwrap_or_else(|| *self.default_mode.read());
        let workspace_root = session
            .and_then(|s| s.header().cwd.as_deref())
            .map(PathBuf::from)
            .unwrap_or_else(|| self.workspace_root.read().clone());
        SandboxExecutionPolicy {
            mode,
            workspace_root,
            additional_writable_roots: self.additional_writable_roots.read().clone(),
        }
    }

    pub fn render_policy_context(policy: &SandboxExecutionPolicy) -> String {
        match policy.mode {
            SandboxMode::ReadOnly => "Current DSH file policy: read-only. Any available operation enforced by the DSH file sandbox cannot modify files in the standing mode. Do not refuse a required modification from this policy alone: try an available tool normally and follow any denial and escalation guidance it returns.".to_string(),
            SandboxMode::WorkspaceWrite => {
                let extra = if policy.additional_writable_roots.is_empty() {
                    String::new()
                } else {
                    let list: Vec<String> = policy
                        .additional_writable_roots
                        .iter()
                        .map(|p| p.to_string_lossy().into_owned())
                        .collect();
                    format!(
                        " Additional writable directories: {}.",
                        serde_json::to_string(&list).unwrap_or_default()
                    )
                };
                format!(
                    "Current DSH file policy: workspace-write. Any available operation enforced by the DSH file sandbox may modify files under the session workspace: {}.{} Some platform temporary areas may also be writable.",
                    serde_json::to_string(&policy.workspace_root.to_string_lossy()).unwrap_or_default(),
                    extra
                )
            }
            SandboxMode::DangerFullAccess => "Current DSH file policy: danger-full-access. The DSH file sandbox does not restrict file modifications by available operations.".to_string(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("Sandbox denied {operation} on {path:?}: {reason}")]
pub struct SandboxDeniedError {
    pub operation: &'static str,
    pub path: PathBuf,
    pub reason: String,
}

/// Checks filesystem path containment and prevents symlink escapes outside allowed roots.
pub fn check_write_access(
    policy: &SandboxExecutionPolicy,
    target: &Path,
) -> Result<(), SandboxDeniedError> {
    if target.to_string_lossy().contains('\0') {
        return Err(SandboxDeniedError {
            operation: "write",
            path: target.to_path_buf(),
            reason: "path contains NUL byte".into(),
        });
    }
    match policy.mode {
        SandboxMode::DangerFullAccess => Ok(()),
        SandboxMode::ReadOnly => Err(SandboxDeniedError {
            operation: "write",
            path: target.to_path_buf(),
            reason: "current sandbox mode is read-only".into(),
        }),
        SandboxMode::WorkspaceWrite => {
            let resolved_target = resolve_with_deepest_existing_ancestor(target).map_err(|e| {
                SandboxDeniedError {
                    operation: "write",
                    path: target.to_path_buf(),
                    reason: format!("cannot resolve path: {e}"),
                }
            })?;

            // If the target itself already exists as a symlink, canonicalize it too so
            // symlink-in-workspace -> /outside/file is caught before truncating/writing.
            if let Ok(meta) = std::fs::symlink_metadata(target)
                && meta.file_type().is_symlink()
            {
                let link_target = std::fs::canonicalize(target).map_err(|e| SandboxDeniedError {
                    operation: "write",
                    path: target.to_path_buf(),
                    reason: format!("cannot resolve symlink target: {e}"),
                })?;
                if !is_under_any_allowed_root(&link_target, policy) {
                    return Err(SandboxDeniedError {
                        operation: "write",
                        path: target.to_path_buf(),
                        reason: format!(
                            "symlink escapes writable roots (resolves to {})",
                            link_target.display()
                        ),
                    });
                }
            }

            if is_under_any_allowed_root(&resolved_target, policy) {
                Ok(())
            } else {
                Err(SandboxDeniedError {
                    operation: "write",
                    path: target.to_path_buf(),
                    reason: format!(
                        "path {} is outside workspaceRoot ({}) and additionalWritableRoots",
                        resolved_target.display(),
                        policy.workspace_root.display()
                    ),
                })
            }
        }
    }
}

fn strip_verbatim_prefix(p: &Path) -> PathBuf {
    let s = p.to_string_lossy();
    if let Some(rest) = s.strip_prefix(r"\\?\UNC\") {
        PathBuf::from(format!(r"\\{rest}"))
    } else if let Some(rest) = s.strip_prefix(r"\\?\") {
        PathBuf::from(rest)
    } else {
        p.to_path_buf()
    }
}

fn path_starts_with_platform(target: &Path, root: &Path) -> bool {
    let t = strip_verbatim_prefix(target);
    let r = strip_verbatim_prefix(root);
    #[cfg(target_os = "windows")]
    {
        let mut t_comps = t.components();
        for rc in r.components() {
            let Some(tc) = t_comps.next() else {
                return false;
            };
            if !tc
                .as_os_str()
                .to_string_lossy()
                .eq_ignore_ascii_case(&rc.as_os_str().to_string_lossy())
            {
                return false;
            }
        }
        true
    }
    #[cfg(not(target_os = "windows"))]
    {
        t.starts_with(&r)
    }
}

fn is_under_any_allowed_root(resolved_target: &Path, policy: &SandboxExecutionPolicy) -> bool {
    let mut roots = Vec::with_capacity(1 + policy.additional_writable_roots.len());
    roots.push(policy.workspace_root.as_path());
    for r in &policy.additional_writable_roots {
        roots.push(r.as_path());
    }

    for root in roots {
        if let Ok(canon_root) = std::fs::canonicalize(root)
            && path_starts_with_platform(resolved_target, &canon_root)
        {
            return true;
        }
        let norm_root = lexical_normalize(root);
        if path_starts_with_platform(resolved_target, &norm_root) {
            return true;
        }
    }
    false
}

fn resolve_with_deepest_existing_ancestor(target: &Path) -> std::io::Result<PathBuf> {
    let norm = lexical_normalize(target);
    if norm.exists() {
        return std::fs::canonicalize(&norm);
    }
    let mut suffix: Vec<std::ffi::OsString> = Vec::new();
    let mut cur = norm.as_path();
    while !cur.exists() {
        let Some(name) = cur.file_name() else {
            return Ok(norm);
        };
        suffix.push(name.to_os_string());
        cur = match cur.parent() {
            Some(p) => p,
            None => return Ok(norm),
        };
    }
    let mut resolved = std::fs::canonicalize(cur)?;
    for part in suffix.into_iter().rev() {
        resolved.push(part);
    }
    Ok(resolved)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum ApprovalPolicy {
    #[default]
    Ask,
    Never,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserApprovalConfig {
    #[serde(default)]
    pub policy: ApprovalPolicy,
}

pub struct UserApprovalService {
    policy: ApprovalPolicy,
}

impl UserApprovalService {
    pub fn new(ctx: &Context, config: UserApprovalConfig) -> Arc<Self> {
        let svc = Arc::new(Self {
            policy: config.policy,
        });
        ctx.provide_named("approval", Arc::clone(&svc));
        svc
    }

    pub fn policy(&self) -> ApprovalPolicy {
        self.policy
    }

    /// In headless mode, `Never` auto-approves escalation, while `Ask` denies
    /// unattended escalation so the model receives clear guidance.
    pub fn check_escalation(&self, justification: Option<&str>) -> Result<(), String> {
        match self.policy {
            ApprovalPolicy::Never => Ok(()),
            ApprovalPolicy::Ask => {
                let why = justification.unwrap_or("").trim();
                let suffix = if why.is_empty() {
                    String::new()
                } else {
                    format!(" (justification: {why})")
                };
                Err(format!(
                    "User approval required under 'ask' policy{suffix}; headless mode cannot prompt interactively. Use --permission-mode danger-full-access or --add-dir to grant access."
                ))
            }
        }
    }
}

pub struct WorkingDirectoryPlugin;
impl Plugin for WorkingDirectoryPlugin {
    fn name(&self) -> &'static str {
        "working-directory"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            WorkingDirectoryService::new(ctx, None);
            Ok(())
        })
    }
}

pub struct SandboxLocalPlugin;
impl Plugin for SandboxLocalPlugin {
    fn name(&self) -> &'static str {
        "sandbox-local"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            ctx.provide_named("sandbox", Arc::new(()));
            Ok(())
        })
    }
}

pub struct SandboxPolicyPlugin;
impl Plugin for SandboxPolicyPlugin {
    fn name(&self) -> &'static str {
        "sandbox-policy"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: SandboxPolicyConfig = if config.is_null() {
                SandboxPolicyConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            let svc = SandboxPolicyService::new(ctx, cfg)?;
            if let Some(sp) = ctx.get::<SystemPromptService>() {
                let ctx_c = ctx.clone();
                let svc_c = Arc::clone(&svc);
                sp.add_context(ctx, "sandbox:policy", 10, move |session_id| {
                    let session = ctx_c
                        .get::<SessionStore>()
                        .and_then(|store| store.get(session_id));
                    let policy = svc_c.resolve(session.as_deref(), None);
                    Some(SandboxPolicyService::render_policy_context(&policy))
                });
            }
            Ok(())
        })
    }
}

pub struct UserApprovalPlugin;
impl Plugin for UserApprovalPlugin {
    fn name(&self) -> &'static str {
        "user-approval"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: UserApprovalConfig = if config.is_null() {
                UserApprovalConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            UserApprovalService::new(ctx, cfg);
            Ok(())
        })
    }
}

pub struct PermissionPresetsPlugin;
impl Plugin for PermissionPresetsPlugin {
    fn name(&self) -> &'static str {
        "permission-presets"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            ctx.provide_named("permission", Arc::new(config));
            Ok(())
        })
    }
}

pub struct FsSandboxPlugin;
impl Plugin for FsSandboxPlugin {
    fn name(&self) -> &'static str {
        "fs-sandbox"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            ctx.provide_named("fsSandbox", Arc::new(()));
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sandbox_containment_enforces_modes_and_extra_roots() {
        let dir = std::env::temp_dir().join(format!("dsh_sandbox_test_{}", uuid::Uuid::new_v4()));
        let ws = dir.join("workspace");
        let extra = dir.join("extra");
        let outside = dir.join("outside");
        std::fs::create_dir_all(&ws).unwrap();
        std::fs::create_dir_all(&extra).unwrap();
        std::fs::create_dir_all(&outside).unwrap();

        let ro = SandboxExecutionPolicy {
            mode: SandboxMode::ReadOnly,
            workspace_root: ws.clone(),
            additional_writable_roots: vec![extra.clone()],
        };
        assert!(check_write_access(&ro, &ws.join("a.txt")).is_err());

        let ww = SandboxExecutionPolicy {
            mode: SandboxMode::WorkspaceWrite,
            workspace_root: ws.clone(),
            additional_writable_roots: vec![extra.clone()],
        };
        assert!(check_write_access(&ww, &ws.join("sub/a.txt")).is_ok());
        assert!(check_write_access(&ww, &extra.join("b.txt")).is_ok());
        assert!(check_write_access(&ww, &outside.join("c.txt")).is_err());

        let full = SandboxExecutionPolicy {
            mode: SandboxMode::DangerFullAccess,
            workspace_root: ws.clone(),
            additional_writable_roots: vec![],
        };
        assert!(check_write_access(&full, &outside.join("c.txt")).is_ok());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn approval_service_respects_ask_and_never() {
        let ctx = Context::root();
        let ask = UserApprovalService::new(
            &ctx,
            UserApprovalConfig {
                policy: ApprovalPolicy::Ask,
            },
        );
        assert!(ask.check_escalation(Some("need write")).is_err());

        let never = UserApprovalService::new(
            &ctx,
            UserApprovalConfig {
                policy: ApprovalPolicy::Never,
            },
        );
        assert!(never.check_escalation(None).is_ok());
    }
}
