//! Working directory, sandbox policy, filesystem containment, OS-level
//! process confinement, user approval, and permission presets aligned with
//! `@deepseek-ai/dsh-working-directory`, `@deepseek-ai/dsh-sandbox-policy`,
//! `@deepseek-ai/dsh-fs-sandbox`, `@deepseek-ai/dsh-user-approval`, and
//! `@deepseek-ai/dsh-permission-presets`.

pub mod os;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use dsh_boot::{ConfigEditorService, ConfigLiveApply};
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_session::{Session, SessionDisposedEvent, SessionEvent, SessionEventData, SessionHeader, SessionStore};
use dsh_session_projection::{ProjectionDefinition, SessionProjectionRegistry};
use dsh_system_prompt::SystemPromptService;
use dsh_tools::{register_tool_approval, ToolApprovalOutcome, ToolApprovalPort};
use dsh_util::{SessionId, ToolCallId};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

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

/// Resolve a workspace root to the physical path used by every enforcement layer.
pub(crate) fn canonical_workspace_root(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

/// Validate one explicit writable directory and return its canonical path.
pub(crate) fn validated_additional_root(path: &Path) -> anyhow::Result<PathBuf> {
    let metadata = std::fs::symlink_metadata(path).map_err(|error| {
        anyhow::anyhow!(
            "sandbox-policy: cannot read additional writable directory {}: {error}",
            path.display()
        )
    })?;
    if !metadata.is_dir() {
        anyhow::bail!(
            "sandbox-policy: additional writable root must be an existing directory: {}",
            path.display()
        );
    }
    let canonical = std::fs::canonicalize(path).map_err(|error| {
        anyhow::anyhow!(
            "sandbox-policy: cannot canonicalize additional writable directory {}: {error}",
            path.display()
        )
    })?;
    if strip_verbatim_prefix(&canonical) != strip_verbatim_prefix(&lexical_normalize(path)) {
        anyhow::bail!(
            "sandbox-policy: symlinked additional writable roots are not supported: {} (use {})",
            path.display(),
            canonical.display()
        );
    }
    Ok(canonical)
}

/// Derive the canonical, deduplicated workspace-owned writable roots.
#[cfg_attr(windows, allow(dead_code))]
pub(crate) fn workspace_writable_roots(
    policy: &SandboxExecutionPolicy,
) -> anyhow::Result<Vec<PathBuf>> {
    if policy.mode != SandboxMode::WorkspaceWrite {
        return Ok(Vec::new());
    }
    let mut roots = vec![canonical_workspace_root(&policy.workspace_root)];
    for root in &policy.additional_writable_roots {
        let canonical = validated_additional_root(root)?;
        if !roots.contains(&canonical) {
            roots.push(canonical);
        }
    }
    Ok(roots)
}

/// Resolves session working directories and validates execution paths.
pub struct WorkingDirectoryService {
    fallback_root: RwLock<PathBuf>,
}

impl WorkingDirectoryService {
    pub fn new(ctx: &Context, fallback_root: Option<PathBuf>) -> Arc<Self> {
        let root = fallback_root
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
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

const PROJECTION_SANDBOX_MODE: &str = "sandboxMode";
const PROJECTION_APPROVAL_POLICY: &str = "approvalPolicy";
const PROJECTION_PERMISSION_PRESET: &str = "permissionPreset";

struct SandboxModeProjection {
    default_mode: SandboxMode,
}

impl ProjectionDefinition for SandboxModeProjection {
    fn key(&self) -> &'static str {
        PROJECTION_SANDBOX_MODE
    }

    fn init(&self, _header: &SessionHeader, _inherited_event_count: u64) -> Value {
        Value::String(self.default_mode.as_str().to_string())
    }

    fn apply(&self, _state: &Value, event: &SessionEvent) -> Option<Value> {
        if let SessionEventData::SandboxMode { mode, .. } = &event.payload
            && SandboxMode::parse_str(mode).is_ok()
        {
            return Some(Value::String(mode.clone()));
        }
        None
    }
}

struct ApprovalPolicyProjection {
    default_policy: ApprovalPolicy,
}

impl ProjectionDefinition for ApprovalPolicyProjection {
    fn key(&self) -> &'static str {
        PROJECTION_APPROVAL_POLICY
    }

    fn init(&self, _header: &SessionHeader, _inherited_event_count: u64) -> Value {
        Value::String(self.default_policy.as_str().to_string())
    }

    fn apply(&self, _state: &Value, event: &SessionEvent) -> Option<Value> {
        if let SessionEventData::ApprovalPolicy { policy, .. } = &event.payload
            && ApprovalPolicy::parse_str(policy).is_ok()
        {
            return Some(Value::String(policy.clone()));
        }
        None
    }
}

struct PermissionPresetProjection;

impl ProjectionDefinition for PermissionPresetProjection {
    fn key(&self) -> &'static str {
        PROJECTION_PERMISSION_PRESET
    }

    fn init(&self, _header: &SessionHeader, _inherited_event_count: u64) -> Value {
        Value::Null
    }

    fn apply(&self, _state: &Value, event: &SessionEvent) -> Option<Value> {
        if let SessionEventData::PermissionPreset { preset } = &event.payload {
            return Some(Value::String(preset.clone()));
        }
        None
    }
}

/// Single owner of the deployment's sandbox fallbacks and per-session overrides.
pub struct SandboxPolicyService {
    ctx: Context,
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
                canonical_workspace_root(Path::new(p))
            }
            None => canonical_workspace_root(
                &std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")),
            ),
        };
        let mut extra = Vec::new();
        if let Some(roots) = config.additional_writable_roots {
            for r in roots {
                if r.contains('\0') || !Path::new(&r).is_absolute() {
                    anyhow::bail!(
                        "sandbox-policy: writable directories must be absolute paths without NUL bytes: {r:?}"
                    );
                }
                let pb = validated_additional_root(Path::new(&r))?;
                if !extra.contains(&pb) {
                    extra.push(pb);
                }
            }
        }
        if let Some(proj) = ctx.get::<SessionProjectionRegistry>() {
            let _ = proj.register(Arc::new(SandboxModeProjection {
                default_mode: config.mode,
            }));
        }
        let svc = Arc::new(Self {
            ctx: ctx.clone(),
            default_mode: RwLock::new(config.mode),
            workspace_root: RwLock::new(workspace_root),
            additional_writable_roots: RwLock::new(extra),
            session_overrides: RwLock::new(HashMap::new()),
        });
        let weak = Arc::downgrade(&svc);
        let d = ctx.on_emit::<SessionDisposedEvent, _>("session/disposed", move |ev| {
            if let Some(s) = weak.upgrade() {
                s.session_overrides.write().remove(&ev.session_id);
            }
        });
        ctx.fiber().add_disposer(d);
        ctx.provide_named("sandboxPolicy", Arc::clone(&svc));
        Ok(svc)
    }

    pub fn set_session_mode(&self, session_id: &SessionId, mode: SandboxMode) {
        self.session_overrides
            .write()
            .insert(session_id.clone(), mode);
        if let Some(store) = self.ctx.get::<SessionStore>()
            && let Some(session) = store.get(session_id)
        {
            let _ = session.append(
                SessionEventData::SandboxMode {
                    mode: mode.as_str().to_string(),
                    source: Some("override".into()),
                },
                None,
                None,
            );
        }
    }

    pub fn set_session_mode_in(
        &self,
        session: Option<&Arc<Session>>,
        mode: SandboxMode,
        source: Option<&str>,
    ) -> anyhow::Result<()> {
        if let Some(s) = session {
            self.session_overrides.write().insert(s.id().clone(), mode);
            s.append(
                SessionEventData::SandboxMode {
                    mode: mode.as_str().to_string(),
                    source: source.map(str::to_string),
                },
                None,
                None,
            )?;
        } else {
            *self.default_mode.write() = mode;
        }
        Ok(())
    }

    pub fn resolve(
        &self,
        session: Option<&Session>,
        explicit_override: Option<SandboxMode>,
    ) -> SandboxExecutionPolicy {
        let projected_mode = session.and_then(|s| {
            self.ctx
                .get::<SessionProjectionRegistry>()
                .and_then(|proj| proj.state_of(s, PROJECTION_SANDBOX_MODE))
                .and_then(|v| v.as_str().and_then(|st| SandboxMode::parse_str(st).ok()))
        });
        let mode = explicit_override
            .or(projected_mode)
            .or_else(|| session.and_then(|s| self.session_overrides.read().get(s.id()).copied()))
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
            let resolved_target =
                resolve_with_deepest_existing_ancestor(target).map_err(|e| SandboxDeniedError {
                    operation: "write",
                    path: target.to_path_buf(),
                    reason: format!("cannot resolve path: {e}"),
                })?;

            // If the target itself already exists as a symlink, canonicalize it too so
            // symlink-in-workspace -> /outside/file is caught before truncating/writing.
            if let Ok(meta) = std::fs::symlink_metadata(target)
                && meta.file_type().is_symlink()
            {
                let link_target =
                    std::fs::canonicalize(target).map_err(|e| SandboxDeniedError {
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

impl ApprovalPolicy {
    pub fn parse_str(s: &str) -> anyhow::Result<Self> {
        match s.trim() {
            "ask" => Ok(Self::Ask),
            "never" => Ok(Self::Never),
            other => anyhow::bail!("invalid approval policy {other:?}; expected ask or never"),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ask => "ask",
            Self::Never => "never",
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserApprovalConfig {
    #[serde(default)]
    pub policy: ApprovalPolicy,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ApprovalDecisionKind {
    AllowOnce,
    AllowAlwaysPrefix,
    Reject,
    Cancelled,
    Unavailable,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalOutcome {
    pub decision: ApprovalDecisionKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

impl ApprovalOutcome {
    pub fn allow_once() -> Self {
        Self {
            decision: ApprovalDecisionKind::AllowOnce,
            note: None,
        }
    }

    pub fn allow_always_prefix(note: Option<String>) -> Self {
        Self {
            decision: ApprovalDecisionKind::AllowAlwaysPrefix,
            note,
        }
    }

    pub fn reject(note: Option<String>) -> Self {
        Self {
            decision: ApprovalDecisionKind::Reject,
            note,
        }
    }

    pub fn cancelled() -> Self {
        Self {
            decision: ApprovalDecisionKind::Cancelled,
            note: Some("cancelled".into()),
        }
    }

    pub fn unavailable(reason: impl Into<String>) -> Self {
        Self {
            decision: ApprovalDecisionKind::Unavailable,
            note: Some(reason.into()),
        }
    }

    pub fn is_allowed(&self) -> bool {
        matches!(
            self.decision,
            ApprovalDecisionKind::AllowOnce | ApprovalDecisionKind::AllowAlwaysPrefix
        )
    }
}

#[derive(Debug, Clone)]
pub struct ApprovalRequest {
    pub id: String,
    pub session_id: Option<SessionId>,
    pub tool_name: String,
    pub call_id: Option<ToolCallId>,
    pub reason: Option<String>,
    pub display_reason: Option<BTreeMap<String, String>>,
    pub command_preview: Option<String>,
    pub requested_mode: Option<SandboxMode>,
}

pub struct UserApprovalService {
    ctx: Context,
    policy: RwLock<ApprovalPolicy>,
    session_overrides: RwLock<HashMap<SessionId, ApprovalPolicy>>,
    always_allowed_prefixes: RwLock<HashMap<SessionId, HashSet<String>>>,
}

impl UserApprovalService {
    pub fn new(ctx: &Context, config: UserApprovalConfig) -> Arc<Self> {
        if let Some(proj) = ctx.get::<SessionProjectionRegistry>() {
            let _ = proj.register(Arc::new(ApprovalPolicyProjection {
                default_policy: config.policy,
            }));
        }
        let svc = Arc::new(Self {
            ctx: ctx.clone(),
            policy: RwLock::new(config.policy),
            session_overrides: RwLock::new(HashMap::new()),
            always_allowed_prefixes: RwLock::new(HashMap::new()),
        });
        let weak = Arc::downgrade(&svc);
        let d = ctx.on_emit::<SessionDisposedEvent, _>("session/disposed", move |ev| {
            if let Some(s) = weak.upgrade() {
                s.session_overrides.write().remove(&ev.session_id);
                s.always_allowed_prefixes.write().remove(&ev.session_id);
            }
        });
        ctx.fiber().add_disposer(d);
        ctx.provide_named("approval", Arc::clone(&svc));
        svc
    }

    pub fn policy(&self) -> ApprovalPolicy {
        *self.policy.read()
    }

    pub fn resolve_policy(&self, session: Option<&Session>) -> ApprovalPolicy {
        if let Some(s) = session
            && let Some(proj) = self.ctx.get::<SessionProjectionRegistry>()
            && let Some(val) = proj.state_of(s, PROJECTION_APPROVAL_POLICY)
            && let Some(st) = val.as_str()
            && let Ok(parsed) = ApprovalPolicy::parse_str(st)
        {
            return parsed;
        }
        if let Some(s) = session
            && let Some(over) = self.session_overrides.read().get(s.id()).copied()
        {
            return over;
        }
        *self.policy.read()
    }

    pub fn set_session_policy(
        &self,
        session: Option<&Arc<Session>>,
        policy: ApprovalPolicy,
        source: Option<&str>,
    ) -> anyhow::Result<()> {
        if let Some(s) = session {
            self.session_overrides
                .write()
                .insert(s.id().clone(), policy);
            s.append(
                SessionEventData::ApprovalPolicy {
                    policy: policy.as_str().to_string(),
                    source: source.map(str::to_string),
                },
                None,
                None,
            )?;
        } else {
            *self.policy.write() = policy;
        }
        Ok(())
    }

    /// Synchronous escalation check retained for non-interactive paths and unit checks.
    pub fn check_escalation(&self, justification: Option<&str>) -> Result<(), String> {
        match *self.policy.read() {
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

    /// Interactive approval flow emitting durable `approval/asked` and `approval/decided`
    /// events and dispatching through the `"approval/request"` waterfall hook.
    #[allow(clippy::too_many_arguments)]
    pub async fn request_approval(
        &self,
        dispatch_ctx: Option<&Context>,
        session: Option<&Arc<Session>>,
        tool_name: &str,
        call_id: Option<&ToolCallId>,
        reason: Option<&str>,
        display_reason: Option<&BTreeMap<String, String>>,
        command_preview: Option<&str>,
        requested_mode: Option<SandboxMode>,
    ) -> ApprovalOutcome {
        if self.resolve_policy(session.map(|s| s.as_ref())) == ApprovalPolicy::Never {
            return ApprovalOutcome::allow_once();
        }

        if let (Some(s), Some(cmd)) = (session, command_preview)
            && let Some(prefixes) = self.always_allowed_prefixes.read().get(s.id())
        {
            let trimmed = cmd.trim();
            if prefixes
                .iter()
                .any(|p| trimmed == p || trimmed.starts_with(&format!("{p} ")))
            {
                return ApprovalOutcome::allow_once();
            }
        }

        let approval_id = format!("apr_{}", uuid::Uuid::new_v4());
        if let Some(s) = session {
            let _ = s.append(
                SessionEventData::ApprovalAsked {
                    id: approval_id.clone(),
                    tool_name: tool_name.to_string(),
                    call_id: call_id.cloned(),
                    reason: reason.map(str::to_string),
                },
                None,
                None,
            );
        }

        let req = ApprovalRequest {
            id: approval_id.clone(),
            session_id: session.map(|s| s.id().clone()),
            tool_name: tool_name.to_string(),
            call_id: call_id.cloned(),
            reason: reason.map(str::to_string),
            display_reason: display_reason.cloned(),
            command_preview: command_preview.map(str::to_string),
            requested_mode,
        };

        let why = reason.unwrap_or("").trim().to_string();
        let bus_ctx = dispatch_ctx.unwrap_or(&self.ctx);
        let outcome = bus_ctx
            .waterfall::<ApprovalRequest, ApprovalOutcome, _>("approval/request", req, move |_| {
                Box::pin(async move {
                    let suffix = if why.is_empty() {
                        String::new()
                    } else {
                        format!(" (justification: {why})")
                    };
                    ApprovalOutcome::unavailable(format!(
                        "User approval required under 'ask' policy{suffix}; headless mode cannot prompt interactively. Use --permission-mode danger-full-access or --add-dir to grant access."
                    ))
                })
            })
            .await;

        if outcome.decision == ApprovalDecisionKind::AllowAlwaysPrefix
            && let (Some(s), Some(cmd)) = (session, command_preview)
            && let Some(prefix) = extract_command_prefix(cmd)
        {
            self.always_allowed_prefixes
                .write()
                .entry(s.id().clone())
                .or_default()
                .insert(prefix);
        }

        if let Some(s) = session {
            let _ = s.append(
                SessionEventData::ApprovalDecided {
                    id: approval_id,
                    outcome: serde_json::to_value(&outcome).unwrap_or(Value::Null),
                },
                None,
                None,
            );
        }

        outcome
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn check_escalation_async(
        &self,
        dispatch_ctx: Option<&Context>,
        session: Option<&Arc<Session>>,
        tool_name: &str,
        call_id: Option<&ToolCallId>,
        justification: Option<&str>,
        command_preview: Option<&str>,
        requested_mode: Option<SandboxMode>,
    ) -> Result<(), String> {
        let outcome = self
            .request_approval(
                dispatch_ctx,
                session,
                tool_name,
                call_id,
                justification,
                None,
                command_preview,
                requested_mode,
            )
            .await;
        if outcome.is_allowed() {
            Ok(())
        } else {
            Err(outcome
                .note
                .unwrap_or_else(|| "User rejected tool escalation request".into()))
        }
    }
}

struct UserApprovalToolPort;

impl ToolApprovalPort for UserApprovalToolPort {
    fn request<'a>(
        &'a self,
        ctx: &'a Context,
        session_id: &'a SessionId,
        tool_name: &'a str,
        call_id: Option<&'a ToolCallId>,
        reason: Option<&'a str>,
        display_reason: Option<&'a BTreeMap<String, String>>,
    ) -> BoxFuture<'a, Result<ToolApprovalOutcome, String>> {
        Box::pin(async move {
            let Some(service) = ctx.get::<UserApprovalService>() else {
                return Ok(ToolApprovalOutcome::Unavailable);
            };
            let session = ctx.get::<SessionStore>().and_then(|store| store.get(session_id));
            let outcome = service.request_approval(
                Some(ctx), session.as_ref(), tool_name, call_id, reason,
                display_reason, None, None,
            ).await;
            Ok(match outcome.decision {
                ApprovalDecisionKind::AllowOnce | ApprovalDecisionKind::AllowAlwaysPrefix => ToolApprovalOutcome::Allow,
                ApprovalDecisionKind::Reject => ToolApprovalOutcome::Rejected,
                ApprovalDecisionKind::Cancelled => ToolApprovalOutcome::Cancelled,
                ApprovalDecisionKind::Unavailable => ToolApprovalOutcome::Unavailable,
            })
        })
    }
}

fn extract_command_prefix(cmd: &str) -> Option<String> {
    let mut parts = cmd.split_whitespace();
    let first = parts.next()?;
    let second = parts.next();
    Some(match second {
        Some(s) if !s.starts_with('-') && s.len() <= 32 => format!("{first} {s}"),
        _ => first.to_string(),
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionPresetDefinition {
    pub name: String,
    pub mode: SandboxMode,
    pub approval: ApprovalPolicy,
    #[serde(default)]
    pub description: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionPresetsConfig {
    #[serde(default)]
    pub default_preset: Option<String>,
    #[serde(default)]
    pub presets: Vec<PermissionPresetDefinition>,
}

pub struct PermissionPresetsService {
    ctx: Context,
    presets: RwLock<Vec<PermissionPresetDefinition>>,
    default_preset: RwLock<Option<String>>,
    raw_config: RwLock<Value>,
}

impl PermissionPresetsService {
    pub fn new(ctx: &Context, config: PermissionPresetsConfig) -> Arc<Self> {
        if let Some(proj) = ctx.get::<SessionProjectionRegistry>() {
            let _ = proj.register(Arc::new(PermissionPresetProjection));
        }

        let raw_config = serde_json::to_value(&config).unwrap_or(Value::Null);
        let mut list = default_permission_presets();
        for custom in config.presets {
            if let Some(slot) = list.iter_mut().find(|p| p.name == custom.name) {
                *slot = custom;
            } else {
                list.push(custom);
            }
        }

        let svc = Arc::new(Self {
            ctx: ctx.clone(),
            presets: RwLock::new(list),
            default_preset: RwLock::new(config.default_preset),
            raw_config: RwLock::new(raw_config),
        });
        ctx.provide_named("permissionPresets", Arc::clone(&svc));
        svc
    }

    /// Apply a persisted config and roll back in-memory state if policy application fails.
    pub fn reload_config(&self, config: &Value) -> anyhow::Result<()> {
        let config = parse_permission_presets_config(config.clone())?;
        let raw = serde_json::to_value(&config).unwrap_or(Value::Null);
        let mut list = default_permission_presets();
        for custom in config.presets {
            if let Some(slot) = list.iter_mut().find(|preset| preset.name == custom.name) {
                *slot = custom;
            } else {
                list.push(custom);
            }
        }
        if let Some(default) = &config.default_preset
            && !list.iter().any(|preset| &preset.name == default)
        {
            anyhow::bail!("unknown permission preset {default:?}");
        }
        let previous_presets = self.presets.read().clone();
        let previous_default = self.default_preset.read().clone();
        let previous_raw = self.raw_config.read().clone();
        *self.presets.write() = list;
        *self.default_preset.write() = config.default_preset.clone();
        *self.raw_config.write() = raw.clone();
        self.ctx.provide_named("permission", Arc::new(raw));
        if let Some(default) = config.default_preset
            && let Err(error) = self.apply_preset(None, &default)
        {
            *self.presets.write() = previous_presets;
            *self.default_preset.write() = previous_default;
            *self.raw_config.write() = previous_raw.clone();
            self.ctx.provide_named("permission", Arc::new(previous_raw));
            return Err(error);
        }
        Ok(())
    }

    pub fn list(&self) -> Vec<PermissionPresetDefinition> {
        self.presets.read().clone()
    }

    pub fn get(&self, name: &str) -> Option<PermissionPresetDefinition> {
        self.presets.read().iter().find(|p| p.name == name).cloned()
    }

    pub fn default_preset_name(&self) -> Option<String> {
        self.default_preset.read().clone()
    }

    pub fn apply_preset(
        &self,
        session: Option<&Arc<Session>>,
        preset_name: &str,
    ) -> anyhow::Result<PermissionPresetDefinition> {
        let def = self
            .get(preset_name)
            .ok_or_else(|| anyhow::anyhow!("unknown permission preset {preset_name:?}"))?;
        if let Some(sp) = self.ctx.get::<SandboxPolicyService>() {
            sp.set_session_mode_in(session, def.mode, Some(&format!("preset:{}", def.name)))?;
        }
        if let Some(ap) = self.ctx.get::<UserApprovalService>() {
            ap.set_session_policy(session, def.approval, Some(&format!("preset:{}", def.name)))?;
        }
        if let Some(s) = session {
            s.append(
                SessionEventData::PermissionPreset {
                    preset: def.name.clone(),
                },
                None,
                None,
            )?;
        }
        Ok(def)
    }
}

fn default_permission_presets() -> Vec<PermissionPresetDefinition> {
    vec![
        PermissionPresetDefinition {
            name: "default".into(),
            mode: SandboxMode::ReadOnly,
            approval: ApprovalPolicy::Ask,
            description: "Read-only sandbox with interactive approval on escalations".into(),
        },
        PermissionPresetDefinition {
            name: "read-only".into(),
            mode: SandboxMode::ReadOnly,
            approval: ApprovalPolicy::Ask,
            description: "Read-only sandbox with interactive approval on escalations".into(),
        },
        PermissionPresetDefinition {
            name: "acceptEdits".into(),
            mode: SandboxMode::WorkspaceWrite,
            approval: ApprovalPolicy::Ask,
            description: "Workspace write allowed; outside writes require approval".into(),
        },
        PermissionPresetDefinition {
            name: "workspace-write".into(),
            mode: SandboxMode::WorkspaceWrite,
            approval: ApprovalPolicy::Ask,
            description: "Workspace write allowed; outside writes require approval".into(),
        },
        PermissionPresetDefinition {
            name: "bypassPermissions".into(),
            mode: SandboxMode::DangerFullAccess,
            approval: ApprovalPolicy::Never,
            description: "Full access with automatic approval".into(),
        },
        PermissionPresetDefinition {
            name: "danger-full-access".into(),
            mode: SandboxMode::DangerFullAccess,
            approval: ApprovalPolicy::Never,
            description: "Full access with automatic approval".into(),
        },
        PermissionPresetDefinition {
            name: "plan".into(),
            mode: SandboxMode::ReadOnly,
            approval: ApprovalPolicy::Never,
            description: "Read-only planning preset".into(),
        },
    ]
}

pub struct WorkingDirectoryPlugin;
impl Plugin for WorkingDirectoryPlugin {
    fn name(&self) -> &'static str {
        "working-directory"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let wd = WorkingDirectoryService::new(ctx, None);
            if let Some(sp) = ctx.get::<SystemPromptService>() {
                let ctx_c = ctx.clone();
                let wd_context = Arc::clone(&wd);
                sp.add_context_with_options(
                    ctx,
                    "working-directory:current",
                    dsh_system_prompt::context_orders::WORKING_DIRECTORY,
                    true,
                    false,
                    move |session_id| {
                        let session = ctx_c
                            .get::<SessionStore>()
                            .and_then(|store| store.get(session_id));
                        let cwd = wd_context.resolve_for_session(session.as_deref());
                        Some(format!(
                            "Current working directory: {}.",
                            serde_json::to_string(&cwd.to_string_lossy()).unwrap_or_default()
                        ))
                    },
                );
                let wd_assemble = Arc::clone(&wd);
                let assemble_disposer = ctx.on_waterfall::<
                    (dsh_system_prompt::PromptPresentation, dsh_system_prompt::AssembleContext),
                    Result<dsh_system_prompt::PromptPresentation, String>,
                    _,
                >(
                    "system-prompt/assemble",
                    dsh_cordis::EventOptions::default(),
                    move |(presentation, assembly), next| {
                        let wd = Arc::clone(&wd_assemble);
                        Box::pin(async move {
                            if assembly.scope.is_none() {
                                return next((presentation, assembly)).await;
                            }
                            let Some(session) = assembly.session.clone() else {
                                return next((presentation, assembly)).await;
                            };
                            if assembly.signal.as_ref().is_some_and(|signal| signal()) {
                                return next((presentation, assembly)).await;
                            }
                            let original = session
                                .header()
                                .cwd
                                .clone()
                                .unwrap_or_else(|| wd.fallback_root().to_string_lossy().into_owned());
                            let current = session
                                .snapshot_events()
                                .into_iter()
                                .rev()
                                .find_map(|event| match event.payload {
                                    SessionEventData::WorkingDirectoryChange { cwd } => Some(cwd),
                                    _ => None,
                                })
                                .unwrap_or_else(|| original.clone());
                            let valid = std::fs::metadata(&current)
                                .is_ok_and(|metadata| metadata.is_dir());
                            if assembly.signal.as_ref().is_some_and(|signal| signal()) {
                                return next((presentation, assembly)).await;
                            }
                            let working_directory = if valid {
                                current
                            } else if std::fs::metadata(&original)
                                .is_ok_and(|metadata| metadata.is_dir())
                            {
                                session
                                    .append(
                                        SessionEventData::WorkingDirectoryChange {
                                            cwd: original.clone(),
                                        },
                                        None,
                                        None,
                                    )
                                    .map_err(|error| error.to_string())?;
                                original.clone()
                            } else {
                                return Err(format!(
                                    "working-directory: directory does not exist: {}; the current working directory {} is also unavailable",
                                    serde_json::to_string(&original).unwrap_or_default(),
                                    serde_json::to_string(&current).unwrap_or_default()
                                ));
                            };
                            let mut result = next((presentation, assembly)).await?;
                            let text = format!(
                                "Current working directory: {}.",
                                serde_json::to_string(&working_directory).unwrap_or_default()
                            );
                            if let Some(context) = result
                                .contexts
                                .iter_mut()
                                .find(|context| context.name == "working-directory:current")
                            {
                                context.text = text;
                                context.interpolate = false;
                            } else {
                                result.contexts.push(dsh_system_prompt::AssembledContext {
                                    name: "working-directory:current".into(),
                                    text,
                                    interpolate: false,
                                });
                            }
                            Ok(result)
                        })
                    },
                );
                ctx.fiber().add_disposer(assemble_disposer);
            }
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
                sp.add_context(
                    ctx,
                    "sandbox:policy",
                    dsh_system_prompt::context_orders::SANDBOX_POLICY,
                    move |session_id| {
                        let session = ctx_c
                            .get::<SessionStore>()
                            .and_then(|store| store.get(session_id));
                        let policy = svc_c.resolve(session.as_deref(), None);
                        Some(SandboxPolicyService::render_policy_context(&policy))
                    },
                );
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
            register_tool_approval(ctx, Arc::new(UserApprovalToolPort));
            Ok(())
        })
    }
}

fn parse_permission_presets_config(config: Value) -> anyhow::Result<PermissionPresetsConfig> {
    if config.is_null() {
        return Ok(PermissionPresetsConfig::default());
    }
    let mut parsed: PermissionPresetsConfig = match serde_json::from_value(config.clone()) {
        Ok(parsed) => parsed,
        Err(_error) if config.get("presets").and_then(Value::as_object).is_some() => {
            PermissionPresetsConfig {
                default_preset: config
                    .get("defaultPreset")
                    .and_then(Value::as_str)
                    .map(ToString::to_string),
                presets: Vec::new(),
            }
        }
        Err(error) => return Err(error.into()),
    };
    if parsed.presets.is_empty()
        && let Some(object) = config.get("presets").and_then(Value::as_object)
    {
        for (name, value) in object {
            let mode = value
                .get("mode")
                .or_else(|| value.get("sandbox"))
                .and_then(Value::as_str)
                .unwrap_or("workspace-write");
            let approval = value
                .get("approval")
                .and_then(Value::as_str)
                .unwrap_or("ask");
            parsed.presets.push(PermissionPresetDefinition {
                name: name.clone(),
                mode: SandboxMode::parse_str(mode)?,
                approval: ApprovalPolicy::parse_str(approval)?,
                description: value
                    .get("description")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
            });
        }
    }
    Ok(parsed)
}

struct PermissionLiveApply(Arc<PermissionPresetsService>);

impl ConfigLiveApply for PermissionLiveApply {
    fn apply(&self, config: &Value) -> anyhow::Result<()> {
        self.0.reload_config(config)
    }
}

pub struct PermissionPresetsPlugin;
impl Plugin for PermissionPresetsPlugin {
    fn name(&self) -> &'static str {
        "permission-presets"
    }

    fn config_schema(&self) -> Option<Value> {
        Some(json!({
            "type": "object",
            "dict": {
                "defaultPreset": { "type": "string" },
                "presets": {
                    "type": "array",
                    "inner": {
                        "type": "object",
                        "dict": {
                            "name": { "type": "string" },
                            "description": { "type": "string" },
                            "tools": { "type": "dict", "inner": { "type": "string" } }
                        }
                    }
                }
            }
        }))
    }

    fn config_native(&self) -> Option<Value> {
        self.config_schema()
    }

    fn package_dir(&self) -> Option<&'static str> {
        Some(env!("CARGO_MANIFEST_DIR"))
    }

    fn config_volatile_paths(&self) -> &'static [&'static str] {
        &["defaultPreset", "presets"]
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            ctx.provide_named("permission", Arc::new(config.clone()));
            let cfg = parse_permission_presets_config(config.clone())?;
            let svc = PermissionPresetsService::new(ctx, cfg);
            if let Some(editor) = ctx.get::<ConfigEditorService>() {
                let service = Arc::clone(&svc);
                let disposer = editor.register_live_apply(
                    "permission-presets",
                    Arc::new(PermissionLiveApply(service)),
                );
                ctx.fiber().add_disposer(disposer);
            }
            if let Some(default_name) = svc.default_preset_name() {
                let _ = svc.apply_preset(None, &default_name);
            }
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
    use dsh_cordis::EventOptions;
    use dsh_cordis::ScopeId;
    use dsh_system_prompt::{
        AssembleContext, AssembledContext, PromptPresentation, SystemPromptPlugin,
    };

    async fn working_directory_fixture(
        original: &Path,
        current: Option<&Path>,
        signal: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    ) -> (Context, ScopeId, Arc<Session>, AssembleContext) {
        let root = Context::root();
        SessionProjectionRegistry::new(&root);
        let store = SessionStore::new(root.clone());
        SystemPromptPlugin
            .apply(&root, Value::Null)
            .await
            .unwrap();
        WorkingDirectoryPlugin
            .apply(&root, Value::Null)
            .await
            .unwrap();
        let session = store
            .create(
                SessionId::new(format!("wd-test-{}", uuid::Uuid::new_v4())),
                dsh_session::SessionHeaderMeta {
                    cwd: Some(original.to_string_lossy().into_owned()),
                    ..dsh_session::SessionHeaderMeta::default()
                },
            )
            .unwrap();
        if let Some(current) = current {
            session
                .append(
                    SessionEventData::WorkingDirectoryChange {
                        cwd: current.to_string_lossy().into_owned(),
                    },
                    None,
                    None,
                )
                .unwrap();
        }
        let scope = ScopeId::next();
        let assembly = AssembleContext {
            session: Some(Arc::clone(&session)),
            scope: Some(scope),
            model: "test-model".into(),
            signal,
        };
        (root, scope, session, assembly)
    }

    fn prompt_presentation(contexts: Vec<AssembledContext>) -> PromptPresentation {
        PromptPresentation {
            sections: Vec::new(),
            contexts,
            variables: HashMap::new(),
        }
    }

    async fn assemble_working_directory(
        ctx: &Context,
        presentation: PromptPresentation,
        assembly: AssembleContext,
    ) -> Result<PromptPresentation, String> {
        ctx
            .waterfall(
                "system-prompt/assemble",
                (presentation, assembly),
                |(presentation, _)| {
                    Box::pin(async move { Ok::<_, String>(presentation) })
                },
            )
            .await
    }

    #[tokio::test]
    async fn working_directory_assemble_adds_current_context_for_valid_directory() {
        let dir = tempfile::tempdir().unwrap();
        let working_directory = dir.path().join("valid");
        std::fs::create_dir(&working_directory).unwrap();
        let (root, _scope, _session, assembly) =
            working_directory_fixture(&working_directory, None, None).await;

        let presentation = assemble_working_directory(
            &root,
            prompt_presentation(Vec::new()),
            assembly,
        )
        .await
        .unwrap();
        let context = presentation
            .contexts
            .iter()
            .find(|context| context.name == "working-directory:current")
            .unwrap();
        assert!(context
            .text
            .contains(&serde_json::to_string(&working_directory.to_string_lossy()).unwrap()));
        assert!(!context.interpolate);
    }

    #[tokio::test]
    async fn working_directory_invalid_current_appends_restore_event() {
        let dir = tempfile::tempdir().unwrap();
        let original = dir.path().join("original");
        std::fs::create_dir(&original).unwrap();
        let invalid = dir.path().join("removed");
        let (root, _scope, session, assembly) =
            working_directory_fixture(&original, Some(&invalid), None).await;

        assemble_working_directory(&root, prompt_presentation(Vec::new()), assembly)
            .await
            .unwrap();

        assert!(session.snapshot_events().iter().any(|event| {
            matches!(
                &event.payload,
                SessionEventData::WorkingDirectoryChange { cwd } if cwd == original.to_string_lossy().as_ref()
            )
        }));
    }

    #[tokio::test]
    async fn working_directory_returns_upstream_error_when_both_directories_are_invalid() {
        let dir = tempfile::tempdir().unwrap();
        let original = dir.path().join("missing-original");
        let current = dir.path().join("missing-current");
        let (root, _scope, _session, assembly) =
            working_directory_fixture(&original, Some(&current), None).await;

        let error = match assemble_working_directory(&root, prompt_presentation(Vec::new()), assembly)
            .await
        {
            Ok(_) => panic!("expected invalid working directory error"),
            Err(error) => error,
        };
        assert_eq!(
            error,
            format!(
                "working-directory: directory does not exist: {}; the current working directory {} is also unavailable",
                serde_json::to_string(&original.to_string_lossy()).unwrap(),
                serde_json::to_string(&current.to_string_lossy()).unwrap()
            )
        );
    }

    #[tokio::test]
    async fn working_directory_assemble_adds_missing_context() {
        let dir = tempfile::tempdir().unwrap();
        let working_directory = dir.path().join("valid");
        std::fs::create_dir(&working_directory).unwrap();
        let (root, _scope, _session, assembly) =
            working_directory_fixture(&working_directory, None, None).await;

        let presentation = assemble_working_directory(
            &root,
            prompt_presentation(vec![AssembledContext {
                name: "other".into(),
                text: "keep".into(),
                interpolate: true,
            }]),
            assembly,
        )
        .await
        .unwrap();
        assert!(presentation
            .contexts
            .iter()
            .any(|context| context.name == "working-directory:current"));
    }

    #[tokio::test]
    async fn working_directory_assemble_refreshes_existing_context() {
        let dir = tempfile::tempdir().unwrap();
        let working_directory = dir.path().join("valid");
        std::fs::create_dir(&working_directory).unwrap();
        let (root, _scope, _session, assembly) =
            working_directory_fixture(&working_directory, None, None).await;

        let presentation = assemble_working_directory(
            &root,
            prompt_presentation(vec![AssembledContext {
                name: "working-directory:current".into(),
                text: "stale value".into(),
                interpolate: true,
            }]),
            assembly,
        )
        .await
        .unwrap();
        let contexts: Vec<_> = presentation
            .contexts
            .iter()
            .filter(|context| context.name == "working-directory:current")
            .collect();
        assert_eq!(contexts.len(), 1);
        assert!(contexts[0].text.contains(
            &serde_json::to_string(&working_directory.to_string_lossy()).unwrap()
        ));
        assert!(!contexts[0].interpolate);
    }

    #[tokio::test]
    async fn working_directory_cancelled_listener_passes_presentation_through_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let original = dir.path().join("missing-original");
        let current = dir.path().join("missing-current");
        let signal: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(|| true);
        let (root, _scope, session, assembly) =
            working_directory_fixture(&original, Some(&current), Some(signal)).await;
        let initial = prompt_presentation(vec![AssembledContext {
            name: "working-directory:current".into(),
            text: "untouched".into(),
            interpolate: true,
        }]);
        let mut initial = initial;
        initial.sections.push(dsh_system_prompt::AssembledSection {
            name: "sentinel".into(),
            order: 1.0,
            text: "unchanged section".into(),
            interpolate: false,
            complete: false,
            replacement: None,
            retire: false,
        });
        initial
            .variables
            .insert("sentinel".into(), Some("unchanged variable".into()));

        let presentation = assemble_working_directory(&root, initial, assembly)
            .await
            .unwrap();

        assert_eq!(presentation.contexts.len(), 1);
        assert_eq!(presentation.contexts[0].text, "untouched");
        assert!(presentation.contexts[0].interpolate);
        assert_eq!(presentation.sections.len(), 1);
        assert_eq!(presentation.sections[0].name, "sentinel");
        assert_eq!(presentation.sections[0].text, "unchanged section");
        assert_eq!(
            presentation.variables.get("sentinel"),
            Some(&Some("unchanged variable".into()))
        );
        assert!(session.snapshot_events().iter().all(|event| !matches!(
            &event.payload,
            SessionEventData::WorkingDirectoryChange { cwd } if cwd == original.to_string_lossy().as_ref()
        )));
    }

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
    fn writable_root_derivation_validates_and_deduplicates() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().join("workspace");
        let extra = dir.path().join("extra");
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::create_dir_all(&extra).unwrap();

        let policy = SandboxExecutionPolicy {
            mode: SandboxMode::WorkspaceWrite,
            workspace_root: workspace.clone(),
            additional_writable_roots: vec![extra.clone(), extra.clone()],
        };
        let roots = workspace_writable_roots(&policy).unwrap();
        assert_eq!(
            roots,
            vec![
                canonical_workspace_root(&workspace),
                canonical_workspace_root(&extra)
            ]
        );

        let missing = dir.path().join("missing");
        assert!(validated_additional_root(&missing).is_err());
        let file = dir.path().join("file.txt");
        std::fs::write(&file, b"x").unwrap();
        assert!(validated_additional_root(&file).is_err());

        #[cfg(unix)]
        {
            let link = dir.path().join("extra-link");
            std::os::unix::fs::symlink(&extra, &link).unwrap();
            assert!(validated_additional_root(&link).is_err());
        }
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

    #[tokio::test]
    async fn approval_waterfall_and_permission_presets_persist_durable_projections() {
        let ctx = Context::root();
        let proj = SessionProjectionRegistry::new(&ctx);
        let store = SessionStore::new(ctx.clone());
        let sp = SandboxPolicyService::new(&ctx, SandboxPolicyConfig::default()).unwrap();
        let ap = UserApprovalService::new(
            &ctx,
            UserApprovalConfig {
                policy: ApprovalPolicy::Ask,
            },
        );
        let presets = PermissionPresetsService::new(&ctx, PermissionPresetsConfig::default());

        let session = store
            .create(
                SessionId::new("s1"),
                dsh_session::SessionHeaderMeta::default(),
            )
            .unwrap();
        // Without a handler, ask mode fails closed and persists asked+decided events.
        let denied = ap
            .request_approval(
                None,
                Some(&session),
                "bash",
                None,
                Some("write outside workspace"),
                None,
                Some("git push"),
                Some(SandboxMode::DangerFullAccess),
            )
            .await;
        assert!(!denied.is_allowed());
        assert_eq!(denied.decision, ApprovalDecisionKind::Unavailable);

        // Register interactive handler returning allowAlwaysPrefix once.
        let disp = ctx.on_waterfall::<ApprovalRequest, ApprovalOutcome, _>(
            "approval/request",
            EventOptions::default(),
            |_req, _next| Box::pin(async { ApprovalOutcome::allow_always_prefix(None) }),
        );
        let allowed = ap
            .request_approval(
                None,
                Some(&session),
                "bash",
                None,
                Some("allow git push"),
                None,
                Some("git push origin main"),
                Some(SandboxMode::DangerFullAccess),
            )
            .await;
        assert!(allowed.is_allowed());
        disp.dispose();

        // Cached prefix now permits `git push` even without active waterfall responder.
        let cached = ap
            .request_approval(
                None,
                Some(&session),
                "bash",
                None,
                None,
                None,
                Some("git push --tags"),
                Some(SandboxMode::DangerFullAccess),
            )
            .await;
        assert!(cached.is_allowed());

        // Applying permission preset updates both projections + sandbox/approval state.
        presets
            .apply_preset(Some(&session), "bypassPermissions")
            .unwrap();
        assert_eq!(
            sp.resolve(Some(&session), None).mode,
            SandboxMode::DangerFullAccess
        );
        assert_eq!(ap.resolve_policy(Some(&session)), ApprovalPolicy::Never);
        assert_eq!(
            proj.state_of(&session, PROJECTION_PERMISSION_PRESET),
            Some(Value::String("bypassPermissions".into()))
        );
    }

    #[test]
    fn reload_config_updates_permission_policy_and_rejects_unknown_default() {
        let ctx = Context::root();
        let policy = SandboxPolicyService::new(&ctx, SandboxPolicyConfig::default()).unwrap();
        let approval = UserApprovalService::new(
            &ctx,
            UserApprovalConfig {
                policy: ApprovalPolicy::Ask,
            },
        );
        let presets = PermissionPresetsService::new(&ctx, PermissionPresetsConfig::default());
        presets
            .reload_config(&json!({ "defaultPreset": "read-only", "presets": [] }))
            .unwrap();
        assert_eq!(presets.default_preset_name().as_deref(), Some("read-only"));
        assert_eq!(policy.resolve(None, None).mode, SandboxMode::ReadOnly);
        let error = presets
            .reload_config(&json!({ "defaultPreset": "missing", "presets": [] }))
            .unwrap_err();
        assert!(error.to_string().contains("unknown permission preset"));
        assert_eq!(presets.default_preset_name().as_deref(), Some("read-only"));
        assert_eq!(approval.resolve_policy(None), ApprovalPolicy::Ask);
    }
}
