//! Local filesystem service (`ctx.fs`), file manipulation tools (`read`, `write`, `edit`),
//! and ripgrep-backed search tools (`glob`, `grep`).

pub mod observation;
pub mod patch;
pub mod read_args;
pub mod read_render;
pub mod read_window;
pub mod tool_fs;
pub mod tool_search;
pub mod tool_str_replace;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use dsh_attachment::AttachmentStore;
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_sandbox::{
    SandboxExecutionPolicy, SandboxMode, SandboxPolicyService, WorkingDirectoryService,
    check_write_access,
};
use dsh_session::SessionStore;
use dsh_util::SessionId;
use serde_json::Value;

pub use observation::{FsObservationError, FsObservationPolicyPlugin, FsObservationService};
pub use tool_fs::{ToolFsConfig, ToolFsPlugin};
pub use tool_search::{ToolFsSearchConfig, ToolFsSearchPlugin};
pub use tool_str_replace::{StrReplaceEditorConfig, ToolStrReplaceEditorPlugin};

/// Local filesystem capability (`ctx.fs`) bound to `WorkingDirectoryService`
/// and `SandboxPolicyService`.
pub struct FsLocalService {
    ctx: Context,
}

impl FsLocalService {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let svc = Arc::new(Self { ctx: ctx.clone() });
        ctx.provide_named("fs", Arc::clone(&svc));
        svc
    }

    pub fn resolve_cwd(&self, session_id: &SessionId) -> PathBuf {
        let session = self
            .ctx
            .get::<SessionStore>()
            .and_then(|store| store.get(session_id));
        if let Some(wd) = self.ctx.get::<WorkingDirectoryService>() {
            wd.resolve_for_session(session.as_deref())
        } else if let Some(cwd) = session.as_deref().and_then(|s| s.header().cwd.as_deref()) {
            PathBuf::from(cwd)
        } else {
            std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
        }
    }

    pub fn resolve_path(&self, session_id: &SessionId, raw: &str) -> anyhow::Result<PathBuf> {
        let cwd = self.resolve_cwd(session_id);
        if let Some(wd) = self.ctx.get::<WorkingDirectoryService>() {
            wd.resolve_path(&cwd, raw)
        } else {
            if raw.contains('\0') {
                anyhow::bail!("path must not contain NUL bytes");
            }
            let p = Path::new(raw);
            Ok(if p.is_absolute() {
                p.to_path_buf()
            } else {
                cwd.join(p)
            })
        }
    }

    pub fn policy_for(&self, session_id: &SessionId) -> SandboxExecutionPolicy {
        let session = self
            .ctx
            .get::<SessionStore>()
            .and_then(|store| store.get(session_id));
        if let Some(sp) = self.ctx.get::<SandboxPolicyService>() {
            sp.resolve(session.as_deref(), None)
        } else {
            SandboxExecutionPolicy {
                mode: SandboxMode::DangerFullAccess,
                workspace_root: self.resolve_cwd(session_id),
                additional_writable_roots: Vec::new(),
            }
        }
    }

    pub fn check_write(&self, session_id: &SessionId, target: &Path) -> anyhow::Result<()> {
        let policy = self.policy_for(session_id);
        check_write_access(&policy, target).map_err(|e| anyhow::anyhow!("{e}"))
    }

    pub fn observe_path(&self, session_id: &SessionId, target: &Path) {
        if let Some(obs) = self.ctx.get::<FsObservationService>() {
            obs.record_path(session_id, target);
        }
    }

    pub fn check_observed_write(
        &self,
        session_id: &SessionId,
        target: &Path,
        must_exist_prior: bool,
    ) -> anyhow::Result<()> {
        if let Some(obs) = self.ctx.get::<FsObservationService>() {
            obs.verify_for_write(session_id, target, must_exist_prior)
                .map_err(Into::into)
        } else {
            Ok(())
        }
    }

    pub fn attachment_store(&self) -> Option<Arc<AttachmentStore>> {
        self.ctx.get::<AttachmentStore>()
    }
}

pub struct FsLocalPlugin;

impl Plugin for FsLocalPlugin {
    fn name(&self) -> &'static str {
        "fs-local"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            FsLocalService::new(ctx);
            Ok(())
        })
    }
}

/// Sandbox-enforcing filesystem backend (`@deepseek-ai/dsh-fs-sandbox`),
/// providing `ctx.fs` once `sandboxPolicy` is mounted.
pub struct SandboxedFsPlugin;

impl Plugin for SandboxedFsPlugin {
    fn name(&self) -> &'static str {
        "fs-sandbox"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["sandboxPolicy"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            FsLocalService::new(ctx);
            ctx.provide_named("fsSandbox", Arc::new(()));
            Ok(())
        })
    }
}
