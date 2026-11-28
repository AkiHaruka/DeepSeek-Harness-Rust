#![forbid(unsafe_code)]
//! OpenSSH `ControlMaster` connection lifecycle, askpass state machine,
//! and scope-bound remote filesystem/subprocess/sandbox providers (`ssh`,
//! `fs-ssh`, `subprocess-ssh`, `sandbox-ssh`).

pub mod protocol;
pub mod schemas;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use dsh_sandbox::{SandboxExecutionPolicy, SandboxMode};
use dsh_util::SessionId;
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::process::Command;

pub use protocol::{encode_frame, read_frame, RpcRequestHandler, SshRemoteError, SshRpcMessage, SshRpcPeer};
pub use schemas::{
    validate_remote_posix_path, validate_sha256_hex, validate_ssh_host, HelperLaunch, SshConfig,
    SshFsInfo, SshFsTarget, SshHello, SshPreparedProcess, SshProcessOutcome, SshRemotePolicy,
    SshSpawnSpec, SshStreamEndpoint, SSH_MAX_FRAME_BYTES, SSH_MAX_PROCESS_HANDLES,
    SSH_MAX_TEXT_BYTES, SSH_MAX_TEXT_STREAMS, SSH_PROTOCOL_VERSION,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "stage", rename_all = "kebab-case")]
pub enum AskpassAttemptState {
    Idle,
    Connecting { attempt: u64 },
    Prompting {
        attempt: u64,
        prompt_id: String,
        prompt: String,
        echo: bool,
    },
    Connected { attempt: u64 },
    Failed { attempt: u64, error: String },
}

/// Non-reconnecting concurrency state machine preventing stale SSH UI prompts
/// from overwriting active authentication attempts.
pub struct SshAskpassMachine {
    state: RwLock<AskpassAttemptState>,
    next_attempt: Mutex<u64>,
}

impl Default for SshAskpassMachine {
    fn default() -> Self {
        Self {
            state: RwLock::new(AskpassAttemptState::Idle),
            next_attempt: Mutex::new(1),
        }
    }
}

impl SshAskpassMachine {
    pub fn start_attempt(&self) -> u64 {
        let mut n = self.next_attempt.lock();
        let id = *n;
        *n += 1;
        *self.state.write() = AskpassAttemptState::Connecting { attempt: id };
        id
    }

    pub fn begin_prompt(
        &self,
        attempt: u64,
        prompt_id: String,
        prompt: String,
        echo: bool,
    ) -> anyhow::Result<()> {
        let mut st = self.state.write();
        match *st {
            AskpassAttemptState::Connecting { attempt: a }
            | AskpassAttemptState::Prompting { attempt: a, .. }
                if a == attempt =>
            {
                *st = AskpassAttemptState::Prompting {
                    attempt,
                    prompt_id,
                    prompt,
                    echo,
                };
                Ok(())
            }
            _ => anyhow::bail!("ssh askpass: stale attempt {attempt}"),
        }
    }

    pub fn answer_prompt(&self, attempt: u64, prompt_id: &str) -> anyhow::Result<()> {
        let mut st = self.state.write();
        match &*st {
            AskpassAttemptState::Prompting {
                attempt: a,
                prompt_id: pid,
                ..
            } if *a == attempt && pid == prompt_id => {
                *st = AskpassAttemptState::Connecting { attempt };
                Ok(())
            }
            _ => anyhow::bail!("ssh askpass: stale prompt reply ({attempt}, {prompt_id})"),
        }
    }

    pub fn mark_connected(&self, attempt: u64) {
        let mut st = self.state.write();
        if matches!(
            *st,
            AskpassAttemptState::Connecting { attempt: a }
                | AskpassAttemptState::Prompting { attempt: a, .. }
                if a == attempt
        ) {
            *st = AskpassAttemptState::Connected { attempt };
        }
    }

    pub fn mark_failed(&self, attempt: u64, error: impl Into<String>) {
        let mut st = self.state.write();
        if matches!(
            *st,
            AskpassAttemptState::Connecting { attempt: a }
                | AskpassAttemptState::Prompting { attempt: a, .. }
                if a == attempt
        ) {
            *st = AskpassAttemptState::Failed {
                attempt,
                error: error.into(),
            };
        }
    }

    pub fn state(&self) -> AskpassAttemptState {
        self.state.read().clone()
    }
}

/// Build an OpenSSH command line configured with safe `ControlMaster` multiplexing and `BatchMode`.
pub fn build_openssh_command(
    ssh_bin: &str,
    config: &SshConfig,
    control_path: &Path,
    interactive_askpass: Option<&Path>,
) -> anyhow::Result<Command> {
    config.validate()?;
    let mut cmd = Command::new(ssh_bin);
    cmd.args([
        "-T",
        "-o",
        "ControlMaster=auto",
        "-o",
        "ControlPersist=300",
        "-o",
        &format!("ControlPath={}", control_path.display()),
        "-o",
        "ServerAliveInterval=15",
        "-o",
        "ServerAliveCountMax=3",
    ]);
    if let Some(askpass) = interactive_askpass {
        cmd.env("SSH_ASKPASS", askpass);
        cmd.env("SSH_ASKPASS_REQUIRE", "force");
    } else {
        cmd.args(["-o", "BatchMode=yes"]);
    }
    let remote_cmd = match &config.launch {
        HelperLaunch::Executable => format!("exec {} --stdio", shell_escape_posix(&config.helper)),
        HelperLaunch::NodeScript {
            node,
            bootstrap_path,
            ..
        } => {
            if let Some(bp) = bootstrap_path {
                format!(
                    "DSH_PTC_BOOTSTRAP={} exec {} {} --stdio",
                    shell_escape_posix(bp),
                    shell_escape_posix(node),
                    shell_escape_posix(&config.helper)
                )
            } else {
                format!(
                    "exec {} {} --stdio",
                    shell_escape_posix(node),
                    shell_escape_posix(&config.helper)
                )
            }
        }
    };
    cmd.arg(&config.host).arg(remote_cmd);
    Ok(cmd)
}

fn shell_escape_posix(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for ch in s.chars() {
        if ch == '\'' {
            out.push_str("'\"'\"'");
        } else {
            out.push(ch);
        }
    }
    out.push('\'');
    out
}

/// Verify remote helper handshake against expected protocol, hash, and workspace.
pub fn verify_hello_handshake(expected: &SshConfig, hello: &SshHello) -> anyhow::Result<()> {
    if hello.protocol != SSH_PROTOCOL_VERSION {
        anyhow::bail!(
            "ssh: helper protocol mismatch (expected {}, got {})",
            SSH_PROTOCOL_VERSION,
            hello.protocol
        );
    }
    if hello.hash != expected.helper_hash {
        anyhow::bail!(
            "ssh: helper SHA-256 mismatch (expected {}, got {})",
            expected.helper_hash,
            hello.hash
        );
    }
    validate_remote_posix_path(&hello.root)?;
    validate_remote_posix_path(&hello.executable)?;
    validate_remote_posix_path(&hello.workspace)?;
    if let HelperLaunch::NodeScript {
        bootstrap_hash: Some(ref expected_bs),
        ..
    } = expected.launch
        && hello.bootstrap_hash.as_deref() != Some(expected_bs.as_str())
    {
        anyhow::bail!("ssh: helper PTC bootstrap SHA-256 mismatch");
    }
    Ok(())
}

/// Active SSH connection session (`ctx.ssh`) wrapping an authenticated `SshRpcPeer`.
pub struct SshConnection {
    config: SshConfig,
    peer: RwLock<Option<Arc<SshRpcPeer>>>,
    hello: RwLock<Option<SshHello>>,
    pub askpass: SshAskpassMachine,
    closed: RwLock<bool>,
}

impl SshConnection {
    pub fn new(config: SshConfig) -> anyhow::Result<Arc<Self>> {
        config.validate()?;
        Ok(Arc::new(Self {
            config,
            peer: RwLock::new(None),
            hello: RwLock::new(None),
            askpass: SshAskpassMachine::default(),
            closed: RwLock::new(false),
        }))
    }

    pub async fn attach_stream<R, W>(
        &self,
        reader: R,
        writer: W,
        handler: RpcRequestHandler,
    ) -> anyhow::Result<SshHello>
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let attempt = self.askpass.start_attempt();
        let peer = SshRpcPeer::spawn(
            reader,
            writer,
            self.config.max_frame_bytes,
            self.config.max_pending,
            handler,
        );
        let timeout = Duration::from_millis(self.config.request_timeout_ms);
        let raw_hello = peer
            .request(
                "hello",
                json!({
                    "protocol": SSH_PROTOCOL_VERSION,
                    "workspace": self.config.workspace,
                    "leaseMs": self.config.lease_ms,
                }),
                timeout,
            )
            .await;

        match raw_hello {
            Ok(v) => {
                let hello: SshHello = serde_json::from_value(v)?;
                verify_hello_handshake(&self.config, &hello)?;
                *self.peer.write() = Some(peer);
                *self.hello.write() = Some(hello.clone());
                self.askpass.mark_connected(attempt);
                Ok(hello)
            }
            Err(err) => {
                peer.close_all();
                self.askpass.mark_failed(attempt, err.to_string());
                Err(err)
            }
        }
    }

    pub async fn request(&self, method: &str, params: Value) -> anyhow::Result<Value> {
        if *self.closed.read() {
            anyhow::bail!("ssh connection is closed");
        }
        let peer = self
            .peer
            .read()
            .clone()
            .ok_or_else(|| anyhow::anyhow!("ssh helper is not connected"))?;
        peer.request(
            method,
            params,
            Duration::from_millis(self.config.request_timeout_ms),
        )
        .await
    }

    pub fn hello(&self) -> Option<SshHello> {
        self.hello.read().clone()
    }

    pub fn config(&self) -> &SshConfig {
        &self.config
    }

    pub fn close_sync(&self) {
        *self.closed.write() = true;
        if let Some(peer) = self.peer.write().take() {
            peer.close_all();
        }
    }
}

/// Remote filesystem client (`@deepseek-ai/dsh-fs-ssh`).
pub struct SshFileSystem {
    conn: Arc<SshConnection>,
}

impl SshFileSystem {
    pub fn new(conn: Arc<SshConnection>) -> Arc<Self> {
        Arc::new(Self { conn })
    }

    pub async fn resolve(&self, path: &str) -> anyhow::Result<SshFsTarget> {
        let v = self
            .conn
            .request("fs.resolve", json!({ "path": path }))
            .await?;
        Ok(serde_json::from_value(v)?)
    }

    pub async fn stat(&self, target: &SshFsTarget) -> anyhow::Result<SshFsInfo> {
        let v = self
            .conn
            .request("fs.stat", json!({ "target": target }))
            .await?;
        Ok(serde_json::from_value(v)?)
    }

    pub async fn read_text(&self, target: &SshFsTarget) -> anyhow::Result<Value> {
        self.conn
            .request("fs.read", json!({ "target": target }))
            .await
    }

    pub async fn write_text(
        &self,
        target: &SshFsTarget,
        content: &str,
        policy: &SshRemotePolicy,
        intent: Value,
    ) -> anyhow::Result<Value> {
        self.conn
            .request(
                "fs.write",
                json!({
                    "target": target,
                    "content": content,
                    "policy": policy,
                    "intent": intent,
                }),
            )
            .await
    }

    pub async fn edit_text(
        &self,
        target: &SshFsTarget,
        old_string: &str,
        new_string: &str,
        replace_all: bool,
        expected_version: Option<&str>,
        policy: &SshRemotePolicy,
    ) -> anyhow::Result<Value> {
        self.conn
            .request(
                "fs.edit",
                json!({
                    "target": target,
                    "edit": {
                        "oldString": old_string,
                        "newString": new_string,
                        "replaceAll": replace_all,
                    },
                    "expectedVersion": expected_version,
                    "policy": policy,
                }),
            )
            .await
    }

    pub async fn delete_file(
        &self,
        target: &SshFsTarget,
        expected_version: Option<&str>,
        policy: &SshRemotePolicy,
    ) -> anyhow::Result<Value> {
        self.conn
            .request(
                "fs.delete",
                json!({
                    "target": target,
                    "expected": expected_version.map(|v| json!({ "version": v })),
                    "policy": policy,
                }),
            )
            .await
    }
}

/// Remote subprocess launcher (`@deepseek-ai/dsh-subprocess-ssh`).
pub struct SshSubprocessRuntime {
    conn: Arc<SshConnection>,
}

impl SshSubprocessRuntime {
    pub fn new(conn: Arc<SshConnection>) -> Arc<Self> {
        Arc::new(Self { conn })
    }

    pub async fn prepare(&self, spec: &SshSpawnSpec) -> anyhow::Result<SshPreparedProcess> {
        validate_remote_posix_path(&spec.cwd)?;
        if spec.argv.is_empty() || spec.argv.iter().any(|a| a.contains('\0')) {
            anyhow::bail!("ssh: spawn argv must be non-empty without NUL bytes");
        }
        let v = self
            .conn
            .request("process.prepare", serde_json::to_value(spec)?)
            .await?;
        Ok(serde_json::from_value(v)?)
    }

    pub async fn start(&self, process_id: &str) -> anyhow::Result<SshProcessOutcome> {
        let v = self
            .conn
            .request("process.start", json!({ "id": process_id }))
            .await?;
        Ok(serde_json::from_value(v)?)
    }

    pub async fn terminate(&self, process_id: &str) -> anyhow::Result<()> {
        let _ = self
            .conn
            .request("process.terminate", json!({ "id": process_id }))
            .await?;
        Ok(())
    }
}

/// Remote Landlock/sandbox policy negotiator (`@deepseek-ai/dsh-sandbox-ssh`).
pub struct SshSandboxProvider {
    conn: Arc<SshConnection>,
}

impl SshSandboxProvider {
    pub fn new(conn: Arc<SshConnection>) -> Arc<Self> {
        Arc::new(Self { conn })
    }

    pub fn policy_from_local(
        &self,
        local: &SandboxExecutionPolicy,
        session_id: Option<&SessionId>,
    ) -> anyhow::Result<SshRemotePolicy> {
        let root = local.workspace_root.to_string_lossy().replace('\\', "/");
        validate_remote_posix_path(&root)?;
        let mut extra = Vec::with_capacity(local.additional_writable_roots.len());
        for r in &local.additional_writable_roots {
            let s = r.to_string_lossy().replace('\\', "/");
            validate_remote_posix_path(&s)?;
            extra.push(s);
        }
        Ok(SshRemotePolicy {
            mode: match local.mode {
                SandboxMode::ReadOnly => "read-only".to_string(),
                SandboxMode::WorkspaceWrite => "workspace-write".to_string(),
                SandboxMode::DangerFullAccess => "danger-full-access".to_string(),
            },
            workspace_root: root,
            additional_writable_roots: if extra.is_empty() { None } else { Some(extra) },
            session_id: session_id.map(|s| s.as_str().to_string()),
        })
    }

    pub async fn check_availability(&self) -> anyhow::Result<bool> {
        let v = self.conn.request("sandbox.status", json!({})).await?;
        Ok(v.get("available").and_then(|x| x.as_bool()).unwrap_or(false))
    }
}

/// Cordis plugin binding SSH connection configuration (`"ssh"`).
pub struct SshPlugin;

impl Plugin for SshPlugin {
    fn name(&self) -> &'static str {
        "ssh"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            if config.is_null() {
                return Ok(());
            }
            let cfg: SshConfig = serde_json::from_value(config)?;
            let conn = SshConnection::new(cfg)?;
            ctx.provide_named("ssh", Arc::clone(&conn));
            ctx.provide_named("fsSsh", SshFileSystem::new(Arc::clone(&conn)));
            ctx.provide_named("subprocessSsh", SshSubprocessRuntime::new(Arc::clone(&conn)));
            ctx.provide_named("sandboxSsh", SshSandboxProvider::new(Arc::clone(&conn)));

            let c_drop = Arc::clone(&conn);
            ctx.fiber().add_disposer(Disposer::new(move || {
                c_drop.close_sync();
            }));
            Ok(())
        })
    }
}

/// Register SSH providers inside a dedicated workspace `dsh_scope::create_scope` layer.
pub fn register_ssh_scope(
    ctx: &Context,
    conn: &Arc<SshConnection>,
) -> anyhow::Result<dsh_scope::ScopeHandle> {
    let handle = dsh_scope::create_scope(ctx, "ssh", ctx.scope())?;
    handle.ctx.provide_named("ssh", Arc::clone(conn));
    handle
        .ctx
        .provide_named("fsSsh", SshFileSystem::new(Arc::clone(conn)));
    handle
        .ctx
        .provide_named("subprocessSsh", SshSubprocessRuntime::new(Arc::clone(conn)));
    handle
        .ctx
        .provide_named("sandboxSsh", SshSandboxProvider::new(Arc::clone(conn)));
    Ok(handle)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn sample_cfg() -> SshConfig {
        SshConfig {
            host: "devbox.internal".into(),
            launch: HelperLaunch::Executable,
            helper: "/home/dev/.dsh/helpers/dsh-helper".into(),
            helper_hash: "a".repeat(64),
            workspace: "/home/dev/repo".into(),
            request_timeout_ms: 5_000,
            max_frame_bytes: SSH_MAX_FRAME_BYTES,
            max_pending: 32,
            lease_ms: 30_000,
        }
    }

    #[test]
    fn validates_host_paths_hashes_and_askpass_attempts() {
        assert!(validate_ssh_host("user@my-host.internal").is_ok());
        assert!(validate_ssh_host("-oProxyCommand=evil").is_err());
        assert!(validate_remote_posix_path("/tmp/work").is_ok());
        assert!(validate_remote_posix_path("relative/path").is_err());
        assert!(validate_sha256_hex(&"0123456789abcdef".repeat(4), "h").is_ok());
        assert!(validate_sha256_hex("BAD", "h").is_err());

        let m = SshAskpassMachine::default();
        let a1 = m.start_attempt();
        m.begin_prompt(a1, "p1".into(), "Passphrase:".into(), false)
            .unwrap();
        let a2 = m.start_attempt();
        // Attempt 1 prompt reply cannot overwrite attempt 2.
        assert!(m.answer_prompt(a1, "p1").is_err());
        m.mark_connected(a2);
        assert!(matches!(
            m.state(),
            AskpassAttemptState::Connected { attempt } if attempt == a2
        ));
    }

    #[tokio::test]
    async fn framed_duplex_rpc_handshake_fs_and_subprocess_roundtrip() {
        let cfg = sample_cfg();
        let expected_hash = cfg.helper_hash.clone();
        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let (c_read, c_write) = tokio::io::split(client_io);
        let (s_read, s_write) = tokio::io::split(server_io);

        let _helper_peer = SshRpcPeer::spawn(
            s_read,
            s_write,
            SSH_MAX_FRAME_BYTES,
            32,
            Arc::new(move |method, params| {
                let hash = expected_hash.clone();
                Box::pin(async move {
                    match method.as_str() {
                        "hello" => Ok(json!({
                            "protocol": SSH_PROTOCOL_VERSION,
                            "hash": hash,
                            "kind": "executable",
                            "platform": "linux",
                            "nodeVersion": "v22.0.0",
                            "executable": "/home/dev/.dsh/helpers/dsh-helper",
                            "root": "/tmp/dsh-ssh-1",
                            "workspace": params["workspace"].as_str().unwrap_or("/home/dev/repo")
                        })),
                        "fs.resolve" => {
                            let p = params["path"].as_str().unwrap_or("");
                            Ok(json!({ "targetKey": format!("/home/dev/repo/{p}"), "displayPath": p }))
                        }
                        "fs.read" => Ok(json!({ "content": "remote bytes\n", "version": "v1" })),
                        "process.prepare" => Ok(json!({ "id": "proc-1", "streams": {} })),
                        "process.start" => Ok(json!({ "exitCode": 0, "signal": Value::Null })),
                        other => Err(SshRemoteError {
                            message: format!("unknown method {other}"),
                            code: Some("METHOD_NOT_FOUND".into()),
                        }),
                    }
                })
            }),
        );

        let conn = SshConnection::new(cfg).unwrap();
        let hello = conn
            .attach_stream(
                c_read,
                c_write,
                Arc::new(|_, _| Box::pin(async { Ok(Value::Null) })),
            )
            .await
            .unwrap();
        assert_eq!(hello.workspace, "/home/dev/repo");

        let fs = SshFileSystem::new(Arc::clone(&conn));
        let target = fs.resolve("Cargo.toml").await.unwrap();
        assert_eq!(target.target_key, "/home/dev/repo/Cargo.toml");
        let content = fs.read_text(&target).await.unwrap();
        assert_eq!(content["content"], "remote bytes\n");

        let sub = SshSubprocessRuntime::new(Arc::clone(&conn));
        let prep = sub
            .prepare(&SshSpawnSpec {
                argv: vec!["pwd".into()],
                cwd: "/home/dev/repo".into(),
                env: HashMap::new(),
                grace_ms: 1000,
                terminal: None,
            })
            .await
            .unwrap();
        let out = sub.start(&prep.id).await.unwrap();
        assert_eq!(out.exit_code, Some(0));
    }
}
