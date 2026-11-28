//! Strict validation and typed schemas for SSH helper IPC (`protocol = 3`)
//! aligned with `@deepseek-ai/dsh-ssh`.

use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const SSH_PROTOCOL_VERSION: u32 = 3;
pub const SSH_MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
pub const SSH_MAX_TEXT_BYTES: usize = 8 * 1024 * 1024;
pub const SSH_MAX_PROCESS_HANDLES: usize = 64;
pub const SSH_MAX_TEXT_STREAMS: usize = 128;

pub fn validate_ssh_host(host: &str) -> anyhow::Result<()> {
    let mut chars = host.chars();
    let Some(first) = chars.next() else {
        anyhow::bail!("ssh: host must not be empty");
    };
    if !first.is_ascii_alphanumeric() {
        anyhow::bail!("ssh: host must start with an ASCII alphanumeric character: {host:?}");
    }
    if !host
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '@' | '-'))
    {
        anyhow::bail!("ssh: invalid character in host {host:?}");
    }
    Ok(())
}

pub fn validate_remote_posix_path(path: &str) -> anyhow::Result<()> {
    if !path.starts_with('/') || path.contains('\0') {
        anyhow::bail!("ssh: expected an absolute POSIX path without NUL, got {path:?}");
    }
    Ok(())
}

pub fn validate_sha256_hex(hex: &str, label: &str) -> anyhow::Result<()> {
    if hex.len() != 64 || !hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        anyhow::bail!("ssh: {label} must be 64 lowercase hex chars");
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum HelperLaunch {
    #[serde(rename_all = "camelCase")]
    NodeScript {
        node: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        bootstrap_path: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        bootstrap_hash: Option<String>,
    },
    Executable,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SshConfig {
    pub host: String,
    pub launch: HelperLaunch,
    pub helper: String,
    pub helper_hash: String,
    pub workspace: String,
    #[serde(default = "default_timeout_ms")]
    pub request_timeout_ms: u64,
    #[serde(default = "default_max_frame_bytes")]
    pub max_frame_bytes: usize,
    #[serde(default = "default_max_pending")]
    pub max_pending: usize,
    #[serde(default = "default_lease_ms")]
    pub lease_ms: u64,
}

fn default_timeout_ms() -> u64 {
    30_000
}
fn default_max_frame_bytes() -> usize {
    SSH_MAX_FRAME_BYTES
}
fn default_max_pending() -> usize {
    128
}
fn default_lease_ms() -> u64 {
    30_000
}

impl SshConfig {
    pub fn validate(&self) -> anyhow::Result<()> {
        validate_ssh_host(&self.host)?;
        validate_remote_posix_path(&self.helper)?;
        validate_sha256_hex(&self.helper_hash, "helperHash")?;
        validate_remote_posix_path(&self.workspace)?;
        if self.request_timeout_ms == 0 || self.request_timeout_ms > i32::MAX as u64 {
            anyhow::bail!("ssh: requestTimeoutMs out of bounds");
        }
        if self.lease_ms == 0 || self.lease_ms > i32::MAX as u64 {
            anyhow::bail!("ssh: leaseMs out of bounds");
        }
        match &self.launch {
            HelperLaunch::Executable => {}
            HelperLaunch::NodeScript {
                node,
                bootstrap_path,
                bootstrap_hash,
            } => {
                validate_remote_posix_path(node)?;
                match (bootstrap_path, bootstrap_hash) {
                    (Some(p), Some(h)) => {
                        validate_remote_posix_path(p)?;
                        validate_sha256_hex(h, "bootstrapHash")?;
                    }
                    (None, None) => {}
                    _ => anyhow::bail!("ssh: bootstrapPath and bootstrapHash must be paired"),
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SshHello {
    pub protocol: u32,
    pub hash: String,
    pub kind: String,
    pub platform: String,
    pub node_version: String,
    pub executable: String,
    pub root: String,
    pub workspace: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bootstrap_hash: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SshFsTarget {
    pub target_key: String,
    pub display_path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SshFsInfo {
    pub version: String,
    #[serde(rename = "type")]
    pub entry_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SshStreamEndpoint {
    pub path: String,
    pub capability: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SshPreparedProcess {
    pub id: String,
    pub streams: BTreeMap<String, SshStreamEndpoint>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SshProcessOutcome {
    pub exit_code: Option<i32>,
    pub signal: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SshRemotePolicy {
    pub mode: String,
    pub workspace_root: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub additional_writable_roots: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SshSpawnSpec {
    pub argv: Vec<String>,
    pub cwd: String,
    #[serde(default)]
    pub env: HashMap<String, Option<String>>,
    pub grace_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub terminal: Option<Value>,
}
