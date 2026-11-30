use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use base64::Engine;
use dsh_attachment::{AttachmentStore, ImageAttachmentRef, SaveImageAttachment};
use dsh_cordis::{BoxFuture, Context, Disposer};
use dsh_credentials::CredentialsService;
use dsh_gateway::WebServerHandle;
use dsh_llm::{ContentBlock, LlmRuntime, ToolSchema};
use dsh_system_prompt::{
    PromptSectionProvider, SystemPromptService, compare_names, section_orders,
};
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, mpsc};

use crate::oauth::{McpOAuthAttemptView, McpOAuthAuthorization};
use crate::oauth_credentials::{
    McpAuthorizationReason, McpAuthorizationRequired, McpOAuthCredentials, assert_oauth_url,
};
use crate::oauth_options::{McpOAuthConfig, McpOAuthConfigInput};
use crate::transport::{McpClient, McpRemoteTool};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpServerConfig {
    #[serde(default)]
    pub command: Option<String>,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: HashMap<String, String>,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    #[serde(default, serialize_with = "serialize_mcp_oauth_config")]
    pub oauth: Option<McpOAuthConfigInput>,
    #[serde(default)]
    pub load_mode: Option<String>,
    #[serde(default)]
    pub tool_loading: Option<String>,
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default = "default_tool_call_timeout_ms")]
    pub tool_call_timeout_ms: u64,
    #[serde(default)]
    pub startup_timeout_ms: Option<u64>,
    #[serde(default = "default_close_timeout_ms")]
    pub close_timeout_ms: u64,
    #[serde(default)]
    pub fail_on_startup_error: bool,
    #[serde(default = "default_max_instruction_bytes")]
    pub max_instruction_bytes: usize,
    #[serde(default = "default_catalog_description_max_length")]
    pub catalog_description_max_length: usize,
    #[serde(default)]
    pub reconnect: McpReconnectConfig,
}

impl Default for McpServerConfig {
    fn default() -> Self {
        Self {
            command: None,
            args: Vec::new(),
            env: HashMap::new(),
            cwd: None,
            url: None,
            headers: HashMap::new(),
            oauth: None,
            load_mode: None,
            tool_loading: None,
            enabled: None,
            tool_call_timeout_ms: default_tool_call_timeout_ms(),
            startup_timeout_ms: None,
            close_timeout_ms: default_close_timeout_ms(),
            fail_on_startup_error: false,
            max_instruction_bytes: default_max_instruction_bytes(),
            catalog_description_max_length: default_catalog_description_max_length(),
            reconnect: McpReconnectConfig::default(),
        }
    }
}

fn default_tool_call_timeout_ms() -> u64 {
    60_000
}
fn default_close_timeout_ms() -> u64 {
    5_000
}
fn default_max_instruction_bytes() -> usize {
    32_768
}
fn default_catalog_description_max_length() -> usize {
    160
}

fn reconnect_delay(initial_delay_ms: u64, max_delay_ms: u64, failed_attempts: usize) -> u64 {
    let exponent = u32::try_from(failed_attempts.saturating_sub(1)).unwrap_or(u32::MAX);
    initial_delay_ms
        .saturating_mul(1u64.checked_shl(exponent).unwrap_or(u64::MAX))
        .min(max_delay_ms)
}

fn next_failed_attempt_count(
    failed_attempts: usize,
    connected_for: Option<std::time::Duration>,
    stable_duration: std::time::Duration,
) -> usize {
    let failed_attempts = if connected_for.is_some_and(|duration| duration >= stable_duration) {
        0
    } else {
        failed_attempts
    };
    failed_attempts.saturating_add(1)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpReconnectConfig {
    #[serde(default = "default_reconnect_enabled")]
    pub enabled: bool,
    #[serde(default = "default_reconnect_initial_delay_ms")]
    pub initial_delay_ms: u64,
    #[serde(default = "default_reconnect_max_delay_ms")]
    pub max_delay_ms: u64,
    #[serde(default = "default_reconnect_max_attempts")]
    pub max_attempts: usize,
}

impl Default for McpReconnectConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            initial_delay_ms: 500,
            max_delay_ms: 30_000,
            max_attempts: 10,
        }
    }
}

fn default_reconnect_enabled() -> bool {
    true
}
fn default_reconnect_initial_delay_ms() -> u64 {
    500
}
fn default_reconnect_max_delay_ms() -> u64 {
    30_000
}
fn default_reconnect_max_attempts() -> usize {
    10
}

impl McpServerConfig {
    pub fn resolved_oauth(&self) -> anyhow::Result<Option<McpOAuthConfig>> {
        let Some(input) = self.oauth.clone() else {
            return Ok(None);
        };
        if self
            .headers
            .keys()
            .any(|key| key.eq_ignore_ascii_case("authorization"))
        {
            anyhow::bail!("MCP OAuth cannot be configured with an Authorization header");
        }
        McpOAuthConfig::resolve(input).map(Some)
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled.unwrap_or(true)
    }

    pub fn is_on_demand(&self) -> bool {
        self.tool_loading
            .as_deref()
            .or(self.load_mode.as_deref())
            .is_some_and(|mode| mode.eq_ignore_ascii_case("on-demand"))
    }

    pub fn transport_kind(&self) -> &'static str {
        if self.url.as_deref().is_some_and(|u| !u.trim().is_empty()) {
            "http"
        } else {
            "stdio"
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpManagerConfig {
    #[serde(default)]
    pub servers: HashMap<String, McpServerConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpToolInfo {
    pub name: String,
    pub registered_name: String,
    pub description: String,
    pub input_schema: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpServerStatus {
    pub name: String,
    pub transport: String,
    pub load_mode: String,
    pub status: String,
    pub error: Option<String>,
    pub tools: Vec<McpToolInfo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authorization: Option<McpOAuthAttemptView>,
}

#[derive(Default)]
struct McpPromptSnapshot {
    instructions: String,
    catalog: String,
}

type SharedPromptSnapshot = Arc<RwLock<McpPromptSnapshot>>;

async fn confirm_generation_close<OldClose, NewClose>(
    old_close: OldClose,
    new_close: NewClose,
    timeout: std::time::Duration,
) -> anyhow::Result<()>
where
    OldClose: std::future::Future<Output = bool>,
    NewClose: std::future::Future<Output = bool>,
{
    if tokio::time::timeout(timeout, old_close)
        .await
        .unwrap_or(false)
    {
        return Ok(());
    }
    let _ = tokio::time::timeout(timeout, new_close).await;
    anyhow::bail!("MCP connection cleanup was not confirmed")
}

fn set_runtime_error(runtime: &mut ServerRuntime, error: &anyhow::Error) {
    if error.downcast_ref::<McpAuthorizationRequired>().is_some() {
        runtime.status = "waiting-authorization".to_string();
        runtime.error = Some(error.to_string());
    } else {
        runtime.status = "error".to_string();
        runtime.error = Some(error.to_string());
    }
}
struct ServerRuntime {
    config: McpServerConfig,
    prompt: SharedPromptSnapshot,
    client: Option<Arc<McpClient>>,
    status: String,
    error: Option<String>,
    tools: Vec<McpToolInfo>,
    disposers: Vec<Disposer>,
    oauth_disposers: Vec<Disposer>,
    oauth_owner: Option<Arc<McpOAuthAuthorization>>,
    generation: u64,
    failed_attempts: usize,
    connected_at: Option<std::time::Instant>,
}

pub struct McpManagerService {
    ctx: Context,
    system_prompt: Option<Arc<SystemPromptService>>,
    servers: Mutex<HashMap<String, ServerRuntime>>,
    tools: Arc<ToolsService>,
    credentials: Option<Arc<CredentialsService>>,
    tools_changed_tx: mpsc::UnboundedSender<String>,
    tools_changed_rx: Mutex<Option<mpsc::UnboundedReceiver<String>>>,
}

impl McpManagerService {
    pub fn new(
        config: McpManagerConfig,
        tools: Arc<ToolsService>,
        credentials: Option<Arc<CredentialsService>>,
        ctx: Context,
        system_prompt: Option<Arc<SystemPromptService>>,
    ) -> Self {
        let (tools_changed_tx, tools_changed_rx) = mpsc::unbounded_channel();
        let mut servers = HashMap::new();
        for (name, cfg) in config.servers {
            let status = if cfg.is_enabled() {
                "disconnected".to_string()
            } else {
                "disabled".to_string()
            };
            let oauth_disposers = cfg
                .resolved_oauth()
                .ok()
                .flatten()
                .map(|oauth| {
                    let key = oauth.credential_key().to_string();
                    let server = name.clone();
                    let tx = tools_changed_tx.clone();
                    vec![
                        ctx.on_emit("credentials/record-updated", move |updated: &String| {
                            if updated == &key {
                                let _ = tx.send(format!("oauth:{server}"));
                            }
                        }),
                    ]
                })
                .unwrap_or_default();
            servers.insert(
                name,
                ServerRuntime {
                    config: cfg,
                    prompt: Arc::new(RwLock::new(McpPromptSnapshot::default())),
                    client: None,
                    status,
                    error: None,
                    tools: Vec::new(),
                    disposers: Vec::new(),
                    oauth_disposers,
                    oauth_owner: None,
                    generation: 0,
                    failed_attempts: 0,
                    connected_at: None,
                },
            );
        }
        Self {
            ctx,
            system_prompt,
            servers: Mutex::new(servers),
            tools,
            credentials,
            tools_changed_tx,
            tools_changed_rx: Mutex::new(Some(tools_changed_rx)),
        }
    }

    /// Spawn a background task reloading tool schemas whenever a connected MCP server
    /// sends `notifications/tools/list_changed`.
    pub fn spawn_notification_listener(self: &Arc<Self>) {
        let this = Arc::clone(self);
        if let Ok(mut guard) = self.tools_changed_rx.try_lock()
            && let Some(mut rx) = guard.take()
        {
            tokio::spawn(async move {
                while let Some(event) = rx.recv().await {
                    let (server_name, reconnect) = event
                        .strip_prefix("oauth:")
                        .map(|name| (name.to_string(), true))
                        .unwrap_or((event, false));
                    let result = if reconnect {
                        this.load_server_tools_internal(&server_name, true).await
                    } else {
                        this.load_server_tools(&server_name).await
                    };
                    if let Err(err) = result {
                        tracing::warn!(
                            server = %server_name,
                            error = %err,
                            "failed reloading MCP tools after a connection change"
                        );
                    }
                }
            });
        }
    }

    pub async fn authorize_server(&self, name: &str) -> anyhow::Result<Arc<McpOAuthAuthorization>> {
        let mut guard = self.servers.lock().await;
        let runtime = guard
            .get_mut(name)
            .ok_or_else(|| anyhow::anyhow!("MCP server not found: {name}"))?;
        if let Some(owner) = &runtime.oauth_owner {
            return Ok(Arc::clone(owner));
        }
        let oauth = runtime
            .config
            .resolved_oauth()?
            .ok_or_else(|| anyhow::anyhow!("MCP OAuth is not configured"))?;
        let url = runtime
            .config
            .url
            .as_deref()
            .filter(|url| !url.trim().is_empty())
            .ok_or_else(|| anyhow::anyhow!("MCP OAuth requires an HTTP server URL"))?;
        let url = self.expand(url)?;
        let web_server = self
            .ctx
            .get::<WebServerHandle>()
            .ok_or_else(|| anyhow::anyhow!("Web server is unavailable"))?;
        let ctx = self.ctx.clone();
        let server = name.to_string();
        let owner = Arc::new(McpOAuthAuthorization::new(
            &self.ctx,
            name,
            url,
            oauth,
            web_server.base_url(),
            runtime.config.close_timeout_ms,
            move || ctx.emit("mcp-manager/status", &server),
        )?);
        runtime.oauth_owner = Some(Arc::clone(&owner));
        Ok(owner)
    }

    pub async fn start_authorization(&self, name: &str) -> anyhow::Result<McpOAuthAttemptView> {
        self.authorize_server(name).await?.start().await
    }

    pub async fn cancel_authorization(&self, name: &str, id: &str) -> anyhow::Result<()> {
        let owner = self
            .servers
            .lock()
            .await
            .get(name)
            .and_then(|runtime| runtime.oauth_owner.clone());
        if let Some(owner) = owner {
            owner.cancel(id).await?;
        }
        Ok(())
    }

    pub async fn sign_out(&self, name: &str) -> anyhow::Result<()> {
        let (owner, key, config_snapshot) = {
            let guard = self.servers.lock().await;
            let runtime = guard
                .get(name)
                .ok_or_else(|| anyhow::anyhow!("MCP server not found: {name}"))?;
            let oauth = runtime
                .config
                .resolved_oauth()?
                .ok_or_else(|| anyhow::anyhow!("MCP OAuth is not configured"))?;
            (
                runtime.oauth_owner.clone(),
                oauth.credential_key().to_string(),
                serde_json::to_value(&runtime.config)?,
            )
        };
        let credentials = self
            .credentials
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("mcp-manager: OAuth requires a credentials provider"))?;

        if let Some(owner) = owner {
            owner.retire();
            let closed = owner.dispose().await;
            if !closed.close_confirmed || closed.cleanup_error.is_some() {
                anyhow::bail!(
                    "mcp-manager: sign-out requires completed connection and authorization cleanup"
                );
            }
        }
        if !self.disconnect_server(name).await? {
            anyhow::bail!(
                "mcp-manager: sign-out requires completed connection and authorization cleanup"
            );
        }

        let unchanged = {
            let guard = self.servers.lock().await;
            guard.get(name).is_some_and(|runtime| {
                serde_json::to_value(&runtime.config)
                    .map(|current| current == config_snapshot)
                    .unwrap_or(false)
            })
        };
        if !unchanged {
            anyhow::bail!("mcp-manager: server configuration changed before sign-out");
        }

        credentials.remove_record(&key)?;

        let mut guard = self.servers.lock().await;
        if let Some(runtime) = guard.get_mut(name) {
            runtime.oauth_owner = None;
            runtime.error = None;
            runtime.connected_at = None;
            runtime.failed_attempts = 0;
            runtime.status = if runtime.config.is_enabled() {
                "disconnected".to_string()
            } else {
                "disabled".to_string()
            };
        }
        Ok(())
    }

    pub async fn is_oauth_configured(&self, name: &str) -> bool {
        self.servers
            .lock()
            .await
            .get(name)
            .is_some_and(|runtime| runtime.config.resolved_oauth().ok().flatten().is_some())
    }

    pub async fn connect_eager(&self) {
        let (eager, on_demand) = {
            let guard = self.servers.lock().await;
            let mut eager = Vec::new();
            let mut on_demand = Vec::new();
            for (name, runtime) in guard.iter() {
                if !runtime.config.is_enabled() {
                    continue;
                }
                if runtime.config.is_on_demand() {
                    on_demand.push(name.clone());
                } else {
                    eager.push(name.clone());
                }
            }
            (eager, on_demand)
        };
        for name in eager {
            if let Err(err) = self.load_server_tools(&name).await {
                tracing::warn!(server = %name, error = %err, "failed to connect eager MCP server");
            }
        }
        for name in on_demand {
            if let Err(err) = self.probe_server(&name).await {
                tracing::warn!(server = %name, error = %err, "failed to probe on-demand MCP server");
            }
        }
    }

    async fn probe_server(&self, name: &str) -> anyhow::Result<Vec<McpToolInfo>> {
        let cfg = {
            let guard = self.servers.lock().await;
            let runtime = guard
                .get(name)
                .ok_or_else(|| anyhow::anyhow!("MCP server not found: {name}"))?;
            if !runtime.config.is_enabled() {
                anyhow::bail!("MCP server is disabled: {name}");
            }
            runtime.config.clone()
        };
        let client = match self.connect_client(name, &cfg).await {
            Ok(client) => Arc::new(client),
            Err(error) => {
                let mut guard = self.servers.lock().await;
                if let Some(runtime) = guard.get_mut(name) {
                    runtime.status = "error".to_string();
                    runtime.error = Some(error.to_string());
                }
                return Err(error);
            }
        };
        let remote_tools = match client.list_tools().await {
            Ok(tools) => tools,
            Err(error) => {
                client.close().await;
                let mut guard = self.servers.lock().await;
                if let Some(runtime) = guard.get_mut(name) {
                    runtime.status = "error".to_string();
                    runtime.error = Some(error.to_string());
                }
                return Err(error);
            }
        };
        let infos = match remote_tool_infos(name, &remote_tools) {
            Ok(infos) => infos,
            Err(error) => {
                client.close().await;
                let mut guard = self.servers.lock().await;
                if let Some(runtime) = guard.get_mut(name) {
                    runtime.status = "error".to_string();
                    runtime.error = Some(error.to_string());
                }
                return Err(error);
            }
        };
        let raw_instructions = client.instructions().await;
        let prompt_snapshot = Arc::new(RwLock::new(McpPromptSnapshot {
            instructions: attributed_instructions(name, &raw_instructions),
            catalog: if cfg.is_on_demand() {
                render_tool_catalog(name, &infos, cfg.catalog_description_max_length)
            } else {
                String::new()
            },
        }));
        let prompt_disposers =
            match self.register_prompt_sections(name, Arc::clone(&prompt_snapshot)) {
                Ok(disposers) => disposers,
                Err(error) => {
                    client.close().await;
                    return Err(error);
                }
            };
        let mut guard = self.servers.lock().await;
        if let Some(runtime) = guard.get_mut(name) {
            if let Some(old_client) = runtime.client.take() {
                old_client.close().await;
            }
            for disposer in runtime.disposers.drain(..) {
                disposer.dispose();
            }
            runtime.prompt = prompt_snapshot;
            runtime.client = Some(client);
            runtime.status = "connected".to_string();
            runtime.error = None;
            runtime.tools = infos.clone();
            runtime.disposers = prompt_disposers;
        }
        Ok(infos)
    }

    fn register_prompt_sections(
        &self,
        name: &str,
        snapshot: SharedPromptSnapshot,
    ) -> anyhow::Result<Vec<Disposer>> {
        let Some(system_prompt) = self.system_prompt.as_ref() else {
            return Ok(Vec::new());
        };
        let superseded = superseded_instructions(name);
        let instructions_snapshot = Arc::clone(&snapshot);
        let instructions = system_prompt.add_dynamic_section(
            &self.ctx,
            PromptSectionProvider {
                name: format!("mcp:{name}"),
                order: section_orders::MCP_SERVERS as f64,
                text: Arc::new(move |_| instructions_snapshot.read().instructions.clone()),
                interpolate: Some(false),
                complete: None,
                replacement: Some(superseded.clone()),
                retirement: Some(superseded),
            },
        )?;
        let catalog_snapshot = Arc::clone(&snapshot);
        let catalog = system_prompt.add_dynamic_section(
            &self.ctx,
            PromptSectionProvider {
                name: format!("mcp:{name}:tools"),
                order: section_orders::MCP_SERVERS as f64,
                text: Arc::new(move |_| catalog_snapshot.read().catalog.clone()),
                interpolate: Some(false),
                complete: None,
                replacement: None,
                retirement: None,
            },
        )?;
        Ok(vec![instructions, catalog])
    }

    pub async fn load_server_tools(&self, name: &str) -> anyhow::Result<Vec<McpToolInfo>> {
        self.load_server_tools_internal(name, false).await
    }

    async fn load_server_tools_internal(
        &self,
        name: &str,
        reconnect: bool,
    ) -> anyhow::Result<Vec<McpToolInfo>> {
        let mut reconnect = reconnect;
        loop {
            match self.load_server_tools_attempt(name, reconnect).await {
                Ok(infos) => return Ok(infos),
                Err(error) => {
                    if error.downcast_ref::<McpAuthorizationRequired>().is_some() {
                        return Err(error);
                    }
                    let (attempt, max_attempts, delay) = {
                        let mut guard = self.servers.lock().await;
                        let runtime = guard
                            .get_mut(name)
                            .ok_or_else(|| anyhow::anyhow!("MCP server not found: {name}"))?;
                        if runtime.status == "cleanup-incomplete" {
                            return Err(error);
                        }
                        runtime.error = Some(error.to_string());
                        if !runtime.config.reconnect.enabled {
                            runtime.status = "error".to_string();
                            return Err(error);
                        }
                        runtime.failed_attempts = next_failed_attempt_count(
                            runtime.failed_attempts,
                            runtime
                                .connected_at
                                .map(|connected_at| connected_at.elapsed()),
                            std::time::Duration::from_millis(runtime.config.reconnect.max_delay_ms),
                        );
                        if runtime.failed_attempts > runtime.config.reconnect.max_attempts {
                            let timeout =
                                std::time::Duration::from_millis(runtime.config.close_timeout_ms);
                            if let Some(client) = runtime.client.as_ref() {
                                let closed = tokio::time::timeout(timeout, client.close())
                                    .await
                                    .unwrap_or(false);
                                if !closed {
                                    runtime.status = "cleanup-incomplete".to_string();
                                    runtime.error = Some(
                                        "MCP connection cleanup was not confirmed".to_string(),
                                    );
                                    return Err(anyhow::anyhow!(
                                        "MCP connection cleanup was not confirmed"
                                    ));
                                }
                            }
                            runtime.client.take();
                            for disposer in runtime.disposers.drain(..) {
                                disposer.dispose();
                            }
                            runtime.prompt = Arc::new(RwLock::new(McpPromptSnapshot::default()));
                            runtime.tools.clear();
                            runtime.status = "error".to_string();
                            return Err(error);
                        }
                        let attempt = runtime.failed_attempts;
                        runtime.status = "reconnecting".to_string();
                        let delay = reconnect_delay(
                            runtime.config.reconnect.initial_delay_ms,
                            runtime.config.reconnect.max_delay_ms,
                            attempt,
                        );
                        (attempt, runtime.config.reconnect.max_attempts, delay)
                    };
                    tracing::warn!(
                        server = %name,
                        attempt,
                        max_attempts,
                        delay_ms = delay,
                        error = %error,
                        "MCP connection failed; retrying"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
                    reconnect = true;
                }
            }
        }
    }

    async fn load_server_tools_attempt(
        &self,
        name: &str,
        reconnect: bool,
    ) -> anyhow::Result<Vec<McpToolInfo>> {
        let (cfg, existing_client, generation) = {
            let mut guard = self.servers.lock().await;
            let rt = guard
                .get_mut(name)
                .ok_or_else(|| anyhow::anyhow!("MCP server not found: {name}"))?;
            if !rt.config.is_enabled() {
                anyhow::bail!("MCP server is disabled: {name}");
            }
            rt.generation = rt.generation.wrapping_add(1);
            (
                rt.config.clone(),
                if reconnect { None } else { rt.client.clone() },
                rt.generation,
            )
        };

        let (client, created_client) = if let Some(client) = existing_client {
            (client, false)
        } else {
            match self.connect_client(name, &cfg).await {
                Ok(client) => (Arc::new(client), true),
                Err(err) => {
                    let mut guard = self.servers.lock().await;
                    if let Some(runtime) = guard.get_mut(name) {
                        if err.downcast_ref::<McpAuthorizationRequired>().is_some() {
                            runtime.status = "waiting-authorization".to_string();
                            runtime.error = Some(err.to_string());
                        } else {
                            runtime.status = "error".to_string();
                            runtime.error = Some(err.to_string());
                        }
                    }
                    return Err(err);
                }
            }
        };

        let remote_tools = match client.list_tools().await {
            Ok(t) => t,
            Err(err) => {
                if created_client {
                    client.close().await;
                }
                let mut guard = self.servers.lock().await;
                if let Some(rt) = guard.get_mut(name) {
                    set_runtime_error(rt, &err);
                }
                return Err(err);
            }
        };

        if let Err(error) = validate_remote_tools(name, &remote_tools) {
            if created_client {
                client.close().await;
            }
            let mut guard = self.servers.lock().await;
            if let Some(rt) = guard.get_mut(name) {
                rt.status = "error".to_string();
                rt.error = Some(error.to_string());
            }
            return Err(error);
        }

        let mut infos = Vec::new();
        let mut new_tools = Vec::new();
        for rt_tool in remote_tools {
            let registered_name = public_tool_name(name, &rt_tool.name);
            let input_schema = rt_tool
                .input_schema
                .clone()
                .unwrap_or_else(|| json!({ "type": "object", "properties": {} }));
            let description = rt_tool.description.clone().unwrap_or_default();
            let info = McpToolInfo {
                name: rt_tool.name.clone(),
                registered_name: registered_name.clone(),
                description: description.clone(),
                input_schema: input_schema.clone(),
            };
            let proxy = Arc::new(McpProxyTool {
                ctx: self.ctx.clone(),
                registered_name,
                remote_name: rt_tool.name,
                description,
                input_schema,
                output_schema: supported_output_schema(rt_tool.output_schema.as_ref()),
                client: client.clone(),
            });
            new_tools.push(proxy);
            infos.push(info);
        }

        let raw_instructions = client.instructions().await;
        let instructions = attributed_instructions(name, &raw_instructions);
        if let Err(error) = validate_instruction_size(&instructions, cfg.max_instruction_bytes) {
            if created_client {
                let _ = client.close().await;
            }
            return Err(error);
        }
        let prompt_snapshot = Arc::new(RwLock::new(McpPromptSnapshot {
            instructions,
            catalog: if cfg.is_on_demand() {
                render_tool_catalog(name, &infos, cfg.catalog_description_max_length)
            } else {
                String::new()
            },
        }));
        let mut guard = self.servers.lock().await;
        if let Some(rt) = guard.get_mut(name) {
            if rt.generation != generation {
                if created_client {
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_millis(cfg.close_timeout_ms),
                        client.close(),
                    )
                    .await;
                }
                anyhow::bail!("MCP connection generation was superseded");
            }
            if created_client && let Some(old_client) = rt.client.as_ref() {
                let close_timeout = std::time::Duration::from_millis(cfg.close_timeout_ms);
                if let Err(error) =
                    confirm_generation_close(old_client.close(), client.close(), close_timeout)
                        .await
                {
                    rt.status = "cleanup-incomplete".to_string();
                    rt.error = Some(error.to_string());
                    return Err(error);
                }
            }
            rt.client.take();
            for d in rt.disposers.drain(..) {
                d.dispose();
            }
            let prompt_disposers =
                match self.register_prompt_sections(name, Arc::clone(&prompt_snapshot)) {
                    Ok(disposers) => disposers,
                    Err(error) => {
                        if created_client {
                            let _ = tokio::time::timeout(
                                std::time::Duration::from_millis(cfg.close_timeout_ms),
                                client.close(),
                            )
                            .await;
                        }
                        rt.status = "error".to_string();
                        rt.error = Some(error.to_string());
                        return Err(error);
                    }
                };
            let mut new_disposers = new_tools
                .into_iter()
                .map(|tool| self.tools.register(tool))
                .collect::<Vec<_>>();
            new_disposers.extend(prompt_disposers);
            rt.client = Some(client.clone());
            rt.prompt = prompt_snapshot;
            rt.status = "connected".to_string();
            rt.error = None;
            rt.connected_at = Some(std::time::Instant::now());
            tracing::debug!(server = %name, generation, "MCP connection generation established");
            rt.tools = infos.clone();
            rt.disposers = new_disposers;
        }
        Ok(infos)
    }

    pub async fn reconnect_server(&self, name: &str) -> anyhow::Result<McpServerStatus> {
        let _ = self.load_server_tools_internal(name, true).await;
        self.list_servers()
            .await
            .into_iter()
            .find(|s| s.name == name)
            .ok_or_else(|| anyhow::anyhow!("MCP server not found: {name}"))
    }

    pub async fn list_servers(&self) -> Vec<McpServerStatus> {
        let guard = self.servers.lock().await;
        let mut out: Vec<McpServerStatus> = guard
            .iter()
            .map(|(name, rt)| McpServerStatus {
                name: name.clone(),
                transport: rt.config.transport_kind().to_string(),
                load_mode: if rt.config.is_on_demand() {
                    "on-demand".to_string()
                } else {
                    "eager".to_string()
                },
                status: rt.status.clone(),
                error: rt.error.clone(),
                tools: rt.tools.clone(),
                authorization: rt.oauth_owner.as_ref().and_then(|owner| owner.current()),
            })
            .collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    async fn disconnect_server(&self, name: &str) -> anyhow::Result<bool> {
        let mut guard = self.servers.lock().await;
        let Some(runtime) = guard.get_mut(name) else {
            anyhow::bail!("MCP server not found: {name}");
        };
        let close_confirmed = if let Some(client) = runtime.client.as_ref() {
            tokio::time::timeout(
                std::time::Duration::from_millis(runtime.config.close_timeout_ms),
                client.close(),
            )
            .await
            .unwrap_or(false)
        } else {
            true
        };
        if !close_confirmed {
            runtime.status = "cleanup-incomplete".to_string();
            runtime.error = Some("MCP connection cleanup was not confirmed".to_string());
            return Ok(false);
        }
        runtime.client.take();
        for disposer in runtime.disposers.drain(..) {
            disposer.dispose();
        }
        *runtime.prompt.write() = McpPromptSnapshot::default();
        runtime.tools.clear();
        runtime.status = if runtime.config.is_enabled() {
            "disconnected".to_string()
        } else {
            "disabled".to_string()
        };
        runtime.error = None;
        Ok(true)
    }

    pub async fn disconnect_all(&self) {
        let mut guard = self.servers.lock().await;
        for rt in guard.values_mut() {
            let mut close_confirmed = true;
            if let Some(client) = rt.client.as_ref() {
                close_confirmed = tokio::time::timeout(
                    std::time::Duration::from_millis(rt.config.close_timeout_ms),
                    client.close(),
                )
                .await
                .unwrap_or(false);
            }
            if close_confirmed {
                rt.client.take();
                for d in rt.disposers.drain(..) {
                    d.dispose();
                }
                for d in rt.oauth_disposers.drain(..) {
                    d.dispose();
                }
                if let Some(owner) = rt.oauth_owner.take() {
                    let _ = owner.dispose().await;
                }
                *rt.prompt.write() = McpPromptSnapshot::default();
                rt.tools.clear();
                if rt.config.is_enabled() {
                    rt.status = "disconnected".to_string();
                }
            } else {
                rt.status = "cleanup-incomplete".to_string();
                rt.error = Some("MCP connection cleanup was not confirmed".to_string());
                tracing::error!(error = ?rt.error, "MCP cleanup incomplete; tools remain registered");
            }
        }
    }

    pub async fn list_resources(
        &self,
        server: Option<&str>,
        cursor: Option<&str>,
    ) -> anyhow::Result<Value> {
        let clients = self.connected_clients(server).await?;
        let mut out = Vec::new();
        let mut next_cursor = None;
        for (srv, client) in clients {
            let cur = if server.is_some() { cursor } else { None };
            match client.list_resources(cur).await {
                Ok((items, next)) => {
                    if server.is_some() {
                        next_cursor = next;
                    }
                    for item in items {
                        out.push(json!({
                            "server": srv,
                            "uri": item.uri,
                            "name": item.name,
                            "description": item.description,
                            "mimeType": item.mime_type,
                        }));
                    }
                }
                Err(err) => {
                    tracing::debug!(server = %srv, error = %err, "resources/list unsupported or failed");
                }
            }
        }
        Ok(json!({
            "resources": out,
            "nextCursor": next_cursor,
        }))
    }

    pub async fn list_resource_templates(
        &self,
        server: Option<&str>,
        cursor: Option<&str>,
    ) -> anyhow::Result<Value> {
        let clients = self.connected_clients(server).await?;
        let mut out = Vec::new();
        let mut next_cursor = None;
        for (srv, client) in clients {
            let cur = if server.is_some() { cursor } else { None };
            match client.list_resource_templates(cur).await {
                Ok((items, next)) => {
                    if server.is_some() {
                        next_cursor = next;
                    }
                    for item in items {
                        out.push(json!({
                            "server": srv,
                            "uriTemplate": item.uri_template,
                            "name": item.name,
                            "description": item.description,
                            "mimeType": item.mime_type,
                        }));
                    }
                }
                Err(err) => {
                    tracing::debug!(server = %srv, error = %err, "resources/templates/list unsupported or failed");
                }
            }
        }
        Ok(json!({
            "resourceTemplates": out,
            "nextCursor": next_cursor,
        }))
    }

    pub async fn read_resource(&self, server: &str, uri: &str) -> anyhow::Result<Value> {
        let clients = self.connected_clients(Some(server)).await?;
        let (_, client) = clients
            .into_iter()
            .next()
            .ok_or_else(|| anyhow::anyhow!("MCP server {server:?} is not connected"))?;
        client.read_resource(uri).await
    }

    async fn connected_clients(
        &self,
        server: Option<&str>,
    ) -> anyhow::Result<Vec<(String, Arc<McpClient>)>> {
        let guard = self.servers.lock().await;
        if let Some(name) = server.filter(|s| !s.trim().is_empty()) {
            let rt = guard
                .get(name)
                .ok_or_else(|| anyhow::anyhow!("unknown MCP server {name:?}"))?;
            let Some(ref client) = rt.client else {
                anyhow::bail!("MCP server {name:?} is not connected");
            };
            return Ok(vec![(name.to_string(), Arc::clone(client))]);
        }
        let mut out: Vec<_> = guard
            .iter()
            .filter_map(|(k, rt)| rt.client.as_ref().map(|c| (k.clone(), Arc::clone(c))))
            .collect();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(out)
    }

    async fn connect_client(
        &self,
        server_name: &str,
        cfg: &McpServerConfig,
    ) -> anyhow::Result<McpClient> {
        let tx = Some(self.tools_changed_tx.clone());
        if let Some(url) = cfg.url.as_deref().filter(|u| !u.trim().is_empty()) {
            let expanded_url = self.expand(url)?;
            let mut headers = HashMap::new();
            for (k, v) in &cfg.headers {
                headers.insert(k.clone(), self.expand(v)?);
            }
            if let Some(oauth_config) = cfg.resolved_oauth()? {
                assert_oauth_url(&expanded_url)?;
                let credentials = Arc::new(McpOAuthCredentials::new(&self.ctx, oauth_config)?);
                let mut grant = credentials.read(&expanded_url)?;
                if grant
                    .expires_at
                    .is_some_and(|expires_at| expires_at <= now_epoch_ms())
                {
                    if grant.tokens.refresh_token.is_some() {
                        grant = credentials.refresh(&expanded_url).await?;
                    } else {
                        return Err(anyhow::Error::new(McpAuthorizationRequired {
                            reason: McpAuthorizationReason::Expired,
                        }));
                    }
                }
                if !grant.tokens.token_type.eq_ignore_ascii_case("bearer") {
                    return Err(anyhow::Error::new(McpAuthorizationRequired {
                        reason: McpAuthorizationReason::Rejected,
                    }));
                }
                return McpClient::connect_http_oauth_named(
                    server_name,
                    &expanded_url,
                    headers,
                    tx,
                    credentials,
                )
                .await;
            }
            return McpClient::connect_http_named(server_name, &expanded_url, headers, tx).await;
        }
        let command = cfg
            .command
            .as_deref()
            .filter(|c| !c.trim().is_empty())
            .ok_or_else(|| anyhow::anyhow!("MCP server missing command or url"))?;
        let expanded_cmd = self.expand(command)?;
        let expanded_args: Vec<String> = cfg
            .args
            .iter()
            .map(|a| self.expand(a))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let mut expanded_env = HashMap::new();
        for (k, v) in &cfg.env {
            expanded_env.insert(k.clone(), self.expand(v)?);
        }
        McpClient::connect_stdio_named(
            server_name,
            &expanded_cmd,
            &expanded_args,
            &expanded_env,
            cfg.cwd.as_deref(),
            tx,
        )
        .await
    }

    fn expand(&self, input: &str) -> anyhow::Result<String> {
        match &self.credentials {
            Some(creds) => creds.expand_templates(input),
            None => Ok(input.to_string()),
        }
    }
}

fn now_epoch_ms() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |elapsed| elapsed.as_millis() as f64)
}

fn serialize_mcp_oauth_config<S>(
    value: &Option<McpOAuthConfigInput>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    struct OAuthInput<'a> {
        credential_key: &'a str,
        #[serde(skip_serializing_if = "Option::is_none")]
        client_id: &'a Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        scope: &'a Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        request_timeout_ms: &'a Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        authorization_timeout_ms: &'a Option<u64>,
    }
    match value {
        Some(value) => OAuthInput {
            credential_key: &value.credential_key,
            client_id: &value.client_id,
            scope: &value.scope,
            request_timeout_ms: &value.request_timeout_ms,
            authorization_timeout_ms: &value.authorization_timeout_ms,
        }
        .serialize(serializer),
        None => serializer.serialize_none(),
    }
}

pub(super) fn superseded_instructions(server: &str) -> String {
    let server = serde_json::to_string(server).expect("MCP server name serializes");
    format!("The earlier instructions supplied by MCP server {server} no longer apply.")
}

fn public_tool_name(server_name: &str, raw_name: &str) -> String {
    let joined = format!("mcp__{server_name}__{raw_name}");
    let normalized: String = joined
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || matches!(character, '_' | '-') {
                character
            } else {
                '_'
            }
        })
        .collect();
    if normalized == joined && normalized.len() <= 64 {
        return normalized;
    }

    let hash = format!("{:x}", Sha256::digest(format!("{server_name}\0{raw_name}")));
    let prefix: Vec<u16> = normalized.encode_utf16().take(51).collect();
    let prefix = String::from_utf16_lossy(&prefix);
    format!("{prefix}_{}", &hash[..12])
}

fn validate_remote_tools(server: &str, tools: &[McpRemoteTool]) -> anyhow::Result<()> {
    let mut public_names = HashSet::new();
    for tool in tools {
        if !public_names.insert(public_tool_name(server, &tool.name)) {
            anyhow::bail!(
                "mcp-client({server}): server listed tool \"{}\" more than once — invalid tool list",
                tool.name
            );
        }
    }
    Ok(())
}

fn remote_tool_infos(server: &str, tools: &[McpRemoteTool]) -> anyhow::Result<Vec<McpToolInfo>> {
    validate_remote_tools(server, tools)?;
    Ok(tools
        .iter()
        .map(|tool| McpToolInfo {
            name: tool.name.clone(),
            registered_name: public_tool_name(server, &tool.name),
            description: tool.description.clone().unwrap_or_default(),
            input_schema: tool
                .input_schema
                .clone()
                .unwrap_or_else(|| json!({ "type": "object", "properties": {} })),
        })
        .collect())
}

pub(super) fn attributed_instructions(server: &str, raw: &str) -> String {
    let text = raw.trim_end();
    if text.is_empty() {
        String::new()
    } else {
        format!("### MCP server: {server}\n\n{text}")
    }
}

fn validate_instruction_size(instructions: &str, max_bytes: usize) -> anyhow::Result<()> {
    if instructions.len() > max_bytes {
        anyhow::bail!(
            "MCP_INSTRUCTIONS_TOO_LARGE: server instructions exceed maxInstructionBytes ({max_bytes})"
        );
    }
    Ok(())
}

fn render_tool_catalog(
    server: &str,
    tools: &[McpToolInfo],
    max_description_length: usize,
) -> String {
    if tools.is_empty() {
        return String::new();
    }
    let mut tools = tools.to_vec();
    tools.sort_by(|left, right| compare_names(&left.name, &right.name));
    let lines = tools
        .into_iter()
        .map(|tool| {
            let summary = catalog_summary_with_limit(&tool.description, max_description_length);
            if summary.is_empty() {
                format!("- {}", tool.name)
            } else {
                format!("- {}: {summary}", tool.name)
            }
        })
        .collect::<Vec<_>>()
        .join("\n");
    format!(
        "### On-demand tools from MCP server {server}\n\nThese tools are not in your tool list. Before calling one, load it with mcp_load_tools.\n\n{lines}"
    )
}

#[cfg(test)]
pub(super) fn catalog_summary(description: &str) -> String {
    catalog_summary_with_limit(description, 160)
}

fn catalog_summary_with_limit(description: &str, max_length: usize) -> String {
    let line = description.split_whitespace().collect::<Vec<_>>().join(" ");
    let max_length = max_length.max(4);
    if line.encode_utf16().count() <= max_length {
        return line;
    }
    let mut out = String::new();
    let mut units = 0usize;
    for ch in line.chars() {
        let next = units + ch.len_utf16();
        if next > max_length - 3 {
            break;
        }
        out.push(ch);
        units = next;
    }
    out.push_str("...");
    out
}

struct McpProxyTool {
    ctx: Context,
    registered_name: String,
    remote_name: String,
    description: String,
    input_schema: Value,
    output_schema: Option<Value>,
    client: Arc<McpClient>,
}

impl ToolDefinition for McpProxyTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: Some(mcp_result_schema(self.output_schema.as_ref())),
            defer_loading: None,
            name: self.registered_name.clone(),
            description: self.description.clone(),
            parameters: self.input_schema.clone(),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            match self
                .client
                .call_tool(&self.remote_name, exec.arguments.clone())
                .await
            {
                Ok(mut res) => {
                    let is_error = mcp_result_is_error(&res);
                    let content = if !is_error && contains_mcp_image(res.get("content")) {
                        prepare_image_projection(&self.ctx, exec, &mut res, &self.remote_name).await
                    } else {
                        project_mcp_content(res.get("content"), &self.remote_name)
                    };
                    ToolExecutionResult {
                        call_id: exec.call_id.clone(),
                        content,
                        is_error,
                        meta: Some(res),
                        ..ToolExecutionResult::default()
                    }
                }
                Err(err) => ToolExecutionResult::err_text(exec.call_id.clone(), err.to_string()),
            }
        })
    }
}

fn contains_mcp_image(content: Option<&Value>) -> bool {
    content.and_then(Value::as_array).is_some_and(|blocks| {
        blocks.iter().any(|value| {
            value
                .as_object()
                .and_then(|object| object.get("type"))
                .and_then(Value::as_str)
                == Some("image")
        })
    })
}

fn is_supported_image_media_type(media_type: &str) -> bool {
    matches!(
        media_type,
        "image/png" | "image/jpeg" | "image/webp" | "image/gif"
    )
}

fn decode_mcp_image(object: &serde_json::Map<String, Value>) -> Result<SaveImageAttachment, String> {
    let media_type = object
        .get("mimeType")
        .and_then(Value::as_str)
        .unwrap_or("");
    if !is_supported_image_media_type(media_type) {
        return Err("the declared media type is not PNG, JPEG, WebP, or GIF".to_string());
    }
    let data_b64 = object
        .get("data")
        .and_then(Value::as_str)
        .ok_or_else(|| "the image data is not canonical base64".to_string())?;
    let engine = base64::engine::general_purpose::STANDARD;
    let decoded = engine
        .decode(data_b64)
        .map_err(|_| "the image data is not canonical base64".to_string())?;
    if engine.encode(&decoded) != data_b64 {
        return Err("the image data is not canonical base64".to_string());
    }
    Ok(SaveImageAttachment {
        data: decoded,
        media_type: media_type.to_string(),
        name: None,
    })
}

async fn resolve_image_admission(
    ctx: &Context,
    exec: &ToolExecution,
) -> Result<Arc<AttachmentStore>, String> {
    let attachments = ctx
        .get::<AttachmentStore>()
        .ok_or_else(|| "no attachment store is mounted".to_string())?;
    let (Some(provider), Some(model), Some(llm)) = (
        exec.model_provider.as_deref(),
        exec.model_name.as_deref(),
        ctx.get::<LlmRuntime>(),
    ) else {
        return Err("the current model route could not be resolved".to_string());
    };
    let info = llm
        .resolve_model(provider, model)
        .await
        .map_err(|_| "the current model route could not be verified".to_string())?;
    let supports_image = info
        .input_modalities
        .as_ref()
        .is_some_and(|modalities| modalities.iter().any(|m| m == "image"));
    if !supports_image {
        return Err(format!("model \"{model}\" does not declare image input"));
    }
    if exec.cancel.is_cancelled() {
        return Err("the tool call was canceled before image storage".to_string());
    }
    Ok(attachments)
}

async fn prepare_image_projection(
    ctx: &Context,
    exec: &ToolExecution,
    res: &mut Value,
    tool_name: &str,
) -> Vec<ContentBlock> {
    let Some(blocks) = res.get("content").and_then(Value::as_array) else {
        return project_mcp_content(None, tool_name);
    };

    let mut decoded = Vec::new();
    let mut validation_errors: HashMap<usize, String> = HashMap::new();
    let mut image_indexes = Vec::new();

    for (index, value) in blocks.iter().enumerate() {
        let Some(object) = value.as_object() else {
            continue;
        };
        if object.get("type").and_then(Value::as_str) != Some("image") {
            continue;
        }
        image_indexes.push(index);
        match decode_mcp_image(object) {
            Ok(item) => decoded.push(item),
            Err(reason) => {
                validation_errors.insert(index, reason);
            }
        }
    }

    if !validation_errors.is_empty() {
        return project_mcp_content_with_image(res.get("content"), tool_name, |media_type, index| {
            let reason = validation_errors
                .get(&index)
                .map(String::as_str)
                .unwrap_or("another image in the same result was invalid");
            ContentBlock::Text {
                text: image_unavailable_diagnostic(media_type, reason),
            }
        });
    }

    let attachments = match resolve_image_admission(ctx, exec).await {
        Ok(store) => store,
        Err(reason) => {
            return project_mcp_content_with_image(
                res.get("content"),
                tool_name,
                |media_type, _| ContentBlock::Text {
                    text: image_unavailable_diagnostic(media_type, &reason),
                },
            );
        }
    };

    match attachments.save_images(&decoded) {
        Ok(refs) => {
            let mut by_index: HashMap<usize, ImageAttachmentRef> = HashMap::new();
            for (index, att_ref) in image_indexes.into_iter().zip(refs) {
                by_index.insert(index, att_ref);
            }
            let projected = project_mcp_content_with_image(
                res.get("content"),
                tool_name,
                |media_type, index| match by_index.get(&index) {
                    Some(att_ref) => ContentBlock::Image {
                        attachment: serde_json::to_value(att_ref).unwrap_or(Value::Null),
                        offloaded: None,
                    },
                    None => ContentBlock::Text {
                        text: image_unavailable_diagnostic(
                            media_type,
                            "durable image storage rejected the result",
                        ),
                    },
                },
            );
            if let Some(blocks_mut) = res.get_mut("content").and_then(Value::as_array_mut) {
                for (index, att_ref) in by_index {
                    if let Some(object) = blocks_mut.get_mut(index).and_then(Value::as_object_mut)
                        && let Ok(ref_val) = serde_json::to_value(&att_ref)
                    {
                        object.insert("attachment".to_string(), ref_val);
                    }
                }
            }
            projected
        }
        Err(err) => {
            let reason = if err.is_image_admission_error() {
                format!("image admission rejected the result: {err}")
            } else {
                "durable image storage rejected the result".to_string()
            };
            project_mcp_content_with_image(res.get("content"), tool_name, |media_type, _| {
                ContentBlock::Text {
                    text: image_unavailable_diagnostic(media_type, &reason),
                }
            })
        }
    }
}

fn project_mcp_content(content: Option<&Value>, tool_name: &str) -> Vec<ContentBlock> {
    project_mcp_content_with_image(content, tool_name, |media_type, _| ContentBlock::Text {
        text: image_unavailable_diagnostic(
            media_type,
            "this result was not admitted to durable model context",
        ),
    })
}

fn project_mcp_content_with_image<F>(
    content: Option<&Value>,
    tool_name: &str,
    mut project_image: F,
) -> Vec<ContentBlock>
where
    F: FnMut(&str, usize) -> ContentBlock,
{
    let Some(blocks) = content.and_then(Value::as_array) else {
        return vec![ContentBlock::Text {
            text: format!("({tool_name} returned no model-visible content)"),
        }];
    };

    let mut projected = Vec::new();
    let mut text_run = Vec::new();
    for (index, block) in blocks.iter().enumerate() {
        let Some(object) = block.as_object() else {
            text_run.push("[unsupported MCP content block: expected an object]".to_string());
            continue;
        };
        match object.get("type").and_then(Value::as_str) {
            Some("text") => {
                if let Some(text) = object.get("text").and_then(Value::as_str) {
                    text_run.push(text.to_string());
                }
            }
            Some("image") => {
                flush_mcp_text_run(&mut projected, &mut text_run);
                let media_type = object
                    .get("mimeType")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown media type");
                projected.push(project_image(media_type, index));
            }
            Some("resource_link") => {
                let name = object.get("name").and_then(Value::as_str);
                let uri = object.get("uri").and_then(Value::as_str);
                let text = match (name, uri) {
                    (Some(name), Some(uri)) => format!("Resource link: {name} ({uri})"),
                    _ => "[resource link unavailable: the MCP block is missing its name or URI]"
                        .to_string(),
                };
                text_run.push(text);
            }
            Some("audio") => {
                let media_type = object
                    .get("mimeType")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown media type");
                text_run.push(format!("[audio result unsupported: {media_type}; raw audio data remains available to programmatic callers]"));
            }
            Some("resource") => text_run.push(
                "[embedded resource unsupported; raw resource data remains available to programmatic callers]".to_string(),
            ),
            _ => {
                let kind = match object.get("type") {
                    None => "undefined".to_string(),
                    Some(Value::String(kind)) => kind.clone(),
                    Some(value) => value.to_string(),
                };
                text_run.push(
                    "[unsupported MCP content type: {type}]".replace("{type}", &kind),
                );
            }
        }
    }
    flush_mcp_text_run(&mut projected, &mut text_run);
    if projected.is_empty() {
        vec![ContentBlock::Text {
            text: format!("({tool_name} returned no model-visible content)"),
        }]
    } else {
        projected
    }
}

fn flush_mcp_text_run(projected: &mut Vec<ContentBlock>, text_run: &mut Vec<String>) {
    if !text_run.is_empty() {
        projected.push(ContentBlock::Text {
            text: std::mem::take(text_run).join("\n"),
        });
    }
}

fn image_unavailable_diagnostic(media_type: &str, reason: &str) -> String {
    "[image unavailable: {mediaType}; {reason}; raw image data remains available to programmatic callers]"
        .replace("{mediaType}", media_type)
        .replace("{reason}", reason)
}

fn mcp_result_is_error(result: &Value) -> bool {
    result.get("isError").and_then(Value::as_bool) == Some(true)
}

pub struct McpLoadToolsTool {
    manager: Arc<McpManagerService>,
}

impl McpLoadToolsTool {
    pub fn new(manager: Arc<McpManagerService>) -> Self {
        Self { manager }
    }
}

impl ToolDefinition for McpLoadToolsTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "mcp_load_tools".to_string(),
            description: "Connect to an on-demand MCP server and register its tools for use."
                .to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "server": { "type": "string", "description": "Configured MCP server name" }
                },
                "required": ["server"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(server) = exec.arguments.get("server").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(exec.call_id.clone(), "server is required");
            };
            match self.manager.load_server_tools(server).await {
                Ok(tools) => {
                    let val = json!({
                        "server": server,
                        "tools": tools.into_iter().map(|t| t.registered_name).collect::<Vec<_>>(),
                    });
                    ToolExecutionResult::ok_text(
                        exec.call_id.clone(),
                        serde_json::to_string_pretty(&val).unwrap_or_else(|_| val.to_string()),
                    )
                }
                Err(err) => ToolExecutionResult::err_text(exec.call_id.clone(), err.to_string()),
            }
        })
    }
}

pub fn format_remote_tool_list(tools: &[McpRemoteTool]) -> Vec<String> {
    tools.iter().map(|t| t.name.clone()).collect()
}

/// Strip raw base64 `blob` payloads when rendering `resources/read` results for model context.
pub fn render_mcp_resource_result(server: &str, uri: &str, raw: &Value) -> Value {
    let Some(contents) = raw.get("contents").and_then(|v| v.as_array()) else {
        return raw.clone();
    };
    let rendered: Vec<Value> = contents
        .iter()
        .map(|entry| {
            let Some(obj) = entry.as_object() else {
                return entry.clone();
            };
            if let Some(blob) = obj.get("blob").and_then(|v| v.as_str()) {
                let mime = obj
                    .get("mimeType")
                    .and_then(|v| v.as_str())
                    .unwrap_or("application/octet-stream");
                let entry_uri = obj.get("uri").and_then(|v| v.as_str()).unwrap_or(uri);
                json!({
                    "uri": entry_uri,
                    "mimeType": mime,
                    "text": format!(
                        "[binary blob omitted ({} base64 chars, {mime}) from mcp://{server}/{entry_uri}]",
                        blob.len()
                    )
                })
            } else {
                entry.clone()
            }
        })
        .collect();
    json!({ "contents": rendered })
}

pub struct ListMcpResourcesTool {
    manager: Arc<McpManagerService>,
}

impl ListMcpResourcesTool {
    pub fn new(manager: Arc<McpManagerService>) -> Self {
        Self { manager }
    }
}

impl ToolDefinition for ListMcpResourcesTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "list_mcp_resources".to_string(),
            description:
                "List available resources exposed by connected MCP servers (or one named server)."
                    .to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "server": { "type": "string", "description": "Optional MCP server name" },
                    "cursor": { "type": "string", "description": "Optional pagination cursor" }
                }
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let server = exec.arguments.get("server").and_then(|v| v.as_str());
            let cursor = exec.arguments.get("cursor").and_then(|v| v.as_str());
            match self.manager.list_resources(server, cursor).await {
                Ok(val) => ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    serde_json::to_string_pretty(&val).unwrap_or_else(|_| val.to_string()),
                ),
                Err(err) => ToolExecutionResult::err_text(exec.call_id.clone(), err.to_string()),
            }
        })
    }
}

pub struct ListMcpResourceTemplatesTool {
    manager: Arc<McpManagerService>,
}

impl ListMcpResourceTemplatesTool {
    pub fn new(manager: Arc<McpManagerService>) -> Self {
        Self { manager }
    }
}

impl ToolDefinition for ListMcpResourceTemplatesTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "list_mcp_resource_templates".to_string(),
            description: "List parameterized URI templates exposed by connected MCP servers."
                .to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "server": { "type": "string", "description": "Optional MCP server name" },
                    "cursor": { "type": "string", "description": "Optional pagination cursor" }
                }
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let server = exec.arguments.get("server").and_then(|v| v.as_str());
            let cursor = exec.arguments.get("cursor").and_then(|v| v.as_str());
            match self.manager.list_resource_templates(server, cursor).await {
                Ok(val) => ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    serde_json::to_string_pretty(&val).unwrap_or_else(|_| val.to_string()),
                ),
                Err(err) => ToolExecutionResult::err_text(exec.call_id.clone(), err.to_string()),
            }
        })
    }
}

pub struct ReadMcpResourceTool {
    manager: Arc<McpManagerService>,
}

impl ReadMcpResourceTool {
    pub fn new(manager: Arc<McpManagerService>) -> Self {
        Self { manager }
    }
}

impl ToolDefinition for ReadMcpResourceTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "read_mcp_resource".to_string(),
            description: "Read the contents of a specific MCP resource by server name and URI (binary blobs are summarized cleanly).".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "server": { "type": "string" },
                    "uri": { "type": "string" }
                },
                "required": ["server", "uri"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(server) = exec.arguments.get("server").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(exec.call_id.clone(), "server is required");
            };
            let Some(uri) = exec.arguments.get("uri").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(exec.call_id.clone(), "uri is required");
            };
            match self.manager.read_resource(server, uri).await {
                Ok(raw) => {
                    let safe = render_mcp_resource_result(server, uri, &raw);
                    ToolExecutionResult::ok_text(
                        exec.call_id.clone(),
                        serde_json::to_string_pretty(&safe).unwrap_or_else(|_| safe.to_string()),
                    )
                }
                Err(err) => ToolExecutionResult::err_text(exec.call_id.clone(), err.to_string()),
            }
        })
    }
}

fn supported_output_schema(schema: Option<&Value>) -> Option<Value> {
    let schema = schema?;
    let object = schema.as_object()?;
    let schema_type = object.get("type");
    if schema_type.is_some_and(|value| {
        !value.as_str().is_some_and(|kind| {
            matches!(
                kind,
                "object" | "array" | "string" | "number" | "integer" | "boolean" | "null"
            )
        })
    }) {
        return None;
    }
    Some(schema.clone())
}

fn mcp_result_schema(output_schema: Option<&Value>) -> Value {
    let structured = output_schema.cloned().unwrap_or_else(|| json!({}));
    let mut required = vec![json!("content")];
    if output_schema.is_some() {
        required.push(json!("structuredContent"));
    }
    json!({
        "type": "object",
        "properties": {
            "content": { "type": "array", "items": {} },
            "structuredContent": structured
        },
        "required": required,
        "additionalProperties": false
    })
}

#[cfg(test)]
mod manager_tests {
    use super::{
        AttachmentStore, BoxFuture, Context, Engine, LlmRuntime, McpManagerConfig,
        McpManagerService, McpOAuthAttemptView, McpRemoteTool, McpServerConfig, McpServerStatus,
        ToolExecution, catalog_summary_with_limit, confirm_generation_close, mcp_result_is_error,
        mcp_result_schema, next_failed_attempt_count, prepare_image_projection,
        project_mcp_content, public_tool_name, reconnect_delay, remote_tool_infos,
        supported_output_schema, validate_instruction_size,
    };
    use crate::McpOAuthAttemptPhase;
    use dsh_llm::ContentBlock;
    use serde_json::{Value, json};
    use std::sync::Arc;

    fn remote_tool(name: &str) -> McpRemoteTool {
        McpRemoteTool {
            name: name.to_string(),
            description: None,
            input_schema: None,
            output_schema: None,
        }
    }

    #[test]
    fn server_status_projects_the_oauth_attempt_view() {
        let status = McpServerStatus {
            name: "fixture".into(),
            transport: "http".into(),
            load_mode: "eager".into(),
            status: "waiting-authorization".into(),
            error: None,
            tools: Vec::new(),
            authorization: Some(McpOAuthAttemptView {
                id: "attempt-1".into(),
                phase: McpOAuthAttemptPhase::WaitingBrowser,
                authorization_url: Some("https://issuer.example/authorize".into()),
                last_error: None,
            }),
        };
        let value = serde_json::to_value(status).unwrap();
        assert_eq!(value["authorization"]["id"], "attempt-1");
        assert_eq!(value["authorization"]["phase"], "waiting-browser");
        assert_eq!(
            value["authorization"]["authorizationUrl"],
            "https://issuer.example/authorize"
        );
    }

    fn oauth_config() -> McpManagerConfig {
        serde_json::from_value(json!({
            "servers": {
                "fixture": {
                    "enabled": false,
                    "url": "https://mcp.example.test/server",
                    "oauth": { "credentialKey": "mcp-client/fixture" }
                }
            }
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn sign_out_removes_only_the_grant_after_cleanup() {
        use dsh_cordis::{Context, Plugin};
        use dsh_credentials::CredentialsService;
        use dsh_tools::{ToolsPlugin, ToolsService};

        let directory = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        let credentials = CredentialsService::new(
            &ctx,
            Some(directory.path().join(".credentials.yaml")),
            Some(directory.path().to_path_buf()),
        );
        credentials
            .write_record(
                "mcp-client/fixture",
                json!({ "kind": "grant", "payload": { "token": "grant" } }),
            )
            .unwrap();
        credentials
            .write_record(
                "mcp-client/fixture-client",
                json!({ "kind": "grant", "payload": { "clientId": "registered" } }),
            )
            .unwrap();
        let manager = McpManagerService::new(
            oauth_config(),
            ctx.get::<ToolsService>().unwrap(),
            Some(credentials.clone()),
            ctx,
            None,
        );

        manager.sign_out("fixture").await.unwrap();

        assert!(credentials.read_record("mcp-client/fixture").is_none());
        assert!(
            credentials
                .read_record("mcp-client/fixture-client")
                .is_some()
        );
        assert_eq!(manager.list_servers().await[0].status, "disabled");
    }

    #[tokio::test]
    async fn sign_out_failure_preserves_the_grant() {
        use dsh_cordis::{Context, Plugin};
        use dsh_credentials::CredentialsService;
        use dsh_tools::{ToolsPlugin, ToolsService};

        let directory = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        let credentials = CredentialsService::new(
            &ctx,
            Some(directory.path().join(".credentials.yaml")),
            Some(directory.path().to_path_buf()),
        );
        credentials
            .write_record(
                "mcp-client/fixture",
                json!({ "kind": "grant", "payload": { "token": "grant" } }),
            )
            .unwrap();
        let manager = McpManagerService::new(
            oauth_config(),
            ctx.get::<ToolsService>().unwrap(),
            None,
            ctx,
            None,
        );

        assert!(manager.sign_out("fixture").await.is_err());
        assert!(credentials.read_record("mcp-client/fixture").is_some());
    }

    #[tokio::test]
    async fn generation_close_requires_confirmation_and_closes_the_replacement() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::Duration;

        let replacement_closed = AtomicBool::new(false);
        let error = confirm_generation_close(
            async { false },
            async {
                replacement_closed.store(true, Ordering::SeqCst);
                true
            },
            Duration::from_millis(50),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("cleanup was not confirmed"));
        assert!(replacement_closed.load(Ordering::SeqCst));

        confirm_generation_close(
            async { true },
            async { panic!("a confirmed old close must not close the replacement") },
            Duration::from_millis(50),
        )
        .await
        .unwrap();
    }

    #[test]
    fn public_tool_name_preserves_clean_names_and_hashes_lossy_names() {
        assert_eq!(public_tool_name("server", "lookup"), "mcp__server__lookup");

        let invalid = public_tool_name("server", "a.b/c");
        assert!(invalid.starts_with("mcp__server__a_b_c_"));
        assert_eq!(invalid.len(), "mcp__server__a_b_c_".len() + 12);
        assert!(
            invalid[19..]
                .chars()
                .all(|character| character.is_ascii_hexdigit())
        );

        let long_raw_name = "x".repeat(100);
        let truncated = public_tool_name("server", &long_raw_name);
        assert_eq!(truncated.len(), 64);
        assert_eq!(
            &truncated[..51],
            &format!("mcp__server__{}", "x".repeat(38))
        );
        assert!(
            truncated[52..]
                .chars()
                .all(|character| character.is_ascii_hexdigit())
        );

        let other_identity = public_tool_name("server", "a?b/c");
        assert_ne!(invalid, other_identity);
    }

    #[test]
    fn public_tool_name_truncates_long_multibyte_names_without_panicking() {
        let long_raw_name = format!("{}{}", "\u{754c}\u{1F642}".repeat(40), "tail");
        let truncated = public_tool_name("server", &long_raw_name);

        assert!(truncated.chars().count() <= 64);
        let suffix = truncated.rsplit('_').next().unwrap();
        assert_eq!(suffix.len(), 12);
        assert!(
            suffix
                .chars()
                .all(|character| character.is_ascii_hexdigit())
        );
    }

    #[test]
    fn remote_tool_infos_rejects_duplicate_public_names() {
        let error = remote_tool_infos(
            "server",
            &[remote_tool("duplicate"), remote_tool("duplicate")],
        )
        .unwrap_err();

        assert_eq!(
            error.to_string(),
            "mcp-client(server): server listed tool \"duplicate\" more than once — invalid tool list"
        );
    }

    #[test]
    fn mcp_content_projection_preserves_order_and_reports_unsupported_blocks() {
        let content = json!([
            { "type": "text", "text": "first" },
            { "type": "text", "text": "second" },
            7,
            { "type": "image", "mimeType": "image/png", "data": "raw" },
            { "type": "resource_link" },
            { "type": "future-block" },
            { "text": "missing type" }
        ]);

        let projected = project_mcp_content(Some(&content), "example");
        assert_eq!(
            projected,
            vec![
                ContentBlock::Text {
                    text: "first\nsecond\n[unsupported MCP content block: expected an object]"
                        .to_string()
                },
                ContentBlock::Text {
                    text: "[image unavailable: image/png; this result was not admitted to durable model context; raw image data remains available to programmatic callers]".to_string()
                },
                ContentBlock::Text {
                    text: "[resource link unavailable: the MCP block is missing its name or URI]\n[unsupported MCP content type: future-block]\n[unsupported MCP content type: undefined]".to_string()
                }
            ]
        );
    }

    #[test]
    fn mcp_is_error_requires_boolean_true() {
        assert!(mcp_result_is_error(&json!({ "isError": true })));
        assert!(!mcp_result_is_error(&json!({ "isError": false })));
        assert!(!mcp_result_is_error(&json!({ "isError": 1 })));
        assert!(!mcp_result_is_error(&json!({ "isError": "true" })));
        assert!(!mcp_result_is_error(&json!({})));
    }

    #[test]
    fn server_config_applies_upstream_timeout_and_reconnect_defaults() {
        let config: McpServerConfig = serde_json::from_value(json!({})).unwrap();

        assert_eq!(config.tool_call_timeout_ms, 60_000);
        assert_eq!(config.startup_timeout_ms, None);
        assert_eq!(config.close_timeout_ms, 5_000);
        assert!(!config.fail_on_startup_error);
        assert!(!config.is_on_demand());
        assert_eq!(config.max_instruction_bytes, 32_768);
        assert_eq!(config.catalog_description_max_length, 160);
        assert!(config.reconnect.enabled);
        assert_eq!(config.reconnect.initial_delay_ms, 500);
        assert_eq!(config.reconnect.max_delay_ms, 30_000);
        assert_eq!(config.reconnect.max_attempts, 10);
    }

    #[test]
    fn server_config_reads_tool_loading_and_output_limits() {
        let config: McpServerConfig = serde_json::from_value(json!({
            "toolLoading": "on-demand",
            "maxInstructionBytes": 128,
            "catalogDescriptionMaxLength": 40
        }))
        .unwrap();

        assert!(config.is_on_demand());
        assert_eq!(config.tool_loading.as_deref(), Some("on-demand"));
        assert_eq!(config.max_instruction_bytes, 128);
        assert_eq!(config.catalog_description_max_length, 40);
    }

    #[test]
    fn oauth_config_is_retained_and_rejects_an_authorization_header() {
        let config: McpServerConfig = serde_json::from_value(json!({
            "url": "https://mcp.example.test/",
            "oauth": { "credentialKey": "mcp-client/example", "clientId": "registered" }
        }))
        .unwrap();
        assert_eq!(
            config.resolved_oauth().unwrap().unwrap().client_id(),
            Some("registered")
        );
        let serialized = serde_json::to_value(&config).unwrap();
        assert_eq!(serialized["oauth"]["credentialKey"], "mcp-client/example");

        let mut conflicted = config;
        conflicted
            .headers
            .insert("aUtHoRiZaTiOn".into(), "Bearer static".into());
        assert!(
            conflicted
                .resolved_oauth()
                .unwrap_err()
                .to_string()
                .contains("Authorization header")
        );
    }

    #[test]
    fn eager_and_reconnect_instruction_limits_share_the_same_byte_validation() {
        let instructions = "### MCP server: example\n\n界界";
        let max_bytes = instructions.len() - 1;
        let eager_result = validate_instruction_size(instructions, max_bytes);
        let reconnect_result = validate_instruction_size(instructions, max_bytes);

        assert_eq!(
            eager_result.unwrap_err().to_string(),
            reconnect_result.unwrap_err().to_string()
        );
        validate_instruction_size(instructions, instructions.len()).unwrap();
    }

    #[test]
    fn reconnect_attempts_share_quota_and_reset_only_after_stability() {
        let stable_for = std::time::Duration::from_millis(30_000);
        assert_eq!(next_failed_attempt_count(1, None, stable_for), 2);
        assert_eq!(
            next_failed_attempt_count(3, Some(std::time::Duration::from_secs(20)), stable_for),
            4
        );
        assert_eq!(
            next_failed_attempt_count(3, Some(std::time::Duration::from_secs(30)), stable_for),
            1
        );
    }

    #[test]
    fn reconnect_delay_uses_exponential_backoff_capped_at_maximum() {
        assert_eq!(reconnect_delay(500, 30_000, 1), 500);
        assert_eq!(reconnect_delay(500, 30_000, 4), 4_000);
        assert_eq!(reconnect_delay(500, 3_000, 5), 3_000);
    }

    #[test]
    fn output_schema_is_preserved_when_supported_and_falls_back_otherwise() {
        let remote: McpRemoteTool = serde_json::from_value(json!({
            "name": "result",
            "outputSchema": { "type": "object", "properties": { "ok": { "type": "boolean" } } }
        }))
        .unwrap();
        assert_eq!(remote.output_schema.as_ref().unwrap()["type"], "object");
        let schema = json!({
            "type": "object",
            "properties": { "count": { "type": "integer" } }
        });
        assert_eq!(supported_output_schema(Some(&schema)), Some(schema.clone()));
        assert_eq!(
            supported_output_schema(Some(&json!({ "type": "record" }))),
            None
        );
        assert_eq!(
            mcp_result_schema(supported_output_schema(Some(&schema)).as_ref()),
            json!({
                "type": "object",
                "properties": {
                    "content": { "type": "array", "items": {} },
                    "structuredContent": schema
                },
                "required": ["content", "structuredContent"],
                "additionalProperties": false
            })
        );
        assert_eq!(
            mcp_result_schema(supported_output_schema(Some(&json!({ "type": "record" }))).as_ref())
                ["properties"]["structuredContent"],
            json!({})
        );
    }

    #[test]
    fn catalog_summary_honors_the_configured_utf16_limit() {
        let summary = catalog_summary_with_limit("界界界界界界界界", 6);
        assert_eq!(summary, "界界界...");
        assert_eq!(summary.encode_utf16().count(), 6);
    }

    struct FakeImageCapableAdapter;

    impl dsh_llm::LlmAdapter for FakeImageCapableAdapter {
        fn info(&self) -> dsh_llm::LlmProviderInfo {
            dsh_llm::LlmProviderInfo {
                id: "fake".to_string(),
                name: "Fake".to_string(),
            }
        }

        fn list_models<'a>(
            &'a self,
        ) -> BoxFuture<'a, Result<Vec<dsh_llm::LlmModelInfo>, dsh_llm::LlmError>> {
            Box::pin(async { Ok(vec![]) })
        }

        fn resolve_model<'a>(
            &'a self,
            model: &'a str,
        ) -> BoxFuture<'a, Result<dsh_llm::LlmResolvedModelInfo, dsh_llm::LlmError>> {
            let modalities = if model == "vision" {
                Some(vec!["text".to_string(), "image".to_string()])
            } else {
                Some(vec!["text".to_string()])
            };
            Box::pin(async move {
                Ok(dsh_llm::LlmResolvedModelInfo {
                    provider: "fake".to_string(),
                    id: model.to_string(),
                    name: model.to_string(),
                    context: None,
                    default_max_tokens: None,
                    system_prompt_update: None,
                    tool_update: None,
                    input_modalities: modalities,
                })
            })
        }

        fn stream<'a>(
            &'a self,
            _options: dsh_llm::GenerateOptions,
        ) -> BoxFuture<'a, dsh_llm::StreamResult> {
            Box::pin(async {
                Err(dsh_llm::LlmError::new("unused", "UNUSED"))
            })
        }
    }

    #[tokio::test]
    async fn mcp_image_projection_persists_valid_images_and_attaches_refs() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let store = AttachmentStore::new(&ctx, Some(dir.path().to_path_buf()));
        let llm = LlmRuntime::new(ctx.clone());
        let _adapter_guard = llm
            .register_adapter(Arc::new(FakeImageCapableAdapter))
            .unwrap();

        let png_b64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";
        let mut res = json!({
            "content": [
                { "type": "text", "text": "Here is an image:" },
                { "type": "image", "mimeType": "image/png", "data": png_b64 },
                { "type": "text", "text": "End of image." }
            ]
        });
        let exec = ToolExecution {
            model_provider: Some("fake".to_string()),
            model_name: Some("vision".to_string()),
            ..ToolExecution::default()
        };

        let projected = prepare_image_projection(&ctx, &exec, &mut res, "image").await;
        assert_eq!(projected.len(), 3);
        assert_eq!(
            projected[0],
            ContentBlock::Text {
                text: "Here is an image:".to_string()
            }
        );
        assert_eq!(
            projected[2],
            ContentBlock::Text {
                text: "End of image.".to_string()
            }
        );
        let ContentBlock::Image { attachment, offloaded } = &projected[1] else {
            panic!("expected Image block, got {:?}", projected[1]);
        };
        assert!(offloaded.is_none());
        let parsed = AttachmentStore::parse_image_ref(attachment).unwrap();
        assert_eq!(parsed.media_type, "image/png");
        assert_eq!(parsed.width, 1);
        assert_eq!(parsed.height, 1);
        let stored = store.read_image(&parsed).unwrap();
        assert_eq!(stored.data.len(), parsed.bytes);
        assert_eq!(res["content"][1]["attachment"], attachment.clone());
    }

    #[tokio::test]
    async fn mcp_image_projection_rejects_invalid_base64_missing_store_non_vision_and_admission_error() {
        let png_b64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";

        // 1. Non-canonical base64
        let ctx = Context::root();
        let mut res = json!({
            "content": [{ "type": "image", "mimeType": "image/png", "data": "raw!" }]
        });
        let exec = ToolExecution::default();
        let projected = prepare_image_projection(&ctx, &exec, &mut res, "image").await;
        assert_eq!(
            projected,
            vec![ContentBlock::Text {
                text: "[image unavailable: image/png; the image data is not canonical base64; raw image data remains available to programmatic callers]".to_string()
            }]
        );

        // 2. Missing attachment store
        let mut res = json!({
            "content": [{ "type": "image", "mimeType": "image/png", "data": png_b64 }]
        });
        let projected = prepare_image_projection(&ctx, &exec, &mut res, "image").await;
        assert_eq!(
            projected,
            vec![ContentBlock::Text {
                text: "[image unavailable: image/png; no attachment store is mounted; raw image data remains available to programmatic callers]".to_string()
            }]
        );

        // 3. Non-vision model
        let dir = tempfile::tempdir().unwrap();
        let _store = AttachmentStore::new(&ctx, Some(dir.path().to_path_buf()));
        let llm = LlmRuntime::new(ctx.clone());
        let _adapter_guard = llm
            .register_adapter(Arc::new(FakeImageCapableAdapter))
            .unwrap();
        let exec_text = ToolExecution {
            model_provider: Some("fake".to_string()),
            model_name: Some("text-only".to_string()),
            ..ToolExecution::default()
        };
        let mut res = json!({
            "content": [{ "type": "image", "mimeType": "image/png", "data": png_b64 }]
        });
        let projected = prepare_image_projection(&ctx, &exec_text, &mut res, "image").await;
        assert_eq!(
            projected,
            vec![ContentBlock::Text {
                text: "[image unavailable: image/png; model \"text-only\" does not declare image input; raw image data remains available to programmatic callers]".to_string()
            }]
        );

        // 4. Admission error (valid base64 of non-image bytes)
        let exec_vision = ToolExecution {
            model_provider: Some("fake".to_string()),
            model_name: Some("vision".to_string()),
            ..ToolExecution::default()
        };
        let fake_b64 = base64::engine::general_purpose::STANDARD.encode(b"not-a-png");
        let mut res = json!({
            "content": [{ "type": "image", "mimeType": "image/png", "data": fake_b64 }]
        });
        let projected = prepare_image_projection(&ctx, &exec_vision, &mut res, "image").await;
        let ContentBlock::Text { text } = &projected[0] else {
            panic!("expected diagnostic text");
        };
        assert!(text.contains("image admission rejected the result:"));
        assert!(!dir.path().join("blobs").exists());
    }
}
