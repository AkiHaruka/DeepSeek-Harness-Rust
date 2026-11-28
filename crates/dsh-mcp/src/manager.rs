use std::collections::HashMap;
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Disposer};
use dsh_credentials::CredentialsService;
use dsh_llm::ToolSchema;
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{Mutex, mpsc};

use crate::transport::{McpClient, McpRemoteTool};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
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
    #[serde(default)]
    pub load_mode: Option<String>,
    #[serde(default)]
    pub enabled: Option<bool>,
}

impl McpServerConfig {
    pub fn is_enabled(&self) -> bool {
        self.enabled.unwrap_or(true)
    }

    pub fn is_on_demand(&self) -> bool {
        self.load_mode
            .as_deref()
            .is_some_and(|m| m.eq_ignore_ascii_case("on-demand"))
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
}

struct ServerRuntime {
    config: McpServerConfig,
    client: Option<Arc<McpClient>>,
    status: String,
    error: Option<String>,
    tools: Vec<McpToolInfo>,
    disposers: Vec<Disposer>,
}

pub struct McpManagerService {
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
    ) -> Self {
        let mut servers = HashMap::new();
        for (name, cfg) in config.servers {
            let status = if cfg.is_enabled() {
                "disconnected".to_string()
            } else {
                "disabled".to_string()
            };
            servers.insert(
                name,
                ServerRuntime {
                    config: cfg,
                    client: None,
                    status,
                    error: None,
                    tools: Vec::new(),
                    disposers: Vec::new(),
                },
            );
        }
        let (tools_changed_tx, tools_changed_rx) = mpsc::unbounded_channel();
        Self {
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
                while let Some(server_name) = rx.recv().await {
                    if let Err(err) = this.load_server_tools(&server_name).await {
                        tracing::warn!(
                            server = %server_name,
                            error = %err,
                            "failed reloading MCP tools after notifications/tools/list_changed"
                        );
                    }
                }
            });
        }
    }

    pub async fn connect_eager(&self) {
        let names: Vec<String> = {
            let guard = self.servers.lock().await;
            guard
                .iter()
                .filter(|(_, rt)| rt.config.is_enabled() && !rt.config.is_on_demand())
                .map(|(name, _)| name.clone())
                .collect()
        };
        for name in names {
            if let Err(err) = self.load_server_tools(&name).await {
                tracing::warn!(server = %name, error = %err, "failed to connect eager MCP server");
            }
        }
    }

    pub async fn load_server_tools(&self, name: &str) -> anyhow::Result<Vec<McpToolInfo>> {
        let cfg = {
            let guard = self.servers.lock().await;
            let rt = guard
                .get(name)
                .ok_or_else(|| anyhow::anyhow!("MCP server not found: {name}"))?;
            if !rt.config.is_enabled() {
                anyhow::bail!("MCP server is disabled: {name}");
            }
            rt.config.clone()
        };

        let client = match self.connect_client(name, &cfg).await {
            Ok(c) => Arc::new(c),
            Err(err) => {
                let mut guard = self.servers.lock().await;
                if let Some(rt) = guard.get_mut(name) {
                    rt.status = "error".to_string();
                    rt.error = Some(err.to_string());
                }
                return Err(err);
            }
        };

        let remote_tools = match client.list_tools().await {
            Ok(t) => t,
            Err(err) => {
                client.close().await;
                let mut guard = self.servers.lock().await;
                if let Some(rt) = guard.get_mut(name) {
                    rt.status = "error".to_string();
                    rt.error = Some(err.to_string());
                }
                return Err(err);
            }
        };

        let mut infos = Vec::new();
        let mut new_disposers = Vec::new();
        for rt_tool in remote_tools {
            let registered_name = format!("mcp__{name}__{}", rt_tool.name);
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
                registered_name,
                remote_name: rt_tool.name,
                description,
                input_schema,
                client: client.clone(),
            });
            new_disposers.push(self.tools.register(proxy));
            infos.push(info);
        }

        let mut guard = self.servers.lock().await;
        if let Some(rt) = guard.get_mut(name) {
            if let Some(old_client) = rt.client.take() {
                old_client.close().await;
            }
            for d in rt.disposers.drain(..) {
                d.dispose();
            }
            rt.client = Some(client);
            rt.status = "connected".to_string();
            rt.error = None;
            rt.tools = infos.clone();
            rt.disposers = new_disposers;
        }
        Ok(infos)
    }

    pub async fn reconnect_server(&self, name: &str) -> anyhow::Result<McpServerStatus> {
        let _ = self.load_server_tools(name).await;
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
            })
            .collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub async fn disconnect_all(&self) {
        let mut guard = self.servers.lock().await;
        for rt in guard.values_mut() {
            for d in rt.disposers.drain(..) {
                d.dispose();
            }
            if let Some(client) = rt.client.take() {
                client.close().await;
            }
            if rt.config.is_enabled() {
                rt.status = "disconnected".to_string();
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

struct McpProxyTool {
    registered_name: String,
    remote_name: String,
    description: String,
    input_schema: Value,
    client: Arc<McpClient>,
}

impl ToolDefinition for McpProxyTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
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
                Ok(res) => {
                    let is_error = res
                        .get("isError")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);
                    let text = serde_json::to_string_pretty(&res).unwrap_or_else(|_| res.to_string());
                    if is_error {
                        ToolExecutionResult::err_text(exec.call_id.clone(), text)
                    } else {
                        ToolExecutionResult::ok_text(exec.call_id.clone(), text)
                    }
                }
                Err(err) => ToolExecutionResult::err_text(exec.call_id.clone(), err.to_string()),
            }
        })
    }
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
            defer_loading: None,
            name: "list_mcp_resources".to_string(),
            description: "List available resources exposed by connected MCP servers (or one named server)."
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
