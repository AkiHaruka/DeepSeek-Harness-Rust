use std::collections::HashMap;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{Mutex, mpsc, oneshot, watch};
use crate::oauth_credentials::{McpAuthorizationReason, McpAuthorizationRequired, McpOAuthCredentials};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpRemoteTool {
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default, alias = "input_schema")]
    pub input_schema: Option<Value>,
    #[serde(default, alias = "output_schema")]
    pub output_schema: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpResource {
    pub uri: String,
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub mime_type: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpResourceTemplate {
    pub uri_template: String,
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub mime_type: Option<String>,
}

enum TransportInner {
    Stdio {
        stdin: Mutex<ChildStdin>,
        pending: Arc<Mutex<HashMap<u64, oneshot::Sender<anyhow::Result<Value>>>>>,
        child: Box<Mutex<Child>>,
    },
    Http {
        url: String,
        headers: HashMap<String, String>,
        client: Client,
        session_id: Mutex<Option<String>>,
        oauth: Option<Arc<McpOAuthCredentials>>,
    },
}

pub struct McpClient {
    next_id: AtomicU64,
    closed_notified: AtomicBool,
    inner: TransportInner,
    tools_changed_tx: Option<mpsc::UnboundedSender<String>>,
    server_name: String,
    instructions: Mutex<Option<String>>,
    protocol_version: Mutex<Option<String>>,
    cancelled: watch::Sender<bool>,
}

impl McpClient {
    pub async fn connect_stdio(
        command: &str,
        args: &[String],
        env: &HashMap<String, String>,
        cwd: Option<&str>,
    ) -> anyhow::Result<Self> {
        Self::connect_stdio_named("", command, args, env, cwd, None).await
    }

    pub async fn connect_stdio_named(
        server_name: &str,
        command: &str,
        args: &[String],
        env: &HashMap<String, String>,
        cwd: Option<&str>,
        tools_changed_tx: Option<mpsc::UnboundedSender<String>>,
    ) -> anyhow::Result<Self> {
        let mut cmd = Command::new(command);
        cmd.args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .envs(env);
        if let Some(dir) = cwd
            && !dir.trim().is_empty()
        {
            cmd.current_dir(dir);
        }
        let mut child = cmd.spawn()?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| anyhow::anyhow!("failed to open mcp stdio stdin"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| anyhow::anyhow!("failed to open mcp stdio stdout"))?;

        let pending: Arc<Mutex<HashMap<u64, oneshot::Sender<anyhow::Result<Value>>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let reader_pending = pending.clone();
        let notify_tx = tools_changed_tx.clone();
        let notify_server = server_name.to_string();

        tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let Ok(msg) = serde_json::from_str::<Value>(trimmed) else {
                    continue;
                };
                if let Some(id) = msg.get("id").and_then(|v| v.as_u64())
                    && let Some(tx) = reader_pending.lock().await.remove(&id)
                {
                    if let Some(err) = msg.get("error") {
                        let _ = tx.send(Err(anyhow::anyhow!("MCP error: {err}")));
                    } else {
                        let _ = tx.send(Ok(msg.get("result").cloned().unwrap_or(Value::Null)));
                    }
                } else if msg.get("method").and_then(|v| v.as_str())
                    == Some("notifications/tools/list_changed")
                    && let Some(ref ntx) = notify_tx
                    && !notify_server.is_empty()
                {
                    let _ = ntx.send(notify_server.clone());
                }
            }
            let mut map = reader_pending.lock().await;
            for (_, tx) in map.drain() {
                let _ = tx.send(Err(anyhow::anyhow!("MCP stdio transport closed")));
            }
        });

        let (cancelled, _) = watch::channel(false);
        let client = Self {
            next_id: AtomicU64::new(1),
            closed_notified: AtomicBool::new(false),
            inner: TransportInner::Stdio {
                stdin: Mutex::new(stdin),
                pending,
                child: Box::new(Mutex::new(child)),
            },
            tools_changed_tx,
            server_name: server_name.to_string(),
            instructions: Mutex::new(None),
            protocol_version: Mutex::new(None),
            cancelled,
        };
        client.initialize().await?;
        Ok(client)
    }

    pub async fn connect_http(url: &str, headers: HashMap<String, String>) -> anyhow::Result<Self> {
        Self::connect_http_named("", url, headers, None).await
    }

    pub async fn connect_http_named(
        server_name: &str,
        url: &str,
        headers: HashMap<String, String>,
        tools_changed_tx: Option<mpsc::UnboundedSender<String>>,
    ) -> anyhow::Result<Self> {
        let (cancelled, _) = watch::channel(false);
        let client = Self {
            next_id: AtomicU64::new(1),
            closed_notified: AtomicBool::new(false),
            inner: TransportInner::Http {
                url: url.to_string(),
                headers,
                client: Client::new(),
                session_id: Mutex::new(None),
                oauth: None,
            },
            tools_changed_tx,
            server_name: server_name.to_string(),
            instructions: Mutex::new(None),
            protocol_version: Mutex::new(None),
            cancelled,
        };
        client.initialize().await?;
        Ok(client)
    }

    pub async fn connect_http_oauth_named(
        server_name: &str,
        url: &str,
        headers: HashMap<String, String>,
        tools_changed_tx: Option<mpsc::UnboundedSender<String>>,
        oauth: Arc<McpOAuthCredentials>,
    ) -> anyhow::Result<Self> {
        let (cancelled, _) = watch::channel(false);
        let client = Self {
            next_id: AtomicU64::new(1),
            closed_notified: AtomicBool::new(false),
            inner: TransportInner::Http {
                url: url.to_string(),
                headers,
                client: Client::new(),
                session_id: Mutex::new(None),
                oauth: Some(oauth),
            },
            tools_changed_tx,
            server_name: server_name.to_string(),
            instructions: Mutex::new(None),
            protocol_version: Mutex::new(None),
            cancelled,
        };
        client.initialize().await?;
        Ok(client)
    }
    async fn initialize(&self) -> anyhow::Result<()> {
        let result = self
            .request(
                "initialize",
                json!({
                    "protocolVersion": "2024-11-05",
                    "capabilities": {},
                    "clientInfo": {
                        "name": "dsh-mcp",
                        "version": env!("CARGO_PKG_VERSION"),
                    }
                }),
            )
            .await?;
        let instructions = result
            .get("instructions")
            .and_then(Value::as_str)
            .map(str::trim_end)
            .filter(|text| !text.is_empty())
            .map(ToString::to_string);
        *self.instructions.lock().await = instructions;
        let protocol_version = result
            .get("protocolVersion")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        *self.protocol_version.lock().await = Some(protocol_version.clone());
        if protocol_version != "2024-11-05" {
            tracing::warn!(server = %self.server_name, client_protocol_version = "2024-11-05", server_protocol_version = %protocol_version, "MCP server negotiated a different protocol version");
        }
        let _ = self.notify("notifications/initialized", json!({})).await;
        Ok(())
    }

    pub async fn instructions(&self) -> String {
        self.instructions.lock().await.clone().unwrap_or_default()
    }

    pub async fn protocol_version(&self) -> Option<String> {
        self.protocol_version.lock().await.clone()
    }

    pub async fn list_tools(&self) -> anyhow::Result<Vec<McpRemoteTool>> {
        let mut all = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let params = match &cursor {
                Some(c) => json!({ "cursor": c }),
                None => json!({}),
            };
            let res = self.request("tools/list", params).await?;
            let tools: Vec<McpRemoteTool> = res
                .get("tools")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?
                .unwrap_or_default();
            all.extend(tools);
            cursor = res
                .get("nextCursor")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            if cursor.is_none() {
                break;
            }
        }
        Ok(all)
    }

    pub async fn call_tool(&self, name: &str, arguments: Value) -> anyhow::Result<Value> {
        let result = self
            .request(
                "tools/call",
                json!({
                    "name": name,
                    "arguments": arguments,
                }),
            )
            .await;
        if result
            .as_ref()
            .is_err_and(|error| error.to_string() == "MCP stdio transport closed")
            && !self.closed_notified.swap(true, Ordering::AcqRel)
            && let Some(tx) = &self.tools_changed_tx
            && !self.server_name.is_empty()
        {
            let _ = tx.send(self.server_name.clone());
        }
        result
    }

    pub async fn list_resources(
        &self,
        cursor: Option<&str>,
    ) -> anyhow::Result<(Vec<McpResource>, Option<String>)> {
        let params = match cursor {
            Some(c) if !c.is_empty() => json!({ "cursor": c }),
            _ => json!({}),
        };
        let res = self.request("resources/list", params).await?;
        let items: Vec<McpResource> = res
            .get("resources")
            .cloned()
            .map(serde_json::from_value)
            .transpose()?
            .unwrap_or_default();
        let next = res
            .get("nextCursor")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        Ok((items, next))
    }

    pub async fn list_resource_templates(
        &self,
        cursor: Option<&str>,
    ) -> anyhow::Result<(Vec<McpResourceTemplate>, Option<String>)> {
        let params = match cursor {
            Some(c) if !c.is_empty() => json!({ "cursor": c }),
            _ => json!({}),
        };
        let res = self.request("resources/templates/list", params).await?;
        let items: Vec<McpResourceTemplate> = res
            .get("resourceTemplates")
            .cloned()
            .map(serde_json::from_value)
            .transpose()?
            .unwrap_or_default();
        let next = res
            .get("nextCursor")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        Ok((items, next))
    }

    pub async fn read_resource(&self, uri: &str) -> anyhow::Result<Value> {
        self.request("resources/read", json!({ "uri": uri })).await
    }

    pub async fn close(&self) -> bool {
        let _ = self.cancelled.send(true);
        if let TransportInner::Stdio { child, pending, .. } = &self.inner {
            pending.lock().await.clear();
            let mut guard = child.lock().await;
            if guard.try_wait().ok().flatten().is_none() && guard.start_kill().is_err() {
                return guard.wait().await.is_ok();
            }
            return guard.wait().await.is_ok();
        }
        true
    }

    async fn notify(&self, method: &str, params: Value) -> anyhow::Result<()> {
        let payload = json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        });
        match &self.inner {
            TransportInner::Stdio { stdin, .. } => {
                let mut line = serde_json::to_string(&payload)?;
                line.push('\n');
                let mut guard = stdin.lock().await;
                guard.write_all(line.as_bytes()).await?;
                guard.flush().await?;
            }
            TransportInner::Http {
                url,
                headers,
                client,
                session_id,
                oauth,
                ..
            } => {
                let mut req = client
                    .post(url)
                    .header("Content-Type", "application/json")
                    .header("Accept", "application/json, text/event-stream");
                for (k, v) in headers {
                    if oauth.is_none() || !k.eq_ignore_ascii_case("authorization") {
                        req = req.header(k, v);
                    }
                }
                if let Some(credentials) = oauth {
                    let mut grant = credentials.read(url)?;
                    if grant.expires_at.is_some_and(|expiry| {
                        std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_secs_f64()
                            * 1000.0
                            >= expiry
                    }) {
                        grant = credentials.refresh(url).await?;
                    }
                    req = req.bearer_auth(grant.tokens.access_token);
                }
                if let Some(sid) = session_id.lock().await.as_ref() {
                    req = req.header("Mcp-Session-Id", sid);
                }
                let _ = req.json(&payload).send().await;
            }
        }
        Ok(())
    }

    async fn request(&self, method: &str, params: Value) -> anyhow::Result<Value> {
        let mut cancelled = self.cancelled.subscribe();
        tokio::select! {
            biased;
            changed = cancelled.changed() => {
                let _ = changed;
                anyhow::bail!("MCP connection generation cancelled");
            }
            result = self.request_inner(method, params) => result,
        }
    }

    async fn request_inner(&self, method: &str, params: Value) -> anyhow::Result<Value> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });

        match &self.inner {
            TransportInner::Stdio { stdin, pending, .. } => {
                let (tx, rx) = oneshot::channel();
                pending.lock().await.insert(id, tx);
                let mut line = serde_json::to_string(&payload)?;
                line.push('\n');
                {
                    let mut guard = stdin.lock().await;
                    if let Err(e) = guard.write_all(line.as_bytes()).await {
                        pending.lock().await.remove(&id);
                        return Err(e.into());
                    }
                    guard.flush().await?;
                }
                rx.await
                    .map_err(|_| anyhow::anyhow!("MCP response channel dropped"))?
            }
            TransportInner::Http {
                url,
                headers,
                client,
                session_id,
                oauth,
            } => {
                let mut unauthorized_retry = false;
                let mut sent_token: Option<String> = None;
                let resp = loop {
                    let mut req = client
                        .post(url)
                        .header("Content-Type", "application/json")
                        .header("Accept", "application/json, text/event-stream");
                    for (k, v) in headers {
                        if oauth.is_none() || !k.eq_ignore_ascii_case("authorization") {
                            req = req.header(k, v);
                        }
                    }
                    if let Some(credentials) = oauth {
                        let mut grant = credentials.read(url)?;
                        if grant.expires_at.is_some_and(|expiry| {
                            std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .unwrap_or_default()
                                .as_secs_f64() * 1000.0 >= expiry
                        }) {
                            grant = credentials.refresh(url).await?;
                        }
                        sent_token = Some(grant.tokens.access_token.clone());
                        req = req.bearer_auth(grant.tokens.access_token);
                    }
                    if let Some(sid) = session_id.lock().await.as_ref() {
                        req = req.header("Mcp-Session-Id", sid);
                    }
                    let response = req.json(&payload).send().await?;
                    if response.status() == reqwest::StatusCode::FORBIDDEN
                        && oauth.is_some()
                        && response
                            .headers()
                            .get(reqwest::header::WWW_AUTHENTICATE)
                            .and_then(|value| value.to_str().ok())
                            .is_some_and(|value| value.to_ascii_lowercase().contains("insufficient_scope"))
                    {
                        return Err(anyhow::Error::new(McpAuthorizationRequired {
                            reason: McpAuthorizationReason::Scope,
                        }));
                    }
                    if response.status() == reqwest::StatusCode::UNAUTHORIZED
                        && let Some(credentials) = oauth
                    {
                        if unauthorized_retry {
                            return Err(anyhow::Error::new(McpAuthorizationRequired {
                                reason: McpAuthorizationReason::Rejected,
                            }));
                        }
                        unauthorized_retry = true;
                        if let Some(token) = sent_token.as_deref() {
                            credentials.refresh_if_access_token(url, token).await?;
                        } else {
                            credentials.refresh(url).await?;
                        }
                        continue;
                    }
                    break response;
                };
                if let Some(sid) = resp
                    .headers()
                    .get("mcp-session-id")
                    .and_then(|v| v.to_str().ok())
                {
                    *session_id.lock().await = Some(sid.to_string());
                }
                let status = resp.status();
                let content_type = resp
                    .headers()
                    .get("content-type")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_ascii_lowercase();
                let body = resp.text().await?;
                if !status.is_success() {
                    anyhow::bail!("MCP HTTP {status}: {body}");
                }
                let msg = if content_type.contains("text/event-stream") {
                    if let Some(ref tx) = self.tools_changed_tx
                        && !self.server_name.is_empty()
                        && body.contains("notifications/tools/list_changed")
                    {
                        let _ = tx.send(self.server_name.clone());
                    }
                    parse_sse_jsonrpc(&body, id)?
                } else {
                    serde_json::from_str::<Value>(&body)?
                };
                if let Some(err) = msg.get("error") {
                    anyhow::bail!("MCP error: {err}");
                }
                Ok(msg.get("result").cloned().unwrap_or(Value::Null))
            }
        }
    }
}

fn parse_sse_jsonrpc(body: &str, expected_id: u64) -> anyhow::Result<Value> {
    let mut fallback: Option<Value> = None;
    for line in body.lines() {
        let trimmed = line.trim();
        let Some(data) = trimmed.strip_prefix("data:") else {
            continue;
        };
        let data = data.trim();
        if data.is_empty() || data == "[DONE]" {
            continue;
        }
        if let Ok(val) = serde_json::from_str::<Value>(data) {
            if val.get("id").and_then(|v| v.as_u64()) == Some(expected_id) {
                return Ok(val);
            }
            if val.get("result").is_some() || val.get("error").is_some() {
                fallback = Some(val);
            }
        }
    }
    fallback.ok_or_else(|| anyhow::anyhow!("no JSON-RPC response in SSE stream"))
}
