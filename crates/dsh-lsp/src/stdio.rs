use std::collections::{HashMap, HashSet};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{Mutex, oneshot};

use crate::{LspBackend, LspService, language_id_for_path, path_to_file_uri};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LspServerConfig {
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub extensions: Vec<String>,
    #[serde(default)]
    pub root_uri: Option<String>,
    #[serde(default)]
    pub initialization_options: Option<Value>,
    #[serde(default)]
    pub enabled: Option<bool>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LspStdioConfig {
    #[serde(default)]
    pub servers: HashMap<String, LspServerConfig>,
}

struct ClientState {
    stdin: ChildStdin,
    child: Child,
}

pub struct StdioLspClient {
    config: LspServerConfig,
    next_id: AtomicU64,
    state: Mutex<Option<ClientState>>,
    pending: Arc<Mutex<HashMap<u64, oneshot::Sender<anyhow::Result<Value>>>>>,
    opened_uris: Mutex<HashSet<String>>,
    diagnostics: Arc<Mutex<HashMap<String, Vec<Value>>>>,
}

impl StdioLspClient {
    pub fn new(config: LspServerConfig) -> Self {
        Self {
            config,
            next_id: AtomicU64::new(1),
            state: Mutex::new(None),
            pending: Arc::new(Mutex::new(HashMap::new())),
            opened_uris: Mutex::new(HashSet::new()),
            diagnostics: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    async fn ensure_connected(&self) -> anyhow::Result<()> {
        {
            let guard = self.state.lock().await;
            if guard.is_some() {
                return Ok(());
            }
        }

        let mut cmd = Command::new(&self.config.command);
        cmd.args(&self.config.args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        let mut child = cmd.spawn()?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| anyhow::anyhow!("failed to open LSP stdin"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| anyhow::anyhow!("failed to open LSP stdout"))?;

        let pending = self.pending.clone();
        let diagnostics = self.diagnostics.clone();
        tokio::spawn(async move {
            let mut reader = BufReader::new(stdout);
            while let Ok(Some(msg)) = read_lsp_message(&mut reader).await {
                if let Some(id) = msg.get("id").and_then(|v| v.as_u64()) {
                    if let Some(tx) = pending.lock().await.remove(&id) {
                        if let Some(err) = msg.get("error") {
                            let _ = tx.send(Err(anyhow::anyhow!("LSP error: {err}")));
                        } else {
                            let _ = tx.send(Ok(msg.get("result").cloned().unwrap_or(Value::Null)));
                        }
                    }
                } else if msg.get("method").and_then(|v| v.as_str())
                    == Some("textDocument/publishDiagnostics")
                    && let Some(uri) = msg.pointer("/params/uri").and_then(|v| v.as_str())
                {
                    let diags = msg
                        .pointer("/params/diagnostics")
                        .and_then(|v| v.as_array())
                        .cloned()
                        .unwrap_or_default();
                    diagnostics.lock().await.insert(uri.to_string(), diags);
                }
            }
            let mut map = pending.lock().await;
            for (_, tx) in map.drain() {
                let _ = tx.send(Err(anyhow::anyhow!("LSP stdio connection closed")));
            }
        });

        {
            let mut guard = self.state.lock().await;
            *guard = Some(ClientState { stdin, child });
        }

        let root_uri = self.config.root_uri.clone().unwrap_or_else(|| {
            let cwd = std::env::current_dir().unwrap_or_default();
            path_to_file_uri(&cwd.to_string_lossy())
        });
        let _ = self
            .request(
                "initialize",
                json!({
                    "processId": std::process::id(),
                    "rootUri": root_uri,
                    "capabilities": {},
                    "initializationOptions": self.config.initialization_options,
                }),
            )
            .await?;
        self.notify("initialized", json!({})).await?;
        Ok(())
    }

    async fn ensure_opened(&self, file_path: &str) -> anyhow::Result<String> {
        let uri = path_to_file_uri(file_path);
        {
            let opened = self.opened_uris.lock().await;
            if opened.contains(&uri) {
                return Ok(uri);
            }
        }
        let text = tokio::fs::read_to_string(file_path).await.unwrap_or_default();
        self.notify(
            "textDocument/didOpen",
            json!({
                "textDocument": {
                    "uri": uri,
                    "languageId": language_id_for_path(file_path),
                    "version": 1,
                    "text": text,
                }
            }),
        )
        .await?;
        self.opened_uris.lock().await.insert(uri.clone());
        Ok(uri)
    }

    async fn write_frame(&self, payload: &Value) -> anyhow::Result<()> {
        let body = serde_json::to_vec(payload)?;
        let header = format!("Content-Length: {}\r\n\r\n", body.len());
        let mut guard = self.state.lock().await;
        let state = guard
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("LSP client not connected"))?;
        state.stdin.write_all(header.as_bytes()).await?;
        state.stdin.write_all(&body).await?;
        state.stdin.flush().await?;
        Ok(())
    }

    async fn notify(&self, method: &str, params: Value) -> anyhow::Result<()> {
        let payload = json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        });
        self.write_frame(&payload).await
    }

    async fn request(&self, method: &str, params: Value) -> anyhow::Result<Value> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.pending.lock().await.insert(id, tx);
        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        if let Err(err) = self.write_frame(&payload).await {
            self.pending.lock().await.remove(&id);
            return Err(err);
        }
        rx.await
            .map_err(|_| anyhow::anyhow!("LSP response channel dropped"))?
    }
}

impl LspBackend for StdioLspClient {
    fn definition<'a>(
        &'a self,
        file_path: &'a str,
        line: u32,
        character: u32,
    ) -> BoxFuture<'a, anyhow::Result<Value>> {
        Box::pin(async move {
            self.ensure_connected().await?;
            let uri = self.ensure_opened(file_path).await?;
            self.request(
                "textDocument/definition",
                json!({
                    "textDocument": { "uri": uri },
                    "position": { "line": line, "character": character }
                }),
            )
            .await
        })
    }

    fn references<'a>(
        &'a self,
        file_path: &'a str,
        line: u32,
        character: u32,
    ) -> BoxFuture<'a, anyhow::Result<Value>> {
        Box::pin(async move {
            self.ensure_connected().await?;
            let uri = self.ensure_opened(file_path).await?;
            self.request(
                "textDocument/references",
                json!({
                    "textDocument": { "uri": uri },
                    "position": { "line": line, "character": character },
                    "context": { "includeDeclaration": true }
                }),
            )
            .await
        })
    }

    fn hover<'a>(
        &'a self,
        file_path: &'a str,
        line: u32,
        character: u32,
    ) -> BoxFuture<'a, anyhow::Result<Value>> {
        Box::pin(async move {
            self.ensure_connected().await?;
            let uri = self.ensure_opened(file_path).await?;
            self.request(
                "textDocument/hover",
                json!({
                    "textDocument": { "uri": uri },
                    "position": { "line": line, "character": character }
                }),
            )
            .await
        })
    }

    fn document_symbol<'a>(&'a self, file_path: &'a str) -> BoxFuture<'a, anyhow::Result<Value>> {
        Box::pin(async move {
            self.ensure_connected().await?;
            let uri = self.ensure_opened(file_path).await?;
            self.request(
                "textDocument/documentSymbol",
                json!({ "textDocument": { "uri": uri } }),
            )
            .await
        })
    }

    fn workspace_symbol<'a>(&'a self, query: &'a str) -> BoxFuture<'a, anyhow::Result<Value>> {
        Box::pin(async move {
            self.ensure_connected().await?;
            self.request("workspace/symbol", json!({ "query": query }))
                .await
        })
    }

    fn diagnostics<'a>(&'a self, file_path: &'a str) -> BoxFuture<'a, anyhow::Result<Value>> {
        Box::pin(async move {
            self.ensure_connected().await?;
            let uri = self.ensure_opened(file_path).await?;
            let diags = self
                .diagnostics
                .lock()
                .await
                .get(&uri)
                .cloned()
                .unwrap_or_default();
            Ok(Value::Array(diags))
        })
    }

    fn shutdown<'a>(&'a self) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let mut guard = self.state.lock().await;
            if let Some(mut st) = guard.take() {
                let _ = st.child.kill().await;
            }
        })
    }
}

pub async fn read_lsp_message<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
) -> anyhow::Result<Option<Value>> {
    let mut content_length: Option<usize> = None;
    loop {
        let mut line = String::new();
        let n = reader.read_line(&mut line).await?;
        if n == 0 {
            return Ok(None);
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':')
            && k.trim().eq_ignore_ascii_case("Content-Length")
        {
            content_length = v.trim().parse::<usize>().ok();
        }
    }
    let len = content_length.ok_or_else(|| anyhow::anyhow!("missing Content-Length header"))?;
    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf).await?;
    let val = serde_json::from_slice(&buf)?;
    Ok(Some(val))
}

pub struct LspStdioPlugin;

impl Plugin for LspStdioPlugin {
    fn name(&self) -> &'static str {
        "lsp-stdio"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        config: serde_json::Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: LspStdioConfig = if config.is_null() {
                LspStdioConfig::default()
            } else {
                serde_json::from_value(config).unwrap_or_default()
            };
            let lsp = ctx
                .get_named("lsp")
                .and_then(|v| v.downcast::<LspService>().ok())
                .ok_or_else(|| anyhow::anyhow!("lsp service not available"))?;

            let mut disposers: Vec<Disposer> = Vec::new();
            for (_name, server_cfg) in cfg.servers {
                if !server_cfg.enabled.unwrap_or(true) {
                    continue;
                }
                let exts = server_cfg.extensions.clone();
                let client = Arc::new(StdioLspClient::new(server_cfg));
                disposers.push(lsp.register_backend(exts, client));
            }

            ctx.effect(move || {
                for d in disposers {
                    d.dispose();
                }
            });
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reads_content_length_framed_lsp_message() {
        let payload = json!({ "jsonrpc": "2.0", "id": 1, "result": { "capabilities": {} } });
        let body = serde_json::to_string(&payload).unwrap();
        let frame = format!("Content-Length: {}\r\n\r\n{}", body.len(), body);
        let mut reader = BufReader::new(frame.as_bytes());
        let parsed = read_lsp_message(&mut reader).await.unwrap().unwrap();
        assert_eq!(parsed["id"], 1);
        assert!(parsed["result"]["capabilities"].is_object());
    }
}
