use std::collections::HashMap;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{Mutex, oneshot};

use crate::{LspBackend, LspError, LspService, language_id_for_path, path_to_file_uri};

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
    opened_docs: Mutex<HashMap<String, i32>>,
    diagnostics: Arc<Mutex<HashMap<String, Vec<Value>>>>,
}

impl StdioLspClient {
    pub fn new(config: LspServerConfig) -> Self {
        Self {
            config,
            next_id: AtomicU64::new(1),
            state: Mutex::new(None),
            pending: Arc::new(Mutex::new(HashMap::new())),
            opened_docs: Mutex::new(HashMap::new()),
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
        let mut child = cmd.spawn().map_err(|e| {
            anyhow::Error::new(LspError::unavailable(format!(
                "LSP server {:?} failed to start: {e}",
                self.config.command
            )))
        })?;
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
            let opened = self.opened_docs.lock().await;
            if opened.contains_key(&uri) {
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
        self.opened_docs.lock().await.insert(uri.clone(), 1);
        Ok(uri)
    }

    /// Sync an updated buffer (`textDocument/didChange` with incremented version) or open at v1.
    pub async fn sync_change(&self, file_path: &str, new_text: Option<&str>) -> anyhow::Result<i32> {
        self.ensure_connected().await?;
        let uri = path_to_file_uri(file_path);
        let next_ver = {
            let mut opened = self.opened_docs.lock().await;
            if let Some(ver) = opened.get_mut(&uri) {
                *ver += 1;
                Some(*ver)
            } else {
                None
            }
        };
        let text = match new_text {
            Some(s) => s.to_string(),
            None => tokio::fs::read_to_string(file_path).await.unwrap_or_default(),
        };
        if let Some(version) = next_ver {
            self.notify(
                "textDocument/didChange",
                json!({
                    "textDocument": {
                        "uri": uri,
                        "version": version,
                    },
                    "contentChanges": [{ "text": text }]
                }),
            )
            .await?;
            Ok(version)
        } else {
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
            self.opened_docs.lock().await.insert(uri, 1);
            Ok(1)
        }
    }

    /// Notify `textDocument/didClose` and remove tracked version state.
    pub async fn close_doc(&self, file_path: &str) -> anyhow::Result<()> {
        let uri = path_to_file_uri(file_path);
        let removed = self.opened_docs.lock().await.remove(&uri).is_some();
        if removed {
            let _ = self
                .notify("textDocument/didClose", json!({ "textDocument": { "uri": uri } }))
                .await;
        }
        Ok(())
    }

    /// Clear cached open document versions and stale diagnostics (e.g. on workspace change).
    pub async fn invalidate_all(&self) {
        self.opened_docs.lock().await.clear();
        self.diagnostics.lock().await.clear();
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

    fn notify_change<'a>(
        &'a self,
        file_path: &'a str,
        content: Option<&'a str>,
    ) -> BoxFuture<'a, anyhow::Result<i32>> {
        Box::pin(async move { self.sync_change(file_path, content).await })
    }

    fn close_document<'a>(&'a self, file_path: &'a str) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move { self.close_doc(file_path).await })
    }

    fn shutdown<'a>(&'a self) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            self.opened_docs.lock().await.clear();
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

    #[tokio::test]
    async fn unavailable_binary_yields_structured_lsp_unavailable_error() {
        let client = StdioLspClient::new(LspServerConfig {
            command: "dsh-definitely-nonexistent-lsp-bin-999".to_string(),
            args: Vec::new(),
            extensions: vec!["rs".to_string()],
            root_uri: None,
            initialization_options: None,
            enabled: Some(true),
        });
        let err = client.definition("src/main.rs", 0, 0).await.unwrap_err();
        let typed = err.downcast_ref::<LspError>().expect("typed LspError");
        assert_eq!(typed.code, "LSP_UNAVAILABLE");
    }

    #[tokio::test]
    async fn did_change_increments_document_version_and_did_close_resets() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("demo.rs");
        std::fs::write(&file, "fn a() {}\n").unwrap();
        let log_file = dir.path().join("methods.log");

        #[cfg(windows)]
        let (cmd, args) = (
            "powershell".to_string(),
            vec![
                "-NoProfile".to_string(),
                "-Command".to_string(),
                format!(
                    r#"$log = '{}'; while ($true) {{ $line = [Console]::In.ReadLine(); if ($null -eq $line) {{ break }}; if ($line -match 'Content-Length:\s*(\d+)') {{ $len = [int]$Matches[1]; [void][Console]::In.ReadLine(); $buf = New-Object char[] $len; $read = 0; while ($read -lt $len) {{ $n = [Console]::In.Read($buf, $read, $len - $read); if ($n -le 0) {{ break }}; $read += $n }}; $json = (-join $buf) | ConvertFrom-Json; Add-Content -Path $log -Value "$($json.method):$($json.params.textDocument.version)"; if ($null -ne $json.id) {{ $resp = '{{"jsonrpc":"2.0","id":' + $json.id + ',"result":{{}}}}'; $hdr = "Content-Length: " + [Text.Encoding]::UTF8.GetByteCount($resp) + "`r`n`r`n"; [Console]::Out.Write($hdr + $resp); [Console]::Out.Flush() }} }} }}"#,
                    log_file.display()
                ),
            ],
        );
        #[cfg(not(windows))]
        let (cmd, args) = (
            "sh".to_string(),
            vec![
                "-c".to_string(),
                format!(
                    r#"while IFS= read -r line; do case "$line" in Content-Length:*) len=$(printf '%s' "$line" | tr -cd '0-9'); IFS= read -r _; body=$(dd bs=1 count="$len" 2>/dev/null); m=$(printf '%s' "$body" | sed -n 's/.*"method":"\([^"]*\)".*/\1/p'); v=$(printf '%s' "$body" | sed -n 's/.*"version":\([0-9]*\).*/\1/p'); printf '%s:%s\n' "$m" "$v" >> "{}"; case "$body" in *'"initialize"'*) resp='{{"jsonrpc":"2.0","id":1,"result":{{}}}}'; printf 'Content-Length: %s\r\n\r\n%s' "${{#resp}}" "$resp" ;; *'"textDocument/hover"'*) resp='{{"jsonrpc":"2.0","id":2,"result":null}}'; printf 'Content-Length: %s\r\n\r\n%s' "${{#resp}}" "$resp" ;; esac ;; esac; done"#,
                    log_file.display()
                ),
            ],
        );

        let client = StdioLspClient::new(LspServerConfig {
            command: cmd,
            args,
            extensions: vec!["rs".to_string()],
            root_uri: None,
            initialization_options: None,
            enabled: Some(true),
        });

        let v1 = client.sync_change(file.to_str().unwrap(), Some("fn a() {}\n")).await.unwrap();
        assert_eq!(v1, 1);
        let v2 = client.sync_change(file.to_str().unwrap(), Some("fn b() {}\n")).await.unwrap();
        assert_eq!(v2, 2);
        client.close_doc(file.to_str().unwrap()).await.unwrap();
        let v3 = client.sync_change(file.to_str().unwrap(), Some("fn c() {}\n")).await.unwrap();
        assert_eq!(v3, 1);
        // Round-trip request guarantees the child LSP processed all preceding notifications before shutdown.
        let _ = client.hover(file.to_str().unwrap(), 0, 0).await.unwrap();
        client.shutdown().await;

        let log_txt = std::fs::read_to_string(&log_file).unwrap_or_default();
        assert!(log_txt.contains("textDocument/didOpen:1"), "log: {log_txt}");
        assert!(log_txt.contains("textDocument/didChange:2"), "log: {log_txt}");
        assert!(log_txt.contains("textDocument/didClose:"), "log: {log_txt}");
    }
}
