pub mod stdio;
pub mod tool;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use serde::{Deserialize, Serialize};
use serde_json::Value;
pub use stdio::{LspServerConfig, LspStdioConfig, LspStdioPlugin, StdioLspClient};
pub use tool::ToolLspPlugin;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LspPosition {
    pub line: u32,
    pub character: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LspRange {
    pub start: LspPosition,
    pub end: LspPosition,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LspLocation {
    pub uri: String,
    pub range: LspRange,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LspDiagnostic {
    pub uri: String,
    pub range: LspRange,
    pub severity: Option<u8>,
    pub message: String,
    pub source: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LspError {
    pub code: String,
    pub message: String,
}

impl LspError {
    pub fn unavailable(message: impl Into<String>) -> Self {
        Self {
            code: "LSP_UNAVAILABLE".to_string(),
            message: message.into(),
        }
    }
}

impl std::fmt::Display for LspError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for LspError {}

pub trait LspBackend: Send + Sync {
    fn definition<'a>(
        &'a self,
        file_path: &'a str,
        line: u32,
        character: u32,
    ) -> BoxFuture<'a, anyhow::Result<Value>>;

    fn references<'a>(
        &'a self,
        file_path: &'a str,
        line: u32,
        character: u32,
    ) -> BoxFuture<'a, anyhow::Result<Value>>;

    fn hover<'a>(
        &'a self,
        file_path: &'a str,
        line: u32,
        character: u32,
    ) -> BoxFuture<'a, anyhow::Result<Value>>;

    fn document_symbol<'a>(&'a self, file_path: &'a str) -> BoxFuture<'a, anyhow::Result<Value>>;

    fn workspace_symbol<'a>(&'a self, query: &'a str) -> BoxFuture<'a, anyhow::Result<Value>>;

    fn diagnostics<'a>(&'a self, file_path: &'a str) -> BoxFuture<'a, anyhow::Result<Value>>;

    fn notify_change<'a>(
        &'a self,
        _file_path: &'a str,
        _content: Option<&'a str>,
    ) -> BoxFuture<'a, anyhow::Result<i32>> {
        Box::pin(async { Ok(1) })
    }

    fn close_document<'a>(&'a self, _file_path: &'a str) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn shutdown<'a>(&'a self) -> BoxFuture<'a, ()>;
}

struct RegisteredBackend {
    id: u64,
    extensions: Vec<String>,
    backend: Arc<dyn LspBackend>,
}

pub struct LspService {
    next_id: Mutex<u64>,
    backends: Arc<Mutex<Vec<RegisteredBackend>>>,
}

impl Default for LspService {
    fn default() -> Self {
        Self::new()
    }
}

impl LspService {
    pub fn new() -> Self {
        Self {
            next_id: Mutex::new(1),
            backends: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn register_backend(
        &self,
        extensions: Vec<String>,
        backend: Arc<dyn LspBackend>,
    ) -> Disposer {
        let id = {
            let mut next = self.next_id.lock().expect("lsp next_id lock poisoned");
            let id = *next;
            *next += 1;
            id
        };
        let normalized: Vec<String> = extensions
            .into_iter()
            .map(|e| e.trim_start_matches('.').to_ascii_lowercase())
            .collect();
        self.backends
            .lock()
            .expect("lsp backends lock poisoned")
            .push(RegisteredBackend {
                id,
                extensions: normalized,
                backend,
            });
        let backends = self.backends.clone();
        Disposer::new(move || {
            if let Ok(mut guard) = backends.lock() {
                guard.retain(|b| b.id != id);
            }
        })
    }

    pub fn backend_for_file(&self, file_path: &str) -> Option<Arc<dyn LspBackend>> {
        let ext = std::path::Path::new(file_path)
            .extension()
            .and_then(|e| e.to_str())
            .map(|e| e.to_ascii_lowercase())
            .unwrap_or_default();
        let guard = self.backends.lock().expect("lsp backends lock poisoned");
        guard
            .iter()
            .find(|b| b.extensions.iter().any(|e| e == &ext) || b.extensions.is_empty())
            .map(|b| b.backend.clone())
    }

    pub fn first_backend(&self) -> Option<Arc<dyn LspBackend>> {
        self.backends
            .lock()
            .expect("lsp backends lock poisoned")
            .first()
            .map(|b| b.backend.clone())
    }

    pub fn all_backends(&self) -> Vec<Arc<dyn LspBackend>> {
        self.backends
            .lock()
            .expect("lsp backends lock poisoned")
            .iter()
            .map(|b| b.backend.clone())
            .collect()
    }
}

pub fn path_to_file_uri(path: &str) -> String {
    let abs = std::path::Path::new(path);
    let resolved = if abs.is_absolute() {
        abs.to_path_buf()
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(abs))
            .unwrap_or_else(|_| abs.to_path_buf())
    };
    let s = resolved.to_string_lossy().replace('\\', "/");
    if s.starts_with('/') {
        format!("file://{s}")
    } else {
        format!("file:///{s}")
    }
}

pub fn language_id_for_path(path: &str) -> &'static str {
    match std::path::Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| e.to_ascii_lowercase())
        .as_deref()
    {
        Some("rs") => "rust",
        Some("ts") | Some("tsx") => "typescript",
        Some("js") | Some("jsx") => "javascript",
        Some("py") => "python",
        Some("go") => "go",
        Some("json") => "json",
        Some("yaml") | Some("yml") => "yaml",
        Some("toml") => "toml",
        _ => "plaintext",
    }
}

pub struct LspPlugin;

impl Plugin for LspPlugin {
    fn name(&self) -> &'static str {
        "lsp"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        _config: serde_json::Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let service = Arc::new(LspService::new());
            ctx.provide_named("lsp", service.clone());
            ctx.effect(move || {
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    let backends = service.all_backends();
                    handle.spawn(async move {
                        for b in backends {
                            b.shutdown().await;
                        }
                    });
                }
            });
            Ok(())
        })
    }
}

pub type DiagnosticsMap = HashMap<String, Vec<Value>>;
