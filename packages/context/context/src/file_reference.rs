//! Workspace file discovery (`file-reference-local`) supporting `@path` fuzzy completion
//! and `FILE_REFERENCE_PROMPT` aligned with `@deepseek-ai/dsh-context-file-reference-local`.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::{RpcFailure, TypertGatewayService};
use dsh_sandbox::WorkingDirectoryService;
use dsh_session::SessionStore;
use dsh_system_prompt::{PromptSection, SystemPromptService};
use dsh_util::SessionId;
use ignore::WalkBuilder;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub const DEFAULT_MAX_RESULTS: usize = 20;
pub const DEFAULT_MAX_ENTRIES: usize = 50_000;
pub const DEFAULT_EXCLUDED_DIRS: &[&str] = &[".git", "node_modules", "target", ".dsh", ".venv"];
pub const FILE_REFERENCE_PROMPT: &str = "Tokens prefixed with @ are paths the user explicitly referenced. Relative paths resolve from the workspace root; absolute paths identify files or directories on the host. A trailing slash marks a directory: list it when its contents matter. Anything else is a file: use the read tool when its contents are needed, and do not claim to have inspected it before reading. @\"...\" quotes a path containing spaces.";

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileReferenceConfig {
    #[serde(default = "default_max_results")]
    pub max_results: usize,
    #[serde(default = "default_max_entries")]
    pub max_entries: usize,
    #[serde(default = "default_excluded")]
    pub excluded_directories: Vec<String>,
}

fn default_max_results() -> usize {
    DEFAULT_MAX_RESULTS
}
fn default_max_entries() -> usize {
    DEFAULT_MAX_ENTRIES
}
fn default_excluded() -> Vec<String> {
    DEFAULT_EXCLUDED_DIRS.iter().map(|s| (*s).to_string()).collect()
}

impl Default for FileReferenceConfig {
    fn default() -> Self {
        Self {
            max_results: default_max_results(),
            max_entries: default_max_entries(),
            excluded_directories: default_excluded(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct FileReferenceCandidate {
    pub path: String,
    pub kind: String,
    pub score: i64,
}

/// Workspace `@path` discovery service (`ctx.fileReferences`).
pub struct FileReferenceService {
    ctx: Context,
    config: FileReferenceConfig,
    excluded: HashSet<String>,
}

impl FileReferenceService {
    pub fn new(ctx: &Context, config: FileReferenceConfig) -> anyhow::Result<Arc<Self>> {
        if config.max_results == 0 || config.max_entries == 0 {
            anyhow::bail!("file-reference-local: maxResults and maxEntries must be positive");
        }
        if config
            .excluded_directories
            .iter()
            .any(|d| d.is_empty() || d.contains('/') || d.contains('\\'))
        {
            anyhow::bail!("file-reference-local: excludedDirectories entries must be non-empty basenames");
        }
        let excluded: HashSet<String> = config.excluded_directories.iter().cloned().collect();
        let svc = Arc::new(Self {
            ctx: ctx.clone(),
            config,
            excluded,
        });
        ctx.provide_named("fileReferences", Arc::clone(&svc));
        Ok(svc)
    }

    pub fn resolve_root(&self, session_id: Option<&str>) -> PathBuf {
        let sess = session_id.and_then(|sid| {
            self.ctx
                .get::<SessionStore>()
                .and_then(|s| s.get(&SessionId::new(sid.to_string())))
        });
        if let Some(wd) = self.ctx.get::<WorkingDirectoryService>() {
            wd.resolve_for_session(sess.as_deref())
        } else {
            std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
        }
    }

    pub fn list(&self, root: &Path, query: &str) -> Vec<FileReferenceCandidate> {
        let q = query.trim().replace('\\', "/").to_ascii_lowercase();
        let excluded = self.excluded.clone();
        let max_entries = self.config.max_entries;

        let mut walker = WalkBuilder::new(root);
        walker
            .hidden(false)
            .git_ignore(true)
            .git_exclude(true)
            .filter_entry(move |entry| {
                let Some(name) = entry.file_name().to_str() else {
                    return true;
                };
                !(entry.depth() > 0 && excluded.contains(name))
            });

        let mut candidates = Vec::new();
        let mut seen = 0usize;
        for result in walker.build() {
            let Ok(entry) = result else {
                continue;
            };
            if entry.depth() == 0 {
                continue;
            }
            seen += 1;
            if seen > max_entries {
                break;
            }
            let Ok(rel) = entry.path().strip_prefix(root) else {
                continue;
            };
            let rel_str = rel.to_string_lossy().replace('\\', "/");
            if rel_str.is_empty() {
                continue;
            }
            let is_dir = entry.file_type().is_some_and(|ft| ft.is_dir());
            let kind = if is_dir { "directory" } else { "file" };
            let path_display = if is_dir {
                format!("{rel_str}/")
            } else {
                rel_str
            };

            if q.is_empty() {
                candidates.push(FileReferenceCandidate {
                    path: path_display,
                    kind: kind.to_string(),
                    score: if is_dir { 10 } else { 20 },
                });
            } else if let Some(score) = fuzzy_path_score(&path_display, &q) {
                candidates.push(FileReferenceCandidate {
                    path: path_display,
                    kind: kind.to_string(),
                    score,
                });
            }
        }

        candidates.sort_by(|a, b| {
            b.score
                .cmp(&a.score)
                .then_with(|| a.path.len().cmp(&b.path.len()))
                .then_with(|| a.path.cmp(&b.path))
        });
        candidates.truncate(self.config.max_results);
        candidates
    }
}

fn fuzzy_path_score(path: &str, query_lower: &str) -> Option<i64> {
    let p_lower = path.to_ascii_lowercase();
    let basename = p_lower.rsplit('/').find(|s| !s.is_empty()).unwrap_or(&p_lower);
    if basename == query_lower {
        return Some(10_000);
    }
    if basename.starts_with(query_lower) {
        return Some(8_000 - basename.len() as i64);
    }
    if p_lower.starts_with(query_lower) {
        return Some(6_500 - p_lower.len() as i64);
    }
    if let Some(pos) = basename.find(query_lower) {
        return Some(5_000 - pos as i64 - basename.len() as i64);
    }
    if let Some(pos) = p_lower.find(query_lower) {
        return Some(3_000 - pos as i64 - p_lower.len() as i64);
    }

    // Ordered character subsequence match.
    let mut q_chars = query_lower.chars().peekable();
    let mut gaps = 0i64;
    let mut matched = false;
    for ch in p_lower.chars() {
        if let Some(&target) = q_chars.peek() {
            if ch == target {
                matched = true;
                q_chars.next();
            } else if matched {
                gaps += 1;
            }
        }
    }
    if q_chars.peek().is_none() {
        Some((1_000 - gaps * 5 - p_lower.len() as i64).max(1))
    } else {
        None
    }
}

pub struct FileReferenceLocalPlugin;

impl Plugin for FileReferenceLocalPlugin {
    fn name(&self) -> &'static str {
        "file-reference-local"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["workingDirectory"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: FileReferenceConfig = if config.is_null() {
                FileReferenceConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            let svc = FileReferenceService::new(ctx, cfg)?;
            if let Some(sp) = ctx.get::<SystemPromptService>() {
                sp.add_section(
                    ctx,
                    PromptSection {
                        name: "context:file-reference".into(),
                        order: dsh_system_prompt::section_orders::FILE_REFERENCE,
                        text: FILE_REFERENCE_PROMPT.into(),
                    },
                );
            }
            if let Some(gw) = ctx.get::<TypertGatewayService>() {
                for endpoint in ["fileReference/list", "fileReferences/list"] {
                    let s = Arc::clone(&svc);
                    gw.register_rpc(endpoint, move |payload| {
                        let s = Arc::clone(&s);
                        Box::pin(async move {
                            let query = payload
                                .get("query")
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .to_string();
                            let sid = payload.get("sessionId").and_then(|v| v.as_str());
                            let root = s.resolve_root(sid);
                            let items = tokio::task::spawn_blocking(move || s.list(&root, &query))
                                .await
                                .map_err(|e| {
                                    RpcFailure::new("fileReference/join-failed", e.to_string())
                                })?;
                            Ok(json!({ "candidates": items }))
                        })
                    });
                }
            }
            Ok(())
        })
    }
}
