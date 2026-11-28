use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::ToolSchema;
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use globset::{Glob, GlobMatcher};
use grep_regex::RegexMatcherBuilder;
use grep_searcher::sinks::UTF8;
use grep_searcher::{BinaryDetection, SearcherBuilder};
use ignore::WalkBuilder;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::FsLocalService;

pub const DEFAULT_GLOB_MAX_RESULTS: usize = 200;
pub const DEFAULT_GREP_MAX_MATCHES: usize = 200;
pub const DEFAULT_GREP_MAX_LINE_BYTES: usize = 1000;
pub const DEFAULT_SEARCH_TIMEOUT_MS: u64 = 30_000;

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolFsSearchConfig {
    #[serde(default)]
    pub sample_over_cap_glob_results: bool,
    #[serde(default = "default_glob_max")]
    pub glob_max_results: usize,
    #[serde(default = "default_grep_max")]
    pub grep_max_matches: usize,
    #[serde(default = "default_line_bytes")]
    pub grep_max_line_bytes: usize,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
}

fn default_glob_max() -> usize {
    DEFAULT_GLOB_MAX_RESULTS
}
fn default_grep_max() -> usize {
    DEFAULT_GREP_MAX_MATCHES
}
fn default_line_bytes() -> usize {
    DEFAULT_GREP_MAX_LINE_BYTES
}
fn default_timeout_ms() -> u64 {
    DEFAULT_SEARCH_TIMEOUT_MS
}

impl Default for ToolFsSearchConfig {
    fn default() -> Self {
        Self {
            sample_over_cap_glob_results: false,
            glob_max_results: DEFAULT_GLOB_MAX_RESULTS,
            grep_max_matches: DEFAULT_GREP_MAX_MATCHES,
            grep_max_line_bytes: DEFAULT_GREP_MAX_LINE_BYTES,
            timeout_ms: DEFAULT_SEARCH_TIMEOUT_MS,
        }
    }
}

pub struct ToolFsSearchPlugin;

impl Plugin for ToolFsSearchPlugin {
    fn name(&self) -> &'static str {
        "tool-fs-search"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        config: Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: ToolFsSearchConfig = if config.is_null() {
                ToolFsSearchConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            if cfg.glob_max_results == 0
                || cfg.grep_max_matches == 0
                || cfg.grep_max_line_bytes == 0
                || cfg.timeout_ms == 0
            {
                anyhow::bail!("tool-fs-search: caps and timeoutMs must be positive integers");
            }
            let tools = ctx
                .get::<ToolsService>()
                .ok_or_else(|| anyhow::anyhow!("tool-fs-search requires tools service"))?;
            let fs = ctx
                .get::<FsLocalService>()
                .ok_or_else(|| anyhow::anyhow!("tool-fs-search requires fs service"))?;

            let d_glob = tools.register(Arc::new(GlobTool {
                fs: Arc::clone(&fs),
                cfg: cfg.clone(),
            }));
            let d_grep = tools.register(Arc::new(GrepTool {
                fs,
                cfg,
            }));
            ctx.fiber().add_disposer(d_glob);
            ctx.fiber().add_disposer(d_grep);
            Ok(())
        })
    }
}

struct GlobTool {
    fs: Arc<FsLocalService>,
    cfg: ToolFsSearchConfig,
}

impl ToolDefinition for GlobTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            defer_loading: None,
            name: "glob".into(),
            description: "Find files matching a glob pattern while respecting .gitignore.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "pattern": { "type": "string", "description": "Glob pattern (e.g. **/*.rs)." },
                    "path": { "type": "string", "description": "Optional directory to search." }
                },
                "required": ["pattern"]
            }),
        }
    }

    fn timeout_ms(&self) -> Option<u64> {
        Some(self.cfg.timeout_ms)
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(pattern) = exec.arguments.get("pattern").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "glob requires string parameter `pattern`",
                );
            };
            let root = match exec.arguments.get("path").and_then(|v| v.as_str()) {
                Some(p) => match self.fs.resolve_path(&exec.session_id, p) {
                    Ok(resolved) => resolved,
                    Err(e) => {
                        return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string());
                    }
                },
                None => self.fs.resolve_cwd(&exec.session_id),
            };
            let matcher: GlobMatcher = match Glob::new(pattern) {
                Ok(g) => g.compile_matcher(),
                Err(e) => {
                    return ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        format!("Invalid glob pattern {pattern:?}: {e}"),
                    );
                }
            };
            let cap = self.cfg.glob_max_results;
            let cancel = exec.cancel.clone();

            let res = tokio::task::spawn_blocking(move || -> anyhow::Result<(Vec<String>, bool)> {
                let mut matches: Vec<(std::time::SystemTime, String)> = Vec::new();
                let mut truncated = false;
                let walker = WalkBuilder::new(&root)
                    .hidden(false)
                    .require_git(false)
                    .filter_entry(|entry| entry.file_name() != ".git")
                    .build();
                for entry in walker {
                    if cancel.is_cancelled() {
                        anyhow::bail!("glob cancelled");
                    }
                    let Ok(entry) = entry else { continue };
                    if !entry.file_type().is_some_and(|ft| ft.is_file()) {
                        continue;
                    }
                    let rel = entry
                        .path()
                        .strip_prefix(&root)
                        .unwrap_or(entry.path())
                        .to_string_lossy()
                        .replace('\\', "/");
                    if matcher.is_match(&rel) {
                        let mtime = entry
                            .metadata()
                            .ok()
                            .and_then(|m| m.modified().ok())
                            .unwrap_or(std::time::SystemTime::UNIX_EPOCH);
                        matches.push((mtime, rel));
                        if matches.len() >= cap * 4 {
                            truncated = true;
                            break;
                        }
                    }
                }
                matches.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
                if matches.len() > cap {
                    truncated = true;
                    matches.truncate(cap);
                }
                Ok((matches.into_iter().map(|(_, p)| p).collect(), truncated))
            })
            .await;

            match res {
                Ok(Ok((paths, truncated))) => {
                    if paths.is_empty() {
                        ToolExecutionResult::ok_text(exec.call_id.clone(), "No files matched.")
                    } else {
                        let mut out = paths.join("\n");
                        if truncated {
                            out.push_str(&format!("\n\n[Results capped at {cap} files]"));
                        }
                        ToolExecutionResult::ok_text(exec.call_id.clone(), out)
                    }
                }
                Ok(Err(e)) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
                Err(e) => ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    format!("glob worker failed: {e}"),
                ),
            }
        })
    }
}

struct GrepTool {
    fs: Arc<FsLocalService>,
    cfg: ToolFsSearchConfig,
}

impl ToolDefinition for GrepTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            defer_loading: None,
            name: "grep".into(),
            description: "Search file contents using regex while respecting .gitignore.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "pattern": { "type": "string", "description": "Regular expression to search for." },
                    "path": { "type": "string", "description": "Optional file or directory to search." },
                    "glob": { "type": "string", "description": "Optional glob filter for file names." },
                    "output_mode": {
                        "type": "string",
                        "enum": ["files_with_matches", "content", "count"],
                        "description": "Output mode."
                    },
                    "-i": { "type": "boolean", "description": "Case insensitive search." },
                    "-C": { "type": "integer", "description": "Context lines before and after each match." },
                    "head_limit": { "type": "integer", "description": "Maximum number of output items." }
                },
                "required": ["pattern"]
            }),
        }
    }

    fn timeout_ms(&self) -> Option<u64> {
        Some(self.cfg.timeout_ms)
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(pattern) = exec.arguments.get("pattern").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "grep requires string parameter `pattern`",
                );
            };
            let root: PathBuf = match exec.arguments.get("path").and_then(|v| v.as_str()) {
                Some(p) => match self.fs.resolve_path(&exec.session_id, p) {
                    Ok(resolved) => resolved,
                    Err(e) => {
                        return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string());
                    }
                },
                None => self.fs.resolve_cwd(&exec.session_id),
            };
            let glob_filter = match exec.arguments.get("glob").and_then(|v| v.as_str()) {
                Some(g) => match Glob::new(g) {
                    Ok(compiled) => Some(compiled.compile_matcher()),
                    Err(e) => {
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            format!("Invalid glob filter {g:?}: {e}"),
                        );
                    }
                },
                None => None,
            };
            let output_mode = exec
                .arguments
                .get("output_mode")
                .and_then(|v| v.as_str())
                .unwrap_or("files_with_matches")
                .to_string();
            let case_insensitive = exec
                .arguments
                .get("-i")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let context_lines = exec
                .arguments
                .get("-C")
                .and_then(|v| v.as_u64())
                .unwrap_or(0) as usize;
            let max_matches = exec
                .arguments
                .get("head_limit")
                .and_then(|v| v.as_u64())
                .map(|n| (n as usize).clamp(1, self.cfg.grep_max_matches))
                .unwrap_or(self.cfg.grep_max_matches);
            let max_line_bytes = self.cfg.grep_max_line_bytes;
            let matcher = match RegexMatcherBuilder::new()
                .case_insensitive(case_insensitive)
                .build(pattern)
            {
                Ok(m) => m,
                Err(e) => {
                    return ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        format!("Invalid regex {pattern:?}: {e}"),
                    );
                }
            };
            let cancel = exec.cancel.clone();

            let res = tokio::task::spawn_blocking(move || -> anyhow::Result<String> {
                let mut searcher = SearcherBuilder::new()
                    .binary_detection(BinaryDetection::quit(b'\x00'))
                    .before_context(if output_mode == "content" {
                        context_lines
                    } else {
                        0
                    })
                    .after_context(if output_mode == "content" {
                        context_lines
                    } else {
                        0
                    })
                    .build();

                let mut files: Vec<String> = Vec::new();
                let mut counts: BTreeMap<String, usize> = BTreeMap::new();
                let mut content_lines: Vec<String> = Vec::new();
                let mut total_hits = 0usize;
                let mut truncated = false;

                let walker = WalkBuilder::new(&root)
                    .hidden(false)
                    .require_git(false)
                    .filter_entry(|entry| entry.file_name() != ".git")
                    .build();

                for entry in walker {
                    if cancel.is_cancelled() {
                        anyhow::bail!("grep cancelled");
                    }
                    let Ok(entry) = entry else { continue };
                    if !entry.file_type().is_some_and(|ft| ft.is_file()) {
                        continue;
                    }
                    let rel = entry
                        .path()
                        .strip_prefix(&root)
                        .unwrap_or(entry.path())
                        .to_string_lossy()
                        .replace('\\', "/");
                    if let Some(ref gf) = glob_filter {
                        let fname = entry.file_name().to_string_lossy();
                        if !gf.is_match(&rel) && !gf.is_match(fname.as_ref()) {
                            continue;
                        }
                    }

                    let mut file_hits = 0usize;
                    let _ = searcher.search_path(
                        &matcher,
                        entry.path(),
                        UTF8(|line_num, line| {
                            file_hits += 1;
                            if output_mode == "content" {
                                let trimmed = line.trim_end_matches(&['\r', '\n'][..]);
                                let preview = preview_utf8_bytes(trimmed, max_line_bytes);
                                content_lines.push(format!("{rel}:{line_num}:{preview}"));
                            }
                            if total_hits + file_hits >= max_matches && output_mode == "content" {
                                truncated = true;
                                return Ok(false);
                            }
                            Ok(true)
                        }),
                    );

                    if file_hits > 0 {
                        total_hits += file_hits;
                        match output_mode.as_str() {
                            "files_with_matches" => {
                                files.push(rel);
                                if files.len() >= max_matches {
                                    truncated = true;
                                    break;
                                }
                            }
                            "count" => {
                                counts.insert(rel, file_hits);
                                if counts.len() >= max_matches {
                                    truncated = true;
                                    break;
                                }
                            }
                            _ => {
                                if truncated {
                                    break;
                                }
                            }
                        }
                    }
                }

                let mut out = match output_mode.as_str() {
                    "count" => counts
                        .into_iter()
                        .map(|(f, c)| format!("{f}:{c}"))
                        .collect::<Vec<_>>()
                        .join("\n"),
                    "content" => content_lines.join("\n"),
                    _ => files.join("\n"),
                };
                if out.is_empty() {
                    return Ok("No matches found.".into());
                }
                if truncated {
                    out.push_str(&format!("\n\n[Matches capped at {max_matches}]"));
                }
                Ok(out)
            })
            .await;

            match res {
                Ok(Ok(out)) => ToolExecutionResult::ok_text(exec.call_id.clone(), out),
                Ok(Err(e)) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
                Err(e) => ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    format!("grep worker failed: {e}"),
                ),
            }
        })
    }
}

fn preview_utf8_bytes(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut end = max_bytes;
    while !s.is_char_boundary(end) && end > 0 {
        end -= 1;
    }
    format!("{}...", &s[..end])
}

#[cfg(test)]
mod tests {
    use dsh_cordis::{Context, Plugin};
    use dsh_sandbox::WorkingDirectoryPlugin;
    use dsh_system_prompt::SystemPromptPlugin;
    use dsh_tools::{ToolExecution, ToolsPlugin, ToolsService};
    use dsh_util::{SessionId, ToolCallId};
    use tokio_util::sync::CancellationToken;

    use crate::{FsLocalPlugin, ToolFsPlugin, ToolFsSearchPlugin};

    #[tokio::test]
    async fn read_write_edit_glob_and_grep_work_with_sandbox() {
        let dir = std::env::temp_dir().join(format!("dsh_fs_test_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(".gitignore"), "ignored.txt\n").unwrap();
        std::fs::write(dir.join("ignored.txt"), "secret_needle\n").unwrap();

        let ctx = Context::root();
        ToolsPlugin.apply(&ctx, serde_json::Value::Null).await.unwrap();
        SystemPromptPlugin
            .apply(&ctx, serde_json::Value::Null)
            .await
            .unwrap();
        WorkingDirectoryPlugin
            .apply(&ctx, serde_json::Value::Null)
            .await
            .unwrap();
        dsh_sandbox::SandboxPolicyPlugin
            .apply(
                &ctx,
                serde_json::json!({
                    "mode": "workspace-write",
                    "workspaceRoot": dir.to_string_lossy()
                }),
            )
            .await
            .unwrap();
        FsLocalPlugin
            .apply(&ctx, serde_json::Value::Null)
            .await
            .unwrap();
        ToolFsPlugin
            .apply(&ctx, serde_json::Value::Null)
            .await
            .unwrap();
        ToolFsSearchPlugin
            .apply(&ctx, serde_json::Value::Null)
            .await
            .unwrap();

        let tools = ctx.get::<ToolsService>().unwrap();
        let make = |name: &str, args: serde_json::Value| ToolExecution {
            call_id: ToolCallId::new("c1"),
            name: name.into(),
            raw_arguments: args.to_string(),
            arguments: args,
            session_id: SessionId::new("s1"),
            scope: None,
            cancel: CancellationToken::new(),
            model_provider: None,
            model_name: None,
        };

        let w = tools
            .execute_one(make(
                "write",
                serde_json::json!({ "file_path": dir.join("hello.rs").to_string_lossy(), "content": "fn main() {\n    println!(\"old_needle\");\n}\n" }),
            ))
            .await;
        assert!(!w.is_error, "{:?}", w.content);

        let e = tools
            .execute_one(make(
                "edit",
                serde_json::json!({
                    "file_path": dir.join("hello.rs").to_string_lossy(),
                    "old_string": "old_needle",
                    "new_string": "new_needle"
                }),
            ))
            .await;
        assert!(!e.is_error, "{:?}", e.content);

        let r = tools
            .execute_one(make(
                "read",
                serde_json::json!({ "file_path": dir.join("hello.rs").to_string_lossy(), "offset": 1, "limit": 10 }),
            ))
            .await;
        assert!(!r.is_error);
        let r_text = format!("{:?}", r.content);
        assert!(r_text.contains("new_needle"), "{r_text}");

        let g = tools
            .execute_one(make(
                "glob",
                serde_json::json!({ "pattern": "**/*.rs", "path": dir.to_string_lossy() }),
            ))
            .await;
        assert!(format!("{:?}", g.content).contains("hello.rs"));

        let gr = tools
            .execute_one(make(
                "grep",
                serde_json::json!({ "pattern": "needle", "path": dir.to_string_lossy(), "output_mode": "files_with_matches" }),
            ))
            .await;
        let gr_text = format!("{:?}", gr.content);
        assert!(gr_text.contains("hello.rs"));
        assert!(!gr_text.contains("ignored.txt"));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
