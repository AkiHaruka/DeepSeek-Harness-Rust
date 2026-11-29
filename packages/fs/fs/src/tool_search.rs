use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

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

pub const DEFAULT_GLOB_MAX_RESULTS: usize = 100;
pub const DEFAULT_GREP_MAX_MATCHES: usize = 250;
pub const DEFAULT_GREP_MAX_LINE_BYTES: usize = 2000;
pub const DEFAULT_SEARCH_TIMEOUT_MS: u64 = 30_000;
const VCS_EXCLUDES: &[&str] = &[".git", ".svn", ".hg", ".bzr", ".jj", ".sl"];
static NEXT_SPILL_ID: AtomicU64 = AtomicU64::new(1);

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

    fn inject(&self) -> &'static [&'static str] {
        &["tools", "fs"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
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
            let d_grep = tools.register(Arc::new(GrepTool { fs, cfg }));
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
        let over_cap = if self.cfg.sample_over_cap_glob_results {
            "is sampled across top-level entries"
        } else {
            "keeps the first paths"
        };
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "glob".into(),
            description: format!(
                "Find files, not directories, whose paths match a glob pattern, including hidden and ignored files. Returns up to {} paths in modification-time order; a larger result {over_cap} and reports where the complete list was saved.",
                self.cfg.glob_max_results
            ),
            parameters: json!({
                "type": "object",
                "properties": {
                    "pattern": { "type": "string", "description": "Glob pattern to match file paths against (e.g. \"**/*.ts\", \"src/**/*.test.js\"). A pattern with no \"/\" matches the basename at any depth, so \"*\" and \"*.ts\" both search the whole tree; include a separator to anchor the depth." },
                    "path": { "type": "string", "description": "Directory to search in. Defaults to the session workspace; a relative path resolves against it." }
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
            let sample_over_cap = self.cfg.sample_over_cap_glob_results;
            let cancel = exec.cancel.clone();

            let res = tokio::task::spawn_blocking(
                move || -> anyhow::Result<(Vec<String>, usize, String)> {
                    let mut matches: Vec<(std::time::SystemTime, String)> = Vec::new();
                    // Align with upstream `rg --files --no-ignore --hidden` excluding VCS dirs.
                    let walker = WalkBuilder::new(&root)
                        .hidden(false)
                        .ignore(false)
                        .git_ignore(false)
                        .git_global(false)
                        .git_exclude(false)
                        .filter_entry(|entry| {
                            let name = entry.file_name().to_string_lossy();
                            !VCS_EXCLUDES.contains(&name.as_ref())
                        })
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
                        }
                    }
                    matches.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
                    let all_paths: Vec<String> =
                        matches.into_iter().map(|(_, path)| path).collect();
                    let seen = all_paths.len();
                    let full_out = all_paths.join("\n");
                    let truncated = seen > cap;
                    let selected: Vec<String> = if truncated && sample_over_cap {
                        sample_across_top_level(all_paths.clone(), cap)
                    } else {
                        all_paths.into_iter().take(cap).collect()
                    };
                    Ok((selected, seen, full_out))
                },
            )
            .await;

            match res {
                Ok(Ok((paths, seen, full_out))) => {
                    if paths.is_empty() {
                        ToolExecutionResult::ok_text(exec.call_id.clone(), "No files found")
                    } else if seen <= cap {
                        ToolExecutionResult::ok_text(exec.call_id.clone(), paths.join("\n"))
                    } else {
                        let recovery = spill_search_result("glob", &full_out)
                            .map(|path| format!("Full sorted result stored at: {}. Use read with offset/limit, or grep this path to search within it.", path.display()))
                            .unwrap_or_else(|| "The complete result could not be saved; narrow pattern or path to see more.".to_string());
                        ToolExecutionResult::ok_text(
                            exec.call_id.clone(),
                            format!(
                                "{}\\n\\n(Showing {} of {seen} paths. {recovery})",
                                paths.join("\n"),
                                paths.len()
                            ),
                        )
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
            output: None,
            defer_loading: None,
            name: "grep".into(),
            description: format!(
                "Search file contents with a ripgrep regular expression. Returns matching lines with line numbers, grouped by file. Returns up to {} matches; a larger result reports where the complete match list was saved.",
                self.cfg.grep_max_matches
            ),
            parameters: json!({
                "type": "object",
                "properties": {
                    "pattern": { "type": "string", "description": "Regular expression to search for (ripgrep syntax)." },
                    "path": { "type": "string", "description": "File or directory to search. Defaults to the session workspace; a relative path resolves against it." },
                    "include": { "type": "string", "description": "One glob filter for which files to search (e.g. \"*.ts\", \"*.{js,jsx}\"). Not a list; negation is not supported." }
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
            let raw_include = exec
                .arguments
                .get("include")
                .or_else(|| exec.arguments.get("glob"))
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty());
            let glob_filter = match raw_include {
                Some(g) => {
                    if let Err(reason) = validate_include_glob(g) {
                        return ToolExecutionResult::err_text(exec.call_id.clone(), reason);
                    }
                    match Glob::new(g) {
                        Ok(compiled) => Some(compiled.compile_matcher()),
                        Err(e) => {
                            return ToolExecutionResult::err_text(
                                exec.call_id.clone(),
                                format!("Invalid include filter {g:?}: {e}"),
                            );
                        }
                    }
                }
                None => None,
            };
            let output_mode = exec
                .arguments
                .get("output_mode")
                .and_then(|v| v.as_str())
                .unwrap_or("content")
                .to_string();
            let case_insensitive = exec
                .arguments
                .get("-i")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let _context_lines = exec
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
            let mut searcher = SearcherBuilder::new()
                .binary_detection(BinaryDetection::quit(0))
                .line_number(true)
                .build();
            let cancel = exec.cancel.clone();

            let res = tokio::task::spawn_blocking(move || -> anyhow::Result<String> {
                let mut grouped_matches: BTreeMap<String, Vec<(usize, String)>> = BTreeMap::new();
                let mut files = Vec::new();
                let mut counts = BTreeMap::new();
                let mut total_hits = 0usize;
                let walker = WalkBuilder::new(&root)
                    .hidden(false)
                    .ignore(false)
                    .git_ignore(false)
                    .git_global(false)
                    .git_exclude(false)
                    .filter_entry(|entry| {
                        let name = entry.file_name().to_string_lossy();
                        !VCS_EXCLUDES.contains(&name.as_ref())
                    })
                    .build();
                for entry in walker {
                    if cancel.is_cancelled() {
                        anyhow::bail!("grep cancelled");
                    }
                    let Ok(entry) = entry else { continue; };
                    if !entry.file_type().is_some_and(|ft| ft.is_file()) {
                        continue;
                    }
                    let rel = entry.path().strip_prefix(&root).unwrap_or(entry.path())
                        .to_string_lossy().replace('\\', "/");
                    if let Some(ref gf) = glob_filter {
                        let fname = entry.file_name().to_string_lossy();
                        if !gf.is_match(&rel) && !gf.is_match(fname.as_ref()) { continue; }
                    }
                    let mut file_hits = 0usize;
                    let rel_for_group = rel.clone();
                    let _ = searcher.search_path(&matcher, entry.path(), UTF8(|line_num, line| {
                        file_hits += 1;
                        if output_mode == "content" {
                            let trimmed = line.trim_end_matches(&['\r', '\n'][..]);
                            grouped_matches.entry(rel_for_group.clone()).or_default()
                                .push((line_num as usize, preview_utf8_bytes(trimmed, max_line_bytes)));
                        }
                        Ok(true)
                    }));
                    if file_hits > 0 {
                        total_hits += file_hits;
                        match output_mode.as_str() {
                            "files_with_matches" => files.push(rel),
                            "count" => { counts.insert(rel, file_hits); }
                            _ => {}
                        }
                    }
                }

                let seen = match output_mode.as_str() {
                    "files_with_matches" => files.len(),
                    "count" => counts.len(),
                    _ => total_hits,
                };
                let cap = max_matches;
                let truncated = seen > cap;
                let full_out = match output_mode.as_str() {
                    "count" => counts.iter().map(|(f, c)| format!("{f}:{c}")).collect::<Vec<_>>().join("\n"),
                    "content" => format_groups(&grouped_matches, total_hits, None),
                    _ => files.join("\n"),
                };
                if seen == 0 {
                    return Ok("No matches found".to_string());
                }
                if !truncated {
                    return Ok(full_out);
                }
                let spill = spill_search_result("grep", &full_out);
                let kept = cap.min(seen);
                let body = match output_mode.as_str() {
                    "count" => counts.iter().take(cap).map(|(f, c)| format!("{f}:{c}")).collect::<Vec<_>>().join("\n"),
                    "content" => {
                        let retained = grouped_matches.into_iter().take(cap).collect::<BTreeMap<_, _>>();
                        format_groups(&retained, total_hits, Some(kept))
                    }
                    _ => files.into_iter().take(cap).collect::<Vec<_>>().join("\n"),
                };
                let recovery = spill.map(|path| format!("Full grep result stored at: {}. Use read with offset/limit, or grep this path to search within it.", path.display()))
                    .unwrap_or_else(|| "The complete result could not be saved; narrow pattern, path, or include to see more.".to_string());
                Ok(format!("{body}\n\n({recovery})"))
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

fn validate_include_glob(include: &str) -> Result<(), String> {
    if include.trim().is_empty() {
        return Err("include must be a non-empty glob when given".into());
    }
    if include.starts_with('!') {
        return Err(
            "include must be a positive glob filter; negated patterns are not supported".into(),
        );
    }
    let mut brace_depth = 0usize;
    for ch in include.chars() {
        match ch {
            '{' => brace_depth += 1,
            '}' => brace_depth = brace_depth.saturating_sub(1),
            ',' if brace_depth == 0 => {
                return Err("include must be one glob, not a comma-separated list (use {a,b} alternation instead)".into());
            }
            _ => {}
        }
    }
    Ok(())
}

fn sample_across_top_level(paths: Vec<String>, cap: usize) -> Vec<String> {
    let mut groups: BTreeMap<String, std::collections::VecDeque<String>> = BTreeMap::new();
    for p in paths {
        let top = p.split('/').next().unwrap_or(&p).to_string();
        groups.entry(top).or_default().push_back(p);
    }
    let mut out = Vec::with_capacity(cap);
    while out.len() < cap {
        let mut progressed = false;
        for q in groups.values_mut() {
            if out.len() >= cap {
                break;
            }
            if let Some(p) = q.pop_front() {
                out.push(p);
                progressed = true;
            }
        }
        if !progressed {
            break;
        }
    }
    out
}

fn format_groups(
    groups: &BTreeMap<String, Vec<(usize, String)>>,
    seen: usize,
    kept: Option<usize>,
) -> String {
    let header = if let Some(kept) = kept {
        format!("Found {kept} of {seen} matches")
    } else {
        format!(
            "Found {seen} {}",
            if seen == 1 { "match" } else { "matches" }
        )
    };
    let sections = groups
        .iter()
        .map(|(path, items)| {
            let lines = items
                .iter()
                .map(|(line, text)| format!("Line {line}: {text}"))
                .collect::<Vec<_>>()
                .join("\n");
            format!("{path}\n{lines}")
        })
        .collect::<Vec<_>>()
        .join("\n\n");
    format!("{header}\n\n{sections}")
}

fn spill_search_result(tool: &str, text: &str) -> Option<PathBuf> {
    let id = NEXT_SPILL_ID.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!("dsh-{tool}-{}-{id}.txt", std::process::id()));
    let mut file = std::fs::File::create(&path).ok()?;
    file.write_all(text.as_bytes()).ok()?;
    Some(path)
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
    use super::*;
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
        ToolsPlugin
            .apply(&ctx, serde_json::Value::Null)
            .await
            .unwrap();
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
                serde_json::json!({ "pattern": "needle", "path": dir.to_string_lossy(), "include": "*.rs" }),
            ))
            .await;
        let gr_text = format!("{:?}", gr.content);
        assert!(
            gr_text.contains("hello.rs") && gr_text.contains("Line 2:"),
            "{gr_text}"
        );
        assert!(!gr_text.contains("ignored.txt"));

        // Verify invalid negated include is rejected.
        let bad_gr = tools
            .execute_one(make(
                "grep",
                serde_json::json!({ "pattern": "needle", "include": "!*.txt" }),
            ))
            .await;
        assert!(bad_gr.is_error);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn grep_cap_header_and_spill_are_canonical() {
        let mut groups = BTreeMap::new();
        groups.insert("a.rs".to_string(), vec![(2, "needle".to_string())]);
        assert_eq!(
            format_groups(&groups, 3, Some(1)),
            "Found 1 of 3 matches\n\na.rs\nLine 2: needle"
        );
        let path = spill_search_result("grep-test", "full").unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "full");
        let _ = std::fs::remove_file(path);
    }
}
