use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::ToolSchema;
use dsh_system_prompt::{PromptSection, SystemPromptService};
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use serde::Deserialize;
use serde_json::{Value, json};
use similar::TextDiff;

use crate::FsLocalService;

pub const DEFAULT_READ_LIMIT: usize = 2000;
pub const DEFAULT_READ_MAX_LINE_LENGTH: usize = 2000;
pub const DEFAULT_READ_MAX_BYTES: usize = 51_200;

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolFsConfig {
    #[serde(default = "default_true")]
    pub read: bool,
    #[serde(default = "default_true")]
    pub write: bool,
    #[serde(default = "default_true")]
    pub edit: bool,
    #[serde(default)]
    pub apply_patch: bool,
    #[serde(default = "default_read_limit")]
    pub read_limit: usize,
    #[serde(default = "default_read_max_line_length")]
    pub read_max_line_length: usize,
    #[serde(default = "default_read_max_bytes")]
    pub read_max_bytes: usize,
}

fn default_true() -> bool {
    true
}
fn default_read_limit() -> usize {
    DEFAULT_READ_LIMIT
}
fn default_read_max_line_length() -> usize {
    DEFAULT_READ_MAX_LINE_LENGTH
}
fn default_read_max_bytes() -> usize {
    DEFAULT_READ_MAX_BYTES
}

impl Default for ToolFsConfig {
    fn default() -> Self {
        Self {
            read: true,
            write: true,
            edit: true,
            apply_patch: false,
            read_limit: DEFAULT_READ_LIMIT,
            read_max_line_length: DEFAULT_READ_MAX_LINE_LENGTH,
            read_max_bytes: DEFAULT_READ_MAX_BYTES,
        }
    }
}

pub struct ToolFsPlugin;

impl Plugin for ToolFsPlugin {
    fn name(&self) -> &'static str {
        "tool-fs"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        config: Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: ToolFsConfig = if config.is_null() {
                ToolFsConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            if cfg.read_limit == 0 || cfg.read_max_line_length == 0 || cfg.read_max_bytes == 0 {
                anyhow::bail!("tool-fs: read caps must be positive integers");
            }

            let tools = ctx
                .get::<ToolsService>()
                .ok_or_else(|| anyhow::anyhow!("tool-fs requires tools service"))?;
            let fs = ctx
                .get::<FsLocalService>()
                .ok_or_else(|| anyhow::anyhow!("tool-fs requires fs service"))?;

            if cfg.read {
                let d = tools.register(Arc::new(ReadTool {
                    fs: Arc::clone(&fs),
                    cfg: cfg.clone(),
                }));
                ctx.fiber().add_disposer(d);
            }
            if cfg.write {
                let d = tools.register(Arc::new(WriteTool {
                    fs: Arc::clone(&fs),
                }));
                ctx.fiber().add_disposer(d);
            }
            if cfg.edit {
                let d = tools.register(Arc::new(EditTool {
                    fs: Arc::clone(&fs),
                }));
                ctx.fiber().add_disposer(d);
            }
            if cfg.apply_patch {
                let d = tools.register(Arc::new(ApplyPatchTool {
                    fs: Arc::clone(&fs),
                }));
                ctx.fiber().add_disposer(d);
            }

            if let Some(sp) = ctx.get::<SystemPromptService>() {
                sp.add_section(
                    ctx,
                    PromptSection {
                        name: "tool-fs".into(),
                        order: 20,
                        text: "Use `read`, `write`, and `edit` for inspecting and modifying files instead of shell commands. Prefer `edit` for surgical changes to existing files.".into(),
                    },
                );
            }
            Ok(())
        })
    }
}

struct ReadTool {
    fs: Arc<FsLocalService>,
    cfg: ToolFsConfig,
}

impl ToolDefinition for ReadTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            defer_loading: None,
            name: "read".into(),
            description: "Read a UTF-8 text file with 1-based line numbers and bounded windowing.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "file_path": { "type": "string", "description": "Path to the file to read." },
                    "offset": { "type": "integer", "minimum": 1, "description": "1-based starting line number." },
                    "limit": { "type": "integer", "minimum": 1, "description": "Maximum number of lines to return." }
                },
                "required": ["file_path"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(file_path) = exec.arguments.get("file_path").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "read requires string parameter `file_path`",
                );
            };
            let offset = exec
                .arguments
                .get("offset")
                .and_then(|v| v.as_u64())
                .map(|n| n.max(1) as usize)
                .unwrap_or(1);
            let limit = exec
                .arguments
                .get("limit")
                .and_then(|v| v.as_u64())
                .map(|n| (n as usize).clamp(1, self.cfg.read_limit))
                .unwrap_or(self.cfg.read_limit);

            let path = match self.fs.resolve_path(&exec.session_id, file_path) {
                Ok(p) => p,
                Err(e) => return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
            };

            let bytes = match tokio::fs::read(&path).await {
                Ok(b) => b,
                Err(e) => {
                    return ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        format!("Failed to read {}: {e}", path.display()),
                    );
                }
            };
            let text = match String::from_utf8(bytes) {
                Ok(t) => t,
                Err(_) => {
                    return ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        format!("File {} is not valid UTF-8 text", path.display()),
                    );
                }
            };

            let all_lines: Vec<&str> = text.lines().collect();
            let total_lines = all_lines.len();
            if total_lines == 0 {
                return ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    format!("File {} is empty (0 lines).", path.display()),
                );
            }
            if offset > total_lines {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    format!(
                        "offset {offset} exceeds file length ({total_lines} lines) in {}",
                        path.display()
                    ),
                );
            }

            let start_idx = offset - 1;
            let mut out = String::new();
            let mut emitted_lines = 0usize;
            let mut truncated_by_bytes = false;

            for (idx, line) in all_lines.iter().enumerate().skip(start_idx).take(limit) {
                let mut rendered_line = if line.chars().count() > self.cfg.read_max_line_length {
                    let prefix: String = line.chars().take(self.cfg.read_max_line_length).collect();
                    format!("{prefix}... [line truncated]")
                } else {
                    (*line).to_string()
                };
                rendered_line = format!("{:>6}\t{}\n", idx + 1, rendered_line);
                if out.len() + rendered_line.len() > self.cfg.read_max_bytes && emitted_lines > 0
                {
                    truncated_by_bytes = true;
                    break;
                }
                out.push_str(&rendered_line);
                emitted_lines += 1;
            }

            let end_line = start_idx + emitted_lines;
            if end_line < total_lines || truncated_by_bytes {
                out.push_str(&format!(
                    "\n[Showing lines {offset}-{end_line} of {total_lines}. Use offset={} to read further.]",
                    end_line + 1
                ));
            }
            ToolExecutionResult::ok_text(exec.call_id.clone(), out)
        })
    }
}

struct WriteTool {
    fs: Arc<FsLocalService>,
}

impl ToolDefinition for WriteTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            defer_loading: None,
            name: "write".into(),
            description: "Write UTF-8 text to a file, creating parent directories if needed.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "file_path": { "type": "string", "description": "Destination file path." },
                    "content": { "type": "string", "description": "Full text content to write." }
                },
                "required": ["file_path", "content"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(file_path) = exec.arguments.get("file_path").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "write requires string parameter `file_path`",
                );
            };
            let Some(content) = exec.arguments.get("content").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "write requires string parameter `content`",
                );
            };

            let path = match self.fs.resolve_path(&exec.session_id, file_path) {
                Ok(p) => p,
                Err(e) => return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
            };
            if let Err(e) = self.fs.check_write(&exec.session_id, &path) {
                return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string());
            }

            if let Some(parent) = path.parent()
                && let Err(e) = tokio::fs::create_dir_all(parent).await
            {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    format!("Failed to create parent directory {}: {e}", parent.display()),
                );
            }
            let bytes = content.as_bytes().to_vec();
            let path_c = path.clone();
            if let Err(e) = tokio::task::spawn_blocking(move || {
                dsh_util::atomic_write::atomic_write_bytes(&path_c, &bytes)
            })
            .await
            .unwrap_or_else(|e| Err(std::io::Error::other(e)))
            {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    format!("Failed to write {}: {e}", path.display()),
                );
            }

            ToolExecutionResult::ok_text(
                exec.call_id.clone(),
                format!(
                    "Wrote {} bytes ({} lines) to {}",
                    content.len(),
                    content.lines().count(),
                    path.display()
                ),
            )
        })
    }
}

struct EditTool {
    fs: Arc<FsLocalService>,
}

impl ToolDefinition for EditTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            defer_loading: None,
            name: "edit".into(),
            description: "Perform exact string replacement in an existing UTF-8 text file.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "file_path": { "type": "string", "description": "Path to the file to edit." },
                    "old_string": { "type": "string", "description": "Exact text to replace." },
                    "new_string": { "type": "string", "description": "Replacement text." },
                    "replace_all": { "type": "boolean", "description": "Replace all occurrences instead of requiring a unique match." }
                },
                "required": ["file_path", "old_string", "new_string"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(file_path) = exec.arguments.get("file_path").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "edit requires string parameter `file_path`",
                );
            };
            let Some(old_string) = exec.arguments.get("old_string").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "edit requires string parameter `old_string`",
                );
            };
            let Some(new_string) = exec.arguments.get("new_string").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "edit requires string parameter `new_string`",
                );
            };
            if old_string.is_empty() {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "edit requires non-empty `old_string`",
                );
            }
            if old_string == new_string {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "`new_string` must differ from `old_string`",
                );
            }
            let replace_all = exec
                .arguments
                .get("replace_all")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);

            let path = match self.fs.resolve_path(&exec.session_id, file_path) {
                Ok(p) => p,
                Err(e) => return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
            };
            if let Err(e) = self.fs.check_write(&exec.session_id, &path) {
                return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string());
            }

            let original = match tokio::fs::read_to_string(&path).await {
                Ok(s) => s,
                Err(e) => {
                    return ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        format!("Failed to read {}: {e}", path.display()),
                    );
                }
            };

            let count = original.matches(old_string).count();
            if count == 0 {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    format!("`old_string` not found in {}", path.display()),
                );
            }
            if !replace_all && count > 1 {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    format!(
                        "`old_string` matched {count} times in {}; provide more context or set `replace_all: true`",
                        path.display()
                    ),
                );
            }

            let updated = if replace_all {
                original.replace(old_string, new_string)
            } else {
                original.replacen(old_string, new_string, 1)
            };

            let bytes = updated.as_bytes().to_vec();
            let path_c = path.clone();
            if let Err(e) = tokio::task::spawn_blocking(move || {
                dsh_util::atomic_write::atomic_write_bytes(&path_c, &bytes)
            })
            .await
            .unwrap_or_else(|e| Err(std::io::Error::other(e)))
            {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    format!("Failed to write {}: {e}", path.display()),
                );
            }

            let diff = TextDiff::from_lines(&original, &updated)
                .unified_diff()
                .context_radius(3)
                .header(
                    &format!("a/{}", path.display()),
                    &format!("b/{}", path.display()),
                )
                .to_string();

            ToolExecutionResult::ok_text(
                exec.call_id.clone(),
                format!("Edited {} ({count} replacement(s)):\n{diff}", path.display()),
            )
        })
    }
}

struct ApplyPatchTool {
    fs: Arc<FsLocalService>,
}

impl ToolDefinition for ApplyPatchTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            defer_loading: None,
            name: "apply_patch".into(),
            description: "Apply a multi-file patch in `*** Begin Patch` format.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "patch": { "type": "string", "description": "Patch text." }
                },
                "required": ["patch"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(patch_text) = exec.arguments.get("patch").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "apply_patch requires string parameter `patch`",
                );
            };
            match apply_codex_patch(&self.fs, &exec.session_id, patch_text).await {
                Ok(summary) => ToolExecutionResult::ok_text(exec.call_id.clone(), summary),
                Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
            }
        })
    }
}

async fn apply_codex_patch(
    fs: &FsLocalService,
    session_id: &dsh_util::SessionId,
    patch: &str,
) -> anyhow::Result<String> {
    let lines: Vec<&str> = patch.lines().collect();
    if !lines.first().is_some_and(|l| l.trim() == "*** Begin Patch") {
        anyhow::bail!("apply_patch: missing `*** Begin Patch` header");
    }
    let mut i = 1usize;
    let mut changed = Vec::new();
    while i < lines.len() {
        let line = lines[i].trim_end();
        if line == "*** End Patch" {
            break;
        }
        if let Some(rel) = line.strip_prefix("*** Add File: ") {
            let path = fs.resolve_path(session_id, rel.trim())?;
            fs.check_write(session_id, &path)?;
            i += 1;
            let mut body = String::new();
            while i < lines.len() && !lines[i].starts_with("*** ") {
                if let Some(added) = lines[i].strip_prefix('+') {
                    body.push_str(added);
                    body.push('\n');
                }
                i += 1;
            }
            if let Some(parent) = path.parent() {
                tokio::fs::create_dir_all(parent).await?;
            }
            tokio::fs::write(&path, body.as_bytes()).await?;
            changed.push(format!("A {}", path.display()));
            continue;
        }
        if let Some(rel) = line.strip_prefix("*** Delete File: ") {
            let path = fs.resolve_path(session_id, rel.trim())?;
            fs.check_write(session_id, &path)?;
            tokio::fs::remove_file(&path).await?;
            changed.push(format!("D {}", path.display()));
            i += 1;
            continue;
        }
        if let Some(rel) = line.strip_prefix("*** Update File: ") {
            let path = fs.resolve_path(session_id, rel.trim())?;
            fs.check_write(session_id, &path)?;
            let mut content = tokio::fs::read_to_string(&path).await?;
            i += 1;
            let mut old_block = String::new();
            let mut new_block = String::new();
            let mut flush_hunk = |old_b: &mut String, new_b: &mut String| -> anyhow::Result<()> {
                if !old_b.is_empty() || !new_b.is_empty() {
                    if !content.contains(old_b.as_str()) {
                        anyhow::bail!("apply_patch hunk did not match {}", path.display());
                    }
                    content = content.replacen(old_b.as_str(), new_b.as_str(), 1);
                    old_b.clear();
                    new_b.clear();
                }
                Ok(())
            };
            while i < lines.len() && !lines[i].starts_with("*** ") {
                let l = lines[i];
                if l.starts_with("@@") {
                    flush_hunk(&mut old_block, &mut new_block)?;
                } else if let Some(rest) = l.strip_prefix(' ') {
                    old_block.push_str(rest);
                    old_block.push('\n');
                    new_block.push_str(rest);
                    new_block.push('\n');
                } else if let Some(rest) = l.strip_prefix('-') {
                    old_block.push_str(rest);
                    old_block.push('\n');
                } else if let Some(rest) = l.strip_prefix('+') {
                    new_block.push_str(rest);
                    new_block.push('\n');
                }
                i += 1;
            }
            flush_hunk(&mut old_block, &mut new_block)?;
            tokio::fs::write(&path, content.as_bytes()).await?;
            changed.push(format!("M {}", path.display()));
            continue;
        }
        i += 1;
    }
    Ok(format!("Applied patch:\n{}", changed.join("\n")))
}
