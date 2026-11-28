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
    pub read_image: bool,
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
            read_image: true,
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

    fn inject(&self) -> &'static [&'static str] {
        &["tools", "fs"]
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
            if cfg.read_image {
                let d = tools.register(Arc::new(ReadImageTool {
                    fs: Arc::clone(&fs),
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
                if cfg.read {
                    sp.add_section(
                        ctx,
                        PromptSection {
                            name: "tool:read".into(),
                            order: dsh_system_prompt::section_orders::TOOL_READ,
                            text: "Use the read tool — not shell commands like cat, sed, head, or tail — to inspect text files. Use offset and limit to read a line range or continue a large file.".into(),
                        },
                    );
                }
                if cfg.write {
                    let write_text = if cfg.edit {
                        "Read an existing file before overwriting it with write and prefer edit for targeted changes."
                    } else {
                        "Read an existing file before overwriting it with write."
                    };
                    sp.add_section(
                        ctx,
                        PromptSection {
                            name: "tool:write".into(),
                            order: dsh_system_prompt::section_orders::TOOL_WRITE,
                            text: write_text.into(),
                        },
                    );
                }
                if cfg.edit {
                    sp.add_section(
                        ctx,
                        PromptSection {
                            name: "tool:edit".into(),
                            order: dsh_system_prompt::section_orders::TOOL_EDIT,
                            text: "Read a file before editing it unless you just created or edited it in this session.".into(),
                        },
                    );
                }
                if cfg.apply_patch {
                    sp.add_section(
                        ctx,
                        PromptSection {
                            name: "tool:apply_patch".into(),
                            order: dsh_system_prompt::section_orders::TOOL_APPLY_PATCH,
                            text: "Prefer apply_patch over separate edit calls for changes across files or separated regions. Give every hunk enough surrounding context lines to match one place in the current file. The whole patch is checked first (syntax, hunk matching, missing files) and a rejected patch changes nothing; once applying starts, operations run in order, stop at the first failure, and are not rolled back, so re-read affected files before retrying when needed.".into(),
                        },
                    );
                }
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
            description: "Read a UTF-8 text file and return line-numbered content.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "file_path": { "type": "string", "description": "Path to read, resolved by the filesystem backend." },
                    "offset": { "type": "number", "description": "1-based first line to return. Defaults to 1." },
                    "limit": { "type": "number", "description": format!("Maximum number of lines to return. Defaults to {}.", self.cfg.read_limit) }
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
            self.fs.observe_path(&exec.session_id, &path);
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
            description: "Create or fully replace a UTF-8 text file.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "file_path": { "type": "string", "description": "Path to write, resolved by the filesystem backend. Provide `file_path` before `content` in the arguments." },
                    "content": { "type": "string", "description": "Full UTF-8 text content to write." }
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
            if let Err(e) = self.fs.check_observed_write(&exec.session_id, &path, false) {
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
            self.fs.observe_path(&exec.session_id, &path);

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
                    "file_path": { "type": "string", "description": "Path to edit, resolved by the filesystem backend. Provide `file_path` before `old_string` and `new_string` in the arguments." },
                    "old_string": { "type": "string", "description": "Literal text to replace." },
                    "new_string": { "type": "string", "description": "Literal replacement text. Use an empty string to delete the match." },
                    "replace_all": { "type": "boolean", "description": "Replace all matches. Defaults to false; when false, old_string must appear exactly once." }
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
            if let Err(e) = self.fs.check_observed_write(&exec.session_id, &path, true) {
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

            self.fs.observe_path(&exec.session_id, &path);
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
            description: "Create, update, delete, or move UTF-8 text files with one patch; prefer it over multiple edit calls when a change spans several files or separated regions.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "input": { "type": "string", "description": "Patch text: start with *** Begin Patch and end with *** End Patch. Use *** Add File: path with + lines; *** Update File: path, optionally followed by *** Move to: path, with @@ or @@ context and space-prefixed context, + added, or - removed lines; *** End of File anchors the last hunk to the file end. Use *** Delete File: path to delete. Paths are relative to the Session working directory." }
                },
                "required": ["input"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(patch_text) = exec
                .arguments
                .get("input")
                .or_else(|| exec.arguments.get("patch"))
                .and_then(|v| v.as_str())
            else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "apply_patch requires string parameter `input`",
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
            fs.check_observed_write(session_id, &path, true)?;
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
            fs.observe_path(session_id, &path);
            changed.push(format!("M {}", path.display()));
            continue;
        }
        i += 1;
    }
    Ok(format!("Applied patch:\n{}", changed.join("\n")))
}

const MAX_IMAGE_BYTES: usize = 10 * 1024 * 1024;

struct ReadImageTool {
    fs: Arc<FsLocalService>,
}

impl ToolDefinition for ReadImageTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            defer_loading: None,
            name: "read_image".into(),
            description: "Read a local image file (PNG, JPEG, GIF, WEBP, BMP) and return it as an image content block.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "file_path": { "type": "string", "description": "Path to the image file" }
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
                    "read_image requires string parameter `file_path`",
                );
            };
            let path = match self.fs.resolve_path(&exec.session_id, file_path) {
                Ok(p) => p,
                Err(e) => return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
            };
            let meta = match tokio::fs::metadata(&path).await {
                Ok(m) => m,
                Err(e) => {
                    return ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        format!("Failed to stat {}: {e}", path.display()),
                    );
                }
            };
            if !meta.is_file() {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    format!("{} is not a regular file", path.display()),
                );
            }
            if meta.len() as usize > MAX_IMAGE_BYTES {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    format!("Image {} exceeds {} byte limit", path.display(), MAX_IMAGE_BYTES),
                );
            }
            let bytes = match tokio::fs::read(&path).await {
                Ok(b) => b,
                Err(e) => {
                    return ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        format!("Failed to read {}: {e}", path.display()),
                    );
                }
            };
            let mime = detect_image_mime(&path, &bytes);
            let Some(mime) = mime else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    format!("Unsupported or unrecognized image format for {}", path.display()),
                );
            };
            self.fs.observe_path(&exec.session_id, &path);

            let attachment = if let Some(store) = self.fs.attachment_store() {
                let file_name = path.file_name().and_then(|n| n.to_str());
                match store.save_image(&bytes, Some(mime), file_name) {
                    Ok(att_ref) => serde_json::to_value(att_ref).unwrap_or_default(),
                    Err(e) => {
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            format!("Failed to persist image attachment: {e}"),
                        );
                    }
                }
            } else {
                json!({
                    "path": path.to_string_lossy(),
                    "mimeType": mime,
                    "byteSize": bytes.len(),
                })
            };

            ToolExecutionResult {
                call_id: exec.call_id.clone(),
                content: vec![dsh_llm::ContentBlock::Image {
                    attachment,
                    offloaded: None,
                }],
                is_error: false,
                meta: None,
            }
        })
    }
}

fn detect_image_mime(path: &std::path::Path, bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        return Some("image/png");
    }
    if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        return Some("image/jpeg");
    }
    if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        return Some("image/gif");
    }
    if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        return Some("image/webp");
    }
    if bytes.starts_with(b"BM") {
        return Some("image/bmp");
    }
    match path
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())
        .as_deref()
    {
        Some("png") => Some("image/png"),
        Some("jpg" | "jpeg") => Some("image/jpeg"),
        Some("gif") => Some("image/gif"),
        Some("webp") => Some("image/webp"),
        Some("bmp") => Some("image/bmp"),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        FsLocalPlugin, FsObservationPolicyPlugin, ToolStrReplaceEditorPlugin,
    };
    use dsh_attachment::AttachmentLocalPlugin;
    use dsh_cordis::Context;
    use dsh_sandbox::{SandboxMode, SandboxPolicyConfig, SandboxPolicyService};
    use dsh_session::{SessionHeaderMeta, SessionStore};
    use dsh_tools::{ToolExecution, ToolsPlugin, ToolsService};
    use dsh_util::{SessionId, ToolCallId};
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn observation_policy_blocks_unread_or_stale_edits_and_str_replace_undo_works() {
        let dir = std::env::temp_dir().join(format!("dsh_fs_phase5_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("note.txt");
        std::fs::write(&file, "alpha\nbeta\ngamma\n").unwrap();

        let ctx = Context::root();
        let store = SessionStore::new(ctx.clone());
        let sid = SessionId::new("s_obs");
        let _sess = store
            .create(
                sid.clone(),
                SessionHeaderMeta {
                    cwd: Some(dir.to_string_lossy().into_owned()),
                    ..Default::default()
                },
            )
            .unwrap();
        let _sp = SandboxPolicyService::new(
            &ctx,
            SandboxPolicyConfig {
                mode: SandboxMode::WorkspaceWrite,
                workspace_root: Some(dir.to_string_lossy().into_owned()),
                additional_writable_roots: None,
            },
        )
        .unwrap();

        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        FsLocalPlugin.apply(&ctx, Value::Null).await.unwrap();
        FsObservationPolicyPlugin.apply(&ctx, Value::Null).await.unwrap();
        AttachmentLocalPlugin
            .apply(&ctx, json!({ "root": dir.join("attachments").to_string_lossy() }))
            .await
            .unwrap();
        ToolFsPlugin.apply(&ctx, Value::Null).await.unwrap();
        ToolStrReplaceEditorPlugin.apply(&ctx, Value::Null).await.unwrap();

        let tools = ctx.get::<ToolsService>().unwrap();
        let exec = |call: &str, name: &str, args: Value| ToolExecution {
            call_id: ToolCallId::new(call),
            name: name.into(),
            raw_arguments: args.to_string(),
            arguments: args,
            session_id: sid.clone(),
            scope: None,
            cancel: CancellationToken::new(),
            model_provider: None,
            model_name: None,
        };

        // 1. Unread existing file edit is rejected with FS_NOT_OBSERVED.
        let r_unobs = tools
            .execute_one(exec(
                "c1",
                "edit",
                json!({ "file_path": "note.txt", "old_string": "beta", "new_string": "BETA" }),
            ))
            .await;
        assert!(r_unobs.is_error);
        assert!(format!("{:?}", r_unobs.content).contains("FS_NOT_OBSERVED"));

        // 2. View with str_replace_editor records observation -> str_replace succeeds -> undo_edit reverts!
        let r_view = tools
            .execute_one(exec(
                "c2",
                "str_replace_editor",
                json!({ "command": "view", "path": "note.txt" }),
            ))
            .await;
        assert!(!r_view.is_error, "{:?}", r_view.content);

        let r_rep = tools
            .execute_one(exec(
                "c3",
                "str_replace_editor",
                json!({
                    "command": "str_replace",
                    "path": "note.txt",
                    "old_str": "beta",
                    "new_str": "BETA"
                }),
            ))
            .await;
        assert!(!r_rep.is_error, "{:?}", r_rep.content);
        assert!(std::fs::read_to_string(&file).unwrap().contains("BETA"));

        let r_undo = tools
            .execute_one(exec(
                "c4",
                "str_replace_editor",
                json!({ "command": "undo_edit", "path": "note.txt" }),
            ))
            .await;
        assert!(!r_undo.is_error, "{:?}", r_undo.content);
        assert!(std::fs::read_to_string(&file).unwrap().contains("beta"));

        // 3. External disk write triggers FS_CONFLICT until re-read.
        std::fs::write(&file, "external change\n").unwrap();
        let r_conflict = tools
            .execute_one(exec(
                "c5",
                "str_replace_editor",
                json!({
                    "command": "insert",
                    "path": "note.txt",
                    "insert_line": 0,
                    "new_str": "top"
                }),
            ))
            .await;
        assert!(r_conflict.is_error);
        assert!(format!("{:?}", r_conflict.content).contains("FS_CONFLICT"));

        // 4. read_image returns an Image block persisted via AttachmentStore.
        let img = dir.join("pixel.png");
        std::fs::write(&img, b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR").unwrap();
        let r_img = tools
            .execute_one(exec("c6", "read_image", json!({ "file_path": "pixel.png" })))
            .await;
        assert!(!r_img.is_error, "{:?}", r_img.content);
        assert!(matches!(
            r_img.content.first(),
            Some(dsh_llm::ContentBlock::Image { offloaded: None, .. })
        ));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
