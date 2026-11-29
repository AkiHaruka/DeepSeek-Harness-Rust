//! Anthropic-style `str_replace_editor` tool plugin (`tool-str-replace-editor`)
//! with `view`, `create`, `str_replace`, `insert`, and per-session `undo_edit`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::ToolSchema;
use dsh_system_prompt::{PromptSection, SystemPromptService};
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use dsh_util::SessionId;
use dsh_util::atomic_write::atomic_write_bytes;
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::FsLocalService;
use crate::observation::{FsObservationService, normalize_observation_key};

const DEFAULT_MAX_OUTPUT_CHARS: usize = 32_000;

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StrReplaceEditorConfig {
    #[serde(default = "default_max_output_chars")]
    pub max_output_chars: usize,
}

fn default_max_output_chars() -> usize {
    DEFAULT_MAX_OUTPUT_CHARS
}

impl Default for StrReplaceEditorConfig {
    fn default() -> Self {
        Self {
            max_output_chars: DEFAULT_MAX_OUTPUT_CHARS,
        }
    }
}

type UndoStacks = Mutex<HashMap<(SessionId, PathBuf), Vec<Option<String>>>>;

#[derive(Default)]
struct UndoHistory {
    stacks: UndoStacks,
}

impl UndoHistory {
    fn push(&self, session_id: &SessionId, path: &Path, prev: Option<String>) {
        let key = (session_id.clone(), normalize_observation_key(path));
        self.stacks.lock().entry(key).or_default().push(prev);
    }

    fn pop(&self, session_id: &SessionId, path: &Path) -> Option<Option<String>> {
        let key = (session_id.clone(), normalize_observation_key(path));
        self.stacks.lock().get_mut(&key).and_then(|v| v.pop())
    }
}

pub struct ToolStrReplaceEditorPlugin;

impl Plugin for ToolStrReplaceEditorPlugin {
    fn name(&self) -> &'static str {
        "tool-str-replace-editor"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: StrReplaceEditorConfig = if config.is_null() {
                StrReplaceEditorConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            let tools = ctx
                .get::<ToolsService>()
                .ok_or_else(|| anyhow::anyhow!("tool-str-replace-editor requires tools service"))?;
            let fs = ctx
                .get::<FsLocalService>()
                .ok_or_else(|| anyhow::anyhow!("tool-str-replace-editor requires fs service"))?;
            let undo = Arc::new(UndoHistory::default());
            let d = tools.register(Arc::new(StrReplaceEditorTool {
                ctx: ctx.clone(),
                fs,
                cfg,
                undo,
            }));
            ctx.fiber().add_disposer(d);

            if let Some(sp) = ctx.get::<SystemPromptService>() {
                sp.add_section(
                    ctx,
                    PromptSection {
                        name: "tool-str-replace-editor".into(),
                        order: 24,
                        text: "Use `str_replace_editor` (`view`, `create`, `str_replace`, `insert`, `undo_edit`) for targeted text file viewing and editing."
                            .into(),
                    },
                );
            }
            Ok(())
        })
    }
}

struct StrReplaceEditorTool {
    ctx: Context,
    fs: Arc<FsLocalService>,
    cfg: StrReplaceEditorConfig,
    undo: Arc<UndoHistory>,
}

impl ToolDefinition for StrReplaceEditorTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "str_replace_editor".into(),
            description: "Custom editing tool for viewing, creating, replacing, inserting into, and undoing edits on files."
                .into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "command": {
                        "type": "string",
                        "enum": ["view", "create", "str_replace", "insert", "undo_edit"]
                    },
                    "path": { "type": "string" },
                    "file_text": { "type": "string" },
                    "old_str": { "type": "string" },
                    "new_str": { "type": "string" },
                    "insert_line": { "type": "integer" },
                    "view_range": {
                        "type": "array",
                        "items": { "type": "integer" },
                        "minItems": 2,
                        "maxItems": 2
                    }
                },
                "required": ["command", "path"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(command) = exec.arguments.get("command").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(exec.call_id.clone(), "command is required");
            };
            let Some(raw_path) = exec.arguments.get("path").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(exec.call_id.clone(), "path is required");
            };
            let target = match self.fs.resolve_path(&exec.session_id, raw_path) {
                Ok(p) => p,
                Err(e) => return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
            };
            let obs = self.ctx.get::<FsObservationService>();

            match command {
                "view" => {
                    let meta = match std::fs::metadata(&target) {
                        Ok(m) => m,
                        Err(_) => {
                            if let Some(ref o) = obs {
                                o.record_path(&exec.session_id, &target);
                            }
                            return ToolExecutionResult::err_text(
                                exec.call_id.clone(),
                                format!(
                                    "[FS_NOT_FOUND] The path {raw_path} does not exist. Please provide a valid path."
                                ),
                            );
                        }
                    };
                    if meta.is_dir() {
                        if exec.arguments.get("view_range").is_some() {
                            return ToolExecutionResult::err_text(
                                exec.call_id.clone(),
                                "The `view_range` parameter is not allowed when `path` points to a directory.",
                            );
                        }
                        return match list_directory_2_levels(&target, raw_path, self.cfg.max_output_chars) {
                            Ok(txt) => ToolExecutionResult::ok_text(exec.call_id.clone(), txt),
                            Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
                        };
                    }
                    let content = match std::fs::read_to_string(&target) {
                        Ok(c) => c,
                        Err(e) => {
                            return ToolExecutionResult::err_text(
                                exec.call_id.clone(),
                                format!("Failed to read {raw_path}: {e}"),
                            );
                        }
                    };
                    if let Some(ref o) = obs {
                        o.record_path(&exec.session_id, &target);
                    }
                    let view_range = match exec.arguments.get("view_range") {
                        Some(v) => match serde_json::from_value::<Vec<i64>>(v.clone()) {
                            Ok(r) => Some(r),
                            Err(e) => {
                                return ToolExecutionResult::err_text(
                                    exec.call_id.clone(),
                                    format!("Invalid `view_range`: {e}"),
                                );
                            }
                        },
                        None => None,
                    };
                    match format_file_view(raw_path, &content, self.cfg.max_output_chars, view_range.as_deref()) {
                        Ok(txt) => ToolExecutionResult::ok_text(exec.call_id.clone(), txt),
                        Err(msg) => ToolExecutionResult::err_text(exec.call_id.clone(), msg),
                    }
                }
                "create" => {
                    let Some(file_text) = exec.arguments.get("file_text").and_then(|v| v.as_str()) else {
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            "Parameter `file_text` is required for command: create",
                        );
                    };
                    if let Err(e) = self.fs.check_write(&exec.session_id, &target) {
                        return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string());
                    }
                    if target.exists() {
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            format!(
                                "[FS_ALREADY_EXISTS] File already exists at: {raw_path}. Cannot overwrite files using command `create`."
                            ),
                        );
                    }
                    if let Err(e) = atomic_write_bytes(&target, file_text.as_bytes()) {
                        return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string());
                    }
                    self.undo.push(&exec.session_id, &target, None);
                    if let Some(ref o) = obs {
                        o.record_path(&exec.session_id, &target);
                    }
                    ToolExecutionResult::ok_text(
                        exec.call_id.clone(),
                        format!("New file created successfully at: {raw_path}"),
                    )
                }
                "str_replace" => {
                    let Some(old_str) = exec.arguments.get("old_str").and_then(|v| v.as_str()) else {
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            "Parameter `old_str` is required for command: str_replace",
                        );
                    };
                    if old_str.is_empty() {
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            "Parameter `old_str` is empty for command: str_replace",
                        );
                    }
                    let new_str = match exec.arguments.get("new_str") {
                        Some(Value::Null) => {
                            return ToolExecutionResult::err_text(
                                exec.call_id.clone(),
                                "Parameter `new_str` must be omitted or contain a string for command: str_replace",
                            );
                        }
                        Some(Value::String(s)) => s.as_str(),
                        Some(_) => {
                            return ToolExecutionResult::err_text(
                                exec.call_id.clone(),
                                "Parameter `new_str` must be a string for command: str_replace",
                            );
                        }
                        None => "",
                    };
                    if let Err(e) = self.fs.check_write(&exec.session_id, &target) {
                        return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string());
                    }
                    if let Some(ref o) = obs
                        && let Err(e) = o.verify_for_write(&exec.session_id, &target, true)
                    {
                        return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string());
                    }
                    let before = match std::fs::read_to_string(&target) {
                        Ok(c) => c,
                        Err(e) => {
                            return ToolExecutionResult::err_text(
                                exec.call_id.clone(),
                                format!("[FS_NOT_FOUND] Failed to read {raw_path}: {e}"),
                            );
                        }
                    };
                    let matches: Vec<(usize, &str)> = before.match_indices(old_str).collect();
                    if matches.is_empty() {
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            format!(
                                "[FS_EDIT_NOT_FOUND] No replacement was performed, old_str `{old_str}` did not appear verbatim in {raw_path}."
                            ),
                        );
                    }
                    if matches.len() > 1 {
                        let line_nums: Vec<String> = matches
                            .iter()
                            .map(|(off, _)| {
                                (before[..*off].matches('\n').count() + 1).to_string()
                            })
                            .collect();
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            format!(
                                "[FS_AMBIGUOUS_EDIT] No replacement was performed. Multiple occurrences of old_str `{old_str}` in lines [{}]. Please ensure it is unique",
                                line_nums.join(", ")
                            ),
                        );
                    }
                    let off = matches[0].0;
                    let after = format!(
                        "{}{}{}",
                        &before[..off],
                        new_str,
                        &before[off + old_str.len()..]
                    );
                    if let Err(e) = atomic_write_bytes(&target, after.as_bytes()) {
                        return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string());
                    }
                    self.undo.push(&exec.session_id, &target, Some(before));
                    if let Some(ref o) = obs {
                        o.record_path(&exec.session_id, &target);
                    }
                    ToolExecutionResult::ok_text(
                        exec.call_id.clone(),
                        format!("The file {raw_path} has been edited successfully."),
                    )
                }
                "insert" => {
                    let Some(insert_line) = exec.arguments.get("insert_line").and_then(|v| v.as_i64())
                    else {
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            "Parameter `insert_line` is required for command: insert",
                        );
                    };
                    let Some(new_str) = exec.arguments.get("new_str").and_then(|v| v.as_str()) else {
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            "Parameter `new_str` is required for command: insert",
                        );
                    };
                    if let Err(e) = self.fs.check_write(&exec.session_id, &target) {
                        return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string());
                    }
                    if let Some(ref o) = obs
                        && let Err(e) = o.verify_for_write(&exec.session_id, &target, true)
                    {
                        return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string());
                    }
                    let before = match std::fs::read_to_string(&target) {
                        Ok(c) => c,
                        Err(e) => {
                            return ToolExecutionResult::err_text(
                                exec.call_id.clone(),
                                format!("[FS_NOT_FOUND] Failed to read {raw_path}: {e}"),
                            );
                        }
                    };
                    let lines: Vec<&str> = before.split('\n').collect();
                    if insert_line < 0 || (insert_line as usize) > lines.len() {
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            format!(
                                "Invalid `insert_line` parameter: {insert_line}. It should be within [0, {}]",
                                lines.len()
                            ),
                        );
                    }
                    let idx = insert_line as usize;
                    let mut out = Vec::with_capacity(lines.len() + new_str.split('\n').count());
                    out.extend_from_slice(&lines[..idx]);
                    out.extend(new_str.split('\n'));
                    out.extend_from_slice(&lines[idx..]);
                    let after = out.join("\n");
                    if let Err(e) = atomic_write_bytes(&target, after.as_bytes()) {
                        return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string());
                    }
                    self.undo.push(&exec.session_id, &target, Some(before));
                    if let Some(ref o) = obs {
                        o.record_path(&exec.session_id, &target);
                    }
                    ToolExecutionResult::ok_text(
                        exec.call_id.clone(),
                        format!("The file {raw_path} has been edited successfully."),
                    )
                }
                "undo_edit" => {
                    if let Err(e) = self.fs.check_write(&exec.session_id, &target) {
                        return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string());
                    }
                    let Some(prev) = self.undo.pop(&exec.session_id, &target) else {
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            format!("No edit history found for {raw_path}"),
                        );
                    };
                    match prev {
                        Some(old_content) => {
                            if let Err(e) = atomic_write_bytes(&target, old_content.as_bytes()) {
                                return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string());
                            }
                        }
                        None => {
                            let _ = std::fs::remove_file(&target);
                        }
                    }
                    if let Some(ref o) = obs {
                        o.record_path(&exec.session_id, &target);
                    }
                    ToolExecutionResult::ok_text(
                        exec.call_id.clone(),
                        format!("Last edit to {raw_path} undone successfully."),
                    )
                }
                other => ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    format!("Unknown str_replace_editor command {other:?}"),
                ),
            }
        })
    }
}

fn format_file_view(
    display_path: &str,
    content: &str,
    max_output_chars: usize,
    view_range: Option<&[i64]>,
) -> Result<String, String> {
    let all_lines: Vec<&str> = content.split('\n').collect();
    let total = all_lines.len();
    let mut initial_line = 1usize;
    let mut prompt = format!(
        "Here's the content of {display_path} with line numbers (which has a total of {total} lines)"
    );
    let slice: &[&str] = if let Some(range) = view_range {
        if range.len() != 2 {
            return Err("Invalid `view_range`. It should be a list of two integers.".into());
        }
        let start = range[0];
        let end = range[1];
        if start < 1 || (start as usize) > total {
            return Err(format!(
                "Invalid `view_range`: [{start}, {end}]. First element must be in [1, {total}]"
            ));
        }
        if end > total as i64 || (end != -1 && end < start) {
            return Err(format!(
                "Invalid `view_range`: [{start}, {end}]. Second element out of bounds"
            ));
        }
        initial_line = start as usize;
        prompt.push_str(&format!(" with view_range=[{start}, {end}]"));
        if end == -1 {
            &all_lines[(initial_line - 1)..]
        } else {
            &all_lines[(initial_line - 1)..(end as usize)]
        }
    } else {
        &all_lines
    };

    let numbered: Vec<String> = slice
        .iter()
        .enumerate()
        .map(|(i, line)| format!("{:>6}\t{}", initial_line + i, line))
        .collect();
    let full = format!("{prompt}:\n{}\n", numbered.join("\n"));
    Ok(maybe_truncate(&full, max_output_chars))
}

fn list_directory_2_levels(
    dir: &Path,
    display_path: &str,
    max_output_chars: usize,
) -> std::io::Result<String> {
    fn walk(cur: &Path, disp: &str, depth: usize, rows: &mut Vec<String>) -> std::io::Result<()> {
        for entry in std::fs::read_dir(cur)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with('.') || name == "node_modules" || name == "__pycache__" {
                continue;
            }
            let ft = entry.file_type()?;
            let kind = if ft.is_dir() {
                "d"
            } else if ft.is_file() {
                "f"
            } else {
                "?"
            };
            let child_disp = format!("{}/{}", disp.trim_end_matches(['/', '\\']), name);
            rows.push(format!("{kind}\t{child_disp}"));
            if ft.is_dir() && depth < 2 {
                walk(&entry.path(), &child_disp, depth + 1, rows)?;
            }
        }
        Ok(())
    }
    let mut sub_rows = Vec::new();
    walk(dir, display_path, 1, &mut sub_rows)?;
    sub_rows.sort_by(|a, b| {
        let al = a.split_once('\t').map(|x| x.1).unwrap_or(a);
        let bl = b.split_once('\t').map(|x| x.1).unwrap_or(b);
        al.cmp(bl)
    });
    let mut rows = vec![format!("d\t{display_path}")];
    rows.extend(sub_rows);
    let listing = maybe_truncate(&format!("{}\n", rows.join("\n")), max_output_chars);
    Ok(format!(
        "Here're the files and directories up to 2 levels deep in {display_path}, excluding hidden items, node_modules, and Python cache directories:\n{listing}\n"
    ))
}

fn maybe_truncate(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    let prefix: String = text.chars().take(max_chars).collect();
    format!("{prefix}\n...<response clipped>...")
}
