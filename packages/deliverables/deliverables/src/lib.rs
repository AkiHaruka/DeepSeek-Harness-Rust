//! Deliverables publishing (`tool-present`), file-reference guidance
//! (`deliverable-file-references`), and workspace diff capture (`workspace-changes`).

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_fs::FsLocalService;
use dsh_llm::ToolSchema;
use dsh_sandbox::WorkingDirectoryService;
use dsh_session::{PresentedFileRecord, Session, SessionEventData, SessionStore};
use dsh_system_prompt::{PromptSection, SystemPromptService};
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use dsh_util::SessionId;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const FILE_REFERENCE_PROMPT: &str = "Prefer showing the primary results within your final response alongside a brief explanation. Use ![Description](</absolute/path/to/image.png>) when an image supports an explanation or comparison. Use [Description](</absolute/path/to/image.png>) when referring to an image or listing files. Enclose Markdown file destinations in angle brackets, especially paths containing spaces. Do not call present just to list edited source files, or run commands to check whether a diff view will appear. Use present to publish complete deliverables, including images, Office documents, spreadsheets, and slide decks, when separate access helps the user. Hosts that support file cards can show the presented file with preview and open actions. Avoid repeating results already shown inline unless the separate card adds useful access. Outside commands, configuration expressions, and code blocks, link every mention of an existing file, including repeats and tables, to its absolute path; append #L24 or #L24-L30 to the target for known lines. Use the filename or a clear alias as the label, adding only enough parent directories to distinguish files; keep full paths out of labels. Default to the name alone; when precise locations matter, append :24 or :24–30, with no # or L in the line suffix.";

// ── 1. DeliverableFileReferencesPlugin ──────────────────────────────────────

pub struct DeliverableFileReferencesPlugin;

impl Plugin for DeliverableFileReferencesPlugin {
    fn name(&self) -> &'static str {
        "deliverable-file-references"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let Some(sp) = ctx.get::<SystemPromptService>() else {
                anyhow::bail!("deliverable-file-references requires systemPrompt service");
            };
            let d = sp.add_section(
                ctx,
                PromptSection {
                    name: "ui:deliverable-file-references".into(),
                    order: dsh_system_prompt::section_orders::DELIVERABLE_FILE_REFERENCES,
                    text: FILE_REFERENCE_PROMPT.into(),
                },
            );
            ctx.fiber().add_disposer(d);
            Ok(())
        })
    }
}

// ── 2. ToolPresentPlugin ────────────────────────────────────────────────────

pub struct ToolPresentPlugin;

impl Plugin for ToolPresentPlugin {
    fn name(&self) -> &'static str {
        "tool-present"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let tools = ctx
                .get::<ToolsService>()
                .ok_or_else(|| anyhow::anyhow!("tool-present requires tools service"))?;
            let d = tools.register(Arc::new(PresentTool { ctx: ctx.clone() }));
            ctx.fiber().add_disposer(d);
            Ok(())
        })
    }
}

struct PresentTool {
    ctx: Context,
}

impl ToolDefinition for PresentTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "present".into(),
            description: "Declare existing files as final deliverables for the user. Hosts may show presented files only after your turn ends, so call it once the files are final. If the user needs to review files earlier, such as before a tool call that waits for their answer, link them in your message instead. Use it when the user needs a separate file, especially Office documents, spreadsheets, and slide decks; prefer your final response when that suffices. The user opens the current files; their contents are not copied.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "files": {
                        "type": "array",
                        "description": "Usually the 1-2 most important deliverables; at most 4 per call.",
                        "items": {
                            "type": "object",
                            "additionalProperties": false,
                            "properties": {
                                "path": { "type": "string", "description": "Path of an existing regular file. Relative paths use the Session working directory." },
                                "description": { "type": "string", "description": "Brief description for the user." }
                            },
                            "required": ["path"]
                        }
                    }
                },
                "required": ["files"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(arr) = exec.arguments.get("files").and_then(|v| v.as_array()) else {
                return ToolExecutionResult::err_text(exec.call_id.clone(), "files array is required");
            };
            if arr.is_empty() {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    "present requires at least one file",
                );
            }
            let session = self
                .ctx
                .get::<SessionStore>()
                .and_then(|s| s.get(&exec.session_id));

            let mut resolved_records = Vec::with_capacity(arr.len());
            for item in arr {
                let Some(raw_path) = item.get("path").and_then(|v| v.as_str()) else {
                    return ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        "each present entry requires string `path`",
                    );
                };
                let abs = if let Some(fs) = self.ctx.get::<FsLocalService>() {
                    match fs.resolve_path(&exec.session_id, raw_path) {
                        Ok(p) => p,
                        Err(e) => return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
                    }
                } else if let Some(wd) = self.ctx.get::<WorkingDirectoryService>() {
                    let base = wd.resolve_for_session(session.as_deref());
                    match wd.resolve_path(&base, raw_path) {
                        Ok(p) => p,
                        Err(e) => return ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
                    }
                } else {
                    Path::new(raw_path).to_path_buf()
                };

                let meta = match tokio::fs::metadata(&abs).await {
                    Ok(m) => m,
                    Err(e) => {
                        return ToolExecutionResult::err_text(
                            exec.call_id.clone(),
                            format!("Deliverable {} not accessible: {e}", abs.display()),
                        );
                    }
                };
                if !meta.is_file() {
                    return ToolExecutionResult::err_text(
                        exec.call_id.clone(),
                        format!("Deliverable {} must be a regular file", abs.display()),
                    );
                }
                let description = item
                    .get("description")
                    .and_then(|v| v.as_str())
                    .map(str::to_string);
                resolved_records.push(PresentedFileRecord {
                    path: abs.to_string_lossy().into_owned(),
                    description,
                });
            }

            if let Some(ref sess) = session {
                let turn = sess.last_turn_number();
                let _ = sess.append(
                    SessionEventData::DeliverablesPresented {
                        turn,
                        call_id: exec.call_id.clone(),
                        files: resolved_records.clone(),
                    },
                    None,
                    None,
                );
            }

            ToolExecutionResult::ok_text(
                exec.call_id.clone(),
                serde_json::to_string_pretty(&json!({
                    "presented": resolved_records
                }))
                .unwrap_or_default(),
            )
        })
    }
}

// ── 3. WorkspaceChangesPlugin ───────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceFileChange {
    pub path: String,
    pub status: String,
    pub diff: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceChangesSnapshot {
    pub workspace_root: String,
    pub is_git_repo: bool,
    pub files: Vec<WorkspaceFileChange>,
}

pub struct WorkspaceChangesService {
    ctx: Context,
}

impl WorkspaceChangesService {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let svc = Arc::new(Self { ctx: ctx.clone() });
        ctx.provide_named("workspaceChanges", Arc::clone(&svc));
        svc
    }

    pub fn capture_and_record(&self, session_id: &SessionId) -> anyhow::Result<WorkspaceChangesSnapshot> {
        let session = self
            .ctx
            .get::<SessionStore>()
            .and_then(|s| s.get(session_id));
        let root = self
            .ctx
            .get::<WorkingDirectoryService>()
            .map(|wd| wd.resolve_for_session(session.as_deref()))
            .or_else(|| {
                session
                    .as_deref()
                    .and_then(|s| s.header().cwd.as_deref().map(PathBuf::from))
            })
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_default());

        let snap = capture_git_workspace_changes(&root)?;
        if let Some(ref sess) = session {
            let turn = sess.last_turn_number();
            let _ = sess.append(
                SessionEventData::WorkspaceChanges(json!({
                    "version": 1,
                    "turn": turn,
                    "workspaceRoot": snap.workspace_root,
                    "isGitRepo": snap.is_git_repo,
                    "files": snap.files,
                })),
                None,
                None,
            );
        }
        Ok(snap)
    }

    pub fn latest_for_session(&self, session: &Session) -> Option<WorkspaceChangesSnapshot> {
        for ev in session.snapshot_events().into_iter().rev() {
            if let SessionEventData::WorkspaceChanges(val) = &ev.payload
                && let Ok(snap) = serde_json::from_value::<WorkspaceChangesSnapshot>(val.clone())
            {
                return Some(snap);
            }
        }
        None
    }
}

pub fn capture_git_workspace_changes(root: &Path) -> anyhow::Result<WorkspaceChangesSnapshot> {
    let status_out = Command::new("git")
        .args(["status", "--porcelain"])
        .current_dir(root)
        .output();
    let Ok(out) = status_out else {
        return Ok(WorkspaceChangesSnapshot {
            workspace_root: root.to_string_lossy().into_owned(),
            is_git_repo: false,
            files: Vec::new(),
        });
    };
    if !out.status.success() {
        return Ok(WorkspaceChangesSnapshot {
            workspace_root: root.to_string_lossy().into_owned(),
            is_git_repo: false,
            files: Vec::new(),
        });
    }
    let status_text = String::from_utf8_lossy(&out.stdout);
    let mut files = Vec::new();
    for line in status_text.lines() {
        if line.len() < 4 {
            continue;
        }
        let code = line[..2].trim().to_string();
        let rel = line[3..].trim().trim_matches('"').to_string();
        let diff_out = Command::new("git")
            .args(["diff", "HEAD", "--", &rel])
            .current_dir(root)
            .output();
        let mut diff = diff_out
            .ok()
            .filter(|d| d.status.success())
            .map(|d| String::from_utf8_lossy(&d.stdout).into_owned())
            .unwrap_or_default();
        if diff.is_empty()
            && code == "??"
            && let Ok(raw) = std::fs::read_to_string(root.join(&rel))
        {
            diff = similar::TextDiff::from_lines("", &raw)
                .unified_diff()
                .header("/dev/null", &format!("b/{rel}"))
                .to_string();
        }
        files.push(WorkspaceFileChange {
            path: rel,
            status: code,
            diff,
        });
    }
    Ok(WorkspaceChangesSnapshot {
        workspace_root: root.to_string_lossy().into_owned(),
        is_git_repo: true,
        files,
    })
}

pub struct WorkspaceChangesPlugin;

impl Plugin for WorkspaceChangesPlugin {
    fn name(&self) -> &'static str {
        "workspace-changes"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            WorkspaceChangesService::new(ctx);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_session::SessionHeaderMeta;
    use dsh_tools::ToolsPlugin;
    use dsh_util::ToolCallId;
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn present_and_workspace_changes_capture_deliverables() {
        let dir = std::env::temp_dir().join(format!("dsh_deliv_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let report = dir.join("report.md");
        std::fs::write(&report, "# Summary\nAll good.\n").unwrap();

        let _ = Command::new("git").args(["init"]).current_dir(&dir).output();

        let ctx = Context::root();
        let store = SessionStore::new(ctx.clone());
        let sid = SessionId::new("d1");
        let sess = store
            .create(
                sid.clone(),
                SessionHeaderMeta {
                    cwd: Some(dir.to_string_lossy().into_owned()),
                    ..Default::default()
                },
            )
            .unwrap();

        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        ToolPresentPlugin.apply(&ctx, Value::Null).await.unwrap();
        WorkspaceChangesPlugin.apply(&ctx, Value::Null).await.unwrap();

        let tools = ctx.get::<ToolsService>().unwrap();
        let res = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("p1"),
                name: "present".into(),
                raw_arguments: "{}".into(),
                arguments: json!({
                    "files": [{ "path": report.to_string_lossy(), "description": "Final report" }]
                }),
                session_id: sid.clone(),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(!res.is_error, "{:?}", res.content);
        assert!(sess
            .snapshot_events()
            .iter()
            .any(|e| matches!(&e.payload, SessionEventData::DeliverablesPresented { .. })));

        let wc = ctx.get::<WorkspaceChangesService>().unwrap();
        let snap = wc.capture_and_record(&sid).unwrap();
        if snap.is_git_repo {
            assert!(snap.files.iter().any(|f| f.path.ends_with("report.md")));
        }

        let _ = std::fs::remove_dir_all(&dir);
    }
}
