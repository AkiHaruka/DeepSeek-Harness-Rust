use crate::FsLocalService;
use crate::patch::parse::parse_patch;
use crate::patch::plan::{Refusal, ensure_parent, preflight};
use crate::patch::types::{
    OperationOutcome, OperationStatus, PatchOperationKind, PlannedOperation,
};
use dsh_util::SessionId;

pub async fn execute_patch(
    fs: &FsLocalService,
    session_id: &SessionId,
    text: &str,
) -> Result<String, String> {
    let patch = parse_patch(text)?;
    let planned = match preflight(fs, session_id, patch.operations) {
        Ok(planned) => planned,
        Err(refusals) => return Err(render_refusals(&refusals)),
    };
    let mut outcomes = Vec::new();
    let mut stopped = false;
    for operation in planned {
        if stopped {
            outcomes.push(OperationOutcome {
                operation: operation.operation,
                status: OperationStatus::Skipped,
                message: None,
            });
            continue;
        }
        let outcome = commit_operation(fs, session_id, operation).await;
        stopped = outcome.status != OperationStatus::Completed;
        outcomes.push(outcome);
    }
    Ok(render_outcomes(&outcomes))
}

fn render_refusals(refusals: &[Refusal]) -> String {
    let lines = refusals
        .iter()
        .enumerate()
        .map(|(index, refusal)| {
            let operation = &refusal.operation;
            format!(
                "- operation {} ({} {}, patch line {}): {}",
                index + 1,
                operation.kind.as_str(),
                operation.path,
                operation.patch_line,
                refusal.message
            )
        })
        .collect::<Vec<_>>();
    format!(
        "Patch rejected before any change ({} problems):\n{}",
        refusals.len(),
        lines.join("\n")
    )
}

async fn commit_operation(
    fs: &FsLocalService,
    session_id: &SessionId,
    planned: PlannedOperation,
) -> OperationOutcome {
    let operation = planned.operation;
    let result = match operation.kind {
        PatchOperationKind::Add | PatchOperationKind::Update | PatchOperationKind::Move => {
            let path = planned.destination.as_ref().unwrap_or(&planned.source);
            let write = async {
                ensure_parent(path)?;
                dsh_util::atomic_write::atomic_write_bytes(
                    path,
                    planned.after.as_deref().unwrap_or("").as_bytes(),
                )
            }
            .await;
            match write {
                Ok(()) => {
                    fs.observe_path(session_id, path);
                    if operation.kind == PatchOperationKind::Move {
                        if let Err(error) = std::fs::remove_file(&planned.source) {
                            Err(format!(
                                "destination {} was written; source {} remains: {error}",
                                path.display(),
                                planned.source.display()
                            ))
                        } else {
                            Ok(())
                        }
                    } else {
                        Ok(())
                    }
                }
                Err(error) => Err(error.to_string()),
            }
        }
        PatchOperationKind::Delete => match std::fs::remove_file(&planned.source) {
            Ok(()) => Ok(()),
            Err(error) => Err(error.to_string()),
        },
    };
    match result {
        Ok(()) => OperationOutcome {
            operation,
            status: OperationStatus::Completed,
            message: None,
        },
        Err(message) => OperationOutcome {
            operation,
            status: OperationStatus::Failed,
            message: Some(message),
        },
    }
}

fn render_outcomes(outcomes: &[OperationOutcome]) -> String {
    let stopped = outcomes
        .iter()
        .any(|outcome| outcome.status != OperationStatus::Completed);
    if !stopped {
        return if outcomes.is_empty() {
            "Success. No operations in patch.".to_string()
        } else {
            let mut lines = vec!["Success. Updated the following files:".to_string()];
            lines.extend(completed_lines(outcomes));
            lines.join("\n")
        };
    }
    let completed = outcomes
        .iter()
        .filter(|outcome| outcome.status == OperationStatus::Completed)
        .count();
    let mut lines = vec![format!(
        "Patch stopped after {completed} of {} operations.",
        outcomes.len()
    )];
    if completed > 0 {
        lines.push("Completed:".to_string());
        lines.extend(completed_lines(outcomes));
    }
    for (status, title) in [
        (OperationStatus::Failed, "Failed:"),
        (OperationStatus::Unknown, "Outcome unknown:"),
        (OperationStatus::Skipped, "Not executed:"),
    ] {
        if !outcomes.iter().any(|outcome| outcome.status == status) {
            continue;
        }
        lines.push(title.to_string());
        for (index, outcome) in outcomes.iter().enumerate() {
            if outcome.status != status {
                continue;
            }
            let operation = &outcome.operation;
            if status == OperationStatus::Skipped {
                lines.push(format!(
                    "- operation {} ({} {})",
                    index + 1,
                    operation.kind.as_str(),
                    operation.path
                ));
            } else {
                lines.push(format!(
                    "- operation {} ({} {}, patch line {}): {}",
                    index + 1,
                    operation.kind.as_str(),
                    operation.path,
                    operation.patch_line,
                    outcome.message.as_deref().unwrap_or("unknown")
                ));
            }
        }
    }
    lines.join("\n")
}

fn completed_lines(outcomes: &[OperationOutcome]) -> Vec<String> {
    let mut lines = Vec::new();
    for (kind, prefix) in [
        (PatchOperationKind::Add, "A"),
        (PatchOperationKind::Update, "M"),
        (PatchOperationKind::Delete, "D"),
    ] {
        for outcome in outcomes {
            if outcome.status != OperationStatus::Completed {
                continue;
            }
            let matches = match kind {
                PatchOperationKind::Add => outcome.operation.kind == PatchOperationKind::Add,
                PatchOperationKind::Update => matches!(
                    outcome.operation.kind,
                    PatchOperationKind::Update | PatchOperationKind::Move
                ),
                PatchOperationKind::Delete => outcome.operation.kind == PatchOperationKind::Delete,
                PatchOperationKind::Move => false,
            };
            if matches {
                lines.push(format!(
                    "{prefix} {}",
                    outcome
                        .operation
                        .destination
                        .as_deref()
                        .unwrap_or(&outcome.operation.path)
                ));
            }
        }
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_cordis::{Context, Plugin};
    use dsh_session::{SessionHeaderMeta, SessionStore};
    use serde_json::Value;

    async fn fixture() -> (Context, SessionId, std::path::PathBuf) {
        let ctx = Context::root();
        let dir = std::env::temp_dir().join(format!("dsh-patch-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let store = SessionStore::new(ctx.clone());
        let sid = SessionId::new("s_patch");
        store
            .create(
                sid.clone(),
                SessionHeaderMeta {
                    cwd: Some(dir.to_string_lossy().into_owned()),
                    ..Default::default()
                },
            )
            .unwrap();
        crate::FsLocalPlugin.apply(&ctx, Value::Null).await.unwrap();
        (ctx, sid, dir)
    }

    #[tokio::test]
    async fn preflight_failure_changes_nothing() {
        let (ctx, sid, dir) = fixture().await;
        std::fs::write(dir.join("a.txt"), "one\ntwo\n").unwrap();
        let patch = "*** Begin Patch\n*** Update File: a.txt\n@@\n-one\n+ONE\n@@\n-missing\n+THREE\n*** End Patch";
        let error = execute_patch(&ctx.get::<FsLocalService>().unwrap(), &sid, patch)
            .await
            .unwrap_err();
        assert!(error.starts_with("Patch rejected before any change (1 problems):"));
        assert_eq!(
            std::fs::read_to_string(dir.join("a.txt")).unwrap(),
            "one\ntwo\n"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn successful_patch_uses_canonical_summary() {
        let (ctx, sid, dir) = fixture().await;
        std::fs::write(dir.join("b.txt"), "two\n").unwrap();
        let patch = "*** Begin Patch\n*** Add File: a.txt\n+one\n*** Update File: b.txt\n@@\n-two\n+TWO\n*** End Patch";
        let output = execute_patch(&ctx.get::<FsLocalService>().unwrap(), &sid, patch)
            .await
            .unwrap();
        assert_eq!(
            output,
            "Success. Updated the following files:\nA a.txt\nM b.txt"
        );
        assert_eq!(std::fs::read_to_string(dir.join("a.txt")).unwrap(), "one\n");
        assert_eq!(std::fs::read_to_string(dir.join("b.txt")).unwrap(), "TWO\n");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn commit_failure_reports_partial_progress() {
        let (ctx, sid, dir) = fixture().await;
        std::fs::write(dir.join("blocker"), "x").unwrap();
        let patch = "*** Begin Patch\n*** Add File: first.txt\n+one\n*** Add File: blocker/second.txt\n+two\n*** End Patch";
        let output = execute_patch(&ctx.get::<FsLocalService>().unwrap(), &sid, patch)
            .await
            .unwrap();
        assert!(output.starts_with("Patch stopped after 1 of 2 operations."));
        assert!(output.contains("Completed:\nA first.txt"));
        assert!(output.contains("Failed:"));
        assert_eq!(
            std::fs::read_to_string(dir.join("first.txt")).unwrap(),
            "one\n"
        );
        let _ = std::fs::remove_dir_all(dir);
    }
}
