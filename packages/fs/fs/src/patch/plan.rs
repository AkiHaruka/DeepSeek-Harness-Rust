use std::path::Path;

use crate::FsLocalService;
use crate::patch::types::{PatchOperation, PatchOperationKind, PlannedOperation};
use dsh_util::SessionId;

pub struct Refusal {
    pub operation: PatchOperation,
    pub message: String,
}

pub fn preflight(
    fs: &FsLocalService,
    session_id: &SessionId,
    operations: Vec<PatchOperation>,
) -> Result<Vec<PlannedOperation>, Vec<Refusal>> {
    let mut refusals = Vec::new();
    let mut planned = Vec::new();
    for operation in operations {
        let source = match fs.resolve_path(session_id, &operation.path) {
            Ok(path) => path,
            Err(error) => {
                refusals.push(Refusal {
                    operation,
                    message: error.to_string(),
                });
                continue;
            }
        };
        let destination = match &operation.destination {
            Some(raw) => match fs.resolve_path(session_id, raw) {
                Ok(path) => Some(path),
                Err(error) => {
                    refusals.push(Refusal {
                        operation,
                        message: error.to_string(),
                    });
                    continue;
                }
            },
            None => None,
        };
        if let Err(error) = fs.check_write(session_id, &source) {
            refusals.push(Refusal {
                operation,
                message: error.to_string(),
            });
            continue;
        }
        if let Some(destination) = &destination
            && let Err(error) = fs.check_write(session_id, destination)
        {
            refusals.push(Refusal {
                operation,
                message: error.to_string(),
            });
            continue;
        }
        let metadata = match std::fs::symlink_metadata(&source) {
            Ok(metadata) => Some(metadata),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => {
                refusals.push(Refusal {
                    operation,
                    message: error.to_string(),
                });
                continue;
            }
        };
        if metadata
            .as_ref()
            .is_some_and(|metadata| metadata.file_type().is_symlink())
        {
            refusals.push(Refusal {
                operation,
                message: format!(
                    "PATCH_SYMLINK_SOURCE: {} is a symbolic link",
                    source.display()
                ),
            });
            continue;
        }
        match operation.kind {
            PatchOperationKind::Add => {
                if metadata.is_some() {
                    refusals.push(Refusal {
                        operation,
                        message: format!("add target already exists: {}", source.display()),
                    });
                    continue;
                }
                let after = operation
                    .added_lines
                    .iter()
                    .map(|line| format!("{line}\n"))
                    .collect::<String>();
                planned.push(PlannedOperation {
                    operation,
                    source,
                    destination,
                    before: None,
                    after: Some(after),
                });
            }
            PatchOperationKind::Delete => {
                let Some(metadata) = metadata else {
                    refusals.push(Refusal {
                        operation,
                        message: format!("delete source does not exist: {}", source.display()),
                    });
                    continue;
                };
                if !metadata.is_file() {
                    refusals.push(Refusal {
                        operation,
                        message: format!(
                            "delete source is not a regular file: {}",
                            source.display()
                        ),
                    });
                    continue;
                }
                if let Err(error) = fs.check_observed_write(session_id, &source, true) {
                    refusals.push(Refusal {
                        operation,
                        message: error.to_string(),
                    });
                    continue;
                }
                let before = match std::fs::read_to_string(&source) {
                    Ok(text) => text,
                    Err(error) => {
                        refusals.push(Refusal {
                            operation,
                            message: error.to_string(),
                        });
                        continue;
                    }
                };
                planned.push(PlannedOperation {
                    operation,
                    source,
                    destination,
                    before: Some(before),
                    after: None,
                });
            }
            PatchOperationKind::Update | PatchOperationKind::Move => {
                let Some(metadata) = metadata else {
                    refusals.push(Refusal {
                        operation,
                        message: format!("update source does not exist: {}", source.display()),
                    });
                    continue;
                };
                if !metadata.is_file() {
                    refusals.push(Refusal {
                        operation,
                        message: format!(
                            "update source is not a regular file: {}",
                            source.display()
                        ),
                    });
                    continue;
                }
                if let Err(error) = fs.check_observed_write(session_id, &source, true) {
                    refusals.push(Refusal {
                        operation,
                        message: error.to_string(),
                    });
                    continue;
                }
                let before = match std::fs::read_to_string(&source) {
                    Ok(text) => text,
                    Err(error) => {
                        refusals.push(Refusal {
                            operation,
                            message: error.to_string(),
                        });
                        continue;
                    }
                };
                let mut after = before.clone();
                let mut failed = false;
                for hunk in &operation.hunks {
                    let old = hunk
                        .old_lines
                        .iter()
                        .map(|line| format!("{line}\n"))
                        .collect::<String>();
                    let new = hunk
                        .new_lines
                        .iter()
                        .map(|line| format!("{line}\n"))
                        .collect::<String>();
                    let matches = if hunk.end_of_file {
                        after.ends_with(&old)
                    } else {
                        after.contains(&old)
                    };
                    if !matches || (hunk.end_of_file && after.is_empty()) {
                        refusals.push(Refusal {
                            operation: operation.clone(),
                            message: format!("apply_patch hunk did not match {}", source.display()),
                        });
                        failed = true;
                        break;
                    }
                    if hunk.end_of_file {
                        let start = after.len() - old.len();
                        after.replace_range(start.., &new);
                    } else {
                        let count = after.match_indices(&old).count();
                        if count != 1 {
                            refusals.push(Refusal {
                                operation: operation.clone(),
                                message: format!(
                                    "apply_patch hunk is ambiguous in {}",
                                    source.display()
                                ),
                            });
                            failed = true;
                            break;
                        }
                        after = after.replacen(&old, &new, 1);
                    }
                }
                if !failed {
                    planned.push(PlannedOperation {
                        operation,
                        source,
                        destination,
                        before: Some(before),
                        after: Some(after),
                    });
                }
            }
        }
    }
    if refusals.is_empty() {
        Ok(planned)
    } else {
        Err(refusals)
    }
}

pub fn ensure_parent(path: &Path) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    Ok(())
}
