use crate::patch::types::{Patch, PatchHunk, PatchOperation, PatchOperationKind};

pub fn parse_patch(text: &str) -> Result<Patch, String> {
    let lines: Vec<&str> = text.lines().collect();
    if lines.first().map(|line| line.trim()) != Some("*** Begin Patch") {
        return Err("apply_patch: missing `*** Begin Patch` header".to_string());
    }
    let mut operations = Vec::new();
    let mut i = 1usize;
    let mut saw_end = false;
    while i < lines.len() {
        let line = lines[i].trim_end();
        if line == "*** End Patch" {
            saw_end = true;
            if lines[i + 1..].iter().any(|line| !line.trim().is_empty()) {
                return Err("apply_patch: unexpected content after `*** End Patch`".to_string());
            }
            break;
        }
        if let Some(path) = line.strip_prefix("*** Add File: ") {
            let patch_line = i + 1;
            i += 1;
            let mut added_lines = Vec::new();
            while i < lines.len() && !lines[i].starts_with("*** ") {
                let body = lines[i];
                if let Some(added) = body.strip_prefix('+') {
                    added_lines.push(added.to_string());
                } else {
                    return Err(format!(
                        "apply_patch: invalid add-file line {}: expected '+' prefix",
                        i + 1
                    ));
                }
                i += 1;
            }
            operations.push(PatchOperation {
                kind: PatchOperationKind::Add,
                path: path.trim().to_string(),
                destination: None,
                added_lines,
                hunks: Vec::new(),
                patch_line,
            });
            continue;
        }
        if let Some(path) = line.strip_prefix("*** Delete File: ") {
            operations.push(PatchOperation {
                kind: PatchOperationKind::Delete,
                path: path.trim().to_string(),
                destination: None,
                added_lines: Vec::new(),
                hunks: Vec::new(),
                patch_line: i + 1,
            });
            i += 1;
            continue;
        }
        if let Some(path) = line.strip_prefix("*** Update File: ") {
            let patch_line = i + 1;
            i += 1;
            let mut destination = None;
            if i < lines.len()
                && let Some(dest) = lines[i].trim_end().strip_prefix("*** Move to: ")
            {
                destination = Some(dest.trim().to_string());
                i += 1;
            }
            let mut hunks = Vec::new();
            let mut current: Option<PatchHunk> = None;
            while i < lines.len()
                && (!lines[i].starts_with("*** ") || lines[i] == "*** End of File")
            {
                let body = lines[i];
                if body.starts_with("@@") {
                    if let Some(hunk) = current.take() {
                        hunks.push(hunk);
                    }
                    current = Some(PatchHunk {
                        old_lines: Vec::new(),
                        new_lines: Vec::new(),
                        end_of_file: false,
                    });
                } else if body == "*** End of File" {
                    if let Some(hunk) = current.as_mut() {
                        hunk.end_of_file = true;
                    }
                    i += 1;
                    break;
                } else if let Some(hunk) = current.as_mut() {
                    if let Some(rest) = body.strip_prefix(' ') {
                        hunk.old_lines.push(rest.to_string());
                        hunk.new_lines.push(rest.to_string());
                    } else if let Some(rest) = body.strip_prefix('-') {
                        hunk.old_lines.push(rest.to_string());
                    } else if let Some(rest) = body.strip_prefix('+') {
                        hunk.new_lines.push(rest.to_string());
                    } else {
                        return Err(format!(
                            "apply_patch: invalid update-file line {}: expected context, '+', or '-' prefix",
                            i + 1
                        ));
                    }
                } else {
                    return Err(format!(
                        "apply_patch: update-file line {} must start with @@",
                        i + 1
                    ));
                }
                i += 1;
            }
            if let Some(hunk) = current.take() {
                hunks.push(hunk);
            }
            if hunks.is_empty() {
                return Err(format!("apply_patch: update {} has no hunks", path));
            }
            let kind = if destination.is_some() {
                PatchOperationKind::Move
            } else {
                PatchOperationKind::Update
            };
            operations.push(PatchOperation {
                kind,
                path: path.trim().to_string(),
                destination,
                added_lines: Vec::new(),
                hunks,
                patch_line,
            });
            continue;
        }
        return Err(format!(
            "apply_patch: unknown patch directive at line {}: {line}",
            i + 1
        ));
    }
    if !saw_end {
        return Err("apply_patch: missing `*** End Patch` footer".to_string());
    }
    Ok(Patch { operations })
}
