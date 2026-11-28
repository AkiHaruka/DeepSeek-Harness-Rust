//! Workspace root containment and anti-symlink/UNC/device path checks
//! adapted from `opencode-rune/crates/browser-policy/src/workspace_root.rs`.

use std::path::{Component, Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyError {
    pub code: &'static str,
    pub message: String,
}

impl PolicyError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

impl std::fmt::Display for PolicyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for PolicyError {}

/// Rejects filesystem root, OS system directories, and raw user home directories as workspace roots.
pub fn validate_workspace_root(root: &Path) -> Result<PathBuf, PolicyError> {
    let raw = root.to_string_lossy();
    if raw.contains('\0') {
        return Err(PolicyError::new("invalid-root", "workspace root contains NUL"));
    }
    if raw.starts_with(r"\\?\") || raw.starts_with(r"\\.\") || raw.starts_with(r"\\") {
        return Err(PolicyError::new(
            "unsafe-root",
            "UNC and Windows device paths are forbidden as workspace roots",
        ));
    }
    let canon = std::fs::canonicalize(root).map_err(|e| {
        PolicyError::new(
            "invalid-root",
            format!("cannot resolve workspace root {}: {e}", root.display()),
        )
    })?;
    if !canon.is_dir() {
        return Err(PolicyError::new(
            "invalid-root",
            "workspace root must be an existing directory",
        ));
    }
    if canon.parent().is_none() {
        return Err(PolicyError::new(
            "unsafe-root",
            "filesystem root cannot serve as a browser workspace root",
        ));
    }
    if let Some(home) = dirs::home_dir()
        && let Ok(canon_home) = std::fs::canonicalize(&home)
        && canon == canon_home
    {
        return Err(PolicyError::new(
            "unsafe-root",
            "home directory cannot be exposed directly as a workspace root",
        ));
    }
    Ok(canon)
}

/// Confines a candidate path inside `workspace_root`, rejecting UNC/device prefixes,
/// encoded separators (`%2f`/`%5c`/`%00`), `..` escapes, and symlinks pointing outside root.
pub fn resolve_under_workspace_root(
    workspace_root: &Path,
    candidate: &str,
) -> Result<PathBuf, PolicyError> {
    if candidate.is_empty() {
        return Err(PolicyError::new("empty-path", "path cannot be empty"));
    }
    if candidate.contains('\0') || contains_escaped_sep_or_nul(candidate) {
        return Err(PolicyError::new(
            "unsafe-path",
            "path contains NUL or escaped path separator",
        ));
    }
    if candidate.starts_with(r"\\") || candidate.starts_with("//") {
        return Err(PolicyError::new(
            "unsafe-path",
            "UNC or Windows device paths are forbidden",
        ));
    }

    let canon_root = validate_workspace_root(workspace_root)?;
    let cand_path = Path::new(candidate);
    let mut joined = if cand_path.is_absolute() {
        PathBuf::new()
    } else {
        canon_root.clone()
    };

    for comp in cand_path.components() {
        match comp {
            Component::Prefix(p) => joined.push(p.as_os_str()),
            Component::RootDir => joined.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::Normal(seg) => joined.push(seg),
            Component::ParentDir => {
                if !joined.pop() {
                    return Err(PolicyError::new(
                        "path-escape",
                        "relative traversal escapes workspace root",
                    ));
                }
            }
        }
    }

    if !joined.starts_with(&canon_root) && !cand_path.is_absolute() {
        return Err(PolicyError::new(
            "path-escape",
            "path escapes workspace root",
        ));
    }

    // Check canonicalized target (or deepest existing ancestor) to block symlink/reparse escapes.
    let target = if cand_path.is_absolute() {
        cand_path.to_path_buf()
    } else {
        joined
    };

    let mut probe = target.as_path();
    while !probe.exists() && std::fs::symlink_metadata(probe).is_err() {
        let Some(parent) = probe.parent() else {
            break;
        };
        probe = parent;
    }

    if probe.exists() || std::fs::symlink_metadata(probe).is_ok() {
        let canon_probe = std::fs::canonicalize(probe).map_err(|e| {
            PolicyError::new("symlink-escape", format!("cannot resolve path {probe:?}: {e}"))
        })?;
        if !canon_probe.starts_with(&canon_root) {
            return Err(PolicyError::new(
                "symlink-escape",
                format!(
                    "resolved target {} escapes workspace root {}",
                    canon_probe.display(),
                    canon_root.display()
                ),
            ));
        }
        if probe == target {
            return Ok(canon_probe);
        }
        let remainder = target.strip_prefix(probe).map_err(|_| {
            PolicyError::new("path-escape", "path remainder normalization failure")
        })?;
        return Ok(canon_probe.join(remainder));
    }

    Err(PolicyError::new(
        "path-escape",
        "path could not be anchored within workspace root",
    ))
}

fn contains_escaped_sep_or_nul(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    let mut i = 0;
    while i + 2 < bytes.len() {
        if bytes[i] == b'%' {
            let pair = [
                bytes[i + 1].to_ascii_lowercase(),
                bytes[i + 2].to_ascii_lowercase(),
            ];
            if matches!(&pair, b"2f" | b"5c" | b"00") {
                return true;
            }
            i += 3;
        } else {
            i += 1;
        }
    }
    false
}
