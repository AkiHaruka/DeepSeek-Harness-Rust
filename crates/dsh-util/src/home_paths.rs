//! Harness home path resolution (`$DSH_HOME` / `~/.dsh`), aligned with `@deepseek-ai/dsh-home-paths`.

use std::path::{Path, PathBuf};

pub const DSH_HOME_DIR_NAME: &str = ".dsh";
pub const DSH_HOME_ENV: &str = "DSH_HOME";

pub fn default_dsh_home() -> PathBuf {
    dirs::home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join(DSH_HOME_DIR_NAME)
}

/// Precedence: explicit configured path -> `$DSH_HOME` (non-whitespace) -> `~/.dsh`.
pub fn resolve_dsh_home(configured: Option<&Path>) -> PathBuf {
    if let Some(p) = configured {
        return expand_tilde(p);
    }
    if let Ok(env_val) = std::env::var(DSH_HOME_ENV) {
        let trimmed = env_val.trim();
        if !trimmed.is_empty() {
            return expand_tilde(Path::new(trimmed));
        }
    }
    default_dsh_home()
}

pub fn dsh_home_path(segments: &[&str]) -> PathBuf {
    let mut path = resolve_dsh_home(None);
    for seg in segments {
        path.push(seg);
    }
    path
}

fn expand_tilde(path: &Path) -> PathBuf {
    let s = path.to_string_lossy();
    if s == "~" {
        return dirs::home_dir().unwrap_or_else(|| PathBuf::from("."));
    }
    if let Some(rest) = s.strip_prefix("~/").or_else(|| s.strip_prefix("~\\")) {
        return dirs::home_dir()
            .unwrap_or_else(|| PathBuf::from("."))
            .join(rest);
    }
    path.to_path_buf()
}
