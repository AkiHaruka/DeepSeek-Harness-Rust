//! Canonical Session log filenames aligned with `@deepseek-ai/dsh-session-format/filename`.

use std::path::Path;

use crate::types::SessionFormatError;

/// All released and current format versions ordered newest-first for probing.
pub const ALL_KNOWN_FORMAT_VERSIONS: &[u32] = &[4, 3, 2, 1, 0];

/// Return canonical uncompressed log filename for a format version (`v0 -> session.jsonl`, `vN -> session.vN.jsonl`).
pub fn session_format_log_filename(version: u32) -> String {
    if version == 0 {
        "session.jsonl".to_string()
    } else {
        format!("session.v{version}.jsonl")
    }
}

/// Return Zstandard-compressed log filename for a format version (`v0 -> session.jsonl.zstd`, `vN -> session.vN.jsonl.zstd`).
pub fn session_format_zstd_log_filename(version: u32) -> String {
    format!("{}.zstd", session_format_log_filename(version))
}

/// Parse a physical log filename back to `(version, is_zstd)`, rejecting unrecognized names.
pub fn parse_session_format_log_filename(path_or_name: &str) -> Result<(u32, bool), SessionFormatError> {
    let base = Path::new(path_or_name)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(path_or_name);
    let (stem, is_zstd) = if let Some(s) = base.strip_suffix(".zstd") {
        (s, true)
    } else {
        (base, false)
    };
    if stem == "session.jsonl" {
        return Ok((0, is_zstd));
    }
    if let Some(rest) = stem.strip_prefix("session.v").and_then(|s| s.strip_suffix(".jsonl"))
        && let Ok(ver) = rest.parse::<u32>()
        && ver > 0
    {
        return Ok((ver, is_zstd));
    }
    Err(SessionFormatError::Malformed(format!(
        "unrecognized session log filename {base:?}"
    )))
}
