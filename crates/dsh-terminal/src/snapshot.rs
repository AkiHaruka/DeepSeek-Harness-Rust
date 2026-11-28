//! Row-indexed terminal viewport snapshots with FNV-1a dirty row hashes and OSC 133 marks
//! aligned with `opencode-rune/crates/terminal/src/render_extract.rs`.

use serde::{Deserialize, Serialize};

use crate::marks::CommandMark;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RowMarkKind {
    Prompt,
    Finished,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RowMark {
    pub kind: RowMarkKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotRow {
    pub row: usize,
    pub text: String,
    pub hash: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mark: Option<RowMark>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TerminalSnapshot {
    pub id: String,
    pub cols: u16,
    pub rows: u16,
    pub total_lines: usize,
    pub lines: Vec<SnapshotRow>,
    pub exited: bool,
    pub exit_code: Option<i32>,
}

pub fn fnv1a_row(text: &str) -> u64 {
    text.bytes().fold(0xcbf2_9ce4_8422_2325u64, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// Strip ANSI CSI and OSC escape sequences cleanly for plain viewport line rendering & hashing.
pub fn strip_ansi_sequences(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\x1b' {
            match chars.peek().copied() {
                Some('[') => {
                    chars.next();
                    for ch in chars.by_ref() {
                        if ('@'..='~').contains(&ch) {
                            break;
                        }
                    }
                }
                Some(']') => {
                    chars.next();
                    while let Some(ch) = chars.next() {
                        if ch == '\x07' {
                            break;
                        }
                        if ch == '\x1b' && chars.peek() == Some(&'\\') {
                            chars.next();
                            break;
                        }
                    }
                }
                Some(_) => {
                    chars.next();
                }
                None => {}
            }
        } else if c != '\r' {
            out.push(c);
        }
    }
    out
}

pub struct SnapshotInput<'a> {
    pub id: &'a str,
    pub cols: u16,
    pub rows: u16,
    pub exited: bool,
    pub exit_code: Option<i32>,
    pub scrollback: &'a [u8],
    pub in_prompt: bool,
    pub completed: &'a [CommandMark],
}

pub fn build_snapshot(input: &SnapshotInput<'_>) -> TerminalSnapshot {
    let raw_str = String::from_utf8_lossy(input.scrollback);
    let clean = strip_ansi_sequences(&raw_str);
    let mut all_lines: Vec<&str> = clean.lines().collect();
    if clean.ends_with('\n') && !raw_str.is_empty() {
        all_lines.push("");
    }
    let total_lines = all_lines.len();
    let max_rows = usize::from(input.rows.max(1));
    let start = total_lines.saturating_sub(max_rows);
    let visible = &all_lines[start..];

    let mut snap_rows = Vec::with_capacity(visible.len());
    let last_idx = visible.len().saturating_sub(1);
    let last_finished = input.completed.last().copied();

    for (idx, line) in visible.iter().enumerate() {
        let clamped: String = line.chars().take(usize::from(input.cols.max(1))).collect();
        let hash = fnv1a_row(&clamped);
        let mark = if idx == last_idx && input.in_prompt {
            Some(RowMark {
                kind: RowMarkKind::Prompt,
                exit: last_finished.and_then(|m| m.exit),
                duration_ms: last_finished.map(|m| m.ms),
            })
        } else if idx + 1 == last_idx && input.in_prompt && let Some(m) = last_finished {
            Some(RowMark {
                kind: RowMarkKind::Finished,
                exit: m.exit,
                duration_ms: Some(m.ms),
            })
        } else {
            None
        };
        snap_rows.push(SnapshotRow {
            row: idx,
            text: clamped,
            hash,
            mark,
        });
    }

    TerminalSnapshot {
        id: input.id.to_string(),
        cols: input.cols,
        rows: input.rows,
        total_lines,
        lines: snap_rows,
        exited: input.exited,
        exit_code: input.exit_code,
    }
}
