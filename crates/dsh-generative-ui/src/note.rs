//! Note / markdown fence splitter for streaming ```` ```ui ```` blocks (`opencode-rune/crates/rune-parts/src/note.rs`).

use serde::Serialize;

use crate::outline::{Node, parse_outline};

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum Block {
    Prose {
        line: usize,
        text: String,
    },
    Ui {
        line: usize,
        src: String,
        nodes: Vec<Node>,
        open: bool,
    },
    Fence {
        line: usize,
        lang: String,
        body: String,
        open: bool,
    },
}

impl Block {
    pub fn line(&self) -> usize {
        match self {
            Block::Prose { line, .. } | Block::Ui { line, .. } | Block::Fence { line, .. } => *line,
        }
    }
}

pub(crate) fn fence_open(line: &str) -> Option<(char, usize, &str)> {
    let t = line.trim_start_matches(' ');
    if line.len() - t.len() > 3 {
        return None;
    }
    let c = t.chars().next().filter(|c| matches!(c, '`' | '~'))?;
    let n = t.chars().take_while(|&x| x == c).count();
    let info = t[n..].trim();
    (n >= 3 && !(c == '`' && info.contains('`'))).then_some((c, n, info))
}

fn fence_close(line: &str, c: char, n: usize) -> bool {
    let t = line.trim();
    line.len() - line.trim_start_matches(' ').len() <= 3
        && t.len() >= n
        && t.chars().all(|x| x == c)
}

pub fn parse_note(src: &str, streaming: bool) -> Vec<Block> {
    let mut lines: Vec<&str> = src.split_inclusive('\n').collect();
    let partial = streaming && lines.last().is_some_and(|l| !l.ends_with('\n'));
    let tail = if partial { lines.pop() } else { None };

    let mut out = Vec::new();
    let mut prose = String::new();
    let mut prose_line = 1;
    let mut i = 0;
    while i < lines.len() {
        let Some((c, n, info)) = fence_open(lines[i].trim_end_matches(['\n', '\r'])) else {
            if prose.is_empty() {
                prose_line = i + 1;
            }
            prose.push_str(lines[i]);
            i += 1;
            continue;
        };
        if !prose.trim().is_empty() {
            out.push(Block::Prose {
                line: prose_line,
                text: std::mem::take(&mut prose),
            });
        }
        let start = i + 1;
        let lang = info.split_whitespace().next().unwrap_or("").to_owned();
        let mut body = String::new();
        i += 1;
        let mut open = true;
        while i < lines.len() {
            if fence_close(lines[i].trim_end_matches(['\n', '\r']), c, n) {
                open = false;
                i += 1;
                break;
            }
            body.push_str(lines[i]);
            i += 1;
        }
        out.push(if lang == "ui" {
            Block::Ui {
                line: start,
                nodes: parse_outline(&body),
                src: body,
                open,
            }
        } else {
            Block::Fence {
                line: start,
                lang,
                body,
                open,
            }
        });
    }
    let in_fence = matches!(
        out.last(),
        Some(Block::Ui { open: true, .. } | Block::Fence { open: true, .. })
    ) && prose.is_empty();
    if let Some(t) = tail.filter(|t| !in_fence && fence_open(t).is_none()) {
        if prose.is_empty() {
            prose_line = lines.len() + 1;
        }
        prose.push_str(t);
    }
    if !prose.trim().is_empty() {
        out.push(Block::Prose {
            line: prose_line,
            text: prose,
        });
    }
    out
}
