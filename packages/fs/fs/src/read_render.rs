//! Canonical model-facing read output.

use crate::read_window::WindowResult;

pub fn format_read_output(path: &str, offset: usize, window: &WindowResult) -> String {
    let end_line = window
        .lines
        .last()
        .map(|line| line.number)
        .unwrap_or(offset.saturating_sub(1));
    let footer = if window.truncated_by_bytes {
        format!(
            "(Output capped. Showing lines {offset}-{end_line}. Use offset={} to continue.)",
            end_line + 1
        )
    } else if end_line < window.total_lines {
        format!(
            "(Showing lines {offset}-{end_line} of {}. Use offset={} to continue.)",
            window.total_lines,
            end_line + 1
        )
    } else {
        format!("(End of file - total {} lines)", window.total_lines)
    };
    let body = if window.lines.is_empty() {
        footer
    } else {
        let lines = window
            .lines
            .iter()
            .map(|line| format!("{}: {}", line.number, line.text))
            .collect::<Vec<_>>()
            .join("\n");
        format!("{lines}\n\n{footer}")
    };
    format!("<path>{path}</path>\n<type>file</type>\n<content>\n{body}\n</content>")
}

#[cfg(test)]
mod upstream_contract {
    /// The upstream read tool parses this envelope back out of a tool result and
    /// its renderer emits the same tags; a drift here breaks round-tripping.
    const UPSTREAM_READ_RENDER: &str =
        include_str!("../../../../../deepseek-harness/packages/fs/tool-fs/src/read-render.ts");
    const UPSTREAM_READ_PARSE: &str =
        include_str!("../../../../../deepseek-harness/packages/fs/tool-fs/src/read.ts");

    #[test]
    fn read_envelope_matches_the_upstream_renderer_and_parser() {
        for literal in [
            "<path>",
            "</path>",
            "<type>file</type>",
            "<content>",
            "</content>",
        ] {
            assert!(
                UPSTREAM_READ_RENDER.contains(literal),
                "upstream read renderer no longer emits {literal}"
            );
        }
        assert!(
            UPSTREAM_READ_RENDER.contains("(End of file - total ${outcome.totalLines} lines)"),
            "upstream end-of-file footer changed"
        );
        assert!(
            UPSTREAM_READ_PARSE.contains(
                r"^<path>[^\n]*<\/path>\n<type>file<\/type>\n<content>\n([\s\S]*)\n<\/content>$"
            ),
            "upstream envelope parser changed; update the read renderer"
        );
        let rendered = super::format_read_output(
            "/a.txt",
            1,
            &crate::read_window::WindowResult {
                lines: vec![crate::read_window::FileTextLine {
                    number: 1,
                    text: "a".to_string(),
                }],
                total_lines: 1,
                truncated_by_bytes: false,
            },
        );
        assert_eq!(
            rendered,
            "<path>/a.txt</path>\n<type>file</type>\n<content>\n1: a\n\n(End of file - total 1 lines)\n</content>"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_canonical_envelope_and_footers() {
        let window = WindowResult {
            lines: vec![crate::read_window::FileTextLine {
                number: 1,
                text: "a".into(),
            }],
            total_lines: 1,
            truncated_by_bytes: false,
        };
        assert_eq!(
            format_read_output("/a.txt", 1, &window),
            "<path>/a.txt</path>\n<type>file</type>\n<content>\n1: a\n\n(End of file - total 1 lines)\n</content>"
        );
    }
}
