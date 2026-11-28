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
