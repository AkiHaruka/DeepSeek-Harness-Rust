//! Bounded, line-numbered read windows over streamed UTF-8 bytes.

use std::pin::Pin;

use tokio::io::{AsyncRead, AsyncReadExt};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileTextLine {
    pub number: usize,
    pub text: String,
}

#[derive(Debug, Clone)]
pub struct WindowResult {
    pub lines: Vec<FileTextLine>,
    pub total_lines: usize,
    pub truncated_by_bytes: bool,
}

#[derive(Debug)]
pub enum ReadWindowError {
    InvalidUtf8,
    Io(String),
    OffsetOutOfRange { total_lines: usize },
}

struct ByteValidator {
    carry: Vec<u8>,
}

impl ByteValidator {
    fn new() -> Self {
        Self { carry: Vec::new() }
    }

    fn feed(&mut self, bytes: &[u8]) -> bool {
        let mut combined = std::mem::take(&mut self.carry);
        combined.extend_from_slice(bytes);
        match std::str::from_utf8(&combined) {
            Ok(_) => {
                self.carry.clear();
                true
            }
            Err(error) => {
                if error.error_len().is_some() {
                    return false;
                }
                self.carry = combined[error.valid_up_to()..].to_vec();
                true
            }
        }
    }

    fn finish(&self) -> bool {
        self.carry.is_empty()
    }
}

fn take_utf16_prefix(line: &str, max_chars: usize) -> String {
    let mut units = 0usize;
    let mut end = 0usize;
    for (idx, ch) in line.char_indices() {
        let next = units + ch.len_utf16();
        if next > max_chars {
            break;
        }
        units = next;
        end = idx + ch.len_utf8();
    }
    line[..end].to_string()
}

fn truncate_line(line: &str, max_chars: usize) -> String {
    let prefix = take_utf16_prefix(line, max_chars);
    if prefix.encode_utf16().count() < line.encode_utf16().count() {
        format!("{prefix}... (line truncated to {max_chars} chars)")
    } else {
        prefix
    }
}

pub async fn build_window(
    mut reader: Pin<Box<dyn AsyncRead + Send>>,
    offset: usize,
    limit: usize,
    max_line_length: usize,
    max_bytes: usize,
) -> Result<WindowResult, ReadWindowError> {
    let mut validator = ByteValidator::new();
    let mut line = Vec::new();
    let line_cap = max_line_length.saturating_mul(4).saturating_add(4);
    let mut line_overflow = false;
    let mut total_lines = 0usize;
    let mut lines = Vec::new();
    let mut output_bytes = 0usize;
    let mut truncated = false;
    let mut buf = [0u8; 8192];

    loop {
        let n = reader
            .as_mut()
            .read(&mut buf)
            .await
            .map_err(|error| ReadWindowError::Io(error.to_string()))?;
        if n == 0 {
            break;
        }
        if !validator.feed(&buf[..n]) {
            return Err(ReadWindowError::InvalidUtf8);
        }
        for &byte in &buf[..n] {
            if byte == b'\n' {
                total_lines += 1;
                consume_line(
                    &line,
                    line_overflow,
                    total_lines,
                    offset,
                    limit,
                    max_line_length,
                    max_bytes,
                    &mut lines,
                    &mut output_bytes,
                    &mut truncated,
                );
                line.clear();
                line_overflow = false;
            } else if line.len() < line_cap {
                line.push(byte);
            } else {
                line_overflow = true;
            }
        }
    }
    if !validator.finish() {
        return Err(ReadWindowError::InvalidUtf8);
    }
    if !line.is_empty() || line_overflow {
        total_lines += 1;
        consume_line(
            &line,
            line_overflow,
            total_lines,
            offset,
            limit,
            max_line_length,
            max_bytes,
            &mut lines,
            &mut output_bytes,
            &mut truncated,
        );
    }
    if !truncated && offset > total_lines && !(total_lines == 0 && offset == 1) {
        return Err(ReadWindowError::OffsetOutOfRange { total_lines });
    }
    Ok(WindowResult {
        lines,
        total_lines,
        truncated_by_bytes: truncated,
    })
}

#[allow(clippy::too_many_arguments)]
fn consume_line(
    raw: &[u8],
    overflow: bool,
    number: usize,
    offset: usize,
    limit: usize,
    max_line_length: usize,
    max_bytes: usize,
    lines: &mut Vec<FileTextLine>,
    output_bytes: &mut usize,
    truncated: &mut bool,
) {
    if *truncated || number < offset || lines.len() >= limit {
        return;
    }
    let raw = if raw.ends_with(b"\r") {
        &raw[..raw.len() - 1]
    } else {
        raw
    };
    let text = if overflow {
        let prefix = String::from_utf8_lossy(raw);
        format!(
            "{}... (line truncated to {max_line_length} chars)",
            take_utf16_prefix(&prefix, max_line_length)
        )
    } else {
        let Ok(text) = std::str::from_utf8(raw) else {
            return;
        };
        truncate_line(text, max_line_length)
    };
    let bytes = text.len() + usize::from(!lines.is_empty());
    if output_bytes.saturating_add(bytes) > max_bytes {
        *truncated = true;
        return;
    }
    *output_bytes += bytes;
    lines.push(FileTextLine { number, text });
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn window(
        text: &str,
        offset: usize,
        limit: usize,
        line: usize,
        bytes: usize,
    ) -> WindowResult {
        build_window(
            Box::pin(std::io::Cursor::new(text.as_bytes().to_vec())),
            offset,
            limit,
            line,
            bytes,
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn streams_exact_total_and_utf16_line_truncation() {
        let result = window("a\n中中\n", 1, 10, 2, 100).await;
        assert_eq!(result.total_lines, 2);
        assert_eq!(result.lines[1].text, "中中");
        let result = window("😀😀\n", 1, 10, 2, 100).await;
        assert_eq!(result.lines[0].text, "😀... (line truncated to 2 chars)");
    }

    #[tokio::test]
    async fn offset_error_carries_exact_total_and_invalid_utf8_is_rejected() {
        let error = build_window(
            Box::pin(std::io::Cursor::new(b"a\n".to_vec())),
            2,
            1,
            100,
            100,
        )
        .await
        .unwrap_err();
        assert!(matches!(
            error,
            ReadWindowError::OffsetOutOfRange { total_lines: 1 }
        ));
        let error = build_window(Box::pin(std::io::Cursor::new(vec![0xFF])), 1, 1, 100, 100)
            .await
            .unwrap_err();
        assert!(matches!(error, ReadWindowError::InvalidUtf8));
    }

    #[tokio::test]
    async fn first_oversized_line_is_omitted_at_byte_cap() {
        let result = window("abcdef\nz\n", 1, 10, 100, 3).await;
        assert!(result.lines.is_empty());
        assert!(result.truncated_by_bytes);
        assert_eq!(result.total_lines, 2);
    }
}
