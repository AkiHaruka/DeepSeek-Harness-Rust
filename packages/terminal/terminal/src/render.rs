//! Canonical model-facing rendering for persistent terminal tool results.

const TRUNCATED: &str = "\n[output truncated]";

#[derive(Debug, Clone)]
pub enum RenderStatus {
    Running,
    Exited {
        exit_code: Option<i32>,
        signal: Option<String>,
    },
}

impl RenderStatus {
    fn text(&self) -> String {
        match self {
            Self::Running => "running".into(),
            Self::Exited { exit_code, signal } => {
                let code = exit_code.map(|value| value.to_string());
                format!(
                    "exited code={} signal={}",
                    option_text(code.as_deref()),
                    option_text(signal.as_deref())
                )
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct RenderSession {
    pub session_id: String,
    pub name: Option<String>,
    pub kind: String,
    pub pid: Option<u32>,
    pub status: RenderStatus,
}

fn option_text(value: Option<&str>) -> &str {
    value.unwrap_or("null")
}

fn retain_head(text: &str, max_bytes: usize) -> &str {
    let mut used = 0;
    for (index, ch) in text.char_indices() {
        let next = used + ch.len_utf8();
        if next > max_bytes {
            return &text[..index];
        }
        used = next;
    }
    text
}

fn retain_tail(text: &str, max_bytes: usize) -> &str {
    let mut start = text.len().saturating_sub(max_bytes);
    while !text.is_char_boundary(start) {
        start += 1;
    }
    &text[start..]
}

fn fit_with_suffix(content: &str, suffix: &str, max_bytes: usize) -> String {
    if suffix.len() >= max_bytes {
        return retain_tail(suffix, max_bytes).to_string();
    }
    format!(
        "{}{}",
        retain_tail(content, max_bytes - suffix.len()),
        suffix
    )
}

fn fit_with_prefix(prefix: &str, content: &str, max_bytes: usize) -> String {
    let fixed = format!("{prefix}{TRUNCATED}");
    if fixed.len() >= max_bytes {
        return retain_head(&fixed, max_bytes).to_string();
    }
    format!(
        "{prefix}{}{TRUNCATED}",
        retain_tail(content, max_bytes - fixed.len())
    )
}

fn bound_body_with_suffix(
    content: &str,
    metadata: &str,
    upstream_truncated: bool,
    max_bytes: usize,
) -> String {
    let suffix = format!(
        "{metadata}{}",
        if upstream_truncated { TRUNCATED } else { "" }
    );
    let complete = format!("{content}{suffix}");
    if complete.len() <= max_bytes {
        complete
    } else {
        fit_with_suffix(content, &format!("{metadata}{TRUNCATED}"), max_bytes)
    }
}

/// Bound one complete terminal acknowledgement while preserving UTF-8 cuts.
pub fn bound_terminal_text(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_string();
    }
    if TRUNCATED.len() >= max_bytes {
        return retain_tail(TRUNCATED, max_bytes).to_string();
    }
    format!(
        "{}{TRUNCATED}",
        retain_head(text, max_bytes - TRUNCATED.len())
    )
}

/// Render one created session and its bounded MOTD.
pub fn render_spawn(session: &RenderSession, motd: &str, max_bytes: usize) -> String {
    let label = match session.name.as_ref() {
        Some(name) => format!("{} ({name})", session.session_id),
        None => session.session_id.to_string(),
    };
    let prefix = format!(
        "started terminal session {label} [type: {}]\n",
        session.kind
    );
    let motd = if motd.is_empty() {
        "(no startup output)"
    } else {
        motd
    };
    let complete = format!("{prefix}{motd}");
    if complete.len() <= max_bytes {
        complete
    } else {
        fit_with_prefix(&prefix, motd, max_bytes)
    }
}

/// Render one settled interactive send.
pub fn render_send(
    viewport: &str,
    wait_reason: &str,
    status: &RenderStatus,
    truncated: bool,
    max_bytes: usize,
) -> String {
    let output = if viewport.is_empty() {
        "(no new output)"
    } else {
        viewport
    };
    bound_body_with_suffix(
        output,
        &format!("\n[wait: {wait_reason}]\n[session: {}]", status.text()),
        truncated,
        max_bytes,
    )
}

/// Render one incremental background operation read.
pub fn render_send_read(delta: &str, truncated: bool, max_bytes: usize) -> String {
    let separator = if delta.ends_with('\n') || delta.is_empty() {
        ""
    } else {
        "\n"
    };
    let rendered = format!(
        "{delta}{}",
        if truncated {
            format!("{separator}[output truncated]")
        } else {
            String::new()
        }
    );
    if rendered.len() <= max_bytes {
        rendered
    } else {
        bound_body_with_suffix(delta, "", true, max_bytes)
    }
}

/// Render one bounded historical page.
pub fn render_read(
    text: &str,
    total_lines: usize,
    line_begin: usize,
    line_end: usize,
    truncated: bool,
    max_bytes: usize,
) -> String {
    let output = if text.is_empty() {
        "(no retained output)"
    } else {
        text
    };
    bound_body_with_suffix(
        output,
        &format!("\n[lines: {line_begin}-{line_end} of {total_lines}]"),
        truncated,
        max_bytes,
    )
}

/// Render owner-visible live sessions.
pub fn render_list(sessions: &[RenderSession], max_bytes: usize) -> String {
    if sessions.is_empty() {
        return "(no terminal sessions)".into();
    }
    let text = sessions
        .iter()
        .map(|session| {
            let name = session
                .name
                .as_ref()
                .map(|name| format!(" ({name})"))
                .unwrap_or_default();
            let pid = session
                .pid
                .map(|pid| format!(" pid={pid}"))
                .unwrap_or_default();
            format!(
                "{}{name} [{}] {}{pid}",
                session.session_id,
                session.kind,
                session.status.text()
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    bound_body_with_suffix(&text, "", false, max_bytes)
}

pub fn render_signal(signal: &str, target_pgid: i64, max_bytes: usize) -> String {
    bound_terminal_text(
        &format!("delivered {signal} to foreground process group {target_pgid}"),
        max_bytes,
    )
}

pub fn render_close(session_id: &str, closed: bool, max_bytes: usize) -> String {
    let text = if closed {
        format!("closed terminal session {session_id}")
    } else {
        format!("terminal session {session_id} was already closing")
    };
    bound_terminal_text(&text, max_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn running() -> RenderStatus {
        RenderStatus::Running
    }

    #[test]
    fn spawn_matches_upstream() {
        let status = running();
        let session = RenderSession {
            session_id: "pty-1".into(),
            name: None,
            kind: "shell".into(),
            pid: None,
            status: status.clone(),
        };
        assert_eq!(
            render_spawn(&session, "", 1024),
            "started terminal session pty-1 [type: shell]\n(no startup output)"
        );
    }

    #[test]
    fn send_and_read_match_upstream() {
        let status = running();
        assert_eq!(
            render_send("", "timeout", &status, true, 1024),
            "(no new output)\n[wait: timeout]\n[session: running]\n[output truncated]"
        );
        assert_eq!(render_send_read("", true, 1024), "[output truncated]");
        assert_eq!(render_send_read("x", true, 1024), "x\n[output truncated]");
        assert_eq!(render_send_read("x\n", true, 1024), "x\n[output truncated]");
        assert_eq!(
            render_read("", 0, 0, 0, true, 1024),
            "(no retained output)\n[lines: 0-0 of 0]\n[output truncated]"
        );
    }

    #[test]
    fn exited_status_preserves_signal() {
        let status = RenderStatus::Exited {
            exit_code: None,
            signal: Some("SIGTERM".into()),
        };
        assert_eq!(status.text(), "exited code=null signal=SIGTERM");
    }

    #[test]
    fn list_matches_upstream() {
        let running = running();
        let exited = RenderStatus::Exited {
            exit_code: Some(2),
            signal: None,
        };
        let sessions = [
            RenderSession {
                session_id: "pty-1".into(),
                name: None,
                kind: "shell".into(),
                pid: None,
                status: running.clone(),
            },
            RenderSession {
                session_id: "pty-2".into(),
                name: Some("done".into()),
                kind: "shell".into(),
                pid: Some(9),
                status: exited.clone(),
            },
        ];
        assert_eq!(
            render_list(&sessions, 1024),
            "pty-1 [shell] running\npty-2 (done) [shell] exited code=2 signal=null pid=9"
        );
        assert_eq!(render_list(&[], 1024), "(no terminal sessions)");
    }

    #[test]
    fn complete_result_cap_preserves_metadata_and_utf8() {
        let status = running();
        let send = render_send(
            &format!("prefix-{}", "界".repeat(40)),
            "stdin_read",
            &status,
            false,
            64,
        );
        assert!(send.len() <= 64);
        assert!(send.contains("[wait: stdin_read]"));
        assert!(send.ends_with("[output truncated]"));

        let read = render_read(&"x".repeat(200), 20, 0, 10, false, 48);
        assert!(read.len() <= 48);
        assert!(read.contains("[lines: 0-10 of 20]"));

        let session = RenderSession {
            session_id: "pty-1".into(),
            name: None,
            kind: "shell".into(),
            pid: None,
            status: status.clone(),
        };
        let spawn = render_spawn(&session, &"x".repeat(200), 96);
        assert!(spawn.len() <= 96);
        assert!(spawn.contains("started terminal session pty-1"));
        assert!(spawn.ends_with("[output truncated]"));
        assert_eq!(bound_terminal_text(&"x".repeat(200), 8).len(), 8);
        let background = render_send_read(&"x".repeat(200), false, 48);
        assert!(background.len() <= 48);
        assert!(background.ends_with("[output truncated]"));
    }
}
