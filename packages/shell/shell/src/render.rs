//! Canonical model-facing shell result rendering.

use dsh_subprocess::capture::CollectedOutput;

/// Settled shell facts consumed by the shared renderer.
#[derive(Debug, Clone, Default)]
pub struct ShellRunResult {
    pub stdout: CollectedOutput,
    pub stderr: CollectedOutput,
    pub exit_code: Option<i32>,
    pub signal: Option<String>,
    pub timed_out: bool,
    pub timeout_ms: u64,
    pub stopped: Option<String>,
}

fn stream_text(output: &CollectedOutput) -> String {
    if !output.truncated {
        return output.text.clone();
    }
    let spill = output
        .spill_path
        .as_ref()
        .map(|path| path.display().to_string())
        .unwrap_or_else(|| "(unavailable)".to_string());
    format!("{}\n[output truncated; full output: {spill}]", output.text)
}

/// Render one finished foreground run.
pub fn render_result(result: &ShellRunResult) -> String {
    let out = stream_text(&result.stdout);
    let err = stream_text(&result.stderr);

    let mut body = out;
    if !err.is_empty() {
        if !body.is_empty() && !body.ends_with('\n') {
            body.push('\n');
        }
        body.push_str(&format!("[stderr]\n{err}"));
    }
    if body.is_empty() {
        body = "(no output)".to_string();
    }

    let mut markers = Vec::new();
    if result.timed_out {
        markers.push(format!("[timed out after {}ms]", result.timeout_ms));
    }
    if let Some(stopped) = &result.stopped {
        markers.push(format!("[stopped: {stopped}]"));
    }
    if let Some(signal) = &result.signal {
        markers.push(format!("[killed by signal: {signal}]"));
    } else if result.exit_code.unwrap_or(-1) != 0 {
        markers.push(format!(
            "[exit code: {}]",
            result
                .exit_code
                .map(|code| code.to_string())
                .unwrap_or_else(|| "null".to_string())
        ));
    }
    if markers.is_empty() {
        return body;
    }
    if !body.ends_with('\n') {
        body.push('\n');
    }
    format!("{body}{}", markers.join("\n"))
}

/// Render one foreground call promoted to a background job.
pub fn render_promoted(job_id: &str, timeout_ms: u64, output: &str) -> String {
    let body = if output.is_empty() {
        String::new()
    } else if output.ends_with('\n') {
        output.to_string()
    } else {
        format!("{output}\n")
    };
    format!("{body}[still running after {timeout_ms}ms; moved to background job {job_id}]")
}

/// Render the one consuming output read embedded in a promoted result.
pub fn render_job_read(stdout: &CollectedOutput, stderr: &CollectedOutput) -> String {
    let out = stream_text(stdout);
    let err = stream_text(stderr);
    if err.is_empty() {
        return out;
    }
    if out.is_empty() {
        return format!("[stderr]\n{err}");
    }
    let separator = if out.ends_with('\n') { "" } else { "\n" };
    format!("{out}{separator}[stderr]\n{err}")
}

#[cfg(test)]
mod upstream_contract {
    /// The upstream shell renderer parses these markers back into a structured
    /// exit status. Emitting a different spelling silently loses the exit code,
    /// so the exact marker shapes are pinned to that parser.
    const UPSTREAM_RENDER: &str =
        include_str!("../../../../../deepseek-harness/packages/shell/shell/src/render.ts");

    #[test]
    fn exit_markers_match_the_upstream_parser() {
        assert!(
            UPSTREAM_RENDER.contains(r"\n\[exit code: (\d+)\]$"),
            "upstream exit-code marker regex changed; update the shell renderer"
        );
        assert!(
            UPSTREAM_RENDER.contains(r"\n\[killed by signal: ([^\]\n]+)\]$"),
            "upstream signal marker regex changed; update the shell renderer"
        );
        assert!(super::render_result(&super::ShellRunResult {
            stdout: super::CollectedOutput::default(),
            stderr: super::CollectedOutput::default(),
            exit_code: Some(3),
            signal: None,
            timed_out: false,
            timeout_ms: 0,
            stopped: None,
        })
        .ends_with("[exit code: 3]"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn output(text: &str) -> CollectedOutput {
        CollectedOutput {
            text: text.to_string(),
            truncated: false,
            spill_path: None,
        }
    }

    #[test]
    fn renders_stdout_stderr_and_exit_markers() {
        let result = ShellRunResult {
            stdout: output("out"),
            stderr: output("err"),
            exit_code: Some(7),
            ..Default::default()
        };
        assert_eq!(render_result(&result), "out\n[stderr]\nerr\n[exit code: 7]");
    }

    #[test]
    fn renders_empty_success_without_exit_marker() {
        let result = ShellRunResult {
            exit_code: Some(0),
            ..Default::default()
        };
        assert_eq!(render_result(&result), "(no output)");
    }

    #[test]
    fn renders_timeout_signal_and_truncation() {
        let result = ShellRunResult {
            stdout: CollectedOutput {
                text: "tail".to_string(),
                truncated: true,
                spill_path: Some(PathBuf::from("full.log")),
            },
            signal: Some("SIGKILL".to_string()),
            timed_out: true,
            timeout_ms: 10,
            ..Default::default()
        };
        assert_eq!(
            render_result(&result),
            "tail\n[output truncated; full output: full.log]\n[timed out after 10ms]\n[killed by signal: SIGKILL]"
        );
    }

    #[test]
    fn renders_promoted_output() {
        assert_eq!(
            render_promoted("job_1", 30, "partial"),
            "partial\n[still running after 30ms; moved to background job job_1]"
        );
    }
}
