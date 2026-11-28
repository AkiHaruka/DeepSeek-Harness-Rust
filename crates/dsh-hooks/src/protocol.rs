//! Shared hook execution, matcher filtering, stdout JSON outcome codec, and decision merging
//! aligned with `@deepseek-ai/dsh-hook-protocol`.

use std::collections::HashMap;
use std::path::Path;
use std::process::Stdio;
use std::time::{Duration, Instant};

use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio_util::sync::CancellationToken;
#[cfg(windows)]
use std::os::windows::process::CommandExt;

pub const DEFAULT_HOOK_TIMEOUT_MS: u64 = 600_000;
pub const DEFAULT_STDERR_SUMMARY_MAX_CHARS: usize = 512;
const BLOCKING_EXIT_CODE: i32 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum HookDialect {
    ClaudeCode,
    Codex,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HookCommand {
    pub command: String,
    #[serde(default)]
    pub timeout_sec: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MatcherGroup {
    #[serde(default)]
    pub matcher: Option<String>,
    pub hooks: Vec<HookCommand>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum HookDecisionKind {
    Approve,
    Allow,
    Ask,
    Deny,
    Block,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HookOutput {
    pub exit_code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
    #[serde(rename = "continue")]
    pub cont: Option<bool>,
    pub stop_reason: Option<String>,
    pub system_message: Option<String>,
    pub decision: Option<HookDecisionKind>,
    pub reason: Option<String>,
    pub hook_event_name: Option<String>,
    pub additional_context: Option<String>,
    pub updated_input: Option<Value>,
}

#[derive(Debug, Clone, Default)]
pub struct MergedHookOutcome {
    pub decision: Option<HookDecisionKind>,
    pub reason: Option<String>,
    pub additional_context: Option<String>,
    pub system_message: Option<String>,
    pub cont: Option<bool>,
}

impl MergedHookOutcome {
    pub fn is_blocking(&self) -> bool {
        matches!(
            self.decision,
            Some(HookDecisionKind::Block | HookDecisionKind::Deny)
        )
    }
}

pub fn matcher_matches(matcher: Option<&str>, query: &str, dialect: HookDialect) -> bool {
    let Some(raw) = matcher.map(str::trim).filter(|m| !m.is_empty() && *m != "*") else {
        return true;
    };
    let _ = dialect;
    Regex::new(raw).is_ok_and(|re| re.is_match(query))
}

pub fn select_hook_groups<'a>(
    groups: Option<&'a Vec<MatcherGroup>>,
    query: &str,
    dialect: HookDialect,
) -> Vec<&'a MatcherGroup> {
    let Some(list) = groups else {
        return Vec::new();
    };
    list.iter()
        .filter(|g| matcher_matches(g.matcher.as_deref(), query, dialect))
        .collect()
}

pub fn parse_hook_output(
    exit_code: Option<i32>,
    stdout: &str,
    stderr: &str,
    expected_event_name: Option<&str>,
) -> HookOutput {
    let trimmed_err = stderr.trim().to_string();
    let trimmed_out = stdout.trim().to_string();
    let mut output = HookOutput {
        exit_code,
        stdout: trimmed_out.clone(),
        stderr: trimmed_err.clone(),
        ..Default::default()
    };

    if exit_code == Some(BLOCKING_EXIT_CODE) {
        output.decision = Some(HookDecisionKind::Block);
        if !trimmed_err.is_empty() {
            output.reason = Some(trimmed_err);
        }
        return output;
    }

    if exit_code == Some(0)
        && trimmed_out.starts_with('{')
        && let Ok(Value::Object(map)) = serde_json::from_str::<Value>(&trimmed_out)
    {
        if let Some(b) = map.get("continue").and_then(|v| v.as_bool()) {
            output.cont = Some(b);
        }
        if let Some(s) = map.get("stopReason").and_then(|v| v.as_str()) {
            output.stop_reason = Some(s.to_string());
        }
        if let Some(s) = map.get("systemMessage").and_then(|v| v.as_str()) {
            output.system_message = Some(s.to_string());
        }
        if let Some(s) = map.get("reason").and_then(|v| v.as_str()) {
            output.reason = Some(s.to_string());
        }
        match map.get("decision").and_then(|v| v.as_str()) {
            Some("approve") => output.decision = Some(HookDecisionKind::Approve),
            Some("block") => output.decision = Some(HookDecisionKind::Block),
            _ => {}
        }

        if let Some(Value::Object(spec)) = map.get("hookSpecificOutput") {
            let claimed = spec.get("hookEventName").and_then(|v| v.as_str());
            output.hook_event_name = claimed.map(ToString::to_string);
            let event_ok = expected_event_name
                .map(|exp| claimed == Some(exp))
                .unwrap_or(true);
            if event_ok {
                match spec.get("permissionDecision").and_then(|v| v.as_str()) {
                    Some("allow") => output.decision = Some(HookDecisionKind::Allow),
                    Some("deny") => output.decision = Some(HookDecisionKind::Deny),
                    Some("ask") => output.decision = Some(HookDecisionKind::Ask),
                    _ => {}
                }
                if let Some(r) = spec
                    .get("permissionDecisionReason")
                    .and_then(|v| v.as_str())
                {
                    output.reason = Some(r.to_string());
                }
                if let Some(c) = spec.get("additionalContext").and_then(|v| v.as_str()) {
                    output.additional_context = Some(c.to_string());
                }
                if let Some(ui) = spec.get("updatedInput") {
                    output.updated_input = Some(ui.clone());
                }
            }
        }
    }

    output
}

fn decision_rank(d: HookDecisionKind) -> u8 {
    match d {
        HookDecisionKind::Approve | HookDecisionKind::Allow => 1,
        HookDecisionKind::Ask => 2,
        HookDecisionKind::Deny => 3,
        HookDecisionKind::Block => 4,
    }
}

pub fn merge_hook_outcomes(outputs: &[HookOutput]) -> MergedHookOutcome {
    let mut merged = MergedHookOutcome::default();
    let mut reasons = Vec::new();
    let mut contexts = Vec::new();
    let mut sys_msgs = Vec::new();

    for out in outputs {
        if out.cont == Some(false) {
            merged.cont = Some(false);
            if merged.decision.is_none() {
                merged.decision = Some(HookDecisionKind::Block);
            }
        }
        if let Some(d) = out.decision {
            let take = merged
                .decision
                .is_none_or(|cur| decision_rank(d) >= decision_rank(cur));
            if take {
                merged.decision = Some(d);
            }
        }
        if let Some(ref r) = out.reason
            && !r.is_empty()
        {
            reasons.push(r.clone());
        }
        if let Some(ref c) = out.additional_context
            && !c.is_empty()
        {
            contexts.push(c.clone());
        }
        if let Some(ref m) = out.system_message
            && !m.is_empty()
        {
            sys_msgs.push(m.clone());
        }
    }

    if !reasons.is_empty() {
        merged.reason = Some(reasons.join("; "));
    }
    if !contexts.is_empty() {
        merged.additional_context = Some(contexts.join("\n"));
    }
    if !sys_msgs.is_empty() {
        merged.system_message = Some(sys_msgs.join("\n"));
    }
    merged
}

pub struct RunHookOptions<'a> {
    pub payload: &'a Value,
    pub env: &'a HashMap<String, String>,
    pub cwd: Option<&'a Path>,
    pub default_timeout_ms: u64,
    pub trailing_newline: bool,
    pub expected_event_name: Option<&'a str>,
    pub cancel: &'a CancellationToken,
}

pub struct RunHookResult {
    pub output: HookOutput,
    pub duration_ms: u64,
}

pub async fn run_hook(hook: &HookCommand, opts: RunHookOptions<'_>) -> RunHookResult {
    let started = Instant::now();
    let timeout_ms = hook
        .timeout_sec
        .map(|s| s.saturating_mul(1000))
        .unwrap_or(opts.default_timeout_ms)
        .max(1);

    let mut stdin_bytes = serde_json::to_vec(opts.payload).unwrap_or_else(|_| b"{}".to_vec());
    if opts.trailing_newline {
        stdin_bytes.push(b'\n');
    }

    #[cfg(windows)]
    let mut cmd = {
        let mut c = Command::new("cmd");
        c.as_std_mut().raw_arg(format!("/D /S /C \"{}\"", hook.command));
        c
    };
    #[cfg(not(windows))]
    let mut cmd = {
        let mut c = Command::new("sh");
        c.args(["-c", &hook.command]);
        c
    };
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if let Some(dir) = opts.cwd {
        cmd.current_dir(dir);
    }
    for (k, v) in opts.env {
        cmd.env(k, v);
    }

    let child_res = cmd.spawn();
    let mut child = match child_res {
        Ok(c) => c,
        Err(err) => {
            return RunHookResult {
                output: parse_hook_output(
                    None,
                    "",
                    &format!("failed to spawn hook command: {err}"),
                    opts.expected_event_name,
                ),
                duration_ms: started.elapsed().as_millis() as u64,
            };
        }
    };

    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(&stdin_bytes).await;
        let _ = stdin.flush().await;
        let _ = stdin.shutdown().await;
    }
    let mut stdout_pipe = child.stdout.take();
    let mut stderr_pipe = child.stderr.take();
    let out_task = tokio::spawn(async move {
        let mut buf = Vec::new();
        if let Some(ref mut r) = stdout_pipe {
            let _ = tokio::io::AsyncReadExt::read_to_end(r, &mut buf).await;
        }
        buf
    });
    let err_task = tokio::spawn(async move {
        let mut buf = Vec::new();
        if let Some(ref mut r) = stderr_pipe {
            let _ = tokio::io::AsyncReadExt::read_to_end(r, &mut buf).await;
        }
        buf
    });

    enum WaitBranch {
        Cancelled,
        TimedOut,
        Exited(std::io::Result<std::process::ExitStatus>),
    }

    let branch = tokio::select! {
        _ = opts.cancel.cancelled() => WaitBranch::Cancelled,
        res = tokio::time::timeout(Duration::from_millis(timeout_ms), child.wait()) => match res {
            Ok(r) => WaitBranch::Exited(r),
            Err(_) => WaitBranch::TimedOut,
        },
    };

    let duration_ms = started.elapsed().as_millis() as u64;
    match branch {
        WaitBranch::Exited(Ok(status)) => {
            let out_bytes = out_task.await.unwrap_or_default();
            let err_bytes = err_task.await.unwrap_or_default();
            let stdout = String::from_utf8_lossy(&out_bytes);
            let stderr = String::from_utf8_lossy(&err_bytes);
            RunHookResult {
                output: parse_hook_output(
                    status.code(),
                    &stdout,
                    &stderr,
                    opts.expected_event_name,
                ),
                duration_ms,
            }
        }
        WaitBranch::Exited(Err(err)) => {
            out_task.abort();
            err_task.abort();
            RunHookResult {
                output: parse_hook_output(
                    None,
                    "",
                    &format!("hook wait error: {err}"),
                    opts.expected_event_name,
                ),
                duration_ms,
            }
        }
        WaitBranch::Cancelled => {
            let _ = child.kill().await;
            out_task.abort();
            err_task.abort();
            RunHookResult {
                output: parse_hook_output(None, "", "hook cancelled", opts.expected_event_name),
                duration_ms,
            }
        }
        WaitBranch::TimedOut => {
            let _ = child.kill().await;
            out_task.abort();
            err_task.abort();
            RunHookResult {
                output: parse_hook_output(
                    None,
                    "",
                    &format!("hook timed out after {timeout_ms}ms"),
                    opts.expected_event_name,
                ),
                duration_ms,
            }
        }
    }
}
