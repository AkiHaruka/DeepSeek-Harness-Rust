pub mod keys;
pub mod marks;
pub mod snapshot;
pub mod tools;

use std::collections::{HashMap, VecDeque};
use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use dsh_cordis::{BoxFuture, Context, Plugin};
use portable_pty::{Child, CommandBuilder, MasterPty, PtySize, native_pty_system};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::broadcast;
use uuid::Uuid;

pub use keys::{KeyModifiers, encode_ctrl_break, encode_kitty_csi_u, encode_win32_input_mode};
pub use snapshot::{RowMark, RowMarkKind, SnapshotRow, TerminalSnapshot};
pub use tools::{TerminalPanelPlugin, ToolTerminalPlugin, UserTerminalRecord, UserTerminalRegistry};

const DEFAULT_COLS: u16 = 80;
const DEFAULT_ROWS: u16 = 24;
const MAX_SCROLLBACK_BYTES: usize = 256 * 1024;
const BROADCAST_CAPACITY: usize = 256;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateTerminalOptions {
    pub session_id: Option<String>,
    pub cwd: Option<String>,
    pub cols: Option<u16>,
    pub rows: Option<u16>,
    pub shell: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TerminalInfo {
    pub id: String,
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub cwd: String,
    pub shell: String,
    pub cols: u16,
    pub rows: u16,
    pub pid: Option<u32>,
    pub exited: bool,
    pub exit_code: Option<i32>,
    pub created_at: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum TerminalEvent {
    Data {
        id: String,
        data: String,
    },
    Exit {
        id: String,
        exit_code: Option<i32>,
    },
}

struct TerminalEntry {
    info: Mutex<TerminalInfo>,
    master: Mutex<Box<dyn MasterPty + Send>>,
    writer: Mutex<Box<dyn Write + Send>>,
    child: Mutex<Box<dyn Child + Send + Sync>>,
    scrollback: Mutex<VecDeque<u8>>,
    marks: Mutex<marks::Osc133Tracker>,
    prompt_seq: Mutex<u64>,
    last_data_at: Mutex<Instant>,
    tx: broadcast::Sender<TerminalEvent>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TerminalPage {
    pub text: String,
    pub total_lines: usize,
    pub line_begin: usize,
    pub line_end: usize,
    pub truncated: bool,
}

#[derive(Debug, Clone)]
pub struct TerminalSendOutcome {
    pub viewport: String,
    pub wait_reason: String,
    pub exited: bool,
    pub exit_code: Option<i32>,
}

pub struct TerminalSessionService {
    default_cwd: PathBuf,
    entries: Mutex<HashMap<String, Arc<TerminalEntry>>>,
}

impl TerminalSessionService {
    pub fn new(default_cwd: PathBuf) -> Self {
        Self {
            default_cwd,
            entries: Mutex::new(HashMap::new()),
        }
    }

    pub fn create(&self, opts: CreateTerminalOptions) -> anyhow::Result<TerminalInfo> {
        let cols = opts.cols.unwrap_or(DEFAULT_COLS).max(10);
        let rows = opts.rows.unwrap_or(DEFAULT_ROWS).max(4);
        let cwd = opts
            .cwd
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| self.default_cwd.clone());
        let shell = resolve_shell(opts.shell.as_deref());

        let pty_system = native_pty_system();
        let pair = pty_system.openpty(PtySize {
            rows,
            cols,
            pixel_width: 0,
            pixel_height: 0,
        })?;

        let mut cmd = CommandBuilder::new(&shell);
        cmd.cwd(&cwd);

        let child = pair.slave.spawn_command(cmd)?;
        let pid = child.process_id();
        drop(pair.slave);

        let writer = pair.master.take_writer()?;
        let mut reader = pair.master.try_clone_reader()?;

        let id = Uuid::new_v4().to_string();
        let created_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);

        let info = TerminalInfo {
            id: id.clone(),
            session_id: opts.session_id,
            title: None,
            cwd: cwd.to_string_lossy().into_owned(),
            shell,
            cols,
            rows,
            pid,
            exited: false,
            exit_code: None,
            created_at,
        };

        let (tx, _) = broadcast::channel(BROADCAST_CAPACITY);
        let entry = Arc::new(TerminalEntry {
            info: Mutex::new(info.clone()),
            master: Mutex::new(pair.master),
            writer: Mutex::new(writer),
            child: Mutex::new(child),
            scrollback: Mutex::new(VecDeque::new()),
            marks: Mutex::new(marks::Osc133Tracker::default()),
            prompt_seq: Mutex::new(0),
            last_data_at: Mutex::new(Instant::now()),
            tx,
        });

        self.entries
            .lock()
            .expect("terminal entries lock poisoned")
            .insert(id.clone(), entry.clone());

        let reader_entry = entry.clone();
        let reader_id = id.clone();
        std::thread::Builder::new()
            .name(format!("dsh-pty-{id}"))
            .spawn(move || {
                let mut buf = [0u8; 4096];
                loop {
                    match reader.read(&mut buf) {
                        Ok(0) => break,
                        Ok(n) => {
                            let chunk = &buf[..n];
                            {
                                let mut sb = reader_entry
                                    .scrollback
                                    .lock()
                                    .expect("scrollback lock poisoned");
                                for &b in chunk {
                                    if sb.len() >= MAX_SCROLLBACK_BYTES {
                                        sb.pop_front();
                                    }
                                    sb.push_back(b);
                                }
                            }
                            if let Ok(mut ts) = reader_entry.last_data_at.lock() {
                                *ts = Instant::now();
                            }
                            if let Ok(mut marks) = reader_entry.marks.lock() {
                                let (saw_prompt, done) = marks.feed(chunk);
                                if (saw_prompt || !done.is_empty())
                                    && let Ok(mut seq) = reader_entry.prompt_seq.lock()
                                {
                                    *seq += 1;
                                }
                            }
                            let text = String::from_utf8_lossy(chunk).into_owned();
                            let _ = reader_entry.tx.send(TerminalEvent::Data {
                                id: reader_id.clone(),
                                data: text,
                            });
                        }
                        Err(_) => break,
                    }
                }
                let exit_code = reader_entry
                    .child
                    .lock()
                    .ok()
                    .and_then(|mut c| c.wait().ok())
                    .map(|status| status.exit_code() as i32);
                if let Ok(mut info) = reader_entry.info.lock() {
                    info.exited = true;
                    info.exit_code = exit_code;
                }
                let _ = reader_entry.tx.send(TerminalEvent::Exit {
                    id: reader_id,
                    exit_code,
                });
            })?;

        Ok(info)
    }

    pub fn list(&self, session_id: Option<&str>) -> Vec<TerminalInfo> {
        let guard = self.entries.lock().expect("terminal entries lock poisoned");
        let mut items: Vec<TerminalInfo> = guard
            .values()
            .filter_map(|e| {
                let info = e.info.lock().ok()?.clone();
                if let Some(sid) = session_id
                    && info.session_id.as_deref() != Some(sid)
                {
                    return None;
                }
                Some(info)
            })
            .collect();
        items.sort_by_key(|i| i.created_at);
        items
    }

    pub fn get(&self, id: &str) -> Option<TerminalInfo> {
        let entry = self
            .entries
            .lock()
            .expect("terminal entries lock poisoned")
            .get(id)
            .cloned()?;
        let info = entry.info.lock().ok()?.clone();
        Some(info)
    }

    pub fn rename(&self, id: &str, title: &str) -> anyhow::Result<TerminalInfo> {
        let trimmed = title.trim();
        if trimmed.is_empty() || trimmed.chars().count() > 120 {
            anyhow::bail!("terminal title must be non-empty and at most 120 characters");
        }
        let guard = self.entries.lock().expect("terminal entries lock poisoned");
        let entry = guard
            .get(id)
            .ok_or_else(|| anyhow::anyhow!("terminal not found: {id}"))?;
        let mut info = entry.info.lock().expect("terminal info lock poisoned");
        info.title = Some(trimmed.to_string());
        Ok(info.clone())
    }

    pub fn write(&self, id: &str, data: &str) -> anyhow::Result<()> {
        let entry = self
            .entries
            .lock()
            .expect("terminal entries lock poisoned")
            .get(id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("terminal not found: {id}"))?;
        let mut writer = entry
            .writer
            .lock()
            .map_err(|_| anyhow::anyhow!("terminal writer lock poisoned"))?;
        writer.write_all(data.as_bytes())?;
        writer.flush()?;
        Ok(())
    }

    pub fn resize(&self, id: &str, cols: u16, rows: u16) -> anyhow::Result<()> {
        let entry = self
            .entries
            .lock()
            .expect("terminal entries lock poisoned")
            .get(id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("terminal not found: {id}"))?;
        let cols = cols.max(10);
        let rows = rows.max(4);
        entry
            .master
            .lock()
            .map_err(|_| anyhow::anyhow!("terminal master lock poisoned"))?
            .resize(PtySize {
                rows,
                cols,
                pixel_width: 0,
                pixel_height: 0,
            })?;
        if let Ok(mut info) = entry.info.lock() {
            info.cols = cols;
            info.rows = rows;
        }
        Ok(())
    }

    pub fn scrollback(&self, id: &str) -> Option<String> {
        let entry = self
            .entries
            .lock()
            .expect("terminal entries lock poisoned")
            .get(id)
            .cloned()?;
        let sb = entry.scrollback.lock().ok()?;
        let bytes: Vec<u8> = sb.iter().copied().collect();
        Some(String::from_utf8_lossy(&bytes).into_owned())
    }

    pub fn snapshot(&self, id: &str) -> Option<TerminalSnapshot> {
        let entry = self
            .entries
            .lock()
            .expect("terminal entries lock poisoned")
            .get(id)
            .cloned()?;
        let info = entry.info.lock().ok()?.clone();
        let bytes: Vec<u8> = entry.scrollback.lock().ok()?.iter().copied().collect();
        let (in_prompt, completed) = match entry.marks.lock() {
            Ok(m) => (m.in_prompt(), m.completed_marks()),
            Err(_) => (false, Vec::new()),
        };
        Some(snapshot::build_snapshot(&snapshot::SnapshotInput {
            id: &info.id,
            cols: info.cols,
            rows: info.rows,
            exited: info.exited,
            exit_code: info.exit_code,
            scrollback: &bytes,
            in_prompt,
            completed: &completed,
        }))
    }

    pub fn subscribe(&self, id: &str) -> Option<broadcast::Receiver<TerminalEvent>> {
        let entry = self
            .entries
            .lock()
            .expect("terminal entries lock poisoned")
            .get(id)
            .cloned()?;
        Some(entry.tx.subscribe())
    }

    pub fn close(&self, id: &str) -> anyhow::Result<bool> {
        let entry = self
            .entries
            .lock()
            .expect("terminal entries lock poisoned")
            .remove(id);
        let Some(entry) = entry else {
            return Ok(false);
        };
        if let Ok(mut child) = entry.child.lock() {
            let _ = child.kill();
        }
        Ok(true)
    }

    pub fn close_all(&self) {
        let entries: Vec<Arc<TerminalEntry>> = self
            .entries
            .lock()
            .expect("terminal entries lock poisoned")
            .drain()
            .map(|(_, v)| v)
            .collect();
        for entry in entries {
            if let Ok(mut child) = entry.child.lock() {
                let _ = child.kill();
            }
        }
    }

    pub fn default_cwd(&self) -> PathBuf {
        self.default_cwd.clone()
    }

    pub fn open(&self, opts: CreateTerminalOptions) -> anyhow::Result<TerminalInfo> {
        self.create(opts)
    }

    pub fn read_page(
        &self,
        id: &str,
        offset_from_end: usize,
        count: usize,
    ) -> anyhow::Result<TerminalPage> {
        let sb = self
            .scrollback(id)
            .ok_or_else(|| anyhow::anyhow!("terminal not found: {id}"))?;
        let lines: Vec<&str> = sb.lines().collect();
        let total = lines.len();
        if total == 0 {
            return Ok(TerminalPage {
                text: String::new(),
                total_lines: 0,
                line_begin: 0,
                line_end: 0,
                truncated: false,
            });
        }
        let end = total.saturating_sub(offset_from_end);
        let begin = end.saturating_sub(count.max(1));
        let slice = &lines[begin..end];
        Ok(TerminalPage {
            text: slice.join("\n"),
            total_lines: total,
            line_begin: if slice.is_empty() { 0 } else { begin + 1 },
            line_end: end,
            truncated: begin > 0,
        })
    }

    pub fn send_signal(&self, id: &str, signal: &str) -> anyhow::Result<Value> {
        let entry = self
            .entries
            .lock()
            .expect("terminal entries lock poisoned")
            .get(id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("terminal not found: {id}"))?;
        let pgid = entry.info.lock().ok().and_then(|i| i.pid).unwrap_or(0);
        match signal {
            "SIGINT" => {
                let mut writer = entry
                    .writer
                    .lock()
                    .map_err(|_| anyhow::anyhow!("terminal writer lock poisoned"))?;
                writer.write_all(&[0x03])?;
                writer.flush()?;
                Ok(json!({ "delivered": true, "targetPgid": pgid }))
            }
            "SIGTSTP" => {
                let mut writer = entry
                    .writer
                    .lock()
                    .map_err(|_| anyhow::anyhow!("terminal writer lock poisoned"))?;
                writer.write_all(&[0x1a])?;
                writer.flush()?;
                Ok(json!({ "delivered": true, "targetPgid": pgid }))
            }
            "SIGKILL" => {
                anyhow::bail!("Shell-targeted SIGKILL is rejected; use terminal_close instead.")
            }
            "SIGTERM" | "SIGHUP" => {
                if let Ok(mut child) = entry.child.lock() {
                    let _ = child.kill();
                }
                Ok(json!({ "delivered": true, "targetPgid": pgid }))
            }
            other => anyhow::bail!("Unsupported signal {other:?}"),
        }
    }

    pub async fn send_and_wait(
        &self,
        id: &str,
        text: &str,
        submit: bool,
        timeout_ms: u64,
    ) -> anyhow::Result<TerminalSendOutcome> {
        let entry = self
            .entries
            .lock()
            .expect("terminal entries lock poisoned")
            .get(id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("terminal not found: {id}"))?;
        let baseline_prompt_seq = entry.prompt_seq.lock().map(|g| *g).unwrap_or(0);
        let mut rx = entry.tx.subscribe();
        let before_len = entry.scrollback.lock().map(|s| s.len()).unwrap_or(0);

        {
            let mut writer = entry
                .writer
                .lock()
                .map_err(|_| anyhow::anyhow!("terminal writer lock poisoned"))?;
            writer.write_all(text.as_bytes())?;
            if submit {
                #[cfg(target_os = "windows")]
                writer.write_all(b"\r")?;
                #[cfg(not(target_os = "windows"))]
                writer.write_all(b"\n")?;
            }
            writer.flush()?;
        }

        let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms.max(1));
        let quiet_window = Duration::from_millis(180);
        let mut saw_data = false;
        let wait_reason: String;

        loop {
            if let Ok(info) = entry.info.lock()
                && info.exited
            {
                wait_reason = "session_exit".into();
                break;
            }
            if let Ok(seq) = entry.prompt_seq.lock()
                && *seq > baseline_prompt_seq
                && let Ok(marks) = entry.marks.lock()
                && marks.in_prompt()
            {
                wait_reason = "stdin_read".into();
                break;
            }

            let now = tokio::time::Instant::now();
            if now >= deadline {
                wait_reason = "timeout".into();
                break;
            }
            let remaining_deadline = deadline.saturating_duration_since(now);
            let idle_step = if saw_data {
                quiet_window.min(remaining_deadline)
            } else {
                Duration::from_millis(450).min(remaining_deadline)
            };

            match tokio::time::timeout(idle_step, rx.recv()).await {
                Ok(Ok(TerminalEvent::Exit { .. })) => {
                    wait_reason = "session_exit".into();
                    break;
                }
                Ok(Ok(TerminalEvent::Data { .. })) => {
                    saw_data = true;
                }
                Ok(Err(_)) => {
                    wait_reason = "session_exit".into();
                    break;
                }
                Err(_) => {
                    if saw_data {
                        wait_reason = "inferred_idle".into();
                        break;
                    }
                    if now + idle_step >= deadline {
                        wait_reason = "timeout".into();
                        break;
                    }
                }
            }
        }

        let viewport = {
            let sb = entry
                .scrollback
                .lock()
                .map_err(|_| anyhow::anyhow!("scrollback lock poisoned"))?;
            let bytes: Vec<u8> = if sb.len() >= before_len {
                sb.iter().skip(before_len).copied().collect()
            } else {
                sb.iter().copied().collect()
            };
            String::from_utf8_lossy(&bytes).into_owned()
        };
        let (exited, exit_code) = entry
            .info
            .lock()
            .map(|i| (i.exited, i.exit_code))
            .unwrap_or((false, None));

        Ok(TerminalSendOutcome {
            viewport,
            wait_reason,
            exited,
            exit_code,
        })
    }
}

fn resolve_shell(preferred: Option<&str>) -> String {
    if let Some(s) = preferred
        && !s.trim().is_empty()
    {
        return s.to_string();
    }
    #[cfg(windows)]
    {
        if let Ok(comspec) = std::env::var("COMSPEC")
            && !comspec.trim().is_empty()
        {
            return comspec;
        }
        "cmd.exe".to_string()
    }
    #[cfg(not(windows))]
    {
        if let Ok(shell) = std::env::var("SHELL")
            && !shell.trim().is_empty()
        {
            return shell;
        }
        "/bin/sh".to_string()
    }
}

pub struct TerminalPlugin;

impl Plugin for TerminalPlugin {
    fn name(&self) -> &'static str {
        "terminal"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        _config: serde_json::Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
            let service = Arc::new(TerminalSessionService::new(cwd));
            ctx.provide_named("terminals", service.clone());
            ctx.effect(move || {
                service.close_all();
            });
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::{Duration, timeout};

    #[tokio::test]
    async fn pty_echo_and_close() {
        let svc = TerminalSessionService::new(std::env::current_dir().unwrap());
        let info = svc
            .create(CreateTerminalOptions {
                cols: Some(80),
                rows: Some(24),
                ..Default::default()
            })
            .expect("create pty");
        let mut rx = svc.subscribe(&info.id).expect("subscribe");

        #[cfg(windows)]
        let cmd = "echo DSH_PTY_OK\r\n";
        #[cfg(not(windows))]
        let cmd = "echo DSH_PTY_OK\n";

        svc.write(&info.id, cmd).expect("write");

        let mut collected = String::new();
        let deadline = timeout(Duration::from_secs(5), async {
            while !collected.contains("DSH_PTY_OK") {
                match rx.recv().await {
                    Ok(TerminalEvent::Data { data, .. }) => collected.push_str(&data),
                    Ok(TerminalEvent::Exit { .. }) | Err(_) => break,
                }
            }
        })
        .await;

        let closed = svc.close(&info.id).expect("close");
        assert!(closed);
        assert!(
            deadline.is_ok() && collected.contains("DSH_PTY_OK"),
            "expected DSH_PTY_OK in output, got: {collected:?}"
        );
    }

    #[tokio::test]
    async fn tool_terminal_and_panel_plugins_enforce_owner_and_subagent_boundaries() {
        use dsh_sandbox::{SandboxMode, SandboxPolicyConfig, SandboxPolicyService};
        use dsh_session::{SessionHeaderMeta, SessionStore};
        use dsh_tools::{ToolExecution, ToolsPlugin, ToolsService};
        use dsh_util::{SessionId, ToolCallId};
        use tokio_util::sync::CancellationToken;

        let ctx = Context::root();
        let store = SessionStore::new(ctx.clone());
        let main_sid = SessionId::new("main_term");
        let sub_sid = SessionId::new("sub_term");
        store
            .create(main_sid.clone(), SessionHeaderMeta::default())
            .unwrap();
        store
            .create(
                sub_sid.clone(),
                SessionHeaderMeta {
                    origin: Some("subagent".into()),
                    ..Default::default()
                },
            )
            .unwrap();
        let _sp = SandboxPolicyService::new(
            &ctx,
            SandboxPolicyConfig {
                mode: SandboxMode::WorkspaceWrite,
                workspace_root: Some(
                    std::env::current_dir()
                        .unwrap()
                        .to_string_lossy()
                        .into_owned(),
                ),
                additional_writable_roots: None,
            },
        )
        .unwrap();

        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        TerminalPlugin.apply(&ctx, Value::Null).await.unwrap();
        ToolTerminalPlugin.apply(&ctx, Value::Null).await.unwrap();
        TerminalPanelPlugin.apply(&ctx, Value::Null).await.unwrap();

        let tools = ctx.get::<ToolsService>().unwrap();
        let opened = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("t1"),
                name: "terminal_open".into(),
                raw_arguments: "{}".into(),
                arguments: json!({ "type": "shell", "name": "dev" }),
                session_id: main_sid.clone(),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(!opened.is_error, "{:?}", opened.content);
        let opened_json: Value = serde_json::from_str(match &opened.content[0] {
            dsh_llm::ContentBlock::Text { text } => text,
            _ => panic!("expected text"),
        })
        .unwrap();
        let tid = opened_json["sessionId"].as_str().unwrap().to_string();

        // Owner mismatch blocked for subagent reading main terminal.
        let cross_read = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("t2"),
                name: "terminal_read".into(),
                raw_arguments: "{}".into(),
                arguments: json!({ "sessionId": tid }),
                session_id: sub_sid.clone(),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(cross_read.is_error);

        // User panel blocks delegated subagent sessions.
        let sub_panel = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("t3"),
                name: "user_terminal_list".into(),
                raw_arguments: "{}".into(),
                arguments: json!({}),
                session_id: sub_sid,
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(sub_panel.is_error);
        assert!(format!("{:?}", sub_panel.content).contains("Subagents cannot read"));

        let closed = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("t4"),
                name: "terminal_close".into(),
                raw_arguments: "{}".into(),
                arguments: json!({ "sessionId": tid }),
                session_id: main_sid,
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(!closed.is_error, "{:?}", closed.content);
    }

    #[test]
    fn snapshot_tracks_row_hashes_and_osc133_marks() {
        let mut tracker = marks::Osc133Tracker::default();
        let raw = b"\x1b]133;C\x07hello world\n\x1b]133;D;0\x07\x1b]133;A\x07prompt> ";
        tracker.feed(raw);
        let snap1 = snapshot::build_snapshot(&snapshot::SnapshotInput {
            id: "t-1",
            cols: 80,
            rows: 24,
            exited: false,
            exit_code: None,
            scrollback: raw,
            in_prompt: tracker.in_prompt(),
            completed: &tracker.completed_marks(),
        });
        assert_eq!(snap1.lines.len(), 2);
        assert_eq!(snap1.lines[0].text, "hello world");
        assert_eq!(snap1.lines[1].text, "prompt> ");
        assert_eq!(
            snap1.lines[1].mark.as_ref().map(|m| m.kind),
            Some(RowMarkKind::Prompt)
        );
        assert_eq!(snap1.lines[1].mark.as_ref().and_then(|m| m.exit), Some(0));

        // Same line hashes identically; modified line hashes differently.
        let raw2 = b"\x1b]133;C\x07hello world\n\x1b]133;D;0\x07\x1b]133;A\x07changed> ";
        let snap2 = snapshot::build_snapshot(&snapshot::SnapshotInput {
            id: "t-1",
            cols: 80,
            rows: 24,
            exited: false,
            exit_code: None,
            scrollback: raw2,
            in_prompt: tracker.in_prompt(),
            completed: &tracker.completed_marks(),
        });
        assert_eq!(snap1.lines[0].hash, snap2.lines[0].hash);
        assert_ne!(snap1.lines[1].hash, snap2.lines[1].hash);
    }
}
