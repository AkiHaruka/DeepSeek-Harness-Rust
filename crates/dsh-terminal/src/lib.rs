use std::collections::{HashMap, VecDeque};
use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use dsh_cordis::{BoxFuture, Context, Plugin};
use portable_pty::{Child, CommandBuilder, MasterPty, PtySize, native_pty_system};
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;
use uuid::Uuid;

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
    tx: broadcast::Sender<TerminalEvent>,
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
}
